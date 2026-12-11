package netstack

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
	"golang.zx2c4.com/wireguard/conn"
)

// --- In-process RFC 4787 Virtual Internet & Strict NAT Router Simulator ---

type simNATMode int

const (
	simNATCone          simNATMode = iota // Endpoint-Independent Mapping + Address-Restricted Filtering
	simNATSymmetricSeq                    // Address-and-Port-Dependent Mapping (linear stride) + Strict 4-tuple Filtering
	simNATSymmetricRand                   // Address-and-Port-Dependent Mapping (random ports) + Strict 4-tuple Filtering
)

type simPacket struct {
	src  *net.UDPAddr
	data []byte
}

type simInternet struct {
	mu      sync.RWMutex
	routers map[string]*simNATRouter // publicIP -> NAT router
	echos   map[string]struct{}      // "ip:port" -> Echo responder
}

func newSimInternet() *simInternet {
	return &simInternet{
		routers: make(map[string]*simNATRouter),
		echos:   make(map[string]struct{}),
	}
}

func (netw *simInternet) addEcho(addr string) {
	netw.mu.Lock()
	netw.echos[addr] = struct{}{}
	netw.mu.Unlock()
}

func (netw *simInternet) deliver(srcPub, dstPub *net.UDPAddr, data []byte, ttl int) {
	// Simulate Internet hop count: short TTL (<= 4) expires in transit AFTER crossing
	// the sender's local NAT, matching Wei et al. (2008) / Tobe et al. (2010).
	if ttl > 0 && ttl <= 4 {
		return
	}

	netw.mu.RLock()
	_, isEcho := netw.echos[dstPub.String()]
	dstRouter := netw.routers[dstPub.IP.String()]
	srcRouter := netw.routers[srcPub.IP.String()]
	netw.mu.RUnlock()

	if isEcho {
		if len(data) >= 2 && data[0] == protocol.CustomMagic && data[1] == protocol.FrameEchoReq {
			resp := make([]byte, 0, 2+len(srcPub.String()))
			resp = append(resp, protocol.CustomMagic, protocol.FrameEchoResp)
			resp = append(resp, []byte(srcPub.String())...)
			if srcRouter != nil {
				srcRouter.inbound(dstPub, srcPub, resp)
			}
		}
		return
	}

	if dstRouter != nil {
		dstRouter.inbound(srcPub, dstPub, data)
	}
}

type symOutKey struct {
	localPort int
	dstAddr   string
}

type symInKey struct {
	extPort int
	srcAddr string
}

type simNATRouter struct {
	internet *simInternet
	pubIP    net.IP
	mode     simNATMode
	stride   int

	mu            sync.Mutex
	nextLocalPort int
	nextExtPort   int
	rng           *rand.Rand
	usedExtPorts  map[int]bool
	sockets       map[int]*simUDPSocket // localPort -> socket

	// Cone NAT tables: Endpoint-Independent Mapping + Address-Restricted Filtering
	coneLocalToExt map[int]int
	coneExtToLocal map[int]int
	coneAllowedIPs map[int]map[string]bool // localPort -> set of remote IPs contacted

	// Symmetric NAT tables: strict 4-tuple Mapping & Filtering
	symOut map[symOutKey]int // (localPort, dstIP:dstPort) -> extPort
	symIn  map[symInKey]int  // (extPort, srcIP:srcPort) -> localPort

	lowTTLPackets atomic.Int64
}

func newSimNATRouter(internet *simInternet, pubIP string, mode simNATMode, startPort, stride int, seed int64) *simNATRouter {
	r := &simNATRouter{
		internet:       internet,
		pubIP:          net.ParseIP(pubIP).To4(),
		mode:           mode,
		stride:         stride,
		nextLocalPort:  20000,
		nextExtPort:    startPort,
		rng:            rand.New(rand.NewSource(seed)),
		usedExtPorts:   make(map[int]bool),
		sockets:        make(map[int]*simUDPSocket),
		coneLocalToExt: make(map[int]int),
		coneExtToLocal: make(map[int]int),
		coneAllowedIPs: make(map[int]map[string]bool),
		symOut:         make(map[symOutKey]int),
		symIn:          make(map[symInKey]int),
	}
	internet.mu.Lock()
	internet.routers[r.pubIP.String()] = r
	internet.mu.Unlock()
	return r
}

// SimulateBackgroundTraffic advances the Symmetric-Seq NAT port counter by steps
// (modeling unrelated LAN devices/flows consuming NAT ports between Echo and Punch).
func (r *simNATRouter) SimulateBackgroundTraffic(steps int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := 0; i < steps; i++ {
		_ = r.allocExtPortLocked()
	}
}

func (r *simNATRouter) allocExtPortLocked() int {
	if r.mode == simNATSymmetricRand {
		for {
			p := ephemeralPortMin + r.rng.Intn(ephemeralPortSpan)
			if !r.usedExtPorts[p] {
				r.usedExtPorts[p] = true
				return p
			}
		}
	}
	p := r.nextExtPort
	r.nextExtPort = int(ShiftPort(uint16(r.nextExtPort), r.stride))
	r.usedExtPorts[p] = true
	return p
}

func (r *simNATRouter) newSocket() *simUDPSocket {
	r.mu.Lock()
	p := r.nextLocalPort
	r.nextLocalPort++
	s := &simUDPSocket{
		router:    r,
		localAddr: &net.UDPAddr{IP: net.IPv4(192, 168, 10, 2), Port: p},
		inbox:     make(chan simPacket, 256),
		closed:    make(chan struct{}),
	}
	r.sockets[p] = s
	r.mu.Unlock()
	return s
}

func (r *simNATRouter) outbound(localPort int, dst *net.UDPAddr, data []byte, ttl int) {
	if ttl > 0 && ttl <= 4 {
		r.lowTTLPackets.Add(1)
	}
	cp := make([]byte, len(data))
	copy(cp, data)

	r.mu.Lock()
	var extPort int
	switch r.mode {
	case simNATCone:
		p, ok := r.coneLocalToExt[localPort]
		if !ok {
			p = r.allocExtPortLocked()
			r.coneLocalToExt[localPort] = p
			r.coneExtToLocal[p] = localPort
		}
		extPort = p
		if r.coneAllowedIPs[localPort] == nil {
			r.coneAllowedIPs[localPort] = make(map[string]bool)
		}
		r.coneAllowedIPs[localPort][dst.IP.String()] = true

	case simNATSymmetricSeq, simNATSymmetricRand:
		k := symOutKey{localPort: localPort, dstAddr: dst.String()}
		p, ok := r.symOut[k]
		if !ok {
			p = r.allocExtPortLocked()
			r.symOut[k] = p
			r.symIn[symInKey{extPort: p, srcAddr: dst.String()}] = localPort
		}
		extPort = p
	}
	r.mu.Unlock()

	srcPub := &net.UDPAddr{IP: append(net.IP(nil), r.pubIP...), Port: extPort}
	r.internet.deliver(srcPub, cloneUDPAddr(dst), cp, ttl)
}

func (r *simNATRouter) inbound(srcPub, dstPub *net.UDPAddr, data []byte) {
	r.mu.Lock()
	var sock *simUDPSocket
	switch r.mode {
	case simNATCone:
		localPort, ok := r.coneExtToLocal[dstPub.Port]
		if ok && r.coneAllowedIPs[localPort][srcPub.IP.String()] {
			sock = r.sockets[localPort]
		}
	case simNATSymmetricSeq, simNATSymmetricRand:
		localPort, ok := r.symIn[symInKey{extPort: dstPub.Port, srcAddr: srcPub.String()}]
		if ok {
			sock = r.sockets[localPort]
		}
	}
	r.mu.Unlock()

	if sock != nil {
		sock.enqueue(srcPub, data)
	}
}

type simUDPSocket struct {
	router    *simNATRouter
	localAddr *net.UDPAddr
	inbox     chan simPacket

	mu       sync.Mutex
	deadline time.Time
	isClosed bool
	closed   chan struct{}
}

func (s *simUDPSocket) enqueue(src *net.UDPAddr, data []byte) {
	s.mu.Lock()
	if s.isClosed {
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()
	cp := make([]byte, len(data))
	copy(cp, data)
	select {
	case s.inbox <- simPacket{src: cloneUDPAddr(src), data: cp}:
	default:
	}
}

func (s *simUDPSocket) LocalAddr() net.Addr { return s.localAddr }

func (s *simUDPSocket) SetReadDeadline(t time.Time) error {
	s.mu.Lock()
	s.deadline = t
	s.mu.Unlock()
	return nil
}

func (s *simUDPSocket) ReadFromUDP(b []byte) (int, *net.UDPAddr, error) {
	s.mu.Lock()
	dl := s.deadline
	s.mu.Unlock()

	var timerCh <-chan time.Time
	var timer *time.Timer
	if !dl.IsZero() {
		wait := time.Until(dl)
		if wait <= 0 {
			return 0, nil, context.DeadlineExceeded
		}
		timer = time.NewTimer(wait)
		defer timer.Stop()
		timerCh = timer.C
	}

	select {
	case <-s.closed:
		return 0, nil, net.ErrClosed
	case <-timerCh:
		return 0, nil, context.DeadlineExceeded
	case pkt := <-s.inbox:
		n := copy(b, pkt.data)
		return n, pkt.src, nil
	}
}

func (s *simUDPSocket) WriteToUDP(b []byte, addr *net.UDPAddr) (int, error) {
	return s.WriteToUDPWithTTL(b, addr, 64)
}

func (s *simUDPSocket) WriteToUDPWithTTL(b []byte, addr *net.UDPAddr, ttl int) (int, error) {
	s.mu.Lock()
	closed := s.isClosed
	s.mu.Unlock()
	if closed {
		return 0, net.ErrClosed
	}
	s.router.outbound(s.localAddr.Port, addr, b, ttl)
	return len(b), nil
}

func (s *simUDPSocket) Close() error {
	s.mu.Lock()
	if !s.isClosed {
		s.isClosed = true
		close(s.closed)
	}
	s.mu.Unlock()
	return nil
}

func newSimMagicBind(r *simNATRouter, peerID uint64) (*MagicBind, *DualStackMux) {
	mux := &DualStackMux{v4Conn: r.newSocket()}
	bind := NewMagicBind(mux)
	bind.SetLocalPeerID(peerID)
	bind.listenV4 = func() (udpConn, error) {
		return r.newSocket(), nil
	}
	return bind, mux
}

func waitBothDirect(t *testing.T, a, b *MagicBind, peerOfA, peerOfB uint64, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		pa := a.PeerPath(peerOfA)
		pb := b.PeerPath(peerOfB)
		if pa != nil && pa.Kind == PathIPv4Direct && pb != nil && pb.Kind == PathIPv4Direct {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("expected both peers to upgrade to PathIPv4Direct within %s (a=%+v, b=%+v)",
		timeout, a.PeerPath(peerOfA), b.PeerPath(peerOfB))
}

// --- Unit & Simulated NAT End-to-End Tests ---

func TestClassifyNATAndShiftPort(t *testing.T) {
	if nat, stride := ClassifyNAT(40000, 40000); nat != protocol.NATCone || stride != 0 {
		t.Fatalf("expected Cone, got %s stride=%d", nat, stride)
	}
	if nat, stride := ClassifyNAT(40000, 40001); nat != protocol.NATSymmetricSeq || stride != 1 {
		t.Fatalf("expected SymmetricSeq +1, got %s stride=%d", nat, stride)
	}
	if nat, stride := ClassifyNAT(40000, 40003); nat != protocol.NATSymmetricSeq || stride != 3 {
		t.Fatalf("expected SymmetricSeq +3, got %s stride=%d", nat, stride)
	}
	if nat, stride := ClassifyNAT(40000, 39998); nat != protocol.NATSymmetricSeq || stride != -2 {
		t.Fatalf("expected SymmetricSeq -2, got %s stride=%d", nat, stride)
	}
	if nat, stride := ClassifyNAT(65535, 1024); nat != protocol.NATSymmetricSeq || stride != 1 {
		t.Fatalf("expected wraparound SymmetricSeq +1, got %s stride=%d", nat, stride)
	}
	if nat, stride := ClassifyNAT(40000, 52123); nat != protocol.NATSymmetricRand || stride != 0 {
		t.Fatalf("expected SymmetricRand, got %s stride=%d", nat, stride)
	}
	if got := ShiftPort(65535, 1); got != 1024 {
		t.Fatalf("ShiftPort(65535, +1) = %d, want 1024", got)
	}
	if got := ShiftPort(1024, -1); got != 65535 {
		t.Fatalf("ShiftPort(1024, -1) = %d, want 65535", got)
	}

	// Verify public IPv4 detection excludes loopback, RFC 1918 private, and RFC 6598 CGNAT.
	if !IsPublicIPv4(net.ParseIP("203.0.113.5")) {
		t.Fatal("expected 203.0.113.5 to be treated as public IPv4")
	}
	for _, nonPub := range []string{"127.0.0.1", "10.0.0.1", "172.16.1.2", "192.168.1.5", "100.64.0.1", "100.127.255.254", "169.254.1.1"} {
		if IsPublicIPv4(net.ParseIP(nonPub)) {
			t.Fatalf("expected %s to NOT be treated as public IPv4", nonPub)
		}
	}
	pubObs := &net.UDPAddr{IP: net.ParseIP("203.0.113.5"), Port: 51820}
	if !IsDirectPublicIPv4(net.ParseIP("203.0.113.5"), 51820, pubObs) {
		t.Fatal("expected matching public IPv4 + port to be classified as NATPublic")
	}
	if IsDirectPublicIPv4(net.ParseIP("192.168.1.5"), 51820, pubObs) {
		t.Fatal("expected private local IP behind NAT to NOT be classified as NATPublic")
	}
	if IsDirectPublicIPv4(net.ParseIP("203.0.113.5"), 51821, pubObs) {
		t.Fatal("expected translated port to NOT be classified as NATPublic")
	}
}

func TestDualPortEchoNATDetection(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	inet := newSimInternet()
	echo1 := "198.51.100.10:3478"
	echo2 := "198.51.100.10:3479"
	inet.addEcho(echo1)
	inet.addEcho(echo2)

	cases := []struct {
		name       string
		mode       simNATMode
		stride     int
		wantNAT    protocol.NATType
		wantStride int
	}{
		{"Cone", simNATCone, 1, protocol.NATCone, 0},
		{"SymmetricSeq+1", simNATSymmetricSeq, 1, protocol.NATSymmetricSeq, 1},
		{"SymmetricSeq+2", simNATSymmetricSeq, 2, protocol.NATSymmetricSeq, 2},
		{"SymmetricSeq-3", simNATSymmetricSeq, -3, protocol.NATSymmetricSeq, -3},
		{"SymmetricRand", simNATSymmetricRand, 0, protocol.NATSymmetricRand, 0},
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			router := newSimNATRouter(inet, fmt.Sprintf("203.0.113.%d", 10+i), tc.mode, 41000, tc.stride, int64(100+i))
			bind, mux := newSimMagicBind(router, uint64(i+1))
			defer mux.Close()

			res := bind.ProbeEndpointsWithEcho2(ctx, echo1, echo2)
			if res.Endpoints.NATType != tc.wantNAT || res.Endpoints.PortStride != tc.wantStride {
				t.Fatalf("got NAT=%s stride=%d, want NAT=%s stride=%d (v4=%s)",
					res.Endpoints.NATType, res.Endpoints.PortStride, tc.wantNAT, tc.wantStride, res.Endpoints.V4)
			}
		})
	}
}

func TestSymmetricNATConeToSymmetricSeqPortPredict(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	inet := newSimInternet()
	echo1, echo2 := "198.51.100.10:3478", "198.51.100.10:3479"
	inet.addEcho(echo1)
	inet.addEcho(echo2)

	coneRouter := newSimNATRouter(inet, "203.0.113.1", simNATCone, 35000, 1, 1)
	symRouter := newSimNATRouter(inet, "203.0.113.2", simNATSymmetricSeq, 42000, 2, 2)

	bindCone, muxCone := newSimMagicBind(coneRouter, 101)
	defer muxCone.Close()
	bindSym, muxSym := newSimMagicBind(symRouter, 202)
	defer muxSym.Close()

	epCone := bindCone.ProbeEndpointsWithEcho2(ctx, echo1, echo2).Endpoints
	epSym := bindSym.ProbeEndpointsWithEcho2(ctx, echo1, echo2).Endpoints

	if epCone.NATType != protocol.NATCone || epSym.NATType != protocol.NATSymmetricSeq || epSym.PortStride != 2 {
		t.Fatalf("unexpected NAT classification: cone=%+v sym=%+v", epCone, epSym)
	}

	// Simulate 5 unrelated background UDP flows on the Symmetric NAT between Echo and Punch!
	symRouter.SimulateBackgroundTraffic(5)

	startAt := time.Now().Add(30 * time.Millisecond).UnixMilli()
	bindCone.StartPunchWithPlan(ctx, PunchPlan{
		PeerID:         202,
		Candidates:     []string{epSym.V4},
		StartAtMs:      startAt,
		Strategy:       protocol.PunchPortPredict,
		PeerNATType:    epSym.NATType,
		PeerPortStride: epSym.PortStride,
	})
	bindSym.StartPunchWithPlan(ctx, PunchPlan{
		PeerID:      101,
		Candidates:  []string{epCone.V4},
		StartAtMs:   startAt,
		Strategy:    protocol.PunchStandard,
		PeerNATType: epCone.NATType,
	})

	waitBothDirect(t, bindCone, bindSym, 202, 101, 3*time.Second)
	assertDirectWGRoundTrip(t, bindCone, bindSym, 202, 101)
}

func TestSymmetricNATConeToSymmetricRandBirthdayParadox(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()

	inet := newSimInternet()
	echo1, echo2 := "198.51.100.10:3478", "198.51.100.10:3479"
	inet.addEcho(echo1)
	inet.addEcho(echo2)

	coneRouter := newSimNATRouter(inet, "203.0.113.11", simNATCone, 36000, 1, 11)
	randRouter := newSimNATRouter(inet, "203.0.113.12", simNATSymmetricRand, 0, 0, 42)

	bindCone, muxCone := newSimMagicBind(coneRouter, 301)
	defer muxCone.Close()
	bindRand, muxRand := newSimMagicBind(randRouter, 402)
	defer muxRand.Close()

	// Use M=320 sockets x N=400 probes x 4 waves => collision probability > 99.96% in-memory!
	bindRand.SetBirthdayParams(320, 400, 4)
	bindCone.SetBirthdayParams(320, 400, 4)

	epCone := bindCone.ProbeEndpointsWithEcho2(ctx, echo1, echo2).Endpoints
	epRand := bindRand.ProbeEndpointsWithEcho2(ctx, echo1, echo2).Endpoints
	if epCone.NATType != protocol.NATCone || epRand.NATType != protocol.NATSymmetricRand {
		t.Fatalf("unexpected NAT detection: cone=%+v rand=%+v", epCone, epRand)
	}

	startAt := time.Now().Add(30 * time.Millisecond).UnixMilli()
	bindCone.StartPunchWithPlan(ctx, PunchPlan{
		PeerID:      402,
		Candidates:  []string{epRand.V4},
		StartAtMs:   startAt,
		Strategy:    protocol.PunchBirthdayScanner,
		PeerNATType: epRand.NATType,
	})
	bindRand.StartPunchWithPlan(ctx, PunchPlan{
		PeerID:      301,
		Candidates:  []string{epCone.V4},
		StartAtMs:   startAt,
		Strategy:    protocol.PunchBirthdayOpener,
		PeerNATType: epCone.NATType,
	})

	waitBothDirect(t, bindCone, bindRand, 402, 301, 6*time.Second)

	// Verify winning ephemeral socket was promoted onto bindRand's peerEntry and actually carries WG data.
	assertDirectWGRoundTrip(t, bindCone, bindRand, 402, 301)
}

func TestSymmetricToSymmetricAntiDiagonalWithJitterAndLowTTL(t *testing.T) {
	// Test BOTH parity cases:
	//  - even jitter difference (εA=3, εB=5 -> diff=-2): succeeds in Round 1 (odd window W1=49)
	//  - odd jitter difference  (εA=3, εB=4 -> diff=-1): succeeds in Round 2 (even window W2=48, shifted base)
	cases := []struct {
		name    string
		strideA int
		strideB int
		jitterA int
		jitterB int
	}{
		{"ZeroJitter_Stride1_1", 1, 1, 0, 0},
		{"EvenJitterDiff_Round1", 1, 2, 3, 5},
		{"OddJitterDiff_Round2", 2, 1, 3, 4},
		{"NegativeStride_Round2", -1, 2, 2, 5},
	}

	for idx, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
			defer cancel()

			inet := newSimInternet()
			echo1, echo2 := "198.51.100.10:3478", "198.51.100.10:3479"
			inet.addEcho(echo1)
			inet.addEcho(echo2)

			routerA := newSimNATRouter(inet, fmt.Sprintf("203.0.113.%d", 40+idx*2), simNATSymmetricSeq, 44000, tc.strideA, int64(1000+idx))
			routerB := newSimNATRouter(inet, fmt.Sprintf("203.0.113.%d", 41+idx*2), simNATSymmetricSeq, 51000, tc.strideB, int64(2000+idx))

			bindA, muxA := newSimMagicBind(routerA, 501)
			defer muxA.Close()
			bindB, muxB := newSimMagicBind(routerB, 602)
			defer muxB.Close()

			epA := bindA.ProbeEndpointsWithEcho2(ctx, echo1, echo2).Endpoints
			epB := bindB.ProbeEndpointsWithEcho2(ctx, echo1, echo2).Endpoints
			if epA.NATType != protocol.NATSymmetricSeq || epA.PortStride != tc.strideA {
				t.Fatalf("routerA NAT detection mismatch: %+v", epA)
			}
			if epB.NATType != protocol.NATSymmetricSeq || epB.PortStride != tc.strideB {
				t.Fatalf("routerB NAT detection mismatch: %+v", epB)
			}

			// Inject independent background traffic jitter on BOTH Symmetric NATs!
			routerA.SimulateBackgroundTraffic(tc.jitterA)
			routerB.SimulateBackgroundTraffic(tc.jitterB)

			startAt := time.Now().Add(30 * time.Millisecond).UnixMilli()
			bindA.StartPunchWithPlan(ctx, PunchPlan{
				PeerID:         602,
				Candidates:     []string{epB.V4},
				StartAtMs:      startAt,
				Strategy:       protocol.PunchAntiDiagUp,
				PeerNATType:    epB.NATType,
				PeerPortStride: epB.PortStride,
				LocalStride:    epA.PortStride,
			})
			bindB.StartPunchWithPlan(ctx, PunchPlan{
				PeerID:         501,
				Candidates:     []string{epA.V4},
				StartAtMs:      startAt,
				Strategy:       protocol.PunchAntiDiagDown,
				PeerNATType:    epA.NATType,
				PeerPortStride: epA.PortStride,
				LocalStride:    epB.PortStride,
			})

			waitBothDirect(t, bindA, bindB, 602, 501, 4*time.Second)

			// Verify Wei/Tobe low-TTL pre-opening packets actually fired on both local NATs.
			if routerA.lowTTLPackets.Load() == 0 || routerB.lowTTLPackets.Load() == 0 {
				t.Fatalf("expected low-TTL pre-open packets on both NATs, got A=%d B=%d",
					routerA.lowTTLPackets.Load(), routerB.lowTTLPackets.Load())
			}

			assertDirectWGRoundTrip(t, bindA, bindB, 602, 501)
		})
	}
}

func assertDirectWGRoundTrip(t *testing.T, a, b *MagicBind, peerOfA, peerOfB uint64) {
	t.Helper()
	recvsA, _, err := a.Open(0)
	if err != nil {
		t.Fatalf("open bind A: %v", err)
	}
	defer a.Close()
	recvsB, _, err := b.Open(0)
	if err != nil {
		t.Fatalf("open bind B: %v", err)
	}
	defer b.Close()

	// Valid WireGuard Type-4 Transport Data frames (first byte 0x04, length >= 32).
	msgAB := make([]byte, 64)
	msgAB[0] = 0x04
	copy(msgAB[16:], []byte("direct-A-to-B-symmetric-ok"))

	msgBA := make([]byte, 64)
	msgBA[0] = 0x04
	copy(msgBA[16:], []byte("direct-B-to-A-symmetric-ok"))

	gotB := make(chan []byte, 1)
	go func() {
		bufs := [][]byte{make([]byte, 256)}
		sizes := []int{0}
		eps := make([]conn.Endpoint, 1)
		if n, err := recvsB[0](bufs, sizes, eps); err == nil && n == 1 {
			gotB <- append([]byte(nil), bufs[0][:sizes[0]]...)
		}
	}()

	gotA := make(chan []byte, 1)
	go func() {
		bufs := [][]byte{make([]byte, 256)}
		sizes := []int{0}
		eps := make([]conn.Endpoint, 1)
		if n, err := recvsA[0](bufs, sizes, eps); err == nil && n == 1 {
			gotA <- append([]byte(nil), bufs[0][:sizes[0]]...)
		}
	}()

	if err := a.Send([][]byte{msgAB}, &LogicalEndpoint{PeerID: peerOfA}); err != nil {
		t.Fatalf("direct send A->B failed: %v", err)
	}
	if err := b.Send([][]byte{msgBA}, &LogicalEndpoint{PeerID: peerOfB}); err != nil {
		t.Fatalf("direct send B->A failed: %v", err)
	}

	select {
	case pkt := <-gotB:
		if !bytes.Equal(pkt, msgAB) {
			t.Fatalf("B received unexpected payload: %x", pkt)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for direct WG packet A->B")
	}

	select {
	case pkt := <-gotA:
		if !bytes.Equal(pkt, msgBA) {
			t.Fatalf("A received unexpected payload: %x", pkt)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for direct WG packet B->A")
	}
}
