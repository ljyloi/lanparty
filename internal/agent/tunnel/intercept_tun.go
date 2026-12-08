package tunnel

import (
	"errors"
	"net"
	"os"
	"sync"
	"sync/atomic"

	"golang.zx2c4.com/wireguard/tun"
)

const interceptTunnelOffset = 16

// InterceptTUN wraps an underlying tun.Device (Wintun or MemoryTUN) between the OS
// and wireguard-go to provide two LAN-game essentials transparently in user space:
//
//  1. Broadcast / multicast fan-out: captures local UDP LAN discovery broadcasts
//     (255.255.255.255, subnet broadcast, and IPv4 multicast such as Minecraft 224.0.2.60),
//     encapsulates them as unicast WireGuard traffic to online peers, and unwraps/injects
//     them into each peer's local TUN adapter.
//  2. Host user-space L3 forwarding: on the Host Hub, packets decrypted from Guest A
//     destined for Guest B (10.10.0.x -> 10.10.0.y) are TTL-decremented and re-injected
//     into wireguard-go without touching Windows system routing tables.
type InterceptTUN struct {
	inner   tun.Device
	localIP net.IP
	subnet  *net.IPNet
	isHost  bool

	toWG   chan []byte
	closed chan struct{}
	once   sync.Once

	mu      sync.RWMutex
	peerIPs map[string]net.IP // keyed by base64 public key

	broadcastSent      atomic.Uint64
	broadcastInjected  atomic.Uint64
	hostL3ForwardedCnt atomic.Uint64
}

// NewInterceptTUN wraps inner with LAN broadcast fan-out and optional Host L3 forwarding.
func NewInterceptTUN(inner tun.Device, virtualIP, subnetCIDR string, isHost bool) *InterceptTUN {
	localIP := net.ParseIP(virtualIP).To4()
	_, subnet, _ := net.ParseCIDR(subnetCIDR)

	it := &InterceptTUN{
		inner:   inner,
		localIP: localIP,
		subnet:  subnet,
		isHost:  isHost,
		toWG:    make(chan []byte, 512),
		closed:  make(chan struct{}),
		peerIPs: make(map[string]net.IP),
	}

	go it.pumpInner()
	return it
}

// AddPeerIP registers a remote peer's virtual IPv4 address as a target for broadcast fan-out.
func (it *InterceptTUN) AddPeerIP(pubKeyBase64, virtualIP string) {
	ip4 := net.ParseIP(virtualIP).To4()
	if pubKeyBase64 == "" || ip4 == nil {
		return
	}
	if it.localIP != nil && ip4.Equal(it.localIP) {
		return
	}
	cp := make(net.IP, 4)
	copy(cp, ip4)

	it.mu.Lock()
	it.peerIPs[pubKeyBase64] = cp
	it.mu.Unlock()
}

// RemovePeerIP removes a disconnected peer from the broadcast fan-out target list.
func (it *InterceptTUN) RemovePeerIP(pubKeyBase64 string) {
	it.mu.Lock()
	delete(it.peerIPs, pubKeyBase64)
	it.mu.Unlock()
}

// Stats returns counters for observability and automated testing.
func (it *InterceptTUN) Stats() (broadcastSent, broadcastInjected, hostL3Forwarded uint64) {
	return it.broadcastSent.Load(), it.broadcastInjected.Load(), it.hostL3ForwardedCnt.Load()
}

func (it *InterceptTUN) pumpInner() {
	batch := it.inner.BatchSize()
	if batch <= 0 {
		batch = 1
	}
	bufs := make([][]byte, batch)
	sizes := make([]int, batch)
	for i := range bufs {
		bufs[i] = make([]byte, interceptTunnelOffset+2048)
	}

	for {
		n, err := it.inner.Read(bufs, sizes, interceptTunnelOffset)
		if err != nil {
			select {
			case <-it.closed:
			default:
				it.closeInternal()
			}
			return
		}
		for i := 0; i < n; i++ {
			sz := sizes[i]
			if sz <= 0 {
				continue
			}
			pkt := make([]byte, sz)
			copy(pkt, bufs[i][interceptTunnelOffset:interceptTunnelOffset+sz])
			it.handleOutbound(pkt)
		}
	}
}

func (it *InterceptTUN) handleOutbound(pkt []byte) {
	action := ClassifyOutbound(pkt, it.localIP, it.subnet)
	if action == ActionBroadcastFanout {
		// Only fan out UDP broadcast/multicast game discovery packets (proto 17)
		// to avoid flooding OS IGMP/ICMP control noise over the tunnel.
		if len(pkt) >= 28 && pkt[9] == 17 {
			it.fanoutBroadcast(pkt)
		}
		return
	}
	it.enqueueToWG(pkt)
}

func (it *InterceptTUN) fanoutBroadcast(rawBroadcast []byte) {
	if it.localIP == nil {
		return
	}
	rewritten, ok := RewriteBroadcastSource(rawBroadcast, it.localIP)
	if !ok {
		return
	}

	it.mu.RLock()
	targets := make([]net.IP, 0, len(it.peerIPs))
	for _, ip := range it.peerIPs {
		targets = append(targets, ip)
	}
	it.mu.RUnlock()

	for _, dstIP := range targets {
		if wrapped, ok := WrapBroadcastPacket(it.localIP, dstIP, rewritten); ok {
			it.enqueueToWG(wrapped)
			it.broadcastSent.Add(1)
		}
	}
}

func (it *InterceptTUN) enqueueToWG(pkt []byte) {
	select {
	case <-it.closed:
	case it.toWG <- pkt:
	default:
		// Drop if queue is temporarily full to avoid head-of-line blocking real-time game traffic.
	}
}

func (it *InterceptTUN) File() *os.File { return it.inner.File() }

// Read delivers normal outbound OS packets, encapsulated broadcast fan-out packets,
// and Host user-space L3 forwarded packets to wireguard-go.
func (it *InterceptTUN) Read(bufs [][]byte, sizes []int, offset int) (int, error) {
	select {
	case <-it.closed:
		return 0, os.ErrClosed
	case pkt := <-it.toWG:
		if len(bufs) == 0 || len(bufs[0]) < offset+len(pkt) {
			return 0, errors.New("intercept tun read buffer too small")
		}
		n := copy(bufs[0][offset:], pkt)
		sizes[0] = n
		return 1, nil
	}
}

// Write intercepts decrypted packets arriving from wireguard-go:
//   - Unwraps encapsulated broadcast/multicast frames and injects them into the OS TUN.
//   - On the Host Hub, forwards Guest A -> Guest B unicast packets back into wireguard-go.
//   - Passes all other packets directly to the local OS TUN adapter.
func (it *InterceptTUN) Write(bufs [][]byte, offset int) (int, error) {
	deliver := make([][]byte, 0, len(bufs))
	handled := 0

	for _, buf := range bufs {
		if len(buf) <= offset {
			continue
		}
		pkt := buf[offset:]

		// 1. Check for encapsulated LAN broadcast/multicast frame destined to this agent.
		if innerBcast, ok := UnwrapBroadcastPacket(pkt, it.localIP); ok {
			out := make([]byte, interceptTunnelOffset+len(innerBcast))
			copy(out[interceptTunnelOffset:], innerBcast)
			deliver = append(deliver, out)
			it.broadcastInjected.Add(1)
			continue
		}

		// 2. Host Hub user-space L3 forwarding (e.g. 10.10.0.2 -> 10.10.0.3).
		if ClassifyInbound(pkt, it.localIP, it.subnet, it.isHost) == ActionHostL3Forward {
			if fwd, ok := DecrementIPv4TTL(pkt); ok {
				it.enqueueToWG(fwd)
				it.hostL3ForwardedCnt.Add(1)
			}
			handled++
			continue
		}

		// 3. Normal packet destined to local OS.
		out := make([]byte, interceptTunnelOffset+len(pkt))
		copy(out[interceptTunnelOffset:], pkt)
		deliver = append(deliver, out)
	}

	if len(deliver) == 0 {
		return handled, nil
	}
	n, err := it.inner.Write(deliver, interceptTunnelOffset)
	return handled + n, err
}

func (it *InterceptTUN) MTU() (int, error) { return it.inner.MTU() }

func (it *InterceptTUN) Name() (string, error) { return it.inner.Name() }

func (it *InterceptTUN) Events() <-chan tun.Event { return it.inner.Events() }

func (it *InterceptTUN) BatchSize() int { return 1 }

func (it *InterceptTUN) Close() error {
	it.closeInternal()
	return it.inner.Close()
}

func (it *InterceptTUN) closeInternal() {
	it.once.Do(func() {
		close(it.closed)
	})
}
