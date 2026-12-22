package tunnel

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"golang.zx2c4.com/wireguard/tun"
)

const (
	interceptTunnelOffset = 16
	interceptBatchSize    = 32
	tunPoolBufSize        = 2048
)

var tunPacketPool = sync.Pool{
	New: func() any {
		b := make([]byte, tunPoolBufSize)
		return &b
	},
}

type tunPacket struct {
	data    []byte
	poolBuf *[]byte
}

func (p tunPacket) release() {
	if p.poolBuf != nil {
		tunPacketPool.Put(p.poolBuf)
	}
}

// PingResult summarizes an in-tunnel encrypted virtual-LAN ICMP ping test.
type PingResult struct {
	TargetIP string
	Sent     int
	Received int
	LossPct  float64
	MinRTT   time.Duration
	AvgRTT   time.Duration
	MaxRTT   time.Duration
	Jitter   time.Duration
}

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
//  3. Built-in virtual-LAN ping prober/responder (id 0x4C50) for firewall-independent
//     end-to-end tunnel latency and packet-loss diagnostics.
type hubModeState struct {
	isHub bool
	hubIP net.IP
}

type InterceptTUN struct {
	inner   tun.Device
	localIP net.IP
	subnet  *net.IPNet
	hubMode atomic.Pointer[hubModeState]

	toWGHigh          chan tunPacket
	toWG              chan tunPacket
	toWGBulk          chan tunPacket
	voicePriorityPort atomic.Uint32
	streamBulkPort    atomic.Uint32
	closed            chan struct{}
	once              sync.Once

	mu      sync.RWMutex
	peerIPs map[string]net.IP // keyed by base64 public key

	pingMu      sync.Mutex
	pingSeq     atomic.Uint32
	pingWaiters map[uint16]chan time.Time

	udpMu       sync.RWMutex
	udpConns    map[uint16]*VirtualUDPConn
	hasLocalUDP atomic.Bool

	broadcastSent      atomic.Uint64
	broadcastInjected  atomic.Uint64
	hostL3ForwardedCnt atomic.Uint64
	bulkDropped        atomic.Uint64
}

// NewInterceptTUN wraps inner with LAN broadcast fan-out, optional Hub L3 forwarding,
// and strict 3-tier QoS scheduling (P0 voice/ICMP > P1 game > P2 live-stream bulk).
func NewInterceptTUN(inner tun.Device, virtualIP, subnetCIDR string, isHost bool) *InterceptTUN {
	localIP := net.ParseIP(virtualIP).To4()
	_, subnet, _ := net.ParseCIDR(subnetCIDR)

	it := &InterceptTUN{
		inner:       inner,
		localIP:     localIP,
		subnet:      subnet,
		toWGHigh:    make(chan tunPacket, 256),
		toWG:        make(chan tunPacket, 512),
		toWGBulk:    make(chan tunPacket, 256),
		closed:      make(chan struct{}),
		peerIPs:     make(map[string]net.IP),
		pingWaiters: make(map[uint16]chan time.Time),
	}
	var initialHubIP net.IP
	if isHost && localIP != nil {
		initialHubIP = localIP
	} else if subnet != nil {
		initialHubIP = firstHostIPv4(subnet)
	}
	it.SetHubMode(isHost, initialHubIP)
	it.voicePriorityPort.Store(48100)
	it.streamBulkPort.Store(48200)

	go it.pumpInner()
	return it
}

// SetHubMode dynamically toggles Star Hub L3 forwarding / broadcast re-fan-out and updates
// the trusted Hub IPv4 address used for relayed broadcast authentication (pass nil in Mesh mode).
func (it *InterceptTUN) SetHubMode(isHub bool, hubIP net.IP) {
	state := &hubModeState{isHub: isHub}
	if hubIP != nil {
		if ip4 := hubIP.To4(); ip4 != nil {
			cp := make(net.IP, 4)
			copy(cp, ip4)
			state.hubIP = cp
		}
	}
	it.hubMode.Store(state)
}

// SetVoicePriorityPort updates the UDP port given strict P0 priority over game and bulk traffic.
func (it *InterceptTUN) SetVoicePriorityPort(port uint16) {
	if port > 0 {
		it.voicePriorityPort.Store(uint32(port))
	}
}

// SetStreamBulkPort updates the UDP port classified into the P2 drop-tail bulk queue (default 48200).
func (it *InterceptTUN) SetStreamBulkPort(port uint16) {
	if port > 0 {
		it.streamBulkPort.Store(uint32(port))
	}
}

// BulkDropped returns the cumulative number of P2 live-stream/bulk packets dropped due to queue saturation.
// Stream ABR monitors this counter to detect local outbound congestion immediately.
func (it *InterceptTUN) BulkDropped() uint64 {
	return it.bulkDropped.Load()
}

// PingVirtualIP sends count encrypted ICMP Echo Requests through the live WireGuard
// tunnel to targetIP and measures end-to-end RTT, jitter, and packet loss.
func (it *InterceptTUN) PingVirtualIP(ctx context.Context, targetIP string, count int, timeout time.Duration) (PingResult, error) {
	dst := net.ParseIP(targetIP).To4()
	if dst == nil {
		return PingResult{}, fmt.Errorf("invalid target IPv4 %q", targetIP)
	}
	if it.localIP == nil {
		return PingResult{}, errors.New("local virtual IP not configured")
	}
	if count <= 0 {
		count = 4
	}
	if timeout <= 0 {
		timeout = 1200 * time.Millisecond
	}
	res := PingResult{
		TargetIP: dst.String(),
		Sent:     count,
	}
	if dst.Equal(it.localIP) {
		res.Received = count
		return res, nil
	}

	samples := make([]time.Duration, 0, count)
	for i := 0; i < count; i++ {
		if ctx.Err() != nil {
			return res, ctx.Err()
		}
		seq := uint16(it.pingSeq.Add(1))
		req, ok := BuildICMPEchoRequest(it.localIP, dst, lanpartyPingID, seq, []byte("lanparty-ping"))
		if !ok {
			return res, errors.New("failed to construct ICMP echo request")
		}

		waitCh := make(chan time.Time, 1)
		it.pingMu.Lock()
		it.pingWaiters[seq] = waitCh
		it.pingMu.Unlock()

		sentAt := time.Now()
		it.enqueueToWG(req)

		timer := time.NewTimer(timeout)
		select {
		case recvAt := <-waitCh:
			if rtt := recvAt.Sub(sentAt); rtt >= 0 {
				samples = append(samples, rtt)
			}
		case <-timer.C:
		case <-it.closed:
			timer.Stop()
			it.removePingWaiter(seq)
			return res, os.ErrClosed
		case <-ctx.Done():
			timer.Stop()
			it.removePingWaiter(seq)
			return res, ctx.Err()
		}
		timer.Stop()
		it.removePingWaiter(seq)

		if i < count-1 {
			gap := time.NewTimer(120 * time.Millisecond)
			select {
			case <-gap.C:
			case <-it.closed:
				gap.Stop()
				return res, os.ErrClosed
			case <-ctx.Done():
				gap.Stop()
				return res, ctx.Err()
			}
		}
	}

	res.Received = len(samples)
	if res.Sent > 0 {
		res.LossPct = float64(res.Sent-res.Received) * 100 / float64(res.Sent)
	}
	if len(samples) > 0 {
		var sum, jitterSum time.Duration
		res.MinRTT = samples[0]
		res.MaxRTT = samples[0]
		for i, rtt := range samples {
			sum += rtt
			if rtt < res.MinRTT {
				res.MinRTT = rtt
			}
			if rtt > res.MaxRTT {
				res.MaxRTT = rtt
			}
			if i > 0 {
				d := rtt - samples[i-1]
				if d < 0 {
					d = -d
				}
				jitterSum += d
			}
		}
		res.AvgRTT = sum / time.Duration(len(samples))
		if len(samples) > 1 {
			res.Jitter = jitterSum / time.Duration(len(samples)-1)
		}
	}
	return res, nil
}

func (it *InterceptTUN) removePingWaiter(seq uint16) {
	it.pingMu.Lock()
	delete(it.pingWaiters, seq)
	it.pingMu.Unlock()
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
		// Match wireguard-go's MaxMessageSize so Linux virtio GSO/large reads never overflow.
		bufs[i] = make([]byte, interceptTunnelOffset+65535)
	}

	for {
		n, err := it.inner.Read(bufs, sizes, interceptTunnelOffset)
		for i := 0; i < n; i++ {
			sz := sizes[i]
			if sz <= 0 {
				continue
			}
			it.handleOutbound(bufs[i][interceptTunnelOffset : interceptTunnelOffset+sz])
		}
		if err != nil {
			if errors.Is(err, tun.ErrTooManySegments) {
				log.Printf("[tunnel] TUN GSO read dropped excess segments: %v", err)
				continue
			}
			select {
			case <-it.closed:
			default:
				it.closeInternal()
			}
			return
		}
	}
}

func (it *InterceptTUN) handleOutbound(raw []byte) {
	action := ClassifyOutbound(raw, it.localIP, it.subnet)
	if action == ActionBroadcastFanout {
		// Only fan out UDP broadcast/multicast game discovery packets (proto 17)
		// to avoid flooding OS IGMP/ICMP control noise over the tunnel.
		if len(raw) >= 28 && raw[9] == 17 {
			it.fanoutBroadcast(raw)
		}
		return
	}
	if len(raw) <= tunPoolBufSize {
		bp := tunPacketPool.Get().(*[]byte)
		dst := (*bp)[:len(raw)]
		copy(dst, raw)
		it.enqueuePacket(tunPacket{data: dst, poolBuf: bp})
		return
	}
	pkt := make([]byte, len(raw))
	copy(pkt, raw)
	it.enqueuePacket(tunPacket{data: pkt})
}

func (it *InterceptTUN) fanoutBroadcast(rawBroadcast []byte) {
	if it.localIP == nil {
		return
	}
	rewritten, ok := RewriteBroadcastSource(rawBroadcast, it.localIP)
	if !ok {
		return
	}
	it.wrapAndSendBroadcast(rewritten, nil)
}

func (it *InterceptTUN) wrapAndSendBroadcast(innerBroadcast []byte, excludeIP net.IP) {
	if it.localIP == nil {
		return
	}
	it.mu.RLock()
	targets := make([]net.IP, 0, len(it.peerIPs))
	for _, ip := range it.peerIPs {
		if excludeIP != nil && ip.Equal(excludeIP) {
			continue
		}
		targets = append(targets, ip)
	}
	it.mu.RUnlock()

	for _, dstIP := range targets {
		if wrapped, ok := WrapBroadcastPacket(it.localIP, dstIP, innerBroadcast); ok {
			it.enqueueToWG(wrapped)
			it.broadcastSent.Add(1)
		}
	}
}

type qosTier uint8

const (
	qosTierGame qosTier = iota
	qosTierHigh
	qosTierBulk
)

func (it *InterceptTUN) classifyQoSTier(pkt []byte) qosTier {
	if len(pkt) < 20 || (pkt[0]>>4) != 4 {
		return qosTierGame
	}
	ihl := int(pkt[0]&0x0F) * 4
	if ihl < 20 || len(pkt) < ihl {
		return qosTierGame
	}
	proto := pkt[9]
	if proto == 1 { // ICMP ping diagnostics
		return qosTierHigh
	}
	if proto == 17 && len(pkt) >= ihl+4 { // UDP (only inspect ports on first/unfragmented packet)
		fragOffset := uint16(pkt[6]&0x1F)<<8 | uint16(pkt[7])
		if fragOffset != 0 {
			return qosTierGame
		}
		srcPort := uint16(pkt[ihl])<<8 | uint16(pkt[ihl+1])
		dstPort := uint16(pkt[ihl+2])<<8 | uint16(pkt[ihl+3])
		vPort := uint16(it.voicePriorityPort.Load())
		if vPort > 0 && (srcPort == vPort || dstPort == vPort) {
			return qosTierHigh
		}
		if dstPort == BroadcastTunnelPort || srcPort == BroadcastTunnelPort {
			return qosTierHigh
		}
		sPort := uint16(it.streamBulkPort.Load())
		if sPort > 0 && (srcPort == sPort || dstPort == sPort) {
			return qosTierBulk
		}
	}
	return qosTierGame
}

func (it *InterceptTUN) enqueueToWG(pkt []byte) {
	it.enqueuePacket(tunPacket{data: pkt})
}

func (it *InterceptTUN) enqueuePacket(pkt tunPacket) {
	tier := it.classifyQoSTier(pkt.data)
	ch := it.toWG
	switch tier {
	case qosTierHigh:
		ch = it.toWGHigh
	case qosTierBulk:
		ch = it.toWGBulk
	}
	select {
	case <-it.closed:
		pkt.release()
	case ch <- pkt:
	default:
		// Drop-tail when queue is saturated to avoid head-of-line blocking real-time traffic.
		if tier == qosTierBulk {
			it.bulkDropped.Add(1)
		}
		pkt.release()
	}
}

func (it *InterceptTUN) File() *os.File { return it.inner.File() }

// Read delivers normal outbound OS packets, encapsulated broadcast fan-out packets,
// and Host user-space L3 forwarded packets to wireguard-go in batches up to BatchSize().
// Strict 3-tier priority: P0 voice/ICMP (toWGHigh) > P1 game (toWG) > P2 live-stream bulk (toWGBulk).
// A bounded per-batch quota keeps P0 from permanently starving P1, while P2 is only drained when
// both P0 and P1 queues are empty.
func (it *InterceptTUN) Read(bufs [][]byte, sizes []int, offset int) (int, error) {
	if len(bufs) == 0 || len(sizes) == 0 {
		return 0, errors.New("intercept tun read buffer too small")
	}
	maxBatch := len(bufs)
	if len(sizes) < maxBatch {
		maxBatch = len(sizes)
	}
	if maxBatch > interceptBatchSize {
		maxBatch = interceptBatchSize
	}

	var (
		first      tunPacket
		highCount  int
		maxHighRun = maxBatch - 1
	)
	if maxHighRun < 1 {
		maxHighRun = 1
	}

	// Fast non-blocking preference: P0 -> P1 -> blocking wait across P0/P1/P2.
	select {
	case <-it.closed:
		return 0, os.ErrClosed
	case first = <-it.toWGHigh:
		highCount = 1
	default:
		select {
		case <-it.closed:
			return 0, os.ErrClosed
		case first = <-it.toWGHigh:
			highCount = 1
		case first = <-it.toWG:
		default:
			select {
			case <-it.closed:
				return 0, os.ErrClosed
			case first = <-it.toWGHigh:
				highCount = 1
			case first = <-it.toWG:
			case first = <-it.toWGBulk:
			}
		}
	}
	if len(bufs[0]) < offset+len(first.data) {
		first.release()
		return 0, errors.New("intercept tun read buffer too small")
	}
	sizes[0] = copy(bufs[0][offset:], first.data)
	first.release()

	count := 1
	for count < maxBatch {
		// Fairness guardrail: if P0 traffic already filled maxHighRun slots,
		// give P1 game traffic a chance to claim the remaining slot(s).
		if highCount >= maxHighRun {
			select {
			case pkt := <-it.toWG:
				if len(bufs[count]) < offset+len(pkt.data) {
					pkt.release()
					return count, nil
				}
				sizes[count] = copy(bufs[count][offset:], pkt.data)
				pkt.release()
				count++
				continue
			default:
			}
		}

		// Strictly drain P0 first, then P1 game, and only pull P2 live-stream bulk when P0 & P1 are empty.
		var (
			pkt  tunPacket
			ok   bool
			high bool
		)
		select {
		case pkt = <-it.toWGHigh:
			ok = true
			high = true
		default:
			select {
			case pkt = <-it.toWGHigh:
				ok = true
				high = true
			case pkt = <-it.toWG:
				ok = true
			default:
				select {
				case pkt = <-it.toWGHigh:
					ok = true
					high = true
				case pkt = <-it.toWG:
					ok = true
				case pkt = <-it.toWGBulk:
					ok = true
				default:
				}
			}
		}
		if !ok {
			return count, nil
		}
		if len(bufs[count]) < offset+len(pkt.data) {
			pkt.release()
			return count, nil
		}
		sizes[count] = copy(bufs[count][offset:], pkt.data)
		pkt.release()
		if high {
			highCount++
		}
		count++
	}
	return count, nil
}

// Write intercepts decrypted packets arriving from wireguard-go:
//   - Unwraps encapsulated broadcast/multicast frames and injects them into the OS TUN.
//   - On the Host Hub, re-fans out validated Guest-originated broadcasts to other Guests.
//   - On the Host Hub, forwards Guest A -> Guest B unicast packets back into wireguard-go.
//   - Passes all other packets directly to the local OS TUN adapter without extra copies.
func (it *InterceptTUN) Write(bufs [][]byte, offset int) (int, error) {
	var deliver [][]byte
	handled := 0

	ensureDeliver := func(prefixIdx int) {
		if deliver == nil {
			deliver = make([][]byte, 0, len(bufs))
			deliver = append(deliver, bufs[:prefixIdx]...)
		}
	}

	var (
		isHub    bool
		curHubIP net.IP
	)
	if st := it.hubMode.Load(); st != nil {
		isHub = st.isHub
		curHubIP = st.hubIP
	}

	for idx, buf := range bufs {
		if len(buf) <= offset {
			ensureDeliver(idx)
			continue
		}
		pkt := buf[offset:]

		// 1. Check for encapsulated LAN broadcast/multicast frame destined to this agent.
		if innerBcast, ok := UnwrapBroadcastPacketWithHub(pkt, it.localIP, curHubIP, it.subnet); ok {
			ensureDeliver(idx)
			out := make([]byte, offset+len(innerBcast))
			copy(out[offset:], innerBcast)
			deliver = append(deliver, out)
			it.broadcastInjected.Add(1)
			// In star topology, non-Hub peers only have a WireGuard tunnel to the Star Hub;
			// re-fan-out validated spoke broadcasts to all other peers so LAN queries/beacons
			// are visible room-wide regardless of which member is currently Hub.
			if isHub && len(innerBcast) >= 16 {
				originIP := net.IP(innerBcast[12:16])
				it.wrapAndSendBroadcast(innerBcast, originIP)
			}
			continue
		}

		// 2. Star Hub user-space L3 forwarding (e.g. 10.10.0.2 -> 10.10.0.3).
		if ClassifyInbound(pkt, it.localIP, it.subnet, isHub) == ActionHostL3Forward {
			ensureDeliver(idx)
			if fwd, ok := DecrementIPv4TTL(pkt); ok {
				it.enqueueToWG(fwd)
				it.hostL3ForwardedCnt.Add(1)
			}
			handled++
			continue
		}

		// 3. Built-in virtual-LAN ping probe (id 0x4C50): auto-reply in user space so
		// connectivity checks work even when Windows Firewall blocks inbound ICMP.
		if icmpType, _, dstIP, id, seq, ok := ParseICMPEcho(pkt); ok && id == lanpartyPingID && it.localIP != nil && dstIP.Equal(it.localIP) {
			if icmpType == 8 {
				ensureDeliver(idx)
				if reply, ok := BuildICMPEchoReply(pkt); ok {
					it.enqueueToWG(reply)
				}
				handled++
				continue
			}
			if icmpType == 0 {
				it.pingMu.Lock()
				ch := it.pingWaiters[seq]
				it.pingMu.Unlock()
				if ch != nil {
					ensureDeliver(idx)
					select {
					case ch <- time.Now():
					default:
					}
					handled++
					continue
				}
			}
		}

		// 3b. In-process virtual UDP sockets (used by Android live-stream engine when OS TUN excludes app).
		if it.deliverLocalUDP(pkt) {
			ensureDeliver(idx)
			handled++
			continue
		}

		// 4. Normal packet destined to local OS.
		if deliver != nil {
			deliver = append(deliver, buf)
		}
	}

	if deliver == nil {
		return it.inner.Write(bufs, offset)
	}
	if len(deliver) == 0 {
		return handled, nil
	}
	n, err := it.inner.Write(deliver, offset)
	return handled + n, err
}

func (it *InterceptTUN) MTU() (int, error) { return it.inner.MTU() }

func (it *InterceptTUN) Name() (string, error) { return it.inner.Name() }

func (it *InterceptTUN) Events() <-chan tun.Event { return it.inner.Events() }

func (it *InterceptTUN) BatchSize() int { return interceptBatchSize }

func (it *InterceptTUN) Close() error {
	it.closeInternal()
	return it.inner.Close()
}

func (it *InterceptTUN) closeInternal() {
	it.once.Do(func() {
		close(it.closed)
		it.closeAllLocalUDP()
	})
}
