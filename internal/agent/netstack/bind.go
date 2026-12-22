package netstack

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
	"golang.zx2c4.com/wireguard/conn"
)

const logicalEndpointPrefix = "peer:"

// PeerStats holds lock-free WireGuard traffic counters for one peer.
type PeerStats struct {
	TxBytes         uint64
	RxBytes         uint64
	TxPackets       uint64
	RxPackets       uint64
	DirectTxPackets uint64
	RelayTxPackets  uint64
	DirectRxPackets uint64
	RelayRxPackets  uint64
}

// FormatPeerEndpoint formats a logical WireGuard endpoint string parsed by MagicBind.
func FormatPeerEndpoint(peerID uint64) string {
	return fmt.Sprintf("%s%d", logicalEndpointPrefix, peerID)
}

// LogicalEndpoint implements wireguard-go's conn.Endpoint using a logical PeerID.
// This decouples WireGuard's peer identity from physical UDP addresses so Phase 2
// path selection (LAN / IPv6 / IPv4 / Relay) cannot be overridden by WG roaming.
type LogicalEndpoint struct {
	PeerID uint64
}

func (e *LogicalEndpoint) ClearSrc() {}

func (e *LogicalEndpoint) SrcToString() string { return "" }

func (e *LogicalEndpoint) DstToString() string {
	return FormatPeerEndpoint(e.PeerID)
}

func (e *LogicalEndpoint) DstToBytes() []byte {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], e.PeerID)
	return b[:]
}

func (e *LogicalEndpoint) DstIP() netip.Addr {
	// Deterministic synthetic ULA IPv6 address derived from PeerID so wireguard-go
	// cookie/ratelimit internals always receive a valid non-zero netip.Addr.
	var b [16]byte
	b[0] = 0xfd
	b[1] = 0x1a
	binary.BigEndian.PutUint64(b[8:], e.PeerID)
	return netip.AddrFrom16(b)
}

func (e *LogicalEndpoint) SrcIP() netip.Addr {
	return netip.Addr{}
}

// PathChangeEvent reports a live transport upgrade or fallback for UI/log badges.
type PathChangeEvent struct {
	PeerID  uint64
	OldKind PathKind
	NewKind PathKind
	Addr    string
	RTT     time.Duration
}

const (
	bindBatchSize = 32
	wgPoolBufSize = 2048
)

var wgPacketPool = sync.Pool{
	New: func() any {
		b := make([]byte, wgPoolBufSize)
		return &b
	},
}

type incomingWG struct {
	ep      conn.Endpoint
	data    []byte
	poolBuf *[]byte
}

func (p incomingWG) release() {
	if p.poolBuf != nil {
		wgPacketPool.Put(p.poolBuf)
	}
}

type echoResult struct {
	fromV6      bool
	src         *net.UDPAddr
	observed    string
	stunTxID    [12]byte
	hasSTUNTxID bool
}

type peerEntry struct {
	peerID         uint64
	state          *PeerPathState
	pinned         []*net.UDPAddr
	candidates     []*net.UDPAddr
	lastNotified   atomic.Uint32
	lastStrategy   protocol.PunchStrategy
	directConn     udpConn
	directRemote   *net.UDPAddr
	directCancel   context.CancelFunc
	punchCancel    context.CancelFunc
	punchSeq       uint64
	symmetricPunch atomic.Bool
	noRelay        atomic.Bool

	txBytes         atomic.Uint64
	rxBytes         atomic.Uint64
	txPackets       atomic.Uint64
	rxPackets       atomic.Uint64
	directTxPackets atomic.Uint64
	relayTxPackets  atomic.Uint64
	directRxPackets atomic.Uint64
	relayRxPackets  atomic.Uint64
}

// MagicBind implements wireguard-go's conn.Bind over DualStackMux with:
//   - Single-socket Echo endpoint reflection (IPv4 NAT + IPv6 RFC 4941 privacy address)
//   - Dual-port Echo NAT classification (Cone / Symmetric-Seq / Symmetric-Rand)
//   - Simultaneous UDP hole punching + symmetric NAT strategies (Port-Predict, Birthday Paradox, Anti-Diagonal)
//   - Happy Eyeballs path preference (LAN > IPv6 4-over-6 > IPv4 NAT > VPS Relay)
//   - Seamless fallback to authenticated VPS Relay when direct paths fail or expire
type MagicBind struct {
	mux *DualStackMux

	dispatchOnce sync.Once

	mu           sync.RWMutex
	localPeerID  uint64
	relayAddr    *net.UDPAddr
	sessionToken uint64
	disablePunch bool
	staleTimeout time.Duration
	onPathChange func(PathChangeEvent)
	voiceHandler PacketHandler

	// Symmetric NAT traversal tuning parameters (zero values use production defaults).
	birthdayOpenerSockets int
	birthdayScannerProbes int
	birthdayWaves         int
	antiDiagWindow        int
	antiDiagPreOpenTTL    int
	listenV4              func() (udpConn, error) // optional override for simulated NAT tests

	peers      map[uint64]*peerEntry
	addrToPeer map[string]uint64

	opened       bool
	closed       bool
	keepaliveCtx context.CancelFunc
	recvCh       chan incomingWG
	closedCh     chan struct{}

	probeMu sync.Mutex
	echoMu  sync.Mutex
	echoCh  chan echoResult

	punchNonceMu sync.Mutex
	punchNonces  map[punchNonceKey]time.Time
	punchSem     chan struct{}

	pathNotifyMu      sync.Mutex
	pathNotifyQ       []pathChangeItem
	pathNotifyRunning bool
}

type pathChangeItem struct {
	cb  func(PathChangeEvent)
	evt PathChangeEvent
}

type punchNonceKey struct {
	peerID uint64
	nonce  uint64
}

const (
	punchNonceTTL               = 20 * time.Second
	punchNoncePruneHigh         = 2048
	punchNonceHardCap           = 4096
	maxPeerCandidates           = 16
	defaultMaxConcurrentPunches = 6
)

// NewMagicBind creates a wireguard-go conn.Bind backed by DualStackMux.
func NewMagicBind(mux *DualStackMux) *MagicBind {
	return &MagicBind{
		mux:                   mux,
		staleTimeout:          DefaultPathStaleTimeout,
		birthdayOpenerSockets: defaultBirthdayOpenerSockets,
		birthdayScannerProbes: defaultBirthdayScannerProbes,
		birthdayWaves:         defaultBirthdayWaves,
		antiDiagWindow:        defaultAntiDiagWindow,
		antiDiagPreOpenTTL:    defaultAntiDiagPreOpenTTL,
		peers:                 make(map[uint64]*peerEntry),
		addrToPeer:            make(map[string]uint64),
		punchNonces:           make(map[punchNonceKey]time.Time),
		punchSem:              make(chan struct{}, defaultMaxConcurrentPunches),
	}
}

func (b *MagicBind) newPunchPing(peerID, senderID uint64) []byte {
	nonce := randomNonce()
	if nonce == 0 {
		nonce = 1
	}
	now := time.Now()
	b.punchNonceMu.Lock()
	if b.punchNonces == nil {
		b.punchNonces = make(map[punchNonceKey]time.Time)
	}
	if len(b.punchNonces) >= punchNoncePruneHigh {
		cutoff := now.Add(-punchNonceTTL)
		for k, ts := range b.punchNonces {
			if ts.Before(cutoff) {
				delete(b.punchNonces, k)
			}
		}
		if len(b.punchNonces) >= punchNonceHardCap {
			// Emergency cap: keep only very recent nonces (last 5s).
			recentCutoff := now.Add(-5 * time.Second)
			for k, ts := range b.punchNonces {
				if ts.Before(recentCutoff) {
					delete(b.punchNonces, k)
				}
			}
		}
	}
	b.punchNonces[punchNonceKey{peerID: peerID, nonce: nonce}] = now
	b.punchNonceMu.Unlock()

	return protocol.EncodePunchFrame(protocol.PunchFrame{
		IsPong:    false,
		Nonce:     nonce,
		SenderID:  senderID,
		Timestamp: now.UnixNano(),
	})
}

func (b *MagicBind) verifyPunchNonce(peerID, nonce uint64, now time.Time) (time.Duration, bool) {
	if peerID == 0 || nonce == 0 {
		return 0, false
	}
	b.punchNonceMu.Lock()
	sent, ok := b.punchNonces[punchNonceKey{peerID: peerID, nonce: nonce}]
	b.punchNonceMu.Unlock()
	if !ok {
		return 0, false
	}
	rtt := now.Sub(sent)
	if rtt < 0 || rtt > punchNonceTTL {
		return 0, false
	}
	return rtt, true
}

// NewRelayBind is an alias for NewMagicBind kept for backwards compatibility.
func NewRelayBind(mux *DualStackMux) *MagicBind {
	return NewMagicBind(mux)
}

// SetBirthdayParams overrides Birthday Paradox socket/probe counts (primarily for tests).
func (b *MagicBind) SetBirthdayParams(openerSockets, scannerProbes, waves int) {
	b.mu.Lock()
	if openerSockets > 0 {
		b.birthdayOpenerSockets = openerSockets
	}
	if scannerProbes > 0 {
		b.birthdayScannerProbes = scannerProbes
	}
	if waves > 0 {
		b.birthdayWaves = waves
	}
	b.mu.Unlock()
}

// SetAntiDiagParams overrides Anti-Diagonal window size and pre-open TTL (primarily for tests).
func (b *MagicBind) SetAntiDiagParams(window, preOpenTTL int) {
	b.mu.Lock()
	if window > 0 {
		b.antiDiagWindow = window
	}
	if preOpenTTL >= 0 {
		b.antiDiagPreOpenTTL = preOpenTTL
	}
	b.mu.Unlock()
}

// SetLocalPeerID sets the local agent's server-assigned PeerID used in PunchPing/Pong frames.
func (b *MagicBind) SetLocalPeerID(peerID uint64) {
	b.mu.Lock()
	b.localPeerID = peerID
	b.mu.Unlock()
}

// SetDisableDirectPunch forces all traffic through VPS Relay (useful for fallback testing).
func (b *MagicBind) SetDisableDirectPunch(disable bool) {
	b.mu.Lock()
	b.disablePunch = disable
	b.mu.Unlock()
}

// SetStaleTimeout overrides the direct path expiration timeout.
func (b *MagicBind) SetStaleTimeout(d time.Duration) {
	if d <= 0 {
		return
	}
	b.mu.Lock()
	b.staleTimeout = d
	for _, pe := range b.peers {
		pe.state.SetStaleTimeout(d)
	}
	b.mu.Unlock()
}

// SetOnPathChange registers a callback invoked whenever a peer's active path changes.
func (b *MagicBind) SetOnPathChange(fn func(PathChangeEvent)) {
	b.mu.Lock()
	b.onPathChange = fn
	b.mu.Unlock()
}

// EnsureDispatch starts the single underlying DualStackMux read loop once.
// Calling this before ProbeEndpoints lets Echo reflection share the exact same UDP sockets
// later used by hole punching and WireGuard traffic.
func (b *MagicBind) EnsureDispatch() {
	b.dispatchOnce.Do(func() {
		b.mux.RunDispatch(context.Background(), b.handlePacket)
	})
}

// ProbeResult captures discovered local/reflexive endpoints together with the
// best reachable relay UDP endpoint (dual-stack IPv4/IPv6 Echo selection).
type ProbeResult struct {
	Endpoints protocol.Endpoints
	BestRelay *net.UDPAddr
	V4Relay   *net.UDPAddr
	V6Relay   *net.UDPAddr
	V4RTT     time.Duration
	V6RTT     time.Duration
}

// ProbeEndpoints discovers the agent's local LAN endpoint and public IPv4/IPv6 reflexive
// endpoints by sending EchoReq packets through the same DualStackMux sockets.
func (b *MagicBind) ProbeEndpoints(ctx context.Context, probeTarget string) protocol.Endpoints {
	return b.ProbeEndpointsWithRelay(ctx, probeTarget).Endpoints
}

// ProbeEndpointsWithRelay discovers local/reflexive endpoints and concurrently measures
// IPv4 and IPv6 UDP reachability to probeTarget to choose the optimal relay address.
func (b *MagicBind) ProbeEndpointsWithRelay(ctx context.Context, probeTarget string) ProbeResult {
	b.probeMu.Lock()
	defer b.probeMu.Unlock()
	return b.probeEndpointsWithRelayLocked(ctx, probeTarget)
}

func (b *MagicBind) probeEndpointsWithRelayLocked(ctx context.Context, probeTarget string) ProbeResult {
	b.EnsureDispatch()

	var result ProbeResult
	if v4 := b.mux.V4LocalAddr(); v4 != nil {
		if b.mux.uplink.V4ProxyTUN && b.mux.uplink.V4IP != nil && isUsableLANIPv4(b.mux.uplink.V4IP) {
			result.Endpoints.LAN = net.JoinHostPort(b.mux.uplink.V4IP.To4().String(), strconv.Itoa(v4.Port))
		} else {
			result.Endpoints.LAN = DiscoverLANAddr(v4.Port)
		}
	}
	if probeTarget == "" {
		return result
	}

	echoCh := make(chan echoResult, 8)
	b.echoMu.Lock()
	b.echoCh = echoCh
	b.echoMu.Unlock()
	defer func() {
		b.echoMu.Lock()
		if b.echoCh == echoCh {
			b.echoCh = nil
		}
		b.echoMu.Unlock()
	}()

	var v4Target, v6Target *net.UDPAddr
	if a, err := resolveUDPAddrForUplink(ctx, "udp4", probeTarget, b.mux.uplink); err == nil && b.mux.V4LocalAddr() != nil {
		v4Target = a
		result.V4Relay = a
	}
	if a, err := resolveUDPAddrForUplink(ctx, "udp6", probeTarget, b.mux.uplink); err == nil && b.mux.V6LocalAddr() != nil {
		v6Target = a
		result.V6Relay = a
	}

	wantV4 := v4Target != nil
	wantV6 := v6Target != nil
	if !wantV4 && !wantV6 {
		return result
	}

	var sentV4, sentV6 time.Time
	echoPkt := []byte{protocol.CustomMagic, protocol.FrameEchoReq}
	sendProbes := func() {
		now := time.Now()
		if wantV4 && result.Endpoints.V4 == "" {
			if sentV4.IsZero() {
				sentV4 = now
			}
			_ = b.mux.SendTo(v4Target, echoPkt)
		}
		if wantV6 && result.Endpoints.V6 == "" {
			if sentV6.IsZero() {
				sentV6 = now
			}
			_ = b.mux.SendTo(v6Target, echoPkt)
		}
	}

	sendProbes()
	retryTicker := time.NewTicker(200 * time.Millisecond)
	defer retryTicker.Stop()

	timer := time.NewTimer(750 * time.Millisecond)
	defer timer.Stop()

	finalize := func() ProbeResult {
		echoHasV6 := result.Endpoints.V6 != ""
		if !echoHasV6 {
			v6Local := b.mux.V6LocalAddr()
			isLoopbackOnly := v4Target != nil && v4Target.IP.IsLoopback() && v6Target == nil
			if v6Local != nil && v6Local.Port > 0 && !isLoopbackOnly {
				if v6Local.IP != nil && isUsableGlobalIPv6(v6Local.IP) {
					result.Endpoints.V6 = net.JoinHostPort(v6Local.IP.String(), strconv.Itoa(v6Local.Port))
				} else if localV6 := discoverGlobalIPv6AddrFn(v6Local.Port); localV6 != "" {
					result.Endpoints.V6 = localV6
				}
			}
		}
		result.BestRelay = selectBestRelayAddr(
			v4Target, v6Target,
			result.V4RTT, result.V6RTT,
			result.Endpoints.V4 != "", echoHasV6,
		)
		return result
	}

	retriedWithoutV4Bypass := false
	for {
		if (!wantV4 || result.Endpoints.V4 != "") && (!wantV6 || result.Endpoints.V6 != "") {
			return finalize()
		}
		select {
		case <-ctx.Done():
			return finalize()
		case <-timer.C:
			// If IPv4 Echo timed out while bypassing a proxy TUN, fall back once to the OS
			// default route so relays only reachable via proxy still work cleanly.
			if wantV4 && result.Endpoints.V4 == "" && !retriedWithoutV4Bypass && b.mux.HasV4InterfaceBypass() {
				retriedWithoutV4Bypass = true
				_ = b.mux.ClearV4InterfaceBypass()
				sentV4 = time.Time{}
				sendProbes()
				timer.Reset(750 * time.Millisecond)
				continue
			}
			return finalize()
		case <-retryTicker.C:
			sendProbes()
		case res := <-echoCh:
			now := time.Now()
			if res.fromV6 {
				if v6Target == nil || !sameUDPAddr(res.src, v6Target) {
					continue
				}
				if result.Endpoints.V6 == "" {
					result.Endpoints.V6 = res.observed
					if !sentV6.IsZero() {
						result.V6RTT = now.Sub(sentV6)
					}
				}
			} else {
				if v4Target == nil || !sameUDPAddr(res.src, v4Target) {
					continue
				}
				if result.Endpoints.V4 == "" {
					result.Endpoints.V4 = res.observed
					if !sentV4.IsZero() {
						result.V4RTT = now.Sub(sentV4)
					}
				}
			}
		}
	}
}

// ProbeEndpointsWithEcho2 runs ProbeEndpointsWithRelay against relayTarget and, when
// echo2Target is provided and IPv4 succeeded, immediately sends a follow-up EchoReq on
// the exact same udp4 socket to echo2Target to classify IPv4 NAT behavior (Public vs
// Cone vs Symmetric-Seq with stride vs Symmetric-Rand) and refresh Endpoints.V4 to the latest port.
func (b *MagicBind) ProbeEndpointsWithEcho2(ctx context.Context, relayTarget, echo2Target string) ProbeResult {
	b.probeMu.Lock()
	defer b.probeMu.Unlock()

	result := b.probeEndpointsWithRelayLocked(ctx, relayTarget)
	v4Local := b.mux.V4LocalAddr()
	if result.Endpoints.V4 == "" || v4Local == nil {
		return result
	}

	p1Addr, err := ParseUDPAddr(result.Endpoints.V4)
	if err != nil || p1Addr.Port <= 0 {
		return result
	}
	if IsDirectPublicIPv4(v4Local.IP, uint16(v4Local.Port), p1Addr) {
		result.Endpoints.NATType = protocol.NATPublic
		result.Endpoints.PortStride = 0
		return result
	}

	echoCh := make(chan echoResult, 8)
	b.echoMu.Lock()
	b.echoCh = echoCh
	b.echoMu.Unlock()
	defer func() {
		b.echoMu.Lock()
		if b.echoCh == echoCh {
			b.echoCh = nil
		}
		b.echoMu.Unlock()
	}()

	// 1. Primary path: probe server's secondary Echo2 port (UDP 3479) on the exact same udp4 socket.
	if echo2Target != "" {
		if echo2Addr, err := resolveUDPAddrForUplink(ctx, "udp4", echo2Target, b.mux.uplink); err == nil &&
			!(result.V4Relay != nil && result.V4Relay.IP.Equal(echo2Addr.IP) && result.V4Relay.Port == echo2Addr.Port) {
			echoPkt := []byte{protocol.CustomMagic, protocol.FrameEchoReq}
			_ = b.mux.SendTo(echo2Addr, echoPkt)

			retryTicker := time.NewTicker(150 * time.Millisecond)
			timer := time.NewTimer(600 * time.Millisecond)
			doneEcho2 := false
			for !doneEcho2 {
				select {
				case <-ctx.Done():
					retryTicker.Stop()
					timer.Stop()
					return result
				case <-timer.C:
					doneEcho2 = true
				case <-retryTicker.C:
					_ = b.mux.SendTo(echo2Addr, echoPkt)
				case res := <-echoCh:
					if res.fromV6 || !sameUDPAddr(res.src, echo2Addr) {
						continue
					}
					p2Addr, err := ParseUDPAddr(res.observed)
					if err != nil || p2Addr.Port <= 0 {
						continue
					}
					retryTicker.Stop()
					timer.Stop()
					natType, stride := ClassifyNAT(uint16(p1Addr.Port), uint16(p2Addr.Port))
					result.Endpoints.NATType = natType
					result.Endpoints.PortStride = stride
					// Update V4 to the most recently observed port so symmetric port prediction
					// starts from the latest allocated port immediately prior to punching.
					result.Endpoints.V4 = res.observed
					return result
				}
			}
			retryTicker.Stop()
			timer.Stop()
		}
	}

	// 2. Fallback: when server Echo2 is unavailable or blocked, probe public RFC 5389 STUN servers
	// from this exact same udp4 socket. Prefer two consecutive responsive STUN servers (with zero
	// failed probes in between) so failed Echo2/STUN probes do not skew sequential NAT stride.
	if result.V4Relay != nil && !result.V4Relay.IP.IsLoopback() {
		stunTargets := resolveSTUNTargetsParallel(ctx, defaultFallbackSTUNServers, result.V4Relay.IP, b.mux.uplink)
		var firstSTUN *net.UDPAddr
		var firstSTUNObs string
		for _, stunAddr := range stunTargets {
			if ctx.Err() != nil {
				return result
			}
			req, txID := buildSTUNBindingRequest()
			if err := b.mux.SendTo(stunAddr, req); err != nil {
				firstSTUN = nil
				continue
			}
			timer := time.NewTimer(stunPerServerTimeout)
			var gotAddr *net.UDPAddr
			var gotObs string
			doneWait := false
			for !doneWait {
				select {
				case <-ctx.Done():
					timer.Stop()
					return result
				case <-timer.C:
					doneWait = true
				case res := <-echoCh:
					if res.fromV6 || !sameUDPAddr(res.src, stunAddr) || !res.hasSTUNTxID || res.stunTxID != txID {
						continue
					}
					p2Addr, err := ParseUDPAddr(res.observed)
					if err != nil || p2Addr.Port <= 0 {
						continue
					}
					gotAddr = p2Addr
					gotObs = res.observed
					doneWait = true
				}
			}
			timer.Stop()
			if gotAddr == nil {
				// A timed-out destination still allocates a port on sequential symmetric NAT;
				// reset firstSTUN so we only compute stride across two consecutive responses.
				firstSTUN = nil
				continue
			}
			if firstSTUN == nil {
				firstSTUN = gotAddr
				firstSTUNObs = gotObs
				continue
			}
			natType, stride := ClassifyNAT(uint16(firstSTUN.Port), uint16(gotAddr.Port))
			result.Endpoints.NATType = natType
			result.Endpoints.PortStride = stride
			result.Endpoints.V4 = gotObs
			return result
		}
		if firstSTUN != nil {
			natType, stride := ClassifyNAT(uint16(p1Addr.Port), uint16(firstSTUN.Port))
			result.Endpoints.NATType = natType
			result.Endpoints.PortStride = stride
			result.Endpoints.V4 = firstSTUNObs
			return result
		}
	}

	return result
}

// ResolveBestRelay resolves relayTarget across IPv4 and IPv6. When both address families
// are available, it probes Echo reachability and selects the healthiest family.
func (b *MagicBind) ResolveBestRelay(ctx context.Context, relayTarget string) (*net.UDPAddr, error) {
	if relayTarget == "" {
		return nil, errors.New("empty relay address")
	}
	var v4Target, v6Target *net.UDPAddr
	if a, err := resolveUDPAddrForUplink(ctx, "udp4", relayTarget, b.mux.uplink); err == nil && b.mux.V4LocalAddr() != nil {
		v4Target = a
	}
	if a, err := resolveUDPAddrForUplink(ctx, "udp6", relayTarget, b.mux.uplink); err == nil && b.mux.V6LocalAddr() != nil {
		v6Target = a
	}
	if v4Target != nil && v6Target != nil {
		res := b.ProbeEndpointsWithRelay(ctx, relayTarget)
		if res.BestRelay != nil {
			return res.BestRelay, nil
		}
		return v6Target, nil
	}
	if v6Target != nil {
		return v6Target, nil
	}
	if v4Target != nil {
		return v4Target, nil
	}
	return net.ResolveUDPAddr("udp", relayTarget)
}

const ipv6RelayPreferenceBonus = 15 * time.Millisecond

func selectBestRelayAddr(v4Addr, v6Addr *net.UDPAddr, v4RTT, v6RTT time.Duration, hasV4, hasV6 bool) *net.UDPAddr {
	switch {
	case hasV6 && !hasV4:
		return v6Addr
	case hasV4 && !hasV6:
		return v4Addr
	case hasV4 && hasV6:
		// Prefer IPv6 unless IPv4 is noticeably faster by more than 15ms.
		if v4RTT > 0 && v6RTT > 0 && v4RTT+ipv6RelayPreferenceBonus < v6RTT {
			return v4Addr
		}
		return v6Addr
	case v4Addr != nil:
		return v4Addr
	default:
		return v6Addr
	}
}

// SetRelay configures the relay server UDP address and session token, immediately sending
// an empty relay bind frame so the server learns this agent's public UDP address.
func (b *MagicBind) SetRelay(relayAddr *net.UDPAddr, sessionToken uint64) error {
	now := time.Now()
	b.mu.Lock()
	b.relayAddr = relayAddr
	b.sessionToken = sessionToken
	for _, pe := range b.peers {
		if !pe.noRelay.Load() {
			pe.state.SetRelayFallback(relayAddr, now)
		}
	}
	b.mu.Unlock()

	return b.SendRelayKeepalive()
}

// RegisterPeer registers or updates a logical remote peer and its direct candidate addresses.
func (b *MagicBind) RegisterPeer(peerID uint64, wgPubKey string, candidates []string) {
	b.registerPeerInternal(peerID, wgPubKey, candidates, false, false)
}

// RegisterPeerWithNoRelay atomically registers or updates a peer while enforcing its noRelay flag
// before the peer ever becomes visible to Send/SetRelayFallback.
func (b *MagicBind) RegisterPeerWithNoRelay(peerID uint64, wgPubKey string, candidates []string, noRelay bool) {
	b.registerPeerInternal(peerID, wgPubKey, candidates, true, noRelay)
}

// UpdateExistingPeerCandidates updates candidates for an already-registered peer without
// recreating a deleted peer (used by noRelay shortcut punch plans).
func (b *MagicBind) UpdateExistingPeerCandidates(peerID uint64, candidates []string, enforceNoRelay bool) bool {
	now := time.Now()
	parsed := parseCandidates(candidates)

	b.mu.Lock()
	pe, ok := b.peers[peerID]
	if !ok {
		b.mu.Unlock()
		return false
	}
	if enforceNoRelay {
		pe.noRelay.Store(true)
		pe.state.ClearRelayFallback(now)
	}
	if len(parsed) > 0 {
		pe.pinned = appendCappedUDPAddrs(nil, parsed, maxPeerCandidates/2)
		var keep []*net.UDPAddr
		if active := pe.state.CurrentPathAt(now); active != nil && active.Kind.IsDirect() && active.Addr != nil {
			keep = append(keep, active.Addr)
		}
		if pe.directRemote != nil {
			keep = append(keep, pe.directRemote)
		}
		pe.candidates = appendCappedUDPAddrs(keep, parsed, maxPeerCandidates)
		b.syncPeerAddrIndexLocked(peerID, pe)
	}
	b.mu.Unlock()
	return true
}

func (b *MagicBind) registerPeerInternal(peerID uint64, wgPubKey string, candidates []string, setNoRelay bool, noRelay bool) {
	now := time.Now()
	parsed := parseCandidates(candidates)

	b.mu.Lock()
	pe, ok := b.peers[peerID]
	if !ok {
		st := NewPeerPathState(peerID, wgPubKey)
		st.SetStaleTimeout(b.staleTimeout)
		pe = &peerEntry{
			peerID: peerID,
			state:  st,
		}
		if setNoRelay {
			pe.noRelay.Store(noRelay)
		}
		b.peers[peerID] = pe
	} else if setNoRelay {
		pe.noRelay.Store(noRelay)
	}
	if pe.noRelay.Load() {
		pe.state.ClearRelayFallback(now)
	} else if b.relayAddr != nil {
		pe.state.SetRelayFallback(b.relayAddr, now)
	}
	if len(parsed) > 0 {
		// Replace stale server-advertised candidates while preserving any currently
		// active direct path or promoted Birthday socket so live traffic stays intact.
		pe.pinned = appendCappedUDPAddrs(nil, parsed, maxPeerCandidates/2)
		var keep []*net.UDPAddr
		if active := pe.state.CurrentPathAt(now); active != nil && active.Kind.IsDirect() && active.Addr != nil {
			keep = append(keep, active.Addr)
		}
		if pe.directRemote != nil {
			keep = append(keep, pe.directRemote)
		}
		pe.candidates = appendCappedUDPAddrs(keep, parsed, maxPeerCandidates)
		b.syncPeerAddrIndexLocked(peerID, pe)
	}
	b.mu.Unlock()
}

// SetPeerNoRelay prevents MagicBind from falling back to VPS Relay for peerID.
// Used by on-demand Guest<->Guest shortcuts so bulk traffic never leaks onto VPS Relay.
func (b *MagicBind) SetPeerNoRelay(peerID uint64, noRelay bool) {
	b.mu.Lock()
	pe, ok := b.peers[peerID]
	if ok {
		pe.noRelay.Store(noRelay)
		if noRelay {
			pe.state.ClearRelayFallback(time.Now())
		} else if b.relayAddr != nil {
			pe.state.SetRelayFallback(b.relayAddr, time.Now())
		}
	}
	b.mu.Unlock()
}

// SetVoiceHandler registers a callback to receive PacketVoiceData, PacketVoicePing, and PacketVoicePong
// arriving on the shared dual-stack UDP socket.
func (b *MagicBind) SetVoiceHandler(fn PacketHandler) {
	b.mu.Lock()
	b.voiceHandler = fn
	b.mu.Unlock()
}

// RelayUDPAddr returns the currently configured VPS relay UDP address.
func (b *MagicBind) RelayUDPAddr() *net.UDPAddr {
	b.mu.RLock()
	addr := cloneUDPAddr(b.relayAddr)
	b.mu.RUnlock()
	return addr
}

// SessionToken returns the currently configured relay session token.
func (b *MagicBind) SessionToken() uint64 {
	b.mu.RLock()
	tok := b.sessionToken
	b.mu.RUnlock()
	return tok
}

// SendRawToRelay transmits a pre-encoded custom frame (e.g. FrameVoiceData or FrameVoicePing)
// directly to the active VPS relay address over the shared DualStackMux.
func (b *MagicBind) SendRawToRelay(frame []byte) error {
	b.mu.RLock()
	relayAddr := b.relayAddr
	b.mu.RUnlock()
	if relayAddr == nil {
		return errors.New("relay not configured")
	}
	return b.mux.SendTo(relayAddr, frame)
}

// RemovePeer cleans up path tracking, dedicated sockets, and address mappings for a disconnected peer.
func (b *MagicBind) RemovePeer(peerID uint64) {
	b.mu.Lock()
	pe := b.peers[peerID]
	var (
		dc          udpConn
		cancel      context.CancelFunc
		punchCancel context.CancelFunc
	)
	if pe != nil {
		dc = pe.directConn
		cancel = pe.directCancel
		punchCancel = pe.punchCancel
		pe.directConn = nil
		pe.directRemote = nil
		pe.directCancel = nil
		pe.punchCancel = nil
		pe.symmetricPunch.Store(false)
	}
	delete(b.peers, peerID)
	for k, v := range b.addrToPeer {
		if v == peerID {
			delete(b.addrToPeer, k)
		}
	}
	b.mu.Unlock()

	if punchCancel != nil {
		punchCancel()
	}
	if cancel != nil {
		cancel()
	}
	if dc != nil {
		_ = dc.Close()
	}
}

// PeerPath returns the active transport candidate for the specified peer.
func (b *MagicBind) PeerPath(peerID uint64) *Candidate {
	b.mu.RLock()
	pe := b.peers[peerID]
	b.mu.RUnlock()
	if pe == nil {
		return nil
	}
	return pe.state.CurrentPath()
}

// AllPeerPaths returns a snapshot of the active transport candidate for every registered peer.
func (b *MagicBind) AllPeerPaths() map[uint64]Candidate {
	b.mu.RLock()
	entries := make([]*peerEntry, 0, len(b.peers))
	for _, pe := range b.peers {
		entries = append(entries, pe)
	}
	b.mu.RUnlock()

	out := make(map[uint64]Candidate, len(entries))
	for _, pe := range entries {
		if active := pe.state.CurrentPath(); active != nil {
			out[pe.peerID] = *active
		}
	}
	return out
}

// AllPeerStrategies returns the most recent non-standard symmetric punch strategy
// negotiated for each registered peer (for UI telemetry).
func (b *MagicBind) AllPeerStrategies() map[uint64]protocol.PunchStrategy {
	b.mu.RLock()
	defer b.mu.RUnlock()
	out := make(map[uint64]protocol.PunchStrategy, len(b.peers))
	for pid, pe := range b.peers {
		if pe.lastStrategy != protocol.PunchStandard {
			out[pid] = pe.lastStrategy
		}
	}
	return out
}

// AllPeerStats returns a snapshot of per-peer WireGuard TX/RX byte and packet counters.
func (b *MagicBind) AllPeerStats() map[uint64]PeerStats {
	b.mu.RLock()
	defer b.mu.RUnlock()
	out := make(map[uint64]PeerStats, len(b.peers))
	for pid, pe := range b.peers {
		out[pid] = PeerStats{
			TxBytes:         pe.txBytes.Load(),
			RxBytes:         pe.rxBytes.Load(),
			TxPackets:       pe.txPackets.Load(),
			RxPackets:       pe.rxPackets.Load(),
			DirectTxPackets: pe.directTxPackets.Load(),
			RelayTxPackets:  pe.relayTxPackets.Load(),
			DirectRxPackets: pe.directRxPackets.Load(),
			RelayRxPackets:  pe.relayRxPackets.Load(),
		}
	}
	return out
}

// InvalidatePeerDirect forces a peer to drop its cached direct paths and fall back to Relay.
func (b *MagicBind) InvalidatePeerDirect(peerID uint64) {
	b.mu.Lock()
	pe := b.peers[peerID]
	var (
		dc     udpConn
		cancel context.CancelFunc
	)
	if pe != nil {
		dc = pe.directConn
		cancel = pe.directCancel
		pe.directConn = nil
		pe.directRemote = nil
		pe.directCancel = nil
	}
	b.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if dc != nil {
		_ = dc.Close()
	}
	if pe == nil {
		return
	}
	active := pe.state.InvalidateDirect(time.Now())
	b.maybeNotifyPathChange(pe, active)
}

// StartPunch initiates simultaneous UDP hole punching toward a peer's candidate addresses.
func (b *MagicBind) StartPunch(ctx context.Context, peerID uint64, candidates []string, startAtMs int64) {
	b.StartPunchWithPlan(ctx, PunchPlan{
		PeerID:     peerID,
		Candidates: candidates,
		StartAtMs:  startAtMs,
		Strategy:   protocol.PunchStandard,
	})
}

// SendRelayKeepalive sends an authenticated empty RelayFrame to register or refresh
// this agent's reflexive UDP address on the relay server.
func (b *MagicBind) SendRelayKeepalive() error {
	b.mu.RLock()
	addr := b.relayAddr
	token := b.sessionToken
	b.mu.RUnlock()

	if addr == nil || token == 0 {
		return nil
	}
	frame := protocol.EncodeRelayFrame(protocol.RelayFrame{
		SessionToken: token,
		TargetPeerID: 0,
		Payload:      nil,
	})
	return b.mux.SendTo(addr, frame)
}

// Open activates the receive pipeline for wireguard-go.
// Note: wireguard-go may call Close()+Open() multiple times during IpcSet / EventUp,
// so the underlying UDP socket read loop is started once and always delivers to the
// currently active receive channel.
func (b *MagicBind) Open(_ uint16) ([]conn.ReceiveFunc, uint16, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.opened {
		return nil, 0, conn.ErrBindAlreadyOpen
	}

	ctx, cancel := context.WithCancel(context.Background())
	b.keepaliveCtx = cancel
	b.recvCh = make(chan incomingWG, 256)
	b.closedCh = make(chan struct{})
	b.opened = true
	b.closed = false

	recvCh := b.recvCh
	closedCh := b.closedCh

	b.EnsureDispatch()

	// Background loop:
	// 1. Refreshes VPS relay mapping every 10s so fallback stays instant.
	// 2. Probes direct peer paths every 4s to keep NAT/firewall pinholes open,
	//    update RTT, upgrade from Relay -> Direct, and detect stale direct paths.
	go func() {
		relayTicker := time.NewTicker(10 * time.Second)
		probeTicker := time.NewTicker(4 * time.Second)
		defer relayTicker.Stop()
		defer probeTicker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-relayTicker.C:
				_ = b.SendRelayKeepalive()
			case <-probeTicker.C:
				b.probeAllPeers()
			}
		}
	}()

	var port uint16
	if v4 := b.mux.V4LocalAddr(); v4 != nil {
		port = uint16(v4.Port)
	} else if v6 := b.mux.V6LocalAddr(); v6 != nil {
		port = uint16(v6.Port)
	}

	fn := func(packets [][]byte, sizes []int, eps []conn.Endpoint) (int, error) {
		if len(packets) == 0 {
			return 0, nil
		}
		maxBatch := len(packets)
		if len(sizes) < maxBatch {
			maxBatch = len(sizes)
		}
		if len(eps) < maxBatch {
			maxBatch = len(eps)
		}
		if maxBatch > bindBatchSize {
			maxBatch = bindBatchSize
		}

		select {
		case <-closedCh:
			return 0, net.ErrClosed
		case item := <-recvCh:
			sizes[0] = copy(packets[0], item.data)
			eps[0] = item.ep
			item.release()
		}

		count := 1
		for count < maxBatch {
			select {
			case item := <-recvCh:
				sizes[count] = copy(packets[count], item.data)
				eps[count] = item.ep
				item.release()
				count++
			default:
				return count, nil
			}
		}
		return count, nil
	}
	return []conn.ReceiveFunc{fn}, port, nil
}

func (b *MagicBind) handlePacket(kind protocol.PacketKind, src *net.UDPAddr, payload []byte) {
	switch kind {
	case protocol.PacketEchoResp:
		if len(payload) <= 2 {
			return
		}
		observed := string(payload[2:])
		b.echoMu.Lock()
		ch := b.echoCh
		b.echoMu.Unlock()
		if ch != nil {
			select {
			case ch <- echoResult{
				fromV6:   src != nil && src.IP.To4() == nil,
				src:      cloneUDPAddr(src),
				observed: observed,
			}:
			default:
			}
		}

	case protocol.PacketSTUN:
		b.echoMu.Lock()
		ch := b.echoCh
		b.echoMu.Unlock()
		if ch == nil || len(payload) < stunHeaderSize {
			return
		}
		ap, err := parseSTUNBindingResponse(payload, nil)
		if err != nil || !ap.IsValid() {
			return
		}
		var txID [12]byte
		copy(txID[:], payload[8:20])
		select {
		case ch <- echoResult{
			fromV6:      src != nil && src.IP.To4() == nil,
			src:         cloneUDPAddr(src),
			observed:    ap.String(),
			stunTxID:    txID,
			hasSTUNTxID: true,
		}:
		default:
		}

	case protocol.PacketPunchPing:
		b.handlePunchPing(src, payload)

	case protocol.PacketPunchPong:
		b.handlePunchPong(src, payload)

	case protocol.PacketWireGuard:
		b.handleDirectWireGuard(src, payload)

	case protocol.PacketRelayData:
		b.handleRelayedWireGuard(payload)

	case protocol.PacketVoiceData, protocol.PacketVoicePing, protocol.PacketVoicePong:
		b.mu.RLock()
		vh := b.voiceHandler
		b.mu.RUnlock()
		if vh != nil {
			vh(kind, src, payload)
		}
	}
}

func (b *MagicBind) handlePunchPing(src *net.UDPAddr, payload []byte) {
	b.mu.RLock()
	disabled := b.disablePunch
	localID := b.localPeerID
	b.mu.RUnlock()
	if disabled || src == nil || localID == 0 {
		return
	}

	frame, err := protocol.DecodePunchFrame(payload)
	if err != nil || frame.SenderID == 0 || frame.SenderID == localID {
		return
	}

	b.mu.Lock()
	pe, ok := b.peers[frame.SenderID]
	needReciprocalPing := false
	allowSrc := false
	if ok {
		// Prevent another room member from hijacking pe's WireGuard path by spoofing frame.SenderID
		// from an address already belonging to another peer or an IP unrelated to server-advertised candidates.
		ownerID, owned := b.addrToPeer[src.String()]
		if !owned || ownerID == frame.SenderID {
			if len(pe.pinned) == 0 {
				allowSrc = true
			} else {
				for _, pinned := range pe.pinned {
					if pinned != nil && pinned.IP != nil && pinned.IP.Equal(src.IP) {
						allowSrc = true
						break
					}
				}
			}
		}
		if allowSrc {
			active := pe.state.CurrentPath()
			b.appendPeerCandidatesLocked(pe, []*net.UDPAddr{cloneUDPAddr(src)}, maxPeerCandidates)
			b.syncPeerAddrIndexLocked(frame.SenderID, pe)
			needReciprocalPing = active == nil || active.Kind == PathRelay
		}
	}
	b.mu.Unlock()

	if !ok || !allowSrc {
		// Ignore punch packets from unknown peers or spoofed source IPs.
		return
	}

	pong := protocol.EncodePunchFrame(protocol.PunchFrame{
		IsPong:    true,
		Nonce:     frame.Nonce,
		SenderID:  localID,
		Timestamp: frame.Timestamp,
	})
	_ = b.sendToPeerDirect(pe, src, pong)

	if needReciprocalPing {
		ping := b.newPunchPing(frame.SenderID, localID)
		_ = b.sendToPeerDirect(pe, src, ping)
	}
}

func (b *MagicBind) handlePunchPong(src *net.UDPAddr, payload []byte) {
	b.mu.RLock()
	disabled := b.disablePunch
	localID := b.localPeerID
	b.mu.RUnlock()
	if disabled || src == nil {
		return
	}

	frame, err := protocol.DecodePunchFrame(payload)
	if err != nil || frame.SenderID == 0 || frame.SenderID == localID {
		return
	}

	now := time.Now()
	rtt, okNonce := b.verifyPunchNonce(frame.SenderID, frame.Nonce, now)
	if !okNonce {
		return
	}

	kind := ClassifyDirectAddr(src)
	if !kind.IsDirect() {
		return
	}

	b.mu.Lock()
	pe, ok := b.peers[frame.SenderID]
	var active *Candidate
	if ok {
		active = pe.state.UpdateCandidate(kind, src, rtt, now)
		b.appendPeerCandidatesLocked(pe, []*net.UDPAddr{cloneUDPAddr(src)}, maxPeerCandidates)
		b.syncPeerAddrIndexLocked(frame.SenderID, pe)
	}
	b.mu.Unlock()

	if !ok {
		return
	}

	b.maybeNotifyPathChange(pe, active)
}

func (b *MagicBind) handleDirectWireGuard(src *net.UDPAddr, payload []byte) {
	if src == nil {
		return
	}
	b.mu.RLock()
	disabled := b.disablePunch
	peerID, ok := b.addrToPeer[src.String()]
	pe := b.peers[peerID]
	b.mu.RUnlock()

	if disabled || !ok || pe == nil {
		return
	}

	// Refresh direct path liveness whenever real WireGuard data arrives directly
	// without feeding synthetic duplicate RTT samples into the jitter estimator.
	if kind := ClassifyDirectAddr(src); kind.IsDirect() {
		active := pe.state.TouchCandidate(kind, src, time.Now())
		b.maybeNotifyPathChange(pe, active)
	}

	pe.rxBytes.Add(uint64(len(payload)))
	pe.rxPackets.Add(1)
	pe.directRxPackets.Add(1)
	b.deliverWG(peerID, payload)
}

func (b *MagicBind) handleRelayedWireGuard(payload []byte) {
	frame, err := protocol.DecodeRelayFrame(payload)
	if err != nil || len(frame.Payload) == 0 {
		return
	}
	if protocol.ClassifyPacket(frame.Payload) != protocol.PacketWireGuard {
		return
	}
	b.mu.RLock()
	pe := b.peers[frame.TargetPeerID]
	b.mu.RUnlock()
	if pe == nil || pe.noRelay.Load() {
		return
	}
	pe.rxBytes.Add(uint64(len(frame.Payload)))
	pe.rxPackets.Add(1)
	pe.relayRxPackets.Add(1)
	b.deliverWG(frame.TargetPeerID, frame.Payload)
}

func (b *MagicBind) deliverWG(peerID uint64, wgBytes []byte) {
	b.mu.RLock()
	opened := b.opened
	recvCh := b.recvCh
	b.mu.RUnlock()

	if !opened || recvCh == nil {
		return
	}

	var item incomingWG
	item.ep = &LogicalEndpoint{PeerID: peerID}
	if len(wgBytes) <= wgPoolBufSize {
		bp := wgPacketPool.Get().(*[]byte)
		dst := (*bp)[:len(wgBytes)]
		copy(dst, wgBytes)
		item.data = dst
		item.poolBuf = bp
	} else {
		cp := make([]byte, len(wgBytes))
		copy(cp, wgBytes)
		item.data = cp
	}

	select {
	case recvCh <- item:
	default:
		// Drop if receive queue is saturated; WireGuard/game protocols handle UDP loss.
		item.release()
	}
}

// promoteDirectConn attaches a winning Birthday Paradox ephemeral UDP socket to peerID,
// starts dispatching its incoming packets through handlePacket, and upgrades the peer's path.
func (b *MagicBind) promoteDirectConn(peerID uint64, uc udpConn, remote *net.UDPAddr, rtt time.Duration) bool {
	if uc == nil || remote == nil {
		return false
	}
	kind := ClassifyDirectAddr(remote)
	if !kind.IsDirect() {
		return false
	}
	if rawConn, ok := uc.(*net.UDPConn); ok {
		_ = rawConn.SetReadBuffer(clientUDPSocketBufBytes)
		_ = rawConn.SetWriteBuffer(clientUDPSocketBufBytes)
	}

	dCtx, dCancel := context.WithCancel(context.Background())

	b.mu.Lock()
	pe, ok := b.peers[peerID]
	if !ok || b.disablePunch || b.closed {
		b.mu.Unlock()
		dCancel()
		return false
	}
	// Update PeerPathState BEFORE exposing directConn so concurrent maybeNotifyPathChange
	// calls cannot observe an expired prior path and close the newly promoted socket.
	active := pe.state.UpdateCandidate(kind, remote, rtt, time.Now())
	oldConn := pe.directConn
	oldCancel := pe.directCancel
	pe.directConn = uc
	pe.directRemote = cloneUDPAddr(remote)
	pe.directCancel = dCancel
	b.appendPeerCandidatesLocked(pe, []*net.UDPAddr{cloneUDPAddr(remote)}, maxPeerCandidates)
	b.syncPeerAddrIndexLocked(peerID, pe)
	b.mu.Unlock()

	if oldCancel != nil {
		oldCancel()
	}
	if oldConn != nil {
		_ = oldConn.Close()
	}

	go dispatchLoop(dCtx, uc, b.handlePacket)

	b.maybeNotifyPathChange(pe, active)
	return true
}

func (b *MagicBind) clearPeerDirectConn(pe *peerEntry) {
	if pe == nil {
		return
	}
	b.mu.Lock()
	dc := pe.directConn
	cancel := pe.directCancel
	pe.directConn = nil
	pe.directRemote = nil
	pe.directCancel = nil
	b.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if dc != nil {
		_ = dc.Close()
	}
}

func (b *MagicBind) sendToPeerDirect(pe *peerEntry, dst *net.UDPAddr, data []byte) error {
	if dst == nil {
		return errors.New("nil destination address")
	}
	var dc udpConn
	if pe != nil {
		b.mu.RLock()
		if pe.directConn != nil && pe.directRemote != nil &&
			pe.directRemote.Port == dst.Port && pe.directRemote.IP.Equal(dst.IP) {
			dc = pe.directConn
		}
		b.mu.RUnlock()
	}
	if dc != nil {
		_, err := dc.WriteToUDP(data, dst)
		return err
	}
	return b.mux.SendTo(dst, data)
}

func (b *MagicBind) sendPunchBurst(peerID uint64) {
	b.sendPunchBurstFiltered(peerID, nil)
}

func (b *MagicBind) sendPunchBurstFiltered(peerID uint64, skipAddr *net.UDPAddr) {
	b.mu.RLock()
	disabled := b.disablePunch
	localID := b.localPeerID
	pe := b.peers[peerID]
	var targets []*net.UDPAddr
	if pe != nil {
		targets = append(targets, pe.candidates...)
	}
	b.mu.RUnlock()

	if disabled || localID == 0 || len(targets) == 0 {
		return
	}

	ping := b.newPunchPing(peerID, localID)
	for _, dst := range targets {
		if skipAddr != nil && dst != nil && dst.Port == skipAddr.Port && dst.IP.Equal(skipAddr.IP) {
			continue
		}
		_ = b.sendToPeerDirect(pe, dst, ping)
	}
}

func (b *MagicBind) probeAllPeers() {
	b.mu.RLock()
	disabled := b.disablePunch
	peerIDs := make([]uint64, 0, len(b.peers))
	for pid := range b.peers {
		peerIDs = append(peerIDs, pid)
	}
	b.mu.RUnlock()

	if disabled {
		return
	}
	for _, pid := range peerIDs {
		b.mu.RLock()
		pe := b.peers[pid]
		symActive := pe != nil && pe.symmetricPunch.Load()
		b.mu.RUnlock()

		// Avoid sending stray IPv4 probe packets while a symmetric NAT punch
		// (Port-Predict / Birthday / Anti-Diagonal) is actively coordinating port steps.
		if !symActive {
			b.sendPunchBurst(pid)
		}

		if pe != nil {
			active := pe.state.CurrentPath()
			b.maybeNotifyPathChange(pe, active)
		}
	}
}

func (b *MagicBind) maybeNotifyPathChange(pe *peerEntry, _ *Candidate) {
	if pe == nil {
		return
	}
	var (
		oldConn   udpConn
		oldCancel context.CancelFunc
		addrStr   string
		rtt       time.Duration
	)
	b.mu.Lock()
	// Re-evaluate authoritative CurrentPath under b.mu so a stale pre-lock snapshot from another
	// goroutine can never close a freshly promoted Birthday Paradox directConn.
	cur := pe.state.CurrentPath()
	newKind := PathUnknown
	if cur != nil {
		newKind = cur.Kind
		if cur.Addr != nil {
			addrStr = cur.Addr.String()
		}
		rtt = cur.RTT
	}
	oldKind := PathKind(pe.lastNotified.Load())
	if oldKind == newKind {
		b.mu.Unlock()
		return
	}
	pe.lastNotified.Store(uint32(newKind))
	if oldKind == PathIPv4Direct && newKind != PathIPv4Direct && pe.directConn != nil {
		oldConn = pe.directConn
		oldCancel = pe.directCancel
		pe.directConn = nil
		pe.directRemote = nil
		pe.directCancel = nil
		// Invalidate PathIPv4Direct when retiring its dedicated Birthday ephemeral socket so
		// fallback within 12s never routes through the closed ephemeral mapping on v4Conn.
		pe.state.InvalidateKind(PathIPv4Direct, time.Now())
	}
	cb := b.onPathChange
	b.mu.Unlock()

	if oldCancel != nil {
		oldCancel()
	}
	if oldConn != nil {
		_ = oldConn.Close()
	}

	if cb != nil {
		b.enqueuePathNotification(cb, PathChangeEvent{
			PeerID:  pe.peerID,
			OldKind: oldKind,
			NewKind: newKind,
			Addr:    addrStr,
			RTT:     rtt,
		})
	}
}

func (b *MagicBind) enqueuePathNotification(cb func(PathChangeEvent), evt PathChangeEvent) {
	b.pathNotifyMu.Lock()
	if len(b.pathNotifyQ) < 256 {
		b.pathNotifyQ = append(b.pathNotifyQ, pathChangeItem{cb: cb, evt: evt})
	}
	if !b.pathNotifyRunning {
		b.pathNotifyRunning = true
		go b.drainPathNotifications()
	}
	b.pathNotifyMu.Unlock()
}

func (b *MagicBind) drainPathNotifications() {
	for {
		b.pathNotifyMu.Lock()
		if len(b.pathNotifyQ) == 0 {
			b.pathNotifyRunning = false
			b.pathNotifyMu.Unlock()
			return
		}
		item := b.pathNotifyQ[0]
		b.pathNotifyQ[0] = pathChangeItem{}
		b.pathNotifyQ = b.pathNotifyQ[1:]
		if len(b.pathNotifyQ) == 0 {
			b.pathNotifyQ = b.pathNotifyQ[:0]
		}
		b.pathNotifyMu.Unlock()

		item.cb(item.evt)
	}
}

// Close stops receiving packets and unblocks wireguard-go receive goroutines.
func (b *MagicBind) Close() error {
	b.mu.Lock()
	b.closed = true
	var (
		directConns   []udpConn
		directCancels []context.CancelFunc
		resetPeers    []*peerEntry
	)
	for _, pe := range b.peers {
		hadDirect := pe.directConn != nil || pe.directCancel != nil
		if pe.punchCancel != nil {
			directCancels = append(directCancels, pe.punchCancel)
			pe.punchCancel = nil
		}
		pe.symmetricPunch.Store(false)
		if pe.directCancel != nil {
			directCancels = append(directCancels, pe.directCancel)
			pe.directCancel = nil
		}
		if pe.directConn != nil {
			directConns = append(directConns, pe.directConn)
			pe.directConn = nil
			pe.directRemote = nil
		}
		if hadDirect {
			resetPeers = append(resetPeers, pe)
		}
	}
	if !b.opened {
		b.mu.Unlock()
		for _, c := range directCancels {
			c()
		}
		for _, dc := range directConns {
			_ = dc.Close()
		}
		now := time.Now()
		for _, pe := range resetPeers {
			pe.state.InvalidateKind(PathIPv4Direct, now)
		}
		return nil
	}
	b.opened = false
	cancel := b.keepaliveCtx
	closedCh := b.closedCh
	b.keepaliveCtx = nil
	b.recvCh = nil
	b.closedCh = nil
	b.mu.Unlock()

	for _, c := range directCancels {
		c()
	}
	for _, dc := range directConns {
		_ = dc.Close()
	}
	now := time.Now()
	for _, pe := range resetPeers {
		pe.state.InvalidateKind(PathIPv4Direct, now)
	}
	if cancel != nil {
		cancel()
	}
	if closedCh != nil {
		close(closedCh)
	}
	return nil
}

func (b *MagicBind) SetMark(_ uint32) error { return nil }

func (b *MagicBind) BatchSize() int { return bindBatchSize }

// ParseEndpoint parses logical "peer:<uint64>" endpoint strings used in UAPI config.
func (b *MagicBind) ParseEndpoint(s string) (conn.Endpoint, error) {
	if !strings.HasPrefix(s, logicalEndpointPrefix) {
		return nil, fmt.Errorf("invalid logical endpoint %q: expected prefix %q", s, logicalEndpointPrefix)
	}
	id, err := strconv.ParseUint(strings.TrimPrefix(s, logicalEndpointPrefix), 10, 64)
	if err != nil || id == 0 {
		return nil, fmt.Errorf("invalid peer id in endpoint %q", s)
	}
	return &LogicalEndpoint{PeerID: id}, nil
}

// Send transmits WireGuard ciphertext over the highest-priority active path:
// raw UDP directly to the peer when LAN / IPv6 / IPv4 direct is alive,
// or encapsulated inside an authenticated RelayFrame to the VPS otherwise.
func (b *MagicBind) Send(bufs [][]byte, ep conn.Endpoint) error {
	lep, ok := ep.(*LogicalEndpoint)
	if !ok {
		return errors.New("unexpected endpoint type")
	}

	b.mu.RLock()
	disabled := b.disablePunch
	pe := b.peers[lep.PeerID]
	relayAddr := b.relayAddr
	token := b.sessionToken
	b.mu.RUnlock()

	remaining := bufs
	if !disabled && pe != nil {
		active := pe.state.CurrentPath()
		b.maybeNotifyPathChange(pe, active)
		if active != nil && active.Kind.IsDirect() && active.Addr != nil {
			sentAll := true
			for i, buf := range bufs {
				if err := b.sendToPeerDirect(pe, active.Addr, buf); err != nil {
					if active.Kind == PathIPv4Direct {
						b.clearPeerDirectConn(pe)
					}
					next := pe.state.InvalidateKind(active.Kind, time.Now())
					b.maybeNotifyPathChange(pe, next)
					remaining = bufs[i:]
					sentAll = false
					break
				}
				pe.txBytes.Add(uint64(len(buf)))
				pe.txPackets.Add(1)
				pe.directTxPackets.Add(1)
			}
			if sentAll {
				return nil
			}
		}
	}

	if pe == nil {
		return errors.New("peer not registered")
	}
	if pe.noRelay.Load() {
		return errors.New("direct path unavailable and relay disabled for peer")
	}

	if relayAddr == nil || token == 0 {
		return errors.New("relay not configured")
	}

	for _, buf := range remaining {
		totalLen := protocol.RelayHeaderSize + len(buf)
		var (
			frame   []byte
			poolBuf *[]byte
		)
		if totalLen <= wgPoolBufSize {
			poolBuf = wgPacketPool.Get().(*[]byte)
			frame = (*poolBuf)[:totalLen]
		} else {
			frame = make([]byte, totalLen)
		}
		frame[0] = protocol.CustomMagic
		frame[1] = protocol.FrameRelayData
		binary.BigEndian.PutUint64(frame[2:10], token)
		binary.BigEndian.PutUint64(frame[10:18], lep.PeerID)
		copy(frame[protocol.RelayHeaderSize:], buf)

		err := b.mux.SendTo(relayAddr, frame)
		if poolBuf != nil {
			wgPacketPool.Put(poolBuf)
		}
		if err != nil {
			return err
		}
		if pe != nil {
			pe.txBytes.Add(uint64(len(buf)))
			pe.txPackets.Add(1)
			pe.relayTxPackets.Add(1)
		}
	}
	return nil
}

func (b *MagicBind) appendPeerCandidatesLocked(pe *peerEntry, added []*net.UDPAddr, maxLen int) {
	if pe == nil {
		return
	}
	var protected []*net.UDPAddr
	if pe.state != nil {
		if active := pe.state.CurrentPath(); active != nil && active.Kind.IsDirect() && active.Addr != nil {
			protected = append(protected, active.Addr)
		}
	}
	if pe.directRemote != nil {
		protected = append(protected, pe.directRemote)
	}
	protected = mergeUDPAddrs(protected, pe.pinned)
	if maxLen > 0 && len(protected) >= maxLen {
		pe.candidates = append([]*net.UDPAddr(nil), protected[:maxLen]...)
		return
	}
	protectedSet := make(map[string]struct{}, len(protected))
	for _, a := range protected {
		if a != nil {
			protectedSet[a.String()] = struct{}{}
		}
	}
	merged := mergeUDPAddrs(pe.candidates, added)
	var ephemeral []*net.UDPAddr
	for _, a := range merged {
		if a == nil {
			continue
		}
		if _, isProtected := protectedSet[a.String()]; !isProtected {
			ephemeral = append(ephemeral, a)
		}
	}
	rem := maxLen - len(protected)
	if maxLen > 0 && len(ephemeral) > rem {
		ephemeral = ephemeral[len(ephemeral)-rem:]
	}
	pe.candidates = append(protected, ephemeral...)
}

func (b *MagicBind) syncPeerAddrIndexLocked(peerID uint64, pe *peerEntry) {
	for k, v := range b.addrToPeer {
		if v == peerID {
			delete(b.addrToPeer, k)
		}
	}
	if pe == nil {
		return
	}
	for _, addr := range pe.candidates {
		if addr != nil {
			b.addrToPeer[addr.String()] = peerID
		}
	}
	if pe.directRemote != nil {
		b.addrToPeer[pe.directRemote.String()] = peerID
	}
	if pe.state != nil {
		if active := pe.state.CurrentPath(); active != nil && active.Kind.IsDirect() && active.Addr != nil {
			b.addrToPeer[active.Addr.String()] = peerID
		}
	}
}

func parseCandidates(raw []string) []*net.UDPAddr {
	out := make([]*net.UDPAddr, 0, len(raw))
	for _, s := range raw {
		if addr, err := ParseUDPAddr(s); err == nil {
			out = append(out, addr)
		}
	}
	return out
}

func sameUDPAddr(a, b *net.UDPAddr) bool {
	return a != nil && b != nil && a.Port == b.Port && a.IP.Equal(b.IP)
}

func appendCappedUDPAddrs(existing, added []*net.UDPAddr, maxLen int) []*net.UDPAddr {
	out := mergeUDPAddrs(existing, added)
	if maxLen > 0 && len(out) > maxLen {
		out = append([]*net.UDPAddr(nil), out[len(out)-maxLen:]...)
	}
	return out
}

func mergeUDPAddrs(existing, added []*net.UDPAddr) []*net.UDPAddr {
	seen := make(map[string]struct{}, len(existing)+len(added))
	out := make([]*net.UDPAddr, 0, len(existing)+len(added))
	for _, a := range existing {
		if a == nil {
			continue
		}
		k := a.String()
		if _, ok := seen[k]; !ok {
			seen[k] = struct{}{}
			out = append(out, a)
		}
	}
	for _, a := range added {
		if a == nil {
			continue
		}
		k := a.String()
		if _, ok := seen[k]; !ok {
			seen[k] = struct{}{}
			out = append(out, a)
		}
	}
	return out
}

func randomNonce() uint64 {
	var buf [8]byte
	_, _ = rand.Read(buf[:])
	return binary.BigEndian.Uint64(buf[:])
}
