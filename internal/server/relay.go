package server

import (
	"context"
	"errors"
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

// RelayStats summarizes live UDP relay throughput and abuse-protection metrics.
type RelayStats struct {
	ActiveSessions     int    `json:"relay_active_sessions"`
	ForwardedPackets   uint64 `json:"relay_forwarded_packets"`
	ForwardedBytes     uint64 `json:"relay_forwarded_bytes"`
	DroppedRateLimited uint64 `json:"relay_dropped_rate_limited"`
}

// RelaySession tracks an authorized peer's current public UDP address and rate-limit bucket.
type RelaySession struct {
	PeerID       uint64
	SessionToken uint64
	RoomCode     string
	Addr         *net.UDPAddr
	path         udpPacketPath

	lastRefill time.Time
	pktTokens  float64
	byteTokens float64
}

type udpPacketPath struct {
	valid   bool
	ifindex uint32
	dst     net.IP
}

type echoBucket struct {
	lastRefill time.Time
	tokens     float64
}

// RelayServer handles lightweight endpoint reflection (Echo/STUN-like) and
// authenticated end-to-end encrypted WireGuard packet forwarding when P2P fails.
type RelayServer struct {
	addr string

	forwardedPackets atomic.Uint64
	forwardedBytes   atomic.Uint64
	droppedRateLimit atomic.Uint64
	droppedEchoLimit atomic.Uint64

	mu             sync.RWMutex
	bound          string
	maxPPS         int
	maxBytesPerSec int
	byToken        map[uint64]*RelaySession
	byPeerID       map[uint64]*RelaySession

	echoMu           sync.Mutex
	echoPerIPRate    int
	echoGlobalRate   int
	echoGlobalBucket echoBucket
	echoIPBuckets    map[string]*echoBucket
}

// NewRelayServer constructs a UDP relay & address reflection service.
func NewRelayServer(addr string) *RelayServer {
	return &RelayServer{
		addr:           addr,
		byToken:        make(map[uint64]*RelaySession),
		byPeerID:       make(map[uint64]*RelaySession),
		echoPerIPRate:  DefaultEchoMaxPPSPerIP,
		echoGlobalRate: DefaultEchoMaxPPSGlobal,
		echoIPBuckets:  make(map[string]*echoBucket),
	}
}

// SetLimits configures optional per-session packet/sec and byte/sec token-bucket limits.
// Passing <= 0 disables the respective limit.
func (r *RelayServer) SetLimits(maxPPS, maxBytesPerSec int) {
	r.mu.Lock()
	r.maxPPS = maxPPS
	r.maxBytesPerSec = maxBytesPerSec
	r.mu.Unlock()
}

// SetEchoLimits configures per-IP and global UDP Echo packet/sec rate limits.
// Passing <= 0 disables the respective limit.
func (r *RelayServer) SetEchoLimits(perIPRate, globalRate int) {
	r.echoMu.Lock()
	r.echoPerIPRate = perIPRate
	r.echoGlobalRate = globalRate
	r.echoMu.Unlock()
}

func (r *RelayServer) allowEcho(ip net.IP, now time.Time) bool {
	r.echoMu.Lock()
	defer r.echoMu.Unlock()

	if r.echoGlobalRate > 0 {
		burst := float64(r.echoGlobalRate)
		if r.echoGlobalBucket.lastRefill.IsZero() {
			r.echoGlobalBucket.lastRefill = now
			r.echoGlobalBucket.tokens = burst
		} else {
			elapsed := now.Sub(r.echoGlobalBucket.lastRefill).Seconds()
			if elapsed > 0 {
				r.echoGlobalBucket.tokens += elapsed * float64(r.echoGlobalRate)
				if r.echoGlobalBucket.tokens > burst {
					r.echoGlobalBucket.tokens = burst
				}
				r.echoGlobalBucket.lastRefill = now
			}
		}
		if r.echoGlobalBucket.tokens < 1 {
			return false
		}
	}

	var ipBucket *echoBucket
	if r.echoPerIPRate > 0 && ip != nil {
		key := ip.String()
		if len(r.echoIPBuckets) > 2048 {
			cutoff := now.Add(-30 * time.Second)
			for k, b := range r.echoIPBuckets {
				if b.lastRefill.Before(cutoff) {
					delete(r.echoIPBuckets, k)
				}
			}
		}
		burst := float64(r.echoPerIPRate)
		b, ok := r.echoIPBuckets[key]
		if !ok {
			b = &echoBucket{lastRefill: now, tokens: burst}
			r.echoIPBuckets[key] = b
		} else {
			elapsed := now.Sub(b.lastRefill).Seconds()
			if elapsed > 0 {
				b.tokens += elapsed * float64(r.echoPerIPRate)
				if b.tokens > burst {
					b.tokens = burst
				}
				b.lastRefill = now
			}
		}
		if b.tokens < 1 {
			return false
		}
		ipBucket = b
	}

	if r.echoGlobalRate > 0 {
		r.echoGlobalBucket.tokens -= 1
	}
	if ipBucket != nil {
		ipBucket.tokens -= 1
	}
	return true
}

// BoundAddr returns the actual UDP address after Listen/Run starts.
func (r *RelayServer) BoundAddr() string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.bound != "" {
		return r.bound
	}
	return r.addr
}

// ForwardedPackets returns the total number of relayed WireGuard packets forwarded.
func (r *RelayServer) ForwardedPackets() uint64 {
	return r.forwardedPackets.Load()
}

// Stats returns a snapshot of current relay sessions, throughput, and drops.
func (r *RelayServer) Stats() RelayStats {
	r.mu.RLock()
	active := len(r.byPeerID)
	r.mu.RUnlock()
	return RelayStats{
		ActiveSessions:     active,
		ForwardedPackets:   r.forwardedPackets.Load(),
		ForwardedBytes:     r.forwardedBytes.Load(),
		DroppedRateLimited: r.droppedRateLimit.Load(),
	}
}

// RegisterSession authorizes a room member to use the UDP relay.
func (r *RelayServer) RegisterSession(roomCode string, peerID, token uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if old, ok := r.byPeerID[peerID]; ok && old.SessionToken != token {
		delete(r.byToken, old.SessionToken)
	}
	sess := &RelaySession{
		PeerID:       peerID,
		SessionToken: token,
		RoomCode:     roomCode,
	}
	r.byToken[token] = sess
	r.byPeerID[peerID] = sess
}

// EnsureSession registers a relay session only if not already present,
// preserving the peer's existing reflexive UDP address across signaling reconnects.
func (r *RelayServer) EnsureSession(roomCode string, peerID, token uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if existing, ok := r.byPeerID[peerID]; ok {
		if existing.SessionToken == token && existing.RoomCode == roomCode {
			return
		}
		delete(r.byToken, existing.SessionToken)
	}
	sess := &RelaySession{
		PeerID:       peerID,
		SessionToken: token,
		RoomCode:     roomCode,
	}
	r.byToken[token] = sess
	r.byPeerID[peerID] = sess
}

// UnregisterSession revokes relay access when a peer disconnects.
func (r *RelayServer) UnregisterSession(peerID uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if sess, ok := r.byPeerID[peerID]; ok {
		delete(r.byToken, sess.SessionToken)
		delete(r.byPeerID, peerID)
	}
}

// UnregisterPeers revokes relay access only for the specified peer IDs, preventing
// a closing room teardown from wiping sessions belonging to a newly recreated room.
func (r *RelayServer) UnregisterPeers(peerIDs []uint64) {
	if len(peerIDs) == 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, peerID := range peerIDs {
		if sess, ok := r.byPeerID[peerID]; ok {
			delete(r.byToken, sess.SessionToken)
			delete(r.byPeerID, peerID)
		}
	}
}

// UnregisterRoom revokes relay access for every peer in the specified room.
func (r *RelayServer) UnregisterRoom(roomCode string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for peerID, sess := range r.byPeerID {
		if sess.RoomCode == roomCode {
			delete(r.byToken, sess.SessionToken)
			delete(r.byPeerID, peerID)
		}
	}
}

// Listen binds the UDP socket without blocking so callers can inspect BoundAddr
// before starting Serve.
func (r *RelayServer) Listen() (*net.UDPConn, error) {
	udpAddr, err := net.ResolveUDPAddr("udp", r.addr)
	if err != nil {
		return nil, err
	}
	conn, err := net.ListenUDP("udp", udpAddr)
	if err != nil {
		return nil, err
	}
	r.mu.Lock()
	r.bound = conn.LocalAddr().String()
	r.mu.Unlock()
	return conn, nil
}

// Serve runs the packet dispatch loop on an already-bound UDPConn until ctx is canceled.
func (r *RelayServer) Serve(ctx context.Context, conn *net.UDPConn) error {
	defer conn.Close()

	go func() {
		<-ctx.Done()
		_ = conn.Close()
	}()

	log.Printf("[relay] listening on UDP %s", conn.LocalAddr())

	pathInfo := enableUDPPathInfo(conn) == nil
	if !pathInfo {
		log.Printf("[relay] exact reply source addresses are unavailable on this platform")
	}
	buf := make([]byte, 2048)
	oob := make([]byte, 256)
	for {
		var n int
		var src *net.UDPAddr
		var path udpPacketPath
		var err error
		if pathInfo {
			n, src, path, err = readUDPPacket(conn, buf, oob)
		} else {
			n, src, err = conn.ReadFromUDP(buf)
		}
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			log.Printf("[relay] read error: %v", err)
			continue
		}
		r.handlePacket(conn, src, path, buf[:n])
	}
}

// Run binds and serves UDP relay traffic until ctx is canceled.
func (r *RelayServer) Run(ctx context.Context) error {
	conn, err := r.Listen()
	if err != nil {
		return err
	}
	return r.Serve(ctx, conn)
}

func (r *RelayServer) handlePacket(conn *net.UDPConn, src *net.UDPAddr, path udpPacketPath, pkt []byte) {
	switch protocol.ClassifyPacket(pkt) {
	case protocol.PacketEchoReq:
		if !r.allowEcho(src.IP, time.Now()) {
			r.droppedEchoLimit.Add(1)
			return
		}
		// Lightweight public endpoint discovery (works for both IPv4 NAT & IPv6 privacy address).
		resp := append([]byte{protocol.CustomMagic, protocol.FrameEchoResp}, []byte(src.String())...)
		_, _ = writeUDPPacket(conn, resp, src, path)

	case protocol.PacketRelayData:
		frame, err := protocol.DecodeRelayFrame(pkt)
		if err != nil {
			return
		}
		r.forwardRelay(conn, src, path, frame)

	default:
		// Drop unrecognized or unauthenticated traffic silently.
	}
}

func (r *RelayServer) allowLocked(sess *RelaySession, payloadBytes int, now time.Time) bool {
	if r.maxPPS <= 0 && r.maxBytesPerSec <= 0 {
		return true
	}
	if sess.lastRefill.IsZero() {
		sess.lastRefill = now
		if r.maxPPS > 0 {
			sess.pktTokens = float64(r.maxPPS)
		}
		if r.maxBytesPerSec > 0 {
			burstBytes := float64(r.maxBytesPerSec)
			if burstBytes < 2048 {
				burstBytes = 2048
			}
			sess.byteTokens = burstBytes
		}
	} else {
		elapsed := now.Sub(sess.lastRefill).Seconds()
		if elapsed > 0 {
			if r.maxPPS > 0 {
				maxP := float64(r.maxPPS)
				sess.pktTokens += elapsed * maxP
				if sess.pktTokens > maxP {
					sess.pktTokens = maxP
				}
			}
			if r.maxBytesPerSec > 0 {
				maxB := float64(r.maxBytesPerSec)
				burstB := maxB
				if burstB < 2048 {
					burstB = 2048
				}
				sess.byteTokens += elapsed * maxB
				if sess.byteTokens > burstB {
					sess.byteTokens = burstB
				}
			}
			sess.lastRefill = now
		}
	}

	if r.maxPPS > 0 && sess.pktTokens < 1 {
		return false
	}
	if r.maxBytesPerSec > 0 && sess.byteTokens < float64(payloadBytes) {
		return false
	}
	if r.maxPPS > 0 {
		sess.pktTokens -= 1
	}
	if r.maxBytesPerSec > 0 {
		sess.byteTokens -= float64(payloadBytes)
	}
	return true
}

func (r *RelayServer) forwardRelay(conn *net.UDPConn, src *net.UDPAddr, path udpPacketPath, frame protocol.RelayFrame) {
	now := time.Now()
	r.mu.Lock()
	sender, ok := r.byToken[frame.SessionToken]
	if !ok {
		r.mu.Unlock()
		return
	}
	// Always refresh sender's reflexive UDP address (handles initial bind & NAT rebinding).
	sender.Addr = src
	sender.path = path

	// Empty payload with TargetPeerID == 0 acts as a relay address-registration / keepalive packet.
	if frame.TargetPeerID == 0 || frame.TargetPeerID == sender.PeerID || len(frame.Payload) == 0 {
		r.mu.Unlock()
		return
	}

	if !r.allowLocked(sender, len(frame.Payload), now) {
		r.mu.Unlock()
		r.droppedRateLimit.Add(1)
		return
	}

	target, targetOK := r.byPeerID[frame.TargetPeerID]
	var targetAddr *net.UDPAddr
	var targetPath udpPacketPath
	if targetOK && target.RoomCode == sender.RoomCode {
		targetAddr = target.Addr
		targetPath = target.path
	}
	r.mu.Unlock()

	if targetAddr == nil {
		return
	}

	// Forward opaque WireGuard ciphertext encapsulated with sender's PeerID
	// so receiver knows which logical peer it came from.
	out := protocol.EncodeRelayFrame(protocol.RelayFrame{
		SessionToken: 0,
		TargetPeerID: sender.PeerID,
		Payload:      frame.Payload,
	})
	payloadLen := uint64(len(frame.Payload))
	// Count before sending (and roll back on write error) so any receiver
	// observing the forwarded datagram also observes the updated counter.
	r.forwardedPackets.Add(1)
	r.forwardedBytes.Add(payloadLen)
	if _, err := writeUDPPacket(conn, out, targetAddr, targetPath); err != nil {
		r.forwardedPackets.Add(^uint64(0))
		r.forwardedBytes.Add(^uint64(payloadLen - 1))
	}
}
