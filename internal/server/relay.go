package server

import (
	"context"
	"encoding/binary"
	"errors"
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

const relaySocketBufBytes = 4 << 20 // 4 MiB socket buffers for bursty LAN game frames

var errTruncatedUDP = errors.New("truncated UDP datagram")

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
	writeOOB     []byte

	lastRefill time.Time
	pktTokens  float64
	byteTokens float64
}

type udpPacketPath struct {
	valid   bool
	ifindex uint32
	dst     net.IP
}

func sameUDPPath(a, b udpPacketPath) bool {
	if a.valid != b.valid {
		return false
	}
	if !a.valid {
		return true
	}
	return a.ifindex == b.ifindex && a.dst.Equal(b.dst)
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
	byRoom         map[string]map[uint64]*RelaySession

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
		byRoom:         make(map[string]map[uint64]*RelaySession),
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

func (r *RelayServer) addSessionLocked(sess *RelaySession) {
	if old, ok := r.byPeerID[sess.PeerID]; ok {
		r.removeSessionLocked(old)
	}
	r.byToken[sess.SessionToken] = sess
	r.byPeerID[sess.PeerID] = sess
	room := r.byRoom[sess.RoomCode]
	if room == nil {
		room = make(map[uint64]*RelaySession)
		r.byRoom[sess.RoomCode] = room
	}
	room[sess.PeerID] = sess
}

func (r *RelayServer) removeSessionLocked(sess *RelaySession) {
	if sess == nil {
		return
	}
	if cur, ok := r.byToken[sess.SessionToken]; ok && cur == sess {
		delete(r.byToken, sess.SessionToken)
	}
	if cur, ok := r.byPeerID[sess.PeerID]; ok && cur == sess {
		delete(r.byPeerID, sess.PeerID)
	}
	if room := r.byRoom[sess.RoomCode]; room != nil {
		if cur, ok := room[sess.PeerID]; ok && cur == sess {
			delete(room, sess.PeerID)
		}
		if len(room) == 0 {
			delete(r.byRoom, sess.RoomCode)
		}
	}
}

// RegisterSession authorizes a room member to use the UDP relay.
func (r *RelayServer) RegisterSession(roomCode string, peerID, token uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.addSessionLocked(&RelaySession{
		PeerID:       peerID,
		SessionToken: token,
		RoomCode:     roomCode,
	})
}

// EnsureSession registers a relay session only if not already present,
// preserving the peer's existing reflexive UDP address across signaling reconnects.
func (r *RelayServer) EnsureSession(roomCode string, peerID, token uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if existing, ok := r.byPeerID[peerID]; ok && existing.SessionToken == token && existing.RoomCode == roomCode {
		return
	}
	r.addSessionLocked(&RelaySession{
		PeerID:       peerID,
		SessionToken: token,
		RoomCode:     roomCode,
	})
}

// UnregisterSession revokes relay access when a peer disconnects.
func (r *RelayServer) UnregisterSession(peerID uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.removeSessionLocked(r.byPeerID[peerID])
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
		r.removeSessionLocked(r.byPeerID[peerID])
	}
}

// UnregisterRoom revokes relay access for every peer in the specified room.
func (r *RelayServer) UnregisterRoom(roomCode string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	room := r.byRoom[roomCode]
	if len(room) == 0 {
		return
	}
	for _, sess := range room {
		delete(r.byToken, sess.SessionToken)
		if cur, ok := r.byPeerID[sess.PeerID]; ok && cur == sess {
			delete(r.byPeerID, sess.PeerID)
		}
	}
	delete(r.byRoom, roomCode)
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
	// Best-effort larger kernel socket buffers reduce drops during game bursts.
	_ = conn.SetReadBuffer(relaySocketBufBytes)
	_ = conn.SetWriteBuffer(relaySocketBufBytes)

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
	buf := make([]byte, 4096)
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
			if errors.Is(err, errTruncatedUDP) {
				continue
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
		r.forwardRelay(conn, src, path, pkt)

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

func (r *RelayServer) forwardRelay(conn *net.UDPConn, src *net.UDPAddr, path udpPacketPath, pkt []byte) {
	if len(pkt) < protocol.RelayHeaderSize || pkt[0] != protocol.CustomMagic || pkt[1] != protocol.FrameRelayData {
		return
	}
	sessionToken := binary.BigEndian.Uint64(pkt[2:10])
	targetPeerID := binary.BigEndian.Uint64(pkt[10:18])
	payloadLen := len(pkt) - protocol.RelayHeaderSize

	now := time.Now()
	r.mu.Lock()
	sender, ok := r.byToken[sessionToken]
	if !ok {
		r.mu.Unlock()
		return
	}
	// Refresh sender's reflexive UDP address and cached OOB control message when changed.
	pathChanged := !sameUDPPath(sender.path, path) || sender.Addr == nil || !sender.Addr.IP.Equal(src.IP)
	sender.Addr = src
	if pathChanged {
		sender.path = path
		sender.writeOOB = udpPathControlMessage(src, path)
	}

	// Empty payload with TargetPeerID == 0 acts as a relay address-registration / keepalive packet.
	if targetPeerID == 0 || targetPeerID == sender.PeerID || payloadLen == 0 {
		r.mu.Unlock()
		return
	}

	if !r.allowLocked(sender, payloadLen, now) {
		r.mu.Unlock()
		r.droppedRateLimit.Add(1)
		return
	}

	senderPeerID := sender.PeerID
	target, targetOK := r.byPeerID[targetPeerID]
	var targetAddr *net.UDPAddr
	var targetOOB []byte
	if targetOK && target.RoomCode == sender.RoomCode {
		targetAddr = target.Addr
		targetOOB = target.writeOOB
	}
	r.mu.Unlock()

	if targetAddr == nil {
		return
	}

	// Rewrite the 18-byte relay header in place (zero-copy): clear sender's secret SessionToken
	// and stamp sender's PeerID so the receiver knows which logical WireGuard peer sent it.
	binary.BigEndian.PutUint64(pkt[2:10], 0)
	binary.BigEndian.PutUint64(pkt[10:18], senderPeerID)

	payloadBytes := uint64(payloadLen)
	// Count before sending (and roll back on write error) so any receiver
	// observing the forwarded datagram also observes the updated counter.
	r.forwardedPackets.Add(1)
	r.forwardedBytes.Add(payloadBytes)
	if _, err := writeUDPPacketOOB(conn, pkt, targetAddr, targetOOB); err != nil {
		r.forwardedPackets.Add(^uint64(0))
		r.forwardedBytes.Add(^uint64(payloadBytes - 1))
	}
}
