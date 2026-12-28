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
	ActiveSessions          int    `json:"relay_active_sessions"`
	ForwardedPackets        uint64 `json:"relay_forwarded_packets"`
	ForwardedBytes          uint64 `json:"relay_forwarded_bytes"`
	DroppedRateLimited      uint64 `json:"relay_dropped_rate_limited"`
	VoiceActiveSessions     int    `json:"voice_active_sessions"`
	VoiceForwardedPackets   uint64 `json:"voice_forwarded_packets"`
	VoiceForwardedBytes     uint64 `json:"voice_forwarded_bytes"`
	VoiceDroppedRateLimited uint64 `json:"voice_dropped_rate_limited"`
}

// RelaySession tracks an authorized peer's current public UDP address and rate-limit bucket.
type RelaySession struct {
	PeerID       uint64
	SessionToken uint64
	RoomCode     string
	RoomID       uint64
	Addr         *net.UDPAddr
	path         udpPacketPath
	writeOOB     []byte

	lastRefill time.Time
	pktTokens  float64
	byteTokens float64
}

// voiceSession tracks an authorized peer in a VPS voice SFU channel with an
// independent rate-limit bucket so bulk relay throttling never degrades voice.
// Addr is only populated after the peer completes a UDP return-routability
// challenge-response via VoicePing/VoicePong, preventing spoofed-IP reflection.
type voiceSession struct {
	PeerID       uint64
	SessionToken uint64
	ChannelID    uint64
	Muted        bool
	Addr         *net.UDPAddr
	path         udpPacketPath
	writeOOB     []byte

	pendingAddr      *net.UDPAddr
	pendingPath      udpPacketPath
	pendingOOB       []byte
	pendingChallenge uint64
	pendingAt        time.Time

	lastRefill time.Time
	pktTokens  float64
	byteTokens float64
}

type voiceTarget struct {
	addr *net.UDPAddr
	oob  []byte
}

func sameRelayUDPAddr(a, b *net.UDPAddr) bool {
	if a == nil || b == nil {
		return false
	}
	return a.Port == b.Port && a.IP.Equal(b.IP)
}

func cloneRelayUDPAddr(a *net.UDPAddr) *net.UDPAddr {
	if a == nil {
		return nil
	}
	ip := make(net.IP, len(a.IP))
	copy(ip, a.IP)
	return &net.UDPAddr{IP: ip, Port: a.Port, Zone: a.Zone}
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

// RelayServer handles lightweight endpoint reflection (Echo/STUN-like),
// authenticated end-to-end encrypted WireGuard packet forwarding when P2P fails,
// and end-to-end encrypted VPS voice SFU fan-out.
type RelayServer struct {
	addr string

	forwardedPackets      atomic.Uint64
	forwardedBytes        atomic.Uint64
	droppedRateLimit      atomic.Uint64
	droppedEchoLimit      atomic.Uint64
	voiceForwardedPackets atomic.Uint64
	voiceForwardedBytes   atomic.Uint64
	voiceDroppedRateLimit atomic.Uint64

	mu             sync.RWMutex
	bound          string
	maxPPS         int
	maxBytesPerSec int
	byToken        map[uint64]*RelaySession
	byPeerID       map[uint64]*RelaySession
	byRoom         map[string]map[uint64]*RelaySession

	voiceMaxPPS       int
	voiceMaxBPS       int
	voiceByToken      map[uint64]*voiceSession
	voiceByPeer       map[uint64]*voiceSession
	voiceChannels     map[uint64]map[uint64]*voiceSession
	voiceChanEgress   map[uint64]*echoBucket // per-channel outbound egress byte limiter
	voiceGlobalEgress echoBucket             // global SFU outbound egress byte limiter

	echoMu           sync.Mutex
	echoPerIPRate    int
	echoGlobalRate   int
	echoGlobalBucket echoBucket
	echoIPBuckets    map[string]*echoBucket
	echoLastPrune    time.Time
}

const (
	maxEchoIPBuckets       = 4096
	echoPruneMinInterval   = 5 * time.Second
	maxVoiceUDPPacketBytes = protocol.VoiceHeaderSize + 1500
	voiceChannelEgressBPS  = 2 * 1024 * 1024  // 2 MiB/s per voice channel egress cap
	voiceGlobalEgressBPS   = 16 * 1024 * 1024 // 16 MiB/s global SFU egress cap across all channels
	voiceChallengeTTL      = 10 * time.Second
	maxVoiceTargetsPerIP   = 4 // allow multiple real players behind one NAT while bounding per-IP fan-out
)

// NewRelayServer constructs a UDP relay & address reflection service.
func NewRelayServer(addr string) *RelayServer {
	return &RelayServer{
		addr:            addr,
		byToken:         make(map[uint64]*RelaySession),
		byPeerID:        make(map[uint64]*RelaySession),
		byRoom:          make(map[string]map[uint64]*RelaySession),
		voiceMaxPPS:     DefaultVoiceMaxPPS,
		voiceMaxBPS:     DefaultVoiceMaxBytesPerSec,
		voiceByToken:    make(map[uint64]*voiceSession),
		voiceByPeer:     make(map[uint64]*voiceSession),
		voiceChannels:   make(map[uint64]map[uint64]*voiceSession),
		voiceChanEgress: make(map[uint64]*echoBucket),
		echoPerIPRate:   DefaultEchoMaxPPSPerIP,
		echoGlobalRate:  DefaultEchoMaxPPSGlobal,
		echoIPBuckets:   make(map[string]*echoBucket),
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

// SetVoiceLimits configures independent per-peer voice SFU packet/sec and byte/sec limits.
// Passing <= 0 disables the respective limit.
func (r *RelayServer) SetVoiceLimits(maxPPS, maxBytesPerSec int) {
	r.mu.Lock()
	r.voiceMaxPPS = maxPPS
	r.voiceMaxBPS = maxBytesPerSec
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
		if len(r.echoIPBuckets) > 2048 && (r.echoLastPrune.IsZero() || now.Sub(r.echoLastPrune) >= echoPruneMinInterval) {
			cutoff := now.Add(-30 * time.Second)
			for k, b := range r.echoIPBuckets {
				if b.lastRefill.Before(cutoff) {
					delete(r.echoIPBuckets, k)
				}
			}
			r.echoLastPrune = now
		}
		burst := float64(r.echoPerIPRate)
		b, ok := r.echoIPBuckets[key]
		if !ok {
			if len(r.echoIPBuckets) >= maxEchoIPBuckets {
				// Evict the stalest IP bucket (preferring expired ones) instead of
				// failing closed and blocking all new legitimate clients on spoofed flood.
				cutoff := now.Add(-30 * time.Second)
				evicted := false
				var oldestKey string
				var oldestTime time.Time
				for k, cand := range r.echoIPBuckets {
					if cand.lastRefill.Before(cutoff) {
						delete(r.echoIPBuckets, k)
						evicted = true
						break
					}
					if oldestKey == "" || cand.lastRefill.Before(oldestTime) {
						oldestKey = k
						oldestTime = cand.lastRefill
					}
				}
				if !evicted && oldestKey != "" {
					delete(r.echoIPBuckets, oldestKey)
				}
			}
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
		ipBucket.lastRefill = now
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
	voiceActive := len(r.voiceByPeer)
	r.mu.RUnlock()
	return RelayStats{
		ActiveSessions:          active,
		ForwardedPackets:        r.forwardedPackets.Load(),
		ForwardedBytes:          r.forwardedBytes.Load(),
		DroppedRateLimited:      r.droppedRateLimit.Load(),
		VoiceActiveSessions:     voiceActive,
		VoiceForwardedPackets:   r.voiceForwardedPackets.Load(),
		VoiceForwardedBytes:     r.voiceForwardedBytes.Load(),
		VoiceDroppedRateLimited: r.voiceDroppedRateLimit.Load(),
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
	r.RegisterSessionInRoom(roomCode, 0, peerID, token)
}

// RegisterSessionInRoom authorizes a room member bound to a monotonic RoomID so
// sessions from a closed room can never forward traffic to a reused roomCode.
func (r *RelayServer) RegisterSessionInRoom(roomCode string, roomID, peerID, token uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.addSessionLocked(&RelaySession{
		PeerID:       peerID,
		SessionToken: token,
		RoomCode:     roomCode,
		RoomID:       roomID,
	})
}

// EnsureSession registers a relay session only if not already present,
// preserving the peer's existing reflexive UDP address across signaling reconnects.
func (r *RelayServer) EnsureSession(roomCode string, peerID, token uint64) {
	r.EnsureSessionInRoom(roomCode, 0, peerID, token)
}

// EnsureSessionInRoom registers a RoomID-scoped relay session if not already present,
// preserving the peer's existing reflexive UDP address across signaling reconnects.
func (r *RelayServer) EnsureSessionInRoom(roomCode string, roomID, peerID, token uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if existing, ok := r.byPeerID[peerID]; ok && existing.SessionToken == token && existing.RoomCode == roomCode && (roomID == 0 || existing.RoomID == roomID) {
		return
	}
	r.addSessionLocked(&RelaySession{
		PeerID:       peerID,
		SessionToken: token,
		RoomCode:     roomCode,
		RoomID:       roomID,
	})
}

// UnregisterSession revokes relay access when a peer disconnects.
func (r *RelayServer) UnregisterSession(peerID uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.removeSessionLocked(r.byPeerID[peerID])
}

// UnregisterSessionInRoom revokes relay access for peerID only if it belongs to roomID
// (or roomID == 0), preventing stale cleanup from evicting a newer session.
func (r *RelayServer) UnregisterSessionInRoom(peerID, roomID uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if cur, ok := r.byPeerID[peerID]; ok && (roomID == 0 || cur.RoomID == roomID) {
		r.removeSessionLocked(cur)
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

// VoiceForwardedPackets returns the total number of voice datagrams fanned out by the VPS SFU.
func (r *RelayServer) VoiceForwardedPackets() uint64 {
	return r.voiceForwardedPackets.Load()
}

func (r *RelayServer) removeVoiceSessionLocked(sess *voiceSession) {
	if sess == nil {
		return
	}
	if cur, ok := r.voiceByToken[sess.SessionToken]; ok && cur == sess {
		delete(r.voiceByToken, sess.SessionToken)
	}
	if cur, ok := r.voiceByPeer[sess.PeerID]; ok && cur == sess {
		delete(r.voiceByPeer, sess.PeerID)
	}
	if ch := r.voiceChannels[sess.ChannelID]; ch != nil {
		if cur, ok := ch[sess.PeerID]; ok && cur == sess {
			delete(ch, sess.PeerID)
		}
		if len(ch) == 0 {
			delete(r.voiceChannels, sess.ChannelID)
			delete(r.voiceChanEgress, sess.ChannelID)
		}
	}
}

// RegisterVoiceSession authorizes a peer to participate in a VPS voice SFU channel.
// Voice sessions are tracked independently from game-room relay sessions so lobby-only
// voice clients and surviving voice channels after game-room close continue uninterrupted.
// RegisterVoiceSession registers a peer's VPS voice SFU session for channelID.
func (r *RelayServer) RegisterVoiceSession(channelID, peerID, token uint64) {
	r.RegisterVoiceSessionWithMute(channelID, peerID, token, false)
}

// RegisterVoiceSessionWithMute atomically registers a peer's VPS voice SFU session with its initial
// server-muted state so a muted peer never has an unmuted forwarding window on join.
func (r *RelayServer) RegisterVoiceSessionWithMute(channelID, peerID, token uint64, muted bool) {
	if channelID == 0 || peerID == 0 || token == 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	var (
		prevAddr *net.UDPAddr
		prevPath udpPacketPath
		prevOOB  []byte
	)
	if existing, ok := r.voiceByPeer[peerID]; ok {
		if existing.ChannelID == channelID && existing.SessionToken == token {
			existing.Muted = muted
			return
		}
		// Only inherit an address that already passed voice return-routability verification.
		prevAddr = existing.Addr
		prevPath = existing.path
		prevOOB = existing.writeOOB
		r.removeVoiceSessionLocked(existing)
	}
	if oldTok, ok := r.voiceByToken[token]; ok {
		r.removeVoiceSessionLocked(oldTok)
	}

	sess := &voiceSession{
		PeerID:       peerID,
		SessionToken: token,
		ChannelID:    channelID,
		Muted:        muted,
		Addr:         prevAddr,
		path:         prevPath,
		writeOOB:     prevOOB,
	}
	r.voiceByToken[token] = sess
	r.voiceByPeer[peerID] = sess
	ch := r.voiceChannels[channelID]
	if ch == nil {
		ch = make(map[uint64]*voiceSession)
		r.voiceChannels[channelID] = ch
	}
	ch[peerID] = sess
}

// SetVoiceSessionMuted updates the server-muted forwarding flag on a peer's VPS SFU voice session.
func (r *RelayServer) SetVoiceSessionMuted(channelID, peerID uint64, muted bool) {
	if channelID == 0 || peerID == 0 {
		return
	}
	r.mu.Lock()
	if ch := r.voiceChannels[channelID]; ch != nil {
		if sess, ok := ch[peerID]; ok {
			sess.Muted = muted
		}
	}
	r.mu.Unlock()
}

// ClearVoiceChannelMutes clears server-muted flags for all sessions in a voice channel (e.g. on ownerless survival).
func (r *RelayServer) ClearVoiceChannelMutes(channelID uint64) {
	if channelID == 0 {
		return
	}
	r.mu.Lock()
	if ch := r.voiceChannels[channelID]; ch != nil {
		for _, sess := range ch {
			sess.Muted = false
		}
	}
	r.mu.Unlock()
}

// UnregisterVoiceSession revokes a peer's VPS voice SFU session for channelID.
func (r *RelayServer) UnregisterVoiceSession(channelID, peerID uint64) {
	r.UnregisterVoiceSessionToken(channelID, peerID, 0)
}

// UnregisterVoiceSessionToken revokes a peer's VPS voice SFU session only when
// expectedToken is zero or matches the registered session's token.
func (r *RelayServer) UnregisterVoiceSessionToken(channelID, peerID, expectedToken uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	ch := r.voiceChannels[channelID]
	if ch == nil {
		return
	}
	if sess, ok := ch[peerID]; ok {
		if expectedToken != 0 && sess.SessionToken != expectedToken {
			return
		}
		r.removeVoiceSessionLocked(sess)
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

	case protocol.PacketVoicePing:
		r.handleVoicePing(conn, src, path, pkt)

	case protocol.PacketVoiceData:
		r.forwardVoice(conn, src, path, pkt)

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
	if targetOK && target.RoomCode == sender.RoomCode &&
		(sender.RoomID == 0 || target.RoomID == 0 || target.RoomID == sender.RoomID) {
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

func (r *RelayServer) allowVoiceLocked(sess *voiceSession, pktBytes int, now time.Time) bool {
	if r.voiceMaxPPS <= 0 && r.voiceMaxBPS <= 0 {
		return true
	}
	if sess.lastRefill.IsZero() {
		sess.lastRefill = now
		if r.voiceMaxPPS > 0 {
			sess.pktTokens = float64(r.voiceMaxPPS)
		}
		if r.voiceMaxBPS > 0 {
			burstBytes := float64(r.voiceMaxBPS)
			if burstBytes < 4096 {
				burstBytes = 4096
			}
			sess.byteTokens = burstBytes
		}
	} else {
		elapsed := now.Sub(sess.lastRefill).Seconds()
		if elapsed > 0 {
			if r.voiceMaxPPS > 0 {
				maxP := float64(r.voiceMaxPPS)
				sess.pktTokens += elapsed * maxP
				if sess.pktTokens > maxP {
					sess.pktTokens = maxP
				}
			}
			if r.voiceMaxBPS > 0 {
				maxB := float64(r.voiceMaxBPS)
				burstB := maxB
				if burstB < 4096 {
					burstB = 4096
				}
				sess.byteTokens += elapsed * maxB
				if sess.byteTokens > burstB {
					sess.byteTokens = burstB
				}
			}
			sess.lastRefill = now
		}
	}

	if r.voiceMaxPPS > 0 && sess.pktTokens < 1 {
		return false
	}
	if r.voiceMaxBPS > 0 && sess.byteTokens < float64(pktBytes) {
		return false
	}
	if r.voiceMaxPPS > 0 {
		sess.pktTokens -= 1
	}
	if r.voiceMaxBPS > 0 {
		sess.byteTokens -= float64(pktBytes)
	}
	return true
}

func (r *RelayServer) allowVoiceChannelEgressLocked(channelID uint64, egressBytes int, now time.Time) bool {
	if egressBytes <= 0 {
		return true
	}
	if r.voiceChanEgress == nil {
		r.voiceChanEgress = make(map[uint64]*echoBucket)
	}
	burst := float64(voiceChannelEgressBPS)
	b, ok := r.voiceChanEgress[channelID]
	if !ok {
		b = &echoBucket{lastRefill: now, tokens: burst}
		r.voiceChanEgress[channelID] = b
	} else {
		elapsed := now.Sub(b.lastRefill).Seconds()
		if elapsed > 0 {
			b.tokens += elapsed * burst
			if b.tokens > burst {
				b.tokens = burst
			}
			b.lastRefill = now
		}
	}
	if b.tokens < float64(egressBytes) {
		return false
	}
	b.tokens -= float64(egressBytes)
	return true
}

func (r *RelayServer) allowVoiceGlobalEgressLocked(egressBytes int, now time.Time) bool {
	if egressBytes <= 0 {
		return true
	}
	burst := float64(voiceGlobalEgressBPS)
	b := &r.voiceGlobalEgress
	if b.lastRefill.IsZero() {
		b.lastRefill = now
		b.tokens = burst
	} else {
		elapsed := now.Sub(b.lastRefill).Seconds()
		if elapsed > 0 {
			b.tokens += elapsed * burst
			if b.tokens > burst {
				b.tokens = burst
			}
			b.lastRefill = now
		}
	}
	if b.tokens < float64(egressBytes) {
		return false
	}
	b.tokens -= float64(egressBytes)
	return true
}

func (r *RelayServer) handleVoicePing(conn *net.UDPConn, src *net.UDPAddr, path udpPacketPath, pkt []byte) {
	frame, err := protocol.DecodeVoicePingFrame(pkt)
	if err != nil || frame.IsPong {
		return
	}

	now := time.Now()
	r.mu.Lock()
	sess, ok := r.voiceByToken[frame.SessionToken]
	if !ok || (frame.ChannelID != 0 && sess.ChannelID != frame.ChannelID) {
		r.mu.Unlock()
		return
	}
	if !r.allowVoiceLocked(sess, len(pkt), now) {
		r.mu.Unlock()
		r.voiceDroppedRateLimit.Add(1)
		return
	}

	var (
		replyChallenge uint64
		oob            []byte
	)
	switch {
	case sameRelayUDPAddr(sess.Addr, src):
		// Already return-routable at this exact IP:port; refresh kernel path OOB if needed.
		if !sameUDPPath(sess.path, path) {
			sess.path = path
			sess.writeOOB = udpPathControlMessage(src, path)
		}
		oob = sess.writeOOB

	case sess.pendingChallenge != 0 &&
		frame.Challenge == sess.pendingChallenge &&
		sameRelayUDPAddr(sess.pendingAddr, src) &&
		now.Sub(sess.pendingAt) <= voiceChallengeTTL:
		// Return-routability verified: peer echoed the server challenge sent to src.
		sess.Addr = cloneRelayUDPAddr(src)
		sess.path = path
		sess.writeOOB = udpPathControlMessage(src, path)
		sess.pendingAddr = nil
		sess.pendingPath = udpPacketPath{}
		sess.pendingOOB = nil
		sess.pendingChallenge = 0
		sess.pendingAt = time.Time{}
		oob = sess.writeOOB

	default:
		// New or migrated UDP source address: issue a return-routability challenge
		// without promoting sess.Addr yet so spoofed IPs receive zero SFU fan-out.
		if sess.pendingChallenge == 0 || !sameRelayUDPAddr(sess.pendingAddr, src) || now.Sub(sess.pendingAt) > voiceChallengeTTL {
			sess.pendingAddr = cloneRelayUDPAddr(src)
			sess.pendingPath = path
			sess.pendingOOB = udpPathControlMessage(src, path)
			sess.pendingChallenge = randomUint64()
			sess.pendingAt = now
		} else if !sameUDPPath(sess.pendingPath, path) {
			sess.pendingPath = path
			sess.pendingOOB = udpPathControlMessage(src, path)
		}
		replyChallenge = sess.pendingChallenge
		oob = sess.pendingOOB
	}
	peerID := sess.PeerID
	chanID := sess.ChannelID
	r.mu.Unlock()

	pong := protocol.EncodeVoicePingFrame(protocol.VoicePingFrame{
		IsPong:       true,
		SessionToken: 0,
		ChannelID:    chanID,
		SenderPeerID: peerID,
		Nonce:        frame.Nonce,
		Timestamp:    frame.Timestamp,
		Challenge:    replyChallenge,
	})
	_, _ = writeUDPPacketOOB(conn, pong, src, oob)
}

func (r *RelayServer) forwardVoice(conn *net.UDPConn, src *net.UDPAddr, path udpPacketPath, pkt []byte) {
	if len(pkt) < protocol.VoiceHeaderSize || len(pkt) > maxVoiceUDPPacketBytes || pkt[0] != protocol.CustomMagic || pkt[1] != protocol.FrameVoiceData {
		return
	}
	sessionToken := binary.BigEndian.Uint64(pkt[2:10])
	channelID := binary.BigEndian.Uint64(pkt[10:18])
	payloadLen := len(pkt) - protocol.VoiceHeaderSize

	now := time.Now()
	var targetBuf [16]voiceTarget
	targets := targetBuf[:0]

	r.mu.Lock()
	sender, ok := r.voiceByToken[sessionToken]
	if !ok || sender.ChannelID != channelID {
		r.mu.Unlock()
		return
	}

	// Never bind sender.Addr or fan out voice datagrams from an unverified UDP source address.
	if !sameRelayUDPAddr(sender.Addr, src) {
		r.mu.Unlock()
		return
	}
	if !sameUDPPath(sender.path, path) {
		sender.path = path
		sender.writeOOB = udpPathControlMessage(src, path)
	}

	if payloadLen == 0 || sender.Muted {
		r.mu.Unlock()
		return
	}

	if !r.allowVoiceLocked(sender, len(pkt), now) {
		r.mu.Unlock()
		r.voiceDroppedRateLimit.Add(1)
		return
	}

	senderPeerID := sender.PeerID
	if ch := r.voiceChannels[channelID]; len(ch) > 1 {
		for pid, peer := range ch {
			if pid == senderPeerID || peer.Addr == nil {
				continue
			}
			// Deduplicate identical destination IP:port and bound fan-out per destination IP
			// to prevent multi-session UDP amplification toward a single victim IP.
			dup := false
			sameIPCount := 0
			for _, existing := range targets {
				if existing.addr.IP.Equal(peer.Addr.IP) {
					if existing.addr.Port == peer.Addr.Port {
						dup = true
						break
					}
					sameIPCount++
				}
			}
			if dup || sameIPCount >= maxVoiceTargetsPerIP {
				continue
			}
			targets = append(targets, voiceTarget{
				addr: peer.Addr,
				oob:  peer.writeOOB,
			})
		}
	}
	if len(targets) > 0 {
		egressBytes := len(pkt) * len(targets)
		if !r.allowVoiceChannelEgressLocked(channelID, egressBytes, now) || !r.allowVoiceGlobalEgressLocked(egressBytes, now) {
			r.mu.Unlock()
			r.voiceDroppedRateLimit.Add(1)
			return
		}
	}
	r.mu.Unlock()

	if len(targets) == 0 {
		return
	}

	// Scrub sender's secret SessionToken and stamp the authenticated SenderPeerID
	// in place so peers cannot spoof another speaker's identity; ciphertext payload
	// is fanned out verbatim with zero decryption.
	binary.BigEndian.PutUint64(pkt[2:10], 0)
	binary.BigEndian.PutUint64(pkt[18:26], senderPeerID)

	pktBytes := uint64(len(pkt))
	for _, t := range targets {
		if _, err := writeUDPPacketOOB(conn, pkt, t.addr, t.oob); err == nil {
			r.voiceForwardedPackets.Add(1)
			r.voiceForwardedBytes.Add(pktBytes)
		}
	}
}
