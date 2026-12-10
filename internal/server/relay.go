package server

import (
	"context"
	"errors"
	"log"
	"net"
	"sync"
	"sync/atomic"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

// RelaySession tracks an authorized peer's current public UDP address for fallback relay.
type RelaySession struct {
	PeerID       uint64
	SessionToken uint64
	RoomCode     string
	Addr         *net.UDPAddr
	path         udpPacketPath
}

type udpPacketPath struct {
	valid   bool
	ifindex uint32
	dst     net.IP
}

// RelayServer handles lightweight endpoint reflection (Echo/STUN-like) and
// authenticated end-to-end encrypted WireGuard packet forwarding when P2P fails.
type RelayServer struct {
	addr string

	forwardedPackets atomic.Uint64

	mu       sync.RWMutex
	bound    string
	byToken  map[uint64]*RelaySession
	byPeerID map[uint64]*RelaySession
}

// NewRelayServer constructs a UDP relay & address reflection service.
func NewRelayServer(addr string) *RelayServer {
	return &RelayServer{
		addr:     addr,
		byToken:  make(map[uint64]*RelaySession),
		byPeerID: make(map[uint64]*RelaySession),
	}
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

// RegisterSession authorizes a room member to use the UDP relay.
func (r *RelayServer) RegisterSession(roomCode string, peerID, token uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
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
	if existing, ok := r.byPeerID[peerID]; ok && existing.SessionToken == token && existing.RoomCode == roomCode {
		return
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

func (r *RelayServer) forwardRelay(conn *net.UDPConn, src *net.UDPAddr, path udpPacketPath, frame protocol.RelayFrame) {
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
	if frame.TargetPeerID == 0 || len(frame.Payload) == 0 {
		r.mu.Unlock()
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
	// Count before sending (and roll back on write error) so any receiver
	// observing the forwarded datagram also observes the updated counter.
	r.forwardedPackets.Add(1)
	if _, err := writeUDPPacket(conn, out, targetAddr, targetPath); err != nil {
		r.forwardedPackets.Add(^uint64(0))
	}
}
