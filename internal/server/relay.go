package server

import (
	"context"
	"errors"
	"log"
	"net"
	"sync"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

// RelaySession tracks an authorized peer's current public UDP address for fallback relay.
type RelaySession struct {
	PeerID       uint64
	SessionToken uint64
	RoomCode     string
	Addr         *net.UDPAddr
}

// RelayServer handles lightweight endpoint reflection (Echo/STUN-like) and
// authenticated end-to-end encrypted WireGuard packet forwarding when P2P fails.
type RelayServer struct {
	addr string

	mu       sync.RWMutex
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

// UnregisterSession revokes relay access when a peer disconnects.
func (r *RelayServer) UnregisterSession(peerID uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if sess, ok := r.byPeerID[peerID]; ok {
		delete(r.byToken, sess.SessionToken)
		delete(r.byPeerID, peerID)
	}
}

// Run starts the UDP listener until ctx is canceled.
func (r *RelayServer) Run(ctx context.Context) error {
	udpAddr, err := net.ResolveUDPAddr("udp", r.addr)
	if err != nil {
		return err
	}
	conn, err := net.ListenUDP("udp", udpAddr)
	if err != nil {
		return err
	}
	defer conn.Close()

	go func() {
		<-ctx.Done()
		_ = conn.Close()
	}()

	log.Printf("[relay] listening on UDP %s", conn.LocalAddr())

	buf := make([]byte, 2048)
	for {
		n, src, err := conn.ReadFromUDP(buf)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			log.Printf("[relay] read error: %v", err)
			continue
		}
		r.handlePacket(conn, src, buf[:n])
	}
}

func (r *RelayServer) handlePacket(conn *net.UDPConn, src *net.UDPAddr, pkt []byte) {
	switch protocol.ClassifyPacket(pkt) {
	case protocol.PacketEchoReq:
		// Lightweight public endpoint discovery (works for both IPv4 NAT & IPv6 privacy address).
		resp := append([]byte{protocol.CustomMagic, protocol.FrameEchoResp}, []byte(src.String())...)
		_, _ = conn.WriteToUDP(resp, src)

	case protocol.PacketRelayData:
		frame, err := protocol.DecodeRelayFrame(pkt)
		if err != nil {
			return
		}
		r.forwardRelay(conn, src, frame)

	default:
		// Drop unrecognized or unauthenticated traffic silently.
	}
}

func (r *RelayServer) forwardRelay(conn *net.UDPConn, src *net.UDPAddr, frame protocol.RelayFrame) {
	r.mu.Lock()
	sender, ok := r.byToken[frame.SessionToken]
	if !ok {
		r.mu.Unlock()
		return
	}
	// Refresh sender's reflexive UDP address (handles NAT rebinding).
	sender.Addr = src

	target, targetOK := r.byPeerID[frame.TargetPeerID]
	var targetAddr *net.UDPAddr
	if targetOK && target.RoomCode == sender.RoomCode {
		targetAddr = target.Addr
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
	_, _ = conn.WriteToUDP(out, targetAddr)
}
