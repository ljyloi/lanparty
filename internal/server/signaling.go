package server

import (
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

const (
	wsWriteTimeout = 5 * time.Second
	wsPongWait     = 45 * time.Second
	wsPingPeriod   = 20 * time.Second
)

var wsUpgrader = websocket.Upgrader{
	ReadBufferSize:  4096,
	WriteBufferSize: 4096,
	CheckOrigin:     func(_ *http.Request) bool { return true },
}

type wsClient struct {
	conn *websocket.Conn

	writeMu  sync.Mutex
	mu       sync.RWMutex
	roomCode string
	peerID   uint64
	role     protocol.Role
	virtIP   string
	wgPubKey string
}

func (c *wsClient) send(msgType protocol.MessageType, payload any) error {
	data, err := protocol.MarshalEnvelope(msgType, payload)
	if err != nil {
		return err
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	_ = c.conn.SetWriteDeadline(time.Now().Add(wsWriteTimeout))
	return c.conn.WriteMessage(websocket.TextMessage, data)
}

func (c *wsClient) sendError(code, msg string) {
	_ = c.send(protocol.MsgError, protocol.ErrorPayload{
		Code:    code,
		Message: msg,
	})
}

type signalingHub struct {
	mu      sync.RWMutex
	clients map[uint64]*wsClient            // peerID -> client
	rooms   map[string]map[uint64]*wsClient // roomCode -> peerID -> client
	hosts   map[string]*wsClient            // roomCode -> host client
}

func newSignalingHub() *signalingHub {
	return &signalingHub{
		clients: make(map[uint64]*wsClient),
		rooms:   make(map[string]map[uint64]*wsClient),
		hosts:   make(map[string]*wsClient),
	}
}

func (h *signalingHub) register(roomCode string, peerID uint64, role protocol.Role, c *wsClient) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.clients[peerID] = c
	if h.rooms[roomCode] == nil {
		h.rooms[roomCode] = make(map[uint64]*wsClient)
	}
	h.rooms[roomCode][peerID] = c
	if role == protocol.RoleHost {
		h.hosts[roomCode] = c
	}
}

func (h *signalingHub) unregister(roomCode string, peerID uint64, roomClosed bool) (host *wsClient, others []*wsClient) {
	h.mu.Lock()
	defer h.mu.Unlock()

	delete(h.clients, peerID)
	members := h.rooms[roomCode]
	if members != nil {
		delete(members, peerID)
	}

	if roomClosed {
		for pid, cl := range members {
			others = append(others, cl)
			delete(h.clients, pid)
		}
		delete(h.rooms, roomCode)
		delete(h.hosts, roomCode)
		return nil, others
	}

	host = h.hosts[roomCode]
	if len(members) == 0 {
		delete(h.rooms, roomCode)
		delete(h.hosts, roomCode)
	}
	return host, nil
}

func (h *signalingHub) hostOf(roomCode string) *wsClient {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.hosts[roomCode]
}

func (s *Server) handleSignalingWS(w http.ResponseWriter, r *http.Request) {
	conn, err := wsUpgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("[signaling] upgrade failed: %v", err)
		return
	}

	client := &wsClient{conn: conn}
	defer func() {
		s.cleanupClient(client)
		_ = conn.Close()
	}()

	conn.SetReadLimit(64 * 1024)
	_ = conn.SetReadDeadline(time.Now().Add(wsPongWait))
	conn.SetPongHandler(func(string) error {
		return conn.SetReadDeadline(time.Now().Add(wsPongWait))
	})

	done := make(chan struct{})
	defer close(done)

	// Periodic WebSocket ping to detect dead clients quickly and clean up zombie rooms.
	go func() {
		ticker := time.NewTicker(wsPingPeriod)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				client.writeMu.Lock()
				_ = conn.SetWriteDeadline(time.Now().Add(wsWriteTimeout))
				err := conn.WriteMessage(websocket.PingMessage, nil)
				client.writeMu.Unlock()
				if err != nil {
					_ = conn.Close()
					return
				}
			}
		}
	}()

	for {
		_, raw, err := conn.ReadMessage()
		if err != nil {
			if !websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
				log.Printf("[signaling] read closed: %v", err)
			}
			return
		}
		_ = conn.SetReadDeadline(time.Now().Add(wsPongWait))

		var env protocol.Envelope
		if err := json.Unmarshal(raw, &env); err != nil {
			client.sendError("invalid_json", "malformed signaling envelope")
			continue
		}

		switch env.Type {
		case protocol.MsgJoinRoom:
			s.onJoinRoom(client, env)
		case protocol.MsgLeaveRoom:
			s.cleanupClient(client)
		case protocol.MsgListRooms:
			s.onListRooms(client, env)
		case protocol.MsgPing:
			_ = client.send(protocol.MsgPong, nil)
		default:
			client.sendError("unsupported_type", "unsupported signaling message type")
		}
	}
}

func (s *Server) onJoinRoom(client *wsClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.JoinRoomRequest](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}

	// Clean up any previous room membership on this same connection first.
	s.cleanupClient(client)

	member, peers, err := s.lobby.Join(req)
	if err != nil {
		client.sendError(errorCodeFor(err), err.Error())
		return
	}

	relayAddr := s.advertisedRelayAddr()
	s.relay.RegisterSession(req.RoomCode, member.PeerID, member.RelayToken)

	client.mu.Lock()
	client.roomCode = req.RoomCode
	client.peerID = member.PeerID
	client.role = member.Role
	client.virtIP = member.VirtualIP
	client.wgPubKey = member.WGPubKey
	client.mu.Unlock()

	s.hub.register(req.RoomCode, member.PeerID, member.Role, client)

	peerInfos := make([]protocol.PeerInfo, 0, len(peers))
	for _, p := range peers {
		peerInfos = append(peerInfos, memberToPeerInfo(p, relayAddr))
	}

	// In star topology, notify the Host before returning room_joined to the Guest
	// so the Host has the Guest's WireGuard public key configured before the first handshake arrives.
	var hostClient *wsClient
	if member.Role == protocol.RoleGuest {
		hostClient = s.hub.hostOf(req.RoomCode)
		if hostClient != nil {
			hostClient.mu.RLock()
			hostVirtIP := hostClient.virtIP
			hostClient.mu.RUnlock()
			_ = hostClient.send(protocol.MsgPeerSync, protocol.PeerSyncEvent{
				RoomCode:   req.RoomCode,
				AssignedIP: hostVirtIP,
				Peer:       memberToPeerInfo(member, relayAddr),
			})
		}
	}

	resp := protocol.RoomJoinedResponse{
		RoomCode:   req.RoomCode,
		PeerID:     member.PeerID,
		Role:       member.Role,
		AssignedIP: member.VirtualIP,
		SubnetCIDR: s.cfg.SubnetCIDR,
		MTU:        s.cfg.MTU,
		RelayAddr:  relayAddr,
		RelayToken: member.RelayToken,
		Peers:      peerInfos,
	}
	if err := client.send(protocol.MsgRoomJoined, resp); err != nil {
		log.Printf("[signaling] failed to send room_joined: %v", err)
		s.cleanupClient(client)
		return
	}

	// Coordinate simultaneous UDP hole punching (LAN / IPv6 4-over-6 / IPv4 NAT)
	// between the newly joined Guest and the Host Hub.
	if member.Role == protocol.RoleGuest && hostClient != nil && len(peers) > 0 {
		hostMember := peers[0]
		startAtMs := time.Now().Add(100 * time.Millisecond).UnixMilli()

		if guestCandidates := member.Endpoints.CandidateList(); len(guestCandidates) > 0 {
			_ = hostClient.send(protocol.MsgPunchStart, protocol.PunchStartEvent{
				RoomCode:   req.RoomCode,
				TargetID:   member.PeerID,
				Candidates: guestCandidates,
				StartAtMs:  startAtMs,
			})
		}
		if hostCandidates := hostMember.Endpoints.CandidateList(); len(hostCandidates) > 0 {
			_ = client.send(protocol.MsgPunchStart, protocol.PunchStartEvent{
				RoomCode:   req.RoomCode,
				TargetID:   hostMember.PeerID,
				Candidates: hostCandidates,
				StartAtMs:  startAtMs,
			})
		}
	}

	log.Printf("[signaling] peer joined room=%s role=%s peer_id=%d ip=%s",
		req.RoomCode, member.Role, member.PeerID, member.VirtualIP)
}

func (s *Server) cleanupClient(client *wsClient) {
	client.mu.Lock()
	roomCode := client.roomCode
	peerID := client.peerID
	virtIP := client.virtIP
	wgPubKey := client.wgPubKey
	client.roomCode = ""
	client.peerID = 0
	client.mu.Unlock()

	if roomCode == "" || peerID == 0 {
		return
	}

	_, roomClosed := s.lobby.Leave(roomCode, peerID)
	if roomClosed {
		s.relay.UnregisterRoom(roomCode)
	} else {
		s.relay.UnregisterSession(peerID)
	}

	host, others := s.hub.unregister(roomCode, peerID, roomClosed)

	leftEvt := protocol.PeerLeftEvent{
		RoomCode:   roomCode,
		PeerID:     peerID,
		VirtualIP:  virtIP,
		WGPubKey:   wgPubKey,
		RoomClosed: roomClosed,
	}

	if roomClosed {
		for _, cl := range others {
			cl.mu.Lock()
			if cl.roomCode == roomCode {
				cl.roomCode = ""
				cl.peerID = 0
			}
			cl.mu.Unlock()
			_ = cl.send(protocol.MsgPeerLeft, leftEvt)
		}
		log.Printf("[signaling] room closed room=%s host_peer=%d", roomCode, peerID)
		return
	}

	if host != nil {
		_ = host.send(protocol.MsgPeerLeft, leftEvt)
	}
	log.Printf("[signaling] peer left room=%s peer_id=%d ip=%s", roomCode, peerID, virtIP)
}

func (s *Server) advertisedRelayAddr() string {
	if s.cfg.PublicRelay != "" {
		return s.cfg.PublicRelay
	}
	return s.relay.BoundAddr()
}

func memberToPeerInfo(m *Member, relayAddr string) protocol.PeerInfo {
	return protocol.PeerInfo{
		PeerID:     m.PeerID,
		PlayerName: m.PlayerName,
		Role:       m.Role,
		VirtualIP:  m.VirtualIP,
		WGPubKey:   m.WGPubKey,
		Candidates: m.Endpoints.CandidateList(),
		Relay:      relayAddr,
	}
}

func (s *Server) onListRooms(client *wsClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.ListRoomsRequest](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}
	rooms, err := s.lobby.ListRooms(req.GroupSecret)
	if err != nil {
		client.sendError(errorCodeFor(err), err.Error())
		return
	}
	_ = client.send(protocol.MsgRoomList, rooms)
}

func errorCodeFor(err error) string {
	switch {
	case errors.Is(err, ErrUnauthorized):
		return "unauthorized"
	case errors.Is(err, ErrInvalidPassword):
		return "invalid_password"
	case errors.Is(err, ErrRoomExists):
		return "room_exists"
	case errors.Is(err, ErrRoomNotFound):
		return "room_not_found"
	case errors.Is(err, ErrRoomFull):
		return "room_full"
	case errors.Is(err, ErrInvalidRoomCode):
		return "invalid_room_code"
	case errors.Is(err, ErrDuplicatePubKey):
		return "duplicate_pubkey"
	default:
		return "join_failed"
	}
}
