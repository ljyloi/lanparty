package server

import (
	"encoding/json"
	"errors"
	"log"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

const (
	wsWriteTimeout              = 5 * time.Second
	wsPongWait                  = 45 * time.Second
	wsPingPeriod                = 20 * time.Second
	wsSendQueueSize             = 64
	wsEndpointUpdateMinInterval = 250 * time.Millisecond
)

var wsUpgrader = websocket.Upgrader{
	ReadBufferSize:  4096,
	WriteBufferSize: 4096,
	// Native CLI/GUI clients do not send a browser Origin header; reject browser
	// cross-origin WebSocket upgrades to mitigate CSWSH against localhost/LAN servers.
	CheckOrigin: func(r *http.Request) bool { return r.Header.Get("Origin") == "" },
}

type wsClient struct {
	conn      *websocket.Conn
	sendCh    chan []byte
	doneCh    chan struct{}
	closeOnce sync.Once

	mu                 sync.RWMutex
	roomCode           string
	roomID             uint64
	connID             uint64
	peerID             uint64
	role               protocol.Role
	virtIP             string
	wgPubKey           string
	lastEndpointUpdate time.Time
}

func newWSClient(conn *websocket.Conn) *wsClient {
	return &wsClient{
		conn:   conn,
		sendCh: make(chan []byte, wsSendQueueSize),
		doneCh: make(chan struct{}),
	}
}

func (c *wsClient) close() {
	c.closeOnce.Do(func() {
		close(c.doneCh)
		_ = c.conn.Close()
	})
}

func (c *wsClient) send(msgType protocol.MessageType, payload any) error {
	data, err := protocol.MarshalEnvelope(msgType, payload)
	if err != nil {
		return err
	}
	return c.sendRaw(data)
}

func (c *wsClient) sendRaw(data []byte) error {
	select {
	case <-c.doneCh:
		return errors.New("websocket client closed")
	default:
	}
	select {
	case <-c.doneCh:
		return errors.New("websocket client closed")
	case c.sendCh <- data:
		return nil
	default:
		// Drop slow consumers so a stalled socket can never block room broadcasts.
		c.close()
		return errors.New("websocket send queue full")
	}
}

func (c *wsClient) writePump() {
	ticker := time.NewTicker(wsPingPeriod)
	defer func() {
		ticker.Stop()
		c.close()
	}()

	for {
		select {
		case <-c.doneCh:
			return
		case data := <-c.sendCh:
			_ = c.conn.SetWriteDeadline(time.Now().Add(wsWriteTimeout))
			if err := c.conn.WriteMessage(websocket.TextMessage, data); err != nil {
				return
			}
		case <-ticker.C:
			_ = c.conn.SetWriteDeadline(time.Now().Add(wsWriteTimeout))
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

func (c *wsClient) sendError(code, msg string) {
	_ = c.send(protocol.MsgError, protocol.ErrorPayload{
		Code:    code,
		Message: msg,
	})
}

type signalingHub struct {
	mu          sync.RWMutex
	all         map[*wsClient]struct{}          // all active WS connections (for graceful shutdown)
	clients     map[uint64]*wsClient            // peerID -> client
	peerRoomID  map[uint64]uint64               // peerID -> RoomID
	rooms       map[string]map[uint64]*wsClient // roomCode -> peerID -> client
	hosts       map[string]*wsClient            // roomCode -> host client
	hostRoomIDs map[string]uint64               // roomCode -> host's RoomID
}

func newSignalingHub() *signalingHub {
	return &signalingHub{
		all:         make(map[*wsClient]struct{}),
		clients:     make(map[uint64]*wsClient),
		peerRoomID:  make(map[uint64]uint64),
		rooms:       make(map[string]map[uint64]*wsClient),
		hosts:       make(map[string]*wsClient),
		hostRoomIDs: make(map[string]uint64),
	}
}

func (h *signalingHub) track(c *wsClient) {
	h.mu.Lock()
	h.all[c] = struct{}{}
	h.mu.Unlock()
}

func (h *signalingHub) untrack(c *wsClient) {
	h.mu.Lock()
	delete(h.all, c)
	h.mu.Unlock()
}

func (h *signalingHub) closeAll() {
	h.mu.Lock()
	conns := make([]*wsClient, 0, len(h.all))
	for c := range h.all {
		conns = append(conns, c)
	}
	h.mu.Unlock()
	for _, c := range conns {
		c.close()
	}
}

func (h *signalingHub) register(roomCode string, roomID, peerID uint64, role protocol.Role, c *wsClient) (replaced *wsClient) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if prev, ok := h.clients[peerID]; ok && prev != c {
		replaced = prev
	}
	h.clients[peerID] = c
	h.peerRoomID[peerID] = roomID
	if h.rooms[roomCode] == nil {
		h.rooms[roomCode] = make(map[uint64]*wsClient)
	}
	h.rooms[roomCode][peerID] = c
	if role == protocol.RoleHost {
		h.hosts[roomCode] = c
		h.hostRoomIDs[roomCode] = roomID
	}
	return replaced
}

func (h *signalingHub) detachClient(roomCode string, peerID uint64, c *wsClient) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.clients[peerID] == c {
		delete(h.clients, peerID)
		delete(h.peerRoomID, peerID)
	}
	if members := h.rooms[roomCode]; members != nil && members[peerID] == c {
		delete(members, peerID)
		if len(members) == 0 {
			delete(h.rooms, roomCode)
		}
	}
	if h.hosts[roomCode] == c {
		delete(h.hosts, roomCode)
		delete(h.hostRoomIDs, roomCode)
	}
}

func (h *signalingHub) unregisterPeers(roomCode string, roomID, leavingPeerID uint64, evictedPeerIDs []uint64, roomClosed bool) (host *wsClient, others []*wsClient) {
	h.mu.Lock()
	defer h.mu.Unlock()

	evictSet := make(map[uint64]struct{}, len(evictedPeerIDs)+1)
	for _, pid := range evictedPeerIDs {
		evictSet[pid] = struct{}{}
	}
	evictSet[leavingPeerID] = struct{}{}

	members := h.rooms[roomCode]
	for pid := range evictSet {
		if rid, ok := h.peerRoomID[pid]; ok && roomID != 0 && rid != roomID {
			continue
		}
		if cl, ok := h.clients[pid]; ok {
			if roomClosed && pid != leavingPeerID {
				others = append(others, cl)
			}
			delete(h.clients, pid)
			delete(h.peerRoomID, pid)
		}
		if members != nil {
			delete(members, pid)
		}
	}

	if members != nil && len(members) == 0 {
		delete(h.rooms, roomCode)
	}

	if roomClosed {
		if h.hostRoomIDs[roomCode] == roomID || roomID == 0 {
			delete(h.hosts, roomCode)
			delete(h.hostRoomIDs, roomCode)
		}
		return nil, others
	}

	if h.hostRoomIDs[roomCode] == roomID || roomID == 0 {
		host = h.hosts[roomCode]
		if len(h.rooms[roomCode]) == 0 {
			delete(h.hosts, roomCode)
			delete(h.hostRoomIDs, roomCode)
		}
	}
	return host, nil
}

func (h *signalingHub) hostOf(roomCode string) *wsClient {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.hosts[roomCode]
}

func (h *signalingHub) membersOf(roomCode string, excludePeerID uint64) []*wsClient {
	h.mu.RLock()
	defer h.mu.RUnlock()
	members := h.rooms[roomCode]
	if len(members) == 0 {
		return nil
	}
	out := make([]*wsClient, 0, len(members))
	for pid, cl := range members {
		if excludePeerID != 0 && pid == excludePeerID {
			continue
		}
		out = append(out, cl)
	}
	return out
}

func (s *Server) handleSignalingWS(w http.ResponseWriter, r *http.Request) {
	if s.cfg.MaxWSConns > 0 {
		if cur := s.activeWS.Add(1); int(cur) > s.cfg.MaxWSConns {
			s.activeWS.Add(-1)
			http.Error(w, "too many websocket connections", http.StatusServiceUnavailable)
			return
		}
		defer s.activeWS.Add(-1)
	}

	conn, err := wsUpgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("[signaling] upgrade failed: %v", err)
		return
	}

	client := newWSClient(conn)
	s.hub.track(client)
	defer func() {
		s.hub.untrack(client)
		s.cleanupClient(client, false)
		client.close()
	}()

	conn.SetReadLimit(64 * 1024)
	_ = conn.SetReadDeadline(time.Now().Add(wsPongWait))
	conn.SetPongHandler(func(string) error {
		return conn.SetReadDeadline(time.Now().Add(wsPongWait))
	})

	go client.writePump()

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
			s.cleanupClient(client, true)
		case protocol.MsgEndpointsUpdate:
			s.onEndpointsUpdate(client, env)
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
	s.cleanupClient(client, true)

	member, peers, resumed, err := s.lobby.JoinOrResume(req)
	if err != nil {
		client.sendError(errorCodeFor(err), err.Error())
		return
	}

	relayAddr := s.advertisedRelayAddr()
	if resumed {
		s.relay.EnsureSession(req.RoomCode, member.PeerID, member.RelayToken)
	} else {
		s.relay.RegisterSession(req.RoomCode, member.PeerID, member.RelayToken)
	}

	client.mu.Lock()
	client.roomCode = req.RoomCode
	client.roomID = member.RoomID
	client.connID = member.ConnID
	client.peerID = member.PeerID
	client.role = member.Role
	client.virtIP = member.VirtualIP
	client.wgPubKey = member.WGPubKey
	client.mu.Unlock()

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

	roster := s.lobby.RoomRoster(req.RoomCode)
	resp := protocol.RoomJoinedResponse{
		RoomCode:    req.RoomCode,
		PeerID:      member.PeerID,
		Role:        member.Role,
		AssignedIP:  member.VirtualIP,
		SubnetCIDR:  s.cfg.SubnetCIDR,
		MTU:         s.cfg.MTU,
		RelayAddr:   relayAddr,
		Echo2Addr:   s.advertisedEcho2Addr(),
		RelayToken:  member.RelayToken,
		ResumeToken: member.ResumeToken,
		Peers:       peerInfos,
		Members:     roster,
	}
	joinedFrame, marshalErr := protocol.MarshalEnvelope(protocol.MsgRoomJoined, resp)
	if marshalErr != nil {
		log.Printf("[signaling] failed to marshal room_joined: %v", marshalErr)
		s.cleanupClient(client, !resumed)
		return
	}

	// Enqueue room_joined before registering into the hub so no concurrent
	// room_roster / peer_sync broadcast can overtake room_joined on the wire.
	if sendErr := client.sendRaw(joinedFrame); sendErr != nil {
		log.Printf("[signaling] failed to send room_joined: %v", sendErr)
		s.cleanupClient(client, !resumed)
		return
	}
	replaced := s.hub.register(req.RoomCode, member.RoomID, member.PeerID, member.Role, client)

	if replaced != nil {
		replaced.mu.Lock()
		if replaced.roomCode == req.RoomCode && replaced.peerID == member.PeerID {
			replaced.roomCode = ""
			replaced.roomID = 0
			replaced.connID = 0
			replaced.peerID = 0
		}
		replaced.mu.Unlock()
		replaced.close()
	}

	// Coordinate simultaneous UDP hole punching (LAN / IPv6 4-over-6 / IPv4 NAT + Symmetric NAT strategies)
	// between the newly joined or resumed peer and its hub counterpart.
	if member.Role == protocol.RoleGuest && hostClient != nil && len(peers) > 0 {
		hostMember := peers[0]
		startAtMs := time.Now().Add(100 * time.Millisecond).UnixMilli()
		s.sendPunchPair(req.RoomCode, startAtMs, hostClient, hostMember, client, member)
	} else if member.Role == protocol.RoleHost && resumed {
		hostInfo := memberToPeerInfo(member, relayAddr)
		peersByID := make(map[uint64]*Member, len(peers))
		for _, p := range peers {
			peersByID[p.PeerID] = p
		}
		startAtMs := time.Now().Add(100 * time.Millisecond).UnixMilli()
		for _, gClient := range s.hub.membersOf(req.RoomCode, member.PeerID) {
			gClient.mu.RLock()
			gPeerID := gClient.peerID
			gVirtIP := gClient.virtIP
			gClient.mu.RUnlock()

			_ = gClient.send(protocol.MsgPeerSync, protocol.PeerSyncEvent{
				RoomCode:   req.RoomCode,
				AssignedIP: gVirtIP,
				Peer:       hostInfo,
			})
			if gMember := peersByID[gPeerID]; gMember != nil {
				s.sendPunchPair(req.RoomCode, startAtMs, client, member, gClient, gMember)
			}
		}
	}

	s.broadcastRoster(req.RoomCode, member.PeerID)

	action := "joined"
	if resumed {
		action = "resumed"
	}
	log.Printf("[signaling] peer %s room=%s role=%s peer_id=%d ip=%s",
		action, req.RoomCode, member.Role, member.PeerID, member.VirtualIP)
}

func (s *Server) cleanupClient(client *wsClient, immediate bool) {
	client.mu.Lock()
	roomCode := client.roomCode
	roomID := client.roomID
	connID := client.connID
	peerID := client.peerID
	virtIP := client.virtIP
	wgPubKey := client.wgPubKey
	client.roomCode = ""
	client.roomID = 0
	client.connID = 0
	client.peerID = 0
	client.mu.Unlock()

	if roomCode == "" || peerID == 0 {
		return
	}

	if immediate || s.cfg.ReconnectGrace <= 0 {
		s.finalizeLeave(roomCode, roomID, connID, peerID, virtIP, wgPubKey, false, 0)
		return
	}

	s.hub.detachClient(roomCode, peerID, client)
	gen, ok := s.lobby.MarkDisconnectedForConn(roomCode, peerID, connID)
	if !ok {
		return
	}
	s.broadcastRoster(roomCode, 0)

	grace := s.cfg.ReconnectGrace
	log.Printf("[signaling] peer disconnected (grace=%s) room=%s peer_id=%d ip=%s",
		grace, roomCode, peerID, virtIP)

	s.scheduleGraceTimer(grace, func() {
		s.finalizeLeave(roomCode, roomID, connID, peerID, virtIP, wgPubKey, true, gen)
	})
}

func (s *Server) finalizeLeave(roomCode string, roomID, connID, peerID uint64, virtIP, wgPubKey string, fromGrace bool, expectedGen uint64) {
	var (
		left           *Member
		evictedPeerIDs []uint64
		roomClosed     bool
	)
	if fromGrace {
		left, evictedPeerIDs, roomClosed = s.lobby.ExpireDisconnectedDetailed(roomCode, peerID, expectedGen)
	} else {
		left, evictedPeerIDs, roomClosed = s.lobby.LeaveForConn(roomCode, peerID, connID)
	}
	if left == nil {
		return
	}
	if left.RoomID != 0 {
		roomID = left.RoomID
	}

	if roomClosed {
		s.relay.UnregisterPeers(evictedPeerIDs)
	} else {
		s.relay.UnregisterSession(peerID)
	}

	host, others := s.hub.unregisterPeers(roomCode, roomID, peerID, evictedPeerIDs, roomClosed)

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
			if cl.roomCode == roomCode && (roomID == 0 || cl.roomID == roomID) {
				cl.roomCode = ""
				cl.roomID = 0
				cl.connID = 0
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
	s.broadcastRoster(roomCode, 0)
	log.Printf("[signaling] peer left room=%s peer_id=%d ip=%s", roomCode, peerID, virtIP)
}

func (s *Server) broadcastRoster(roomCode string, excludePeerID uint64) {
	roster := s.lobby.RoomRoster(roomCode)
	if len(roster) == 0 {
		return
	}
	evt := protocol.RoomRosterEvent{
		RoomCode: roomCode,
		Members:  roster,
	}
	for _, cl := range s.hub.membersOf(roomCode, excludePeerID) {
		_ = cl.send(protocol.MsgRoomRoster, evt)
	}
}

func (s *Server) advertisedRelayAddr() string {
	if s.cfg.PublicRelay != "" {
		return s.cfg.PublicRelay
	}
	return s.relay.BoundAddr()
}

func (s *Server) advertisedEcho2Addr() string {
	if s.cfg.PublicEcho2 != "" {
		return s.cfg.PublicEcho2
	}
	if s.echo2 == nil {
		return ""
	}
	bound := s.echo2.BoundAddr()
	if bound == "" {
		return ""
	}
	if s.cfg.PublicRelay != "" {
		pubHost, _, err1 := net.SplitHostPort(s.cfg.PublicRelay)
		_, boundPort, err2 := net.SplitHostPort(bound)
		if err1 == nil && err2 == nil && pubHost != "" && boundPort != "" {
			return net.JoinHostPort(pubHost, boundPort)
		}
	}
	return bound
}

func isEasyIPv4NAT(t protocol.NATType) bool {
	return t == protocol.NATPublic || t == protocol.NATCone
}

// negotiatePunchStrategy selects the optimal IPv4 hole-punching strategy pair
// given both peers' dual-port NAT classifications:
//   - SymmetricSeq <-> SymmetricSeq: Wei et al. (2008) / Tobe et al. (2010) Anti-Diagonal
//   - Public/Cone <-> SymmetricSeq: predicted sequential port window scan
//   - Public/Cone <-> SymmetricRand: Tailscale Birthday Paradox (M openers x N scanners)
//   - SymmetricRand <-> Symmetric*: standard fallback (IPv6/LAN direct or VPS Relay)
func negotiatePunchStrategy(a, b protocol.Endpoints) (forA, forB protocol.PunchStrategy) {
	if a.V4 == "" || b.V4 == "" {
		return protocol.PunchStandard, protocol.PunchStandard
	}
	na, nb := a.NATType, b.NATType
	switch {
	case na == protocol.NATSymmetricSeq && nb == protocol.NATSymmetricSeq:
		return protocol.PunchAntiDiagUp, protocol.PunchAntiDiagDown
	case na == protocol.NATSymmetricSeq && (isEasyIPv4NAT(nb) || nb == protocol.NATUnknown):
		return protocol.PunchStandard, protocol.PunchPortPredict
	case (isEasyIPv4NAT(na) || na == protocol.NATUnknown) && nb == protocol.NATSymmetricSeq:
		return protocol.PunchPortPredict, protocol.PunchStandard
	case na == protocol.NATSymmetricRand && isEasyIPv4NAT(nb):
		return protocol.PunchBirthdayOpener, protocol.PunchBirthdayScanner
	case isEasyIPv4NAT(na) && nb == protocol.NATSymmetricRand:
		return protocol.PunchBirthdayScanner, protocol.PunchBirthdayOpener
	default:
		return protocol.PunchStandard, protocol.PunchStandard
	}
}

func (s *Server) sendPunchPair(roomCode string, startAtMs int64, clientA *wsClient, memberA *Member, clientB *wsClient, memberB *Member) {
	if memberA == nil || memberB == nil {
		return
	}
	stratA, stratB := negotiatePunchStrategy(memberA.Endpoints, memberB.Endpoints)

	if clientA != nil {
		if candsB := memberB.Endpoints.CandidateList(); len(candsB) > 0 {
			_ = clientA.send(protocol.MsgPunchStart, protocol.PunchStartEvent{
				RoomCode:       roomCode,
				TargetID:       memberB.PeerID,
				Candidates:     candsB,
				StartAtMs:      startAtMs,
				Strategy:       stratA,
				PeerNATType:    memberB.Endpoints.NATType,
				PeerPortStride: memberB.Endpoints.PortStride,
				LocalStride:    memberA.Endpoints.PortStride,
			})
		}
	}
	if clientB != nil {
		if candsA := memberA.Endpoints.CandidateList(); len(candsA) > 0 {
			_ = clientB.send(protocol.MsgPunchStart, protocol.PunchStartEvent{
				RoomCode:       roomCode,
				TargetID:       memberA.PeerID,
				Candidates:     candsA,
				StartAtMs:      startAtMs,
				Strategy:       stratB,
				PeerNATType:    memberA.Endpoints.NATType,
				PeerPortStride: memberA.Endpoints.PortStride,
				LocalStride:    memberB.Endpoints.PortStride,
			})
		}
	}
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

func (s *Server) onEndpointsUpdate(client *wsClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.EndpointsUpdateRequest](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}

	now := time.Now()
	client.mu.Lock()
	roomCode := client.roomCode
	peerID := client.peerID
	tooSoon := !client.lastEndpointUpdate.IsZero() && now.Sub(client.lastEndpointUpdate) < wsEndpointUpdateMinInterval
	if roomCode != "" && peerID != 0 && !tooSoon {
		client.lastEndpointUpdate = now
	}
	client.mu.Unlock()
	if roomCode == "" || peerID == 0 || tooSoon {
		return
	}

	member, peers, ok := s.lobby.UpdateEndpoints(roomCode, peerID, req.Endpoints)
	if !ok {
		return
	}
	s.broadcastRoster(roomCode, 0)

	relayAddr := s.advertisedRelayAddr()
	memberInfo := memberToPeerInfo(member, relayAddr)
	startAtMs := time.Now().Add(100 * time.Millisecond).UnixMilli()

	if member.Role == protocol.RoleGuest {
		hostClient := s.hub.hostOf(roomCode)
		if hostClient != nil {
			hostClient.mu.RLock()
			hostVirtIP := hostClient.virtIP
			hostClient.mu.RUnlock()
			_ = hostClient.send(protocol.MsgPeerSync, protocol.PeerSyncEvent{
				RoomCode:   roomCode,
				AssignedIP: hostVirtIP,
				Peer:       memberInfo,
			})
		}
		if len(peers) > 0 {
			s.sendPunchPair(roomCode, startAtMs, hostClient, peers[0], client, member)
		}
		return
	}

	// Host updated its endpoints: push fresh host PeerSync & PunchStart to all connected guests.
	peersByID := make(map[uint64]*Member, len(peers))
	for _, p := range peers {
		peersByID[p.PeerID] = p
	}
	for _, gClient := range s.hub.membersOf(roomCode, member.PeerID) {
		gClient.mu.RLock()
		gPeerID := gClient.peerID
		gVirtIP := gClient.virtIP
		gClient.mu.RUnlock()

		_ = gClient.send(protocol.MsgPeerSync, protocol.PeerSyncEvent{
			RoomCode:   roomCode,
			AssignedIP: gVirtIP,
			Peer:       memberInfo,
		})
		if gMember := peersByID[gPeerID]; gMember != nil {
			s.sendPunchPair(roomCode, startAtMs, client, member, gClient, gMember)
		}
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
	case errors.Is(err, ErrTooManyRooms):
		return "too_many_rooms"
	case errors.Is(err, ErrInvalidRoomCode):
		return "invalid_room_code"
	case errors.Is(err, ErrInvalidInput):
		return "invalid_input"
	case errors.Is(err, ErrDuplicatePubKey):
		return "duplicate_pubkey"
	case errors.Is(err, ErrInvalidResumeToken):
		return "invalid_resume_token"
	default:
		return "join_failed"
	}
}
