package server

import (
	"encoding/json"
	"errors"
	"log"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

const (
	wsWriteTimeout              = 5 * time.Second
	wsPongWait                  = 45 * time.Second
	wsPingPeriod                = 20 * time.Second
	wsSendQueueSize             = 256
	wsEndpointUpdateMinInterval = 250 * time.Millisecond
	wsShortcutMinInterval       = 500 * time.Millisecond
	wsTopologySwitchMinInterval = 400 * time.Millisecond
	wsInboundMsgRateLimit       = 40.0
	wsInboundMsgBurst           = 80.0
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
	sendMu    sync.Mutex
	sendCh    chan []byte
	doneCh    chan struct{}
	closeOnce sync.Once

	// Reader-goroutine-only inbound signaling token bucket (prevents flood-kicking peers).
	rateTokens       float64
	rateLastRefill   time.Time
	lastRateLimitErr time.Time

	mu                 sync.RWMutex
	roomCode           string
	roomID             uint64
	connID             uint64
	peerID             uint64
	role               protocol.Role
	virtIP             string
	wgPubKey           string
	playerName         string
	relayToken         uint64
	authed             bool
	lastEndpointUpdate time.Time
	lastShortcutByPeer map[uint64]time.Time

	voiceChannelID  string
	voicePeerID     uint64
	voiceRelayToken uint64
	voicePubKey     string
}

func (c *wsClient) allowInboundMsg(now time.Time) bool {
	if c.rateLastRefill.IsZero() {
		c.rateLastRefill = now
		c.rateTokens = wsInboundMsgBurst
	} else if elapsed := now.Sub(c.rateLastRefill).Seconds(); elapsed > 0 {
		c.rateTokens += elapsed * wsInboundMsgRateLimit
		if c.rateTokens > wsInboundMsgBurst {
			c.rateTokens = wsInboundMsgBurst
		}
		c.rateLastRefill = now
	}
	if c.rateTokens < 1 {
		return false
	}
	c.rateTokens -= 1
	return true
}

func (c *wsClient) roomIdentity() (roomCode string, peerID uint64, playerName, virtIP string) {
	roomCode, _, peerID, playerName, virtIP = c.roomIdentityWithID()
	return roomCode, peerID, playerName, virtIP
}

func (c *wsClient) roomIdentityWithID() (roomCode string, roomID, peerID uint64, playerName, virtIP string) {
	c.mu.RLock()
	roomCode = c.roomCode
	roomID = c.roomID
	peerID = c.peerID
	playerName = c.playerName
	virtIP = c.virtIP
	c.mu.RUnlock()
	return roomCode, roomID, peerID, playerName, virtIP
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
	c.sendMu.Lock()
	err := c.sendRawLocked(data)
	c.sendMu.Unlock()
	return err
}

func (c *wsClient) sendRawLocked(data []byte) error {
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
	mu              sync.RWMutex
	all             map[*wsClient]struct{}          // all active WS connections (for graceful shutdown)
	clients         map[uint64]*wsClient            // peerID -> client
	peerRoomID      map[uint64]uint64               // peerID -> RoomID
	rooms           map[string]map[uint64]*wsClient // roomCode -> peerID -> client
	hosts           map[string]*wsClient            // roomCode -> current room owner client
	hostRoomIDs     map[string]uint64               // roomCode -> owner's RoomID
	hostTopologyRev map[string]uint64               // roomCode -> latest TopologyRev applied to hosts[roomCode]
}

func newSignalingHub() *signalingHub {
	return &signalingHub{
		all:             make(map[*wsClient]struct{}),
		clients:         make(map[uint64]*wsClient),
		peerRoomID:      make(map[uint64]uint64),
		rooms:           make(map[string]map[uint64]*wsClient),
		hosts:           make(map[string]*wsClient),
		hostRoomIDs:     make(map[string]uint64),
		hostTopologyRev: make(map[string]uint64),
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
		if h.hostRoomIDs[roomCode] != roomID {
			h.hostTopologyRev[roomCode] = 0
		}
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
		delete(h.hostTopologyRev, roomCode)
	}
}

func (h *signalingHub) detachPeerInRoom(roomCode string, roomID, peerID uint64) {
	if peerID == 0 {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if rid, ok := h.peerRoomID[peerID]; ok && roomID != 0 && rid != roomID {
		return
	}
	cl := h.clients[peerID]
	delete(h.clients, peerID)
	delete(h.peerRoomID, peerID)
	if members := h.rooms[roomCode]; members != nil {
		delete(members, peerID)
		if len(members) == 0 {
			delete(h.rooms, roomCode)
		}
	}
	if cl != nil && h.hosts[roomCode] == cl && (roomID == 0 || h.hostRoomIDs[roomCode] == roomID) {
		delete(h.hosts, roomCode)
		delete(h.hostRoomIDs, roomCode)
		delete(h.hostTopologyRev, roomCode)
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
			if pid != leavingPeerID {
				others = append(others, cl)
			}
			if h.hosts[roomCode] == cl && (roomID == 0 || h.hostRoomIDs[roomCode] == roomID) {
				delete(h.hosts, roomCode)
				delete(h.hostRoomIDs, roomCode)
				delete(h.hostTopologyRev, roomCode)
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
			delete(h.hostTopologyRev, roomCode)
		}
		return nil, others
	}

	if h.hostRoomIDs[roomCode] == roomID || roomID == 0 {
		host = h.hosts[roomCode]
		if len(h.rooms[roomCode]) == 0 {
			delete(h.hosts, roomCode)
			delete(h.hostRoomIDs, roomCode)
			delete(h.hostTopologyRev, roomCode)
		}
	}
	return host, others
}

func (h *signalingHub) setHost(roomCode string, roomID, topoRev, ownerPeerID uint64, c *wsClient) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if curRoomID := h.hostRoomIDs[roomCode]; curRoomID != 0 && roomID != 0 && curRoomID != roomID {
		return
	}
	if curRoomID := h.hostRoomIDs[roomCode]; curRoomID == roomID && topoRev != 0 && topoRev < h.hostTopologyRev[roomCode] {
		return
	}
	if c == nil {
		if roomID == 0 || h.hostRoomIDs[roomCode] == roomID {
			if ownerPeerID != 0 {
				if live := h.rooms[roomCode][ownerPeerID]; live != nil && (roomID == 0 || h.peerRoomID[ownerPeerID] == roomID) {
					h.hosts[roomCode] = live
					h.hostRoomIDs[roomCode] = roomID
					h.hostTopologyRev[roomCode] = topoRev
					return
				}
			}
			delete(h.hosts, roomCode)
			delete(h.hostRoomIDs, roomCode)
			delete(h.hostTopologyRev, roomCode)
		}
		return
	}
	if ownerPeerID != 0 {
		if h.rooms[roomCode][ownerPeerID] != c || (roomID != 0 && h.peerRoomID[ownerPeerID] != roomID) {
			return
		}
	}
	h.hosts[roomCode] = c
	h.hostRoomIDs[roomCode] = roomID
	h.hostTopologyRev[roomCode] = topoRev
}

func (h *signalingHub) hostOf(roomCode string) *wsClient {
	return h.hostOfRoom(roomCode, 0)
}

func (h *signalingHub) hostOfRoom(roomCode string, roomID uint64) *wsClient {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if roomID != 0 && h.hostRoomIDs[roomCode] != roomID {
		return nil
	}
	return h.hosts[roomCode]
}

func (h *signalingHub) membersOf(roomCode string, excludePeerID uint64) []*wsClient {
	return h.membersOfRoom(roomCode, 0, excludePeerID)
}

func (h *signalingHub) membersOfRoom(roomCode string, roomID, excludePeerID uint64) []*wsClient {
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
		if roomID != 0 {
			if rid, ok := h.peerRoomID[pid]; ok && rid != roomID {
				continue
			}
		}
		out = append(out, cl)
	}
	return out
}

func (h *signalingHub) memberInRoom(roomCode string, peerID uint64) *wsClient {
	return h.memberInRoomID(roomCode, 0, peerID)
}

func (h *signalingHub) memberInRoomID(roomCode string, roomID, peerID uint64) *wsClient {
	if roomCode == "" || peerID == 0 {
		return nil
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	if members := h.rooms[roomCode]; members != nil {
		if cl := members[peerID]; cl != nil {
			if roomID != 0 {
				if rid, ok := h.peerRoomID[peerID]; ok && rid != roomID {
					return nil
				}
			}
			return cl
		}
	}
	return nil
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
		s.leaveVoiceClient(client, true)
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
		now := time.Now()
		_ = conn.SetReadDeadline(now.Add(wsPongWait))

		if !client.allowInboundMsg(now) {
			if client.lastRateLimitErr.IsZero() || now.Sub(client.lastRateLimitErr) >= time.Second {
				client.lastRateLimitErr = now
				client.sendError("rate_limited", "signaling message rate limit exceeded")
			}
			continue
		}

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
		case protocol.MsgRoomSetTopology:
			s.onSetRoomTopology(client, env)
		case protocol.MsgRoomTransferOwner:
			s.onTransferRoomOwner(client, env)
		case protocol.MsgRoomSetLock:
			s.onSetRoomLock(client, env)
		case protocol.MsgRoomKickPeer:
			s.onKickRoomPeer(client, env)
		case protocol.MsgEndpointsUpdate:
			s.onEndpointsUpdate(client, env)
		case protocol.MsgListRooms:
			s.onListRooms(client, env)
		case protocol.MsgPing:
			_ = client.send(protocol.MsgPong, nil)

		// Voice channels & dual-mode SFU signaling.
		case protocol.MsgListVoiceChannels:
			s.onListVoiceChannels(client, env)
		case protocol.MsgVoiceJoin:
			s.onVoiceJoin(client, env)
		case protocol.MsgVoiceLeave:
			s.onVoiceLeave(client, env)
		case protocol.MsgVoiceStateUpdate:
			s.onVoiceStateUpdate(client, env)
		case protocol.MsgVoiceKeyDistribute:
			s.onVoiceKeyDistribute(client, env)
		case protocol.MsgVoiceSetPolicy:
			s.onVoiceSetPolicy(client, env)
		case protocol.MsgVoiceMuteMember:
			s.onVoiceMuteMember(client, env)
		case protocol.MsgVoiceHostStatus:
			s.onVoiceHostStatus(client, env)

		// Room shared shelf signaling.
		case protocol.MsgShelfPublish:
			s.onShelfPublish(client, env)
		case protocol.MsgShelfUnpublish:
			s.onShelfUnpublish(client, env)
		case protocol.MsgShelfSetPolicy:
			s.onShelfSetPolicy(client, env)
		case protocol.MsgShelfPullRequest:
			s.onShelfPullRequest(client, env)
		case protocol.MsgShelfPullGrant:
			s.onShelfPullGrant(client, env)
		case protocol.MsgShelfPullDeny:
			s.onShelfPullDeny(client, env)

		// Direct 1-to-1 file/directory transfer signaling.
		case protocol.MsgTransferOffer:
			s.onTransferOffer(client, env)
		case protocol.MsgTransferAccept:
			s.onTransferAccept(client, env)
		case protocol.MsgTransferReject:
			s.onTransferReject(client, env)
		case protocol.MsgTransferReady:
			s.onTransferReady(client, env)
		case protocol.MsgTransferCancel:
			s.onTransferCancel(client, env)
		case protocol.MsgTransferDone:
			s.onTransferDone(client, env)

		// On-demand Guest<->Guest P2P shortcut signaling.
		case protocol.MsgShortcutRequest:
			s.onShortcutRequest(client, env)
		case protocol.MsgShortcutTeardown:
			s.onShortcutTeardown(client, env)

		// In-room game live streaming signaling (control plane only; zero VPS video traffic).
		case protocol.MsgStreamStart:
			s.onStreamStart(client, env)
		case protocol.MsgStreamStop:
			s.onStreamStop(client, env)
		case protocol.MsgStreamSubscribe:
			s.onStreamSubscribe(client, env)
		case protocol.MsgStreamUnsubscribe:
			s.onStreamUnsubscribe(client, env)
		case protocol.MsgStreamParentReport:
			s.onStreamParentReport(client, env)

		default:
			client.sendError("unsupported_type", "unsupported signaling message type")
		}
	}
}

func (s *Server) subnetCIDR() string {
	if s.cfg.SubnetCIDR != "" {
		return s.cfg.SubnetCIDR
	}
	return protocol.VirtualSubnetCIDR
}

func (s *Server) onJoinRoom(client *wsClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.JoinRoomRequest](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}
	req.RoomCode = strings.TrimSpace(req.RoomCode)

	// Clean up any previous room membership on this same connection first.
	s.cleanupClient(client, true)

	// Serialize join/peer_sync/hub registration against concurrent topology transitions
	// (which hold s.topoMu.Lock()) so stale AllowedIPs or old-neighbor PeerSync frames
	// can never overtake MsgRoomTopologyUpdate.
	topoRLocked := true
	s.topoMu.RLock()
	unlockTopo := func() {
		if topoRLocked {
			topoRLocked = false
			s.topoMu.RUnlock()
		}
	}
	defer unlockTopo()

	member, peers, topoSnap, roster, resumed, err := s.lobby.JoinOrResumeWithTopology(req)
	if err != nil {
		client.sendError(errorCodeFor(err), err.Error())
		return
	}

	relayAddr := s.advertisedRelayAddr()
	subnetCIDR := s.subnetCIDR()
	if resumed {
		s.relay.EnsureSessionInRoom(req.RoomCode, member.RoomID, member.PeerID, member.RelayToken)
	} else {
		s.relay.RegisterSessionInRoom(req.RoomCode, member.RoomID, member.PeerID, member.RelayToken)
	}

	client.mu.Lock()
	client.roomCode = req.RoomCode
	client.roomID = member.RoomID
	client.connID = member.ConnID
	client.peerID = member.PeerID
	client.role = member.Role
	client.virtIP = member.VirtualIP
	client.wgPubKey = member.WGPubKey
	client.playerName = member.PlayerName
	client.relayToken = member.RelayToken
	client.authed = true
	client.mu.Unlock()

	peerInfos := PeerInfosForMember(topoSnap, member.PeerID, subnetCIDR, relayAddr)
	memberAllowedForNeighbor := func(snap *RoomTopologySnapshot, neighborPeerID uint64) []string {
		if snap != nil && snap.Mode == protocol.TopologyStar && snap.HubPeerID == member.PeerID && neighborPeerID != member.PeerID {
			return []string{subnetCIDR}
		}
		if member.VirtualIP != "" {
			return []string{member.VirtualIP + "/32"}
		}
		return nil
	}

	// Notify existing connected topology neighbors BEFORE returning room_joined to the joining peer
	// so every neighbor already has this peer's WireGuard public key configured ahead of the first handshake.
	neighborClients := make(map[uint64]*wsClient, len(peers))
	if !resumed {
		for _, p := range peers {
			nClient := s.hub.memberInRoomID(req.RoomCode, member.RoomID, p.PeerID)
			if nClient == nil {
				continue
			}
			neighborClients[p.PeerID] = nClient
			nClient.mu.RLock()
			nVirtIP := nClient.virtIP
			nClient.mu.RUnlock()
			info := memberToPeerInfo(member, relayAddr)
			info.AllowedIPs = memberAllowedForNeighbor(topoSnap, p.PeerID)
			_ = nClient.send(protocol.MsgPeerSync, protocol.PeerSyncEvent{
				RoomCode:   req.RoomCode,
				AssignedIP: nVirtIP,
				Peer:       info,
			})
		}
	}

	resp := protocol.RoomJoinedResponse{
		RoomCode:    req.RoomCode,
		PeerID:      member.PeerID,
		Role:        member.Role,
		AssignedIP:  member.VirtualIP,
		SubnetCIDR:  subnetCIDR,
		MTU:         s.cfg.MTU,
		RelayAddr:   relayAddr,
		Echo2Addr:   s.advertisedEcho2Addr(),
		RelayToken:  member.RelayToken,
		ResumeToken: member.ResumeToken,
		Peers:       peerInfos,
		Members:     roster,
	}
	if topoSnap != nil {
		resp.Topology = topoSnap.Mode
		resp.TopologyRev = topoSnap.TopologyRev
		resp.OwnerPeerID = topoSnap.OwnerPeerID
		resp.HubPeerID = topoSnap.HubPeerID
		resp.HubIP = topoSnap.HubIP
		resp.Locked = topoSnap.Locked
	}
	joinedFrame, marshalErr := protocol.MarshalEnvelope(protocol.MsgRoomJoined, resp)
	if marshalErr != nil {
		log.Printf("[signaling] failed to marshal room_joined: %v", marshalErr)
		unlockTopo()
		s.cleanupClient(client, !resumed)
		return
	}

	// Register into the hub and enqueue room_joined atomically under client.sendMu so:
	// 1. Any client that receives room_joined is guaranteed to already be visible in hub.
	// 2. No concurrent room_roster / peer_sync / topology_update can overtake room_joined in sendCh.
	// 3. Re-check lobby membership after hub+relay registration to eliminate TOCTOU leaks
	//    if the room closed concurrently while onJoinRoom was in flight.
	client.sendMu.Lock()
	replaced := s.hub.register(req.RoomCode, member.RoomID, member.PeerID, member.Role, client)
	stillMember := s.lobby.HasMemberInRoom(req.RoomCode, member.RoomID, member.PeerID, member.ConnID)
	var sendErr error
	if stillMember {
		sendErr = client.sendRawLocked(joinedFrame)
	} else {
		s.hub.detachClient(req.RoomCode, member.PeerID, client)
	}
	client.sendMu.Unlock()

	if !stillMember {
		if !s.lobby.HasMemberInRoom(req.RoomCode, member.RoomID, member.PeerID, 0) {
			s.relay.UnregisterSessionInRoom(member.PeerID, member.RoomID)
		}
		client.mu.Lock()
		if client.roomCode == req.RoomCode && client.roomID == member.RoomID && client.connID == member.ConnID {
			client.roomCode = ""
			client.roomID = 0
			client.connID = 0
			client.peerID = 0
			client.role = ""
			client.virtIP = ""
			client.wgPubKey = ""
			client.relayToken = 0
		}
		client.mu.Unlock()
		client.sendError(errorCodeFor(ErrRoomNotFound), ErrRoomNotFound.Error())
		return
	}

	if replaced != nil {
		// Explicitly detach any voice channel membership on the superseded connection
		// (with hostDisconnecting=false so a resumed voice hub does not trigger host-offline failover)
		// before clearing room identity and closing the old socket.
		s.leaveVoiceClient(replaced, false)
		replaced.mu.Lock()
		if replaced.roomCode == req.RoomCode && replaced.peerID == member.PeerID {
			replaced.roomCode = ""
			replaced.roomID = 0
			replaced.connID = 0
			replaced.peerID = 0
			replaced.role = ""
			replaced.virtIP = ""
			replaced.wgPubKey = ""
			replaced.relayToken = 0
		}
		replaced.mu.Unlock()
		replaced.close()
	}

	if sendErr != nil {
		log.Printf("[signaling] failed to send room_joined: %v", sendErr)
		unlockTopo()
		s.cleanupClient(client, !resumed)
		return
	}

	// Catch-up check (fixes P0-2): if a topology transition or concurrent Mesh/Hub neighbor join
	// occurred between JoinOrResumeWithTopology and s.hub.register, deliver the delta to client.
	curSnap, curOK := s.lobby.RoomTopologySnapshot(req.RoomCode)
	if curOK && curSnap.RoomID == member.RoomID {
		if topoSnap == nil || curSnap.TopologyRev > topoSnap.TopologyRev {
			for _, m := range curSnap.Members {
				if m.PeerID == member.PeerID {
					client.mu.Lock()
					if client.roomCode == req.RoomCode && client.roomID == member.RoomID && client.connID == member.ConnID {
						client.role = m.Role
					}
					client.mu.Unlock()
					break
				}
			}
			_ = client.send(protocol.MsgRoomTopologyUpdate, protocol.RoomTopologyUpdateEvent{
				RoomCode:    curSnap.RoomCode,
				TopologyRev: curSnap.TopologyRev,
				Mode:        curSnap.Mode,
				OwnerPeerID: curSnap.OwnerPeerID,
				HubPeerID:   curSnap.HubPeerID,
				HubIP:       curSnap.HubIP,
				Reason:      curSnap.Reason,
				Peers:       PeerInfosForMember(curSnap, member.PeerID, subnetCIDR, relayAddr),
			})
			topoSnap = curSnap
			refreshed := make([]*Member, 0, len(curSnap.Members))
			for _, m := range curSnap.Members {
				if m.PeerID == member.PeerID {
					continue
				}
				if curSnap.Mode == protocol.TopologyMesh || curSnap.HubPeerID == member.PeerID || m.PeerID == curSnap.HubPeerID {
					refreshed = append(refreshed, m)
				}
			}
			peers = refreshed
		} else if curSnap.Mode == protocol.TopologyMesh || (curSnap.Mode == protocol.TopologyStar && curSnap.HubPeerID == member.PeerID) {
			knownPeers := make(map[uint64]bool, len(peerInfos))
			for _, p := range peerInfos {
				knownPeers[p.PeerID] = true
			}
			for _, pi := range PeerInfosForMember(curSnap, member.PeerID, subnetCIDR, relayAddr) {
				if !knownPeers[pi.PeerID] {
					_ = client.send(protocol.MsgPeerSync, protocol.PeerSyncEvent{
						RoomCode:   req.RoomCode,
						AssignedIP: member.VirtualIP,
						Peer:       pi,
					})
				}
			}
		}
	}

	// Coordinate simultaneous UDP hole punching with all active topology neighbors.
	// Always send PeerSync to any neighbor that wasn't registered in s.hub during the pre-register pass
	// (eliminates asymmetric blackholes on concurrent Mesh joins and Star Hub resume+join).
	baseStartMs := time.Now().Add(100 * time.Millisecond).UnixMilli()
	staggerMs := int64(0)
	if len(peers) > 4 {
		staggerMs = 40
	}
	for idx, p := range peers {
		nClient, alreadySynced := neighborClients[p.PeerID]
		if nClient == nil {
			nClient = s.hub.memberInRoomID(req.RoomCode, member.RoomID, p.PeerID)
		}
		if nClient == nil {
			continue
		}
		if resumed || !alreadySynced {
			nClient.mu.RLock()
			nVirtIP := nClient.virtIP
			nClient.mu.RUnlock()
			info := memberToPeerInfo(member, relayAddr)
			info.AllowedIPs = memberAllowedForNeighbor(topoSnap, p.PeerID)
			_ = nClient.send(protocol.MsgPeerSync, protocol.PeerSyncEvent{
				RoomCode:   req.RoomCode,
				AssignedIP: nVirtIP,
				Peer:       info,
			})
		}
		s.sendPunchPair(req.RoomCode, baseStartMs+int64(idx)*staggerMs, nClient, p, client, member)
	}

	s.broadcastRoster(req.RoomCode, member.RoomID, member.PeerID)

	// Sync room shared shelf state on join/resume.
	// On resume, always send MsgShelfSync (even if empty and !HostOnly) so the
	// reconnecting client clears any shelf items deleted while it was offline.
	if resumed {
		if shelfEvt, changed := s.lobby.MarkShelfOwnerOnline(req.RoomCode, member.PeerID, true); changed {
			s.broadcastShelfSync(req.RoomCode, member.RoomID, shelfEvt)
		} else if shelfEvt, ok := s.lobby.ShelfSnapshot(req.RoomCode); ok {
			_ = client.send(protocol.MsgShelfSync, shelfEvt)
		}
		if streamEvt, ok := s.lobby.StreamSnapshot(req.RoomCode); ok {
			_ = client.send(protocol.MsgStreamSync, streamEvt)
		}
	} else {
		if shelfEvt, ok := s.lobby.ShelfSnapshot(req.RoomCode); ok && (len(shelfEvt.Items) > 0 || shelfEvt.HostOnly) {
			_ = client.send(protocol.MsgShelfSync, shelfEvt)
		}
		if streamEvt, ok := s.lobby.StreamSnapshot(req.RoomCode); ok && streamEvt.Active {
			_ = client.send(protocol.MsgStreamSync, streamEvt)
		}
	}

	if topoSnap != nil && member.PeerID == topoSnap.VoiceHubPeerID {
		s.onRoomHostOnline(req.RoomCode, member.RoomID, member.PeerID, member.VirtualIP, client)
	} else if topoSnap != nil && member.PeerID == topoSnap.OwnerPeerID {
		s.syncRoomVoiceRosterToClient(req.RoomCode, member.RoomID, client)
	}

	action := "joined"
	if resumed {
		action = "resumed"
	}
	log.Printf("[signaling] peer %s room=%s role=%s peer_id=%d ip=%s",
		action, req.RoomCode, member.Role, member.PeerID, member.VirtualIP)
}

func (s *Server) onSetRoomTopology(client *wsClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.RoomSetTopologyRequest](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}
	roomCode, roomID, peerID, _, _ := client.roomIdentityWithID()
	if roomCode == "" || peerID == 0 {
		client.sendError(errorCodeFor(ErrNotInRoom), ErrNotInRoom.Error())
		return
	}

	// Enforce per-room cooldown only for authorized owners so non-owners cannot grief cooldown.
	if s.topoCooldown > 0 && roomID != 0 && s.lobby.IsRoomOwner(roomCode, peerID) {
		now := time.Now()
		s.topoRateMu.Lock()
		last := s.lastTopoSwitch[roomID]
		s.topoRateMu.Unlock()
		if !last.IsZero() && now.Sub(last) < s.topoCooldown {
			client.sendError("rate_limited", "topology switch cooldown active")
			return
		}
	}

	s.topoMu.Lock()
	defer s.topoMu.Unlock()

	nextSnap, changed, err := s.lobby.SetRoomTopology(roomCode, roomID, peerID, req)
	if err != nil {
		client.sendError(errorCodeFor(err), err.Error())
		return
	}
	if !changed {
		return
	}
	if s.topoCooldown > 0 && nextSnap.RoomID != 0 {
		s.topoRateMu.Lock()
		s.lastTopoSwitch[nextSnap.RoomID] = time.Now()
		s.topoRateMu.Unlock()
	}
	s.applyTopologyTransitionLocked(nextSnap, true)
	log.Printf("[signaling] topology updated room=%s rev=%d mode=%s owner=%d hub=%d by=%d",
		nextSnap.RoomCode, nextSnap.TopologyRev, nextSnap.Mode, nextSnap.OwnerPeerID, nextSnap.HubPeerID, peerID)
}

func (s *Server) onTransferRoomOwner(client *wsClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.RoomTransferOwnerRequest](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}
	roomCode, roomID, peerID, _, _ := client.roomIdentityWithID()
	if roomCode == "" || peerID == 0 {
		client.sendError(errorCodeFor(ErrNotInRoom), ErrNotInRoom.Error())
		return
	}

	s.topoMu.Lock()
	defer s.topoMu.Unlock()

	nextSnap, err := s.lobby.TransferRoomOwner(roomCode, roomID, peerID, req.TargetPeerID)
	if err != nil {
		client.sendError(errorCodeFor(err), err.Error())
		return
	}
	s.applyTopologyTransitionLocked(nextSnap, false)
	log.Printf("[signaling] owner transferred room=%s rev=%d old_owner=%d new_owner=%d hub=%d",
		nextSnap.RoomCode, nextSnap.TopologyRev, peerID, nextSnap.OwnerPeerID, nextSnap.HubPeerID)
}

func (s *Server) onSetRoomLock(client *wsClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.RoomSetLockRequest](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}
	roomCode, roomID, peerID, _, _ := client.roomIdentityWithID()
	if roomCode == "" || peerID == 0 {
		client.sendError(errorCodeFor(ErrNotInRoom), ErrNotInRoom.Error())
		return
	}

	s.topoMu.Lock()
	defer s.topoMu.Unlock()

	actorName, changed, err := s.lobby.SetRoomLocked(roomCode, roomID, peerID, req.Locked)
	if err != nil {
		client.sendError(errorCodeFor(err), err.Error())
		return
	}
	if !changed {
		return
	}

	evt := protocol.RoomModerationUpdate{
		RoomCode: roomCode,
		Locked:   req.Locked,
		ByPeerID: peerID,
		ByName:   actorName,
	}
	for _, cl := range s.hub.membersOfRoom(roomCode, roomID, 0) {
		_ = cl.send(protocol.MsgRoomModerationUpdate, evt)
	}
	log.Printf("[signaling] room lock updated room=%s locked=%v by=%d", roomCode, req.Locked, peerID)
}

func (s *Server) onKickRoomPeer(client *wsClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.RoomKickPeerRequest](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}
	req.Reason = strings.TrimSpace(req.Reason)
	if len([]rune(req.Reason)) > maxKickReasonLen {
		client.sendError("invalid_input", "kick reason too long")
		return
	}

	roomCode, roomID, peerID, _, _ := client.roomIdentityWithID()
	if roomCode == "" || peerID == 0 {
		client.sendError(errorCodeFor(ErrNotInRoom), ErrNotInRoom.Error())
		return
	}

	s.topoMu.Lock()
	defer s.topoMu.Unlock()

	actorName, res, err := s.lobby.KickMember(roomCode, roomID, peerID, req.TargetPeerID)
	if err != nil {
		client.sendError(errorCodeFor(err), err.Error())
		return
	}
	target := res.Left
	if target == nil {
		return
	}
	if target.RoomID != 0 {
		roomID = target.RoomID
	}

	targetClient := s.hub.memberInRoomID(roomCode, roomID, target.PeerID)

	if res.RoomClosed {
		s.relay.UnregisterPeers(res.EvictedPeerIDs)
		if roomID != 0 {
			s.topoRateMu.Lock()
			delete(s.lastTopoSwitch, roomID)
			s.topoRateMu.Unlock()
		}
	} else {
		for _, pid := range res.EvictedPeerIDs {
			s.relay.UnregisterSessionInRoom(pid, roomID)
		}
	}

	_, others := s.hub.unregisterPeers(roomCode, roomID, target.PeerID, res.EvictedPeerIDs, res.RoomClosed)

	// Immediately evict target from room voice channel (and revoke survival token / clear server mute)
	// before delivering MsgRoomKicked so no stale voice frames or survival tokens linger.
	s.evictPeerFromRoomVoice(roomCode, roomID, target.PeerID)

	if targetClient != nil {
		targetClient.mu.Lock()
		if targetClient.roomCode == roomCode && (roomID == 0 || targetClient.roomID == roomID) {
			targetClient.roomCode = ""
			targetClient.roomID = 0
			targetClient.connID = 0
			targetClient.peerID = 0
			targetClient.role = ""
			targetClient.virtIP = ""
			targetClient.wgPubKey = ""
			targetClient.relayToken = 0
		}
		targetClient.mu.Unlock()
		_ = targetClient.send(protocol.MsgRoomKicked, protocol.RoomKickedEvent{
			RoomCode: roomCode,
			ByPeerID: peerID,
			ByName:   actorName,
			Reason:   req.Reason,
		})
	}

	leftEvt := protocol.PeerLeftEvent{
		RoomCode:   roomCode,
		PeerID:     target.PeerID,
		VirtualIP:  target.VirtualIP,
		WGPubKey:   target.WGPubKey,
		RoomClosed: res.RoomClosed,
	}

	if res.RoomClosed {
		for _, cl := range others {
			cl.mu.Lock()
			if cl.roomCode == roomCode && (roomID == 0 || cl.roomID == roomID) {
				cl.roomCode = ""
				cl.roomID = 0
				cl.connID = 0
				cl.peerID = 0
				cl.role = ""
				cl.virtIP = ""
				cl.wgPubKey = ""
				cl.relayToken = 0
			}
			cl.mu.Unlock()
			_ = cl.send(protocol.MsgPeerLeft, leftEvt)
		}
		s.onRoomClosedVoice(roomCode, roomID)
		return
	}

	if len(others) > 0 {
		closedEvt := leftEvt
		closedEvt.RoomClosed = true
		for _, cl := range others {
			cl.mu.Lock()
			evictVoice := cl.voiceChannelID == roomCode
			if cl.roomCode == roomCode && (roomID == 0 || cl.roomID == roomID) {
				cl.roomCode = ""
				cl.roomID = 0
				cl.connID = 0
				cl.peerID = 0
				cl.role = ""
				cl.virtIP = ""
				cl.wgPubKey = ""
				cl.relayToken = 0
			}
			cl.mu.Unlock()
			if evictVoice {
				s.leaveVoiceClientWithOptions(cl, true, true)
			}
			cl.sendError(errorCodeFor(ErrUpgradeRequired), "room migrated to dynamic topology; please upgrade client")
			_ = cl.send(protocol.MsgPeerLeft, closedEvt)
		}
	}

	for _, evictedID := range res.EvictedPeerIDs {
		s.clearRoomVoiceModerationForPeer(roomCode, roomID, evictedID)
		if shelfEvt, changed := s.lobby.RemoveShelfItemsByOwner(roomCode, evictedID); changed {
			s.broadcastShelfSync(roomCode, roomID, shelfEvt)
		}
		if streamEvt, changed := s.lobby.HandleStreamPeerUnavailable(roomCode, evictedID, true); changed {
			s.broadcastStreamSync(roomCode, roomID, streamEvt)
		}
	}

	if res.PrevMode == protocol.TopologyMesh || res.PrevHubPeerID == target.PeerID {
		for _, cl := range s.hub.membersOfRoom(roomCode, roomID, 0) {
			_ = cl.send(protocol.MsgPeerLeft, leftEvt)
		}
	} else if res.PrevHubPeerID != 0 {
		if hubCl := s.hub.memberInRoomID(roomCode, roomID, res.PrevHubPeerID); hubCl != nil {
			_ = hubCl.send(protocol.MsgPeerLeft, leftEvt)
		}
	}

	if res.NextTopo != nil {
		s.applyTopologyTransitionLocked(res.NextTopo, res.NextTopo.Reason == "hub_left")
	} else {
		s.broadcastRoster(roomCode, roomID, 0)
	}
	log.Printf("[signaling] peer kicked room=%s target=%d by=%d reason=%q", roomCode, target.PeerID, peerID, req.Reason)
}

// applyTopologyTransitionLocked executes all control-plane side effects of a topology/ownership
// change while holding s.topoMu so concurrent room transitions never interleave out of order.
func (s *Server) applyTopologyTransitionLocked(snap *RoomTopologySnapshot, triggerPunches bool) {
	if snap == nil {
		return
	}
	relayAddr := s.advertisedRelayAddr()
	subnetCIDR := s.subnetCIDR()

	// 1. Sync wsClient.role and signalingHub host pointer for all connected members.
	var ownerClient *wsClient
	memberClients := make(map[uint64]*wsClient, len(snap.Members))
	memberByID := make(map[uint64]*Member, len(snap.Members))
	for _, m := range snap.Members {
		memberByID[m.PeerID] = m
		cl := s.hub.memberInRoomID(snap.RoomCode, snap.RoomID, m.PeerID)
		if cl == nil {
			continue
		}
		memberClients[m.PeerID] = cl
		cl.mu.Lock()
		if cl.roomCode == snap.RoomCode && (snap.RoomID == 0 || cl.roomID == snap.RoomID) {
			cl.role = m.Role
		}
		cl.mu.Unlock()
		if m.PeerID == snap.OwnerPeerID {
			ownerClient = cl
		}
	}
	s.hub.setHost(snap.RoomCode, snap.RoomID, snap.TopologyRev, snap.OwnerPeerID, ownerClient)

	// 2. Migrate room voice HostSFU BEFORE broadcasting MsgRoomTopologyUpdate (fixes P1-1!)
	//    so a fast Stage 2 agent binding VirtualUDP HostSFU on MsgRoomTopologyUpdate cannot have
	//    its HostReady=true report overwritten by a trailing onRoomVoiceHubChanged reset.
	if snap.PrevVoiceHubPeerID != snap.VoiceHubPeerID {
		s.onRoomVoiceHubChanged(
			snap.RoomCode,
			snap.RoomID,
			snap.TopologyRev,
			snap.VoiceHubPeerID,
			snap.VoiceHubIP,
			snap.VoiceHubOnline,
			memberClients[snap.VoiceHubPeerID],
		)
	}
	if ownerClient != nil && (snap.OwnerPeerID != snap.VoiceHubPeerID || snap.PrevVoiceHubPeerID == snap.VoiceHubPeerID) {
		s.syncRoomVoiceRosterToClient(snap.RoomCode, snap.RoomID, ownerClient)
	}

	// 3. Broadcast tailored RoomTopologyUpdateEvent (with exact AllowedIPs per recipient).
	for _, m := range snap.Members {
		cl := memberClients[m.PeerID]
		if cl == nil {
			continue
		}
		_ = cl.send(protocol.MsgRoomTopologyUpdate, protocol.RoomTopologyUpdateEvent{
			RoomCode:    snap.RoomCode,
			TopologyRev: snap.TopologyRev,
			Mode:        snap.Mode,
			OwnerPeerID: snap.OwnerPeerID,
			HubPeerID:   snap.HubPeerID,
			HubIP:       snap.HubIP,
			Reason:      snap.Reason,
			Peers:       PeerInfosForMember(snap, m.PeerID, subnetCIDR, relayAddr),
		})
	}

	// 4. Broadcast updated roster with fresh Role / IsOwner / IsHub flags (and recomputed StreamSync if active).
	s.broadcastRoster(snap.RoomCode, snap.RoomID, 0)
	if snap.StreamSync != nil {
		s.broadcastStreamSync(snap.RoomCode, snap.RoomID, *snap.StreamSync)
	}

	// 5. Coordinate staggered simultaneous hole punching across active topology edges.
	if triggerPunches {
		baseStartMs := time.Now().Add(100 * time.Millisecond).UnixMilli()
		if snap.Mode == protocol.TopologyStar && snap.HubPeerID != 0 {
			hubMember := memberByID[snap.HubPeerID]
			hubClient := memberClients[snap.HubPeerID]
			if hubMember != nil && hubClient != nil {
				idx := int64(0)
				for _, m := range snap.Members {
					if m.PeerID == snap.HubPeerID || m.Disconnected {
						continue
					}
					if cl := memberClients[m.PeerID]; cl != nil {
						s.sendPunchPair(snap.RoomCode, baseStartMs+idx*30, hubClient, hubMember, cl, m)
						idx++
					}
				}
			}
		} else if snap.Mode == protocol.TopologyMesh {
			online := make([]*Member, 0, len(snap.Members))
			for _, m := range snap.Members {
				if !m.Disconnected && memberClients[m.PeerID] != nil {
					online = append(online, m)
				}
			}
			pairIdx := int64(0)
			staggerMs := int64(0)
			if len(online) > 4 {
				staggerMs = 35
			}
			for i := 0; i < len(online); i++ {
				for j := i + 1; j < len(online); j++ {
					a, b := online[i], online[j]
					delay := pairIdx * staggerMs
					if delay > 2500 {
						delay = delay % 2500
					}
					s.sendPunchPair(snap.RoomCode, baseStartMs+delay, memberClients[a.PeerID], a, memberClients[b.PeerID], b)
					pairIdx++
				}
			}
		}
	}
}

func (s *Server) cleanupClient(client *wsClient, immediate bool) {
	client.mu.Lock()
	roomCode := client.roomCode
	roomID := client.roomID
	connID := client.connID
	peerID := client.peerID
	virtIP := client.virtIP
	wgPubKey := client.wgPubKey
	voiceChan := client.voiceChannelID
	client.roomCode = ""
	client.roomID = 0
	client.connID = 0
	client.peerID = 0
	client.role = ""
	client.virtIP = ""
	client.wgPubKey = ""
	client.relayToken = 0
	client.mu.Unlock()

	if roomCode == "" || peerID == 0 {
		return
	}

	// When explicitly leaving a room (MsgLeaveRoom or switching rooms), detach the leaving
	// client from that room's voice channel so a departed peer with no WireGuard tunnel cannot
	// poison HostSFU degraded state or retain KeyCoordinator on a surviving dynamic-topology room.
	if immediate && voiceChan == roomCode {
		s.leaveVoiceClientWithOptions(client, true, true)
	}

	if immediate || s.cfg.ReconnectGrace <= 0 {
		s.finalizeLeave(roomCode, roomID, connID, peerID, virtIP, wgPubKey, false, 0)
		return
	}

	s.hub.detachClient(roomCode, peerID, client)
	gen, ok := s.lobby.MarkDisconnectedForConn(roomCode, peerID, connID)
	if !ok {
		if !s.lobby.HasMemberInRoom(roomCode, roomID, peerID, 0) {
			s.relay.UnregisterSessionInRoom(peerID, roomID)
		}
		return
	}
	if s.lobby.IsVoiceHubDisconnectedAtGen(roomCode, roomID, peerID, gen) {
		s.onRoomHostOffline(roomCode, roomID, peerID)
	}
	if s.lobby.IsMemberDisconnectedAtGen(roomCode, roomID, peerID, gen) {
		if shelfEvt, changed := s.lobby.MarkShelfOwnerOnline(roomCode, peerID, false); changed {
			s.broadcastShelfSync(roomCode, roomID, shelfEvt)
		}
	}
	// Immediately migrate any Depth-2 children if a Depth-1 relay subscriber drops;
	// keep broadcaster lock during reconnect grace until permanent leave expires.
	if s.lobby.IsMemberDisconnectedAtGen(roomCode, roomID, peerID, gen) {
		if streamEvt, changed := s.lobby.HandleStreamPeerUnavailable(roomCode, peerID, false); changed {
			s.broadcastStreamSync(roomCode, roomID, streamEvt)
		}
	}
	s.broadcastRoster(roomCode, roomID, 0)

	grace := s.cfg.ReconnectGrace
	log.Printf("[signaling] peer disconnected (grace=%s) room=%s peer_id=%d ip=%s",
		grace, roomCode, peerID, virtIP)

	s.scheduleGraceTimer(grace, func() {
		s.finalizeLeave(roomCode, roomID, connID, peerID, virtIP, wgPubKey, true, gen)
	})
}

func (s *Server) finalizeLeave(roomCode string, roomID, connID, peerID uint64, virtIP, wgPubKey string, fromGrace bool, expectedGen uint64) {
	s.topoMu.Lock()
	defer s.topoMu.Unlock()

	var res LeaveResult
	if fromGrace {
		res = s.lobby.ExpireDisconnectedWithTopology(roomCode, peerID, expectedGen)
	} else {
		res = s.lobby.LeaveDetailed(roomCode, peerID, connID)
	}
	if res.Left == nil {
		// If the peer is no longer in this room instance (e.g., room already closed
		// concurrently), ensure no orphaned relay/hub state remains for (peerID, roomID).
		if roomID != 0 && peerID != 0 && !s.lobby.HasMemberInRoom(roomCode, roomID, peerID, 0) {
			s.relay.UnregisterSessionInRoom(peerID, roomID)
			s.hub.detachPeerInRoom(roomCode, roomID, peerID)
		}
		return
	}
	if res.Left.RoomID != 0 {
		roomID = res.Left.RoomID
	}

	if res.RoomClosed {
		s.relay.UnregisterPeers(res.EvictedPeerIDs)
		if roomID != 0 {
			s.topoRateMu.Lock()
			delete(s.lastTopoSwitch, roomID)
			s.topoRateMu.Unlock()
		}
	} else {
		for _, pid := range res.EvictedPeerIDs {
			s.relay.UnregisterSessionInRoom(pid, roomID)
		}
	}

	_, others := s.hub.unregisterPeers(roomCode, roomID, peerID, res.EvictedPeerIDs, res.RoomClosed)

	leftEvt := protocol.PeerLeftEvent{
		RoomCode:   roomCode,
		PeerID:     peerID,
		VirtualIP:  virtIP,
		WGPubKey:   wgPubKey,
		RoomClosed: res.RoomClosed,
	}

	if res.RoomClosed {
		for _, cl := range others {
			cl.mu.Lock()
			if cl.roomCode == roomCode && (roomID == 0 || cl.roomID == roomID) {
				cl.roomCode = ""
				cl.roomID = 0
				cl.connID = 0
				cl.peerID = 0
				cl.role = ""
				cl.virtIP = ""
				cl.wgPubKey = ""
				cl.relayToken = 0
			}
			cl.mu.Unlock()
			_ = cl.send(protocol.MsgPeerLeft, leftEvt)
		}
		// Keep any active room voice channel alive on VPS SFU until the last voice member leaves.
		s.onRoomClosedVoice(roomCode, roomID)
		log.Printf("[signaling] room closed room=%s last_or_host_peer=%d", roomCode, peerID)
		return
	}

	// Notify any legacy v0.6.x clients that were evicted because the room migrated Hub/Owner
	// without them, so they close cleanly instead of lingering as blackholed 0-peer tunnels.
	if len(others) > 0 {
		closedEvt := leftEvt
		closedEvt.RoomClosed = true
		for _, cl := range others {
			cl.mu.Lock()
			evictVoice := cl.voiceChannelID == roomCode
			if cl.roomCode == roomCode && (roomID == 0 || cl.roomID == roomID) {
				cl.roomCode = ""
				cl.roomID = 0
				cl.connID = 0
				cl.peerID = 0
				cl.role = ""
				cl.virtIP = ""
				cl.wgPubKey = ""
				cl.relayToken = 0
			}
			cl.mu.Unlock()
			if evictVoice {
				s.leaveVoiceClientWithOptions(cl, true, true)
			}
			cl.sendError(errorCodeFor(ErrUpgradeRequired), "room migrated to dynamic topology; please upgrade client")
			_ = cl.send(protocol.MsgPeerLeft, closedEvt)
		}
	}

	for _, evictedID := range res.EvictedPeerIDs {
		s.clearRoomVoiceModerationForPeer(roomCode, roomID, evictedID)
		if shelfEvt, changed := s.lobby.RemoveShelfItemsByOwner(roomCode, evictedID); changed {
			s.broadcastShelfSync(roomCode, roomID, shelfEvt)
		}
		if streamEvt, changed := s.lobby.HandleStreamPeerUnavailable(roomCode, evictedID, true); changed {
			s.broadcastStreamSync(roomCode, roomID, streamEvt)
		}
	}

	// Notify peers that held a WireGuard edge to the leaving peer using the atomic pre-leave mode/hub.
	if res.PrevMode == protocol.TopologyMesh || res.PrevHubPeerID == peerID {
		for _, cl := range s.hub.membersOfRoom(roomCode, roomID, 0) {
			_ = cl.send(protocol.MsgPeerLeft, leftEvt)
		}
	} else if res.PrevHubPeerID != 0 {
		if hubCl := s.hub.memberInRoomID(roomCode, roomID, res.PrevHubPeerID); hubCl != nil {
			_ = hubCl.send(protocol.MsgPeerLeft, leftEvt)
		}
	}

	if res.NextTopo != nil {
		s.applyTopologyTransitionLocked(res.NextTopo, res.NextTopo.Reason == "hub_left")
	} else {
		s.broadcastRoster(roomCode, roomID, 0)
	}
	log.Printf("[signaling] peer left room=%s peer_id=%d ip=%s", roomCode, peerID, virtIP)
}

func (s *Server) broadcastRoster(roomCode string, roomID, excludePeerID uint64) {
	roster := s.lobby.RoomRoster(roomCode)
	if len(roster) == 0 {
		return
	}
	evt := protocol.RoomRosterEvent{
		RoomCode: roomCode,
		Members:  roster,
	}
	for _, cl := range s.hub.membersOfRoom(roomCode, roomID, excludePeerID) {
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
	roomID := client.roomID
	peerID := client.peerID
	tooSoon := !client.lastEndpointUpdate.IsZero() && now.Sub(client.lastEndpointUpdate) < wsEndpointUpdateMinInterval
	if roomCode != "" && peerID != 0 && !tooSoon {
		client.lastEndpointUpdate = now
	}
	client.mu.Unlock()
	if roomCode == "" || peerID == 0 || tooSoon {
		return
	}

	s.topoMu.RLock()
	defer s.topoMu.RUnlock()

	member, peers, topoMode, hubPeerID, ok := s.lobby.UpdateEndpointsWithTopology(roomCode, roomID, peerID, req.Endpoints)
	if !ok {
		return
	}
	if member.RoomID != 0 {
		roomID = member.RoomID
	}
	s.broadcastRoster(roomCode, roomID, 0)

	relayAddr := s.advertisedRelayAddr()
	subnetCIDR := s.subnetCIDR()
	baseStartMs := time.Now().Add(100 * time.Millisecond).UnixMilli()
	staggerMs := int64(0)
	if len(peers) > 4 {
		staggerMs = 35
	}

	// Push fresh PeerSync (with exact AllowedIPs for this topology) & coordinated PunchStart
	// to every connected topology neighbor returned atomically by UpdateEndpointsWithTopology.
	for idx, p := range peers {
		nClient := s.hub.memberInRoomID(roomCode, roomID, p.PeerID)
		if nClient == nil {
			continue
		}
		nClient.mu.RLock()
		nVirtIP := nClient.virtIP
		nClient.mu.RUnlock()

		info := memberToPeerInfo(member, relayAddr)
		if topoMode == protocol.TopologyStar && hubPeerID == member.PeerID && p.PeerID != member.PeerID {
			info.AllowedIPs = []string{subnetCIDR}
		} else if member.VirtualIP != "" {
			info.AllowedIPs = []string{member.VirtualIP + "/32"}
		}

		_ = nClient.send(protocol.MsgPeerSync, protocol.PeerSyncEvent{
			RoomCode:   roomCode,
			AssignedIP: nVirtIP,
			Peer:       info,
		})
		s.sendPunchPair(roomCode, baseStartMs+int64(idx)*staggerMs, client, member, nClient, p)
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
	client.mu.Lock()
	client.authed = true
	client.mu.Unlock()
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
	case errors.Is(err, ErrRoomLocked):
		return "room_locked"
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
	case errors.Is(err, ErrForbidden):
		return "forbidden"
	case errors.Is(err, ErrShelfFull):
		return "shelf_full"
	case errors.Is(err, ErrShelfItemNotFound):
		return "shelf_item_not_found"
	case errors.Is(err, ErrChannelNotFound):
		return "channel_not_found"
	case errors.Is(err, ErrChannelFull):
		return "channel_full"
	case errors.Is(err, ErrTooManyChannels):
		return "too_many_channels"
	case errors.Is(err, ErrPeerNotFound):
		return "peer_not_found"
	case errors.Is(err, ErrNotInRoom):
		return "not_in_room"
	case errors.Is(err, ErrNotInVoice):
		return "not_in_voice"
	case errors.Is(err, ErrStreamAlreadyActive):
		return "stream_already_active"
	case errors.Is(err, ErrStreamNotFound):
		return "stream_not_found"
	case errors.Is(err, ErrStreamFull):
		return "stream_full"
	case errors.Is(err, ErrUpgradeRequired):
		return "upgrade_required"
	default:
		return "join_failed"
	}
}
