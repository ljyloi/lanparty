package server

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
	"github.com/ljyloi/lanparty/pkg/roomcrypto"
)

const (
	maxShelfItemsPerRoom = 32
	maxShareIDLen        = 64
	maxShelfNameLen      = 128
	maxShelfCategoryLen  = 32
	maxShelfNoteLen      = 256
	maxRootHashLen       = 128
)

func cloneShelfItem(it *protocol.ShelfItem) protocol.ShelfItem {
	if it == nil {
		return protocol.ShelfItem{}
	}
	return *it
}

func (l *Lobby) shelfSyncLocked(room *Room) protocol.ShelfSyncEvent {
	items := make([]protocol.ShelfItem, 0, len(room.Shelf))
	for _, it := range room.Shelf {
		items = append(items, cloneShelfItem(it))
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].PublishedAt != items[j].PublishedAt {
			return items[i].PublishedAt < items[j].PublishedAt
		}
		return items[i].ShareID < items[j].ShareID
	})
	return protocol.ShelfSyncEvent{
		RoomCode: room.Code,
		HostOnly: room.ShelfHostOnly,
		Items:    items,
	}
}

func validateShelfItem(it *protocol.ShelfItem) error {
	it.ShareID = strings.TrimSpace(it.ShareID)
	it.Name = strings.TrimSpace(it.Name)
	it.Kind = strings.TrimSpace(it.Kind)
	it.Category = strings.TrimSpace(it.Category)
	it.Note = strings.TrimSpace(it.Note)
	it.RootHash = strings.TrimSpace(it.RootHash)

	if it.ShareID == "" || len(it.ShareID) > maxShareIDLen {
		return fmt.Errorf("%w: share_id is required and must be <= %d bytes", ErrInvalidInput, maxShareIDLen)
	}
	if it.Name == "" || len([]rune(it.Name)) > maxShelfNameLen {
		return fmt.Errorf("%w: name is required and must be <= %d chars", ErrInvalidInput, maxShelfNameLen)
	}
	if strings.ContainsAny(it.Name, "/\\") {
		return fmt.Errorf("%w: name must not contain path separators", ErrInvalidInput)
	}
	if _, err := roomcrypto.ValidateRelativePath(it.Name); err != nil {
		return fmt.Errorf("%w: unsafe shelf item name", ErrInvalidInput)
	}
	if it.Kind == "" {
		it.Kind = "file"
	}
	if it.Kind != "file" && it.Kind != "directory" {
		return fmt.Errorf("%w: kind must be file or directory", ErrInvalidInput)
	}
	if len([]rune(it.Category)) > maxShelfCategoryLen {
		return fmt.Errorf("%w: category exceeds %d chars", ErrInvalidInput, maxShelfCategoryLen)
	}
	if len([]rune(it.Note)) > maxShelfNoteLen {
		return fmt.Errorf("%w: note exceeds %d chars", ErrInvalidInput, maxShelfNoteLen)
	}
	if len(it.RootHash) > maxRootHashLen {
		return fmt.Errorf("%w: root_hash exceeds %d bytes", ErrInvalidInput, maxRootHashLen)
	}
	if it.TotalBytes < 0 || it.FileCount < 0 {
		return fmt.Errorf("%w: total_bytes and file_count must be non-negative", ErrInvalidInput)
	}
	return nil
}

// PublishShelfItem adds or updates a shared shelf entry owned by peerID in roomCode.
func (l *Lobby) PublishShelfItem(roomCode string, peerID uint64, item protocol.ShelfItem) (protocol.ShelfSyncEvent, error) {
	if err := validateShelfItem(&item); err != nil {
		return protocol.ShelfSyncEvent{}, err
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	room, exists := l.rooms[roomCode]
	if !exists {
		return protocol.ShelfSyncEvent{}, ErrRoomNotFound
	}
	member, ok := room.Members[peerID]
	if !ok {
		return protocol.ShelfSyncEvent{}, ErrNotInRoom
	}
	if room.ShelfHostOnly && member.Role != protocol.RoleHost {
		return protocol.ShelfSyncEvent{}, ErrForbidden
	}
	if room.Shelf == nil {
		room.Shelf = make(map[string]*protocol.ShelfItem)
	}

	if existing, found := room.Shelf[item.ShareID]; found {
		if existing.OwnerPeerID != peerID {
			return protocol.ShelfSyncEvent{}, ErrForbidden
		}
		if item.PublishedAt == 0 {
			item.PublishedAt = existing.PublishedAt
		}
	} else if len(room.Shelf) >= maxShelfItemsPerRoom {
		return protocol.ShelfSyncEvent{}, ErrShelfFull
	}

	// Enforce server-authoritative owner identity from authenticated room membership.
	item.OwnerPeerID = member.PeerID
	item.OwnerName = member.PlayerName
	item.OwnerIP = member.VirtualIP
	item.OwnerOnline = true
	if item.PublishedAt == 0 {
		item.PublishedAt = time.Now().UnixMilli()
	}

	cp := item
	room.Shelf[item.ShareID] = &cp
	return l.shelfSyncLocked(room), nil
}

// UnpublishShelfItem removes a shelf item if called by its owner or the room host.
func (l *Lobby) UnpublishShelfItem(roomCode string, peerID uint64, shareID string) (protocol.ShelfSyncEvent, error) {
	shareID = strings.TrimSpace(shareID)
	if shareID == "" {
		return protocol.ShelfSyncEvent{}, fmt.Errorf("%w: share_id is required", ErrInvalidInput)
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	room, exists := l.rooms[roomCode]
	if !exists {
		return protocol.ShelfSyncEvent{}, ErrRoomNotFound
	}
	member, ok := room.Members[peerID]
	if !ok {
		return protocol.ShelfSyncEvent{}, ErrNotInRoom
	}
	existing, found := room.Shelf[shareID]
	if !found {
		return protocol.ShelfSyncEvent{}, ErrShelfItemNotFound
	}
	if existing.OwnerPeerID != peerID && member.Role != protocol.RoleHost {
		return protocol.ShelfSyncEvent{}, ErrForbidden
	}

	delete(room.Shelf, shareID)
	return l.shelfSyncLocked(room), nil
}

// SetShelfPolicy lets the room host toggle whether only the host can publish to the shelf.
func (l *Lobby) SetShelfPolicy(roomCode string, peerID uint64, hostOnly bool) (protocol.ShelfSyncEvent, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	room, exists := l.rooms[roomCode]
	if !exists {
		return protocol.ShelfSyncEvent{}, ErrRoomNotFound
	}
	member, ok := room.Members[peerID]
	if !ok {
		return protocol.ShelfSyncEvent{}, ErrNotInRoom
	}
	if member.Role != protocol.RoleHost {
		return protocol.ShelfSyncEvent{}, ErrForbidden
	}

	room.ShelfHostOnly = hostOnly
	return l.shelfSyncLocked(room), nil
}

// ShelfSnapshot returns the current shelf state for roomCode.
func (l *Lobby) ShelfSnapshot(roomCode string) (protocol.ShelfSyncEvent, bool) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	room, exists := l.rooms[roomCode]
	if !exists {
		return protocol.ShelfSyncEvent{}, false
	}
	return l.shelfSyncLocked(room), true
}

// GetShelfItem retrieves a copy of a single shelf item in roomCode.
func (l *Lobby) GetShelfItem(roomCode, shareID string) (protocol.ShelfItem, bool) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	room, exists := l.rooms[roomCode]
	if !exists {
		return protocol.ShelfItem{}, false
	}
	it, ok := room.Shelf[shareID]
	if !ok {
		return protocol.ShelfItem{}, false
	}
	return cloneShelfItem(it), true
}

// MarkShelfOwnerOnline updates OwnerOnline for all shelf items owned by peerID in roomCode.
func (l *Lobby) MarkShelfOwnerOnline(roomCode string, peerID uint64, online bool) (protocol.ShelfSyncEvent, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()

	room, exists := l.rooms[roomCode]
	if !exists || len(room.Shelf) == 0 {
		return protocol.ShelfSyncEvent{}, false
	}
	changed := false
	for _, it := range room.Shelf {
		if it.OwnerPeerID == peerID && it.OwnerOnline != online {
			it.OwnerOnline = online
			changed = true
		}
	}
	if !changed {
		return protocol.ShelfSyncEvent{}, false
	}
	return l.shelfSyncLocked(room), true
}

// RemoveShelfItemsByOwner deletes all shelf items owned by peerID in roomCode.
func (l *Lobby) RemoveShelfItemsByOwner(roomCode string, peerID uint64) (protocol.ShelfSyncEvent, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()

	room, exists := l.rooms[roomCode]
	if !exists || len(room.Shelf) == 0 {
		return protocol.ShelfSyncEvent{}, false
	}
	changed := false
	for shareID, it := range room.Shelf {
		if it.OwnerPeerID == peerID {
			delete(room.Shelf, shareID)
			changed = true
		}
	}
	if !changed {
		return protocol.ShelfSyncEvent{}, false
	}
	return l.shelfSyncLocked(room), true
}

// ShelfItemCount returns the total number of shared shelf items across all active rooms.
func (l *Lobby) ShelfItemCount() int {
	l.mu.RLock()
	defer l.mu.RUnlock()
	total := 0
	for _, r := range l.rooms {
		total += len(r.Shelf)
	}
	return total
}

func (s *Server) broadcastShelfSync(roomCode string, roomID uint64, evt protocol.ShelfSyncEvent) {
	for _, cl := range s.hub.membersOfRoom(roomCode, roomID, 0) {
		_ = cl.send(protocol.MsgShelfSync, evt)
	}
	s.emitSystemEvent(protocol.TopicSystemShelfUpdated, protocol.EventScopeRoom, roomCode, map[string]any{
		"room_code":  roomCode,
		"host_only":  evt.HostOnly,
		"item_count": len(evt.Items),
		"items":      evt.Items,
	})
}

func (s *Server) onShelfPublish(client *wsClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.ShelfPublishRequest](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}
	roomCode, roomID, peerID, _, _ := client.roomIdentityWithID()
	if roomCode == "" || peerID == 0 {
		client.sendError(errorCodeFor(ErrNotInRoom), ErrNotInRoom.Error())
		return
	}
	evt, err := s.lobby.PublishShelfItem(roomCode, peerID, req.Item)
	if err != nil {
		client.sendError(errorCodeFor(err), err.Error())
		return
	}
	s.broadcastShelfSync(roomCode, roomID, evt)
}

func (s *Server) onShelfUnpublish(client *wsClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.ShelfUnpublishRequest](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}
	roomCode, roomID, peerID, _, _ := client.roomIdentityWithID()
	if roomCode == "" || peerID == 0 {
		client.sendError(errorCodeFor(ErrNotInRoom), ErrNotInRoom.Error())
		return
	}
	evt, err := s.lobby.UnpublishShelfItem(roomCode, peerID, req.ShareID)
	if err != nil {
		client.sendError(errorCodeFor(err), err.Error())
		return
	}
	s.broadcastShelfSync(roomCode, roomID, evt)
}

func (s *Server) onShelfSetPolicy(client *wsClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.ShelfSetPolicyRequest](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}
	roomCode, roomID, peerID, _, _ := client.roomIdentityWithID()
	if roomCode == "" || peerID == 0 {
		client.sendError(errorCodeFor(ErrNotInRoom), ErrNotInRoom.Error())
		return
	}
	evt, err := s.lobby.SetShelfPolicy(roomCode, peerID, req.HostOnly)
	if err != nil {
		client.sendError(errorCodeFor(err), err.Error())
		return
	}
	s.broadcastShelfSync(roomCode, roomID, evt)
}

func (s *Server) onShelfPullRequest(client *wsClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.ShelfPullRequest](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}
	roomCode, roomID, peerID, playerName, _ := client.roomIdentityWithID()
	if roomCode == "" || peerID == 0 {
		client.sendError(errorCodeFor(ErrNotInRoom), ErrNotInRoom.Error())
		return
	}
	req.PullID = strings.TrimSpace(req.PullID)
	req.ShareID = strings.TrimSpace(req.ShareID)
	if req.PullID == "" || req.ShareID == "" {
		client.sendError("invalid_input", "pull_id and share_id are required")
		return
	}

	item, found := s.lobby.GetShelfItem(roomCode, req.ShareID)
	if !found {
		_ = client.send(protocol.MsgShelfPullDeny, protocol.ShelfPullDeny{
			PullID:       req.PullID,
			ShareID:      req.ShareID,
			TargetPeerID: peerID,
			Reason:       "shelf_item_not_found",
		})
		return
	}
	if req.OwnerPeerID != 0 && req.OwnerPeerID != item.OwnerPeerID {
		client.sendError("invalid_input", "owner_peer_id does not match shelf item owner")
		return
	}
	if item.OwnerPeerID == peerID {
		client.sendError("invalid_input", "cannot pull your own shelf item")
		return
	}

	target := s.hub.memberInRoomID(roomCode, roomID, item.OwnerPeerID)
	if target == nil {
		_ = client.send(protocol.MsgShelfPullDeny, protocol.ShelfPullDeny{
			PullID:       req.PullID,
			ShareID:      req.ShareID,
			TargetPeerID: peerID,
			Reason:       "owner_offline",
		})
		return
	}

	req.OwnerPeerID = item.OwnerPeerID
	req.FromPeerID = peerID
	req.FromName = playerName
	if err := target.send(protocol.MsgShelfPullRequest, req); err != nil {
		_ = client.send(protocol.MsgShelfPullDeny, protocol.ShelfPullDeny{
			PullID:       req.PullID,
			ShareID:      req.ShareID,
			TargetPeerID: peerID,
			Reason:       "owner_offline",
		})
	}
}

func (s *Server) onShelfPullGrant(client *wsClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.ShelfPullGrant](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}
	roomCode, roomID, peerID, _, virtIP := client.roomIdentityWithID()
	if roomCode == "" || peerID == 0 {
		client.sendError(errorCodeFor(ErrNotInRoom), ErrNotInRoom.Error())
		return
	}
	if virtIP == "" {
		client.sendError("invalid_input", "caller has no assigned virtual IP")
		return
	}
	req.ShareID = strings.TrimSpace(req.ShareID)
	req.TransferToken = strings.TrimSpace(req.TransferToken)
	if req.ShareID == "" {
		client.sendError("invalid_input", "share_id is required")
		return
	}
	if req.Port == 0 || req.TransferToken == "" {
		client.sendError("invalid_input", "port and transfer_token are required")
		return
	}
	if req.TargetPeerID == 0 || req.TargetPeerID == peerID {
		client.sendError("invalid_input", "invalid target_peer_id")
		return
	}
	item, found := s.lobby.GetShelfItem(roomCode, req.ShareID)
	if !found {
		client.sendError(errorCodeFor(ErrShelfItemNotFound), ErrShelfItemNotFound.Error())
		return
	}
	if item.OwnerPeerID != peerID {
		client.sendError(errorCodeFor(ErrForbidden), "only the shelf item owner can grant a pull")
		return
	}
	target := s.hub.memberInRoomID(roomCode, roomID, req.TargetPeerID)
	if target == nil {
		client.sendError(errorCodeFor(ErrPeerNotFound), ErrPeerNotFound.Error())
		return
	}

	req.OwnerPeerID = peerID
	req.VirtualIP = virtIP
	_ = target.send(protocol.MsgShelfPullGrant, req)
}

func (s *Server) onShelfPullDeny(client *wsClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.ShelfPullDeny](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}
	roomCode, roomID, peerID, _, _ := client.roomIdentityWithID()
	if roomCode == "" || peerID == 0 {
		client.sendError(errorCodeFor(ErrNotInRoom), ErrNotInRoom.Error())
		return
	}
	req.ShareID = strings.TrimSpace(req.ShareID)
	if req.ShareID == "" {
		client.sendError("invalid_input", "share_id is required")
		return
	}
	if req.TargetPeerID == 0 || req.TargetPeerID == peerID {
		client.sendError("invalid_input", "invalid target_peer_id")
		return
	}
	item, found := s.lobby.GetShelfItem(roomCode, req.ShareID)
	if !found {
		client.sendError(errorCodeFor(ErrShelfItemNotFound), ErrShelfItemNotFound.Error())
		return
	}
	if item.OwnerPeerID != peerID {
		client.sendError(errorCodeFor(ErrForbidden), "only the shelf item owner can deny a pull")
		return
	}
	target := s.hub.memberInRoomID(roomCode, roomID, req.TargetPeerID)
	if target == nil {
		client.sendError(errorCodeFor(ErrPeerNotFound), ErrPeerNotFound.Error())
		return
	}
	_ = target.send(protocol.MsgShelfPullDeny, req)
}

// --- Direct 1-to-1 Transfer Signaling ---

func (s *Server) onTransferOffer(client *wsClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.TransferOffer](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}
	roomCode, roomID, peerID, playerName, _ := client.roomIdentityWithID()
	if roomCode == "" || peerID == 0 {
		client.sendError(errorCodeFor(ErrNotInRoom), ErrNotInRoom.Error())
		return
	}
	req.TransferID = strings.TrimSpace(req.TransferID)
	req.Name = strings.TrimSpace(req.Name)
	req.Kind = strings.TrimSpace(req.Kind)
	req.RootHash = strings.TrimSpace(req.RootHash)
	if req.TransferID == "" || len(req.TransferID) > maxShareIDLen || req.TargetID == 0 || req.TargetID == peerID {
		client.sendError("invalid_input", "transfer_id and valid target_peer_id are required")
		return
	}
	if req.Name == "" || len([]rune(req.Name)) > maxShelfNameLen || strings.ContainsAny(req.Name, "/\\") {
		client.sendError("invalid_input", "invalid transfer name")
		return
	}
	if _, err := roomcrypto.ValidateRelativePath(req.Name); err != nil {
		client.sendError("invalid_input", "unsafe transfer name")
		return
	}
	if req.Kind == "" {
		req.Kind = "file"
	}
	if req.Kind != "file" && req.Kind != "directory" {
		client.sendError("invalid_input", "kind must be file or directory")
		return
	}
	if req.TotalBytes < 0 || req.FileCount < 0 || len(req.RootHash) > maxRootHashLen {
		client.sendError("invalid_input", "invalid transfer offer metadata")
		return
	}
	target := s.hub.memberInRoomID(roomCode, roomID, req.TargetID)
	if target == nil {
		_ = client.send(protocol.MsgTransferReject, protocol.TransferReject{
			TransferID: req.TransferID,
			FromPeerID: req.TargetID,
			TargetID:   peerID,
			Reason:     "peer_offline",
		})
		return
	}
	req.FromPeerID = peerID
	req.FromName = playerName
	if err := target.send(protocol.MsgTransferOffer, req); err != nil {
		_ = client.send(protocol.MsgTransferReject, protocol.TransferReject{
			TransferID: req.TransferID,
			FromPeerID: req.TargetID,
			TargetID:   peerID,
			Reason:     "peer_offline",
		})
	}
}

func (s *Server) onTransferAccept(client *wsClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.TransferAccept](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}
	roomCode, roomID, peerID, _, _ := client.roomIdentityWithID()
	if roomCode == "" || peerID == 0 {
		client.sendError(errorCodeFor(ErrNotInRoom), ErrNotInRoom.Error())
		return
	}
	if req.TargetID == 0 || req.TargetID == peerID {
		client.sendError("invalid_input", "invalid target_peer_id")
		return
	}
	target := s.hub.memberInRoomID(roomCode, roomID, req.TargetID)
	if target == nil {
		client.sendError(errorCodeFor(ErrPeerNotFound), ErrPeerNotFound.Error())
		return
	}
	req.FromPeerID = peerID
	_ = target.send(protocol.MsgTransferAccept, req)
}

func (s *Server) onTransferReject(client *wsClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.TransferReject](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}
	roomCode, roomID, peerID, _, _ := client.roomIdentityWithID()
	if roomCode == "" || peerID == 0 {
		client.sendError(errorCodeFor(ErrNotInRoom), ErrNotInRoom.Error())
		return
	}
	if req.TargetID == 0 || req.TargetID == peerID {
		client.sendError("invalid_input", "invalid target_peer_id")
		return
	}
	target := s.hub.memberInRoomID(roomCode, roomID, req.TargetID)
	if target == nil {
		client.sendError(errorCodeFor(ErrPeerNotFound), ErrPeerNotFound.Error())
		return
	}
	req.FromPeerID = peerID
	_ = target.send(protocol.MsgTransferReject, req)
}

func (s *Server) onTransferReady(client *wsClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.TransferReady](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}
	roomCode, roomID, peerID, _, virtIP := client.roomIdentityWithID()
	if roomCode == "" || peerID == 0 {
		client.sendError(errorCodeFor(ErrNotInRoom), ErrNotInRoom.Error())
		return
	}
	if virtIP == "" {
		client.sendError("invalid_input", "caller has no assigned virtual IP")
		return
	}
	req.TransferID = strings.TrimSpace(req.TransferID)
	req.TransferToken = strings.TrimSpace(req.TransferToken)
	if req.TransferID == "" || req.Port == 0 || req.TransferToken == "" {
		client.sendError("invalid_input", "transfer_id, port, and transfer_token are required")
		return
	}
	if req.TargetID == 0 || req.TargetID == peerID {
		client.sendError("invalid_input", "invalid target_peer_id")
		return
	}
	target := s.hub.memberInRoomID(roomCode, roomID, req.TargetID)
	if target == nil {
		client.sendError(errorCodeFor(ErrPeerNotFound), ErrPeerNotFound.Error())
		return
	}
	req.FromPeerID = peerID
	req.VirtualIP = virtIP
	_ = target.send(protocol.MsgTransferReady, req)
}

func (s *Server) onTransferCancel(client *wsClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.TransferCancel](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}
	roomCode, roomID, peerID, _, _ := client.roomIdentityWithID()
	if roomCode == "" || peerID == 0 {
		client.sendError(errorCodeFor(ErrNotInRoom), ErrNotInRoom.Error())
		return
	}
	if req.TargetID == 0 || req.TargetID == peerID {
		client.sendError("invalid_input", "invalid target_peer_id")
		return
	}
	target := s.hub.memberInRoomID(roomCode, roomID, req.TargetID)
	if target == nil {
		client.sendError(errorCodeFor(ErrPeerNotFound), ErrPeerNotFound.Error())
		return
	}
	req.FromPeerID = peerID
	_ = target.send(protocol.MsgTransferCancel, req)
}

func (s *Server) onTransferDone(client *wsClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.TransferDone](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}
	roomCode, roomID, peerID, _, _ := client.roomIdentityWithID()
	if roomCode == "" || peerID == 0 {
		client.sendError(errorCodeFor(ErrNotInRoom), ErrNotInRoom.Error())
		return
	}
	if strings.TrimSpace(req.TransferID) == "" || req.TargetID == 0 || req.TargetID == peerID {
		client.sendError("invalid_input", "transfer_id and valid target_peer_id are required")
		return
	}
	target := s.hub.memberInRoomID(roomCode, roomID, req.TargetID)
	if target == nil {
		client.sendError(errorCodeFor(ErrPeerNotFound), ErrPeerNotFound.Error())
		return
	}
	req.FromPeerID = peerID
	_ = target.send(protocol.MsgTransferDone, req)
}

// --- On-Demand Guest<->Guest Shortcut Signaling ---

func (s *Server) onShortcutRequest(client *wsClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.ShortcutRequest](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}
	roomCode, roomID, peerID, _, _ := client.roomIdentityWithID()
	if roomCode == "" || peerID == 0 {
		client.sendError(errorCodeFor(ErrNotInRoom), ErrNotInRoom.Error())
		return
	}
	if req.TargetPeerID == 0 || req.TargetPeerID == peerID {
		client.sendError("invalid_input", "invalid target_peer_id")
		return
	}

	callerMember, targetMember, ok := s.lobby.MemberPair(roomCode, peerID, req.TargetPeerID)
	if !ok || (roomID != 0 && (callerMember.RoomID != roomID || targetMember.RoomID != roomID)) {
		client.sendError(errorCodeFor(ErrPeerNotFound), ErrPeerNotFound.Error())
		return
	}
	if callerMember.Role != protocol.RoleGuest || targetMember.Role != protocol.RoleGuest {
		client.sendError(errorCodeFor(ErrInvalidInput), "shortcuts are only allowed between guests")
		return
	}
	targetClient := s.hub.memberInRoomID(roomCode, callerMember.RoomID, req.TargetPeerID)
	if targetClient == nil {
		client.sendError(errorCodeFor(ErrPeerNotFound), ErrPeerNotFound.Error())
		return
	}

	now := time.Now()
	client.mu.Lock()
	if client.lastShortcutByPeer != nil {
		if last, ok := client.lastShortcutByPeer[req.TargetPeerID]; ok && now.Sub(last) < wsShortcutMinInterval {
			client.mu.Unlock()
			client.sendError("rate_limited", "shortcut request cooldown active")
			return
		}
		if len(client.lastShortcutByPeer) >= 64 {
			for pid, ts := range client.lastShortcutByPeer {
				if now.Sub(ts) >= wsShortcutMinInterval {
					delete(client.lastShortcutByPeer, pid)
				}
			}
		}
	} else {
		client.lastShortcutByPeer = make(map[uint64]time.Time)
	}
	client.lastShortcutByPeer[req.TargetPeerID] = now
	client.mu.Unlock()

	relayAddr := s.advertisedRelayAddr()
	callerInfo := memberToPeerInfo(callerMember, relayAddr)
	targetInfo := memberToPeerInfo(targetMember, relayAddr)

	// Deliver each peer's WireGuard identity and candidate endpoints to the counterpart.
	_ = client.send(protocol.MsgShortcutSync, protocol.ShortcutSyncEvent{
		RoomCode: roomCode,
		Peer:     targetInfo,
	})
	_ = targetClient.send(protocol.MsgShortcutSync, protocol.ShortcutSyncEvent{
		RoomCode: roomCode,
		Peer:     callerInfo,
	})

	// Coordinate simultaneous NAT hole punching between both peers using the existing strategy negotiator.
	startAtMs := time.Now().Add(100 * time.Millisecond).UnixMilli()
	s.sendPunchPair(roomCode, startAtMs, client, callerMember, targetClient, targetMember)
}

func (s *Server) onShortcutTeardown(client *wsClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.ShortcutTeardown](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}
	roomCode, roomID, peerID, _, _ := client.roomIdentityWithID()
	if roomCode == "" || peerID == 0 {
		client.sendError(errorCodeFor(ErrNotInRoom), ErrNotInRoom.Error())
		return
	}
	if req.TargetPeerID == 0 || req.TargetPeerID == peerID {
		client.sendError("invalid_input", "invalid target_peer_id")
		return
	}
	targetClient := s.hub.memberInRoomID(roomCode, roomID, req.TargetPeerID)
	if targetClient == nil {
		client.sendError(errorCodeFor(ErrPeerNotFound), ErrPeerNotFound.Error())
		return
	}
	req.FromPeerID = peerID
	_ = targetClient.send(protocol.MsgShortcutTeardown, req)
}
