package server

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

const (
	maxStreamTitleLen       = 96
	defaultStreamWidth      = 1280
	defaultStreamHeight     = 720
	defaultStreamFPS        = 30
	defaultStreamBitrate    = 3000 // kbps
	defaultUploadBudgetMbps = 12
	streamDemoteDuration    = 30 * time.Second
)

type streamSubscriber struct {
	peerID            uint64
	streamPort        uint16
	hwDecoders        []protocol.StreamCodec
	swDecoders        []protocol.StreamCodec
	supportsAudioOpus bool
	allowRelay        bool
	uploadBudgetMbps  int
	rttMs             int
	joinedAt          time.Time
	excludeParentID   uint64
	excludeUntil      time.Time
	lastDepth         int
	lastParentID      uint64
}

type roomStreamState struct {
	info                 protocol.StreamInfo
	version              uint64
	negotiatedCodec      protocol.StreamCodec
	supportsAudioOpus    bool
	negotiatedAudioCodec protocol.StreamAudioCodec
	subscribers          map[uint64]*streamSubscriber
	demotedUntil         map[uint64]time.Time
	nodes                []protocol.StreamTreeEdge
}

func normalizeStreamCodec(c protocol.StreamCodec) protocol.StreamCodec {
	switch protocol.StreamCodec(strings.ToLower(strings.TrimSpace(string(c)))) {
	case protocol.StreamCodecH264:
		return protocol.StreamCodecH264
	case protocol.StreamCodecHEVC:
		return protocol.StreamCodecHEVC
	case protocol.StreamCodecAV1:
		return protocol.StreamCodecAV1
	case protocol.StreamCodecSynthetic:
		return protocol.StreamCodecSynthetic
	default:
		return ""
	}
}

func normalizeCodecList(in []protocol.StreamCodec) []protocol.StreamCodec {
	if len(in) == 0 {
		return nil
	}
	seen := make(map[protocol.StreamCodec]bool, len(in))
	out := make([]protocol.StreamCodec, 0, len(in))
	for _, raw := range in {
		c := normalizeStreamCodec(raw)
		if c == "" || seen[c] {
			continue
		}
		seen[c] = true
		out = append(out, c)
	}
	return out
}

func codecSliceContains(list []protocol.StreamCodec, target protocol.StreamCodec) bool {
	for _, c := range list {
		if c == target {
			return true
		}
	}
	return false
}

func cloneStreamInfo(in protocol.StreamInfo) *protocol.StreamInfo {
	cp := in
	if len(in.Encoders) > 0 {
		cp.Encoders = append([]protocol.StreamCodec(nil), in.Encoders...)
	}
	return &cp
}

func cloneStreamTopology(roomCode string, st *roomStreamState) *protocol.StreamTopologyEvent {
	if st == nil {
		return nil
	}
	nodes := make([]protocol.StreamTreeEdge, len(st.nodes))
	for i, n := range st.nodes {
		cp := n
		if len(n.Children) > 0 {
			cp.Children = append([]protocol.StreamChildEndpoint(nil), n.Children...)
		}
		nodes[i] = cp
	}
	return &protocol.StreamTopologyEvent{
		RoomCode:             roomCode,
		StreamID:             st.info.StreamID,
		Version:              st.version,
		Active:               true,
		NegotiatedCodec:      st.negotiatedCodec,
		NegotiatedAudioCodec: st.negotiatedAudioCodec,
		Nodes:                nodes,
	}
}

func (l *Lobby) streamSyncLocked(room *Room) protocol.StreamSyncEvent {
	if room == nil || room.Stream == nil {
		code := ""
		if room != nil {
			code = room.Code
		}
		return protocol.StreamSyncEvent{
			RoomCode: code,
			Active:   false,
		}
	}
	info := cloneStreamInfo(room.Stream.info)
	info.ViewerCount = len(room.Stream.subscribers)
	return protocol.StreamSyncEvent{
		RoomCode: room.Code,
		Active:   true,
		Stream:   info,
		Topology: cloneStreamTopology(room.Code, room.Stream),
	}
}

// StartStream acquires the room's single-broadcaster lock and initializes the 2-level relay tree.
func (l *Lobby) StartStream(roomCode string, peerID uint64, req protocol.StreamStartRequest) (protocol.StreamSyncEvent, error) {
	req.Title = strings.TrimSpace(req.Title)
	if len([]rune(req.Title)) > maxStreamTitleLen {
		return protocol.StreamSyncEvent{}, fmt.Errorf("%w: title exceeds %d chars", ErrInvalidInput, maxStreamTitleLen)
	}
	if req.Width <= 0 || req.Width > 3840 {
		req.Width = defaultStreamWidth
	}
	if req.Height <= 0 || req.Height > 2160 {
		req.Height = defaultStreamHeight
	}
	if req.FPS <= 0 || req.FPS > 120 {
		req.FPS = defaultStreamFPS
	}
	if req.BitrateKbps <= 0 {
		req.BitrateKbps = defaultStreamBitrate
	}
	if req.BitrateKbps > 25000 {
		req.BitrateKbps = 25000
	}
	if req.UploadBudgetMbps < 0 {
		req.UploadBudgetMbps = defaultUploadBudgetMbps
	}
	if req.StreamPort == 0 {
		req.StreamPort = protocol.DefaultStreamUDPPort
	}

	codec := normalizeStreamCodec(req.Codec)
	if codec == "" {
		codec = protocol.StreamCodecSynthetic
	}
	encoders := normalizeCodecList(req.Encoders)
	if len(encoders) == 0 {
		encoders = []protocol.StreamCodec{codec}
	} else if !codecSliceContains(encoders, codec) {
		encoders = append([]protocol.StreamCodec{codec}, encoders...)
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	room, exists := l.rooms[roomCode]
	if !exists {
		return protocol.StreamSyncEvent{}, ErrRoomNotFound
	}
	member, ok := room.Members[peerID]
	if !ok {
		return protocol.StreamSyncEvent{}, ErrNotInRoom
	}

	if room.Stream != nil && room.Stream.info.StreamerPeerID != peerID {
		if !req.ForceTakeover || peerID != room.OwnerPeerID {
			return protocol.StreamSyncEvent{}, ErrStreamAlreadyActive
		}
	}

	title := req.Title
	if title == "" {
		if member.PlayerName != "" {
			title = member.PlayerName + " 的游戏画面"
		} else {
			title = "房间游戏直播"
		}
	}

	now := time.Now()
	if room.Stream != nil && room.Stream.info.StreamerPeerID == peerID {
		// Broadcaster updating its own live stream parameters.
		st := room.Stream
		st.info.Title = title
		st.info.Codec = codec
		st.info.Encoders = encoders
		st.info.Width = req.Width
		st.info.Height = req.Height
		st.info.FPS = req.FPS
		st.info.BitrateKbps = req.BitrateKbps
		st.info.UploadBudgetMbps = req.UploadBudgetMbps
		st.info.StreamPort = req.StreamPort
		st.info.AudioEnabled = req.AudioEnabled
		st.supportsAudioOpus = req.SupportsAudioOpus
		placed := l.recomputeTreeLocked(room, now)
		l.pruneUnplacedAndRefreshLocked(room, placed)
		return l.streamSyncLocked(room), nil
	}

	initialAudioCodec := protocol.StreamAudioCodecADPCM
	if req.SupportsAudioOpus {
		initialAudioCodec = protocol.StreamAudioCodecOpus
	}
	st := &roomStreamState{
		info: protocol.StreamInfo{
			StreamID:         randomHexToken(8),
			StreamerPeerID:   member.PeerID,
			StreamerName:     member.PlayerName,
			StreamerIP:       member.VirtualIP,
			StreamPort:       req.StreamPort,
			Title:            title,
			Codec:            codec,
			Encoders:         encoders,
			Width:            req.Width,
			Height:           req.Height,
			FPS:              req.FPS,
			BitrateKbps:      req.BitrateKbps,
			UploadBudgetMbps: req.UploadBudgetMbps,
			AudioEnabled:     req.AudioEnabled,
			AudioCodec:       initialAudioCodec,
			StartedAtMs:      now.UnixMilli(),
		},
		negotiatedCodec:      codec,
		supportsAudioOpus:    req.SupportsAudioOpus,
		negotiatedAudioCodec: initialAudioCodec,
		subscribers:          make(map[uint64]*streamSubscriber),
		demotedUntil:         make(map[uint64]time.Time),
	}
	room.Stream = st
	l.recomputeTreeLocked(room, now)
	return l.streamSyncLocked(room), nil
}

// StopStream ends the room's active stream. Allowed for the broadcaster or room owner.
func (l *Lobby) StopStream(roomCode string, peerID uint64, streamID string) (protocol.StreamSyncEvent, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	room, exists := l.rooms[roomCode]
	if !exists {
		return protocol.StreamSyncEvent{}, ErrRoomNotFound
	}
	if _, ok := room.Members[peerID]; !ok {
		return protocol.StreamSyncEvent{}, ErrNotInRoom
	}
	if room.Stream == nil {
		return protocol.StreamSyncEvent{}, ErrStreamNotFound
	}
	streamID = strings.TrimSpace(streamID)
	if streamID != "" && room.Stream.info.StreamID != streamID {
		return protocol.StreamSyncEvent{}, ErrStreamNotFound
	}
	if room.Stream.info.StreamerPeerID != peerID && peerID != room.OwnerPeerID {
		return protocol.StreamSyncEvent{}, ErrForbidden
	}

	room.Stream = nil
	return l.streamSyncLocked(room), nil
}

// SubscribeStream subscribes (or updates/resubscribes) a viewer in the room's 2-level relay tree.
func (l *Lobby) SubscribeStream(roomCode string, peerID uint64, req protocol.StreamSubscribeRequest) (protocol.StreamSyncEvent, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	room, exists := l.rooms[roomCode]
	if !exists {
		return protocol.StreamSyncEvent{}, ErrRoomNotFound
	}
	if _, ok := room.Members[peerID]; !ok {
		return protocol.StreamSyncEvent{}, ErrNotInRoom
	}
	st := room.Stream
	if st == nil {
		return protocol.StreamSyncEvent{}, ErrStreamNotFound
	}
	req.StreamID = strings.TrimSpace(req.StreamID)
	if req.StreamID != "" && st.info.StreamID != req.StreamID {
		return protocol.StreamSyncEvent{}, ErrStreamNotFound
	}
	if st.info.StreamerPeerID == peerID {
		return protocol.StreamSyncEvent{}, fmt.Errorf("%w: broadcaster cannot subscribe to own stream", ErrInvalidInput)
	}

	port := req.StreamPort
	if port == 0 {
		port = protocol.DefaultStreamUDPPort
	}
	budget := req.UploadBudgetMbps
	if budget < 0 {
		budget = defaultUploadBudgetMbps
	}
	rtt := req.RTTMs
	if rtt < 0 {
		rtt = 0
	}

	now := time.Now()
	existing, already := st.subscribers[peerID]
	if !already && len(st.subscribers) >= protocol.StreamMaxViewers {
		return protocol.StreamSyncEvent{}, ErrStreamFull
	}

	sub := &streamSubscriber{
		peerID:            peerID,
		streamPort:        port,
		hwDecoders:        normalizeCodecList(req.HWDecoders),
		swDecoders:        normalizeCodecList(req.SWDecoders),
		supportsAudioOpus: req.SupportsAudioOpus,
		allowRelay:        req.AllowRelay,
		uploadBudgetMbps:  budget,
		rttMs:             rtt,
		joinedAt:          now,
	}
	if already {
		sub.joinedAt = existing.joinedAt
		sub.lastDepth = existing.lastDepth
		sub.lastParentID = existing.lastParentID
		sub.excludeParentID = existing.excludeParentID
		sub.excludeUntil = existing.excludeUntil
	}
	if req.ExcludeParentID != 0 {
		sub.excludeParentID = req.ExcludeParentID
		sub.excludeUntil = now.Add(streamDemoteDuration)
	}

	st.subscribers[peerID] = sub
	placed := l.recomputeTreeLocked(room, now)
	if !already && !placed[peerID] {
		// No relay parent has remaining fanout capacity (e.g., all Depth-1 viewers opted out of relay).
		delete(st.subscribers, peerID)
		l.recomputeTreeLocked(room, now)
		return protocol.StreamSyncEvent{}, ErrStreamFull
	}
	// If an existing subscriber opted out of relay or lowered budget and some leaves could no longer
	// be placed, prune those unplaced entries and refresh NegotiatedCodec + per-node DecodeHint.
	l.pruneUnplacedAndRefreshLocked(room, placed)
	return l.streamSyncLocked(room), nil
}

// UnsubscribeStream removes a viewer from the room's active stream and migrates any of its children.
func (l *Lobby) UnsubscribeStream(roomCode string, peerID uint64, streamID string) (protocol.StreamSyncEvent, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()

	room, exists := l.rooms[roomCode]
	if !exists || room.Stream == nil {
		return protocol.StreamSyncEvent{}, false
	}
	streamID = strings.TrimSpace(streamID)
	if streamID != "" && room.Stream.info.StreamID != streamID {
		return protocol.StreamSyncEvent{}, false
	}
	if _, ok := room.Stream.subscribers[peerID]; !ok {
		return protocol.StreamSyncEvent{}, false
	}
	delete(room.Stream.subscribers, peerID)
	placed := l.recomputeTreeLocked(room, time.Now())
	l.pruneUnplacedAndRefreshLocked(room, placed)
	return l.streamSyncLocked(room), true
}

// ReportStreamParent records a parent congestion or Depth-2 latency breach (>120ms) and triggers
// weak-parent demotion + immediate child migration.
// Security: only the Depth-1 parent itself (self-congestion) or a subscriber currently attached to
// targetParent may trigger demotion, preventing arbitrary room members from grieving healthy relays.
func (l *Lobby) ReportStreamParent(roomCode string, reporterPeerID uint64, req protocol.StreamParentReport) (protocol.StreamSyncEvent, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()

	room, exists := l.rooms[roomCode]
	if !exists || room.Stream == nil {
		return protocol.StreamSyncEvent{}, false
	}
	if _, ok := room.Members[reporterPeerID]; !ok {
		return protocol.StreamSyncEvent{}, false
	}
	st := room.Stream
	if req.StreamID != "" && st.info.StreamID != strings.TrimSpace(req.StreamID) {
		return protocol.StreamSyncEvent{}, false
	}

	reporterSub, reporterIsSub := st.subscribers[reporterPeerID]
	if !reporterIsSub {
		return protocol.StreamSyncEvent{}, false
	}

	now := time.Now()
	changed := false
	targetParent := req.ParentPeerID
	if targetParent == 0 {
		targetParent = reporterPeerID
	}

	// Authorize: reporter must either be targetParent (Depth-1 self-report) or currently attached under targetParent.
	isSelfReport := targetParent == reporterPeerID && reporterSub.lastDepth == 1
	isChildReport := targetParent != reporterPeerID && reporterSub.lastParentID == targetParent
	if !isSelfReport && !isChildReport {
		return protocol.StreamSyncEvent{}, false
	}

	// Never demote the root broadcaster; only Depth-1 relay parents can be demoted to leaf-only.
	if targetParent != st.info.StreamerPeerID && (req.Congested || req.LatencyBreach) {
		if _, isSub := st.subscribers[targetParent]; isSub {
			st.demotedUntil[targetParent] = now.Add(streamDemoteDuration)
			changed = true
		}
	}
	if req.RTTMs > 0 {
		reporterSub.rttMs = req.RTTMs
	}
	if isChildReport && (req.LatencyBreach || req.Congested) {
		reporterSub.excludeParentID = targetParent
		reporterSub.excludeUntil = now.Add(streamDemoteDuration)
		changed = true
	}

	if !changed {
		return protocol.StreamSyncEvent{}, false
	}
	placed := l.recomputeTreeLocked(room, now)
	l.pruneUnplacedAndRefreshLocked(room, placed)
	return l.streamSyncLocked(room), true
}

// StreamSnapshot returns the current room live stream state for room-join / resume sync.
func (l *Lobby) StreamSnapshot(roomCode string) (protocol.StreamSyncEvent, bool) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	room, exists := l.rooms[roomCode]
	if !exists {
		return protocol.StreamSyncEvent{}, false
	}
	return l.streamSyncLocked(room), true
}

// HandleStreamPeerUnavailable reacts when a peer leaves or disconnects:
// - If the broadcaster permanently leaves (or disconnects when stopBroadcaster is true), the stream ends.
// - If a subscriber leaves or disconnects, it is removed from the tree so any Depth-2 children migrate immediately.
func (l *Lobby) HandleStreamPeerUnavailable(roomCode string, peerID uint64, stopBroadcaster bool) (protocol.StreamSyncEvent, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()

	room, exists := l.rooms[roomCode]
	if !exists || room.Stream == nil {
		return protocol.StreamSyncEvent{}, false
	}
	st := room.Stream
	if st.info.StreamerPeerID == peerID {
		if !stopBroadcaster {
			return protocol.StreamSyncEvent{}, false
		}
		room.Stream = nil
		return l.streamSyncLocked(room), true
	}
	if _, ok := st.subscribers[peerID]; !ok {
		return protocol.StreamSyncEvent{}, false
	}
	delete(st.subscribers, peerID)
	placed := l.recomputeTreeLocked(room, time.Now())
	l.pruneUnplacedAndRefreshLocked(room, placed)
	return l.streamSyncLocked(room), true
}

// pruneUnplacedAndRefreshLocked removes any subscribers that could not be placed in the tree
// and refreshes ViewerCount, NegotiatedCodec, NegotiatedAudioCodec, and per-node DecodeHint so no ghost subscribers remain.
func (l *Lobby) pruneUnplacedAndRefreshLocked(room *Room, placed map[uint64]bool) {
	if room == nil || room.Stream == nil {
		return
	}
	st := room.Stream
	if len(placed) >= len(st.subscribers) {
		return
	}
	for pid := range st.subscribers {
		if !placed[pid] {
			delete(st.subscribers, pid)
		}
	}
	st.info.ViewerCount = len(st.subscribers)
	st.negotiatedCodec = negotiateStreamCodec(st.info, st.subscribers)
	st.negotiatedAudioCodec = negotiateStreamAudioCodec(st.supportsAudioOpus, st.subscribers)
	st.info.AudioCodec = st.negotiatedAudioCodec
	for i := range st.nodes {
		if st.nodes[i].Depth == 0 {
			continue
		}
		if sub, ok := st.subscribers[st.nodes[i].PeerID]; ok {
			st.nodes[i].DecodeHint = decodeHintForSubscriber(sub, st.negotiatedCodec)
		}
	}
}

// relayFanoutCapacity returns how many Depth-2 children a Depth-1 node may safely serve (0..StreamMaxFanout).
// Symmetric NAT nodes without LAN/IPv6, opted-out nodes, demoted nodes, or upload-budget-constrained
// nodes are kept at 0 so they never become Depth-1 relay bottlenecks.
func relayFanoutCapacity(sub *streamSubscriber, member *Member, bitrateKbps int, demotedUntil time.Time, now time.Time) int {
	if sub == nil || member == nil || member.Disconnected {
		return 0
	}
	if !sub.allowRelay {
		return 0
	}
	if !demotedUntil.IsZero() && now.Before(demotedUntil) {
		return 0
	}
	eps := member.Endpoints
	if (eps.NATType == protocol.NATSymmetricRand || eps.NATType == protocol.NATSymmetricSeq) && eps.LAN == "" && eps.V6 == "" {
		return 0
	}
	if bitrateKbps <= 0 {
		bitrateKbps = defaultStreamBitrate
	}
	if sub.uploadBudgetMbps <= 0 {
		return protocol.StreamMaxFanout
	}
	budgetKbps := sub.uploadBudgetMbps * 1000
	// Reserve 10% protocol overhead per forwarded link, plus 30% safety margin for the first child.
	if budgetKbps >= bitrateKbps*22/10 {
		return protocol.StreamMaxFanout
	}
	if budgetKbps >= bitrateKbps*13/10 {
		return 1
	}
	return 0
}

// depth1CandidateScore ranks subscribers for Depth-1 placement.
// Higher score = stronger Depth-1 parent (prefers non-hub, relay-capable, LAN/IPv6/Cone, low RTT, sticky).
func depth1CandidateScore(sub *streamSubscriber, member *Member, capChildren int, needRelays bool, isHubOrOwner bool) int {
	score := 0
	if needRelays {
		if capChildren >= protocol.StreamMaxFanout {
			score += 20000
		} else if capChildren == 1 {
			score += 12000
		}
	} else if capChildren > 0 {
		score += 2000
	}
	// Prefer non-hub nodes as Depth-1 relays so the active forwarding hub's upload stays dedicated to gameplay.
	if member != nil && !isHubOrOwner {
		score += 4000
	}
	// Keep healthy existing Depth-1 nodes sticky to minimize viewer switchover churn.
	if sub.lastDepth == 1 && (!needRelays || capChildren > 0) {
		score += 1500
	}
	if member != nil {
		eps := member.Endpoints
		if eps.LAN != "" {
			score += 1200
		}
		if eps.V6 != "" {
			score += 900
		}
		if eps.NATType == protocol.NATPublic || eps.NATType == protocol.NATCone {
			score += 700
		}
	}
	if sub.rttMs > 0 {
		if sub.rttMs <= 45 {
			score += 800 - sub.rttMs*5
		} else {
			penalty := sub.rttMs * 4
			if penalty > 1200 {
				penalty = 1200
			}
			score -= penalty
		}
	} else {
		score += 400
	}
	if sub.uploadBudgetMbps <= 0 {
		score += 500
	} else {
		bonus := sub.uploadBudgetMbps * 10
		if bonus > 500 {
			bonus = 500
		}
		score += bonus
	}
	return score
}

func negotiateStreamCodec(info protocol.StreamInfo, subs map[uint64]*streamSubscriber) protocol.StreamCodec {
	if info.Codec == protocol.StreamCodecSynthetic {
		return protocol.StreamCodecSynthetic
	}
	// Priority order locked in design doc: AV1 > HEVC > H.264.
	priority := []protocol.StreamCodec{
		protocol.StreamCodecAV1,
		protocol.StreamCodecHEVC,
		protocol.StreamCodecH264,
	}
	for _, candidate := range priority {
		if !codecSliceContains(info.Encoders, candidate) {
			continue
		}
		supportedByAll := true
		for _, sub := range subs {
			if len(sub.hwDecoders) == 0 && len(sub.swDecoders) == 0 {
				// Viewers that do not advertise decoder lists are assumed to support H.264 software fallback.
				if candidate != protocol.StreamCodecH264 {
					supportedByAll = false
					break
				}
				continue
			}
			if !codecSliceContains(sub.hwDecoders, candidate) && !codecSliceContains(sub.swDecoders, candidate) {
				supportedByAll = false
				break
			}
		}
		if supportedByAll {
			return candidate
		}
	}
	if info.Codec != "" {
		return info.Codec
	}
	return protocol.StreamCodecH264
}

func negotiateStreamAudioCodec(broadcasterSupportsOpus bool, subs map[uint64]*streamSubscriber) protocol.StreamAudioCodec {
	if !broadcasterSupportsOpus {
		return protocol.StreamAudioCodecADPCM
	}
	for _, sub := range subs {
		if !sub.supportsAudioOpus {
			return protocol.StreamAudioCodecADPCM
		}
	}
	return protocol.StreamAudioCodecOpus
}

func decodeHintForSubscriber(sub *streamSubscriber, codec protocol.StreamCodec) string {
	if codec == protocol.StreamCodecSynthetic {
		return "synthetic"
	}
	if codecSliceContains(sub.hwDecoders, codec) {
		return "hw"
	}
	return "sw"
}

// recomputeTreeLocked builds the deterministic 2-level fanout<=2 relay tree for room.Stream.
// Returns the set of subscriber PeerIDs successfully placed in the tree.
func (l *Lobby) recomputeTreeLocked(room *Room, now time.Time) map[uint64]bool {
	st := room.Stream
	placed := make(map[uint64]bool)
	if st == nil {
		return placed
	}

	// Clean expired demotions and unavailable subscribers.
	for pid, until := range st.demotedUntil {
		if !now.Before(until) {
			delete(st.demotedUntil, pid)
		}
	}
	for pid := range st.subscribers {
		m, ok := room.Members[pid]
		if !ok || m.Disconnected {
			delete(st.subscribers, pid)
		}
	}

	st.negotiatedCodec = negotiateStreamCodec(st.info, st.subscribers)
	st.negotiatedAudioCodec = negotiateStreamAudioCodec(st.supportsAudioOpus, st.subscribers)
	st.info.AudioCodec = st.negotiatedAudioCodec
	st.info.ViewerCount = len(st.subscribers)
	st.version++

	rootEdge := protocol.StreamTreeEdge{
		PeerID:           st.info.StreamerPeerID,
		PlayerName:       st.info.StreamerName,
		VirtualIP:        st.info.StreamerIP,
		StreamPort:       st.info.StreamPort,
		Depth:            0,
		AllowRelay:       true,
		UploadBudgetMbps: st.info.UploadBudgetMbps,
	}

	type candidate struct {
		sub    *streamSubscriber
		member *Member
		cap    int
		score  int
	}

	needRelays := len(st.subscribers) > protocol.StreamMaxFanout
	cands := make([]candidate, 0, len(st.subscribers))
	for pid, sub := range st.subscribers {
		m := room.Members[pid]
		capChildren := relayFanoutCapacity(sub, m, st.info.BitrateKbps, st.demotedUntil[pid], now)
		isHubOrOwner := (room.TopologyMode == protocol.TopologyStar && pid == room.HubPeerID) ||
			(room.TopologyMode != protocol.TopologyStar && pid == room.OwnerPeerID)
		cands = append(cands, candidate{
			sub:    sub,
			member: m,
			cap:    capChildren,
			score:  depth1CandidateScore(sub, m, capChildren, needRelays, isHubOrOwner),
		})
	}
	sort.Slice(cands, func(i, j int) bool {
		if cands[i].score != cands[j].score {
			return cands[i].score > cands[j].score
		}
		if !cands[i].sub.joinedAt.Equal(cands[j].sub.joinedAt) {
			return cands[i].sub.joinedAt.Before(cands[j].sub.joinedAt)
		}
		return cands[i].sub.peerID < cands[j].sub.peerID
	})

	d1Count := protocol.StreamMaxFanout
	if len(cands) < d1Count {
		d1Count = len(cands)
	}

	type d1Slot struct {
		cand candidate
		edge protocol.StreamTreeEdge
	}

	d1Slots := make([]*d1Slot, 0, d1Count)
	for i := 0; i < d1Count; i++ {
		c := cands[i]
		edge := protocol.StreamTreeEdge{
			PeerID:           c.sub.peerID,
			PlayerName:       c.member.PlayerName,
			VirtualIP:        c.member.VirtualIP,
			StreamPort:       c.sub.streamPort,
			Depth:            1,
			ParentPeerID:     rootEdge.PeerID,
			ParentIP:         rootEdge.VirtualIP,
			ParentPort:       rootEdge.StreamPort,
			AllowRelay:       c.sub.allowRelay,
			UploadBudgetMbps: c.sub.uploadBudgetMbps,
			DecodeHint:       decodeHintForSubscriber(c.sub, st.negotiatedCodec),
		}
		rootEdge.Children = append(rootEdge.Children, protocol.StreamChildEndpoint{
			PeerID:     c.sub.peerID,
			PlayerName: c.member.PlayerName,
			VirtualIP:  c.member.VirtualIP,
			StreamPort: c.sub.streamPort,
		})
		c.sub.lastDepth = 1
		c.sub.lastParentID = rootEdge.PeerID
		placed[c.sub.peerID] = true
		d1Slots = append(d1Slots, &d1Slot{cand: c, edge: edge})
	}

	d2Edges := make([]protocol.StreamTreeEdge, 0, max(0, len(cands)-d1Count))
	for i := d1Count; i < len(cands); i++ {
		leaf := cands[i]
		excludeID := uint64(0)
		if leaf.sub.excludeParentID != 0 && now.Before(leaf.sub.excludeUntil) {
			excludeID = leaf.sub.excludeParentID
		}

		// Pick the healthiest Depth-1 parent with available capacity (balancing fanout).
		var best *d1Slot
		var fallback *d1Slot
		for _, slot := range d1Slots {
			if len(slot.edge.Children) >= slot.cand.cap {
				continue
			}
			if slot.edge.PeerID == excludeID {
				if fallback == nil || len(slot.edge.Children) < len(fallback.edge.Children) {
					fallback = slot
				}
				continue
			}
			if best == nil ||
				len(slot.edge.Children) < len(best.edge.Children) ||
				(len(slot.edge.Children) == len(best.edge.Children) && slot.cand.score > best.cand.score) {
				best = slot
			}
		}
		if best == nil {
			best = fallback
		}
		if best == nil {
			// No Depth-1 node has remaining relay capacity.
			continue
		}

		best.edge.Children = append(best.edge.Children, protocol.StreamChildEndpoint{
			PeerID:     leaf.sub.peerID,
			PlayerName: leaf.member.PlayerName,
			VirtualIP:  leaf.member.VirtualIP,
			StreamPort: leaf.sub.streamPort,
		})
		leaf.sub.lastDepth = 2
		leaf.sub.lastParentID = best.edge.PeerID
		placed[leaf.sub.peerID] = true
		d2Edges = append(d2Edges, protocol.StreamTreeEdge{
			PeerID:           leaf.sub.peerID,
			PlayerName:       leaf.member.PlayerName,
			VirtualIP:        leaf.member.VirtualIP,
			StreamPort:       leaf.sub.streamPort,
			Depth:            2,
			ParentPeerID:     best.edge.PeerID,
			ParentIP:         best.edge.VirtualIP,
			ParentPort:       best.edge.StreamPort,
			AllowRelay:       leaf.sub.allowRelay,
			UploadBudgetMbps: leaf.sub.uploadBudgetMbps,
			DecodeHint:       decodeHintForSubscriber(leaf.sub, st.negotiatedCodec),
		})
	}

	nodes := make([]protocol.StreamTreeEdge, 0, 1+len(d1Slots)+len(d2Edges))
	nodes = append(nodes, rootEdge)
	for _, slot := range d1Slots {
		nodes = append(nodes, slot.edge)
	}
	nodes = append(nodes, d2Edges...)
	st.nodes = nodes
	return placed
}

// --- Server WebSocket Signaling Handlers ---

func (s *Server) broadcastStreamSync(roomCode string, roomID uint64, evt protocol.StreamSyncEvent) {
	for _, cl := range s.hub.membersOfRoom(roomCode, roomID, 0) {
		_ = cl.send(protocol.MsgStreamSync, evt)
	}
}

func (s *Server) onStreamStart(client *wsClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.StreamStartRequest](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}
	roomCode, roomID, peerID, _, _ := client.roomIdentityWithID()
	if roomCode == "" || peerID == 0 {
		client.sendError(errorCodeFor(ErrNotInRoom), ErrNotInRoom.Error())
		return
	}
	s.topoMu.RLock()
	defer s.topoMu.RUnlock()
	evt, err := s.lobby.StartStream(roomCode, peerID, req)
	if err != nil {
		client.sendError(errorCodeFor(err), err.Error())
		return
	}
	s.broadcastStreamSync(roomCode, roomID, evt)
}

func (s *Server) onStreamStop(client *wsClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.StreamStopRequest](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}
	roomCode, roomID, peerID, _, _ := client.roomIdentityWithID()
	if roomCode == "" || peerID == 0 {
		client.sendError(errorCodeFor(ErrNotInRoom), ErrNotInRoom.Error())
		return
	}
	s.topoMu.RLock()
	defer s.topoMu.RUnlock()
	evt, err := s.lobby.StopStream(roomCode, peerID, req.StreamID)
	if err != nil {
		client.sendError(errorCodeFor(err), err.Error())
		return
	}
	s.broadcastStreamSync(roomCode, roomID, evt)
}

func (s *Server) onStreamSubscribe(client *wsClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.StreamSubscribeRequest](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}
	roomCode, roomID, peerID, _, _ := client.roomIdentityWithID()
	if roomCode == "" || peerID == 0 {
		client.sendError(errorCodeFor(ErrNotInRoom), ErrNotInRoom.Error())
		return
	}
	s.topoMu.RLock()
	defer s.topoMu.RUnlock()
	evt, err := s.lobby.SubscribeStream(roomCode, peerID, req)
	if err != nil {
		client.sendError(errorCodeFor(err), err.Error())
		return
	}
	s.broadcastStreamSync(roomCode, roomID, evt)
}

func (s *Server) onStreamUnsubscribe(client *wsClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.StreamUnsubscribeRequest](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}
	roomCode, roomID, peerID, _, _ := client.roomIdentityWithID()
	if roomCode == "" || peerID == 0 {
		client.sendError(errorCodeFor(ErrNotInRoom), ErrNotInRoom.Error())
		return
	}
	s.topoMu.RLock()
	defer s.topoMu.RUnlock()
	if evt, changed := s.lobby.UnsubscribeStream(roomCode, peerID, req.StreamID); changed {
		s.broadcastStreamSync(roomCode, roomID, evt)
	}
}

func (s *Server) onStreamParentReport(client *wsClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.StreamParentReport](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}
	roomCode, roomID, peerID, _, _ := client.roomIdentityWithID()
	if roomCode == "" || peerID == 0 {
		client.sendError(errorCodeFor(ErrNotInRoom), ErrNotInRoom.Error())
		return
	}
	s.topoMu.RLock()
	defer s.topoMu.RUnlock()
	if evt, changed := s.lobby.ReportStreamParent(roomCode, peerID, req); changed {
		s.broadcastStreamSync(roomCode, roomID, evt)
	}
}
