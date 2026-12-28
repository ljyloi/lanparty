package server

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"net/netip"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

var (
	ErrUnauthorized        = errors.New("invalid group secret")
	ErrInvalidPassword     = errors.New("invalid room password")
	ErrRoomExists          = errors.New("room already exists")
	ErrRoomNotFound        = errors.New("room not found")
	ErrRoomFull            = errors.New("room is full")
	ErrRoomLocked          = errors.New("room is locked by owner")
	ErrTooManyRooms        = errors.New("server room limit reached")
	ErrInvalidRoomCode     = errors.New("room code is required")
	ErrInvalidRole         = errors.New("invalid role")
	ErrInvalidInput        = errors.New("invalid request field")
	ErrDuplicatePubKey     = errors.New("wireguard public key already in room")
	ErrInvalidResumeToken  = errors.New("invalid or expired resume token")
	ErrForbidden           = errors.New("forbidden")
	ErrShelfFull           = errors.New("room shelf is full")
	ErrShelfItemNotFound   = errors.New("shelf item not found")
	ErrChannelNotFound     = errors.New("voice channel not found")
	ErrChannelFull         = errors.New("voice channel is full")
	ErrTooManyChannels     = errors.New("voice channel limit reached")
	ErrPeerNotFound        = errors.New("target peer not found in room")
	ErrNotInRoom           = errors.New("not in a room")
	ErrNotInVoice          = errors.New("not in a voice channel")
	ErrStreamAlreadyActive = errors.New("another member is already streaming in this room")
	ErrStreamNotFound      = errors.New("no active live stream in this room")
	ErrStreamFull          = errors.New("live stream viewer capacity reached")
	ErrUpgradeRequired     = errors.New("client upgrade required for dynamic topology")
)

const (
	maxRoomCodeLen   = 32
	maxPlayerNameLen = 64
	maxGameTitleLen  = 96
	maxPasswordLen   = 64
	maxPubKeyLen     = 128
	maxKickReasonLen = 128
	maxPortStrideAbs = 64
)

// Member represents a connected participant inside a room.
type Member struct {
	PeerID                  uint64
	RoomID                  uint64
	ConnID                  uint64
	PlayerName              string
	Role                    protocol.Role
	VirtualIP               string
	WGPubKey                string
	RelayToken              uint64
	ResumeToken             string
	Endpoints               protocol.Endpoints
	JoinedAt                time.Time
	Disconnected            bool
	DisconnectedAt          time.Time
	DisconnectGen           uint64
	SupportsDynamicTopology bool
}

func cloneMember(m *Member) *Member {
	if m == nil {
		return nil
	}
	cp := *m
	return &cp
}

// Room holds the live topology, ownership, and membership state for a game session.
type Room struct {
	ID           uint64
	Code         string
	Game         string
	Title        string
	GamePort     uint16
	Password     string
	MaxPlayers   int
	CreatedAt    time.Time
	TopologyMode protocol.TopologyMode
	TopologyRev  uint64
	OwnerPeerID  uint64
	HubPeerID    uint64 // Active forwarding hub in TopologyStar; 0 in TopologyMesh
	Locked       bool

	Host          *Member                        // Always synced to Members[OwnerPeerID]
	Members       map[uint64]*Member             // keyed by PeerID
	UsedIPs       map[byte]bool                  // last octet in 10.10.0.x (1..254)
	Shelf         map[string]*protocol.ShelfItem // keyed by ShareID
	ShelfHostOnly bool
	Stream        *roomStreamState
}

// RoomTopologySnapshot is an immutable point-in-time view of a room's topology, ownership,
// voice hub, and members used by signaling to broadcast tailored updates outside l.mu.
type RoomTopologySnapshot struct {
	RoomCode           string
	RoomID             uint64
	TopologyRev        uint64
	Mode               protocol.TopologyMode
	OwnerPeerID        uint64
	HubPeerID          uint64
	HubIP              string
	Locked             bool
	VoiceHubPeerID     uint64
	VoiceHubIP         string
	VoiceHubOnline     bool
	PrevMode           protocol.TopologyMode
	PrevHubPeerID      uint64
	PrevVoiceHubPeerID uint64
	Reason             string
	Members            []*Member
	StreamSync         *protocol.StreamSyncEvent
}

// LeaveResult holds the atomic pre- and post-mutation state of a member removal so
// signaling never suffers from two-lock TOCTOU windows.
type LeaveResult struct {
	Left               *Member
	EvictedPeerIDs     []uint64
	RoomClosed         bool
	PrevMode           protocol.TopologyMode
	PrevHubPeerID      uint64
	PrevVoiceHubPeerID uint64
	NextTopo           *RoomTopologySnapshot
}

func (r *Room) ownerLocked() *Member {
	if r == nil || r.OwnerPeerID == 0 {
		return nil
	}
	return r.Members[r.OwnerPeerID]
}

func (r *Room) hubLocked() *Member {
	if r == nil || r.TopologyMode != protocol.TopologyStar || r.HubPeerID == 0 {
		return nil
	}
	return r.Members[r.HubPeerID]
}

// voiceHubLocked returns the member responsible for hosting the room's HostSFU voice hub:
// the Star Hub in star mode (1-hop from everyone), or the Room Owner in mesh mode (1-hop from everyone).
func (r *Room) voiceHubLocked() *Member {
	if r == nil {
		return nil
	}
	if r.TopologyMode == protocol.TopologyStar {
		if hub := r.hubLocked(); hub != nil {
			return hub
		}
	}
	return r.ownerLocked()
}

func (r *Room) syncMemberRolesLocked() {
	for pid, m := range r.Members {
		if pid == r.OwnerPeerID {
			m.Role = protocol.RoleHost
		} else {
			m.Role = protocol.RoleGuest
		}
	}
	r.Host = r.Members[r.OwnerPeerID]
}

func (r *Room) peersForMemberLocked(member *Member) []*Member {
	if r == nil || member == nil {
		return nil
	}
	if r.TopologyMode == protocol.TopologyMesh || (r.TopologyMode == protocol.TopologyStar && member.PeerID == r.HubPeerID) {
		peers := make([]*Member, 0, len(r.Members))
		for _, m := range r.Members {
			if m.PeerID != member.PeerID {
				peers = append(peers, cloneMember(m))
			}
		}
		sort.Slice(peers, func(i, j int) bool {
			return memberSortLess(peers[i], peers[j])
		})
		return peers
	}
	if hub := r.hubLocked(); hub != nil && hub.PeerID != member.PeerID {
		return []*Member{cloneMember(hub)}
	}
	return nil
}

func (r *Room) electNextOwnerLocked(excludePeerID uint64) *Member {
	var best *Member
	for _, m := range r.Members {
		if excludePeerID != 0 && m.PeerID == excludePeerID {
			continue
		}
		if best == nil {
			best = m
			continue
		}
		if m.SupportsDynamicTopology != best.SupportsDynamicTopology {
			if m.SupportsDynamicTopology {
				best = m
			}
			continue
		}
		if m.Disconnected != best.Disconnected {
			if !m.Disconnected {
				best = m
			}
			continue
		}
		if !m.JoinedAt.Equal(best.JoinedAt) {
			if m.JoinedAt.Before(best.JoinedAt) {
				best = m
			}
			continue
		}
		if m.PeerID < best.PeerID {
			best = m
		}
	}
	return best
}

func hubNetworkScore(m *Member) int {
	score := 0
	switch m.Endpoints.NATType {
	case protocol.NATPublic:
		score += 40
	case protocol.NATCone:
		score += 20
	}
	if m.Endpoints.V6 != "" {
		score += 25
	}
	return score
}

func (r *Room) electBestHubLocked(excludePeerID uint64) *Member {
	var best *Member
	for _, m := range r.Members {
		if excludePeerID != 0 && m.PeerID == excludePeerID {
			continue
		}
		if best == nil {
			best = m
			continue
		}
		if m.SupportsDynamicTopology != best.SupportsDynamicTopology {
			if m.SupportsDynamicTopology {
				best = m
			}
			continue
		}
		if m.Disconnected != best.Disconnected {
			if !m.Disconnected {
				best = m
			}
			continue
		}
		ms := hubNetworkScore(m)
		bs := hubNetworkScore(best)
		if ms != bs {
			if ms > bs {
				best = m
			}
			continue
		}
		mOwner := m.PeerID == r.OwnerPeerID
		bOwner := best.PeerID == r.OwnerPeerID
		if mOwner != bOwner {
			if mOwner {
				best = m
			}
			continue
		}
		if !m.JoinedAt.Equal(best.JoinedAt) {
			if m.JoinedAt.Before(best.JoinedAt) {
				best = m
			}
			continue
		}
		if m.PeerID < best.PeerID {
			best = m
		}
	}
	return best
}

func (r *Room) allMembersSupportDynamicTopologyLocked() bool {
	for _, m := range r.Members {
		if !m.SupportsDynamicTopology {
			return false
		}
	}
	return true
}

func (r *Room) anyMemberSupportsDynamicTopologyLocked() bool {
	for _, m := range r.Members {
		if m.SupportsDynamicTopology {
			return true
		}
	}
	return false
}

func (r *Room) rosterLocked() []protocol.RoomMember {
	members := make([]*Member, 0, len(r.Members))
	for _, m := range r.Members {
		members = append(members, m)
	}
	sort.Slice(members, func(i, j int) bool {
		return memberSortLess(members[i], members[j])
	})

	roster := make([]protocol.RoomMember, 0, len(members))
	for _, m := range members {
		roster = append(roster, protocol.RoomMember{
			PeerID:     m.PeerID,
			PlayerName: m.PlayerName,
			Role:       m.Role,
			IsOwner:    m.PeerID == r.OwnerPeerID,
			IsHub:      r.TopologyMode == protocol.TopologyStar && m.PeerID == r.HubPeerID,
			VirtualIP:  m.VirtualIP,
			Online:     !m.Disconnected,
			HasIPv6:    m.Endpoints.V6 != "",
			HasIPv4:    m.Endpoints.V4 != "",
			NATType:    m.Endpoints.NATType,
			PortStride: m.Endpoints.PortStride,
		})
	}
	return roster
}

func (r *Room) topologySnapshotLocked(reason string) *RoomTopologySnapshot {
	if r == nil {
		return nil
	}
	members := make([]*Member, 0, len(r.Members))
	for _, m := range r.Members {
		members = append(members, cloneMember(m))
	}
	sort.Slice(members, func(i, j int) bool {
		return memberSortLess(members[i], members[j])
	})
	var hubIP string
	if hub := r.hubLocked(); hub != nil {
		hubIP = hub.VirtualIP
	}
	var (
		voiceHubPeerID uint64
		voiceHubIP     string
		voiceHubOnline bool
	)
	if vh := r.voiceHubLocked(); vh != nil {
		voiceHubPeerID = vh.PeerID
		voiceHubIP = vh.VirtualIP
		voiceHubOnline = !vh.Disconnected
	}
	return &RoomTopologySnapshot{
		RoomCode:       r.Code,
		RoomID:         r.ID,
		TopologyRev:    r.TopologyRev,
		Mode:           r.TopologyMode,
		OwnerPeerID:    r.OwnerPeerID,
		HubPeerID:      r.HubPeerID,
		HubIP:          hubIP,
		Locked:         r.Locked,
		VoiceHubPeerID: voiceHubPeerID,
		VoiceHubIP:     voiceHubIP,
		VoiceHubOnline: voiceHubOnline,
		Reason:         reason,
		Members:        members,
	}
}

// PeerInfosForMember builds the tailored WireGuard PeerInfo list (including exact AllowedIPs)
// that viewerPeerID should mount under snap's topology.
func PeerInfosForMember(snap *RoomTopologySnapshot, viewerPeerID uint64, subnetCIDR, relayAddr string) []protocol.PeerInfo {
	if snap == nil || viewerPeerID == 0 {
		return nil
	}
	if subnetCIDR == "" {
		subnetCIDR = protocol.VirtualSubnetCIDR
	}
	if snap.Mode == protocol.TopologyStar && snap.HubPeerID != 0 && viewerPeerID != snap.HubPeerID {
		for _, m := range snap.Members {
			if m.PeerID == snap.HubPeerID {
				info := memberToPeerInfo(m, relayAddr)
				info.AllowedIPs = []string{subnetCIDR}
				return []protocol.PeerInfo{info}
			}
		}
		return nil
	}
	out := make([]protocol.PeerInfo, 0, len(snap.Members))
	for _, m := range snap.Members {
		if m.PeerID == viewerPeerID {
			continue
		}
		info := memberToPeerInfo(m, relayAddr)
		if m.VirtualIP != "" {
			info.AllowedIPs = []string{m.VirtualIP + "/32"}
		}
		out = append(out, info)
	}
	return out
}

// Lobby manages active rooms in memory. Rooms stay alive while at least one member remains
// (automatically transferring ownership and star hub when needed) and are reclaimed when empty.
type Lobby struct {
	mu          sync.RWMutex
	groupSecret string
	maxPlayers  int
	maxRooms    int
	nextRoomID  uint64
	nextConnID  uint64
	rooms       map[string]*Room
}

// NewLobby creates a new in-memory game lobby.
func NewLobby(groupSecret string, maxPlayers int) *Lobby {
	if maxPlayers <= 1 || maxPlayers > 254 {
		maxPlayers = DefaultMaxPlayers
	}
	return &Lobby{
		groupSecret: groupSecret,
		maxPlayers:  maxPlayers,
		maxRooms:    DefaultMaxRooms,
		rooms:       make(map[string]*Room),
	}
}

// SetMaxRooms overrides the maximum concurrent rooms allowed in the lobby.
func (l *Lobby) SetMaxRooms(maxRooms int) {
	if maxRooms <= 0 {
		return
	}
	l.mu.Lock()
	l.maxRooms = maxRooms
	l.mu.Unlock()
}

// Join creates a room (if RoleHost) or adds a guest (if RoleGuest), assigning a
// deterministic virtual IP (10.10.0.1 for host, 10.10.0.2+ for guests) and relay token.
func (l *Lobby) Join(req protocol.JoinRoomRequest) (*Member, []*Member, error) {
	member, peers, _, err := l.JoinOrResume(req)
	return member, peers, err
}

// JoinOrResume creates/joins a room, or reclaims an existing session when req.ResumeToken is set.
func (l *Lobby) JoinOrResume(req protocol.JoinRoomRequest) (*Member, []*Member, bool, error) {
	m, peers, _, _, resumed, err := l.JoinOrResumeWithTopology(req)
	return m, peers, resumed, err
}

// JoinOrResumeWithTopology atomically joins/resumes a room and returns the consistent
// topology snapshot and roster captured under the same lock, eliminating multi-lock TOCTOU.
func (l *Lobby) JoinOrResumeWithTopology(req protocol.JoinRoomRequest) (*Member, []*Member, *RoomTopologySnapshot, []protocol.RoomMember, bool, error) {
	if err := l.Authorize(req.GroupSecret); err != nil {
		return nil, nil, nil, nil, false, err
	}
	req.RoomCode = strings.TrimSpace(req.RoomCode)
	if req.RoomCode == "" {
		return nil, nil, nil, nil, false, ErrInvalidRoomCode
	}
	if err := validateJoinRequest(&req); err != nil {
		return nil, nil, nil, nil, false, err
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	if req.ResumeToken != "" {
		return l.resumeLocked(req)
	}

	capable := req.SupportsDynamicTopology || req.Topology != ""

	switch req.Role {
	case protocol.RoleHost:
		if _, exists := l.rooms[req.RoomCode]; exists {
			return nil, nil, nil, nil, false, ErrRoomExists
		}
		if l.maxRooms > 0 && len(l.rooms) >= l.maxRooms {
			return nil, nil, nil, nil, false, ErrTooManyRooms
		}
		topo := req.Topology
		if topo == "" {
			topo = protocol.TopologyStar
		}
		if topo != protocol.TopologyStar && topo != protocol.TopologyMesh {
			return nil, nil, nil, nil, false, fmt.Errorf("%w: unsupported topology %q", ErrInvalidInput, req.Topology)
		}
		l.nextRoomID++
		roomID := l.nextRoomID
		l.nextConnID++
		connID := l.nextConnID
		member := &Member{
			PeerID:                  randomUint64(),
			RoomID:                  roomID,
			ConnID:                  connID,
			PlayerName:              req.PlayerName,
			Role:                    protocol.RoleHost,
			VirtualIP:               DefaultHostIP,
			WGPubKey:                req.WGPubKey,
			RelayToken:              randomUint64(),
			ResumeToken:             randomHexToken(16),
			Endpoints:               req.Endpoints,
			JoinedAt:                time.Now(),
			SupportsDynamicTopology: capable,
		}
		var hubPeerID uint64
		if topo == protocol.TopologyStar {
			hubPeerID = member.PeerID
		}
		room := &Room{
			ID:           roomID,
			Code:         req.RoomCode,
			Game:         req.Game,
			Title:        req.Title,
			GamePort:     req.GamePort,
			Password:     req.RoomPass,
			MaxPlayers:   l.maxPlayers,
			CreatedAt:    time.Now(),
			TopologyMode: topo,
			TopologyRev:  1,
			OwnerPeerID:  member.PeerID,
			HubPeerID:    hubPeerID,
			Host:         member,
			Members:      map[uint64]*Member{member.PeerID: member},
			UsedIPs:      map[byte]bool{1: true},
			Shelf:        make(map[string]*protocol.ShelfItem),
		}
		l.rooms[req.RoomCode] = room
		return cloneMember(member), nil, room.topologySnapshotLocked(""), room.rosterLocked(), false, nil

	case protocol.RoleGuest:
		room, exists := l.rooms[req.RoomCode]
		if !exists {
			return nil, nil, nil, nil, false, ErrRoomNotFound
		}
		if room.Locked {
			return nil, nil, nil, nil, false, ErrRoomLocked
		}
		if room.Password != "" && !constantTimeSecretEqual(room.Password, req.RoomPass) {
			return nil, nil, nil, nil, false, ErrInvalidPassword
		}
		// Reject legacy clients (without dynamic topology support) from joining a room already
		// running Mesh, a decoupled Star Hub, or a migrated non-default Hub IP so they never
		// mount a broken tunnel or poison dynamic topology transitions for v0.7.0 members.
		if !capable {
			hub := room.hubLocked()
			if room.TopologyMode != protocol.TopologyStar ||
				room.HubPeerID != room.OwnerPeerID ||
				room.TopologyRev > 1 ||
				hub == nil ||
				hub.VirtualIP != DefaultHostIP {
				return nil, nil, nil, nil, false, fmt.Errorf("%w: room is using dynamic topology", ErrUpgradeRequired)
			}
		}
		if len(room.Members) >= room.MaxPlayers {
			return nil, nil, nil, nil, false, ErrRoomFull
		}
		for _, m := range room.Members {
			if req.WGPubKey != "" && m.WGPubKey == req.WGPubKey {
				return nil, nil, nil, nil, false, ErrDuplicatePubKey
			}
		}

		octet, ok := allocGuestOctet(room.UsedIPs)
		if !ok {
			return nil, nil, nil, nil, false, ErrRoomFull
		}
		room.UsedIPs[octet] = true

		l.nextConnID++
		member := &Member{
			PeerID:                  randomUint64(),
			RoomID:                  room.ID,
			ConnID:                  l.nextConnID,
			PlayerName:              req.PlayerName,
			Role:                    protocol.RoleGuest,
			VirtualIP:               fmt.Sprintf("10.10.0.%d", octet),
			WGPubKey:                req.WGPubKey,
			RelayToken:              randomUint64(),
			ResumeToken:             randomHexToken(16),
			Endpoints:               req.Endpoints,
			JoinedAt:                time.Now(),
			SupportsDynamicTopology: capable,
		}
		room.Members[member.PeerID] = member

		return cloneMember(member), room.peersForMemberLocked(member), room.topologySnapshotLocked(""), room.rosterLocked(), false, nil

	default:
		return nil, nil, nil, nil, false, ErrInvalidRole
	}
}

func (l *Lobby) resumeLocked(req protocol.JoinRoomRequest) (*Member, []*Member, *RoomTopologySnapshot, []protocol.RoomMember, bool, error) {
	room, exists := l.rooms[req.RoomCode]
	if !exists {
		return nil, nil, nil, nil, false, ErrRoomNotFound
	}
	if req.Role == protocol.RoleGuest && room.Password != "" && !constantTimeSecretEqual(room.Password, req.RoomPass) {
		return nil, nil, nil, nil, false, ErrInvalidPassword
	}

	var matched *Member
	wantToken := []byte(req.ResumeToken)
	for _, m := range room.Members {
		if m.ResumeToken != "" && subtle.ConstantTimeCompare([]byte(m.ResumeToken), wantToken) == 1 {
			matched = m
			break
		}
	}
	if matched == nil {
		return nil, nil, nil, nil, false, ErrInvalidResumeToken
	}
	if matched.WGPubKey != "" && matched.WGPubKey != req.WGPubKey {
		return nil, nil, nil, nil, false, ErrInvalidResumeToken
	}

	l.nextConnID++
	matched.ConnID = l.nextConnID
	matched.RoomID = room.ID
	matched.Disconnected = false
	matched.DisconnectedAt = time.Time{}
	matched.DisconnectGen++
	matched.Endpoints = req.Endpoints
	if req.SupportsDynamicTopology || req.Topology != "" {
		matched.SupportsDynamicTopology = true
	}
	if req.PlayerName != "" {
		matched.PlayerName = req.PlayerName
	}

	return cloneMember(matched), room.peersForMemberLocked(matched), room.topologySnapshotLocked(""), room.rosterLocked(), true, nil
}

// UpdateEndpoints stores refreshed candidate endpoints for an active room member
// and returns the updated member snapshot alongside its active topology peers.
func (l *Lobby) UpdateEndpoints(roomCode string, peerID uint64, eps protocol.Endpoints) (*Member, []*Member, bool) {
	m, peers, _, _, ok := l.UpdateEndpointsWithTopology(roomCode, 0, peerID, eps)
	return m, peers, ok
}

// UpdateEndpointsWithTopology atomically updates a member's endpoints and returns its
// active topology neighbors together with the exact (TopologyMode, HubPeerID) under one lock.
func (l *Lobby) UpdateEndpointsWithTopology(roomCode string, expectedRoomID, peerID uint64, eps protocol.Endpoints) (*Member, []*Member, protocol.TopologyMode, uint64, bool) {
	if err := validateEndpoints(&eps); err != nil {
		return nil, nil, "", 0, false
	}
	l.mu.Lock()
	defer l.mu.Unlock()

	room, exists := l.rooms[roomCode]
	if !exists || (expectedRoomID != 0 && room.ID != expectedRoomID) {
		return nil, nil, "", 0, false
	}
	member, found := room.Members[peerID]
	if !found {
		return nil, nil, "", 0, false
	}
	member.Endpoints = eps

	return cloneMember(member), room.peersForMemberLocked(member), room.TopologyMode, room.HubPeerID, true
}

func validateJoinRequest(req *protocol.JoinRoomRequest) error {
	if len([]rune(req.RoomCode)) > maxRoomCodeLen {
		return fmt.Errorf("%w: room_code exceeds %d chars", ErrInvalidInput, maxRoomCodeLen)
	}
	if strings.HasPrefix(req.RoomCode, lobbyChannelPrefix) {
		return fmt.Errorf("%w: room_code must not start with %q", ErrInvalidInput, lobbyChannelPrefix)
	}
	for _, r := range req.RoomCode {
		if r <= 0x20 || r == 0x7f {
			return fmt.Errorf("%w: room_code must not contain whitespace or control characters", ErrInvalidInput)
		}
	}
	if len([]rune(req.PlayerName)) > maxPlayerNameLen {
		return fmt.Errorf("%w: player_name exceeds %d chars", ErrInvalidInput, maxPlayerNameLen)
	}
	if len([]rune(req.Game)) > maxGameTitleLen || len([]rune(req.Title)) > maxGameTitleLen {
		return fmt.Errorf("%w: game/title exceeds %d chars", ErrInvalidInput, maxGameTitleLen)
	}
	if len(req.RoomPass) > maxPasswordLen {
		return fmt.Errorf("%w: room_pass exceeds %d bytes", ErrInvalidInput, maxPasswordLen)
	}
	req.WGPubKey = strings.TrimSpace(req.WGPubKey)
	if req.WGPubKey == "" || len(req.WGPubKey) > maxPubKeyLen {
		return fmt.Errorf("%w: wg_pub_key is required and must be <= %d bytes", ErrInvalidInput, maxPubKeyLen)
	}
	if req.Topology != "" && req.Topology != protocol.TopologyStar && req.Topology != protocol.TopologyMesh {
		return fmt.Errorf("%w: unsupported topology %q", ErrInvalidInput, req.Topology)
	}
	return validateEndpoints(&req.Endpoints)
}

func validateEndpoints(eps *protocol.Endpoints) error {
	checkAddr := func(raw string, wantV6 bool, allowAny bool) (string, error) {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			return "", nil
		}
		ap, err := netip.ParseAddrPort(raw)
		if err != nil || ap.Port() == 0 {
			return "", fmt.Errorf("%w: invalid endpoint %q", ErrInvalidInput, raw)
		}
		addr := ap.Addr()
		if addr.IsUnspecified() || addr.IsMulticast() || addr.Is4In6() {
			return "", fmt.Errorf("%w: disallowed endpoint address %q", ErrInvalidInput, raw)
		}
		if !allowAny {
			if wantV6 && !addr.Is6() {
				return "", fmt.Errorf("%w: expected IPv6 endpoint %q", ErrInvalidInput, raw)
			}
			if !wantV6 && !addr.Is4() {
				return "", fmt.Errorf("%w: expected IPv4 endpoint %q", ErrInvalidInput, raw)
			}
		}
		return ap.String(), nil
	}
	var err error
	if eps.LAN, err = checkAddr(eps.LAN, false, true); err != nil {
		return err
	}
	if eps.V4, err = checkAddr(eps.V4, false, false); err != nil {
		return err
	}
	if eps.V6, err = checkAddr(eps.V6, true, false); err != nil {
		return err
	}
	switch eps.NATType {
	case protocol.NATUnknown, protocol.NATPublic, protocol.NATCone, protocol.NATSymmetricSeq, protocol.NATSymmetricRand:
	default:
		return fmt.Errorf("%w: unknown nat_type %q", ErrInvalidInput, eps.NATType)
	}
	if eps.PortStride < -maxPortStrideAbs || eps.PortStride > maxPortStrideAbs {
		return fmt.Errorf("%w: port_stride %d out of bounds", ErrInvalidInput, eps.PortStride)
	}
	return nil
}

func constantTimeSecretEqual(a, b string) bool {
	ha := sha256.Sum256([]byte(a))
	hb := sha256.Sum256([]byte(b))
	return subtle.ConstantTimeCompare(ha[:], hb[:]) == 1
}

// MarkDisconnected marks a room member as temporarily disconnected during the reconnect grace period.
// The returned generation token prevents stale timers from evicting a member who already reconnected.
func (l *Lobby) MarkDisconnected(roomCode string, peerID uint64) (gen uint64, ok bool) {
	return l.MarkDisconnectedForConn(roomCode, peerID, 0)
}

// MarkDisconnectedForConn marks a member disconnected only when connID is 0 or matches the
// member's current active ConnID, preventing a stale WebSocket teardown from evicting a resumed peer.
func (l *Lobby) MarkDisconnectedForConn(roomCode string, peerID, connID uint64) (gen uint64, ok bool) {
	l.mu.Lock()
	defer l.mu.Unlock()

	room, exists := l.rooms[roomCode]
	if !exists {
		return 0, false
	}
	member, found := room.Members[peerID]
	if !found {
		return 0, false
	}
	if connID != 0 && member.ConnID != connID {
		return 0, false
	}
	member.Disconnected = true
	member.DisconnectedAt = time.Now()
	member.DisconnectGen++
	return member.DisconnectGen, true
}

// IsMemberDisconnectedAtGen reports whether peerID in (roomCode, roomID) is still disconnected
// with the exact expectedGen (preventing a stale disconnect goroutine from clobbering a resumed peer).
func (l *Lobby) IsMemberDisconnectedAtGen(roomCode string, roomID, peerID, expectedGen uint64) bool {
	l.mu.RLock()
	defer l.mu.RUnlock()
	room, exists := l.rooms[roomCode]
	if !exists || (roomID != 0 && room.ID != roomID) {
		return false
	}
	m, ok := room.Members[peerID]
	if !ok {
		return false
	}
	return m.Disconnected && m.DisconnectGen == expectedGen
}

// IsVoiceHubDisconnectedAtGen atomically reports whether peerID is BOTH the current active
// voice hub of (roomCode, roomID) AND still disconnected at expectedGen.
func (l *Lobby) IsVoiceHubDisconnectedAtGen(roomCode string, roomID, peerID, expectedGen uint64) bool {
	l.mu.RLock()
	defer l.mu.RUnlock()
	room, exists := l.rooms[roomCode]
	if !exists || (roomID != 0 && room.ID != roomID) {
		return false
	}
	vh := room.voiceHubLocked()
	return vh != nil && vh.PeerID == peerID && vh.Disconnected && vh.DisconnectGen == expectedGen
}

// IsHostConnectedOtherConn reports whether the room's current voice hub is connected on a
// different WebSocket connection than excludeConnID (preventing a stale disconnect from
// clobbering a resumed voice hub).
func (l *Lobby) IsHostConnectedOtherConn(roomCode string, roomID, excludeConnID uint64) bool {
	l.mu.RLock()
	defer l.mu.RUnlock()
	room, exists := l.rooms[roomCode]
	if !exists || (roomID != 0 && room.ID != roomID) {
		return false
	}
	vh := room.voiceHubLocked()
	if vh == nil || vh.Disconnected {
		return false
	}
	return excludeConnID == 0 || vh.ConnID != excludeConnID
}

// ExpireDisconnected removes a member only if they are still disconnected with the matching generation.
func (l *Lobby) ExpireDisconnected(roomCode string, peerID uint64, expectedGen uint64) (left *Member, roomClosed bool) {
	res := l.ExpireDisconnectedWithTopology(roomCode, peerID, expectedGen)
	return res.Left, res.RoomClosed
}

// ExpireDisconnectedDetailed removes a timed-out disconnected member and returns the exact
// peer IDs evicted (all members of that RoomID when roomClosed is true).
func (l *Lobby) ExpireDisconnectedDetailed(roomCode string, peerID uint64, expectedGen uint64) (left *Member, evictedPeerIDs []uint64, roomClosed bool) {
	res := l.ExpireDisconnectedWithTopology(roomCode, peerID, expectedGen)
	return res.Left, res.EvictedPeerIDs, res.RoomClosed
}

// ExpireDisconnectedWithTopology removes a timed-out disconnected member, automatically transferring
// room ownership and/or star hub if capable members remain, and returns atomic pre/post state.
func (l *Lobby) ExpireDisconnectedWithTopology(roomCode string, peerID uint64, expectedGen uint64) LeaveResult {
	l.mu.Lock()
	defer l.mu.Unlock()

	room, exists := l.rooms[roomCode]
	if !exists {
		return LeaveResult{}
	}
	member, ok := room.Members[peerID]
	if !ok || !member.Disconnected || member.DisconnectGen != expectedGen {
		return LeaveResult{}
	}
	return l.removeMemberLocked(roomCode, room, member)
}

// Leave removes a member from a room. The room stays alive and automatically transfers
// ownership/hub whenever capable members remain, closing when empty (or when only legacy
// clients remain after host exit).
func (l *Lobby) Leave(roomCode string, peerID uint64) (left *Member, roomClosed bool) {
	res := l.LeaveDetailed(roomCode, peerID, 0)
	return res.Left, res.RoomClosed
}

// LeaveForConn removes a member only when connID is 0 or matches the member's current active ConnID,
// returning the exact peer IDs evicted so teardown cannot touch a newly recreated room.
func (l *Lobby) LeaveForConn(roomCode string, peerID, connID uint64) (left *Member, evictedPeerIDs []uint64, roomClosed bool) {
	res := l.LeaveDetailed(roomCode, peerID, connID)
	return res.Left, res.EvictedPeerIDs, res.RoomClosed
}

// LeaveDetailed removes a member matching connID (if non-zero), returning atomic pre- and
// post-mutation topology state so signaling never suffers from two-lock TOCTOU windows.
func (l *Lobby) LeaveDetailed(roomCode string, peerID, connID uint64) LeaveResult {
	l.mu.Lock()
	defer l.mu.Unlock()

	room, exists := l.rooms[roomCode]
	if !exists {
		return LeaveResult{}
	}
	member, ok := room.Members[peerID]
	if !ok {
		return LeaveResult{}
	}
	if connID != 0 && member.ConnID != connID {
		return LeaveResult{}
	}
	return l.removeMemberLocked(roomCode, room, member)
}

func (l *Lobby) removeMemberLocked(roomCode string, room *Room, member *Member) LeaveResult {
	snapshot := cloneMember(member)
	prevMode := room.TopologyMode
	prevHub := room.HubPeerID
	var prevVoiceHub uint64
	if vh := room.voiceHubLocked(); vh != nil {
		prevVoiceHub = vh.PeerID
	}
	wasOwner := room.OwnerPeerID == member.PeerID
	wasHub := room.TopologyMode == protocol.TopologyStar && room.HubPeerID == member.PeerID

	delete(room.Members, member.PeerID)
	if octet, parsed := parseLastOctet(member.VirtualIP); parsed {
		delete(room.UsedIPs, octet)
	}
	if len(room.Members) == 0 {
		delete(l.rooms, roomCode)
		return LeaveResult{
			Left:               snapshot,
			EvictedPeerIDs:     []uint64{member.PeerID},
			RoomClosed:         true,
			PrevMode:           prevMode,
			PrevHubPeerID:      prevHub,
			PrevVoiceHubPeerID: prevVoiceHub,
		}
	}

	evictedPeers := []uint64{member.PeerID}

	// Backward-compatibility guardrail for deployed v0.6.x agents:
	// when the Owner or Hub leaves, any legacy member that cannot process MsgRoomTopologyUpdate
	// would become a blackholed 0-peer zombie (and block future topology changes). Evict legacy
	// members cleanly, and close the room if no dynamic-topology-capable members remain.
	if wasOwner || wasHub {
		if !room.anyMemberSupportsDynamicTopologyLocked() {
			evicted := make([]uint64, 0, len(room.Members)+1)
			evicted = append(evicted, member.PeerID)
			for pid := range room.Members {
				evicted = append(evicted, pid)
			}
			delete(l.rooms, roomCode)
			return LeaveResult{
				Left:               snapshot,
				EvictedPeerIDs:     evicted,
				RoomClosed:         true,
				PrevMode:           prevMode,
				PrevHubPeerID:      prevHub,
				PrevVoiceHubPeerID: prevVoiceHub,
			}
		}
		for pid, m := range room.Members {
			if !m.SupportsDynamicTopology {
				evictedPeers = append(evictedPeers, pid)
				delete(room.Members, pid)
				if octet, parsed := parseLastOctet(m.VirtualIP); parsed {
					delete(room.UsedIPs, octet)
				}
			}
		}
	}

	if wasOwner {
		if nextOwner := room.electNextOwnerLocked(0); nextOwner != nil {
			room.OwnerPeerID = nextOwner.PeerID
		} else {
			room.OwnerPeerID = 0
		}
		room.syncMemberRolesLocked()
	}
	if wasHub {
		if nextHub := room.electBestHubLocked(0); nextHub != nil {
			room.HubPeerID = nextHub.PeerID
		} else {
			room.HubPeerID = 0
		}
	}

	var topo *RoomTopologySnapshot
	if wasOwner || wasHub {
		room.TopologyRev++
		reason := "owner_left"
		if wasHub {
			reason = "hub_left"
		}
		topo = room.topologySnapshotLocked(reason)
		topo.PrevMode = prevMode
		topo.PrevHubPeerID = prevHub
		topo.PrevVoiceHubPeerID = prevVoiceHub
		// Only recompute the stream tree if the broadcaster is NOT departing (otherwise
		// HandleStreamPeerUnavailable terminates the stream and topo.StreamSync must stay nil
		// so applyTopologyTransitionLocked does not resurrect a dead stream).
		if room.Stream != nil && room.Stream.info.StreamerPeerID != member.PeerID && (wasHub || (room.TopologyMode == protocol.TopologyMesh && wasOwner)) {
			placed := l.recomputeTreeLocked(room, time.Now())
			l.pruneUnplacedAndRefreshLocked(room, placed)
			evt := l.streamSyncLocked(room)
			topo.StreamSync = &evt
		}
	}
	return LeaveResult{
		Left:               snapshot,
		EvictedPeerIDs:     evictedPeers,
		RoomClosed:         false,
		PrevMode:           prevMode,
		PrevHubPeerID:      prevHub,
		PrevVoiceHubPeerID: prevVoiceHub,
		NextTopo:           topo,
	}
}

// SetRoomTopology lets the current room owner switch between star and mesh topologies or
// designate any online room member as the star-topology forwarding hub (decoupled from owner).
func (l *Lobby) SetRoomTopology(roomCode string, expectedRoomID, callerPeerID uint64, req protocol.RoomSetTopologyRequest) (*RoomTopologySnapshot, bool, error) {
	if req.Mode != protocol.TopologyStar && req.Mode != protocol.TopologyMesh {
		return nil, false, fmt.Errorf("%w: unsupported topology mode %q", ErrInvalidInput, req.Mode)
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	room, exists := l.rooms[roomCode]
	if !exists || (expectedRoomID != 0 && room.ID != expectedRoomID) {
		return nil, false, ErrRoomNotFound
	}
	if _, ok := room.Members[callerPeerID]; !ok {
		return nil, false, ErrNotInRoom
	}
	if room.OwnerPeerID != callerPeerID {
		return nil, false, ErrForbidden
	}

	var nextHub uint64
	if req.Mode == protocol.TopologyStar {
		if req.HubPeerID != 0 {
			target, ok := room.Members[req.HubPeerID]
			if !ok {
				return nil, false, ErrPeerNotFound
			}
			if target.Disconnected {
				return nil, false, fmt.Errorf("%w: target hub peer is offline", ErrInvalidInput)
			}
			nextHub = target.PeerID
		} else if curHub := room.Members[room.HubPeerID]; curHub != nil && !curHub.Disconnected {
			nextHub = curHub.PeerID
		} else if best := room.electBestHubLocked(0); best != nil {
			nextHub = best.PeerID
		}
	}

	if (req.Mode != protocol.TopologyStar || nextHub != room.OwnerPeerID) && !room.allMembersSupportDynamicTopologyLocked() {
		return nil, false, fmt.Errorf("%w: all room members must upgrade before switching topology", ErrUpgradeRequired)
	}

	prevMode := room.TopologyMode
	prevHub := room.HubPeerID
	var prevVoiceHub uint64
	if vh := room.voiceHubLocked(); vh != nil {
		prevVoiceHub = vh.PeerID
	}

	if room.TopologyMode == req.Mode && room.HubPeerID == nextHub {
		snap := room.topologySnapshotLocked("topology_changed")
		snap.PrevMode = prevMode
		snap.PrevHubPeerID = prevHub
		snap.PrevVoiceHubPeerID = prevVoiceHub
		return snap, false, nil
	}

	room.TopologyMode = req.Mode
	room.HubPeerID = nextHub
	room.TopologyRev++
	snap := room.topologySnapshotLocked("topology_changed")
	snap.PrevMode = prevMode
	snap.PrevHubPeerID = prevHub
	snap.PrevVoiceHubPeerID = prevVoiceHub
	if room.Stream != nil && (prevHub != room.HubPeerID || prevVoiceHub != snap.VoiceHubPeerID) {
		placed := l.recomputeTreeLocked(room, time.Now())
		l.pruneUnplacedAndRefreshLocked(room, placed)
		evt := l.streamSyncLocked(room)
		snap.StreamSync = &evt
	}
	return snap, true, nil
}

// TransferRoomOwner transfers room management privileges from the current owner to another
// online member without modifying virtual IPs or forcing a star-hub move.
func (l *Lobby) TransferRoomOwner(roomCode string, expectedRoomID, callerPeerID, targetPeerID uint64) (*RoomTopologySnapshot, error) {
	if targetPeerID == 0 || targetPeerID == callerPeerID {
		return nil, fmt.Errorf("%w: invalid target_peer_id", ErrInvalidInput)
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	room, exists := l.rooms[roomCode]
	if !exists || (expectedRoomID != 0 && room.ID != expectedRoomID) {
		return nil, ErrRoomNotFound
	}
	if _, ok := room.Members[callerPeerID]; !ok {
		return nil, ErrNotInRoom
	}
	if room.OwnerPeerID != callerPeerID {
		return nil, ErrForbidden
	}
	target, ok := room.Members[targetPeerID]
	if !ok {
		return nil, ErrPeerNotFound
	}
	if target.Disconnected {
		return nil, fmt.Errorf("%w: target owner peer is offline", ErrInvalidInput)
	}
	if !room.allMembersSupportDynamicTopologyLocked() {
		return nil, fmt.Errorf("%w: all room members must upgrade before transferring ownership", ErrUpgradeRequired)
	}

	prevMode := room.TopologyMode
	prevHub := room.HubPeerID
	var prevVoiceHub uint64
	if vh := room.voiceHubLocked(); vh != nil {
		prevVoiceHub = vh.PeerID
	}

	room.OwnerPeerID = target.PeerID
	room.syncMemberRolesLocked()
	room.TopologyRev++
	snap := room.topologySnapshotLocked("owner_changed")
	snap.PrevMode = prevMode
	snap.PrevHubPeerID = prevHub
	snap.PrevVoiceHubPeerID = prevVoiceHub
	if room.Stream != nil && prevVoiceHub != snap.VoiceHubPeerID {
		placed := l.recomputeTreeLocked(room, time.Now())
		l.pruneUnplacedAndRefreshLocked(room, placed)
		evt := l.streamSyncLocked(room)
		snap.StreamSync = &evt
	}
	return snap, nil
}

// SetRoomLocked lets the current room owner lock or unlock new guest joins.
// Existing disconnected members reclaiming via a valid ResumeToken can still reconnect.
func (l *Lobby) SetRoomLocked(roomCode string, expectedRoomID, callerPeerID uint64, locked bool) (actorName string, changed bool, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	room, exists := l.rooms[roomCode]
	if !exists || (expectedRoomID != 0 && room.ID != expectedRoomID) {
		return "", false, ErrRoomNotFound
	}
	caller, ok := room.Members[callerPeerID]
	if !ok {
		return "", false, ErrNotInRoom
	}
	if room.OwnerPeerID != callerPeerID {
		return "", false, ErrForbidden
	}
	if room.Locked == locked {
		return caller.PlayerName, false, nil
	}
	room.Locked = locked
	return caller.PlayerName, true, nil
}

// KickMember lets the current room owner immediately evict another member from the room,
// invalidating their ResumeToken and triggering hub failover if the kicked peer was the Star Hub.
func (l *Lobby) KickMember(roomCode string, expectedRoomID, callerPeerID, targetPeerID uint64) (actorName string, res LeaveResult, err error) {
	if targetPeerID == 0 || targetPeerID == callerPeerID {
		return "", LeaveResult{}, fmt.Errorf("%w: invalid target_peer_id", ErrInvalidInput)
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	room, exists := l.rooms[roomCode]
	if !exists || (expectedRoomID != 0 && room.ID != expectedRoomID) {
		return "", LeaveResult{}, ErrRoomNotFound
	}
	caller, ok := room.Members[callerPeerID]
	if !ok {
		return "", LeaveResult{}, ErrNotInRoom
	}
	if room.OwnerPeerID != callerPeerID {
		return "", LeaveResult{}, ErrForbidden
	}
	target, ok := room.Members[targetPeerID]
	if !ok {
		return "", LeaveResult{}, ErrPeerNotFound
	}
	actorName = caller.PlayerName
	res = l.removeMemberLocked(roomCode, room, target)
	return actorName, res, nil
}

// RoomTopologySnapshot returns a point-in-time snapshot of roomCode's topology and members.
func (l *Lobby) RoomTopologySnapshot(roomCode string) (*RoomTopologySnapshot, bool) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	room, exists := l.rooms[roomCode]
	if !exists {
		return nil, false
	}
	return room.topologySnapshotLocked(""), true
}

// IsRoomOwner reports whether peerID is the current authoritative owner of roomCode.
func (l *Lobby) IsRoomOwner(roomCode string, peerID uint64) bool {
	if roomCode == "" || peerID == 0 {
		return false
	}
	l.mu.RLock()
	defer l.mu.RUnlock()
	room, exists := l.rooms[roomCode]
	return exists && room.OwnerPeerID == peerID
}

// RoomOwnerPeerID returns the current authoritative owner's PeerID for (roomCode, expectedRoomID).
func (l *Lobby) RoomOwnerPeerID(roomCode string, expectedRoomID uint64) uint64 {
	if roomCode == "" {
		return 0
	}
	l.mu.RLock()
	defer l.mu.RUnlock()
	room, exists := l.rooms[roomCode]
	if !exists || (expectedRoomID != 0 && room.ID != expectedRoomID) {
		return 0
	}
	return room.OwnerPeerID
}

// IsRoomVoiceHub reports whether peerID is the current HostSFU voice hub for roomCode.
func (l *Lobby) IsRoomVoiceHub(roomCode string, peerID uint64) bool {
	if roomCode == "" || peerID == 0 {
		return false
	}
	l.mu.RLock()
	defer l.mu.RUnlock()
	room, exists := l.rooms[roomCode]
	if !exists {
		return false
	}
	vh := room.voiceHubLocked()
	return vh != nil && vh.PeerID == peerID
}

// RoomRoster returns a deterministic snapshot of all participants in the specified room.
func (l *Lobby) RoomRoster(roomCode string) []protocol.RoomMember {
	l.mu.RLock()
	defer l.mu.RUnlock()

	room, exists := l.rooms[roomCode]
	if !exists {
		return nil
	}
	members := make([]*Member, 0, len(room.Members))
	for _, m := range room.Members {
		members = append(members, m)
	}
	sort.Slice(members, func(i, j int) bool {
		return memberSortLess(members[i], members[j])
	})

	roster := make([]protocol.RoomMember, 0, len(members))
	for _, m := range members {
		roster = append(roster, protocol.RoomMember{
			PeerID:     m.PeerID,
			PlayerName: m.PlayerName,
			Role:       m.Role,
			IsOwner:    m.PeerID == room.OwnerPeerID,
			IsHub:      room.TopologyMode == protocol.TopologyStar && m.PeerID == room.HubPeerID,
			VirtualIP:  m.VirtualIP,
			Online:     !m.Disconnected,
			HasIPv6:    m.Endpoints.V6 != "",
			HasIPv4:    m.Endpoints.V4 != "",
			NATType:    m.Endpoints.NATType,
			PortStride: m.Endpoints.PortStride,
		})
	}
	return roster
}

// Stats returns current active room and participant counts across the lobby.
func (l *Lobby) Stats() (rooms int, players int) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	rooms = len(l.rooms)
	for _, r := range l.rooms {
		players += len(r.Members)
	}
	return rooms, players
}

// Authorize checks a client-supplied group secret against the lobby's secret.
// Any secret is accepted when the lobby has none configured.
func (l *Lobby) Authorize(groupSecret string) error {
	if l.groupSecret != "" && !constantTimeSecretEqual(l.groupSecret, groupSecret) {
		return ErrUnauthorized
	}
	return nil
}

// ListRooms returns summaries of all active rooms, oldest first, to clients
// holding the group secret.
func (l *Lobby) ListRooms(groupSecret string) ([]protocol.RoomSummary, error) {
	if err := l.Authorize(groupSecret); err != nil {
		return nil, err
	}

	l.mu.RLock()
	defer l.mu.RUnlock()

	rooms := make([]*Room, 0, len(l.rooms))
	for _, r := range l.rooms {
		rooms = append(rooms, r)
	}
	sort.Slice(rooms, func(i, j int) bool {
		if !rooms[i].CreatedAt.Equal(rooms[j].CreatedAt) {
			return rooms[i].CreatedAt.Before(rooms[j].CreatedAt)
		}
		return rooms[i].Code < rooms[j].Code
	})

	summaries := make([]protocol.RoomSummary, 0, len(rooms))
	for _, r := range rooms {
		hostName := ""
		if owner := r.ownerLocked(); owner != nil {
			hostName = owner.PlayerName
		}
		hubName := ""
		if hub := r.hubLocked(); hub != nil {
			hubName = hub.PlayerName
		}
		summaries = append(summaries, protocol.RoomSummary{
			RoomCode:    r.Code,
			Game:        r.Game,
			Title:       r.Title,
			HostName:    hostName,
			HubName:     hubName,
			Topology:    r.TopologyMode,
			GamePort:    r.GamePort,
			PlayerCount: len(r.Members),
			MaxPlayers:  r.MaxPlayers,
			HasPassword: r.Password != "",
			Locked:      r.Locked,
		})
	}
	return summaries, nil
}

// HasMemberInRoom reports whether peerID (and optional connID) still belongs to
// the exact live room instance identified by (roomCode, roomID).
func (l *Lobby) HasMemberInRoom(roomCode string, roomID, peerID, connID uint64) bool {
	if roomCode == "" || peerID == 0 {
		return false
	}
	l.mu.RLock()
	defer l.mu.RUnlock()

	room, exists := l.rooms[roomCode]
	if !exists || (roomID != 0 && room.ID != roomID) {
		return false
	}
	m, ok := room.Members[peerID]
	if !ok {
		return false
	}
	if connID != 0 && m.ConnID != connID {
		return false
	}
	return true
}

// MemberPair returns cloned snapshots of two members if both belong to roomCode.
func (l *Lobby) MemberPair(roomCode string, peerA, peerB uint64) (*Member, *Member, bool) {
	ma, mb, _, _, ok := l.MemberPairWithTopology(roomCode, peerA, peerB)
	return ma, mb, ok
}

// MemberPairWithTopology returns cloned snapshots of two room members along with the room's
// active TopologyMode and Star HubPeerID.
func (l *Lobby) MemberPairWithTopology(roomCode string, peerA, peerB uint64) (*Member, *Member, protocol.TopologyMode, uint64, bool) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	room, exists := l.rooms[roomCode]
	if !exists {
		return nil, nil, "", 0, false
	}
	ma, okA := room.Members[peerA]
	mb, okB := room.Members[peerB]
	if !okA || !okB {
		return nil, nil, "", 0, false
	}
	return cloneMember(ma), cloneMember(mb), room.TopologyMode, room.HubPeerID, true
}

// RoomVoiceHubState returns metadata for an active game room together with its TopologyRev
// and the current voice hub's PeerID, online status, and virtual IP.
func (l *Lobby) RoomVoiceHubState(roomCode string) (exists bool, roomID uint64, topoRev uint64, hasPassword bool, title string, maxPlayers int, voiceHubPeerID uint64, voiceHubOnline bool, voiceHubVirtIP string) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	room, ok := l.rooms[roomCode]
	if !ok {
		return false, 0, 0, false, "", 0, 0, false, ""
	}
	title = room.Title
	if title == "" {
		title = room.Game
	}
	if title == "" {
		title = room.Code
	}
	if vh := room.voiceHubLocked(); vh != nil {
		voiceHubPeerID = vh.PeerID
		voiceHubOnline = !vh.Disconnected
		voiceHubVirtIP = vh.VirtualIP
	}
	return true, room.ID, room.TopologyRev, room.Password != "", title, room.MaxPlayers, voiceHubPeerID, voiceHubOnline, voiceHubVirtIP
}

// RoomVoiceHubSnapshot returns metadata for an active game room together with the current
// voice hub's PeerID, online status, and virtual IP.
func (l *Lobby) RoomVoiceHubSnapshot(roomCode string) (exists bool, roomID uint64, hasPassword bool, title string, maxPlayers int, voiceHubPeerID uint64, voiceHubOnline bool, voiceHubVirtIP string) {
	exists, roomID, _, hasPassword, title, maxPlayers, voiceHubPeerID, voiceHubOnline, voiceHubVirtIP = l.RoomVoiceHubState(roomCode)
	return exists, roomID, hasPassword, title, maxPlayers, voiceHubPeerID, voiceHubOnline, voiceHubVirtIP
}

// RoomSnapshot returns lightweight metadata for an active game room (voice hub status/IP).
func (l *Lobby) RoomSnapshot(roomCode string) (exists bool, roomID uint64, hasPassword bool, title string, maxPlayers int, hostOnline bool, hostVirtIP string) {
	exists, roomID, _, hasPassword, title, maxPlayers, _, hostOnline, hostVirtIP = l.RoomVoiceHubState(roomCode)
	return exists, roomID, hasPassword, title, maxPlayers, hostOnline, hostVirtIP
}

func memberSortLess(a, b *Member) bool {
	if a.Role != b.Role {
		return a.Role == protocol.RoleHost
	}
	ao, aOK := parseLastOctet(a.VirtualIP)
	bo, bOK := parseLastOctet(b.VirtualIP)
	if aOK && bOK && ao != bo {
		return ao < bo
	}
	if !a.JoinedAt.Equal(b.JoinedAt) {
		return a.JoinedAt.Before(b.JoinedAt)
	}
	return a.PeerID < b.PeerID
}

func allocGuestOctet(used map[byte]bool) (byte, bool) {
	for i := 2; i <= 254; i++ {
		b := byte(i)
		if !used[b] {
			return b, true
		}
	}
	if !used[1] {
		return 1, true
	}
	return 0, false
}

func parseLastOctet(ip string) (byte, bool) {
	var a, b, c, d int
	if n, err := fmt.Sscanf(ip, "%d.%d.%d.%d", &a, &b, &c, &d); err != nil || n != 4 || d < 0 || d > 255 {
		return 0, false
	}
	return byte(d), true
}

func randomUint64() uint64 {
	var buf [8]byte
	_, _ = rand.Read(buf[:])
	v := binary.BigEndian.Uint64(buf[:])
	if v == 0 {
		return 1
	}
	return v
}

func randomHexToken(numBytes int) string {
	buf := make([]byte, numBytes)
	_, _ = rand.Read(buf)
	return hex.EncodeToString(buf)
}
