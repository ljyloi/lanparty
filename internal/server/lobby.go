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
)

const (
	maxRoomCodeLen   = 32
	maxPlayerNameLen = 64
	maxGameTitleLen  = 96
	maxPasswordLen   = 64
	maxPubKeyLen     = 128
	maxPortStrideAbs = 64
)

// Member represents a connected participant inside a room.
type Member struct {
	PeerID         uint64
	RoomID         uint64
	ConnID         uint64
	PlayerName     string
	Role           protocol.Role
	VirtualIP      string
	WGPubKey       string
	RelayToken     uint64
	ResumeToken    string
	Endpoints      protocol.Endpoints
	JoinedAt       time.Time
	Disconnected   bool
	DisconnectedAt time.Time
	DisconnectGen  uint64
}

func cloneMember(m *Member) *Member {
	if m == nil {
		return nil
	}
	cp := *m
	return &cp
}

// Room holds the live star-topology state for a game session.
type Room struct {
	ID         uint64
	Code       string
	Game       string
	Title      string
	GamePort   uint16
	Password   string
	MaxPlayers int
	CreatedAt  time.Time

	Host          *Member
	Members       map[uint64]*Member             // keyed by PeerID
	UsedIPs       map[byte]bool                  // last octet in 10.10.0.x (1 = host, 2..254 = guests)
	Shelf         map[string]*protocol.ShelfItem // keyed by ShareID
	ShelfHostOnly bool
	Stream        *roomStreamState
}

// Lobby manages active rooms in memory. Rooms are automatically torn down
// when the host disconnects permanently or the last member leaves.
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
	if err := l.Authorize(req.GroupSecret); err != nil {
		return nil, nil, false, err
	}
	req.RoomCode = strings.TrimSpace(req.RoomCode)
	if req.RoomCode == "" {
		return nil, nil, false, ErrInvalidRoomCode
	}
	if err := validateJoinRequest(&req); err != nil {
		return nil, nil, false, err
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	if req.ResumeToken != "" {
		return l.resumeLocked(req)
	}

	switch req.Role {
	case protocol.RoleHost:
		if _, exists := l.rooms[req.RoomCode]; exists {
			return nil, nil, false, ErrRoomExists
		}
		if l.maxRooms > 0 && len(l.rooms) >= l.maxRooms {
			return nil, nil, false, ErrTooManyRooms
		}
		l.nextRoomID++
		roomID := l.nextRoomID
		l.nextConnID++
		connID := l.nextConnID
		member := &Member{
			PeerID:      randomUint64(),
			RoomID:      roomID,
			ConnID:      connID,
			PlayerName:  req.PlayerName,
			Role:        protocol.RoleHost,
			VirtualIP:   DefaultHostIP,
			WGPubKey:    req.WGPubKey,
			RelayToken:  randomUint64(),
			ResumeToken: randomHexToken(16),
			Endpoints:   req.Endpoints,
			JoinedAt:    time.Now(),
		}
		room := &Room{
			ID:         roomID,
			Code:       req.RoomCode,
			Game:       req.Game,
			Title:      req.Title,
			GamePort:   req.GamePort,
			Password:   req.RoomPass,
			MaxPlayers: l.maxPlayers,
			CreatedAt:  time.Now(),
			Host:       member,
			Members:    map[uint64]*Member{member.PeerID: member},
			UsedIPs:    map[byte]bool{1: true},
			Shelf:      make(map[string]*protocol.ShelfItem),
		}
		l.rooms[req.RoomCode] = room
		return cloneMember(member), nil, false, nil

	case protocol.RoleGuest:
		room, exists := l.rooms[req.RoomCode]
		if !exists {
			return nil, nil, false, ErrRoomNotFound
		}
		if room.Password != "" && !constantTimeSecretEqual(room.Password, req.RoomPass) {
			return nil, nil, false, ErrInvalidPassword
		}
		if len(room.Members) >= room.MaxPlayers {
			return nil, nil, false, ErrRoomFull
		}
		for _, m := range room.Members {
			if req.WGPubKey != "" && m.WGPubKey == req.WGPubKey {
				return nil, nil, false, ErrDuplicatePubKey
			}
		}

		octet, ok := allocGuestOctet(room.UsedIPs)
		if !ok {
			return nil, nil, false, ErrRoomFull
		}
		room.UsedIPs[octet] = true

		l.nextConnID++
		member := &Member{
			PeerID:      randomUint64(),
			RoomID:      room.ID,
			ConnID:      l.nextConnID,
			PlayerName:  req.PlayerName,
			Role:        protocol.RoleGuest,
			VirtualIP:   fmt.Sprintf("10.10.0.%d", octet),
			WGPubKey:    req.WGPubKey,
			RelayToken:  randomUint64(),
			ResumeToken: randomHexToken(16),
			Endpoints:   req.Endpoints,
			JoinedAt:    time.Now(),
		}
		room.Members[member.PeerID] = member

		// In star topology, a guest only peers directly with the host.
		var peers []*Member
		if room.Host != nil {
			peers = append(peers, cloneMember(room.Host))
		}
		return cloneMember(member), peers, false, nil

	default:
		return nil, nil, false, ErrInvalidRole
	}
}

func (l *Lobby) resumeLocked(req protocol.JoinRoomRequest) (*Member, []*Member, bool, error) {
	room, exists := l.rooms[req.RoomCode]
	if !exists {
		return nil, nil, false, ErrRoomNotFound
	}
	if req.Role == protocol.RoleGuest && room.Password != "" && !constantTimeSecretEqual(room.Password, req.RoomPass) {
		return nil, nil, false, ErrInvalidPassword
	}

	var matched *Member
	wantToken := []byte(req.ResumeToken)
	for _, m := range room.Members {
		if m.ResumeToken != "" && subtle.ConstantTimeCompare([]byte(m.ResumeToken), wantToken) == 1 {
			matched = m
			break
		}
	}
	if matched == nil || matched.Role != req.Role {
		return nil, nil, false, ErrInvalidResumeToken
	}
	if matched.WGPubKey != "" && matched.WGPubKey != req.WGPubKey {
		return nil, nil, false, ErrInvalidResumeToken
	}

	l.nextConnID++
	matched.ConnID = l.nextConnID
	matched.RoomID = room.ID
	matched.Disconnected = false
	matched.DisconnectedAt = time.Time{}
	matched.DisconnectGen++
	matched.Endpoints = req.Endpoints
	if req.PlayerName != "" {
		matched.PlayerName = req.PlayerName
	}

	var peers []*Member
	if matched.Role == protocol.RoleGuest {
		if room.Host != nil {
			peers = append(peers, cloneMember(room.Host))
		}
	} else {
		for _, m := range room.Members {
			if m.PeerID != matched.PeerID {
				peers = append(peers, cloneMember(m))
			}
		}
		sort.Slice(peers, func(i, j int) bool {
			return memberSortLess(peers[i], peers[j])
		})
	}
	return cloneMember(matched), peers, true, nil
}

// UpdateEndpoints stores refreshed candidate endpoints for an active room member
// and returns the updated member snapshot alongside its star-topology peer(s).
func (l *Lobby) UpdateEndpoints(roomCode string, peerID uint64, eps protocol.Endpoints) (*Member, []*Member, bool) {
	if err := validateEndpoints(&eps); err != nil {
		return nil, nil, false
	}
	l.mu.Lock()
	defer l.mu.Unlock()

	room, exists := l.rooms[roomCode]
	if !exists {
		return nil, nil, false
	}
	member, found := room.Members[peerID]
	if !found {
		return nil, nil, false
	}
	member.Endpoints = eps

	var peers []*Member
	if member.Role == protocol.RoleGuest {
		if room.Host != nil {
			peers = append(peers, cloneMember(room.Host))
		}
	} else {
		for _, m := range room.Members {
			if m.PeerID != member.PeerID {
				peers = append(peers, cloneMember(m))
			}
		}
		sort.Slice(peers, func(i, j int) bool {
			return memberSortLess(peers[i], peers[j])
		})
	}
	return cloneMember(member), peers, true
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

// IsHostConnectedOtherConn reports whether the room's host is currently connected on a
// different WebSocket connection than excludeConnID (preventing a stale disconnect from
// clobbering a host that has already resumed on a newer connection).
func (l *Lobby) IsHostConnectedOtherConn(roomCode string, roomID, excludeConnID uint64) bool {
	l.mu.RLock()
	defer l.mu.RUnlock()
	room, exists := l.rooms[roomCode]
	if !exists || (roomID != 0 && room.ID != roomID) {
		return false
	}
	for _, m := range room.Members {
		if m.Role == protocol.RoleHost {
			if m.Disconnected {
				return false
			}
			return excludeConnID == 0 || m.ConnID != excludeConnID
		}
	}
	return false
}

// ExpireDisconnected removes a member only if they are still disconnected with the matching generation.
func (l *Lobby) ExpireDisconnected(roomCode string, peerID uint64, expectedGen uint64) (left *Member, roomClosed bool) {
	left, _, roomClosed = l.ExpireDisconnectedDetailed(roomCode, peerID, expectedGen)
	return left, roomClosed
}

// ExpireDisconnectedDetailed removes a timed-out disconnected member and returns the exact
// peer IDs evicted (all members of that RoomID when roomClosed is true).
func (l *Lobby) ExpireDisconnectedDetailed(roomCode string, peerID uint64, expectedGen uint64) (left *Member, evictedPeerIDs []uint64, roomClosed bool) {
	l.mu.Lock()
	defer l.mu.Unlock()

	room, exists := l.rooms[roomCode]
	if !exists {
		return nil, nil, false
	}
	member, ok := room.Members[peerID]
	if !ok || !member.Disconnected || member.DisconnectGen != expectedGen {
		return nil, nil, false
	}
	return l.removeMemberLocked(roomCode, room, member)
}

// Leave removes a member from a room. If the leaving member is the host,
// the entire room is destroyed and roomClosed is returned as true.
func (l *Lobby) Leave(roomCode string, peerID uint64) (left *Member, roomClosed bool) {
	left, _, roomClosed = l.LeaveForConn(roomCode, peerID, 0)
	return left, roomClosed
}

// LeaveForConn removes a member only when connID is 0 or matches the member's current active ConnID,
// returning the exact peer IDs evicted so teardown cannot touch a newly recreated room.
func (l *Lobby) LeaveForConn(roomCode string, peerID, connID uint64) (left *Member, evictedPeerIDs []uint64, roomClosed bool) {
	l.mu.Lock()
	defer l.mu.Unlock()

	room, exists := l.rooms[roomCode]
	if !exists {
		return nil, nil, false
	}
	member, ok := room.Members[peerID]
	if !ok {
		return nil, nil, false
	}
	if connID != 0 && member.ConnID != connID {
		return nil, nil, false
	}
	return l.removeMemberLocked(roomCode, room, member)
}

func (l *Lobby) removeMemberLocked(roomCode string, room *Room, member *Member) (left *Member, evictedPeerIDs []uint64, roomClosed bool) {
	snapshot := cloneMember(member)
	if member.Role == protocol.RoleHost {
		evictedPeerIDs = make([]uint64, 0, len(room.Members))
		for pid := range room.Members {
			evictedPeerIDs = append(evictedPeerIDs, pid)
		}
		delete(l.rooms, roomCode)
		return snapshot, evictedPeerIDs, true
	}

	delete(room.Members, member.PeerID)
	if octet, parsed := parseLastOctet(member.VirtualIP); parsed {
		delete(room.UsedIPs, octet)
	}
	if len(room.Members) == 0 {
		delete(l.rooms, roomCode)
		return snapshot, []uint64{member.PeerID}, true
	}
	return snapshot, []uint64{member.PeerID}, false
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
		if r.Host != nil {
			hostName = r.Host.PlayerName
		}
		summaries = append(summaries, protocol.RoomSummary{
			RoomCode:    r.Code,
			Game:        r.Game,
			Title:       r.Title,
			HostName:    hostName,
			GamePort:    r.GamePort,
			PlayerCount: len(r.Members),
			MaxPlayers:  r.MaxPlayers,
			HasPassword: r.Password != "",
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
	l.mu.RLock()
	defer l.mu.RUnlock()

	room, exists := l.rooms[roomCode]
	if !exists {
		return nil, nil, false
	}
	ma, okA := room.Members[peerA]
	mb, okB := room.Members[peerB]
	if !okA || !okB {
		return nil, nil, false
	}
	return cloneMember(ma), cloneMember(mb), true
}

// RoomSnapshot returns lightweight metadata for an active game room.
func (l *Lobby) RoomSnapshot(roomCode string) (exists bool, roomID uint64, hasPassword bool, title string, maxPlayers int, hostOnline bool, hostVirtIP string) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	room, ok := l.rooms[roomCode]
	if !ok {
		return false, 0, false, "", 0, false, ""
	}
	title = room.Title
	if title == "" {
		title = room.Game
	}
	if title == "" {
		title = room.Code
	}
	if room.Host != nil {
		hostOnline = !room.Host.Disconnected
		hostVirtIP = room.Host.VirtualIP
	}
	return true, room.ID, room.Password != "", title, room.MaxPlayers, hostOnline, hostVirtIP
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
