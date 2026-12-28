package server

import (
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/ljyloi/lanparty/pkg/protocol"
	"github.com/ljyloi/lanparty/pkg/roomcrypto"
)

const (
	lobbyChannelPrefix          = "lobby:"
	maxVoiceChannelIDLen        = 48
	maxVoiceTitleLen            = 64
	maxCustomLobbyVoiceChannels = 64
	defaultVoiceSurvivalGrace   = 30 * time.Second
	voiceSurvivalTokenTTL       = 24 * time.Hour
	voiceDegradedTTL            = 30 * time.Second
)

type voiceMemberEntry struct {
	Member       protocol.VoiceMember
	Client       *wsClient
	JoinedAt     time.Time
	SupportsOpus bool
}

type voiceSurvivalToken struct {
	Token     string
	ExpiresAt time.Time
}

// VoiceChannelState holds the live membership and dual-mode SFU routing state
// for either a lobby voice channel or a room-scoped voice channel.
type VoiceChannelState struct {
	ChannelID   string
	Title       string
	IsLobby     bool
	IsPermanent bool
	RoomCode    string
	RoomID      uint64
	HasPassword bool
	MaxMembers  int
	CreatedAt   time.Time
	SeedOrder   int

	VPSChannelID   uint64
	Members        map[uint64]*voiceMemberEntry
	ActiveHub      protocol.VoiceHubMode
	Reason         string
	HostVoiceIP    string
	HostVoicePort  uint16
	HostOnline     bool
	HostReady      bool
	VoiceHubPeerID uint64
	TopologyRev    uint64
	ForceVPS       bool
	KeyCoordinator uint64
	LastEpoch      uint16
	Codec          protocol.VoiceCodec

	SurvivalTokens   map[uint64]voiceSurvivalToken
	SurviveUntil     time.Time
	DegradedPeers    map[uint64]time.Time
	ServerMutedPeers map[uint64]bool
}

func (ch *VoiceChannelState) pruneDegradedPeersLocked(now time.Time) {
	if len(ch.DegradedPeers) == 0 {
		return
	}
	cutoff := now.Add(-voiceDegradedTTL)
	for pid, ts := range ch.DegradedPeers {
		if ts.Before(cutoff) {
			delete(ch.DegradedPeers, pid)
		}
	}
}

func (ch *VoiceChannelState) hasValidSurvivalTokenLocked(tok string, now time.Time) bool {
	if tok == "" || len(ch.SurvivalTokens) == 0 {
		return false
	}
	want := []byte(tok)
	matched := false
	for pid, entry := range ch.SurvivalTokens {
		if now.After(entry.ExpiresAt) {
			delete(ch.SurvivalTokens, pid)
			continue
		}
		if subtle.ConstantTimeCompare([]byte(entry.Token), want) == 1 {
			matched = true
		}
	}
	return matched
}

func (ch *VoiceChannelState) issueSurvivalTokenLocked(peerID uint64, now time.Time) (string, error) {
	tok, err := roomcrypto.RandomTokenHex(16)
	if err != nil {
		return "", err
	}
	if ch.SurvivalTokens == nil {
		ch.SurvivalTokens = make(map[uint64]voiceSurvivalToken)
	}
	for pid, entry := range ch.SurvivalTokens {
		if now.After(entry.ExpiresAt) {
			delete(ch.SurvivalTokens, pid)
		}
	}
	maxTokens := ch.MaxMembers * 2
	if maxTokens < 64 {
		maxTokens = 64
	}
	if _, exists := ch.SurvivalTokens[peerID]; !exists && len(ch.SurvivalTokens) >= maxTokens {
		var oldestPID uint64
		var oldestExp time.Time
		for pid, entry := range ch.SurvivalTokens {
			if oldestPID == 0 || entry.ExpiresAt.Before(oldestExp) {
				oldestPID = pid
				oldestExp = entry.ExpiresAt
			}
		}
		if oldestPID != 0 {
			delete(ch.SurvivalTokens, oldestPID)
		}
	}
	ch.SurvivalTokens[peerID] = voiceSurvivalToken{
		Token:     tok,
		ExpiresAt: now.Add(voiceSurvivalTokenTTL),
	}
	return tok, nil
}

func (ch *VoiceChannelState) electKeyCoordinatorLocked() uint64 {
	if len(ch.Members) == 0 {
		return 0
	}
	// Keep the active KeyCoordinator while they remain in the channel so a newly
	// joining member with a lower random PeerID cannot hijack epoch 1 and cause
	// an E2EE ErrEpochConflict split-brain with existing members.
	if ch.KeyCoordinator != 0 {
		if _, ok := ch.Members[ch.KeyCoordinator]; ok {
			return ch.KeyCoordinator
		}
	}
	if !ch.IsLobby && ch.HostOnline {
		for _, entry := range ch.Members {
			if entry.Member.IsHost {
				return entry.Member.PeerID
			}
		}
	}
	var lowest uint64
	for pid := range ch.Members {
		if lowest == 0 || pid < lowest {
			lowest = pid
		}
	}
	return lowest
}

func (ch *VoiceChannelState) recomputeRouteLocked() {
	ch.pruneDegradedPeersLocked(time.Now())
	if ch.IsLobby {
		ch.ActiveHub = protocol.VoiceHubVPS
		ch.Reason = protocol.VoiceReasonLobbyChannel
		ch.HostOnline = false
		ch.HostReady = false
	} else if ch.ForceVPS {
		ch.ActiveHub = protocol.VoiceHubVPS
		ch.Reason = protocol.VoiceReasonForcedVPS
	} else if !ch.HostOnline {
		ch.ActiveHub = protocol.VoiceHubVPS
		ch.Reason = protocol.VoiceReasonHostOffline
	} else if len(ch.DegradedPeers) > 0 {
		ch.ActiveHub = protocol.VoiceHubVPS
		ch.Reason = protocol.VoiceReasonHostDegraded
	} else if ch.HostReady && ch.HostVoicePort > 0 {
		ch.ActiveHub = protocol.VoiceHubHost
		ch.Reason = protocol.VoiceReasonHostDirect
	} else {
		ch.ActiveHub = protocol.VoiceHubVPS
		// Host is online (otherwise the !ch.HostOnline branch above would have matched),
		// so never mislabel an online Host awaiting HostSFU readiness as HostOffline.
		ch.Reason = protocol.VoiceReasonHostDegraded
	}
	ch.KeyCoordinator = ch.electKeyCoordinatorLocked()
	ch.Codec = ch.negotiateCodecLocked()
}

func (ch *VoiceChannelState) negotiateCodecLocked() protocol.VoiceCodec {
	if len(ch.Members) == 0 {
		return 0
	}
	for _, entry := range ch.Members {
		if !entry.SupportsOpus {
			return protocol.VoiceCodecADPCM24k
		}
	}
	return protocol.VoiceCodecOpus
}

func (ch *VoiceChannelState) routeSnapshotLocked(relayAddr string) protocol.VoiceRouteUpdate {
	return protocol.VoiceRouteUpdate{
		ChannelID:      ch.ChannelID,
		ActiveHub:      ch.ActiveHub,
		Reason:         ch.Reason,
		HostVoiceIP:    ch.HostVoiceIP,
		HostVoicePort:  ch.HostVoicePort,
		VPSRelayAddr:   relayAddr,
		VPSChannelID:   ch.VPSChannelID,
		KeyCoordinator: ch.KeyCoordinator,
		MinEpoch:       ch.LastEpoch,
		HostOnline:     ch.HostOnline,
		ForceVPS:       ch.ForceVPS,
		Codec:          ch.Codec,
	}
}

func (ch *VoiceChannelState) rosterSnapshotLocked() []protocol.VoiceMember {
	if len(ch.Members) == 0 {
		return []protocol.VoiceMember{}
	}
	entries := make([]*voiceMemberEntry, 0, len(ch.Members))
	for _, e := range ch.Members {
		entries = append(entries, e)
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].Member.IsHost != entries[j].Member.IsHost {
			return entries[i].Member.IsHost
		}
		if !entries[i].JoinedAt.Equal(entries[j].JoinedAt) {
			return entries[i].JoinedAt.Before(entries[j].JoinedAt)
		}
		return entries[i].Member.PeerID < entries[j].Member.PeerID
	})
	out := make([]protocol.VoiceMember, 0, len(entries))
	for _, e := range entries {
		out = append(out, e.Member)
	}
	return out
}

func (ch *VoiceChannelState) serverMutedPeerIDsLocked() []uint64 {
	if ch.IsLobby || len(ch.ServerMutedPeers) == 0 {
		return nil
	}
	out := make([]uint64, 0, len(ch.ServerMutedPeers))
	for pid, muted := range ch.ServerMutedPeers {
		if muted && pid != 0 {
			out = append(out, pid)
		}
	}
	if len(out) == 0 {
		return nil
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func (ch *VoiceChannelState) memberClientsLocked(excludePeerID uint64) []*wsClient {
	if len(ch.Members) == 0 {
		return nil
	}
	out := make([]*wsClient, 0, len(ch.Members))
	for pid, e := range ch.Members {
		if excludePeerID != 0 && pid == excludePeerID {
			continue
		}
		if e.Client != nil {
			out = append(out, e.Client)
		}
	}
	return out
}

// voiceManager coordinates lobby voice channels and room-scoped dual-mode SFU channels.
type voiceManager struct {
	mu               sync.RWMutex
	maxMembers       int
	nextVPSChannelID uint64
	channels         map[string]*VoiceChannelState
}

func newVoiceManager(maxMembers int) *voiceManager {
	if maxMembers <= 0 {
		maxMembers = DefaultVoiceMaxMembers
	}
	vm := &voiceManager{
		maxMembers: maxMembers,
		channels:   make(map[string]*VoiceChannelState),
	}
	vm.seedPermanentLobbyChannel("lobby:general", "开黑大厅 #1", 1)
	vm.seedPermanentLobbyChannel("lobby:team-1", "开黑大厅 #2", 2)
	return vm
}

func (vm *voiceManager) seedPermanentLobbyChannel(channelID, title string, order int) {
	vm.nextVPSChannelID++
	vm.channels[channelID] = &VoiceChannelState{
		ChannelID:    channelID,
		Title:        title,
		IsLobby:      true,
		IsPermanent:  true,
		MaxMembers:   vm.maxMembers,
		CreatedAt:    time.Now(),
		SeedOrder:    order,
		VPSChannelID: vm.nextVPSChannelID,
		Members:      make(map[uint64]*voiceMemberEntry),
		ActiveHub:    protocol.VoiceHubVPS,
		Reason:       protocol.VoiceReasonLobbyChannel,
	}
}

func (vm *voiceManager) stats() (activeChannels, activeMembers int) {
	vm.mu.RLock()
	defer vm.mu.RUnlock()
	for _, ch := range vm.channels {
		if n := len(ch.Members); n > 0 {
			activeChannels++
			activeMembers += n
		}
	}
	return activeChannels, activeMembers
}

func isLobbyChannelID(id string) bool {
	return strings.HasPrefix(id, lobbyChannelPrefix)
}

func validateVoiceChannelID(id string) error {
	if id == "" || len([]rune(id)) > maxVoiceChannelIDLen {
		return fmt.Errorf("%w: invalid channel_id", ErrInvalidInput)
	}
	for _, r := range id {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return fmt.Errorf("%w: channel_id must not contain whitespace or control characters", ErrInvalidInput)
		}
	}
	if isLobbyChannelID(id) {
		slug := strings.TrimPrefix(id, lobbyChannelPrefix)
		if slug == "" {
			return fmt.Errorf("%w: lobby channel slug is required", ErrInvalidInput)
		}
	}
	return nil
}

func (vm *voiceManager) listChannels() []protocol.VoiceChannelSummary {
	vm.mu.RLock()
	defer vm.mu.RUnlock()

	list := make([]*VoiceChannelState, 0, len(vm.channels))
	for _, ch := range vm.channels {
		if !ch.IsPermanent && len(ch.Members) == 0 {
			continue
		}
		list = append(list, ch)
	}
	sort.Slice(list, func(i, j int) bool {
		a, b := list[i], list[j]
		if a.IsPermanent != b.IsPermanent {
			return a.IsPermanent
		}
		if a.IsPermanent && b.IsPermanent && a.SeedOrder != b.SeedOrder {
			return a.SeedOrder < b.SeedOrder
		}
		if a.IsLobby != b.IsLobby {
			return a.IsLobby
		}
		if !a.CreatedAt.Equal(b.CreatedAt) {
			return a.CreatedAt.Before(b.CreatedAt)
		}
		return a.ChannelID < b.ChannelID
	})

	summaries := make([]protocol.VoiceChannelSummary, 0, len(list))
	for _, ch := range list {
		roster := ch.rosterSnapshotLocked()
		names := make([]string, 0, len(roster))
		for _, m := range roster {
			name := m.PlayerName
			if name == "" {
				name = fmt.Sprintf("Peer-%d", m.PeerID)
			}
			names = append(names, name)
		}
		summaries = append(summaries, protocol.VoiceChannelSummary{
			ChannelID:   ch.ChannelID,
			Title:       ch.Title,
			IsLobby:     ch.IsLobby,
			IsPermanent: ch.IsPermanent,
			HasPassword: ch.HasPassword,
			RoomCode:    ch.RoomCode,
			ActiveHub:   ch.ActiveHub,
			MemberCount: len(ch.Members),
			MaxMembers:  ch.MaxMembers,
			Members:     names,
		})
	}
	return summaries
}

func (vm *voiceManager) customLobbyCountLocked() int {
	count := 0
	for _, ch := range vm.channels {
		if ch.IsLobby && !ch.IsPermanent {
			count++
		}
	}
	return count
}

func (s *Server) handleListVoiceChannels(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if err := s.lobby.Authorize(r.Header.Get(protocol.GroupSecretHeader)); err != nil {
		w.WriteHeader(http.StatusUnauthorized)
		_ = json.NewEncoder(w).Encode(protocol.ErrorPayload{
			Code:    errorCodeFor(err),
			Message: err.Error(),
		})
		return
	}
	_ = json.NewEncoder(w).Encode(s.voice.listChannels())
}

func (s *Server) onListVoiceChannels(client *wsClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.ListVoiceChannelsRequest](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}
	client.mu.RLock()
	authed := client.authed
	client.mu.RUnlock()

	if req.GroupSecret != "" || !authed {
		if err := s.lobby.Authorize(req.GroupSecret); err != nil {
			client.sendError(errorCodeFor(err), err.Error())
			return
		}
		client.mu.Lock()
		client.authed = true
		client.mu.Unlock()
	}
	_ = client.send(protocol.MsgVoiceChannelList, s.voice.listChannels())
}

func (s *Server) onVoiceJoin(client *wsClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.VoiceJoinRequest](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}
	req.ChannelID = strings.TrimSpace(req.ChannelID)
	req.Title = strings.TrimSpace(req.Title)
	req.PlayerName = strings.TrimSpace(req.PlayerName)
	req.VoicePubKey = strings.TrimSpace(req.VoicePubKey)
	req.SurvivalToken = strings.TrimSpace(req.SurvivalToken)

	if err := validateVoiceChannelID(req.ChannelID); err != nil {
		client.sendError(errorCodeFor(err), err.Error())
		return
	}
	if len([]rune(req.Title)) > maxVoiceTitleLen {
		client.sendError("invalid_input", fmt.Sprintf("title exceeds %d chars", maxVoiceTitleLen))
		return
	}
	if len([]rune(req.PlayerName)) > maxPlayerNameLen {
		client.sendError("invalid_input", fmt.Sprintf("player_name exceeds %d chars", maxPlayerNameLen))
		return
	}
	if len(req.VoicePubKey) > maxPubKeyLen {
		client.sendError("invalid_input", fmt.Sprintf("voice_pubkey exceeds %d bytes", maxPubKeyLen))
		return
	}

	client.mu.RLock()
	inRoomCode := client.roomCode
	inRoomID := client.roomID
	inConnID := client.connID
	roomPeerID := client.peerID
	roomVirtIP := client.virtIP
	roomWGPubKey := client.wgPubKey
	roomPlayerName := client.playerName
	roomRelayToken := client.relayToken
	alreadyAuthed := client.authed
	prevVoiceChan := client.voiceChannelID
	existingVoicePeerID := client.voicePeerID
	existingVoiceToken := client.voiceRelayToken
	client.mu.RUnlock()

	isLobby := isLobbyChannelID(req.ChannelID)
	sameGameRoom := !isLobby && inRoomCode == req.ChannelID && roomPeerID != 0

	if !sameGameRoom {
		if req.GroupSecret != "" || !alreadyAuthed {
			if err := s.lobby.Authorize(req.GroupSecret); err != nil {
				client.sendError(errorCodeFor(err), err.Error())
				return
			}
			client.mu.Lock()
			client.authed = true
			client.mu.Unlock()
		}
	}

	var (
		roomExists         bool
		roomID             uint64
		roomHasPassword    bool
		roomTitle          string
		roomMaxPlayers     int
		roomVoiceHubPeerID uint64
		roomHostOnline     bool
		roomHostVirtIP     string
	)
	if !isLobby {
		roomExists, roomID, roomHasPassword, roomTitle, roomMaxPlayers, roomVoiceHubPeerID, roomHostOnline, roomHostVirtIP = s.lobby.RoomVoiceHubSnapshot(req.ChannelID)
		if roomExists && !sameGameRoom {
			if roomHasPassword {
				client.sendError(errorCodeFor(ErrInvalidPassword), ErrInvalidPassword.Error())
			} else {
				client.sendError(errorCodeFor(ErrForbidden), "请先加入该游戏房间后再进入房间语音")
			}
			return
		}
	}

	// Leave any previously joined voice channel before entering the new one.
	if prevVoiceChan != "" {
		s.leaveVoiceClient(client, false)
	}

	var (
		peerID     uint64
		relayToken uint64
		virtIP     string
		isHost     bool
		playerName = req.PlayerName
		voiceKey   = req.VoicePubKey
	)
	if sameGameRoom {
		peerID = roomPeerID
		relayToken = roomRelayToken
		virtIP = roomVirtIP
		isHost = roomVoiceHubPeerID != 0 && roomPeerID == roomVoiceHubPeerID
		if playerName == "" {
			playerName = roomPlayerName
		}
		if voiceKey == "" {
			voiceKey = roomWGPubKey
		}
	} else {
		if roomPeerID != 0 && roomRelayToken != 0 {
			peerID = roomPeerID
			relayToken = roomRelayToken
			virtIP = roomVirtIP
			if playerName == "" {
				playerName = roomPlayerName
			}
			if voiceKey == "" {
				voiceKey = roomWGPubKey
			}
		} else {
			peerID = existingVoicePeerID
			if peerID == 0 {
				peerID = randomUint64()
			}
			relayToken = existingVoiceToken
			if relayToken == 0 {
				relayToken = randomUint64()
			}
		}
	}

	relayAddr := s.advertisedRelayAddr()

	var (
		title           string
		vpsChannelID    uint64
		survivalToken   string
		route           protocol.VoiceRouteUpdate
		routeChanged    bool
		roster          []protocol.VoiceMember
		mutedPeerIDs    []uint64
		initialMuted    bool
		others          []*wsClient
		evictedOld      []evictedVoiceMember
		evictedOldVPSID uint64
		joinErr         error
	)

	now := time.Now()
	s.voice.mu.Lock()
	var roomTopoRev uint64
	if !isLobby {
		roomExists, roomID, roomTopoRev, roomHasPassword, roomTitle, roomMaxPlayers, roomVoiceHubPeerID, roomHostOnline, roomHostVirtIP = s.lobby.RoomVoiceHubState(req.ChannelID)
		sameGameRoom = inRoomCode == req.ChannelID && roomPeerID != 0 &&
			(roomID == 0 || inRoomID == 0 || inRoomID == roomID) &&
			s.lobby.HasMemberInRoom(req.ChannelID, roomID, roomPeerID, inConnID)
		if roomExists && !sameGameRoom {
			if roomHasPassword {
				joinErr = ErrInvalidPassword
			} else {
				joinErr = ErrForbidden
			}
		} else {
			if sameGameRoom {
				isHost = roomVoiceHubPeerID != 0 && roomPeerID == roomVoiceHubPeerID
			}
			if roomExists && roomID != 0 {
				evictedOld, evictedOldVPSID = s.detachSupersededRoomVoiceLocked(req.ChannelID, roomID)
			}
		}
	}
	ch, exists := s.voice.channels[req.ChannelID]
	if joinErr != nil {
		// Re-verified membership check failed under s.voice.mu (TOCTOU guard).
	} else if !exists {
		if isLobby {
			if s.voice.customLobbyCountLocked() >= maxCustomLobbyVoiceChannels {
				joinErr = ErrTooManyChannels
			} else {
				chTitle := req.Title
				if chTitle == "" {
					chTitle = strings.TrimPrefix(req.ChannelID, lobbyChannelPrefix)
				}
				s.voice.nextVPSChannelID++
				ch = &VoiceChannelState{
					ChannelID:    req.ChannelID,
					Title:        chTitle,
					IsLobby:      true,
					IsPermanent:  false,
					MaxMembers:   s.voice.maxMembers,
					CreatedAt:    now,
					VPSChannelID: s.voice.nextVPSChannelID,
					Members:      make(map[uint64]*voiceMemberEntry),
					ActiveHub:    protocol.VoiceHubVPS,
					Reason:       protocol.VoiceReasonLobbyChannel,
				}
				s.voice.channels[req.ChannelID] = ch
			}
		} else {
			if !roomExists {
				joinErr = ErrRoomNotFound
			} else {
				chTitle := roomTitle
				if req.Title != "" {
					chTitle = req.Title
				}
				maxMembers := roomMaxPlayers
				if maxMembers <= 0 {
					maxMembers = DefaultMaxPlayers
				}
				if s.voice.maxMembers > 0 && maxMembers > s.voice.maxMembers {
					maxMembers = s.voice.maxMembers
				}
				initialReason := protocol.VoiceReasonHostOffline
				if roomHostOnline {
					initialReason = protocol.VoiceReasonHostDegraded
				}
				s.voice.nextVPSChannelID++
				ch = &VoiceChannelState{
					ChannelID:        req.ChannelID,
					Title:            chTitle,
					IsLobby:          false,
					IsPermanent:      false,
					RoomCode:         req.ChannelID,
					RoomID:           roomID,
					HasPassword:      roomHasPassword,
					MaxMembers:       maxMembers,
					CreatedAt:        now,
					VPSChannelID:     s.voice.nextVPSChannelID,
					Members:          make(map[uint64]*voiceMemberEntry),
					HostVoiceIP:      roomHostVirtIP,
					HostOnline:       roomHostOnline,
					VoiceHubPeerID:   roomVoiceHubPeerID,
					TopologyRev:      roomTopoRev,
					ActiveHub:        protocol.VoiceHubVPS,
					Reason:           initialReason,
					SurvivalTokens:   make(map[uint64]voiceSurvivalToken),
					DegradedPeers:    make(map[uint64]time.Time),
					ServerMutedPeers: make(map[uint64]bool),
				}
				s.voice.channels[req.ChannelID] = ch
			}
		}
	} else if !isLobby {
		if !roomExists {
			surviving := len(ch.Members) > 0 || (!ch.SurviveUntil.IsZero() && !now.After(ch.SurviveUntil))
			if !surviving {
				delete(s.voice.channels, req.ChannelID)
				joinErr = ErrRoomNotFound
			} else if ch.HasPassword && !sameGameRoom && !ch.hasValidSurvivalTokenLocked(req.SurvivalToken, now) {
				joinErr = ErrInvalidPassword
			}
		} else {
			if !ch.SurviveUntil.IsZero() && len(ch.Members) == 0 {
				ch.SurviveUntil = time.Time{}
				ch.SurvivalTokens = nil
				ch.DegradedPeers = nil
				ch.ServerMutedPeers = nil
				ch.HostReady = false
				ch.HostVoicePort = 0
				ch.ForceVPS = false
			}
			if ch.RoomID == 0 {
				ch.RoomID = roomID
			}
			ch.HasPassword = roomHasPassword
			ch.syncVoiceHubLocked(roomTopoRev, roomVoiceHubPeerID, roomHostVirtIP, roomHostOnline)
		}
	}

	if joinErr == nil {
		if _, alreadyIn := ch.Members[peerID]; !alreadyIn && ch.MaxMembers > 0 && len(ch.Members) >= ch.MaxMembers {
			joinErr = ErrChannelFull
		}
	}

	if joinErr == nil && !isLobby {
		tok, tokErr := ch.issueSurvivalTokenLocked(peerID, now)
		if tokErr != nil {
			joinErr = tokErr
		} else {
			survivalToken = tok
		}
	}

	if joinErr == nil {
		prevRoute := ch.routeSnapshotLocked(relayAddr)
		serverMuted := !ch.IsLobby && ch.ServerMutedPeers[peerID]
		initialMuted = serverMuted
		ch.Members[peerID] = &voiceMemberEntry{
			Member: protocol.VoiceMember{
				PeerID:      peerID,
				PlayerName:  playerName,
				VoicePubKey: voiceKey,
				VirtualIP:   virtIP,
				Muted:       req.Muted,
				Deafened:    req.Deafened,
				ServerMuted: serverMuted,
				IsHost:      isHost,
			},
			Client:       client,
			JoinedAt:     now,
			SupportsOpus: req.SupportsOpus,
		}
		ch.recomputeRouteLocked()
		route = ch.routeSnapshotLocked(relayAddr)
		routeChanged = route != prevRoute
		roster = ch.rosterSnapshotLocked()
		mutedPeerIDs = ch.serverMutedPeerIDsLocked()
		others = ch.memberClientsLocked(peerID)
		vpsChannelID = ch.VPSChannelID
		title = ch.Title
	}
	s.voice.mu.Unlock()

	if len(evictedOld) > 0 {
		s.finalizeEvictedVoiceMembers(req.ChannelID, evictedOldVPSID, evictedOld)
	}

	if joinErr != nil {
		client.sendError(errorCodeFor(joinErr), joinErr.Error())
		return
	}

	// Publish client state and relay session, then re-verify channel membership under
	// s.voice.mu to close the TOCTOU window against concurrent detachSupersededRoomVoiceLocked
	// or concurrent onVoiceMuteMember.
	client.mu.Lock()
	client.voiceChannelID = req.ChannelID
	client.voicePeerID = peerID
	client.voiceRelayToken = relayToken
	client.voicePubKey = voiceKey
	if client.playerName == "" && playerName != "" {
		client.playerName = playerName
	}
	client.mu.Unlock()

	s.relay.RegisterVoiceSessionWithMute(vpsChannelID, peerID, relayToken, initialMuted)

	s.voice.mu.RLock()
	curCh, curOK := s.voice.channels[req.ChannelID]
	stillValid := curOK && curCh.VPSChannelID == vpsChannelID && curCh.Members[peerID] != nil && curCh.Members[peerID].Client == client
	chRoomID := uint64(0)
	curMuted := initialMuted
	if stillValid {
		chRoomID = curCh.RoomID
		curMuted = !curCh.IsLobby && curCh.ServerMutedPeers[peerID]
	}
	s.voice.mu.RUnlock()
	if !stillValid {
		s.relay.UnregisterVoiceSessionToken(vpsChannelID, peerID, relayToken)
		client.mu.Lock()
		if client.voiceChannelID == req.ChannelID && client.voicePeerID == peerID && client.voiceRelayToken == relayToken {
			client.voiceChannelID = ""
		}
		client.mu.Unlock()
		return
	}
	if curMuted != initialMuted {
		s.relay.SetVoiceSessionMuted(vpsChannelID, peerID, curMuted)
	}

	// Notify any non-voice room Host first so HostSFU refreshes its IP allowlist before the guest's
	// first VoicePing, then deliver MsgVoiceJoined to the joining client BEFORE notifying existing
	// voice members (including KeyCoordinator) so early MsgVoiceKeyDistribute frames never race
	// ahead of MsgVoiceJoined and get dropped or wiped on join.
	rosterRecipients := s.roomVoiceRosterRecipients(req.ChannelID, chRoomID, others, peerID)
	otherSet := make(map[*wsClient]bool, len(others))
	for _, cl := range others {
		otherSet[cl] = true
	}
	rosterEvt := protocol.VoiceRosterEvent{
		ChannelID:          req.ChannelID,
		Members:            roster,
		ServerMutedPeerIDs: mutedPeerIDs,
	}
	for _, cl := range rosterRecipients {
		if !otherSet[cl] {
			_ = cl.send(protocol.MsgVoiceRoster, rosterEvt)
		}
	}

	_ = client.send(protocol.MsgVoiceJoined, protocol.VoiceJoinedResponse{
		ChannelID:          req.ChannelID,
		Title:              title,
		PeerID:             peerID,
		RelayToken:         relayToken,
		SurvivalToken:      survivalToken,
		Route:              route,
		Members:            roster,
		ServerMutedPeerIDs: mutedPeerIDs,
	})
	for _, cl := range rosterRecipients {
		if otherSet[cl] {
			_ = cl.send(protocol.MsgVoiceRoster, rosterEvt)
		}
	}
	if routeChanged && len(others) > 0 {
		for _, cl := range others {
			_ = cl.send(protocol.MsgVoiceRouteUpdate, route)
		}
	}

	log.Printf("[voice] peer joined channel=%s peer_id=%d hub=%s reason=%s members=%d",
		req.ChannelID, peerID, route.ActiveHub, route.Reason, len(roster))
}

func (s *Server) onVoiceLeave(client *wsClient, _ protocol.Envelope) {
	// Clean up ONLY voice membership; never kick the client out of their game room.
	// Explicit user leave revokes their host-offline survival token.
	s.leaveVoiceClientWithOptions(client, false, true)
}

// leaveVoiceClient removes a client from their active voice channel.
// When hostDisconnecting is true and the client was the host of that room voice channel,
// host-offline VPS SFU failover is triggered atomically in the same broadcast pass.
func (s *Server) leaveVoiceClient(client *wsClient, hostDisconnecting bool) {
	s.leaveVoiceClientWithOptions(client, hostDisconnecting, false)
}

func (s *Server) leaveVoiceClientWithOptions(client *wsClient, hostDisconnecting, revokeSurvival bool) {
	client.mu.Lock()
	channelID := client.voiceChannelID
	peerID := client.voicePeerID
	voiceToken := client.voiceRelayToken
	roomCode := client.roomCode
	connID := client.connID
	client.voiceChannelID = ""
	client.mu.Unlock()

	if channelID == "" || peerID == 0 {
		return
	}

	isRoomHost := hostDisconnecting && roomCode == channelID && s.lobby.IsRoomVoiceHub(channelID, peerID)
	var roomStillExists bool
	if !isLobbyChannelID(channelID) {
		roomStillExists, _, _, _, _, _, _ = s.lobby.RoomSnapshot(channelID)
	}

	relayAddr := s.advertisedRelayAddr()
	var (
		vpsChannelID uint64
		chRoomID     uint64
		removed      bool
		roster       []protocol.VoiceMember
		mutedPeerIDs []uint64
		route        protocol.VoiceRouteUpdate
		routeChanged bool
		remaining    []*wsClient
	)

	s.voice.mu.Lock()
	ch, ok := s.voice.channels[channelID]
	if ok {
		vpsChannelID = ch.VPSChannelID
		chRoomID = ch.RoomID
		if entry, found := ch.Members[peerID]; found && (entry.Client == client || entry.Client == nil) {
			prevRoute := ch.routeSnapshotLocked(relayAddr)
			wasCoordinator := ch.KeyCoordinator == peerID
			delete(ch.Members, peerID)
			delete(ch.DegradedPeers, peerID)
			if revokeSurvival {
				delete(ch.SurvivalTokens, peerID)
			}
			removed = true
			if (isRoomHost || (entry.Member.IsHost && hostDisconnecting)) && !s.lobby.IsHostConnectedOtherConn(channelID, chRoomID, connID) {
				ch.HostOnline = false
				ch.HostReady = false
				ch.HostVoicePort = 0
				clear(ch.DegradedPeers)
			}
			if len(ch.Members) == 0 && !ch.IsPermanent {
				if ch.IsLobby || (!roomStillExists && time.Now().After(ch.SurviveUntil)) {
					delete(s.voice.channels, channelID)
				} else {
					ch.recomputeRouteLocked()
					mutedPeerIDs = ch.serverMutedPeerIDsLocked()
				}
				roster = []protocol.VoiceMember{}
			} else {
				// Ensure a newly elected KeyCoordinator advances beyond epoch 1 even if
				// the departing coordinator never distributed a key over signaling yet.
				if wasCoordinator && len(ch.Members) > 0 && ch.LastEpoch == 0 {
					ch.LastEpoch = 1
				}
				ch.recomputeRouteLocked()
				route = ch.routeSnapshotLocked(relayAddr)
				routeChanged = route != prevRoute
				roster = ch.rosterSnapshotLocked()
				mutedPeerIDs = ch.serverMutedPeerIDsLocked()
				remaining = ch.memberClientsLocked(0)
			}
		}
	}
	s.voice.mu.Unlock()

	if !removed {
		return
	}
	if vpsChannelID != 0 {
		s.relay.UnregisterVoiceSessionToken(vpsChannelID, peerID, voiceToken)
	}

	excludePeerID := uint64(0)
	if hostDisconnecting {
		excludePeerID = peerID
	}
	rosterRecipients := s.roomVoiceRosterRecipients(channelID, chRoomID, remaining, excludePeerID)
	if len(rosterRecipients) > 0 {
		rosterEvt := protocol.VoiceRosterEvent{
			ChannelID:          channelID,
			Members:            roster,
			ServerMutedPeerIDs: mutedPeerIDs,
		}
		// Always deliver updated roster before route update so a newly elected
		// KeyCoordinator distributes epoch keys against the current member list
		// and a non-voice room Host keeps its HostSFU member IP allowlist synced.
		for _, cl := range rosterRecipients {
			_ = cl.send(protocol.MsgVoiceRoster, rosterEvt)
		}
	}
	if routeChanged && len(remaining) > 0 {
		for _, cl := range remaining {
			_ = cl.send(protocol.MsgVoiceRouteUpdate, route)
		}
	}
}

func (s *Server) onVoiceStateUpdate(client *wsClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.VoiceStateUpdate](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}

	client.mu.RLock()
	channelID := client.voiceChannelID
	peerID := client.voicePeerID
	client.mu.RUnlock()

	if channelID == "" || peerID == 0 {
		client.sendError(errorCodeFor(ErrNotInVoice), ErrNotInVoice.Error())
		return
	}
	if req.ChannelID != "" && req.ChannelID != channelID {
		client.sendError("invalid_input", "channel_id does not match active voice channel")
		return
	}

	var (
		roster       []protocol.VoiceMember
		mutedPeerIDs []uint64
		targets      []*wsClient
		chRoomID     uint64
	)
	s.voice.mu.Lock()
	if ch, ok := s.voice.channels[channelID]; ok {
		chRoomID = ch.RoomID
		if entry, found := ch.Members[peerID]; found {
			entry.Member.Muted = req.Muted
			entry.Member.Deafened = req.Deafened
			roster = ch.rosterSnapshotLocked()
			mutedPeerIDs = ch.serverMutedPeerIDsLocked()
			targets = ch.memberClientsLocked(0)
		}
	}
	s.voice.mu.Unlock()

	rosterRecipients := s.roomVoiceRosterRecipients(channelID, chRoomID, targets, 0)
	if len(rosterRecipients) > 0 {
		evt := protocol.VoiceRosterEvent{
			ChannelID:          channelID,
			Members:            roster,
			ServerMutedPeerIDs: mutedPeerIDs,
		}
		for _, cl := range rosterRecipients {
			_ = cl.send(protocol.MsgVoiceRoster, evt)
		}
	}
}

func (s *Server) onVoiceKeyDistribute(client *wsClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.VoiceKeyDistribute](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}

	client.mu.RLock()
	channelID := client.voiceChannelID
	peerID := client.voicePeerID
	client.mu.RUnlock()

	if channelID == "" || peerID == 0 {
		client.sendError(errorCodeFor(ErrNotInVoice), ErrNotInVoice.Error())
		return
	}
	if req.ChannelID != "" && req.ChannelID != channelID {
		client.sendError("invalid_input", "channel_id does not match active voice channel")
		return
	}
	if req.TargetPeerID == 0 || req.TargetPeerID == peerID {
		client.sendError("invalid_input", "invalid target_peer_id")
		return
	}

	var (
		targetClient *wsClient
		fromPubKey   string
		notCoord     bool
	)
	s.voice.mu.Lock()
	if ch, ok := s.voice.channels[channelID]; ok {
		if ch.KeyCoordinator != peerID {
			notCoord = true
		} else if sender, okSender := ch.Members[peerID]; okSender {
			fromPubKey = sender.Member.VoicePubKey
			if target, okTarget := ch.Members[req.TargetPeerID]; okTarget {
				targetClient = target.Client
				if req.Epoch != 0 && (ch.LastEpoch == 0 || uint16(req.Epoch-ch.LastEpoch) < 0x8000) {
					ch.LastEpoch = req.Epoch
				}
			}
		}
	}
	s.voice.mu.Unlock()

	if notCoord {
		client.sendError(errorCodeFor(ErrUnauthorized), "only the key coordinator may distribute voice keys")
		return
	}
	if targetClient == nil {
		client.sendError(errorCodeFor(ErrPeerNotFound), ErrPeerNotFound.Error())
		return
	}

	// Overwrite sender identity and public key from authenticated channel membership.
	req.ChannelID = channelID
	req.FromPeerID = peerID
	req.FromPubKey = fromPubKey
	_ = targetClient.send(protocol.MsgVoiceKeyDistribute, req)
}

func (s *Server) onVoiceSetPolicy(client *wsClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.VoiceSetPolicyRequest](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}

	client.mu.RLock()
	roomCode := client.roomCode
	roomPeerID := client.peerID
	voiceChan := client.voiceChannelID
	client.mu.RUnlock()

	channelID := strings.TrimSpace(req.ChannelID)
	if channelID == "" {
		channelID = voiceChan
		if channelID == "" {
			channelID = roomCode
		}
	}
	if channelID == "" || isLobbyChannelID(channelID) {
		client.sendError("invalid_input", "voice policy only applies to room voice channels")
		return
	}
	if roomCode != channelID || !s.lobby.IsRoomOwner(channelID, roomPeerID) {
		client.sendError(errorCodeFor(ErrForbidden), "only the room owner can change voice policy")
		return
	}

	relayAddr := s.advertisedRelayAddr()
	var (
		route           protocol.VoiceRouteUpdate
		targets         []*wsClient
		evictedOld      []evictedVoiceMember
		evictedOldVPSID uint64
	)

	s.voice.mu.Lock()
	if !s.lobby.IsRoomOwner(channelID, roomPeerID) {
		s.voice.mu.Unlock()
		client.sendError(errorCodeFor(ErrForbidden), "only the room owner can change voice policy")
		return
	}
	exists, roomID, topoRev, hasPassword, roomTitle, maxPlayers, voiceHubPeerID, hostOnline, hostVirtIP := s.lobby.RoomVoiceHubState(channelID)
	if !exists {
		s.voice.mu.Unlock()
		client.sendError(errorCodeFor(ErrRoomNotFound), ErrRoomNotFound.Error())
		return
	}
	if roomID != 0 {
		evictedOld, evictedOldVPSID = s.detachSupersededRoomVoiceLocked(channelID, roomID)
	}
	ch := s.ensureRoomVoiceChannelLocked(channelID, roomID, roomTitle, hasPassword, maxPlayers, hostOnline, hostVirtIP)
	ch.syncVoiceHubLocked(topoRev, voiceHubPeerID, hostVirtIP, hostOnline)
	ch.ForceVPS = req.ForceVPS
	ch.recomputeRouteLocked()
	route = ch.routeSnapshotLocked(relayAddr)
	targets = ch.memberClientsLocked(0)
	s.voice.mu.Unlock()

	if len(evictedOld) > 0 {
		s.finalizeEvictedVoiceMembers(channelID, evictedOldVPSID, evictedOld)
	}

	for _, cl := range targets {
		_ = cl.send(protocol.MsgVoiceRouteUpdate, route)
	}
}

func (s *Server) onVoiceMuteMember(client *wsClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.VoiceMuteMemberRequest](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}

	roomCode, roomID, actorPeerID, _, _ := client.roomIdentityWithID()
	client.mu.RLock()
	voiceChan := client.voiceChannelID
	client.mu.RUnlock()

	channelID := strings.TrimSpace(req.ChannelID)
	if channelID == "" {
		if roomCode != "" {
			channelID = roomCode
		} else {
			channelID = voiceChan
		}
	}
	if channelID == "" || isLobbyChannelID(channelID) {
		client.sendError("invalid_input", "voice mute moderation only applies to room voice channels")
		return
	}
	if req.TargetPeerID == 0 || req.TargetPeerID == actorPeerID {
		client.sendError("invalid_input", "invalid target_peer_id")
		return
	}
	if roomCode != channelID || !s.lobby.IsRoomOwner(channelID, actorPeerID) {
		client.sendError(errorCodeFor(ErrForbidden), "only the room owner can server-mute members")
		return
	}

	var (
		roster          []protocol.VoiceMember
		mutedPeerIDs    []uint64
		targets         []*wsClient
		chRoomID        uint64
		vpsChannelID    uint64
		broadcastRoster bool
		evictedOld      []evictedVoiceMember
		evictedOldVPSID uint64
		muteErr         error
	)

	s.voice.mu.Lock()
	if !s.lobby.IsRoomOwner(channelID, actorPeerID) {
		muteErr = ErrForbidden
	} else {
		exists, curRoomID, topoRev, hasPassword, roomTitle, maxPlayers, voiceHubPeerID, hostOnline, hostVirtIP := s.lobby.RoomVoiceHubState(channelID)
		if !exists || (roomID != 0 && curRoomID != 0 && curRoomID != roomID) {
			muteErr = ErrRoomNotFound
		} else {
			chRoomID = curRoomID
			if curRoomID != 0 {
				evictedOld, evictedOldVPSID = s.detachSupersededRoomVoiceLocked(channelID, curRoomID)
			}
			inRoom := s.lobby.HasMemberInRoom(channelID, curRoomID, req.TargetPeerID, 0)
			ch, chExists := s.voice.channels[channelID]
			inVoice := chExists && ch.Members[req.TargetPeerID] != nil
			if !inRoom && !inVoice {
				muteErr = ErrPeerNotFound
			} else {
				if !chExists && req.ServerMuted {
					ch = s.ensureRoomVoiceChannelLocked(channelID, curRoomID, roomTitle, hasPassword, maxPlayers, hostOnline, hostVirtIP)
					ch.syncVoiceHubLocked(topoRev, voiceHubPeerID, hostVirtIP, hostOnline)
				}
				if ch != nil {
					vpsChannelID = ch.VPSChannelID
					if ch.ServerMutedPeers == nil {
						ch.ServerMutedPeers = make(map[uint64]bool)
					}
					prevMuted := ch.ServerMutedPeers[req.TargetPeerID]
					if req.ServerMuted {
						ch.ServerMutedPeers[req.TargetPeerID] = true
					} else {
						delete(ch.ServerMutedPeers, req.TargetPeerID)
					}
					if prevMuted != req.ServerMuted {
						broadcastRoster = true
					}
					if entry, ok := ch.Members[req.TargetPeerID]; ok {
						if entry.Member.ServerMuted != req.ServerMuted {
							entry.Member.ServerMuted = req.ServerMuted
							broadcastRoster = true
						}
					}
					if broadcastRoster {
						roster = ch.rosterSnapshotLocked()
						mutedPeerIDs = ch.serverMutedPeerIDsLocked()
						targets = ch.memberClientsLocked(0)
					}
				}
			}
		}
	}
	s.voice.mu.Unlock()

	if len(evictedOld) > 0 {
		s.finalizeEvictedVoiceMembers(channelID, evictedOldVPSID, evictedOld)
	}
	if muteErr != nil {
		client.sendError(errorCodeFor(muteErr), muteErr.Error())
		return
	}
	if vpsChannelID != 0 {
		s.relay.SetVoiceSessionMuted(vpsChannelID, req.TargetPeerID, req.ServerMuted)
	}
	if broadcastRoster {
		rosterEvt := protocol.VoiceRosterEvent{
			ChannelID:          channelID,
			Members:            roster,
			ServerMutedPeerIDs: mutedPeerIDs,
		}
		for _, cl := range s.roomVoiceRosterRecipients(channelID, chRoomID, targets, 0) {
			_ = cl.send(protocol.MsgVoiceRoster, rosterEvt)
		}
	}
}

func (s *Server) onVoiceHostStatus(client *wsClient, env protocol.Envelope) {
	req, err := protocol.UnmarshalPayload[protocol.VoiceHostStatusReport](env)
	if err != nil {
		client.sendError("bad_payload", err.Error())
		return
	}

	client.mu.RLock()
	roomCode := client.roomCode
	roomPeerID := client.peerID
	virtIP := client.virtIP
	voiceChan := client.voiceChannelID
	voicePeerID := client.voicePeerID
	client.mu.RUnlock()

	channelID := strings.TrimSpace(req.ChannelID)
	if channelID == "" {
		channelID = voiceChan
		if channelID == "" {
			channelID = roomCode
		}
	}
	if channelID == "" || isLobbyChannelID(channelID) {
		client.sendError("invalid_input", "host status only applies to room voice channels")
		return
	}

	isVoiceMember := voiceChan == channelID && voicePeerID != 0
	reporterPeerID := voicePeerID

	relayAddr := s.advertisedRelayAddr()
	var (
		route           protocol.VoiceRouteUpdate
		routeChanged    bool
		targets         []*wsClient
		evictedOld      []evictedVoiceMember
		evictedOldVPSID uint64
		statusErr       error
	)

	s.voice.mu.Lock()
	exists, roomID, topoRev, hasPassword, roomTitle, maxPlayers, voiceHubPeerID, hostOnline, hostVirtIP := s.lobby.RoomVoiceHubState(channelID)
	isRoomHost := exists && roomCode == channelID && roomPeerID != 0 && roomPeerID == voiceHubPeerID
	if !exists {
		statusErr = ErrRoomNotFound
	} else if !isRoomHost && !isVoiceMember {
		statusErr = ErrForbidden
	} else if isRoomHost {
		if roomID != 0 {
			evictedOld, evictedOldVPSID = s.detachSupersededRoomVoiceLocked(channelID, roomID)
		}
		ch := s.ensureRoomVoiceChannelLocked(channelID, roomID, roomTitle, hasPassword, maxPlayers, hostOnline, hostVirtIP)
		prevRoute := ch.routeSnapshotLocked(relayAddr)
		ch.VoiceHubPeerID = voiceHubPeerID
		if topoRev > ch.TopologyRev {
			ch.TopologyRev = topoRev
		}
		if hostVirtIP != "" {
			ch.HostVoiceIP = hostVirtIP
		} else if virtIP != "" {
			ch.HostVoiceIP = virtIP
		}
		if req.Degraded {
			ch.HostReady = false
			ch.HostVoicePort = 0
			ch.HostOnline = true
			if !ch.ForceVPS {
				ch.ActiveHub = protocol.VoiceHubVPS
				ch.Reason = protocol.VoiceReasonHostDegraded
			}
			ch.recomputeRouteLocked()
		} else if req.Ready && (req.HostVoicePort > 0 || ch.HostVoicePort > 0) {
			hostRestarted := !ch.HostOnline || !ch.HostReady || (req.HostVoicePort > 0 && ch.HostVoicePort != 0 && req.HostVoicePort != ch.HostVoicePort)
			if req.HostVoicePort > 0 {
				ch.HostVoicePort = req.HostVoicePort
			}
			ch.HostOnline = true
			ch.HostReady = true
			// Only clear guest-reported DegradedPeers when the Host SFU actually recovered
			// from offline/not-ready or restarted on a new port; otherwise a routine Host Ready
			// heartbeat would override degraded Guests and cause a 10s Host<->VPS flapping loop.
			if hostRestarted {
				clear(ch.DegradedPeers)
			}
			ch.recomputeRouteLocked()
		} else {
			ch.HostReady = false
			ch.recomputeRouteLocked()
		}
		route = ch.routeSnapshotLocked(relayAddr)
		routeChanged = route != prevRoute
		targets = ch.memberClientsLocked(0)
	} else {
		if ch, ok := s.voice.channels[channelID]; ok && (roomID == 0 || ch.RoomID == 0 || ch.RoomID == roomID) {
			if _, inCh := ch.Members[reporterPeerID]; inCh {
				prevRoute := ch.routeSnapshotLocked(relayAddr)
				if req.Degraded {
					if ch.DegradedPeers == nil {
						ch.DegradedPeers = make(map[uint64]time.Time)
					}
					ch.DegradedPeers[reporterPeerID] = time.Now()
				} else {
					delete(ch.DegradedPeers, reporterPeerID)
				}
				ch.recomputeRouteLocked()
				route = ch.routeSnapshotLocked(relayAddr)
				routeChanged = route != prevRoute
				targets = ch.memberClientsLocked(0)
			}
		}
	}
	s.voice.mu.Unlock()

	if len(evictedOld) > 0 {
		s.finalizeEvictedVoiceMembers(channelID, evictedOldVPSID, evictedOld)
	}
	if statusErr != nil {
		client.sendError(errorCodeFor(statusErr), statusErr.Error())
		return
	}

	if routeChanged {
		for _, cl := range targets {
			_ = cl.send(protocol.MsgVoiceRouteUpdate, route)
		}
	}
}

type evictedVoiceMember struct {
	peerID uint64
	client *wsClient
}

// detachSupersededRoomVoiceLocked removes a surviving voice channel belonging to a closed
// previous room instance when a brand-new room reuses the same roomCode, preventing stale
// members or survival tokens from hijacking the new room's voice channel.
func (s *Server) detachSupersededRoomVoiceLocked(roomCode string, newRoomID uint64) ([]evictedVoiceMember, uint64) {
	ch, ok := s.voice.channels[roomCode]
	if !ok || ch.IsLobby || ch.RoomID == 0 || newRoomID == 0 || ch.RoomID == newRoomID {
		return nil, 0
	}
	vpsID := ch.VPSChannelID
	evicted := make([]evictedVoiceMember, 0, len(ch.Members))
	for pid, entry := range ch.Members {
		evicted = append(evicted, evictedVoiceMember{peerID: pid, client: entry.Client})
	}
	clear(ch.Members)
	clear(ch.SurvivalTokens)
	clear(ch.DegradedPeers)
	clear(ch.ServerMutedPeers)
	delete(s.voice.channels, roomCode)
	return evicted, vpsID
}

func (s *Server) finalizeEvictedVoiceMembers(channelID string, oldVPSChannelID uint64, evicted []evictedVoiceMember) {
	for _, ev := range evicted {
		var tok uint64
		if ev.client != nil {
			ev.client.mu.Lock()
			if ev.client.voiceChannelID == channelID && ev.client.voicePeerID == ev.peerID {
				tok = ev.client.voiceRelayToken
				ev.client.voiceChannelID = ""
			}
			ev.client.mu.Unlock()
			ev.client.sendError("channel_superseded", "room was recreated; previous voice channel closed")
		}
		if oldVPSChannelID != 0 {
			s.relay.UnregisterVoiceSessionToken(oldVPSChannelID, ev.peerID, tok)
		}
	}
}

// evictPeerFromRoomVoice forcibly removes a kicked member from that game room's voice channel,
// revokes their voice survival token, clears any server-mute state, and broadcasts updated
// voice roster/route to remaining members (without touching public lobby voice channels).
func (s *Server) evictPeerFromRoomVoice(roomCode string, roomID, targetPeerID uint64) {
	if roomCode == "" || targetPeerID == 0 || isLobbyChannelID(roomCode) {
		return
	}
	relayAddr := s.advertisedRelayAddr()
	var (
		vpsChannelID  uint64
		chRoomID      uint64
		evictedClient *wsClient
		removed       bool
		roster        []protocol.VoiceMember
		mutedPeerIDs  []uint64
		route         protocol.VoiceRouteUpdate
		routeChanged  bool
		remaining     []*wsClient
	)

	s.voice.mu.Lock()
	if ch, ok := s.voice.channels[roomCode]; ok && !ch.IsLobby && (roomID == 0 || ch.RoomID == 0 || ch.RoomID == roomID) {
		vpsChannelID = ch.VPSChannelID
		chRoomID = ch.RoomID
		delete(ch.SurvivalTokens, targetPeerID)
		delete(ch.ServerMutedPeers, targetPeerID)
		delete(ch.DegradedPeers, targetPeerID)
		if entry, found := ch.Members[targetPeerID]; found {
			prevRoute := ch.routeSnapshotLocked(relayAddr)
			wasCoordinator := ch.KeyCoordinator == targetPeerID
			wasHost := entry.Member.IsHost || (ch.VoiceHubPeerID != 0 && ch.VoiceHubPeerID == targetPeerID)
			evictedClient = entry.Client
			delete(ch.Members, targetPeerID)
			removed = true
			if wasHost {
				ch.HostOnline = false
				ch.HostReady = false
				ch.HostVoicePort = 0
				clear(ch.DegradedPeers)
			}
			if len(ch.Members) == 0 {
				ch.recomputeRouteLocked()
				roster = []protocol.VoiceMember{}
			} else {
				if wasCoordinator && ch.LastEpoch == 0 {
					ch.LastEpoch = 1
				}
				ch.recomputeRouteLocked()
				route = ch.routeSnapshotLocked(relayAddr)
				routeChanged = route != prevRoute
				roster = ch.rosterSnapshotLocked()
				remaining = ch.memberClientsLocked(0)
			}
			mutedPeerIDs = ch.serverMutedPeerIDsLocked()
		}
	}
	s.voice.mu.Unlock()

	if !removed {
		return
	}

	var voiceToken uint64
	if evictedClient != nil {
		evictedClient.mu.Lock()
		if evictedClient.voiceChannelID == roomCode && evictedClient.voicePeerID == targetPeerID {
			voiceToken = evictedClient.voiceRelayToken
			evictedClient.voiceChannelID = ""
		}
		evictedClient.mu.Unlock()
	}
	if vpsChannelID != 0 {
		s.relay.UnregisterVoiceSessionToken(vpsChannelID, targetPeerID, voiceToken)
	}

	rosterRecipients := s.roomVoiceRosterRecipients(roomCode, chRoomID, remaining, targetPeerID)
	if len(rosterRecipients) > 0 {
		rosterEvt := protocol.VoiceRosterEvent{
			ChannelID:          roomCode,
			Members:            roster,
			ServerMutedPeerIDs: mutedPeerIDs,
		}
		for _, cl := range rosterRecipients {
			_ = cl.send(protocol.MsgVoiceRoster, rosterEvt)
		}
	}
	if routeChanged && len(remaining) > 0 {
		for _, cl := range remaining {
			_ = cl.send(protocol.MsgVoiceRouteUpdate, route)
		}
	}
}

// clearRoomVoiceModerationForPeer removes stale per-peer moderation entries when a peer permanently leaves a room.
func (s *Server) clearRoomVoiceModerationForPeer(roomCode string, roomID, peerID uint64) {
	if roomCode == "" || peerID == 0 || isLobbyChannelID(roomCode) {
		return
	}
	s.voice.mu.Lock()
	if ch, ok := s.voice.channels[roomCode]; ok && !ch.IsLobby && (roomID == 0 || ch.RoomID == 0 || ch.RoomID == roomID) {
		delete(ch.ServerMutedPeers, peerID)
	}
	s.voice.mu.Unlock()
}

// syncRoomVoiceRosterToClient pushes the room's current voice roster and server-mute state
// to a specific client (such as a room owner who is not the Voice Hub and not currently in voice).
func (s *Server) syncRoomVoiceRosterToClient(roomCode string, roomID uint64, cl *wsClient) {
	if roomCode == "" || cl == nil || isLobbyChannelID(roomCode) {
		return
	}
	var (
		roster       []protocol.VoiceMember
		mutedPeerIDs []uint64
	)
	s.voice.mu.RLock()
	if ch, ok := s.voice.channels[roomCode]; ok && !ch.IsLobby && (roomID == 0 || ch.RoomID == 0 || ch.RoomID == roomID) {
		roster = ch.rosterSnapshotLocked()
		mutedPeerIDs = ch.serverMutedPeerIDsLocked()
	} else {
		roster = []protocol.VoiceMember{}
	}
	s.voice.mu.RUnlock()

	_ = cl.send(protocol.MsgVoiceRoster, protocol.VoiceRosterEvent{
		ChannelID:          roomCode,
		Members:            roster,
		ServerMutedPeerIDs: mutedPeerIDs,
	})
}

func (s *Server) roomVoiceRosterRecipients(channelID string, roomID uint64, members []*wsClient, excludePeerID uint64) []*wsClient {
	if isLobbyChannelID(channelID) {
		return members
	}
	exists, snapRoomID, _, _, _, voiceHubPeerID, _, _ := s.lobby.RoomVoiceHubSnapshot(channelID)
	if !exists {
		return members
	}
	if roomID != 0 && snapRoomID != 0 && snapRoomID != roomID {
		return members
	}

	out := members
	appendUnique := func(peerID uint64) {
		if peerID == 0 || (excludePeerID != 0 && peerID == excludePeerID) {
			return
		}
		cl := s.hub.memberInRoomID(channelID, roomID, peerID)
		if cl == nil {
			return
		}
		for _, existing := range out {
			if existing == cl {
				return
			}
		}
		if len(out) == len(members) {
			cp := make([]*wsClient, len(members), len(members)+2)
			copy(cp, members)
			out = cp
		}
		out = append(out, cl)
	}

	appendUnique(voiceHubPeerID)
	if ownerPeerID := s.lobby.RoomOwnerPeerID(channelID, roomID); ownerPeerID != voiceHubPeerID {
		appendUnique(ownerPeerID)
	}
	return out
}

func (s *Server) ensureRoomVoiceChannelLocked(roomCode string, roomID uint64, title string, hasPassword bool, maxPlayers int, hostOnline bool, hostVirtIP string) *VoiceChannelState {
	if ch, ok := s.voice.channels[roomCode]; ok && (roomID == 0 || ch.RoomID == 0 || ch.RoomID == roomID) {
		if ch.RoomID == 0 && roomID != 0 {
			ch.RoomID = roomID
		}
		ch.HasPassword = hasPassword
		return ch
	}
	if maxPlayers <= 0 {
		maxPlayers = DefaultMaxPlayers
	}
	if s.voice.maxMembers > 0 && maxPlayers > s.voice.maxMembers {
		maxPlayers = s.voice.maxMembers
	}
	if title == "" {
		title = roomCode
	}
	initialReason := protocol.VoiceReasonHostOffline
	if hostOnline {
		initialReason = protocol.VoiceReasonHostDegraded
	}
	s.voice.nextVPSChannelID++
	ch := &VoiceChannelState{
		ChannelID:        roomCode,
		Title:            title,
		IsLobby:          false,
		IsPermanent:      false,
		RoomCode:         roomCode,
		RoomID:           roomID,
		HasPassword:      hasPassword,
		MaxMembers:       maxPlayers,
		CreatedAt:        time.Now(),
		VPSChannelID:     s.voice.nextVPSChannelID,
		Members:          make(map[uint64]*voiceMemberEntry),
		HostVoiceIP:      hostVirtIP,
		HostOnline:       hostOnline,
		ActiveHub:        protocol.VoiceHubVPS,
		Reason:           initialReason,
		SurvivalTokens:   make(map[uint64]voiceSurvivalToken),
		DegradedPeers:    make(map[uint64]time.Time),
		ServerMutedPeers: make(map[uint64]bool),
	}
	s.voice.channels[roomCode] = ch
	return ch
}

// onRoomHostOffline immediately fails over a room's voice channel to VPS SFU when the
// game room's active voice hub disconnects (during grace window or permanently) while keeping all
// remaining voice members connected. When offlinePeerID != 0, it verifies under s.voice.mu
// that offlinePeerID is still the active (offline) voice hub so a demoted hub disconnecting
// never disrupts a newly elected online hub.
func (s *Server) onRoomHostOffline(roomCode string, roomID, offlinePeerID uint64) {
	if roomCode == "" {
		return
	}
	relayAddr := s.advertisedRelayAddr()
	var (
		route         protocol.VoiceRouteUpdate
		routeChanged  bool
		roster        []protocol.VoiceMember
		mutedPeerIDs  []uint64
		rosterChanged bool
		targets       []*wsClient
	)

	s.voice.mu.Lock()
	ch, ok := s.voice.channels[roomCode]
	if ok && !ch.IsLobby && (roomID == 0 || ch.RoomID == 0 || ch.RoomID == roomID) {
		allowOffline := true
		if offlinePeerID != 0 {
			exists, curRoomID, _, _, _, _, curHubPeerID, curHubOnline, _ := s.lobby.RoomVoiceHubState(roomCode)
			if exists && (roomID == 0 || curRoomID == roomID) && (curHubPeerID != offlinePeerID || curHubOnline) {
				allowOffline = false
			}
		}
		if allowOffline {
			prevRoute := ch.routeSnapshotLocked(relayAddr)
			ch.HostOnline = false
			ch.HostReady = false
			ch.HostVoicePort = 0
			clear(ch.DegradedPeers)
			for _, e := range ch.Members {
				if e.Member.IsHost {
					e.Member.IsHost = false
					rosterChanged = true
				}
			}
			ch.recomputeRouteLocked()
			route = ch.routeSnapshotLocked(relayAddr)
			routeChanged = route != prevRoute
			if rosterChanged {
				roster = ch.rosterSnapshotLocked()
				mutedPeerIDs = ch.serverMutedPeerIDsLocked()
			}
			targets = ch.memberClientsLocked(0)
		}
	}
	s.voice.mu.Unlock()

	if len(targets) == 0 {
		return
	}
	for _, cl := range targets {
		if rosterChanged {
			_ = cl.send(protocol.MsgVoiceRoster, protocol.VoiceRosterEvent{
				ChannelID:          roomCode,
				Members:            roster,
				ServerMutedPeerIDs: mutedPeerIDs,
			})
		}
		if routeChanged {
			_ = cl.send(protocol.MsgVoiceRouteUpdate, route)
		}
	}
}

// onRoomHostOnline marks the host back online on an existing room voice channel when
// the voice hub resumes within the reconnect grace window, or detaches any stale surviving
// voice channel when a brand-new room instance reuses the same room code.
// Actual switching back to VoiceHubHost waits for the host's MsgVoiceHostStatus(Ready=true).
func (s *Server) onRoomHostOnline(roomCode string, roomID, hostPeerID uint64, hostVirtIP string, hostClient *wsClient) {
	if roomCode == "" {
		return
	}
	relayAddr := s.advertisedRelayAddr()
	var (
		route           protocol.VoiceRouteUpdate
		routeChanged    bool
		roster          []protocol.VoiceMember
		mutedPeerIDs    []uint64
		rosterChanged   bool
		targets         []*wsClient
		evictedOld      []evictedVoiceMember
		evictedOldVPSID uint64
		stillVoiceHub   bool
		hasChannel      bool
	)

	s.voice.mu.Lock()
	if roomID != 0 {
		evictedOld, evictedOldVPSID = s.detachSupersededRoomVoiceLocked(roomCode, roomID)
	}
	exists, curRoomID, curTopoRev, _, _, _, curHubPeerID, curHubOnline, curHubIP := s.lobby.RoomVoiceHubState(roomCode)
	stillVoiceHub = exists && (roomID == 0 || curRoomID == roomID) && curHubPeerID == hostPeerID && curHubOnline
	ch, ok := s.voice.channels[roomCode]
	if ok && !ch.IsLobby && stillVoiceHub {
		hasChannel = true
		prevRoute := ch.routeSnapshotLocked(relayAddr)
		if !ch.SurviveUntil.IsZero() && len(ch.Members) == 0 {
			ch.SurviveUntil = time.Time{}
			ch.SurvivalTokens = nil
			ch.DegradedPeers = nil
			ch.ServerMutedPeers = nil
			ch.HostReady = false
			ch.HostVoicePort = 0
			ch.ForceVPS = false
		}
		if ch.RoomID == 0 && roomID != 0 {
			ch.RoomID = roomID
		}
		targetIP := curHubIP
		if targetIP == "" {
			targetIP = hostVirtIP
		}
		_, rosterChanged = ch.syncVoiceHubLocked(curTopoRev, curHubPeerID, targetIP, true)
		ch.recomputeRouteLocked()
		route = ch.routeSnapshotLocked(relayAddr)
		routeChanged = route != prevRoute
		roster = ch.rosterSnapshotLocked()
		mutedPeerIDs = ch.serverMutedPeerIDsLocked()
		targets = ch.memberClientsLocked(0)
	}
	s.voice.mu.Unlock()

	if len(evictedOld) > 0 {
		s.finalizeEvictedVoiceMembers(roomCode, evictedOldVPSID, evictedOld)
	}
	if !stillVoiceHub {
		return
	}

	if rosterChanged {
		rosterEvt := protocol.VoiceRosterEvent{
			ChannelID:          roomCode,
			Members:            roster,
			ServerMutedPeerIDs: mutedPeerIDs,
		}
		for _, cl := range s.roomVoiceRosterRecipients(roomCode, roomID, targets, 0) {
			_ = cl.send(protocol.MsgVoiceRoster, rosterEvt)
		}
	} else if hostClient != nil && hasChannel {
		// Always sync the current voice roster (even if empty) to a resuming/reconnecting Host
		// so its HostSFU allowlist and owner moderation UI drop any stale state from before disconnect.
		_ = hostClient.send(protocol.MsgVoiceRoster, protocol.VoiceRosterEvent{
			ChannelID:          roomCode,
			Members:            roster,
			ServerMutedPeerIDs: mutedPeerIDs,
		})
	}
	if routeChanged {
		for _, cl := range targets {
			_ = cl.send(protocol.MsgVoiceRouteUpdate, route)
		}
	}
}

// syncVoiceHubLocked updates VoiceHubPeerID / HostVoiceIP / HostOnline / TopologyRev atomically
// and resets stale HostSFU readiness (HostReady, HostVoicePort, DegradedPeers, IsHost) whenever
// the Voice Hub changes or goes offline, preventing raced voice joins/policy updates from pinning
// the previous Hub's HostVoicePort onto a new Hub IP.
func (ch *VoiceChannelState) syncVoiceHubLocked(topoRev, hubPeerID uint64, hubIP string, hubOnline bool) (hubChanged, rosterChanged bool) {
	if topoRev > 0 && topoRev < ch.TopologyRev {
		return false, false
	}
	if topoRev > ch.TopologyRev {
		ch.TopologyRev = topoRev
	}
	if hubIP == "" && hubPeerID == ch.VoiceHubPeerID {
		hubIP = ch.HostVoiceIP
	}
	hubChanged = ch.VoiceHubPeerID != hubPeerID || (hubIP != "" && ch.HostVoiceIP != hubIP)
	ch.VoiceHubPeerID = hubPeerID
	if hubIP != "" || hubPeerID == 0 {
		ch.HostVoiceIP = hubIP
	}
	ch.HostOnline = hubOnline
	if hubChanged || !hubOnline {
		ch.HostReady = false
		ch.HostVoicePort = 0
		clear(ch.DegradedPeers)
	}
	for _, e := range ch.Members {
		wantHost := hubPeerID != 0 && e.Member.PeerID == hubPeerID
		if e.Member.IsHost != wantHost {
			e.Member.IsHost = wantHost
			rosterChanged = true
		}
	}
	return hubChanged, rosterChanged
}

// onRoomVoiceHubChanged migrates a room's voice HostSFU target whenever the room's
// Star Hub changes, topology switches between Star and Mesh, or ownership transfers
// in Mesh mode. Called BEFORE broadcasting MsgRoomTopologyUpdate and guarded by
// monotonic TopologyRev so it can never clobber a newer HostReady report.
func (s *Server) onRoomVoiceHubChanged(roomCode string, roomID, topoRev, newHubPeerID uint64, newHubIP string, newHubOnline bool, newHubClient *wsClient) {
	if roomCode == "" {
		return
	}
	relayAddr := s.advertisedRelayAddr()
	var (
		route         protocol.VoiceRouteUpdate
		routeChanged  bool
		roster        []protocol.VoiceMember
		mutedPeerIDs  []uint64
		rosterChanged bool
		targets       []*wsClient
		hasChannel    bool
	)

	s.voice.mu.Lock()
	ch, ok := s.voice.channels[roomCode]
	if ok && !ch.IsLobby && (roomID == 0 || ch.RoomID == 0 || ch.RoomID == roomID) {
		if topoRev == 0 || topoRev >= ch.TopologyRev {
			hasChannel = true
			prevRoute := ch.routeSnapshotLocked(relayAddr)
			_, rosterChanged = ch.syncVoiceHubLocked(topoRev, newHubPeerID, newHubIP, newHubOnline)
			ch.recomputeRouteLocked()
			route = ch.routeSnapshotLocked(relayAddr)
			routeChanged = route != prevRoute
			roster = ch.rosterSnapshotLocked()
			mutedPeerIDs = ch.serverMutedPeerIDsLocked()
			targets = ch.memberClientsLocked(0)
		}
	}
	s.voice.mu.Unlock()

	if !hasChannel {
		return
	}

	if rosterChanged {
		rosterEvt := protocol.VoiceRosterEvent{
			ChannelID:          roomCode,
			Members:            roster,
			ServerMutedPeerIDs: mutedPeerIDs,
		}
		recipients := s.roomVoiceRosterRecipients(roomCode, roomID, targets, 0)
		hasNewHub := false
		for _, cl := range recipients {
			if cl == newHubClient {
				hasNewHub = true
			}
			_ = cl.send(protocol.MsgVoiceRoster, rosterEvt)
		}
		if newHubClient != nil && !hasNewHub {
			_ = newHubClient.send(protocol.MsgVoiceRoster, rosterEvt)
		}
	} else if newHubClient != nil {
		// Ensure a newly promoted voice hub that is not currently in voice receives
		// the current voice roster (even if empty) so its HostSFU allowlist is synced immediately.
		_ = newHubClient.send(protocol.MsgVoiceRoster, protocol.VoiceRosterEvent{
			ChannelID:          roomCode,
			Members:            roster,
			ServerMutedPeerIDs: mutedPeerIDs,
		})
	}
	if routeChanged && len(targets) > 0 {
		for _, cl := range targets {
			_ = cl.send(protocol.MsgVoiceRouteUpdate, route)
		}
	}
}

// onRoomClosedVoice handles permanent game-room teardown: if voice members remain in
// the room's voice channel, the channel stays alive on VPS SFU (with a survival grace
// window so guests reconnecting over standalone WS never hit ErrRoomNotFound);
// otherwise any empty room voice channel state is garbage-collected once expired.
func (s *Server) onRoomClosedVoice(roomCode string, roomID uint64) {
	if roomCode == "" {
		return
	}
	s.onRoomHostOffline(roomCode, roomID, 0)

	grace := s.voiceSurvivalGrace
	if grace <= 0 {
		grace = defaultVoiceSurvivalGrace
	}

	var (
		scheduleCleanup bool
		cleanupCh       *VoiceChannelState
		deadline        time.Time
		vpsChannelID    uint64
		unmutedAny      bool
		roster          []protocol.VoiceMember
		targets         []*wsClient
	)

	s.voice.mu.Lock()
	if ch, ok := s.voice.channels[roomCode]; ok && !ch.IsLobby && !ch.IsPermanent && (roomID == 0 || ch.RoomID == 0 || ch.RoomID == roomID) {
		if len(ch.Members) == 0 {
			if ch.SurviveUntil.IsZero() || time.Now().After(ch.SurviveUntil) {
				delete(s.voice.channels, roomCode)
			}
		} else {
			// The game room (and its owner) is permanently gone; lift any owner-imposed
			// server-mutes so surviving voice participants are never permanently stuck muted.
			vpsChannelID = ch.VPSChannelID
			if len(ch.ServerMutedPeers) > 0 {
				clear(ch.ServerMutedPeers)
				unmutedAny = true
			}
			for _, e := range ch.Members {
				if e.Member.ServerMuted {
					e.Member.ServerMuted = false
					unmutedAny = true
				}
			}
			if unmutedAny {
				roster = ch.rosterSnapshotLocked()
				targets = ch.memberClientsLocked(0)
			}
			deadline = time.Now().Add(grace)
			ch.SurviveUntil = deadline
			cleanupCh = ch
			scheduleCleanup = true
		}
	}
	s.voice.mu.Unlock()

	if vpsChannelID != 0 {
		s.relay.ClearVoiceChannelMutes(vpsChannelID)
	}
	if unmutedAny && len(targets) > 0 {
		rosterEvt := protocol.VoiceRosterEvent{
			ChannelID: roomCode,
			Members:   roster,
		}
		for _, cl := range targets {
			_ = cl.send(protocol.MsgVoiceRoster, rosterEvt)
		}
	}

	if scheduleCleanup {
		s.scheduleGraceTimer(grace, func() {
			s.cleanupExpiredVoiceChannel(roomCode, cleanupCh, deadline)
		})
	}
}

func (s *Server) cleanupExpiredVoiceChannel(roomCode string, expected *VoiceChannelState, deadline time.Time) {
	roomStillExists, roomID, _, _, _, _, _ := s.lobby.RoomSnapshot(roomCode)

	s.voice.mu.Lock()
	if cur, ok := s.voice.channels[roomCode]; ok && cur == expected && !cur.IsLobby && !cur.IsPermanent && (!roomStillExists || (roomID != 0 && cur.RoomID != 0 && cur.RoomID != roomID)) && len(cur.Members) == 0 {
		if cur.SurviveUntil.Equal(deadline) || !time.Now().Before(cur.SurviveUntil) {
			delete(s.voice.channels, roomCode)
		}
	}
	s.voice.mu.Unlock()
}
