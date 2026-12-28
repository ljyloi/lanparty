package protocol

import (
	"encoding/json"
	"fmt"
)

// VirtualSubnetCIDR is the subnet used by the room's virtual IP allocator.
const VirtualSubnetCIDR = "10.10.0.0/24"

// Role defines a participant's role in a star-topology room.
type Role string

const (
	RoleHost  Role = "host"
	RoleGuest Role = "guest"
)

// TopologyMode defines the active WireGuard routing topology inside a room.
type TopologyMode string

const (
	TopologyStar TopologyMode = "star" // Hub-and-spoke centered on HubPeerID (default)
	TopologyMesh TopologyMode = "mesh" // Full-mesh direct peering between all room members
)

// MessageType identifies WebSocket signaling envelope types.
type MessageType string

const (
	MsgJoinRoom             MessageType = "join_room"
	MsgLeaveRoom            MessageType = "leave_room"
	MsgRoomJoined           MessageType = "room_joined"
	MsgPeerSync             MessageType = "peer_sync"
	MsgPeerLeft             MessageType = "peer_left"
	MsgRoomRoster           MessageType = "room_roster"
	MsgRoomSetTopology      MessageType = "room_set_topology"
	MsgRoomTransferOwner    MessageType = "room_transfer_owner"
	MsgRoomTopologyUpdate   MessageType = "room_topology_update"
	MsgRoomKickPeer         MessageType = "room_kick_peer"
	MsgRoomKicked           MessageType = "room_kicked"
	MsgRoomSetLock          MessageType = "room_set_lock"
	MsgRoomModerationUpdate MessageType = "room_moderation_update"
	MsgPunchStart           MessageType = "punch_start"
	MsgEndpointsUpdate      MessageType = "endpoints_update"
	MsgListRooms            MessageType = "list_rooms"
	MsgRoomList             MessageType = "room_list"
	MsgError                MessageType = "error"
	MsgPing                 MessageType = "ping"
	MsgPong                 MessageType = "pong"

	// On-demand Guest<->Guest P2P shortcut signaling.
	MsgShortcutRequest  MessageType = "shortcut_request"
	MsgShortcutSync     MessageType = "shortcut_sync"
	MsgShortcutTeardown MessageType = "shortcut_teardown"

	// Direct 1-to-1 file/directory transfer signaling.
	MsgTransferOffer  MessageType = "transfer_offer"
	MsgTransferAccept MessageType = "transfer_accept"
	MsgTransferReject MessageType = "transfer_reject"
	MsgTransferReady  MessageType = "transfer_ready"
	MsgTransferCancel MessageType = "transfer_cancel"
	MsgTransferDone   MessageType = "transfer_done"

	// Room shared shelf signaling.
	MsgShelfPublish     MessageType = "shelf_publish"
	MsgShelfUnpublish   MessageType = "shelf_unpublish"
	MsgShelfSync        MessageType = "shelf_sync"
	MsgShelfSetPolicy   MessageType = "shelf_set_policy"
	MsgShelfPullRequest MessageType = "shelf_pull_request"
	MsgShelfPullGrant   MessageType = "shelf_pull_grant"
	MsgShelfPullDeny    MessageType = "shelf_pull_deny"

	// Voice channel (lobby + in-room) and dual-mode SFU failover signaling.
	MsgListVoiceChannels  MessageType = "list_voice_channels"
	MsgVoiceChannelList   MessageType = "voice_channel_list"
	MsgVoiceJoin          MessageType = "voice_join"
	MsgVoiceJoined        MessageType = "voice_joined"
	MsgVoiceLeave         MessageType = "voice_leave"
	MsgVoiceStateUpdate   MessageType = "voice_state_update"
	MsgVoiceRoster        MessageType = "voice_roster"
	MsgVoiceRouteUpdate   MessageType = "voice_route_update"
	MsgVoiceKeyDistribute MessageType = "voice_key_distribute"
	MsgVoiceSetPolicy     MessageType = "voice_set_policy"
	MsgVoiceMuteMember    MessageType = "voice_mute_member"
	MsgVoiceHostStatus    MessageType = "voice_host_status"

	// In-room game live streaming signaling (single broadcaster + 2-level P2P relay tree).
	MsgStreamStart        MessageType = "stream_start"
	MsgStreamStop         MessageType = "stream_stop"
	MsgStreamSubscribe    MessageType = "stream_subscribe"
	MsgStreamUnsubscribe  MessageType = "stream_unsubscribe"
	MsgStreamSync         MessageType = "stream_sync"
	MsgStreamTopology     MessageType = "stream_topology"
	MsgStreamParentReport MessageType = "stream_parent_report"
)

// Envelope is the top-level JSON frame exchanged over the signaling WebSocket.
type Envelope struct {
	Type    MessageType     `json:"type"`
	Payload json.RawMessage `json:"payload,omitempty"`
}

// MarshalEnvelope encodes a typed payload into a JSON signaling Envelope.
func MarshalEnvelope(msgType MessageType, payload any) ([]byte, error) {
	var raw json.RawMessage
	if payload != nil {
		b, err := json.Marshal(payload)
		if err != nil {
			return nil, fmt.Errorf("marshal payload for %s: %w", msgType, err)
		}
		raw = b
	}
	return json.Marshal(Envelope{
		Type:    msgType,
		Payload: raw,
	})
}

// UnmarshalPayload decodes an Envelope's payload into the target Go type.
func UnmarshalPayload[T any](env Envelope) (T, error) {
	var out T
	if len(env.Payload) == 0 {
		return out, nil
	}
	if err := json.Unmarshal(env.Payload, &out); err != nil {
		return out, fmt.Errorf("unmarshal payload for %s: %w", env.Type, err)
	}
	return out, nil
}

// NATType classifies IPv4 NAT port-mapping behavior discovered via dual-port Echo probing.
type NATType string

const (
	NATUnknown       NATType = ""
	NATPublic        NATType = "public"         // Direct public IPv4 with no NAT translation
	NATCone          NATType = "cone"           // Endpoint-Independent Mapping (easy to punch)
	NATSymmetricSeq  NATType = "symmetric_seq"  // Address/Port-Dependent with predictable sequential stride
	NATSymmetricRand NATType = "symmetric_rand" // Address/Port-Dependent with random/unpredictable ports
)

// PunchStrategy instructs both peers how to coordinate IPv4 hole punching.
type PunchStrategy string

const (
	PunchStandard        PunchStrategy = ""                 // Standard simultaneous punch (LAN / IPv6 / Cone)
	PunchPortPredict     PunchStrategy = "port_predict"     // Cone <-> SymmetricSeq: scan predicted port window
	PunchBirthdayOpener  PunchStrategy = "birthday_opener"  // SymmetricRand side: open M ephemeral sockets toward Cone
	PunchBirthdayScanner PunchStrategy = "birthday_scanner" // Cone side: spray N random ports toward SymmetricRand
	PunchAntiDiagUp      PunchStrategy = "anti_diag_up"     // SymmetricSeq <-> SymmetricSeq: upward scan (Wei et al. 2008)
	PunchAntiDiagDown    PunchStrategy = "anti_diag_down"   // SymmetricSeq <-> SymmetricSeq: downward scan (Wei et al. 2008)
)

// Endpoints holds candidate UDP endpoints and detected IPv4 NAT characteristics reported by an agent.
type Endpoints struct {
	V6         string  `json:"v6,omitempty"`
	V4         string  `json:"v4,omitempty"`
	LAN        string  `json:"lan,omitempty"`
	NATType    NATType `json:"nat_type,omitempty"`
	PortStride int     `json:"port_stride,omitempty"`
}

// CandidateList returns all non-empty candidate addresses ordered by priority.
func (e Endpoints) CandidateList() []string {
	var out []string
	if e.LAN != "" {
		out = append(out, e.LAN)
	}
	if e.V6 != "" {
		out = append(out, e.V6)
	}
	if e.V4 != "" {
		out = append(out, e.V4)
	}
	return out
}

// JoinRoomRequest is sent by a host creating a room or a guest joining one.
// Setting ResumeToken reclaims an existing session during the server's reconnect grace window.
type JoinRoomRequest struct {
	RoomCode                string       `json:"room_code"`
	GroupSecret             string       `json:"group_secret,omitempty"`
	RoomPass                string       `json:"room_password,omitempty"`
	Role                    Role         `json:"role"`
	PlayerName              string       `json:"player_name,omitempty"`
	Game                    string       `json:"game,omitempty"`
	Title                   string       `json:"title,omitempty"`
	GamePort                uint16       `json:"game_port,omitempty"`
	Topology                TopologyMode `json:"topology,omitempty"`                  // Optional initial topology when creating a room ("star" | "mesh")
	SupportsDynamicTopology bool         `json:"supports_dynamic_topology,omitempty"` // True for Stage 2+ clients able to hot-switch topology & survive owner exit
	WGPubKey                string       `json:"wg_pubkey"`
	Endpoints               Endpoints    `json:"endpoints"`
	ResumeToken             string       `json:"resume_token,omitempty"`
}

// RoomMember describes a participant in the room for live roster display,
// including their detected IPv6/IPv4 reachability, IPv4 NAT classification,
// and decoupled Room Owner / Star Hub indicators.
type RoomMember struct {
	PeerID     uint64  `json:"peer_id"`
	PlayerName string  `json:"player_name,omitempty"`
	Role       Role    `json:"role"`
	IsOwner    bool    `json:"is_owner,omitempty"`
	IsHub      bool    `json:"is_hub,omitempty"`
	VirtualIP  string  `json:"virtual_ip"`
	Online     bool    `json:"online"`
	HasIPv6    bool    `json:"has_ipv6,omitempty"`
	HasIPv4    bool    `json:"has_ipv4,omitempty"`
	NATType    NATType `json:"nat_type,omitempty"`
	PortStride int     `json:"port_stride,omitempty"`
}

// RoomJoinedResponse confirms room entry and delivers virtual IP, relay credentials, topology, and roster.
type RoomJoinedResponse struct {
	RoomCode    string       `json:"room_code"`
	PeerID      uint64       `json:"peer_id"`
	Role        Role         `json:"role"`
	AssignedIP  string       `json:"assigned_ip"`
	SubnetCIDR  string       `json:"subnet_cidr"`
	MTU         int          `json:"mtu"`
	RelayAddr   string       `json:"relay_addr"`
	Echo2Addr   string       `json:"echo2_addr,omitempty"`
	RelayToken  uint64       `json:"relay_token"`
	ResumeToken string       `json:"resume_token,omitempty"`
	Topology    TopologyMode `json:"topology,omitempty"`
	TopologyRev uint64       `json:"topology_rev,omitempty"`
	OwnerPeerID uint64       `json:"owner_peer_id,omitempty"`
	HubPeerID   uint64       `json:"hub_peer_id,omitempty"`
	HubIP       string       `json:"hub_ip,omitempty"`
	Locked      bool         `json:"locked,omitempty"`
	Peers       []PeerInfo   `json:"peers,omitempty"`
	Members     []RoomMember `json:"members,omitempty"`
}

// PeerInfo describes a remote WireGuard peer in the room.
type PeerInfo struct {
	PeerID     uint64   `json:"peer_id"`
	PlayerName string   `json:"player_name,omitempty"`
	Role       Role     `json:"role"`
	VirtualIP  string   `json:"virtual_ip"`
	WGPubKey   string   `json:"wg_pubkey"`
	AllowedIPs []string `json:"allowed_ips,omitempty"`
	Candidates []string `json:"candidates,omitempty"`
	Relay      string   `json:"relay,omitempty"`
}

// PeerSyncEvent notifies an agent about a newly joined or updated peer.
type PeerSyncEvent struct {
	RoomCode   string   `json:"room_code"`
	AssignedIP string   `json:"assigned_ip"`
	Peer       PeerInfo `json:"peer"`
}

// PeerLeftEvent notifies an agent that a peer disconnected (or the room closed when empty).
type PeerLeftEvent struct {
	RoomCode   string `json:"room_code"`
	PeerID     uint64 `json:"peer_id"`
	VirtualIP  string `json:"virtual_ip"`
	WGPubKey   string `json:"wg_pubkey"`
	RoomClosed bool   `json:"room_closed,omitempty"`
}

// RoomRosterEvent pushes the full participant list to room members whenever membership or online state changes.
type RoomRosterEvent struct {
	RoomCode string       `json:"room_code"`
	Members  []RoomMember `json:"members"`
}

// RoomSetTopologyRequest is sent by the current room owner to switch between star and mesh
// topologies or reassign the star-topology forwarding hub to any online member.
type RoomSetTopologyRequest struct {
	Mode      TopologyMode `json:"mode"`                  // "star" | "mesh"
	HubPeerID uint64       `json:"hub_peer_id,omitempty"` // Only for star mode; 0 keeps current hub or auto-selects best
}

// RoomTransferOwnerRequest is sent by the current room owner to transfer room management
// privileges to another member without changing virtual IPs or disconnecting anyone.
type RoomTransferOwnerRequest struct {
	TargetPeerID uint64 `json:"target_peer_id"`
}

// RoomTopologyUpdateEvent broadcasts an authoritative room topology / ownership change.
// Each recipient receives a tailored Peers slice with exact AllowedIPs for zero-restart reconciliation.
type RoomTopologyUpdateEvent struct {
	RoomCode    string       `json:"room_code"`
	TopologyRev uint64       `json:"topology_rev"`
	Mode        TopologyMode `json:"mode"`
	OwnerPeerID uint64       `json:"owner_peer_id"`
	HubPeerID   uint64       `json:"hub_peer_id,omitempty"`
	HubIP       string       `json:"hub_ip,omitempty"`
	Reason      string       `json:"reason,omitempty"` // "topology_changed" | "owner_changed" | "owner_left" | "hub_left"
	Peers       []PeerInfo   `json:"peers"`
}

// RoomKickPeerRequest is sent by the current room owner to immediately remove another member
// from the room (including their room voice session, shelf shares, and active stream).
type RoomKickPeerRequest struct {
	TargetPeerID uint64 `json:"target_peer_id"`
	Reason       string `json:"reason,omitempty"`
}

// RoomKickedEvent notifies a client that they were removed from the room by the room owner.
type RoomKickedEvent struct {
	RoomCode string `json:"room_code"`
	ByPeerID uint64 `json:"by_peer_id,omitempty"`
	ByName   string `json:"by_name,omitempty"`
	Reason   string `json:"reason,omitempty"`
}

// RoomSetLockRequest is sent by the current room owner to lock or unlock new guest joins.
// Existing disconnected members reclaiming via a valid ResumeToken can still reconnect.
type RoomSetLockRequest struct {
	Locked bool `json:"locked"`
}

// RoomModerationUpdate broadcasts authoritative room moderation state (such as room lock) to members.
type RoomModerationUpdate struct {
	RoomCode string `json:"room_code"`
	Locked   bool   `json:"locked"`
	ByPeerID uint64 `json:"by_peer_id,omitempty"`
	ByName   string `json:"by_name,omitempty"`
	Reason   string `json:"reason,omitempty"` // "" | "reconnected"
}

// PunchStartEvent coordinates simultaneous UDP hole punching between two peers,
// including negotiated symmetric-NAT traversal strategies when applicable.
type PunchStartEvent struct {
	RoomCode       string        `json:"room_code"`
	TargetID       uint64        `json:"target_id"`
	Candidates     []string      `json:"candidates"`
	StartAtMs      int64         `json:"start_at_ms"`
	Strategy       PunchStrategy `json:"strategy,omitempty"`
	PeerNATType    NATType       `json:"peer_nat_type,omitempty"`
	PeerPortStride int           `json:"peer_port_stride,omitempty"`
	LocalStride    int           `json:"local_stride,omitempty"`
}

// EndpointsUpdateRequest refreshes a peer's LAN/IPv6/IPv4 candidates mid-session
// (e.g. after NAT port rebinding or network switch) to re-trigger direct hole punching.
type EndpointsUpdateRequest struct {
	Endpoints Endpoints `json:"endpoints"`
}

// ListRoomsRequest asks the server for the lobby room list. The group secret
// is required when the server is configured with one.
type ListRoomsRequest struct {
	GroupSecret string `json:"group_secret,omitempty"`
}

// GroupSecretHeader carries the group secret on HTTP API requests such as GET /api/rooms.
const GroupSecretHeader = "X-LANParty-Secret"

// RoomSummary represents a public room entry shown in the lobby.
type RoomSummary struct {
	RoomCode    string       `json:"room_code"`
	Game        string       `json:"game"`
	Title       string       `json:"title"`
	HostName    string       `json:"host_name"`
	HubName     string       `json:"hub_name,omitempty"`
	Topology    TopologyMode `json:"topology,omitempty"`
	GamePort    uint16       `json:"game_port"`
	PlayerCount int          `json:"player_count"`
	MaxPlayers  int          `json:"max_players"`
	HasPassword bool         `json:"has_password"`
	Locked      bool         `json:"locked,omitempty"`
}

// ErrorPayload carries structured signaling errors.
type ErrorPayload struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// --- On-demand Guest<->Guest Shortcut Signaling ---

// ShortcutRequest asks the server to coordinate an on-demand direct P2P shortcut
// between the caller and TargetPeerID inside the same room.
type ShortcutRequest struct {
	TargetPeerID uint64 `json:"target_peer_id"`
	Reason       string `json:"reason,omitempty"`
}

// ShortcutSyncEvent delivers a peer's WireGuard identity and endpoints for an on-demand /32 shortcut.
type ShortcutSyncEvent struct {
	RoomCode string   `json:"room_code"`
	Peer     PeerInfo `json:"peer"`
}

// ShortcutTeardown notifies the peer that an on-demand shortcut is being released.
type ShortcutTeardown struct {
	TargetPeerID uint64 `json:"target_peer_id"`
	FromPeerID   uint64 `json:"from_peer_id,omitempty"`
}

// --- Direct 1-to-1 File / Directory Transfer Signaling ---

// TransferOffer initiates a direct 1-to-1 file or directory transfer offer to TargetPeerID.
type TransferOffer struct {
	TransferID string `json:"transfer_id"`
	FromPeerID uint64 `json:"from_peer_id,omitempty"`
	FromName   string `json:"from_name,omitempty"`
	TargetID   uint64 `json:"target_peer_id"`
	Name       string `json:"name"`
	Kind       string `json:"kind"` // "file" | "directory"
	TotalBytes int64  `json:"total_bytes"`
	FileCount  int    `json:"file_count"`
	RootHash   string `json:"root_hash,omitempty"`
}

// TransferAccept accepts a pending TransferOffer.
type TransferAccept struct {
	TransferID string `json:"transfer_id"`
	FromPeerID uint64 `json:"from_peer_id,omitempty"`
	TargetID   uint64 `json:"target_peer_id"`
}

// TransferReject rejects a pending TransferOffer.
type TransferReject struct {
	TransferID string `json:"transfer_id"`
	FromPeerID uint64 `json:"from_peer_id,omitempty"`
	TargetID   uint64 `json:"target_peer_id"`
	Reason     string `json:"reason,omitempty"`
}

// TransferReady provides the virtual-IP endpoint and one-time token for pulling an accepted transfer.
type TransferReady struct {
	TransferID    string `json:"transfer_id"`
	FromPeerID    uint64 `json:"from_peer_id,omitempty"`
	TargetID      uint64 `json:"target_peer_id"`
	VirtualIP     string `json:"virtual_ip"`
	Port          uint16 `json:"port"`
	TransferToken string `json:"transfer_token"`
}

// TransferCancel aborts an in-flight transfer on either side.
type TransferCancel struct {
	TransferID string `json:"transfer_id"`
	FromPeerID uint64 `json:"from_peer_id,omitempty"`
	TargetID   uint64 `json:"target_peer_id"`
	Reason     string `json:"reason,omitempty"`
}

// TransferDone notifies the sender that the receiver has completed (or failed) a transfer,
// allowing the sender to mark its transfer row completed and immediately revoke the grant token.
type TransferDone struct {
	TransferID       string `json:"transfer_id"`
	FromPeerID       uint64 `json:"from_peer_id,omitempty"`
	TargetID         uint64 `json:"target_peer_id"`
	TransferredBytes int64  `json:"transferred_bytes"`
	SkippedBytes     int64  `json:"skipped_bytes,omitempty"`
	OK               bool   `json:"ok"`
	Error            string `json:"error,omitempty"`
}

// --- Room Shared Shelf Signaling ---

// ShelfItem describes a file or game folder published on a room's shared shelf.
// No file bytes are uploaded to the server; peers pull directly from OwnerIP.
type ShelfItem struct {
	ShareID     string `json:"share_id"`
	OwnerPeerID uint64 `json:"owner_peer_id"`
	OwnerName   string `json:"owner_name"`
	OwnerIP     string `json:"owner_virtual_ip"`
	Name        string `json:"name"`
	Kind        string `json:"kind"`               // "file" | "directory"
	Category    string `json:"category,omitempty"` // "game" | "modpack" | "save" | "other"
	Note        string `json:"note,omitempty"`
	TotalBytes  int64  `json:"total_bytes"`
	FileCount   int    `json:"file_count"`
	RootHash    string `json:"root_hash"`
	RequireAck  bool   `json:"require_ack,omitempty"`
	OwnerOnline bool   `json:"owner_online"`
	PublishedAt int64  `json:"published_at_ms"`
}

// ShelfPublishRequest publishes or updates a ShelfItem owned by the caller.
type ShelfPublishRequest struct {
	Item ShelfItem `json:"item"`
}

// ShelfUnpublishRequest removes a ShelfItem owned by the caller (or any item if called by the host).
type ShelfUnpublishRequest struct {
	ShareID string `json:"share_id"`
}

// ShelfSetPolicyRequest lets the room host toggle whether only the host can publish to the shelf.
type ShelfSetPolicyRequest struct {
	HostOnly bool `json:"host_only"`
}

// ShelfSyncEvent broadcasts the current room shared shelf list to all members.
type ShelfSyncEvent struct {
	RoomCode string      `json:"room_code"`
	HostOnly bool        `json:"host_only,omitempty"`
	Items    []ShelfItem `json:"items"`
}

// ShelfPullRequest requests permission and a one-time token to download a shelf item from its owner.
type ShelfPullRequest struct {
	PullID      string `json:"pull_id"`
	ShareID     string `json:"share_id"`
	OwnerPeerID uint64 `json:"owner_peer_id"`
	FromPeerID  uint64 `json:"from_peer_id,omitempty"`
	FromName    string `json:"from_name,omitempty"`
}

// ShelfPullGrant grants a pull request and returns the owner's virtual-IP transfer endpoint and token.
type ShelfPullGrant struct {
	PullID        string `json:"pull_id"`
	ShareID       string `json:"share_id"`
	OwnerPeerID   uint64 `json:"owner_peer_id,omitempty"`
	TargetPeerID  uint64 `json:"target_peer_id"`
	VirtualIP     string `json:"virtual_ip"`
	Port          uint16 `json:"port"`
	TransferToken string `json:"transfer_token"`
}

// ShelfPullDeny rejects a shelf pull request.
type ShelfPullDeny struct {
	PullID       string `json:"pull_id"`
	ShareID      string `json:"share_id"`
	TargetPeerID uint64 `json:"target_peer_id"`
	Reason       string `json:"reason,omitempty"`
}

// --- Voice Channel (Lobby + In-Room) & Dual-Mode SFU Signaling ---

// VoiceHubMode specifies whether voice packets are routed through the room Host SFU or the VPS SFU.
type VoiceHubMode string

const (
	VoiceHubHost VoiceHubMode = "host"
	VoiceHubVPS  VoiceHubMode = "vps"
)

// VoiceRouteReason explains why a channel is currently on Host SFU or VPS SFU.
const (
	VoiceReasonLobbyChannel = "lobby_channel"
	VoiceReasonHostDirect   = "host_direct"
	VoiceReasonHostOffline  = "host_offline"
	VoiceReasonHostDegraded = "host_degraded"
	VoiceReasonForcedVPS    = "forced_vps"
)

// VoiceChannelSummary represents a voice channel shown in the lobby (including pre-game voice rooms).
type VoiceChannelSummary struct {
	ChannelID   string       `json:"channel_id"`
	Title       string       `json:"title"`
	IsLobby     bool         `json:"is_lobby"`
	IsPermanent bool         `json:"is_permanent,omitempty"`
	HasPassword bool         `json:"has_password,omitempty"`
	RoomCode    string       `json:"room_code,omitempty"`
	ActiveHub   VoiceHubMode `json:"active_hub"`
	MemberCount int          `json:"member_count"`
	MaxMembers  int          `json:"max_members"`
	Members     []string     `json:"members,omitempty"`
}

// ListVoiceChannelsRequest asks the server for available lobby & room voice channels.
type ListVoiceChannelsRequest struct {
	GroupSecret string `json:"group_secret,omitempty"`
}

// VoiceJoinRequest joins (or creates, for custom lobby channels) a voice channel without requiring a TUN.
type VoiceJoinRequest struct {
	ChannelID     string `json:"channel_id"`
	Title         string `json:"title,omitempty"`
	GroupSecret   string `json:"group_secret,omitempty"`
	SurvivalToken string `json:"survival_token,omitempty"`
	PlayerName    string `json:"player_name,omitempty"`
	VoicePubKey   string `json:"voice_pubkey"`
	Muted         bool   `json:"muted,omitempty"`
	Deafened      bool   `json:"deafened,omitempty"`
	SupportsOpus  bool   `json:"supports_opus,omitempty"` // True for clients with built-in 48 kHz Fullband Opus
}

// VoiceMember describes one participant currently connected to a voice channel.
type VoiceMember struct {
	PeerID      uint64 `json:"peer_id"`
	PlayerName  string `json:"player_name"`
	VoicePubKey string `json:"voice_pubkey"`
	VirtualIP   string `json:"virtual_ip,omitempty"`
	Muted       bool   `json:"muted"`
	Deafened    bool   `json:"deafened"`
	ServerMuted bool   `json:"server_muted,omitempty"`
	IsHost      bool   `json:"is_host,omitempty"`
}

// VoiceRouteUpdate instructs all members in a voice channel which SFU hub is active and why.
type VoiceRouteUpdate struct {
	ChannelID      string       `json:"channel_id"`
	ActiveHub      VoiceHubMode `json:"active_hub"`
	Reason         string       `json:"reason"`
	HostVoiceIP    string       `json:"host_voice_ip,omitempty"`
	HostVoicePort  uint16       `json:"host_voice_port,omitempty"`
	VPSRelayAddr   string       `json:"vps_relay_addr,omitempty"`
	VPSChannelID   uint64       `json:"vps_channel_id"`
	KeyCoordinator uint64       `json:"key_coordinator_peer_id"`
	MinEpoch       uint16       `json:"min_epoch,omitempty"`
	HostOnline     bool         `json:"host_online"`
	ForceVPS       bool         `json:"force_vps,omitempty"`
	Codec          VoiceCodec   `json:"codec,omitempty"` // Negotiated channel codec (VoiceCodecOpus when all members support Opus, else VoiceCodecADPCM24k)
}

// VoiceJoinedResponse confirms entry into a voice channel and provides relay credentials, roster, and route.
type VoiceJoinedResponse struct {
	ChannelID          string           `json:"channel_id"`
	Title              string           `json:"title"`
	PeerID             uint64           `json:"peer_id"`
	RelayToken         uint64           `json:"relay_token"`
	SurvivalToken      string           `json:"survival_token,omitempty"`
	Route              VoiceRouteUpdate `json:"route"`
	Members            []VoiceMember    `json:"members"`
	ServerMutedPeerIDs []uint64         `json:"server_muted_peer_ids,omitempty"`
}

// VoiceLeaveRequest leaves the current voice channel (without closing a game room).
type VoiceLeaveRequest struct {
	ChannelID string `json:"channel_id,omitempty"`
}

// VoiceStateUpdate updates the caller's mute/deafen state.
type VoiceStateUpdate struct {
	ChannelID string `json:"channel_id,omitempty"`
	Muted     bool   `json:"muted"`
	Deafened  bool   `json:"deafened"`
}

// VoiceRosterEvent broadcasts the live member list of a voice channel.
type VoiceRosterEvent struct {
	ChannelID          string        `json:"channel_id"`
	Members            []VoiceMember `json:"members"`
	ServerMutedPeerIDs []uint64      `json:"server_muted_peer_ids,omitempty"`
}

// VoiceKeyDistribute relays an X25519+ChaCha20-Poly1305 sealed room voice key from the coordinator to a peer.
type VoiceKeyDistribute struct {
	ChannelID    string `json:"channel_id"`
	TargetPeerID uint64 `json:"target_peer_id"`
	FromPeerID   uint64 `json:"from_peer_id,omitempty"`
	FromPubKey   string `json:"from_pubkey,omitempty"`
	Epoch        uint16 `json:"epoch"`
	NonceBase64  string `json:"nonce_b64"`
	SealedKeyB64 string `json:"sealed_key_b64"`
}

// VoiceSetPolicyRequest toggles forced VPS voice SFU mode (host/admin or auto preference).
type VoiceSetPolicyRequest struct {
	ChannelID string `json:"channel_id,omitempty"`
	ForceVPS  bool   `json:"force_vps"`
}

// VoiceMuteMemberRequest lets the room owner enforce or lift server-side voice mute on a member
// of that room's voice channel.
type VoiceMuteMemberRequest struct {
	ChannelID    string `json:"channel_id,omitempty"`
	TargetPeerID uint64 `json:"target_peer_id"`
	ServerMuted  bool   `json:"server_muted"`
}

// VoiceHostStatusReport is sent by a room host to advertise its local Host SFU port and health,
// or by a guest reporting host SFU degradation so the server can coordinate failover.
type VoiceHostStatusReport struct {
	ChannelID     string `json:"channel_id,omitempty"`
	HostVoicePort uint16 `json:"host_voice_port,omitempty"`
	Ready         bool   `json:"ready"`
	Degraded      bool   `json:"degraded,omitempty"`
}

// --- In-Room Game Live Streaming Signaling (2-Level P2P Relay Tree, Zero VPS Video Traffic) ---

const (
	// DefaultStreamUDPPort is the fixed virtual-IP UDP port used for live stream packets (P2 QoS).
	DefaultStreamUDPPort uint16 = 48200
	// StreamMaxTreeDepth bounds relay depth so end-to-end latency stays low (Root=0 -> Depth1 -> Depth2).
	StreamMaxTreeDepth = 2
	// StreamMaxFanout bounds children per node (broadcaster or Depth-1 relay) to protect home upload bandwidth.
	StreamMaxFanout = 2
	// StreamMaxViewers is the maximum concurrent viewers supported by a 2-level fanout-2 tree (2 + 4 = 6).
	StreamMaxViewers = 6
)

// StreamCodec identifies the video codec carried inside live stream UDP payloads.
type StreamCodec string

const (
	StreamCodecSynthetic StreamCodec = "synthetic" // Stage 1 test/preview frames (no GPU driver required)
	StreamCodecH264      StreamCodec = "h264"
	StreamCodecHEVC      StreamCodec = "hevc"
	StreamCodecAV1       StreamCodec = "av1"
)

// StreamCodecID maps a StreamCodec to its 2-bit wire identifier in UDP packet flags.
func StreamCodecID(c StreamCodec) uint8 {
	switch c {
	case StreamCodecH264:
		return 1
	case StreamCodecHEVC:
		return 2
	case StreamCodecAV1:
		return 3
	default:
		return 0
	}
}

// StreamCodecFromID maps a wire codec identifier back to a StreamCodec.
func StreamCodecFromID(id uint8) StreamCodec {
	switch id {
	case 1:
		return StreamCodecH264
	case 2:
		return StreamCodecHEVC
	case 3:
		return StreamCodecAV1
	default:
		return StreamCodecSynthetic
	}
}

// StreamAudioCodec identifies the negotiated stereo 48 kHz audio codec for in-room live streaming.
type StreamAudioCodec string

const (
	// StreamAudioCodecADPCM is the legacy 48 kHz stereo IMA-ADPCM codec (~387 kbps, v0.6-v0.8 compatible).
	StreamAudioCodecADPCM StreamAudioCodec = "adpcm"
	// StreamAudioCodecOpus is the 48 kHz Fullband stereo Opus codec (~128 kbps with In-Band FEC & PLC).
	StreamAudioCodecOpus StreamAudioCodec = "opus"
)

// StreamAudioCodecID maps StreamAudioCodec to a 2-bit wire identifier in PacketAudio header flags.
func StreamAudioCodecID(codec StreamAudioCodec) uint8 {
	switch codec {
	case StreamAudioCodecOpus:
		return 1
	default:
		return 0 // ADPCM (exact match with legacy Flags = FlagKeyframe where bits 1..2 are 0)
	}
}

// StreamAudioCodecFromID restores StreamAudioCodec from a 2-bit wire identifier in PacketAudio header flags.
func StreamAudioCodecFromID(id uint8) StreamAudioCodec {
	switch id & 0x03 {
	case 1:
		return StreamAudioCodecOpus
	default:
		return StreamAudioCodecADPCM
	}
}

// StreamInfo describes the active live stream in a room.
type StreamInfo struct {
	StreamID         string           `json:"stream_id"`
	StreamerPeerID   uint64           `json:"streamer_peer_id"`
	StreamerName     string           `json:"streamer_name"`
	StreamerIP       string           `json:"streamer_virtual_ip"`
	StreamPort       uint16           `json:"stream_port"`
	Title            string           `json:"title,omitempty"`
	Codec            StreamCodec      `json:"codec"`
	Encoders         []StreamCodec    `json:"encoders,omitempty"`
	Width            int              `json:"width"`
	Height           int              `json:"height"`
	FPS              int              `json:"fps"`
	BitrateKbps      int              `json:"bitrate_kbps"`
	UploadBudgetMbps int              `json:"upload_budget_mbps"`
	AudioEnabled     bool             `json:"audio_enabled"`
	AudioCodec       StreamAudioCodec `json:"audio_codec,omitempty"`
	StartedAtMs      int64            `json:"started_at_ms"`
	ViewerCount      int              `json:"viewer_count"`
}

// StreamStartRequest requests acquiring the room's single-broadcaster lock and starting a stream.
type StreamStartRequest struct {
	Title             string        `json:"title,omitempty"`
	Codec             StreamCodec   `json:"codec,omitempty"`
	Encoders          []StreamCodec `json:"encoders,omitempty"`
	Width             int           `json:"width,omitempty"`
	Height            int           `json:"height,omitempty"`
	FPS               int           `json:"fps,omitempty"`
	BitrateKbps       int           `json:"bitrate_kbps,omitempty"`
	UploadBudgetMbps  int           `json:"upload_budget_mbps,omitempty"`
	StreamPort        uint16        `json:"stream_port,omitempty"`
	AudioEnabled      bool          `json:"audio_enabled,omitempty"`
	SupportsAudioOpus bool          `json:"supports_audio_opus,omitempty"`
	ForceTakeover     bool          `json:"force_takeover,omitempty"`
	SourceID          string        `json:"source_id,omitempty"`
	SourceKind        string        `json:"source_kind,omitempty"`
	SourcePID         uint32        `json:"source_pid,omitempty"`
}

// StreamStopRequest stops the room's active stream (allowed for the broadcaster or room host).
type StreamStopRequest struct {
	StreamID string `json:"stream_id,omitempty"`
	Reason   string `json:"reason,omitempty"`
}

// StreamSubscribeRequest subscribes (or re-subscribes on failover) a viewer to the room's active stream.
type StreamSubscribeRequest struct {
	StreamID          string        `json:"stream_id,omitempty"`
	HWDecoders        []StreamCodec `json:"hw_decoders,omitempty"`
	SWDecoders        []StreamCodec `json:"sw_decoders,omitempty"`
	SupportsAudioOpus bool          `json:"supports_audio_opus,omitempty"`
	AllowRelay        bool          `json:"allow_relay"`
	UploadBudgetMbps  int           `json:"upload_budget_mbps,omitempty"`
	StreamPort        uint16        `json:"stream_port,omitempty"`
	RTTMs             int           `json:"rtt_ms,omitempty"`
	Resubscribe       bool          `json:"resubscribe,omitempty"`
	ExcludeParentID   uint64        `json:"exclude_parent_id,omitempty"`
}

// StreamUnsubscribeRequest unsubscribes the caller from the room's active stream.
type StreamUnsubscribeRequest struct {
	StreamID string `json:"stream_id,omitempty"`
	Reason   string `json:"reason,omitempty"`
}

// StreamParentReport reports relay parent congestion or Depth-2 latency breach so the server can
// demote a weak Depth-1 parent and migrate affected children cleanly.
type StreamParentReport struct {
	StreamID      string `json:"stream_id,omitempty"`
	ParentPeerID  uint64 `json:"parent_peer_id"`
	RTTMs         int    `json:"rtt_ms,omitempty"`
	LossPermille  int    `json:"loss_permille,omitempty"`
	Congested     bool   `json:"congested,omitempty"`
	LatencyBreach bool   `json:"latency_breach,omitempty"`
}

// StreamChildEndpoint identifies a downstream child peer receiving forwarded stream UDP packets.
type StreamChildEndpoint struct {
	PeerID     uint64 `json:"peer_id"`
	PlayerName string `json:"player_name,omitempty"`
	VirtualIP  string `json:"virtual_ip"`
	StreamPort uint16 `json:"stream_port"`
}

// StreamTreeEdge describes one participant's role, parent, and children in the 2-level relay tree.
type StreamTreeEdge struct {
	PeerID           uint64                `json:"peer_id"`
	PlayerName       string                `json:"player_name,omitempty"`
	VirtualIP        string                `json:"virtual_ip"`
	StreamPort       uint16                `json:"stream_port"`
	Depth            int                   `json:"depth"` // 0 = broadcaster, 1 = Depth-1 relay, 2 = Depth-2 leaf
	ParentPeerID     uint64                `json:"parent_peer_id,omitempty"`
	ParentIP         string                `json:"parent_virtual_ip,omitempty"`
	ParentPort       uint16                `json:"parent_port,omitempty"`
	Children         []StreamChildEndpoint `json:"children,omitempty"`
	AllowRelay       bool                  `json:"allow_relay"`
	UploadBudgetMbps int                   `json:"upload_budget_mbps"`
	DecodeHint       string                `json:"decode_hint,omitempty"` // "hw" | "sw" | "synthetic"
}

// StreamTopologyEvent distributes the authoritative 2-level relay tree to room members.
type StreamTopologyEvent struct {
	RoomCode             string           `json:"room_code"`
	StreamID             string           `json:"stream_id"`
	Version              uint64           `json:"version"`
	Active               bool             `json:"active"`
	NegotiatedCodec      StreamCodec      `json:"negotiated_codec,omitempty"`
	NegotiatedAudioCodec StreamAudioCodec `json:"negotiated_audio_codec,omitempty"`
	Nodes                []StreamTreeEdge `json:"nodes,omitempty"`
}

// StreamSyncEvent synchronizes active stream metadata and current relay topology to room members.
type StreamSyncEvent struct {
	RoomCode string               `json:"room_code"`
	Active   bool                 `json:"active"`
	Stream   *StreamInfo          `json:"stream,omitempty"`
	Topology *StreamTopologyEvent `json:"topology,omitempty"`
}
