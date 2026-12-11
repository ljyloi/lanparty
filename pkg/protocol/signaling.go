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

// MessageType identifies WebSocket signaling envelope types.
type MessageType string

const (
	MsgJoinRoom        MessageType = "join_room"
	MsgLeaveRoom       MessageType = "leave_room"
	MsgRoomJoined      MessageType = "room_joined"
	MsgPeerSync        MessageType = "peer_sync"
	MsgPeerLeft        MessageType = "peer_left"
	MsgRoomRoster      MessageType = "room_roster"
	MsgPunchStart      MessageType = "punch_start"
	MsgEndpointsUpdate MessageType = "endpoints_update"
	MsgListRooms       MessageType = "list_rooms"
	MsgRoomList        MessageType = "room_list"
	MsgError           MessageType = "error"
	MsgPing            MessageType = "ping"
	MsgPong            MessageType = "pong"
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
	RoomCode    string    `json:"room_code"`
	GroupSecret string    `json:"group_secret,omitempty"`
	RoomPass    string    `json:"room_password,omitempty"`
	Role        Role      `json:"role"`
	PlayerName  string    `json:"player_name,omitempty"`
	Game        string    `json:"game,omitempty"`
	Title       string    `json:"title,omitempty"`
	GamePort    uint16    `json:"game_port,omitempty"`
	WGPubKey    string    `json:"wg_pubkey"`
	Endpoints   Endpoints `json:"endpoints"`
	ResumeToken string    `json:"resume_token,omitempty"`
}

// RoomMember describes a participant in the room for live roster display,
// including their detected IPv6/IPv4 reachability and IPv4 NAT classification.
type RoomMember struct {
	PeerID     uint64  `json:"peer_id"`
	PlayerName string  `json:"player_name,omitempty"`
	Role       Role    `json:"role"`
	VirtualIP  string  `json:"virtual_ip"`
	Online     bool    `json:"online"`
	HasIPv6    bool    `json:"has_ipv6,omitempty"`
	HasIPv4    bool    `json:"has_ipv4,omitempty"`
	NATType    NATType `json:"nat_type,omitempty"`
	PortStride int     `json:"port_stride,omitempty"`
}

// RoomJoinedResponse confirms room entry and delivers virtual IP, relay credentials, and roster.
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
	Candidates []string `json:"candidates,omitempty"`
	Relay      string   `json:"relay,omitempty"`
}

// PeerSyncEvent notifies an agent about a newly joined or updated peer.
type PeerSyncEvent struct {
	RoomCode   string   `json:"room_code"`
	AssignedIP string   `json:"assigned_ip"`
	Peer       PeerInfo `json:"peer"`
}

// PeerLeftEvent notifies an agent that a peer disconnected (or the host closed the room).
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
	RoomCode    string `json:"room_code"`
	Game        string `json:"game"`
	Title       string `json:"title"`
	HostName    string `json:"host_name"`
	GamePort    uint16 `json:"game_port"`
	PlayerCount int    `json:"player_count"`
	MaxPlayers  int    `json:"max_players"`
	HasPassword bool   `json:"has_password"`
}

// ErrorPayload carries structured signaling errors.
type ErrorPayload struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}
