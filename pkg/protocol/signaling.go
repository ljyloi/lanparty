package protocol

import "encoding/json"

// Role defines a participant's role in a star-topology room.
type Role string

const (
	RoleHost  Role = "host"
	RoleGuest Role = "guest"
)

// MessageType identifies WebSocket signaling envelope types.
type MessageType string

const (
	MsgJoinRoom   MessageType = "join_room"
	MsgLeaveRoom  MessageType = "leave_room"
	MsgRoomJoined MessageType = "room_joined"
	MsgPeerSync   MessageType = "peer_sync"
	MsgPeerLeft   MessageType = "peer_left"
	MsgPunchStart MessageType = "punch_start"
	MsgListRooms  MessageType = "list_rooms"
	MsgRoomList   MessageType = "room_list"
	MsgError      MessageType = "error"
	MsgPing       MessageType = "ping"
	MsgPong       MessageType = "pong"
)

// Envelope is the top-level JSON frame exchanged over the signaling WebSocket.
type Envelope struct {
	Type    MessageType     `json:"type"`
	Payload json.RawMessage `json:"payload,omitempty"`
}

// Endpoints holds candidate UDP endpoints reported by an agent.
type Endpoints struct {
	V6  string `json:"v6,omitempty"`
	V4  string `json:"v4,omitempty"`
	LAN string `json:"lan,omitempty"`
}

// JoinRoomRequest is sent by a host creating a room or a guest joining one.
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
}

// RoomJoinedResponse confirms room entry and delivers virtual IP and relay token.
type RoomJoinedResponse struct {
	RoomCode   string     `json:"room_code"`
	Role       Role       `json:"role"`
	AssignedIP string     `json:"assigned_ip"`
	SubnetCIDR string     `json:"subnet_cidr"`
	MTU        int        `json:"mtu"`
	RelayAddr  string     `json:"relay_addr"`
	RelayToken string     `json:"relay_token"`
	Peers      []PeerInfo `json:"peers,omitempty"`
}

// PeerInfo describes a remote WireGuard peer in the room.
type PeerInfo struct {
	PeerID     string   `json:"peer_id"`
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

// PeerLeftEvent notifies an agent that a peer disconnected.
type PeerLeftEvent struct {
	RoomCode  string `json:"room_code"`
	PeerID    string `json:"peer_id"`
	VirtualIP string `json:"virtual_ip"`
	WGPubKey  string `json:"wg_pubkey"`
}

// PunchStartEvent coordinates simultaneous UDP hole punching between two peers.
type PunchStartEvent struct {
	RoomCode   string   `json:"room_code"`
	TargetID   string   `json:"target_id"`
	Candidates []string `json:"candidates"`
	StartAtMs  int64    `json:"start_at_ms"`
}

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
