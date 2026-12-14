package protocol

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

// EventScope controls the visibility boundary of an event.
type EventScope string

const (
	EventScopeRoom  EventScope = "room"
	EventScopeLobby EventScope = "lobby"
)

// Well-known system and game event topics.
const (
	TopicSystemRoomCreated  = "system.room.created"
	TopicSystemRoomClosed   = "system.room.closed"
	TopicSystemMemberJoined = "system.room.member_joined"
	TopicSystemMemberLeft   = "system.room.member_left"
	TopicSystemShelfUpdated = "system.shelf.updated"
	TopicSystemVoiceRoster  = "system.voice.roster_changed"

	// Well-known conventional topics for game/launcher integration (not restricted).
	TopicGameServerStarted = "game.server.started"
	TopicGameServerStopped = "game.server.stopped"
)

// Event bus safety limits.
const (
	MaxEventPayloadBytes = 16 * 1024
	MaxEventTopicsPerSub = 32
	MaxEventTTLSec       = 3600
	DefaultEventTTLSec   = 300
	MaxEventRetainKeyLen = 64
	MaxEventAppFieldLen  = 64
)

// EventSource describes the authoritative origin of an event.
// Server overwrites PeerID, PlayerName, and VirtualIP for room clients to prevent spoofing.
type EventSource struct {
	Kind       string `json:"kind"`                  // "client_sdk" | "agent" | "bot" | "system"
	AppID      string `json:"app_id,omitempty"`      // e.g. "mc-forge-bridge"
	AppName    string `json:"app_name,omitempty"`    // human-readable app label
	PeerID     uint64 `json:"peer_id,omitempty"`     // room peer ID (0 for bots/system)
	PlayerName string `json:"player_name,omitempty"` // authoritative player name
	VirtualIP  string `json:"virtual_ip,omitempty"`  // authoritative 10.10.0.x virtual IP
}

// EventMessage is a single routed event delivered across the Lobby/Room Event Bus.
type EventMessage struct {
	EventID     string          `json:"event_id"`
	Topic       string          `json:"topic"`
	Scope       EventScope      `json:"scope"`
	RoomCode    string          `json:"room_code,omitempty"`
	Source      EventSource     `json:"source"`
	RetainKey   string          `json:"retain_key,omitempty"`
	TTLSec      int             `json:"ttl_sec,omitempty"`
	TimestampMs int64           `json:"timestamp_ms"`
	Deleted     bool            `json:"deleted,omitempty"`
	Payload     json.RawMessage `json:"payload,omitempty"`
}

// EventPublishRequest publishes an event (or deletes a retained event) on the Event Bus.
type EventPublishRequest struct {
	Topic          string          `json:"topic"`
	Scope          EventScope      `json:"scope,omitempty"` // defaults to "room" when in a room
	RoomCode       string          `json:"room_code,omitempty"`
	AppID          string          `json:"app_id,omitempty"`
	AppName        string          `json:"app_name,omitempty"`
	RetainKey      string          `json:"retain_key,omitempty"`
	TTLSec         int             `json:"ttl_sec,omitempty"`
	DeleteRetained bool            `json:"delete_retained,omitempty"`
	Payload        json.RawMessage `json:"payload,omitempty"`
}

// EventSubscribeRequest registers topic patterns for event delivery.
type EventSubscribeRequest struct {
	Scope           EventScope `json:"scope,omitempty"`
	RoomCode        string     `json:"room_code,omitempty"`
	Topics          []string   `json:"topics"`
	IncludeRetained bool       `json:"include_retained,omitempty"`
}

// EventUnsubscribeRequest removes topic patterns from an active subscription.
type EventUnsubscribeRequest struct {
	Scope  EventScope `json:"scope,omitempty"`
	Topics []string   `json:"topics,omitempty"`
}

// EventRetainedSnapshot delivers active retained events matching a subscription.
type EventRetainedSnapshot struct {
	Scope    EventScope     `json:"scope"`
	RoomCode string         `json:"room_code,omitempty"`
	Events   []EventMessage `json:"events"`
}

// EventAck is an optional lightweight response to a received event (e.g., player accepted/declined join).
type EventAck struct {
	EventID      string `json:"event_id"`
	TargetPeerID uint64 `json:"target_peer_id,omitempty"`
	Status       string `json:"status"` // "accepted" | "declined" | "need_sync" | "error"
	Message      string `json:"message,omitempty"`
	AppID        string `json:"app_id,omitempty"`
	FromPeerID   uint64 `json:"from_peer_id,omitempty"`
	FromName     string `json:"from_name,omitempty"`
}

// IsSystemTopic reports whether topic belongs to the server-reserved "system." namespace.
func IsSystemTopic(topic string) bool {
	return strings.HasPrefix(topic, "system.")
}

// ValidateEventScope validates an event scope value.
func ValidateEventScope(scope EventScope) error {
	switch scope {
	case EventScopeRoom, EventScopeLobby:
		return nil
	default:
		return fmt.Errorf("invalid event scope %q (want %q or %q)", scope, EventScopeRoom, EventScopeLobby)
	}
}

// ValidateEventTopic validates a concrete event topic name (no wildcards).
// Allowed syntax: dot-separated lowercase segments [a-z0-9_-], length 2..64.
func ValidateEventTopic(topic string) error {
	if len(topic) < 2 || len(topic) > 64 {
		return errors.New("event topic must be 2..64 characters")
	}
	if strings.HasPrefix(topic, ".") || strings.HasSuffix(topic, ".") || strings.Contains(topic, "..") {
		return errors.New("event topic contains empty segment")
	}
	for i := 0; i < len(topic); i++ {
		c := topic[i]
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-' {
			continue
		}
		return fmt.Errorf("event topic contains invalid character %q", c)
	}
	return nil
}

// ValidateTopicPattern validates a subscription topic pattern.
// Supports concrete topics, single-segment "*", and multi-segment "**" (must be final segment).
func ValidateTopicPattern(pattern string) error {
	if len(pattern) < 1 || len(pattern) > 64 {
		return errors.New("topic pattern must be 1..64 characters")
	}
	if pattern == "*" || pattern == "**" {
		return nil
	}
	if strings.HasPrefix(pattern, ".") || strings.HasSuffix(pattern, ".") || strings.Contains(pattern, "..") {
		return errors.New("topic pattern contains empty segment")
	}
	segs := strings.Split(pattern, ".")
	for idx, seg := range segs {
		if seg == "*" {
			continue
		}
		if seg == "**" {
			if idx != len(segs)-1 {
				return errors.New("multi-segment wildcard '**' must be the final segment")
			}
			continue
		}
		for i := 0; i < len(seg); i++ {
			c := seg[i]
			if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' || c == '-' {
				continue
			}
			return fmt.Errorf("topic pattern contains invalid character %q", c)
		}
	}
	return nil
}

// MatchEventTopic reports whether concrete topic matches a validated wildcard pattern.
//   - "*" matches exactly one dot-separated segment.
//   - "**" (as final segment) matches zero or more remaining segments.
func MatchEventTopic(pattern, topic string) bool {
	if pattern == "" || topic == "" {
		return false
	}
	if pattern == "**" {
		return true
	}
	if pattern == topic {
		return true
	}
	pSegs := strings.Split(pattern, ".")
	tSegs := strings.Split(topic, ".")

	for i := 0; i < len(pSegs); i++ {
		if pSegs[i] == "**" {
			return i == len(pSegs)-1
		}
		if i >= len(tSegs) {
			return false
		}
		if pSegs[i] == "*" {
			continue
		}
		if pSegs[i] != tSegs[i] {
			return false
		}
	}
	return len(pSegs) == len(tSegs)
}

// ValidateRetainKey validates an optional retain key used for sticky state deduplication.
func ValidateRetainKey(key string) error {
	if key == "" {
		return nil
	}
	if len(key) > MaxEventRetainKeyLen {
		return fmt.Errorf("retain_key exceeds %d characters", MaxEventRetainKeyLen)
	}
	for i := 0; i < len(key); i++ {
		c := key[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-' || c == ':' {
			continue
		}
		return fmt.Errorf("retain_key contains invalid character %q", c)
	}
	return nil
}
