package protocol

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

// InvitePrefix versions compact LANParty room invitation codes.
const (
	InvitePrefix    = "LP1-"
	maxInviteLength = 2048
)

// InvitePayload contains everything a friend needs to join a room with a single paste.
type InvitePayload struct {
	ServerURL   string `json:"s"`
	GroupSecret string `json:"k,omitempty"`
	RoomCode    string `json:"r"`
	RoomPass    string `json:"p,omitempty"`
	RelayAddr   string `json:"l,omitempty"`
	Game        string `json:"g,omitempty"`
	Title       string `json:"t,omitempty"`
	GamePort    uint16 `json:"o,omitempty"`
}

// EncodeInvite serializes an InvitePayload into a compact, copy-friendly "LP1-..." code.
func EncodeInvite(inv InvitePayload) (string, error) {
	inv.ServerURL = strings.TrimSpace(inv.ServerURL)
	inv.RoomCode = strings.TrimSpace(inv.RoomCode)
	inv.RelayAddr = strings.TrimSpace(inv.RelayAddr)
	inv.Game = strings.TrimSpace(inv.Game)
	inv.Title = strings.TrimSpace(inv.Title)

	if inv.ServerURL == "" {
		return "", errors.New("invite requires server URL")
	}
	if inv.RoomCode == "" {
		return "", errors.New("invite requires room code")
	}

	raw, err := json.Marshal(inv)
	if err != nil {
		return "", fmt.Errorf("marshal invite payload: %w", err)
	}
	encoded := InvitePrefix + base64.RawURLEncoding.EncodeToString(raw)
	if len(encoded) > maxInviteLength {
		return "", errors.New("invite code exceeds maximum length")
	}
	return encoded, nil
}

// DecodeInvite parses a "LP1-..." invitation code (or "lanparty://join/LP1-..." URI).
func DecodeInvite(input string) (InvitePayload, error) {
	s := strings.TrimSpace(input)
	if s == "" {
		return InvitePayload{}, errors.New("empty invite code")
	}
	if len(s) > maxInviteLength {
		return InvitePayload{}, errors.New("invite code is too long")
	}

	// Accept optional URI wrappers pasted from chat apps.
	lower := strings.ToLower(s)
	switch {
	case strings.HasPrefix(lower, "lanparty://join/"):
		s = s[len("lanparty://join/"):]
	case strings.HasPrefix(lower, "lanparty://"):
		s = s[len("lanparty://"):]
	}
	s = strings.TrimSpace(s)

	if !strings.HasPrefix(s, InvitePrefix) {
		return InvitePayload{}, fmt.Errorf("invalid invite code: expected prefix %q", InvitePrefix)
	}
	b64 := strings.TrimPrefix(s, InvitePrefix)
	raw, err := base64.RawURLEncoding.DecodeString(b64)
	if err != nil {
		return InvitePayload{}, fmt.Errorf("decode invite code: %w", err)
	}

	var inv InvitePayload
	if err := json.Unmarshal(raw, &inv); err != nil {
		return InvitePayload{}, fmt.Errorf("parse invite payload: %w", err)
	}
	inv.ServerURL = strings.TrimSpace(inv.ServerURL)
	inv.RoomCode = strings.TrimSpace(inv.RoomCode)
	inv.RelayAddr = strings.TrimSpace(inv.RelayAddr)
	inv.Game = strings.TrimSpace(inv.Game)
	inv.Title = strings.TrimSpace(inv.Title)

	if inv.ServerURL == "" || inv.RoomCode == "" {
		return InvitePayload{}, errors.New("invite code missing server URL or room code")
	}
	return inv, nil
}
