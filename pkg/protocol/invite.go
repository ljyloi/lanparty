package protocol

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
)

// InvitePrefix versions compact LANParty room invitation codes.
// NodeConfigPrefix versions compact shareable node configuration codes.
const (
	InvitePrefix     = "LP1-"
	NodeConfigPrefix = "LPN1-"
	maxInviteLength  = 2048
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

// NodeConfigPayload contains a shareable signaling/relay node configuration
// so a new friend can configure LANParty with a single click or paste.
type NodeConfigPayload struct {
	Name        string `json:"n,omitempty"`
	ServerURL   string `json:"s"`
	GroupSecret string `json:"k,omitempty"`
	RelayAddr   string `json:"l,omitempty"`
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

// DecodeInvite parses a "LP1-..." invitation code, "lanparty://join/..." URI,
// or "https://.../go.html#join=LP1-..." web redirect link.
func DecodeInvite(input string) (InvitePayload, error) {
	s, err := unwrapShareToken(input, InvitePrefix, []string{"join"}, []string{"invite", "code", "join"})
	if err != nil {
		return InvitePayload{}, err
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

// EncodeNodeConfig serializes a NodeConfigPayload into a compact "LPN1-..." share code.
func EncodeNodeConfig(cfg NodeConfigPayload) (string, error) {
	cfg.Name = strings.TrimSpace(cfg.Name)
	cfg.ServerURL = strings.TrimSpace(cfg.ServerURL)
	cfg.RelayAddr = strings.TrimSpace(cfg.RelayAddr)

	if cfg.ServerURL == "" {
		return "", errors.New("node config requires server URL")
	}
	raw, err := json.Marshal(cfg)
	if err != nil {
		return "", fmt.Errorf("marshal node config: %w", err)
	}
	encoded := NodeConfigPrefix + base64.RawURLEncoding.EncodeToString(raw)
	if len(encoded) > maxInviteLength {
		return "", errors.New("node config code exceeds maximum length")
	}
	return encoded, nil
}

// DecodeNodeConfig parses a "LPN1-..." node config code, "lanparty://setup/..." URI,
// or "https://.../go.html#setup=LPN1-..." web redirect link.
func DecodeNodeConfig(input string) (NodeConfigPayload, error) {
	s, err := unwrapShareToken(input, NodeConfigPrefix, []string{"setup", "config"}, []string{"code", "setup", "config"})
	if err != nil {
		return NodeConfigPayload{}, err
	}
	b64 := strings.TrimPrefix(s, NodeConfigPrefix)
	raw, err := base64.RawURLEncoding.DecodeString(b64)
	if err != nil {
		return NodeConfigPayload{}, fmt.Errorf("decode node config: %w", err)
	}

	var cfg NodeConfigPayload
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return NodeConfigPayload{}, fmt.Errorf("parse node config: %w", err)
	}
	cfg.Name = strings.TrimSpace(cfg.Name)
	cfg.ServerURL = strings.TrimSpace(cfg.ServerURL)
	cfg.RelayAddr = strings.TrimSpace(cfg.RelayAddr)
	if cfg.ServerURL == "" {
		return NodeConfigPayload{}, errors.New("node config missing server URL")
	}
	return cfg, nil
}

func unwrapShareToken(input, prefix string, actions, paramKeys []string) (string, error) {
	s := strings.TrimSpace(input)
	if s == "" {
		return "", errors.New("empty invite code")
	}
	if len(s) > maxInviteLength+256 {
		return "", errors.New("invite code is too long")
	}

	lower := strings.ToLower(s)
	if strings.HasPrefix(lower, "lanparty://") || strings.HasPrefix(lower, "http://") || strings.HasPrefix(lower, "https://") {
		if u, err := url.Parse(s); err == nil {
			// 1. Check URL fragment (e.g. #join=LP1-... or #LP1-...)
			if frag := strings.TrimSpace(u.Fragment); frag != "" {
				if strings.HasPrefix(frag, prefix) {
					s = frag
				} else if vals, err := url.ParseQuery(frag); err == nil {
					for _, k := range paramKeys {
						if v := strings.TrimSpace(vals.Get(k)); v != "" {
							s = v
							break
						}
					}
				}
			}
			// 2. Check query params (e.g. ?invite=LP1-... or ?code=LPN1-...)
			if !strings.HasPrefix(s, prefix) {
				q := u.Query()
				for _, k := range paramKeys {
					if v := strings.TrimSpace(q.Get(k)); v != "" {
						s = v
						break
					}
				}
			}
			// 3. Check lanparty://<action>/<token> or lanparty://<token> path
			if !strings.HasPrefix(s, prefix) && strings.EqualFold(u.Scheme, "lanparty") {
				host := strings.TrimSpace(u.Host)
				pathPart := strings.Trim(strings.TrimSpace(u.Path), "/")
				if strings.HasPrefix(host, prefix) {
					s = host
				} else {
					for _, act := range actions {
						if strings.EqualFold(host, act) && strings.HasPrefix(pathPart, prefix) {
							s = pathPart
							break
						}
					}
				}
			}
		}
	}

	s = strings.TrimSpace(s)
	if len(s) > maxInviteLength {
		return "", errors.New("invite code is too long")
	}
	if !strings.HasPrefix(s, prefix) {
		return "", fmt.Errorf("invalid code: expected prefix %q", prefix)
	}
	return s, nil
}
