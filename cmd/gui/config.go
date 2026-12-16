package main

import (
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

const (
	defaultWebShareBaseURL = "https://ljyloi.github.io/lanparty/go.html"
)

// LocalConfig stores the user's persisted default signaling node and identity on disk
// so both the GUI and external integrations (lanparty:// deep links, localhost game plugin API)
// can host or join rooms without requiring plugins to know the user's VPS URL or GroupSecret.
type LocalConfig struct {
	ServerURL   string `json:"server_url,omitempty"`
	RelayAddr   string `json:"relay_addr,omitempty"`
	GroupSecret string `json:"group_secret,omitempty"`
	PlayerName  string `json:"player_name,omitempty"`
	UpdateProxy string `json:"update_proxy,omitempty"`
}

// ShareLinks bundles raw copy code, native lanparty:// URI, and WeChat/QQ-friendly web redirect URL.
type ShareLinks struct {
	Kind     string `json:"kind"`
	Code     string `json:"code"`
	DeepLink string `json:"deep_link"`
	WebLink  string `json:"web_link"`
}

func (c LocalConfig) normalized() LocalConfig {
	c.ServerURL = strings.TrimSpace(c.ServerURL)
	c.RelayAddr = strings.TrimSpace(c.RelayAddr)
	c.GroupSecret = strings.TrimSpace(c.GroupSecret)
	c.PlayerName = strings.TrimSpace(c.PlayerName)
	c.UpdateProxy = strings.TrimSpace(c.UpdateProxy)
	return c
}

func (a *App) configDir() (string, error) {
	a.mu.Lock()
	override := a.configDirOverride
	a.mu.Unlock()
	if override != "" {
		return override, nil
	}
	base, err := os.UserConfigDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(base, "LANParty"), nil
}

func (a *App) configFilePath() (string, error) {
	dir, err := a.configDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "config.json"), nil
}

func (a *App) loadLocalConfigFromDisk() {
	path, err := a.configFilePath()
	if err != nil {
		return
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return
	}
	var cfg LocalConfig
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return
	}
	cfg = cfg.normalized()
	a.mu.Lock()
	a.localCfg = cfg
	a.mu.Unlock()
}

// GetLocalConfig returns the persisted Go-side default node & player configuration.
func (a *App) GetLocalConfig() LocalConfig {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.localCfg
}

// SaveLocalConfig persists the user's default node & player configuration atomically with 0600 perms.
func (a *App) SaveLocalConfig(cfg LocalConfig) error {
	cfg = cfg.normalized()
	a.mu.Lock()
	a.localCfg = cfg
	a.mu.Unlock()

	path, err := a.configFilePath()
	if err != nil {
		return err
	}
	if err := writePrivateJSONAtomic(path, cfg); err != nil {
		return err
	}
	a.notifyLocalAPISubscribers("status")
	return nil
}

// BuildNodeShareCode creates a compact "LPN1-..." node configuration code and clickable share links.
func (a *App) BuildNodeShareCode(name, serverURL, groupSecret, relayAddr string) (ShareLinks, error) {
	code, err := protocol.EncodeNodeConfig(protocol.NodeConfigPayload{
		Name:        strings.TrimSpace(name),
		ServerURL:   strings.TrimSpace(serverURL),
		GroupSecret: strings.TrimSpace(groupSecret),
		RelayAddr:   strings.TrimSpace(relayAddr),
	})
	if err != nil {
		return ShareLinks{}, err
	}
	return buildShareLinks("setup", code), nil
}

// ParseNodeShareCode decodes a "LPN1-..." node config code, lanparty://setup URI, or web redirect link.
func (a *App) ParseNodeShareCode(code string) (protocol.NodeConfigPayload, error) {
	return protocol.DecodeNodeConfig(code)
}

// BuildInviteShareLinks wraps an existing "LP1-..." invite code into native lanparty:// and web links.
func (a *App) BuildInviteShareLinks(inviteCode string) (ShareLinks, error) {
	inv, err := protocol.DecodeInvite(inviteCode)
	if err != nil {
		return ShareLinks{}, err
	}
	canonical, err := protocol.EncodeInvite(inv)
	if err != nil {
		return ShareLinks{}, err
	}
	return buildShareLinks("join", canonical), nil
}

func buildShareLinks(kind, code string) ShareLinks {
	if kind != "setup" {
		kind = "join"
	}
	escaped := url.PathEscape(code)
	return ShareLinks{
		Kind:     kind,
		Code:     code,
		DeepLink: "lanparty://" + kind + "/" + escaped,
		WebLink:  defaultWebShareBaseURL + "#" + kind + "=" + url.QueryEscape(code),
	}
}

func writePrivateJSONAtomic(targetPath string, v any) error {
	dir := filepath.Dir(targetPath)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')

	tmp, err := os.CreateTemp(dir, ".lanparty-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
	}
	if err := tmp.Chmod(0o600); err != nil {
		// Windows ignores POSIX mode bits; ignore non-fatal chmod error only if write succeeds.
		_ = err
	}
	if _, err := tmp.Write(raw); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, targetPath); err != nil {
		// Windows os.Rename may fail if destination exists in older Go/FS setups; remove & retry.
		_ = os.Remove(targetPath)
		if err2 := os.Rename(tmpPath, targetPath); err2 != nil {
			_ = os.Remove(tmpPath)
			return errors.Join(err, err2)
		}
	}
	_ = os.Chmod(targetPath, 0o600)
	return nil
}
