package main

import (
	"errors"
	"net/url"
	"strconv"
	"strings"

	"github.com/ljyloi/lanparty/pkg/protocol"
	"github.com/wailsapp/wails/v2/pkg/options"
)

// DeepLinkAction describes a parsed external launch URI (lanparty://... or web redirect link)
// forwarded to the GUI frontend for user-safe execution.
type DeepLinkAction struct {
	Action     string                      `json:"action"` // "launch", "join", "setup", "host"
	RawURL     string                      `json:"raw_url,omitempty"`
	Minimized  bool                        `json:"minimized,omitempty"`
	InviteCode string                      `json:"invite_code,omitempty"`
	Invite     *protocol.InvitePayload     `json:"invite,omitempty"`
	NodeCode   string                      `json:"node_code,omitempty"`
	NodeConfig *protocol.NodeConfigPayload `json:"node_config,omitempty"`
	RoomCode   string                      `json:"room_code,omitempty"`
	RoomPass   string                      `json:"room_pass,omitempty"`
	Game       string                      `json:"game,omitempty"`
	Title      string                      `json:"title,omitempty"`
	GamePort   int                         `json:"game_port,omitempty"`
	AutoStart  bool                        `json:"auto_start,omitempty"`
}

// ParseDeepLink parses lanparty:// URIs as well as LP1-/LPN1- web redirect links.
// Supported forms:
//   - lanparty://launch?minimized=1
//   - lanparty://join/LP1-...  or  lanparty://join?invite=LP1-...
//   - lanparty://join?room=8848&pass=xxx
//   - lanparty://setup/LPN1-...  or  lanparty://setup?code=LPN1-...
//   - lanparty://host?game=Minecraft&port=25565&title=Weekend&room=8848&pass=xxx&auto=1
//   - https://ljyloi.github.io/lanparty/go.html#join=LP1-...  (or #setup=LPN1-...)
func ParseDeepLink(raw string) (DeepLinkAction, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return DeepLinkAction{}, errors.New("empty deep link")
	}

	// Fast-path: raw or wrapped invite / node config token.
	if inv, err := protocol.DecodeInvite(s); err == nil {
		canonical, _ := protocol.EncodeInvite(inv)
		return DeepLinkAction{
			Action:     "join",
			RawURL:     s,
			InviteCode: canonical,
			Invite:     &inv,
			RoomCode:   inv.RoomCode,
			RoomPass:   inv.RoomPass,
			Game:       inv.Game,
			Title:      inv.Title,
			GamePort:   int(inv.GamePort),
		}, nil
	}
	if cfg, err := protocol.DecodeNodeConfig(s); err == nil {
		canonical, _ := protocol.EncodeNodeConfig(cfg)
		return DeepLinkAction{
			Action:     "setup",
			RawURL:     s,
			NodeCode:   canonical,
			NodeConfig: &cfg,
		}, nil
	}

	u, err := url.Parse(s)
	if err != nil {
		return DeepLinkAction{}, err
	}
	if !strings.EqualFold(u.Scheme, "lanparty") {
		return DeepLinkAction{}, errors.New("unsupported URI scheme")
	}

	action := strings.ToLower(strings.TrimSpace(u.Host))
	pathPart := strings.Trim(strings.TrimSpace(u.Path), "/")
	q := u.Query()
	if action == "" && pathPart != "" {
		parts := strings.SplitN(pathPart, "/", 2)
		action = strings.ToLower(parts[0])
		if len(parts) > 1 {
			pathPart = parts[1]
		} else {
			pathPart = ""
		}
	}

	switch action {
	case "", "launch", "open", "show":
		return DeepLinkAction{
			Action:    "launch",
			RawURL:    s,
			Minimized: parseBoolParam(q.Get("minimized")) || parseBoolParam(q.Get("silent")),
		}, nil

	case "join":
		roomCode := strings.TrimSpace(q.Get("room"))
		if roomCode == "" {
			roomCode = strings.TrimSpace(q.Get("code"))
		}
		if roomCode == "" && pathPart != "" && !strings.HasPrefix(pathPart, protocol.InvitePrefix) {
			roomCode = pathPart
		}
		if roomCode == "" {
			return DeepLinkAction{}, errors.New("join link missing invite code or room code")
		}
		return DeepLinkAction{
			Action:   "join",
			RawURL:   s,
			RoomCode: roomCode,
			RoomPass: q.Get("pass"),
		}, nil

	case "host", "create":
		gamePort := 0
		portStr := strings.TrimSpace(q.Get("port"))
		if portStr == "" {
			portStr = strings.TrimSpace(q.Get("game_port"))
		}
		if portStr != "" {
			p, err := strconv.Atoi(portStr)
			if err != nil || p < 0 || p > 65535 {
				return DeepLinkAction{}, errors.New("invalid host game_port")
			}
			gamePort = p
		}
		return DeepLinkAction{
			Action:    "host",
			RawURL:    s,
			Game:      strings.TrimSpace(q.Get("game")),
			Title:     strings.TrimSpace(q.Get("title")),
			RoomCode:  strings.TrimSpace(q.Get("room")),
			RoomPass:  q.Get("pass"),
			GamePort:  gamePort,
			AutoStart: parseBoolParam(q.Get("auto")),
		}, nil

	default:
		return DeepLinkAction{}, errors.New("unsupported lanparty:// action: " + action)
	}
}

func parseBoolParam(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

func extractLaunchDeepLink(args []string) (act *DeepLinkAction, startMinimized bool) {
	for _, arg := range args {
		trimmed := strings.TrimSpace(arg)
		if trimmed == "" {
			continue
		}
		switch strings.ToLower(trimmed) {
		case "--minimized", "-minimized", "--silent", "--tray":
			startMinimized = true
			continue
		}
		if parsed, err := ParseDeepLink(trimmed); err == nil {
			cp := parsed
			if cp.Action == "launch" && cp.Minimized {
				startMinimized = true
			}
			act = &cp
		}
	}
	return act, startMinimized
}

func (a *App) setInitialLaunchArgs(args []string) bool {
	act, startMin := extractLaunchDeepLink(args)
	a.mu.Lock()
	if act != nil {
		a.pendingDeepLink = act
	}
	a.startMinimized = startMin
	a.mu.Unlock()
	return startMin
}

// GetPendingDeepLink marks the frontend WebView ready to receive live app:deeplink events
// and returns (and clears) any deep link queued during cold startup.
func (a *App) GetPendingDeepLink() *DeepLinkAction {
	a.mu.Lock()
	a.frontendReady = true
	act := a.pendingDeepLink
	a.pendingDeepLink = nil
	a.mu.Unlock()
	return act
}

func (a *App) queueDeepLinkIfNotReady(act DeepLinkAction) bool {
	a.mu.Lock()
	ready := a.ctx != nil && a.frontendReady
	if !ready {
		cp := act
		a.pendingDeepLink = &cp
	}
	a.mu.Unlock()
	return ready
}

func (a *App) dispatchDeepLink(act DeepLinkAction) {
	if act.Action == "launch" && act.Minimized {
		return
	}
	a.ShowWindow()
	if act.Action == "launch" {
		return
	}
	if a.queueDeepLinkIfNotReady(act) {
		a.emit("app:deeplink", act)
	}
}

func (a *App) handleSecondInstance(data options.SecondInstanceData) {
	act, startMin := extractLaunchDeepLink(data.Args)
	if act != nil {
		a.dispatchDeepLink(*act)
		return
	}
	if !startMin {
		a.ShowWindow()
	}
}

func (a *App) handleOpenURL(rawURL string) {
	act, err := ParseDeepLink(rawURL)
	if err != nil {
		a.ShowWindow()
		a.emit("agent:log", LogEvent{Tag: "warn", Message: "无法识别外部链接：" + err.Error()})
		return
	}
	a.dispatchDeepLink(act)
}
