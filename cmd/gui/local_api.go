package main

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ljyloi/lanparty/internal/version"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

const (
	localAPIProtocolVersion = 1
	localAPIMaxBodyBytes    = 64 << 10 // 64 KiB
	localAPIMaxWaitMs       = 10000
	localAPIMaxSubscribers  = 32
)

// LocalIPCInfo is written atomically to ipc.json (mode 0600) while LANParty GUI runs,
// allowing external game plugins and launchers to discover the local control endpoint.
type LocalIPCInfo struct {
	Version   string `json:"version"`
	Protocol  int    `json:"protocol"`
	PID       int    `json:"pid"`
	BaseURL   string `json:"base_url"`
	Port      int    `json:"port"`
	Token     string `json:"token"`
	StartedAt string `json:"started_at"`
}

// LocalAPIStatus is returned by GET /v1/status and SSE "status" events.
// Note: GroupSecret is intentionally never exposed.
type LocalAPIStatus struct {
	Version        string       `json:"version"`
	Protocol       int          `json:"protocol"`
	Configured     bool         `json:"configured"`
	ServerURL      string       `json:"server_url,omitempty"`
	PlayerName     string       `json:"player_name,omitempty"`
	Running        bool         `json:"running"`
	Role           string       `json:"role,omitempty"`
	RoomCode       string       `json:"room_code,omitempty"`
	InviteCode     string       `json:"invite_code,omitempty"`
	DeepLink       string       `json:"deep_link,omitempty"`
	ShareURL       string       `json:"share_url,omitempty"`
	AssignedIP     string       `json:"assigned_ip,omitempty"`
	HostIP         string       `json:"host_ip,omitempty"`
	PeerID         string       `json:"peer_id,omitempty"`
	TopologyMode   string       `json:"topology_mode,omitempty"`
	HubIP          string       `json:"hub_ip,omitempty"`
	IsOwner        bool         `json:"is_owner"`
	IsHub          bool         `json:"is_hub"`
	Game           string       `json:"game,omitempty"`
	Title          string       `json:"title,omitempty"`
	GamePort       int          `json:"game_port,omitempty"`
	SignalingState string       `json:"signaling_state,omitempty"`
	Message        string       `json:"message,omitempty"`
	LastError      string       `json:"last_error,omitempty"`
	Members        []MemberView `json:"members"`
}

type localHostRoomRequest struct {
	Game          string `json:"game"`
	Title         string `json:"title"`
	GamePort      int    `json:"game_port"`
	RoomCode      string `json:"room_code"`
	RoomPass      string `json:"room_pass"`
	PlayerName    string `json:"player_name"`
	DisableDirect bool   `json:"disable_direct"`
	OwnerPID      int    `json:"owner_pid"`
	WaitReadyMs   *int   `json:"wait_ready_ms"`
}

type localJoinRoomRequest struct {
	InviteCode    string `json:"invite_code"`
	RoomCode      string `json:"room_code"`
	RoomPass      string `json:"room_pass"`
	PlayerName    string `json:"player_name"`
	DisableDirect bool   `json:"disable_direct"`
	OwnerPID      int    `json:"owner_pid"`
	WaitReadyMs   *int   `json:"wait_ready_ms"`
}

type localAPIServer struct {
	app      *App
	ln       net.Listener
	srv      *http.Server
	info     LocalIPCInfo
	ipcPath  string
	mu       sync.Mutex
	subs     map[chan string]struct{}
	stopOnce sync.Once
	closed   chan struct{}
}

func (a *App) ipcDiscoveryFilePath() (string, error) {
	a.mu.Lock()
	override := a.ipcDirOverride
	a.mu.Unlock()
	if override != "" {
		return filepath.Join(override, "ipc.json"), nil
	}
	if runtime.GOOS == "linux" {
		if xdgRuntime := strings.TrimSpace(os.Getenv("XDG_RUNTIME_DIR")); xdgRuntime != "" {
			return filepath.Join(xdgRuntime, "lanparty", "ipc.json"), nil
		}
	}
	dir, err := a.configDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "ipc.json"), nil
}

func (a *App) startLocalAPI() (*localAPIServer, error) {
	tokenBytes := make([]byte, 32)
	if _, err := rand.Read(tokenBytes); err != nil {
		return nil, fmt.Errorf("generate local API token: %w", err)
	}
	token := hex.EncodeToString(tokenBytes)

	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("listen local integration API: %w", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	ipcPath, err := a.ipcDiscoveryFilePath()
	if err != nil {
		_ = ln.Close()
		return nil, err
	}

	s := &localAPIServer{
		app:     a,
		ln:      ln,
		ipcPath: ipcPath,
		subs:    make(map[chan string]struct{}),
		closed:  make(chan struct{}),
		info: LocalIPCInfo{
			Version:   version.String(),
			Protocol:  localAPIProtocolVersion,
			PID:       os.Getpid(),
			BaseURL:   fmt.Sprintf("http://127.0.0.1:%d", port),
			Port:      port,
			Token:     token,
			StartedAt: time.Now().UTC().Format(time.RFC3339),
		},
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/status", s.withAuth(s.handleStatus))
	mux.HandleFunc("/v1/room/host", s.withAuth(s.handleHostRoom))
	mux.HandleFunc("/v1/room/join", s.withAuth(s.handleJoinRoom))
	mux.HandleFunc("/v1/room/leave", s.withAuth(s.handleLeaveRoom))
	mux.HandleFunc("/v1/events", s.withAuth(s.handleEvents))

	s.srv = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	if err := writePrivateJSONAtomic(ipcPath, s.info); err != nil {
		_ = ln.Close()
		return nil, fmt.Errorf("write ipc.json: %w", err)
	}

	go func() {
		_ = s.srv.Serve(ln)
	}()

	a.mu.Lock()
	a.localAPI = s
	a.mu.Unlock()
	return s, nil
}

func (s *localAPIServer) close() {
	if s == nil {
		return
	}
	s.stopOnce.Do(func() {
		close(s.closed)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = s.srv.Shutdown(ctx)
		_ = s.ln.Close()

		// Only remove ipc.json if it still belongs to our PID so a newer instance isn't clobbered.
		if raw, err := os.ReadFile(s.ipcPath); err == nil {
			var cur LocalIPCInfo
			if json.Unmarshal(raw, &cur) == nil && cur.PID == s.info.PID && cur.Port == s.info.Port {
				_ = os.Remove(s.ipcPath)
			}
		}

		s.mu.Lock()
		for ch := range s.subs {
			delete(s.subs, ch)
			close(ch)
		}
		s.mu.Unlock()
	})
}

func (s *localAPIServer) notify(kind string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	for ch := range s.subs {
		select {
		case ch <- kind:
		default:
		}
	}
	s.mu.Unlock()
}

func (a *App) notifyLocalAPISubscribers(kind string) {
	a.mu.Lock()
	api := a.localAPI
	a.mu.Unlock()
	if api != nil {
		api.notify(kind)
	}
}

// LocalAPIDiscoveryPath returns the local ipc.json path (for settings / developer info display).
func (a *App) LocalAPIDiscoveryPath() string {
	a.mu.Lock()
	api := a.localAPI
	a.mu.Unlock()
	if api != nil {
		return api.ipcPath
	}
	p, _ := a.ipcDiscoveryFilePath()
	return p
}

func (s *localAPIServer) withAuth(next http.HandlerFunc) http.HandlerFunc {
	expectedHostIP := fmt.Sprintf("127.0.0.1:%d", s.info.Port)
	expectedHostLocal := fmt.Sprintf("localhost:%d", s.info.Port)

	return func(w http.ResponseWriter, r *http.Request) {
		// 1. Block all browser cross-origin requests (prevents CSRF from websites).
		if strings.TrimSpace(r.Header.Get("Origin")) != "" {
			writeLocalAPIError(w, http.StatusForbidden, "browser cross-origin requests are not allowed")
			return
		}
		// 2. Enforce strict loopback Host header (prevents DNS rebinding).
		host := strings.ToLower(strings.TrimSpace(r.Host))
		if host != expectedHostIP && host != expectedHostLocal {
			writeLocalAPIError(w, http.StatusForbidden, "invalid Host header")
			return
		}
		// 3. Constant-time Bearer token check.
		auth := strings.TrimSpace(r.Header.Get("Authorization"))
		if !strings.HasPrefix(auth, "Bearer ") {
			writeLocalAPIError(w, http.StatusUnauthorized, "missing Bearer token")
			return
		}
		given := strings.TrimSpace(strings.TrimPrefix(auth, "Bearer "))
		if subtle.ConstantTimeCompare([]byte(given), []byte(s.info.Token)) != 1 {
			writeLocalAPIError(w, http.StatusUnauthorized, "invalid Bearer token")
			return
		}

		w.Header().Set("Cache-Control", "no-store")
		next(w, r)
	}
}

func (s *localAPIServer) buildStatusSnapshot() LocalAPIStatus {
	cfg := s.app.GetLocalConfig()
	st := s.app.Status()
	members := s.app.currentMembersSnapshot()
	if members == nil {
		members = []MemberView{}
	}

	out := LocalAPIStatus{
		Version:        version.String(),
		Protocol:       localAPIProtocolVersion,
		Configured:     cfg.ServerURL != "",
		ServerURL:      cfg.ServerURL,
		PlayerName:     cfg.PlayerName,
		Running:        st.Running,
		Role:           st.Role,
		RoomCode:       st.RoomCode,
		InviteCode:     st.InviteCode,
		AssignedIP:     st.AssignedIP,
		HostIP:         st.HostIP,
		PeerID:         st.PeerID,
		TopologyMode:   st.TopologyMode,
		HubIP:          st.HubIP,
		IsOwner:        st.IsOwner,
		IsHub:          st.IsHub,
		Game:           st.Game,
		Title:          st.Title,
		GamePort:       st.GamePort,
		SignalingState: st.SignalingState,
		Message:        st.Message,
		LastError:      st.LastError,
		Members:        members,
	}
	if st.InviteCode != "" {
		links := buildShareLinks("join", st.InviteCode)
		out.DeepLink = links.DeepLink
		out.ShareURL = links.WebLink
	}
	return out
}

func (s *localAPIServer) handleStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeLocalAPIError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	writeLocalAPIJSON(w, http.StatusOK, s.buildStatusSnapshot())
}

func (s *localAPIServer) handleHostRoom(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeLocalAPIError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req localHostRoomRequest
	if err := decodeLocalAPIJSON(r, &req); err != nil {
		writeLocalAPIError(w, http.StatusBadRequest, err.Error())
		return
	}
	if req.GamePort < 0 || req.GamePort > 65535 {
		writeLocalAPIError(w, http.StatusBadRequest, "game_port must be between 0 and 65535")
		return
	}

	cfg := s.app.GetLocalConfig()
	if cfg.ServerURL == "" {
		writeLocalAPIError(w, http.StatusPreconditionFailed, "LANParty 尚未配置信令节点，请先在客户端中完成节点设置")
		return
	}
	if s.app.Status().Running {
		writeLocalAPIError(w, http.StatusConflict, "已有联机房间正在运行，请先退出当前房间")
		return
	}

	roomCode := strings.TrimSpace(req.RoomCode)
	if roomCode == "" {
		generated, err := s.app.GenerateRoomCode()
		if err != nil {
			writeLocalAPIError(w, http.StatusInternalServerError, "生成房间号失败: "+err.Error())
			return
		}
		roomCode = generated
	}
	playerName := strings.TrimSpace(req.PlayerName)
	if playerName == "" {
		playerName = cfg.PlayerName
	}
	if playerName == "" {
		playerName = "Player"
	}

	connectReq := ConnectRequest{
		ServerURL:     cfg.ServerURL,
		RelayAddr:     cfg.RelayAddr,
		GroupSecret:   cfg.GroupSecret,
		RoomCode:      roomCode,
		RoomPass:      req.RoomPass,
		Role:          "host",
		PlayerName:    playerName,
		Game:          strings.TrimSpace(req.Game),
		Title:         strings.TrimSpace(req.Title),
		GamePort:      req.GamePort,
		DisableDirect: req.DisableDirect,
	}

	if err := s.app.StartAgent(connectReq); err != nil {
		writeLocalAPIError(w, http.StatusConflict, err.Error())
		return
	}

	if req.OwnerPID > 0 {
		s.watchOwnerPID(req.OwnerPID, roomCode)
	}

	waitMs := 4000
	if req.WaitReadyMs != nil {
		waitMs = *req.WaitReadyMs
	}
	s.waitForSessionReady(r.Context(), waitMs)
	writeLocalAPIJSON(w, http.StatusOK, s.buildStatusSnapshot())
}

func (s *localAPIServer) handleJoinRoom(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeLocalAPIError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req localJoinRoomRequest
	if err := decodeLocalAPIJSON(r, &req); err != nil {
		writeLocalAPIError(w, http.StatusBadRequest, err.Error())
		return
	}
	if s.app.Status().Running {
		writeLocalAPIError(w, http.StatusConflict, "已有联机房间正在运行，请先退出当前房间")
		return
	}

	cfg := s.app.GetLocalConfig()
	playerName := strings.TrimSpace(req.PlayerName)
	if playerName == "" {
		playerName = cfg.PlayerName
	}
	if playerName == "" {
		playerName = "Player"
	}

	var connectReq ConnectRequest
	if rawInvite := strings.TrimSpace(req.InviteCode); rawInvite != "" {
		inv, err := protocol.DecodeInvite(rawInvite)
		if err != nil {
			writeLocalAPIError(w, http.StatusBadRequest, "无效的邀请口令: "+err.Error())
			return
		}
		roomPass := inv.RoomPass
		if roomPass == "" {
			roomPass = req.RoomPass
		}
		connectReq = ConnectRequest{
			ServerURL:     inv.ServerURL,
			RelayAddr:     inv.RelayAddr,
			GroupSecret:   inv.GroupSecret,
			RoomCode:      inv.RoomCode,
			RoomPass:      roomPass,
			Role:          "guest",
			PlayerName:    playerName,
			Game:          inv.Game,
			Title:         inv.Title,
			GamePort:      int(inv.GamePort),
			DisableDirect: req.DisableDirect,
		}
	} else {
		roomCode := strings.TrimSpace(req.RoomCode)
		if roomCode == "" {
			writeLocalAPIError(w, http.StatusBadRequest, "必须提供 invite_code 或 room_code")
			return
		}
		if cfg.ServerURL == "" {
			writeLocalAPIError(w, http.StatusPreconditionFailed, "LANParty 尚未配置信令节点，请提供完整 invite_code 或先配置节点")
			return
		}
		connectReq = ConnectRequest{
			ServerURL:     cfg.ServerURL,
			RelayAddr:     cfg.RelayAddr,
			GroupSecret:   cfg.GroupSecret,
			RoomCode:      roomCode,
			RoomPass:      req.RoomPass,
			Role:          "guest",
			PlayerName:    playerName,
			DisableDirect: req.DisableDirect,
		}
	}

	if err := s.app.StartAgent(connectReq); err != nil {
		writeLocalAPIError(w, http.StatusConflict, err.Error())
		return
	}

	if req.OwnerPID > 0 {
		s.watchOwnerPID(req.OwnerPID, connectReq.RoomCode)
	}

	waitMs := 4000
	if req.WaitReadyMs != nil {
		waitMs = *req.WaitReadyMs
	}
	s.waitForSessionReady(r.Context(), waitMs)
	writeLocalAPIJSON(w, http.StatusOK, s.buildStatusSnapshot())
}

func (s *localAPIServer) handleLeaveRoom(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeLocalAPIError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if s.app.Status().Running {
		waitCtx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		_ = s.app.stopAgentAndWait(waitCtx)
	}
	writeLocalAPIJSON(w, http.StatusOK, s.buildStatusSnapshot())
}

func (s *localAPIServer) handleEvents(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeLocalAPIError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeLocalAPIError(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}

	ch := make(chan string, 16)
	s.mu.Lock()
	if len(s.subs) >= localAPIMaxSubscribers {
		s.mu.Unlock()
		writeLocalAPIError(w, http.StatusTooManyRequests, "too many active event subscribers")
		return
	}
	s.subs[ch] = struct{}{}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.subs, ch)
		s.mu.Unlock()
	}()

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	writeEvent := func(eventName string, payload any) bool {
		raw, err := json.Marshal(payload)
		if err != nil {
			return true
		}
		if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", eventName, raw); err != nil {
			return false
		}
		flusher.Flush()
		return true
	}

	if !writeEvent("status", s.buildStatusSnapshot()) {
		return
	}

	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-s.closed:
			return
		case _, ok := <-ch:
			if !ok {
				return
			}
			if !writeEvent("status", s.buildStatusSnapshot()) {
				return
			}
		case <-ticker.C:
			if _, err := fmt.Fprint(w, ": ping\n\n"); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

func (s *localAPIServer) waitForSessionReady(ctx context.Context, waitMs int) {
	if waitMs <= 0 {
		return
	}
	if waitMs > localAPIMaxWaitMs {
		waitMs = localAPIMaxWaitMs
	}
	deadline := time.NewTimer(time.Duration(waitMs) * time.Millisecond)
	defer deadline.Stop()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	for {
		st := s.app.Status()
		if !st.Running || st.AssignedIP != "" || st.LastError != "" {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-s.closed:
			return
		case <-deadline.C:
			return
		case <-ticker.C:
		}
	}
}

func (s *localAPIServer) watchOwnerPID(pid int, roomCode string) {
	if pid <= 0 || pid == os.Getpid() {
		return
	}
	s.app.mu.Lock()
	sessionDone := s.app.done
	s.app.mu.Unlock()
	if sessionDone == nil {
		return
	}

	go func() {
		ticker := time.NewTicker(3 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-sessionDone:
				return
			case <-s.closed:
				return
			case <-ticker.C:
				if !isProcessAlive(pid) {
					s.app.mu.Lock()
					sameSession := s.app.done == sessionDone && s.app.status.Running && s.app.status.RoomCode == roomCode
					s.app.mu.Unlock()
					if sameSession {
						s.app.emit("agent:log", LogEvent{
							Tag:     "sys",
							Message: "关联游戏进程 (PID " + strconv.Itoa(pid) + ") 已退出，自动关闭房间 #" + roomCode,
						})
						_ = s.app.StopAgent()
					}
					return
				}
			}
		}
	}()
}

func decodeLocalAPIJSON(r *http.Request, dst any) error {
	defer r.Body.Close()
	body, err := io.ReadAll(io.LimitReader(r.Body, localAPIMaxBodyBytes+1))
	if err != nil {
		return errors.New("read request body failed")
	}
	if len(body) > localAPIMaxBodyBytes {
		return errors.New("request body too large")
	}
	if len(strings.TrimSpace(string(body))) == 0 {
		return nil
	}
	if err := json.Unmarshal(body, dst); err != nil {
		return fmt.Errorf("invalid JSON body: %w", err)
	}
	return nil
}

func writeLocalAPIJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeLocalAPIError(w http.ResponseWriter, status int, msg string) {
	writeLocalAPIJSON(w, status, map[string]string{"error": msg})
}
