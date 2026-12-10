package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"math/big"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ljyloi/lanparty/internal/agent"
	"github.com/ljyloi/lanparty/internal/agent/netstack"
	"github.com/ljyloi/lanparty/internal/agent/signaling"
	"github.com/ljyloi/lanparty/pkg/protocol"
	wailsruntime "github.com/wailsapp/wails/v2/pkg/runtime"
)

type App struct {
	ctx    context.Context
	mu     sync.Mutex
	cancel context.CancelFunc
	done   chan struct{}
	status SessionStatus
}

type SessionStatus struct {
	Running    bool   `json:"running"`
	Role       string `json:"role,omitempty"`
	RoomCode   string `json:"room_code,omitempty"`
	AssignedIP string `json:"assigned_ip,omitempty"`
	PeerID     string `json:"peer_id,omitempty"`
	Message    string `json:"message,omitempty"`
	LastError  string `json:"last_error,omitempty"`
}

type ConnectRequest struct {
	ServerURL     string `json:"server_url"`
	RelayAddr     string `json:"relay_addr"`
	GroupSecret   string `json:"group_secret"`
	RoomCode      string `json:"room_code"`
	RoomPass      string `json:"room_pass"`
	Role          string `json:"role"`
	PlayerName    string `json:"player_name"`
	Game          string `json:"game"`
	Title         string `json:"title"`
	GamePort      int    `json:"game_port"`
	DisableDirect bool   `json:"disable_direct"`
}

type MeasurementResult struct {
	Local     string  `json:"local"`
	Observed  string  `json:"observed"`
	RTTms     float64 `json:"rtt_ms"`
	Result    string  `json:"result"`
	Error     string  `json:"error,omitempty"`
	Reachable bool    `json:"reachable"`
}

type NetworkResult struct {
	Relay      string            `json:"relay"`
	IPv4       MeasurementResult `json:"ipv4"`
	IPv6       MeasurementResult `json:"ipv6"`
	Preference string            `json:"preference"`
}

type PathEvent struct {
	PeerID  string  `json:"peer_id"`
	OldKind string  `json:"old_kind"`
	NewKind string  `json:"new_kind"`
	Addr    string  `json:"addr"`
	RTTms   float64 `json:"rtt_ms"`
}

type ExitEvent struct {
	Error string `json:"error,omitempty"`
}

func NewApp() *App {
	return &App{}
}

func (a *App) startup(ctx context.Context) {
	a.mu.Lock()
	a.ctx = ctx
	a.mu.Unlock()
}

func (a *App) shutdown(context.Context) {
	a.mu.Lock()
	cancel := a.cancel
	done := a.done
	a.mu.Unlock()
	if cancel == nil {
		return
	}
	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
	}
}

func (a *App) Status() SessionStatus {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.status
}

func (a *App) GenerateRoomCode() (string, error) {
	n, err := rand.Int(rand.Reader, big.NewInt(9000))
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%04d", n.Int64()+1000), nil
}

func (a *App) ListRooms(serverURL, groupSecret string) ([]protocol.RoomSummary, error) {
	serverURL = strings.TrimSpace(serverURL)
	if serverURL == "" {
		serverURL = agent.DefaultConfig().ServerURL
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client, err := signaling.Dial(ctx, serverURL)
	if err != nil {
		return nil, err
	}
	defer client.Close()
	rooms, err := client.ListRooms(ctx, groupSecret)
	if rooms == nil {
		rooms = []protocol.RoomSummary{}
	}
	return rooms, err
}

func (a *App) CheckNetwork(serverURL, relayAddr string) (NetworkResult, error) {
	cfg := agent.DefaultConfig()
	if strings.TrimSpace(serverURL) != "" {
		cfg.ServerURL = strings.TrimSpace(serverURL)
	}
	cfg.RelayAddr = strings.TrimSpace(relayAddr)
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	report, err := agent.CheckNetwork(ctx, cfg)
	if err != nil {
		return NetworkResult{}, err
	}
	result := NetworkResult{
		Relay: report.Relay,
		IPv4:  measurementResult(report.IPv4),
		IPv6:  measurementResult(report.IPv6),
	}
	switch {
	case report.IPv6.Observed.Addr().Is6():
		result.Preference = "优先选择原生 IPv6 UDP 可达的玩家"
	case report.IPv4.Observed.Addr().Is4():
		result.Preference = "优先选择 IPv4 UDP 可达的玩家"
	case report.IPv6.Observed.IsValid():
		result.Preference = "IPv6 经转换到 IPv4 可达，优先级低于原生 IPv4"
	case report.IPv4.Observed.IsValid():
		result.Preference = "IPv4 经转换到 IPv6 可达，优先级低于原生路径"
	default:
		result.Preference = "没有收到该中继的 UDP Echo，暂不建议当房主"
	}
	return result, nil
}

func (a *App) StartAgent(req ConnectRequest) error {
	cfg, err := connectConfig(req)
	if err != nil {
		return err
	}

	a.mu.Lock()
	if a.cancel != nil {
		a.mu.Unlock()
		return errors.New("已有连接正在进行，请先断开")
	}
	parent := a.ctx
	if parent == nil {
		parent = context.Background()
	}
	runCtx, cancel := context.WithCancel(parent)
	a.cancel = cancel
	a.done = make(chan struct{})
	done := a.done
	a.status = SessionStatus{
		Running:  true,
		Role:     string(cfg.Role),
		RoomCode: cfg.RoomCode,
		Message:  "正在连接",
	}
	status := a.status
	a.mu.Unlock()
	a.emit("agent:state", status)

	agentInstance := agent.New(cfg,
		agent.WithOnReady(func(resp protocol.RoomJoinedResponse) {
			a.mu.Lock()
			a.status.AssignedIP = resp.AssignedIP
			a.status.PeerID = strconv.FormatUint(resp.PeerID, 10)
			a.status.Message = "已入房，虚拟局域网已启动"
			status := a.status
			a.mu.Unlock()
			a.emit("agent:state", status)
		}),
		agent.WithOnPathChange(func(evt netstack.PathChangeEvent) {
			a.emit("agent:path", PathEvent{
				PeerID:  strconv.FormatUint(evt.PeerID, 10),
				OldKind: evt.OldKind.String(),
				NewKind: evt.NewKind.String(),
				Addr:    evt.Addr,
				RTTms:   float64(evt.RTT) / float64(time.Millisecond),
			})
		}),
	)

	go func() {
		defer close(done)
		runErr := agentInstance.Run(runCtx)
		a.mu.Lock()
		a.cancel = nil
		a.done = nil
		a.status.Running = false
		if runErr != nil && !errors.Is(runErr, context.Canceled) {
			a.status.LastError = runErr.Error()
			a.status.Message = "连接已退出"
		} else {
			a.status.Message = "已断开"
		}
		status := a.status
		a.mu.Unlock()
		a.emit("agent:state", status)
		exit := ExitEvent{}
		if runErr != nil && !errors.Is(runErr, context.Canceled) {
			exit.Error = runErr.Error()
		}
		a.emit("agent:exit", exit)
	}()
	return nil
}

func (a *App) StopAgent() error {
	a.mu.Lock()
	cancel := a.cancel
	if cancel != nil {
		a.status.Message = "正在断开"
	}
	status := a.status
	a.mu.Unlock()
	if cancel == nil {
		return errors.New("当前没有正在进行的连接")
	}
	cancel()
	a.emit("agent:state", status)
	return nil
}

func connectConfig(req ConnectRequest) (agent.Config, error) {
	cfg := agent.DefaultConfig()
	if strings.TrimSpace(req.ServerURL) != "" {
		cfg.ServerURL = strings.TrimSpace(req.ServerURL)
	}
	cfg.RelayAddr = strings.TrimSpace(req.RelayAddr)
	cfg.GroupSecret = req.GroupSecret
	cfg.RoomCode = strings.TrimSpace(req.RoomCode)
	cfg.RoomPass = req.RoomPass
	cfg.Role = protocol.Role(strings.ToLower(strings.TrimSpace(req.Role)))
	cfg.PlayerName = strings.TrimSpace(req.PlayerName)
	cfg.Game = strings.TrimSpace(req.Game)
	cfg.Title = strings.TrimSpace(req.Title)
	cfg.DisableDirect = req.DisableDirect
	if cfg.PlayerName == "" {
		cfg.PlayerName = "Player"
	}
	if cfg.RoomCode == "" {
		return cfg, errors.New("房间号不能为空")
	}
	if cfg.Role != protocol.RoleHost && cfg.Role != protocol.RoleGuest {
		return cfg, errors.New("角色必须是 host 或 guest")
	}
	if req.GamePort < 0 || req.GamePort > 65535 {
		return cfg, errors.New("游戏端口必须在 0 到 65535 之间")
	}
	cfg.GamePort = uint16(req.GamePort)
	return cfg, nil
}

func measurementResult(m netstack.UDPMeasurement) MeasurementResult {
	result := MeasurementResult{}
	if m.Local.IsValid() {
		result.Local = m.Local.String()
	} else {
		result.Local = "-"
	}
	if m.Err != nil {
		result.Result = "超时或不可达"
		result.Error = m.Err.Error()
		return result
	}
	result.Observed = m.Observed.String()
	result.RTTms = float64(m.RTT) / float64(time.Millisecond)
	result.Reachable = true
	result.Result = "可达"
	if m.Local.Addr().Is6() && m.Observed.Addr().Is4() {
		result.Result = "经 IPv6 转换到 IPv4"
	} else if m.Local.Addr().Is4() && m.Observed.Addr().Is6() {
		result.Result = "经 IPv4 转换到 IPv6"
	} else if m.Local != m.Observed {
		result.Result = "可达，端点被转换"
	}
	return result
}

func (a *App) emit(event string, data any) {
	a.mu.Lock()
	ctx := a.ctx
	a.mu.Unlock()
	if ctx == nil {
		return
	}
	wailsruntime.EventsEmit(ctx, event, data)
}
