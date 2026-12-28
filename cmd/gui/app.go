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
	"github.com/ljyloi/lanparty/internal/agent/shortcut"
	"github.com/ljyloi/lanparty/internal/agent/signaling"
	"github.com/ljyloi/lanparty/internal/agent/stream"
	"github.com/ljyloi/lanparty/internal/agent/transfer"
	"github.com/ljyloi/lanparty/internal/agent/tunnel"
	"github.com/ljyloi/lanparty/internal/version"
	"github.com/ljyloi/lanparty/pkg/protocol"
	wailsruntime "github.com/wailsapp/wails/v2/pkg/runtime"
)

type peerRateSnap struct {
	at      time.Time
	txBytes uint64
	rxBytes uint64
	txBps   float64
	rxBps   float64
}

type App struct {
	ctx                    context.Context
	runCtx                 context.Context
	mu                     sync.Mutex
	sessionGen             uint64
	cancel                 context.CancelFunc
	done                   chan struct{}
	bind                   *netstack.MagicBind
	engine                 tunnel.Engine
	agentSig               *signaling.Client
	shortcutMgr            *shortcut.Manager
	transferMgr            *transfer.Manager
	streamEng              *stream.Engine
	streamBridge           *streamMediaBridge
	streamAllowRelay       bool
	streamUploadBudgetMbps int
	streamHWDecoders       []protocol.StreamCodec
	streamSWDecoders       []protocol.StreamCodec
	shelfHostOnly          bool
	voice                  *voiceSession
	localPeerID            uint64
	localRole              protocol.Role
	topologyMode           protocol.TopologyMode
	topologyRev            uint64
	ownerPeerID            uint64
	hubPeerID              uint64
	hubIP                  string
	roomLocked             bool
	roomVoiceMembers       map[uint64]protocol.VoiceMember
	roomServerMutedPeers   map[uint64]bool
	kickedMessage          string
	roster                 []protocol.RoomMember
	prevStats              map[uint64]peerRateSnap
	status                 SessionStatus
	lastNetCheck           *NetworkResult
	lastNetCheckAt         time.Time
	tray                   *trayController
	closeToTray            bool
	forceQuit              bool
	localCfg               LocalConfig
	configDirOverride      string
	ipcDirOverride         string
	localAPI               *localAPIServer
	pendingDeepLink        *DeepLinkAction
	startMinimized         bool
	frontendReady          bool
	updating               bool
}

type SessionStatus struct {
	Running        bool   `json:"running"`
	Role           string `json:"role,omitempty"`
	RoomCode       string `json:"room_code,omitempty"`
	InviteCode     string `json:"invite_code,omitempty"`
	AssignedIP     string `json:"assigned_ip,omitempty"`
	HostIP         string `json:"host_ip,omitempty"`
	PeerID         string `json:"peer_id,omitempty"`
	TopologyMode   string `json:"topology_mode,omitempty"`
	TopologyRev    uint64 `json:"topology_rev,omitempty"`
	OwnerPeerID    string `json:"owner_peer_id,omitempty"`
	HubPeerID      string `json:"hub_peer_id,omitempty"`
	HubIP          string `json:"hub_ip,omitempty"`
	IsOwner        bool   `json:"is_owner"`
	IsHub          bool   `json:"is_hub"`
	RoomLocked     bool   `json:"room_locked"`
	Game           string `json:"game,omitempty"`
	Title          string `json:"title,omitempty"`
	GamePort       int    `json:"game_port,omitempty"`
	SignalingState string `json:"signaling_state,omitempty"`
	Message        string `json:"message,omitempty"`
	LastError      string `json:"last_error,omitempty"`
}

type PreflightStatus struct {
	Platform    string   `json:"platform"`
	Ready       bool     `json:"ready"`
	IsElevated  bool     `json:"is_elevated"`
	WintunFound bool     `json:"wintun_found"`
	Warnings    []string `json:"warnings"`
}

type MemberView struct {
	PeerID           string  `json:"peer_id"`
	PlayerName       string  `json:"player_name"`
	Role             string  `json:"role"`
	IsOwner          bool    `json:"is_owner"`
	IsHub            bool    `json:"is_hub"`
	VirtualIP        string  `json:"virtual_ip"`
	Online           bool    `json:"online"`
	IsSelf           bool    `json:"is_self"`
	InVoice          bool    `json:"in_voice"`
	VoiceServerMuted bool    `json:"voice_server_muted"`
	NetworkLabel     string  `json:"network_label"`
	NetworkTier      string  `json:"network_tier"`
	PathKind         string  `json:"path_kind"`
	PathTier         string  `json:"path_tier"`
	PathAddr         string  `json:"path_addr,omitempty"`
	PunchStrategy    string  `json:"punch_strategy,omitempty"`
	RTTms            float64 `json:"rtt_ms"`
	HasRTT           bool    `json:"has_rtt"`
	JitterMs         float64 `json:"jitter_ms"`
	HasJitter        bool    `json:"has_jitter"`
	TxBps            float64 `json:"tx_bps"`
	RxBps            float64 `json:"rx_bps"`
	TxBytes          uint64  `json:"tx_bytes"`
	RxBytes          uint64  `json:"rx_bytes"`
	DirectPct        int     `json:"direct_pct"`
}

type PingMemberResult struct {
	TargetIP string  `json:"target_ip"`
	Sent     int     `json:"sent"`
	Received int     `json:"received"`
	LossPct  float64 `json:"loss_pct"`
	MinMs    float64 `json:"min_ms"`
	AvgMs    float64 `json:"avg_ms"`
	MaxMs    float64 `json:"max_ms"`
	JitterMs float64 `json:"jitter_ms"`
}

type SignalingEvent struct {
	Connected bool   `json:"connected"`
	Attempt   int    `json:"attempt"`
	Message   string `json:"message"`
}

type TopologyEvent struct {
	RoomCode    string `json:"room_code"`
	TopologyRev uint64 `json:"topology_rev"`
	Mode        string `json:"mode"`
	OwnerPeerID string `json:"owner_peer_id"`
	HubPeerID   string `json:"hub_peer_id,omitempty"`
	HubIP       string `json:"hub_ip,omitempty"`
	Reason      string `json:"reason,omitempty"`
}

type RoomKickedGUIEvent struct {
	RoomCode string `json:"room_code"`
	ByName   string `json:"by_name,omitempty"`
	Reason   string `json:"reason,omitempty"`
}

type RoomModerationGUIEvent struct {
	RoomCode string `json:"room_code"`
	Locked   bool   `json:"locked"`
	ByName   string `json:"by_name,omitempty"`
	Reason   string `json:"reason,omitempty"`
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
	Topology      string `json:"topology,omitempty"`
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
	Relay            string            `json:"relay"`
	NATType          string            `json:"nat_type,omitempty"`
	PortStride       int               `json:"port_stride,omitempty"`
	NATLabel         string            `json:"nat_label,omitempty"`
	IPv4             MeasurementResult `json:"ipv4"`
	IPv6             MeasurementResult `json:"ipv6"`
	Preference       string            `json:"preference"`
	ProxyTUNDetected bool              `json:"proxy_tun_detected,omitempty"`
	ProxyTUNName     string            `json:"proxy_tun_name,omitempty"`
	ProxyTUNBypassed bool              `json:"proxy_tun_bypassed,omitempty"`
	PhysicalV4If     string            `json:"physical_v4_if,omitempty"`
	PhysicalV6If     string            `json:"physical_v6_if,omitempty"`
}

type SignalingConnectResult struct {
	ServerURL    string                 `json:"server_url"`
	Connected    bool                   `json:"connected"`
	LatencyMs    float64                `json:"latency_ms"`
	Rooms        []protocol.RoomSummary `json:"rooms"`
	RoomsError   string                 `json:"rooms_error,omitempty"`
	Network      *NetworkResult         `json:"network,omitempty"`
	NetworkError string                 `json:"network_error,omitempty"`
	Error        string                 `json:"error,omitempty"`
}

type LogEvent struct {
	Tag     string `json:"tag"`
	Message string `json:"message"`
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
	return &App{
		voice:                  newVoiceSession(),
		tray:                   newTrayController(),
		streamBridge:           newStreamMediaBridge(),
		streamAllowRelay:       true,
		streamUploadBudgetMbps: 12,
	}
}

func (a *App) startup(ctx context.Context) {
	a.mu.Lock()
	a.ctx = ctx
	a.mu.Unlock()
	a.loadLocalConfigFromDisk()
	_ = registerOSProtocolHandler()
	if _, err := a.startLocalAPI(); err != nil {
		a.emit("agent:log", LogEvent{Tag: "warn", Message: "本地插件控制接口启动失败：" + err.Error()})
	}
	if ctx != nil {
		wailsruntime.OnFileDrop(ctx, func(x, y int, paths []string) {
			a.handleNativeFileDrop(x, y, paths)
		})
		if a.tray != nil {
			avail := a.tray.start(trayCallbacks{
				OnShow:       a.ShowWindow,
				OnCopyInvite: a.copyInviteFromTray,
				OnToggleMute: a.toggleVoiceMuteFromTray,
				OnToggleDeaf: a.toggleVoiceDeafenFromTray,
				OnQuit:       a.ForceQuit,
			}, a.currentTrayState())
			a.emit("app:tray-state", map[string]bool{"available": avail})
			a.mu.Lock()
			startedHidden := a.startMinimized
			a.mu.Unlock()
			if startedHidden && !avail {
				a.ShowWindow()
				wailsruntime.WindowMinimise(ctx)
			}
		}
	}
}

func (a *App) currentTrayState() trayState {
	a.mu.Lock()
	st := trayState{
		InRoom:      a.status.Running,
		RoomCode:    a.status.RoomCode,
		Role:        a.status.Role,
		InviteCode:  a.status.InviteCode,
		MemberCount: len(a.roster),
	}
	a.mu.Unlock()
	if a.voice != nil {
		st.InVoice, st.VoiceChannel, st.Muted, st.Deafened = a.voice.trayInfo()
	}
	return st
}

func (a *App) syncTray() {
	if a.tray == nil {
		return
	}
	a.tray.update(a.currentTrayState())
}

func (a *App) copyInviteFromTray() {
	a.mu.Lock()
	ctx := a.ctx
	code := strings.TrimSpace(a.status.InviteCode)
	a.mu.Unlock()
	if ctx == nil || code == "" {
		return
	}
	if err := wailsruntime.ClipboardSetText(ctx, code); err == nil {
		a.emit("agent:log", LogEvent{Tag: "info", Message: "已从系统托盘复制房间邀请口令"})
	}
}

func (a *App) toggleVoiceMuteFromTray() {
	if a.voice == nil {
		return
	}
	inVoice, _, muted, _ := a.voice.trayInfo()
	if !inVoice {
		return
	}
	if a.voice.isServerMuted() {
		a.emit("agent:log", LogEvent{Tag: "voice", Message: "你已被房主禁麦，需等待房主解禁"})
		a.emit("agent:error", map[string]string{
			"code":    "server_muted",
			"message": "你已被房主禁麦，需等待房主解禁",
		})
		return
	}
	a.SetVoiceMuted(!muted)
}

func (a *App) toggleVoiceDeafenFromTray() {
	if a.voice == nil {
		return
	}
	inVoice, _, _, deafened := a.voice.trayInfo()
	if !inVoice {
		return
	}
	a.SetVoiceDeafened(!deafened)
}

// TrayAvailable reports whether the native system tray icon is active on this desktop.
func (a *App) TrayAvailable() bool {
	return a.tray != nil && a.tray.availableNow()
}

// SetCloseToTray configures whether clicking the window close button directly hides to tray.
func (a *App) SetCloseToTray(enabled bool) {
	a.mu.Lock()
	a.closeToTray = enabled
	a.mu.Unlock()
}

// ShowWindow restores the main window from the system tray or taskbar and brings it to front.
func (a *App) ShowWindow() {
	a.mu.Lock()
	ctx := a.ctx
	a.mu.Unlock()
	if ctx != nil {
		wailsruntime.WindowShow(ctx)
		wailsruntime.WindowUnminimise(ctx)
		activatePlatformWindow()
	}
	a.SetStreamWindowVisible(true)
}

// HideToTray hides the main window into the system tray when available, or safely
// falls back to regular taskbar minimization if no tray daemon is running.
func (a *App) HideToTray() bool {
	a.mu.Lock()
	ctx := a.ctx
	a.mu.Unlock()
	a.SetStreamWindowVisible(false)
	if a.TrayAvailable() {
		if ctx != nil {
			wailsruntime.WindowHide(ctx)
		}
		return true
	}
	if ctx != nil {
		wailsruntime.WindowMinimise(ctx)
	}
	return false
}

func (a *App) beforeClose(ctx context.Context) (prevent bool) {
	a.mu.Lock()
	running := a.status.Running
	force := a.forceQuit
	closeToTray := a.closeToTray
	roomCode := a.status.RoomCode
	role := a.status.Role
	isOwner := a.status.IsOwner
	isHub := a.status.IsHub
	topoMode := a.status.TopologyMode
	topoRev := a.status.TopologyRev
	memberCount := 0
	for _, m := range a.roster {
		if m.Online {
			memberCount++
		}
	}
	if memberCount == 0 && running {
		memberCount = len(a.roster)
		if memberCount == 0 {
			memberCount = 1
		}
	}
	a.mu.Unlock()

	if force {
		return false
	}

	trayOK := a.TrayAvailable()
	if closeToTray && trayOK {
		a.SetStreamWindowVisible(false)
		if ctx != nil {
			wailsruntime.WindowHide(ctx)
		}
		return true
	}

	var inVoice bool
	var voiceChan string
	if a.voice != nil {
		inVoice, voiceChan = a.voice.activeChannelInfo()
	}
	activeTransfers := a.activeTransferCount()
	streaming := a.isStreamingActive()

	if !running && !inVoice && activeTransfers == 0 && !streaming {
		return false
	}
	if ctx != nil {
		a.ShowWindow()
		wailsruntime.EventsEmit(ctx, "app:confirm-close", map[string]any{
			"room_code":        roomCode,
			"role":             role,
			"is_owner":         isOwner,
			"is_hub":           isHub,
			"topology_mode":    topoMode,
			"topology_rev":     topoRev,
			"member_count":     memberCount,
			"in_room":          running,
			"in_voice":         inVoice,
			"voice_channel":    voiceChan,
			"active_transfers": activeTransfers,
			"streaming":        streaming,
			"tray_available":   trayOK,
		})
	}
	return true
}

func (a *App) MinimiseWindow() {
	a.mu.Lock()
	ctx := a.ctx
	a.mu.Unlock()
	a.SetStreamWindowVisible(false)
	if ctx != nil {
		wailsruntime.WindowMinimise(ctx)
	}
}

func (a *App) ForceQuit() {
	a.mu.Lock()
	a.forceQuit = true
	ctx := a.ctx
	localAPI := a.localAPI
	a.localAPI = nil
	a.mu.Unlock()
	if localAPI != nil {
		localAPI.close()
	}
	_ = a.LeaveVoiceChannel()
	a.StopAgent()
	if a.tray != nil {
		a.tray.stop()
	}
	if ctx != nil {
		wailsruntime.Quit(ctx)
	}
}

func (a *App) shutdown(context.Context) {
	a.mu.Lock()
	localAPI := a.localAPI
	a.localAPI = nil
	a.mu.Unlock()
	if localAPI != nil {
		localAPI.close()
	}
	if a.tray != nil {
		a.tray.stop()
	}
	_ = a.LeaveVoiceChannel()
	if a.voice != nil {
		a.voice.closeBridge()
	}
	if a.streamBridge != nil {
		a.streamBridge.close()
	}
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

func (a *App) Preflight() PreflightStatus {
	status := checkPreflight()
	if status.Warnings == nil {
		status.Warnings = []string{}
	}
	return status
}

func (a *App) Version() string {
	return version.String()
}

func (a *App) ParseInvite(code string) (protocol.InvitePayload, error) {
	return protocol.DecodeInvite(code)
}

// SetRoomTopology switches the active room between Star (with an optional designated Hub peer)
// and Full Mesh topology without restarting any tunnel. Peer IDs are passed as decimal strings
// to avoid JS 53-bit integer precision loss.
func (a *App) SetRoomTopology(mode string, hubPeerIDStr string) error {
	topoMode := protocol.TopologyMode(strings.ToLower(strings.TrimSpace(mode)))
	if topoMode != protocol.TopologyStar && topoMode != protocol.TopologyMesh {
		return errors.New("拓扑模式必须是 star 或 mesh")
	}
	var hubID uint64
	if s := strings.TrimSpace(hubPeerIDStr); s != "" && topoMode == protocol.TopologyStar {
		parsed, err := strconv.ParseUint(s, 10, 64)
		if err != nil || parsed == 0 {
			return errors.New("无效的转发中心节点 ID")
		}
		hubID = parsed
	}
	a.mu.Lock()
	sig := a.agentSig
	running := a.status.Running
	isOwner := a.status.IsOwner || a.localRole == protocol.RoleHost
	a.mu.Unlock()
	if !running || sig == nil {
		return errors.New("当前未加入房间或信令未连接")
	}
	if !isOwner {
		return errors.New("只有当前房主才能切换房间网络拓扑")
	}
	return sig.SetRoomTopology(topoMode, hubID)
}

// TransferRoomOwner transfers room administrative ownership to another online member.
// The target PeerID is passed as a decimal string to preserve full uint64 precision across JS.
func (a *App) TransferRoomOwner(targetPeerIDStr string) error {
	s := strings.TrimSpace(targetPeerIDStr)
	targetID, err := strconv.ParseUint(s, 10, 64)
	if err != nil || targetID == 0 {
		return errors.New("无效的目标成员 ID")
	}
	a.mu.Lock()
	sig := a.agentSig
	running := a.status.Running
	localID := a.localPeerID
	isOwner := a.status.IsOwner || a.localRole == protocol.RoleHost
	a.mu.Unlock()
	if !running || sig == nil {
		return errors.New("当前未加入房间或信令未连接")
	}
	if !isOwner {
		return errors.New("只有当前房主才能转让房主权限")
	}
	if targetID == localID {
		return errors.New("不能将房主转让给自己")
	}
	return sig.TransferRoomOwner(targetID)
}

// KickRoomMember lets the current room owner immediately remove another member from the room
// (and its room voice channel, shelf, and active stream).
func (a *App) KickRoomMember(targetPeerIDStr string, reason string) error {
	s := strings.TrimSpace(targetPeerIDStr)
	targetID, err := strconv.ParseUint(s, 10, 64)
	if err != nil || targetID == 0 {
		return errors.New("无效的目标成员 ID")
	}
	a.mu.Lock()
	sig := a.agentSig
	running := a.status.Running
	localID := a.localPeerID
	isOwner := a.status.IsOwner || a.localRole == protocol.RoleHost
	a.mu.Unlock()
	if !running || sig == nil {
		return errors.New("当前未加入房间或信令未连接")
	}
	if !isOwner {
		return errors.New("只有当前房主才能移出房间成员")
	}
	if targetID == localID {
		return errors.New("不能将自己移出房间")
	}
	return sig.KickRoomPeer(targetID, strings.TrimSpace(reason))
}

// SetRoomLocked lets the current room owner lock or unlock new guest joins.
func (a *App) SetRoomLocked(locked bool) error {
	a.mu.Lock()
	sig := a.agentSig
	running := a.status.Running
	isOwner := a.status.IsOwner || a.localRole == protocol.RoleHost
	a.mu.Unlock()
	if !running || sig == nil {
		return errors.New("当前未加入房间或信令未连接")
	}
	if !isOwner {
		return errors.New("只有当前房主才能锁定或解锁房间")
	}
	return sig.SetRoomLocked(locked)
}

// SetVoiceMemberMuted lets the current room owner server-mute or unmute a member in the room voice channel.
func (a *App) SetVoiceMemberMuted(targetPeerIDStr string, serverMuted bool) error {
	s := strings.TrimSpace(targetPeerIDStr)
	targetID, err := strconv.ParseUint(s, 10, 64)
	if err != nil || targetID == 0 {
		return errors.New("无效的目标成员 ID")
	}
	a.mu.Lock()
	sig := a.agentSig
	running := a.status.Running
	roomCode := a.status.RoomCode
	localID := a.localPeerID
	isOwner := a.status.IsOwner || a.localRole == protocol.RoleHost
	a.mu.Unlock()
	if !running || sig == nil || roomCode == "" {
		return errors.New("当前未加入房间或信令未连接")
	}
	if !isOwner {
		return errors.New("只有当前房主才能对房间语音成员禁麦/解禁")
	}
	if targetID == localID {
		return errors.New("请使用本地闭麦按钮静音自己")
	}
	return sig.SetVoiceMemberMuted(roomCode, targetID, serverMuted)
}

func (a *App) PingMember(virtualIP string) (PingMemberResult, error) {
	virtualIP = strings.TrimSpace(virtualIP)
	if virtualIP == "" {
		return PingMemberResult{}, errors.New("目标虚拟 IP 不能为空")
	}
	a.mu.Lock()
	eng := a.engine
	a.mu.Unlock()
	if eng == nil {
		return PingMemberResult{}, errors.New("隧道尚未就绪，请先加入或创建房间")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	res, err := eng.PingVirtualIP(ctx, virtualIP, 4, 1200*time.Millisecond)
	if err != nil {
		return PingMemberResult{}, err
	}
	return PingMemberResult{
		TargetIP: res.TargetIP,
		Sent:     res.Sent,
		Received: res.Received,
		LossPct:  res.LossPct,
		MinMs:    float64(res.MinRTT) / float64(time.Millisecond),
		AvgMs:    float64(res.AvgRTT) / float64(time.Millisecond),
		MaxMs:    float64(res.MaxRTT) / float64(time.Millisecond),
		JitterMs: float64(res.Jitter) / float64(time.Millisecond),
	}, nil
}

func (a *App) Members() []MemberView {
	a.mu.Lock()
	bind := a.bind
	localID := a.localPeerID
	localRole := a.localRole
	topoMode := a.topologyMode
	ownerID := a.ownerPeerID
	hubID := a.hubPeerID
	roster := append([]protocol.RoomMember(nil), a.roster...)
	var voiceMembers map[uint64]protocol.VoiceMember
	if len(a.roomVoiceMembers) > 0 {
		voiceMembers = make(map[uint64]protocol.VoiceMember, len(a.roomVoiceMembers))
		for k, v := range a.roomVoiceMembers {
			voiceMembers[k] = v
		}
	}
	var serverMutedPeers map[uint64]bool
	if len(a.roomServerMutedPeers) > 0 {
		serverMutedPeers = make(map[uint64]bool, len(a.roomServerMutedPeers))
		for k, v := range a.roomServerMutedPeers {
			if v {
				serverMutedPeers[k] = true
			}
		}
	}
	a.mu.Unlock()

	var (
		paths      map[uint64]netstack.Candidate
		strategies map[uint64]protocol.PunchStrategy
		stats      map[uint64]netstack.PeerStats
		rates      map[uint64][2]float64
	)
	if bind != nil {
		paths = bind.AllPeerPaths()
		strategies = bind.AllPeerStrategies()
		stats = bind.AllPeerStats()
		rates = a.computePeerRates(stats, time.Now())
	}
	views := buildMemberViewsWithTopology(roster, localID, localRole, topoMode, ownerID, hubID, paths, strategies, stats, rates)
	if len(voiceMembers) > 0 || len(serverMutedPeers) > 0 {
		for i := range views {
			pid, err := strconv.ParseUint(views[i].PeerID, 10, 64)
			if err != nil {
				continue
			}
			if vm, ok := voiceMembers[pid]; ok {
				views[i].InVoice = true
				views[i].VoiceServerMuted = vm.ServerMuted || serverMutedPeers[pid]
			} else if serverMutedPeers[pid] {
				views[i].VoiceServerMuted = true
			}
		}
	}
	return views
}

func (a *App) computePeerRates(stats map[uint64]netstack.PeerStats, now time.Time) map[uint64][2]float64 {
	if len(stats) == 0 {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.prevStats == nil {
		a.prevStats = make(map[uint64]peerRateSnap, len(stats))
	}
	out := make(map[uint64][2]float64, len(stats))
	for pid, st := range stats {
		prev, ok := a.prevStats[pid]
		if !ok {
			a.prevStats[pid] = peerRateSnap{at: now, txBytes: st.TxBytes, rxBytes: st.RxBytes}
			continue
		}
		dt := now.Sub(prev.at).Seconds()
		if dt >= 0.4 {
			var dtx, drx uint64
			if st.TxBytes >= prev.txBytes {
				dtx = st.TxBytes - prev.txBytes
			}
			if st.RxBytes >= prev.rxBytes {
				drx = st.RxBytes - prev.rxBytes
			}
			txBps := float64(dtx) / dt
			rxBps := float64(drx) / dt
			a.prevStats[pid] = peerRateSnap{at: now, txBytes: st.TxBytes, rxBytes: st.RxBytes, txBps: txBps, rxBps: rxBps}
			out[pid] = [2]float64{txBps, rxBps}
		} else {
			out[pid] = [2]float64{prev.txBps, prev.rxBps}
		}
	}
	return out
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

// ConnectSignaling verifies signaling server reachability, loads the current lobby room list,
// and runs dual-stack local network diagnostics in parallel without starting a TUN tunnel.
func (a *App) ConnectSignaling(serverURL, relayAddr, groupSecret string) SignalingConnectResult {
	serverURL = strings.TrimSpace(serverURL)
	if serverURL == "" {
		serverURL = agent.DefaultConfig().ServerURL
	}
	relayAddr = strings.TrimSpace(relayAddr)

	res := SignalingConnectResult{
		ServerURL: serverURL,
		Rooms:     []protocol.RoomSummary{},
	}

	var wg sync.WaitGroup
	var netRes NetworkResult
	var netErr error
	wg.Add(1)
	go func() {
		defer wg.Done()
		netRes, netErr = a.CheckNetwork(serverURL, relayAddr)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	dialStart := time.Now()
	client, err := signaling.Dial(ctx, serverURL)
	if err != nil {
		res.Error = err.Error()
		wg.Wait()
		if netErr == nil {
			cp := netRes
			res.Network = &cp
		} else {
			res.NetworkError = netErr.Error()
		}
		return res
	}
	res.Connected = true
	res.LatencyMs = float64(time.Since(dialStart)) / float64(time.Millisecond)

	rooms, listErr := client.ListRooms(ctx, groupSecret)
	_ = client.Close()
	if listErr != nil {
		res.RoomsError = listErr.Error()
	} else if rooms != nil {
		res.Rooms = rooms
	}

	wg.Wait()
	if netErr != nil {
		res.NetworkError = netErr.Error()
	} else {
		cp := netRes
		res.Network = &cp
	}
	return res
}

func (a *App) CheckNetwork(serverURL, relayAddr string) (NetworkResult, error) {
	cfg := agent.DefaultConfig()
	if strings.TrimSpace(serverURL) != "" {
		cfg.ServerURL = strings.TrimSpace(serverURL)
	}
	cfg.RelayAddr = strings.TrimSpace(relayAddr)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	report, err := agent.CheckNetwork(ctx, cfg)
	if err != nil {
		return NetworkResult{}, err
	}
	result := NetworkResult{
		Relay:            report.Relay,
		NATType:          string(report.IPv4NATType),
		PortStride:       report.IPv4PortStride,
		IPv4:             measurementResult(report.IPv4),
		IPv6:             measurementResult(report.IPv6),
		ProxyTUNDetected: report.ProxyTUNDetected,
		ProxyTUNName:     report.ProxyTUNName,
		ProxyTUNBypassed: report.ProxyTUNBypassed,
		PhysicalV4If:     report.PhysicalV4If,
		PhysicalV6If:     report.PhysicalV6If,
	}
	if report.IPv6.Err != nil && report.LocalGlobalIPv6 != "" {
		result.IPv6.Local = report.LocalGlobalIPv6
		if report.ProxyTUNDetected && report.PhysicalV6If != "" {
			result.IPv6.Result = fmt.Sprintf("中继无 IPv6，已绕过 %s 发现物理网卡 (%s) 公网 IPv6（联机自动走 4-over-6 直连）", report.ProxyTUNName, report.PhysicalV6If)
		} else {
			result.IPv6.Result = "中继无 IPv6，本机已检测到公网 IPv6（联机自动尝试 4-over-6 直连）"
		}
		result.IPv6.Error = ""
	}
	if report.IPv4NATType != protocol.NATUnknown {
		result.NATLabel = netstack.NATTypeLabel(report.IPv4NATType, report.IPv4PortStride)
		if report.IPv4.Err == nil {
			result.IPv4.Result = result.IPv4.Result + " · " + result.NATLabel
		} else if report.IPv4.Observed.IsValid() {
			result.IPv4.Observed = report.IPv4.Observed.String()
			result.IPv4.Result = "中继 IPv4 未响应，已通过 STUN 测得 " + result.NATLabel
			result.IPv4.Error = ""
		}
	}
	switch {
	case report.IPv6.Observed.Addr().Is6():
		switch report.IPv4NATType {
		case protocol.NATPublic:
			result.Preference = "原生 IPv6 + 公网 IPv4 双直连，极佳房主候选"
		case protocol.NATCone:
			result.Preference = "原生 IPv6 + IPv4 Cone NAT，双栈均可直连打洞，非常适合当房主"
		case protocol.NATSymmetricSeq:
			result.Preference = fmt.Sprintf("原生 IPv6 可达 + IPv4 对称 NAT（步长 %+d），IPv6 优先直连，IPv4 支持预测/反对角打洞", report.IPv4PortStride)
		case protocol.NATSymmetricRand:
			result.Preference = "原生 IPv6 可达 + IPv4 随机对称 NAT（IPv6 优先直连，IPv4 支持生日悖论打洞）"
		default:
			result.Preference = "原生 IPv6 UDP 可达（4-over-6 直连），IPv4 NAT 未检出"
		}
	case report.IPv4.Observed.Addr().Is4():
		switch report.IPv4NATType {
		case protocol.NATPublic:
			result.Preference = "公网 IPv4 无 NAT 直连，极佳房主候选"
		case protocol.NATCone:
			result.Preference = "IPv4 Cone NAT 可达，支持常规打洞，适合当房主"
		case protocol.NATSymmetricSeq:
			result.Preference = "IPv4 对称型 NAT（线性步长），建议优先由 IPv6/公网/Cone 玩家当房主，双端对称将启用反对角打洞"
		case protocol.NATSymmetricRand:
			result.Preference = "IPv4 对称型 NAT（随机端口），建议由 IPv6/公网/Cone 玩家当房主（支持生日悖论打洞）"
		default:
			result.Preference = "IPv4 UDP 可达（未测出 NAT 类型，请检查中继 Echo2 或 STUN 连通性）"
		}
		if report.LocalGlobalIPv6 != "" {
			result.Preference += "；本机已检测到公网 IPv6，双栈好友间将自动尝试 4-over-6 直连"
		}
	case report.IPv6.Observed.IsValid():
		result.Preference = "IPv6 经转换到 IPv4 可达，优先级低于原生 IPv4"
	case report.IPv4.Observed.IsValid():
		result.Preference = "IPv4 经转换到 IPv6 可达，优先级低于原生路径"
	default:
		if report.IPv4NATType != protocol.NATUnknown {
			result.Preference = "中继 UDP Echo 超时，但通过 STUN 测得本机 IPv4 为 " + result.NATLabel
			if report.LocalGlobalIPv6 != "" {
				result.Preference += "，且本机具备公网 IPv6"
			}
		} else {
			result.Preference = "没有收到该中继的 UDP Echo，暂不建议当房主"
		}
	}
	if report.ProxyTUNDetected {
		if report.ProxyTUNBypassed {
			result.Preference += fmt.Sprintf("；检测到代理 TUN（%s），直连将自动绑定物理网卡绕过", report.ProxyTUNName)
		} else {
			result.Preference += fmt.Sprintf("；检测到代理 TUN（%s），建议在代理中放行 LANParty 直连", report.ProxyTUNName)
		}
	}
	cp := result
	a.mu.Lock()
	a.lastNetCheck = &cp
	a.lastNetCheckAt = time.Now()
	a.mu.Unlock()
	return result, nil
}

func (a *App) StartAgent(req ConnectRequest) error {
	cfg, err := connectConfig(req)
	if err != nil {
		return err
	}
	inviteCode, _ := protocol.EncodeInvite(protocol.InvitePayload{
		ServerURL:   cfg.ServerURL,
		GroupSecret: cfg.GroupSecret,
		RoomCode:    cfg.RoomCode,
		RoomPass:    cfg.RoomPass,
		RelayAddr:   cfg.RelayAddr,
		Game:        cfg.Game,
		Title:       cfg.Title,
		GamePort:    cfg.GamePort,
	})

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
	a.runCtx = runCtx
	a.cancel = cancel
	a.done = make(chan struct{})
	a.bind = nil
	a.engine = nil
	a.shelfHostOnly = false
	a.localPeerID = 0
	a.localRole = cfg.Role
	a.topologyMode = cfg.Topology
	if a.topologyMode == "" {
		a.topologyMode = protocol.TopologyStar
	}
	a.topologyRev = 0
	a.ownerPeerID = 0
	a.hubPeerID = 0
	a.hubIP = ""
	a.sessionGen++
	myGen := a.sessionGen
	a.roomLocked = false
	a.roomVoiceMembers = nil
	a.roomServerMutedPeers = nil
	a.roster = nil
	a.prevStats = nil
	done := a.done
	a.status = SessionStatus{
		Running:        true,
		Role:           string(cfg.Role),
		RoomCode:       cfg.RoomCode,
		InviteCode:     inviteCode,
		TopologyMode:   string(a.topologyMode),
		Game:           cfg.Game,
		Title:          cfg.Title,
		GamePort:       int(cfg.GamePort),
		SignalingState: "connecting",
		Message:        "正在连接",
	}
	status := a.status
	a.mu.Unlock()
	a.emit("agent:state", status)
	a.emit("agent:members", []MemberView{})

	agentInstance := agent.New(cfg,
		agent.WithBindObserver(func(bind *netstack.MagicBind) {
			a.mu.Lock()
			a.bind = bind
			a.mu.Unlock()
		}),
		agent.WithEngineObserver(func(eng tunnel.Engine) {
			a.mu.Lock()
			a.engine = eng
			a.mu.Unlock()
		}),
		agent.WithSignalingObserver(func(client *signaling.Client) {
			a.mu.Lock()
			a.agentSig = client
			a.mu.Unlock()
			a.handleRoomSignalingReconnected(client)
		}),
		agent.WithShortcutObserver(func(mgr *shortcut.Manager) {
			a.mu.Lock()
			a.shortcutMgr = mgr
			a.mu.Unlock()
			a.emit("shortcut:list", a.ActiveShortcuts())
		}),
		agent.WithTransferObserver(func(mgr *transfer.Manager) {
			a.mu.Lock()
			a.transferMgr = mgr
			a.mu.Unlock()
			a.emit("shelf:sync", a.ListShelf())
			a.emit("transfer:list", a.ActiveTransfers())
		}),
		agent.WithStreamObserver(func(eng *stream.Engine) {
			a.mu.Lock()
			a.streamEng = eng
			allowRelay := a.streamAllowRelay
			budget := a.streamUploadBudgetMbps
			hw := append([]protocol.StreamCodec(nil), a.streamHWDecoders...)
			sw := append([]protocol.StreamCodec(nil), a.streamSWDecoders...)
			a.mu.Unlock()
			if len(hw) > 0 || len(sw) > 0 {
				eng.SetDecoders(hw, sw)
			}
			eng.SetPreferences(allowRelay, budget)
			if a.streamBridge != nil {
				_, _ = a.streamBridge.ensureStarted()
			}
			a.emit("stream:state", toStreamTelemetryView(eng.Snapshot()))
		}),
		agent.WithStreamCallbacks(
			func(snap stream.TelemetrySnapshot) {
				a.emit("stream:state", toStreamTelemetryView(snap))
			},
			func(frame stream.DecodedFrame) {
				if a.streamBridge != nil {
					a.streamBridge.pushFrame(frame)
				}
			},
		),
		agent.WithStreamAudioCallback(func(audio stream.DecodedAudio) {
			if a.streamBridge != nil {
				a.streamBridge.pushAudio(audio)
			}
		}),
		agent.WithOnShortcutChange(func(info shortcut.ShortcutInfo, active bool) {
			a.emit("shortcut:list", a.ActiveShortcuts())
		}),
		agent.WithTransferCallbacks(
			func(view transfer.TransferView) {
				a.emit("transfer:progress", view)
				a.emit("transfer:list", a.ActiveTransfers())
			},
			func(offer protocol.TransferOffer) {
				a.emit("transfer:offer", toTransferOfferView(offer))
				a.emit("transfer:offers", a.PendingTransferOffers())
			},
			func(evt protocol.ShelfSyncEvent) {
				a.mu.Lock()
				a.shelfHostOnly = evt.HostOnly
				a.mu.Unlock()
				a.emit("shelf:sync", ShelfStateView{
					HostOnly: evt.HostOnly,
					Items:    toShelfItemViews(evt.Items),
				})
			},
			func(req protocol.ShelfPullRequest) {
				a.emit("shelf:pull-request", toShelfPullRequestView(req))
			},
		),
		agent.WithVoiceCallbacks(
			a.handleRoomVoiceRoster,
			a.handleRoomVoiceRoute,
			a.handleRoomVoiceKey,
		),
		agent.WithOnVoiceJoined(a.handleRoomVoiceJoined),
		agent.WithOnSignalingError(a.handleRoomSignalingError),
		agent.WithOnRoomClosed(func(roomCode string) {
			a.handleRoomVoiceSurvival(roomCode)
		}),
		agent.WithOnRoomKicked(func(evt protocol.RoomKickedEvent) {
			msg := "你已被房主移出房间"
			if evt.ByName != "" {
				msg = fmt.Sprintf("你已被房主 %s 移出房间", evt.ByName)
			}
			if evt.Reason != "" {
				msg += "：" + evt.Reason
			}
			a.mu.Lock()
			a.kickedMessage = msg
			a.mu.Unlock()
			a.emit("agent:kicked", RoomKickedGUIEvent{
				RoomCode: evt.RoomCode,
				ByName:   evt.ByName,
				Reason:   evt.Reason,
			})
		}),
		agent.WithOnRoomModeration(func(evt protocol.RoomModerationUpdate) {
			a.mu.Lock()
			a.roomLocked = evt.Locked
			a.status.RoomLocked = evt.Locked
			status := a.status
			a.mu.Unlock()
			a.emit("agent:state", status)
			a.emit("room:moderation", RoomModerationGUIEvent{
				RoomCode: evt.RoomCode,
				Locked:   evt.Locked,
				ByName:   evt.ByName,
				Reason:   evt.Reason,
			})
		}),
		agent.WithOnReady(func(resp protocol.RoomJoinedResponse) {
			a.mu.Lock()
			a.localPeerID = resp.PeerID
			a.localRole = resp.Role
			a.roomLocked = resp.Locked
			a.kickedMessage = ""
			if len(resp.Members) > 0 {
				a.roster = append([]protocol.RoomMember(nil), resp.Members...)
			}
			mode := resp.Topology
			if mode == "" {
				mode = protocol.TopologyStar
			}
			ownerID := resp.OwnerPeerID
			if ownerID == 0 {
				for _, m := range resp.Members {
					if m.IsOwner || m.Role == protocol.RoleHost {
						ownerID = m.PeerID
						break
					}
				}
				if ownerID == 0 && resp.Role == protocol.RoleHost {
					ownerID = resp.PeerID
				}
			}
			hubID := resp.HubPeerID
			hubIP := strings.TrimSpace(resp.HubIP)
			if mode == protocol.TopologyMesh {
				hubID = 0
				hubIP = ""
			} else if hubID == 0 {
				hubID = ownerID
			}
			if hubIP == "" && hubID != 0 {
				for _, m := range resp.Members {
					if m.PeerID == hubID {
						hubIP = strings.TrimSpace(m.VirtualIP)
						break
					}
				}
				if hubIP == "" && hubID == resp.PeerID {
					hubIP = resp.AssignedIP
				}
			}
			a.topologyMode = mode
			a.topologyRev = resp.TopologyRev
			a.ownerPeerID = ownerID
			a.hubPeerID = hubID
			a.hubIP = hubIP
			if ownerID != 0 {
				if ownerID == resp.PeerID {
					a.localRole = protocol.RoleHost
				} else {
					a.localRole = protocol.RoleGuest
				}
			}
			a.status.Role = string(a.localRole)
			a.status.AssignedIP = resp.AssignedIP
			a.status.HostIP = hostIPFromRoster(resp.Members, a.localRole, resp.AssignedIP)
			a.status.PeerID = strconv.FormatUint(resp.PeerID, 10)
			a.status.TopologyMode = string(mode)
			a.status.TopologyRev = resp.TopologyRev
			a.status.OwnerPeerID = formatOptionalPeerID(ownerID)
			a.status.HubPeerID = formatOptionalPeerID(hubID)
			a.status.HubIP = hubIP
			a.status.IsOwner = ownerID != 0 && ownerID == resp.PeerID
			a.status.IsHub = mode == protocol.TopologyStar && hubID != 0 && hubID == resp.PeerID
			a.status.RoomLocked = resp.Locked
			a.status.SignalingState = "connected"
			a.status.Message = "已入房，虚拟局域网已启动"
			status := a.status
			a.mu.Unlock()
			a.emit("agent:state", status)
			a.emit("agent:members", a.Members())
		}),
		agent.WithOnTopologyChange(func(evt protocol.RoomTopologyUpdateEvent) {
			a.mu.Lock()
			mode := evt.Mode
			if mode == "" {
				mode = a.topologyMode
			}
			if mode == "" {
				mode = protocol.TopologyStar
			}
			ownerID := evt.OwnerPeerID
			if ownerID == 0 {
				ownerID = a.ownerPeerID
			}
			hubID := evt.HubPeerID
			hubIP := strings.TrimSpace(evt.HubIP)
			if mode == protocol.TopologyMesh {
				hubID = 0
				hubIP = ""
			}
			a.topologyMode = mode
			if evt.TopologyRev > a.topologyRev || evt.Reason == "reconnected" {
				a.topologyRev = evt.TopologyRev
			}
			a.ownerPeerID = ownerID
			a.hubPeerID = hubID
			a.hubIP = hubIP
			if ownerID != 0 && a.localPeerID != 0 {
				if ownerID == a.localPeerID {
					a.localRole = protocol.RoleHost
				} else {
					a.localRole = protocol.RoleGuest
				}
			}
			a.status.Role = string(a.localRole)
			a.status.TopologyMode = string(mode)
			a.status.TopologyRev = a.topologyRev
			a.status.OwnerPeerID = formatOptionalPeerID(ownerID)
			a.status.HubPeerID = formatOptionalPeerID(hubID)
			a.status.HubIP = hubIP
			a.status.IsOwner = ownerID != 0 && ownerID == a.localPeerID
			a.status.IsHub = mode == protocol.TopologyStar && hubID != 0 && hubID == a.localPeerID
			ownerIP := ""
			if ownerID != 0 {
				if ownerID == a.localPeerID && a.status.AssignedIP != "" {
					ownerIP = a.status.AssignedIP
				} else {
					for _, m := range a.roster {
						if m.PeerID == ownerID && m.VirtualIP != "" {
							ownerIP = m.VirtualIP
							break
						}
					}
					if ownerIP == "" {
						for _, p := range evt.Peers {
							if p.PeerID == ownerID && p.VirtualIP != "" {
								ownerIP = p.VirtualIP
								break
							}
						}
					}
				}
			}
			if ownerIP != "" {
				a.status.HostIP = ownerIP
			} else if hostIP := hostIPFromRoster(a.roster, a.localRole, a.status.AssignedIP); hostIP != "" {
				a.status.HostIP = hostIP
			}
			isLiveOwner, isLiveVoiceHub := a.localVoiceRolesLocked()
			status := a.status
			topoEvt := TopologyEvent{
				RoomCode:    evt.RoomCode,
				TopologyRev: a.topologyRev,
				Mode:        string(mode),
				OwnerPeerID: formatOptionalPeerID(ownerID),
				HubPeerID:   formatOptionalPeerID(hubID),
				HubIP:       hubIP,
				Reason:      evt.Reason,
			}
			a.mu.Unlock()
			a.voice.mu.Lock()
			eng := a.voice.engine
			inRoom := a.voice.inGameRoom
			wantVPS := a.voice.settings.RoutePreference == "force_vps"
			a.voice.mu.Unlock()
			if inRoom && eng != nil {
				eng.SetSuppressHostRecovery(!isLiveOwner && !isLiveVoiceHub && wantVPS)
			} else if !isLiveOwner && !isLiveVoiceHub {
				a.mu.Lock()
				a.roomVoiceMembers = nil
				a.roomServerMutedPeers = nil
				a.mu.Unlock()
			}
			a.emit("agent:state", status)
			a.emit("topology:update", topoEvt)
			a.emit("agent:members", a.Members())
		}),
		agent.WithOnRosterChange(func(members []protocol.RoomMember) {
			a.mu.Lock()
			a.roster = append([]protocol.RoomMember(nil), members...)
			prevHostIP := a.status.HostIP
			prevHubIP := a.status.HubIP
			ownerIP := ""
			if a.ownerPeerID != 0 {
				if a.ownerPeerID == a.localPeerID && a.status.AssignedIP != "" {
					ownerIP = a.status.AssignedIP
				} else {
					for _, m := range members {
						if m.PeerID == a.ownerPeerID && m.VirtualIP != "" {
							ownerIP = m.VirtualIP
							break
						}
					}
				}
			}
			if ownerIP != "" {
				a.status.HostIP = ownerIP
			} else if hostIP := hostIPFromRoster(members, a.localRole, a.status.AssignedIP); hostIP != "" {
				a.status.HostIP = hostIP
			}
			if a.topologyMode == protocol.TopologyStar && a.hubPeerID != 0 && a.status.HubIP == "" {
				for _, m := range members {
					if m.PeerID == a.hubPeerID && m.VirtualIP != "" {
						a.hubIP = m.VirtualIP
						a.status.HubIP = m.VirtualIP
						break
					}
				}
			}
			stateChanged := a.status.HostIP != prevHostIP || a.status.HubIP != prevHubIP
			status := a.status
			a.mu.Unlock()
			if stateChanged {
				a.emit("agent:state", status)
			}
			a.emit("agent:members", a.Members())
		}),
		agent.WithOnPathChange(func(evt netstack.PathChangeEvent) {
			a.emit("agent:path", PathEvent{
				PeerID:  strconv.FormatUint(evt.PeerID, 10),
				OldKind: evt.OldKind.String(),
				NewKind: evt.NewKind.String(),
				Addr:    evt.Addr,
				RTTms:   float64(evt.RTT) / float64(time.Millisecond),
			})
			a.emit("agent:members", a.Members())
		}),
		agent.WithOnSignalingState(func(sig agent.SignalingState) {
			a.mu.Lock()
			if sig.Connected {
				a.status.SignalingState = "connected"
				if sig.Attempt > 0 {
					a.status.Message = "已入房，信令已恢复"
				}
			} else {
				a.status.SignalingState = "reconnecting"
				a.status.Message = sig.Message
			}
			status := a.status
			a.mu.Unlock()
			a.emit("agent:state", status)
			if sig.Attempt > 0 {
				a.emit("agent:signaling", SignalingEvent{
					Connected: sig.Connected,
					Attempt:   sig.Attempt,
					Message:   sig.Message,
				})
			}
		}),
		agent.WithOnLog(func(tag, message string) {
			a.emit("agent:log", LogEvent{
				Tag:     tag,
				Message: message,
			})
		}),
	)

	go func() {
		defer close(done)

		telemetryDone := make(chan struct{})
		telemetryExit := make(chan struct{})
		go func() {
			defer close(telemetryExit)
			ticker := time.NewTicker(2 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-telemetryDone:
					return
				case <-runCtx.Done():
					return
				case <-ticker.C:
					a.emit("agent:members", a.Members())
				}
			}
		}()

		runErr := agentInstance.Run(runCtx)
		close(telemetryDone)
		<-telemetryExit

		// Cleanly tear down any in-room voice session that was NOT handed off to standalone survival
		// BEFORE releasing a.cancel/a.done so a newly started room cannot race with exit cleanup.
		if a.voice != nil && a.voice.shouldLeaveOnRoomExit() {
			_ = a.LeaveVoiceChannel()
		}

		a.mu.Lock()
		isCurrent := a.sessionGen == myGen
		var status SessionStatus
		if isCurrent {
			a.runCtx = nil
			a.cancel = nil
			a.done = nil
			a.bind = nil
			a.engine = nil
			a.agentSig = nil
			a.shortcutMgr = nil
			a.transferMgr = nil
			a.streamEng = nil
			a.shelfHostOnly = false
			a.localPeerID = 0
			a.topologyMode = ""
			a.topologyRev = 0
			a.ownerPeerID = 0
			a.hubPeerID = 0
			a.hubIP = ""
			a.roomLocked = false
			a.roomVoiceMembers = nil
			a.roomServerMutedPeers = nil
			kickedMsg := a.kickedMessage
			a.kickedMessage = ""
			a.roster = nil
			a.prevStats = nil
			a.status = SessionStatus{
				Running:        false,
				SignalingState: "disconnected",
			}
			if kickedMsg != "" {
				a.status.LastError = kickedMsg
				a.status.Message = kickedMsg
			} else if runErr != nil && !errors.Is(runErr, context.Canceled) {
				a.status.LastError = runErr.Error()
				a.status.Message = "连接已退出"
			} else {
				a.status.Message = "已断开"
			}
			status = a.status
		}
		a.mu.Unlock()

		if !isCurrent {
			return
		}

		a.emit("agent:members", []MemberView{})
		a.emit("shelf:sync", ShelfStateView{Items: []ShelfItemView{}})
		a.emit("transfer:list", []transfer.TransferView{})
		a.emit("shortcut:list", []ShortcutView{})
		a.emit("stream:state", a.StreamState())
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

// StopAgentAndWait stops the active room session and waits until teardown completes (up to 6s).
func (a *App) StopAgentAndWait() error {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	return a.stopAgentAndWait(ctx)
}

func (a *App) stopAgentAndWait(ctx context.Context) error {
	a.mu.Lock()
	cancel := a.cancel
	done := a.done
	if cancel != nil {
		a.status.Message = "正在断开"
	}
	status := a.status
	a.mu.Unlock()
	if cancel == nil {
		return nil
	}
	cancel()
	a.emit("agent:state", status)
	if done == nil {
		return nil
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func formatOptionalPeerID(id uint64) string {
	if id == 0 {
		return ""
	}
	return strconv.FormatUint(id, 10)
}

func buildMemberViews(
	roster []protocol.RoomMember,
	localPeerID uint64,
	localRole protocol.Role,
	paths map[uint64]netstack.Candidate,
	strategies map[uint64]protocol.PunchStrategy,
	stats map[uint64]netstack.PeerStats,
	rates map[uint64][2]float64,
) []MemberView {
	return buildMemberViewsWithTopology(roster, localPeerID, localRole, protocol.TopologyStar, 0, 0, paths, strategies, stats, rates)
}

func buildMemberViewsWithTopology(
	roster []protocol.RoomMember,
	localPeerID uint64,
	localRole protocol.Role,
	topoMode protocol.TopologyMode,
	ownerPeerID uint64,
	hubPeerID uint64,
	paths map[uint64]netstack.Candidate,
	strategies map[uint64]protocol.PunchStrategy,
	stats map[uint64]netstack.PeerStats,
	rates map[uint64][2]float64,
) []MemberView {
	if topoMode == "" {
		topoMode = protocol.TopologyStar
	}
	views := make([]MemberView, 0, len(roster))
	for _, m := range roster {
		name := m.PlayerName
		if name == "" {
			name = "Player"
		}
		isOwner := (ownerPeerID != 0 && m.PeerID == ownerPeerID) || (ownerPeerID == 0 && (m.IsOwner || m.Role == protocol.RoleHost))
		isHub := false
		if topoMode == protocol.TopologyStar {
			isHub = (hubPeerID != 0 && m.PeerID == hubPeerID) || (hubPeerID == 0 && (m.IsHub || isOwner))
		}
		netLabel, netTier := formatMemberNetwork(m)
		v := MemberView{
			PeerID:       strconv.FormatUint(m.PeerID, 10),
			PlayerName:   name,
			Role:         string(m.Role),
			IsOwner:      isOwner,
			IsHub:        isHub,
			VirtualIP:    m.VirtualIP,
			Online:       m.Online,
			IsSelf:       localPeerID != 0 && m.PeerID == localPeerID,
			NetworkLabel: netLabel,
			NetworkTier:  netTier,
			DirectPct:    -1,
		}
		if strategies != nil && !v.IsSelf {
			v.PunchStrategy = formatPunchStrategy(strategies[m.PeerID])
		}
		if stats != nil && !v.IsSelf {
			if st, ok := stats[m.PeerID]; ok {
				v.TxBytes = st.TxBytes
				v.RxBytes = st.RxBytes
				totalPkts := st.DirectTxPackets + st.RelayTxPackets + st.DirectRxPackets + st.RelayRxPackets
				if totalPkts > 0 {
					directPkts := st.DirectTxPackets + st.DirectRxPackets
					v.DirectPct = int((directPkts * 100) / totalPkts)
				}
			}
		}
		if rates != nil && !v.IsSelf {
			if r, ok := rates[m.PeerID]; ok {
				v.TxBps = r[0]
				v.RxBps = r[1]
			}
		}

		localIsHub := false
		if topoMode == protocol.TopologyStar {
			if hubPeerID != 0 {
				localIsHub = localPeerID != 0 && localPeerID == hubPeerID
			} else {
				localIsHub = localRole == protocol.RoleHost
			}
		}
		isStarSpokePair := topoMode == protocol.TopologyStar && !localIsHub && !isHub
		hubFwdLabel := "经房主转发"
		if hubPeerID != 0 && ownerPeerID != 0 && hubPeerID != ownerPeerID {
			hubFwdLabel = "经中心转发"
		}

		switch {
		case v.IsSelf:
			v.PathKind = "本机"
			v.PathTier = "self"
		case paths != nil:
			if cand, ok := paths[m.PeerID]; ok {
				v.PathKind, v.PathTier = formatPathBadge(cand.Kind)
				if cand.Addr != nil {
					v.PathAddr = cand.Addr.String()
				}
				if cand.RTT > 0 {
					v.RTTms = float64(cand.RTT) / float64(time.Millisecond)
					v.HasRTT = true
				}
				if cand.Jitter > 0 {
					v.JitterMs = float64(cand.Jitter) / float64(time.Millisecond)
					v.HasJitter = true
				}
			} else if isStarSpokePair {
				v.PathKind = hubFwdLabel
				v.PathTier = "hub"
			} else {
				v.PathKind = "协商中"
				v.PathTier = "relay"
			}
		case isStarSpokePair:
			v.PathKind = hubFwdLabel
			v.PathTier = "hub"
		default:
			v.PathKind = "协商中"
			v.PathTier = "relay"
		}
		views = append(views, v)
	}
	return views
}

func formatMemberNetwork(m protocol.RoomMember) (label, tier string) {
	if m.HasIPv6 {
		switch m.NATType {
		case protocol.NATPublic:
			return "IPv6 · 公网 IPv4", "public"
		case protocol.NATCone:
			return "IPv6 · Cone", "good"
		case protocol.NATSymmetricSeq:
			return fmt.Sprintf("IPv6 · 对称 %+d", m.PortStride), "good"
		case protocol.NATSymmetricRand:
			return "IPv6 · 随机对称", "good"
		default:
			if m.HasIPv4 {
				return "IPv6 · IPv4", "good"
			}
			return "仅 IPv6", "good"
		}
	}
	switch m.NATType {
	case protocol.NATPublic:
		return "公网 IPv4", "public"
	case protocol.NATCone:
		return "IPv4 · Cone", "good"
	case protocol.NATSymmetricSeq:
		return fmt.Sprintf("IPv4 · 对称 %+d", m.PortStride), "warn"
	case protocol.NATSymmetricRand:
		return "IPv4 · 随机对称", "hard"
	default:
		if m.HasIPv4 {
			return "IPv4 · 未测 NAT", "muted"
		}
		return "待探测", "muted"
	}
}

func formatPunchStrategy(s protocol.PunchStrategy) string {
	switch s {
	case protocol.PunchPortPredict:
		return "端口预测"
	case protocol.PunchBirthdayOpener, protocol.PunchBirthdayScanner:
		return "生日悖论"
	case protocol.PunchAntiDiagUp, protocol.PunchAntiDiagDown:
		return "反对角"
	default:
		return ""
	}
}

func formatPathBadge(kind netstack.PathKind) (label, tier string) {
	switch kind {
	case netstack.PathLAN:
		return "LAN 直连", "lan"
	case netstack.PathIPv6Direct:
		return "IPv6 直连", "v6"
	case netstack.PathIPv4Direct:
		return "IPv4 打洞", "v4"
	case netstack.PathRelay:
		return "VPS 中继", "relay"
	default:
		return "协商中", "relay"
	}
}

func hostIPFromRoster(members []protocol.RoomMember, localRole protocol.Role, assignedIP string) string {
	for _, m := range members {
		if (m.IsOwner || m.Role == protocol.RoleHost) && m.VirtualIP != "" {
			return m.VirtualIP
		}
	}
	if localRole == protocol.RoleHost && assignedIP != "" {
		return assignedIP
	}
	return "10.10.0.1"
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
	if topo := strings.ToLower(strings.TrimSpace(req.Topology)); topo != "" {
		switch protocol.TopologyMode(topo) {
		case protocol.TopologyStar, protocol.TopologyMesh:
			cfg.Topology = protocol.TopologyMode(topo)
		default:
			return cfg, errors.New("网络拓扑必须是 star 或 mesh")
		}
	}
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

func (a *App) currentMembersSnapshot() []MemberView {
	a.mu.Lock()
	roster := append([]protocol.RoomMember(nil), a.roster...)
	localPeerID := a.localPeerID
	localRole := a.localRole
	topoMode := a.topologyMode
	ownerID := a.ownerPeerID
	hubID := a.hubPeerID
	bind := a.bind
	a.mu.Unlock()
	if len(roster) == 0 {
		return []MemberView{}
	}
	var paths map[uint64]netstack.Candidate
	var strategies map[uint64]protocol.PunchStrategy
	var stats map[uint64]netstack.PeerStats
	if bind != nil {
		paths = bind.AllPeerPaths()
		strategies = bind.AllPeerStrategies()
		stats = bind.AllPeerStats()
	}
	return buildMemberViewsWithTopology(roster, localPeerID, localRole, topoMode, ownerID, hubID, paths, strategies, stats, nil)
}

func (a *App) emit(event string, data any) {
	if event == "agent:state" || event == "agent:members" || event == "voice:state" {
		a.syncTray()
	}
	if event == "agent:state" || event == "agent:members" {
		a.notifyLocalAPISubscribers("status")
	}
	a.mu.Lock()
	ctx := a.ctx
	a.mu.Unlock()
	if ctx == nil {
		return
	}
	wailsruntime.EventsEmit(ctx, event, data)
}
