package mobile

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ljyloi/lanparty/internal/agent"
	"github.com/ljyloi/lanparty/internal/agent/netstack"
	"github.com/ljyloi/lanparty/internal/agent/signaling"
	"github.com/ljyloi/lanparty/internal/agent/stream"
	"github.com/ljyloi/lanparty/internal/agent/tunnel"
	"github.com/ljyloi/lanparty/internal/version"
	"github.com/ljyloi/lanparty/pkg/protocol"
	"golang.zx2c4.com/wireguard/tun"
)

// Callback is implemented by the mobile host (Android Kotlin VpnService) to open/close
// the OS VPN TUN file descriptor and receive live JSON events.
type Callback interface {
	OpenTunnel(virtualIP string, subnetCIDR string, mtu int32) (int32, error)
	CloseTunnel()
	OnEvent(eventJSON string)
}

// StreamCallback receives live-stream telemetry JSON, decoded video access units
// (Annex-B H.264/HEVC, AV1 OBU, or Stage-1 synthetic JSON), and 48 kHz stereo PCM16 LE audio.
type StreamCallback interface {
	OnStreamState(stateJSON string)
	OnVideoFrame(codec string, isKey bool, frameID int64, timestampUs int64, payload []byte)
	OnAudioPCM(sampleRate int32, channels int32, timestampUs int64, pcm16LE []byte)
}

// sessionConfig is the JSON payload passed into StartSession.
type sessionConfig struct {
	ServerURL     string `json:"server_url"`
	RelayAddr     string `json:"relay_addr"`
	GroupSecret   string `json:"group_secret"`
	RoomCode      string `json:"room_code"`
	RoomPass      string `json:"room_pass"`
	Role          string `json:"role"`
	PlayerName    string `json:"player_name"`
	Game          string `json:"game"`
	Title         string `json:"title"`
	Topology      string `json:"topology,omitempty"`
	DisableDirect bool   `json:"disable_direct"`
	MTU           int    `json:"mtu"`
}

// memberSnapshot represents one room member with live path & bandwidth stats for mobile UI.
type memberSnapshot struct {
	PeerID       string  `json:"peer_id"`
	PlayerName   string  `json:"player_name"`
	Role         string  `json:"role"`
	IsOwner      bool    `json:"is_owner"`
	IsHub        bool    `json:"is_hub"`
	VirtualIP    string  `json:"virtual_ip"`
	Online       bool    `json:"online"`
	IsSelf       bool    `json:"is_self"`
	NetworkLabel string  `json:"network_label"`
	PathKind     string  `json:"path_kind"`
	PathTier     string  `json:"path_tier"`
	PathAddr     string  `json:"path_addr,omitempty"`
	RTTMs        float64 `json:"rtt_ms"`
	HasRTT       bool    `json:"has_rtt"`
	JitterMs     float64 `json:"jitter_ms"`
	TxBps        float64 `json:"tx_bps"`
	RxBps        float64 `json:"rx_bps"`
	DirectPct    int     `json:"direct_pct"`
}

// sessionSnapshot captures the complete live state of a mobile LANParty session.
type sessionSnapshot struct {
	Running        bool             `json:"running"`
	SignalingState string           `json:"signaling_state"`
	RoomCode       string           `json:"room_code"`
	Role           string           `json:"role"`
	TopologyMode   string           `json:"topology_mode,omitempty"`
	TopologyRev    int64            `json:"topology_rev,omitempty"`
	OwnerPeerID    string           `json:"owner_peer_id,omitempty"`
	HubPeerID      string           `json:"hub_peer_id,omitempty"`
	HubIP          string           `json:"hub_ip,omitempty"`
	IsOwner        bool             `json:"is_owner"`
	IsHub          bool             `json:"is_hub"`
	VirtualIP      string           `json:"virtual_ip"`
	HostIP         string           `json:"host_ip"`
	SubnetCIDR     string           `json:"subnet_cidr"`
	MTU            int              `json:"mtu"`
	Message        string           `json:"message"`
	LastError      string           `json:"last_error,omitempty"`
	HostPathKind   string           `json:"host_path_kind"`
	HostPathTier   string           `json:"host_path_tier"`
	HostRTTMs      float64          `json:"host_rtt_ms"`
	HostHasRTT     bool             `json:"host_has_rtt"`
	Members        []memberSnapshot `json:"members"`
}

type peerRateSnap struct {
	at      time.Time
	txBytes uint64
	rxBytes uint64
}

type mobileEvent struct {
	Type     string           `json:"type"`
	Tag      string           `json:"tag,omitempty"`
	Message  string           `json:"message,omitempty"`
	Error    string           `json:"error,omitempty"`
	Snapshot *sessionSnapshot `json:"snapshot,omitempty"`
}

// Session manages one active LANParty agent lifecycle on Android.
type Session struct {
	cb     Callback
	cancel context.CancelFunc
	done   chan struct{}

	mu              sync.Mutex
	running         bool
	signalingState  string
	roomCode        string
	localRole       protocol.Role
	localPeerID     uint64
	topologyMode    protocol.TopologyMode
	topologyRev     uint64
	ownerPeerID     uint64
	hubPeerID       uint64
	hubIP           string
	virtualIP       string
	hostIP          string
	subnetCIDR      string
	mtu             int
	message         string
	lastError       string
	roster          []protocol.RoomMember
	bind            *netstack.MagicBind
	engine          tunnel.Engine
	agentSig        *signaling.Client
	streamEng       *stream.Engine
	streamCB        StreamCallback
	streamStateJSON string
	streamHW        []protocol.StreamCodec
	streamSW        []protocol.StreamCodec
	streamAllowRly  bool
	streamEmitMu    sync.Mutex
	eventEmitMu     sync.Mutex
	prevStats       map[uint64]peerRateSnap
}

// StartSession parses configJSON, connects to the LANParty signaling/relay server,
// opens the Android VpnService TUN via cb.OpenTunnel once an IP is assigned, and runs
// the WireGuard P2P tunnel in the background until Stop() is called.
func StartSession(configJSON string, cb Callback) (*Session, error) {
	return startSessionWithOptions(configJSON, cb, nil)
}

func startSessionWithOptions(configJSON string, cb Callback, customTUN tun.Device) (*Session, error) {
	if cb == nil {
		return nil, errors.New("callback is required")
	}
	var req sessionConfig
	if err := json.Unmarshal([]byte(configJSON), &req); err != nil {
		return nil, fmt.Errorf("invalid config JSON: %w", err)
	}
	req.ServerURL = strings.TrimSpace(req.ServerURL)
	req.RoomCode = strings.TrimSpace(req.RoomCode)
	req.PlayerName = strings.TrimSpace(req.PlayerName)
	if req.ServerURL == "" {
		return nil, errors.New("server_url is required")
	}
	if req.RoomCode == "" {
		return nil, errors.New("room_code is required")
	}
	if req.PlayerName == "" {
		req.PlayerName = "Android"
	}

	role := protocol.RoleGuest
	if strings.EqualFold(strings.TrimSpace(req.Role), string(protocol.RoleHost)) {
		role = protocol.RoleHost
	}
	topo := protocol.TopologyStar
	if strings.EqualFold(strings.TrimSpace(req.Topology), string(protocol.TopologyMesh)) {
		topo = protocol.TopologyMesh
	}

	runCtx, cancel := context.WithCancel(context.Background())
	s := &Session{
		cb:             cb,
		cancel:         cancel,
		done:           make(chan struct{}),
		running:        true,
		signalingState: "connecting",
		roomCode:       req.RoomCode,
		localRole:      role,
		topologyMode:   topo,
		message:        "正在探测网络并连接房间...",
	}

	cfg := agent.Config{
		ServerURL:     req.ServerURL,
		RelayAddr:     strings.TrimSpace(req.RelayAddr),
		GroupSecret:   strings.TrimSpace(req.GroupSecret),
		RoomCode:      req.RoomCode,
		RoomPass:      strings.TrimSpace(req.RoomPass),
		Role:          role,
		PlayerName:    req.PlayerName,
		Game:          strings.TrimSpace(req.Game),
		Title:         strings.TrimSpace(req.Title),
		Topology:      topo,
		AdapterName:   "LANParty",
		MTU:           req.MTU,
		DisableDirect: req.DisableDirect,
	}

	var (
		tunnelOpenedMu sync.Mutex
		tunnelOpened   bool
	)

	opts := []agent.Option{
		agent.WithBindObserver(func(bind *netstack.MagicBind) {
			s.mu.Lock()
			s.bind = bind
			s.mu.Unlock()
		}),
		agent.WithEngineObserver(func(eng tunnel.Engine) {
			s.mu.Lock()
			s.engine = eng
			s.mu.Unlock()
		}),
		agent.WithSignalingObserver(func(sig *signaling.Client) {
			s.mu.Lock()
			s.agentSig = sig
			s.mu.Unlock()
		}),
		agent.WithOnReady(func(resp protocol.RoomJoinedResponse) {
			s.mu.Lock()
			s.localPeerID = resp.PeerID
			s.localRole = resp.Role
			s.virtualIP = resp.AssignedIP
			s.subnetCIDR = resp.SubnetCIDR
			s.mtu = resp.MTU
			s.signalingState = "connected"
			s.roster = append([]protocol.RoomMember(nil), resp.Members...)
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
			}
			if ownerID == 0 && resp.Role == protocol.RoleHost {
				ownerID = resp.PeerID
			}
			hubID := resp.HubPeerID
			hubIP := strings.TrimSpace(resp.HubIP)
			if mode == protocol.TopologyMesh {
				hubID = 0
				hubIP = ""
			} else if hubID == 0 {
				hubID = ownerID
			}
			if mode == protocol.TopologyStar && hubIP == "" && hubID != 0 {
				if hubID == resp.PeerID && resp.AssignedIP != "" {
					hubIP = resp.AssignedIP
				} else {
					for _, m := range resp.Members {
						if m.PeerID == hubID && m.VirtualIP != "" {
							hubIP = m.VirtualIP
							break
						}
					}
				}
			}
			s.topologyMode = mode
			s.topologyRev = resp.TopologyRev
			s.ownerPeerID = ownerID
			s.hubPeerID = hubID
			s.hubIP = hubIP
			if ownerID != 0 {
				if ownerID == resp.PeerID {
					s.localRole = protocol.RoleHost
				} else {
					s.localRole = protocol.RoleGuest
				}
			}
			s.hostIP = findHostIP(resp.Members, resp.Peers, s.localRole, resp.AssignedIP)
			s.message = fmt.Sprintf("已加入房间 %s (%s)", resp.RoomCode, resp.AssignedIP)
			s.mu.Unlock()
			s.emitSnapshotEvent("ready", "")
		}),
		agent.WithOnTopologyChange(func(evt protocol.RoomTopologyUpdateEvent) {
			s.mu.Lock()
			if evt.Mode != "" {
				s.topologyMode = evt.Mode
			}
			if evt.TopologyRev > s.topologyRev || evt.Reason == "reconnected" {
				s.topologyRev = evt.TopologyRev
			}
			if evt.OwnerPeerID != 0 {
				s.ownerPeerID = evt.OwnerPeerID
				if evt.OwnerPeerID == s.localPeerID {
					s.localRole = protocol.RoleHost
				} else {
					s.localRole = protocol.RoleGuest
				}
			}
			if s.topologyMode == protocol.TopologyMesh {
				s.hubPeerID = 0
				s.hubIP = ""
			} else {
				s.hubPeerID = evt.HubPeerID
				s.hubIP = strings.TrimSpace(evt.HubIP)
			}
			ownerIP := ""
			if s.ownerPeerID != 0 {
				if s.ownerPeerID == s.localPeerID && s.virtualIP != "" {
					ownerIP = s.virtualIP
				} else {
					for _, m := range s.roster {
						if m.PeerID == s.ownerPeerID && m.VirtualIP != "" {
							ownerIP = m.VirtualIP
							break
						}
					}
				}
			}
			if ownerIP != "" {
				s.hostIP = ownerIP
			} else if host := findHostIP(s.roster, nil, s.localRole, s.virtualIP); host != "" {
				s.hostIP = host
			}
			s.mu.Unlock()
			s.emitSnapshotEvent("topology", "")
		}),
		agent.WithOnSignalingError(func(ep protocol.ErrorPayload) {
			rawMsg := strings.TrimSpace(ep.Message)
			lowerMsg := strings.ToLower(rawMsg)
			if strings.Contains(lowerMsg, "shortcut") {
				if rawMsg != "" {
					s.emitLog("sys", rawMsg)
				}
				return
			}
			msg := rawMsg
			switch {
			case ep.Code == "upgrade_required":
				msg = "房间内存在旧版本客户端，需全员升级后才能切换拓扑或转让房主"
			case ep.Code == "unsupported_type":
				msg = "当前信令服务端版本较旧，不支持动态拓扑切换或房主转让（请升级服务端至 v0.7.0+）"
			case strings.Contains(lowerMsg, "topology switch cooldown"):
				msg = "拓扑切换过于频繁，请稍候再试"
			case msg == "":
				msg = ep.Code
			}
			if msg != "" {
				s.emitLog("err", msg)
				s.emitSnapshotEvent("error", msg)
			}
		}),
		agent.WithOnRosterChange(func(members []protocol.RoomMember) {
			s.mu.Lock()
			s.roster = append([]protocol.RoomMember(nil), members...)
			ownerIP := ""
			if s.ownerPeerID != 0 {
				if s.ownerPeerID == s.localPeerID && s.virtualIP != "" {
					ownerIP = s.virtualIP
				} else {
					for _, m := range members {
						if m.PeerID == s.ownerPeerID && m.VirtualIP != "" {
							ownerIP = m.VirtualIP
							break
						}
					}
				}
			}
			if ownerIP != "" {
				s.hostIP = ownerIP
			} else if host := findHostIP(members, nil, s.localRole, s.virtualIP); host != "" {
				s.hostIP = host
			}
			if s.topologyMode == protocol.TopologyStar && s.hubPeerID != 0 && s.hubIP == "" {
				for _, m := range members {
					if m.PeerID == s.hubPeerID && m.VirtualIP != "" {
						s.hubIP = m.VirtualIP
						break
					}
				}
			}
			s.mu.Unlock()
			s.emitSnapshotEvent("roster", "")
		}),
		agent.WithOnPathChange(func(evt netstack.PathChangeEvent) {
			kindLabel, _ := formatPathBadge(evt.NewKind)
			msg := fmt.Sprintf("传输路径切换为 %s (%dms)", kindLabel, evt.RTT.Milliseconds())
			s.emitLog("path", msg)
			s.emitSnapshotEvent("path", msg)
		}),
		agent.WithOnSignalingState(func(st agent.SignalingState) {
			s.mu.Lock()
			if st.Connected {
				s.signalingState = "connected"
				if st.Attempt > 0 {
					s.message = "信令已恢复"
				}
			} else {
				s.signalingState = "reconnecting"
				s.message = st.Message
			}
			s.mu.Unlock()
			s.emitSnapshotEvent("signaling", st.Message)
		}),
		agent.WithOnLog(func(tag, message string) {
			s.emitLog(tag, message)
		}),
		agent.WithStreamObserver(func(se *stream.Engine) {
			s.mu.Lock()
			s.streamEng = se
			hw := append([]protocol.StreamCodec(nil), s.streamHW...)
			sw := append([]protocol.StreamCodec(nil), s.streamSW...)
			allowRly := s.streamAllowRly
			s.mu.Unlock()
			if se != nil {
				se.SetPreferences(allowRly, 8)
				if len(hw) > 0 || len(sw) > 0 {
					se.SetDecoders(hw, sw)
				}
				s.emitLatestStreamState()
			}
		}),
		agent.WithStreamCallbacks(
			func(snap stream.TelemetrySnapshot) {
				raw, err := json.Marshal(snap)
				if err != nil {
					return
				}
				s.emitStreamStateJSON(string(raw))
			},
			func(frame stream.DecodedFrame) {
				s.mu.Lock()
				cb := s.streamCB
				s.mu.Unlock()
				if cb == nil || len(frame.Payload) == 0 {
					return
				}
				cp := make([]byte, len(frame.Payload))
				copy(cp, frame.Payload)
				cb.OnVideoFrame(string(frame.Codec), frame.IsKeyframe, int64(frame.FrameID), int64(frame.TimestampUs), cp)
			},
		),
		agent.WithStreamAudioCallback(func(audio stream.DecodedAudio) {
			s.mu.Lock()
			cb := s.streamCB
			s.mu.Unlock()
			if cb == nil || len(audio.PCM) == 0 {
				return
			}
			pcmBytes := make([]byte, len(audio.PCM)*2)
			for i, sample := range audio.PCM {
				binary.LittleEndian.PutUint16(pcmBytes[i*2:i*2+2], uint16(sample))
			}
			sr := audio.SampleRate
			if sr <= 0 {
				sr = stream.StreamAudioSampleRate
			}
			ch := audio.Channels
			if ch <= 0 {
				ch = stream.StreamAudioChannels
			}
			cb.OnAudioPCM(int32(sr), int32(ch), int64(audio.TimestampUs), pcmBytes)
		}),
	}

	if customTUN != nil {
		opts = append(opts, agent.WithCustomTUN(customTUN))
	} else {
		opts = append(opts, agent.WithTUNFactory(func(eCfg tunnel.EngineConfig) (tun.Device, error) {
			if err := runCtx.Err(); err != nil {
				return nil, err
			}
			fd, err := cb.OpenTunnel(eCfg.VirtualIP, eCfg.SubnetCIDR, int32(eCfg.MTU))
			if err != nil {
				return nil, fmt.Errorf("android OpenTunnel failed: %w", err)
			}
			dev, err := newMobileFDTUN(int(fd), "android-tun", eCfg.MTU)
			if err != nil {
				cb.CloseTunnel()
				return nil, err
			}
			tunnelOpenedMu.Lock()
			tunnelOpened = true
			tunnelOpenedMu.Unlock()
			return dev, nil
		}))
	}

	ag := agent.New(cfg, opts...)
	s.emitSnapshotEvent("connecting", s.message)

	go func() {
		defer close(s.done)

		telemetryStop := make(chan struct{})
		telemetryDone := make(chan struct{})
		go func() {
			defer close(telemetryDone)
			ticker := time.NewTicker(2 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-telemetryStop:
					return
				case <-runCtx.Done():
					return
				case <-ticker.C:
					s.emitSnapshotEvent("snapshot", "")
				}
			}
		}()

		runErr := ag.Run(runCtx)
		close(telemetryStop)
		<-telemetryDone

		tunnelOpenedMu.Lock()
		opened := tunnelOpened
		tunnelOpenedMu.Unlock()
		if opened {
			cb.CloseTunnel()
		}

		errMsg := ""
		s.mu.Lock()
		s.running = false
		s.signalingState = "disconnected"
		s.virtualIP = ""
		s.hostIP = ""
		s.subnetCIDR = ""
		s.topologyMode = ""
		s.topologyRev = 0
		s.ownerPeerID = 0
		s.hubPeerID = 0
		s.hubIP = ""
		s.roster = nil
		s.prevStats = nil
		s.bind = nil
		s.engine = nil
		s.agentSig = nil
		s.streamEng = nil
		s.streamStateJSON = ""
		if runErr != nil && !errors.Is(runErr, context.Canceled) {
			errMsg = runErr.Error()
			s.lastError = errMsg
			s.message = "连接已退出"
		} else {
			s.message = "已断开"
		}
		s.mu.Unlock()

		s.emitStreamStateJSON(`{"room_active":false,"mode":"idle"}`)

		s.eventEmitMu.Lock()
		snap := s.snapshot()
		s.emitLocked(mobileEvent{
			Type:     "stopped",
			Message:  snap.Message,
			Error:    errMsg,
			Snapshot: &snap,
		})
		s.eventEmitMu.Unlock()
	}()

	return s, nil
}

// SetRoomTopology switches the active room between Star (with optional hubPeerID string)
// and Full Mesh topology. Only the current Room Owner may call this.
func (s *Session) SetRoomTopology(mode string, hubPeerID string) error {
	if s == nil {
		return errors.New("session is nil")
	}
	topoMode := protocol.TopologyMode(strings.ToLower(strings.TrimSpace(mode)))
	if topoMode != protocol.TopologyStar && topoMode != protocol.TopologyMesh {
		return errors.New("topology mode must be star or mesh")
	}
	var hubID uint64
	if raw := strings.TrimSpace(hubPeerID); raw != "" && topoMode == protocol.TopologyStar {
		parsed, err := strconv.ParseUint(raw, 10, 64)
		if err != nil || parsed == 0 {
			return errors.New("invalid hub peer id")
		}
		hubID = parsed
	}
	s.mu.Lock()
	sig := s.agentSig
	running := s.running
	s.mu.Unlock()
	if !running || sig == nil {
		return errors.New("session not connected")
	}
	return sig.SetRoomTopology(topoMode, hubID)
}

// TransferRoomOwner transfers room administrative ownership to another online member.
func (s *Session) TransferRoomOwner(targetPeerID string) error {
	if s == nil {
		return errors.New("session is nil")
	}
	parsed, err := strconv.ParseUint(strings.TrimSpace(targetPeerID), 10, 64)
	if err != nil || parsed == 0 {
		return errors.New("invalid target peer id")
	}
	s.mu.Lock()
	sig := s.agentSig
	running := s.running
	s.mu.Unlock()
	if !running || sig == nil {
		return errors.New("session not connected")
	}
	return sig.TransferRoomOwner(parsed)
}

// Stop requests graceful shutdown of the active session (non-blocking and idempotent).
func (s *Session) Stop() {
	if s == nil {
		return
	}
	s.cancel()
}

// WaitStopped blocks until the session goroutine has fully exited.
func (s *Session) WaitStopped() {
	if s == nil {
		return
	}
	<-s.done
}

// IsRunning reports whether the session is still active.
func (s *Session) IsRunning() bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	running := s.running
	s.mu.Unlock()
	return running
}

// SnapshotJSON returns the current live session snapshot encoded as JSON.
func (s *Session) SnapshotJSON() string {
	if s == nil {
		return "{}"
	}
	snap := s.snapshot()
	raw, err := json.Marshal(snap)
	if err != nil {
		return "{}"
	}
	return string(raw)
}

func (s *Session) emitStreamStateJSON(stateStr string) {
	s.streamEmitMu.Lock()
	defer s.streamEmitMu.Unlock()
	s.mu.Lock()
	s.streamStateJSON = stateStr
	cb := s.streamCB
	s.mu.Unlock()
	if cb != nil && stateStr != "" {
		cb.OnStreamState(stateStr)
	}
}

func (s *Session) emitLatestStreamState() {
	s.streamEmitMu.Lock()
	defer s.streamEmitMu.Unlock()
	s.mu.Lock()
	se := s.streamEng
	cb := s.streamCB
	stateStr := s.streamStateJSON
	s.mu.Unlock()
	if se != nil {
		if raw, err := json.Marshal(se.Snapshot()); err == nil {
			stateStr = string(raw)
			s.mu.Lock()
			s.streamStateJSON = stateStr
			s.mu.Unlock()
		}
	}
	if cb != nil && stateStr != "" {
		cb.OnStreamState(stateStr)
	}
}

// SetStreamCallback attaches or clears the Android native live-stream viewer callback.
func (s *Session) SetStreamCallback(cb StreamCallback) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.streamCB = cb
	s.mu.Unlock()

	if cb != nil {
		s.emitLatestStreamState()
	}
}

// SetStreamDecoders reports hardware and software video decoder codecs probed from Android MediaCodecList.
// Arguments are comma-separated codec names, e.g. "av1,hevc,h264" and "h264".
func (s *Session) SetStreamDecoders(hwCSV string, swCSV string) {
	if s == nil {
		return
	}
	hw := parseMobileCodecsCSV(hwCSV)
	sw := parseMobileCodecsCSV(swCSV)
	if len(sw) == 0 {
		sw = []protocol.StreamCodec{protocol.StreamCodecH264}
	}
	s.mu.Lock()
	s.streamHW = hw
	s.streamSW = sw
	se := s.streamEng
	s.mu.Unlock()
	if se != nil {
		se.SetDecoders(hw, sw)
	}
}

// WatchStream subscribes to the active room live stream as a P2P viewer.
func (s *Session) WatchStream() error {
	if s == nil {
		return errors.New("session is nil")
	}
	s.mu.Lock()
	se := s.streamEng
	s.mu.Unlock()
	if se == nil {
		return errors.New("直播引擎尚未就绪，请先加入房间")
	}
	return se.Watch()
}

// LeaveStream unsubscribes from the active room live stream.
func (s *Session) LeaveStream() error {
	if s == nil {
		return errors.New("session is nil")
	}
	s.mu.Lock()
	se := s.streamEng
	s.mu.Unlock()
	if se == nil {
		return nil
	}
	return se.LeaveWatch("user_leave")
}

// SetStreamVisible notifies the stream engine when the Android activity moves foreground/background,
// automatically pausing video pull while backgrounded to save battery and bandwidth.
func (s *Session) SetStreamVisible(visible bool) {
	if s == nil {
		return
	}
	s.mu.Lock()
	se := s.streamEng
	s.mu.Unlock()
	if se != nil {
		se.SetWindowVisible(visible)
	}
}

// SetStreamRelayAllowed configures whether this Android device may help relay stream packets to other viewers.
func (s *Session) SetStreamRelayAllowed(allow bool) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.streamAllowRly = allow
	se := s.streamEng
	s.mu.Unlock()
	if se != nil {
		se.SetPreferences(allow, 8)
	}
}

// StreamStateJSON returns the latest live stream TelemetrySnapshot encoded as JSON.
func (s *Session) StreamStateJSON() string {
	if s == nil {
		return `{"room_active":false,"mode":"idle"}`
	}
	s.mu.Lock()
	se := s.streamEng
	cached := s.streamStateJSON
	s.mu.Unlock()
	if se != nil {
		if raw, err := json.Marshal(se.Snapshot()); err == nil {
			return string(raw)
		}
	}
	if cached != "" {
		return cached
	}
	return `{"room_active":false,"mode":"idle"}`
}

func parseMobileCodecsCSV(csv string) []protocol.StreamCodec {
	if strings.TrimSpace(csv) == "" {
		return nil
	}
	parts := strings.Split(csv, ",")
	seen := make(map[protocol.StreamCodec]bool, len(parts))
	out := make([]protocol.StreamCodec, 0, len(parts))
	for _, p := range parts {
		c := protocol.StreamCodec(strings.ToLower(strings.TrimSpace(p)))
		switch c {
		case protocol.StreamCodecAV1, protocol.StreamCodecHEVC, protocol.StreamCodecH264:
			if !seen[c] {
				seen[c] = true
				out = append(out, c)
			}
		}
	}
	return out
}

// PingVirtualIP sends encrypted in-tunnel ICMP Echo probes to targetIP and returns JSON stats.
func (s *Session) PingVirtualIP(targetIP string, count int32) (string, error) {
	if s == nil {
		return "", errors.New("session is nil")
	}
	targetIP = strings.TrimSpace(targetIP)
	if targetIP == "" {
		return "", errors.New("target IP is required")
	}
	if count <= 0 {
		count = 4
	}
	if count > 10 {
		count = 10
	}

	s.mu.Lock()
	eng := s.engine
	s.mu.Unlock()
	if eng == nil {
		return "", errors.New("隧道尚未就绪，请先加入房间")
	}

	timeout := time.Duration(count)*1400*time.Millisecond + time.Second
	if timeout < 6*time.Second {
		timeout = 6 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	res, err := eng.PingVirtualIP(ctx, targetIP, int(count), 1200*time.Millisecond)
	if err != nil {
		return "", err
	}

	out := struct {
		TargetIP string  `json:"target_ip"`
		Sent     int     `json:"sent"`
		Received int     `json:"received"`
		LossPct  float64 `json:"loss_pct"`
		MinMs    float64 `json:"min_ms"`
		AvgMs    float64 `json:"avg_ms"`
		MaxMs    float64 `json:"max_ms"`
		JitterMs float64 `json:"jitter_ms"`
	}{
		TargetIP: res.TargetIP,
		Sent:     res.Sent,
		Received: res.Received,
		LossPct:  res.LossPct,
		MinMs:    float64(res.MinRTT) / float64(time.Millisecond),
		AvgMs:    float64(res.AvgRTT) / float64(time.Millisecond),
		MaxMs:    float64(res.MaxRTT) / float64(time.Millisecond),
		JitterMs: float64(res.Jitter) / float64(time.Millisecond),
	}
	raw, err := json.Marshal(out)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

// ListRoomsJSON fetches the active room list from the signaling server and returns JSON.
func ListRoomsJSON(serverURL string, groupSecret string) (string, error) {
	serverURL = strings.TrimSpace(serverURL)
	if serverURL == "" {
		return "", errors.New("server_url is required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()

	client, err := signaling.Dial(ctx, serverURL)
	if err != nil {
		return "", err
	}
	defer client.Close()

	rooms, err := client.ListRooms(ctx, strings.TrimSpace(groupSecret))
	if err != nil {
		return "", err
	}
	if rooms == nil {
		rooms = []protocol.RoomSummary{}
	}
	raw, err := json.Marshal(rooms)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

// ParseInviteJSON decodes a LANParty invite code ("LP1-..." or "lanparty://join/LP1-...") to JSON.
func ParseInviteJSON(raw string) (string, error) {
	inv, err := protocol.DecodeInvite(raw)
	if err != nil {
		return "", err
	}
	data, err := json.Marshal(inv)
	if err != nil {
		return "", err
	}
	return string(data), nil
}

// Version returns the embedded LANParty Go core version string.
func Version() string {
	return version.String()
}

func (s *Session) emitLocked(evt mobileEvent) {
	raw, err := json.Marshal(evt)
	if err != nil {
		return
	}
	s.cb.OnEvent(string(raw))
}

func (s *Session) emitLog(tag, message string) {
	s.eventEmitMu.Lock()
	defer s.eventEmitMu.Unlock()
	s.emitLocked(mobileEvent{
		Type:    "log",
		Tag:     tag,
		Message: message,
	})
}

func (s *Session) emitSnapshotEvent(evtType, message string) {
	s.eventEmitMu.Lock()
	defer s.eventEmitMu.Unlock()
	snap := s.snapshot()
	s.emitLocked(mobileEvent{
		Type:     evtType,
		Message:  message,
		Snapshot: &snap,
	})
}

func (s *Session) snapshot() sessionSnapshot {
	s.mu.Lock()
	topoMode := s.topologyMode
	if topoMode == "" && s.running {
		topoMode = protocol.TopologyStar
	}
	ownerID := s.ownerPeerID
	hubID := s.hubPeerID
	localID := s.localPeerID
	localRole := s.localRole
	ownerStr := ""
	if ownerID != 0 {
		ownerStr = strconv.FormatUint(ownerID, 10)
	}
	hubStr := ""
	if hubID != 0 && topoMode == protocol.TopologyStar {
		hubStr = strconv.FormatUint(hubID, 10)
	}
	snap := sessionSnapshot{
		Running:        s.running,
		SignalingState: s.signalingState,
		RoomCode:       s.roomCode,
		Role:           string(s.localRole),
		TopologyMode:   string(topoMode),
		TopologyRev:    int64(s.topologyRev),
		OwnerPeerID:    ownerStr,
		HubPeerID:      hubStr,
		HubIP:          s.hubIP,
		IsOwner:        ownerID != 0 && ownerID == localID,
		IsHub:          topoMode == protocol.TopologyStar && hubID != 0 && hubID == localID,
		VirtualIP:      s.virtualIP,
		HostIP:         s.hostIP,
		SubnetCIDR:     s.subnetCIDR,
		MTU:            s.mtu,
		Message:        s.message,
		LastError:      s.lastError,
	}
	bind := s.bind
	roster := append([]protocol.RoomMember(nil), s.roster...)
	s.mu.Unlock()

	var (
		paths map[uint64]netstack.Candidate
		stats map[uint64]netstack.PeerStats
		rates map[uint64][2]float64
	)
	if bind != nil {
		paths = bind.AllPeerPaths()
		stats = bind.AllPeerStats()
		rates = s.computePeerRates(stats, time.Now())
	}

	localIsHub := false
	if topoMode == protocol.TopologyStar {
		if hubID != 0 {
			localIsHub = localID != 0 && localID == hubID
		} else {
			localIsHub = localRole == protocol.RoleHost
		}
	}

	members := make([]memberSnapshot, 0, len(roster))
	var fallbackHostMV *memberSnapshot
	for _, m := range roster {
		name := m.PlayerName
		if name == "" {
			name = "Player"
		}
		isOwner := (ownerID != 0 && m.PeerID == ownerID) || (ownerID == 0 && (m.IsOwner || m.Role == protocol.RoleHost))
		isHub := false
		if topoMode == protocol.TopologyStar {
			isHub = (hubID != 0 && m.PeerID == hubID) || (hubID == 0 && (m.IsHub || isOwner))
		}
		mv := memberSnapshot{
			PeerID:       strconv.FormatUint(m.PeerID, 10),
			PlayerName:   name,
			Role:         string(m.Role),
			IsOwner:      isOwner,
			IsHub:        isHub,
			VirtualIP:    m.VirtualIP,
			Online:       m.Online,
			IsSelf:       localID != 0 && m.PeerID == localID,
			NetworkLabel: formatMemberNetwork(m),
			DirectPct:    -1,
		}
		if stats != nil && !mv.IsSelf {
			if st, ok := stats[m.PeerID]; ok {
				total := st.DirectTxPackets + st.RelayTxPackets + st.DirectRxPackets + st.RelayRxPackets
				if total > 0 {
					direct := st.DirectTxPackets + st.DirectRxPackets
					mv.DirectPct = int((direct * 100) / total)
				}
			}
		}
		if rates != nil && !mv.IsSelf {
			if r, ok := rates[m.PeerID]; ok {
				mv.TxBps = r[0]
				mv.RxBps = r[1]
			}
		}
		isStarSpokePair := topoMode == protocol.TopologyStar && !localIsHub && !isHub
		switch {
		case mv.IsSelf:
			mv.PathKind = "本机"
			mv.PathTier = "self"
		case paths != nil:
			if cand, ok := paths[m.PeerID]; ok {
				mv.PathKind, mv.PathTier = formatPathBadge(cand.Kind)
				if cand.Addr != nil {
					mv.PathAddr = cand.Addr.String()
				}
				if cand.RTT > 0 {
					mv.RTTMs = float64(cand.RTT) / float64(time.Millisecond)
					mv.HasRTT = true
				}
				if cand.Jitter > 0 {
					mv.JitterMs = float64(cand.Jitter) / float64(time.Millisecond)
				}
			} else if isStarSpokePair {
				if hubID != 0 && ownerID != 0 && hubID != ownerID {
					mv.PathKind = "经中心转发"
				} else {
					mv.PathKind = "经房主转发"
				}
				mv.PathTier = "hub"
			} else {
				mv.PathKind = "协商中"
				mv.PathTier = "relay"
			}
		case isStarSpokePair:
			if hubID != 0 && ownerID != 0 && hubID != ownerID {
				mv.PathKind = "经中心转发"
			} else {
				mv.PathKind = "经房主转发"
			}
			mv.PathTier = "hub"
		default:
			mv.PathKind = "协商中"
			mv.PathTier = "relay"
		}

		isPrimaryTarget := (topoMode == protocol.TopologyStar && isHub) || (topoMode == protocol.TopologyMesh && isOwner)
		if isPrimaryTarget && !mv.IsSelf && snap.HostPathKind == "" {
			snap.HostPathKind = mv.PathKind
			snap.HostPathTier = mv.PathTier
			snap.HostRTTMs = mv.RTTMs
			snap.HostHasRTT = mv.HasRTT
		} else if !mv.IsSelf && m.Role == protocol.RoleHost && fallbackHostMV == nil {
			cp := mv
			fallbackHostMV = &cp
		}
		members = append(members, mv)
	}
	if snap.HostPathKind == "" && fallbackHostMV != nil {
		snap.HostPathKind = fallbackHostMV.PathKind
		snap.HostPathTier = fallbackHostMV.PathTier
		snap.HostRTTMs = fallbackHostMV.RTTMs
		snap.HostHasRTT = fallbackHostMV.HasRTT
	}
	snap.Members = members
	return snap
}

func (s *Session) computePeerRates(stats map[uint64]netstack.PeerStats, now time.Time) map[uint64][2]float64 {
	if len(stats) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.prevStats == nil {
		s.prevStats = make(map[uint64]peerRateSnap, len(stats))
	}
	out := make(map[uint64][2]float64, len(stats))
	for pid, st := range stats {
		prev, ok := s.prevStats[pid]
		if !ok {
			s.prevStats[pid] = peerRateSnap{at: now, txBytes: st.TxBytes, rxBytes: st.RxBytes}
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
			out[pid] = [2]float64{float64(dtx) / dt, float64(drx) / dt}
			s.prevStats[pid] = peerRateSnap{at: now, txBytes: st.TxBytes, rxBytes: st.RxBytes}
		}
	}
	return out
}

func findHostIP(members []protocol.RoomMember, peers []protocol.PeerInfo, localRole protocol.Role, localIP string) string {
	if localRole == protocol.RoleHost && localIP != "" {
		return localIP
	}
	for _, m := range members {
		if m.Role == protocol.RoleHost && m.VirtualIP != "" {
			return m.VirtualIP
		}
	}
	for _, p := range peers {
		if p.Role == protocol.RoleHost && p.VirtualIP != "" {
			return p.VirtualIP
		}
	}
	return ""
}

func formatPathBadge(kind netstack.PathKind) (label, tier string) {
	switch kind {
	case netstack.PathLAN:
		return "LAN 直连", "direct"
	case netstack.PathIPv6Direct:
		return "IPv6 直连", "direct"
	case netstack.PathIPv4Direct:
		return "IPv4 P2P 直连", "direct"
	default:
		return "中继转发", "relay"
	}
}

func formatMemberNetwork(m protocol.RoomMember) string {
	if m.HasIPv6 {
		switch m.NATType {
		case protocol.NATPublic:
			return "IPv6 · 公网 IPv4"
		case protocol.NATCone:
			return "IPv6 · Cone"
		case protocol.NATSymmetricSeq:
			return fmt.Sprintf("IPv6 · 对称 %+d", m.PortStride)
		case protocol.NATSymmetricRand:
			return "IPv6 · 随机对称"
		default:
			if m.HasIPv4 {
				return "IPv6 · IPv4"
			}
			return "仅 IPv6"
		}
	}
	switch m.NATType {
	case protocol.NATPublic:
		return "公网 IPv4"
	case protocol.NATCone:
		return "IPv4 · Cone"
	case protocol.NATSymmetricSeq:
		return fmt.Sprintf("IPv4 · 对称 %+d", m.PortStride)
	case protocol.NATSymmetricRand:
		return "IPv4 · 随机对称"
	default:
		if m.HasIPv4 {
			return "IPv4"
		}
		return "待探测"
	}
}
