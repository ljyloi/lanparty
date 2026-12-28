package main

import (
	"context"
	"crypto/subtle"
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/ljyloi/lanparty/internal/agent/netstack"
	"github.com/ljyloi/lanparty/internal/agent/signaling"
	"github.com/ljyloi/lanparty/internal/agent/tunnel"
	"github.com/ljyloi/lanparty/internal/agent/voice"
	"github.com/ljyloi/lanparty/pkg/protocol"
	"github.com/ljyloi/lanparty/pkg/roomcrypto"
)

// VoiceJoinRequestGUI is the frontend request to join a lobby or in-room voice channel.
type VoiceJoinRequestGUI struct {
	ServerURL   string `json:"server_url"`
	GroupSecret string `json:"group_secret"`
	ChannelID   string `json:"channel_id"`
	Title       string `json:"title,omitempty"`
	PlayerName  string `json:"player_name"`
}

// VoiceSettingsGUI mirrors voice.Settings with JSON tags for Wails frontend bindings.
type VoiceSettingsGUI struct {
	InputMode       string  `json:"input_mode"`
	VADThreshold    float32 `json:"vad_threshold"`
	PTTHotkey       string  `json:"ptt_hotkey"`
	AECEnabled      bool    `json:"aec_enabled"`
	DenoiseEnabled  bool    `json:"denoise_enabled"`
	DenoiseMode     string  `json:"denoise_mode"`
	AGCEnabled      bool    `json:"agc_enabled"`
	BitrateKbps     int     `json:"bitrate_kbps"`
	RoutePreference string  `json:"route_preference"`
	LoopbackTest    bool    `json:"loopback_test"`
}

// VoiceAudioBridgeInfo provides the authenticated loopback WebSocket URL for 20ms binary PCM streaming.
type VoiceAudioBridgeInfo struct {
	URL            string `json:"url"`
	SampleRate     int    `json:"sample_rate"`
	FrameSamples   int    `json:"frame_samples"`
	PTTSupportedOS bool   `json:"ptt_supported_os"`
}

type voiceSession struct {
	mu sync.Mutex

	sessionGen    uint64
	serverURL     string
	groupSecret   string
	channelID     string
	title         string
	playerName    string
	survivalToken string
	inGameRoom    bool
	surviving     bool

	engine              *voice.VoiceEngine
	previewEngine       *voice.VoiceEngine
	previewCancel       context.CancelFunc
	standalone          *signaling.Client
	cancelLoop          context.CancelFunc
	settings            voice.Settings
	externalDenoiseKind string
	muted               bool
	deafened            bool
	lastBadge           voice.RouteBadge
	lastRoster          []protocol.VoiceMember

	joinWaitChannel string
	joinWaitCh      chan protocol.VoiceJoinedResponse
	joinErrCh       chan error

	bridgeLn        net.Listener
	bridgeSrv       *http.Server
	bridgeURL       string
	bridgeToken     string
	activeAudioConn *websocket.Conn
}

func newVoiceSession() *voiceSession {
	return &voiceSession{
		settings: voice.DefaultSettings(),
	}
}

func (vs *voiceSession) shouldLeaveOnRoomExit() bool {
	vs.mu.Lock()
	defer vs.mu.Unlock()
	return vs.engine != nil && vs.inGameRoom && !vs.surviving
}

func (vs *voiceSession) activeChannelInfo() (bool, string) {
	inVoice, label, _, _ := vs.trayInfo()
	return inVoice, label
}

func (vs *voiceSession) trayInfo() (inVoice bool, label string, muted, deafened bool) {
	vs.mu.Lock()
	eng := vs.engine
	if eng == nil {
		vs.mu.Unlock()
		return false, "", false, false
	}
	label = strings.TrimSpace(vs.title)
	if label == "" {
		label = vs.channelID
	}
	muted = vs.muted
	deafened = vs.deafened
	vs.mu.Unlock()
	if eng.IsServerMuted() {
		muted = true
	}
	return true, label, muted, deafened
}

func (vs *voiceSession) isServerMuted() bool {
	vs.mu.Lock()
	eng := vs.engine
	vs.mu.Unlock()
	return eng != nil && eng.IsServerMuted()
}

func (vs *voiceSession) pttSupportedLocked() bool {
	if vs.engine != nil {
		return vs.engine.HotkeySupported()
	}
	if vs.previewEngine != nil {
		return vs.previewEngine.HotkeySupported()
	}
	return voice.NewHotkeyMonitor(nil).Supported()
}

func normalizeRelayAddr(rawAddr, serverURL string) string {
	rawAddr = strings.TrimSpace(rawAddr)
	if rawAddr == "" || strings.TrimSpace(serverURL) == "" {
		return rawAddr
	}
	u, err := url.Parse(strings.TrimSpace(serverURL))
	if err != nil || u.Hostname() == "" {
		return rawAddr
	}
	host, port, err := net.SplitHostPort(rawAddr)
	if err != nil {
		return rawAddr
	}
	ip := net.ParseIP(host)
	if host == "" || (ip != nil && ip.IsUnspecified()) {
		return net.JoinHostPort(u.Hostname(), port)
	}
	return rawAddr
}

func (vs *voiceSession) ensureAudioBridge() (VoiceAudioBridgeInfo, error) {
	vs.mu.Lock()
	if vs.bridgeURL != "" {
		info := VoiceAudioBridgeInfo{
			URL:            vs.bridgeURL,
			SampleRate:     voice.SampleRate,
			FrameSamples:   voice.FrameSamples,
			PTTSupportedOS: vs.pttSupportedLocked(),
		}
		vs.mu.Unlock()
		return info, nil
	}
	vs.mu.Unlock()

	tok, err := roomcrypto.RandomTokenHex(16)
	if err != nil {
		return VoiceAudioBridgeInfo{}, err
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return VoiceAudioBridgeInfo{}, fmt.Errorf("listen local voice audio bridge: %w", err)
	}

	upgrader := websocket.Upgrader{
		ReadBufferSize:  8192,
		WriteBufferSize: 8192,
		CheckOrigin: func(r *http.Request) bool {
			// Only allow loopback or Wails embedded webview origins (wails:// / http://wails.localhost).
			origin := r.Header.Get("Origin")
			if origin == "" {
				return true
			}
			u, err := url.Parse(origin)
			if err != nil {
				return false
			}
			h := strings.ToLower(u.Hostname())
			return h == "localhost" || h == "127.0.0.1" || h == "wails.localhost" || u.Scheme == "wails"
		},
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/audio", func(w http.ResponseWriter, r *http.Request) {
		if subtle.ConstantTimeCompare([]byte(r.URL.Query().Get("token")), []byte(tok)) != 1 {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		conn.SetReadLimit(64 * 1024)

		// Ensure only a single /audio WebSocket pumps frames at a time so concurrent reconnects
		// never race on PullPlaybackPCM() or leak stale goroutines.
		vs.mu.Lock()
		oldConn := vs.activeAudioConn
		vs.activeAudioConn = conn
		vs.mu.Unlock()
		if oldConn != nil {
			_ = oldConn.Close()
		}

		defer func() {
			_ = conn.Close()
			vs.mu.Lock()
			if vs.activeAudioConn == conn {
				vs.activeAudioConn = nil
			}
			vs.mu.Unlock()
		}()

		done := make(chan struct{})
		defer close(done)

		// Playback pump: pull 20ms mixed Int16 PCM frame from VoiceEngine (or offline preview engine)
		// and push binary frame to WebView.
		go func() {
			ticker := time.NewTicker(voice.FrameDurationMs * time.Millisecond)
			defer ticker.Stop()
			buf := make([]byte, voice.FrameSamples*2)
			for {
				select {
				case <-done:
					return
				case <-ticker.C:
					vs.mu.Lock()
					eng := vs.engine
					if eng == nil {
						eng = vs.previewEngine
					}
					vs.mu.Unlock()
					if eng == nil {
						continue
					}
					pcm := eng.PullPlaybackPCM()
					if len(pcm) == 0 {
						continue
					}
					hasSignal := false
					n := len(pcm)
					if n > voice.FrameSamples {
						n = voice.FrameSamples
					}
					for i := 0; i < n; i++ {
						if pcm[i] != 0 {
							hasSignal = true
						}
						binary.LittleEndian.PutUint16(buf[i*2:i*2+2], uint16(pcm[i]))
					}
					if !hasSignal {
						continue
					}
					_ = conn.SetWriteDeadline(time.Now().Add(200 * time.Millisecond))
					if err := conn.WriteMessage(websocket.BinaryMessage, buf[:n*2]); err != nil {
						// Close conn immediately so the capture ReadMessage loop unblocks cleanly.
						_ = conn.Close()
						return
					}
				}
			}
		}()

		// Capture pump: receive 20ms Int16 PCM frames from WebView mic AudioWorklet/Worker -> VoiceEngine.
		// Supports both raw 1920-byte frames and 1922-byte frames carrying a 2-byte trailer [0xA5, speechHint].
		pcmBuf := make([]int16, voice.FrameSamples)
		for {
			mt, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			if mt != websocket.BinaryMessage || len(data) < 2 {
				continue
			}
			vs.mu.Lock()
			eng := vs.engine
			if eng == nil {
				eng = vs.previewEngine
			}
			vs.mu.Unlock()
			if eng == nil {
				continue
			}
			const rawBytes = voice.FrameSamples * 2
			var speechHint int8
			pcmBytes := data
			if len(data) == rawBytes+2 && data[rawBytes] == 0xA5 {
				speechHint = int8(data[rawBytes+1])
				pcmBytes = data[:rawBytes]
			}
			samples := len(pcmBytes) / 2
			if samples > len(pcmBuf) {
				samples = len(pcmBuf)
			}
			for i := 0; i < samples; i++ {
				pcmBuf[i] = int16(binary.LittleEndian.Uint16(pcmBytes[i*2 : i*2+2]))
			}
			_ = eng.FeedCapturePCMWithHint(pcmBuf[:samples], speechHint)
		}
	})

	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		_ = srv.Serve(ln)
	}()

	bridgeURL := fmt.Sprintf("ws://%s/audio?token=%s", ln.Addr().String(), tok)
	vs.mu.Lock()
	if vs.bridgeURL != "" {
		// Another goroutine raced and created the bridge first; keep the existing one.
		info := VoiceAudioBridgeInfo{
			URL:            vs.bridgeURL,
			SampleRate:     voice.SampleRate,
			FrameSamples:   voice.FrameSamples,
			PTTSupportedOS: vs.pttSupportedLocked(),
		}
		vs.mu.Unlock()
		_ = srv.Close()
		_ = ln.Close()
		return info, nil
	}
	vs.bridgeLn = ln
	vs.bridgeSrv = srv
	vs.bridgeToken = tok
	vs.bridgeURL = bridgeURL
	pttSupported := vs.pttSupportedLocked()
	vs.mu.Unlock()

	return VoiceAudioBridgeInfo{
		URL:            bridgeURL,
		SampleRate:     voice.SampleRate,
		FrameSamples:   voice.FrameSamples,
		PTTSupportedOS: pttSupported,
	}, nil
}

func (vs *voiceSession) closeBridge() {
	vs.mu.Lock()
	srv := vs.bridgeSrv
	ln := vs.bridgeLn
	audioConn := vs.activeAudioConn
	previewEng := vs.previewEngine
	previewCancel := vs.previewCancel
	vs.bridgeSrv = nil
	vs.bridgeLn = nil
	vs.bridgeURL = ""
	vs.activeAudioConn = nil
	vs.previewEngine = nil
	vs.previewCancel = nil
	vs.mu.Unlock()

	if audioConn != nil {
		_ = audioConn.Close()
	}
	if previewCancel != nil {
		previewCancel()
	}
	if previewEng != nil {
		_ = previewEng.Close()
	}
	if srv != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		_ = srv.Shutdown(ctx)
		cancel()
	}
	if ln != nil {
		_ = ln.Close()
	}
}

func (a *App) stopPreviewEngine() {
	a.voice.mu.Lock()
	eng := a.voice.previewEngine
	cancel := a.voice.previewCancel
	a.voice.previewEngine = nil
	a.voice.previewCancel = nil
	a.voice.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if eng != nil {
		_ = eng.Close()
	}
}

func (a *App) isActiveVoiceEngine(eng *voice.VoiceEngine) bool {
	if eng == nil {
		return false
	}
	a.voice.mu.Lock()
	active := a.voice.engine == eng
	a.voice.mu.Unlock()
	return active
}

func (a *App) isActivePreviewEngine(eng *voice.VoiceEngine) bool {
	if eng == nil {
		return false
	}
	a.voice.mu.Lock()
	active := a.voice.previewEngine == eng
	a.voice.mu.Unlock()
	return active
}

func (a *App) ensurePreviewEngine(settings voice.Settings) {
	a.voice.mu.Lock()
	if a.voice.engine != nil {
		// Already connected to a real voice channel; preview engine is not needed.
		a.voice.mu.Unlock()
		return
	}
	if a.voice.previewEngine != nil {
		pe := a.voice.previewEngine
		a.voice.mu.Unlock()
		pe.SetSettings(settings)
		return
	}
	muted := a.voice.muted
	deafened := a.voice.deafened
	extKind := a.voice.externalDenoiseKind
	a.voice.mu.Unlock()

	var eng *voice.VoiceEngine
	var err error
	eng, err = voice.NewEngine(voice.Config{
		Settings: settings,
		OnLevels: func(snap voice.TelemetrySnapshot) {
			if a.isActivePreviewEngine(eng) {
				a.emit("voice:levels", snap)
			}
		},
	})
	if err != nil {
		log.Printf("[voice] start offline loopback preview engine failed: %v", err)
		return
	}
	eng.SetMuted(muted)
	eng.SetDeafened(deafened)
	eng.SetExternalDenoise(extKind)

	a.mu.Lock()
	parent := a.ctx
	a.mu.Unlock()
	if parent == nil {
		parent = context.Background()
	}
	previewCtx, cancel := context.WithCancel(parent)
	if err := eng.Start(previewCtx); err != nil {
		cancel()
		_ = eng.Close()
		return
	}

	a.voice.mu.Lock()
	if a.voice.engine != nil || !a.voice.settings.LoopbackTest || a.voice.previewEngine != nil {
		a.voice.mu.Unlock()
		cancel()
		_ = eng.Close()
		return
	}
	a.voice.previewEngine = eng
	a.voice.previewCancel = cancel
	a.voice.mu.Unlock()
}

// VoiceAudioBridgeURL ensures the local PCM WebSocket bridge is running and returns its URL & audio format.
func (a *App) VoiceAudioBridgeURL() (VoiceAudioBridgeInfo, error) {
	return a.voice.ensureAudioBridge()
}

// ListVoiceChannels fetches available lobby and room voice channels without requiring a game room or TUN.
func (a *App) ListVoiceChannels(serverURL, groupSecret string) ([]protocol.VoiceChannelSummary, error) {
	serverURL = strings.TrimSpace(serverURL)
	if serverURL == "" {
		return nil, errors.New("请先填写信令服务器地址")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	client, err := signaling.Dial(ctx, serverURL)
	if err != nil {
		return nil, err
	}
	defer client.Close()
	return client.ListVoiceChannels(ctx, strings.TrimSpace(groupSecret))
}

// JoinVoiceChannel joins either a pre-game lobby voice channel (zero TUN/admin) or the active room's voice channel.
func (a *App) JoinVoiceChannel(req VoiceJoinRequestGUI) (voice.TelemetrySnapshot, error) {
	channelID := strings.TrimSpace(req.ChannelID)
	if channelID == "" {
		return voice.TelemetrySnapshot{}, errors.New("语音频道 ID 不能为空")
	}
	serverURL := strings.TrimSpace(req.ServerURL)
	groupSecret := strings.TrimSpace(req.GroupSecret)
	playerName := strings.TrimSpace(req.PlayerName)
	if playerName == "" {
		playerName = "Player"
	}

	// Tear down any offline loopback preview or existing voice channel cleanly first.
	a.stopPreviewEngine()
	_ = a.LeaveVoiceChannel()

	// Check if we are currently inside this exact game room with an active signaling client & MagicBind.
	a.mu.Lock()
	inRoomMatch := a.status.Running && a.status.RoomCode == channelID
	roomSig := a.agentSig
	roomBind := a.bind
	roomEngine := a.engine
	roomPeerID := a.localPeerID
	roomRole := a.localRole
	roomVirtIP := strings.TrimSpace(a.status.AssignedIP)
	a.mu.Unlock()

	if inRoomMatch && (roomSig == nil || roomBind == nil) {
		return voice.TelemetrySnapshot{}, errors.New("房间信令正在连接，请稍候重试")
	}

	kp, err := roomcrypto.GenerateKeyPair()
	if err != nil {
		return voice.TelemetrySnapshot{}, err
	}

	a.voice.mu.Lock()
	preGen := a.voice.sessionGen
	settings := a.voice.settings
	muted := a.voice.muted
	deafened := a.voice.deafened
	a.voice.mu.Unlock()

	if inRoomMatch {
		return a.joinInRoomVoice(roomSig, roomBind, roomEngine, roomPeerID, roomRole, roomVirtIP, kp, settings, muted, deafened, serverURL, groupSecret, channelID, req.Title, playerName)
	}
	if serverURL == "" {
		return voice.TelemetrySnapshot{}, errors.New("请先连接信令服务器")
	}
	return a.joinStandaloneVoiceWithToken(serverURL, groupSecret, channelID, req.Title, playerName, "", kp, settings, muted, deafened, false, preGen)
}

func (a *App) joinInRoomVoice(
	roomSig *signaling.Client,
	roomBind *netstack.MagicBind,
	roomEngine tunnel.Engine,
	localPeerID uint64,
	localRole protocol.Role,
	localVirtIP string,
	kp roomcrypto.KeyPair,
	settings voice.Settings,
	muted, deafened bool,
	serverURL, groupSecret, channelID, title, playerName string,
) (voice.TelemetrySnapshot, error) {
	a.stopPreviewEngine()

	// In-room voice routing is synchronized across the room via server VoiceRouteUpdate to avoid
	// split-brain where one peer independently switches to VPS while others stay on Host SFU.
	engSettings := settings
	engSettings.RoutePreference = "auto"

	var (
		hostBindAddr string
		hostVConn    voice.PacketConn
	)
	if opener, ok := roomEngine.(interface {
		OpenVirtualUDP(port uint16) (*tunnel.VirtualUDPConn, error)
	}); ok {
		if vc, vErr := opener.OpenVirtualUDP(0); vErr == nil {
			hostVConn = vc
		} else {
			log.Printf("[voice] open virtual UDP socket failed, falling back to OS UDP: %v", vErr)
		}
	}
	if hostVConn == nil {
		if ip := net.ParseIP(localVirtIP); ip != nil && ip.To4() != nil {
			hostBindAddr = net.JoinHostPort(ip.To4().String(), "0")
		}
	}

	var eng *voice.VoiceEngine
	var err error
	eng, err = voice.NewEngine(voice.Config{
		LocalPeerID:    localPeerID,
		SessionToken:   roomBind.SessionToken(),
		KeyPair:        kp,
		Settings:       engSettings,
		HostBindAddr:   hostBindAddr,
		HostPacketConn: hostVConn,
		TunnelPath: func() netstack.PathKind {
			a.mu.Lock()
			localID := a.localPeerID
			role := a.localRole
			topoMode := a.topologyMode
			hubID := a.hubPeerID
			ownerID := a.ownerPeerID
			b := a.bind
			var voiceHubID uint64
			if topoMode == protocol.TopologyStar && hubID != 0 {
				voiceHubID = hubID
			} else if ownerID != 0 {
				voiceHubID = ownerID
			} else {
				for _, m := range a.roster {
					if m.Role == protocol.RoleHost {
						voiceHubID = m.PeerID
						break
					}
				}
			}
			a.mu.Unlock()
			if (voiceHubID != 0 && voiceHubID == localID) || (voiceHubID == 0 && role == protocol.RoleHost) {
				return netstack.PathLAN
			}
			if b == nil || voiceHubID == 0 {
				return netstack.PathUnknown
			}
			if cand := b.PeerPath(voiceHubID); cand != nil {
				return cand.Kind
			}
			return netstack.PathUnknown
		},
		SendSignaling: func(msgType protocol.MessageType, payload any) error {
			a.mu.Lock()
			sig := a.agentSig
			a.mu.Unlock()
			if sig == nil {
				return errors.New("room signaling unavailable")
			}
			return sig.Send(msgType, payload)
		},
		SendVPS: func(frame []byte) error {
			a.mu.Lock()
			b := a.bind
			a.mu.Unlock()
			if b == nil {
				return errors.New("bind unavailable")
			}
			return b.SendRawToRelay(frame)
		},
		OnRouteChange: func(badge voice.RouteBadge) {
			if a.isActiveVoiceEngine(eng) {
				a.onVoiceRouteBadge(badge)
			}
		},
		OnLevels: func(snap voice.TelemetrySnapshot) {
			if a.isActiveVoiceEngine(eng) {
				a.emit("voice:levels", snap)
			}
		},
	})
	if err != nil {
		if hostVConn != nil {
			_ = hostVConn.Close()
		}
		return voice.TelemetrySnapshot{}, err
	}
	a.mu.Lock()
	initOwner, initVoiceHub := a.localVoiceRolesLocked()
	a.mu.Unlock()
	if !initOwner && !initVoiceHub && settings.RoutePreference == "force_vps" {
		eng.SetSuppressHostRecovery(true)
	}
	eng.SetChannelInfo(channelID, title)
	eng.SetMuted(muted)
	eng.SetDeafened(deafened)
	a.voice.mu.Lock()
	extKind := a.voice.externalDenoiseKind
	a.voice.mu.Unlock()
	eng.SetExternalDenoise(extKind)

	a.mu.Lock()
	parent := a.ctx
	a.mu.Unlock()
	if parent == nil {
		parent = context.Background()
	}
	runCtx, cancel := context.WithCancel(parent)
	if err := eng.Start(runCtx); err != nil {
		cancel()
		_ = eng.Close()
		return voice.TelemetrySnapshot{}, err
	}

	roomBind.SetVoiceHandler(func(kind protocol.PacketKind, src *net.UDPAddr, payload []byte) {
		if a.isActiveVoiceEngine(eng) {
			eng.HandleInboundUDP(kind, src, payload)
		}
	})

	joinRespCh := make(chan protocol.VoiceJoinedResponse, 1)
	joinErrCh := make(chan error, 1)

	a.voice.mu.Lock()
	oldEng := a.voice.engine
	oldStandalone := a.voice.standalone
	oldCancel := a.voice.cancelLoop
	a.voice.sessionGen++
	myGen := a.voice.sessionGen
	a.voice.serverURL = serverURL
	a.voice.groupSecret = groupSecret
	a.voice.channelID = channelID
	a.voice.title = title
	a.voice.playerName = playerName
	a.voice.survivalToken = ""
	a.voice.inGameRoom = true
	a.voice.surviving = false
	a.voice.engine = eng
	a.voice.standalone = nil
	a.voice.cancelLoop = cancel
	a.voice.joinWaitChannel = channelID
	a.voice.joinWaitCh = joinRespCh
	a.voice.joinErrCh = joinErrCh
	a.voice.mu.Unlock()

	if oldStandalone != nil {
		_ = oldStandalone.Close()
	}
	if oldCancel != nil {
		oldCancel()
	}
	if oldEng != nil {
		_ = oldEng.Close()
	}

	clearWaiters := func() {
		a.voice.mu.Lock()
		if a.voice.joinWaitCh == joinRespCh {
			a.voice.joinWaitCh = nil
			a.voice.joinErrCh = nil
			a.voice.joinWaitChannel = ""
		}
		a.voice.mu.Unlock()
	}
	defer clearWaiters()

	// Send voice_join over the room's active signaling connection and wait for voice_joined or error.
	if err := roomSig.Send(protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{
		ChannelID:    channelID,
		Title:        title,
		GroupSecret:  groupSecret,
		PlayerName:   playerName,
		VoicePubKey:  kp.PublicKeyBase64(),
		Muted:        muted,
		Deafened:     deafened,
		SupportsOpus: true,
	}); err != nil {
		clearWaiters()
		_ = a.leaveVoiceIfGen(myGen)
		return voice.TelemetrySnapshot{}, err
	}

	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()

	select {
	case <-joinRespCh:
		// If a non-owner / non-voice-hub member explicitly prefers VPS relay, keep the server's
		// degraded hint refreshed before its 30s TTL expires. Launch the ticker unconditionally so
		// an Owner later demoted via TransferRoomOwner also keeps force_vps alive, while live role
		// checks prevent an active Owner or decoupled Star Voice Hub from flapping HostSFU.
		a.mu.Lock()
		curOwner, curVoiceHub := a.localVoiceRolesLocked()
		a.mu.Unlock()
		if !curOwner && !curVoiceHub {
			a.voice.mu.Lock()
			wantVPS := a.voice.settings.RoutePreference == "force_vps"
			a.voice.mu.Unlock()
			if wantVPS {
				_ = roomSig.Send(protocol.MsgVoiceHostStatus, protocol.VoiceHostStatusReport{
					ChannelID: channelID,
					Degraded:  true,
				})
			}
		}
		go func() {
			ticker := time.NewTicker(15 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-runCtx.Done():
					return
				case <-ticker.C:
					a.voice.mu.Lock()
					keep := a.voice.sessionGen == myGen && a.voice.engine == eng && a.voice.inGameRoom && a.voice.settings.RoutePreference == "force_vps"
					a.voice.mu.Unlock()
					if !keep {
						continue
					}
					a.mu.Lock()
					sig := a.agentSig
					isLiveOwner, isLiveVoiceHub := a.localVoiceRolesLocked()
					a.mu.Unlock()
					if sig != nil && !isLiveOwner && !isLiveVoiceHub {
						_ = sig.Send(protocol.MsgVoiceHostStatus, protocol.VoiceHostStatusReport{
							ChannelID: channelID,
							Degraded:  true,
						})
					}
				}
			}
		}()
		return eng.Snapshot(), nil
	case joinErr := <-joinErrCh:
		clearWaiters()
		_ = a.leaveVoiceIfGen(myGen)
		return voice.TelemetrySnapshot{}, joinErr
	case <-runCtx.Done():
		clearWaiters()
		_ = a.leaveVoiceIfGen(myGen)
		return voice.TelemetrySnapshot{}, errors.New("加入房间语音已取消")
	case <-timer.C:
		clearWaiters()
		_ = a.leaveVoiceIfGen(myGen)
		return voice.TelemetrySnapshot{}, errors.New("等待房间语音频道响应超时")
	}
}

func (a *App) joinStandaloneVoiceWithToken(
	serverURL, groupSecret, channelID, title, playerName, survivalToken string,
	kp roomcrypto.KeyPair,
	settings voice.Settings,
	muted, deafened bool,
	makeBeforeBreak bool,
	expectedGen uint64,
) (voice.TelemetrySnapshot, error) {
	a.stopPreviewEngine()

	dialCtx, cancelDial := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancelDial()

	client, err := signaling.Dial(dialCtx, serverURL)
	if err != nil {
		return voice.TelemetrySnapshot{}, err
	}

	joined, err := client.JoinVoice(dialCtx, protocol.VoiceJoinRequest{
		ChannelID:     channelID,
		Title:         title,
		GroupSecret:   groupSecret,
		SurvivalToken: survivalToken,
		PlayerName:    playerName,
		VoicePubKey:   kp.PublicKeyBase64(),
		Muted:         muted,
		Deafened:      deafened,
		SupportsOpus:  true,
	})
	if err != nil {
		_ = client.Close()
		return voice.TelemetrySnapshot{}, err
	}

	// Normalize server's advertised relay address if it uses wildcard host (e.g. ":3478").
	if joined.Route.VPSRelayAddr != "" {
		if info, err := signaling.FetchServerInfo(dialCtx, serverURL); err == nil && info.RelayAddr != "" {
			joined.Route.VPSRelayAddr = info.RelayAddr
		}
		joined.Route.VPSRelayAddr = normalizeRelayAddr(joined.Route.VPSRelayAddr, serverURL)
	}

	var clientMu sync.RWMutex
	activeClient := client

	var eng *voice.VoiceEngine
	eng, err = voice.NewEngine(voice.Config{
		LocalPeerID:  joined.PeerID,
		SessionToken: joined.RelayToken,
		KeyPair:      kp,
		Settings:     settings,
		SendSignaling: func(msgType protocol.MessageType, payload any) error {
			clientMu.RLock()
			c := activeClient
			clientMu.RUnlock()
			if c == nil {
				return errors.New("standalone voice signaling unavailable")
			}
			return c.Send(msgType, payload)
		},
		OnRouteChange: func(badge voice.RouteBadge) {
			if a.isActiveVoiceEngine(eng) {
				a.onVoiceRouteBadge(badge)
			}
		},
		OnLevels: func(snap voice.TelemetrySnapshot) {
			if a.isActiveVoiceEngine(eng) {
				a.emit("voice:levels", snap)
			}
		},
	})
	if err != nil {
		_ = client.Close()
		return voice.TelemetrySnapshot{}, err
	}
	eng.SetMuted(muted)
	eng.SetDeafened(deafened)
	a.voice.mu.Lock()
	extKind := a.voice.externalDenoiseKind
	a.voice.mu.Unlock()
	eng.SetExternalDenoise(extKind)

	a.mu.Lock()
	parent := a.ctx
	a.mu.Unlock()
	if parent == nil {
		parent = context.Background()
	}
	runCtx, cancel := context.WithCancel(parent)
	if err := eng.Start(runCtx); err != nil {
		cancel()
		_ = eng.Close()
		_ = client.Close()
		return voice.TelemetrySnapshot{}, err
	}
	eng.ApplyJoined(joined)

	nextSurvival := joined.SurvivalToken
	if nextSurvival == "" {
		nextSurvival = survivalToken
		if nextSurvival != "" {
			eng.SetSurvivalToken(nextSurvival)
		}
	}

	// Atomically swap into a.voice (for make-before-break survival, old resources are torn down
	// ONLY after the new standalone session is fully joined and running!).
	a.voice.mu.Lock()
	if (makeBeforeBreak || expectedGen != 0) && a.voice.sessionGen != expectedGen {
		// Another voice join/leave occurred while dialing; abort cleanly without clobbering it.
		a.voice.mu.Unlock()
		cancel()
		_ = eng.Close()
		_ = client.Close()
		if makeBeforeBreak {
			return voice.TelemetrySnapshot{}, errors.New("语音会话已变更，取消生存切换")
		}
		return voice.TelemetrySnapshot{}, errors.New("语音会话已变更，取消重复加入")
	}

	oldEng := a.voice.engine
	oldStandalone := a.voice.standalone
	oldCancel := a.voice.cancelLoop
	wasInRoom := a.voice.inGameRoom

	a.voice.sessionGen++
	myGen := a.voice.sessionGen
	a.voice.serverURL = serverURL
	a.voice.groupSecret = groupSecret
	a.voice.channelID = joined.ChannelID
	a.voice.title = joined.Title
	a.voice.playerName = playerName
	a.voice.survivalToken = nextSurvival
	a.voice.inGameRoom = false
	a.voice.surviving = false
	a.voice.engine = eng
	a.voice.standalone = client
	a.voice.cancelLoop = cancel
	a.voice.lastRoster = joined.Members
	a.voice.lastBadge = eng.RouteBadge()
	a.voice.mu.Unlock()

	// Tear down the replaced session cleanly AFTER the new standalone session is live.
	if wasInRoom {
		a.mu.Lock()
		b := a.bind
		a.mu.Unlock()
		if b != nil {
			b.SetVoiceHandler(nil)
		}
	}
	if oldStandalone != nil {
		_ = oldStandalone.Close()
	}
	if oldCancel != nil {
		oldCancel()
	}
	if oldEng != nil {
		_ = oldEng.Close()
	}

	handlers := signaling.EventHandlers{
		OnVoiceRoster: func(evt protocol.VoiceRosterEvent) {
			eng.ApplyRoster(evt)
			a.voice.mu.Lock()
			active := a.voice.engine == eng
			if active {
				a.voice.lastRoster = evt.Members
			}
			a.voice.mu.Unlock()
			if active {
				a.emit("voice:roster", evt)
				a.emit("voice:state", eng.Snapshot())
			}
		},
		OnVoiceRouteUpdate: func(evt protocol.VoiceRouteUpdate) {
			evt.VPSRelayAddr = normalizeRelayAddr(evt.VPSRelayAddr, serverURL)
			eng.ApplyRouteUpdate(evt)
			if a.isActiveVoiceEngine(eng) {
				a.emit("voice:state", eng.Snapshot())
			}
		},
		OnVoiceKeyDistribute: func(evt protocol.VoiceKeyDistribute) {
			_ = eng.HandleKeyDistribute(evt)
		},
	}

	go func() {
		const maxReconnectAttempts = 5
		for {
			clientMu.RLock()
			curClient := activeClient
			clientMu.RUnlock()

			loopErr := curClient.RunLoop(runCtx, handlers)
			_ = curClient.Close()

			if runCtx.Err() != nil {
				return
			}

			log.Printf("[voice] standalone voice signaling dropped (%v); attempting auto-reconnect", loopErr)
			reconnected := false
			backoff := time.Second

			for attempt := 1; attempt <= maxReconnectAttempts; attempt++ {
				select {
				case <-runCtx.Done():
					return
				case <-time.After(backoff):
				}
				if backoff < 16*time.Second {
					backoff *= 2
				}

				a.voice.mu.Lock()
				stillCurrent := a.voice.sessionGen == myGen && a.voice.engine == eng
				curMuted := a.voice.muted
				curDeafened := a.voice.deafened
				curChanID := a.voice.channelID
				curTitle := a.voice.title
				curTok := a.voice.survivalToken
				a.voice.mu.Unlock()
				if !stillCurrent {
					return
				}
				if engTok := eng.SurvivalToken(); engTok != "" {
					curTok = engTok
				}

				rCtx, rCancel := context.WithTimeout(runCtx, 8*time.Second)
				newClient, err := signaling.Dial(rCtx, serverURL)
				if err != nil {
					rCancel()
					log.Printf("[voice] standalone reconnect attempt %d/%d dial failed: %v", attempt, maxReconnectAttempts, err)
					continue
				}
				rejoined, err := newClient.JoinVoice(rCtx, protocol.VoiceJoinRequest{
					ChannelID:     curChanID,
					Title:         curTitle,
					GroupSecret:   groupSecret,
					SurvivalToken: curTok,
					PlayerName:    playerName,
					VoicePubKey:   kp.PublicKeyBase64(),
					Muted:         curMuted,
					Deafened:      curDeafened,
					SupportsOpus:  true,
				})
				if err != nil {
					rCancel()
					_ = newClient.Close()
					log.Printf("[voice] standalone reconnect attempt %d/%d join failed: %v", attempt, maxReconnectAttempts, err)
					continue
				}
				if rejoined.Route.VPSRelayAddr != "" {
					if info, err := signaling.FetchServerInfo(rCtx, serverURL); err == nil && info.RelayAddr != "" {
						rejoined.Route.VPSRelayAddr = info.RelayAddr
					}
					rejoined.Route.VPSRelayAddr = normalizeRelayAddr(rejoined.Route.VPSRelayAddr, serverURL)
				}
				rCancel()

				clientMu.Lock()
				activeClient = newClient
				clientMu.Unlock()

				a.voice.mu.Lock()
				if a.voice.sessionGen != myGen || a.voice.engine != eng {
					a.voice.mu.Unlock()
					_ = newClient.Close()
					return
				}
				a.voice.standalone = newClient
				if rejoined.SurvivalToken != "" {
					a.voice.survivalToken = rejoined.SurvivalToken
				}
				a.voice.lastRoster = rejoined.Members
				a.voice.mu.Unlock()

				eng.ApplyJoined(rejoined)
				snap := eng.Snapshot()
				a.voice.mu.Lock()
				if a.voice.engine == eng {
					a.voice.lastBadge = snap.RouteBadge
				}
				a.voice.mu.Unlock()

				a.emit("voice:roster", protocol.VoiceRosterEvent{ChannelID: rejoined.ChannelID, Members: rejoined.Members})
				a.emit("voice:route", snap.RouteBadge)
				a.emit("voice:state", snap)
				a.emit("agent:log", LogEvent{
					Tag:     "voice",
					Message: fmt.Sprintf("语音信令已自动重连（第 %d 次尝试）", attempt),
				})
				reconnected = true
				break
			}

			if !reconnected {
				if a.isActiveVoiceEngine(eng) {
					a.emit("agent:log", LogEvent{
						Tag:     "voice",
						Message: "语音频道信令重连失败，已断开连接",
					})
				}
				_ = a.leaveVoiceIfGen(myGen)
				return
			}
		}
	}()

	snap := eng.Snapshot()
	a.emit("voice:roster", protocol.VoiceRosterEvent{ChannelID: joined.ChannelID, Members: joined.Members})
	a.emit("voice:route", snap.RouteBadge)
	a.emit("voice:state", snap)
	return snap, nil
}

// handleRoomSignalingReconnected re-sends voice_join over the newly reconnected room signaling client
// so an active in-room voice channel recovers seamlessly after a WebSocket drop.
func (a *App) handleRoomSignalingReconnected(client *signaling.Client) {
	if client == nil {
		return
	}
	a.voice.mu.Lock()
	eng := a.voice.engine
	active := eng != nil && a.voice.inGameRoom && a.voice.channelID != "" && a.voice.joinWaitCh == nil
	channelID := a.voice.channelID
	title := a.voice.title
	groupSecret := a.voice.groupSecret
	playerName := a.voice.playerName
	muted := a.voice.muted
	deafened := a.voice.deafened
	survivalToken := a.voice.survivalToken
	a.voice.mu.Unlock()

	if !active {
		return
	}
	if tok := eng.SurvivalToken(); tok != "" {
		survivalToken = tok
	}
	pubKey := eng.PublicKeyBase64()

	go func() {
		if err := client.Send(protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{
			ChannelID:     channelID,
			Title:         title,
			GroupSecret:   groupSecret,
			SurvivalToken: survivalToken,
			PlayerName:    playerName,
			VoicePubKey:   pubKey,
			Muted:         muted,
			Deafened:      deafened,
			SupportsOpus:  true,
		}); err != nil {
			log.Printf("[voice] room reconnect voice_join failed: %v", err)
		}
	}()
}

// handleRoomVoiceJoined processes the server's voice_joined confirmation over the room signaling WS.
func (a *App) handleRoomVoiceJoined(resp protocol.VoiceJoinedResponse) {
	a.syncRoomVoiceMembers(resp.ChannelID, resp.Members, resp.ServerMutedPeerIDs)

	a.voice.mu.Lock()
	eng := a.voice.engine
	match := eng != nil && a.voice.inGameRoom && (a.voice.channelID == resp.ChannelID || resp.ChannelID == "")
	serverURL := a.voice.serverURL
	var waitCh chan protocol.VoiceJoinedResponse
	if match {
		if resp.SurvivalToken != "" {
			a.voice.survivalToken = resp.SurvivalToken
		}
		if resp.Title != "" {
			a.voice.title = resp.Title
		}
		a.voice.lastRoster = resp.Members
		if a.voice.joinWaitCh != nil && (a.voice.joinWaitChannel == resp.ChannelID || resp.ChannelID == "") {
			waitCh = a.voice.joinWaitCh
			a.voice.joinWaitCh = nil
			a.voice.joinErrCh = nil
			a.voice.joinWaitChannel = ""
		}
	}
	a.voice.mu.Unlock()

	if !match {
		return
	}

	resp.Route.VPSRelayAddr = normalizeRelayAddr(resp.Route.VPSRelayAddr, serverURL)
	eng.ApplyJoined(resp)
	snap := eng.Snapshot()

	a.voice.mu.Lock()
	if a.voice.engine == eng {
		a.voice.lastBadge = snap.RouteBadge
	}
	a.voice.mu.Unlock()

	a.emit("voice:roster", protocol.VoiceRosterEvent{
		ChannelID:          resp.ChannelID,
		Members:            resp.Members,
		ServerMutedPeerIDs: resp.ServerMutedPeerIDs,
	})
	a.emit("voice:route", snap.RouteBadge)
	a.emit("voice:state", snap)

	if waitCh != nil {
		select {
		case waitCh <- resp:
		default:
		}
	}
}

// localVoiceRolesLocked returns whether the local peer is the current Room Owner and/or the active
// Voice Hub (Star Hub in Star mode, or Room Owner in Mesh mode). Caller must hold a.mu.
func (a *App) localVoiceRolesLocked() (isOwner, isVoiceHub bool) {
	isOwner = (a.ownerPeerID != 0 && a.ownerPeerID == a.localPeerID) ||
		(a.ownerPeerID == 0 && a.localRole == protocol.RoleHost)
	if a.topologyMode == protocol.TopologyStar && a.hubPeerID != 0 {
		isVoiceHub = a.hubPeerID == a.localPeerID
	} else {
		isVoiceHub = isOwner
	}
	return isOwner, isVoiceHub
}

// handleRoomSignalingError unblocks any pending in-room voice_join waiter with the server error,
// or surfaces asynchronous room-level signaling rejections (such as upgrade_required on topology
// switch or owner transfer) to the GUI log and error toast.
func (a *App) handleRoomSignalingError(ep protocol.ErrorPayload) {
	rawMsg := strings.TrimSpace(ep.Message)
	lowerMsg := strings.ToLower(rawMsg)
	// Ignore expected background shortcut race rejections (e.g. shortcut request racing with
	// Star->Mesh switch, Hub migration, or 500ms cooldown) so they never fail a concurrent
	// voice_join or spam error toasts.
	if strings.Contains(lowerMsg, "shortcut") {
		if rawMsg != "" {
			a.emit("agent:log", LogEvent{Tag: "sys", Message: rawMsg})
		}
		return
	}

	// Topology/owner/moderation control-plane errors must NEVER hijack a concurrent JoinVoiceChannel wait.
	isControlPlaneErr := ep.Code == "upgrade_required" ||
		ep.Code == "unsupported_type" ||
		ep.Code == "forbidden" ||
		ep.Code == "peer_not_found" ||
		ep.Code == "room_locked" ||
		strings.Contains(lowerMsg, "topology") ||
		strings.Contains(lowerMsg, "owner") ||
		strings.Contains(lowerMsg, "kick") ||
		strings.Contains(lowerMsg, "server-mute")

	var errCh chan error
	if !isControlPlaneErr {
		a.voice.mu.Lock()
		errCh = a.voice.joinErrCh
		if errCh != nil {
			a.voice.joinWaitCh = nil
			a.voice.joinErrCh = nil
			a.voice.joinWaitChannel = ""
		}
		a.voice.mu.Unlock()
	}

	msg := rawMsg
	switch {
	case ep.Code == "upgrade_required":
		msg = "房间内存在旧版本客户端，需全员升级后才能切换拓扑或转让房主"
	case ep.Code == "unsupported_type":
		msg = "当前信令服务端版本较旧，不支持该房间控制功能（请升级服务端）"
	case strings.Contains(lowerMsg, "topology switch cooldown"):
		msg = "拓扑切换过于频繁，请稍候再试"
	case msg == "":
		msg = ep.Code
	case ep.Code != "" && errCh != nil:
		msg = fmt.Sprintf("%s (%s)", msg, ep.Code)
	}

	if errCh != nil {
		select {
		case errCh <- errors.New(msg):
		default:
		}
		return
	}
	if msg != "" {
		a.emit("agent:log", LogEvent{Tag: "err", Message: msg})
		a.emit("agent:error", map[string]string{
			"code":    ep.Code,
			"message": msg,
		})
	}
}

// handleRoomVoiceSurvival is invoked when the host permanently closes the game room while the user
// is actively in the room's voice channel: it performs a seamless make-before-break handoff to a
// standalone VPS SFU voice session using the channel's SurvivalToken so the user's mic never drops.
func (a *App) handleRoomVoiceSurvival(roomCode string) {
	a.voice.mu.Lock()
	active := a.voice.engine != nil && a.voice.inGameRoom && a.voice.channelID == roomCode && !a.voice.surviving
	serverURL := a.voice.serverURL
	if !active || serverURL == "" {
		a.voice.mu.Unlock()
		return
	}
	a.voice.surviving = true
	gen := a.voice.sessionGen
	groupSecret := a.voice.groupSecret
	title := a.voice.title
	playerName := a.voice.playerName
	settings := a.voice.settings
	muted := a.voice.muted
	deafened := a.voice.deafened
	oldEng := a.voice.engine
	survivalToken := a.voice.survivalToken
	a.voice.mu.Unlock()

	if tok := oldEng.SurvivalToken(); tok != "" {
		survivalToken = tok
	}

	go func() {
		log.Printf("[voice] game room %s closed by host; make-before-break failover to standalone VPS SFU", roomCode)
		kp, err := roomcrypto.GenerateKeyPair()
		if err != nil {
			log.Printf("[voice] standalone survival keygen failed: %v", err)
			a.abortSurvivalCleanup(gen)
			return
		}
		if _, err := a.joinStandaloneVoiceWithToken(
			serverURL,
			groupSecret,
			roomCode,
			title,
			playerName,
			survivalToken,
			kp,
			settings,
			muted,
			deafened,
			true,
			gen,
		); err != nil {
			log.Printf("[voice] standalone survival rejoin failed: %v", err)
			a.abortSurvivalCleanup(gen)
			return
		}
		a.emit("agent:log", LogEvent{
			Tag:     "voice",
			Message: "游戏房主已离线，语音频道已保持在线并自动切换至 VPS 中转",
		})
	}()
}

func (a *App) abortSurvivalCleanup(expectedGen uint64) {
	a.voice.mu.Lock()
	shouldLeave := a.voice.sessionGen == expectedGen && a.voice.surviving
	if shouldLeave {
		a.voice.surviving = false
	}
	a.voice.mu.Unlock()
	if shouldLeave {
		_ = a.leaveVoiceIfGen(expectedGen)
	}
}

func (a *App) syncRoomVoiceMembers(channelID string, members []protocol.VoiceMember, serverMutedPeerIDs []uint64) {
	if channelID == "" {
		return
	}
	a.mu.Lock()
	matchesRoom := a.status.Running && a.status.RoomCode == channelID
	if matchesRoom {
		next := make(map[uint64]protocol.VoiceMember, len(members))
		muted := make(map[uint64]bool, len(serverMutedPeerIDs))
		for _, pid := range serverMutedPeerIDs {
			if pid != 0 {
				muted[pid] = true
			}
		}
		for _, m := range members {
			if m.PeerID != 0 {
				next[m.PeerID] = m
				if m.ServerMuted {
					muted[m.PeerID] = true
				}
			}
		}
		a.roomVoiceMembers = next
		a.roomServerMutedPeers = muted
	}
	a.mu.Unlock()
	if matchesRoom {
		a.emit("agent:members", a.Members())
	}
}

func (a *App) handleRoomVoiceRoster(evt protocol.VoiceRosterEvent) {
	a.syncRoomVoiceMembers(evt.ChannelID, evt.Members, evt.ServerMutedPeerIDs)

	a.voice.mu.Lock()
	eng := a.voice.engine
	match := eng != nil && a.voice.inGameRoom && a.voice.channelID == evt.ChannelID
	if match {
		a.voice.lastRoster = evt.Members
	}
	a.voice.mu.Unlock()
	if !match {
		return
	}
	eng.ApplyRoster(evt)
	a.emit("voice:roster", evt)
	a.emit("voice:state", eng.Snapshot())
}

func (a *App) handleRoomVoiceRoute(evt protocol.VoiceRouteUpdate) {
	a.voice.mu.Lock()
	eng := a.voice.engine
	match := eng != nil && a.voice.inGameRoom && a.voice.channelID == evt.ChannelID
	serverURL := a.voice.serverURL
	a.voice.mu.Unlock()
	if !match {
		return
	}
	evt.VPSRelayAddr = normalizeRelayAddr(evt.VPSRelayAddr, serverURL)
	eng.ApplyRouteUpdate(evt)
	a.emit("voice:state", eng.Snapshot())
}

func (a *App) handleRoomVoiceKey(evt protocol.VoiceKeyDistribute) {
	a.voice.mu.Lock()
	eng := a.voice.engine
	match := eng != nil && a.voice.inGameRoom && a.voice.channelID == evt.ChannelID
	a.voice.mu.Unlock()
	if !match {
		return
	}
	_ = eng.HandleKeyDistribute(evt)
}

func (a *App) onVoiceRouteBadge(badge voice.RouteBadge) {
	a.voice.mu.Lock()
	a.voice.lastBadge = badge
	a.voice.mu.Unlock()
	a.emit("voice:route", badge)
	if badge.ToastMessage != "" {
		a.emit("agent:log", LogEvent{
			Tag:     "voice",
			Message: fmt.Sprintf("[%s] %s", badge.Label, badge.ToastMessage),
		})
	}
}

func (a *App) leaveVoiceIfGen(expectedGen uint64) error {
	return a.leaveVoiceInternal(true, expectedGen)
}

// LeaveVoiceChannel disconnects from the active voice channel without closing the game room.
func (a *App) LeaveVoiceChannel() error {
	return a.leaveVoiceInternal(false, 0)
}

func (a *App) leaveVoiceInternal(checkGen bool, expectedGen uint64) error {
	a.voice.mu.Lock()
	if checkGen && a.voice.sessionGen != expectedGen {
		a.voice.mu.Unlock()
		return nil
	}
	eng := a.voice.engine
	standalone := a.voice.standalone
	cancel := a.voice.cancelLoop
	inRoom := a.voice.inGameRoom
	chanID := a.voice.channelID

	a.voice.sessionGen++
	a.voice.engine = nil
	a.voice.standalone = nil
	a.voice.cancelLoop = nil
	a.voice.inGameRoom = false
	a.voice.surviving = false
	a.voice.channelID = ""
	a.voice.title = ""
	a.voice.survivalToken = ""
	a.voice.lastRoster = nil
	a.voice.joinWaitCh = nil
	a.voice.joinErrCh = nil
	a.voice.joinWaitChannel = ""
	a.voice.lastBadge = voice.RouteBadge{Mode: voice.BadgeDisconnected, Label: "未连接语音"}
	a.voice.mu.Unlock()

	clearedRoomVoice := false
	if inRoom {
		a.mu.Lock()
		sig := a.agentSig
		b := a.bind
		isOwner, isVoiceHub := a.localVoiceRolesLocked()
		if !isOwner && !isVoiceHub {
			a.roomVoiceMembers = nil
			a.roomServerMutedPeers = nil
			clearedRoomVoice = true
		}
		a.mu.Unlock()
		if b != nil {
			b.SetVoiceHandler(nil)
		}
		if sig != nil && chanID != "" {
			_ = sig.Send(protocol.MsgVoiceLeave, protocol.VoiceLeaveRequest{ChannelID: chanID})
		}
	} else if standalone != nil {
		_ = standalone.Send(protocol.MsgVoiceLeave, protocol.VoiceLeaveRequest{ChannelID: chanID})
		_ = standalone.Close()
	}

	if cancel != nil {
		cancel()
	}
	if eng != nil {
		_ = eng.Close()
	}

	if clearedRoomVoice {
		a.emit("agent:members", a.Members())
	}
	a.emit("voice:state", a.VoiceState())
	return nil
}

// VoiceState returns the latest telemetry snapshot of the voice engine (safe when disconnected).
func (a *App) VoiceState() voice.TelemetrySnapshot {
	a.voice.mu.Lock()
	eng := a.voice.engine
	preview := a.voice.previewEngine
	muted := a.voice.muted
	deafened := a.voice.deafened
	pttSupported := a.voice.pttSupportedLocked()
	a.voice.mu.Unlock()
	if eng != nil {
		return eng.Snapshot()
	}
	if preview != nil {
		return preview.Snapshot()
	}
	return voice.TelemetrySnapshot{
		Connected:    false,
		Muted:        muted,
		Deafened:     deafened,
		PTTSupported: pttSupported,
		RouteBadge:   voice.RouteBadge{Mode: voice.BadgeDisconnected, Label: "未连接语音", Detail: "可在大厅直接开麦，或进房后一键加入语音频道"},
		Peers:        []voice.PeerAudioState{},
	}
}

// VoiceSettings returns the persisted/current voice processing & hotkey configuration.
func (a *App) VoiceSettings() VoiceSettingsGUI {
	a.voice.mu.Lock()
	s := a.voice.settings
	a.voice.mu.Unlock()
	return VoiceSettingsGUI{
		InputMode:       s.InputMode,
		VADThreshold:    s.VADThreshold,
		PTTHotkey:       s.PTTHotkey,
		AECEnabled:      s.AECEnabled,
		DenoiseEnabled:  s.DenoiseEnabled,
		DenoiseMode:     s.DenoiseMode,
		AGCEnabled:      s.AGCEnabled,
		BitrateKbps:     s.BitrateKbps,
		RoutePreference: s.RoutePreference,
		LoopbackTest:    s.LoopbackTest,
	}
}

// SetVoiceExternalDenoise informs Go CaptureDSP whether a frontend neural denoiser
// (RNNoise WASM) is currently active, kept for backward compatibility.
func (a *App) SetVoiceExternalDenoise(active bool) {
	if active {
		a.SetVoiceExternalDenoiseKind(voice.ExternalDenoiseRNNoise)
	} else {
		a.SetVoiceExternalDenoiseKind(voice.ExternalDenoiseNone)
	}
}

// SetVoiceExternalDenoiseKind informs Go CaptureDSP which frontend neural denoiser engine
// ("dfn3", "rnnoise", or "") is currently active so Go skips double-suppression appropriately.
func (a *App) SetVoiceExternalDenoiseKind(kind string) {
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case voice.ExternalDenoiseDFN3:
		kind = voice.ExternalDenoiseDFN3
	case voice.ExternalDenoiseRNNoise:
		kind = voice.ExternalDenoiseRNNoise
	default:
		kind = voice.ExternalDenoiseNone
	}
	a.voice.mu.Lock()
	a.voice.externalDenoiseKind = kind
	eng := a.voice.engine
	preview := a.voice.previewEngine
	a.voice.mu.Unlock()
	if eng != nil {
		eng.SetExternalDenoise(kind)
	}
	if preview != nil {
		preview.SetExternalDenoise(kind)
	}
}

// SetVoiceMuted toggles local microphone mute. Unmuting automatically undeafens (matching KOOK/Discord).
func (a *App) SetVoiceMuted(muted bool) voice.TelemetrySnapshot {
	if !muted && a.voice.isServerMuted() {
		a.emit("agent:log", LogEvent{Tag: "voice", Message: "你已被房主禁麦，需等待房主解禁"})
		snap := a.VoiceState()
		a.emit("voice:state", snap)
		return snap
	}

	a.voice.mu.Lock()
	a.voice.muted = muted
	if !muted && a.voice.deafened {
		a.voice.deafened = false
	}
	eng := a.voice.engine
	preview := a.voice.previewEngine
	inRoom := a.voice.inGameRoom
	standalone := a.voice.standalone
	chanID := a.voice.channelID
	deafened := a.voice.deafened
	a.voice.mu.Unlock()

	if eng != nil {
		eng.SetMuted(muted)
		if !muted {
			eng.SetDeafened(deafened)
		}
	}
	if preview != nil {
		preview.SetMuted(muted)
		if !muted {
			preview.SetDeafened(deafened)
		}
	}
	a.sendVoiceStateUpdate(inRoom, standalone, chanID, muted, deafened)
	snap := a.VoiceState()
	a.emit("voice:state", snap)
	return snap
}

// SetVoiceDeafened toggles local deafen (silencing incoming playback and muting mic).
func (a *App) SetVoiceDeafened(deafened bool) voice.TelemetrySnapshot {
	a.voice.mu.Lock()
	a.voice.deafened = deafened
	if deafened {
		a.voice.muted = true
	}
	eng := a.voice.engine
	preview := a.voice.previewEngine
	inRoom := a.voice.inGameRoom
	standalone := a.voice.standalone
	chanID := a.voice.channelID
	muted := a.voice.muted
	a.voice.mu.Unlock()

	if eng != nil {
		eng.SetDeafened(deafened)
		if deafened {
			eng.SetMuted(true)
		}
	}
	if preview != nil {
		preview.SetDeafened(deafened)
		if deafened {
			preview.SetMuted(true)
		}
	}
	a.sendVoiceStateUpdate(inRoom, standalone, chanID, muted, deafened)
	snap := a.VoiceState()
	a.emit("voice:state", snap)
	return snap
}

func (a *App) sendVoiceStateUpdate(inRoom bool, standalone *signaling.Client, chanID string, muted, deafened bool) {
	if chanID == "" {
		return
	}
	upd := protocol.VoiceStateUpdate{ChannelID: chanID, Muted: muted, Deafened: deafened}
	if inRoom {
		a.mu.Lock()
		sig := a.agentSig
		a.mu.Unlock()
		if sig != nil {
			_ = sig.Send(protocol.MsgVoiceStateUpdate, upd)
		}
	} else if standalone != nil {
		_ = standalone.Send(protocol.MsgVoiceStateUpdate, upd)
	}
}

// SetVoiceSettings updates DSP, VAD/PTT, bitrate, loopback, and route preference settings live.
// When LoopbackTest is enabled while disconnected from any voice channel, a local preview engine
// is started so users can test their mic, VAD meter, and noise suppression before joining a channel.
func (a *App) SetVoiceSettings(req VoiceSettingsGUI) voice.TelemetrySnapshot {
	s := voice.Settings{
		InputMode:       req.InputMode,
		VADThreshold:    req.VADThreshold,
		PTTHotkey:       req.PTTHotkey,
		AECEnabled:      req.AECEnabled,
		DenoiseEnabled:  req.DenoiseEnabled,
		DenoiseMode:     req.DenoiseMode,
		AGCEnabled:      req.AGCEnabled,
		BitrateKbps:     req.BitrateKbps,
		RoutePreference: req.RoutePreference,
		LoopbackTest:    req.LoopbackTest,
	}.Normalized()

	a.voice.mu.Lock()
	a.voice.settings = s
	eng := a.voice.engine
	inRoom := a.voice.inGameRoom
	a.voice.mu.Unlock()

	if eng != nil {
		engSettings := s
		if inRoom {
			// Prevent both host and guest local split-brain when changing unrelated settings
			// (e.g. denoise/loopback); room voice routing is synchronized strictly via server policy/route.
			engSettings.RoutePreference = "auto"
		}
		eng.SetSettings(engSettings)
	} else if s.LoopbackTest {
		a.ensurePreviewEngine(s)
	} else {
		a.stopPreviewEngine()
	}

	snap := a.VoiceState()
	a.emit("voice:state", snap)
	return snap
}

// SetVoiceRoutePreference switches between "auto" (prefer Host SFU) and "force_vps" (explicit VPS relay).
// When inside a game room, host changes broadcast MsgVoiceSetPolicy when applyRoomPolicy is enabled so the
// whole room switches cleanly together without split-brain; non-hosts report degraded/recovered host status
// so room voice stays synchronized.
func (a *App) SetVoiceRoutePreference(pref string, applyRoomPolicy bool) voice.TelemetrySnapshot {
	if pref != "force_vps" {
		pref = "auto"
	}
	a.voice.mu.Lock()
	a.voice.settings.RoutePreference = pref
	s := a.voice.settings
	eng := a.voice.engine
	inRoom := a.voice.inGameRoom
	chanID := a.voice.channelID
	a.voice.mu.Unlock()

	a.mu.Lock()
	sig := a.agentSig
	roomRunning := a.status.Running
	roomCode := a.status.RoomCode
	isOwner, isVoiceHub := a.localVoiceRolesLocked()
	a.mu.Unlock()

	if inRoom && chanID != "" {
		if isOwner {
			if applyRoomPolicy {
				if eng != nil {
					eng.SetSuppressHostRecovery(false)
					synced := s
					synced.RoutePreference = "auto"
					eng.SetSettings(synced)
				}
				if sig != nil {
					_ = sig.Send(protocol.MsgVoiceSetPolicy, protocol.VoiceSetPolicyRequest{
						ChannelID: chanID,
						ForceVPS:  pref == "force_vps",
					})
				}
			} else {
				// Respect unchecked applyRoomPolicy while keeping the owner engine aligned with the
				// server's room route to prevent host/guest split-brain.
				if eng != nil {
					eng.SetSuppressHostRecovery(false)
					synced := s
					synced.RoutePreference = "auto"
					eng.SetSettings(synced)
				}
				a.emit("agent:log", LogEvent{
					Tag:     "voice",
					Message: "未勾选同步全房策略，当前房间语音继续遵循房间统一路由（避免成员分流）",
				})
			}
		} else if isVoiceHub {
			// Active decoupled Star Voice Hub cannot unilaterally degrade its own HostSFU via
			// guest degraded reports (which would trigger a 10s HostSFU re-announce flap loop).
			if pref == "force_vps" {
				a.voice.mu.Lock()
				a.voice.settings.RoutePreference = "auto"
				a.voice.mu.Unlock()
			}
			if eng != nil {
				eng.SetSuppressHostRecovery(false)
				synced := s
				synced.RoutePreference = "auto"
				eng.SetSettings(synced)
			}
			const hubNote = "当前本机担任房间语音转发中心，无法单方面强制走 VPS 中转；如需全房切换，请由房主在语音设置中开启同步策略"
			a.emit("agent:log", LogEvent{
				Tag:     "voice",
				Message: hubNote,
			})
			if pref == "force_vps" {
				a.emit("agent:error", map[string]string{
					"code":    "voice_hub_policy",
					"message": hubNote,
				})
			}
		} else {
			// Keep regular guest engine synced to server's room route (never split-brain locally),
			// suppress automatic recovery to Host SFU while force_vps is desired, and notify server.
			if eng != nil {
				eng.SetSuppressHostRecovery(pref == "force_vps")
				synced := s
				synced.RoutePreference = "auto"
				eng.SetSettings(synced)
			}
			if sig != nil {
				_ = sig.Send(protocol.MsgVoiceHostStatus, protocol.VoiceHostStatusReport{
					ChannelID: chanID,
					Degraded:  pref == "force_vps",
				})
			}
			if applyRoomPolicy {
				a.emit("agent:log", LogEvent{
					Tag:     "voice",
					Message: "房间语音路由由全房同步协调，已向服务器同步当前成员的 VPS 中转偏好",
				})
			}
		}
	} else {
		// Allow Room Owner to push room-wide voice policy even before joining voice themselves.
		if roomRunning && roomCode != "" && isOwner && applyRoomPolicy && sig != nil {
			_ = sig.Send(protocol.MsgVoiceSetPolicy, protocol.VoiceSetPolicyRequest{
				ChannelID: roomCode,
				ForceVPS:  pref == "force_vps",
			})
		}
		if eng != nil {
			eng.SetSettings(s)
		}
	}

	snap := a.VoiceState()
	a.emit("voice:state", snap)
	return snap
}

// SetVoicePeerVolume adjusts an individual peer's playback gain (0.0..2.0) and local mute state.
func (a *App) SetVoicePeerVolume(peerIDStr string, gain float32, localMute bool) error {
	pid, err := strconv.ParseUint(strings.TrimSpace(peerIDStr), 10, 64)
	if err != nil {
		return fmt.Errorf("invalid peer_id: %w", err)
	}
	a.voice.mu.Lock()
	eng := a.voice.engine
	a.voice.mu.Unlock()
	if eng == nil {
		return errors.New("当前未加入语音频道")
	}
	eng.SetPeerVolume(pid, gain, localMute)
	a.emit("voice:state", eng.Snapshot())
	return nil
}

// SetVoicePTTPressed allows the frontend to toggle PTT state when window-focused on non-Windows OSes.
func (a *App) SetVoicePTTPressed(pressed bool) {
	a.voice.mu.Lock()
	eng := a.voice.engine
	if eng == nil {
		eng = a.voice.previewEngine
	}
	a.voice.mu.Unlock()
	if eng != nil {
		eng.SetPTTPressed(pressed)
	}
}
