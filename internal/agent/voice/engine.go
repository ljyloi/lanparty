package voice

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/ljyloi/lanparty/internal/agent/netstack"
	"github.com/ljyloi/lanparty/pkg/protocol"
	"github.com/ljyloi/lanparty/pkg/roomcrypto"
)

const (
	defaultPingInterval                = 500 * time.Millisecond
	defaultHostTimeout                 = 1500 * time.Millisecond
	defaultRecoveryStableWindow        = 10 * time.Second
	defaultDegradedRTTMs               = 220.0
	defaultDegradedLossPct             = 10.0
	defaultDegradedWindow              = 5 * time.Second
	speakingHoldDuration               = 400 * time.Millisecond
	levelsReportInterval               = 100 * time.Millisecond
	maxLoopbackQueueFrames             = 6
	maxFramesPerEpoch           uint64 = 25000 // strictly < roomcrypto.MaxEncryptFramesPerEpoch (30000 < 2^15)
	maxEpochAge                        = 8 * time.Minute
)

// TunnelPathProvider returns the current WireGuard/MagicBind transport path to the room host
// so RouteBadge can distinguish LAN direct, P2P direct, and host-via-tunnel-relay.
type TunnelPathProvider func() netstack.PathKind

// SignalingSender sends a voice control message over the signaling WebSocket.
type SignalingSender func(msgType protocol.MessageType, payload any) error

// VPSSender transmits a pre-encoded UDP voice frame to the VPS relay.
// When inside a game room, wire this to MagicBind.SendRawToRelay.
// Leave nil for standalone lobby voice (VoiceEngine manages its own DualStackMux).
type VPSSender func(frame []byte) error

// Config configures a VoiceEngine instance.
type Config struct {
	LocalPeerID  uint64
	SessionToken uint64
	KeyPair      roomcrypto.KeyPair // Auto-generated if zero.
	Settings     Settings
	Codec        protocol.VoiceCodec // Default: VoiceCodecADPCM24k.

	// Optional local UDP bind address for the Host SFU client socket (defaults to ":0").
	HostBindAddr string

	// Optional injected virtual-LAN PacketConn (e.g. InterceptTUN VirtualUDPConn) for Host SFU
	// traffic. When provided, VoiceEngine uses it directly instead of opening an OS UDP socket
	// and takes ownership of closing it on Close().
	HostPacketConn PacketConn

	// Dual-mode SFU health & failover tuning (sane production defaults if zero).
	PingInterval         time.Duration
	HostTimeout          time.Duration
	RecoveryStableWindow time.Duration
	DegradedRTTMs        float64
	DegradedLossPct      float64
	DegradedWindow       time.Duration

	// Integration hooks.
	TunnelPath    TunnelPathProvider
	SendSignaling SignalingSender
	SendVPS       VPSSender

	// Event callbacks (never invoked while holding internal locks).
	OnRouteChange        func(RouteBadge)
	OnPlaybackFrame      func(pcm48k []int16)
	OnRemoteEncodedFrame func(peerID uint64, codec protocol.VoiceCodec, payload []byte, speaking bool)
	OnLevels             func(TelemetrySnapshot)

	// AutoPlaybackLoop runs an internal 20 ms playback ticker invoking OnPlaybackFrame.
	// When false (default), callers pull frames explicitly via PullPlaybackPCM().
	AutoPlaybackLoop bool
}

type pendingPing struct {
	hub              protocol.VoiceHubMode
	sentAt           time.Time
	isChallengeReply bool
}

type hubHealth struct {
	rttMs     float64
	hasRTT    bool
	lastAlive time.Time

	win     [20]bool
	winIdx  int
	winLen  int
	winLost int
}

func (h *hubHealth) recordPong(rttMs float64, now time.Time) {
	h.lastAlive = now
	if rttMs >= 0 {
		if !h.hasRTT {
			h.rttMs = rttMs
			h.hasRTT = true
		} else {
			h.rttMs = 0.7*h.rttMs + 0.3*rttMs
		}
	}
	h.recordOutcome(true)
}

func (h *hubHealth) recordLoss() {
	h.recordOutcome(false)
}

func (h *hubHealth) touchAlive(now time.Time) {
	h.lastAlive = now
}

func (h *hubHealth) recordOutcome(ok bool) {
	if h.winLen < len(h.win) {
		h.win[h.winIdx] = ok
		if !ok {
			h.winLost++
		}
		h.winLen++
	} else {
		old := h.win[h.winIdx]
		if !old {
			h.winLost--
		}
		h.win[h.winIdx] = ok
		if !ok {
			h.winLost++
		}
	}
	h.winIdx = (h.winIdx + 1) % len(h.win)
}

func (h *hubHealth) resetLossWindow() {
	h.winIdx = 0
	h.winLen = 0
	h.winLost = 0
}

func (h *hubHealth) lossPct() float64 {
	if h.winLen == 0 {
		return 0
	}
	return (float64(h.winLost) / float64(h.winLen)) * 100.0
}

type peerTrack struct {
	info       protocol.VoiceMember
	gain       float32
	localMuted bool
	speaking   bool
	level      float32
	lastVoice  time.Time
	lastCodec  protocol.VoiceCodec
	jb         *JitterBuffer
	adpcm      *ADPCM24kCodec
	pcm16      *PCM16Codec
	opus       *Opus48kCodec
}

type keyDistMsg struct {
	targetPeerID uint64
	targetPubKey string
	epoch        uint16
	payload      protocol.VoiceKeyDistribute
}

type distributedKeyRecord struct {
	epoch  uint16
	pubKey string
}

// VoiceEngine implements LANParty's KOOK-grade client voice engine supporting:
//   - Standalone lobby voice (own proxy-bypassing DualStackMux, zero TUN)
//   - In-room dual-mode SFU (Host SFU over virtual LAN + VPS SFU failover over MagicBind)
//   - Automatic Host SFU -> VPS SFU failover (< 1.5s) and hysteresis recovery (10s)
//   - Explicit 4-tier RouteBadge + transition Toast notifications
//   - End-to-end ChaCha20-Poly1305 voice encryption with X25519 Key Coordinator
//   - Pure-Go CaptureDSP, 48kHz Fullband Opus (wazero) / 24kHz IMA-ADPCM fallback, adaptive JitterBuffer & AudioMixer
type VoiceEngine struct {
	cfg     Config
	keyPair roomcrypto.KeyPair
	cipher  *roomcrypto.VoiceCipher
	dsp     *CaptureDSP
	mixer   *AudioMixer
	hotkey  *HotkeyMonitor

	sendCodec   AudioCodec
	activeCodec protocol.VoiceCodec
	adpcmEnc    *ADPCM24kCodec
	opusEnc     *Opus48kCodec

	mu sync.Mutex

	running bool
	closed  bool
	cancel  context.CancelFunc
	runCtx  context.Context
	wg      sync.WaitGroup

	// Identity & channel state.
	localPeerID   uint64
	sessionToken  uint64
	survivalToken string
	channelID     string
	channelTitle  string
	vpsChannelID  uint64
	connected     bool

	// Local controls & settings.
	settings      Settings
	muted         bool
	deafened      bool
	serverMuted   bool
	localLevel    float32
	localSpeaking bool
	localVoiceAt  time.Time

	// Transport sockets.
	hostConn      PacketConn
	hostUDPAddr   *net.UDPAddr
	standaloneMux *netstack.DualStackMux
	vpsUDPAddr    *net.UDPAddr
	vpsAddrStr    string

	// Dual-mode SFU state machine.
	serverRoute          protocol.VoiceRouteUpdate
	effectiveHub         protocol.VoiceHubMode
	effectiveReason      string
	localFailover        bool
	suppressHostRecovery bool
	hostProbeStarted     time.Time
	hostHealthySince     time.Time
	hostDegradedSince    time.Time
	hostHealth           hubHealth
	vpsHealth            hubHealth
	pendingPings         map[uint64]pendingPing
	lastBadge            RouteBadge

	// E2EE key distribution tracking: peerID -> last successfully sent (epoch, pubKey).
	distributedKeys map[uint64]distributedKeyRecord

	// Transmit sequence/timestamp state (randomized per session to prevent nonce reuse).
	txSeq          uint16
	txTimestamp    uint32
	txEpochFrames  uint64
	epochStartedAt time.Time

	// Remote peers & loopback queue.
	roster        map[uint64]protocol.VoiceMember
	peers         map[uint64]*peerTrack
	loopbackCodec *ADPCM24kCodec
	loopbackOpus  *Opus48kCodec
	loopbackQueue [][]int16
}

// NewEngine constructs a configured VoiceEngine ready to be started.
func NewEngine(cfg Config) (*VoiceEngine, error) {
	if cfg.PingInterval <= 0 {
		cfg.PingInterval = defaultPingInterval
	}
	if cfg.HostTimeout <= 0 {
		cfg.HostTimeout = defaultHostTimeout
	}
	if cfg.RecoveryStableWindow <= 0 {
		cfg.RecoveryStableWindow = defaultRecoveryStableWindow
	}
	if cfg.DegradedRTTMs <= 0 {
		cfg.DegradedRTTMs = defaultDegradedRTTMs
	}
	if cfg.DegradedLossPct <= 0 {
		cfg.DegradedLossPct = defaultDegradedLossPct
	}
	if cfg.DegradedWindow <= 0 {
		cfg.DegradedWindow = defaultDegradedWindow
	}
	if cfg.Codec == 0 {
		cfg.Codec = protocol.VoiceCodecADPCM24k
	}

	kp := cfg.KeyPair
	if isZeroKey(kp.Private) {
		var err error
		kp, err = roomcrypto.GenerateKeyPair()
		if err != nil {
			return nil, fmt.Errorf("generate voice keypair: %w", err)
		}
	}

	codec, err := NewCodec(cfg.Codec)
	if err != nil {
		return nil, err
	}
	adpcmEnc, ok := codec.(*ADPCM24kCodec)
	if !ok {
		adpcmEnc = NewADPCM24kCodec()
	}

	settings := cfg.Settings
	if settings == (Settings{}) {
		settings = DefaultSettings()
	} else {
		settings = settings.Normalized()
	}

	initSeq, initTS := randomTxState()

	e := &VoiceEngine{
		cfg:             cfg,
		keyPair:         kp,
		cipher:          roomcrypto.NewVoiceCipher(),
		dsp:             NewCaptureDSP(settings),
		mixer:           NewAudioMixer(),
		sendCodec:       codec,
		activeCodec:     cfg.Codec,
		adpcmEnc:        adpcmEnc,
		localPeerID:     cfg.LocalPeerID,
		sessionToken:    cfg.SessionToken,
		settings:        settings,
		pendingPings:    make(map[uint64]pendingPing),
		distributedKeys: make(map[uint64]distributedKeyRecord),
		txSeq:           initSeq,
		txTimestamp:     initTS,
		roster:          make(map[uint64]protocol.VoiceMember),
		peers:           make(map[uint64]*peerTrack),
		loopbackCodec:   NewADPCM24kCodec(),
		lastBadge:       BuildRouteBadge(false, "", netstack.PathUnknown, "", 0, 0, ""),
	}

	// Defer starting OS global hotkey polling until Start() so unstarted engines leak zero goroutines.
	e.hotkey = NewHotkeyMonitor(nil)

	return e, nil
}

// KeyPair returns the Curve25519 key pair used for E2EE voice key exchange.
func (e *VoiceEngine) KeyPair() roomcrypto.KeyPair {
	return e.keyPair
}

// PublicKeyBase64 returns the base64-encoded Curve25519 public key for VoiceJoinRequest.
func (e *VoiceEngine) PublicKeyBase64() string {
	return e.keyPair.PublicKeyBase64()
}

// SetSessionCredentials updates the local PeerID and Relay SessionToken (e.g. after VoiceJoinedResponse).
func (e *VoiceEngine) SetSessionCredentials(peerID, sessionToken uint64) {
	e.mu.Lock()
	if peerID != 0 {
		e.localPeerID = peerID
	}
	if sessionToken != 0 {
		e.sessionToken = sessionToken
	}
	e.mu.Unlock()
}

// SurvivalToken returns the host-offline voice survival token issued for the current channel.
func (e *VoiceEngine) SurvivalToken() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.survivalToken
}

// SetSurvivalToken stores or clears the host-offline voice survival token.
func (e *VoiceEngine) SetSurvivalToken(token string) {
	e.mu.Lock()
	e.survivalToken = token
	e.mu.Unlock()
}

// SetChannelInfo updates the human-readable channel ID and title shown in TelemetrySnapshot.
func (e *VoiceEngine) SetChannelInfo(channelID, title string) {
	e.mu.Lock()
	if channelID != "" {
		e.channelID = channelID
	}
	if title != "" {
		e.channelTitle = title
	}
	e.mu.Unlock()
}

// ApplyJoined applies a complete VoiceJoinedResponse (credentials, survival token, randomized
// RTP sequence/timestamp state, channel title, roster, and route).
func (e *VoiceEngine) ApplyJoined(resp protocol.VoiceJoinedResponse) {
	initSeq, initTS := randomTxState()
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return
	}
	e.txSeq = initSeq
	e.txTimestamp = initTS
	e.txEpochFrames = 0
	e.epochStartedAt = time.Time{}
	e.serverRoute = protocol.VoiceRouteUpdate{}
	e.activeCodec = e.cfg.Codec
	e.survivalToken = resp.SurvivalToken
	e.serverMuted = false
	clear(e.distributedKeys)
	// Reset cipher on channel switch or rejoin; only preserve an early MsgVoiceKeyDistribute
	// that arrived before the initial ApplyJoined completed for the same pending channel & peer.
	preserveEarlyKey := !e.connected && resp.ChannelID != "" && e.channelID == resp.ChannelID &&
		(e.localPeerID == 0 || resp.PeerID == 0 || e.localPeerID == resp.PeerID)
	if !preserveEarlyKey {
		e.cipher.Reset()
	}
	e.mu.Unlock()

	e.SetSessionCredentials(resp.PeerID, resp.RelayToken)
	e.SetChannelInfo(resp.ChannelID, resp.Title)
	e.ApplyRoster(protocol.VoiceRosterEvent{
		ChannelID: resp.ChannelID,
		Members:   resp.Members,
	})
	e.ApplyRouteUpdate(resp.Route)
}

// Start begins background ping/health monitoring, transport sockets, and optional telemetry/playback loops.
func (e *VoiceEngine) Start(ctx context.Context) error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return errors.New("voice engine is closed")
	}
	if e.running {
		e.mu.Unlock()
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	runCtx, cancel := context.WithCancel(ctx)
	e.runCtx = runCtx
	e.cancel = cancel
	e.running = true

	// Lazily initialize sockets if route endpoints were already applied before Start.
	if err := e.ensureHostSocketLocked(); err != nil {
		cancel()
		e.running = false
		e.mu.Unlock()
		return err
	}
	if err := e.ensureStandaloneMuxLocked(); err != nil {
		hostConn := e.hostConn
		e.hostConn = nil
		cancel()
		e.running = false
		e.mu.Unlock()
		if hostConn != nil {
			_ = hostConn.Close()
		}
		e.wg.Wait()
		return err
	}

	settings := e.settings
	e.wg.Add(1)
	go e.monitorLoop(runCtx)

	if e.cfg.AutoPlaybackLoop && e.cfg.OnPlaybackFrame != nil {
		e.wg.Add(1)
		go e.playbackLoop(runCtx)
	}
	if e.cfg.OnLevels != nil {
		e.wg.Add(1)
		go e.levelsLoop(runCtx)
	}
	e.mu.Unlock()

	if e.hotkey != nil {
		e.hotkey.Configure(settings.InputMode == "ptt", settings.PTTHotkey)
	}
	return nil
}

// Close shuts down background goroutines, sockets, WASM Opus codecs, and global hotkey monitors cleanly.
func (e *VoiceEngine) Close() error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil
	}
	e.closed = true
	e.running = false
	e.connected = false
	cancel := e.cancel
	hostConn := e.hostConn
	e.hostConn = nil
	if hostConn == nil && e.cfg.HostPacketConn != nil {
		hostConn = e.cfg.HostPacketConn
	}
	e.cfg.HostPacketConn = nil
	mux := e.standaloneMux
	e.standaloneMux = nil
	hotkey := e.hotkey
	var opusToClose []*Opus48kCodec
	if e.opusEnc != nil {
		opusToClose = append(opusToClose, e.opusEnc)
		e.opusEnc = nil
	}
	if e.loopbackOpus != nil {
		opusToClose = append(opusToClose, e.loopbackOpus)
		e.loopbackOpus = nil
	}
	for _, tr := range e.peers {
		if tr.opus != nil {
			opusToClose = append(opusToClose, tr.opus)
			tr.opus = nil
		}
	}
	e.lastBadge = BuildRouteBadge(false, "", netstack.PathUnknown, "", 0, 0, "")
	e.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if hotkey != nil {
		hotkey.Close()
	}
	var firstErr error
	if hostConn != nil {
		if err := hostConn.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if mux != nil {
		if err := mux.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	e.wg.Wait()
	for _, oc := range opusToClose {
		_ = oc.Close()
	}
	return firstErr
}

func (e *VoiceEngine) resolveTunnelPath() netstack.PathKind {
	if e.cfg.TunnelPath != nil {
		return e.cfg.TunnelPath()
	}
	return netstack.PathUnknown
}

// ApplyRouteUpdate updates active SFU routing, negotiated codec, resolves endpoints, triggers key coordination
// if this peer is KeyCoordinator, and notifies OnRouteChange on state transitions.
func (e *VoiceEngine) ApplyRouteUpdate(route protocol.VoiceRouteUpdate) {
	now := time.Now()

	// Resolve UDP addresses and query external TunnelPath outside e.mu to avoid lock stalls/inversions.
	var nextHostAddr *net.UDPAddr
	if route.HostVoiceIP != "" {
		port := route.HostVoicePort
		if port == 0 {
			port = DefaultHostVoicePort
		}
		if ua, err := net.ResolveUDPAddr("udp", net.JoinHostPort(route.HostVoiceIP, strconv.Itoa(int(port)))); err == nil {
			nextHostAddr = ua
		}
	}
	var nextVPSAddr *net.UDPAddr
	if route.VPSRelayAddr != "" {
		if ua, err := net.ResolveUDPAddr("udp", route.VPSRelayAddr); err == nil {
			nextVPSAddr = ua
		}
	}
	tunnelPath := e.resolveTunnelPath()

	var (
		badgeToEmit *RouteBadge
		keyMsgs     []keyDistMsg
		pingHost    bool
		pingVPS     bool
	)

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return
	}
	prevHub := e.effectiveHub
	prevBadge := e.lastBadge

	if route.ChannelID != "" {
		e.channelID = route.ChannelID
		e.connected = true
	}
	if route.VPSChannelID != 0 {
		e.vpsChannelID = route.VPSChannelID
	}

	// Negotiated channel codec: dynamically switch between 48 kHz Fullband Opus and
	// 24 kHz IMA-ADPCM fallback when legacy peers join or leave the channel.
	if e.cfg.OnRemoteEncodedFrame == nil && route.Codec != 0 {
		switch route.Codec {
		case protocol.VoiceCodecOpus, protocol.VoiceCodecADPCM24k, protocol.VoiceCodecPCM16:
			e.activeCodec = route.Codec
		}
	}

	hostAddrChanged := !udpAddrEqual(e.hostUDPAddr, nextHostAddr)
	e.hostUDPAddr = nextHostAddr
	if hostAddrChanged {
		e.hostHealth = hubHealth{}
		e.hostHealthySince = time.Time{}
		e.hostDegradedSince = time.Time{}
		if nextHostAddr != nil {
			e.hostProbeStarted = now
		}
	}

	if route.VPSRelayAddr != "" && route.VPSRelayAddr != e.vpsAddrStr && nextVPSAddr != nil {
		e.vpsUDPAddr = nextVPSAddr
		e.vpsAddrStr = route.VPSRelayAddr
	}

	prevCoord := e.serverRoute.KeyCoordinator
	e.serverRoute = route

	// Ensure required UDP sockets are open when running.
	if e.running {
		_ = e.ensureHostSocketLocked()
		_ = e.ensureStandaloneMuxLocked()
	}

	// Compute desired effective hub and reason.
	switch {
	case e.settings.RoutePreference == "force_vps" || route.ForceVPS:
		e.effectiveHub = protocol.VoiceHubVPS
		e.effectiveReason = protocol.VoiceReasonForcedVPS
		e.localFailover = false
		e.hostHealthySince = time.Time{}

	case route.ActiveHub == protocol.VoiceHubVPS:
		e.effectiveHub = protocol.VoiceHubVPS
		if route.Reason != "" {
			e.effectiveReason = route.Reason
		} else {
			e.effectiveReason = protocol.VoiceReasonLobbyChannel
		}
		e.localFailover = false
		if route.Reason != protocol.VoiceReasonHostDegraded || prevHub != protocol.VoiceHubVPS {
			e.hostHealthySince = time.Time{}
		}

	default: // Server wants Host SFU.
		if !route.HostOnline || e.hostUDPAddr == nil {
			e.effectiveHub = protocol.VoiceHubVPS
			e.effectiveReason = protocol.VoiceReasonHostOffline
			e.hostHealthySince = time.Time{}
		} else if !e.localFailover {
			e.effectiveHub = protocol.VoiceHubHost
			if route.Reason != "" {
				e.effectiveReason = route.Reason
			} else {
				e.effectiveReason = protocol.VoiceReasonHostDirect
			}
			if e.hostProbeStarted.IsZero() || prevHub != protocol.VoiceHubHost {
				e.hostProbeStarted = now
			}
		}
		// If e.localFailover is true while server still advertises Host SFU, stay on VPS SFU
		// until RecoveryStableWindow confirms Host SFU health (hysteresis anti-flapping).
	}

	// Emit route badge update if mode/hub/reason changed.
	toast := TransitionToast(prevHub, e.effectiveHub, e.effectiveReason)
	nextBadge := e.computeBadgeLocked(tunnelPath, toast)
	if nextBadge.Mode != prevBadge.Mode || nextBadge.ActiveHub != prevBadge.ActiveHub ||
		nextBadge.Reason != prevBadge.Reason || toast != "" {
		e.lastBadge = nextBadge
		cp := nextBadge
		badgeToEmit = &cp
	} else {
		e.lastBadge = nextBadge
	}

	// Key coordination if this peer is the designated KeyCoordinator.
	// When promoted after a previous coordinator departed, always rotate to a fresh epoch
	// above max(localEpoch, route.MinEpoch) for forward secrecy and to prevent ErrEpochConflict.
	if e.localPeerID != 0 && route.KeyCoordinator == e.localPeerID {
		if prevCoord != 0 && prevCoord != e.localPeerID {
			if msgs, err := e.rotateKeyLocked(); err == nil {
				keyMsgs = msgs
			}
		} else {
			keyMsgs = e.ensureAndCollectKeysLocked()
		}
	}

	if e.connected {
		if e.effectiveHub == protocol.VoiceHubHost && e.hostUDPAddr != nil {
			pingHost = true
		} else {
			pingVPS = true
			if e.canRecoverToHostLocked() {
				pingHost = true
			}
		}
	}
	e.mu.Unlock()

	if badgeToEmit != nil && e.cfg.OnRouteChange != nil {
		e.cfg.OnRouteChange(*badgeToEmit)
	}
	e.sendKeyDistributions(keyMsgs)
	if pingHost {
		e.sendPing(protocol.VoiceHubHost)
	}
	if pingVPS {
		e.sendPing(protocol.VoiceHubVPS)
	}
}

// ApplyRoster updates channel membership, preserves per-peer volume preferences, and
// triggers E2EE key distribution (or key rotation when a member departs) if this peer is KeyCoordinator.
func (e *VoiceEngine) ApplyRoster(evt protocol.VoiceRosterEvent) {
	var keyMsgs []keyDistMsg
	var opusToClose []*Opus48kCodec

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return
	}
	if evt.ChannelID != "" && e.channelID == "" {
		e.channelID = evt.ChannelID
	}

	nextRoster := make(map[uint64]protocol.VoiceMember, len(evt.Members))
	for _, m := range evt.Members {
		if m.PeerID == 0 {
			continue
		}
		nextRoster[m.PeerID] = m
	}

	// Detect departed remote members for forward-secrecy key rotation.
	memberLeft := false
	for oldID := range e.roster {
		if oldID == e.localPeerID {
			continue
		}
		if _, stillHere := nextRoster[oldID]; !stillHere {
			memberLeft = true
			if tr, ok := e.peers[oldID]; ok && tr.opus != nil {
				opusToClose = append(opusToClose, tr.opus)
				tr.opus = nil
			}
			delete(e.peers, oldID)
			delete(e.distributedKeys, oldID)
		}
	}
	// Also prune any ghost peer tracks created by in-flight UDP packets after a prior departure.
	for id, tr := range e.peers {
		if _, stillHere := nextRoster[id]; !stillHere {
			if tr.opus != nil {
				opusToClose = append(opusToClose, tr.opus)
				tr.opus = nil
			}
			delete(e.peers, id)
		}
	}

	e.roster = nextRoster
	if self, ok := nextRoster[e.localPeerID]; ok {
		e.serverMuted = self.ServerMuted
		if e.serverMuted {
			e.localSpeaking = false
		}
	} else {
		e.serverMuted = false
	}

	// Update or create peerTrack for each remote member.
	for id, m := range nextRoster {
		if id == e.localPeerID {
			continue
		}
		if tr, ok := e.peers[id]; ok {
			wasMuted := tr.info.ServerMuted
			tr.info = m
			if m.ServerMuted {
				tr.speaking = false
				tr.level = 0
				if !wasMuted {
					tr.jb = NewJitterBuffer()
				}
			}
		} else {
			e.peers[id] = &peerTrack{
				info:  m,
				gain:  1.0,
				jb:    NewJitterBuffer(),
				adpcm: NewADPCM24kCodec(),
				pcm16: NewPCM16Codec(),
			}
		}
	}

	// If this peer is KeyCoordinator: rotate key whenever ANY remote member departs (even the last
	// remote peer, so the next peer to join gets a fresh epoch key), or distribute to new members.
	if e.localPeerID != 0 && e.serverRoute.KeyCoordinator == e.localPeerID {
		_, _, hasKey := e.cipher.CurrentEpoch()
		if memberLeft && hasKey {
			if msgs, err := e.rotateKeyLocked(); err == nil {
				keyMsgs = msgs
			}
		} else {
			keyMsgs = e.ensureAndCollectKeysLocked()
		}
	}
	e.mu.Unlock()

	for _, oc := range opusToClose {
		_ = oc.Close()
	}
	e.sendKeyDistributions(keyMsgs)
}

// HandleKeyDistribute verifies the sender is the authorized KeyCoordinator and validates the
// sender's public key against the channel roster before installing the E2EE voice key epoch.
func (e *VoiceEngine) HandleKeyDistribute(evt protocol.VoiceKeyDistribute) error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil
	}
	localID := e.localPeerID
	channelID := e.channelID
	if evt.TargetPeerID != 0 && localID != 0 && evt.TargetPeerID != localID {
		e.mu.Unlock()
		return nil
	}
	if evt.ChannelID != "" && channelID != "" && evt.ChannelID != channelID {
		e.mu.Unlock()
		return nil
	}
	if e.serverRoute.KeyCoordinator != 0 && evt.FromPeerID != e.serverRoute.KeyCoordinator {
		coordID := e.serverRoute.KeyCoordinator
		e.mu.Unlock()
		return fmt.Errorf("rejecting voice key epoch %d from non-coordinator peer %d (expected %d)", evt.Epoch, evt.FromPeerID, coordID)
	}
	ctxChannel := evt.ChannelID
	if ctxChannel == "" {
		ctxChannel = channelID
	}

	// Prefer the authenticated public key from the channel roster; fall back to FromPubKey.
	var senderPubB64 string
	if m, ok := e.roster[evt.FromPeerID]; ok && m.VoicePubKey != "" {
		senderPubB64 = m.VoicePubKey
	} else {
		senderPubB64 = evt.FromPubKey
	}
	priv := e.keyPair.Private
	e.mu.Unlock()

	if senderPubB64 == "" {
		return fmt.Errorf("missing sender public key for peer %d", evt.FromPeerID)
	}
	senderPub, err := roomcrypto.ParseKeyBase64(senderPubB64)
	if err != nil {
		return fmt.Errorf("parse sender public key: %w", err)
	}
	roomKey, err := roomcrypto.OpenKey(priv, senderPub, evt.NonceBase64, evt.SealedKeyB64, keyContext(ctxChannel, evt.Epoch))
	if err != nil {
		return fmt.Errorf("open sealed voice key epoch %d: %w", evt.Epoch, err)
	}
	if err := e.cipher.SetEpochKey(evt.Epoch, roomKey); err != nil {
		return fmt.Errorf("install voice key epoch %d: %w", evt.Epoch, err)
	}
	if curEp, _, ok := e.cipher.CurrentEpoch(); ok && curEp == evt.Epoch {
		e.mu.Lock()
		e.txEpochFrames = 0
		e.mu.Unlock()
	}
	return nil
}

// RotateKey generates a fresh E2EE epoch key, installs it locally, and seals + distributes
// it to all other members currently in the voice roster.
func (e *VoiceEngine) RotateKey() error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil
	}
	msgs, err := e.rotateKeyLocked()
	e.mu.Unlock()
	if err != nil {
		return err
	}
	e.sendKeyDistributions(msgs)
	return nil
}

// CurrentEpoch returns the active E2EE voice key epoch (0 if no key is installed yet).
func (e *VoiceEngine) CurrentEpoch() uint16 {
	ep, _, ok := e.cipher.CurrentEpoch()
	if !ok {
		return 0
	}
	return ep
}

// HandleInboundUDP processes incoming PacketVoiceData, PacketVoicePing, and PacketVoicePong
// packets arriving on either the shared MagicBind UDP socket or standalone sockets.
func (e *VoiceEngine) HandleInboundUDP(kind protocol.PacketKind, src *net.UDPAddr, payload []byte) {
	e.mu.Lock()
	fromHost := src != nil && e.hostUDPAddr != nil && udpAddrEqual(src, e.hostUDPAddr)
	e.mu.Unlock()
	e.handleInbound(kind, src, payload, fromHost)
}

func (e *VoiceEngine) handleInbound(kind protocol.PacketKind, _ *net.UDPAddr, payload []byte, fromHost bool) {
	switch kind {
	case protocol.PacketVoicePong:
		e.handleVoicePong(payload, fromHost)
	case protocol.PacketVoiceData:
		e.handleVoiceData(payload, fromHost)
	}
}

func (e *VoiceEngine) handleVoicePong(payload []byte, _ bool) {
	f, err := protocol.DecodeVoicePingFrame(payload)
	if err != nil || !f.IsPong {
		return
	}
	now := time.Now()
	tunnelPath := e.resolveTunnelPath()

	var (
		badgeToEmit *RouteBadge
		statusToSig *protocol.VoiceHostStatusReport
	)

	e.mu.Lock()
	// Ignore unmatched or replayed pongs so spoofed UDP packets cannot poison hub health/RTT.
	rec, ok := e.pendingPings[f.Nonce]
	if !ok {
		e.mu.Unlock()
		return
	}
	delete(e.pendingPings, f.Nonce)
	hub := rec.hub
	rttMs := float64(now.Sub(rec.sentAt).Microseconds()) / 1000.0
	if rttMs < 0 {
		rttMs = 0
	}

	if hub == protocol.VoiceHubHost {
		if e.effectiveHub == protocol.VoiceHubVPS && e.hostHealthySince.IsZero() {
			// Host SFU just came back online after an outage; measure recovery quality cleanly
			// without letting pings sent during the outage poison the new recovery window.
			e.hostHealth.resetLossWindow()
			for n, pending := range e.pendingPings {
				if pending.hub == protocol.VoiceHubHost && pending.sentAt.Before(rec.sentAt) {
					delete(e.pendingPings, n)
				}
			}
		}
		e.hostHealth.recordPong(rttMs, now)
	} else {
		e.vpsHealth.recordPong(rttMs, now)
	}

	badgeToEmit, statusToSig = e.evaluateStateLocked(now, tunnelPath)
	challengeToEcho := uint64(0)
	if hub == protocol.VoiceHubVPS && f.Challenge != 0 && !rec.isChallengeReply {
		challengeToEcho = f.Challenge
	}
	e.mu.Unlock()

	if challengeToEcho != 0 {
		e.sendPingWithChallenge(protocol.VoiceHubVPS, challengeToEcho)
	}
	if badgeToEmit != nil && e.cfg.OnRouteChange != nil {
		e.cfg.OnRouteChange(*badgeToEmit)
	}
	if statusToSig != nil && e.cfg.SendSignaling != nil {
		_ = e.cfg.SendSignaling(protocol.MsgVoiceHostStatus, *statusToSig)
	}
}

func (e *VoiceEngine) handleVoiceData(payload []byte, fromHost bool) {
	f, err := protocol.DecodeVoiceFrame(payload)
	if err != nil || f.SenderPeerID == 0 {
		return
	}
	now := time.Now()

	e.mu.Lock()
	if f.SenderPeerID == e.localPeerID {
		e.mu.Unlock()
		return
	}
	if e.vpsChannelID != 0 && f.ChannelID != e.vpsChannelID {
		e.mu.Unlock()
		return
	}
	if member, inRoster := e.roster[f.SenderPeerID]; inRoster && member.ServerMuted {
		e.mu.Unlock()
		return
	}
	e.mu.Unlock()

	plain, err := e.cipher.DecryptVoice(f.ChannelID, f.SenderPeerID, f.Epoch, f.Seq, f.Timestamp, f.Flags, f.Payload)
	if err != nil {
		return
	}

	codecID := protocol.CodecFromVoiceFlags(f.Flags)
	speaking := (f.Flags & protocol.VoiceFlagSpeaking) != 0

	var (
		encodedCB       func(peerID uint64, codec protocol.VoiceCodec, payload []byte, speaking bool)
		deliverEncoded  bool
		encodedCopy     []byte
		deliverPeerID   uint64
		deliverSpeaking bool
	)

	e.mu.Lock()
	if fromHost {
		e.hostHealth.touchAlive(now)
	} else {
		e.vpsHealth.touchAlive(now)
	}
	if len(e.roster) > 0 {
		member, inRoster := e.roster[f.SenderPeerID]
		if !inRoster || member.ServerMuted {
			e.mu.Unlock()
			return
		}
	}
	tr := e.getOrCreatePeerLocked(f.SenderPeerID)
	tr.speaking = speaking
	tr.lastVoice = now
	tr.lastCodec = codecID

	if codecID == protocol.VoiceCodecOpus {
		// Store raw Opus payload in JitterBuffer so packets are always reordered BEFORE
		// stateful Opus decoding (enabling genuine In-Band FEC and mid-stream PLC without
		// corrupting decoder state on out-of-order UDP arrivals).
		tr.jb.Push(JitterPacket{
			Seq:       f.Seq,
			Timestamp: f.Timestamp,
			Codec:     codecID,
			Payload:   plain,
			Speaking:  speaking,
		}, now)
		if e.cfg.OnRemoteEncodedFrame != nil {
			if speaking {
				tr.level = 0.25
			} else {
				tr.level = 0
			}
			if !e.deafened && !tr.localMuted {
				encodedCB = e.cfg.OnRemoteEncodedFrame
				deliverEncoded = true
				encodedCopy = append([]byte(nil), plain...)
				deliverPeerID = f.SenderPeerID
				deliverSpeaking = speaking
			}
			e.mu.Unlock()

			if deliverEncoded {
				encodedCB(deliverPeerID, codecID, encodedCopy, deliverSpeaking)
			}
			return
		}
		e.mu.Unlock()
		return
	}

	// Decode ADPCM24k / PCM16 via per-peer stateless-header decoder.
	adpcmDec := tr.adpcm
	pcm16Dec := tr.pcm16
	e.mu.Unlock()

	var pcm []int16
	switch codecID {
	case protocol.VoiceCodecADPCM24k:
		pcm, err = adpcmDec.Decode(plain)
	case protocol.VoiceCodecPCM16:
		pcm, err = pcm16Dec.Decode(plain)
	default:
		return
	}
	if err != nil || len(pcm) == 0 {
		return
	}
	lvl := FrameRMS(pcm)

	e.mu.Lock()
	if cur, ok := e.peers[f.SenderPeerID]; ok && !cur.info.ServerMuted {
		cur.level = lvl
		cur.speaking = speaking || lvl > 0.01
		cur.lastVoice = now
		cur.lastCodec = codecID
		cur.jb.Push(JitterPacket{
			Seq:       f.Seq,
			Timestamp: f.Timestamp,
			Codec:     codecID,
			PCM:       pcm,
			Speaking:  cur.speaking,
		}, now)
	}
	e.mu.Unlock()
}

// FeedCapturePCM processes one 20 ms 48 kHz mono microphone frame through CaptureDSP,
// optionally feeds loopback test playback (even when disconnected or muted for local mic preview),
// encodes with the active codec, encrypts, and transmits when connected and unmuted.
func (e *VoiceEngine) FeedCapturePCM(pcm48k []int16) error {
	return e.FeedCapturePCMWithHint(pcm48k, 0)
}

// FeedCapturePCMWithHint processes one 20 ms 48 kHz mono microphone frame with an optional
// upstream neural speech hint (>0 speech active, <0 pause/noise, 0 none).
func (e *VoiceEngine) FeedCapturePCMWithHint(pcm48k []int16, speechHint int8) error {
	if len(pcm48k) == 0 {
		return nil
	}
	pttActive := e.hotkey != nil && e.hotkey.IsPressed()
	res := e.dsp.ProcessWithHint(pcm48k, pttActive, speechHint)

	e.mu.Lock()
	// Always advance RTP timestamp by FrameSamples even during DTX silence or mute so pauses
	// between words never create artificial RFC 3550 jitter spikes in remote JitterBuffers.
	e.txTimestamp += FrameSamples
	frameTS := e.txTimestamp

	muted := e.muted || e.serverMuted
	loopback := e.settings.LoopbackTest
	connected := e.connected
	e.localLevel = res.Level
	e.localSpeaking = res.Speaking && (!muted || loopback)
	if e.localSpeaking {
		e.localVoiceAt = time.Now()
	}
	activeCodecID := e.activeCodec
	sendCodec := e.sendCodec
	adpcmEnc := e.adpcmEnc
	passthroughOnly := e.cfg.OnRemoteEncodedFrame != nil && activeCodecID == protocol.VoiceCodecOpus
	e.mu.Unlock()

	// Allow local loopback self-test even when disconnected (Settings mic preview) or muted
	// (so users can hear their processed voice without transmitting to teammates).
	// Preview through 48 kHz Fullband Opus when Opus is active or during offline mic preview.
	if loopback && res.Speaking {
		useOpusLoopback := !connected || activeCodecID == protocol.VoiceCodecOpus
		var decodedLoop []int16
		if useOpusLoopback {
			if lbOpus, err := e.ensureLoopbackOpus(); err == nil {
				if enc := lbOpus.Encode(res.PCM); len(enc) > 0 {
					if dec, dErr := lbOpus.Decode(enc); dErr == nil {
						decodedLoop = dec
					}
				}
			}
		}
		if len(decodedLoop) == 0 {
			enc := e.loopbackCodec.Encode(res.PCM)
			if dec, err := e.loopbackCodec.Decode(enc); err == nil {
				decodedLoop = dec
			}
		}
		if len(decodedLoop) > 0 {
			e.enqueueLoopback(decodedLoop)
		}
	}

	if muted || !res.Speaking || !connected {
		return nil
	}

	if passthroughOnly {
		return ErrOpusPassthroughOnly
	}

	var encoded []byte
	var outCodec protocol.VoiceCodec
	switch activeCodecID {
	case protocol.VoiceCodecOpus:
		opusEnc, err := e.ensureOpusEncoder()
		if err != nil {
			// Graceful fallback to ADPCM24k if WASM Opus initialization fails unexpectedly.
			encoded = adpcmEnc.Encode(res.PCM)
			outCodec = protocol.VoiceCodecADPCM24k
		} else {
			encoded = opusEnc.Encode(res.PCM)
			outCodec = protocol.VoiceCodecOpus
		}
	case protocol.VoiceCodecADPCM24k:
		encoded = adpcmEnc.Encode(res.PCM)
		outCodec = protocol.VoiceCodecADPCM24k
	default:
		if IsPassthroughCodec(sendCodec.ID()) {
			return ErrOpusPassthroughOnly
		}
		encoded = sendCodec.Encode(res.PCM)
		outCodec = sendCodec.ID()
	}
	if len(encoded) == 0 {
		return nil
	}
	return e.encryptAndTransmit(outCodec, encoded, res.Speaking, frameTS)
}

// FeedEncodedFrame encrypts and transmits a pre-encoded voice frame (such as WebView WebCodecs Opus)
// directly over the active SFU without re-encoding.
func (e *VoiceEngine) FeedEncodedFrame(codec protocol.VoiceCodec, payload []byte, speaking bool, level float32) error {
	now := time.Now()

	e.mu.Lock()
	// Always advance RTP timestamp by FrameSamples even during DTX silence or mute.
	e.txTimestamp += FrameSamples
	frameTS := e.txTimestamp

	muted := e.muted || e.serverMuted
	loopback := e.settings.LoopbackTest
	connected := e.connected
	localID := e.localPeerID
	encodedCB := e.cfg.OnRemoteEncodedFrame
	e.localLevel = float32(clampFloat64(float64(level), 0, 1))
	e.localSpeaking = speaking && (!muted || loopback)
	if e.localSpeaking {
		e.localVoiceAt = now
	}
	e.mu.Unlock()

	if len(payload) == 0 {
		return nil
	}

	if loopback {
		if codec == protocol.VoiceCodecOpus && encodedCB != nil {
			encodedCB(localID, codec, append([]byte(nil), payload...), speaking)
		} else if decCodec, err := NewCodec(codec); err == nil && !IsPassthroughCodec(codec) {
			if pcm, dErr := decCodec.Decode(payload); dErr == nil {
				e.enqueueLoopback(pcm)
			}
		}
	}

	if muted || !connected {
		return nil
	}
	return e.encryptAndTransmit(codec, payload, speaking, frameTS)
}

// PullPlaybackPCM pulls one 20 ms mixed 48 kHz mono PCM frame from all active peers'
// adaptive JitterBuffers (plus loopback test if enabled), decoding Opus strictly in sequence
// order with In-Band FEC & mid-stream PLC, smooth DTX fade-out, per-peer gain, and soft-clipping.
// When disconnected with LoopbackTest enabled, operates in LocalPreviewOnly mode without remote peers.
func (e *VoiceEngine) PullPlaybackPCM() []int16 {
	type opusDecodeReq struct {
		peerID      uint64
		jb          *JitterBuffer
		opus        *Opus48kCodec
		payload     []byte
		nextPayload []byte
		fallback    []int16
		speaking    bool
		plc         bool
		hasFuture   bool
		gain        float32
		localMuted  bool
		deafened    bool
	}

	e.mu.Lock()
	connected := e.connected
	deafened := e.deafened
	loopback := e.settings.LoopbackTest
	passthrough := e.cfg.OnRemoteEncodedFrame != nil

	inputs := make([]MixInput, 0, len(e.peers)+1)
	var opusReqs []opusDecodeReq
	if connected {
		for id, tr := range e.peers {
			if tr.info.ServerMuted {
				continue
			}
			pop := tr.jb.PopEx()
			if !pop.OK {
				continue
			}
			// Stateful 48 kHz Opus decoding runs strictly post-jitter-buffer in sequence order.
			if !passthrough && (pop.Packet.Codec == protocol.VoiceCodecOpus || (pop.PLC && tr.lastCodec == protocol.VoiceCodecOpus)) {
				if pop.PLC && !pop.HasFuture {
					// Normal end-of-talkspurt DTX silence: use JitterBuffer's smooth fade-out
					// instead of invoking Opus PLC (prevents 100 ms pitch-extrapolated tail buzz).
					if !deafened && len(pop.Packet.PCM) > 0 {
						inputs = append(inputs, MixInput{
							PeerID:     id,
							PCM:        pop.Packet.PCM,
							Gain:       tr.gain,
							LocalMuted: tr.localMuted,
						})
					}
					continue
				}
				opusReqs = append(opusReqs, opusDecodeReq{
					peerID:      id,
					jb:          tr.jb,
					opus:        tr.opus,
					payload:     pop.Packet.Payload,
					nextPayload: pop.NextPayload,
					fallback:    pop.Packet.PCM,
					speaking:    pop.Packet.Speaking,
					plc:         pop.PLC,
					hasFuture:   pop.HasFuture,
					gain:        tr.gain,
					localMuted:  tr.localMuted,
					deafened:    deafened,
				})
				continue
			}
			if deafened || len(pop.Packet.PCM) == 0 {
				continue
			}
			inputs = append(inputs, MixInput{
				PeerID:     id,
				PCM:        pop.Packet.PCM,
				Gain:       tr.gain,
				LocalMuted: tr.localMuted,
			})
		}
	}

	if loopback && len(e.loopbackQueue) > 0 {
		lbFrame := e.loopbackQueue[0]
		e.loopbackQueue = e.loopbackQueue[1:]
		inputs = append(inputs, MixInput{
			PeerID: e.localPeerID,
			PCM:    lbFrame,
			Gain:   1.0,
		})
	}
	e.mu.Unlock()

	now := time.Now()
	for _, req := range opusReqs {
		dec := req.opus
		if dec == nil {
			var err error
			dec, err = e.ensurePeerOpusDecoder(req.peerID)
			if err != nil {
				if !req.deafened && len(req.fallback) > 0 {
					inputs = append(inputs, MixInput{
						PeerID:     req.peerID,
						PCM:        req.fallback,
						Gain:       req.gain,
						LocalMuted: req.localMuted,
					})
				}
				continue
			}
		}

		var (
			pcm []int16
			err error
		)
		if req.plc {
			// Genuine mid-stream packet loss: prefer Opus In-Band FEC from seq+1, else native Opus PLC.
			if len(req.nextPayload) > 0 {
				pcm, err = dec.DecodeFEC(req.nextPayload, FrameSamples)
			}
			if err != nil || len(pcm) == 0 {
				pcm, err = dec.DecodePLC(FrameSamples)
			}
			if err != nil || len(pcm) == 0 {
				pcm = req.fallback
			}
		} else if len(req.payload) > 0 {
			pcm, err = dec.Decode(req.payload)
		}

		if len(pcm) == 0 {
			continue
		}
		if req.jb != nil {
			req.jb.UpdateLastGoodPCM(pcm)
		}
		e.mu.Lock()
		cur, ok := e.peers[req.peerID]
		mutedNow := !ok || cur.info.ServerMuted
		if !mutedNow && !req.plc {
			lvl := FrameRMS(pcm)
			cur.level = lvl
			cur.speaking = req.speaking || lvl > 0.01
			cur.lastVoice = now
		}
		e.mu.Unlock()
		if mutedNow {
			continue
		}
		if !req.deafened {
			inputs = append(inputs, MixInput{
				PeerID:     req.peerID,
				PCM:        pcm,
				Gain:       req.gain,
				LocalMuted: req.localMuted,
			})
		}
	}

	mixed := e.mixer.Mix(inputs, FrameSamples)
	// Never feed loopback playback back into the AEC playback reference (prevents self-ducking).
	if !loopback {
		e.dsp.FeedPlaybackReference(mixed)
	}
	return mixed
}

// IsServerMuted reports whether the room owner currently has the local peer server-muted.
func (e *VoiceEngine) IsServerMuted() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.serverMuted
}

// SetMuted toggles local microphone mute.
func (e *VoiceEngine) SetMuted(muted bool) {
	e.mu.Lock()
	e.muted = muted
	if muted && !e.settings.LoopbackTest {
		e.localSpeaking = false
	}
	e.mu.Unlock()
}

// SetDeafened toggles local speaker deafening (silences remote peer playback).
func (e *VoiceEngine) SetDeafened(deafened bool) {
	e.mu.Lock()
	e.deafened = deafened
	e.mu.Unlock()
}

// HotkeySupported reports whether OS-level global PTT hotkey detection is supported on this platform.
// VoiceEngine is the single owner of HotkeyMonitor so callers never need to spawn a second instance.
func (e *VoiceEngine) HotkeySupported() bool {
	if e.hotkey == nil {
		return false
	}
	return e.hotkey.Supported()
}

// SetPTTPressed updates push-to-talk active state (used by GUI window-focus fallback on non-Windows).
func (e *VoiceEngine) SetPTTPressed(active bool) {
	if e.hotkey != nil {
		e.hotkey.SetManualPressed(active)
	}
}

// SetExternalDenoiseActive updates whether an upstream neural denoiser (e.g. desktop
// AudioWorklet RNNoise WASM) is actively denoising the microphone capture stream.
func (e *VoiceEngine) SetExternalDenoiseActive(active bool) {
	if e.dsp != nil {
		e.dsp.SetExternalDenoiseActive(active)
	}
}

// SetExternalDenoise sets the exact upstream frontend neural denoiser kind
// (ExternalDenoiseDFN3, ExternalDenoiseRNNoise, or ExternalDenoiseNone).
func (e *VoiceEngine) SetExternalDenoise(kind string) {
	if e.dsp != nil {
		e.dsp.SetExternalDenoise(kind)
	}
}

// SetSettings updates DSP, hotkey, loopback, bitrate, and route preference settings live.
func (e *VoiceEngine) SetSettings(settings Settings) {
	norm := settings.Normalized()
	e.dsp.Configure(norm)
	tunnelPath := e.resolveTunnelPath()

	var (
		badgeToEmit *RouteBadge
		shouldPoll  bool
		opusEnc     *Opus48kCodec
		lbOpus      *Opus48kCodec
	)

	e.mu.Lock()
	shouldPoll = e.running && !e.closed
	prevPref := e.settings.RoutePreference
	prevHub := e.effectiveHub
	e.settings = norm
	opusEnc = e.opusEnc
	lbOpus = e.loopbackOpus
	if !norm.LoopbackTest {
		e.loopbackQueue = nil
	}

	if e.connected && prevPref != norm.RoutePreference {
		if norm.RoutePreference == "force_vps" {
			e.effectiveHub = protocol.VoiceHubVPS
			e.effectiveReason = protocol.VoiceReasonForcedVPS
			e.localFailover = false
			e.hostHealthySince = time.Time{}
		} else if e.serverRoute.ActiveHub == protocol.VoiceHubHost && e.serverRoute.HostOnline && !e.serverRoute.ForceVPS && e.hostUDPAddr != nil {
			e.effectiveHub = protocol.VoiceHubHost
			e.effectiveReason = protocol.VoiceReasonHostDirect
			e.localFailover = false
			e.hostProbeStarted = time.Now()
		}
		toast := TransitionToast(prevHub, e.effectiveHub, e.effectiveReason)
		nextBadge := e.computeBadgeLocked(tunnelPath, toast)
		e.lastBadge = nextBadge
		cp := nextBadge
		badgeToEmit = &cp
	}
	e.mu.Unlock()

	if opusEnc != nil {
		opusEnc.SetBitrate(norm.BitrateKbps)
	}
	if lbOpus != nil {
		lbOpus.SetBitrate(norm.BitrateKbps)
	}
	if shouldPoll && e.hotkey != nil {
		e.hotkey.Configure(norm.InputMode == "ptt", norm.PTTHotkey)
	}
	if badgeToEmit != nil && e.cfg.OnRouteChange != nil {
		e.cfg.OnRouteChange(*badgeToEmit)
	}
}

// SetPeerVolume sets an individual peer's playback gain (0.0..2.0) and local mute flag.
func (e *VoiceEngine) SetPeerVolume(peerID uint64, gain float32, localMute bool) {
	if peerID == 0 {
		return
	}
	if gain < 0 {
		gain = 0
	} else if gain > 2.0 {
		gain = 2.0
	}
	e.mu.Lock()
	if len(e.roster) > 0 {
		if _, inRoster := e.roster[peerID]; !inRoster {
			if _, exists := e.peers[peerID]; !exists {
				e.mu.Unlock()
				return
			}
		}
	}
	tr := e.getOrCreatePeerLocked(peerID)
	tr.gain = gain
	tr.localMuted = localMute
	e.mu.Unlock()
}

// SetSuppressHostRecovery disables automatic recovery back to Host SFU (used when a non-host
// room member explicitly requests VPS fallback via MsgVoiceHostStatus without local split-brain).
func (e *VoiceEngine) SetSuppressHostRecovery(suppress bool) {
	e.mu.Lock()
	e.suppressHostRecovery = suppress
	e.mu.Unlock()
}

// RouteBadge returns the current explicit RouteBadge without an ephemeral toast.
func (e *VoiceEngine) RouteBadge() RouteBadge {
	tunnelPath := e.resolveTunnelPath()
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.computeBadgeLocked(tunnelPath, "")
}

// Snapshot returns a full TelemetrySnapshot for GUI/bridge status rendering.
func (e *VoiceEngine) Snapshot() TelemetrySnapshot {
	now := time.Now()
	tunnelPath := e.resolveTunnelPath()
	denoiserEngine := ""
	if e.dsp != nil {
		denoiserEngine = e.dsp.ActiveDenoiserEngine()
	}
	e.mu.Lock()
	defer e.mu.Unlock()

	badge := e.computeBadgeLocked(tunnelPath, "")
	localSpeaking := e.localSpeaking && ((!e.muted && !e.serverMuted) || e.settings.LoopbackTest) && now.Sub(e.localVoiceAt) < speakingHoldDuration
	pttActive := e.hotkey != nil && e.hotkey.IsPressed()
	pttSupported := e.hotkey != nil && e.hotkey.Supported()

	activeCodecLabel := codecTelemetryLabel(e.activeCodec)
	if !e.connected && e.settings.LoopbackTest {
		activeCodecLabel = "opus_48k"
	}

	peers := make([]PeerAudioState, 0, len(e.peers))
	for id, tr := range e.peers {
		jbStats := tr.jb.Stats()
		speaking := tr.speaking && !tr.info.ServerMuted && now.Sub(tr.lastVoice) < speakingHoldDuration
		lvl := tr.level
		if !speaking {
			lvl = 0
		}
		peers = append(peers, PeerAudioState{
			PeerID:      id,
			PlayerName:  tr.info.PlayerName,
			Muted:       tr.info.Muted,
			Deafened:    tr.info.Deafened,
			ServerMuted: tr.info.ServerMuted,
			LocalMuted:  tr.localMuted,
			Gain:        tr.gain,
			Speaking:    speaking,
			Level:       lvl,
			LossPct:     jbStats.LossPct,
			JitterMs:    jbStats.JitterMs,
			IsHost:      tr.info.IsHost,
		})
	}
	sort.Slice(peers, func(i, j int) bool {
		if peers[i].IsHost != peers[j].IsHost {
			return peers[i].IsHost
		}
		return peers[i].PeerID < peers[j].PeerID
	})

	return TelemetrySnapshot{
		RouteBadge:       badge,
		ChannelID:        e.channelID,
		ChannelTitle:     e.channelTitle,
		Connected:        e.connected,
		Muted:            e.muted,
		Deafened:         e.deafened,
		ServerMuted:      e.serverMuted,
		LocalLevel:       e.localLevel,
		LocalSpeaking:    localSpeaking,
		LoopbackTest:     e.settings.LoopbackTest,
		LocalPreviewOnly: !e.connected && e.settings.LoopbackTest,
		PTTActive:        pttActive,
		PTTSupported:     pttSupported,
		ActiveCodec:      activeCodecLabel,
		DenoiserEngine:   denoiserEngine,
		Peers:            peers,
	}
}

func codecTelemetryLabel(c protocol.VoiceCodec) string {
	switch c {
	case protocol.VoiceCodecOpus:
		return "opus_48k"
	case protocol.VoiceCodecPCM16:
		return "pcm16"
	default:
		return "adpcm_24k"
	}
}

func (e *VoiceEngine) ensureOpusEncoder() (*Opus48kCodec, error) {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil, errors.New("voice engine is closed")
	}
	if e.opusEnc != nil {
		enc := e.opusEnc
		e.mu.Unlock()
		return enc, nil
	}
	kbps := e.settings.BitrateKbps
	e.mu.Unlock()

	enc, err := NewOpus48kCodec(kbps)
	if err != nil {
		return nil, err
	}

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		_ = enc.Close()
		return nil, errors.New("voice engine is closed")
	}
	if e.opusEnc != nil {
		existing := e.opusEnc
		e.mu.Unlock()
		_ = enc.Close()
		return existing, nil
	}
	e.opusEnc = enc
	latestKbps := e.settings.BitrateKbps
	e.mu.Unlock()
	if latestKbps != kbps {
		enc.SetBitrate(latestKbps)
	}
	return enc, nil
}

func (e *VoiceEngine) ensureLoopbackOpus() (*Opus48kCodec, error) {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil, errors.New("voice engine is closed")
	}
	if e.loopbackOpus != nil {
		enc := e.loopbackOpus
		e.mu.Unlock()
		return enc, nil
	}
	kbps := e.settings.BitrateKbps
	e.mu.Unlock()

	enc, err := NewOpus48kCodec(kbps)
	if err != nil {
		return nil, err
	}

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		_ = enc.Close()
		return nil, errors.New("voice engine is closed")
	}
	if e.loopbackOpus != nil {
		existing := e.loopbackOpus
		e.mu.Unlock()
		_ = enc.Close()
		return existing, nil
	}
	e.loopbackOpus = enc
	latestKbps := e.settings.BitrateKbps
	e.mu.Unlock()
	if latestKbps != kbps {
		enc.SetBitrate(latestKbps)
	}
	return enc, nil
}

func (e *VoiceEngine) ensurePeerOpusDecoder(peerID uint64) (*Opus48kCodec, error) {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil, errors.New("voice engine is closed")
	}
	if tr, ok := e.peers[peerID]; ok && tr.opus != nil {
		dec := tr.opus
		e.mu.Unlock()
		return dec, nil
	}
	e.mu.Unlock()

	dec, err := NewOpus48kCodec(opusDefaultBitrateKbps)
	if err != nil {
		return nil, err
	}

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		_ = dec.Close()
		return nil, errors.New("voice engine is closed")
	}
	tr, ok := e.peers[peerID]
	if !ok {
		e.mu.Unlock()
		_ = dec.Close()
		return nil, errors.New("peer departed")
	}
	if tr.opus != nil {
		existing := tr.opus
		e.mu.Unlock()
		_ = dec.Close()
		return existing, nil
	}
	tr.opus = dec
	e.mu.Unlock()
	return dec, nil
}

// --- Internal helpers ---

func (e *VoiceEngine) encryptAndTransmit(codec protocol.VoiceCodec, payload []byte, speaking bool, ts uint32) error {
	var keyMsgs []keyDistMsg

	e.mu.Lock()
	if !e.connected {
		e.mu.Unlock()
		return nil
	}
	e.txSeq++
	seq := e.txSeq

	e.txEpochFrames++
	if e.txEpochFrames >= maxFramesPerEpoch && e.localPeerID != 0 && e.serverRoute.KeyCoordinator == e.localPeerID {
		if msgs, err := e.rotateKeyLocked(); err == nil {
			keyMsgs = msgs
			e.txEpochFrames = 1
		}
	}

	var flags uint16
	if speaking {
		flags |= protocol.VoiceFlagSpeaking
	}
	flags = protocol.WithVoiceCodec(flags, codec)

	channelID := e.vpsChannelID
	senderID := e.localPeerID
	token := e.sessionToken
	hub := e.effectiveHub
	hostConn := e.hostConn
	hostAddr := cloneUDPAddr(e.hostUDPAddr)
	vpsMux := e.standaloneMux
	vpsAddr := cloneUDPAddr(e.vpsUDPAddr)
	sendVPS := e.cfg.SendVPS
	e.mu.Unlock()

	if len(keyMsgs) > 0 {
		e.sendKeyDistributions(keyMsgs)
	}

	epoch, ct, err := e.cipher.EncryptVoice(channelID, senderID, seq, ts, flags, payload)
	if err != nil {
		if errors.Is(err, roomcrypto.ErrUnknownEpoch) {
			return nil // Waiting for E2EE key distribution.
		}
		return err
	}

	sendToHost := hub == protocol.VoiceHubHost && hostConn != nil && hostAddr != nil
	frameToken := token
	if sendToHost {
		// Never transmit secret VPS relay SessionToken to the Host SFU.
		frameToken = 0
	}

	frame := protocol.EncodeVoiceFrame(protocol.VoiceFrame{
		SessionToken: frameToken,
		ChannelID:    channelID,
		SenderPeerID: senderID,
		Epoch:        epoch,
		Seq:          seq,
		Timestamp:    ts,
		Flags:        flags,
		Payload:      ct,
	})

	if sendToHost {
		_, err = hostConn.WriteToUDP(frame, hostAddr)
		return err
	}
	if sendVPS != nil {
		return sendVPS(frame)
	}
	if vpsMux != nil && vpsAddr != nil {
		return vpsMux.SendTo(vpsAddr, frame)
	}
	return nil
}

func (e *VoiceEngine) monitorLoop(ctx context.Context) {
	defer e.wg.Done()

	pingTicker := time.NewTicker(e.cfg.PingInterval)
	defer pingTicker.Stop()

	healthInterval := e.cfg.PingInterval / 2
	if healthInterval > 100*time.Millisecond {
		healthInterval = 100 * time.Millisecond
	}
	if healthInterval < 25*time.Millisecond {
		healthInterval = 25 * time.Millisecond
	}
	healthTicker := time.NewTicker(healthInterval)
	defer healthTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-pingTicker.C:
			e.sendPeriodicPings()
		case <-healthTicker.C:
			e.runHealthCheck()
		}
	}
}

func (e *VoiceEngine) playbackLoop(ctx context.Context) {
	defer e.wg.Done()
	ticker := time.NewTicker(FrameDurationMs * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			pcm := e.PullPlaybackPCM()
			if e.cfg.OnPlaybackFrame != nil {
				e.cfg.OnPlaybackFrame(pcm)
			}
		}
	}
}

func (e *VoiceEngine) levelsLoop(ctx context.Context) {
	defer e.wg.Done()
	ticker := time.NewTicker(levelsReportInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if e.cfg.OnLevels != nil {
				e.cfg.OnLevels(e.Snapshot())
			}
		}
	}
}

func (e *VoiceEngine) canRecoverToHostLocked() bool {
	if !e.serverRoute.HostOnline || e.serverRoute.ForceVPS || e.settings.RoutePreference != "auto" || e.suppressHostRecovery || e.hostUDPAddr == nil {
		return false
	}
	if e.localFailover || e.serverRoute.ActiveHub == protocol.VoiceHubHost {
		return true
	}
	if e.serverRoute.ActiveHub == protocol.VoiceHubVPS && e.serverRoute.Reason == protocol.VoiceReasonHostDegraded {
		// If this client is the Room Host itself, pinging its own local HostSFU (0ms RTT)
		// does not mean remote Guests recovered, and VoiceEngine does not know the bound
		// HostSFU port if HostVoicePort==0; agent.go owns HostSFU port re-announcement.
		if self, ok := e.roster[e.localPeerID]; ok && self.IsHost {
			return false
		}
		return true
	}
	return false
}

func (e *VoiceEngine) sendPeriodicPings() {
	var keyMsgs []keyDistMsg
	e.mu.Lock()
	if !e.connected {
		e.mu.Unlock()
		return
	}
	hub := e.effectiveHub
	probeHost := e.canRecoverToHostLocked()
	// Retry any previously failed E2EE key distributions on the periodic tick,
	// and rotate keys on a time schedule even when the coordinator is silent/muted
	// so long-lived channels never approach 16-bit seq or 32-bit timestamp wraparound.
	if e.localPeerID != 0 && e.serverRoute.KeyCoordinator == e.localPeerID {
		if !e.epochStartedAt.IsZero() && time.Since(e.epochStartedAt) >= maxEpochAge {
			if msgs, err := e.rotateKeyLocked(); err == nil {
				keyMsgs = msgs
			}
		} else {
			keyMsgs = e.ensureAndCollectKeysLocked()
		}
	}
	e.mu.Unlock()

	if len(keyMsgs) > 0 {
		e.sendKeyDistributions(keyMsgs)
	}
	if hub == protocol.VoiceHubHost {
		e.sendPing(protocol.VoiceHubHost)
	} else {
		e.sendPing(protocol.VoiceHubVPS)
		if probeHost {
			e.sendPing(protocol.VoiceHubHost)
		}
	}
}

func (e *VoiceEngine) sendPing(hub protocol.VoiceHubMode) {
	e.sendPingWithChallenge(hub, 0)
}

func (e *VoiceEngine) sendPingWithChallenge(hub protocol.VoiceHubMode, challenge uint64) {
	now := time.Now()
	nonce := randomUint64()

	e.mu.Lock()
	if !e.connected {
		e.mu.Unlock()
		return
	}
	if hub == protocol.VoiceHubHost && e.hostConn == nil && e.hostUDPAddr != nil && e.running {
		_ = e.ensureHostSocketLocked()
	}
	frameToken := e.sessionToken
	if hub == protocol.VoiceHubHost {
		// Never transmit secret VPS relay SessionToken in Host SFU pings.
		frameToken = 0
		challenge = 0
	}
	frame := protocol.EncodeVoicePingFrame(protocol.VoicePingFrame{
		IsPong:       false,
		SessionToken: frameToken,
		ChannelID:    e.vpsChannelID,
		SenderPeerID: e.localPeerID,
		Nonce:        nonce,
		Timestamp:    now.UnixNano(),
		Challenge:    challenge,
	})

	hostConn := e.hostConn
	hostAddr := cloneUDPAddr(e.hostUDPAddr)
	vpsMux := e.standaloneMux
	vpsAddr := cloneUDPAddr(e.vpsUDPAddr)
	sendVPS := e.cfg.SendVPS

	canSend := false
	if hub == protocol.VoiceHubHost && hostConn != nil && hostAddr != nil {
		canSend = true
	} else if hub == protocol.VoiceHubVPS && (sendVPS != nil || (vpsMux != nil && vpsAddr != nil)) {
		canSend = true
	}
	if canSend {
		e.pendingPings[nonce] = pendingPing{
			hub:              hub,
			sentAt:           now,
			isChallengeReply: challenge != 0,
		}
	}
	e.mu.Unlock()

	if !canSend {
		return
	}
	if hub == protocol.VoiceHubHost {
		_, _ = hostConn.WriteToUDP(frame, hostAddr)
	} else if sendVPS != nil {
		_ = sendVPS(frame)
	} else if vpsMux != nil && vpsAddr != nil {
		_ = vpsMux.SendTo(vpsAddr, frame)
	}
}

func (e *VoiceEngine) runHealthCheck() {
	now := time.Now()
	expireAfter := e.cfg.PingInterval * 2
	if expireAfter < 500*time.Millisecond {
		expireAfter = 500 * time.Millisecond
	}
	tunnelPath := e.resolveTunnelPath()

	var (
		badgeToEmit *RouteBadge
		statusToSig *protocol.VoiceHostStatusReport
	)

	e.mu.Lock()
	// Expire unanswered pings to keep per-hub packet loss telemetry accurate.
	for nonce, rec := range e.pendingPings {
		if now.Sub(rec.sentAt) > expireAfter {
			delete(e.pendingPings, nonce)
			if rec.hub == protocol.VoiceHubHost {
				e.hostHealth.recordLoss()
			} else {
				e.vpsHealth.recordLoss()
			}
		}
	}

	badgeToEmit, statusToSig = e.evaluateStateLocked(now, tunnelPath)
	e.mu.Unlock()

	if badgeToEmit != nil && e.cfg.OnRouteChange != nil {
		e.cfg.OnRouteChange(*badgeToEmit)
	}
	if statusToSig != nil && e.cfg.SendSignaling != nil {
		_ = e.cfg.SendSignaling(protocol.MsgVoiceHostStatus, *statusToSig)
	}
}

// evaluateStateLocked drives the Dual-Mode SFU failover & hysteresis recovery state machine.
// Caller must hold e.mu.
func (e *VoiceEngine) evaluateStateLocked(now time.Time, tunnelPath netstack.PathKind) (*RouteBadge, *protocol.VoiceHostStatusReport) {
	if !e.connected {
		return nil, nil
	}

	prevHub := e.effectiveHub
	prevBadge := e.lastBadge
	var statusReport *protocol.VoiceHostStatusReport

	hostEligible := e.serverRoute.HostOnline &&
		!e.serverRoute.ForceVPS &&
		e.settings.RoutePreference == "auto" &&
		e.hostUDPAddr != nil

	if e.effectiveHub == protocol.VoiceHubHost {
		if !hostEligible {
			e.effectiveHub = protocol.VoiceHubVPS
			if e.settings.RoutePreference == "force_vps" || e.serverRoute.ForceVPS {
				e.effectiveReason = protocol.VoiceReasonForcedVPS
			} else {
				e.effectiveReason = protocol.VoiceReasonHostOffline
			}
			e.hostHealthySince = time.Time{}
			e.hostDegradedSince = time.Time{}
		} else {
			lastRef := e.hostHealth.lastAlive
			timeout := e.cfg.HostTimeout
			if lastRef.IsZero() {
				// Allow 2x HostTimeout during initial cold-start probe so WireGuard handshake
				// and Host SFU ACL sync can settle without premature failover to VPS.
				lastRef = e.hostProbeStarted
				timeout = e.cfg.HostTimeout * 2
			}
			if !lastRef.IsZero() && now.Sub(lastRef) > timeout {
				// Host SFU heartbeat/audio timeout -> immediate failover to VPS SFU.
				e.localFailover = true
				e.effectiveHub = protocol.VoiceHubVPS
				e.effectiveReason = protocol.VoiceReasonHostOffline
				e.hostHealthySince = time.Time{}
				e.hostDegradedSince = time.Time{}
				statusReport = &protocol.VoiceHostStatusReport{
					ChannelID: e.channelID,
					Ready:     false,
					Degraded:  true,
				}
			} else {
				degraded := (e.hostHealth.hasRTT && e.hostHealth.rttMs > e.cfg.DegradedRTTMs) ||
					e.hostHealth.lossPct() > e.cfg.DegradedLossPct
				if degraded {
					if e.hostDegradedSince.IsZero() {
						e.hostDegradedSince = now
					} else if now.Sub(e.hostDegradedSince) >= e.cfg.DegradedWindow {
						e.localFailover = true
						e.effectiveHub = protocol.VoiceHubVPS
						e.effectiveReason = protocol.VoiceReasonHostDegraded
						e.hostHealthySince = time.Time{}
						e.hostDegradedSince = time.Time{}
						statusReport = &protocol.VoiceHostStatusReport{
							ChannelID: e.channelID,
							Ready:     false,
							Degraded:  true,
						}
					}
				} else {
					e.hostDegradedSince = time.Time{}
				}
			}
		}
	} else if e.effectiveHub == protocol.VoiceHubVPS {
		canRecover := e.canRecoverToHostLocked()
		if canRecover {
			hostAlive := !e.hostHealth.lastAlive.IsZero() && now.Sub(e.hostHealth.lastAlive) <= e.cfg.HostTimeout
			hostQualityOK := (!e.hostHealth.hasRTT || e.hostHealth.rttMs <= e.cfg.DegradedRTTMs) &&
				e.hostHealth.lossPct() <= e.cfg.DegradedLossPct
			if hostAlive && hostQualityOK {
				if e.hostHealthySince.IsZero() {
					e.hostHealthySince = now
				} else if now.Sub(e.hostHealthySince) >= e.cfg.RecoveryStableWindow {
					// Hysteresis satisfied -> report host recovery so server restores ActiveHub=host.
					statusReport = &protocol.VoiceHostStatusReport{
						ChannelID: e.channelID,
						Ready:     true,
						Degraded:  false,
					}
					if e.localFailover || e.serverRoute.ActiveHub == protocol.VoiceHubHost {
						// Local failover recovery: smoothly switch back to Host SFU immediately.
						e.localFailover = false
						e.effectiveHub = protocol.VoiceHubHost
						e.effectiveReason = protocol.VoiceReasonHostDirect
						e.hostDegradedSince = time.Time{}
					} else {
						// Server-coordinated HostDegraded recovery: wait for server VoiceRouteUpdate
						// to switch the whole channel together, and rate-limit repeated Ready reports.
						e.hostHealthySince = now
					}
				}
			} else {
				e.hostHealthySince = time.Time{}
			}
		} else {
			e.hostHealthySince = time.Time{}
		}
	}

	toast := TransitionToast(prevHub, e.effectiveHub, e.effectiveReason)
	nextBadge := e.computeBadgeLocked(tunnelPath, toast)
	if nextBadge.Mode != prevBadge.Mode || nextBadge.ActiveHub != prevBadge.ActiveHub ||
		nextBadge.Reason != prevBadge.Reason || toast != "" {
		e.lastBadge = nextBadge
		cp := nextBadge
		return &cp, statusReport
	}
	e.lastBadge = nextBadge
	return nil, statusReport
}

func (e *VoiceEngine) computeBadgeLocked(tunnelPath netstack.PathKind, toast string) RouteBadge {
	if !e.connected {
		return BuildRouteBadge(false, "", netstack.PathUnknown, "", 0, 0, "")
	}

	var rttMs, lossPct float64
	if e.effectiveHub == protocol.VoiceHubHost {
		rttMs = e.hostHealth.rttMs
		lossPct = e.hostHealth.lossPct()
	} else {
		rttMs = e.vpsHealth.rttMs
		lossPct = e.vpsHealth.lossPct()
	}

	// Factor in active peers' jitter buffer loss if higher than heartbeat loss.
	if len(e.peers) > 0 {
		var sumLoss float64
		var activeCount int
		for _, tr := range e.peers {
			st := tr.jb.Stats()
			if st.Received > 0 || st.Lost > 0 {
				sumLoss += st.LossPct
				activeCount++
			}
		}
		if activeCount > 0 {
			avgPeerLoss := sumLoss / float64(activeCount)
			if avgPeerLoss > lossPct {
				lossPct = avgPeerLoss
			}
		}
	}

	if tunnelPath == netstack.PathUnknown && e.cfg.TunnelPath == nil && e.hostUDPAddr != nil && e.hostUDPAddr.IP.IsLoopback() {
		tunnelPath = netstack.PathLAN
	}

	return BuildRouteBadge(true, e.effectiveHub, tunnelPath, e.effectiveReason, rttMs, lossPct, toast)
}

func (e *VoiceEngine) ensureHostSocketLocked() error {
	if e.hostConn != nil || !e.running {
		return nil
	}
	if e.cfg.HostPacketConn != nil {
		conn := e.cfg.HostPacketConn
		e.cfg.HostPacketConn = nil
		e.hostConn = conn
		ctx := e.runCtx
		e.wg.Add(1)
		go e.hostReadLoop(ctx, conn)
		return nil
	}
	if e.hostUDPAddr == nil {
		return nil
	}
	wildcardAddr := "0.0.0.0:0"
	if e.hostUDPAddr.IP.To4() == nil {
		wildcardAddr = "[::]:0"
	}
	bindAddr := e.cfg.HostBindAddr
	if bindAddr == "" {
		bindAddr = wildcardAddr
	}
	listenOn := func(addr string) (*net.UDPConn, error) {
		ua, err := net.ResolveUDPAddr("udp", addr)
		if err != nil {
			return nil, fmt.Errorf("resolve host voice client addr %q: %w", addr, err)
		}
		conn, err := net.ListenUDP("udp", ua)
		if err != nil {
			return nil, fmt.Errorf("listen host voice client socket %q: %w", addr, err)
		}
		return conn, nil
	}
	conn, err := listenOn(bindAddr)
	if err != nil && bindAddr != wildcardAddr {
		// Fall back to wildcard if the virtual IP is temporarily not bindable yet.
		conn, err = listenOn(wildcardAddr)
	}
	if err != nil {
		return err
	}
	_ = conn.SetReadBuffer(1 << 20)
	_ = conn.SetWriteBuffer(1 << 20)
	e.hostConn = conn

	ctx := e.runCtx
	e.wg.Add(1)
	go e.hostReadLoop(ctx, conn)
	return nil
}

func (e *VoiceEngine) hostReadLoop(ctx context.Context, conn PacketConn) {
	defer e.wg.Done()
	buf := make([]byte, 4096)
	for {
		n, src, err := conn.ReadFromUDP(buf)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		if n <= 0 {
			continue
		}
		pkt := buf[:n]
		e.handleInbound(protocol.ClassifyPacket(pkt), src, pkt, true)
	}
}

func (e *VoiceEngine) ensureStandaloneMuxLocked() error {
	if e.cfg.SendVPS != nil || e.standaloneMux != nil || e.vpsUDPAddr == nil || !e.running {
		return nil
	}
	var uplink netstack.PhysicalUplink
	if !netstack.IsLoopbackTarget(e.vpsAddrStr) {
		uplink = netstack.DetectPhysicalUplink()
	}
	mux, err := netstack.ListenDualStackWithBypass("0.0.0.0:0", "[::]:0", uplink)
	if err != nil {
		return fmt.Errorf("listen standalone voice mux: %w", err)
	}
	e.standaloneMux = mux
	mux.RunDispatch(e.runCtx, func(kind protocol.PacketKind, src *net.UDPAddr, payload []byte) {
		e.handleInbound(kind, src, payload, false)
	})
	return nil
}

func (e *VoiceEngine) nextSafeEpochLocked(curEp uint16) uint16 {
	base := curEp
	if minEp := e.serverRoute.MinEpoch; minEp != 0 {
		if base == 0 || uint16(minEp-base) < 0x8000 {
			base = minEp
		}
	}
	nextEp := base + 1
	if nextEp == 0 {
		nextEp = 1
	}
	return nextEp
}

func (e *VoiceEngine) ensureAndCollectKeysLocked() []keyDistMsg {
	ep, key, ok := e.cipher.CurrentEpoch()
	if !ok {
		newKey, err := roomcrypto.RandomKey()
		if err != nil {
			return nil
		}
		ep = e.nextSafeEpochLocked(0)
		if err := e.cipher.SetEpochKey(ep, newKey); err != nil {
			return nil
		}
		e.txEpochFrames = 0
		e.epochStartedAt = time.Now()
		key = newKey
	} else if e.epochStartedAt.IsZero() {
		e.epochStartedAt = time.Now()
	}
	return e.sealKeysForPeersLocked(ep, key)
}

func (e *VoiceEngine) rotateKeyLocked() ([]keyDistMsg, error) {
	curEp, _, _ := e.cipher.CurrentEpoch()
	nextEp := e.nextSafeEpochLocked(curEp)
	newKey, err := roomcrypto.RandomKey()
	if err != nil {
		return nil, err
	}
	if err := e.cipher.SetEpochKey(nextEp, newKey); err != nil {
		return nil, err
	}
	e.txEpochFrames = 0
	e.epochStartedAt = time.Now()
	e.distributedKeys = make(map[uint64]distributedKeyRecord)
	return e.sealKeysForPeersLocked(nextEp, newKey), nil
}

func (e *VoiceEngine) sealKeysForPeersLocked(epoch uint16, roomKey [roomcrypto.KeySize]byte) []keyDistMsg {
	if len(e.roster) == 0 {
		return nil
	}
	var msgs []keyDistMsg
	ctxInfo := keyContext(e.channelID, epoch)
	fromPub := e.keyPair.PublicKeyBase64()

	for id, member := range e.roster {
		if id == e.localPeerID || member.VoicePubKey == "" {
			continue
		}
		if rec, ok := e.distributedKeys[id]; ok && rec.epoch == epoch && rec.pubKey == member.VoicePubKey {
			continue
		}
		peerPub, err := roomcrypto.ParseKeyBase64(member.VoicePubKey)
		if err != nil {
			continue
		}
		nonceB64, sealedB64, err := roomcrypto.SealKey(e.keyPair.Private, peerPub, roomKey, ctxInfo)
		if err != nil {
			continue
		}
		msgs = append(msgs, keyDistMsg{
			targetPeerID: id,
			targetPubKey: member.VoicePubKey,
			epoch:        epoch,
			payload: protocol.VoiceKeyDistribute{
				ChannelID:    e.channelID,
				TargetPeerID: id,
				FromPeerID:   e.localPeerID,
				FromPubKey:   fromPub,
				Epoch:        epoch,
				NonceBase64:  nonceB64,
				SealedKeyB64: sealedB64,
			},
		})
	}
	return msgs
}

func (e *VoiceEngine) sendKeyDistributions(msgs []keyDistMsg) {
	if len(msgs) == 0 || e.cfg.SendSignaling == nil {
		return
	}
	for _, m := range msgs {
		if err := e.cfg.SendSignaling(protocol.MsgVoiceKeyDistribute, m.payload); err == nil {
			e.mu.Lock()
			if curEp, _, ok := e.cipher.CurrentEpoch(); ok && curEp == m.epoch {
				e.distributedKeys[m.targetPeerID] = distributedKeyRecord{
					epoch:  m.epoch,
					pubKey: m.targetPubKey,
				}
			}
			e.mu.Unlock()
		}
	}
}

func (e *VoiceEngine) getOrCreatePeerLocked(peerID uint64) *peerTrack {
	if tr, ok := e.peers[peerID]; ok {
		return tr
	}
	info := e.roster[peerID]
	if info.PeerID == 0 {
		info.PeerID = peerID
	}
	tr := &peerTrack{
		info:  info,
		gain:  1.0,
		jb:    NewJitterBuffer(),
		adpcm: NewADPCM24kCodec(),
		pcm16: NewPCM16Codec(),
	}
	e.peers[peerID] = tr
	return tr
}

func (e *VoiceEngine) enqueueLoopback(pcm []int16) {
	cp := append([]int16(nil), pcm...)
	e.mu.Lock()
	if len(e.loopbackQueue) >= maxLoopbackQueueFrames {
		e.loopbackQueue = e.loopbackQueue[1:]
	}
	e.loopbackQueue = append(e.loopbackQueue, cp)
	e.mu.Unlock()
}

func keyContext(channelID string, epoch uint16) string {
	return fmt.Sprintf("voice:%s:%d", channelID, epoch)
}

func isZeroKey(k [roomcrypto.KeySize]byte) bool {
	for _, b := range k {
		if b != 0 {
			return false
		}
	}
	return true
}

func randomUint64() uint64 {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return binary.BigEndian.Uint64(b[:])
}

func randomTxState() (uint16, uint32) {
	var b [6]byte
	_, _ = rand.Read(b[:])
	seq := binary.BigEndian.Uint16(b[0:2])
	// Mask top bit so initial RTP timestamp has 31 bits of entropy while leaving >12 hours before uint32 wrap.
	ts := binary.BigEndian.Uint32(b[2:6]) & 0x7FFFFFFF
	if ts == 0 {
		ts = FrameSamples
	}
	return seq, ts
}
