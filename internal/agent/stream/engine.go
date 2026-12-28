package stream

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ljyloi/lanparty/internal/agent/netstack"
	"github.com/ljyloi/lanparty/internal/agent/opuswasm"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

// PathChecker inspects the underlying WireGuard transport path to a peer.
// If it returns netstack.PathRelay, video transmission to/from that peer is strictly blocked.
type PathChecker func(peerID uint64) (kind netstack.PathKind, rtt time.Duration)

// DirectEnsurer triggers an on-demand /32 direct P2P shortcut for non-host tree edges.
type DirectEnsurer interface {
	EnsureDirect(ctx context.Context, targetPeerID uint64, reason string) (bool, netstack.PathKind)
}

type directShortcutToucher interface {
	Touch(peerID uint64)
}

type broadcasterPipelineSpec struct {
	sourceID     string
	sourceKind   string
	sourcePID    uint32
	width        int
	height       int
	fps          int
	bitrateKbps  int
	audioEnabled bool
}

// SignalingSender transmits control-plane signaling envelopes to the room server.
type SignalingSender func(msgType protocol.MessageType, payload any) error

// PacketConn abstracts a bound virtual-IP UDP socket (*net.UDPConn on desktop,
// or *tunnel.VirtualUDPConn on Android/custom-TUN builds).
type PacketConn interface {
	ReadFromUDP(b []byte) (int, *net.UDPAddr, error)
	WriteToUDP(b []byte, addr *net.UDPAddr) (int, error)
	LocalAddr() net.Addr
	Close() error
}

// EngineConfig configures a live stream Engine bound to the agent's virtual IP.
type EngineConfig struct {
	LocalPeerID      uint64
	LocalVirtualIP   string
	LocalRole        protocol.Role
	HostPeerID       uint64
	TopologyMode     protocol.TopologyMode
	HubPeerID        uint64
	ListenPort       uint16     // 0 = ephemeral (tests); production uses protocol.DefaultStreamUDPPort (48200)
	PacketConn       PacketConn // optional pre-bound virtual-IP UDP socket (e.g. InterceptTUN VirtualUDPConn on Android)
	AllowRelay       bool
	UploadBudgetMbps int

	SendSignaling     SignalingSender
	PathCheck         PathChecker
	DirectEnsurer     DirectEnsurer
	BulkDroppedFn     func() uint64
	SourceFactory     func(req protocol.StreamStartRequest, target ABRTarget) FrameSource
	AudioFactory      func(req protocol.StreamStartRequest) AudioSource
	OnFrame           func(frame DecodedFrame)
	OnAudio           func(audio DecodedAudio)
	OnStateChange     func(snap TelemetrySnapshot)
	PacerInterval     time.Duration
	WatchdogInterval  time.Duration
	NACKDelay         time.Duration
	ParentSilenceTime time.Duration
}

// TelemetrySnapshot is the UI-safe state & metrics view of the live stream engine.
type TelemetrySnapshot struct {
	RoomActive         bool                           `json:"room_active"`
	Mode               string                         `json:"mode"` // "idle" | "broadcasting" | "watching" | "relaying"
	Stream             *protocol.StreamInfo           `json:"stream,omitempty"`
	Topology           *protocol.StreamTopologyEvent  `json:"topology,omitempty"`
	LocalPeerID        uint64                         `json:"local_peer_id"`
	LocalPort          uint16                         `json:"local_port"`
	Depth              int                            `json:"depth"`
	ParentPeerID       uint64                         `json:"parent_peer_id,omitempty"`
	ParentName         string                         `json:"parent_name,omitempty"`
	ParentPathLabel    string                         `json:"parent_path_label,omitempty"`
	Children           []protocol.StreamChildEndpoint `json:"children,omitempty"`
	Codec              protocol.StreamCodec           `json:"codec,omitempty"`
	AudioCodec         protocol.StreamAudioCodec      `json:"audio_codec,omitempty"`
	DecodeHint         string                         `json:"decode_hint,omitempty"`
	Width              int                            `json:"width"`
	Height             int                            `json:"height"`
	FPS                int                            `json:"fps"`
	TargetBitrateKbps  int                            `json:"target_bitrate_kbps"`
	SendKbps           uint32                         `json:"send_kbps"`
	RecvKbps           uint32                         `json:"recv_kbps"`
	RelayMbps          float64                        `json:"relay_mbps"`
	LossPercent        float64                        `json:"loss_percent"`
	RTTMs              int                            `json:"rtt_ms"`
	PacketsSent        uint64                         `json:"packets_sent"`
	PacketsRecv        uint64                         `json:"packets_recv"`
	FramesDelivered    uint64                         `json:"frames_delivered"`
	NACKsSent          uint64                         `json:"nacks_sent"`
	LocalNACKHits      uint64                         `json:"local_nack_hits"`
	BulkDropped        uint64                         `json:"bulk_dropped"`
	AllowRelay         bool                           `json:"allow_relay"`
	UploadBudgetMbps   int                            `json:"upload_budget_mbps"`
	RelayBlocked       bool                           `json:"relay_blocked"`
	RelayBlockedReason string                         `json:"relay_blocked_reason,omitempty"`
	PausedByBackground bool                           `json:"paused_by_background"`
}

// Engine coordinates P2P live stream UDP transport, 2ms interleaved pacing, Depth-1 cut-through
// relay, receiver frame reassembly, 3-layer ABR, and strict VPS zero-video-traffic enforcement.
type Engine struct {
	cfg EngineConfig

	conn      PacketConn
	localPort uint16

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	topoMu       sync.RWMutex
	topologyMode protocol.TopologyMode
	ownerPeerID  uint64
	hubPeerID    uint64

	mu               sync.Mutex
	closed           bool
	sendSig          SignalingSender
	allowRelay       bool
	uploadBudgetMbps int
	windowVisible    bool
	pausedByBg       bool
	watchingDesired  bool
	hwDecoders       []protocol.StreamCodec
	swDecoders       []protocol.StreamCodec
	lastStartReq     protocol.StreamStartRequest

	roomStream       *protocol.StreamInfo
	topology         *protocol.StreamTopologyEvent
	activeStreamID   string
	activeStreamHash uint32
	mode             string // "idle" | "broadcasting" | "watching" | "relaying"
	depth            int
	parentPeerID     uint64
	parentName       string
	parentAddr       *net.UDPAddr
	parentPathLabel  string
	decodeHint       string
	children         []protocol.StreamChildEndpoint
	childByID        map[uint64]*net.UDPAddr

	// blockMu protects VPS relay cutoff state independently of mu so the 600+ pps UDP
	// pacing hot path never contends with or deadlocks against Engine lifecycle transitions.
	blockMu          sync.RWMutex
	blockedPeers     map[uint64]bool
	relayBlocked     bool
	relayBlockReason string

	// Broadcaster pipeline.
	source                      FrameSource
	audioSource                 AudioSource
	broadcasterAudioMu          sync.Mutex
	broadcasterAudioActive      bool
	broadcasterAudioGen         uint64
	broadcasterAudioOpusFailed  bool
	broadcasterAudioOpus        *StereoOpusCodec
	broadcasterAudioADPCM       *StereoADPCMCodec
	negotiatedAudioCodec        protocol.StreamAudioCodec
	broadcasterActualAudioCodec protocol.StreamAudioCodec
	abr                         *ABRController
	broadcasterPacer            *InterleavedPacer
	broadcasterCache            *RetransmitCache
	seqCounter                  atomic.Uint32
	audioSeqCounter             atomic.Uint32
	broadcasterFrameSeq         atomic.Uint32
	broadcasterTarget           ABRTarget
	broadcasterActualCodec      protocol.StreamCodec
	broadcasterSpec             broadcasterPipelineSpec

	// Viewer + Depth-1 Relay pipeline.
	receiver   *FrameReceiver
	relay      *CutThroughRelay
	relayPacer *InterleavedPacer

	// Rate computation.
	lastRateAt        time.Time
	lastSentBytes     uint64
	lastRelayBytes    uint64
	sendKbps          uint32
	relayMbps         float64
	lastBulkDropCheck uint64
}

// NewEngine binds a virtual-IP-only UDP socket (or uses cfg.PacketConn) and starts background receive/maintenance loops.
// It strictly refuses to bind to wildcard 0.0.0.0 / :: addresses.
func NewEngine(cfg EngineConfig) (*Engine, error) {
	ip := net.ParseIP(cfg.LocalVirtualIP)
	if ip == nil || ip.IsUnspecified() {
		return nil, fmt.Errorf("stream engine requires an explicit non-wildcard bind IP, got %q", cfg.LocalVirtualIP)
	}
	if cfg.UploadBudgetMbps < 0 {
		cfg.UploadBudgetMbps = 12
	}
	if cfg.PacerInterval <= 0 {
		cfg.PacerInterval = defaultPacerInterval
	}
	if cfg.WatchdogInterval <= 0 {
		cfg.WatchdogInterval = time.Second
	}

	var conn PacketConn
	if cfg.PacketConn != nil {
		conn = cfg.PacketConn
	} else {
		bindAddr := net.JoinHostPort(ip.String(), strconv.Itoa(int(cfg.ListenPort)))
		udpAddr, err := net.ResolveUDPAddr("udp", bindAddr)
		if err != nil {
			return nil, fmt.Errorf("resolve stream udp addr %s: %w", bindAddr, err)
		}
		udpConn, err := net.ListenUDP("udp", udpAddr)
		if err != nil {
			return nil, fmt.Errorf("bind stream udp %s: %w", bindAddr, err)
		}
		_ = udpConn.SetReadBuffer(2 * 1024 * 1024)
		_ = udpConn.SetWriteBuffer(2 * 1024 * 1024)
		conn = udpConn
	}

	localUDP, ok := conn.LocalAddr().(*net.UDPAddr)
	if !ok || localUDP == nil || localUDP.IP == nil || localUDP.IP.IsUnspecified() {
		_ = conn.Close()
		return nil, fmt.Errorf("stream engine requires a non-wildcard UDP local address, got %v", conn.LocalAddr())
	}
	actualPort := uint16(localUDP.Port)
	ctx, cancel := context.WithCancel(context.Background())

	e := &Engine{
		cfg:              cfg,
		conn:             conn,
		localPort:        actualPort,
		ctx:              ctx,
		cancel:           cancel,
		topologyMode:     cfg.TopologyMode,
		hubPeerID:        cfg.HubPeerID,
		sendSig:          cfg.SendSignaling,
		allowRelay:       cfg.AllowRelay,
		uploadBudgetMbps: cfg.UploadBudgetMbps,
		windowVisible:    true,
		hwDecoders:       []protocol.StreamCodec{protocol.StreamCodecH264},
		swDecoders:       []protocol.StreamCodec{protocol.StreamCodecH264},
		mode:             "idle",
		childByID:        make(map[uint64]*net.UDPAddr),
		blockedPeers:     make(map[uint64]bool),
		lastRateAt:       time.Now(),
	}

	e.wg.Add(2)
	go e.readLoop()
	go e.maintenanceLoop()
	return e, nil
}

// SetTopology dynamically updates the room's active topology (Star vs Mesh) and designated
// Star Hub / Room Owner so direct shortcut decisions stay accurate without restarting the stream.
func (e *Engine) SetTopology(mode protocol.TopologyMode, ownerPeerID, hubPeerID uint64) {
	e.topoMu.Lock()
	if mode != "" {
		e.topologyMode = mode
	}
	if ownerPeerID != 0 {
		e.ownerPeerID = ownerPeerID
	}
	e.hubPeerID = hubPeerID
	e.topoMu.Unlock()
}

func (e *Engine) needsShortcut(remotePeerID uint64) bool {
	if remotePeerID == 0 {
		return false
	}
	e.topoMu.RLock()
	mode := e.topologyMode
	hubID := e.hubPeerID
	e.topoMu.RUnlock()
	if mode == protocol.TopologyMesh {
		return false
	}
	if hubID != 0 {
		return e.cfg.LocalPeerID != hubID && remotePeerID != hubID
	}
	return e.cfg.LocalRole != protocol.RoleHost && remotePeerID != e.cfg.HostPeerID
}

// LocalPort returns the actual bound virtual-IP UDP port (e.g. 48200, or ephemeral in tests).
func (e *Engine) LocalPort() uint16 {
	return e.localPort
}

// SetSignalingSender replaces the signaling sender after a WebSocket reconnect.
func (e *Engine) SetSignalingSender(fn SignalingSender) {
	e.mu.Lock()
	e.sendSig = fn
	e.mu.Unlock()
}

// SetPreferences updates the user's anti-PCDN relay toggle and upload budget cap.
func (e *Engine) SetPreferences(allowRelay bool, uploadBudgetMbps int) {
	if uploadBudgetMbps < 0 {
		uploadBudgetMbps = 12
	}
	e.mu.Lock()
	changed := e.allowRelay != allowRelay || e.uploadBudgetMbps != uploadBudgetMbps
	e.allowRelay = allowRelay
	e.uploadBudgetMbps = uploadBudgetMbps
	if e.relay != nil {
		e.relay.SetAllowRelay(allowRelay)
	}
	var targetSrc FrameSource
	var newTarget ABRTarget
	var hasNewTarget bool
	if e.abr != nil {
		target := e.abr.SetUploadBudgetAndFanout(uploadBudgetMbps, max(1, len(e.children)))
		e.broadcasterTarget = target
		targetSrc = e.source
		newTarget = target
		hasNewTarget = targetSrc != nil
		if e.broadcasterPacer != nil {
			e.broadcasterPacer.SetTargetKbps(target.BitrateKbps)
		}
	}
	watching := e.watchingDesired && e.mode != "broadcasting" && e.roomStream != nil
	streamID := e.activeStreamID
	sendSig := e.sendSig
	hw := append([]protocol.StreamCodec(nil), e.hwDecoders...)
	sw := append([]protocol.StreamCodec(nil), e.swDecoders...)
	e.mu.Unlock()

	if hasNewTarget {
		targetSrc.SetTarget(newTarget)
	}

	// If currently subscribed, push updated relay preference & upload budget to the tree scheduler.
	if changed && watching && sendSig != nil && streamID != "" {
		_ = sendSig(protocol.MsgStreamSubscribe, protocol.StreamSubscribeRequest{
			StreamID:          streamID,
			HWDecoders:        hw,
			SWDecoders:        sw,
			SupportsAudioOpus: true,
			AllowRelay:        allowRelay,
			UploadBudgetMbps:  uploadBudgetMbps,
			StreamPort:        e.localPort,
		})
	}
	e.notifyState()
}

// SetDecoders updates the viewer's advertised hardware and software decoder codecs.
func (e *Engine) SetDecoders(hw, sw []protocol.StreamCodec) {
	e.mu.Lock()
	e.hwDecoders = append([]protocol.StreamCodec(nil), hw...)
	e.swDecoders = append([]protocol.StreamCodec(nil), sw...)
	e.mu.Unlock()
}

// StartBroadcast requests the room's single-broadcaster lock via signaling and prepares the capture pipeline.
func (e *Engine) StartBroadcast(req protocol.StreamStartRequest) error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return errors.New("stream engine closed")
	}
	sendSig := e.sendSig
	if req.StreamPort == 0 {
		req.StreamPort = e.localPort
	}
	if req.UploadBudgetMbps < 0 {
		req.UploadBudgetMbps = e.uploadBudgetMbps
	} else {
		// Sync local broadcaster budget (including 0 = unlimited) so ABR matches modal selection.
		e.uploadBudgetMbps = req.UploadBudgetMbps
	}
	if req.Codec == "" {
		req.Codec = protocol.StreamCodecSynthetic
	}
	if req.Width <= 0 {
		req.Width = 1280
	}
	if req.Height <= 0 {
		req.Height = 720
	}
	if req.FPS <= 0 {
		req.FPS = 30
	}
	if req.BitrateKbps <= 0 {
		req.BitrateKbps = 3000
	}
	req.SupportsAudioOpus = true
	e.lastStartReq = req
	e.mu.Unlock()

	if sendSig == nil {
		return errors.New("signaling unavailable")
	}
	return sendSig(protocol.MsgStreamStart, req)
}

// StopBroadcast stops the room's active stream (for broadcaster or host).
func (e *Engine) StopBroadcast(reason string) error {
	e.mu.Lock()
	sendSig := e.sendSig
	streamID := e.activeStreamID
	if streamID == "" && e.roomStream != nil {
		streamID = e.roomStream.StreamID
	}
	e.mu.Unlock()
	if sendSig == nil {
		return errors.New("signaling unavailable")
	}
	return sendSig(protocol.MsgStreamStop, protocol.StreamStopRequest{
		StreamID: streamID,
		Reason:   reason,
	})
}

// Watch subscribes this peer to the currently active room live stream.
func (e *Engine) Watch() error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return errors.New("stream engine closed")
	}
	if e.roomStream == nil {
		e.mu.Unlock()
		return errors.New("no active stream in room")
	}
	if e.roomStream.StreamerPeerID == e.cfg.LocalPeerID {
		e.mu.Unlock()
		return errors.New("broadcaster cannot watch own stream")
	}
	e.watchingDesired = true
	e.pausedByBg = false
	streamID := e.roomStream.StreamID
	allowRelay := e.allowRelay
	budget := e.uploadBudgetMbps
	hw := append([]protocol.StreamCodec(nil), e.hwDecoders...)
	sw := append([]protocol.StreamCodec(nil), e.swDecoders...)
	sendSig := e.sendSig
	e.mu.Unlock()

	if sendSig == nil {
		return errors.New("signaling unavailable")
	}
	return sendSig(protocol.MsgStreamSubscribe, protocol.StreamSubscribeRequest{
		StreamID:          streamID,
		HWDecoders:        hw,
		SWDecoders:        sw,
		SupportsAudioOpus: true,
		AllowRelay:        allowRelay,
		UploadBudgetMbps:  budget,
		StreamPort:        e.localPort,
	})
}

// LeaveWatch unsubscribes this peer from watching (and migrates any Depth-2 children cleanly).
func (e *Engine) LeaveWatch(reason string) error {
	var detached detachedPipelines
	e.mu.Lock()
	e.watchingDesired = false
	e.pausedByBg = false
	streamID := e.activeStreamID
	if streamID == "" && e.roomStream != nil {
		streamID = e.roomStream.StreamID
	}
	sendSig := e.sendSig
	oldRelayPacer, oldRx := e.detachViewerLocked()
	detached.add(nil, oldRelayPacer)
	detached.addReceiver(oldRx)
	if e.mode != "broadcasting" {
		e.mode = "idle"
		e.depth = 0
		e.parentPeerID = 0
		e.parentName = ""
		e.parentAddr = nil
		e.parentPathLabel = ""
		e.decodeHint = ""
		e.sendKbps = 0
		e.relayMbps = 0
		e.children = nil
		e.childByID = make(map[uint64]*net.UDPAddr)
	}
	e.mu.Unlock()

	detached.stop()
	e.notifyState()

	if sendSig != nil && streamID != "" {
		return sendSig(protocol.MsgStreamUnsubscribe, protocol.StreamUnsubscribeRequest{
			StreamID: streamID,
			Reason:   reason,
		})
	}
	return nil
}

// SetWindowVisible implements tray/background auto-pause: when minimized or hidden to tray,
// a viewer automatically pauses video pull (letting the server migrate any Depth-2 children first).
func (e *Engine) SetWindowVisible(visible bool) {
	e.mu.Lock()
	if e.windowVisible == visible {
		e.mu.Unlock()
		return
	}
	e.windowVisible = visible
	if !visible {
		// Only auto-pause viewers/relays; never silently stop an active broadcaster!
		if (e.mode == "watching" || e.mode == "relaying") && e.activeStreamID != "" {
			var detached detachedPipelines
			streamID := e.activeStreamID
			sendSig := e.sendSig
			e.pausedByBg = true
			oldRelayPacer, oldRx := e.detachViewerLocked()
			detached.add(nil, oldRelayPacer)
			detached.addReceiver(oldRx)
			e.mu.Unlock()

			detached.stop()
			if sendSig != nil {
				_ = sendSig(protocol.MsgStreamUnsubscribe, protocol.StreamUnsubscribeRequest{
					StreamID: streamID,
					Reason:   "window_hidden",
				})
			}
			e.notifyState()
			return
		}
		e.mu.Unlock()
		return
	}

	// Window became visible again: if auto-paused and stream is still active, re-subscribe automatically.
	resume := e.pausedByBg && e.watchingDesired && e.roomStream != nil && e.roomStream.StreamerPeerID != e.cfg.LocalPeerID
	e.pausedByBg = false
	e.mu.Unlock()

	if resume {
		_ = e.Watch()
	} else {
		e.notifyState()
	}
}

type detachedPipelines struct {
	src       FrameSource
	audioSrc  AudioSource
	audioEncs []*StereoOpusCodec
	receivers []*FrameReceiver
	pacers    []*InterleavedPacer
}

func (d *detachedPipelines) add(src FrameSource, p *InterleavedPacer) {
	if src != nil {
		d.src = src
	}
	if p != nil {
		d.pacers = append(d.pacers, p)
	}
}

func (d *detachedPipelines) addAudio(a AudioSource) {
	if a != nil {
		d.audioSrc = a
	}
}

func (d *detachedPipelines) addAudioEnc(enc *StereoOpusCodec) {
	if enc != nil {
		d.audioEncs = append(d.audioEncs, enc)
	}
}

func (d *detachedPipelines) addReceiver(rx *FrameReceiver) {
	if rx != nil {
		d.receivers = append(d.receivers, rx)
	}
}

func (d *detachedPipelines) stop() {
	if d.src != nil {
		d.src.Close()
	}
	if d.audioSrc != nil {
		d.audioSrc.Close()
	}
	for _, enc := range d.audioEncs {
		if enc != nil {
			_ = enc.Close()
		}
	}
	for _, rx := range d.receivers {
		if rx != nil {
			rx.Close()
		}
	}
	for _, p := range d.pacers {
		if p != nil {
			p.Stop()
		}
	}
}

// ApplyStreamSync reconciles local broadcaster/viewer/relay pipelines with the server's authoritative state.
func (e *Engine) ApplyStreamSync(evt protocol.StreamSyncEvent) {
	var detached detachedPipelines
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return
	}

	if !evt.Active || evt.Stream == nil {
		e.roomStream = nil
		e.topology = nil
		e.activeStreamID = ""
		e.activeStreamHash = 0
		e.negotiatedAudioCodec = ""
		e.watchingDesired = false
		e.pausedByBg = false
		s, a, enc, p := e.detachBroadcasterLocked()
		detached.add(s, p)
		detached.addAudio(a)
		detached.addAudioEnc(enc)
		vp, vr := e.detachViewerLocked()
		detached.add(nil, vp)
		detached.addReceiver(vr)
		e.mode = "idle"
		e.depth = 0
		e.children = nil
		e.childByID = make(map[uint64]*net.UDPAddr)
		e.parentPeerID = 0
		e.parentName = ""
		e.parentAddr = nil
		e.parentPathLabel = ""
		e.decodeHint = ""
		e.sendKbps = 0
		e.relayMbps = 0
		e.mu.Unlock()

		e.clearBlockedPeers()
		detached.stop()
		e.notifyState()
		return
	}

	var ops pendingSourceOps
	cpInfo := *evt.Stream
	e.roomStream = &cpInfo
	if evt.Topology != nil {
		e.applyTopologyLocked(*evt.Topology, &detached, &ops)
	}
	e.mu.Unlock()

	detached.stop()
	e.runPendingSourceOps(ops)
	e.notifyState()
}

// ApplyTopology applies a standalone StreamTopologyEvent update.
func (e *Engine) ApplyTopology(topo protocol.StreamTopologyEvent) {
	var detached detachedPipelines
	var ops pendingSourceOps
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return
	}
	if !topo.Active {
		e.roomStream = nil
		e.topology = nil
		e.activeStreamID = ""
		e.activeStreamHash = 0
		e.negotiatedAudioCodec = ""
		e.watchingDesired = false
		e.pausedByBg = false
		s, a, enc, p := e.detachBroadcasterLocked()
		detached.add(s, p)
		detached.addAudio(a)
		detached.addAudioEnc(enc)
		vp, vr := e.detachViewerLocked()
		detached.add(nil, vp)
		detached.addReceiver(vr)
		e.mode = "idle"
		e.depth = 0
		e.children = nil
		e.childByID = make(map[uint64]*net.UDPAddr)
		e.parentPeerID = 0
		e.parentName = ""
		e.parentAddr = nil
		e.parentPathLabel = ""
		e.decodeHint = ""
		e.sendKbps = 0
		e.relayMbps = 0
		e.mu.Unlock()

		e.clearBlockedPeers()
		detached.stop()
		e.notifyState()
		return
	}
	e.applyTopologyLocked(topo, &detached, &ops)
	e.mu.Unlock()

	detached.stop()
	e.runPendingSourceOps(ops)
	e.notifyState()
}

type pendingSourceOps struct {
	startSrc        FrameSource
	startAudio      AudioSource
	startAudioGen   uint64
	startStreamID   string
	startStreamHash uint32

	setCodecSrc FrameSource
	setCodec    protocol.StreamCodec

	setTargetSrc FrameSource
	setTarget    ABRTarget
	hasTarget    bool
}

func (e *Engine) runPendingSourceOps(ops pendingSourceOps) {
	if ops.startSrc != nil {
		e.mu.Lock()
		stillCurrent := !e.closed && e.source == ops.startSrc
		e.mu.Unlock()
		if stillCurrent {
			streamID := ops.startStreamID
			streamHash := ops.startStreamHash
			_ = ops.startSrc.Start(e.ctx, func(frame EncodedFrame) {
				e.onBroadcasterEncodedFrame(streamID, streamHash, frame)
			})
		}
	}
	if ops.startAudio != nil {
		e.mu.Lock()
		stillCurrent := !e.closed && e.audioSource == ops.startAudio
		e.mu.Unlock()
		if stillCurrent {
			streamHash := ops.startStreamHash
			audioGen := ops.startAudioGen
			_ = ops.startAudio.Start(e.ctx, func(af AudioFrame) {
				e.onBroadcasterAudioFrame(streamHash, audioGen, af)
			})
		}
	}
	if ops.setCodecSrc != nil && ops.setCodec != "" {
		if cs, ok := ops.setCodecSrc.(CodecSwitchableSource); ok {
			cs.SetCodec(ops.setCodec)
		}
	}
	if ops.setTargetSrc != nil && ops.hasTarget {
		ops.setTargetSrc.SetTarget(ops.setTarget)
	}
}

func (e *Engine) applyTopologyLocked(topo protocol.StreamTopologyEvent, detached *detachedPipelines, ops *pendingSourceOps) {
	prevNegotiatedCodec := protocol.StreamCodec("")
	if e.topology != nil {
		prevNegotiatedCodec = e.topology.NegotiatedCodec
	}
	cpTopo := topo
	cpTopo.Nodes = append([]protocol.StreamTreeEdge(nil), topo.Nodes...)
	e.topology = &cpTopo

	streamChanged := e.activeStreamID != topo.StreamID
	if topo.NegotiatedCodec != "" && topo.NegotiatedCodec != prevNegotiatedCodec {
		e.broadcasterActualCodec = ""
	}
	e.activeStreamID = topo.StreamID
	e.activeStreamHash = HashStreamID(topo.StreamID)
	if topo.NegotiatedAudioCodec != "" {
		e.negotiatedAudioCodec = topo.NegotiatedAudioCodec
	} else if e.roomStream != nil && e.roomStream.AudioCodec != "" {
		e.negotiatedAudioCodec = e.roomStream.AudioCodec
	} else {
		// Un-upgraded v0.8.x server omits NegotiatedAudioCodec -> stay on ADPCM for full compatibility.
		e.negotiatedAudioCodec = protocol.StreamAudioCodecADPCM
	}
	if e.negotiatedAudioCodec == protocol.StreamAudioCodecOpus && e.roomStream != nil && e.roomStream.AudioEnabled {
		opuswasm.Prewarm()
	}

	// Find local node in topology.
	var myEdge *protocol.StreamTreeEdge
	nameByPeer := make(map[uint64]string, len(topo.Nodes))
	for i := range topo.Nodes {
		nameByPeer[topo.Nodes[i].PeerID] = topo.Nodes[i].PlayerName
		if topo.Nodes[i].PeerID == e.cfg.LocalPeerID {
			edge := topo.Nodes[i]
			myEdge = &edge
		}
	}

	if myEdge == nil {
		// We are in the room, a stream is live, and we are neither broadcasting nor subscribed.
		s, a, enc, p := e.detachBroadcasterLocked()
		detached.add(s, p)
		detached.addAudio(a)
		detached.addAudioEnc(enc)
		vp, vr := e.detachViewerLocked()
		detached.add(nil, vp)
		detached.addReceiver(vr)
		if !e.pausedByBg {
			e.watchingDesired = false
		}
		e.mode = "idle"
		e.depth = 0
		e.parentPeerID = 0
		e.parentName = ""
		e.parentAddr = nil
		e.children = nil
		e.childByID = make(map[uint64]*net.UDPAddr)
		return
	}

	e.depth = myEdge.Depth
	e.decodeHint = myEdge.DecodeHint
	e.children = append([]protocol.StreamChildEndpoint(nil), myEdge.Children...)
	e.childByID = make(map[uint64]*net.UDPAddr, len(myEdge.Children))
	pacerChildren := make([]PacerChild, 0, len(myEdge.Children))
	childIDs := make([]uint64, 0, len(myEdge.Children))
	for _, ch := range myEdge.Children {
		addr := ResolveUDPAddr(ch.VirtualIP, ch.StreamPort)
		if addr != nil {
			e.childByID[ch.PeerID] = addr
			pacerChildren = append(pacerChildren, PacerChild{
				PeerID: ch.PeerID,
				Addr:   addr,
			})
			childIDs = append(childIDs, ch.PeerID)
		}
		e.maybeEnsureDirectEdgeLocked(ch.PeerID)
	}

	if myEdge.Depth == 0 {
		// We are the Broadcaster (Root).
		vp, vr := e.detachViewerLocked()
		detached.add(nil, vp)
		detached.addReceiver(vr)
		e.mode = "broadcasting"
		e.parentPeerID = 0
		e.parentName = ""
		e.parentAddr = nil

		wantSpec := e.currentBroadcasterSpecLocked()
		if streamChanged || e.broadcasterPacer == nil || e.broadcasterSpec != wantSpec {
			e.startBroadcasterLocked(detached, ops)
		} else if topo.NegotiatedCodec != "" && e.source != nil {
			ops.setCodecSrc = e.source
			ops.setCodec = topo.NegotiatedCodec
		}
		if e.abr != nil {
			e.abr.SyncChildren(childIDs)
			target := e.abr.SetUploadBudgetAndFanout(e.uploadBudgetMbps, max(1, len(pacerChildren)))
			e.broadcasterTarget = target
			if e.source != nil {
				ops.setTargetSrc = e.source
				ops.setTarget = target
				ops.hasTarget = true
			}
			if e.broadcasterPacer != nil {
				e.broadcasterPacer.SetTargetKbps(target.BitrateKbps)
			}
		}
		if e.broadcasterPacer != nil {
			if wantSpec.audioEnabled {
				effectiveAudio := e.negotiatedAudioCodec
				if e.broadcasterActualAudioCodec != "" {
					effectiveAudio = e.broadcasterActualAudioCodec
				}
				e.broadcasterPacer.SetOverheadKbps(streamAudioOverheadKbps(effectiveAudio))
			} else {
				e.broadcasterPacer.SetOverheadKbps(0)
			}
			e.broadcasterPacer.SetChildren(pacerChildren)
		}
		return
	}

	// We are a Viewer (Depth-1 Relay or Depth-2 Leaf).
	s, a, enc, p := e.detachBroadcasterLocked()
	detached.add(s, p)
	detached.addAudio(a)
	detached.addAudioEnc(enc)
	if len(pacerChildren) > 0 && e.allowRelay {
		e.mode = "relaying"
	} else {
		e.mode = "watching"
	}
	e.parentPeerID = myEdge.ParentPeerID
	e.parentName = nameByPeer[myEdge.ParentPeerID]
	e.parentAddr = ResolveUDPAddr(myEdge.ParentIP, myEdge.ParentPort)
	e.maybeEnsureDirectEdgeLocked(myEdge.ParentPeerID)

	now := time.Now()
	if streamChanged || e.receiver == nil {
		e.startViewerLocked(myEdge.ParentPeerID, uint8(myEdge.Depth), detached)
	} else {
		e.receiver.UpdateParent(myEdge.ParentPeerID, uint8(myEdge.Depth), now)
	}
	if e.relayPacer != nil && e.roomStream != nil {
		e.relayPacer.SetTargetKbps(e.roomStream.BitrateKbps)
		if e.roomStream.AudioEnabled {
			e.relayPacer.SetOverheadKbps(streamAudioOverheadKbps(e.negotiatedAudioCodec))
		} else {
			e.relayPacer.SetOverheadKbps(0)
		}
	}
	if e.relay != nil {
		e.relay.SetAllowRelay(e.allowRelay)
		e.relay.SetNegotiatedAudioCodec(e.negotiatedAudioCodec)
		e.relay.SetChildren(pacerChildren)
	}
}

func streamAudioOverheadKbps(codec protocol.StreamAudioCodec) int {
	if codec == protocol.StreamAudioCodecOpus {
		return 180 // 128 kbps Stereo Opus + 28B header/50pps headroom
	}
	return 500 // 387 kbps Stereo ADPCM + 28B header/50pps headroom
}

func (e *Engine) maybeEnsureDirectEdgeLocked(remotePeerID uint64) {
	if remotePeerID == 0 || e.cfg.DirectEnsurer == nil {
		return
	}
	// Mesh topology already maintains direct/punched tunnels with all peers, and Star topology
	// already maintains a direct/punched tunnel with the designated Star Hub. Only non-Hub <-> non-Hub
	// tree edges in Star topology request an on-demand /32 direct WireGuard shortcut.
	if !e.needsShortcut(remotePeerID) {
		return
	}
	ensurer := e.cfg.DirectEnsurer
	ctx := e.ctx
	go func() {
		probeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		_, _ = ensurer.EnsureDirect(probeCtx, remotePeerID, "live_stream")
	}()
}

func (e *Engine) currentBroadcasterSpecLocked() broadcasterPipelineSpec {
	spec := broadcasterPipelineSpec{
		sourceID:     e.lastStartReq.SourceID,
		sourceKind:   e.lastStartReq.SourceKind,
		sourcePID:    e.lastStartReq.SourcePID,
		width:        e.lastStartReq.Width,
		height:       e.lastStartReq.Height,
		fps:          e.lastStartReq.FPS,
		bitrateKbps:  e.lastStartReq.BitrateKbps,
		audioEnabled: e.lastStartReq.AudioEnabled,
	}
	if e.roomStream != nil {
		spec.width = e.roomStream.Width
		spec.height = e.roomStream.Height
		spec.fps = e.roomStream.FPS
		spec.bitrateKbps = e.roomStream.BitrateKbps
		spec.audioEnabled = e.roomStream.AudioEnabled
	}
	return spec
}

func (e *Engine) startBroadcasterLocked(detached *detachedPipelines, ops *pendingSourceOps) {
	oldS, oldA, oldEnc, oldP := e.detachBroadcasterLocked()
	detached.add(oldS, oldP)
	detached.addAudio(oldA)
	detached.addAudioEnc(oldEnc)

	info := e.roomStream
	req := e.lastStartReq
	reqW, reqH, reqFPS, reqBr := 1280, 720, 30, 3000
	title := "LANParty Live"
	codec := protocol.StreamCodecSynthetic
	audioEnabled := req.AudioEnabled
	if info != nil {
		reqW = info.Width
		reqH = info.Height
		reqFPS = info.FPS
		reqBr = info.BitrateKbps
		title = info.Title
		codec = info.Codec
		audioEnabled = info.AudioEnabled
	}
	if e.topology != nil && e.topology.NegotiatedCodec != "" {
		codec = e.topology.NegotiatedCodec
	}
	req.Title = title
	req.Codec = codec
	req.Width = reqW
	req.Height = reqH
	req.FPS = reqFPS
	req.BitrateKbps = reqBr
	req.AudioEnabled = audioEnabled

	e.abr = NewABRController(ABRConfig{
		RequestedWidth:   reqW,
		RequestedHeight:  reqH,
		RequestedFPS:     reqFPS,
		RequestedBitrate: reqBr,
		UploadBudgetMbps: e.uploadBudgetMbps,
	})
	if e.cfg.BulkDroppedFn != nil {
		e.abr.SetInitialBulkDrops(e.cfg.BulkDroppedFn())
	}
	e.broadcasterTarget = e.abr.Target()
	e.broadcasterActualCodec = ""
	e.broadcasterActualAudioCodec = ""
	e.broadcasterSpec = e.currentBroadcasterSpecLocked()
	e.broadcasterCache = NewRetransmitCache(defaultCacheSize, defaultCacheTTL)
	e.broadcasterPacer = NewInterleavedPacer(e.sendUDPToPeer, e.cfg.PacerInterval, e.broadcasterTarget.BitrateKbps)
	if audioEnabled {
		e.broadcasterPacer.SetOverheadKbps(streamAudioOverheadKbps(e.negotiatedAudioCodec))
		if e.negotiatedAudioCodec == protocol.StreamAudioCodecOpus {
			opuswasm.Prewarm()
		}
	}
	e.broadcasterPacer.Start()

	e.broadcasterAudioMu.Lock()
	e.broadcasterAudioGen++
	audioGen := e.broadcasterAudioGen
	e.broadcasterAudioActive = true
	e.broadcasterAudioOpusFailed = false
	e.broadcasterAudioMu.Unlock()

	var (
		src      FrameSource
		audioSrc AudioSource
	)
	if e.cfg.SourceFactory != nil {
		src = e.cfg.SourceFactory(req, e.broadcasterTarget)
		if e.cfg.AudioFactory != nil && audioEnabled {
			audioSrc = e.cfg.AudioFactory(req)
		}
	} else {
		platReq := req
		if e.cfg.AudioFactory != nil {
			platReq.AudioEnabled = false
		}
		src, audioSrc = NewPlatformSources(platReq, e.broadcasterTarget)
		if e.cfg.AudioFactory != nil && audioEnabled {
			audioSrc = e.cfg.AudioFactory(req)
		}
	}
	if src == nil {
		src = NewSyntheticSource(title, e.broadcasterTarget)
	}
	e.source = src
	e.audioSource = audioSrc

	ops.startSrc = src
	ops.startAudio = audioSrc
	ops.startAudioGen = audioGen
	ops.startStreamID = e.activeStreamID
	ops.startStreamHash = e.activeStreamHash
}

func (e *Engine) detachBroadcasterLocked() (FrameSource, AudioSource, *StereoOpusCodec, *InterleavedPacer) {
	src := e.source
	audioSrc := e.audioSource
	pacer := e.broadcasterPacer
	e.source = nil
	e.audioSource = nil
	e.broadcasterPacer = nil
	e.broadcasterCache = nil
	e.abr = nil
	e.broadcasterActualCodec = ""
	e.broadcasterActualAudioCodec = ""

	e.broadcasterAudioMu.Lock()
	e.broadcasterAudioActive = false
	e.broadcasterAudioOpusFailed = false
	audioEnc := e.broadcasterAudioOpus
	e.broadcasterAudioOpus = nil
	e.broadcasterAudioADPCM = nil
	e.broadcasterAudioMu.Unlock()

	return src, audioSrc, audioEnc, pacer
}

func (e *Engine) startViewerLocked(parentPeerID uint64, hopDepth uint8, detached *detachedPipelines) {
	vp, vr := e.detachViewerLocked()
	detached.add(nil, vp)
	detached.addReceiver(vr)

	if e.negotiatedAudioCodec == protocol.StreamAudioCodecOpus && e.roomStream != nil && e.roomStream.AudioEnabled {
		opuswasm.Prewarm()
	}

	streamID := e.activeStreamID
	streamHash := e.activeStreamHash

	if e.cfg.BulkDroppedFn != nil {
		e.lastBulkDropCheck = e.cfg.BulkDroppedFn()
	}
	e.relayPacer = NewInterleavedPacer(e.sendUDPToPeer, e.cfg.PacerInterval, 3000)
	e.relayPacer.Start()
	e.relay = NewCutThroughRelay(
		e.relayPacer,
		NewRetransmitCache(defaultCacheSize, defaultCacheTTL),
		func(subType PacketSubType, payload []byte) {
			e.sendControlToParent(streamHash, subType, payload)
		},
		func() {
			e.reportParentStatus(streamID, e.cfg.LocalPeerID, true, false, 0)
		},
	)
	e.relay.SetAllowRelay(e.allowRelay)
	e.relay.SetNegotiatedAudioCodec(e.negotiatedAudioCodec)

	e.receiver = NewFrameReceiver(ReceiverConfig{
		LocalPeerID:        e.cfg.LocalPeerID,
		StreamID:           streamID,
		ParentPeerID:       parentPeerID,
		HopDepth:           hopDepth,
		NACKDelay:          e.cfg.NACKDelay,
		ParentSilenceLimit: e.cfg.ParentSilenceTime,
		SendControl: func(subType PacketSubType, payload []byte) {
			e.sendControlToParent(streamHash, subType, payload)
		},
		OnFrame: func(frame DecodedFrame) {
			if e.cfg.OnFrame != nil {
				e.cfg.OnFrame(frame)
			}
		},
		OnAudio: func(audio DecodedAudio) {
			if e.cfg.OnAudio != nil {
				e.cfg.OnAudio(audio)
			}
		},
		OnParentSilence: func(silentParent uint64) {
			e.onParentSilence(streamID, silentParent)
		},
		OnLatencyBreach: func(slowParent uint64, rttMs int) {
			e.reportParentStatus(streamID, slowParent, false, true, rttMs)
		},
	})
}

func (e *Engine) detachViewerLocked() (*InterleavedPacer, *FrameReceiver) {
	pacer := e.relayPacer
	rx := e.receiver
	e.relayPacer = nil
	e.relay = nil
	e.receiver = nil
	return pacer, rx
}

func (e *Engine) onBroadcasterAudioFrame(streamHash uint32, audioGen uint64, af AudioFrame) {
	e.mu.Lock()
	pacer := e.broadcasterPacer
	activeHash := e.activeStreamHash
	targetAudioCodec := e.negotiatedAudioCodec
	e.mu.Unlock()
	if pacer == nil || activeHash != streamHash {
		return
	}

	var payload []byte
	wireCodec := protocol.StreamAudioCodecADPCM
	opusJustFailed := false

	if len(af.PCM) > 0 {
		e.broadcasterAudioMu.Lock()
		if !e.broadcasterAudioActive || e.broadcasterAudioGen != audioGen {
			e.broadcasterAudioMu.Unlock()
			return
		}
		if targetAudioCodec == protocol.StreamAudioCodecOpus && !e.broadcasterAudioOpusFailed {
			if e.broadcasterAudioOpus == nil {
				if enc, err := NewStereoOpusCodec(StreamAudioOpusBitrateKbps); err == nil {
					e.broadcasterAudioOpus = enc
				} else {
					e.broadcasterAudioOpusFailed = true
					opusJustFailed = true
				}
			}
			if e.broadcasterAudioOpus != nil {
				if pkt := e.broadcasterAudioOpus.Encode(af.PCM); len(pkt) > 0 && len(pkt) <= MaxFragmentPayload {
					payload = pkt
					wireCodec = protocol.StreamAudioCodecOpus
				}
			}
		}
		if len(payload) == 0 {
			if e.broadcasterAudioADPCM == nil {
				e.broadcasterAudioADPCM = NewStereoADPCMCodec()
			}
			payload = e.broadcasterAudioADPCM.Encode(af.PCM)
			wireCodec = protocol.StreamAudioCodecADPCM
		}
		e.broadcasterAudioMu.Unlock()
	} else if len(af.Payload) > 0 {
		payload = af.Payload
		if af.Codec != "" {
			wireCodec = af.Codec
		}
	}

	if opusJustFailed {
		e.mu.Lock()
		if e.activeStreamHash == streamHash && e.broadcasterPacer == pacer {
			e.broadcasterActualAudioCodec = protocol.StreamAudioCodecADPCM
			pacer.SetOverheadKbps(streamAudioOverheadKbps(protocol.StreamAudioCodecADPCM))
		}
		e.mu.Unlock()
	}

	// Re-check broadcaster active state and negotiated codec before enqueueing so an in-flight
	// Opus packet is never emitted after a mid-encode downgrade to ADPCM (or after detach).
	e.mu.Lock()
	stillActive := e.broadcasterPacer == pacer && e.activeStreamHash == streamHash
	curAudioCodec := e.negotiatedAudioCodec
	e.mu.Unlock()
	if !stillActive {
		return
	}
	if wireCodec == protocol.StreamAudioCodecOpus && curAudioCodec != protocol.StreamAudioCodecOpus {
		if len(af.PCM) == 0 {
			return
		}
		e.broadcasterAudioMu.Lock()
		if !e.broadcasterAudioActive || e.broadcasterAudioGen != audioGen {
			e.broadcasterAudioMu.Unlock()
			return
		}
		if e.broadcasterAudioADPCM == nil {
			e.broadcasterAudioADPCM = NewStereoADPCMCodec()
		}
		payload = e.broadcasterAudioADPCM.Encode(af.PCM)
		wireCodec = protocol.StreamAudioCodecADPCM
		e.broadcasterAudioMu.Unlock()
	}

	if len(payload) == 0 || len(payload) > MaxFragmentPayload {
		return
	}

	var buf [MaxPacketSize]byte
	hdr := PacketHeader{
		SubType:     PacketAudio,
		Flags:       MakeAudioHeaderFlags(wireCodec),
		StreamHash:  streamHash,
		Seq:         e.audioSeqCounter.Add(1),
		TimestampUs: af.TimestampUs,
		FragIdx:     0,
		FragCnt:     1,
		PayloadLen:  uint16(len(payload)),
	}
	pkt, err := EncodePacket(buf[:0], hdr, payload)
	if err != nil {
		return
	}
	pacer.EnqueueAll(pkt, true)
}

func (e *Engine) onBroadcasterEncodedFrame(streamID string, streamHash uint32, frame EncodedFrame) {
	e.mu.Lock()
	pacer := e.broadcasterPacer
	cache := e.broadcasterCache
	activeHash := e.activeStreamHash
	if activeHash == streamHash && frame.Codec != "" {
		e.broadcasterActualCodec = frame.Codec
	}
	e.mu.Unlock()
	if pacer == nil || cache == nil || activeHash != streamHash {
		return
	}

	// Assign a monotonic engine-wide FrameID so updating broadcaster parameters (which recreates
	// FrameSource on the same StreamID) never resets FrameID back to 1 and black-screens viewers.
	frameID := e.broadcasterFrameSeq.Add(1)

	// Deliver a local preview copy to OnFrame so the broadcaster sees their own preview cleanly.
	if e.cfg.OnFrame != nil {
		e.cfg.OnFrame(DecodedFrame{
			StreamID:    streamID,
			FrameID:     frameID,
			Codec:       frame.Codec,
			IsKeyframe:  frame.IsKeyframe,
			TimestampUs: frame.TimestampUs,
			Payload:     frame.Payload,
		})
	}

	payload := frame.Payload
	if len(payload) == 0 {
		return
	}
	fragCnt := (len(payload) + MaxFragmentPayload - 1) / MaxFragmentPayload
	if fragCnt > MaxFragmentsPerFrame {
		return
	}
	flags := MakeHeaderFlags(frame.Codec, frame.IsKeyframe, false)
	now := time.Now()
	var buf [MaxPacketSize]byte

	for i := 0; i < fragCnt; i++ {
		start := i * MaxFragmentPayload
		end := start + MaxFragmentPayload
		if end > len(payload) {
			end = len(payload)
		}
		seq := e.seqCounter.Add(1)
		hdr := PacketHeader{
			SubType:     PacketVideo,
			Flags:       flags,
			StreamHash:  streamHash,
			Seq:         seq,
			FrameID:     frameID,
			TimestampUs: frame.TimestampUs,
			FragIdx:     uint16(i),
			FragCnt:     uint16(fragCnt),
			PayloadLen:  uint16(end - start),
		}
		pkt, err := EncodePacket(buf[:0], hdr, payload[start:end])
		if err != nil {
			continue
		}
		cache.Put(seq, pkt, now)
		pacer.EnqueueAll(pkt, frame.IsKeyframe)
	}
}

// sendUDPToPeer enforces the strict VPS Zero-Video-Traffic invariant before every UDP write.
func (e *Engine) sendUDPToPeer(peerID uint64, addr *net.UDPAddr, data []byte) error {
	if addr == nil || len(data) == 0 {
		return nil
	}
	if e.isPeerRelayBlocked(peerID) {
		return errors.New("vps relay blocked for live stream")
	}
	_, err := e.conn.WriteToUDP(data, addr)
	return err
}

func (e *Engine) clearBlockedPeers() {
	e.blockMu.Lock()
	e.blockedPeers = make(map[uint64]bool)
	e.relayBlocked = false
	e.relayBlockReason = ""
	e.blockMu.Unlock()
}

func (e *Engine) isPeerRelayBlocked(peerID uint64) bool {
	if peerID == 0 {
		return false
	}
	if e.cfg.PathCheck != nil {
		kind, _ := e.cfg.PathCheck(peerID)
		if kind == netstack.PathRelay {
			e.blockMu.Lock()
			e.blockedPeers[peerID] = true
			e.relayBlocked = true
			e.relayBlockReason = "检测到链路降级为 VPS 中继，已自动阻断视频流量以保护服务器带宽"
			e.blockMu.Unlock()
			return true
		}
		// Path recovered to Direct P2P: unblock immediately without waiting for the 1s watchdog tick.
		e.blockMu.Lock()
		if e.blockedPeers[peerID] {
			delete(e.blockedPeers, peerID)
			if len(e.blockedPeers) == 0 {
				e.relayBlocked = false
				e.relayBlockReason = ""
			}
		}
		e.blockMu.Unlock()
		return false
	}
	e.blockMu.RLock()
	blocked := e.blockedPeers[peerID]
	e.blockMu.RUnlock()
	return blocked
}

func (e *Engine) sendControlToParent(streamHash uint32, subType PacketSubType, payload []byte) {
	e.mu.Lock()
	parentID := e.parentPeerID
	parentAddr := e.parentAddr
	e.mu.Unlock()
	if parentID == 0 || parentAddr == nil {
		return
	}
	if e.isPeerRelayBlocked(parentID) {
		return
	}
	pkt, err := EncodePacket(nil, PacketHeader{
		SubType:    subType,
		StreamHash: streamHash,
		PayloadLen: uint16(len(payload)),
	}, payload)
	if err != nil {
		return
	}
	_, _ = e.conn.WriteToUDP(pkt, parentAddr)
}

func (e *Engine) onParentSilence(streamID string, silentParent uint64) {
	e.mu.Lock()
	if !e.watchingDesired || e.pausedByBg || e.activeStreamID != streamID {
		e.mu.Unlock()
		return
	}
	sendSig := e.sendSig
	allowRelay := e.allowRelay
	budget := e.uploadBudgetMbps
	hw := append([]protocol.StreamCodec(nil), e.hwDecoders...)
	sw := append([]protocol.StreamCodec(nil), e.swDecoders...)
	e.mu.Unlock()

	if sendSig != nil {
		_ = sendSig(protocol.MsgStreamSubscribe, protocol.StreamSubscribeRequest{
			StreamID:          streamID,
			HWDecoders:        hw,
			SWDecoders:        sw,
			SupportsAudioOpus: true,
			AllowRelay:        allowRelay,
			UploadBudgetMbps:  budget,
			StreamPort:        e.localPort,
			Resubscribe:       true,
			ExcludeParentID:   silentParent,
		})
	}
}

func (e *Engine) reportParentStatus(streamID string, parentPeerID uint64, congested, latencyBreach bool, rttMs int) {
	e.mu.Lock()
	sendSig := e.sendSig
	e.mu.Unlock()
	if sendSig == nil || streamID == "" || parentPeerID == 0 {
		return
	}
	_ = sendSig(protocol.MsgStreamParentReport, protocol.StreamParentReport{
		StreamID:      streamID,
		ParentPeerID:  parentPeerID,
		RTTMs:         rttMs,
		Congested:     congested,
		LatencyBreach: latencyBreach,
	})
}

func udpAddrMatches(got, expected *net.UDPAddr) bool {
	if got == nil || expected == nil {
		return false
	}
	if !got.IP.Equal(expected.IP) {
		return false
	}
	if expected.Port != 0 && got.Port != expected.Port {
		return false
	}
	return true
}

func (e *Engine) readLoop() {
	defer e.wg.Done()
	buf := make([]byte, MaxPacketSize+64)
	for {
		n, srcAddr, err := e.conn.ReadFromUDP(buf)
		if err != nil {
			if e.ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		raw := buf[:n]
		hdr, payload, err := DecodePacket(raw)
		if err != nil {
			continue
		}
		now := time.Now()
		e.handlePacket(srcAddr, hdr, payload, raw, now)
	}
}

func (e *Engine) handlePacket(srcAddr *net.UDPAddr, hdr PacketHeader, payload []byte, raw []byte, now time.Time) {
	e.mu.Lock()
	activeHash := e.activeStreamHash
	mode := e.mode
	parentPeerID := e.parentPeerID
	parentAddr := e.parentAddr
	receiver := e.receiver
	relay := e.relay
	bPacer := e.broadcasterPacer
	bCache := e.broadcasterCache
	abr := e.abr
	src := e.source
	childCount := len(e.childByID)
	var authChildID uint64
	if hdr.SubType == PacketNACK || hdr.SubType == PacketPLI || hdr.SubType == PacketReceiverReport {
		for pid, addr := range e.childByID {
			if udpAddrMatches(srcAddr, addr) {
				authChildID = pid
				break
			}
		}
	}
	e.mu.Unlock()

	if activeHash == 0 || hdr.StreamHash != activeHash {
		return
	}

	switch hdr.SubType {
	case PacketVideo, PacketAudio:
		// Reject stray/spoofed media packets not originating from the authoritative topology parent.
		if !udpAddrMatches(srcAddr, parentAddr) {
			return
		}
		// Enforce VPS Relay zero-video-traffic on viewer/relay receive side as well.
		if parentPeerID != 0 && e.isPeerRelayBlocked(parentPeerID) {
			return
		}
		// Cut-Through first (<1ms fan-out) BEFORE local frame reassembly!
		if relay != nil {
			relay.OnMediaPacket(hdr, raw, now)
		}
		if receiver != nil {
			receiver.OnPacket(hdr, payload, now)
		}

	case PacketNACK:
		if authChildID == 0 {
			return
		}
		nack, err := DecodeNACKPayload(payload)
		if err != nil {
			return
		}
		nack.SenderPeerID = authChildID
		if mode == "broadcasting" && bCache != nil && bPacer != nil {
			for _, seq := range nack.Seqs {
				if cached, ok := bCache.Get(seq, now); ok {
					cHdr, _, err := DecodePacket(cached)
					bPacer.EnqueuePeer(nack.SenderPeerID, cached, err == nil && cHdr.IsKeyframe())
				}
			}
		} else if relay != nil {
			relay.OnChildNACK(nack, now)
		}

	case PacketPLI:
		if authChildID == 0 {
			return
		}
		pli, err := DecodePLIPayload(payload)
		if err != nil {
			return
		}
		pli.SenderPeerID = authChildID
		if mode == "broadcasting" && src != nil {
			src.RequestKeyframe()
		} else if relay != nil {
			relay.OnChildPLI(pli, now)
		}

	case PacketReceiverReport:
		if authChildID == 0 {
			return
		}
		rep, err := DecodeReceiverReport(payload)
		if err != nil {
			return
		}
		// Bind report identity strictly to the authenticated child source address.
		rep.SenderPeerID = authChildID
		if mode == "broadcasting" && abr != nil {
			abr.RecordReport(rep, now)
		} else if relay != nil {
			relay.OnChildReport(rep, childCount, now)
		}
	}
}

func (e *Engine) maintenanceLoop() {
	defer e.wg.Done()

	rxTicker := time.NewTicker(10 * time.Millisecond)
	defer rxTicker.Stop()

	wdTicker := time.NewTicker(e.cfg.WatchdogInterval)
	defer wdTicker.Stop()

	for {
		select {
		case <-e.ctx.Done():
			return
		case now := <-rxTicker.C:
			e.mu.Lock()
			rx := e.receiver
			e.mu.Unlock()
			if rx != nil {
				rx.Tick(now)
			}
		case now := <-wdTicker.C:
			e.runWatchdogAndABR(now)
		}
	}
}

// runWatchdogAndABR enforces the 1s VPS zero-video-traffic check, updates RTT/bitrate stats,
// and drives the broadcaster ABR loop + Depth-1 self-congestion detection.
func (e *Engine) runWatchdogAndABR(now time.Time) {
	var bulkDrops uint64
	if e.cfg.BulkDroppedFn != nil {
		bulkDrops = e.cfg.BulkDroppedFn()
	}

	e.mu.Lock()
	mode := e.mode
	parentID := e.parentPeerID
	children := append([]protocol.StreamChildEndpoint(nil), e.children...)
	abr := e.abr
	src := e.source
	bPacer := e.broadcasterPacer
	rPacer := e.relayPacer
	rx := e.receiver
	relay := e.relay
	e.mu.Unlock()

	// 1. VPS Relay Zero-Traffic Watchdog: inspect parent and every child edge.
	blockedAny := false
	parentLabel := ""
	parentRTTMs := 0
	newBlocked := make(map[uint64]bool)

	if e.cfg.PathCheck != nil {
		if parentID != 0 {
			kind, rtt := e.cfg.PathCheck(parentID)
			parentLabel = kind.String()
			parentRTTMs = int(rtt.Milliseconds())
			if kind == netstack.PathRelay {
				newBlocked[parentID] = true
				blockedAny = true
			}
		}
		for _, ch := range children {
			kind, _ := e.cfg.PathCheck(ch.PeerID)
			if kind == netstack.PathRelay {
				newBlocked[ch.PeerID] = true
				blockedAny = true
			}
		}
	}

	if rx != nil && parentRTTMs > 0 {
		rx.UpdateObservedRTT(parentRTTMs)
	}

	// 1b. Keep active non-Hub <-> non-Hub /32 direct shortcuts alive while streaming in Star topology.
	if mode != "idle" && e.cfg.DirectEnsurer != nil {
		if toucher, ok := e.cfg.DirectEnsurer.(directShortcutToucher); ok {
			if e.needsShortcut(parentID) {
				toucher.Touch(parentID)
			}
			for _, ch := range children {
				if e.needsShortcut(ch.PeerID) {
					toucher.Touch(ch.PeerID)
				}
			}
		}
	}

	// 2. Broadcaster ABR evaluation.
	if mode == "broadcasting" && abr != nil {
		target, isolations := abr.Evaluate(bulkDrops, now)
		if src != nil {
			src.SetTarget(target)
		}
		if bPacer != nil {
			bPacer.SetTargetKbps(target.BitrateKbps)
			for _, iso := range isolations {
				bPacer.SetChildIsolation(iso.PeerID, iso.KeyframeOnly, iso.Paused)
			}
		}
		e.mu.Lock()
		if e.abr == abr {
			e.broadcasterTarget = target
		}
		e.mu.Unlock()
	}

	// 3. Depth-1 relay local P2 drop congestion detection.
	if mode == "relaying" && relay != nil {
		e.mu.Lock()
		bulkDelta := bulkDrops > e.lastBulkDropCheck
		e.lastBulkDropCheck = bulkDrops
		e.mu.Unlock()
		relay.SetLocalBulkCongested(bulkDelta, now)
	}

	// 4. Update instantaneous send/relay rates & blocked flags.
	var totalSentBytes uint64
	if bPacer != nil {
		_, b, _ := bPacer.Stats()
		totalSentBytes += b
	}
	var relayBytes uint64
	if rPacer != nil {
		_, b, _ := rPacer.Stats()
		totalSentBytes += b
		relayBytes = b
	}

	e.blockMu.Lock()
	e.blockedPeers = newBlocked
	e.relayBlocked = blockedAny
	if blockedAny {
		e.relayBlockReason = "检测到链路降级为 VPS 中继，已自动阻断视频流量以保护服务器带宽"
	} else {
		e.relayBlockReason = ""
	}
	e.blockMu.Unlock()

	e.mu.Lock()
	elapsed := now.Sub(e.lastRateAt).Seconds()
	if elapsed >= 0.5 {
		if totalSentBytes >= e.lastSentBytes {
			e.sendKbps = uint32(float64((totalSentBytes-e.lastSentBytes)*8) / (elapsed * 1000.0))
		}
		if relayBytes >= e.lastRelayBytes {
			e.relayMbps = float64((relayBytes-e.lastRelayBytes)*8) / (elapsed * 1_000_000.0)
		}
		e.lastSentBytes = totalSentBytes
		e.lastRelayBytes = relayBytes
		e.lastRateAt = now
	}
	if parentLabel != "" {
		e.parentPathLabel = parentLabel
	}
	e.mu.Unlock()

	if mode != "idle" {
		e.notifyState()
	}
}

// Snapshot returns a thread-safe TelemetrySnapshot for the GUI / API.
func (e *Engine) Snapshot() TelemetrySnapshot {
	e.blockMu.RLock()
	relayBlocked := e.relayBlocked
	relayBlockReason := e.relayBlockReason
	e.blockMu.RUnlock()

	e.mu.Lock()
	defer e.mu.Unlock()

	snap := TelemetrySnapshot{
		RoomActive:         e.roomStream != nil,
		Mode:               e.mode,
		LocalPeerID:        e.cfg.LocalPeerID,
		LocalPort:          e.localPort,
		Depth:              e.depth,
		ParentPeerID:       e.parentPeerID,
		ParentName:         e.parentName,
		ParentPathLabel:    e.parentPathLabel,
		Children:           append([]protocol.StreamChildEndpoint(nil), e.children...),
		DecodeHint:         e.decodeHint,
		SendKbps:           e.sendKbps,
		RelayMbps:          e.relayMbps,
		AllowRelay:         e.allowRelay,
		UploadBudgetMbps:   e.uploadBudgetMbps,
		RelayBlocked:       relayBlocked,
		RelayBlockedReason: relayBlockReason,
		PausedByBackground: e.pausedByBg,
	}
	if e.roomStream != nil {
		cp := *e.roomStream
		snap.Stream = &cp
		snap.Codec = cp.Codec
		snap.AudioCodec = cp.AudioCodec
		snap.Width = cp.Width
		snap.Height = cp.Height
		snap.FPS = cp.FPS
		snap.TargetBitrateKbps = cp.BitrateKbps
	}
	if e.topology != nil {
		cp := *e.topology
		cp.Nodes = append([]protocol.StreamTreeEdge(nil), e.topology.Nodes...)
		snap.Topology = &cp
		if cp.NegotiatedCodec != "" {
			snap.Codec = cp.NegotiatedCodec
		}
		if cp.NegotiatedAudioCodec != "" {
			snap.AudioCodec = cp.NegotiatedAudioCodec
		}
	}
	if snap.AudioCodec == "" && e.negotiatedAudioCodec != "" {
		snap.AudioCodec = e.negotiatedAudioCodec
	}
	if e.mode == "broadcasting" && e.broadcasterTarget.BitrateKbps > 0 {
		snap.Width = e.broadcasterTarget.Width
		snap.Height = e.broadcasterTarget.Height
		snap.FPS = e.broadcasterTarget.FPS
		snap.TargetBitrateKbps = e.broadcasterTarget.BitrateKbps
	}
	if e.mode == "broadcasting" && e.broadcasterActualCodec != "" {
		snap.Codec = e.broadcasterActualCodec
	}
	if e.mode == "broadcasting" && e.broadcasterActualAudioCodec != "" {
		snap.AudioCodec = e.broadcasterActualAudioCodec
	}
	if e.broadcasterPacer != nil {
		pkts, _, _ := e.broadcasterPacer.Stats()
		snap.PacketsSent += pkts
	}
	if e.relayPacer != nil {
		pkts, _, _ := e.relayPacer.Stats()
		snap.PacketsSent += pkts
	}
	if e.relay != nil {
		_, _, hits, _ := e.relay.Stats()
		snap.LocalNACKHits = hits
	}
	if e.receiver != nil {
		rs := e.receiver.Stats()
		snap.PacketsRecv = rs.PacketsRecv
		snap.FramesDelivered = rs.FramesDelivered
		snap.NACKsSent = rs.NACKsSent
		snap.LossPercent = float64(rs.LossPermille) / 10.0
		snap.RTTMs = int(rs.RTTMs)
		snap.RecvKbps = rs.RecvKbps
	}
	if e.cfg.BulkDroppedFn != nil {
		snap.BulkDropped = e.cfg.BulkDroppedFn()
	}
	return snap
}

func (e *Engine) notifyState() {
	if e.cfg.OnStateChange != nil {
		e.cfg.OnStateChange(e.Snapshot())
	}
}

// Close shuts down the UDP socket, pacer, capture source, and background goroutines cleanly
// without ever holding e.mu while waiting for worker goroutines to exit.
func (e *Engine) Close() {
	var detached detachedPipelines
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return
	}
	e.closed = true
	s, a, enc, p := e.detachBroadcasterLocked()
	detached.add(s, p)
	detached.addAudio(a)
	detached.addAudioEnc(enc)
	vp, vr := e.detachViewerLocked()
	detached.add(nil, vp)
	detached.addReceiver(vr)
	e.mu.Unlock()

	detached.stop()
	e.cancel()
	_ = e.conn.Close()
	e.wg.Wait()
}
