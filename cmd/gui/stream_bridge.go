package main

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/ljyloi/lanparty/internal/agent/stream"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

const maxStreamBridgeClients = 4

func isAllowedStreamBridgeOrigin(rawOrigin string) bool {
	origin := strings.TrimSpace(rawOrigin)
	if origin == "" || strings.EqualFold(origin, "null") {
		return true
	}
	u, err := url.Parse(origin)
	if err != nil {
		return false
	}
	scheme := strings.ToLower(u.Scheme)
	host := strings.ToLower(u.Hostname())
	if scheme == "wails" {
		return host == "" || host == "wails" || host == "wails.localhost"
	}
	if scheme != "http" && scheme != "https" {
		return false
	}
	return host == "localhost" || host == "127.0.0.1" || host == "::1" || host == "wails.localhost"
}

// StreamBridgeInfo returns the authenticated loopback WebSocket URL for live video frame delivery.
type StreamBridgeInfo struct {
	URL string `json:"url"`
}

// StreamStartRequestGUI is the Wails frontend request payload to start a live stream.
type StreamStartRequestGUI struct {
	Title            string   `json:"title"`
	SourceID         string   `json:"source_id"`
	SourceKind       string   `json:"source_kind"`
	SourcePID        uint32   `json:"source_pid"`
	Codec            string   `json:"codec"`
	Encoders         []string `json:"encoders"`
	Width            int      `json:"width"`
	Height           int      `json:"height"`
	FPS              int      `json:"fps"`
	BitrateKbps      int      `json:"bitrate_kbps"`
	UploadBudgetMbps int      `json:"upload_budget_mbps"`
	AudioEnabled     bool     `json:"audio_enabled"`
	ForceTakeover    bool     `json:"force_takeover"`
}

// streamMediaBridge pushes reassembled video/synthetic frames over an authenticated 127.0.0.1
// WebSocket so the frontend canvas/WebCodecs player receives binary frames at 30-60fps with zero
// JSON/base64 IPC bottleneck.
type streamMediaBridge struct {
	mu      sync.Mutex
	ln      net.Listener
	srv     *http.Server
	url     string
	token   string
	clients map[*websocket.Conn]chan []byte
}

func newStreamMediaBridge() *streamMediaBridge {
	return &streamMediaBridge{
		clients: make(map[*websocket.Conn]chan []byte),
	}
}

func randomBridgeToken() string {
	var b [24]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func (b *streamMediaBridge) ensureStarted() (StreamBridgeInfo, error) {
	b.mu.Lock()
	if b.url != "" {
		info := StreamBridgeInfo{URL: b.url}
		b.mu.Unlock()
		return info, nil
	}
	b.mu.Unlock()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return StreamBridgeInfo{}, fmt.Errorf("listen stream bridge: %w", err)
	}
	token := randomBridgeToken()

	upgrader := websocket.Upgrader{
		ReadBufferSize:  4096,
		WriteBufferSize: 128 * 1024,
		CheckOrigin: func(r *http.Request) bool {
			return isAllowedStreamBridgeOrigin(r.Header.Get("Origin"))
		},
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/stream", func(w http.ResponseWriter, r *http.Request) {
		gotToken := r.URL.Query().Get("token")
		if subtle.ConstantTimeCompare([]byte(gotToken), []byte(token)) != 1 {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		b.mu.Lock()
		tooMany := len(b.clients) >= maxStreamBridgeClients
		b.mu.Unlock()
		if tooMany {
			http.Error(w, "too many stream bridge clients", http.StatusTooManyRequests)
			return
		}

		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		ch := make(chan []byte, 96)
		b.mu.Lock()
		if len(b.clients) >= maxStreamBridgeClients {
			b.mu.Unlock()
			_ = conn.Close()
			return
		}
		b.clients[conn] = ch
		b.mu.Unlock()

		defer func() {
			b.mu.Lock()
			if cur, ok := b.clients[conn]; ok {
				delete(b.clients, conn)
				close(cur)
			}
			b.mu.Unlock()
			_ = conn.Close()
		}()

		// Drain reader so WebSocket close/pong frames are processed promptly.
		doneRead := make(chan struct{})
		go func() {
			defer close(doneRead)
			for {
				if _, _, err := conn.ReadMessage(); err != nil {
					return
				}
			}
		}()

		for {
			select {
			case <-doneRead:
				return
			case frame, ok := <-ch:
				if !ok {
					return
				}
				_ = conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
				if err := conn.WriteMessage(websocket.BinaryMessage, frame); err != nil {
					return
				}
			}
		}
	})

	srv := &http.Server{Handler: mux}
	addr := ln.Addr().String()
	wsURL := fmt.Sprintf("ws://%s/stream?token=%s", addr, token)

	b.mu.Lock()
	if b.url != "" {
		// Another goroutine won the race.
		info := StreamBridgeInfo{URL: b.url}
		b.mu.Unlock()
		_ = ln.Close()
		return info, nil
	}
	b.ln = ln
	b.srv = srv
	b.token = token
	b.url = wsURL
	b.mu.Unlock()

	go func() {
		_ = srv.Serve(ln)
	}()
	return StreamBridgeInfo{URL: wsURL}, nil
}

// pushFrame encodes a DecodedFrame into a 10-byte binary header + payload and broadcasts it
// non-blockingly to connected player WebSockets (dropping stale frames when a consumer lags).
func (b *streamMediaBridge) pushFrame(frame stream.DecodedFrame) {
	if len(frame.Payload) == 0 {
		return
	}
	b.mu.Lock()
	if len(b.clients) == 0 {
		b.mu.Unlock()
		return
	}
	// Binary wire format for local WebSocket:
	//   [0]    codecID (0=synthetic, 1=h264, 2=hevc, 3=av1)
	//   [1]    flags   (bit0 = keyframe)
	//   [2..5] frameID (uint32 BE)
	//   [6..9] timestampUs (uint32 BE)
	//   [10..] payload bytes
	msg := make([]byte, 10+len(frame.Payload))
	msg[0] = protocol.StreamCodecID(frame.Codec)
	if frame.IsKeyframe {
		msg[1] = 1
	}
	binary.BigEndian.PutUint32(msg[2:6], frame.FrameID)
	binary.BigEndian.PutUint32(msg[6:10], frame.TimestampUs)
	copy(msg[10:], frame.Payload)

	b.broadcastLocked(msg, frame.IsKeyframe, true)
	b.mu.Unlock()
}

// pushAudio encodes a decoded stereo PCM16 game-audio frame into an 8-byte binary header + PCM16LE
// payload and pushes it over the local loopback WebSocket bridge for WebAudio playback.
//
//	[0]    0x80 (audio packet magic, distinct from video codec IDs 0..3)
//	[1]    channels (1 or 2)
//	[2..3] sampleRate (uint16 BE, e.g. 48000)
//	[4..7] timestampUs (uint32 BE)
//	[8..]  interleaved int16 little-endian PCM samples
func (b *streamMediaBridge) pushAudio(audio stream.DecodedAudio) {
	if len(audio.PCM) == 0 {
		return
	}
	b.mu.Lock()
	if len(b.clients) == 0 {
		b.mu.Unlock()
		return
	}
	ch := audio.Channels
	if ch <= 0 || ch > 2 {
		ch = stream.StreamAudioChannels
	}
	rate := audio.SampleRate
	if rate <= 0 || rate > 65535 {
		rate = stream.StreamAudioSampleRate
	}
	msg := make([]byte, 8+len(audio.PCM)*2)
	msg[0] = 0x80
	msg[1] = byte(ch)
	binary.BigEndian.PutUint16(msg[2:4], uint16(rate))
	binary.BigEndian.PutUint32(msg[4:8], audio.TimestampUs)
	for i, s := range audio.PCM {
		binary.LittleEndian.PutUint16(msg[8+i*2:10+i*2], uint16(s))
	}
	// Audio never evicts already-queued video IDR keyframes if a consumer briefly stalls.
	b.broadcastLocked(msg, false, false)
	b.mu.Unlock()
}

func (b *streamMediaBridge) broadcastLocked(msg []byte, isKeyframe bool, isVideo bool) {
	for _, ch := range b.clients {
		if !isVideo && len(ch) >= (cap(ch)*3)/4 {
			continue
		}
		select {
		case ch <- msg:
		default:
			if !isKeyframe {
				// Never evict an older IDR keyframe for a delta video frame or audio packet;
				// drop the incoming non-keyframe cleanly and let the player resync on the next IDR.
				continue
			}
			// Fresh IDR keyframe on a lagging consumer: drain stale queued messages so the new
			// keyframe is delivered immediately with minimal latency.
			for len(ch) > 0 {
				select {
				case <-ch:
				default:
				}
			}
			select {
			case ch <- msg:
			default:
			}
		}
	}
}

func (b *streamMediaBridge) close() {
	b.mu.Lock()
	srv := b.srv
	ln := b.ln
	b.srv = nil
	b.ln = nil
	b.url = ""
	for conn, ch := range b.clients {
		delete(b.clients, conn)
		close(ch)
		_ = conn.Close()
	}
	b.mu.Unlock()
	if srv != nil {
		_ = srv.Close()
	}
	if ln != nil {
		_ = ln.Close()
	}
}

// --- Wails Exported Live Stream Methods on *App ---

// ListStreamSources enumerates available displays, game windows, and the Stage-1 test source on this OS.
func (a *App) ListStreamSources() []stream.CaptureTarget {
	return stream.ListCaptureTargets()
}

// StreamCapabilities reports native capture, single-process game audio, and hardware encoder support.
func (a *App) StreamCapabilities() stream.PlatformCapabilities {
	return stream.DetectPlatformCapabilities()
}

// StreamBridgeInfo ensures the local loopback video frame WebSocket bridge is running and returns its URL.
func (a *App) StreamBridgeInfo() (StreamBridgeInfo, error) {
	if a.streamBridge == nil {
		return StreamBridgeInfo{}, errors.New("stream bridge unavailable")
	}
	return a.streamBridge.ensureStarted()
}

// StreamChildEndpointView is a JS-safe DTO for protocol.StreamChildEndpoint with stringified PeerID.
type StreamChildEndpointView struct {
	PeerID     string `json:"peer_id"`
	PlayerName string `json:"player_name,omitempty"`
	VirtualIP  string `json:"virtual_ip"`
	StreamPort uint16 `json:"stream_port"`
}

// StreamTreeEdgeView is a JS-safe DTO for protocol.StreamTreeEdge with stringified PeerIDs.
type StreamTreeEdgeView struct {
	PeerID           string                    `json:"peer_id"`
	PlayerName       string                    `json:"player_name,omitempty"`
	VirtualIP        string                    `json:"virtual_ip"`
	StreamPort       uint16                    `json:"stream_port"`
	Depth            int                       `json:"depth"`
	ParentPeerID     string                    `json:"parent_peer_id,omitempty"`
	ParentIP         string                    `json:"parent_virtual_ip,omitempty"`
	ParentPort       uint16                    `json:"parent_port,omitempty"`
	Children         []StreamChildEndpointView `json:"children,omitempty"`
	AllowRelay       bool                      `json:"allow_relay"`
	UploadBudgetMbps int                       `json:"upload_budget_mbps"`
	DecodeHint       string                    `json:"decode_hint,omitempty"`
}

// StreamTopologyView is a JS-safe DTO for protocol.StreamTopologyEvent.
type StreamTopologyView struct {
	RoomCode             string                    `json:"room_code"`
	StreamID             string                    `json:"stream_id"`
	Version              uint64                    `json:"version"`
	Active               bool                      `json:"active"`
	NegotiatedCodec      protocol.StreamCodec      `json:"negotiated_codec,omitempty"`
	NegotiatedAudioCodec protocol.StreamAudioCodec `json:"negotiated_audio_codec,omitempty"`
	Nodes                []StreamTreeEdgeView      `json:"nodes,omitempty"`
}

// StreamInfoView is a JS-safe DTO for protocol.StreamInfo with stringified StreamerPeerID.
type StreamInfoView struct {
	StreamID         string                    `json:"stream_id"`
	StreamerPeerID   string                    `json:"streamer_peer_id"`
	StreamerName     string                    `json:"streamer_name"`
	StreamerIP       string                    `json:"streamer_virtual_ip"`
	StreamPort       uint16                    `json:"stream_port"`
	Title            string                    `json:"title,omitempty"`
	Codec            protocol.StreamCodec      `json:"codec"`
	Encoders         []protocol.StreamCodec    `json:"encoders,omitempty"`
	Width            int                       `json:"width"`
	Height           int                       `json:"height"`
	FPS              int                       `json:"fps"`
	BitrateKbps      int                       `json:"bitrate_kbps"`
	UploadBudgetMbps int                       `json:"upload_budget_mbps"`
	AudioEnabled     bool                      `json:"audio_enabled"`
	AudioCodec       protocol.StreamAudioCodec `json:"audio_codec,omitempty"`
	StartedAtMs      int64                     `json:"started_at_ms"`
	ViewerCount      int                       `json:"viewer_count"`
}

// StreamTelemetryView is a JS-safe GUI view of stream.TelemetrySnapshot where all 64-bit
// PeerID fields are encoded as strings so WebView JSON.parse never loses precision above 2^53-1.
type StreamTelemetryView struct {
	RoomActive         bool                      `json:"room_active"`
	Mode               string                    `json:"mode"`
	Stream             *StreamInfoView           `json:"stream,omitempty"`
	Topology           *StreamTopologyView       `json:"topology,omitempty"`
	LocalPeerID        string                    `json:"local_peer_id"`
	LocalPort          uint16                    `json:"local_port"`
	Depth              int                       `json:"depth"`
	ParentPeerID       string                    `json:"parent_peer_id,omitempty"`
	ParentName         string                    `json:"parent_name,omitempty"`
	ParentPathLabel    string                    `json:"parent_path_label,omitempty"`
	Children           []StreamChildEndpointView `json:"children,omitempty"`
	Codec              protocol.StreamCodec      `json:"codec,omitempty"`
	AudioCodec         protocol.StreamAudioCodec `json:"audio_codec,omitempty"`
	DecodeHint         string                    `json:"decode_hint,omitempty"`
	Width              int                       `json:"width"`
	Height             int                       `json:"height"`
	FPS                int                       `json:"fps"`
	TargetBitrateKbps  int                       `json:"target_bitrate_kbps"`
	SendKbps           uint32                    `json:"send_kbps"`
	RecvKbps           uint32                    `json:"recv_kbps"`
	RelayMbps          float64                   `json:"relay_mbps"`
	LossPercent        float64                   `json:"loss_percent"`
	RTTMs              int                       `json:"rtt_ms"`
	PacketsSent        uint64                    `json:"packets_sent"`
	PacketsRecv        uint64                    `json:"packets_recv"`
	FramesDelivered    uint64                    `json:"frames_delivered"`
	NACKsSent          uint64                    `json:"nacks_sent"`
	LocalNACKHits      uint64                    `json:"local_nack_hits"`
	BulkDropped        uint64                    `json:"bulk_dropped"`
	AllowRelay         bool                      `json:"allow_relay"`
	UploadBudgetMbps   int                       `json:"upload_budget_mbps"`
	RelayBlocked       bool                      `json:"relay_blocked"`
	RelayBlockedReason string                    `json:"relay_blocked_reason,omitempty"`
	PausedByBackground bool                      `json:"paused_by_background"`
}

func toStreamChildViews(children []protocol.StreamChildEndpoint) []StreamChildEndpointView {
	if len(children) == 0 {
		return nil
	}
	out := make([]StreamChildEndpointView, 0, len(children))
	for _, c := range children {
		out = append(out, StreamChildEndpointView{
			PeerID:     formatOptionalPeerID(c.PeerID),
			PlayerName: c.PlayerName,
			VirtualIP:  c.VirtualIP,
			StreamPort: c.StreamPort,
		})
	}
	return out
}

func toStreamTelemetryView(s stream.TelemetrySnapshot) StreamTelemetryView {
	out := StreamTelemetryView{
		RoomActive:         s.RoomActive,
		Mode:               s.Mode,
		LocalPeerID:        formatOptionalPeerID(s.LocalPeerID),
		LocalPort:          s.LocalPort,
		Depth:              s.Depth,
		ParentPeerID:       formatOptionalPeerID(s.ParentPeerID),
		ParentName:         s.ParentName,
		ParentPathLabel:    s.ParentPathLabel,
		Children:           toStreamChildViews(s.Children),
		Codec:              s.Codec,
		AudioCodec:         s.AudioCodec,
		DecodeHint:         s.DecodeHint,
		Width:              s.Width,
		Height:             s.Height,
		FPS:                s.FPS,
		TargetBitrateKbps:  s.TargetBitrateKbps,
		SendKbps:           s.SendKbps,
		RecvKbps:           s.RecvKbps,
		RelayMbps:          s.RelayMbps,
		LossPercent:        s.LossPercent,
		RTTMs:              s.RTTMs,
		PacketsSent:        s.PacketsSent,
		PacketsRecv:        s.PacketsRecv,
		FramesDelivered:    s.FramesDelivered,
		NACKsSent:          s.NACKsSent,
		LocalNACKHits:      s.LocalNACKHits,
		BulkDropped:        s.BulkDropped,
		AllowRelay:         s.AllowRelay,
		UploadBudgetMbps:   s.UploadBudgetMbps,
		RelayBlocked:       s.RelayBlocked,
		RelayBlockedReason: s.RelayBlockedReason,
		PausedByBackground: s.PausedByBackground,
	}
	if s.Stream != nil {
		out.Stream = &StreamInfoView{
			StreamID:         s.Stream.StreamID,
			StreamerPeerID:   formatOptionalPeerID(s.Stream.StreamerPeerID),
			StreamerName:     s.Stream.StreamerName,
			StreamerIP:       s.Stream.StreamerIP,
			StreamPort:       s.Stream.StreamPort,
			Title:            s.Stream.Title,
			Codec:            s.Stream.Codec,
			Encoders:         append([]protocol.StreamCodec(nil), s.Stream.Encoders...),
			Width:            s.Stream.Width,
			Height:           s.Stream.Height,
			FPS:              s.Stream.FPS,
			BitrateKbps:      s.Stream.BitrateKbps,
			UploadBudgetMbps: s.Stream.UploadBudgetMbps,
			AudioEnabled:     s.Stream.AudioEnabled,
			AudioCodec:       s.Stream.AudioCodec,
			StartedAtMs:      s.Stream.StartedAtMs,
			ViewerCount:      s.Stream.ViewerCount,
		}
	}
	if s.Topology != nil {
		nodes := make([]StreamTreeEdgeView, 0, len(s.Topology.Nodes))
		for _, n := range s.Topology.Nodes {
			nodes = append(nodes, StreamTreeEdgeView{
				PeerID:           formatOptionalPeerID(n.PeerID),
				PlayerName:       n.PlayerName,
				VirtualIP:        n.VirtualIP,
				StreamPort:       n.StreamPort,
				Depth:            n.Depth,
				ParentPeerID:     formatOptionalPeerID(n.ParentPeerID),
				ParentIP:         n.ParentIP,
				ParentPort:       n.ParentPort,
				Children:         toStreamChildViews(n.Children),
				AllowRelay:       n.AllowRelay,
				UploadBudgetMbps: n.UploadBudgetMbps,
				DecodeHint:       n.DecodeHint,
			})
		}
		out.Topology = &StreamTopologyView{
			RoomCode:             s.Topology.RoomCode,
			StreamID:             s.Topology.StreamID,
			Version:              s.Topology.Version,
			Active:               s.Topology.Active,
			NegotiatedCodec:      s.Topology.NegotiatedCodec,
			NegotiatedAudioCodec: s.Topology.NegotiatedAudioCodec,
			Nodes:                nodes,
		}
	}
	return out
}

// StreamState returns the live stream engine's current telemetry & relay tree snapshot.
func (a *App) StreamState() StreamTelemetryView {
	a.mu.Lock()
	eng := a.streamEng
	allowRelay := a.streamAllowRelay
	budget := a.streamUploadBudgetMbps
	a.mu.Unlock()
	if eng == nil {
		return StreamTelemetryView{
			Mode:             "idle",
			AllowRelay:       allowRelay,
			UploadBudgetMbps: budget,
		}
	}
	return toStreamTelemetryView(eng.Snapshot())
}

// StartLiveStream acquires the room's single-broadcaster lock and starts live streaming.
func (a *App) StartLiveStream(req StreamStartRequestGUI) error {
	a.mu.Lock()
	eng := a.streamEng
	running := a.status.Running
	allowRelay := a.streamAllowRelay
	budget := a.streamUploadBudgetMbps
	if eng != nil && req.UploadBudgetMbps >= 0 {
		a.streamUploadBudgetMbps = req.UploadBudgetMbps
		budget = req.UploadBudgetMbps
	}
	a.mu.Unlock()
	if eng == nil {
		if running {
			return errors.New("直播引擎尚未就绪，请稍候或重新进房后重试")
		}
		return errors.New("请先加入房间后再开启画面共享")
	}
	if a.streamBridge != nil {
		_, _ = a.streamBridge.ensureStarted()
	}
	eng.SetPreferences(allowRelay, budget)
	encoders := make([]protocol.StreamCodec, 0, len(req.Encoders))
	for _, enc := range req.Encoders {
		if c := protocol.StreamCodec(strings.TrimSpace(enc)); c != "" {
			encoders = append(encoders, c)
		}
	}
	return eng.StartBroadcast(protocol.StreamStartRequest{
		Title:            req.Title,
		SourceID:         strings.TrimSpace(req.SourceID),
		SourceKind:       strings.TrimSpace(req.SourceKind),
		SourcePID:        req.SourcePID,
		Codec:            protocol.StreamCodec(strings.TrimSpace(req.Codec)),
		Encoders:         encoders,
		Width:            req.Width,
		Height:           req.Height,
		FPS:              req.FPS,
		BitrateKbps:      req.BitrateKbps,
		UploadBudgetMbps: budget,
		AudioEnabled:     req.AudioEnabled,
		ForceTakeover:    req.ForceTakeover,
	})
}

// StopLiveStream stops the room's active live stream (allowed for broadcaster or room host).
func (a *App) StopLiveStream(reason string) error {
	a.mu.Lock()
	eng := a.streamEng
	a.mu.Unlock()
	if eng == nil {
		return nil
	}
	return eng.StopBroadcast(reason)
}

// WatchLiveStream subscribes the current room member to watch the active live stream.
func (a *App) WatchLiveStream() error {
	a.mu.Lock()
	eng := a.streamEng
	running := a.status.Running
	a.mu.Unlock()
	if eng == nil {
		if running {
			return errors.New("直播引擎尚未就绪，请稍候或重新进房后重试")
		}
		return errors.New("当前未在房间内")
	}
	if a.streamBridge != nil {
		_, _ = a.streamBridge.ensureStarted()
	}
	return eng.Watch()
}

// LeaveLiveStream stops watching the room's live stream (migrating any Depth-2 children cleanly).
func (a *App) LeaveLiveStream(reason string) error {
	a.mu.Lock()
	eng := a.streamEng
	a.mu.Unlock()
	if eng == nil {
		return nil
	}
	return eng.LeaveWatch(reason)
}

// SetStreamPrefs updates the user's anti-PCDN relay opt-in toggle and upload bandwidth budget cap.
func (a *App) SetStreamPrefs(allowRelay bool, uploadBudgetMbps int) error {
	if uploadBudgetMbps < 0 {
		uploadBudgetMbps = 12
	}
	a.mu.Lock()
	a.streamAllowRelay = allowRelay
	a.streamUploadBudgetMbps = uploadBudgetMbps
	eng := a.streamEng
	a.mu.Unlock()
	if eng != nil {
		eng.SetPreferences(allowRelay, uploadBudgetMbps)
	}
	a.emit("stream:state", a.StreamState())
	return nil
}

// SetStreamDecoders lets the frontend report WebCodecs hardware/software decode capability probes.
// Capabilities are cached on App even before joining a room so they are applied automatically once in-room.
func (a *App) SetStreamDecoders(hw, sw []string) {
	toCodecs := func(in []string) []protocol.StreamCodec {
		out := make([]protocol.StreamCodec, 0, len(in))
		for _, s := range in {
			if c := protocol.StreamCodec(strings.TrimSpace(s)); c != "" {
				out = append(out, c)
			}
		}
		return out
	}
	hwCodecs := toCodecs(hw)
	swCodecs := toCodecs(sw)

	a.mu.Lock()
	a.streamHWDecoders = hwCodecs
	a.streamSWDecoders = swCodecs
	eng := a.streamEng
	a.mu.Unlock()
	if eng != nil {
		eng.SetDecoders(hwCodecs, swCodecs)
	}
}

// SetStreamWindowVisible notifies the live stream engine when the app window hides to tray or restores.
func (a *App) SetStreamWindowVisible(visible bool) {
	a.mu.Lock()
	eng := a.streamEng
	a.mu.Unlock()
	if eng != nil {
		eng.SetWindowVisible(visible)
	}
}

func (a *App) isStreamingActive() bool {
	a.mu.Lock()
	eng := a.streamEng
	a.mu.Unlock()
	if eng == nil {
		return false
	}
	snap := eng.Snapshot()
	return snap.Mode == "broadcasting"
}
