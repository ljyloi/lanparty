package stream

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

// EncodedFrame is produced by a FrameSource (Stage 1 SyntheticSource or Stage 2-4 native GPU encoder).
type EncodedFrame struct {
	FrameID     uint32
	Codec       protocol.StreamCodec
	IsKeyframe  bool
	TimestampUs uint32
	Width       int
	Height      int
	Payload     []byte
}

// FrameSource abstracts video capture + encoding so Stage 1 can test the full P2P transport/QoS/ABR
// pipeline with SyntheticSource while Stage 2-4 drop in native DXGI/NVENC, ScreenCaptureKit/VT, and VAAPI.
type FrameSource interface {
	Start(ctx context.Context, onFrame func(EncodedFrame)) error
	SetTarget(target ABRTarget)
	RequestKeyframe()
	Close()
}

// SyntheticFrameHeader is embedded at the start of a Stage 1 synthetic frame payload
// (4-byte big-endian JSON length + JSON metadata + deterministic padding bytes matching target bitrate).
type SyntheticFrameMeta struct {
	FrameID     uint32  `json:"frame_id"`
	Width       int     `json:"width"`
	Height      int     `json:"height"`
	FPS         int     `json:"fps"`
	BitrateKbps int     `json:"bitrate_kbps"`
	IsKeyframe  bool    `json:"is_keyframe"`
	Phase       float64 `json:"phase"`
	Label       string  `json:"label"`
	GeneratedMs int64   `json:"generated_ms"`
}

// SyntheticSource generates live animated test frames sized proportionally to ABRTarget.BitrateKbps / FPS
// so fragmentation, 2ms pacing, NACK recovery, ABR adaptation, and 3-tier QoS execute under realistic load
// without requiring OS GPU capture drivers.
type SyntheticSource struct {
	mu           sync.Mutex
	label        string
	target       ABRTarget
	forceKey     atomic.Bool
	cancel       context.CancelFunc
	doneCh       chan struct{}
	running      bool
	maxFrameByte int
}

// NewSyntheticSource creates a Stage 1 synthetic live stream source.
func NewSyntheticSource(label string, initial ABRTarget) *SyntheticSource {
	if label == "" {
		label = "LANParty Stage-1 Live Test Pattern"
	}
	if initial.Width <= 0 {
		initial.Width = 1280
	}
	if initial.Height <= 0 {
		initial.Height = 720
	}
	if initial.FPS <= 0 {
		initial.FPS = 30
	}
	if initial.BitrateKbps <= 0 {
		initial.BitrateKbps = 3000
	}
	return &SyntheticSource{
		label:        label,
		target:       initial,
		maxFrameByte: 64 * 1024, // cap individual synthetic frame at 64 KB (~54 fragments)
	}
}

// SetTarget updates live resolution/fps/bitrate dynamically from ABRController.
func (s *SyntheticSource) SetTarget(target ABRTarget) {
	s.mu.Lock()
	if target.Width > 0 {
		s.target.Width = target.Width
	}
	if target.Height > 0 {
		s.target.Height = target.Height
	}
	if target.FPS > 0 {
		s.target.FPS = target.FPS
	}
	if target.BitrateKbps > 0 {
		s.target.BitrateKbps = target.BitrateKbps
	}
	s.mu.Unlock()
}

// RequestKeyframe forces the next emitted frame to carry FlagKeyframe.
func (s *SyntheticSource) RequestKeyframe() {
	s.forceKey.Store(true)
}

// Start begins emitting synthetic frames on a background goroutine until ctx or Close() cancels it.
func (s *SyntheticSource) Start(ctx context.Context, onFrame func(EncodedFrame)) error {
	s.mu.Lock()
	if s.running {
		s.mu.Unlock()
		return nil
	}
	runCtx, cancel := context.WithCancel(ctx)
	s.cancel = cancel
	s.doneCh = make(chan struct{})
	s.running = true
	s.mu.Unlock()

	go s.run(runCtx, onFrame)
	return nil
}

// Close stops frame generation and waits for the goroutine to exit.
func (s *SyntheticSource) Close() {
	s.mu.Lock()
	if !s.running {
		s.mu.Unlock()
		return
	}
	cancel := s.cancel
	done := s.doneCh
	s.running = false
	s.mu.Unlock()

	cancel()
	<-done
}

func (s *SyntheticSource) run(ctx context.Context, onFrame func(EncodedFrame)) {
	defer close(s.doneCh)

	startTime := time.Now()
	var frameID uint32

	for {
		s.mu.Lock()
		target := s.target
		label := s.label
		maxFrame := s.maxFrameByte
		s.mu.Unlock()

		fps := target.FPS
		if fps <= 0 {
			fps = 30
		}
		interval := time.Second / time.Duration(fps)

		frameID++
		isKey := frameID == 1 || frameID%uint32(fps*2) == 0 || s.forceKey.Swap(false)

		now := time.Now()
		elapsed := now.Sub(startTime)
		meta := SyntheticFrameMeta{
			FrameID:     frameID,
			Width:       target.Width,
			Height:      target.Height,
			FPS:         fps,
			BitrateKbps: target.BitrateKbps,
			IsKeyframe:  isKey,
			Phase:       math.Mod(elapsed.Seconds(), 60.0),
			Label:       label,
			GeneratedMs: now.UnixMilli(),
		}
		metaBytes, _ := json.Marshal(meta)

		// Size payload proportionally to target bitrate so pacer + QoS + NACK run under realistic load.
		// Keyframes are ~2.2x average P-frame size (bounded to maxFrame).
		avgBytes := (target.BitrateKbps * 1000 / 8) / fps
		if isKey {
			avgBytes = avgBytes * 22 / 10
		}
		minBytes := 4 + len(metaBytes)
		if avgBytes < minBytes {
			avgBytes = minBytes
		}
		if avgBytes > maxFrame {
			avgBytes = maxFrame
		}

		payload := make([]byte, avgBytes)
		binary.BigEndian.PutUint32(payload[0:4], uint32(len(metaBytes)))
		copy(payload[4:4+len(metaBytes)], metaBytes)

		if onFrame != nil {
			onFrame(EncodedFrame{
				FrameID:     frameID,
				Codec:       protocol.StreamCodecSynthetic,
				IsKeyframe:  isKey,
				TimestampUs: uint32(elapsed.Microseconds()),
				Width:       target.Width,
				Height:      target.Height,
				Payload:     payload,
			})
		}

		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

// ParseSyntheticFrameMeta extracts SyntheticFrameMeta from a reassembled Stage 1 synthetic frame payload.
func ParseSyntheticFrameMeta(payload []byte) (SyntheticFrameMeta, bool) {
	if len(payload) < 4 {
		return SyntheticFrameMeta{}, false
	}
	metaLen := int(binary.BigEndian.Uint32(payload[0:4]))
	if metaLen <= 0 || 4+metaLen > len(payload) {
		return SyntheticFrameMeta{}, false
	}
	var meta SyntheticFrameMeta
	if err := json.Unmarshal(payload[4:4+metaLen], &meta); err != nil {
		return SyntheticFrameMeta{}, false
	}
	return meta, true
}
