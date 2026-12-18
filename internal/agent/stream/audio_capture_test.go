package stream

import (
	"context"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/ljyloi/lanparty/internal/agent/netstack"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestStereoADPCMCodecRoundTripAndSinglePacketSize(t *testing.T) {
	codec := NewStereoADPCMCodec()
	pcm := make([]int16, StreamAudioFrameSamplesPerCh*StreamAudioChannels)
	for i := 0; i < StreamAudioFrameSamplesPerCh; i++ {
		// Distinct frequencies on L (440 Hz) and R (880 Hz) to verify stereo separation.
		sL := math.Sin(2 * math.Pi * 440.0 * float64(i) / float64(StreamAudioSampleRate))
		sR := math.Sin(2 * math.Pi * 880.0 * float64(i) / float64(StreamAudioSampleRate))
		pcm[i*2] = int16(sL * 24000)
		pcm[i*2+1] = int16(sR * 24000)
	}

	encoded := codec.Encode(pcm)
	// 8B header + 959 remaining stereo nibble bytes = 967 bytes (< 1200B single UDP datagram).
	if len(encoded) != streamAudioADPCMHeaderSize+StreamAudioFrameSamplesPerCh-1 {
		t.Fatalf("encoded length = %d, want %d", len(encoded), streamAudioADPCMHeaderSize+StreamAudioFrameSamplesPerCh-1)
	}
	if len(encoded) > MaxFragmentPayload {
		t.Fatalf("encoded audio payload %dB exceeds single UDP fragment payload budget %dB",
			len(encoded), MaxFragmentPayload)
	}

	decoded, err := DecodeStereoADPCM(encoded)
	if err != nil {
		t.Fatalf("DecodeStereoADPCM: %v", err)
	}
	if len(decoded) != len(pcm) {
		t.Fatalf("decoded len = %d, want %d", len(decoded), len(pcm))
	}

	var sigEnergy, errEnergy float64
	for i := range pcm {
		s := float64(pcm[i])
		d := s - float64(decoded[i])
		sigEnergy += s * s
		errEnergy += d * d
	}
	snrDB := 10 * math.Log10(sigEnergy/(errEnergy+1e-9))
	if snrDB < 25.0 {
		t.Fatalf("ADPCM stereo SNR too low: %.2f dB (want >= 25 dB)", snrDB)
	}
}

func TestResampleFloat32ToStereo48kPCM16(t *testing.T) {
	// 10 ms at 44.1 kHz mono -> ~480 stereo frames at 48 kHz.
	in := make([]float32, 441)
	for i := range in {
		in[i] = 0.5
	}
	out := ResampleFloat32ToStereo48kPCM16(in, 44100, 1)
	wantFrames := int(int64(len(in)) * StreamAudioSampleRate / 44100)
	if len(out) != wantFrames*2 {
		t.Fatalf("resampled len = %d, want %d", len(out), wantFrames*2)
	}
	if out[0] < 16000 || out[1] != out[0] {
		t.Fatalf("expected duplicated ~16383 stereo samples, got L=%d R=%d", out[0], out[1])
	}

	// Verify clipping protection on out-of-range float32 inputs.
	clipped := ResampleFloat32ToStereo48kPCM16([]float32{2.5, -2.5}, 48000, 2)
	if len(clipped) != 2 || clipped[0] != 32767 || clipped[1] != -32768 {
		t.Fatalf("unexpected clipped samples: %v", clipped)
	}
}

func TestConvertBGRAToNV12ColorAndDownscale(t *testing.T) {
	// Test pure white and pure red on 4x4 BGRA.
	makeSolid := func(w, h int, b, g, r byte) []byte {
		buf := make([]byte, w*h*4)
		for i := 0; i < w*h; i++ {
			buf[i*4] = b
			buf[i*4+1] = g
			buf[i*4+2] = r
			buf[i*4+3] = 255
		}
		return buf
	}

	white := makeSolid(4, 4, 255, 255, 255)
	nv12 := ConvertBGRAToNV12(white, 4, 4, 16, nil, 4, 4)
	if len(nv12) != 4*4*3/2 {
		t.Fatalf("NV12 len = %d, want 24", len(nv12))
	}
	if nv12[0] < 234 || nv12[0] > 236 {
		t.Fatalf("white Y = %d, want ~235", nv12[0])
	}
	if nv12[16] < 126 || nv12[16] > 130 || nv12[17] < 126 || nv12[17] > 130 {
		t.Fatalf("white UV = (%d,%d), want ~(128,128)", nv12[16], nv12[17])
	}

	red := makeSolid(8, 8, 0, 0, 255)
	scaled := ConvertBGRAToNV12(red, 8, 8, 32, nil, 4, 4)
	if len(scaled) != 24 {
		t.Fatalf("scaled NV12 len = %d, want 24", len(scaled))
	}
	// Red in BT.601 studio swing: Y ~ 82, U ~ 90, V ~ 240.
	if scaled[0] < 80 || scaled[0] > 84 || scaled[16] > 95 || scaled[17] < 235 {
		t.Fatalf("unexpected red NV12 Y=%d U=%d V=%d", scaled[0], scaled[16], scaled[17])
	}
}

func TestH264ParamCachePrependsSPSPPSOnIDR(t *testing.T) {
	var cache H264ParamCache

	// First AU contains SPS (type 7), PPS (type 8), and IDR (type 5) with mixed 4B/3B start codes.
	firstAU := []byte{
		0, 0, 0, 1, 0x67, 0x4D, 0x00, 0x2A, // SPS
		0, 0, 1, 0x68, 0xEE, 0x3C, 0x80, // PPS
		0, 0, 0, 1, 0x65, 0x88, 0x84, 0x01, // IDR
	}
	norm1, isIDR1 := cache.ProcessAccessUnit(firstAU)
	if !isIDR1 {
		t.Fatalf("expected firstAU to be detected as IDR")
	}
	if len(norm1) != len(firstAU) {
		t.Fatalf("firstAU already had SPS+PPS, should pass through unchanged")
	}

	// Non-IDR P-frame (type 1) should not be modified.
	pFrame := []byte{0, 0, 0, 1, 0x41, 0x9A, 0x22, 0x11}
	normP, isIDRP := cache.ProcessAccessUnit(pFrame)
	if isIDRP || len(normP) != len(pFrame) {
		t.Fatalf("P-frame should not be marked IDR or modified")
	}

	// Subsequent IDR without SPS/PPS must automatically get cached SPS+PPS prepended!
	bareIDR := []byte{0, 0, 0, 1, 0x65, 0x88, 0x99, 0xAA}
	norm2, isIDR2 := cache.ProcessAccessUnit(bareIDR)
	if !isIDR2 {
		t.Fatalf("expected bareIDR to be detected as IDR")
	}
	nalus := splitAnnexBNALUs(norm2)
	if len(nalus) != 3 || (nalus[0][0]&0x1F) != 7 || (nalus[1][0]&0x1F) != 8 || (nalus[2][0]&0x1F) != 5 {
		t.Fatalf("expected [SPS, PPS, IDR] after prepend, got %d NALUs", len(nalus))
	}
}

type fakeAudioSource struct {
	mu     sync.Mutex
	cancel context.CancelFunc
	done   chan struct{}
}

func (f *fakeAudioSource) Start(ctx context.Context, onFrame func(AudioFrame)) error {
	runCtx, cancel := context.WithCancel(ctx)
	f.mu.Lock()
	f.cancel = cancel
	f.done = make(chan struct{})
	f.mu.Unlock()

	go func() {
		defer close(f.done)
		codec := NewStereoADPCMCodec()
		pcm := make([]int16, StreamAudioFrameSamplesPerCh*StreamAudioChannels)
		for i := 0; i < StreamAudioFrameSamplesPerCh; i++ {
			pcm[i*2] = int16(12000 * math.Sin(float64(i)*0.1))
			pcm[i*2+1] = int16(-12000 * math.Sin(float64(i)*0.1))
		}
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		var ts uint32
		for {
			select {
			case <-runCtx.Done():
				return
			case <-ticker.C:
				ts += 20000
				onFrame(AudioFrame{
					TimestampUs: ts,
					SampleRate:  StreamAudioSampleRate,
					Channels:    StreamAudioChannels,
					Payload:     codec.Encode(pcm),
				})
			}
		}
	}()
	return nil
}

func (f *fakeAudioSource) Close() {
	f.mu.Lock()
	cancel := f.cancel
	done := f.done
	f.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
}

func TestEngineAudioRelayThroughDepth1ToDepth2(t *testing.T) {
	directPath := func(uint64) (netstack.PathKind, time.Duration) {
		return netstack.PathLAN, 2 * time.Millisecond
	}
	noopSend := func(protocol.MessageType, any) error { return nil }

	var (
		d1AudioCount int
		d2AudioCount int
		mu           sync.Mutex
	)

	root, err := NewEngine(EngineConfig{
		LocalPeerID:      1,
		LocalVirtualIP:   "127.0.0.1",
		LocalRole:        protocol.RoleHost,
		ListenPort:       0,
		AllowRelay:       true,
		UploadBudgetMbps: 12,
		SendSignaling:    noopSend,
		PathCheck:        directPath,
		AudioFactory: func(req protocol.StreamStartRequest) AudioSource {
			return &fakeAudioSource{}
		},
	})
	if err != nil {
		t.Fatalf("root NewEngine: %v", err)
	}
	defer root.Close()

	d1, err := NewEngine(EngineConfig{
		LocalPeerID:      2,
		LocalVirtualIP:   "127.0.0.1",
		LocalRole:        protocol.RoleGuest,
		ListenPort:       0,
		AllowRelay:       true,
		UploadBudgetMbps: 12,
		SendSignaling:    noopSend,
		PathCheck:        directPath,
		OnAudio: func(a DecodedAudio) {
			if len(a.PCM) == StreamAudioFrameSamplesPerCh*StreamAudioChannels {
				mu.Lock()
				d1AudioCount++
				mu.Unlock()
			}
		},
	})
	if err != nil {
		t.Fatalf("d1 NewEngine: %v", err)
	}
	defer d1.Close()

	d2, err := NewEngine(EngineConfig{
		LocalPeerID:      3,
		LocalVirtualIP:   "127.0.0.1",
		LocalRole:        protocol.RoleGuest,
		ListenPort:       0,
		AllowRelay:       false,
		UploadBudgetMbps: 12,
		SendSignaling:    noopSend,
		PathCheck:        directPath,
		OnAudio: func(a DecodedAudio) {
			if len(a.PCM) == StreamAudioFrameSamplesPerCh*StreamAudioChannels {
				mu.Lock()
				d2AudioCount++
				mu.Unlock()
			}
		},
	})
	if err != nil {
		t.Fatalf("d2 NewEngine: %v", err)
	}
	defer d2.Close()

	streamInfo := &protocol.StreamInfo{
		StreamID:       "audio-tree-1",
		StreamerPeerID: 1,
		StreamerName:   "Host",
		StreamerIP:     "127.0.0.1",
		StreamPort:     root.LocalPort(),
		Title:          "Game With Audio",
		Codec:          protocol.StreamCodecSynthetic,
		Width:          1280,
		Height:         720,
		FPS:            30,
		BitrateKbps:    2500,
		AudioEnabled:   true,
		ViewerCount:    2,
	}
	topo := &protocol.StreamTopologyEvent{
		RoomCode:        "9000",
		StreamID:        "audio-tree-1",
		Version:         1,
		Active:          true,
		NegotiatedCodec: protocol.StreamCodecSynthetic,
		Nodes: []protocol.StreamTreeEdge{
			{
				PeerID:     1,
				PlayerName: "Host",
				VirtualIP:  "127.0.0.1",
				StreamPort: root.LocalPort(),
				Depth:      0,
				Children: []protocol.StreamChildEndpoint{
					{PeerID: 2, PlayerName: "Relay1", VirtualIP: "127.0.0.1", StreamPort: d1.LocalPort()},
				},
			},
			{
				PeerID:       2,
				PlayerName:   "Relay1",
				VirtualIP:    "127.0.0.1",
				StreamPort:   d1.LocalPort(),
				Depth:        1,
				ParentPeerID: 1,
				ParentIP:     "127.0.0.1",
				ParentPort:   root.LocalPort(),
				Children: []protocol.StreamChildEndpoint{
					{PeerID: 3, PlayerName: "Leaf2", VirtualIP: "127.0.0.1", StreamPort: d2.LocalPort()},
				},
			},
			{
				PeerID:       3,
				PlayerName:   "Leaf2",
				VirtualIP:    "127.0.0.1",
				StreamPort:   d2.LocalPort(),
				Depth:        2,
				ParentPeerID: 2,
				ParentIP:     "127.0.0.1",
				ParentPort:   d1.LocalPort(),
			},
		},
	}

	syncEvt := protocol.StreamSyncEvent{
		RoomCode: "9000",
		Active:   true,
		Stream:   streamInfo,
		Topology: topo,
	}
	d2.ApplyStreamSync(syncEvt)
	d1.ApplyStreamSync(syncEvt)
	root.ApplyStreamSync(syncEvt)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		c1, c2 := d1AudioCount, d2AudioCount
		mu.Unlock()
		s1 := d1.Snapshot()
		s2 := d2.Snapshot()
		if c1 >= 5 && c2 >= 5 && s1.FramesDelivered >= 3 && s2.FramesDelivered >= 3 {
			// Regression check (P0-1): interleaved 50Hz audio MUST NOT pollute video sequence numbers
			// or trigger spurious NACKs / loss on either Depth-1 or Depth-2.
			if s1.NACKsSent != 0 || s2.NACKsSent != 0 {
				t.Fatalf("expected 0 spurious NACKs during concurrent audio+video streaming, got D1=%d D2=%d",
					s1.NACKsSent, s2.NACKsSent)
			}
			if s1.LossPercent != 0 || s2.LossPercent != 0 {
				t.Fatalf("expected 0%% fake loss during concurrent audio+video streaming, got D1=%.1f%% D2=%.1f%%",
					s1.LossPercent, s2.LossPercent)
			}
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	mu.Lock()
	c1, c2 := d1AudioCount, d2AudioCount
	mu.Unlock()
	t.Fatalf("expected >=5 stereo audio frames and >=3 video frames on D1 and D2, got audio=(%d,%d) video=(%d,%d)",
		c1, c2, d1.Snapshot().FramesDelivered, d2.Snapshot().FramesDelivered)
}
