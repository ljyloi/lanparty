package voice

import (
	"math"
	"sync"
	"testing"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestOpus48kCodec_RoundTripPLCAndConcurrency(t *testing.T) {
	c, err := NewOpus48kCodec(48)
	if err != nil {
		t.Fatalf("NewOpus48kCodec: %v", err)
	}
	defer c.Close()

	if c.ID() != protocol.VoiceCodecOpus {
		t.Fatalf("ID = %v, want VoiceCodecOpus", c.ID())
	}

	// Feed 15 frames of 48 kHz speech-like harmonic tone (includes 14 kHz upper harmonic
	// to confirm Fullband >12 kHz bandwidth preservation).
	var lastPkt []byte
	var lastOut []int16
	for f := 0; f < 15; f++ {
		pcm := make([]int16, FrameSamples)
		base := f * FrameSamples
		for i := range pcm {
			tm := float64(base+i) / SampleRate
			v := 0.35*math.Sin(2*math.Pi*440*tm) + 0.15*math.Sin(2*math.Pi*2200*tm) + 0.08*math.Sin(2*math.Pi*14000*tm)
			pcm[i] = floatToInt16(v)
		}
		pkt := c.Encode(pcm)
		if len(pkt) == 0 {
			t.Fatalf("frame %d: empty Opus packet", f)
		}
		if len(pkt) > 250 {
			t.Fatalf("frame %d: unexpectedly large Opus packet %d bytes", f, len(pkt))
		}
		dec, err := c.Decode(pkt)
		if err != nil {
			t.Fatalf("frame %d: Decode: %v", f, err)
		}
		if len(dec) != FrameSamples {
			t.Fatalf("frame %d: decoded %d samples, want %d", f, len(dec), FrameSamples)
		}
		lastPkt = pkt
		lastOut = dec
	}

	if rms := FrameRMS(lastOut); rms < 0.15 {
		t.Fatalf("decoded Opus RMS too low: %.4f", rms)
	}

	// Verify native Packet Loss Concealment (PLC) and In-Band FEC decoding.
	plc, err := c.DecodePLC(FrameSamples)
	if err != nil || len(plc) != FrameSamples {
		t.Fatalf("DecodePLC failed: len=%d err=%v", len(plc), err)
	}
	if FrameRMS(plc) < 0.05 {
		t.Fatalf("expected non-silent PLC continuation, got RMS=%.4f", FrameRMS(plc))
	}
	fec, err := c.DecodeFEC(lastPkt, FrameSamples)
	if err != nil || len(fec) != FrameSamples {
		t.Fatalf("DecodeFEC failed: len=%d err=%v", len(fec), err)
	}

	// Dynamic bitrate update must succeed cleanly.
	c.SetBitrate(64)
	if pkt := c.Encode(generateSine48k(440, 1200, 0, FrameSamples)); len(pkt) == 0 {
		t.Fatal("Encode after SetBitrate(64) returned empty packet")
	}

	// Verify concurrent multi-peer isolated instances under -race.
	var wg sync.WaitGroup
	errCh := make(chan error, 6)
	t0 := time.Now()
	for p := 0; p < 6; p++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			peerCodec, err := NewOpus48kCodec(48)
			if err != nil {
				errCh <- err
				return
			}
			defer peerCodec.Close()
			src := generateSine48k(float64(300+idx*80), float64(1800+idx*120), 0, FrameSamples)
			for i := 0; i < 20; i++ {
				wire := peerCodec.Encode(src)
				if len(wire) == 0 {
					errCh <- ErrInvalidEncodedFrame
					return
				}
				if _, err := peerCodec.Decode(wire); err != nil {
					errCh <- err
					return
				}
			}
		}(p)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent Opus peer error: %v", err)
	}
	t.Logf("6 concurrent peers x 20 frames (48kHz Opus enc+dec) finished in %v", time.Since(t0))
}

func TestCaptureDSPAntiTailClippingAndDFN3Bypass(t *testing.T) {
	// 1. DeepFilterNet3 external mode must bypass Go STFT completely (zero double-suppression).
	pDFN3 := profileForModeKind(DenoiseModeAI, ExternalDenoiseDFN3)
	if pDFN3.enabled {
		t.Fatalf("expected Go STFT disabled when DeepFilterNet3 is active, got %+v", pDFN3)
	}
	if sLite := (Settings{DenoiseMode: DenoiseModeAILite}).Normalized(); sLite.DenoiseMode != DenoiseModeAILite || !sLite.DenoiseEnabled {
		t.Fatalf("expected ai_lite normalization, got %+v", sLite)
	}

	// 2. Dual-threshold hysteresis protects soft trailing syllables (0.60 * VADThreshold)
	//    from being clipped, and neural speechHint=+1 protects even quieter endings (0.35 * VADThreshold).
	cfg := DefaultSettings()
	cfg.DenoiseMode = DenoiseModeAI
	cfg.AGCEnabled = false
	cfg.VADThreshold = 0.025
	dsp := NewCaptureDSP(cfg)
	dsp.SetExternalDenoise(ExternalDenoiseDFN3)
	if got := dsp.ActiveDenoiserEngine(); got != "deepfilternet3" {
		t.Fatalf("ActiveDenoiserEngine = %q, want deepfilternet3", got)
	}

	// Onset with strong speech (RMS ~0.18).
	for i := 0; i < 4; i++ {
		res := dsp.ProcessWithHint(generateSine48k(440, 8000, i*FrameSamples, FrameSamples), false, 1)
		if !res.Speaking {
			t.Fatalf("onset frame %d expected Speaking=true", i)
		}
	}

	// Soft trailing syllable at amplitude 700 (~0.015 RMS = 0.60 * VADThreshold):
	// previously clipped once hangover expired; with dual-threshold hysteresis it stays continuously active!
	for i := 0; i < VADHangoverFrames+10; i++ {
		res := dsp.ProcessWithHint(generateSine48k(320, 700, (10+i)*FrameSamples, FrameSamples), false, 0)
		if !res.Speaking {
			t.Fatalf("soft trailing syllable frame %d clipped prematurely (level=%.4f)", i, res.Level)
		}
	}

	// Even softer whispered tail (~0.009 RMS = 0.36 * VADThreshold) kept alive when DFN3 PauseGate hints speech=+1.
	for i := 0; i < VADHangoverFrames+5; i++ {
		res := dsp.ProcessWithHint(generateSine48k(300, 420, (50+i)*FrameSamples, FrameSamples), false, 1)
		if !res.Speaking {
			t.Fatalf("whispered tail with neural hint=+1 frame %d clipped prematurely (level=%.4f)", i, res.Level)
		}
	}

	// Transition to pure silence: must hold for exact VADHangoverFrames (25 = 500ms) and close on frame 26.
	silence := make([]int16, FrameSamples)
	for i := 1; i <= VADHangoverFrames; i++ {
		res := dsp.ProcessWithHint(silence, false, -1)
		if !res.Speaking {
			t.Fatalf("hangover frame %d/%d dropped Speaking too early", i, VADHangoverFrames)
		}
	}
	resAfter := dsp.ProcessWithHint(silence, false, -1)
	if resAfter.Speaking {
		t.Fatalf("expected Speaking=false immediately after %d hangover frames", VADHangoverFrames)
	}

	// Verify cosine fade-out monotonically attenuates the last VADFadeOutFrames frames cleanly toward 0.
	dspFade := NewCaptureDSP(cfg)
	dspFade.SetExternalDenoise(ExternalDenoiseDFN3)
	for i := 0; i < 3; i++ {
		_ = dspFade.ProcessWithHint(generateSine48k(440, 8000, i*FrameSamples, FrameSamples), false, 1)
	}
	var fadeLevels []float32
	for i := 1; i <= VADHangoverFrames; i++ {
		res := dspFade.ProcessWithHint(generateSine48k(300, 180, (10+i)*FrameSamples, FrameSamples), false, 0)
		if i > VADHangoverFrames-VADFadeOutFrames {
			fadeLevels = append(fadeLevels, FrameRMS(res.PCM))
		}
	}
	if len(fadeLevels) != VADFadeOutFrames {
		t.Fatalf("expected %d fade frames, got %d", VADFadeOutFrames, len(fadeLevels))
	}
	if fadeLevels[0] <= fadeLevels[len(fadeLevels)-1]*2.0 {
		t.Fatalf("expected monotonic cosine fade-out envelope, got RMS sequence %v", fadeLevels)
	}
}

func TestVoiceEngineOpus48kNegotiationPLCAndLegacyFallback(t *testing.T) {
	var (
		mu         sync.Mutex
		rxEngine   *VoiceEngine
		dropSeq    int
		sentCodecs []protocol.VoiceCodec
	)

	cfg := DefaultSettings()
	cfg.DenoiseMode = DenoiseModeOff
	cfg.AGCEnabled = false

	e1, err := NewEngine(Config{
		LocalPeerID:  1,
		SessionToken: 101,
		Settings:     cfg,
		SendVPS: func(raw []byte) error {
			if protocol.ClassifyPacket(raw) != protocol.PacketVoiceData {
				return nil
			}
			f, decErr := protocol.DecodeVoiceFrame(raw)
			if decErr == nil {
				mu.Lock()
				sentCodecs = append(sentCodecs, protocol.CodecFromVoiceFlags(f.Flags))
				dropSeq++
				shouldDrop := dropSeq == 6 // Drop frame #6 to exercise native Opus DecodePLC
				dst := rxEngine
				mu.Unlock()
				if !shouldDrop && dst != nil {
					dst.HandleInboundUDP(protocol.PacketVoiceData, nil, raw)
				}
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("NewEngine e1: %v", err)
	}
	defer e1.Close()

	e2, err := NewEngine(Config{
		LocalPeerID:  2,
		SessionToken: 102,
		Settings:     cfg,
	})
	if err != nil {
		t.Fatalf("NewEngine e2: %v", err)
	}
	defer e2.Close()

	mu.Lock()
	rxEngine = e2
	mu.Unlock()

	roster := protocol.VoiceRosterEvent{
		ChannelID: "opus-room",
		Members: []protocol.VoiceMember{
			{PeerID: 1, PlayerName: "Alice", VoicePubKey: e1.PublicKeyBase64()},
			{PeerID: 2, PlayerName: "Bob", VoicePubKey: e2.PublicKeyBase64()},
		},
	}
	var keyMsgs []protocol.VoiceKeyDistribute
	e1.cfg.SendSignaling = func(mt protocol.MessageType, payload any) error {
		if mt == protocol.MsgVoiceKeyDistribute {
			if km, ok := payload.(protocol.VoiceKeyDistribute); ok {
				km.FromPeerID = 1
				km.FromPubKey = e1.PublicKeyBase64()
				keyMsgs = append(keyMsgs, km)
			}
		}
		return nil
	}

	routeOpus := protocol.VoiceRouteUpdate{
		ChannelID:      "opus-room",
		ActiveHub:      protocol.VoiceHubVPS,
		Reason:         protocol.VoiceReasonLobbyChannel,
		VPSChannelID:   500,
		KeyCoordinator: 1,
		Codec:          protocol.VoiceCodecOpus,
	}
	e1.ApplyRoster(roster)
	e2.ApplyRoster(roster)
	e1.ApplyRouteUpdate(routeOpus)
	e2.ApplyRouteUpdate(routeOpus)
	for _, km := range keyMsgs {
		if err := e2.HandleKeyDistribute(km); err != nil {
			t.Fatalf("e2 HandleKeyDistribute: %v", err)
		}
	}

	if snap := e1.Snapshot(); snap.ActiveCodec != "opus_48k" {
		t.Fatalf("e1 ActiveCodec = %q, want opus_48k", snap.ActiveCodec)
	}

	// Send 12 active 48 kHz voice frames (frame #6 dropped to trigger native Opus PLC).
	for i := 0; i < 12; i++ {
		if i == 8 {
			s64 := cfg
			s64.BitrateKbps = 64
			e1.SetSettings(s64)
		}
		pcm := generateSine48k(440, 12000, i*FrameSamples, FrameSamples)
		if err := e1.FeedCapturePCM(pcm); err != nil {
			t.Fatalf("FeedCapturePCM frame %d: %v", i, err)
		}
	}

	var nonZeroFrames int
	for i := 0; i < 16; i++ {
		out := e2.PullPlaybackPCM()
		if FrameRMS(out) > 0.05 {
			nonZeroFrames++
		}
	}
	if nonZeroFrames < 8 {
		t.Fatalf("expected >=8 decoded 48kHz Opus playback frames with audio energy, got %d", nonZeroFrames)
	}

	// Simulate legacy v0.7.0 peer joining -> server broadcasts VoiceCodecADPCM24k fallback.
	routeLegacy := routeOpus
	routeLegacy.Codec = protocol.VoiceCodecADPCM24k
	e1.ApplyRouteUpdate(routeLegacy)
	if snap := e1.Snapshot(); snap.ActiveCodec != "adpcm_24k" {
		t.Fatalf("e1 ActiveCodec after legacy fallback = %q, want adpcm_24k", snap.ActiveCodec)
	}
	if err := e1.FeedCapturePCM(generateSine48k(440, 12000, 20*FrameSamples, FrameSamples)); err != nil {
		t.Fatalf("FeedCapturePCM legacy fallback: %v", err)
	}

	mu.Lock()
	gotCodecs := append([]protocol.VoiceCodec(nil), sentCodecs...)
	mu.Unlock()
	if len(gotCodecs) != 13 {
		t.Fatalf("expected 13 transmitted frames, got %d", len(gotCodecs))
	}
	for i := 0; i < 12; i++ {
		if gotCodecs[i] != protocol.VoiceCodecOpus {
			t.Fatalf("frame %d codec = %d, want VoiceCodecOpus", i, gotCodecs[i])
		}
	}
	if gotCodecs[12] != protocol.VoiceCodecADPCM24k {
		t.Fatalf("frame 12 codec = %d, want VoiceCodecADPCM24k after legacy downgrade", gotCodecs[12])
	}
}
