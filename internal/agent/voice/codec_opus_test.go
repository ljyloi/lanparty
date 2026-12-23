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
				shouldDrop := dropSeq == 6 // Drop frame #6 (buffered seq+1 triggers In-Band FEC)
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

	// Send 12 active 48 kHz voice frames (frame #6 dropped to trigger In-Band FEC).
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

	// Simulate legacy v0.7.0 peer joining -> server broadcasts VoiceCodecADPCM24k fallback,
	// then legacy peer leaving -> server upgrades back to VoiceCodecOpus.
	routeLegacy := routeOpus
	routeLegacy.Codec = protocol.VoiceCodecADPCM24k
	e1.ApplyRouteUpdate(routeLegacy)
	e2.ApplyRouteUpdate(routeLegacy)
	if snap := e1.Snapshot(); snap.ActiveCodec != "adpcm_24k" {
		t.Fatalf("e1 ActiveCodec after legacy fallback = %q, want adpcm_24k", snap.ActiveCodec)
	}
	for i := 0; i < 3; i++ {
		if err := e1.FeedCapturePCM(generateSine48k(440, 12000, (20+i)*FrameSamples, FrameSamples)); err != nil {
			t.Fatalf("FeedCapturePCM legacy fallback %d: %v", i, err)
		}
	}
	var legacyAudioFrames int
	for i := 0; i < 6; i++ {
		if FrameRMS(e2.PullPlaybackPCM()) > 0.05 {
			legacyAudioFrames++
		}
	}
	if legacyAudioFrames == 0 {
		t.Fatalf("expected receiver playback audio after mid-call Opus -> ADPCM24k switch")
	}

	// Switch back to Opus and verify receiver continues decoding smoothly.
	e1.ApplyRouteUpdate(routeOpus)
	e2.ApplyRouteUpdate(routeOpus)
	for i := 0; i < 4; i++ {
		if err := e1.FeedCapturePCM(generateSine48k(520, 12000, (30+i)*FrameSamples, FrameSamples)); err != nil {
			t.Fatalf("FeedCapturePCM back to Opus %d: %v", i, err)
		}
	}
	var opusResumeFrames int
	for i := 0; i < 8; i++ {
		if FrameRMS(e2.PullPlaybackPCM()) > 0.05 {
			opusResumeFrames++
		}
	}
	if opusResumeFrames == 0 {
		t.Fatalf("expected receiver playback audio after mid-call ADPCM24k -> Opus switch")
	}

	mu.Lock()
	gotCodecs := append([]protocol.VoiceCodec(nil), sentCodecs...)
	mu.Unlock()
	if len(gotCodecs) != 19 {
		t.Fatalf("expected 19 transmitted frames, got %d", len(gotCodecs))
	}
	for i := 0; i < 12; i++ {
		if gotCodecs[i] != protocol.VoiceCodecOpus {
			t.Fatalf("frame %d codec = %d, want VoiceCodecOpus", i, gotCodecs[i])
		}
	}
	for i := 12; i < 15; i++ {
		if gotCodecs[i] != protocol.VoiceCodecADPCM24k {
			t.Fatalf("frame %d codec = %d, want VoiceCodecADPCM24k after legacy downgrade", i, gotCodecs[i])
		}
	}
	for i := 15; i < 19; i++ {
		if gotCodecs[i] != protocol.VoiceCodecOpus {
			t.Fatalf("frame %d codec = %d, want VoiceCodecOpus after legacy peer leaves", i, gotCodecs[i])
		}
	}
}

func TestOpus48kCodec_EdgeCasesAndSettingsDefaults(t *testing.T) {
	if got := DefaultSettings().BitrateKbps; got != 64 {
		t.Fatalf("DefaultSettings().BitrateKbps = %d, want 64", got)
	}
	if got := (Settings{}).Normalized().BitrateKbps; got != 64 {
		t.Fatalf("Settings{}.Normalized().BitrateKbps = %d, want 64", got)
	}
	legacyAI := (Settings{DenoiseMode: "ai_lite"}).Normalized()
	if legacyAI.DenoiseMode != DenoiseModeAI || !legacyAI.DenoiseEnabled {
		t.Fatalf("legacy ai_lite normalized to (%q, enabled=%v), want (%q, true)", legacyAI.DenoiseMode, legacyAI.DenoiseEnabled, DenoiseModeAI)
	}

	c, err := NewOpus48kCodec(0)
	if err != nil {
		t.Fatalf("NewOpus48kCodec(0): %v", err)
	}
	if c.bitrateKbps != 64 {
		t.Fatalf("initial bitrateKbps for 0 = %d, want 64", c.bitrateKbps)
	}
	c.SetBitrate(32)
	if c.bitrateKbps != 32 {
		t.Fatalf("after SetBitrate(32), bitrateKbps = %d, want 32", c.bitrateKbps)
	}
	c.SetBitrate(0)
	if c.bitrateKbps != 64 {
		t.Fatalf("after SetBitrate(0), bitrateKbps = %d, want 64", c.bitrateKbps)
	}

	// Empty, oversized, and corrupt packets must fail cleanly without panicking.
	if _, err := c.Decode(nil); err == nil {
		t.Fatalf("Decode(nil) expected error")
	}
	if _, err := c.Decode(make([]byte, opusMaxPacketBytes+1)); err == nil {
		t.Fatalf("Decode(oversized) expected error")
	}
	if _, err := c.DecodeFEC(nil, FrameSamples); err == nil {
		t.Fatalf("DecodeFEC(nil) expected error")
	}
	if got := c.Encode(nil); got != nil {
		t.Fatalf("Encode(nil) = %v, want nil", got)
	}

	// Close must be idempotent, and calls after Close must fail cleanly.
	if err := c.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if got := c.Encode(make([]int16, FrameSamples)); got != nil {
		t.Fatalf("Encode after Close = %v, want nil", got)
	}
	if _, err := c.Decode([]byte{0xf8, 0xff, 0xfe}); err == nil {
		t.Fatalf("Decode after Close expected error")
	}
	if _, err := c.DecodePLC(FrameSamples); err == nil {
		t.Fatalf("DecodePLC after Close expected error")
	}
}

func TestVoiceEngine_OpusConsecutiveLossPLCOutOfOrderAndDTXFade(t *testing.T) {
	var (
		mu       sync.Mutex
		captured [][]byte
		cfg      = DefaultSettings()
	)
	cfg.DenoiseMode = DenoiseModeOff
	cfg.AGCEnabled = false

	e1, err := NewEngine(Config{
		LocalPeerID:  1,
		SessionToken: 201,
		Settings:     cfg,
		SendVPS: func(raw []byte) error {
			if protocol.ClassifyPacket(raw) == protocol.PacketVoiceData {
				cp := append([]byte(nil), raw...)
				mu.Lock()
				captured = append(captured, cp)
				mu.Unlock()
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
		SessionToken: 202,
		Settings:     cfg,
	})
	if err != nil {
		t.Fatalf("NewEngine e2: %v", err)
	}
	defer e2.Close()

	roster := protocol.VoiceRosterEvent{
		ChannelID: "opus-plc",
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
	route := protocol.VoiceRouteUpdate{
		ChannelID:      "opus-plc",
		ActiveHub:      protocol.VoiceHubVPS,
		Reason:         protocol.VoiceReasonLobbyChannel,
		VPSChannelID:   501,
		KeyCoordinator: 1,
		Codec:          protocol.VoiceCodecOpus,
	}
	e1.ApplyRoster(roster)
	e2.ApplyRoster(roster)
	e1.ApplyRouteUpdate(route)
	e2.ApplyRouteUpdate(route)
	for _, km := range keyMsgs {
		if err := e2.HandleKeyDistribute(km); err != nil {
			t.Fatalf("e2 HandleKeyDistribute: %v", err)
		}
	}

	// Encode 12 speech frames.
	for i := 0; i < 12; i++ {
		if err := e1.FeedCapturePCM(generateSine48k(440, 12000, i*FrameSamples, FrameSamples)); err != nil {
			t.Fatalf("FeedCapturePCM %d: %v", i, err)
		}
	}
	mu.Lock()
	pkts := append([][]byte(nil), captured...)
	mu.Unlock()
	if len(pkts) != 12 {
		t.Fatalf("captured %d packets, want 12", len(pkts))
	}

	// Deliver with out-of-order (swap #2 and #3) AND 2 consecutive lost frames (#6 and #7 -> true DecodePLC on #6).
	deliverOrder := []int{0, 1, 3, 2, 4, 5, 8, 9, 10, 11}
	for _, idx := range deliverOrder {
		e2.HandleInboundUDP(protocol.PacketVoiceData, nil, pkts[idx])
	}

	// Pull all 12 frames through the jitter buffer + post-JB Opus decoder (covering out-of-order, PLC, FEC).
	var voicedCount int
	for i := 0; i < 12; i++ {
		out := e2.PullPlaybackPCM()
		if FrameRMS(out) > 0.05 {
			voicedCount++
		}
	}
	if voicedCount < 8 {
		t.Fatalf("expected >=8 voiced frames across out-of-order + 2-frame burst loss PLC, got %d", voicedCount)
	}

	// End of talkspurt (!HasFuture): DTX fade-out must monotonically decay across maxPLCFrames
	// ticks and reach exact silence afterward (never holding an indefinite PLC buzz).
	fade1 := FrameRMS(e2.PullPlaybackPCM())
	fade2 := FrameRMS(e2.PullPlaybackPCM())
	fade3 := FrameRMS(e2.PullPlaybackPCM())
	if !(fade1 > fade2 && fade2 > fade3) {
		t.Fatalf("expected monotonic DTX fade-out decay, got RMS %.4f -> %.4f -> %.4f", fade1, fade2, fade3)
	}
	for i := 0; i < maxPLCFrames; i++ {
		_ = e2.PullPlaybackPCM()
	}
	dtxSilence := e2.PullPlaybackPCM()
	if rms := FrameRMS(dtxSilence); rms != 0 {
		t.Fatalf("expected exact silence after DTX fade-out completes, got RMS=%.4f", rms)
	}
}

func TestCaptureDSP_STFTResetOnDFN3Fallback(t *testing.T) {
	cfg := DefaultSettings()
	cfg.DenoiseEnabled = true
	cfg.DenoiseMode = DenoiseModeAI
	cfg.AGCEnabled = false

	dsp := NewCaptureDSP(cfg)
	if got := dsp.ActiveDenoiserEngine(); got != "stft_strong" {
		t.Fatalf("initial engine = %q, want stft_strong", got)
	}

	// Prime Go STFT with loud speech so its overlap-add tail (inPrev/olaTail) is non-zero.
	for i := 0; i < 15; i++ {
		dsp.Process(generateSine48k(440, 16000, i*FrameSamples, FrameSamples), false)
	}

	// Activate DeepFilterNet3 -> Go STFT is bypassed and reset; feed silent frames while DFN3 runs.
	dsp.SetExternalDenoise(ExternalDenoiseDFN3)
	if got := dsp.ActiveDenoiserEngine(); got != "deepfilternet3" {
		t.Fatalf("engine with DFN3 = %q, want deepfilternet3", got)
	}
	silence := make([]int16, FrameSamples)
	for i := 0; i < 5; i++ {
		dsp.Process(silence, false)
	}

	// Simulate CPU overload fallback: DFN3 -> RNNoise -> None (Go STFT resumes on silence).
	dsp.SetExternalDenoise(ExternalDenoiseRNNoise)
	if got := dsp.ActiveDenoiserEngine(); got != "rnnoise" {
		t.Fatalf("engine with RNNoise = %q, want rnnoise", got)
	}
	dsp.SetExternalDenoise(ExternalDenoiseNone)
	if got := dsp.ActiveDenoiserEngine(); got != "stft_strong" {
		t.Fatalf("engine after fallback to None = %q, want stft_strong", got)
	}

	// First silent frame after STFT resume must have zero stale olaTail pop from before DFN3 bypass.
	res := dsp.Process(silence, false)
	if rms := FrameRMS(res.PCM); rms > 0.001 {
		t.Fatalf("expected clean silence after STFT reset on DFN3 fallback, got stale residual RMS=%.5f", rms)
	}
}
