package voice

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ljyloi/lanparty/internal/agent/netstack"
	"github.com/ljyloi/lanparty/internal/agent/tunnel"
	"github.com/ljyloi/lanparty/pkg/protocol"
	"github.com/ljyloi/lanparty/pkg/roomcrypto"
)

// generateSine48k creates a continuous 48 kHz sine wave frame starting at sampleOffset.
func generateSine48k(freqHz float64, amplitude float64, sampleOffset, count int) []int16 {
	out := make([]int16, count)
	for i := 0; i < count; i++ {
		t := float64(sampleOffset+i) / float64(SampleRate)
		v := amplitude * math.Sin(2*math.Pi*freqHz*t)
		out[i] = clampInt16(int(math.Round(v)))
	}
	return out
}

func TestADPCM24kCodecSineWaveSNR(t *testing.T) {
	enc := NewADPCM24kCodec()
	dec := NewADPCM24kCodec()

	if enc.ID() != protocol.VoiceCodecADPCM24k {
		t.Fatalf("codec ID = %v, want %v", enc.ID(), protocol.VoiceCodecADPCM24k)
	}

	const numFrames = 10
	var original []int16
	var decoded []int16

	for f := 0; f < numFrames; f++ {
		frame := generateSine48k(440.0, 16000.0, f*FrameSamples, FrameSamples)
		original = append(original, frame...)

		wire := enc.Encode(frame)
		if len(wire) != 244 {
			t.Fatalf("frame %d: encoded length = %d, want 244 (4B header + 240B nibbles)", f, len(wire))
		}
		pcm, err := dec.Decode(wire)
		if err != nil {
			t.Fatalf("frame %d: decode error: %v", f, err)
		}
		if len(pcm) != FrameSamples {
			t.Fatalf("frame %d: decoded length = %d, want %d", f, len(pcm), FrameSamples)
		}
		decoded = append(decoded, pcm...)
	}

	// Skip initial warmup frame and find best 0..4 sample filter alignment lag.
	start := FrameSamples
	end := len(original) - 8
	bestSNR := -100.0
	for lag := 0; lag <= 4; lag++ {
		var sigPow, errPow float64
		for i := start; i < end; i++ {
			s := float64(original[i])
			d := float64(decoded[i+lag])
			sigPow += s * s
			diff := s - d
			errPow += diff * diff
		}
		snr := 10.0 * math.Log10(sigPow/math.Max(errPow, 1e-9))
		if snr > bestSNR {
			bestSNR = snr
		}
	}
	if bestSNR < 25.0 {
		t.Fatalf("ADPCM24k 440Hz sine round-trip SNR = %.2f dB, want >= 25.0 dB", bestSNR)
	}

	// Verify PCM16Codec lossless round-trip.
	pcmCodec := NewPCM16Codec()
	src := generateSine48k(440.0, 20000.0, 0, FrameSamples)
	pcmWire := pcmCodec.Encode(src)
	if len(pcmWire) != FrameSamples*2 {
		t.Fatalf("PCM16 wire len = %d, want %d", len(pcmWire), FrameSamples*2)
	}
	pcmOut, err := pcmCodec.Decode(pcmWire)
	if err != nil {
		t.Fatalf("PCM16 decode error: %v", err)
	}
	for i := range src {
		if src[i] != pcmOut[i] {
			t.Fatalf("PCM16 mismatch at sample %d: got %d, want %d", i, pcmOut[i], src[i])
		}
	}

	// Verify Opus passthrough codec metadata.
	opusCodec := NewOpusPassthroughCodec()
	if opusCodec.ID() != protocol.VoiceCodecOpus || !IsPassthroughCodec(opusCodec.ID()) {
		t.Fatalf("unexpected Opus passthrough codec properties")
	}
	if _, err := opusCodec.Decode([]byte{1, 2, 3}); err != ErrOpusPassthroughOnly {
		t.Fatalf("Opus Decode err = %v, want ErrOpusPassthroughOnly", err)
	}
}

func TestCaptureDSPVADHangoverAndNoiseGate(t *testing.T) {
	cfg := DefaultSettings()
	cfg.InputMode = "vad"
	cfg.VADThreshold = 0.025
	cfg.DenoiseEnabled = true
	cfg.AGCEnabled = true
	dsp := NewCaptureDSP(cfg)

	// 1. Feed steady low-level background fan/hum noise (~0.015 RMS, below speech SNR).
	// Verify adaptive noise suppressor attenuates it well below VAD threshold.
	noiseFrame := generateSine48k(180.0, 600.0, 0, FrameSamples)
	var lastNoise CaptureResult
	for i := 0; i < 20; i++ {
		noiseFrame = generateSine48k(180.0, 600.0, i*FrameSamples, FrameSamples)
		lastNoise = dsp.Process(noiseFrame, false)
	}
	rawNoiseRMS := FrameRMS(noiseFrame)
	if lastNoise.Level >= rawNoiseRMS*0.5 {
		t.Fatalf("noise gate did not attenuate steady background noise: inRMS=%.4f outLevel=%.4f", rawNoiseRMS, lastNoise.Level)
	}
	if lastNoise.Speaking {
		t.Fatalf("expected Speaking=false on steady background noise, level=%.4f", lastNoise.Level)
	}

	// 2. Feed clear speech (440 Hz tone well above noise floor & VAD threshold).
	var speechRes CaptureResult
	for i := 0; i < 6; i++ {
		speechFrame := generateSine48k(440.0, 7000.0, i*FrameSamples, FrameSamples)
		speechRes = dsp.Process(speechFrame, false)
	}
	if !speechRes.Speaking {
		t.Fatalf("expected Speaking=true during active speech, level=%.4f", speechRes.Level)
	}
	if speechRes.Level < cfg.VADThreshold {
		t.Fatalf("speech level = %.4f, want >= %.4f", speechRes.Level, cfg.VADThreshold)
	}

	// 3. Drop abruptly to silence and verify exact 300 ms (15 frames) VAD hangover.
	silence := make([]int16, FrameSamples)
	for i := 1; i <= VADHangoverFrames; i++ {
		res := dsp.Process(silence, false)
		if !res.Speaking {
			t.Fatalf("hangover frame %d/%d dropped Speaking too early", i, VADHangoverFrames)
		}
	}
	afterHangover := dsp.Process(silence, false)
	if afterHangover.Speaking {
		t.Fatalf("expected Speaking=false immediately after %d hangover frames", VADHangoverFrames)
	}

	// 4. Test AudioMixer with 3 loud speakers at 200% gain (no wrap-around / harsh overflow) + LocalMuted.
	mixer := NewAudioMixer()
	loud := make([]int16, FrameSamples)
	for i := range loud {
		if i%2 == 0 {
			loud[i] = 28000
		} else {
			loud[i] = -28000
		}
	}
	mixed := mixer.Mix([]MixInput{
		{PeerID: 1, PCM: loud, Gain: 2.0},
		{PeerID: 2, PCM: loud, Gain: 2.0},
		{PeerID: 3, PCM: loud, Gain: 2.0},
	}, FrameSamples)
	for i, s := range mixed {
		if i%2 == 0 && s <= 0 {
			t.Fatalf("mixer positive overflow/wrap at sample %d: got %d", i, s)
		}
		if i%2 == 1 && s >= 0 {
			t.Fatalf("mixer negative overflow/wrap at sample %d: got %d", i, s)
		}
		if s == 32767 || s == -32768 {
			// tanh(5.1) is ~0.99993, which rounds to 32765..32767; ensure sign & smoothness hold.
			continue
		}
	}

	// Verify LocalMuted silences the peer completely.
	mutedMix := mixer.Mix([]MixInput{
		{PeerID: 1, PCM: loud, Gain: 2.0, LocalMuted: true},
	}, FrameSamples)
	if rms := FrameRMS(mutedMix); rms != 0 {
		t.Fatalf("LocalMuted mix RMS = %f, want 0", rms)
	}
}

func TestJitterBufferReorderWrapLossAndPLC(t *testing.T) {
	jb := NewJitterBuffer()
	base := time.Unix(1700000000, 0)

	makeFrame := func(val int16) []int16 {
		f := make([]int16, FrameSamples)
		for i := range f {
			f[i] = val
		}
		return f
	}

	// 1. Out-of-order insertion across uint16 wrap-around: 65534, 0, 65535, 1.
	jb.Push(JitterPacket{Seq: 65534, Timestamp: 0 * FrameSamples, PCM: makeFrame(1000)}, base)
	jb.Push(JitterPacket{Seq: 0, Timestamp: 2 * FrameSamples, PCM: makeFrame(3000)}, base.Add(45*time.Millisecond))
	jb.Push(JitterPacket{Seq: 65535, Timestamp: 1 * FrameSamples, PCM: makeFrame(2000)}, base.Add(22*time.Millisecond))
	jb.Push(JitterPacket{Seq: 1, Timestamp: 3 * FrameSamples, PCM: makeFrame(4000)}, base.Add(61*time.Millisecond))

	wantVals := []int16{1000, 2000, 3000, 4000}
	for idx, want := range wantVals {
		pcm, ok, plc := jb.Pop()
		if !ok || plc {
			t.Fatalf("pop %d: ok=%v plc=%v, want ok=true plc=false", idx, ok, plc)
		}
		if pcm[0] != want {
			t.Fatalf("pop %d: first sample = %d, want %d (wrap-around reorder failed)", idx, pcm[0], want)
		}
	}

	// 2. Missing packet (seq 2 dropped, seq 3 arrives) -> verify smooth fade-out PLC and LossPct > 0.
	jb.Push(JitterPacket{Seq: 3, Timestamp: 5 * FrameSamples, PCM: makeFrame(5000)}, base.Add(110*time.Millisecond))

	plcFrame, ok, plc := jb.Pop()
	if !ok || !plc {
		t.Fatalf("missing seq 2: ok=%v plc=%v, want ok=true plc=true", ok, plc)
	}
	// Smooth fade-out should start near lastGoodPCM (4000) and decay smoothly toward ~2600.
	if plcFrame[0] <= plcFrame[len(plcFrame)-1] || plcFrame[len(plcFrame)-1] <= 0 {
		t.Fatalf("PLC frame did not smoothly fade out: start=%d end=%d", plcFrame[0], plcFrame[len(plcFrame)-1])
	}

	// Next pop should deliver seq 3 cleanly.
	pcm3, ok, plc := jb.Pop()
	if !ok || plc || pcm3[0] != 5000 {
		t.Fatalf("seq 3 pop: ok=%v plc=%v val=%d, want ok=true plc=false val=5000", ok, plc, pcm3[0])
	}

	stats := jb.Stats()
	if stats.LossPct <= 0 {
		t.Fatalf("expected LossPct > 0 after dropped seq 2, got %.2f", stats.LossPct)
	}
	if stats.JitterMs <= 0 {
		t.Fatalf("expected JitterMs > 0 with non-uniform arrival times, got %.2f", stats.JitterMs)
	}
	if stats.PLCCount != 1 {
		t.Fatalf("expected PLCCount=1, got %d", stats.PLCCount)
	}
}

func TestHostSFUPingPongAndForwarding(t *testing.T) {
	const chanID uint64 = 42
	sfu, err := NewHostSFU("127.0.0.1:0", chanID)
	if err != nil {
		t.Fatalf("NewHostSFU: %v", err)
	}
	defer sfu.Close()
	sfu.SetMembers([]uint64{10, 20, 30})

	c1, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatalf("listen c1: %v", err)
	}
	defer c1.Close()

	c2, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatalf("listen c2: %v", err)
	}
	defer c2.Close()

	// Both peers ping HostSFU so it learns their endpoints and replies with VoicePong.
	for _, item := range []struct {
		conn   *net.UDPConn
		peerID uint64
		nonce  uint64
	}{
		{c1, 10, 0x1111},
		{c2, 20, 0x2222},
	} {
		ping := protocol.EncodeVoicePingFrame(protocol.VoicePingFrame{
			SessionToken: 99,
			ChannelID:    chanID,
			SenderPeerID: item.peerID,
			Nonce:        item.nonce,
			Timestamp:    123456789,
		})
		if _, err := item.conn.WriteToUDP(ping, sfu.Addr()); err != nil {
			t.Fatalf("send ping peer %d: %v", item.peerID, err)
		}
		_ = item.conn.SetReadDeadline(time.Now().Add(time.Second))
		buf := make([]byte, 512)
		n, _, err := item.conn.ReadFromUDP(buf)
		if err != nil {
			t.Fatalf("read pong peer %d: %v", item.peerID, err)
		}
		if kind := protocol.ClassifyPacket(buf[:n]); kind != protocol.PacketVoicePong {
			t.Fatalf("peer %d got packet kind %v, want PacketVoicePong", item.peerID, kind)
		}
		pong, err := protocol.DecodeVoicePingFrame(buf[:n])
		if err != nil || !pong.IsPong || pong.Nonce != item.nonce {
			t.Fatalf("peer %d invalid pong: %+v err=%v", item.peerID, pong, err)
		}
		if pong.SessionToken != 0 || binary.BigEndian.Uint64(buf[2:10]) != 0 {
			t.Fatalf("peer %d pong leaked SessionToken=%d (bytes=%x), want 0", item.peerID, pong.SessionToken, buf[2:10])
		}
	}

	// Peer 10 sends encrypted voice payload with non-zero SessionToken -> Peer 20 must receive
	// identical bytes EXCEPT bytes [2:10] (SessionToken) scrubbed to zero; Peer 10 gets no echo.
	ciphertext := []byte("opaque-chacha20-poly1305-voice-payload")
	voicePkt := protocol.EncodeVoiceFrame(protocol.VoiceFrame{
		SessionToken: 0xDEADBEEFCAFEBABE,
		ChannelID:    chanID,
		SenderPeerID: 10,
		Epoch:        1,
		Seq:          7,
		Timestamp:    6720,
		Flags:        protocol.WithVoiceCodec(protocol.VoiceFlagSpeaking, protocol.VoiceCodecADPCM24k),
		Payload:      ciphertext,
	})
	if _, err := c1.WriteToUDP(voicePkt, sfu.Addr()); err != nil {
		t.Fatalf("send voice frame: %v", err)
	}

	_ = c2.SetReadDeadline(time.Now().Add(time.Second))
	buf := make([]byte, 1024)
	n, _, err := c2.ReadFromUDP(buf)
	if err != nil {
		t.Fatalf("c2 read forwarded voice: %v", err)
	}
	wantPkt := append([]byte(nil), voicePkt...)
	clear(wantPkt[2:10])
	if binary.BigEndian.Uint64(buf[2:10]) != 0 {
		t.Fatalf("forwarded voice leaked SessionToken bytes=%x, want all zeros", buf[2:10])
	}
	if !bytes.Equal(buf[:n], wantPkt) {
		t.Fatalf("forwarded voice bytes differ from expected scrubbed frame")
	}

	// Confirm c1 does not receive its own voice packet back.
	_ = c1.SetReadDeadline(time.Now().Add(80 * time.Millisecond))
	if _, _, err := c1.ReadFromUDP(buf); err == nil {
		t.Fatalf("sender unexpectedly received echo of its own voice packet")
	}

	stats := sfu.Stats()
	if stats.PingsReplied < 2 || stats.PacketsForwarded < 1 || stats.ActiveEndpoints != 2 {
		t.Fatalf("unexpected HostSFU stats: %+v", stats)
	}
}

func TestVoiceEngineE2EEAndAutoFailover(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const vpsChannelID uint64 = 777
	const chanID = "ROOM-VOICE-TEST"

	// 1. Start real Host SFU and a mock VPS SFU (same UDP framing on 127.0.0.1:0).
	hostSFU, err := NewHostSFU("127.0.0.1:0", vpsChannelID)
	if err != nil {
		t.Fatalf("start hostSFU: %v", err)
	}
	defer func() { _ = hostSFU.Close() }()
	hostPort := hostSFU.Port()

	vpsSFU, err := NewHostSFU("127.0.0.1:0", vpsChannelID)
	if err != nil {
		t.Fatalf("start vpsSFU: %v", err)
	}
	defer vpsSFU.Close()

	// Track route change events & signaling messages for Peer 2.
	var (
		sigMu           sync.Mutex
		degradedReports []protocol.VoiceHostStatusReport

		routeMu   sync.Mutex
		p2Badges  []RouteBadge
		p2Engine  *VoiceEngine
		p1Engine  *VoiceEngine
		tunnelVal atomic.Uint32
	)
	tunnelVal.Store(uint32(netstack.PathIPv4Direct))

	sendSig := func(fromPeer uint64) SignalingSender {
		return func(msgType protocol.MessageType, payload any) error {
			switch msgType {
			case protocol.MsgVoiceKeyDistribute:
				evt := payload.(protocol.VoiceKeyDistribute)
				if evt.TargetPeerID == 2 && p2Engine != nil {
					return p2Engine.HandleKeyDistribute(evt)
				}
				if evt.TargetPeerID == 1 && p1Engine != nil {
					return p1Engine.HandleKeyDistribute(evt)
				}
			case protocol.MsgVoiceHostStatus:
				rep := payload.(protocol.VoiceHostStatusReport)
				sigMu.Lock()
				degradedReports = append(degradedReports, rep)
				sigMu.Unlock()
			}
			return nil
		}
	}

	p1Engine, err = NewEngine(Config{
		LocalPeerID:          1,
		SessionToken:         1001,
		PingInterval:         120 * time.Millisecond,
		HostTimeout:          500 * time.Millisecond,
		RecoveryStableWindow: 350 * time.Millisecond,
		SendSignaling:        sendSig(1),
		TunnelPath: func() netstack.PathKind {
			return netstack.PathLAN
		},
	})
	if err != nil {
		t.Fatalf("new p1Engine: %v", err)
	}
	defer p1Engine.Close()

	p2Engine, err = NewEngine(Config{
		LocalPeerID:          2,
		SessionToken:         1002,
		PingInterval:         120 * time.Millisecond,
		HostTimeout:          500 * time.Millisecond,
		RecoveryStableWindow: 350 * time.Millisecond,
		SendSignaling:        sendSig(2),
		TunnelPath: func() netstack.PathKind {
			return netstack.PathKind(tunnelVal.Load())
		},
		OnRouteChange: func(b RouteBadge) {
			routeMu.Lock()
			p2Badges = append(p2Badges, b)
			routeMu.Unlock()
		},
	})
	if err != nil {
		t.Fatalf("new p2Engine: %v", err)
	}
	defer p2Engine.Close()

	if err := p1Engine.Start(ctx); err != nil {
		t.Fatalf("start p1: %v", err)
	}
	if err := p2Engine.Start(ctx); err != nil {
		t.Fatalf("start p2: %v", err)
	}

	roster := protocol.VoiceRosterEvent{
		ChannelID: chanID,
		Members: []protocol.VoiceMember{
			{PeerID: 1, PlayerName: "HostAlice", VoicePubKey: p1Engine.PublicKeyBase64(), IsHost: true},
			{PeerID: 2, PlayerName: "GuestBob", VoicePubKey: p2Engine.PublicKeyBase64(), IsHost: false},
		},
	}
	route := protocol.VoiceRouteUpdate{
		ChannelID:      chanID,
		ActiveHub:      protocol.VoiceHubHost,
		Reason:         protocol.VoiceReasonHostDirect,
		HostVoiceIP:    "127.0.0.1",
		HostVoicePort:  hostPort,
		VPSRelayAddr:   vpsSFU.Addr().String(),
		VPSChannelID:   vpsChannelID,
		KeyCoordinator: 1,
		HostOnline:     true,
	}

	hostSFU.SetMembers([]uint64{1, 2})
	vpsSFU.SetMembers([]uint64{1, 2})

	p2Engine.ApplyRoster(roster)
	p2Engine.ApplyRouteUpdate(route)
	p1Engine.ApplyRoster(roster)
	p1Engine.ApplyRouteUpdate(route)

	// Verify automatic E2EE key distribution from Coordinator (Peer 1) to Peer 2.
	if p1Engine.CurrentEpoch() != 1 || p2Engine.CurrentEpoch() != 1 {
		t.Fatalf("expected both peers on E2EE epoch 1, got p1=%d p2=%d", p1Engine.CurrentEpoch(), p2Engine.CurrentEpoch())
	}

	// Wait briefly for initial Host SFU pings to establish endpoints & RTT.
	time.Sleep(150 * time.Millisecond)

	badge := p2Engine.RouteBadge()
	if badge.Mode != BadgeHostP2P || badge.ActiveHub != protocol.VoiceHubHost {
		t.Fatalf("initial p2 badge = %+v, want mode=%s hub=%s", badge, BadgeHostP2P, protocol.VoiceHubHost)
	}

	// 2. Peer 1 transmits encrypted speech over Host SFU -> Peer 2 decrypts, decodes, and plays non-silent audio.
	gotHostAudio := false
	for i := 0; i < 12; i++ {
		frame := generateSine48k(440.0, 12000.0, i*FrameSamples, FrameSamples)
		if err := p1Engine.FeedCapturePCM(frame); err != nil {
			t.Fatalf("p1 FeedCapturePCM: %v", err)
		}
		time.Sleep(15 * time.Millisecond)
		mixed := p2Engine.PullPlaybackPCM()
		if FrameRMS(mixed) > 0.02 {
			gotHostAudio = true
		}
	}
	if !gotHostAudio {
		t.Fatalf("Peer 2 did not receive decrypted audio over Host SFU")
	}

	// Verify Peer 2 telemetry reports Peer 1 speaking.
	snap := p2Engine.Snapshot()
	if len(snap.Peers) != 1 || !snap.Peers[0].Speaking {
		t.Fatalf("expected Peer 1 speaking in p2 snapshot, got %+v", snap.Peers)
	}

	// 3. Kill Host SFU to simulate sudden host disconnect -> assert automatic failover to VPS SFU in < 2s.
	failStart := time.Now()
	_ = hostSFU.Close()

	deadline := time.Now().Add(1900 * time.Millisecond)
	var failoverBadge RouteBadge
	failedOver := false
	for time.Now().Before(deadline) {
		routeMu.Lock()
		for _, b := range p2Badges {
			if b.Mode == BadgeVPSSFU && b.Reason == protocol.VoiceReasonHostOffline && b.ToastMessage != "" {
				failoverBadge = b
				failedOver = true
				break
			}
		}
		routeMu.Unlock()
		if failedOver && p1Engine.RouteBadge().Mode == BadgeVPSSFU {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if !failedOver {
		t.Fatalf("Peer 2 failed to failover to VPS SFU within <2s; current badge=%+v", p2Engine.RouteBadge())
	}
	if elapsed := time.Since(failStart); elapsed >= 2*time.Second {
		t.Fatalf("failover took %v, want < 2s", elapsed)
	}
	if failoverBadge.Mode != BadgeVPSSFU || failoverBadge.ToastMessage == "" {
		t.Fatalf("unexpected failover badge: %+v", failoverBadge)
	}

	// Verify signaling received degraded host status notification.
	sigMu.Lock()
	sawDegraded := false
	for _, r := range degradedReports {
		if r.Degraded && !r.Ready {
			sawDegraded = true
			break
		}
	}
	sigMu.Unlock()
	if !sawDegraded {
		t.Fatalf("expected MsgVoiceHostStatus{Degraded: true} to be reported on Host SFU timeout")
	}

	// 4. Verify audio keeps flowing seamlessly over VPS SFU after failover!
	gotVPSAudio := false
	for i := 12; i < 28; i++ {
		frame := generateSine48k(520.0, 12000.0, i*FrameSamples, FrameSamples)
		if err := p1Engine.FeedCapturePCM(frame); err != nil {
			t.Fatalf("p1 FeedCapturePCM over VPS: %v", err)
		}
		time.Sleep(15 * time.Millisecond)
		mixed := p2Engine.PullPlaybackPCM()
		if FrameRMS(mixed) > 0.02 {
			gotVPSAudio = true
		}
	}
	if !gotVPSAudio {
		t.Fatalf("Peer 2 did not receive decrypted audio after failover to VPS SFU")
	}

	// 5. Restart Host SFU on the same port and verify hysteresis switch-back to Host SFU with recovery Toast!
	recoveredHostSFU, err := NewHostSFU(net.JoinHostPort("127.0.0.1", itoaPort(hostPort)), vpsChannelID)
	if err != nil {
		t.Fatalf("restart hostSFU on port %d: %v", hostPort, err)
	}
	defer recoveredHostSFU.Close()
	recoveredHostSFU.SetMembers([]uint64{1, 2})

	recoveryDeadline := time.Now().Add(2 * time.Second)
	var recoveredBadge RouteBadge
	recovered := false
	for time.Now().Before(recoveryDeadline) {
		routeMu.Lock()
		for i := len(p2Badges) - 1; i >= 0; i-- {
			b := p2Badges[i]
			if b.ActiveHub == protocol.VoiceHubHost && b.ToastMessage != "" {
				recoveredBadge = b
				recovered = true
				break
			}
		}
		routeMu.Unlock()
		if recovered {
			break
		}
		time.Sleep(40 * time.Millisecond)
	}
	if !recovered {
		t.Fatalf("Peer 2 failed to switch back to Host SFU after recovery; badge=%+v", p2Engine.RouteBadge())
	}
	if recoveredBadge.Mode != BadgeHostP2P || recoveredBadge.ToastMessage == "" {
		t.Fatalf("unexpected recovery badge: %+v", recoveredBadge)
	}
}

func TestVoiceEngineOpusPassthroughAndKeyRotation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const vpsChannelID uint64 = 9001
	vpsSFU, err := NewHostSFU("127.0.0.1:0", vpsChannelID)
	if err != nil {
		t.Fatalf("start mock vpsSFU: %v", err)
	}
	defer vpsSFU.Close()
	vpsSFU.SetMembers([]uint64{1, 2})

	var (
		e1, e2 *VoiceEngine
		recMu  sync.Mutex
		got    [][]byte
	)

	sig := func(msgType protocol.MessageType, payload any) error {
		if msgType == protocol.MsgVoiceKeyDistribute {
			evt := payload.(protocol.VoiceKeyDistribute)
			if evt.TargetPeerID == 2 && e2 != nil {
				return e2.HandleKeyDistribute(evt)
			}
		}
		return nil
	}

	e1, err = NewEngine(Config{
		LocalPeerID:   1,
		SessionToken:  11,
		SendSignaling: sig,
	})
	if err != nil {
		t.Fatalf("new e1: %v", err)
	}
	defer e1.Close()

	e2, err = NewEngine(Config{
		LocalPeerID:   2,
		SessionToken:  22,
		SendSignaling: sig,
		OnRemoteEncodedFrame: func(peerID uint64, codec protocol.VoiceCodec, payload []byte, speaking bool) {
			if peerID == 1 && codec == protocol.VoiceCodecOpus && speaking {
				recMu.Lock()
				got = append(got, append([]byte(nil), payload...))
				recMu.Unlock()
			}
		},
	})
	if err != nil {
		t.Fatalf("new e2: %v", err)
	}
	defer e2.Close()

	if err := e1.Start(ctx); err != nil {
		t.Fatalf("start e1: %v", err)
	}
	if err := e2.Start(ctx); err != nil {
		t.Fatalf("start e2: %v", err)
	}

	roster := protocol.VoiceRosterEvent{
		ChannelID: "lobby:general",
		Members: []protocol.VoiceMember{
			{PeerID: 1, PlayerName: "P1", VoicePubKey: e1.PublicKeyBase64()},
			{PeerID: 2, PlayerName: "P2", VoicePubKey: e2.PublicKeyBase64()},
		},
	}
	route := protocol.VoiceRouteUpdate{
		ChannelID:      "lobby:general",
		ActiveHub:      protocol.VoiceHubVPS,
		Reason:         protocol.VoiceReasonLobbyChannel,
		VPSRelayAddr:   vpsSFU.Addr().String(),
		VPSChannelID:   vpsChannelID,
		KeyCoordinator: 1,
	}

	e2.ApplyRoster(roster)
	e2.ApplyRouteUpdate(route)
	e1.ApplyRoster(roster)
	e1.ApplyRouteUpdate(route)

	time.Sleep(100 * time.Millisecond)

	// Send Opus payload on epoch 1.
	opus1 := []byte{0xFC, 0x01, 0x02, 0x03, 0x04, 0x05}
	if err := e1.FeedEncodedFrame(protocol.VoiceCodecOpus, opus1, true, 0.35); err != nil {
		t.Fatalf("FeedEncodedFrame epoch 1: %v", err)
	}

	// Rotate E2EE key to epoch 2 and send another Opus payload.
	if err := e1.RotateKey(); err != nil {
		t.Fatalf("RotateKey: %v", err)
	}
	if e1.CurrentEpoch() != 2 || e2.CurrentEpoch() != 2 {
		t.Fatalf("expected epoch 2 on both peers after RotateKey, got e1=%d e2=%d", e1.CurrentEpoch(), e2.CurrentEpoch())
	}
	opus2 := []byte{0xFC, 0xAA, 0xBB, 0xCC, 0xDD}
	if err := e1.FeedEncodedFrame(protocol.VoiceCodecOpus, opus2, true, 0.40); err != nil {
		t.Fatalf("FeedEncodedFrame epoch 2: %v", err)
	}

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		recMu.Lock()
		n := len(got)
		recMu.Unlock()
		if n >= 2 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	recMu.Lock()
	defer recMu.Unlock()
	if len(got) < 2 {
		t.Fatalf("expected 2 Opus passthrough frames, got %d", len(got))
	}
	if !bytes.Equal(got[0], opus1) || !bytes.Equal(got[1], opus2) {
		t.Fatalf("Opus passthrough payload mismatch: got %x / %x", got[0], got[1])
	}
}

func TestVoiceEngineRouteBadgesAndLoopback(t *testing.T) {
	var pathKind atomic.Uint32
	pathKind.Store(uint32(netstack.PathLAN))

	eng, err := NewEngine(Config{
		LocalPeerID:  1,
		SessionToken: 55,
		TunnelPath: func() netstack.PathKind {
			return netstack.PathKind(pathKind.Load())
		},
	})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	defer eng.Close()

	// Disconnected badge.
	if b := eng.RouteBadge(); b.Mode != BadgeDisconnected {
		t.Fatalf("initial badge = %+v, want disconnected", b)
	}

	// Host LAN badge.
	eng.ApplyRouteUpdate(protocol.VoiceRouteUpdate{
		ChannelID:     "room-1",
		ActiveHub:     protocol.VoiceHubHost,
		Reason:        protocol.VoiceReasonHostDirect,
		HostVoiceIP:   "10.10.0.1",
		HostVoicePort: DefaultHostVoicePort,
		HostOnline:    true,
	})
	if b := eng.RouteBadge(); b.Mode != BadgeHostLAN || b.Label != "房主网络 (LAN)" {
		t.Fatalf("LAN badge = %+v", b)
	}

	// Host P2P badge.
	pathKind.Store(uint32(netstack.PathIPv6Direct))
	if b := eng.RouteBadge(); b.Mode != BadgeHostP2P || b.Label != "房主网络 (P2P)" {
		t.Fatalf("P2P badge = %+v", b)
	}

	// Host via Tunnel Relay badge.
	pathKind.Store(uint32(netstack.PathRelay))
	if b := eng.RouteBadge(); b.Mode != BadgeHostTunnelRelay || b.Label != "房主网络 (经中继)" {
		t.Fatalf("TunnelRelay badge = %+v", b)
	}

	// Manual Force VPS badge.
	s := DefaultSettings()
	s.RoutePreference = "force_vps"
	s.LoopbackTest = true
	eng.SetSettings(s)
	if b := eng.RouteBadge(); b.Mode != BadgeVPSSFU || b.Reason != protocol.VoiceReasonForcedVPS || b.Label != "VPS 中转" {
		t.Fatalf("ForceVPS badge = %+v", b)
	}

	// Loopback test returns audible ADPCM-coded round-trip PCM via PullPlaybackPCM.
	for i := 0; i < 4; i++ {
		_ = eng.FeedCapturePCM(generateSine48k(440.0, 12000.0, i*FrameSamples, FrameSamples))
	}
	lb := eng.PullPlaybackPCM()
	if FrameRMS(lb) < 0.02 {
		t.Fatalf("expected non-silent loopback playback frame, rms=%.4f", FrameRMS(lb))
	}

	// HotkeyMonitor manual PTT toggle sanity check.
	var toggled atomic.Bool
	hm := NewHotkeyMonitor(func(active bool) {
		toggled.Store(active)
	})
	defer hm.Close()
	hm.Configure(true, "V")
	hm.SetManualPressed(true)
	if !hm.IsPressed() || !toggled.Load() {
		t.Fatalf("expected manual PTT pressed=true")
	}
	hm.SetManualPressed(false)
	if hm.IsPressed() || toggled.Load() {
		t.Fatalf("expected manual PTT pressed=false")
	}
}

func TestHostSFUScrubsSessionTokenAndRejectsSpoofedIP(t *testing.T) {
	const chanID uint64 = 55
	sfu, err := NewHostSFU("127.0.0.1:0", chanID)
	if err != nil {
		t.Fatalf("NewHostSFU: %v", err)
	}
	defer sfu.Close()

	// Configure virtual-LAN IP bindings for peers 10 (host), 20 (guest A), 30 (guest B).
	sfu.SetMemberIPs(map[uint64]net.IP{
		10: net.ParseIP("10.10.0.1"),
		20: net.ParseIP("10.10.0.2"),
		30: net.ParseIP("10.10.0.3"),
	})

	// 1. Legitimate VirtualIPs must be learned.
	if ok := sfu.learnPeerAddr(chanID, 20, &net.UDPAddr{IP: net.ParseIP("10.10.0.2"), Port: 50020}); !ok {
		t.Fatalf("expected peer 20 from 10.10.0.2 to be accepted")
	}
	if ok := sfu.learnPeerAddr(chanID, 30, &net.UDPAddr{IP: net.ParseIP("10.10.0.3"), Port: 50030}); !ok {
		t.Fatalf("expected peer 30 from 10.10.0.3 to be accepted")
	}

	// 2. Peer 30 (10.10.0.3) spoofing Peer 20's SenderPeerID must be rejected and must NOT overwrite peer 20's addr.
	if ok := sfu.learnPeerAddr(chanID, 20, &net.UDPAddr{IP: net.ParseIP("10.10.0.3"), Port: 60099}); ok {
		t.Fatalf("expected spoofed peer 20 from 10.10.0.3 to be rejected")
	}
	sfu.mu.RLock()
	p20Addr := cloneUDPAddr(sfu.peerAddrs[20])
	sfu.mu.RUnlock()
	if p20Addr == nil || !p20Addr.IP.Equal(net.ParseIP("10.10.0.2")) || p20Addr.Port != 50020 {
		t.Fatalf("peer 20 addr was overwritten by spoofer: got %v, want 10.10.0.2:50020", p20Addr)
	}

	// 3. Peer 30 (10.10.0.3) spoofing Host (peer 10, 10.10.0.1) must also be rejected.
	if ok := sfu.learnPeerAddr(chanID, 10, &net.UDPAddr{IP: net.ParseIP("10.10.0.3"), Port: 60010}); ok {
		t.Fatalf("expected spoofed peer 10 from 10.10.0.3 to be rejected")
	}

	// 4. Local host sending from loopback or host bindIP is accepted for non-loopback virtual IPs.
	if ok := sfu.learnPeerAddr(chanID, 10, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 50010}); !ok {
		t.Fatalf("expected local loopback source for host peer 10 to be accepted")
	}

	// 5. Strict loopback anti-spoofing over real UDP sockets: configure distinct loopback IPs.
	sfu2, err := NewHostSFU("127.0.0.1:0", chanID)
	if err != nil {
		t.Fatalf("NewHostSFU sfu2: %v", err)
	}
	defer sfu2.Close()

	// Peer 10 is bound to 127.0.0.1, Peer 20 is bound to 127.0.0.2.
	sfu2.SetMemberIPs(map[uint64]net.IP{
		10: net.IPv4(127, 0, 0, 1),
		20: net.IPv4(127, 0, 0, 2),
	})

	c1, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatalf("listen c1: %v", err)
	}
	defer c1.Close()

	// Valid ping from c1 (127.0.0.1) as peer 10 -> accepted and pong SessionToken is zeroed.
	validPing := protocol.EncodeVoicePingFrame(protocol.VoicePingFrame{
		SessionToken: 0x1122334455667788,
		ChannelID:    chanID,
		SenderPeerID: 10,
		Nonce:        0xABCD,
		Timestamp:    100,
	})
	if _, err := c1.WriteToUDP(validPing, sfu2.Addr()); err != nil {
		t.Fatalf("write valid ping: %v", err)
	}
	_ = c1.SetReadDeadline(time.Now().Add(time.Second))
	buf := make([]byte, 512)
	n, _, err := c1.ReadFromUDP(buf)
	if err != nil {
		t.Fatalf("read valid pong: %v", err)
	}
	if binary.BigEndian.Uint64(buf[2:10]) != 0 {
		t.Fatalf("pong did not zero SessionToken [2:10]: %x", buf[2:10])
	}
	if n < protocol.VoicePingFrameSize {
		t.Fatalf("short pong: %d", n)
	}

	// Spoofed ping from c1 (127.0.0.1) claiming peer 20 (expected 127.0.0.2) -> dropped (no pong, not learned).
	spoofPing := protocol.EncodeVoicePingFrame(protocol.VoicePingFrame{
		SessionToken: 0x9999,
		ChannelID:    chanID,
		SenderPeerID: 20,
		Nonce:        0xDEAD,
		Timestamp:    200,
	})
	if _, err := c1.WriteToUDP(spoofPing, sfu2.Addr()); err != nil {
		t.Fatalf("write spoof ping: %v", err)
	}
	_ = c1.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	if _, _, err := c1.ReadFromUDP(buf); err == nil {
		t.Fatalf("spoofer on 127.0.0.1 unexpectedly received pong for peer 20 (expected 127.0.0.2)")
	}
	if st := sfu2.Stats(); st.ActiveEndpoints != 1 {
		t.Fatalf("expected ActiveEndpoints=1 after spoof attempt, got %d", st.ActiveEndpoints)
	}
}

func TestVoiceEngineSessionTokenScrubbedOnHostAndSentOnVPS(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Raw UDP listener acting as Host SFU to inspect exact wire bytes sent by VoiceEngine.
	rawHostConn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatalf("listen rawHostConn: %v", err)
	}
	defer rawHostConn.Close()
	hostPort := uint16(rawHostConn.LocalAddr().(*net.UDPAddr).Port)

	const secretToken uint64 = 0xCAFEBABE12345678
	var (
		vpsMu     sync.Mutex
		vpsFrames [][]byte
	)

	eng, err := NewEngine(Config{
		LocalPeerID:  1,
		SessionToken: secretToken,
		PingInterval: 100 * time.Millisecond,
		SendVPS: func(frame []byte) error {
			vpsMu.Lock()
			vpsFrames = append(vpsFrames, append([]byte(nil), frame...))
			vpsMu.Unlock()
			return nil
		},
	})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	defer eng.Close()
	if err := eng.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// 1. Host SFU route: verify BOTH VoicePing and VoiceData carry SessionToken == 0.
	eng.ApplyRouteUpdate(protocol.VoiceRouteUpdate{
		ChannelID:      "room-sec",
		ActiveHub:      protocol.VoiceHubHost,
		Reason:         protocol.VoiceReasonHostDirect,
		HostVoiceIP:    "127.0.0.1",
		HostVoicePort:  hostPort,
		VPSChannelID:   500,
		KeyCoordinator: 1,
		HostOnline:     true,
	})

	if err := eng.FeedEncodedFrame(protocol.VoiceCodecOpus, []byte{0xFC, 0x11, 0x22}, true, 0.5); err != nil {
		t.Fatalf("FeedEncodedFrame host: %v", err)
	}

	sawHostPing := false
	sawHostData := false
	deadline := time.Now().Add(time.Second)
	buf := make([]byte, 2048)
	for time.Now().Before(deadline) && (!sawHostPing || !sawHostData) {
		_ = rawHostConn.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
		n, _, err := rawHostConn.ReadFromUDP(buf)
		if err != nil {
			continue
		}
		pkt := buf[:n]
		tok := binary.BigEndian.Uint64(pkt[2:10])
		if tok != 0 {
			t.Fatalf("VoiceEngine leaked SessionToken=%x to Host SFU (kind=%v)", tok, protocol.ClassifyPacket(pkt))
		}
		switch protocol.ClassifyPacket(pkt) {
		case protocol.PacketVoicePing:
			sawHostPing = true
		case protocol.PacketVoiceData:
			sawHostData = true
		}
	}
	if !sawHostPing || !sawHostData {
		t.Fatalf("expected both host ping and host data, got ping=%v data=%v", sawHostPing, sawHostData)
	}

	// 2. VPS SFU route: verify BOTH VoicePing and VoiceData carry the authentic secretToken.
	eng.ApplyRouteUpdate(protocol.VoiceRouteUpdate{
		ChannelID:      "room-sec",
		ActiveHub:      protocol.VoiceHubVPS,
		Reason:         protocol.VoiceReasonLobbyChannel,
		VPSChannelID:   500,
		KeyCoordinator: 1,
	})
	if err := eng.FeedEncodedFrame(protocol.VoiceCodecOpus, []byte{0xFC, 0x33, 0x44}, true, 0.5); err != nil {
		t.Fatalf("FeedEncodedFrame vps: %v", err)
	}

	vpsMu.Lock()
	defer vpsMu.Unlock()
	sawVPSPing := false
	sawVPSData := false
	for _, pkt := range vpsFrames {
		tok := binary.BigEndian.Uint64(pkt[2:10])
		if tok != secretToken {
			t.Fatalf("VPS frame SessionToken=%x, want %x", tok, secretToken)
		}
		switch protocol.ClassifyPacket(pkt) {
		case protocol.PacketVoicePing:
			sawVPSPing = true
		case protocol.PacketVoiceData:
			sawVPSData = true
		}
	}
	if !sawVPSPing || !sawVPSData {
		t.Fatalf("expected both VPS ping and VPS data with secret token, got ping=%v data=%v", sawVPSPing, sawVPSData)
	}
}

func TestVoiceEngineHostDegradedHysteresisRecovery(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const vpsChanID uint64 = 888
	const chanID = "ROOM-DEGRADED-RECOVER"

	hostSFU, err := NewHostSFU("127.0.0.1:0", vpsChanID)
	if err != nil {
		t.Fatalf("NewHostSFU: %v", err)
	}
	defer hostSFU.Close()
	hostSFU.SetMembers([]uint64{2})

	vpsSFU, err := NewHostSFU("127.0.0.1:0", vpsChanID)
	if err != nil {
		t.Fatalf("NewHostSFU vps: %v", err)
	}
	defer vpsSFU.Close()
	vpsSFU.SetMembers([]uint64{2})

	var (
		sigMu   sync.Mutex
		reports []protocol.VoiceHostStatusReport
		routeMu sync.Mutex
		badges  []RouteBadge
	)

	eng, err := NewEngine(Config{
		LocalPeerID:          2,
		SessionToken:         2002,
		PingInterval:         60 * time.Millisecond,
		HostTimeout:          400 * time.Millisecond,
		RecoveryStableWindow: 250 * time.Millisecond,
		SendSignaling: func(msgType protocol.MessageType, payload any) error {
			if msgType == protocol.MsgVoiceHostStatus {
				sigMu.Lock()
				reports = append(reports, payload.(protocol.VoiceHostStatusReport))
				sigMu.Unlock()
			}
			return nil
		},
		OnRouteChange: func(b RouteBadge) {
			routeMu.Lock()
			badges = append(badges, b)
			routeMu.Unlock()
		},
	})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	defer eng.Close()
	if err := eng.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Server places channel on VPS SFU with Reason=VoiceReasonHostDegraded while HostOnline=true.
	eng.ApplyRouteUpdate(protocol.VoiceRouteUpdate{
		ChannelID:      chanID,
		ActiveHub:      protocol.VoiceHubVPS,
		Reason:         protocol.VoiceReasonHostDegraded,
		HostVoiceIP:    "127.0.0.1",
		HostVoicePort:  hostSFU.Port(),
		VPSRelayAddr:   vpsSFU.Addr().String(),
		VPSChannelID:   vpsChanID,
		KeyCoordinator: 1,
		HostOnline:     true,
		ForceVPS:       false,
	})

	// Wait for engine to probe Host SFU and report Ready:true, Degraded:false after RecoveryStableWindow.
	deadline := time.Now().Add(2 * time.Second)
	gotRecoveryReport := false
	for time.Now().Before(deadline) {
		sigMu.Lock()
		for _, r := range reports {
			if r.ChannelID == chanID && r.Ready && !r.Degraded {
				gotRecoveryReport = true
				break
			}
		}
		sigMu.Unlock()
		if gotRecoveryReport {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !gotRecoveryReport {
		t.Fatalf("expected MsgVoiceHostStatus{Ready:true, Degraded:false} after HostDegraded recovery window; reports=%+v", reports)
	}

	// Server receives Ready:true, Degraded:false and restores ActiveHub=host for the channel.
	eng.ApplyRouteUpdate(protocol.VoiceRouteUpdate{
		ChannelID:      chanID,
		ActiveHub:      protocol.VoiceHubHost,
		Reason:         protocol.VoiceReasonHostDirect,
		HostVoiceIP:    "127.0.0.1",
		HostVoicePort:  hostSFU.Port(),
		VPSRelayAddr:   vpsSFU.Addr().String(),
		VPSChannelID:   vpsChanID,
		KeyCoordinator: 1,
		HostOnline:     true,
	})

	if b := eng.RouteBadge(); b.ActiveHub != protocol.VoiceHubHost {
		t.Fatalf("expected ActiveHub=host after server restored route, got %+v", b)
	}
	routeMu.Lock()
	sawRecoveryToast := false
	for _, b := range badges {
		if b.ActiveHub == protocol.VoiceHubHost && b.ToastMessage != "" {
			sawRecoveryToast = true
			break
		}
	}
	routeMu.Unlock()
	if !sawRecoveryToast {
		t.Fatalf("expected recovery toast upon VPS -> Host restoration")
	}
}

func TestVoiceEngineKeyCoordinatorEnforcement(t *testing.T) {
	coord, err := NewEngine(Config{LocalPeerID: 1, SessionToken: 1})
	if err != nil {
		t.Fatalf("new coord: %v", err)
	}
	defer coord.Close()

	victim, err := NewEngine(Config{LocalPeerID: 2, SessionToken: 2})
	if err != nil {
		t.Fatalf("new victim: %v", err)
	}
	defer victim.Close()

	rogue, err := NewEngine(Config{LocalPeerID: 3, SessionToken: 3})
	if err != nil {
		t.Fatalf("new rogue: %v", err)
	}
	defer rogue.Close()

	const chanID = "ROOM-COORD-CHECK"
	roster := protocol.VoiceRosterEvent{
		ChannelID: chanID,
		Members: []protocol.VoiceMember{
			{PeerID: 1, PlayerName: "Coord", VoicePubKey: coord.PublicKeyBase64(), IsHost: true},
			{PeerID: 2, PlayerName: "Victim", VoicePubKey: victim.PublicKeyBase64()},
			{PeerID: 3, PlayerName: "Rogue", VoicePubKey: rogue.PublicKeyBase64()},
		},
	}
	route := protocol.VoiceRouteUpdate{
		ChannelID:      chanID,
		ActiveHub:      protocol.VoiceHubVPS,
		Reason:         protocol.VoiceReasonLobbyChannel,
		VPSChannelID:   100,
		KeyCoordinator: 1,
	}
	victim.ApplyRoster(roster)
	victim.ApplyRouteUpdate(route)

	// Legitimate coordinator seals epoch 1 for victim -> accepted.
	legitKey, _ := roomcrypto.RandomKey()
	nonce1, sealed1, err := roomcrypto.SealKey(coord.KeyPair().Private, victim.KeyPair().Public, legitKey, keyContext(chanID, 1))
	if err != nil {
		t.Fatalf("seal legit key: %v", err)
	}
	if err := victim.HandleKeyDistribute(protocol.VoiceKeyDistribute{
		ChannelID:    chanID,
		TargetPeerID: 2,
		FromPeerID:   1,
		FromPubKey:   coord.PublicKeyBase64(),
		Epoch:        1,
		NonceBase64:  nonce1,
		SealedKeyB64: sealed1,
	}); err != nil {
		t.Fatalf("legit coordinator key distribution failed: %v", err)
	}
	if victim.CurrentEpoch() != 1 {
		t.Fatalf("victim epoch = %d, want 1", victim.CurrentEpoch())
	}

	// Rogue non-coordinator peer 3 attempts to inject epoch 99 -> MUST be rejected with error!
	rogueKey, _ := roomcrypto.RandomKey()
	nonceR, sealedR, err := roomcrypto.SealKey(rogue.KeyPair().Private, victim.KeyPair().Public, rogueKey, keyContext(chanID, 99))
	if err != nil {
		t.Fatalf("seal rogue key: %v", err)
	}
	err = victim.HandleKeyDistribute(protocol.VoiceKeyDistribute{
		ChannelID:    chanID,
		TargetPeerID: 2,
		FromPeerID:   3,
		FromPubKey:   rogue.PublicKeyBase64(),
		Epoch:        99,
		NonceBase64:  nonceR,
		SealedKeyB64: sealedR,
	})
	if err == nil {
		t.Fatalf("expected non-coordinator HandleKeyDistribute to fail, got nil")
	}
	if victim.CurrentEpoch() != 1 {
		t.Fatalf("rogue peer poisoned victim epoch to %d, want 1", victim.CurrentEpoch())
	}
}

func TestVoiceEngineKeyRotationWhenLastPeerLeaves(t *testing.T) {
	var (
		mu       sync.Mutex
		distMsgs []protocol.VoiceKeyDistribute
	)

	coord, err := NewEngine(Config{
		LocalPeerID:  1,
		SessionToken: 1,
		SendSignaling: func(msgType protocol.MessageType, payload any) error {
			if msgType == protocol.MsgVoiceKeyDistribute {
				mu.Lock()
				distMsgs = append(distMsgs, payload.(protocol.VoiceKeyDistribute))
				mu.Unlock()
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("new coord: %v", err)
	}
	defer coord.Close()

	p2, _ := NewEngine(Config{LocalPeerID: 2, SessionToken: 2})
	defer p2.Close()
	p3, _ := NewEngine(Config{LocalPeerID: 3, SessionToken: 3})
	defer p3.Close()

	const chanID = "ROOM-LAST-LEAVE"
	coord.ApplyRouteUpdate(protocol.VoiceRouteUpdate{
		ChannelID:      chanID,
		ActiveHub:      protocol.VoiceHubVPS,
		Reason:         protocol.VoiceReasonLobbyChannel,
		VPSChannelID:   101,
		KeyCoordinator: 1,
	})
	coord.ApplyRoster(protocol.VoiceRosterEvent{
		ChannelID: chanID,
		Members: []protocol.VoiceMember{
			{PeerID: 1, PlayerName: "Host", VoicePubKey: coord.PublicKeyBase64()},
			{PeerID: 2, PlayerName: "Guest2", VoicePubKey: p2.PublicKeyBase64()},
		},
	})
	if coord.CurrentEpoch() != 1 {
		t.Fatalf("initial epoch = %d, want 1", coord.CurrentEpoch())
	}

	// Last remote peer (Peer 2) leaves -> coordinator alone in channel MUST STILL rotate epoch to 2!
	coord.ApplyRoster(protocol.VoiceRosterEvent{
		ChannelID: chanID,
		Members: []protocol.VoiceMember{
			{PeerID: 1, PlayerName: "Host", VoicePubKey: coord.PublicKeyBase64()},
		},
	})
	if coord.CurrentEpoch() != 2 {
		t.Fatalf("epoch after last remote peer left = %d, want 2", coord.CurrentEpoch())
	}

	// New peer (Peer 3) joins -> must receive fresh epoch 2 key, NOT epoch 1!
	coord.ApplyRoster(protocol.VoiceRosterEvent{
		ChannelID: chanID,
		Members: []protocol.VoiceMember{
			{PeerID: 1, PlayerName: "Host", VoicePubKey: coord.PublicKeyBase64()},
			{PeerID: 3, PlayerName: "Guest3", VoicePubKey: p3.PublicKeyBase64()},
		},
	})

	mu.Lock()
	var p3Epoch uint16
	for _, m := range distMsgs {
		if m.TargetPeerID == 3 {
			p3Epoch = m.Epoch
		}
	}
	mu.Unlock()
	if p3Epoch != 2 {
		t.Fatalf("newly joined peer 3 received epoch %d, want 2", p3Epoch)
	}
}

func TestVoiceEngineNonceRandomizationAndAutoEpochRotate(t *testing.T) {
	e1, err := NewEngine(Config{LocalPeerID: 1, SessionToken: 1})
	if err != nil {
		t.Fatalf("new e1: %v", err)
	}
	defer e1.Close()

	e2, err := NewEngine(Config{LocalPeerID: 1, SessionToken: 1})
	if err != nil {
		t.Fatalf("new e2: %v", err)
	}
	defer e2.Close()

	if e1.txSeq == e2.txSeq && e1.txTimestamp == e2.txTimestamp {
		t.Fatalf("expected randomized initial txSeq/txTimestamp across engines, got identical (%d, %d)", e1.txSeq, e1.txTimestamp)
	}

	prevSeq, prevTS := e1.txSeq, e1.txTimestamp
	e1.ApplyJoined(protocol.VoiceJoinedResponse{
		ChannelID:     "ROOM-NONCE",
		Title:         "Nonce Room",
		PeerID:        1,
		RelayToken:    999,
		SurvivalToken: "surv-abc-123",
		Route: protocol.VoiceRouteUpdate{
			ChannelID:      "ROOM-NONCE",
			ActiveHub:      protocol.VoiceHubVPS,
			Reason:         protocol.VoiceReasonLobbyChannel,
			VPSChannelID:   501,
			KeyCoordinator: 1,
		},
	})
	if e1.txSeq == prevSeq && e1.txTimestamp == prevTS {
		t.Fatalf("expected ApplyJoined to re-randomize txSeq/txTimestamp")
	}
	if got := e1.SurvivalToken(); got != "surv-abc-123" {
		t.Fatalf("SurvivalToken() = %q, want %q", got, "surv-abc-123")
	}
	e1.SetSurvivalToken("surv-updated")
	if got := e1.SurvivalToken(); got != "surv-updated" {
		t.Fatalf("SetSurvivalToken/SurvivalToken = %q, want %q", got, "surv-updated")
	}

	// Simulate reaching 2^20 frames in epoch 1 as KeyCoordinator -> next TX auto-rotates to epoch 2.
	if e1.CurrentEpoch() != 1 {
		t.Fatalf("expected epoch 1, got %d", e1.CurrentEpoch())
	}
	e1.mu.Lock()
	e1.txEpochFrames = maxFramesPerEpoch - 1
	e1.mu.Unlock()

	if err := e1.FeedEncodedFrame(protocol.VoiceCodecOpus, []byte{0xFC, 0x01}, true, 0.5); err != nil {
		t.Fatalf("FeedEncodedFrame near rotation threshold: %v", err)
	}
	if e1.CurrentEpoch() != 2 {
		t.Fatalf("expected auto key rotation to epoch 2 at 2^20 frames, got epoch %d", e1.CurrentEpoch())
	}
}

func TestVoiceEngineOfflineLoopbackNoSelfDuckingAndHotkeyOwner(t *testing.T) {
	s := DefaultSettings()
	s.AECEnabled = true
	s.DenoiseEnabled = true
	s.AGCEnabled = true
	s.LoopbackTest = true

	eng, err := NewEngine(Config{
		LocalPeerID: 1,
		Settings:    s,
	})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	defer eng.Close()

	// Must NOT be connected (offline Settings mic test).
	snap0 := eng.Snapshot()
	if snap0.Connected || !snap0.LoopbackTest || !snap0.LocalPreviewOnly {
		t.Fatalf("unexpected offline loopback snapshot: connected=%v loopback=%v preview=%v",
			snap0.Connected, snap0.LoopbackTest, snap0.LocalPreviewOnly)
	}

	// Verify single-owner hotkey API on VoiceEngine.
	_ = eng.HotkeySupported()
	eng.SetPTTPressed(true)
	if !eng.Snapshot().PTTActive {
		t.Fatalf("expected VoiceEngine.SetPTTPressed(true) to set Snapshot().PTTActive=true")
	}
	eng.SetPTTPressed(false)
	if eng.Snapshot().PTTActive {
		t.Fatalf("expected VoiceEngine.SetPTTPressed(false) to set Snapshot().PTTActive=false")
	}

	// Even when muted + disconnected, offline loopback must produce processed audio and live LocalLevel,
	// and pulling playback frames must NOT feed AEC playback reference or self-duck subsequent capture!
	eng.SetMuted(true)

	// Pre-seed loud playback reference before enabling loopback to ensure Configure/Process never ducks loopback.
	loudRef := generateSine48k(440.0, 28000.0, 0, FrameSamples)
	eng.dsp.FeedPlaybackReference(loudRef)
	eng.SetSettings(s)

	var firstRMS, lastRMS float32
	for i := 0; i < 16; i++ {
		micFrame := generateSine48k(440.0, 9000.0, i*FrameSamples, FrameSamples)
		if err := eng.FeedCapturePCM(micFrame); err != nil {
			t.Fatalf("offline FeedCapturePCM %d: %v", i, err)
		}
		pb := eng.PullPlaybackPCM()
		rms := FrameRMS(pb)
		if i == 5 {
			firstRMS = rms
		}
		if i == 15 {
			lastRMS = rms
		}
	}

	snap := eng.Snapshot()
	if snap.LocalLevel < 0.05 {
		t.Fatalf("expected live LocalLevel > 0.05 during offline loopback, got %.4f", snap.LocalLevel)
	}
	if !snap.LocalSpeaking {
		t.Fatalf("expected LocalSpeaking=true during offline loopback speech")
	}
	if firstRMS < 0.05 || lastRMS < 0.05 {
		t.Fatalf("expected audible offline loopback PCM without self-ducking: frame5=%.4f frame15=%.4f", firstRMS, lastRMS)
	}
	// Verify no progressive self-ducking drop between early and late loopback frames.
	if lastRMS < firstRMS*0.5 {
		t.Fatalf("loopback suffered self-ducking: frame5=%.4f -> frame15=%.4f", firstRMS, lastRMS)
	}
}

func TestVoiceEngineDTXContinuousTimestampNoJitterSpike(t *testing.T) {
	var (
		mu     sync.Mutex
		frames []protocol.VoiceFrame
	)

	s := DefaultSettings()
	s.InputMode = "vad"
	s.VADThreshold = 0.025
	s.DenoiseEnabled = false
	s.AGCEnabled = false

	eng, err := NewEngine(Config{
		LocalPeerID:  1,
		SessionToken: 42,
		Settings:     s,
		SendVPS: func(raw []byte) error {
			if protocol.ClassifyPacket(raw) == protocol.PacketVoiceData {
				f, err := protocol.DecodeVoiceFrame(raw)
				if err == nil {
					mu.Lock()
					frames = append(frames, f)
					mu.Unlock()
				}
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	defer eng.Close()

	eng.ApplyRouteUpdate(protocol.VoiceRouteUpdate{
		ChannelID:      "ROOM-DTX",
		ActiveHub:      protocol.VoiceHubVPS,
		Reason:         protocol.VoiceReasonLobbyChannel,
		VPSChannelID:   333,
		KeyCoordinator: 1,
	})

	// Talkspurt 1: 5 active speech frames (100 ms).
	for i := 0; i < 5; i++ {
		if err := eng.FeedCapturePCM(generateSine48k(440.0, 12000.0, i*FrameSamples, FrameSamples)); err != nil {
			t.Fatalf("speech 1 frame %d: %v", i, err)
		}
	}

	// Silence pause: VAD hangover (15 frames) + 12 pure DTX silent frames = 27 frames (540 ms total, 240 ms DTX silence).
	silence := make([]int16, FrameSamples)
	for i := 0; i < VADHangoverFrames+12; i++ {
		if err := eng.FeedCapturePCM(silence); err != nil {
			t.Fatalf("silence frame %d: %v", i, err)
		}
	}

	// Talkspurt 2: 5 active speech frames after the DTX silence gap.
	for i := 0; i < 5; i++ {
		if err := eng.FeedCapturePCM(generateSine48k(440.0, 12000.0, (50+i)*FrameSamples, FrameSamples)); err != nil {
			t.Fatalf("speech 2 frame %d: %v", i, err)
		}
	}

	mu.Lock()
	captured := append([]protocol.VoiceFrame(nil), frames...)
	mu.Unlock()

	// Expect 5 (speech1) + 15 (hangover) + 5 (speech2) = 25 transmitted frames (12 DTX frames skipped!).
	if len(captured) != 5+VADHangoverFrames+5 {
		t.Fatalf("transmitted frame count = %d, want %d (confirming DTX skipped 12 silent frames)", len(captured), 5+VADHangoverFrames+5)
	}

	// Verify timestamp jumped by exactly (12 + 1) * FrameSamples across the 12-frame DTX silence gap!
	lastBeforeDTX := captured[5+VADHangoverFrames-1]
	firstAfterDTX := captured[5+VADHangoverFrames]
	wantTSJump := uint32(13 * FrameSamples)
	gotTSJump := firstAfterDTX.Timestamp - lastBeforeDTX.Timestamp
	if gotTSJump != wantTSJump {
		t.Fatalf("timestamp jump across 12-frame DTX silence = %d samples, want %d samples", gotTSJump, wantTSJump)
	}

	// Feed all captured packets into JitterBuffer at exact wall-clock arrival times matching their real 20 ms cadence:
	// with continuous RTP timestamps, RFC 3550 jitter MUST remain ~0 ms and target delay MUST NOT inflate!
	jb := NewJitterBuffer()
	baseTime := time.Unix(1700000000, 0)
	baseTS := captured[0].Timestamp
	for _, f := range captured {
		elapsedMs := time.Duration(f.Timestamp-baseTS) * time.Millisecond / (SampleRate / 1000)
		jb.Push(JitterPacket{
			Seq:       f.Seq,
			Timestamp: f.Timestamp,
			PCM:       make([]int16, FrameSamples),
			Speaking:  true,
		}, baseTime.Add(elapsedMs))
	}

	st := jb.Stats()
	if st.JitterMs > 0.5 {
		t.Fatalf("DTX silence gap inflated JitterBuffer JitterMs to %.2f ms, want <= 0.5 ms", st.JitterMs)
	}
	if st.TargetDelayMs > float64(MinJitterDelay/time.Millisecond) {
		t.Fatalf("DTX silence gap inflated JitterBuffer TargetDelayMs to %.1f ms, want %.1f ms",
			st.TargetDelayMs, float64(MinJitterDelay/time.Millisecond))
	}
}

func itoaPort(p uint16) string {
	return time.Duration(p).String()[:0] + func() string {
		if p == 0 {
			return "0"
		}
		var buf [8]byte
		i := len(buf)
		v := int(p)
		for v > 0 {
			i--
			buf[i] = byte('0' + v%10)
			v /= 10
		}
		return string(buf[i:])
	}()
}

func TestJitterBufferDiscontinuityResyncAndEngineHardening(t *testing.T) {
	// 1. JitterBuffer ignores a single stray out-of-window packet, then resyncs on 2 consecutive
	//    discontinuous packets even while old packets remain buffered.
	jb := NewJitterBuffer()
	t0 := time.Unix(1700000100, 0)
	makePkt := func(seq uint16, marker int16) JitterPacket {
		pcm := make([]int16, FrameSamples)
		pcm[0] = marker
		return JitterPacket{Seq: seq, Timestamp: uint32(seq) * FrameSamples, PCM: pcm, Speaking: true}
	}
	jb.Push(makePkt(10, 100), t0)
	jb.Push(makePkt(11, 101), t0.Add(20*time.Millisecond))

	// Single stray packet way outside window must NOT wipe buffered packets.
	jb.Push(makePkt(5000, 5000), t0.Add(40*time.Millisecond))
	pkt, ok, plc := jb.PopPacket()
	if !ok || plc || pkt.PCM[0] != 100 {
		t.Fatalf("single stray packet disrupted buffered stream: ok=%v plc=%v marker=%v", ok, plc, pkt.PCM)
	}

	// Two consecutive packets in a new window (e.g. sender restarted seq at 9000) MUST resync
	// on the confirming second packet (9001) even though seq 11 is still buffered!
	jb.Push(makePkt(9000, 9000), t0.Add(60*time.Millisecond))
	jb.Push(makePkt(9001, 9001), t0.Add(80*time.Millisecond))
	jb.Push(makePkt(9002, 9002), t0.Add(100*time.Millisecond))
	pkt2, ok2, plc2 := jb.PopPacket()
	if !ok2 || plc2 || pkt2.PCM[0] != 9001 {
		t.Fatalf("expected discontinuity resync to seq 9001, got ok=%v plc=%v pcm0=%v", ok2, plc2, func() int16 {
			if len(pkt2.PCM) > 0 {
				return pkt2.PCM[0]
			}
			return -1
		}())
	}

	// 2. VoiceEngine ignores forged VoicePong with an unmatched nonce.
	eng, err := NewEngine(Config{
		LocalPeerID:  10,
		SessionToken: 12345,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	forgedPong := protocol.EncodeVoicePingFrame(protocol.VoicePingFrame{
		IsPong:       true,
		ChannelID:    77,
		SenderPeerID: 10,
		Nonce:        0xBAD0F00D,
		Timestamp:    time.Now().Add(-5 * time.Millisecond).UnixNano(),
	})
	eng.HandleInboundUDP(protocol.PacketVoicePong, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 48100}, forgedPong)
	if rtt := eng.RouteBadge().RTTMs; rtt != 0 {
		t.Fatalf("forged VoicePong with unmatched nonce updated RTTMs to %v, want 0", rtt)
	}

	// 3. Coordinator retries E2EE key distribution if initial SendSignaling fails.
	peer2KP, err := roomcrypto.GenerateKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	var attempts atomic.Int32
	var delivered atomic.Bool
	coord, err := NewEngine(Config{
		LocalPeerID:  1,
		SessionToken: 555,
		SendSignaling: func(msgType protocol.MessageType, payload any) error {
			if msgType == protocol.MsgVoiceKeyDistribute {
				if attempts.Add(1) == 1 {
					return net.ErrClosed // fail first delivery attempt
				}
				delivered.Store(true)
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer coord.Close()

	roster := protocol.VoiceRosterEvent{
		ChannelID: "retry-room",
		Members: []protocol.VoiceMember{
			{PeerID: 1, PlayerName: "Host", VoicePubKey: coord.PublicKeyBase64(), IsHost: true},
			{PeerID: 2, PlayerName: "Guest", VoicePubKey: peer2KP.PublicKeyBase64(), IsHost: false},
		},
	}
	route := protocol.VoiceRouteUpdate{
		ChannelID:      "retry-room",
		ActiveHub:      protocol.VoiceHubVPS,
		KeyCoordinator: 1,
		VPSChannelID:   88,
	}
	coord.ApplyRoster(roster)
	coord.ApplyRouteUpdate(route)
	if attempts.Load() != 1 || delivered.Load() {
		t.Fatalf("expected 1 failed attempt initially, got attempts=%d delivered=%v", attempts.Load(), delivered.Load())
	}
	// Re-invoking ensureAndCollectKeysLocked + sendKeyDistributions (as periodic loop does) must retry and succeed!
	coord.mu.Lock()
	retryMsgs := coord.ensureAndCollectKeysLocked()
	coord.mu.Unlock()
	coord.sendKeyDistributions(retryMsgs)
	if attempts.Load() != 2 || !delivered.Load() {
		t.Fatalf("expected failed E2EE key distribution to be retried and succeed, got attempts=%d delivered=%v", attempts.Load(), delivered.Load())
	}
}

func TestVoiceEnginePromotionRotatesBeyondMinEpochAndResetsOnRejoin(t *testing.T) {
	var mu sync.Mutex
	var sentKeys []protocol.VoiceKeyDistribute

	peer3KP, _ := roomcrypto.GenerateKeyPair()
	eng, err := NewEngine(Config{
		LocalPeerID: 2,
		SendSignaling: func(msgType protocol.MessageType, payload any) error {
			if msgType == protocol.MsgVoiceKeyDistribute {
				mu.Lock()
				sentKeys = append(sentKeys, payload.(protocol.VoiceKeyDistribute))
				mu.Unlock()
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	defer eng.Close()

	// Join as non-coordinator (Host=1 is KeyCoordinator) and receive epoch 1.
	hostKP, _ := roomcrypto.GenerateKeyPair()
	eng.ApplyJoined(protocol.VoiceJoinedResponse{
		ChannelID: "promo-room",
		PeerID:    2,
		Members: []protocol.VoiceMember{
			{PeerID: 1, PlayerName: "Host", VoicePubKey: hostKP.PublicKeyBase64(), IsHost: true},
			{PeerID: 2, PlayerName: "Guest2", VoicePubKey: eng.PublicKeyBase64()},
			{PeerID: 3, PlayerName: "Guest3", VoicePubKey: peer3KP.PublicKeyBase64()},
		},
		Route: protocol.VoiceRouteUpdate{
			ChannelID:      "promo-room",
			ActiveHub:      protocol.VoiceHubVPS,
			KeyCoordinator: 1,
			MinEpoch:       1,
		},
	})

	// Host=1 departs: server delivers updated Roster first, then RouteUpdate promoting Peer 2 with MinEpoch=1.
	// Even though Peer 2 never received Host's epoch 1 key, it must rotate to epoch 2 (not 1) to avoid ErrEpochConflict!
	eng.ApplyRoster(protocol.VoiceRosterEvent{
		ChannelID: "promo-room",
		Members: []protocol.VoiceMember{
			{PeerID: 2, PlayerName: "Guest2", VoicePubKey: eng.PublicKeyBase64()},
			{PeerID: 3, PlayerName: "Guest3", VoicePubKey: peer3KP.PublicKeyBase64()},
		},
	})
	eng.ApplyRouteUpdate(protocol.VoiceRouteUpdate{
		ChannelID:      "promo-room",
		ActiveHub:      protocol.VoiceHubVPS,
		KeyCoordinator: 2,
		MinEpoch:       1,
	})

	if gotEp := eng.CurrentEpoch(); gotEp != 2 {
		t.Fatalf("expected promoted KeyCoordinator to advance to epoch 2, got %d", gotEp)
	}
	mu.Lock()
	if len(sentKeys) != 1 || sentKeys[0].Epoch != 2 || sentKeys[0].TargetPeerID != 3 {
		t.Fatalf("expected 1 epoch-2 key distribution to peer 3, got %+v", sentKeys)
	}
	mu.Unlock()

	// Reconnect/rejoin to a restarted channel starting at epoch 1: ApplyJoined must reset VoiceCipher cleanly.
	eng.ApplyJoined(protocol.VoiceJoinedResponse{
		ChannelID: "promo-room",
		PeerID:    20,
		Members: []protocol.VoiceMember{
			{PeerID: 20, PlayerName: "Guest2", VoicePubKey: eng.PublicKeyBase64()},
		},
		Route: protocol.VoiceRouteUpdate{
			ChannelID:      "promo-room",
			ActiveHub:      protocol.VoiceHubVPS,
			KeyCoordinator: 20,
		},
	})
	if gotEp := eng.CurrentEpoch(); gotEp != 1 {
		t.Fatalf("expected fresh epoch 1 after ApplyJoined reset, got %d", gotEp)
	}

	// Host engine must not probe itself for recovery during remote Guest HostDegraded.
	hostEng, err := NewEngine(Config{LocalPeerID: 1})
	if err != nil {
		t.Fatalf("NewEngine host: %v", err)
	}
	defer hostEng.Close()
	hostEng.ApplyJoined(protocol.VoiceJoinedResponse{
		ChannelID: "flap-room",
		PeerID:    1,
		Members: []protocol.VoiceMember{
			{PeerID: 1, PlayerName: "Host", VoicePubKey: hostEng.PublicKeyBase64(), IsHost: true},
		},
		Route: protocol.VoiceRouteUpdate{
			ChannelID:      "flap-room",
			ActiveHub:      protocol.VoiceHubVPS,
			Reason:         protocol.VoiceReasonHostDegraded,
			HostOnline:     true,
			HostVoiceIP:    "10.10.0.1",
			HostVoicePort:  48100,
			KeyCoordinator: 1,
		},
	})
	hostEng.mu.Lock()
	canRec := hostEng.canRecoverToHostLocked()
	hostEng.mu.Unlock()
	if canRec {
		t.Fatalf("Host engine should not self-recover during remote VoiceReasonHostDegraded")
	}
}

func TestVoiceEngineEchoesVPSReturnRoutabilityChallenge(t *testing.T) {
	var (
		mu       sync.Mutex
		sentPkts [][]byte
	)
	eng, err := NewEngine(Config{
		LocalPeerID:  42,
		SessionToken: 9999,
		SendVPS: func(pkt []byte) error {
			mu.Lock()
			sentPkts = append(sentPkts, append([]byte(nil), pkt...))
			mu.Unlock()
			return nil
		},
	})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	defer eng.Close()

	eng.ApplyJoined(protocol.VoiceJoinedResponse{
		ChannelID:  "lobby:test",
		PeerID:     42,
		RelayToken: 9999,
		Route: protocol.VoiceRouteUpdate{
			ChannelID:      "lobby:test",
			VPSChannelID:   55,
			ActiveHub:      protocol.VoiceHubVPS,
			KeyCoordinator: 42,
		},
	})

	mu.Lock()
	if len(sentPkts) != 1 {
		mu.Unlock()
		t.Fatalf("expected 1 initial VPS VoicePing, got %d", len(sentPkts))
	}
	ping1, err := protocol.DecodeVoicePingFrame(sentPkts[0])
	mu.Unlock()
	if err != nil || ping1.IsPong || ping1.Challenge != 0 {
		t.Fatalf("unexpected initial ping: %+v err=%v", ping1, err)
	}

	// Simulate VPS SFU replying with a return-routability Challenge cookie.
	const wantChallenge = uint64(0x1122334455667788)
	pong1 := protocol.EncodeVoicePingFrame(protocol.VoicePingFrame{
		IsPong:       true,
		ChannelID:    55,
		SenderPeerID: 42,
		Nonce:        ping1.Nonce,
		Timestamp:    ping1.Timestamp,
		Challenge:    wantChallenge,
	})
	eng.HandleInboundUDP(protocol.PacketVoicePong, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 51820}, pong1)

	mu.Lock()
	if len(sentPkts) != 2 {
		mu.Unlock()
		t.Fatalf("expected immediate challenge-echo VoicePing, got %d packets", len(sentPkts))
	}
	ping2, err := protocol.DecodeVoicePingFrame(sentPkts[1])
	mu.Unlock()
	if err != nil || ping2.IsPong || ping2.Challenge != wantChallenge {
		t.Fatalf("expected echoed challenge %#x, got %+v err=%v", wantChallenge, ping2, err)
	}

	// Even if a buggy server sends another non-zero challenge on the reply pong,
	// VoiceEngine must NOT enter an immediate ping bounce loop.
	pong2 := protocol.EncodeVoicePingFrame(protocol.VoicePingFrame{
		IsPong:       true,
		ChannelID:    55,
		SenderPeerID: 42,
		Nonce:        ping2.Nonce,
		Timestamp:    ping2.Timestamp,
		Challenge:    0x9999,
	})
	eng.HandleInboundUDP(protocol.PacketVoicePong, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 51820}, pong2)

	mu.Lock()
	countAfter := len(sentPkts)
	mu.Unlock()
	if countAfter != 2 {
		t.Fatalf("expected no immediate bounce ping on challenge-reply pong, got %d packets", countAfter)
	}
}

func TestVoiceEngineHostBindFallbackAndColdStartGrace(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 1. Unbindable HostBindAddr (RFC 5737 TEST-NET-1) must transparently fall back to wildcard
	//    so Host SFU pings succeed instead of silently stalling on a nil socket.
	const vpsChanID uint64 = 909
	hostSFU, err := NewHostSFU("127.0.0.1:0", vpsChanID)
	if err != nil {
		t.Fatalf("NewHostSFU: %v", err)
	}
	defer hostSFU.Close()
	hostSFU.SetMembers([]uint64{7})

	eng, err := NewEngine(Config{
		LocalPeerID:  7,
		SessionToken: 7007,
		HostBindAddr: "192.0.2.1:0", // unbindable non-local IP -> must fall back to 0.0.0.0:0
		PingInterval: 40 * time.Millisecond,
		HostTimeout:  300 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	defer eng.Close()
	if err := eng.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	eng.ApplyRouteUpdate(protocol.VoiceRouteUpdate{
		ChannelID:      "room-fallback",
		ActiveHub:      protocol.VoiceHubHost,
		Reason:         protocol.VoiceReasonHostDirect,
		HostVoiceIP:    "127.0.0.1",
		HostVoicePort:  hostSFU.Port(),
		VPSChannelID:   vpsChanID,
		KeyCoordinator: 7,
		HostOnline:     true,
	})

	deadline := time.Now().Add(1500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if hostSFU.Stats().PingsReplied > 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if got := hostSFU.Stats().PingsReplied; got == 0 {
		t.Fatalf("expected HostSFU to receive pings via wildcard fallback when HostBindAddr is unbindable")
	}
	if b := eng.RouteBadge(); b.ActiveHub != protocol.VoiceHubHost {
		t.Fatalf("expected engine to stay on Host SFU after fallback bind, got %+v", b)
	}

	// 2. Verify canRecoverToHostLocked stays false for a Host peer regardless of HostVoicePort
	//    so VoiceEngine never sends portless Ready reports (agent.go owns HostSFU port reporting).
	eng.mu.Lock()
	eng.roster[7] = protocol.VoiceMember{PeerID: 7, IsHost: true}
	eng.serverRoute = protocol.VoiceRouteUpdate{
		ActiveHub:     protocol.VoiceHubVPS,
		Reason:        protocol.VoiceReasonHostDegraded,
		HostOnline:    true,
		HostVoicePort: 0,
	}
	allowZeroPort := eng.canRecoverToHostLocked()
	eng.serverRoute.HostVoicePort = 48100
	allowKnownPort := eng.canRecoverToHostLocked()
	eng.mu.Unlock()
	if allowZeroPort || allowKnownPort {
		t.Fatalf("expected Host peer to stay blocked in VoiceEngine.canRecoverToHostLocked, got zero=%v known=%v", allowZeroPort, allowKnownPort)
	}

	// 3. Cold-start grace (2x HostTimeout): before any pong arrives, engine must not fail over
	//    at 1x HostTimeout, and must fail over once 2x HostTimeout elapses.
	deadHost, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatalf("listen deadHost: %v", err)
	}
	deadPort := uint16(deadHost.LocalAddr().(*net.UDPAddr).Port)
	_ = deadHost.Close()

	eng2, err := NewEngine(Config{
		LocalPeerID:  8,
		SessionToken: 8008,
		PingInterval: 40 * time.Millisecond,
		HostTimeout:  200 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewEngine eng2: %v", err)
	}
	defer eng2.Close()
	if err := eng2.Start(ctx); err != nil {
		t.Fatalf("Start eng2: %v", err)
	}

	eng2.ApplyRouteUpdate(protocol.VoiceRouteUpdate{
		ChannelID:      "room-coldstart",
		ActiveHub:      protocol.VoiceHubHost,
		Reason:         protocol.VoiceReasonHostDirect,
		HostVoiceIP:    "127.0.0.1",
		HostVoicePort:  deadPort,
		VPSChannelID:   910,
		KeyCoordinator: 8,
		HostOnline:     true,
	})

	// At ~240ms (> 1x 200ms, < 2x 400ms), cold-start grace must still hold on Host.
	time.Sleep(240 * time.Millisecond)
	if b := eng2.RouteBadge(); b.ActiveHub != protocol.VoiceHubHost {
		t.Fatalf("premature cold-start failover before 2x HostTimeout: %+v", b)
	}

	// After 2x HostTimeout (~400ms) + ticker slack, engine must fail over cleanly to VPS.
	failoverDeadline := time.Now().Add(1500 * time.Millisecond)
	for time.Now().Before(failoverDeadline) {
		if eng2.RouteBadge().ActiveHub == protocol.VoiceHubVPS {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if b := eng2.RouteBadge(); b.ActiveHub != protocol.VoiceHubVPS {
		t.Fatalf("expected failover to VPS after 2x HostTimeout, got %+v", b)
	}
}

func TestSpectralDenoiserExactCOLAReconstruction(t *testing.T) {
	sd := newSpectralDenoiser()
	passProf := spectralProfile{enabled: false}

	// Generate 4 hops (1920 samples) of multi-tone signal and verify exact 1-hop-delayed
	// Constant Overlap-Add reconstruction with < 1e-12 sample error.
	total := stftHop * 4
	in := make([]float64, total)
	out := make([]float64, total)
	for i := 0; i < total; i++ {
		ts := float64(i) / float64(SampleRate)
		in[i] = 0.45*math.Sin(2*math.Pi*261.63*ts) + 0.30*math.Sin(2*math.Pi*1046.5*ts) + 0.15*math.Cos(2*math.Pi*4400.0*ts)
	}
	for h := 0; h < 4; h++ {
		off := h * stftHop
		sd.processHop(out[off:off+stftHop], in[off:off+stftHop], passProf)
	}

	maxErr := 0.0
	// After the first hop delay (480 samples), out[i] must match in[i-stftHop] to machine precision.
	for i := stftHop; i < total; i++ {
		diff := math.Abs(out[i] - in[i-stftHop])
		if diff > maxErr {
			maxErr = diff
		}
	}
	if maxErr > 1e-12 {
		t.Fatalf("STFT COLA reconstruction max error = %g, want <= 1e-12", maxErr)
	}
}

func TestSpectralDenoiserSuppressesFanNoiseDuringSpeech(t *testing.T) {
	cfg := DefaultSettings()
	cfg.DenoiseMode = DenoiseModeStrong
	cfg.AGCEnabled = false
	cfg.VADThreshold = 0.025
	dsp := NewCaptureDSP(cfg)

	// Deterministic pseudo-random fan/static hiss (broadband white + low-freq fan hum).
	var seed uint32 = 0x13579BDF
	nextRand := func() float64 {
		seed = seed*1664525 + 1013904223
		return (float64(seed)/float64(0xFFFFFFFF))*2.0 - 1.0
	}
	genNoiseFrame := func(frameIdx int) []int16 {
		buf := make([]int16, FrameSamples)
		for i := 0; i < FrameSamples; i++ {
			ts := float64(frameIdx*FrameSamples+i) / float64(SampleRate)
			hiss := nextRand() * 900.0
			fan := 350.0 * math.Sin(2*math.Pi*120.0*ts)
			buf[i] = floatToInt16((hiss + fan) / 32768.0)
		}
		return buf
	}

	// 1. Feed 25 frames (500 ms) of steady fan/hiss noise alone.
	var inNoiseRMS, outNoiseRMS float64
	var lastNoise CaptureResult
	for f := 0; f < 25; f++ {
		nf := genNoiseFrame(f)
		res := dsp.Process(nf, false)
		if f >= 15 {
			inNoiseRMS += float64(FrameRMS(nf))
			outNoiseRMS += float64(res.Level)
		}
		lastNoise = res
	}
	noiseAttenDB := 20.0 * math.Log10((outNoiseRMS+1e-9)/(inNoiseRMS+1e-9))
	if noiseAttenDB > -14.0 {
		t.Fatalf("expected >14 dB attenuation on steady fan/hiss noise, got %.1f dB", noiseAttenDB)
	}
	if lastNoise.Speaking {
		t.Fatalf("expected Speaking=false on steady fan/hiss noise (level=%.4f)", lastNoise.Level)
	}

	// 2. Now mix clear speech harmonics (300/600/1200 Hz) WITH the exact same steady fan/hiss!
	// Measure high-frequency (>4 kHz) energy where ONLY fan hiss exists (zero speech).
	// A broadband gate would give 0 dB attenuation here; STFT MMSE-LSA must still suppress >10 dB WHILE speaking!
	hfEnergy := func(pcm []int16) float64 {
		var re, im [stftFFTSize]float64
		for i := 0; i < stftWinLen && i < len(pcm); i++ {
			re[i] = (float64(pcm[i]) / 32768.0) * stftSqrtHann[i]
		}
		fft1024(&re, &im, false)
		var e float64
		// Bins 90..350 (~4.2 kHz .. 16.4 kHz) contain pure hiss and zero 300/600/1200 Hz speech.
		for k := 90; k <= 350; k++ {
			e += re[k]*re[k] + im[k]*im[k]
		}
		return e
	}

	var inHF, outHF float64
	var speechRes CaptureResult
	for f := 25; f < 45; f++ {
		nf := genNoiseFrame(f)
		mixed := make([]int16, FrameSamples)
		for i := 0; i < FrameSamples; i++ {
			ts := float64(f*FrameSamples+i) / float64(SampleRate)
			sp := 0.22*math.Sin(2*math.Pi*300.0*ts) + 0.14*math.Sin(2*math.Pi*600.0*ts) + 0.08*math.Sin(2*math.Pi*1200.0*ts)
			mixed[i] = floatToInt16(clampFloat64(sp+float64(nf[i])/32768.0, -1, 1))
		}
		speechRes = dsp.Process(mixed, false)
		if f >= 30 {
			inHF += hfEnergy(mixed)
			outHF += hfEnergy(speechRes.PCM)
		}
	}
	if !speechRes.Speaking {
		t.Fatalf("expected Speaking=true during speech+noise, level=%.4f", speechRes.Level)
	}
	inSpeechHissDB := 10.0 * math.Log10((outHF+1e-12)/(inHF+1e-12))
	if inSpeechHissDB > -10.0 {
		t.Fatalf("expected >10 dB out-of-band hiss suppression DURING active speech, got %.1f dB", inSpeechHissDB)
	}
}

func TestDenoiseModeNormalizationAndExternalAwareness(t *testing.T) {
	// Legacy DenoiseEnabled=false -> off; DenoiseEnabled=true -> ai.
	sOff := Settings{DenoiseEnabled: false}.Normalized()
	if sOff.DenoiseMode != DenoiseModeOff || sOff.DenoiseEnabled {
		t.Fatalf("legacy off normalization failed: %+v", sOff)
	}
	sOn := Settings{DenoiseEnabled: true}.Normalized()
	if sOn.DenoiseMode != DenoiseModeAI || !sOn.DenoiseEnabled {
		t.Fatalf("legacy on normalization failed: %+v", sOn)
	}
	sStd := Settings{DenoiseMode: "standard"}.Normalized()
	if sStd.DenoiseMode != DenoiseModeStandard || !sStd.DenoiseEnabled {
		t.Fatalf("explicit standard normalization failed: %+v", sStd)
	}
	sExplicitOff := Settings{DenoiseEnabled: true, DenoiseMode: "off"}.Normalized()
	if sExplicitOff.DenoiseMode != DenoiseModeOff || sExplicitOff.DenoiseEnabled {
		t.Fatalf("explicit off must override DenoiseEnabled: %+v", sExplicitOff)
	}

	// Verify AI profile avoids heavy double-suppression when external RNNoise WASM is active,
	// and falls back to strong Go STFT MMSE-LSA when external RNNoise is inactive.
	pExt := profileForMode(DenoiseModeAI, true)
	pFallback := profileForMode(DenoiseModeAI, false)
	if !pExt.enabled || pExt.gMin <= pFallback.gMin*5 {
		t.Fatalf("expected lighter gMin when external RNNoise is active: ext=%+v fallback=%+v", pExt, pFallback)
	}
	if !pFallback.enabled || pFallback.gMin > 0.05 {
		t.Fatalf("expected strong STFT fallback when external RNNoise is inactive: %+v", pFallback)
	}
}

func TestAdaptiveHumNotch50HzAnd60HzSuppression(t *testing.T) {
	goertzelPower := func(samples []float64, freqHz float64) float64 {
		coef := 2.0 * math.Cos(2.0*math.Pi*freqHz/float64(SampleRate))
		var s1, s2 float64
		n := len(samples)
		for i, x := range samples {
			w := 0.5 * (1.0 - math.Cos(2.0*math.Pi*float64(i)/float64(n)))
			s0 := w*x + coef*s1 - s2
			s2 = s1
			s1 = s0
		}
		p := s1*s1 + s2*s2 - coef*s1*s2
		if p < 0 {
			return 0
		}
		return p
	}

	// 1. 50 Hz ground-loop hum (50/100/150/200 Hz) mixed with speech (330/660/1320 Hz).
	hum50 := newAdaptiveHumNotch()
	const totalFrames = 50 // 1.0 s @ 48 kHz
	var inTail, outTail []float64
	for f := 0; f < totalFrames; f++ {
		buf := make([]float64, FrameSamples)
		for i := 0; i < FrameSamples; i++ {
			ts := float64(f*FrameSamples+i) / float64(SampleRate)
			hum := 0.06*math.Sin(2*math.Pi*50*ts) +
				0.04*math.Sin(2*math.Pi*100*ts) +
				0.025*math.Sin(2*math.Pi*150*ts) +
				0.015*math.Sin(2*math.Pi*200*ts)
			speech := 0.18*math.Sin(2*math.Pi*330*ts) +
				0.10*math.Sin(2*math.Pi*660*ts) +
				0.06*math.Sin(2*math.Pi*1320*ts)
			buf[i] = hum + speech
		}
		orig := append([]float64(nil), buf...)
		hum50.Process(buf)
		if f >= 35 { // last 300 ms after lock + smooth ramp
			inTail = append(inTail, orig...)
			outTail = append(outTail, buf...)
		}
	}
	if hum50.activeGrid != 50 {
		t.Fatalf("expected 50 Hz grid lock, got %d", hum50.activeGrid)
	}
	for _, hz := range []float64{50, 100, 150, 200} {
		attenDB := 10.0 * math.Log10((goertzelPower(outTail, hz)+1e-18)/(goertzelPower(inTail, hz)+1e-18))
		if attenDB > -25.0 {
			t.Fatalf("expected >25 dB attenuation at %.0f Hz hum, got %.1f dB", hz, attenDB)
		}
	}
	for _, hz := range []float64{330, 660, 1320} {
		deltaDB := math.Abs(10.0 * math.Log10((goertzelPower(outTail, hz)+1e-18)/(goertzelPower(inTail, hz)+1e-18)))
		if deltaDB > 1.0 {
			t.Fatalf("speech tone %.0f Hz altered by %.2f dB, want <= 1.0 dB", hz, deltaDB)
		}
	}

	// 2. 60 Hz mains hum (60/120/180 Hz) must lock to 60 Hz grid and crush >25 dB.
	hum60 := newAdaptiveHumNotch()
	inTail = nil
	outTail = nil
	for f := 0; f < totalFrames; f++ {
		buf := make([]float64, FrameSamples)
		for i := 0; i < FrameSamples; i++ {
			ts := float64(f*FrameSamples+i) / float64(SampleRate)
			buf[i] = 0.05*math.Sin(2*math.Pi*60*ts) +
				0.035*math.Sin(2*math.Pi*120*ts) +
				0.02*math.Sin(2*math.Pi*180*ts)
		}
		orig := append([]float64(nil), buf...)
		hum60.Process(buf)
		if f >= 35 {
			inTail = append(inTail, orig...)
			outTail = append(outTail, buf...)
		}
	}
	if hum60.activeGrid != 60 {
		t.Fatalf("expected 60 Hz grid lock, got %d", hum60.activeGrid)
	}
	for _, hz := range []float64{60, 120, 180} {
		attenDB := 10.0 * math.Log10((goertzelPower(outTail, hz)+1e-18)/(goertzelPower(inTail, hz)+1e-18))
		if attenDB > -25.0 {
			t.Fatalf("expected >25 dB attenuation at %.0f Hz hum, got %.1f dB", hz, attenDB)
		}
	}

	// 3. AI mode with external RNNoise active must STILL strip residual 100/200 Hz hum.
	cfgAI := DefaultSettings()
	cfgAI.DenoiseMode = DenoiseModeAI
	cfgAI.AGCEnabled = false
	dspAI := NewCaptureDSP(cfgAI)
	dspAI.SetExternalDenoiseActive(true)
	var inRMS, outRMS float64
	for f := 0; f < 55; f++ {
		pcm := make([]int16, FrameSamples)
		for i := 0; i < FrameSamples; i++ {
			ts := float64(f*FrameSamples+i) / float64(SampleRate)
			v := 0.05*math.Sin(2*math.Pi*100*ts) + 0.03*math.Sin(2*math.Pi*200*ts)
			pcm[i] = floatToInt16(v)
		}
		res := dspAI.Process(pcm, false)
		if f >= 40 {
			inRMS += float64(FrameRMS(pcm))
			outRMS += float64(res.Level)
		}
	}
	aiAttenDB := 20.0 * math.Log10((outRMS+1e-9)/(inRMS+1e-9))
	if aiAttenDB > -20.0 {
		t.Fatalf("expected >20 dB residual 100/200 Hz hum suppression in AI external mode, got %.1f dB", aiAttenDB)
	}

	// 4. Clean mic with pitch-varying speech (no AC mains hum) must stay at unity bypass.
	humClean := newAdaptiveHumNotch()
	phase := 0.0
	for f := 0; f < 40; f++ {
		buf := make([]float64, FrameSamples)
		for i := 0; i < FrameSamples; i++ {
			ts := float64(f*FrameSamples+i) / float64(SampleRate)
			// Realistic male speech pitch glide sweeping 115 Hz -> 230 Hz
			instFreq := 170.0 + 55.0*math.Sin(2*math.Pi*2.3*ts)
			phase += 2.0 * math.Pi * instFreq / float64(SampleRate)
			buf[i] = 0.20*math.Sin(phase) + 0.12*math.Sin(2*phase)
		}
		orig := append([]float64(nil), buf...)
		humClean.Process(buf)
		for i := range buf {
			if math.Abs(buf[i]-orig[i]) > 1e-12 {
				t.Fatalf("clean pitch-varying speech was altered at frame %d sample %d: diff=%g (grid=%d)", f, i, buf[i]-orig[i], humClean.activeGrid)
			}
		}
	}
	if humClean.activeGrid != 0 {
		t.Fatalf("expected clean mic to stay bypassed (activeGrid=0), got %d", humClean.activeGrid)
	}
}

func TestHostSFUAndVoiceEngineOverVirtualUDPConn(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Create Host (10.10.0.1) and Guest (10.10.0.2) InterceptTUN instances and bridge them
	// in memory (simulating WireGuard's decrypted IPv4 packet pipe with zero OS UDP sockets).
	hostIT := tunnel.NewInterceptTUN(tunnel.NewMemoryTUN("host-mem", 1280), "10.10.0.1", "10.10.0.0/24", true)
	defer hostIT.Close()
	guestIT := tunnel.NewInterceptTUN(tunnel.NewMemoryTUN("guest-mem", 1280), "10.10.0.2", "10.10.0.0/24", false)
	defer guestIT.Close()

	bridge := func(src, dst *tunnel.InterceptTUN) {
		bufs := [][]byte{make([]byte, 2048)}
		sizes := []int{0}
		for {
			n, err := src.Read(bufs, sizes, 16)
			if err != nil {
				return
			}
			for i := 0; i < n; i++ {
				if sizes[i] <= 0 {
					continue
				}
				pkt := make([]byte, 16+sizes[i])
				copy(pkt[16:], bufs[i][16:16+sizes[i]])
				_, _ = dst.Write([][]byte{pkt}, 16)
			}
		}
	}
	go bridge(hostIT, guestIT)
	go bridge(guestIT, hostIT)

	const vpsChanID uint64 = 777
	sfuVConn, err := hostIT.OpenLocalUDP(DefaultHostVoicePort)
	if err != nil {
		t.Fatalf("hostIT.OpenLocalUDP(%d): %v", DefaultHostVoicePort, err)
	}
	hostSFU, err := NewHostSFUWithConn(sfuVConn, vpsChanID)
	if err != nil {
		_ = sfuVConn.Close()
		t.Fatalf("NewHostSFUWithConn: %v", err)
	}
	defer hostSFU.Close()

	hostSFU.SetMemberIPs(map[uint64]net.IP{
		1: net.ParseIP("10.10.0.1"),
		2: net.ParseIP("10.10.0.2"),
	})

	hostEngVConn, err := hostIT.OpenLocalUDP(0)
	if err != nil {
		t.Fatalf("hostIT.OpenLocalUDP(0): %v", err)
	}
	guestEngVConn, err := guestIT.OpenLocalUDP(0)
	if err != nil {
		t.Fatalf("guestIT.OpenLocalUDP(0): %v", err)
	}

	var hostEng, guestEng *VoiceEngine
	sendSig := func(msgType protocol.MessageType, payload any) error {
		if msgType != protocol.MsgVoiceKeyDistribute {
			return nil
		}
		evt := payload.(protocol.VoiceKeyDistribute)
		if evt.TargetPeerID == 2 && guestEng != nil {
			_ = guestEng.HandleKeyDistribute(evt)
		} else if evt.TargetPeerID == 1 && hostEng != nil {
			_ = hostEng.HandleKeyDistribute(evt)
		}
		return nil
	}

	hostEng, err = NewEngine(Config{
		LocalPeerID:    1,
		SessionToken:   1001,
		HostPacketConn: hostEngVConn,
		PingInterval:   40 * time.Millisecond,
		HostTimeout:    400 * time.Millisecond,
		SendSignaling:  sendSig,
		Settings: Settings{
			InputMode:       "vad",
			VADThreshold:    0.005,
			DenoiseEnabled:  false,
			DenoiseMode:     DenoiseModeOff,
			AECEnabled:      false,
			AGCEnabled:      false,
			RoutePreference: "auto",
		},
	})
	if err != nil {
		t.Fatalf("NewEngine host: %v", err)
	}
	defer hostEng.Close()

	guestEng, err = NewEngine(Config{
		LocalPeerID:    2,
		SessionToken:   2002,
		HostPacketConn: guestEngVConn,
		PingInterval:   40 * time.Millisecond,
		HostTimeout:    400 * time.Millisecond,
		SendSignaling:  sendSig,
		Settings: Settings{
			InputMode:       "vad",
			VADThreshold:    0.005,
			DenoiseEnabled:  false,
			DenoiseMode:     DenoiseModeOff,
			AECEnabled:      false,
			AGCEnabled:      false,
			RoutePreference: "auto",
		},
	})
	if err != nil {
		t.Fatalf("NewEngine guest: %v", err)
	}
	defer guestEng.Close()

	if err := hostEng.Start(ctx); err != nil {
		t.Fatalf("hostEng.Start: %v", err)
	}
	if err := guestEng.Start(ctx); err != nil {
		t.Fatalf("guestEng.Start: %v", err)
	}

	roster := []protocol.VoiceMember{
		{PeerID: 1, PlayerName: "Host", VoicePubKey: hostEng.PublicKeyBase64(), VirtualIP: "10.10.0.1", IsHost: true},
		{PeerID: 2, PlayerName: "Guest", VoicePubKey: guestEng.PublicKeyBase64(), VirtualIP: "10.10.0.2"},
	}
	route := protocol.VoiceRouteUpdate{
		ChannelID:      "vudp-room",
		ActiveHub:      protocol.VoiceHubHost,
		Reason:         protocol.VoiceReasonHostDirect,
		HostVoiceIP:    "10.10.0.1",
		HostVoicePort:  hostSFU.Port(),
		VPSChannelID:   vpsChanID,
		KeyCoordinator: 1,
		HostOnline:     true,
	}
	guestEng.ApplyJoined(protocol.VoiceJoinedResponse{
		ChannelID: "vudp-room", PeerID: 2, RelayToken: 2002, Route: route, Members: roster,
	})
	hostEng.ApplyJoined(protocol.VoiceJoinedResponse{
		ChannelID: "vudp-room", PeerID: 1, RelayToken: 1001, Route: route, Members: roster,
	})

	// Wait for both Host and Guest to complete HostSFU pings over VirtualUDPConn.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if hostSFU.Stats().PingsReplied >= 2 && hostSFU.Stats().ActiveEndpoints == 2 && guestEng.CurrentEpoch() > 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if st := hostSFU.Stats(); st.ActiveEndpoints != 2 || st.PingsReplied < 2 {
		t.Fatalf("expected both peers active on VirtualUDP HostSFU, got %+v", st)
	}

	// Transmit 440Hz sine frames from Guest -> HostSFU -> Host over VirtualUDPConn.
	receivedAudio := false
	for i := 0; i < 30; i++ {
		sine := generateSine48k(440, 12000, i*FrameSamples, FrameSamples)
		if err := guestEng.FeedCapturePCM(sine); err != nil {
			t.Fatalf("guestEng.FeedCapturePCM: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
		if out := hostEng.PullPlaybackPCM(); FrameRMS(out) > 0.02 {
			receivedAudio = true
			break
		}
	}
	if !receivedAudio {
		t.Fatalf("expected Host VoiceEngine to receive decrypted audio from Guest via VirtualUDP HostSFU (stats=%+v)", hostSFU.Stats())
	}
	if b := guestEng.RouteBadge(); b.ActiveHub != protocol.VoiceHubHost {
		t.Fatalf("expected Guest to stay on HostSFU over VirtualUDPConn, got %+v", b)
	}
}
