package stream

import (
	"context"
	"math"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

func generateStereoSine48k(freqL, freqR, amp float64, startSample, framesPerCh int) []int16 {
	out := make([]int16, framesPerCh*StreamAudioChannels)
	for i := 0; i < framesPerCh; i++ {
		t := float64(startSample+i) / float64(StreamAudioSampleRate)
		out[i*2] = int16(amp * math.Sin(2*math.Pi*freqL*t))
		out[i*2+1] = int16(amp * math.Sin(2*math.Pi*freqR*t))
	}
	return out
}

func stereoRMS(pcm []int16) (float64, float64) {
	if len(pcm) < 2 {
		return 0, 0
	}
	pairs := len(pcm) / 2
	var sumL, sumR float64
	for i := 0; i < pairs; i++ {
		l := float64(pcm[i*2]) / 32768.0
		r := float64(pcm[i*2+1]) / 32768.0
		sumL += l * l
		sumR += r * r
	}
	return math.Sqrt(sumL / float64(pairs)), math.Sqrt(sumR / float64(pairs))
}

func TestStereoOpusCodec_RoundTripBandwidthAndChannelSeparation(t *testing.T) {
	c, err := NewStereoOpusCodec(StreamAudioOpusBitrateKbps)
	if err != nil {
		t.Fatalf("NewStereoOpusCodec: %v", err)
	}
	defer c.Close()

	var (
		totalBytes int
		lastPkt    []byte
		lastPCM    []int16
	)
	// Warm up 15 frames with strong L channel (440Hz) and quiet R channel (880Hz) to verify stereo separation.
	for i := 0; i < 15; i++ {
		in := make([]int16, StreamAudioFrameSamplesPerCh*StreamAudioChannels)
		for s := 0; s < StreamAudioFrameSamplesPerCh; s++ {
			tm := float64(i*StreamAudioFrameSamplesPerCh+s) / float64(StreamAudioSampleRate)
			in[s*2] = int16(18000 * math.Sin(2*math.Pi*440*tm))
			in[s*2+1] = int16(1800 * math.Sin(2*math.Pi*880*tm))
		}
		pkt := c.Encode(in)
		if len(pkt) == 0 {
			t.Fatalf("Encode frame %d returned empty packet", i)
		}
		totalBytes += len(pkt)
		lastPkt = pkt

		dec, err := c.Decode(pkt)
		if err != nil {
			t.Fatalf("Decode frame %d: %v", i, err)
		}
		if len(dec) != StreamAudioFrameSamplesPerCh*StreamAudioChannels {
			t.Fatalf("Decode frame %d len = %d, want %d", i, len(dec), StreamAudioFrameSamplesPerCh*StreamAudioChannels)
		}
		lastPCM = dec
	}

	avgBytes := totalBytes / 15
	// 128 kbps * 20 ms = 320 bytes nominal (vs 968 bytes stereo ADPCM).
	if avgBytes >= 500 {
		t.Fatalf("expected Stereo Opus avg packet < 500 B (vs 968 B ADPCM), got %d B", avgBytes)
	}

	rmsL, rmsR := stereoRMS(lastPCM)
	if rmsL < 0.25 {
		t.Fatalf("expected strong left channel energy, got rmsL=%.4f", rmsL)
	}
	if rmsL < rmsR*4.0 {
		t.Fatalf("expected clear L/R stereo separation (rmsL >> rmsR), got rmsL=%.4f rmsR=%.4f", rmsL, rmsR)
	}

	// Verify In-Band FEC & PLC both return full 20ms stereo frames cleanly.
	if fec, err := c.DecodeFEC(lastPkt, StreamAudioFrameSamplesPerCh); err != nil || len(fec) != StreamAudioFrameSamplesPerCh*StreamAudioChannels {
		t.Fatalf("DecodeFEC failed: len=%d err=%v", len(fec), err)
	}
	if plc, err := c.DecodePLC(StreamAudioFrameSamplesPerCh); err != nil || len(plc) != StreamAudioFrameSamplesPerCh*StreamAudioChannels {
		t.Fatalf("DecodePLC failed: len=%d err=%v", len(plc), err)
	}

	// Close must be idempotent.
	if err := c.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestFrameReceiver_StereoOpusFECPLCAndMidStreamSwitch(t *testing.T) {
	enc, err := NewStereoOpusCodec(StreamAudioOpusBitrateKbps)
	if err != nil {
		t.Fatalf("NewStereoOpusCodec: %v", err)
	}
	defer enc.Close()
	adpcm := NewStereoADPCMCodec()

	var (
		mu        sync.Mutex
		delivered []DecodedAudio
	)
	rx := NewFrameReceiver(ReceiverConfig{
		LocalPeerID:  2,
		StreamID:     "opus-audio-rx",
		ParentPeerID: 1,
		HopDepth:     1,
		OnAudio: func(a DecodedAudio) {
			mu.Lock()
			delivered = append(delivered, a)
			mu.Unlock()
		},
	})
	defer rx.Close()

	streamHash := HashStreamID("opus-audio-rx")
	now := time.Now()
	const frameDurUs = uint32(20000)

	// Generate 12 sequential Opus stereo packets.
	opusPkts := make([][]byte, 12)
	for i := 0; i < 12; i++ {
		pcm := generateStereoSine48k(440, 660, 14000, i*StreamAudioFrameSamplesPerCh, StreamAudioFrameSamplesPerCh)
		opusPkts[i] = enc.Encode(pcm)
		if len(opusPkts[i]) == 0 {
			t.Fatalf("Encode packet %d failed", i)
		}
	}

	sendAudio := func(seq uint32, codec protocol.StreamAudioCodec, payload []byte) {
		hdr := PacketHeader{
			SubType:     PacketAudio,
			Flags:       MakeAudioHeaderFlags(codec),
			StreamHash:  streamHash,
			Seq:         seq,
			TimestampUs: seq * frameDurUs,
			FragIdx:     0,
			FragCnt:     1,
			PayloadLen:  uint16(len(payload)),
		}
		rx.OnPacket(hdr, payload, now)
	}

	// 1. In-order frames 1, 2, 3.
	sendAudio(1, protocol.StreamAudioCodecOpus, opusPkts[0])
	sendAudio(2, protocol.StreamAudioCodecOpus, opusPkts[1])
	sendAudio(3, protocol.StreamAudioCodecOpus, opusPkts[2])
	// Duplicate/out-of-order seq=2 must be ignored.
	sendAudio(2, protocol.StreamAudioCodecOpus, opusPkts[1])

	// 2. Drop seq=4 -> arriving seq=5 triggers In-Band FEC (seq=4) + normal Decode (seq=5).
	sendAudio(5, protocol.StreamAudioCodecOpus, opusPkts[4])

	// 3. Drop seq=6 and seq=7 -> arriving seq=8 triggers PLC (seq=6) + FEC (seq=7) + Decode (seq=8).
	sendAudio(8, protocol.StreamAudioCodecOpus, opusPkts[7])

	// 4. Mid-stream switch to legacy ADPCM (seq=9) and back to Opus (seq=10).
	adpcmPayload := adpcm.Encode(generateStereoSine48k(520, 780, 14000, 9*StreamAudioFrameSamplesPerCh, StreamAudioFrameSamplesPerCh))
	sendAudio(9, protocol.StreamAudioCodecADPCM, adpcmPayload)
	sendAudio(10, protocol.StreamAudioCodecOpus, opusPkts[9])

	mu.Lock()
	got := append([]DecodedAudio(nil), delivered...)
	mu.Unlock()

	// Expected frames: 1, 2, 3 (3) + FEC(4)+5 (2) + PLC(6)+FEC(7)+8 (3) + ADPCM(9) (1) + Opus(10) (1) = 10 frames.
	if len(got) != 10 {
		t.Fatalf("delivered %d audio frames, want 10 (covering in-order, dup-drop, FEC, PLC+FEC, and ADPCM<->Opus switch)", len(got))
	}
	for i, f := range got {
		if f.SampleRate != StreamAudioSampleRate || f.Channels != StreamAudioChannels {
			t.Fatalf("frame %d format = %dHz/%dch, want 48000Hz/2ch", i, f.SampleRate, f.Channels)
		}
		if len(f.PCM) != StreamAudioFrameSamplesPerCh*StreamAudioChannels {
			t.Fatalf("frame %d PCM len = %d, want %d", i, len(f.PCM), StreamAudioFrameSamplesPerCh*StreamAudioChannels)
		}
	}
	// Verify the final resumed Opus frame still carries audible stereo energy.
	rmsL, rmsR := stereoRMS(got[len(got)-1].PCM)
	if rmsL < 0.1 || rmsR < 0.1 {
		t.Fatalf("expected audible stereo PCM after ADPCM->Opus resume, got rmsL=%.4f rmsR=%.4f", rmsL, rmsR)
	}
}

type fakePCMAudioSource struct {
	mu      sync.Mutex
	onFrame func(AudioFrame)
	ready   chan struct{}
	once    sync.Once
}

func (f *fakePCMAudioSource) Start(_ context.Context, onFrame func(AudioFrame)) error {
	f.mu.Lock()
	f.onFrame = onFrame
	f.mu.Unlock()
	f.once.Do(func() { close(f.ready) })
	return nil
}

func (f *fakePCMAudioSource) Emit(af AudioFrame) {
	f.mu.Lock()
	fn := f.onFrame
	f.mu.Unlock()
	if fn != nil {
		fn(af)
	}
}

func (f *fakePCMAudioSource) Close() {}

func TestEngine_StereoOpusBroadcastAndLegacyFallback(t *testing.T) {
	var (
		mu             sync.Mutex
		wireCodecs     []protocol.StreamAudioCodec
		wireLens       []int
		viewerAudioCnt int
		viewerAudioCh  = make(chan DecodedAudio, 32)
	)

	audioSrc := &fakePCMAudioSource{ready: make(chan struct{})}

	bConn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 0})
	if err != nil {
		t.Fatalf("listen broadcaster: %v", err)
	}
	vConn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 0})
	if err != nil {
		_ = bConn.Close()
		t.Fatalf("listen viewer: %v", err)
	}
	bPort := uint16(bConn.LocalAddr().(*net.UDPAddr).Port)
	vPort := uint16(vConn.LocalAddr().(*net.UDPAddr).Port)

	// Intercept packets leaving broadcaster to record wire codec & packet sizes while forwarding to viewer.
	spyConn := &audioSpyPacketConn{
		PacketConn: bConn,
		onWrite: func(p []byte) {
			if hdr, payload, err := DecodePacket(p); err == nil && hdr.SubType == PacketAudio {
				mu.Lock()
				wireCodecs = append(wireCodecs, hdr.AudioCodec())
				wireLens = append(wireLens, len(payload))
				mu.Unlock()
			}
		},
	}

	bEng, err := NewEngine(EngineConfig{
		LocalPeerID:    1,
		LocalVirtualIP: "127.0.0.1",
		PacketConn:     spyConn,
		AudioFactory: func(protocol.StreamStartRequest) AudioSource {
			return audioSrc
		},
	})
	if err != nil {
		t.Fatalf("NewEngine broadcaster: %v", err)
	}
	defer bEng.Close()

	vEng, err := NewEngine(EngineConfig{
		LocalPeerID:    2,
		LocalVirtualIP: "127.0.0.1",
		PacketConn:     vConn,
		OnAudio: func(a DecodedAudio) {
			mu.Lock()
			viewerAudioCnt++
			mu.Unlock()
			select {
			case viewerAudioCh <- a:
			default:
			}
		},
	})
	if err != nil {
		t.Fatalf("NewEngine viewer: %v", err)
	}
	defer vEng.Close()

	makeSync := func(version uint64, audioCodec protocol.StreamAudioCodec) protocol.StreamSyncEvent {
		return protocol.StreamSyncEvent{
			RoomCode: "OPUS1",
			Active:   true,
			Stream: &protocol.StreamInfo{
				StreamID:       "st-opus",
				StreamerPeerID: 1,
				StreamerName:   "Host",
				StreamerIP:     "127.0.0.1",
				StreamPort:     bPort,
				Codec:          protocol.StreamCodecSynthetic,
				Width:          640,
				Height:         360,
				FPS:            30,
				BitrateKbps:    1500,
				AudioEnabled:   true,
				AudioCodec:     audioCodec,
			},
			Topology: &protocol.StreamTopologyEvent{
				RoomCode:             "OPUS1",
				StreamID:             "st-opus",
				Version:              version,
				Active:               true,
				NegotiatedCodec:      protocol.StreamCodecSynthetic,
				NegotiatedAudioCodec: audioCodec,
				Nodes: []protocol.StreamTreeEdge{
					{
						PeerID:     1,
						PlayerName: "Host",
						VirtualIP:  "127.0.0.1",
						StreamPort: bPort,
						Depth:      0,
						Children: []protocol.StreamChildEndpoint{
							{PeerID: 2, PlayerName: "Viewer", VirtualIP: "127.0.0.1", StreamPort: vPort},
						},
					},
					{
						PeerID:       2,
						PlayerName:   "Viewer",
						VirtualIP:    "127.0.0.1",
						StreamPort:   vPort,
						Depth:        1,
						ParentPeerID: 1,
						ParentIP:     "127.0.0.1",
						ParentPort:   bPort,
					},
				},
			},
		}
	}

	// Phase 1: Negotiated Stereo Opus.
	s1 := makeSync(1, protocol.StreamAudioCodecOpus)
	bEng.ApplyStreamSync(s1)
	vEng.ApplyStreamSync(s1)

	select {
	case <-audioSrc.ready:
	case <-time.After(2 * time.Second):
		t.Fatal("audio source did not start")
	}

	if snap := bEng.Snapshot(); snap.AudioCodec != protocol.StreamAudioCodecOpus {
		t.Fatalf("broadcaster Snapshot.AudioCodec = %q, want opus", snap.AudioCodec)
	}

	for i := 0; i < 4; i++ {
		audioSrc.Emit(AudioFrame{
			TimestampUs: uint32(i * 20000),
			SampleRate:  StreamAudioSampleRate,
			Channels:    StreamAudioChannels,
			PCM:         generateStereoSine48k(440, 880, 14000, i*StreamAudioFrameSamplesPerCh, StreamAudioFrameSamplesPerCh),
		})
		time.Sleep(10 * time.Millisecond)
	}

	// Phase 2: Legacy v0.8.x viewer joins -> server switches NegotiatedAudioCodec to ADPCM live.
	s2 := makeSync(2, protocol.StreamAudioCodecADPCM)
	bEng.ApplyTopology(*s2.Topology)
	vEng.ApplyTopology(*s2.Topology)

	for i := 4; i < 7; i++ {
		audioSrc.Emit(AudioFrame{
			TimestampUs: uint32(i * 20000),
			SampleRate:  StreamAudioSampleRate,
			Channels:    StreamAudioChannels,
			PCM:         generateStereoSine48k(520, 780, 14000, i*StreamAudioFrameSamplesPerCh, StreamAudioFrameSamplesPerCh),
		})
		time.Sleep(10 * time.Millisecond)
	}

	// Wait briefly for pacer + UDP delivery.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := viewerAudioCnt
		mu.Unlock()
		if n >= 7 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	mu.Lock()
	gotCodecs := append([]protocol.StreamAudioCodec(nil), wireCodecs...)
	gotLens := append([]int(nil), wireLens...)
	gotRx := viewerAudioCnt
	mu.Unlock()

	if len(gotCodecs) < 7 {
		t.Fatalf("expected >=7 transmitted audio packets, got %d", len(gotCodecs))
	}
	var opusCount, adpcmCount int
	for i, c := range gotCodecs {
		switch c {
		case protocol.StreamAudioCodecOpus:
			opusCount++
			if gotLens[i] >= 600 {
				t.Fatalf("Opus packet %d unexpectedly large: %d bytes", i, gotLens[i])
			}
		case protocol.StreamAudioCodecADPCM:
			adpcmCount++
			if gotLens[i] != streamAudioADPCMHeaderSize+StreamAudioFrameSamplesPerCh-1 {
				t.Fatalf("ADPCM packet %d len = %d, want 968", i, gotLens[i])
			}
		}
	}
	if opusCount < 4 || adpcmCount < 3 {
		t.Fatalf("expected >=4 Opus and >=3 ADPCM packets across live switch, got opus=%d adpcm=%d", opusCount, adpcmCount)
	}
	if gotRx < 7 {
		t.Fatalf("expected viewer to decode >=7 stereo PCM frames across Opus->ADPCM switch, got %d", gotRx)
	}
}

type audioSpyPacketConn struct {
	PacketConn
	onWrite func([]byte)
}

func (s *audioSpyPacketConn) WriteToUDP(p []byte, addr *net.UDPAddr) (int, error) {
	if s.onWrite != nil {
		s.onWrite(p)
	}
	return s.PacketConn.WriteToUDP(p, addr)
}

func TestFrameReceiver_CrossCodecOutOfOrderRejected(t *testing.T) {
	enc, err := NewStereoOpusCodec(StreamAudioOpusBitrateKbps)
	if err != nil {
		t.Fatalf("NewStereoOpusCodec: %v", err)
	}
	defer enc.Close()
	adpcm := NewStereoADPCMCodec()

	var (
		mu        sync.Mutex
		delivered []DecodedAudio
	)
	rx := NewFrameReceiver(ReceiverConfig{
		LocalPeerID:  2,
		StreamID:     "ooo-cross-codec",
		ParentPeerID: 1,
		HopDepth:     1,
		OnAudio: func(a DecodedAudio) {
			mu.Lock()
			delivered = append(delivered, a)
			mu.Unlock()
		},
	})
	defer rx.Close()

	streamHash := HashStreamID("ooo-cross-codec")
	now := time.Now()
	const frameDurUs = uint32(20000)

	pcm := generateStereoSine48k(440, 660, 14000, 0, StreamAudioFrameSamplesPerCh)
	opusPkt := enc.Encode(pcm)
	adpcmPkt := adpcm.Encode(pcm)

	send := func(seq uint32, codec protocol.StreamAudioCodec, payload []byte) {
		rx.OnPacket(PacketHeader{
			SubType:     PacketAudio,
			Flags:       MakeAudioHeaderFlags(codec),
			StreamHash:  streamHash,
			Seq:         seq,
			TimestampUs: seq * frameDurUs,
			FragIdx:     0,
			FragCnt:     1,
			PayloadLen:  uint16(len(payload)),
		}, payload, now)
	}

	// Deliver ADPCM seq=10, then an older out-of-order Opus seq=8 -> must be rejected!
	send(10, protocol.StreamAudioCodecADPCM, adpcmPkt)
	send(8, protocol.StreamAudioCodecOpus, opusPkt)
	// Deliver Opus seq=12 (jump across codec switch -> should NOT generate bogus PLC/FEC for seq=11).
	send(12, protocol.StreamAudioCodecOpus, opusPkt)
	// Deliver an older out-of-order ADPCM seq=11 -> must also be rejected!
	send(11, protocol.StreamAudioCodecADPCM, adpcmPkt)

	mu.Lock()
	got := append([]DecodedAudio(nil), delivered...)
	mu.Unlock()

	if len(got) != 2 {
		t.Fatalf("expected exactly 2 audio frames (seq=10 ADPCM, seq=12 Opus), got %d", len(got))
	}
	if got[0].TimestampUs != 10*frameDurUs || got[1].TimestampUs != 12*frameDurUs {
		t.Fatalf("unexpected timestamps: got [%d, %d], want [%d, %d]", got[0].TimestampUs, got[1].TimestampUs, 10*frameDurUs, 12*frameDurUs)
	}
}

func TestEngine_PostDetachAudioCallbackLeaksZeroOpusEncoder(t *testing.T) {
	audioSrc := &fakePCMAudioSource{ready: make(chan struct{})}
	bConn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 0})
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	bPort := uint16(bConn.LocalAddr().(*net.UDPAddr).Port)

	eng, err := NewEngine(EngineConfig{
		LocalPeerID:    1,
		LocalRole:      protocol.RoleHost,
		LocalVirtualIP: "127.0.0.1",
		PacketConn:     bConn,
		SourceFactory: func(req protocol.StreamStartRequest, target ABRTarget) FrameSource {
			return NewSyntheticSource(req.Title, target)
		},
		AudioFactory: func(req protocol.StreamStartRequest) AudioSource {
			return audioSrc
		},
	})
	if err != nil {
		_ = bConn.Close()
		t.Fatalf("NewEngine: %v", err)
	}
	defer eng.Close()

	streamInfo := &protocol.StreamInfo{
		StreamID:       "detach-leak-test",
		StreamerPeerID: 1,
		StreamerIP:     "127.0.0.1",
		StreamPort:     bPort,
		Codec:          protocol.StreamCodecSynthetic,
		Width:          640,
		Height:         360,
		FPS:            15,
		BitrateKbps:    1500,
		AudioEnabled:   true,
		AudioCodec:     protocol.StreamAudioCodecOpus,
	}
	eng.ApplyStreamSync(protocol.StreamSyncEvent{
		RoomCode: "R",
		Active:   true,
		Stream:   streamInfo,
		Topology: &protocol.StreamTopologyEvent{
			RoomCode:             "R",
			StreamID:             "detach-leak-test",
			Version:              1,
			Active:               true,
			NegotiatedCodec:      protocol.StreamCodecSynthetic,
			NegotiatedAudioCodec: protocol.StreamAudioCodecOpus,
			Nodes: []protocol.StreamTreeEdge{
				{PeerID: 1, Depth: 0, VirtualIP: "127.0.0.1", StreamPort: bPort},
			},
		},
	})

	select {
	case <-audioSrc.ready:
	case <-time.After(2 * time.Second):
		t.Fatal("audio source never started")
	}

	// Stop the stream (detaches broadcaster), then fire a late OS audio callback.
	eng.ApplyStreamSync(protocol.StreamSyncEvent{RoomCode: "R", Active: false})

	pcm := generateStereoSine48k(440, 660, 12000, 0, StreamAudioFrameSamplesPerCh)
	audioSrc.Emit(AudioFrame{PCM: pcm, TimestampUs: 20000})

	eng.broadcasterAudioMu.Lock()
	leakedEnc := eng.broadcasterAudioOpus
	active := eng.broadcasterAudioActive
	eng.broadcasterAudioMu.Unlock()
	if active || leakedEnc != nil {
		t.Fatalf("expected post-detach audio callback to leave broadcasterAudioOpus=nil, active=%v enc=%v", active, leakedEnc)
	}
}

func TestCutThroughRelay_DropsOpusAudioWhenDowngradedToADPCM(t *testing.T) {
	var (
		mu   sync.Mutex
		sent [][]byte
	)
	pacer := NewInterleavedPacer(func(_ uint64, _ *net.UDPAddr, pkt []byte) error {
		cp := append([]byte(nil), pkt...)
		mu.Lock()
		sent = append(sent, cp)
		mu.Unlock()
		return nil
	}, 2*time.Millisecond, 3000)
	pacer.Start()
	defer pacer.Stop()

	childAddr := &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 49999}
	relay := NewCutThroughRelay(pacer, nil, nil, nil)
	relay.SetChildren([]PacerChild{{PeerID: 3, Addr: childAddr}})
	relay.SetNegotiatedAudioCodec(protocol.StreamAudioCodecADPCM)

	now := time.Now()
	var buf [MaxPacketSize]byte

	// Opus audio packet must be dropped while negotiated audio codec is ADPCM.
	opusHdr := PacketHeader{
		SubType:     PacketAudio,
		Flags:       MakeAudioHeaderFlags(protocol.StreamAudioCodecOpus),
		StreamHash:  1234,
		Seq:         1,
		TimestampUs: 20000,
		FragIdx:     0,
		FragCnt:     1,
		PayloadLen:  4,
	}
	opusRaw, _ := EncodePacket(buf[:0], opusHdr, []byte{1, 2, 3, 4})
	relay.OnMediaPacket(opusHdr, opusRaw, now)

	// ADPCM audio packet must be forwarded.
	adpcmHdr := PacketHeader{
		SubType:     PacketAudio,
		Flags:       MakeAudioHeaderFlags(protocol.StreamAudioCodecADPCM),
		StreamHash:  1234,
		Seq:         2,
		TimestampUs: 40000,
		FragIdx:     0,
		FragCnt:     1,
		PayloadLen:  4,
	}
	adpcmRaw, _ := EncodePacket(buf[:0], adpcmHdr, []byte{5, 6, 7, 8})
	relay.OnMediaPacket(adpcmHdr, adpcmRaw, now)

	time.Sleep(25 * time.Millisecond)

	mu.Lock()
	got := append([][]byte(nil), sent...)
	mu.Unlock()

	if len(got) != 1 {
		t.Fatalf("expected only 1 forwarded packet (ADPCM), got %d", len(got))
	}
	hdr, _, err := DecodePacket(got[0])
	if err != nil || hdr.AudioCodec() != protocol.StreamAudioCodecADPCM {
		t.Fatalf("expected forwarded packet to be ADPCM, got hdr=%+v err=%v", hdr, err)
	}
}
