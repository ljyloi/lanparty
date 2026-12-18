package stream

import (
	"bytes"
	"context"
	"encoding/binary"
	"sync"
	"testing"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestHEVCParamCachePrependsVPSSPSPPSOnIRAP(t *testing.T) {
	var cache HEVCParamCache

	// HEVC NALU header: nal_unit_type is bits [6:1] of byte 0 ((type << 1) & 0x7E).
	vps := []byte{32 << 1, 0x01, 0xAA, 0xBB}
	sps := []byte{33 << 1, 0x01, 0xCC, 0xDD, 0xEE}
	pps := []byte{34 << 1, 0x01, 0xFF}
	idr := []byte{19 << 1, 0x01, 0x11, 0x22, 0x33}   // IDR_W_RADL
	idrNLP := []byte{20 << 1, 0x01, 0x44, 0x55}      // IDR_N_LP
	cra := []byte{21 << 1, 0x01, 0x66, 0x77}         // CRA_NUT
	trailR := []byte{1 << 1, 0x01, 0x88, 0x99, 0xAA} // TRAIL_R (P-frame)

	sc4 := []byte{0, 0, 0, 1}
	sc3 := []byte{0, 0, 1}

	// 1) Initial AU carrying VPS (3-byte start code), SPS, PPS, and IDR_W_RADL.
	initAU := bytes.Join([][]byte{sc3, vps, sc4, sps, sc4, pps, sc4, idr}, nil)
	norm, isKey := cache.ProcessAccessUnit(initAU)
	if !isKey {
		t.Fatalf("expected initial IDR_W_RADL access unit to be detected as keyframe")
	}
	if !bytes.Equal(norm, initAU) {
		t.Fatalf("expected AU already carrying VPS+SPS+PPS not to be duplicated")
	}

	// 2) Inter-frame (TRAIL_R) should pass through unchanged with isKey=false.
	pFrame := append(append([]byte(nil), sc4...), trailR...)
	normP, isKeyP := cache.ProcessAccessUnit(pFrame)
	if isKeyP {
		t.Fatalf("expected TRAIL_R P-frame not to be marked as keyframe")
	}
	if !bytes.Equal(normP, pFrame) {
		t.Fatalf("expected P-frame bytes unchanged")
	}

	// 3) Bare IRAP keyframes (IDR_N_LP and CRA_NUT) must have cached VPS+SPS+PPS prepended.
	for name, irap := range map[string][]byte{"IDR_N_LP": idrNLP, "CRA_NUT": cra} {
		bare := append(append([]byte(nil), sc4...), irap...)
		got, key := cache.ProcessAccessUnit(bare)
		if !key {
			t.Fatalf("%s: expected isKey=true", name)
		}
		nalus := splitAnnexBNALUs(got)
		if len(nalus) != 4 {
			t.Fatalf("%s: expected 4 NALUs (VPS+SPS+PPS+IRAP), got %d", name, len(nalus))
		}
		if (nalus[0][0]>>1)&0x3F != 32 || (nalus[1][0]>>1)&0x3F != 33 || (nalus[2][0]>>1)&0x3F != 34 {
			t.Fatalf("%s: expected prepended VPS/SPS/PPS, got types %d/%d/%d",
				name, (nalus[0][0]>>1)&0x3F, (nalus[1][0]>>1)&0x3F, (nalus[2][0]>>1)&0x3F)
		}
		if !bytes.Equal(nalus[3], irap) {
			t.Fatalf("%s: IRAP payload mismatch", name)
		}
	}
}

func TestConvertLengthPrefixedToAnnexB(t *testing.T) {
	sps := []byte{0x67, 0x42, 0xE0, 0x1F}
	pps := []byte{0x68, 0xCE, 0x38, 0x80}
	nal1 := []byte{0x65, 0x88, 0x84, 0x21, 0xA0}
	nal2 := []byte{0x06, 0x05, 0x01, 0x02}

	var avcc bytes.Buffer
	_ = binary.Write(&avcc, binary.BigEndian, uint32(len(nal1)))
	avcc.Write(nal1)
	_ = binary.Write(&avcc, binary.BigEndian, uint32(len(nal2)))
	avcc.Write(nal2)

	annexB := ConvertLengthPrefixedToAnnexB(avcc.Bytes(), 4, [][]byte{sps, pps})
	nalus := splitAnnexBNALUs(annexB)
	if len(nalus) != 4 {
		t.Fatalf("expected 4 NALUs (SPS, PPS, nal1, nal2), got %d", len(nalus))
	}
	if !bytes.Equal(nalus[0], sps) || !bytes.Equal(nalus[1], pps) || !bytes.Equal(nalus[2], nal1) || !bytes.Equal(nalus[3], nal2) {
		t.Fatalf("converted Annex-B NALUs mismatch")
	}

	// Verify 2-byte length prefixes and graceful stop on truncated trailing NALU.
	var len2 bytes.Buffer
	_ = binary.Write(&len2, binary.BigEndian, uint16(len(nal1)))
	len2.Write(nal1)
	_ = binary.Write(&len2, binary.BigEndian, uint16(999)) // truncated
	len2.Write([]byte{0x01, 0x02})

	annexB2 := ConvertLengthPrefixedToAnnexB(len2.Bytes(), 2, nil)
	nalus2 := splitAnnexBNALUs(annexB2)
	if len(nalus2) != 1 || !bytes.Equal(nalus2[0], nal1) {
		t.Fatalf("expected 1 valid NALU from truncated 2-byte stream, got %d", len(nalus2))
	}
}

func TestIsAV1Keyframe(t *testing.T) {
	// Helper to encode a single OBU with has_size_field=1.
	makeOBU := func(obuType byte, hasExt bool, payload []byte) []byte {
		hdr := (obuType << 3) | 0x02 // obu_has_size_field = 1
		if hasExt {
			hdr |= 0x04
		}
		var out []byte
		out = append(out, hdr)
		if hasExt {
			out = append(out, 0x00)
		}
		// LEB128 encode payload length.
		n := uint64(len(payload))
		for {
			b := byte(n & 0x7F)
			n >>= 7
			if n != 0 {
				b |= 0x80
			}
			out = append(out, b)
			if n == 0 {
				break
			}
		}
		out = append(out, payload...)
		return out
	}

	// Keyframe TU: OBU_TEMPORAL_DELIMITER (2) + OBU_SEQUENCE_HEADER (1) + OBU_FRAME (6)
	var keyTU []byte
	keyTU = append(keyTU, makeOBU(2, false, nil)...)
	keyTU = append(keyTU, makeOBU(1, false, []byte{0x08, 0x00, 0x00, 0x00, 0x42})...)
	keyTU = append(keyTU, makeOBU(6, false, make([]byte, 200))...) // multi-byte LEB128 length (>127)
	if !IsAV1Keyframe(keyTU) {
		t.Fatalf("expected AV1 temporal unit with OBU_SEQUENCE_HEADER to be detected as keyframe")
	}

	// Inter-frame TU: OBU_TEMPORAL_DELIMITER (2) + OBU_PADDING (15, with ext) + OBU_FRAME (6)
	var interTU []byte
	interTU = append(interTU, makeOBU(2, false, nil)...)
	interTU = append(interTU, makeOBU(15, true, make([]byte, 140))...)
	interTU = append(interTU, makeOBU(6, false, []byte{0x10, 0x20, 0x30})...)
	if IsAV1Keyframe(interTU) {
		t.Fatalf("expected AV1 inter-frame without OBU_SEQUENCE_HEADER not to be marked as keyframe")
	}

	// Corrupted forbidden bit (bit 7 = 1) must safely return false.
	if IsAV1Keyframe([]byte{0x88, 0x01, 0x00}) {
		t.Fatalf("expected OBU with forbidden bit set to return false")
	}
}

type mockSwitchableSource struct {
	mu          sync.Mutex
	codec       protocol.StreamCodec
	codecLog    []protocol.StreamCodec
	keyRequests int
	closed      bool
	stopCh      chan struct{}
}

func (m *mockSwitchableSource) Start(ctx context.Context, onFrame func(EncodedFrame)) error {
	m.stopCh = make(chan struct{})
	go func() {
		ticker := time.NewTicker(40 * time.Millisecond)
		defer ticker.Stop()
		var id uint32
		for {
			select {
			case <-ctx.Done():
				return
			case <-m.stopCh:
				return
			case <-ticker.C:
				id++
				m.mu.Lock()
				c := m.codec
				m.mu.Unlock()
				onFrame(EncodedFrame{
					Codec:       c,
					FrameID:     id,
					TimestampUs: uint32(time.Now().UnixMicro()),
					IsKeyframe:  id%5 == 1,
					Width:       1280,
					Height:      720,
					Payload:     []byte{0, 0, 0, 1, 0x65, 0x01, 0x02},
				})
			}
		}
	}()
	return nil
}

func (m *mockSwitchableSource) SetTarget(_ ABRTarget) {}

func (m *mockSwitchableSource) RequestKeyframe() {
	m.mu.Lock()
	m.keyRequests++
	m.mu.Unlock()
}

func (m *mockSwitchableSource) SetCodec(codec protocol.StreamCodec) {
	m.mu.Lock()
	m.codec = codec
	m.codecLog = append(m.codecLog, codec)
	m.mu.Unlock()
}

func (m *mockSwitchableSource) Close() {
	m.mu.Lock()
	if !m.closed {
		m.closed = true
		if m.stopCh != nil {
			close(m.stopCh)
		}
	}
	m.mu.Unlock()
}

func TestEngineDynamicCodecHotSwitch(t *testing.T) {
	eng, err := NewEngine(EngineConfig{
		LocalPeerID:      1,
		LocalVirtualIP:   "127.0.0.1",
		ListenPort:       0,
		AllowRelay:       true,
		UploadBudgetMbps: 12,
	})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	defer eng.Close()

	mockSrc := &mockSwitchableSource{codec: protocol.StreamCodecAV1}

	// Start broadcasting first, then swap in our mock CodecSwitchableSource to test live topology hot-switches.
	info := &protocol.StreamInfo{
		StreamID:       "hot-switch-1",
		StreamerPeerID: 1,
		StreamerName:   "Host",
		StreamerIP:     "127.0.0.1",
		StreamPort:     eng.LocalPort(),
		Codec:          protocol.StreamCodecAV1,
		Width:          1280,
		Height:         720,
		FPS:            30,
		BitrateKbps:    3000,
	}
	makeSync := func(ver uint64, codec protocol.StreamCodec) protocol.StreamSyncEvent {
		return protocol.StreamSyncEvent{
			RoomCode: "CODEC",
			Active:   true,
			Stream:   info,
			Topology: &protocol.StreamTopologyEvent{
				RoomCode:        "CODEC",
				StreamID:        info.StreamID,
				Version:         ver,
				Active:          true,
				NegotiatedCodec: codec,
				Nodes: []protocol.StreamTreeEdge{
					{
						PeerID:     1,
						PlayerName: "Host",
						VirtualIP:  "127.0.0.1",
						StreamPort: eng.LocalPort(),
						Depth:      0,
					},
				},
			},
		}
	}

	eng.ApplyStreamSync(makeSync(1, protocol.StreamCodecAV1))

	// Replace active source with mockSwitchableSource while broadcasting.
	eng.mu.Lock()
	oldSrc := eng.source
	eng.source = mockSrc
	eng.mu.Unlock()
	if oldSrc != nil {
		oldSrc.Close()
	}
	_ = mockSrc.Start(context.Background(), func(EncodedFrame) {})

	// Topology v2 negotiates down to HEVC (e.g. a viewer without AV1 joins).
	eng.ApplyStreamSync(makeSync(2, protocol.StreamCodecHEVC))
	if got := eng.Snapshot().Codec; got != protocol.StreamCodecHEVC {
		t.Fatalf("expected snapshot codec HEVC after topology v2, got %q", got)
	}

	// Topology v3 negotiates down to H.264 (e.g. an H.264-only viewer joins).
	eng.ApplyStreamSync(makeSync(3, protocol.StreamCodecH264))
	if got := eng.Snapshot().Codec; got != protocol.StreamCodecH264 {
		t.Fatalf("expected snapshot codec H.264 after topology v3, got %q", got)
	}

	// Topology v4 upgrades back to AV1 once all viewers support AV1.
	eng.ApplyStreamSync(makeSync(4, protocol.StreamCodecAV1))
	if got := eng.Snapshot().Codec; got != protocol.StreamCodecAV1 {
		t.Fatalf("expected snapshot codec AV1 after topology v4, got %q", got)
	}

	mockSrc.mu.Lock()
	logCopy := append([]protocol.StreamCodec(nil), mockSrc.codecLog...)
	mockSrc.mu.Unlock()

	want := []protocol.StreamCodec{protocol.StreamCodecHEVC, protocol.StreamCodecH264, protocol.StreamCodecAV1}
	if len(logCopy) != len(want) {
		t.Fatalf("expected SetCodec sequence %v, got %v", want, logCopy)
	}
	for i := range want {
		if logCopy[i] != want[i] {
			t.Fatalf("SetCodec[%d]: want %q, got %q (full: %v)", i, want[i], logCopy[i], logCopy)
		}
	}
}

func TestAV1ParamCacheInjectsSeqHeaderOnBareKeyframe(t *testing.T) {
	makeOBU := func(obuType byte, payload []byte) []byte {
		hdr := (obuType << 3) | 0x02 // obu_has_size_field = 1
		out := []byte{hdr}
		n := uint64(len(payload))
		for {
			b := byte(n & 0x7F)
			n >>= 7
			if n != 0 {
				b |= 0x80
			}
			out = append(out, b)
			if n == 0 {
				break
			}
		}
		return append(out, payload...)
	}

	var cache AV1ParamCache
	td := makeOBU(2, nil)                                // OBU_TEMPORAL_DELIMITER
	seqHdr := makeOBU(1, []byte{0x00, 0x00, 0x00, 0x42}) // seq_profile=0, reduced_still_picture_header=0
	keyFrame := makeOBU(6, []byte{0x00, 0xAA, 0xBB})     // show_existing_frame=0, frame_type=0 (KEY_FRAME)
	interFrame := makeOBU(6, []byte{0x20, 0xCC, 0xDD})   // show_existing_frame=0, frame_type=1 (INTER_FRAME)

	// Frame 0 carries Sequence Header -> cached and returned unchanged.
	frame0 := bytes.Join([][]byte{td, seqHdr, keyFrame}, nil)
	norm0, isKey0 := cache.ProcessAccessUnit(frame0, false)
	if !isKey0 || !bytes.Equal(norm0, frame0) {
		t.Fatalf("expected frame 0 to be keyframe and unchanged")
	}

	// Inter-frame passes through unchanged with isKey=false.
	pFrame := bytes.Join([][]byte{td, interFrame}, nil)
	normP, isKeyP := cache.ProcessAccessUnit(pFrame, false)
	if isKeyP || !bytes.Equal(normP, pFrame) {
		t.Fatalf("expected inter-frame to be non-keyframe and unchanged")
	}

	// Bare keyframe without inline Sequence Header -> detected via frame_type==0 and SeqHdr injected after TD!
	bareKey := bytes.Join([][]byte{td, keyFrame}, nil)
	normKey, isKey1 := cache.ProcessAccessUnit(bareKey, false)
	if !isKey1 {
		t.Fatalf("expected bare AV1 KEY_FRAME OBU to be detected as keyframe")
	}
	wantInjected := bytes.Join([][]byte{td, seqHdr, keyFrame}, nil)
	if !bytes.Equal(normKey, wantInjected) {
		t.Fatalf("expected cached Sequence Header injected after TD:\ngot:  %x\nwant: %x", normKey, wantInjected)
	}

	// CleanPoint hint also forces Sequence Header injection even if OBU payload is opaque.
	opaqueClean := bytes.Join([][]byte{td, interFrame}, nil)
	normCP, isKeyCP := cache.ProcessAccessUnit(opaqueClean, true)
	if !isKeyCP || !bytes.HasPrefix(normCP, append(append([]byte(nil), td...), seqHdr...)) {
		t.Fatalf("expected cleanPointHint=true to mark keyframe and inject cached Sequence Header")
	}
}

func TestHEVCParamCacheCanonicalOrderWhenPartialParams(t *testing.T) {
	var cache HEVCParamCache
	sc4 := []byte{0, 0, 0, 1}
	vps := []byte{32 << 1, 0x01, 0xAA}
	sps := []byte{33 << 1, 0x01, 0xBB}
	pps := []byte{34 << 1, 0x01, 0xCC}
	idr := []byte{19 << 1, 0x01, 0xDD}

	// Prime cache with full VPS+SPS+PPS+IDR.
	_, _ = cache.ProcessAccessUnit(bytes.Join([][]byte{sc4, vps, sc4, sps, sc4, pps, sc4, idr}, nil))

	// Partial IRAP containing SPS + IDR (missing VPS and PPS) must come out strictly VPS -> SPS -> PPS -> IDR.
	partial := bytes.Join([][]byte{sc4, sps, sc4, idr}, nil)
	got, isKey := cache.ProcessAccessUnit(partial)
	if !isKey {
		t.Fatalf("expected isKey=true")
	}
	nalus := splitAnnexBNALUs(got)
	if len(nalus) != 4 {
		t.Fatalf("expected 4 NALUs, got %d", len(nalus))
	}
	gotTypes := []byte{(nalus[0][0] >> 1) & 0x3F, (nalus[1][0] >> 1) & 0x3F, (nalus[2][0] >> 1) & 0x3F, (nalus[3][0] >> 1) & 0x3F}
	wantTypes := []byte{32, 33, 34, 19}
	if !bytes.Equal(gotTypes, wantTypes) {
		t.Fatalf("canonical order mismatch: got %v, want %v", gotTypes, wantTypes)
	}
}

type syncCallbackSource struct {
	mu      sync.Mutex
	codec   protocol.StreamCodec
	onFrame func(EncodedFrame)
}

func (s *syncCallbackSource) Start(_ context.Context, onFrame func(EncodedFrame)) error {
	s.mu.Lock()
	s.onFrame = onFrame
	c := s.codec
	s.mu.Unlock()
	// Synchronously invoke onFrame inside Start to prove Engine.mu is NOT held during Start.
	if onFrame != nil {
		onFrame(EncodedFrame{FrameID: 1, Codec: c, IsKeyframe: true, Payload: []byte{0, 0, 0, 1, 0x65}})
	}
	return nil
}

func (s *syncCallbackSource) SetTarget(_ ABRTarget) {
	s.mu.Lock()
	cb := s.onFrame
	c := s.codec
	s.mu.Unlock()
	// Synchronously invoke onFrame inside SetTarget (models VTCompressionSessionInvalidate waiting on callback).
	if cb != nil {
		cb(EncodedFrame{FrameID: 2, Codec: c, IsKeyframe: true, Payload: []byte{0, 0, 0, 1, 0x65}})
	}
}

func (s *syncCallbackSource) SetCodec(codec protocol.StreamCodec) {
	s.mu.Lock()
	s.codec = codec
	cb := s.onFrame
	s.mu.Unlock()
	if cb != nil {
		cb(EncodedFrame{FrameID: 3, Codec: codec, IsKeyframe: true, Payload: []byte{0, 0, 0, 1, 0x65}})
	}
}

func (s *syncCallbackSource) RequestKeyframe() {}
func (s *syncCallbackSource) Close()           {}

func TestEngineNoDeadlockOnReEntrantSourceCallback(t *testing.T) {
	syncSrc := &syncCallbackSource{codec: protocol.StreamCodecHEVC}
	eng, err := NewEngine(EngineConfig{
		LocalPeerID:      1,
		LocalVirtualIP:   "127.0.0.1",
		ListenPort:       0,
		AllowRelay:       true,
		UploadBudgetMbps: 12,
		SourceFactory: func(req protocol.StreamStartRequest, _ ABRTarget) FrameSource {
			syncSrc.codec = req.Codec
			return syncSrc
		},
	})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	defer eng.Close()

	done := make(chan struct{})
	go func() {
		defer close(done)
		info := &protocol.StreamInfo{
			StreamID: "reentrant-1", StreamerPeerID: 1, StreamerIP: "127.0.0.1",
			StreamPort: eng.LocalPort(), Codec: protocol.StreamCodecHEVC, Width: 1280, Height: 720, FPS: 30, BitrateKbps: 2500,
		}
		makeSync := func(ver uint64, c protocol.StreamCodec) protocol.StreamSyncEvent {
			return protocol.StreamSyncEvent{
				RoomCode: "DEAD", Active: true, Stream: info,
				Topology: &protocol.StreamTopologyEvent{
					RoomCode: "DEAD", StreamID: info.StreamID, Version: ver, Active: true, NegotiatedCodec: c,
					Nodes: []protocol.StreamTreeEdge{{PeerID: 1, VirtualIP: "127.0.0.1", StreamPort: eng.LocalPort(), Depth: 0}},
				},
			}
		}
		eng.ApplyStreamSync(makeSync(1, protocol.StreamCodecHEVC))
		eng.ApplyStreamSync(makeSync(2, protocol.StreamCodecH264))
		eng.SetPreferences(true, 8)
	}()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("deadlock detected when FrameSource synchronously invokes onFrame during Start/SetCodec/SetTarget")
	}

	if got := eng.Snapshot().Codec; got != protocol.StreamCodecH264 {
		t.Fatalf("expected actual codec H.264 after re-entrant hot-switch, got %q", got)
	}
}
