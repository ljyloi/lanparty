//go:build darwin && cgo

package stream

/*
#cgo darwin CFLAGS: -fobjc-arc
#cgo darwin LDFLAGS: -framework Foundation -framework CoreGraphics -framework CoreMedia -framework CoreVideo -framework VideoToolbox -framework CoreAudio -framework ScreenCaptureKit
#include "capture_darwin.h"
#include <stdlib.h>
*/
import "C"

import (
	"context"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

var (
	darwinSessionMu   sync.RWMutex
	darwinSessionNext atomic.Uint64
	darwinSessions    = make(map[uint64]*darwinVideoSource)
)

// ListCaptureTargets enumerates macOS displays, visible application/game windows, and the Stage-1 test source.
func ListCaptureTargets() []CaptureTarget {
	const maxTargets = 96
	raw := make([]C.lp_darwin_target_t, maxTargets)
	n := int(C.lp_darwin_list_targets(&raw[0], C.int(maxTargets)))

	var monitors []CaptureTarget
	var windows []CaptureTarget
	for i := 0; i < n; i++ {
		item := raw[i]
		tgt := CaptureTarget{
			ID:          C.GoString(&item.id[0]),
			Kind:        C.GoString(&item.kind[0]),
			Title:       C.GoString(&item.title[0]),
			ProcessName: C.GoString(&item.process_name[0]),
			PID:         uint32(item.pid),
			Width:       int(item.width),
			Height:      int(item.height),
			IsPrimary:   item.is_primary != 0,
		}
		if tgt.Kind == "monitor" {
			monitors = append(monitors, tgt)
		} else {
			windows = append(windows, tgt)
		}
	}

	sort.Slice(monitors, func(i, j int) bool {
		if monitors[i].IsPrimary != monitors[j].IsPrimary {
			return monitors[i].IsPrimary
		}
		return monitors[i].ID < monitors[j].ID
	})

	out := make([]CaptureTarget, 0, len(monitors)+len(windows)+1)
	out = append(out, monitors...)
	out = append(out, windows...)
	out = append(out, SyntheticCaptureTarget())
	return out
}

// DetectPlatformCapabilities probes macOS ScreenCaptureKit and Apple VideoToolbox HEVC/H.264 support.
func DetectPlatformCapabilities() PlatformCapabilities {
	var caps C.lp_darwin_caps_t
	C.lp_darwin_probe_caps(&caps)

	codecs := make([]protocol.StreamCodec, 0, 3)
	if caps.has_sck != 0 {
		if caps.has_hevc_hw != 0 {
			codecs = append(codecs, protocol.StreamCodecHEVC)
		}
		codecs = append(codecs, protocol.StreamCodecH264)
	}
	codecs = append(codecs, protocol.StreamCodecSynthetic)

	label := C.GoString(&caps.encoder_label[0])
	if label == "" {
		if caps.has_sck != 0 {
			label = "Apple VideoToolbox 硬件编码 · H.264"
		} else {
			label = "需要 macOS 12.3+（ScreenCaptureKit）以启用原生画面采集"
		}
	}

	return PlatformCapabilities{
		OS:                   runtime.GOOS,
		NativeCapture:        caps.has_sck != 0,
		ProcessAudioLoopback: caps.has_sck_audio != 0,
		HardwareEncoders:     codecs,
		EncoderLabel:         label,
	}
}

// NewPlatformSources instantiates macOS ScreenCaptureKit + VideoToolbox video and optional echo-free game audio capture.
func NewPlatformSources(req protocol.StreamStartRequest, target ABRTarget) (FrameSource, AudioSource) {
	if req.SourceID == "" || req.SourceID == "synthetic" || req.Codec == protocol.StreamCodecSynthetic {
		return NewSyntheticSource(req.Title, target), nil
	}
	vid := newDarwinVideoSource(req, target)
	var aud AudioSource
	if req.AudioEnabled {
		aud = &darwinAudioBridge{parent: vid}
	}
	return vid, aud
}

func darwinCodecID(codec protocol.StreamCodec) C.int {
	if codec == protocol.StreamCodecHEVC {
		return 2
	}
	return 1
}

func protocolCodecFromDarwinID(id int) protocol.StreamCodec {
	if id == 2 {
		return protocol.StreamCodecHEVC
	}
	return protocol.StreamCodecH264
}

type darwinVideoSource struct {
	sessionID    uint64
	sourceID     string
	sourceKind   string
	sourcePID    uint32
	title        string
	audioEnabled bool

	// cOpMu serializes C session update/keyframe calls and prevents lp_darwin_session_stop from freeing cSession while in flight.
	cOpMu    sync.Mutex
	mu       sync.Mutex
	codec    protocol.StreamCodec
	target   ABRTarget
	cSession *C.lp_darwin_session_t
	onFrame  func(EncodedFrame)
	onAudio  func(AudioFrame)
	frameSeq atomic.Uint32
	closed   bool
	stopCtx  func() bool
	fallback *SyntheticSource
	fbCancel context.CancelFunc
	audioMu  sync.Mutex
	adpcm    *StereoADPCMCodec
	audioBuf []int16
}

func newDarwinVideoSource(req protocol.StreamStartRequest, target ABRTarget) *darwinVideoSource {
	codec := req.Codec
	if codec != protocol.StreamCodecHEVC {
		codec = protocol.StreamCodecH264
	}
	return &darwinVideoSource{
		sessionID:    darwinSessionNext.Add(1),
		sourceID:     req.SourceID,
		sourceKind:   req.SourceKind,
		sourcePID:    req.SourcePID,
		title:        req.Title,
		audioEnabled: req.AudioEnabled,
		codec:        codec,
		target:       target,
		adpcm:        NewStereoADPCMCodec(),
		audioBuf:     make([]int16, 0, StreamAudioFrameSamplesPerCh*StreamAudioChannels*4),
	}
}

func (s *darwinVideoSource) Start(ctx context.Context, onFrame func(EncodedFrame)) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.onFrame = onFrame
	w, h, fps, br := normalizeDarwinParams(s.target)
	codecID := darwinCodecID(s.codec)
	capAudio := C.int(0)
	if s.audioEnabled {
		capAudio = 1
	}
	s.mu.Unlock()

	darwinSessionMu.Lock()
	darwinSessions[s.sessionID] = s
	darwinSessionMu.Unlock()

	cSrcID := C.CString(s.sourceID)
	cSrcKind := C.CString(s.sourceKind)
	defer C.free(unsafe.Pointer(cSrcID))
	defer C.free(unsafe.Pointer(cSrcKind))

	cs := C.lp_darwin_session_start(
		C.uint64_t(s.sessionID),
		cSrcID,
		cSrcKind,
		C.uint32_t(s.sourcePID),
		codecID,
		C.int(w),
		C.int(h),
		C.int(fps),
		C.int(br),
		capAudio,
	)
	if cs == nil {
		// Fall back cleanly to SyntheticSource (e.g. Screen Recording permission denied or target window closed).
		darwinSessionMu.Lock()
		delete(darwinSessions, s.sessionID)
		darwinSessionMu.Unlock()

		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return nil
		}
		fbCtx, fbCancel := context.WithCancel(ctx)
		fb := NewSyntheticSource(s.title, s.target)
		s.fallback = fb
		s.fbCancel = fbCancel
		err := fb.Start(fbCtx, onFrame)
		s.mu.Unlock()
		return err
	}

	s.cOpMu.Lock()
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		s.cOpMu.Unlock()
		darwinSessionMu.Lock()
		delete(darwinSessions, s.sessionID)
		darwinSessionMu.Unlock()
		C.lp_darwin_session_stop(cs)
		return nil
	}
	s.cSession = cs
	s.stopCtx = context.AfterFunc(ctx, s.Close)
	s.mu.Unlock()
	s.cOpMu.Unlock()

	return nil
}

func (s *darwinVideoSource) SetTarget(t ABRTarget) {
	s.cOpMu.Lock()
	defer s.cOpMu.Unlock()

	s.mu.Lock()
	s.target = t
	cs := s.cSession
	codec := s.codec
	fb := s.fallback
	s.mu.Unlock()

	if fb != nil {
		fb.SetTarget(t)
		return
	}
	if cs != nil {
		w, h, fps, br := normalizeDarwinParams(t)
		C.lp_darwin_session_update(cs, darwinCodecID(codec), C.int(w), C.int(h), C.int(fps), C.int(br))
	}
}

func (s *darwinVideoSource) SetCodec(codec protocol.StreamCodec) {
	if codec == "" || codec == protocol.StreamCodecSynthetic {
		return
	}
	// VideoToolbox on macOS currently accelerates HEVC and H.264; map unsupported codecs to H.264.
	if codec != protocol.StreamCodecHEVC {
		codec = protocol.StreamCodecH264
	}
	s.cOpMu.Lock()
	defer s.cOpMu.Unlock()

	s.mu.Lock()
	if s.codec == codec {
		s.mu.Unlock()
		return
	}
	s.codec = codec
	cs := s.cSession
	t := s.target
	s.mu.Unlock()

	if cs != nil {
		w, h, fps, br := normalizeDarwinParams(t)
		C.lp_darwin_session_update(cs, darwinCodecID(codec), C.int(w), C.int(h), C.int(fps), C.int(br))
	}
}

func (s *darwinVideoSource) RequestKeyframe() {
	s.cOpMu.Lock()
	defer s.cOpMu.Unlock()

	s.mu.Lock()
	cs := s.cSession
	fb := s.fallback
	s.mu.Unlock()

	if fb != nil {
		fb.RequestKeyframe()
		return
	}
	if cs != nil {
		C.lp_darwin_session_force_keyframe(cs)
	}
}

func (s *darwinVideoSource) Close() {
	// Wait for any in-flight C update/keyframe calls to finish before invalidating and freeing cSession.
	s.cOpMu.Lock()
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		s.cOpMu.Unlock()
		return
	}
	s.closed = true
	cs := s.cSession
	s.cSession = nil
	fb := s.fallback
	s.fallback = nil
	fbCancel := s.fbCancel
	s.fbCancel = nil
	stopCtx := s.stopCtx
	s.stopCtx = nil
	s.onFrame = nil
	s.onAudio = nil
	s.mu.Unlock()
	s.cOpMu.Unlock()

	if stopCtx != nil {
		stopCtx()
	}

	darwinSessionMu.Lock()
	delete(darwinSessions, s.sessionID)
	darwinSessionMu.Unlock()

	if fbCancel != nil {
		fbCancel()
	}
	if fb != nil {
		fb.Close()
	}
	if cs != nil {
		C.lp_darwin_session_stop(cs)
	}
}

type darwinAudioBridge struct {
	parent *darwinVideoSource
}

func (b *darwinAudioBridge) Start(_ context.Context, onFrame func(AudioFrame)) error {
	if b.parent == nil {
		return nil
	}
	b.parent.mu.Lock()
	if !b.parent.closed {
		b.parent.onAudio = onFrame
	}
	b.parent.mu.Unlock()
	return nil
}

func (b *darwinAudioBridge) Close() {
	if b.parent == nil {
		return
	}
	b.parent.mu.Lock()
	b.parent.onAudio = nil
	b.parent.mu.Unlock()
}

//export lpDarwinOnVideoFrame
func lpDarwinOnVideoFrame(
	sessionID C.uint64_t,
	codecID C.int,
	isKey C.int,
	tsUs C.uint32_t,
	width C.int,
	height C.int,
	data *C.uint8_t,
	dataLen C.int,
) {
	if data == nil || dataLen <= 0 {
		return
	}
	darwinSessionMu.RLock()
	s := darwinSessions[uint64(sessionID)]
	darwinSessionMu.RUnlock()
	if s == nil {
		return
	}

	s.mu.Lock()
	onFrame := s.onFrame
	closed := s.closed
	s.mu.Unlock()
	if closed || onFrame == nil {
		return
	}

	payload := C.GoBytes(unsafe.Pointer(data), dataLen)
	onFrame(EncodedFrame{
		FrameID:     s.frameSeq.Add(1),
		Codec:       protocolCodecFromDarwinID(int(codecID)),
		IsKeyframe:  isKey != 0,
		TimestampUs: uint32(tsUs),
		Width:       int(width),
		Height:      int(height),
		Payload:     payload,
	})
}

//export lpDarwinOnAudioPCM
func lpDarwinOnAudioPCM(
	sessionID C.uint64_t,
	sampleRate C.int,
	channels C.int,
	tsUs C.uint32_t,
	interleaved *C.float,
	frameCount C.int,
) {
	if interleaved == nil || frameCount <= 0 || sampleRate <= 0 || channels <= 0 {
		return
	}
	darwinSessionMu.RLock()
	s := darwinSessions[uint64(sessionID)]
	darwinSessionMu.RUnlock()
	if s == nil {
		return
	}

	s.mu.Lock()
	onAudio := s.onAudio
	closed := s.closed
	s.mu.Unlock()
	if closed || onAudio == nil {
		return
	}

	totalFloats := int(frameCount) * int(channels)
	floats := unsafe.Slice((*float32)(unsafe.Pointer(interleaved)), totalFloats)
	pcm16 := ResampleFloat32ToStereo48kPCM16(floats, int(sampleRate), int(channels))
	if len(pcm16) == 0 {
		return
	}

	frameSamples := StreamAudioFrameSamplesPerCh * StreamAudioChannels
	const frameDurUs = uint32(StreamAudioFrameSamplesPerCh * 1_000_000 / StreamAudioSampleRate)
	s.audioMu.Lock()
	s.audioBuf = append(s.audioBuf, pcm16...)
	var outFrames []AudioFrame
	baseTs := uint32(tsUs)
	for len(s.audioBuf) >= frameSamples {
		encoded := s.adpcm.Encode(s.audioBuf[:frameSamples])
		if len(encoded) > 0 {
			outFrames = append(outFrames, AudioFrame{
				TimestampUs: baseTs + uint32(len(outFrames))*frameDurUs,
				SampleRate:  StreamAudioSampleRate,
				Channels:    StreamAudioChannels,
				Payload:     encoded,
			})
		}
		rem := copy(s.audioBuf, s.audioBuf[frameSamples:])
		s.audioBuf = s.audioBuf[:rem]
	}
	s.audioMu.Unlock()

	for _, af := range outFrames {
		onAudio(af)
	}
}

func normalizeDarwinParams(t ABRTarget) (w, h, fps, bitrateKbps int) {
	w = t.Width & ^1
	h = t.Height & ^1
	if w < 320 || h < 180 {
		w, h = 1280, 720
	}
	fps = t.FPS
	if fps < 10 {
		fps = 15
	} else if fps > 60 {
		fps = 60
	}
	bitrateKbps = t.BitrateKbps
	if bitrateKbps < 400 {
		bitrateKbps = 2500
	}
	return w, h, fps, bitrateKbps
}
