//go:build windows

package stream

import (
	"context"
	"runtime"
	"sync"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

// ListCaptureTargets enumerates physical displays, visible game/app windows, and the Stage-1 test source on Windows.
func ListCaptureTargets() []CaptureTarget {
	return enumWindowsCaptureTargets()
}

// DetectPlatformCapabilities probes Windows native capture and Media Foundation AV1/HEVC/H.264 encoder availability.
func DetectPlatformCapabilities() PlatformCapabilities {
	codecs, primaryName, isHW := probeWindowsVideoEncoders()
	label := primaryName
	if label == "" {
		label = "Windows Media Foundation H.264"
	} else if isHW {
		label = "硬件编码 · " + label
	} else {
		label = "系统编码 · " + label
	}
	return PlatformCapabilities{
		OS:                   runtime.GOOS,
		NativeCapture:        true,
		ProcessAudioLoopback: true,
		HardwareEncoders:     codecs,
		EncoderLabel:         label,
	}
}

// NewPlatformSources instantiates Windows native screen/window video capture (AV1/HEVC/H.264)
// and optional WASAPI game-audio capture.
func NewPlatformSources(req protocol.StreamStartRequest, target ABRTarget) (FrameSource, AudioSource) {
	if req.SourceID == "" || req.SourceID == "synthetic" || req.Codec == protocol.StreamCodecSynthetic {
		return NewSyntheticSource(req.Title, target), nil
	}

	videoSrc := newWinH264Source(req.SourceID, req.SourceKind, req.Title, req.Codec, target)
	var audioSrc AudioSource
	if req.AudioEnabled {
		audioSrc = newWinWASAPISource(req.SourcePID)
	}
	return videoSrc, audioSrc
}

// winH264Source implements FrameSource and CodecSwitchableSource on Windows using DXGI Output
// Duplication / PrintWindow + Media Foundation hardware AV1/HEVC/H.264 encoding, with transparent
// ABR bitrate/resolution adaptation and live codec hot-switching.
type winH264Source struct {
	sourceID   string
	sourceKind string
	title      string

	mu            sync.Mutex
	codec         protocol.StreamCodec
	target        ABRTarget
	forceKeyframe bool
	cancel        context.CancelFunc
	done          chan struct{}
	closed        bool
	fallback      *SyntheticSource
}

func newWinH264Source(sourceID, sourceKind, title string, initialCodec protocol.StreamCodec, initial ABRTarget) *winH264Source {
	if initialCodec == "" || initialCodec == protocol.StreamCodecSynthetic {
		initialCodec = protocol.StreamCodecH264
	}
	return &winH264Source{
		sourceID:   sourceID,
		sourceKind: sourceKind,
		title:      title,
		codec:      initialCodec,
		target:     initial,
	}
}

// SetCodec dynamically updates the target hardware video codec (AV1/HEVC/H.264) when server negotiation changes.
func (s *winH264Source) SetCodec(codec protocol.StreamCodec) {
	if codec == "" || codec == protocol.StreamCodecSynthetic {
		return
	}
	s.mu.Lock()
	if s.codec != codec {
		s.codec = codec
		s.forceKeyframe = true
	}
	s.mu.Unlock()
}

func (s *winH264Source) Start(ctx context.Context, onFrame func(EncodedFrame)) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	runCtx, cancel := context.WithCancel(ctx)
	s.cancel = cancel
	s.done = make(chan struct{})
	s.mu.Unlock()

	go s.runLoop(runCtx, onFrame)
	return nil
}

func (s *winH264Source) SetTarget(t ABRTarget) {
	s.mu.Lock()
	s.target = t
	fb := s.fallback
	s.mu.Unlock()
	if fb != nil {
		fb.SetTarget(t)
	}
}

func (s *winH264Source) RequestKeyframe() {
	s.mu.Lock()
	s.forceKeyframe = true
	fb := s.fallback
	s.mu.Unlock()
	if fb != nil {
		fb.RequestKeyframe()
	}
}

func (s *winH264Source) Close() {
	s.mu.Lock()
	s.closed = true
	cancel := s.cancel
	done := s.done
	fb := s.fallback
	s.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if fb != nil {
		fb.Close()
	}
	if done != nil {
		select {
		case <-done:
		case <-time.After(2 * time.Second):
		}
	}
}

func (s *winH264Source) runLoop(ctx context.Context, onFrame func(EncodedFrame)) {
	defer close(s.done)

	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	hrCo, _, _ := procCoInitializeEx.Call(0, coinitMultithreaded)
	if hrCo == 0 || hrCo == 1 {
		defer procCoUninitialize.Call()
	}

	capturer, err := newWinFrameCapturer(s.sourceID, s.sourceKind)
	if err != nil {
		s.runFallback(ctx, onFrame, 0)
		return
	}
	defer capturer.Close()

	s.mu.Lock()
	cur := s.target
	wantCodec := s.codec
	s.mu.Unlock()

	encW, encH, encFPS, encBitrate := normalizeEncodeParams(cur)
	encoder, err := newWinMFVideoEncoder(wantCodec, encW, encH, encFPS, encBitrate)
	if err != nil {
		s.runFallback(ctx, onFrame, 0)
		return
	}
	encCodec := wantCodec
	defer func() {
		if encoder != nil {
			encoder.Close()
		}
	}()

	var nv12Buf []byte
	startTime := time.Now()
	frameIdx := uint64(0)
	var consecutiveCapErrs int
	var consecutiveEncErrs int
	var consecutiveEmptyEncs int
	var framesSinceKF int
	var lastKFForceAt time.Time
	var lastEmittedTsUs uint32

	for {
		s.mu.Lock()
		want := s.target
		wantCodec = s.codec
		wantKF := s.forceKeyframe
		s.forceKeyframe = false
		s.mu.Unlock()

		wantW, wantH, wantFPS, wantBitrate := normalizeEncodeParams(want)

		// Recreate MFT cleanly if codec, resolution, or FPS tier changed; hot-update bitrate otherwise.
		// Skip codec-only recreate when the active encoder already fell back to wantCodec (e.g. AV1->H.264).
		codecMismatch := wantCodec != encCodec && (encoder == nil || wantCodec != encoder.codec)
		if codecMismatch || wantW != encW || wantH != encH || wantFPS != encFPS {
			if encoder != nil {
				encoder.Close()
			}
			newEnc, encErr := newWinMFVideoEncoder(wantCodec, wantW, wantH, wantFPS, wantBitrate)
			if encErr != nil {
				encoder = nil
				s.runFallback(ctx, onFrame, frameIdx)
				return
			}
			encoder = newEnc
			encCodec = wantCodec
			encW, encH, encFPS, encBitrate = wantW, wantH, wantFPS, wantBitrate
			wantKF = true
		} else {
			encCodec = wantCodec
			if wantBitrate != encBitrate {
				encoder.SetBitrate(wantBitrate)
				encBitrate = wantBitrate
			}
		}

		if wantKF || ((frameIdx == 0 || framesSinceKF >= encFPS*2) && time.Since(lastKFForceAt) >= 400*time.Millisecond) {
			encoder.ForceKeyframe()
			lastKFForceAt = time.Now()
		}

		frameStart := time.Now()
		bgra, srcW, srcH, srcStride, capErr := capturer.CaptureBGRA()
		if capErr != nil {
			consecutiveCapErrs++
			if consecutiveCapErrs >= 30 {
				// Target window closed or capture permanently lost; fall back to keep stream alive until stopped.
				if encoder != nil {
					encoder.Close()
					encoder = nil
				}
				s.runFallback(ctx, onFrame, frameIdx)
				return
			}
		} else if len(bgra) > 0 && srcW > 0 && srcH > 0 {
			consecutiveCapErrs = 0
			nv12Buf = ConvertBGRAToNV12(bgra, srcW, srcH, srcStride, nv12Buf, encW, encH)
			if len(nv12Buf) > 0 {
				durHNS := int64(10_000_000 / encFPS)
				tsHNS := time.Since(startTime).Nanoseconds() / 100
				frames, encErr := encoder.EncodeNV12(nv12Buf, tsHNS, durHNS)
				if encErr != nil {
					consecutiveEncErrs++
					if consecutiveEncErrs >= 15 {
						// Attempt one clean MFT recreate (e.g. after GPU driver TDR); fall back if still broken.
						encoder.Close()
						newEnc, reErr := newWinMFVideoEncoder(encCodec, encW, encH, encFPS, encBitrate)
						if reErr != nil {
							encoder = nil
							s.runFallback(ctx, onFrame, frameIdx)
							return
						}
						encoder = newEnc
						consecutiveEncErrs = 0
						consecutiveEmptyEncs = 0
						framesSinceKF = 0
						encoder.ForceKeyframe()
					}
				} else if len(frames) == 0 {
					consecutiveEmptyEncs++
					if consecutiveEmptyEncs >= 30 {
						// Async hardware MFT stopped producing output (e.g. GPU contention / video player TDR);
						// recreate cleanly so the live stream recovers instead of freezing silently.
						encoder.Close()
						newEnc, reErr := newWinMFVideoEncoder(encCodec, encW, encH, encFPS, encBitrate)
						if reErr != nil {
							encoder = nil
							s.runFallback(ctx, onFrame, frameIdx)
							return
						}
						encoder = newEnc
						consecutiveEncErrs = 0
						consecutiveEmptyEncs = 0
						framesSinceKF = 0
						encoder.ForceKeyframe()
					}
				} else if onFrame != nil {
					consecutiveEncErrs = 0
					consecutiveEmptyEncs = 0
					baseTsUs := uint32(time.Since(startTime).Microseconds())
					for _, fr := range frames {
						if len(fr.data) == 0 {
							continue
						}
						frameIdx++
						if fr.isKey {
							framesSinceKF = 0
						} else {
							framesSinceKF++
						}
						tsUs := baseTsUs
						if frameIdx > 1 && tsUs <= lastEmittedTsUs {
							tsUs = lastEmittedTsUs + 1000
						}
						lastEmittedTsUs = tsUs
						onFrame(EncodedFrame{
							FrameID:     uint32(frameIdx),
							Codec:       encoder.codec,
							IsKeyframe:  fr.isKey,
							TimestampUs: tsUs,
							Width:       encW,
							Height:      encH,
							Payload:     fr.data,
						})
					}
				}
			}
		}

		interval := time.Second / time.Duration(encFPS)
		sleepDur := interval - time.Since(frameStart)
		if sleepDur < time.Millisecond {
			sleepDur = time.Millisecond
		}
		timer := time.NewTimer(sleepDur)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return
		case <-timer.C:
		}
	}
}

func (s *winH264Source) runFallback(ctx context.Context, onFrame func(EncodedFrame), baseFrameID uint64) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	fb := NewSyntheticSource(s.title, s.target)
	s.fallback = fb
	s.mu.Unlock()

	wrapped := onFrame
	if onFrame != nil && baseFrameID > 0 {
		offset := uint32(baseFrameID)
		wrapped = func(f EncodedFrame) {
			f.FrameID += offset
			onFrame(f)
		}
	}

	_ = fb.Start(ctx, wrapped)
	<-ctx.Done()
	fb.Close()
}

func normalizeEncodeParams(t ABRTarget) (w, h, fps, bitrateKbps int) {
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
