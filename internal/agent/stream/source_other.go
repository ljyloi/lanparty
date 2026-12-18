//go:build !(windows || (darwin && cgo))

package stream

import (
	"runtime"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

// ListCaptureTargets returns available capture sources on the current platform.
// Stage 2 delivers native display/window capture on Windows; Stage 3 delivers native
// ScreenCaptureKit + VideoToolbox on macOS (CGo builds); Linux native capture arrives in Stage 4.
func ListCaptureTargets() []CaptureTarget {
	return []CaptureTarget{SyntheticCaptureTarget()}
}

// DetectPlatformCapabilities reports native capture & hardware encoder capabilities for this OS.
func DetectPlatformCapabilities() PlatformCapabilities {
	return PlatformCapabilities{
		OS:                   runtime.GOOS,
		NativeCapture:        false,
		ProcessAudioLoopback: false,
		HardwareEncoders:     []protocol.StreamCodec{protocol.StreamCodecSynthetic},
		EncoderLabel:         "Stage-1 仿真测试源（Linux 原生采集将于 Stage 4 接入）",
	}
}

// NewPlatformSources creates the video and optional game-audio capture sources for req.
func NewPlatformSources(req protocol.StreamStartRequest, target ABRTarget) (FrameSource, AudioSource) {
	return NewSyntheticSource(req.Title, target), nil
}
