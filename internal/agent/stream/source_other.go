//go:build !windows

package stream

import (
	"runtime"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

// ListCaptureTargets returns available capture sources on the current platform.
// Stage 2 delivers native display/window capture on Windows; macOS (Stage 3) and Linux (Stage 4)
// currently expose the Stage 1 synthetic live stream source.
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
		EncoderLabel:         "Stage-1 仿真测试源（原生采集将于 Stage 3/4 接入）",
	}
}

// NewPlatformSources creates the video and optional game-audio capture sources for req.
func NewPlatformSources(req protocol.StreamStartRequest, target ABRTarget) (FrameSource, AudioSource) {
	return NewSyntheticSource(req.Title, target), nil
}
