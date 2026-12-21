//go:build !(windows || (darwin && cgo) || (linux && !android))

package stream

import (
	"runtime"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

// ListCaptureTargets returns available capture sources on platforms without native desktop capture
// (such as Android viewer builds or macOS non-CGo cross-builds).
func ListCaptureTargets() []CaptureTarget {
	return []CaptureTarget{SyntheticCaptureTarget()}
}

// DetectPlatformCapabilities reports native capture & hardware encoder capabilities for this OS.
func DetectPlatformCapabilities() PlatformCapabilities {
	label := "Stage-1 仿真测试源（当前构建仅支持观看端或联调测试源）"
	if runtime.GOOS == "android" {
		label = "Android 观看端（MediaCodec 硬件解码）"
	}
	return PlatformCapabilities{
		OS:                   runtime.GOOS,
		NativeCapture:        false,
		ProcessAudioLoopback: false,
		HardwareEncoders:     []protocol.StreamCodec{protocol.StreamCodecSynthetic},
		EncoderLabel:         label,
	}
}

// NewPlatformSources creates the video and optional game-audio capture sources for req.
func NewPlatformSources(req protocol.StreamStartRequest, target ABRTarget) (FrameSource, AudioSource) {
	return NewSyntheticSource(req.Title, target), nil
}
