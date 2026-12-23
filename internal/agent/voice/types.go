package voice

import (
	"fmt"
	"strings"

	"github.com/ljyloi/lanparty/internal/agent/netstack"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

const (
	// DefaultHostVoicePort is the default UDP port for the room host's virtual-LAN Host SFU.
	DefaultHostVoicePort uint16 = 48100

	// SampleRate is the native PCM sample rate (48 kHz mono) used by the capture/playback pipeline.
	SampleRate = 48000

	// FrameDurationMs is the standard voice packet duration in milliseconds.
	FrameDurationMs = 20

	// FrameSamples is the number of 48 kHz mono samples in one 20 ms frame.
	FrameSamples = 960

	// ADPCMSampleRate is the wideband sample rate used by the built-in pure-Go IMA-ADPCM codec.
	ADPCMSampleRate = 24000

	// ADPCMFrameSamples is the number of 24 kHz mono samples in one 20 ms ADPCM frame.
	ADPCMFrameSamples = 480
)

// BadgeTier categorizes the active voice transport tier for explicit UI presentation.
type BadgeTier string

const (
	BadgeDisconnected    BadgeTier = "disconnected"
	BadgeHostLAN         BadgeTier = "host_lan"
	BadgeHostP2P         BadgeTier = "host_p2p"
	BadgeHostTunnelRelay BadgeTier = "host_tunnel_relay"
	BadgeVPSSFU          BadgeTier = "vps_sfu"
)

// RouteBadge provides explicit, user-facing transport status so users always know whether
// voice is traversing the room host network or the VPS relay, and why.
type RouteBadge struct {
	Mode         BadgeTier             `json:"mode"`
	Label        string                `json:"label"`
	Detail       string                `json:"detail"`
	ActiveHub    protocol.VoiceHubMode `json:"active_hub"`
	Reason       string                `json:"reason"`
	RTTMs        float64               `json:"rtt_ms"`
	LossPct      float64               `json:"loss_pct"`
	ToastMessage string                `json:"toast_message,omitempty"`
}

const (
	// DenoiseModeOff disables spectral and neural noise suppression.
	DenoiseModeOff = "off"
	// DenoiseModeStandard runs pure-Go 48 kHz STFT MMSE-LSA spectral denoising (~-22 dB floor).
	DenoiseModeStandard = "standard"
	// DenoiseModeStrong runs aggressive pure-Go 48 kHz STFT MMSE-LSA + transient click suppression (~-32 dB floor).
	DenoiseModeStrong = "strong"
	// DenoiseModeAILite prefers desktop AudioWorklet RNNoise WASM (~10ms latency, ultra-low CPU)
	// and falls back to strong pure-Go STFT MMSE-LSA when unavailable.
	DenoiseModeAILite = "ai_lite"
	// DenoiseModeAI prefers desktop Dedicated-Worker DeepFilterNet3 48 kHz two-stage neural suppression
	// + Pause Gate, automatically falling back to RNNoise or strong pure-Go STFT MMSE-LSA if unavailable.
	DenoiseModeAI = "ai"
)

const (
	// ExternalDenoiseNone indicates no upstream frontend neural denoiser is active.
	ExternalDenoiseNone = ""
	// ExternalDenoiseRNNoise indicates desktop RNNoise WASM is actively cleaning microphone PCM.
	ExternalDenoiseRNNoise = "rnnoise"
	// ExternalDenoiseDFN3 indicates desktop DeepFilterNet3 48 kHz two-stage WASM + Pause Gate is active.
	ExternalDenoiseDFN3 = "dfn3"
)

// Settings holds user-configurable capture, DSP, routing, and testing options.
type Settings struct {
	InputMode       string  `json:"input_mode"`    // "vad" | "ptt"
	VADThreshold    float32 `json:"vad_threshold"` // 0..1, default 0.025
	PTTHotkey       string  `json:"ptt_hotkey"`    // e.g. "V", "Alt", "CapsLock", "F2"
	AECEnabled      bool    `json:"aec_enabled"`
	DenoiseEnabled  bool    `json:"denoise_enabled"`
	DenoiseMode     string  `json:"denoise_mode,omitempty"` // "off" | "standard" | "strong" | "ai_lite" | "ai"
	AGCEnabled      bool    `json:"agc_enabled"`
	BitrateKbps     int     `json:"bitrate_kbps"`     // default 48
	RoutePreference string  `json:"route_preference"` // "auto" | "force_vps"
	LoopbackTest    bool    `json:"loopback_test"`
}

// DefaultSettings returns KOOK-grade sensible voice defaults.
func DefaultSettings() Settings {
	return Settings{
		InputMode:       "vad",
		VADThreshold:    0.025,
		PTTHotkey:       "V",
		AECEnabled:      true,
		DenoiseEnabled:  true,
		DenoiseMode:     DenoiseModeAI,
		AGCEnabled:      true,
		BitrateKbps:     48,
		RoutePreference: "auto",
		LoopbackTest:    false,
	}
}

// Normalized returns a sanitized copy of Settings with safe bounds and defaults applied.
func (s Settings) Normalized() Settings {
	out := s
	switch strings.ToLower(strings.TrimSpace(out.InputMode)) {
	case "ptt":
		out.InputMode = "ptt"
	default:
		out.InputMode = "vad"
	}
	if out.VADThreshold <= 0 {
		out.VADThreshold = 0.025
	} else if out.VADThreshold > 1.0 {
		out.VADThreshold = 1.0
	}
	out.PTTHotkey = strings.TrimSpace(out.PTTHotkey)
	if out.PTTHotkey == "" {
		out.PTTHotkey = "V"
	}
	switch strings.ToLower(strings.TrimSpace(out.DenoiseMode)) {
	case DenoiseModeOff:
		out.DenoiseMode = DenoiseModeOff
		out.DenoiseEnabled = false
	case DenoiseModeStandard:
		out.DenoiseMode = DenoiseModeStandard
		out.DenoiseEnabled = true
	case DenoiseModeStrong:
		out.DenoiseMode = DenoiseModeStrong
		out.DenoiseEnabled = true
	case DenoiseModeAILite:
		out.DenoiseMode = DenoiseModeAILite
		out.DenoiseEnabled = true
	case DenoiseModeAI:
		out.DenoiseMode = DenoiseModeAI
		out.DenoiseEnabled = true
	default:
		if out.DenoiseEnabled {
			out.DenoiseMode = DenoiseModeAI
		} else {
			out.DenoiseMode = DenoiseModeOff
		}
	}
	if out.BitrateKbps <= 0 {
		out.BitrateKbps = 48
	} else if out.BitrateKbps < 16 {
		out.BitrateKbps = 16
	} else if out.BitrateKbps > 128 {
		out.BitrateKbps = 128
	}
	switch strings.ToLower(strings.TrimSpace(out.RoutePreference)) {
	case "force_vps":
		out.RoutePreference = "force_vps"
	default:
		out.RoutePreference = "auto"
	}
	return out
}

// PeerAudioState describes per-peer voice telemetry and local mixing controls.
type PeerAudioState struct {
	PeerID     uint64  `json:"peer_id,string"`
	PlayerName string  `json:"player_name"`
	Muted      bool    `json:"muted"`
	Deafened   bool    `json:"deafened"`
	LocalMuted bool    `json:"local_muted"`
	Gain       float32 `json:"gain"` // 0.0..2.0, default 1.0
	Speaking   bool    `json:"speaking"`
	Level      float32 `json:"level"` // 0..1
	LossPct    float64 `json:"loss_pct"`
	JitterMs   float64 `json:"jitter_ms"`
	IsHost     bool    `json:"is_host"`
}

// TelemetrySnapshot is the complete real-time voice status snapshot exposed to the GUI/bridge.
type TelemetrySnapshot struct {
	RouteBadge       RouteBadge       `json:"route_badge"`
	ChannelID        string           `json:"channel_id"`
	ChannelTitle     string           `json:"channel_title"`
	Connected        bool             `json:"connected"`
	Muted            bool             `json:"muted"`
	Deafened         bool             `json:"deafened"`
	LocalLevel       float32          `json:"local_level"`
	LocalSpeaking    bool             `json:"local_speaking"`
	LoopbackTest     bool             `json:"loopback_test"`
	LocalPreviewOnly bool             `json:"local_preview_only,omitempty"`
	PTTActive        bool             `json:"ptt_active"`
	PTTSupported     bool             `json:"ptt_supported"`
	ActiveCodec      string           `json:"active_codec,omitempty"`    // "opus_48k" | "adpcm_24k" | "pcm16"
	DenoiserEngine   string           `json:"denoiser_engine,omitempty"` // "deepfilternet3" | "rnnoise" | "stft_strong" | "stft_standard" | "off"
	Peers            []PeerAudioState `json:"peers"`
}

// ReasonLabel maps a protocol voice route reason code to a concise Chinese explanation.
func ReasonLabel(reason string) string {
	switch reason {
	case protocol.VoiceReasonLobbyChannel:
		return "大厅语音频道"
	case protocol.VoiceReasonHostDirect:
		return "房主直连转发"
	case protocol.VoiceReasonHostOffline:
		return "房主已离线兜底"
	case protocol.VoiceReasonHostDegraded:
		return "房主网络波动自动切换"
	case protocol.VoiceReasonForcedVPS:
		return "已手动强制 VPS 中转"
	default:
		if reason != "" {
			return reason
		}
		return "自动优选"
	}
}

// TransitionToast returns a user-friendly Chinese toast message when switching between
// Host SFU and VPS SFU, or empty string if no hub transition occurred.
func TransitionToast(prevHub, nextHub protocol.VoiceHubMode, reason string) string {
	if prevHub == "" || prevHub == nextHub {
		return ""
	}
	if prevHub == protocol.VoiceHubHost && nextHub == protocol.VoiceHubVPS {
		switch reason {
		case protocol.VoiceReasonHostOffline:
			return "房主已离线，语音已无缝切换至 VPS 中转"
		case protocol.VoiceReasonHostDegraded:
			return "房主网络波动，语音已自动切换至 VPS 中转"
		case protocol.VoiceReasonForcedVPS:
			return "已手动切换至 VPS 语音中转"
		default:
			return "语音已无缝切换至 VPS 中转"
		}
	}
	if prevHub == protocol.VoiceHubVPS && nextHub == protocol.VoiceHubHost {
		return "房主网络已恢复，语音已切回房主网络"
	}
	return ""
}

// BuildRouteBadge constructs an explicit RouteBadge describing the active transport tier,
// human-readable reason, live RTT/loss metrics, and optional failover toast message.
func BuildRouteBadge(
	connected bool,
	activeHub protocol.VoiceHubMode,
	tunnelPath netstack.PathKind,
	reason string,
	rttMs float64,
	lossPct float64,
	toast string,
) RouteBadge {
	if !connected {
		return RouteBadge{
			Mode:   BadgeDisconnected,
			Label:  "未连接语音",
			Detail: "当前未加入任何语音频道",
		}
	}
	if rttMs < 0 {
		rttMs = 0
	}
	if lossPct < 0 {
		lossPct = 0
	} else if lossPct > 100 {
		lossPct = 100
	}

	reasonText := ReasonLabel(reason)

	if activeHub == protocol.VoiceHubVPS {
		return RouteBadge{
			Mode:         BadgeVPSSFU,
			Label:        "VPS 中转",
			Detail:       fmt.Sprintf("当前使用 VPS 语音中转（%s）· 延迟 %.0fms · 丢包 %.1f%%", reasonText, rttMs, lossPct),
			ActiveHub:    protocol.VoiceHubVPS,
			Reason:       reason,
			RTTMs:        rttMs,
			LossPct:      lossPct,
			ToastMessage: toast,
		}
	}

	// Host SFU: differentiate LAN direct, P2P direct, and host-via-tunnel-relay.
	switch tunnelPath {
	case netstack.PathLAN:
		return RouteBadge{
			Mode:         BadgeHostLAN,
			Label:        "房主网络 (LAN)",
			Detail:       fmt.Sprintf("语音由房主节点直连转发（%s · LAN）· 延迟 %.0fms · 丢包 %.1f%%", reasonText, rttMs, lossPct),
			ActiveHub:    protocol.VoiceHubHost,
			Reason:       reason,
			RTTMs:        rttMs,
			LossPct:      lossPct,
			ToastMessage: toast,
		}
	case netstack.PathRelay:
		return RouteBadge{
			Mode:         BadgeHostTunnelRelay,
			Label:        "房主网络 (经中继)",
			Detail:       fmt.Sprintf("语音走房主节点，但你与房主的隧道当前经 VPS 中继（%s）· 延迟 %.0fms · 丢包 %.1f%%", reasonText, rttMs, lossPct),
			ActiveHub:    protocol.VoiceHubHost,
			Reason:       reason,
			RTTMs:        rttMs,
			LossPct:      lossPct,
			ToastMessage: toast,
		}
	default:
		// PathIPv6Direct, PathIPv4Direct, or PathUnknown defaults to Host P2P.
		pathDesc := "P2P 直连"
		if tunnelPath == netstack.PathIPv6Direct {
			pathDesc = "IPv6 直连"
		} else if tunnelPath == netstack.PathIPv4Direct {
			pathDesc = "IPv4 直连"
		}
		return RouteBadge{
			Mode:         BadgeHostP2P,
			Label:        "房主网络 (P2P)",
			Detail:       fmt.Sprintf("语音由房主节点转发（%s · %s）· 延迟 %.0fms · 丢包 %.1f%%", reasonText, pathDesc, rttMs, lossPct),
			ActiveHub:    protocol.VoiceHubHost,
			Reason:       reason,
			RTTMs:        rttMs,
			LossPct:      lossPct,
			ToastMessage: toast,
		}
	}
}
