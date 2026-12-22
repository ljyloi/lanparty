//go:build linux && !android

package stream

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

type linuxEncoderBackend string

const (
	linuxBackendNVENC   linuxEncoderBackend = "nvenc"
	linuxBackendVAAPI   linuxEncoderBackend = "vaapi"
	linuxBackendQSV     linuxEncoderBackend = "qsv"
	linuxBackendLibX264 linuxEncoderBackend = "libx264"
)

type linuxEncoderChoice struct {
	Codec   protocol.StreamCodec
	FFmpeg  string
	Backend linuxEncoderBackend
	IsHW    bool
}

type linuxEncoderPlan struct {
	FFmpegPath   string
	DRIDevice    string
	HasNvidia    bool
	HasAudioTool bool
	ParecPath    string
	PactlPath    string
	PWRecordPath string
	ByCodec      map[protocol.StreamCodec][]linuxEncoderChoice
	Order        []protocol.StreamCodec
	Label        string
}

var (
	linuxPlanMu     sync.Mutex
	linuxProbeMu    sync.Mutex
	linuxPlanReady  bool
	linuxCachedPlan linuxEncoderPlan
)

func getLinuxEncoderPlan() linuxEncoderPlan {
	linuxPlanMu.Lock()
	if linuxPlanReady {
		plan := linuxCachedPlan
		linuxPlanMu.Unlock()
		return plan
	}
	linuxPlanMu.Unlock()

	linuxProbeMu.Lock()
	defer linuxProbeMu.Unlock()

	linuxPlanMu.Lock()
	if linuxPlanReady {
		plan := linuxCachedPlan
		linuxPlanMu.Unlock()
		return plan
	}
	linuxPlanMu.Unlock()

	plan := probeLinuxEncoderPlan()

	// Cache permanently when ffmpeg is missing or when at least one encoder was confirmed.
	// If an initial cold-boot ffmpeg probe timed out and returned 0 encoders, allow a future retry.
	if plan.FFmpegPath == "" || len(plan.Order) > 0 {
		linuxPlanMu.Lock()
		linuxCachedPlan = plan
		linuxPlanReady = true
		linuxPlanMu.Unlock()
	}
	return plan
}

func probeLinuxEncoderPlan() linuxEncoderPlan {
	ffmpegPath, err := exec.LookPath("ffmpeg")
	if err != nil {
		return linuxEncoderPlan{
			Label: "未检测到 ffmpeg（安装 ffmpeg 即可启用 Linux 原生直播）",
		}
	}

	driDevice := detectLinuxDRIRenderNode()
	hasNvidia := fileExists("/dev/nvidiactl") || fileExists("/dev/nvidia0")

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, ffmpegPath, "-hide_banner", "-encoders").Output()
	if err != nil && len(out) == 0 {
		return linuxEncoderPlan{
			FFmpegPath: ffmpegPath,
			DRIDevice:  driDevice,
			HasNvidia:  hasNvidia,
			Label:      "ffmpeg 编码器探测超时，稍后可刷新重试",
		}
	}

	plan := parseFFmpegEncoders(string(out), driDevice, hasNvidia)
	plan.FFmpegPath = ffmpegPath

	// Run fast 1-frame hardware verification so compile-time encoders (e.g. av1_nvenc on RTX 30xx
	// or av1_vaapi on older GPUs) are never falsely advertised to the room negotiation server.
	plan = verifyLinuxEncoderPlan(plan, verifyLinuxHWEncoder)

	if p, err := exec.LookPath("parec"); err == nil {
		plan.ParecPath = p
	}
	if p, err := exec.LookPath("pactl"); err == nil {
		plan.PactlPath = p
	}
	if p, err := exec.LookPath("pw-record"); err == nil {
		plan.PWRecordPath = p
	}
	plan.HasAudioTool = plan.PWRecordPath != "" || (plan.ParecPath != "" && plan.PactlPath != "")
	return plan
}

func detectLinuxDRIRenderNode() string {
	for i := 128; i < 136; i++ {
		p := fmt.Sprintf("/dev/dri/renderD%d", i)
		if f, err := os.OpenFile(p, os.O_RDWR, 0); err == nil {
			_ = f.Close()
			return p
		}
	}
	return ""
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// parseFFmpegEncoders collects all candidate encoders per codec in priority order (NVENC > VA-API > QSV > libx264).
func parseFFmpegEncoders(encoderOutput string, driDevice string, hasNvidia bool) linuxEncoderPlan {
	avail := make(map[string]bool)
	sc := bufio.NewScanner(strings.NewReader(encoderOutput))
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) >= 2 && strings.HasPrefix(fields[0], "V") {
			avail[fields[1]] = true
		}
	}

	hasDRI := driDevice != ""
	plan := linuxEncoderPlan{
		DRIDevice: driDevice,
		HasNvidia: hasNvidia,
		ByCodec:   make(map[protocol.StreamCodec][]linuxEncoderChoice),
	}

	collect := func(codec protocol.StreamCodec, candidates []linuxEncoderChoice) {
		var kept []linuxEncoderChoice
		for _, c := range candidates {
			if !avail[c.FFmpeg] {
				continue
			}
			if c.Backend == linuxBackendNVENC && !hasNvidia {
				continue
			}
			if (c.Backend == linuxBackendVAAPI || c.Backend == linuxBackendQSV) && !hasDRI {
				continue
			}
			kept = append(kept, c)
		}
		if len(kept) > 0 {
			plan.ByCodec[codec] = kept
			plan.Order = append(plan.Order, codec)
		}
	}

	collect(protocol.StreamCodecAV1, []linuxEncoderChoice{
		{Codec: protocol.StreamCodecAV1, FFmpeg: "av1_nvenc", Backend: linuxBackendNVENC, IsHW: true},
		{Codec: protocol.StreamCodecAV1, FFmpeg: "av1_vaapi", Backend: linuxBackendVAAPI, IsHW: true},
		{Codec: protocol.StreamCodecAV1, FFmpeg: "av1_qsv", Backend: linuxBackendQSV, IsHW: true},
	})
	collect(protocol.StreamCodecHEVC, []linuxEncoderChoice{
		{Codec: protocol.StreamCodecHEVC, FFmpeg: "hevc_nvenc", Backend: linuxBackendNVENC, IsHW: true},
		{Codec: protocol.StreamCodecHEVC, FFmpeg: "hevc_vaapi", Backend: linuxBackendVAAPI, IsHW: true},
		{Codec: protocol.StreamCodecHEVC, FFmpeg: "hevc_qsv", Backend: linuxBackendQSV, IsHW: true},
	})
	collect(protocol.StreamCodecH264, []linuxEncoderChoice{
		{Codec: protocol.StreamCodecH264, FFmpeg: "h264_nvenc", Backend: linuxBackendNVENC, IsHW: true},
		{Codec: protocol.StreamCodecH264, FFmpeg: "h264_vaapi", Backend: linuxBackendVAAPI, IsHW: true},
		{Codec: protocol.StreamCodecH264, FFmpeg: "h264_qsv", Backend: linuxBackendQSV, IsHW: true},
		{Codec: protocol.StreamCodecH264, FFmpeg: "libx264", Backend: linuxBackendLibX264, IsHW: false},
	})

	plan.Label = formatLinuxEncoderPlanLabel(plan)
	return plan
}

// verifyLinuxEncoderPlan filters hardware candidates sequentially using probeFn so only
// encoders that actually initialize on the local GPU remain in ByCodec / Order (sequential probing
// avoids tripping the 3-session NVENC cap on older GeForce drivers when OBS/Moonlight is running).
func verifyLinuxEncoderPlan(plan linuxEncoderPlan, probeFn func(ffmpegPath, driDevice string, ch linuxEncoderChoice) bool) linuxEncoderPlan {
	if len(plan.Order) == 0 || probeFn == nil {
		return plan
	}
	out := plan
	out.ByCodec = make(map[protocol.StreamCodec][]linuxEncoderChoice, len(plan.Order))
	out.Order = nil
	for _, codec := range plan.Order {
		var verified []linuxEncoderChoice
		for _, ch := range plan.ByCodec[codec] {
			if !ch.IsHW || probeFn(plan.FFmpegPath, plan.DRIDevice, ch) {
				verified = append(verified, ch)
			}
		}
		if len(verified) > 0 {
			out.ByCodec[codec] = verified
			out.Order = append(out.Order, codec)
		}
	}
	out.Label = formatLinuxEncoderPlanLabel(out)
	return out
}

func verifyLinuxHWEncoder(ffmpegPath, driDevice string, ch linuxEncoderChoice) bool {
	if ffmpegPath == "" {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2500*time.Millisecond)
	defer cancel()

	args := []string{"-hide_banner", "-loglevel", "error", "-nostdin"}
	if ch.Backend == linuxBackendVAAPI && driDevice != "" {
		args = append(args, "-vaapi_device", driDevice)
	} else if ch.Backend == linuxBackendQSV && driDevice != "" {
		args = append(args, "-qsv_device", driDevice)
	}
	args = append(args, "-f", "lavfi", "-i", "color=c=black:s=256x256:d=0.04:r=25")
	switch ch.Backend {
	case linuxBackendVAAPI:
		args = append(args, "-vf", "format=nv12,hwupload")
	case linuxBackendQSV:
		args = append(args, "-vf", "format=nv12")
	default:
		args = append(args, "-vf", "format=yuv420p")
	}
	args = append(args, "-an", "-c:v", ch.FFmpeg, "-bf", "0", "-frames:v", "1")
	if ch.Codec == protocol.StreamCodecH264 && (ch.Backend == linuxBackendVAAPI || ch.Backend == linuxBackendQSV) {
		args = append(args, "-profile:v", "main")
	}
	args = append(args, "-f", "null", "-")

	cmd := exec.CommandContext(ctx, ffmpegPath, args...)
	configureProcessGroupKill(cmd)
	return cmd.Run() == nil
}

func formatLinuxEncoderPlanLabel(plan linuxEncoderPlan) string {
	if len(plan.Order) == 0 {
		return "ffmpeg 缺少可用视频编码器（建议安装支持 VA-API / NVENC / libx264 的 ffmpeg）"
	}
	hwNames := make([]string, 0, len(plan.Order))
	backendSet := make(map[linuxEncoderBackend]bool)
	for _, c := range plan.Order {
		cands := plan.ByCodec[c]
		if len(cands) > 0 && cands[0].IsHW {
			hwNames = append(hwNames, strings.ToUpper(string(c)))
			backendSet[cands[0].Backend] = true
		}
	}
	if len(hwNames) > 0 {
		var backends []string
		if backendSet[linuxBackendNVENC] {
			backends = append(backends, "NVENC")
		}
		if backendSet[linuxBackendVAAPI] {
			backends = append(backends, "VA-API")
		}
		if backendSet[linuxBackendQSV] {
			backends = append(backends, "QSV")
		}
		return fmt.Sprintf("硬件编码 · %s (%s)", strings.Join(backends, "/"), strings.Join(hwNames, "/"))
	}
	return "软件兜底 · libx264 (zerolatency)"
}

func configureProcessGroupKill(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process != nil {
			return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		}
		return nil
	}
	cmd.WaitDelay = 500 * time.Millisecond
}

// ListCaptureTargets enumerates X11/XWayland displays, visible windows (when wmctrl is installed),
// and always appends the Stage-1 synthetic test source.
func ListCaptureTargets() []CaptureTarget {
	targets := make([]CaptureTarget, 0, 8)
	display := strings.TrimSpace(os.Getenv("DISPLAY"))

	if display != "" {
		if xrandrPath, err := exec.LookPath("xrandr"); err == nil {
			ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
			out, err := exec.CommandContext(ctx, xrandrPath, "--query").Output()
			cancel()
			if err == nil {
				targets = append(targets, parseXrandrMonitors(string(out))...)
			}
		}
		if len(targets) == 0 {
			targets = append(targets, CaptureTarget{
				ID:        "x11:screen:0",
				Kind:      "monitor",
				Title:     fmt.Sprintf("主桌面 (%s)", display),
				Width:     1920,
				Height:    1080,
				IsPrimary: true,
			})
		}
		if wmctrlPath, err := exec.LookPath("wmctrl"); err == nil {
			ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
			out, err := exec.CommandContext(ctx, wmctrlPath, "-lGpx").Output()
			cancel()
			if err == nil {
				host, _ := os.Hostname()
				targets = append(targets, parseWmctrlWindowsWithHost(string(out), uint32(os.Getpid()), host)...)
			}
		}
	}

	targets = append(targets, SyntheticCaptureTarget())
	return targets
}

var xrandrConnectedRe = regexp.MustCompile(`^(\S+)\s+connected\s+(primary\s+)?(\d+)x(\d+)\+(-?\d+)\+(-?\d+)`)

func parseXrandrMonitors(output string) []CaptureTarget {
	var out []CaptureTarget
	sc := bufio.NewScanner(strings.NewReader(output))
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		m := xrandrConnectedRe.FindStringSubmatch(line)
		if len(m) != 7 {
			continue
		}
		name := m[1]
		isPrimary := strings.TrimSpace(m[2]) == "primary"
		w, _ := strconv.Atoi(m[3])
		h, _ := strconv.Atoi(m[4])
		x, _ := strconv.Atoi(m[5])
		y, _ := strconv.Atoi(m[6])
		if w <= 0 || h <= 0 {
			continue
		}
		title := fmt.Sprintf("显示器 %s", name)
		if isPrimary {
			title = fmt.Sprintf("主显示器 %s", name)
		}
		out = append(out, CaptureTarget{
			ID:        fmt.Sprintf("x11:monitor:%s:%d,%d,%dx%d", name, x, y, w, h),
			Kind:      "monitor",
			Title:     title,
			Width:     w,
			Height:    h,
			IsPrimary: isPrimary,
		})
	}
	return out
}

func parseWmctrlWindows(output string, selfPID uint32) []CaptureTarget {
	host, _ := os.Hostname()
	return parseWmctrlWindowsWithHost(output, selfPID, host)
}

func parseWmctrlWindowsWithHost(output string, selfPID uint32, localHost string) []CaptureTarget {
	var out []CaptureTarget
	sc := bufio.NewScanner(strings.NewReader(output))
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		// Format: <winID> <desktop> <pid> <x> <y> <w> <h> <wm_class (may contain spaces in Wine/Proton)> <client_machine> <title...>
		fields := strings.Fields(line)
		if len(fields) < 10 {
			continue
		}
		winID := fields[0]
		desktop := fields[1]
		if desktop == "-1" {
			continue
		}
		pid64, _ := strconv.ParseUint(fields[2], 10, 32)
		pid := uint32(pid64)
		if selfPID > 0 && pid == selfPID {
			continue
		}
		w, _ := strconv.Atoi(fields[5])
		h, _ := strconv.Atoi(fields[6])
		if w < 160 || h < 120 {
			continue
		}

		// Locate the client_machine field after index 7, tolerating spaces inside WM_CLASS.
		hostIdx := 8
		if localHost != "" || fields[8] != "N/A" {
			for i := 8; i < len(fields)-1 && i <= 11; i++ {
				if (localHost != "" && fields[i] == localHost) || fields[i] == "N/A" {
					hostIdx = i
					break
				}
			}
		}
		wmClass := strings.Join(fields[7:hostIdx], " ")
		procName := wmClass
		if idx := strings.LastIndex(wmClass, "."); idx >= 0 && idx+1 < len(wmClass) {
			procName = wmClass[idx+1:]
		}
		title := extractTitleAfterFields(line, hostIdx+1)
		if title == "" {
			title = procName
		}
		out = append(out, CaptureTarget{
			ID:          "x11:window:" + winID,
			Kind:        "window",
			Title:       title,
			ProcessName: procName,
			PID:         pid,
			Width:       w,
			Height:      h,
		})
	}
	return out
}

func extractTitleAfterFields(line string, skipFields int) string {
	i := 0
	n := len(line)
	for f := 0; f < skipFields && i < n; f++ {
		for i < n && (line[i] == ' ' || line[i] == '\t') {
			i++
		}
		for i < n && line[i] != ' ' && line[i] != '\t' {
			i++
		}
	}
	return strings.TrimSpace(line[i:])
}

// DetectPlatformCapabilities reports Linux native capture & verified VA-API/NVENC/QSV/libx264 availability.
func DetectPlatformCapabilities() PlatformCapabilities {
	plan := getLinuxEncoderPlan()
	hasDisplay := strings.TrimSpace(os.Getenv("DISPLAY")) != ""
	nativeOK := plan.FFmpegPath != "" && len(plan.Order) > 0 && hasDisplay

	encoders := make([]protocol.StreamCodec, 0, len(plan.Order))
	if nativeOK {
		encoders = append(encoders, plan.Order...)
	} else {
		encoders = append(encoders, protocol.StreamCodecSynthetic)
	}
	label := plan.Label
	if plan.FFmpegPath != "" && len(plan.Order) > 0 && !hasDisplay {
		if strings.TrimSpace(os.Getenv("WAYLAND_DISPLAY")) != "" {
			label = plan.Label + "（纯 Wayland 会话请开启 XWayland 或使用测试源）"
		} else {
			label = plan.Label + "（未检测到图形桌面 DISPLAY）"
		}
	}
	return PlatformCapabilities{
		OS:                   runtime.GOOS,
		NativeCapture:        nativeOK,
		ProcessAudioLoopback: nativeOK && plan.HasAudioTool,
		HardwareEncoders:     encoders,
		EncoderLabel:         label,
	}
}

// NewPlatformSources creates Linux native FFmpeg (x11grab + NVENC/VA-API/QSV/libx264) video source
// and optional PipeWire/PulseAudio monitor game-audio capture source.
func NewPlatformSources(req protocol.StreamStartRequest, target ABRTarget) (FrameSource, AudioSource) {
	if req.SourceID == "" || req.SourceID == "synthetic" || req.Codec == protocol.StreamCodecSynthetic {
		return NewSyntheticSource(req.Title, target), nil
	}
	plan := getLinuxEncoderPlan()
	if plan.FFmpegPath == "" || len(plan.Order) == 0 || strings.TrimSpace(os.Getenv("DISPLAY")) == "" {
		return NewSyntheticSource(req.Title, target), nil
	}
	videoSrc := newLinuxVideoSource(plan, req.SourceID, req.SourceKind, req.Title, req.Codec, target)
	var audioSrc AudioSource
	if req.AudioEnabled && plan.HasAudioTool {
		audioSrc = newLinuxAudioSource(plan.ParecPath, plan.PactlPath, plan.PWRecordPath, req.SourcePID)
	}
	return videoSrc, audioSrc
}

// linuxFFmpegConfig describes one FFmpeg capture + encode process invocation.
type linuxFFmpegConfig struct {
	Display     string
	SourceID    string
	DRIDevice   string
	Choice      linuxEncoderChoice
	Width       int
	Height      int
	FPS         int
	BitrateKbps int
}

// buildLinuxFFmpegArgs constructs low-latency, zero-B-frame FFmpeg CLI arguments for Linux capture.
func buildLinuxFFmpegArgs(cfg linuxFFmpegConfig) ([]string, error) {
	w := cfg.Width &^ 1
	h := cfg.Height &^ 1
	if w < 320 {
		w = 1280
	}
	if h < 180 {
		h = 720
	}
	fps := cfg.FPS
	if fps <= 0 {
		fps = 30
	}
	if fps > 60 {
		fps = 60
	}
	kbps := cfg.BitrateKbps
	if kbps < 500 {
		kbps = 500
	}
	display := cfg.Display
	if display == "" {
		display = ":0"
	}

	args := []string{
		"-hide_banner",
		"-loglevel", "error",
		"-nostdin",
	}
	if cfg.Choice.Backend == linuxBackendVAAPI && cfg.DRIDevice != "" {
		args = append(args, "-vaapi_device", cfg.DRIDevice)
	} else if cfg.Choice.Backend == linuxBackendQSV && cfg.DRIDevice != "" {
		args = append(args, "-qsv_device", cfg.DRIDevice)
	}

	// Capture input args.
	args = append(args, "-f", "x11grab", "-framerate", strconv.Itoa(fps), "-draw_mouse", "1")
	switch {
	case strings.HasPrefix(cfg.SourceID, "x11:monitor:"):
		// x11:monitor:<name>:<x>,<y>,<w>x<h>
		rest := strings.TrimPrefix(cfg.SourceID, "x11:monitor:")
		if idx := strings.LastIndex(rest, ":"); idx >= 0 {
			geom := rest[idx+1:]
			parts := strings.Split(geom, ",")
			if len(parts) == 3 {
				args = append(args, "-video_size", parts[2], "-i", fmt.Sprintf("%s+%s,%s", display, parts[0], parts[1]))
			} else {
				args = append(args, "-i", display)
			}
		} else {
			args = append(args, "-i", display)
		}
	case strings.HasPrefix(cfg.SourceID, "x11:window:"):
		winID := strings.TrimPrefix(cfg.SourceID, "x11:window:")
		if winID == "" {
			return nil, errors.New("missing X11 window id")
		}
		args = append(args, "-window_id", winID, "-i", display)
	default:
		args = append(args, "-i", display)
	}

	scaleExpr := fmt.Sprintf("scale=%d:%d:force_original_aspect_ratio=decrease,pad=%d:%d:(ow-iw)/2:(oh-ih)/2", w, h, w, h)
	switch cfg.Choice.Backend {
	case linuxBackendVAAPI:
		args = append(args, "-vf", scaleExpr+",format=nv12,hwupload")
	case linuxBackendQSV:
		args = append(args, "-vf", scaleExpr+",format=nv12")
	default:
		args = append(args, "-vf", scaleExpr+",format=yuv420p")
	}

	// Use a 1-second GOP so late-joining viewers or transient packet loss recover rapidly
	// without restarting the FFmpeg capture subprocess on every PLI.
	gop := fps
	args = append(args,
		"-an", "-sn", "-dn",
		"-c:v", cfg.Choice.FFmpeg,
		"-bf", "0",
		"-g", strconv.Itoa(gop),
		"-b:v", fmt.Sprintf("%dk", kbps),
		"-maxrate", fmt.Sprintf("%dk", kbps),
		"-bufsize", fmt.Sprintf("%dk", kbps),
	)

	switch cfg.Choice.Backend {
	case linuxBackendNVENC:
		args = append(args, "-preset", "p1", "-tune", "ull", "-rc", "cbr")
		if cfg.Choice.Codec != protocol.StreamCodecAV1 {
			args = append(args, "-zerolatency", "1", "-forced-idr", "1")
		}
		if cfg.Choice.Codec == protocol.StreamCodecH264 {
			args = append(args, "-profile:v", "main")
		}
	case linuxBackendVAAPI:
		if cfg.Choice.Codec == protocol.StreamCodecH264 {
			args = append(args, "-profile:v", "main")
		}
	case linuxBackendQSV:
		args = append(args, "-preset", "veryfast")
		if cfg.Choice.Codec == protocol.StreamCodecH264 {
			args = append(args, "-profile:v", "main")
		}
	case linuxBackendLibX264:
		args = append(args,
			"-preset", "ultrafast",
			"-tune", "zerolatency",
			"-profile:v", "main",
			"-threads", "4",
			"-x264-params", fmt.Sprintf("keyint=%d:min-keyint=%d:scenecut=0:repeat-headers=1", gop, gop),
		)
	}

	switch cfg.Choice.Codec {
	case protocol.StreamCodecAV1:
		args = append(args, "-f", "ivf", "pipe:1")
	case protocol.StreamCodecHEVC:
		args = append(args, "-f", "hevc", "pipe:1")
	default:
		args = append(args, "-f", "h264", "pipe:1")
	}
	return args, nil
}

// isTransientX11CaptureError detects X11 grab errors caused by window minimize/unmap/resize so
// temporary capture hiccups retry with backoff instead of blacklisting working GPU encoders.
func isTransientX11CaptureError(stderr string) bool {
	low := strings.ToLower(stderr)
	for _, needle := range []string{
		"badmatch",
		"badwindow",
		"baddrawable",
		"xgetimage",
		"x11grab",
		"cannot open display",
		"capture area",
	} {
		if strings.Contains(low, needle) {
			return true
		}
	}
	return false
}

// linuxVideoSource captures and encodes Linux desktop/window frames via an FFmpeg subprocess,
// supporting live ABR reconfiguration, dynamic codec hot-switching, and clean fallback.
type linuxVideoSource struct {
	plan       linuxEncoderPlan
	sourceID   string
	sourceKind string
	title      string

	mu            sync.Mutex
	codec         protocol.StreamCodec
	target        ABRTarget
	appliedTarget ABRTarget
	hasApplied    bool
	reconfigCh    chan struct{}
	cancel        context.CancelFunc
	done          chan struct{}
	closed        bool
	fallback      *SyntheticSource
}

func newLinuxVideoSource(plan linuxEncoderPlan, sourceID, sourceKind, title string, initialCodec protocol.StreamCodec, initial ABRTarget) *linuxVideoSource {
	if initialCodec == "" || initialCodec == protocol.StreamCodecSynthetic {
		if len(plan.Order) > 0 {
			initialCodec = plan.Order[0]
		} else {
			initialCodec = protocol.StreamCodecH264
		}
	}
	return &linuxVideoSource{
		plan:       plan,
		sourceID:   sourceID,
		sourceKind: sourceKind,
		title:      title,
		codec:      initialCodec,
		target:     initial,
		reconfigCh: make(chan struct{}, 1),
	}
}

func (s *linuxVideoSource) notifyReconfig() {
	select {
	case s.reconfigCh <- struct{}{}:
	default:
	}
}

func (s *linuxVideoSource) drainReconfigLocked() {
	for {
		select {
		case <-s.reconfigCh:
		default:
			return
		}
	}
}

func (s *linuxVideoSource) SetCodec(codec protocol.StreamCodec) {
	if codec == "" || codec == protocol.StreamCodecSynthetic {
		return
	}
	s.mu.Lock()
	changed := s.codec != codec
	s.codec = codec
	s.mu.Unlock()
	if changed {
		s.notifyReconfig()
	}
}

func (s *linuxVideoSource) SetTarget(t ABRTarget) {
	s.mu.Lock()
	base := s.target
	if s.hasApplied {
		base = s.appliedTarget
	}
	s.target = t
	fb := s.fallback
	s.mu.Unlock()
	if fb != nil {
		fb.SetTarget(t)
		return
	}
	if base.Width != t.Width || base.Height != t.Height || base.FPS != t.FPS || bitrateDeltaExceeds(base.BitrateKbps, t.BitrateKbps, 25) {
		s.notifyReconfig()
	}
}

func bitrateDeltaExceeds(oldKbps, newKbps, pct int) bool {
	if oldKbps <= 0 || newKbps <= 0 {
		return oldKbps != newKbps
	}
	diff := newKbps - oldKbps
	if diff < 0 {
		diff = -diff
	}
	return diff*100 >= oldKbps*pct
}

// RequestKeyframe forwards to the synthetic fallback if active. For live FFmpeg capture,
// natural 1-second GOP IDR cadence avoids restarting the subprocess on every viewer PLI.
func (s *linuxVideoSource) RequestKeyframe() {
	s.mu.Lock()
	fb := s.fallback
	s.mu.Unlock()
	if fb != nil {
		fb.RequestKeyframe()
	}
}

func (s *linuxVideoSource) Start(ctx context.Context, onFrame func(EncodedFrame)) error {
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

func (s *linuxVideoSource) Close() {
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
		case <-time.After(3 * time.Second):
		}
	}
}

// resolveChoice tries all non-failed backends for wantCodec first, then safely falls back directly
// to universally-decodable H.264 (HW backends first, then libx264). It never silently switches
// AV1 -> HEVC, which could black-screen viewers that lack HEVC decoding.
func (s *linuxVideoSource) resolveChoice(want protocol.StreamCodec, failed map[string]bool) (linuxEncoderChoice, bool) {
	for _, ch := range s.plan.ByCodec[want] {
		if !failed[ch.FFmpeg] {
			return ch, true
		}
	}
	if want != protocol.StreamCodecH264 {
		for _, ch := range s.plan.ByCodec[protocol.StreamCodecH264] {
			if !failed[ch.FFmpeg] {
				return ch, true
			}
		}
	}
	if !failed["libx264"] {
		return linuxEncoderChoice{
			Codec:   protocol.StreamCodecH264,
			FFmpeg:  "libx264",
			Backend: linuxBackendLibX264,
			IsHW:    false,
		}, true
	}
	return linuxEncoderChoice{}, false
}

func (s *linuxVideoSource) runLoop(ctx context.Context, onFrame func(EncodedFrame)) {
	defer close(s.done)

	startTime := time.Now()
	var frameID uint32
	failedEncoders := make(map[string]bool)
	consecutiveCaptureErrs := 0
	display := strings.TrimSpace(os.Getenv("DISPLAY"))

	for ctx.Err() == nil {
		// Drain stale reconfig notifications atomically under s.mu while snapshotting target/codec
		// so concurrent SetCodec/SetTarget calls never lose a wakeup.
		s.mu.Lock()
		wantTarget := s.target
		wantCodec := s.codec
		s.appliedTarget = wantTarget
		s.hasApplied = true
		s.drainReconfigLocked()
		s.mu.Unlock()

		choice, ok := s.resolveChoice(wantCodec, failedEncoders)
		if !ok {
			s.runFallback(ctx, onFrame, uint64(frameID))
			return
		}

		args, err := buildLinuxFFmpegArgs(linuxFFmpegConfig{
			Display:     display,
			SourceID:    s.sourceID,
			DRIDevice:   s.plan.DRIDevice,
			Choice:      choice,
			Width:       wantTarget.Width,
			Height:      wantTarget.Height,
			FPS:         wantTarget.FPS,
			BitrateKbps: wantTarget.BitrateKbps,
		})
		if err != nil {
			s.runFallback(ctx, onFrame, uint64(frameID))
			return
		}

		emitted, reconfigured, stderrMsg, runErr := s.runOneFFmpegSession(ctx, args, choice.Codec, startTime, &frameID, onFrame)
		if ctx.Err() != nil {
			return
		}
		if reconfigured {
			consecutiveCaptureErrs = 0
			continue
		}
		if emitted > 0 {
			consecutiveCaptureErrs = 0
		} else {
			if stderrMsg != "" {
				log.Printf("[stream/linux] ffmpeg (%s) exited with 0 frames: err=%v stderr=%s", choice.FFmpeg, runErr, strings.TrimSpace(stderrMsg))
			}
			if isTransientX11CaptureError(stderrMsg) {
				// Window minimized/unmapped/resized: retry capture with backoff without blacklisting GPU encoders.
				consecutiveCaptureErrs++
				if consecutiveCaptureErrs >= 10 {
					s.runFallback(ctx, onFrame, uint64(frameID))
					return
				}
				select {
				case <-ctx.Done():
					return
				case <-time.After(500 * time.Millisecond):
				}
				continue
			}
			// Encoder initialization/profile error: demote only this specific encoder and retry next candidate.
			failedEncoders[choice.FFmpeg] = true
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func (s *linuxVideoSource) runOneFFmpegSession(
	ctx context.Context,
	args []string,
	codec protocol.StreamCodec,
	startTime time.Time,
	frameID *uint32,
	onFrame func(EncodedFrame),
) (emitted int, reconfigured bool, stderrText string, err error) {
	procCtx, procCancel := context.WithCancel(ctx)
	defer procCancel()

	cmd := exec.CommandContext(procCtx, s.plan.FFmpegPath, args...)
	configureProcessGroupKill(cmd)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return 0, false, "", err
	}
	var stderrBuf bytes.Buffer
	cmd.Stderr = &limitedBuffer{buf: &stderrBuf, max: 4096}

	if err := cmd.Start(); err != nil {
		return 0, false, "", err
	}

	reconfigTriggered := make(chan struct{})
	stopWatcher := make(chan struct{})
	go func() {
		// Debounce reconfiguration requests slightly so bursty ABR ticks don't thrash subprocesses.
		minAge := time.NewTimer(450 * time.Millisecond)
		defer minAge.Stop()
		ready := false
		pending := false
		for {
			select {
			case <-stopWatcher:
				return
			case <-procCtx.Done():
				return
			case <-minAge.C:
				ready = true
				if pending {
					close(reconfigTriggered)
					procCancel()
					return
				}
			case <-s.reconfigCh:
				if ready {
					close(reconfigTriggered)
					procCancel()
					return
				}
				pending = true
			}
		}
	}()

	emit := func(payload []byte, isKey bool) {
		if len(payload) == 0 {
			return
		}
		*frameID++
		emitted++
		cp := make([]byte, len(payload))
		copy(cp, payload)
		onFrame(EncodedFrame{
			FrameID:     *frameID,
			Codec:       codec,
			IsKeyframe:  isKey,
			TimestampUs: uint32(time.Since(startTime).Microseconds()),
			Payload:     cp,
		})
	}

	var readErr error
	if codec == protocol.StreamCodecAV1 {
		readErr = readIVFStream(stdout, emit)
	} else {
		readErr = readAnnexBStream(stdout, codec, emit)
	}

	close(stopWatcher)
	procCancel()
	if cmd.Process != nil {
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
	waitErr := cmd.Wait()
	stderrStr := stderrBuf.String()

	select {
	case <-reconfigTriggered:
		return emitted, true, stderrStr, nil
	default:
	}
	if readErr != nil && !errors.Is(readErr, io.EOF) {
		return emitted, false, stderrStr, readErr
	}
	return emitted, false, stderrStr, waitErr
}

func (s *linuxVideoSource) runFallback(ctx context.Context, onFrame func(EncodedFrame), frameOffset uint64) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	fb := NewSyntheticSource(s.title+" (测试源兜底)", s.target)
	s.fallback = fb
	s.mu.Unlock()

	_ = fb.Start(ctx, func(f EncodedFrame) {
		f.FrameID = uint32(frameOffset) + f.FrameID
		onFrame(f)
	})
	<-ctx.Done()
	fb.Close()
}

// annexBAUSplitter splits an Annex-B H.264 or HEVC byte stream into complete Access Units (one AU = one frame),
// using ITU-T H.264/H.265 NALU & slice-header boundary rules without requiring external bitstream filters.
type annexBAUSplitter struct {
	codec     protocol.StreamCodec
	h264Cache H264ParamCache
	hevcCache HEVCParamCache

	buf     []byte
	curAU   []byte
	hasVCL  bool
	onFrame func(payload []byte, isKey bool)
}

func newAnnexBAUSplitter(codec protocol.StreamCodec, onFrame func(payload []byte, isKey bool)) *annexBAUSplitter {
	return &annexBAUSplitter{
		codec:   codec,
		onFrame: onFrame,
	}
}

func (sp *annexBAUSplitter) Write(chunk []byte) {
	if len(chunk) == 0 {
		return
	}
	sp.buf = append(sp.buf, chunk...)

	for {
		sc1, len1 := findNextStartCode(sp.buf, 0)
		if sc1 < 0 {
			// Retain up to 3 trailing bytes in case a start code straddles chunk boundaries.
			if len(sp.buf) > 3 {
				sp.buf = append(sp.buf[:0], sp.buf[len(sp.buf)-3:]...)
			}
			return
		}
		sc2, _ := findNextStartCode(sp.buf, sc1+len1)
		if sc2 < 0 {
			if sc1 > 0 {
				sp.buf = append(sp.buf[:0], sp.buf[sc1:]...)
			}
			return
		}
		nalu := sp.buf[sc1+len1 : sc2]
		sp.pushNALU(nalu)
		sp.buf = append(sp.buf[:0], sp.buf[sc2:]...)
	}
}

func (sp *annexBAUSplitter) Flush() {
	if sc1, len1 := findNextStartCode(sp.buf, 0); sc1 >= 0 && sc1+len1 < len(sp.buf) {
		sp.pushNALU(sp.buf[sc1+len1:])
		sp.buf = sp.buf[:0]
	}
	sp.flushAU()
}

func (sp *annexBAUSplitter) pushNALU(nalu []byte) {
	if len(nalu) == 0 {
		return
	}
	isVCL, startsNewAU := classifyAnnexBNALU(sp.codec, nalu, sp.hasVCL)
	if startsNewAU && len(sp.curAU) > 0 {
		sp.flushAU()
	}
	sp.curAU = append(sp.curAU, 0, 0, 0, 1)
	sp.curAU = append(sp.curAU, nalu...)
	if isVCL {
		sp.hasVCL = true
	}
}

func (sp *annexBAUSplitter) flushAU() {
	if len(sp.curAU) == 0 || !sp.hasVCL {
		sp.curAU = sp.curAU[:0]
		sp.hasVCL = false
		return
	}
	var (
		normalized []byte
		isKey      bool
	)
	if sp.codec == protocol.StreamCodecHEVC {
		normalized, isKey = sp.hevcCache.ProcessAccessUnit(sp.curAU)
	} else {
		normalized, isKey = sp.h264Cache.ProcessAccessUnit(sp.curAU)
	}
	if sp.onFrame != nil && len(normalized) > 0 {
		sp.onFrame(normalized, isKey)
	}
	sp.curAU = sp.curAU[:0]
	sp.hasVCL = false
}

func classifyAnnexBNALU(codec protocol.StreamCodec, nalu []byte, hasVCL bool) (isVCL bool, startsNewAU bool) {
	if codec == protocol.StreamCodecHEVC {
		if len(nalu) < 2 {
			return false, false
		}
		nalType := (nalu[0] >> 1) & 0x3F
		switch {
		case nalType == 35 || nalType == 32 || nalType == 33 || nalType == 34 || nalType == 39:
			return false, hasVCL
		case nalType <= 21:
			// H.265 §7.3.6.1: first_slice_segment_in_pic_flag is MSB of byte 2.
			firstSlice := len(nalu) > 2 && (nalu[2]&0x80) != 0
			return true, hasVCL && firstSlice
		default:
			return false, false
		}
	}
	// H.264
	nalType := nalu[0] & 0x1F
	switch nalType {
	case 9, 7, 8, 6:
		return false, hasVCL
	case 1, 5:
		// H.264 §7.3.3: first_mb_in_slice == 0 encodes as leading 1 bit (0x80) in Exp-Golomb ue(v).
		firstSlice := len(nalu) > 1 && (nalu[1]&0x80) != 0
		return true, hasVCL && firstSlice
	default:
		return false, false
	}
}

func findNextStartCode(data []byte, from int) (idx int, scLen int) {
	n := len(data)
	for i := from; i+2 < n; i++ {
		if data[i] == 0 && data[i+1] == 0 {
			if data[i+2] == 1 {
				return i, 3
			}
			if i+3 < n && data[i+2] == 0 && data[i+3] == 1 {
				return i, 4
			}
		}
	}
	return -1, 0
}

func readAnnexBStream(r io.Reader, codec protocol.StreamCodec, onFrame func(payload []byte, isKey bool)) error {
	splitter := newAnnexBAUSplitter(codec, onFrame)
	buf := make([]byte, 32*1024)
	for {
		n, err := r.Read(buf)
		if n > 0 {
			splitter.Write(buf[:n])
		}
		if err != nil {
			splitter.Flush()
			return err
		}
	}
}

// readIVFStream parses a standard IVF container stream (32-byte DKIF header + 12-byte frame headers)
// for AV1 OBU temporal units and normalizes keyframes via AV1ParamCache.
func readIVFStream(r io.Reader, onFrame func(payload []byte, isKey bool)) error {
	var fileHdr [32]byte
	if _, err := io.ReadFull(r, fileHdr[:]); err != nil {
		return err
	}
	if string(fileHdr[0:4]) != "DKIF" {
		return fmt.Errorf("invalid IVF signature %q", string(fileHdr[0:4]))
	}
	var cache AV1ParamCache
	var frameHdr [12]byte
	var frameBuf []byte
	for {
		if _, err := io.ReadFull(r, frameHdr[:]); err != nil {
			return err
		}
		size := binary.LittleEndian.Uint32(frameHdr[0:4])
		if size == 0 || size > 4*1024*1024 {
			return fmt.Errorf("invalid IVF frame size %d", size)
		}
		if cap(frameBuf) < int(size) {
			frameBuf = make([]byte, size)
		} else {
			frameBuf = frameBuf[:size]
		}
		if _, err := io.ReadFull(r, frameBuf); err != nil {
			return err
		}
		normalized, isKey := cache.ProcessAccessUnit(frameBuf, false)
		if onFrame != nil && len(normalized) > 0 {
			onFrame(normalized, isKey)
		}
	}
}

// linuxAudioSource captures 48 kHz stereo system/game playback monitor audio on Linux via
// PipeWire/PulseAudio (`parec` on `.monitor` sink, falling back to `pw-record` sink capture)
// and encodes 20 ms IMA-ADPCM packets. It strictly refuses to record the default microphone.
type linuxAudioSource struct {
	parecPath    string
	pactlPath    string
	pwRecordPath string
	sourcePID    uint32

	mu     sync.Mutex
	cancel context.CancelFunc
	done   chan struct{}
	closed bool
}

func newLinuxAudioSource(parecPath, pactlPath, pwRecordPath string, sourcePID uint32) *linuxAudioSource {
	return &linuxAudioSource{
		parecPath:    parecPath,
		pactlPath:    pactlPath,
		pwRecordPath: pwRecordPath,
		sourcePID:    sourcePID,
	}
}

func (a *linuxAudioSource) Start(ctx context.Context, onFrame func(AudioFrame)) error {
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return nil
	}
	runCtx, cancel := context.WithCancel(ctx)
	a.cancel = cancel
	a.done = make(chan struct{})
	a.mu.Unlock()

	go a.runLoop(runCtx, onFrame)
	return nil
}

func (a *linuxAudioSource) Close() {
	a.mu.Lock()
	a.closed = true
	cancel := a.cancel
	done := a.done
	a.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if done != nil {
		select {
		case <-done:
		case <-time.After(2 * time.Second):
		}
	}
}

func parsePactlDefaultSinkFromInfo(infoOutput string) string {
	sc := bufio.NewScanner(strings.NewReader(infoOutput))
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if strings.HasPrefix(line, "Default Sink:") {
			sink := strings.TrimSpace(strings.TrimPrefix(line, "Default Sink:"))
			if sink != "" {
				return sink
			}
		}
	}
	return ""
}

func resolveLinuxMonitorDevice(pactlPath string) string {
	if pactlPath == "" {
		var err error
		pactlPath, err = exec.LookPath("pactl")
		if err != nil {
			return ""
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	out, err := exec.CommandContext(ctx, pactlPath, "get-default-sink").Output()
	cancel()
	if err == nil {
		if sink := strings.TrimSpace(string(out)); sink != "" {
			return sink + ".monitor"
		}
	}
	// Fallback for PulseAudio < 14.0 where `pactl get-default-sink` is unavailable.
	ctx2, cancel2 := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	infoCmd := exec.CommandContext(ctx2, pactlPath, "info")
	infoCmd.Env = append(os.Environ(), "LC_ALL=C", "LANG=C")
	infoOut, err := infoCmd.Output()
	cancel2()
	if err == nil {
		if sink := parsePactlDefaultSinkFromInfo(string(infoOut)); sink != "" {
			return sink + ".monitor"
		}
	}
	return ""
}

func buildLinuxAudioArgs(toolPath string, monitorDevice string) ([]string, bool) {
	base := filepath.Base(toolPath)
	if base == "pw-record" {
		// Explicitly capture desktop playback sink monitor as raw S16LE PCM rather than Sun .au big-endian.
		return []string{
			"--raw",
			"-P", "stream.capture.sink=true",
			"--latency", "20ms",
			"--format", "s16",
			"--rate", strconv.Itoa(StreamAudioSampleRate),
			"--channels", strconv.Itoa(StreamAudioChannels),
			"-",
		}, true
	}
	if monitorDevice == "" {
		// Refuse to run parec without an explicit .monitor device so we never silently record the user's mic.
		return nil, false
	}
	return []string{
		"--raw",
		"--format=s16le",
		fmt.Sprintf("--rate=%d", StreamAudioSampleRate),
		fmt.Sprintf("--channels=%d", StreamAudioChannels),
		"--latency-msec=20",
		"--device=" + monitorDevice,
	}, true
}

func selectLinuxAudioCommand(parecPath, pwRecordPath, monitorDevice string) (toolPath string, args []string, ok bool) {
	if parecPath != "" && monitorDevice != "" {
		if a, valid := buildLinuxAudioArgs(parecPath, monitorDevice); valid {
			return parecPath, a, true
		}
	}
	if pwRecordPath != "" {
		if a, valid := buildLinuxAudioArgs(pwRecordPath, ""); valid {
			return pwRecordPath, a, true
		}
	}
	return "", nil, false
}

// skipOptionalWAVHeader peeks at stdout and skips a RIFF/WAVE header if present (e.g. pw-record to '-').
func skipOptionalWAVHeader(r io.Reader) io.Reader {
	br := bufio.NewReaderSize(r, 8192)
	hdr, err := br.Peek(12)
	if err != nil || string(hdr[0:4]) != "RIFF" || string(hdr[8:12]) != "WAVE" {
		return br
	}
	_, _ = io.CopyN(io.Discard, br, 12)
	var chunkHdr [8]byte
	for i := 0; i < 16; i++ {
		if _, err := io.ReadFull(br, chunkHdr[:]); err != nil {
			return br
		}
		chunkID := string(chunkHdr[0:4])
		chunkSize := int64(binary.LittleEndian.Uint32(chunkHdr[4:8]))
		if chunkID == "data" {
			return br
		}
		if chunkSize < 0 || chunkSize > 1024*1024 {
			return br
		}
		if chunkSize%2 == 1 {
			chunkSize++
		}
		if _, err := io.CopyN(io.Discard, br, chunkSize); err != nil {
			return br
		}
	}
	return br
}

func (a *linuxAudioSource) runLoop(ctx context.Context, onFrame func(AudioFrame)) {
	defer close(a.done)

	monitor := ""
	if a.parecPath != "" {
		monitor = resolveLinuxMonitorDevice(a.pactlPath)
	}
	toolPath, args, ok := selectLinuxAudioCommand(a.parecPath, a.pwRecordPath, monitor)
	if !ok {
		return
	}

	cmd := exec.CommandContext(ctx, toolPath, args...)
	configureProcessGroupKill(cmd)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return
	}
	if err := cmd.Start(); err != nil {
		return
	}
	defer func() {
		if cmd.Process != nil {
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		}
		_ = cmd.Wait()
	}()

	pcmReader := skipOptionalWAVHeader(stdout)
	const frameBytes = StreamAudioFrameSamplesPerCh * StreamAudioChannels * 2 // 3840 bytes = 20ms stereo S16LE
	raw := make([]byte, frameBytes)
	pcm := make([]int16, StreamAudioFrameSamplesPerCh*StreamAudioChannels)
	codec := NewStereoADPCMCodec()
	startTime := time.Now()

	for ctx.Err() == nil {
		if _, err := io.ReadFull(pcmReader, raw); err != nil {
			return
		}
		for i := range pcm {
			pcm[i] = int16(binary.LittleEndian.Uint16(raw[i*2 : i*2+2]))
		}
		encoded := codec.Encode(pcm)
		if len(encoded) == 0 {
			continue
		}
		onFrame(AudioFrame{
			TimestampUs: uint32(time.Since(startTime).Microseconds()),
			SampleRate:  StreamAudioSampleRate,
			Channels:    StreamAudioChannels,
			Payload:     encoded,
		})
	}
}

type limitedBuffer struct {
	buf *bytes.Buffer
	max int
}

func (l *limitedBuffer) Write(p []byte) (int, error) {
	if l.buf.Len() < l.max {
		rem := l.max - l.buf.Len()
		if len(p) > rem {
			_, _ = l.buf.Write(p[:rem])
		} else {
			_, _ = l.buf.Write(p)
		}
	}
	return len(p), nil
}
