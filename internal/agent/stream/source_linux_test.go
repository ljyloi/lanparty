//go:build linux && !android

package stream

import (
	"bytes"
	"encoding/binary"
	"strings"
	"testing"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestParseFFmpegEncodersPriorityAndVerification(t *testing.T) {
	sample := `
 Encoders:
 V..... libx264              libx264 H.264 / AVC / MPEG-4 AVC / MPEG-4 part 10
 V....D h264_vaapi           H.264/AVC (VAAPI)
 V....D hevc_vaapi           H.265/HEVC (VAAPI)
 V....D av1_vaapi            AV1 (VAAPI)
 V....D h264_nvenc           NVIDIA NVENC H.264 encoder
 V....D hevc_nvenc           NVIDIA NVENC hevc encoder
 V....D av1_nvenc            NVIDIA NVENC av1 encoder
`
	// NVIDIA + DRI: NVENC is first candidate per codec, with VA-API retained as secondary backend.
	nvPlan := parseFFmpegEncoders(sample, "/dev/dri/renderD128", true)
	if len(nvPlan.ByCodec[protocol.StreamCodecAV1]) != 2 || nvPlan.ByCodec[protocol.StreamCodecAV1][0].FFmpeg != "av1_nvenc" || nvPlan.ByCodec[protocol.StreamCodecAV1][1].FFmpeg != "av1_vaapi" {
		t.Fatalf("expected [av1_nvenc, av1_vaapi], got %+v", nvPlan.ByCodec[protocol.StreamCodecAV1])
	}
	if nvPlan.ByCodec[protocol.StreamCodecHEVC][0].FFmpeg != "hevc_nvenc" {
		t.Fatalf("expected hevc_nvenc first, got %+v", nvPlan.ByCodec[protocol.StreamCodecHEVC])
	}
	if nvPlan.ByCodec[protocol.StreamCodecH264][0].FFmpeg != "h264_nvenc" {
		t.Fatalf("expected h264_nvenc first, got %+v", nvPlan.ByCodec[protocol.StreamCodecH264])
	}
	if !strings.Contains(nvPlan.Label, "NVENC") {
		t.Fatalf("expected NVENC label, got %q", nvPlan.Label)
	}

	// Simulate RTX 30xx where av1_nvenc/av1_vaapi fail real 1-frame probe while hevc_nvenc & h264_nvenc pass.
	verified := verifyLinuxEncoderPlan(nvPlan, func(_, _ string, ch linuxEncoderChoice) bool {
		return ch.FFmpeg == "hevc_nvenc" || ch.FFmpeg == "h264_nvenc"
	})
	if len(verified.Order) != 2 || verified.Order[0] != protocol.StreamCodecHEVC || verified.Order[1] != protocol.StreamCodecH264 {
		t.Fatalf("expected verified order [hevc, h264] with AV1 filtered out, got %v", verified.Order)
	}
	if strings.Contains(verified.Label, "AV1") {
		t.Fatalf("verified label must not advertise failed AV1: %q", verified.Label)
	}

	// Headless / no GPU devices: falls back to bounded libx264 software H.264.
	swPlan := parseFFmpegEncoders(sample, "", false)
	if len(swPlan.Order) != 1 || swPlan.Order[0] != protocol.StreamCodecH264 {
		t.Fatalf("expected only H264 software fallback, got %v", swPlan.Order)
	}
	if swPlan.ByCodec[protocol.StreamCodecH264][0].FFmpeg != "libx264" || swPlan.ByCodec[protocol.StreamCodecH264][0].IsHW {
		t.Fatalf("expected libx264 non-HW fallback, got %+v", swPlan.ByCodec[protocol.StreamCodecH264])
	}
}

func TestParseXrandrAndWmctrlTargets(t *testing.T) {
	xrandrOut := `Screen 0: minimum 320 x 200, current 4480 x 1440, maximum 16384 x 16384
DP-1 connected primary 2560x1440+0+0 (normal left inverted right x axis y axis) 597mm x 336mm
HDMI-1 connected 1920x1080+2560+0 (normal left inverted right x axis y axis) 527mm x 296mm
DP-2 disconnected (normal left inverted right x axis y axis)
`
	mons := parseXrandrMonitors(xrandrOut)
	if len(mons) != 2 {
		t.Fatalf("expected 2 monitors, got %d: %+v", len(mons), mons)
	}
	if !mons[0].IsPrimary || mons[0].Width != 2560 || mons[0].Height != 1440 || mons[0].ID != "x11:monitor:DP-1:0,0,2560x1440" {
		t.Fatalf("unexpected primary monitor: %+v", mons[0])
	}
	if mons[1].IsPrimary || mons[1].ID != "x11:monitor:HDMI-1:2560,0,1920x1080" {
		t.Fatalf("unexpected secondary monitor: %+v", mons[1])
	}

	wmctrlOut := `0x04000001  0 12345  0 0 1920 1080 factorio.Factorio linux-box Factorio 2.0 - Nauvis
0x04000002  0 99999  0 0 1280 720  lanparty.LANParty linux-box LANParty
0x04000003 -1 11111  0 0 1920 40   panel.Panel       linux-box Top Bar
0x04000004  0 22222  0 0 100  80   tiny.Tiny         linux-box Tiny Popup
0x04000005  0 33333  0 0 1920 1080 steam app.Proton Game linux-box Project Zomboid
`
	wins := parseWmctrlWindowsWithHost(wmctrlOut, 99999, "linux-box")
	if len(wins) != 2 {
		t.Fatalf("expected 2 filtered windows, got %d: %+v", len(wins), wins)
	}
	if wins[0].ID != "x11:window:0x04000001" || wins[0].PID != 12345 || wins[0].ProcessName != "Factorio" || wins[0].Title != "Factorio 2.0 - Nauvis" {
		t.Fatalf("unexpected parsed window 0: %+v", wins[0])
	}
	if wins[1].ID != "x11:window:0x04000005" || wins[1].Title != "Project Zomboid" {
		t.Fatalf("expected space-in-WM_CLASS window title 'Project Zomboid', got %+v", wins[1])
	}
}

func TestBuildLinuxFFmpegArgs(t *testing.T) {
	args, err := buildLinuxFFmpegArgs(linuxFFmpegConfig{
		Display:     ":1",
		SourceID:    "x11:monitor:DP-1:0,0,2560x1440",
		DRIDevice:   "/dev/dri/renderD128",
		Choice:      linuxEncoderChoice{Codec: protocol.StreamCodecH264, FFmpeg: "h264_vaapi", Backend: linuxBackendVAAPI, IsHW: true},
		Width:       1920,
		Height:      1080,
		FPS:         60,
		BitrateKbps: 6000,
	})
	if err != nil {
		t.Fatalf("buildLinuxFFmpegArgs failed: %v", err)
	}
	joined := strings.Join(args, " ")
	for _, want := range []string{"-vaapi_device /dev/dri/renderD128", "-video_size 2560x1440", "-i :1+0,0", "-c:v h264_vaapi", "-profile:v main", "-bf 0", "-g 60", "-f h264 pipe:1"} {
		if !strings.Contains(joined, want) {
			t.Fatalf("missing %q in ffmpeg args: %s", want, joined)
		}
	}
	if strings.Contains(joined, "-rc_mode") {
		t.Fatalf("VA-API must not force -rc_mode CBR: %s", joined)
	}

	av1Args, err := buildLinuxFFmpegArgs(linuxFFmpegConfig{
		Display:     ":0",
		SourceID:    "x11:window:0x04000001",
		Choice:      linuxEncoderChoice{Codec: protocol.StreamCodecAV1, FFmpeg: "av1_nvenc", Backend: linuxBackendNVENC, IsHW: true},
		Width:       1280,
		Height:      720,
		FPS:         30,
		BitrateKbps: 2500,
	})
	if err != nil {
		t.Fatalf("buildLinuxFFmpegArgs AV1 failed: %v", err)
	}
	av1Joined := strings.Join(av1Args, " ")
	for _, want := range []string{"-window_id 0x04000001", "-c:v av1_nvenc", "-bf 0", "-f ivf pipe:1"} {
		if !strings.Contains(av1Joined, want) {
			t.Fatalf("missing %q in AV1 args: %s", want, av1Joined)
		}
	}
	if strings.Contains(av1Joined, "-zerolatency") || strings.Contains(av1Joined, "-forced-idr") {
		t.Fatalf("av1_nvenc must not receive H.264/HEVC-only flags: %s", av1Joined)
	}

	qsvArgs, err := buildLinuxFFmpegArgs(linuxFFmpegConfig{
		Display:     ":0",
		SourceID:    "x11:screen:0",
		DRIDevice:   "/dev/dri/renderD128",
		Choice:      linuxEncoderChoice{Codec: protocol.StreamCodecH264, FFmpeg: "h264_qsv", Backend: linuxBackendQSV, IsHW: true},
		Width:       1280,
		Height:      720,
		FPS:         30,
		BitrateKbps: 2500,
	})
	if err != nil {
		t.Fatalf("buildLinuxFFmpegArgs QSV failed: %v", err)
	}
	qsvJoined := strings.Join(qsvArgs, " ")
	if !strings.Contains(qsvJoined, "-qsv_device /dev/dri/renderD128") || !strings.Contains(qsvJoined, "-profile:v main") {
		t.Fatalf("unexpected QSV args: %s", qsvJoined)
	}
	if strings.Contains(qsvJoined, "-low_power") {
		t.Fatalf("QSV must not hardcode -low_power 1 (breaks Intel Gen9-11 without HuC): %s", qsvJoined)
	}
}

func TestLinuxSafeCodecDemotionX11DetectionAndAudioFallback(t *testing.T) {
	sample := `
 V..... libx264              H.264
 V....D h264_vaapi           VAAPI H.264
 V....D h264_nvenc           NVENC H.264
 V....D hevc_nvenc           NVENC HEVC
 V....D av1_nvenc            NVENC AV1
 V....D av1_vaapi            VAAPI AV1
`
	plan := parseFFmpegEncoders(sample, "/dev/dri/renderD128", true)
	src := newLinuxVideoSource(plan, "x11:screen:0", "monitor", "test", protocol.StreamCodecAV1, ABRTarget{Width: 1280, Height: 720, FPS: 30, BitrateKbps: 2500})

	// Multi-backend demotion for AV1 must try av1_nvenc -> av1_vaapi, then safely fall back to H.264
	// (NEVER silently jump to HEVC which non-HEVC viewers cannot decode!).
	failed := map[string]bool{}
	ch, ok := src.resolveChoice(protocol.StreamCodecAV1, failed)
	if !ok || ch.FFmpeg != "av1_nvenc" {
		t.Fatalf("expected av1_nvenc first, got %+v", ch)
	}
	failed["av1_nvenc"] = true
	ch, ok = src.resolveChoice(protocol.StreamCodecAV1, failed)
	if !ok || ch.FFmpeg != "av1_vaapi" {
		t.Fatalf("expected secondary AV1 backend av1_vaapi, got %+v", ch)
	}
	failed["av1_vaapi"] = true
	ch, ok = src.resolveChoice(protocol.StreamCodecAV1, failed)
	if !ok || ch.Codec != protocol.StreamCodecH264 || ch.FFmpeg != "h264_nvenc" {
		t.Fatalf("expected safe demotion from AV1 directly to H.264 (h264_nvenc), got %+v", ch)
	}
	failed["h264_nvenc"] = true
	ch, ok = src.resolveChoice(protocol.StreamCodecAV1, failed)
	if !ok || ch.FFmpeg != "h264_vaapi" {
		t.Fatalf("expected secondary H.264 backend h264_vaapi, got %+v", ch)
	}
	failed["h264_vaapi"] = true
	ch, ok = src.resolveChoice(protocol.StreamCodecAV1, failed)
	if !ok || ch.FFmpeg != "libx264" {
		t.Fatalf("expected final demotion to libx264, got %+v", ch)
	}

	// Transient X11 capture error classification must not blacklist GPU encoders.
	if !isTransientX11CaptureError("[x11grab @ 0x1] XGetImage failed: BadMatch") {
		t.Fatal("expected BadMatch x11grab error to be classified as transient capture error")
	}
	if isTransientX11CaptureError("[av1_nvenc @ 0x1] Hardware does not support encoding at specified profile") {
		t.Fatal("encoder profile error must not be classified as transient X11 capture error")
	}

	// Audio safety: parec without .monitor falls back to pw-record (sink monitor) and never records mic.
	if _, ok := buildLinuxAudioArgs("/usr/bin/parec", ""); ok {
		t.Fatal("parec without monitor device must be refused to avoid microphone capture")
	}
	tool, args, ok := selectLinuxAudioCommand("/usr/bin/parec", "/usr/bin/pw-record", "")
	if !ok || tool != "/usr/bin/pw-record" || !strings.Contains(strings.Join(args, " "), "stream.capture.sink=true") || !strings.Contains(strings.Join(args, " "), "--raw") {
		t.Fatalf("expected automatic fallback to pw-record raw sink capture, got ok=%v tool=%q args=%v", ok, tool, args)
	}
	if sink := parsePactlDefaultSinkFromInfo("Server Name: pulseaudio\nDefault Sink: alsa_output.pci.analog-stereo\n"); sink != "alsa_output.pci.analog-stereo" {
		t.Fatalf("unexpected parsed Default Sink from pactl info: %q", sink)
	}

	// Incremental +15% ABR step-ups must eventually trigger FFmpeg reconfig once cumulative delta >= 25% of appliedTarget.
	src.mu.Lock()
	src.appliedTarget = ABRTarget{Width: 1280, Height: 720, FPS: 30, BitrateKbps: 2000}
	src.hasApplied = true
	src.target = src.appliedTarget
	src.drainReconfigLocked()
	src.mu.Unlock()

	src.SetTarget(ABRTarget{Width: 1280, Height: 720, FPS: 30, BitrateKbps: 2300}) // +15%
	select {
	case <-src.reconfigCh:
		t.Fatal("15% delta should not trigger premature FFmpeg restart")
	default:
	}
	src.SetTarget(ABRTarget{Width: 1280, Height: 720, FPS: 30, BitrateKbps: 2645}) // +32.25% cumulative vs applied 2000
	select {
	case <-src.reconfigCh:
	default:
		t.Fatal("cumulative >=25% bitrate step-up vs appliedTarget must trigger FFmpeg reconfig")
	}
}

func TestAnnexBAUSplitterH264AndHEVC(t *testing.T) {
	// H.264 stream: [SPS][PPS][IDR first slice][IDR second slice] [P-frame] [IDR without SPS/PPS]
	h264Stream := bytes.Buffer{}
	writeSC := func(nalu ...byte) {
		h264Stream.Write([]byte{0, 0, 0, 1})
		h264Stream.Write(nalu)
	}
	writeSC(0x67, 0x4D, 0x00, 0x2A)       // SPS
	writeSC(0x68, 0xEE, 0x3C, 0x80)       // PPS
	writeSC(0x65, 0x88, 0x84, 0x00, 0x11) // IDR slice 0 (first_mb_in_slice=0 -> 0x88 has MSB 1)
	writeSC(0x65, 0x20, 0x99, 0xAA)       // IDR slice 1 (first_mb_in_slice!=0 -> 0x20 has MSB 0; stays in same AU!)
	writeSC(0x41, 0x9A, 0x01, 0x02)       // P-frame slice 0 (new AU)
	writeSC(0x65, 0x88, 0x99, 0x77)       // Second IDR without inline SPS/PPS (cache must inject them!)

	type emittedFrame struct {
		payload []byte
		isKey   bool
	}
	var got []emittedFrame
	sp := newAnnexBAUSplitter(protocol.StreamCodecH264, func(payload []byte, isKey bool) {
		cp := append([]byte(nil), payload...)
		got = append(got, emittedFrame{payload: cp, isKey: isKey})
	})
	// Feed in awkward 7-byte chunks to verify boundary handling.
	raw := h264Stream.Bytes()
	for i := 0; i < len(raw); i += 7 {
		end := i + 7
		if end > len(raw) {
			end = len(raw)
		}
		sp.Write(raw[i:end])
	}
	sp.Flush()

	if len(got) != 3 {
		t.Fatalf("expected 3 H.264 access units, got %d", len(got))
	}
	if !got[0].isKey || got[1].isKey || !got[2].isKey {
		t.Fatalf("unexpected H.264 keyframe flags: [%v, %v, %v]", got[0].isKey, got[1].isKey, got[2].isKey)
	}
	if !bytes.Contains(got[2].payload, []byte{0, 0, 0, 1, 0x67, 0x4D, 0x00, 0x2A}) {
		t.Fatalf("expected cached SPS prepended to second IDR frame")
	}

	// HEVC stream: [VPS][SPS][PPS][IDR_W_RADL first slice][TRAIL_R first slice]
	hevcStream := bytes.Buffer{}
	writeHEVC := func(nalu ...byte) {
		hevcStream.Write([]byte{0, 0, 0, 1})
		hevcStream.Write(nalu)
	}
	writeHEVC(0x40, 0x01, 0x0C, 0x01)       // VPS (type 32)
	writeHEVC(0x42, 0x01, 0x01, 0x60)       // SPS (type 33)
	writeHEVC(0x44, 0x01, 0xC1, 0x72)       // PPS (type 34)
	writeHEVC(0x26, 0x01, 0xAF, 0x08)       // IDR_W_RADL (type 19, byte2 MSB=1)
	writeHEVC(0x02, 0x01, 0xD0, 0x11, 0x22) // TRAIL_R (type 1, byte2 MSB=1)

	got = got[:0]
	hevcSp := newAnnexBAUSplitter(protocol.StreamCodecHEVC, func(payload []byte, isKey bool) {
		cp := append([]byte(nil), payload...)
		got = append(got, emittedFrame{payload: cp, isKey: isKey})
	})
	hevcSp.Write(hevcStream.Bytes())
	hevcSp.Flush()

	if len(got) != 2 || !got[0].isKey || got[1].isKey {
		t.Fatalf("expected 2 HEVC AUs [key, delta], got %d", len(got))
	}
}

func TestReadIVFStreamAV1(t *testing.T) {
	var buf bytes.Buffer
	var hdr [32]byte
	copy(hdr[0:4], "DKIF")
	copy(hdr[8:12], "AV01")
	buf.Write(hdr[:])

	// Frame 1: Sequence Header OBU (type 1, has_size=1, size=2) + Keyframe OBU (type 6, has_size=1, size=2, byte0=0x00)
	f1 := []byte{0x0A, 0x02, 0x00, 0x00, 0x32, 0x02, 0x00, 0xAA}
	// Frame 2: Inter frame OBU (type 6, has_size=1, size=2, frame_type=1 -> 0x20)
	f2 := []byte{0x32, 0x02, 0x20, 0xBB}

	writeIVFFrame := func(payload []byte, pts uint64) {
		var fh [12]byte
		binary.LittleEndian.PutUint32(fh[0:4], uint32(len(payload)))
		binary.LittleEndian.PutUint64(fh[4:12], pts)
		buf.Write(fh[:])
		buf.Write(payload)
	}
	writeIVFFrame(f1, 0)
	writeIVFFrame(f2, 1)

	var keys []bool
	var sizes []int
	_ = readIVFStream(&buf, func(payload []byte, isKey bool) {
		keys = append(keys, isKey)
		sizes = append(sizes, len(payload))
	})
	if len(keys) != 2 || !keys[0] || keys[1] {
		t.Fatalf("expected 2 AV1 frames [key, inter], got %v", keys)
	}
	if sizes[0] != len(f1) || sizes[1] != len(f2) {
		t.Fatalf("unexpected frame sizes %v", sizes)
	}
}
