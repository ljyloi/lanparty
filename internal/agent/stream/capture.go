package stream

import "github.com/ljyloi/lanparty/pkg/protocol"

// CaptureTarget describes a capturable display, game window, or synthetic test source.
type CaptureTarget struct {
	ID          string `json:"id"`
	Kind        string `json:"kind"` // "monitor" | "window" | "synthetic"
	Title       string `json:"title"`
	ProcessName string `json:"process_name,omitempty"`
	PID         uint32 `json:"pid,omitempty"`
	Width       int    `json:"width"`
	Height      int    `json:"height"`
	IsPrimary   bool   `json:"is_primary,omitempty"`
}

// PlatformCapabilities summarizes native capture & hardware encode support on the current OS.
type PlatformCapabilities struct {
	OS                   string                 `json:"os"`
	NativeCapture        bool                   `json:"native_capture"`
	ProcessAudioLoopback bool                   `json:"process_audio_loopback"`
	HardwareEncoders     []protocol.StreamCodec `json:"hardware_encoders"`
	EncoderLabel         string                 `json:"encoder_label"`
}

// SyntheticCaptureTarget returns the always-available Stage 1 test pattern capture source.
func SyntheticCaptureTarget() CaptureTarget {
	return CaptureTarget{
		ID:     "synthetic",
		Kind:   "synthetic",
		Title:  "Stage-1 联调测试画面（无显卡依赖）",
		Width:  1280,
		Height: 720,
	}
}

// ConvertBGRAToNV12 converts a top-down 32-bit BGRA framebuffer (with srcStride bytes per row)
// into a packed NV12 buffer (dstW*dstH Y plane followed by dstW*dstH/2 interleaved UV plane).
// If srcW/srcH differs from dstW/dstH, performs fast nearest/box scaling into even dst dimensions.
func ConvertBGRAToNV12(bgra []byte, srcW, srcH, srcStride int, dst []byte, dstW, dstH int) []byte {
	dstW &= ^1
	dstH &= ^1
	if srcW <= 0 || srcH <= 0 || dstW <= 0 || dstH <= 0 {
		return nil
	}
	if srcStride < srcW*4 {
		srcStride = srcW * 4
	}
	if len(bgra) < srcH*srcStride {
		return nil
	}

	ySize := dstW * dstH
	total := ySize + ySize/2
	if cap(dst) < total {
		dst = make([]byte, total)
	} else {
		dst = dst[:total]
	}

	yPlane := dst[:ySize]
	uvPlane := dst[ySize:]

	// BT.601 studio-swing integer coefficients (matches Windows Media Foundation NV12 default).
	// Y  = (( 66*R + 129*G +  25*B + 128) >> 8) + 16
	// U  = ((-38*R -  74*G + 112*B + 128) >> 8) + 128
	// V  = ((112*R -  94*G -  18*B + 128) >> 8) + 128
	sameSize := srcW == dstW && srcH == dstH
	for y := 0; y < dstH; y += 2 {
		sy0 := y
		sy1 := y + 1
		if !sameSize {
			sy0 = (y * srcH) / dstH
			sy1 = ((y + 1) * srcH) / dstH
			if sy1 >= srcH {
				sy1 = srcH - 1
			}
		}
		row0 := bgra[sy0*srcStride : sy0*srcStride+srcW*4]
		row1 := bgra[sy1*srcStride : sy1*srcStride+srcW*4]
		yRow0 := yPlane[y*dstW : (y+1)*dstW]
		yRow1 := yPlane[(y+1)*dstW : (y+2)*dstW]
		uvRow := uvPlane[(y/2)*dstW : (y/2+1)*dstW]

		for x := 0; x < dstW; x += 2 {
			sx0 := x
			sx1 := x + 1
			if !sameSize {
				sx0 = (x * srcW) / dstW
				sx1 = ((x + 1) * srcW) / dstW
				if sx1 >= srcW {
					sx1 = srcW - 1
				}
			}
			o00 := sx0 * 4
			o01 := sx1 * 4

			b00, g00, r00 := int(row0[o00]), int(row0[o00+1]), int(row0[o00+2])
			b01, g01, r01 := int(row0[o01]), int(row0[o01+1]), int(row0[o01+2])
			b10, g10, r10 := int(row1[o00]), int(row1[o00+1]), int(row1[o00+2])
			b11, g11, r11 := int(row1[o01]), int(row1[o01+1]), int(row1[o01+2])

			yRow0[x] = byte(((66*r00 + 129*g00 + 25*b00 + 128) >> 8) + 16)
			yRow0[x+1] = byte(((66*r01 + 129*g01 + 25*b01 + 128) >> 8) + 16)
			yRow1[x] = byte(((66*r10 + 129*g10 + 25*b10 + 128) >> 8) + 16)
			yRow1[x+1] = byte(((66*r11 + 129*g11 + 25*b11 + 128) >> 8) + 16)

			// 2x2 average chroma for crisp, artifact-free 4:2:0 subsampling.
			rAvg := (r00 + r01 + r10 + r11 + 2) >> 2
			gAvg := (g00 + g01 + g10 + g11 + 2) >> 2
			bAvg := (b00 + b01 + b10 + b11 + 2) >> 2

			uvRow[x] = byte(((-38*rAvg - 74*gAvg + 112*bAvg + 128) >> 8) + 128)
			uvRow[x+1] = byte(((112*rAvg - 94*gAvg - 18*bAvg + 128) >> 8) + 128)
		}
	}
	return dst
}

// H264ParamCache extracts SPS/PPS from Annex-B H.264 access units and guarantees every IDR keyframe
// carries inline SPS+PPS so late-joining or failed-over viewers decode immediately without black screen.
type H264ParamCache struct {
	sps []byte // includes 0x00 0x00 0x00 0x01 start code
	pps []byte // includes 0x00 0x00 0x00 0x01 start code
}

// ProcessAccessUnit inspects an H.264 Annex-B byte stream, updates cached SPS/PPS, reports whether
// it contains an IDR slice (NAL type 5), and prepends cached SPS+PPS onto IDR frames if missing.
func (c *H264ParamCache) ProcessAccessUnit(annexB []byte) (normalized []byte, isIDR bool) {
	if len(annexB) < 4 {
		return annexB, false
	}
	var hasSPS, hasPPS bool
	nalus := splitAnnexBNALUs(annexB)
	for _, nalu := range nalus {
		if len(nalu) == 0 {
			continue
		}
		nalType := nalu[0] & 0x1F
		switch nalType {
		case 7: // SPS
			hasSPS = true
			c.sps = prependStartCode(nalu)
		case 8: // PPS
			hasPPS = true
			c.pps = prependStartCode(nalu)
		case 5: // IDR slice
			isIDR = true
		}
	}

	if isIDR && (!hasSPS || !hasPPS) && len(c.sps) > 0 && len(c.pps) > 0 {
		out := make([]byte, 0, len(c.sps)+len(c.pps)+len(annexB))
		if !hasSPS {
			out = append(out, c.sps...)
		}
		if !hasPPS {
			out = append(out, c.pps...)
		}
		out = append(out, annexB...)
		return out, true
	}
	return annexB, isIDR
}

func prependStartCode(nalu []byte) []byte {
	out := make([]byte, 4+len(nalu))
	out[0], out[1], out[2], out[3] = 0, 0, 0, 1
	copy(out[4:], nalu)
	return out
}

// splitAnnexBNALUs splits a 3-byte (00 00 01) or 4-byte (00 00 00 01) Annex-B stream into raw NALU slices.
func splitAnnexBNALUs(data []byte) [][]byte {
	var out [][]byte
	n := len(data)
	findStart := func(from int) (pos, scLen int) {
		for i := from; i+3 <= n; i++ {
			if data[i] == 0 && data[i+1] == 0 {
				if data[i+2] == 1 {
					return i, 3
				}
				if i+4 <= n && data[i+2] == 0 && data[i+3] == 1 {
					return i, 4
				}
			}
		}
		return -1, 0
	}

	pos, scLen := findStart(0)
	if pos < 0 {
		return nil
	}
	for pos >= 0 {
		nalStart := pos + scLen
		nextPos, nextLen := findStart(nalStart)
		var nalEnd int
		if nextPos < 0 {
			nalEnd = n
		} else {
			nalEnd = nextPos
		}
		if nalStart < nalEnd {
			out = append(out, data[nalStart:nalEnd])
		}
		pos, scLen = nextPos, nextLen
	}
	return out
}
