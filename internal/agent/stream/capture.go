package stream

import (
	"encoding/binary"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

// CodecSwitchableSource is an optional interface implemented by native multi-codec FrameSources
// (Windows Media Foundation and macOS VideoToolbox) to hot-switch between AV1, HEVC, and H.264
// when the server's NegotiatedCodec changes as viewers join or leave.
type CodecSwitchableSource interface {
	SetCodec(codec protocol.StreamCodec)
}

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

	// BT.601 studio-swing integer coefficients (matches Windows Media Foundation / VideoToolbox NV12 default).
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
	return c.ProcessAccessUnitWithHint(annexB, false)
}

// ProcessAccessUnitWithHint inspects an H.264 Annex-B byte stream, caches SPS/PPS, and guarantees
// inline SPS->PPS on IDR frames or frames explicitly marked as clean points by the platform encoder.
func (c *H264ParamCache) ProcessAccessUnitWithHint(annexB []byte, cleanPointHint bool) (normalized []byte, isIDR bool) {
	if len(annexB) < 4 {
		return annexB, cleanPointHint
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
	if cleanPointHint {
		isIDR = true
	}

	if isIDR && (!hasSPS || !hasPPS) && len(c.sps) > 0 && len(c.pps) > 0 {
		// Rebuild in canonical SPS -> PPS -> remaining NALUs order so PPS never precedes SPS.
		out := make([]byte, 0, len(c.sps)+len(c.pps)+len(annexB))
		out = append(out, c.sps...)
		out = append(out, c.pps...)
		for _, nalu := range nalus {
			if len(nalu) == 0 {
				continue
			}
			t := nalu[0] & 0x1F
			if t == 7 || t == 8 {
				continue
			}
			out = append(out, 0, 0, 0, 1)
			out = append(out, nalu...)
		}
		return out, true
	}
	return annexB, isIDR
}

// HEVCParamCache extracts VPS/SPS/PPS from Annex-B HEVC (H.265) access units and guarantees every
// IRAP keyframe (IDR_W_RADL=19, IDR_N_LP=20, CRA_NUT=21) carries inline VPS+SPS+PPS.
type HEVCParamCache struct {
	vps []byte // includes 0x00 0x00 0x00 0x01 start code
	sps []byte
	pps []byte
}

// ProcessAccessUnit inspects an HEVC Annex-B byte stream, updates cached VPS/SPS/PPS, detects IRAP
// keyframes, and prepends missing VPS/SPS/PPS onto IRAP keyframes in canonical VPS->SPS->PPS order.
func (c *HEVCParamCache) ProcessAccessUnit(annexB []byte) (normalized []byte, isKey bool) {
	return c.ProcessAccessUnitWithHint(annexB, false)
}

// ProcessAccessUnitWithHint inspects an HEVC Annex-B byte stream, caches VPS/SPS/PPS, detects IRAP
// keyframes (BLA 16-18, IDR 19-20, CRA 21) or platform clean-point hints, and guarantees inline VPS->SPS->PPS.
func (c *HEVCParamCache) ProcessAccessUnitWithHint(annexB []byte, cleanPointHint bool) (normalized []byte, isKey bool) {
	if len(annexB) < 5 {
		return annexB, cleanPointHint
	}
	var hasVPS, hasSPS, hasPPS bool
	nalus := splitAnnexBNALUs(annexB)
	for _, nalu := range nalus {
		if len(nalu) < 2 {
			continue
		}
		nalType := (nalu[0] >> 1) & 0x3F
		switch nalType {
		case 32: // VPS
			hasVPS = true
			c.vps = prependStartCode(nalu)
		case 33: // SPS
			hasSPS = true
			c.sps = prependStartCode(nalu)
		case 34: // PPS
			hasPPS = true
			c.pps = prependStartCode(nalu)
		case 16, 17, 18, 19, 20, 21: // BLA_W_LP..BLA_N_LP, IDR_W_RADL, IDR_N_LP, CRA_NUT
			isKey = true
		}
	}
	if cleanPointHint {
		isKey = true
	}

	if isKey && (!hasVPS || !hasSPS || !hasPPS) && len(c.vps) > 0 && len(c.sps) > 0 && len(c.pps) > 0 {
		out := make([]byte, 0, len(c.vps)+len(c.sps)+len(c.pps)+len(annexB))
		out = append(out, c.vps...)
		out = append(out, c.sps...)
		out = append(out, c.pps...)
		for _, nalu := range nalus {
			if len(nalu) < 2 {
				continue
			}
			t := (nalu[0] >> 1) & 0x3F
			if t == 32 || t == 33 || t == 34 {
				continue
			}
			out = append(out, 0, 0, 0, 1)
			out = append(out, nalu...)
		}
		return out, true
	}
	return annexB, isKey
}

// ConvertLengthPrefixedToAnnexB converts AVCC/HVCC length-prefixed NALU buffers (as output by Apple
// VideoToolbox CMSampleBuffers) into a 4-byte Annex-B start-code stream, optionally prepending
// parameter sets (SPS/PPS or VPS/SPS/PPS) on keyframes.
func ConvertLengthPrefixedToAnnexB(data []byte, nalLenSize int, paramSets [][]byte) []byte {
	if nalLenSize <= 0 || nalLenSize > 4 {
		nalLenSize = 4
	}
	total := len(data)
	for _, ps := range paramSets {
		total += 4 + len(ps)
	}
	out := make([]byte, 0, total+16)
	for _, ps := range paramSets {
		if len(ps) == 0 {
			continue
		}
		out = append(out, 0, 0, 0, 1)
		out = append(out, ps...)
	}
	pos := 0
	for pos+nalLenSize <= len(data) {
		var naluLen int
		switch nalLenSize {
		case 4:
			raw := binary.BigEndian.Uint32(data[pos : pos+4])
			if raw > uint32(len(data)-pos-4) {
				return out
			}
			naluLen = int(raw)
		case 3:
			naluLen = int(data[pos])<<16 | int(data[pos+1])<<8 | int(data[pos+2])
		case 2:
			naluLen = int(binary.BigEndian.Uint16(data[pos : pos+2]))
		case 1:
			naluLen = int(data[pos])
		}
		pos += nalLenSize
		if naluLen <= 0 || naluLen > len(data)-pos {
			break
		}
		out = append(out, 0, 0, 0, 1)
		out = append(out, data[pos:pos+naluLen]...)
		pos += naluLen
	}
	return out
}

// AV1ParamCache caches the most recent AV1 OBU_SEQUENCE_HEADER (type 1) and guarantees every
// AV1 keyframe carries an inline Sequence Header OBU even if the hardware MFT omits it after frame 0.
type AV1ParamCache struct {
	seqHdr       []byte // full OBU bytes (header + optional ext + LEB128 size + payload)
	reducedStill bool
}

// ProcessAccessUnit scans an AV1 low-overhead OBU temporal unit, caches any OBU_SEQUENCE_HEADER,
// detects keyframes (via Sequence Header, MFSampleExtension_CleanPoint hint, or OBU frame_type==KEY_FRAME),
// and injects the cached Sequence Header into keyframes that omit it.
func (c *AV1ParamCache) ProcessAccessUnit(obu []byte, cleanPointHint bool) (normalized []byte, isKey bool) {
	pos := 0
	hasSeqHdr := false
	hasKeyFrameOBU := false
	insertOffset := 0
	sawLeadingTD := false

	for pos < len(obu) {
		obuStart := pos
		hdr := obu[pos]
		pos++
		if (hdr & 0x80) != 0 {
			return obu, cleanPointHint
		}
		obuType := (hdr >> 3) & 0x0F
		hasExt := (hdr & 0x04) != 0
		hasSize := (hdr & 0x02) != 0
		if hasExt {
			if pos >= len(obu) {
				break
			}
			pos++
		}

		payloadStart := pos
		var payloadEnd int
		if hasSize {
			var size uint64
			var shift uint
			valid := false
			for i := 0; i < 8 && pos < len(obu); i++ {
				b := obu[pos]
				pos++
				size |= uint64(b&0x7F) << shift
				if (b & 0x80) == 0 {
					valid = true
					break
				}
				shift += 7
			}
			if !valid || size > uint64(len(obu)-pos) {
				break
			}
			payloadStart = pos
			payloadEnd = pos + int(size)
			pos = payloadEnd
		} else {
			payloadEnd = len(obu)
			pos = payloadEnd
		}

		switch obuType {
		case 2: // OBU_TEMPORAL_DELIMITER
			if obuStart == 0 {
				sawLeadingTD = true
				insertOffset = payloadEnd
			}
		case 1: // OBU_SEQUENCE_HEADER
			hasSeqHdr = true
			c.seqHdr = append(c.seqHdr[:0], obu[obuStart:payloadEnd]...)
			if payloadEnd > payloadStart {
				// AV1 spec 5.5.1: seq_profile(3), still_picture(1), reduced_still_picture_header(1)
				c.reducedStill = (obu[payloadStart] & 0x08) != 0
			}
		case 3, 6: // OBU_FRAME_HEADER, OBU_FRAME
			if len(c.seqHdr) > 0 && !c.reducedStill && payloadEnd > payloadStart {
				// AV1 spec 5.9.2: show_existing_frame(1)=0 and frame_type(2)=0 (KEY_FRAME)
				if (obu[payloadStart] & 0xE0) == 0 {
					hasKeyFrameOBU = true
				}
			}
		}
		if !hasSize {
			break
		}
	}

	isKey = hasSeqHdr || hasKeyFrameOBU || cleanPointHint
	if isKey && !hasSeqHdr && len(c.seqHdr) > 0 {
		if !sawLeadingTD {
			insertOffset = 0
		}
		out := make([]byte, 0, len(c.seqHdr)+len(obu))
		out = append(out, obu[:insertOffset]...)
		out = append(out, c.seqHdr...)
		out = append(out, obu[insertOffset:]...)
		return out, true
	}
	return obu, isKey
}

// IsAV1Keyframe scans an AV1 low-overhead OBU temporal unit and returns true if it carries a
// Sequence Header OBU (type 1), which hardware AV1 encoders prepend to every keyframe / random access point.
func IsAV1Keyframe(obu []byte) bool {
	var cache AV1ParamCache
	_, isKey := cache.ProcessAccessUnit(obu, false)
	return isKey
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
