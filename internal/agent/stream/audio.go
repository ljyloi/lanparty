package stream

import (
	"context"
	"encoding/binary"
	"errors"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

const (
	// StreamAudioSampleRate is the fixed stereo game audio sample rate (48 kHz).
	StreamAudioSampleRate = 48000
	// StreamAudioChannels is stereo (2 channels) for game live streaming.
	StreamAudioChannels = 2
	// StreamAudioFrameSamplesPerCh is 20 ms per channel at 48 kHz (960 samples).
	StreamAudioFrameSamplesPerCh = 960
	// streamAudioADPCMHeaderSize holds L/R initial predictor (int16) + step index (uint8) + reserved (uint8) = 8 bytes.
	streamAudioADPCMHeaderSize = 8
)

var (
	ErrInvalidAudioPacket = errors.New("invalid stream audio packet")
)

// AudioFrame is one 20 ms stereo 48 kHz game-audio frame ready for PacketAudio transmission.
// Platform capture sources populate PCM (interleaved L, R int16) so Engine can dynamically encode
// Stereo Opus (128 kbps) or legacy ADPCM based on viewer negotiation; custom sources/tests may also
// pass pre-encoded Payload directly.
type AudioFrame struct {
	TimestampUs uint32
	SampleRate  int
	Channels    int
	Codec       protocol.StreamAudioCodec
	PCM         []int16
	Payload     []byte
}

// DecodedAudio is one decoded stereo PCM16 frame delivered to the GUI audio player.
type DecodedAudio struct {
	StreamID    string
	TimestampUs uint32
	SampleRate  int
	Channels    int
	PCM         []int16 // interleaved L, R, L, R...
}

// AudioSource abstracts platform game-audio capture (e.g. Windows WASAPI Process Loopback).
type AudioSource interface {
	Start(ctx context.Context, onFrame func(AudioFrame)) error
	Close()
}

// Standard IMA-ADPCM tables (zero-CGo, sub-0.1ms stereo 48 kHz codec: 968 B per 20 ms packet).
var adpcmIndexTable = [16]int{
	-1, -1, -1, -1, 2, 4, 6, 8,
	-1, -1, -1, -1, 2, 4, 6, 8,
}

var adpcmStepTable = [89]int{
	7, 8, 9, 10, 11, 12, 13, 14, 16, 17,
	19, 21, 23, 25, 28, 31, 34, 37, 41, 45,
	50, 55, 60, 66, 73, 80, 88, 97, 107, 118,
	130, 143, 157, 173, 190, 209, 230, 253, 279, 307,
	337, 371, 408, 449, 494, 544, 598, 658, 724, 796,
	876, 963, 1060, 1166, 1282, 1411, 1552, 1707, 1878, 2066,
	2272, 2499, 2749, 3024, 3327, 3660, 4026, 4428, 4871, 5358,
	5894, 6484, 7132, 7845, 8630, 9493, 10442, 11487, 12635, 13899,
	15289, 16818, 18500, 20350, 22385, 24623, 27086, 29794, 32767,
}

// StereoADPCMCodec encodes/decodes self-contained 48 kHz stereo IMA-ADPCM frames.
// Each 20 ms stereo frame (960 samples/ch = 1920 samples) packs into 968 bytes (8B header + 960B nibbles),
// fitting inside a single 1200B UDP datagram with zero fragmentation and zero inter-packet drift on loss.
type StereoADPCMCodec struct {
	idxL int
	idxR int
}

// NewStereoADPCMCodec creates a stateful stereo IMA-ADPCM encoder/decoder.
func NewStereoADPCMCodec() *StereoADPCMCodec {
	return &StereoADPCMCodec{}
}

// Encode compresses interleaved stereo int16 PCM (L, R, L, R...) into a self-contained ADPCM payload.
func (c *StereoADPCMCodec) Encode(interleaved []int16) []byte {
	pairs := len(interleaved) / 2
	if pairs == 0 {
		return nil
	}
	// First pair is stored verbatim as L/R predictors in the 8-byte header; remaining pairs take 1 byte each (L low nibble, R high nibble).
	remPairs := pairs - 1
	out := make([]byte, streamAudioADPCMHeaderSize+remPairs)

	predL := int(interleaved[0])
	predR := int(interleaved[1])
	idxL := clampInt(c.idxL, 0, 88)
	idxR := clampInt(c.idxR, 0, 88)

	binary.BigEndian.PutUint16(out[0:2], uint16(int16(predL)))
	out[2] = byte(idxL)
	out[3] = 0
	binary.BigEndian.PutUint16(out[4:6], uint16(int16(predR)))
	out[6] = byte(idxR)
	out[7] = 0

	for i := 0; i < remPairs; i++ {
		sL := int(interleaved[(i+1)*2])
		sR := int(interleaved[(i+1)*2+1])
		nibL := adpcmEncodeSample(sL, &predL, &idxL)
		nibR := adpcmEncodeSample(sR, &predR, &idxR)
		out[streamAudioADPCMHeaderSize+i] = byte(nibL&0x0F) | byte((nibR&0x0F)<<4)
	}
	c.idxL = idxL
	c.idxR = idxR
	return out
}

// Decode expands a self-contained stereo ADPCM payload back into interleaved int16 PCM (L, R, L, R...).
func DecodeStereoADPCM(data []byte) ([]int16, error) {
	if len(data) < streamAudioADPCMHeaderSize {
		return nil, ErrInvalidAudioPacket
	}
	predL := int(int16(binary.BigEndian.Uint16(data[0:2])))
	idxL := int(data[2])
	predR := int(int16(binary.BigEndian.Uint16(data[4:6])))
	idxR := int(data[6])
	if idxL > 88 || idxR > 88 {
		return nil, ErrInvalidAudioPacket
	}
	remPairs := len(data) - streamAudioADPCMHeaderSize
	pcm := make([]int16, (remPairs+1)*2)
	pcm[0] = int16(predL)
	pcm[1] = int16(predR)
	for i := 0; i < remPairs; i++ {
		b := data[streamAudioADPCMHeaderSize+i]
		nibL := int(b & 0x0F)
		nibR := int((b >> 4) & 0x0F)
		pcm[(i+1)*2] = int16(adpcmDecodeSample(nibL, &predL, &idxL))
		pcm[(i+1)*2+1] = int16(adpcmDecodeSample(nibR, &predR, &idxR))
	}
	return pcm, nil
}

func adpcmEncodeSample(sample int, pred *int, idx *int) int {
	step := adpcmStepTable[*idx]
	diff := sample - *pred
	nibble := 0
	if diff < 0 {
		nibble = 8
		diff = -diff
	}
	vpdiff := step >> 3
	if diff >= step {
		nibble |= 4
		diff -= step
		vpdiff += step
	}
	step >>= 1
	if diff >= step {
		nibble |= 2
		diff -= step
		vpdiff += step
	}
	step >>= 1
	if diff >= step {
		nibble |= 1
		vpdiff += step
	}
	if nibble&8 != 0 {
		*pred -= vpdiff
	} else {
		*pred += vpdiff
	}
	*pred = clampInt(*pred, -32768, 32767)
	*idx = clampInt(*idx+adpcmIndexTable[nibble], 0, 88)
	return nibble
}

func adpcmDecodeSample(nibble int, pred *int, idx *int) int {
	step := adpcmStepTable[*idx]
	vpdiff := step >> 3
	if nibble&4 != 0 {
		vpdiff += step
	}
	if nibble&2 != 0 {
		vpdiff += step >> 1
	}
	if nibble&1 != 0 {
		vpdiff += step >> 2
	}
	if nibble&8 != 0 {
		*pred -= vpdiff
	} else {
		*pred += vpdiff
	}
	*pred = clampInt(*pred, -32768, 32767)
	*idx = clampInt(*idx+adpcmIndexTable[nibble&0x0F], 0, 88)
	return *pred
}

// ResampleFloat32ToStereo48kPCM16 converts interleaved float32 PCM from any device sample rate & channel count
// into 48 kHz stereo int16 PCM using fast linear interpolation (used by WASAPI Process Loopback).
func ResampleFloat32ToStereo48kPCM16(in []float32, srcRate, srcChannels int) []int16 {
	if len(in) == 0 || srcRate <= 0 || srcChannels <= 0 {
		return nil
	}
	inFrames := len(in) / srcChannels
	if inFrames == 0 {
		return nil
	}
	outFrames := inFrames
	if srcRate != StreamAudioSampleRate {
		outFrames = int(int64(inFrames) * StreamAudioSampleRate / int64(srcRate))
		if outFrames <= 0 {
			return nil
		}
	}
	out := make([]int16, outFrames*2)
	if srcRate == StreamAudioSampleRate && srcChannels == 2 {
		for i := 0; i < outFrames; i++ {
			out[i*2] = floatToInt16(in[i*2])
			out[i*2+1] = floatToInt16(in[i*2+1])
		}
		return out
	}

	step := float64(inFrames) / float64(outFrames)
	for i := 0; i < outFrames; i++ {
		pos := float64(i) * step
		idx0 := int(pos)
		if idx0 >= inFrames {
			idx0 = inFrames - 1
		}
		idx1 := idx0 + 1
		if idx1 >= inFrames {
			idx1 = inFrames - 1
		}
		frac := float32(pos - float64(idx0))

		l0 := in[idx0*srcChannels]
		l1 := in[idx1*srcChannels]
		l := l0 + (l1-l0)*frac

		var r float32
		if srcChannels >= 2 {
			r0 := in[idx0*srcChannels+1]
			r1 := in[idx1*srcChannels+1]
			r = r0 + (r1-r0)*frac
		} else {
			r = l
		}
		out[i*2] = floatToInt16(l)
		out[i*2+1] = floatToInt16(r)
	}
	return out
}

func floatToInt16(v float32) int16 {
	if v >= 1.0 {
		return 32767
	}
	if v <= -1.0 {
		return -32768
	}
	return int16(v * 32767.0)
}

func clampInt(v, lo, hi int) int {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}
