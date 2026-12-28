package stream

import (
	"errors"
	"fmt"

	"github.com/ljyloi/lanparty/internal/agent/opuswasm"
)

const (
	// StreamAudioOpusBitrateKbps is the locked 48 kHz Fullband stereo Opus target bitrate (~16 KB/s,
	// saving ~68% audio bandwidth vs 387 kbps stereo ADPCM while delivering transparent game/music audio).
	StreamAudioOpusBitrateKbps = 128
)

// StereoOpusCodec wraps a dedicated isolated wazero libopus 1.5.2 instance configured for
// 48 kHz Fullband stereo game audio (OPUS_APPLICATION_AUDIO, 128 kbps VBR, In-Band FEC enabled
// for Hybrid/SILK frames with smooth native CELT PLC fallback when running CELT-only).
type StereoOpusCodec struct {
	inner *opuswasm.Codec
}

// NewStereoOpusCodec creates a 48 kHz stereo Fullband Opus encoder/decoder for live stream game audio.
func NewStereoOpusCodec(bitrateKbps int) (*StereoOpusCodec, error) {
	inner, err := opuswasm.NewCodec(opuswasm.Config{
		Channels:        StreamAudioChannels,
		Application:     opuswasm.AppAudio,
		BitrateKbps:     bitrateKbps,
		DefaultBitrate:  StreamAudioOpusBitrateKbps,
		MinBitrateKbps:  32,
		MaxBitrateKbps:  256,
		Complexity:      opuswasm.DefaultComplexity,
		PacketLossPerc:  opuswasm.DefaultLossPerc,
		EnableInBandFEC: true,
	})
	if err != nil {
		return nil, err
	}
	return &StereoOpusCodec{inner: inner}, nil
}

// Encode compresses one interleaved 48 kHz stereo PCM16 frame (e.g. 960 samples/ch = 1920 int16 = 20 ms).
func (c *StereoOpusCodec) Encode(interleaved []int16) []byte {
	return c.inner.Encode(interleaved)
}

// Decode decodes a raw stereo Opus packet into interleaved 48 kHz int16 PCM (L, R, L, R...).
func (c *StereoOpusCodec) Decode(data []byte) ([]int16, error) {
	pcm, err := c.inner.Decode(data)
	if err != nil {
		return nil, wrapStreamOpusErr(err)
	}
	return pcm, nil
}

// DecodeFEC attempts to recover a lost previous 20 ms stereo frame from nextPacket's LBRR In-Band FEC
// when present (e.g. Hybrid/SILK frames); at 128 kbps fullband stereo AppAudio (CELT-only), libopus
// gracefully falls back to smooth CELT packet loss concealment.
func (c *StereoOpusCodec) DecodeFEC(nextPacket []byte, frameSamplesPerCh int) ([]int16, error) {
	pcm, err := c.inner.DecodeFEC(nextPacket, frameSamplesPerCh)
	if err != nil {
		return nil, wrapStreamOpusErr(err)
	}
	return pcm, nil
}

// DecodePLC conceals a lost 20 ms stereo frame smoothly when FEC is unavailable.
func (c *StereoOpusCodec) DecodePLC(frameSamplesPerCh int) ([]int16, error) {
	pcm, err := c.inner.DecodePLC(frameSamplesPerCh)
	if err != nil {
		return nil, wrapStreamOpusErr(err)
	}
	return pcm, nil
}

// Close releases the isolated WASM module instance owned by this codec.
func (c *StereoOpusCodec) Close() error {
	return c.inner.Close()
}

func wrapStreamOpusErr(err error) error {
	if errors.Is(err, opuswasm.ErrInvalidFrame) {
		return fmt.Errorf("%w: %v", ErrInvalidAudioPacket, err)
	}
	return err
}
