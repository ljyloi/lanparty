package voice

import (
	"errors"
	"fmt"
	"sync"

	"github.com/ljyloi/lanparty/internal/agent/opuswasm"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

const (
	opusDefaultBitrateKbps = 64
	opusMaxPacketBytes     = opuswasm.MaxPacketBytes
)

// Opus48kCodec implements a zero-CGO, thread-safe, 48 kHz Fullband mono Opus encoder/decoder
// backed by libopus 1.5.2 running in an isolated per-instance wazero WebAssembly module.
type Opus48kCodec struct {
	mu          sync.Mutex
	inner       *opuswasm.Codec
	bitrateKbps int
}

// NewOpus48kCodec creates a stateful 48 kHz Fullband mono Opus codec (VoIP mode, In-Band FEC enabled).
// Call Close() when the codec is no longer needed to release its isolated WASM module instance.
func NewOpus48kCodec(bitrateKbps int) (*Opus48kCodec, error) {
	inner, err := opuswasm.NewCodec(opuswasm.Config{
		Channels:        1,
		Application:     opuswasm.AppVoIP,
		BitrateKbps:     bitrateKbps,
		DefaultBitrate:  opusDefaultBitrateKbps,
		MinBitrateKbps:  16,
		MaxBitrateKbps:  128,
		Complexity:      opuswasm.DefaultComplexity,
		PacketLossPerc:  opuswasm.DefaultLossPerc,
		EnableInBandFEC: true,
	})
	if err != nil {
		return nil, err
	}
	return &Opus48kCodec{
		inner:       inner,
		bitrateKbps: inner.BitrateKbps(),
	}, nil
}

// ID returns protocol.VoiceCodecOpus.
func (c *Opus48kCodec) ID() protocol.VoiceCodec {
	return protocol.VoiceCodecOpus
}

// SetBitrate updates the live Opus encoder target bitrate in kbps (default 64, clamped to [16, 128]).
func (c *Opus48kCodec) SetBitrate(kbps int) {
	c.inner.SetBitrate(kbps)
	c.mu.Lock()
	c.bitrateKbps = c.inner.BitrateKbps()
	c.mu.Unlock()
}

// Encode encodes a 48 kHz mono int16 PCM frame (typically 960 samples = 20 ms) into a raw Opus packet.
func (c *Opus48kCodec) Encode(pcm48k []int16) []byte {
	return c.inner.Encode(pcm48k)
}

// Decode decodes a raw 48 kHz mono Opus packet into int16 PCM samples.
func (c *Opus48kCodec) Decode(data []byte) ([]int16, error) {
	pcm, err := c.inner.Decode(data)
	if err != nil {
		return nil, wrapOpusDecodeErr(err)
	}
	return pcm, nil
}

// DecodeFEC recovers a lost previous frame using In-Band FEC embedded in the next Opus packet.
func (c *Opus48kCodec) DecodeFEC(nextPacket []byte, frameSamples int) ([]int16, error) {
	pcm, err := c.inner.DecodeFEC(nextPacket, frameSamples)
	if err != nil {
		return nil, wrapOpusDecodeErr(err)
	}
	return pcm, nil
}

// DecodePLC generates a smooth Packet Loss Concealment frame when an Opus packet is lost.
func (c *Opus48kCodec) DecodePLC(frameSamples int) ([]int16, error) {
	pcm, err := c.inner.DecodePLC(frameSamples)
	if err != nil {
		return nil, wrapOpusDecodeErr(err)
	}
	return pcm, nil
}

func wrapOpusDecodeErr(err error) error {
	if errors.Is(err, opuswasm.ErrInvalidFrame) {
		return fmt.Errorf("%w: %v", ErrInvalidEncodedFrame, err)
	}
	return err
}

// Close releases the isolated WASM module instance owned by this codec.
func (c *Opus48kCodec) Close() error {
	return c.inner.Close()
}
