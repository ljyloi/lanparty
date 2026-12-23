package voice

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	_ "embed"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/ljyloi/lanparty/pkg/protocol"
	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
	"github.com/tetratelabs/wazero/imports/wasi_snapshot_preview1"
)

//go:embed wasm/libopus.wasm.gz
var libopusWasmGZ []byte

const (
	opusAppVoIP            = 2048 // OPUS_APPLICATION_VOIP
	opusBandwidthFullband  = 1105 // OPUS_BANDWIDTH_FULLBAND (20 kHz audio band)
	opusDefaultBitrateKbps = 64
	opusDefaultComplexity  = 5 // Fast VoIP preset (~0.4ms encode / ~0.2ms decode per 20ms frame)
	opusMaxFrameSamples    = 2880
	opusMaxPacketBytes     = 1500
	opusDefaultLossPerc    = 10
)

var (
	opusRuntimeOnce sync.Once
	opusRuntime     wazero.Runtime
	opusCompiled    wazero.CompiledModule
	opusRuntimeErr  error
)

func getCompiledOpusModule() (wazero.Runtime, wazero.CompiledModule, error) {
	opusRuntimeOnce.Do(func() {
		gr, err := gzip.NewReader(bytes.NewReader(libopusWasmGZ))
		if err != nil {
			opusRuntimeErr = fmt.Errorf("open embedded libopus.wasm.gz: %w", err)
			return
		}
		raw, err := io.ReadAll(gr)
		_ = gr.Close()
		if err != nil {
			opusRuntimeErr = fmt.Errorf("decompress embedded libopus.wasm.gz: %w", err)
			return
		}
		ctx := context.Background()
		rt := wazero.NewRuntime(ctx)
		if _, err := wasi_snapshot_preview1.Instantiate(ctx, rt); err != nil {
			_ = rt.Close(ctx)
			opusRuntimeErr = fmt.Errorf("instantiate wasi for libopus: %w", err)
			return
		}
		cm, err := rt.CompileModule(ctx, raw)
		if err != nil {
			_ = rt.Close(ctx)
			opusRuntimeErr = fmt.Errorf("compile libopus.wasm: %w", err)
			return
		}
		opusRuntime = rt
		opusCompiled = cm
	})
	return opusRuntime, opusCompiled, opusRuntimeErr
}

// Opus48kCodec implements a zero-CGO, thread-safe, 48 kHz Fullband mono Opus encoder/decoder
// backed by libopus 1.5.2 running in an isolated per-instance wazero WebAssembly module.
//
// Each instance owns its own wazero.Module and pre-allocated linear-memory scratch buffers so
// concurrent peers decode in parallel with zero cross-peer lock contention and zero per-frame
// WASM heap allocations.
type Opus48kCodec struct {
	mu     sync.Mutex
	closed bool

	mod api.Module

	fnMalloc        api.Function
	fnFree          api.Function
	fnEncSize       api.Function
	fnEncInit       api.Function
	fnEncode        api.Function
	fnSetBitrate    api.Function
	fnSetComplexity api.Function
	fnSetMaxBW      api.Function
	fnSetFEC        api.Function
	fnSetLossPerc   api.Function
	fnSetVBR        api.Function
	fnDecSize       api.Function
	fnDecInit       api.Function
	fnDecode        api.Function

	encPtr uint32
	decPtr uint32
	pcmPtr uint32 // pre-allocated int16 scratch buffer (opusMaxFrameSamples * 2 bytes)
	pktPtr uint32 // pre-allocated packet scratch buffer (opusMaxPacketBytes bytes)

	bitrateKbps int
}

// NewOpus48kCodec creates a stateful 48 kHz Fullband mono Opus codec (VoIP mode, In-Band FEC enabled).
// Call Close() when the codec is no longer needed to release its isolated WASM module instance.
func NewOpus48kCodec(bitrateKbps int) (*Opus48kCodec, error) {
	if bitrateKbps <= 0 {
		bitrateKbps = opusDefaultBitrateKbps
	}
	if bitrateKbps < 16 {
		bitrateKbps = 16
	} else if bitrateKbps > 128 {
		bitrateKbps = 128
	}

	rt, cm, err := getCompiledOpusModule()
	if err != nil {
		return nil, err
	}

	ctx := context.Background()
	modCfg := wazero.NewModuleConfig().
		WithName("").
		WithStartFunctions("_initialize").
		WithRandSource(rand.Reader)
	mod, err := rt.InstantiateModule(ctx, cm, modCfg)
	if err != nil {
		return nil, fmt.Errorf("instantiate libopus module: %w", err)
	}

	c := &Opus48kCodec{
		mod:             mod,
		fnMalloc:        mod.ExportedFunction("malloc"),
		fnFree:          mod.ExportedFunction("free"),
		fnEncSize:       mod.ExportedFunction("opus_encoder_get_size"),
		fnEncInit:       mod.ExportedFunction("opus_encoder_init"),
		fnEncode:        mod.ExportedFunction("opus_encode"),
		fnSetBitrate:    mod.ExportedFunction("bridge_encoder_set_bitrate"),
		fnSetComplexity: mod.ExportedFunction("bridge_encoder_set_complexity"),
		fnSetMaxBW:      mod.ExportedFunction("bridge_encoder_set_max_bandwidth"),
		fnSetFEC:        mod.ExportedFunction("bridge_encoder_set_inband_fec"),
		fnSetLossPerc:   mod.ExportedFunction("bridge_encoder_set_packet_loss_perc"),
		fnSetVBR:        mod.ExportedFunction("bridge_encoder_set_vbr"),
		fnDecSize:       mod.ExportedFunction("opus_decoder_get_size"),
		fnDecInit:       mod.ExportedFunction("opus_decoder_init"),
		fnDecode:        mod.ExportedFunction("opus_decode"),
		bitrateKbps:     bitrateKbps,
	}

	if c.fnMalloc == nil || c.fnFree == nil || c.fnEncSize == nil || c.fnEncInit == nil ||
		c.fnEncode == nil || c.fnDecSize == nil || c.fnDecInit == nil || c.fnDecode == nil {
		_ = mod.Close(ctx)
		return nil, errors.New("libopus.wasm missing required exports")
	}

	if err := c.initStates(ctx, bitrateKbps); err != nil {
		_ = c.Close()
		return nil, err
	}
	return c, nil
}

func (c *Opus48kCodec) initStates(ctx context.Context, bitrateKbps int) error {
	alloc := func(size uint32) (uint32, error) {
		res, err := c.fnMalloc.Call(ctx, uint64(size))
		if err != nil {
			return 0, err
		}
		ptr := uint32(res[0])
		if ptr == 0 {
			return 0, errors.New("libopus wasm malloc returned NULL")
		}
		return ptr, nil
	}

	// Pre-allocate scratch buffers once for zero per-frame allocations.
	var err error
	if c.pcmPtr, err = alloc(opusMaxFrameSamples * 2); err != nil {
		return fmt.Errorf("alloc pcm scratch: %w", err)
	}
	if c.pktPtr, err = alloc(opusMaxPacketBytes); err != nil {
		return fmt.Errorf("alloc pkt scratch: %w", err)
	}

	// Initialize 48 kHz mono encoder (VoIP application, Fullband 20 kHz, In-Band FEC).
	encSizeRes, err := c.fnEncSize.Call(ctx, 1)
	if err != nil {
		return fmt.Errorf("opus_encoder_get_size: %w", err)
	}
	if c.encPtr, err = alloc(uint32(encSizeRes[0])); err != nil {
		return fmt.Errorf("alloc opus encoder: %w", err)
	}
	initRes, err := c.fnEncInit.Call(ctx, uint64(c.encPtr), SampleRate, 1, opusAppVoIP)
	if err != nil {
		return fmt.Errorf("opus_encoder_init: %w", err)
	}
	if int32(initRes[0]) != 0 {
		return fmt.Errorf("opus_encoder_init error code %d", int32(initRes[0]))
	}
	if c.fnSetBitrate != nil {
		_, _ = c.fnSetBitrate.Call(ctx, uint64(c.encPtr), uint64(bitrateKbps*1000))
	}
	if c.fnSetComplexity != nil {
		_, _ = c.fnSetComplexity.Call(ctx, uint64(c.encPtr), opusDefaultComplexity)
	}
	if c.fnSetMaxBW != nil {
		_, _ = c.fnSetMaxBW.Call(ctx, uint64(c.encPtr), opusBandwidthFullband)
	}
	if c.fnSetVBR != nil {
		_, _ = c.fnSetVBR.Call(ctx, uint64(c.encPtr), 1)
	}
	if c.fnSetFEC != nil {
		_, _ = c.fnSetFEC.Call(ctx, uint64(c.encPtr), 1)
	}
	if c.fnSetLossPerc != nil {
		_, _ = c.fnSetLossPerc.Call(ctx, uint64(c.encPtr), opusDefaultLossPerc)
	}

	// Initialize 48 kHz mono decoder.
	decSizeRes, err := c.fnDecSize.Call(ctx, 1)
	if err != nil {
		return fmt.Errorf("opus_decoder_get_size: %w", err)
	}
	if c.decPtr, err = alloc(uint32(decSizeRes[0])); err != nil {
		return fmt.Errorf("alloc opus decoder: %w", err)
	}
	decInitRes, err := c.fnDecInit.Call(ctx, uint64(c.decPtr), SampleRate, 1)
	if err != nil {
		return fmt.Errorf("opus_decoder_init: %w", err)
	}
	if int32(decInitRes[0]) != 0 {
		return fmt.Errorf("opus_decoder_init error code %d", int32(decInitRes[0]))
	}
	return nil
}

// ID returns protocol.VoiceCodecOpus.
func (c *Opus48kCodec) ID() protocol.VoiceCodec {
	return protocol.VoiceCodecOpus
}

// SetBitrate updates the live Opus encoder target bitrate in kbps (default 64, clamped to [16, 128]).
func (c *Opus48kCodec) SetBitrate(kbps int) {
	if kbps <= 0 {
		kbps = opusDefaultBitrateKbps
	} else if kbps < 16 {
		kbps = 16
	} else if kbps > 128 {
		kbps = 128
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.encPtr == 0 || c.fnSetBitrate == nil || c.bitrateKbps == kbps {
		return
	}
	if res, err := c.fnSetBitrate.Call(context.Background(), uint64(c.encPtr), uint64(kbps*1000)); err == nil && int32(res[0]) == 0 {
		c.bitrateKbps = kbps
	}
}

// Encode encodes a 48 kHz mono int16 PCM frame (typically 960 samples = 20 ms) into a raw Opus packet.
func (c *Opus48kCodec) Encode(pcm48k []int16) []byte {
	n := len(pcm48k)
	if n == 0 || n > opusMaxFrameSamples {
		return nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.mod == nil || c.encPtr == 0 {
		return nil
	}

	mem := c.mod.Memory()
	pcmBuf, ok := mem.Read(c.pcmPtr, uint32(n*2))
	if !ok {
		return nil
	}
	for i, s := range pcm48k {
		binary.LittleEndian.PutUint16(pcmBuf[i*2:i*2+2], uint16(s))
	}

	res, err := c.fnEncode.Call(
		context.Background(),
		uint64(c.encPtr),
		uint64(c.pcmPtr),
		uint64(n),
		uint64(c.pktPtr),
		opusMaxPacketBytes,
	)
	if err != nil {
		return nil
	}
	pktLen := int32(res[0])
	if pktLen <= 0 || pktLen > opusMaxPacketBytes {
		return nil
	}
	raw, ok := mem.Read(c.pktPtr, uint32(pktLen))
	if !ok {
		return nil
	}
	out := make([]byte, pktLen)
	copy(out, raw)
	return out
}

// Decode decodes a raw 48 kHz mono Opus packet into int16 PCM samples.
func (c *Opus48kCodec) Decode(data []byte) ([]int16, error) {
	if len(data) == 0 || len(data) > opusMaxPacketBytes {
		return nil, ErrInvalidEncodedFrame
	}
	return c.decodeInternal(data, opusMaxFrameSamples, 0)
}

// DecodeFEC recovers a lost previous frame using In-Band FEC embedded in the next Opus packet.
func (c *Opus48kCodec) DecodeFEC(nextPacket []byte, frameSamples int) ([]int16, error) {
	if len(nextPacket) == 0 || len(nextPacket) > opusMaxPacketBytes {
		return nil, ErrInvalidEncodedFrame
	}
	if frameSamples <= 0 || frameSamples > opusMaxFrameSamples {
		frameSamples = FrameSamples
	}
	return c.decodeInternal(nextPacket, frameSamples, 1)
}

// DecodePLC generates a smooth Packet Loss Concealment frame when an Opus packet is lost.
func (c *Opus48kCodec) DecodePLC(frameSamples int) ([]int16, error) {
	if frameSamples <= 0 || frameSamples > opusMaxFrameSamples {
		frameSamples = FrameSamples
	}
	return c.decodeInternal(nil, frameSamples, 0)
}

func (c *Opus48kCodec) decodeInternal(data []byte, frameSamples int, decodeFEC uint64) ([]int16, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.mod == nil || c.decPtr == 0 {
		return nil, errors.New("opus codec closed")
	}

	mem := c.mod.Memory()
	var dataPtr uint64
	var dataLen uint64
	if len(data) > 0 {
		pktBuf, ok := mem.Read(c.pktPtr, uint32(len(data)))
		if !ok {
			return nil, errors.New("opus wasm packet buffer out of range")
		}
		copy(pktBuf, data)
		dataPtr = uint64(c.pktPtr)
		dataLen = uint64(len(data))
	}

	res, err := c.fnDecode.Call(
		context.Background(),
		uint64(c.decPtr),
		dataPtr,
		dataLen,
		uint64(c.pcmPtr),
		uint64(frameSamples),
		decodeFEC,
	)
	if err != nil {
		return nil, fmt.Errorf("opus_decode: %w", err)
	}
	decoded := int32(res[0])
	if decoded <= 0 || decoded > opusMaxFrameSamples {
		return nil, fmt.Errorf("%w (opus error %d)", ErrInvalidEncodedFrame, decoded)
	}

	pcmBuf, ok := mem.Read(c.pcmPtr, uint32(decoded*2))
	if !ok {
		return nil, errors.New("opus wasm pcm buffer out of range")
	}
	out := make([]int16, decoded)
	for i := range out {
		out[i] = int16(binary.LittleEndian.Uint16(pcmBuf[i*2 : i*2+2]))
	}
	return out, nil
}

// Close releases the isolated WASM module instance owned by this codec.
func (c *Opus48kCodec) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	mod := c.mod
	c.mod = nil
	c.encPtr = 0
	c.decPtr = 0
	c.pcmPtr = 0
	c.pktPtr = 0
	c.mu.Unlock()
	if mod != nil {
		return mod.Close(context.Background())
	}
	return nil
}
