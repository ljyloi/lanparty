package opuswasm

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

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
	"github.com/tetratelabs/wazero/imports/wasi_snapshot_preview1"
)

//go:embed wasm/libopus.wasm.gz
var libopusWasmGZ []byte

const (
	// AppVoIP selects OPUS_APPLICATION_VOIP (optimized for mono speech & In-Band FEC).
	AppVoIP = 2048
	// AppAudio selects OPUS_APPLICATION_AUDIO (optimized for fullband stereo game audio & music).
	AppAudio = 2049

	// BandwidthFullband selects OPUS_BANDWIDTH_FULLBAND (20 kHz audio band at 48 kHz sample rate).
	BandwidthFullband = 1105

	SampleRate48k     = 48000
	FrameSamples20ms  = 960
	MaxFrameSamplesCh = 2880 // 60 ms at 48 kHz per channel
	MaxPacketBytes    = 1500
	DefaultComplexity = 5
	DefaultLossPerc   = 10
)

var (
	ErrInvalidFrame = errors.New("invalid opus encoded frame")
	ErrCodecClosed  = errors.New("opus codec closed")
)

var (
	runtimeOnce sync.Once
	prewarmOnce sync.Once
	runtimeInst wazero.Runtime
	compiledMod wazero.CompiledModule
	runtimeErr  error
)

// Prewarm kicks off one-shot background decompression and compilation of the embedded
// libopus.wasm module so subsequent NewCodec calls on audio capture/receive threads avoid
// first-frame compilation latency.
func Prewarm() {
	prewarmOnce.Do(func() {
		go func() {
			_, _, _ = getCompiledModule()
		}()
	})
}

// getCompiledModule decompresses and compiles the embedded libopus.wasm once per process.
func getCompiledModule() (wazero.Runtime, wazero.CompiledModule, error) {
	runtimeOnce.Do(func() {
		gr, err := gzip.NewReader(bytes.NewReader(libopusWasmGZ))
		if err != nil {
			runtimeErr = fmt.Errorf("open embedded libopus.wasm.gz: %w", err)
			return
		}
		raw, err := io.ReadAll(gr)
		_ = gr.Close()
		if err != nil {
			runtimeErr = fmt.Errorf("decompress embedded libopus.wasm.gz: %w", err)
			return
		}
		ctx := context.Background()
		rt := wazero.NewRuntime(ctx)
		if _, err := wasi_snapshot_preview1.Instantiate(ctx, rt); err != nil {
			_ = rt.Close(ctx)
			runtimeErr = fmt.Errorf("instantiate wasi for libopus: %w", err)
			return
		}
		cm, err := rt.CompileModule(ctx, raw)
		if err != nil {
			_ = rt.Close(ctx)
			runtimeErr = fmt.Errorf("compile libopus.wasm: %w", err)
			return
		}
		runtimeInst = rt
		compiledMod = cm
	})
	return runtimeInst, compiledMod, runtimeErr
}

// Config configures a zero-CGo 48 kHz Fullband Opus encoder/decoder instance.
type Config struct {
	Channels        int // 1 (mono) or 2 (stereo)
	Application     int // AppVoIP or AppAudio
	BitrateKbps     int // target bitrate in kbps
	DefaultBitrate  int // fallback bitrate when BitrateKbps <= 0
	MinBitrateKbps  int
	MaxBitrateKbps  int
	Complexity      int
	PacketLossPerc  int
	EnableInBandFEC bool
}

// Codec implements a thread-safe, isolated per-instance wazero libopus 1.5.2 encoder/decoder
// supporting both 48 kHz mono VoIP and 48 kHz stereo game audio with zero per-frame WASM malloc.
type Codec struct {
	mu     sync.Mutex
	closed bool

	channels       int
	defaultBitrate int
	minBitrate     int
	maxBitrate     int
	bitrateKbps    int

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
	pcmPtr uint32 // pre-allocated int16 scratch buffer (MaxFrameSamplesCh * channels * 2 bytes)
	pktPtr uint32 // pre-allocated packet scratch buffer (MaxPacketBytes bytes)
}

// NewCodec creates a new isolated wazero libopus codec instance.
func NewCodec(cfg Config) (*Codec, error) {
	if cfg.Channels != 1 && cfg.Channels != 2 {
		return nil, fmt.Errorf("unsupported opus channel count %d", cfg.Channels)
	}
	if cfg.Application != AppVoIP && cfg.Application != AppAudio {
		if cfg.Channels == 2 {
			cfg.Application = AppAudio
		} else {
			cfg.Application = AppVoIP
		}
	}
	if cfg.DefaultBitrate <= 0 {
		if cfg.Channels == 2 {
			cfg.DefaultBitrate = 128
		} else {
			cfg.DefaultBitrate = 64
		}
	}
	if cfg.MinBitrateKbps <= 0 {
		if cfg.Channels == 2 {
			cfg.MinBitrateKbps = 32
		} else {
			cfg.MinBitrateKbps = 16
		}
	}
	if cfg.MaxBitrateKbps <= 0 {
		if cfg.Channels == 2 {
			cfg.MaxBitrateKbps = 256
		} else {
			cfg.MaxBitrateKbps = 128
		}
	}
	if cfg.Complexity <= 0 {
		cfg.Complexity = DefaultComplexity
	}
	if cfg.PacketLossPerc <= 0 {
		cfg.PacketLossPerc = DefaultLossPerc
	}

	bitrate := clampBitrate(cfg.BitrateKbps, cfg.DefaultBitrate, cfg.MinBitrateKbps, cfg.MaxBitrateKbps)

	rt, cm, err := getCompiledModule()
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

	c := &Codec{
		channels:        cfg.Channels,
		defaultBitrate:  cfg.DefaultBitrate,
		minBitrate:      cfg.MinBitrateKbps,
		maxBitrate:      cfg.MaxBitrateKbps,
		bitrateKbps:     bitrate,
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
	}

	if c.fnMalloc == nil || c.fnFree == nil || c.fnEncSize == nil || c.fnEncInit == nil ||
		c.fnEncode == nil || c.fnDecSize == nil || c.fnDecInit == nil || c.fnDecode == nil {
		_ = mod.Close(ctx)
		return nil, errors.New("libopus.wasm missing required exports")
	}

	if err := c.initStates(ctx, cfg, bitrate); err != nil {
		_ = c.Close()
		return nil, err
	}
	return c, nil
}

func clampBitrate(kbps, def, minKbps, maxKbps int) int {
	if kbps <= 0 {
		kbps = def
	}
	if kbps < minKbps {
		return minKbps
	}
	if kbps > maxKbps {
		return maxKbps
	}
	return kbps
}

func (c *Codec) initStates(ctx context.Context, cfg Config, bitrateKbps int) error {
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

	var err error
	if c.pcmPtr, err = alloc(uint32(MaxFrameSamplesCh * c.channels * 2)); err != nil {
		return fmt.Errorf("alloc pcm scratch: %w", err)
	}
	if c.pktPtr, err = alloc(MaxPacketBytes); err != nil {
		return fmt.Errorf("alloc pkt scratch: %w", err)
	}

	encSizeRes, err := c.fnEncSize.Call(ctx, uint64(c.channels))
	if err != nil {
		return fmt.Errorf("opus_encoder_get_size: %w", err)
	}
	if c.encPtr, err = alloc(uint32(encSizeRes[0])); err != nil {
		return fmt.Errorf("alloc opus encoder: %w", err)
	}
	initRes, err := c.fnEncInit.Call(ctx, uint64(c.encPtr), SampleRate48k, uint64(c.channels), uint64(cfg.Application))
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
		_, _ = c.fnSetComplexity.Call(ctx, uint64(c.encPtr), uint64(cfg.Complexity))
	}
	if c.fnSetMaxBW != nil {
		_, _ = c.fnSetMaxBW.Call(ctx, uint64(c.encPtr), BandwidthFullband)
	}
	if c.fnSetVBR != nil {
		_, _ = c.fnSetVBR.Call(ctx, uint64(c.encPtr), 1)
	}
	if c.fnSetFEC != nil {
		fecVal := uint64(0)
		if cfg.EnableInBandFEC {
			fecVal = 1
		}
		_, _ = c.fnSetFEC.Call(ctx, uint64(c.encPtr), fecVal)
	}
	if c.fnSetLossPerc != nil && cfg.EnableInBandFEC {
		_, _ = c.fnSetLossPerc.Call(ctx, uint64(c.encPtr), uint64(cfg.PacketLossPerc))
	}

	decSizeRes, err := c.fnDecSize.Call(ctx, uint64(c.channels))
	if err != nil {
		return fmt.Errorf("opus_decoder_get_size: %w", err)
	}
	if c.decPtr, err = alloc(uint32(decSizeRes[0])); err != nil {
		return fmt.Errorf("alloc opus decoder: %w", err)
	}
	decInitRes, err := c.fnDecInit.Call(ctx, uint64(c.decPtr), SampleRate48k, uint64(c.channels))
	if err != nil {
		return fmt.Errorf("opus_decoder_init: %w", err)
	}
	if int32(decInitRes[0]) != 0 {
		return fmt.Errorf("opus_decoder_init error code %d", int32(decInitRes[0]))
	}
	return nil
}

// BitrateKbps returns the currently applied encoder bitrate in kbps.
func (c *Codec) BitrateKbps() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.bitrateKbps
}

// SetBitrate updates the live Opus encoder target bitrate in kbps.
func (c *Codec) SetBitrate(kbps int) {
	kbps = clampBitrate(kbps, c.defaultBitrate, c.minBitrate, c.maxBitrate)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.encPtr == 0 || c.fnSetBitrate == nil || c.bitrateKbps == kbps {
		return
	}
	if res, err := c.fnSetBitrate.Call(context.Background(), uint64(c.encPtr), uint64(kbps*1000)); err == nil && int32(res[0]) == 0 {
		c.bitrateKbps = kbps
	}
}

// Encode encodes interleaved 48 kHz int16 PCM into a raw Opus packet.
// For stereo (channels=2), len(pcm) must be even (frameSamplesPerCh * 2).
func (c *Codec) Encode(pcm []int16) []byte {
	if len(pcm) == 0 || len(pcm)%c.channels != 0 {
		return nil
	}
	frameSamplesPerCh := len(pcm) / c.channels
	if frameSamplesPerCh <= 0 || frameSamplesPerCh > MaxFrameSamplesCh {
		return nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.mod == nil || c.encPtr == 0 {
		return nil
	}

	mem := c.mod.Memory()
	pcmBuf, ok := mem.Read(c.pcmPtr, uint32(len(pcm)*2))
	if !ok {
		return nil
	}
	for i, s := range pcm {
		binary.LittleEndian.PutUint16(pcmBuf[i*2:i*2+2], uint16(s))
	}

	res, err := c.fnEncode.Call(
		context.Background(),
		uint64(c.encPtr),
		uint64(c.pcmPtr),
		uint64(frameSamplesPerCh),
		uint64(c.pktPtr),
		MaxPacketBytes,
	)
	if err != nil {
		return nil
	}
	pktLen := int32(res[0])
	if pktLen <= 0 || pktLen > MaxPacketBytes {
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

// Decode decodes a raw Opus packet into interleaved 48 kHz int16 PCM samples.
func (c *Codec) Decode(data []byte) ([]int16, error) {
	if len(data) == 0 || len(data) > MaxPacketBytes {
		return nil, ErrInvalidFrame
	}
	return c.decodeInternal(data, MaxFrameSamplesCh, 0)
}

// DecodeFEC recovers a lost previous frame using In-Band FEC embedded in the next Opus packet.
func (c *Codec) DecodeFEC(nextPacket []byte, frameSamplesPerCh int) ([]int16, error) {
	if len(nextPacket) == 0 || len(nextPacket) > MaxPacketBytes {
		return nil, ErrInvalidFrame
	}
	if frameSamplesPerCh <= 0 || frameSamplesPerCh > MaxFrameSamplesCh {
		frameSamplesPerCh = FrameSamples20ms
	}
	return c.decodeInternal(nextPacket, frameSamplesPerCh, 1)
}

// DecodePLC generates a smooth Packet Loss Concealment frame when an Opus packet is lost.
func (c *Codec) DecodePLC(frameSamplesPerCh int) ([]int16, error) {
	if frameSamplesPerCh <= 0 || frameSamplesPerCh > MaxFrameSamplesCh {
		frameSamplesPerCh = FrameSamples20ms
	}
	return c.decodeInternal(nil, frameSamplesPerCh, 0)
}

func (c *Codec) decodeInternal(data []byte, frameSamplesPerCh int, decodeFEC uint64) ([]int16, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.mod == nil || c.decPtr == 0 {
		return nil, ErrCodecClosed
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
		uint64(frameSamplesPerCh),
		decodeFEC,
	)
	if err != nil {
		return nil, fmt.Errorf("opus_decode: %w", err)
	}
	decodedPerCh := int32(res[0])
	if decodedPerCh <= 0 || decodedPerCh > MaxFrameSamplesCh {
		return nil, fmt.Errorf("%w (opus error %d)", ErrInvalidFrame, decodedPerCh)
	}

	totalSamples := int(decodedPerCh) * c.channels
	pcmBuf, ok := mem.Read(c.pcmPtr, uint32(totalSamples*2))
	if !ok {
		return nil, errors.New("opus wasm pcm buffer out of range")
	}
	out := make([]int16, totalSamples)
	for i := range out {
		out[i] = int16(binary.LittleEndian.Uint16(pcmBuf[i*2 : i*2+2]))
	}
	return out, nil
}

// Close releases the isolated WASM module instance owned by this codec.
func (c *Codec) Close() error {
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
