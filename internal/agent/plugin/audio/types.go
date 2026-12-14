package audio

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/ljyloi/lanparty/pkg/roomcrypto"
	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
)

const (
	// ABI is the required pure-numeric zero-GC C/Wasm ABI identifier for audio DSP plugins.
	ABI = "lp.audio.v1"

	// ABIVersion is the numeric version returned by lp_audio_abi_version().
	ABIVersion int32 = 1

	// Kind is the manifest kind for audio DSP plugins.
	Kind = "audio_dsp"

	// MaxFrames is the maximum per-block frame count supported by the lp.audio.v1 ABI.
	MaxFrames int32 = 1024

	// MaxWasmBytes bounds the size of an audio DSP Wasm module.
	MaxWasmBytes = 8 << 20 // 8 MiB

	// MaxManifestBytes bounds the size of a plugin manifest.json file.
	MaxManifestBytes = 256 << 10 // 256 KiB

	// MaxZipEntries bounds the number of entries in an imported plugin zip archive.
	MaxZipEntries = 64

	// MaxZipTotalBytes bounds the total uncompressed bytes extracted from a plugin zip archive.
	MaxZipTotalBytes = 16 << 20 // 16 MiB

	validationTimeout     = 2 * time.Second
	validationSampleRate  = float32(48000)
	validationBlockFrames = int32(128)
)

// ParamSpec describes one numeric parameter exposed by an audio DSP plugin.
type ParamSpec struct {
	ID      int32   `json:"id"`
	Key     string  `json:"key"`
	Label   string  `json:"label"`
	Type    string  `json:"type"`
	Min     float64 `json:"min"`
	Max     float64 `json:"max"`
	Step    float64 `json:"step"`
	Default float64 `json:"default"`
	Unit    string  `json:"unit"`
}

// Manifest describes an audio DSP plugin package.
type Manifest struct {
	ID          string      `json:"id"`
	Name        string      `json:"name"`
	Version     string      `json:"version"`
	Kind        string      `json:"kind"`
	ABI         string      `json:"abi"`
	Entry       string      `json:"entry"`
	Description string      `json:"description,omitempty"`
	Builtin     bool        `json:"builtin"`
	Params      []ParamSpec `json:"params"`
}

// PluginState stores persisted runtime toggle and parameter values for a plugin.
type PluginState struct {
	Enabled bool              `json:"enabled"`
	Params  map[int32]float64 `json:"params"`
}

// PluginInfo is the metadata + persisted state view of an installed audio DSP plugin.
type PluginInfo struct {
	Manifest Manifest    `json:"manifest"`
	State    PluginState `json:"state"`
}

// PluginBundle contains everything the WebView AudioWorklet needs to load and run an active DSP plugin.
type PluginBundle struct {
	Manifest   Manifest    `json:"manifest"`
	State      PluginState `json:"state"`
	WasmBase64 string      `json:"wasm_base64"`
}

// Clone returns a deep copy of Manifest.
func (m Manifest) Clone() Manifest {
	out := m
	if m.Params != nil {
		out.Params = make([]ParamSpec, len(m.Params))
		copy(out.Params, m.Params)
	}
	return out
}

// Clone returns a deep copy of PluginState.
func (s PluginState) Clone() PluginState {
	out := PluginState{
		Enabled: s.Enabled,
		Params:  make(map[int32]float64, len(s.Params)),
	}
	for k, v := range s.Params {
		out.Params[k] = v
	}
	return out
}

// Clone returns a deep copy of PluginInfo.
func (p PluginInfo) Clone() PluginInfo {
	return PluginInfo{
		Manifest: p.Manifest.Clone(),
		State:    p.State.Clone(),
	}
}

// Clone returns a deep copy of PluginBundle.
func (b PluginBundle) Clone() PluginBundle {
	return PluginBundle{
		Manifest:   b.Manifest.Clone(),
		State:      b.State.Clone(),
		WasmBase64: b.WasmBase64,
	}
}

// DefaultParams builds a default parameter map from a manifest's param specs.
func DefaultParams(m Manifest) map[int32]float64 {
	params := make(map[int32]float64, len(m.Params))
	for _, p := range m.Params {
		params[p.ID] = p.Default
	}
	return params
}

// ValidatePluginID verifies that a plugin ID is safe for use as a single directory name.
func ValidatePluginID(id string) error {
	if id == "" || len(id) > 128 {
		return errors.New("plugin id must be 1..128 characters")
	}
	if strings.ContainsAny(id, "/\\") {
		return errors.New("plugin id must not contain path separators")
	}
	if _, err := roomcrypto.ValidateRelativePath(id); err != nil {
		return fmt.Errorf("unsafe plugin id %q: %w", id, err)
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		isAlphaNum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		if !isAlphaNum && c != '.' && c != '_' && c != '-' {
			return fmt.Errorf("plugin id %q contains invalid character %q", id, c)
		}
	}
	if strings.Contains(id, "..") {
		return fmt.Errorf("plugin id %q must not contain '..'", id)
	}
	return nil
}

// ValidateManifest validates an audio DSP plugin manifest and normalizes clean entry paths.
func ValidateManifest(m *Manifest) error {
	if m == nil {
		return errors.New("manifest is nil")
	}
	if err := ValidatePluginID(m.ID); err != nil {
		return err
	}
	if strings.TrimSpace(m.Name) == "" || len(m.Name) > 128 {
		return errors.New("manifest name must be 1..128 characters")
	}
	if strings.TrimSpace(m.Version) == "" || len(m.Version) > 64 {
		return errors.New("manifest version must be 1..64 characters")
	}
	if m.Kind != Kind {
		return fmt.Errorf("unsupported plugin kind %q (want %q)", m.Kind, Kind)
	}
	if m.ABI != ABI {
		return fmt.Errorf("unsupported audio plugin abi %q (want %q)", m.ABI, ABI)
	}
	cleanEntry, err := roomcrypto.ValidateRelativePath(m.Entry)
	if err != nil {
		return fmt.Errorf("invalid manifest entry %q: %w", m.Entry, err)
	}
	if !strings.HasSuffix(strings.ToLower(cleanEntry), ".wasm") {
		return fmt.Errorf("manifest entry %q must be a .wasm file", m.Entry)
	}
	m.Entry = cleanEntry

	if len(m.Params) > 32 {
		return fmt.Errorf("too many params (%d > 32)", len(m.Params))
	}
	seenIDs := make(map[int32]struct{}, len(m.Params))
	seenKeys := make(map[string]struct{}, len(m.Params))
	for idx, p := range m.Params {
		if p.ID < 0 {
			return fmt.Errorf("param[%d] id must be >= 0", idx)
		}
		if _, dup := seenIDs[p.ID]; dup {
			return fmt.Errorf("duplicate param id %d", p.ID)
		}
		seenIDs[p.ID] = struct{}{}

		if strings.TrimSpace(p.Key) == "" || len(p.Key) > 64 {
			return fmt.Errorf("param[%d] key must be 1..64 characters", idx)
		}
		if _, dup := seenKeys[p.Key]; dup {
			return fmt.Errorf("duplicate param key %q", p.Key)
		}
		seenKeys[p.Key] = struct{}{}

		if strings.TrimSpace(p.Label) == "" || len(p.Label) > 64 {
			return fmt.Errorf("param[%d] label must be 1..64 characters", idx)
		}
		switch p.Type {
		case "float", "int", "bool":
		default:
			return fmt.Errorf("param[%d] unsupported type %q", idx, p.Type)
		}
		if !isFinite(p.Min) || !isFinite(p.Max) || !isFinite(p.Step) || !isFinite(p.Default) {
			return fmt.Errorf("param[%d] bounds and default must be finite numbers", idx)
		}
		if p.Min > p.Max {
			return fmt.Errorf("param[%d] min (%v) > max (%v)", idx, p.Min, p.Max)
		}
		if p.Step < 0 {
			return fmt.Errorf("param[%d] step (%v) must be >= 0", idx, p.Step)
		}
		if p.Default < p.Min || p.Default > p.Max {
			return fmt.Errorf("param[%d] default (%v) out of range [%v, %v]", idx, p.Default, p.Min, p.Max)
		}
	}
	return nil
}

func isFinite(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0)
}

type funcSig struct {
	params  []api.ValueType
	results []api.ValueType
}

var requiredAudioExports = map[string]funcSig{
	"lp_audio_abi_version": {params: nil, results: []api.ValueType{api.ValueTypeI32}},
	"lp_audio_init":        {params: []api.ValueType{api.ValueTypeF32, api.ValueTypeI32}, results: []api.ValueType{api.ValueTypeI32}},
	"lp_audio_reset":       {params: nil, results: nil},
	"lp_audio_set_param":   {params: []api.ValueType{api.ValueTypeI32, api.ValueTypeF32}, results: nil},
	"lp_audio_in_ptr":      {params: nil, results: []api.ValueType{api.ValueTypeI32}},
	"lp_audio_out_ptr":     {params: nil, results: []api.ValueType{api.ValueTypeI32}},
	"lp_audio_process":     {params: []api.ValueType{api.ValueTypeI32}, results: []api.ValueType{api.ValueTypeI32}},
}

// ValidateWasmModule compiles and instantiates wasmBytes with wazero under strict zero-import
// sandboxing and verifies conformance to the lp.audio.v1 ABI.
func ValidateWasmModule(ctx context.Context, wasmBytes []byte) error {
	if len(wasmBytes) == 0 {
		return errors.New("wasm binary is empty")
	}
	if len(wasmBytes) > MaxWasmBytes {
		return fmt.Errorf("wasm binary too large (%d > %d bytes)", len(wasmBytes), MaxWasmBytes)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, validationTimeout)
		defer cancel()
	}

	rtCfg := wazero.NewRuntimeConfigInterpreter().WithCloseOnContextDone(true)
	rt := wazero.NewRuntimeWithConfig(ctx, rtCfg)
	defer rt.Close(context.Background())

	compiled, err := rt.CompileModule(ctx, wasmBytes)
	if err != nil {
		return fmt.Errorf("compile wasm module: %w", err)
	}

	if imports := compiled.ImportedFunctions(); len(imports) > 0 {
		return fmt.Errorf("audio plugin must have zero imports (found imported function %q)", imports[0].DebugName())
	}
	if memImports := compiled.ImportedMemories(); len(memImports) > 0 {
		return errors.New("audio plugin must have zero imported memories")
	}

	exportedMem := compiled.ExportedMemories()
	if _, ok := exportedMem["memory"]; !ok {
		return errors.New("audio plugin must export linear memory named \"memory\"")
	}

	exportedFuncs := compiled.ExportedFunctions()
	for name, wantSig := range requiredAudioExports {
		fnDef, ok := exportedFuncs[name]
		if !ok {
			return fmt.Errorf("missing required export %q", name)
		}
		if !equalValueTypes(fnDef.ParamTypes(), wantSig.params) || !equalValueTypes(fnDef.ResultTypes(), wantSig.results) {
			return fmt.Errorf("export %q has incompatible signature (got params=%v results=%v, want params=%v results=%v)",
				name, fnDef.ParamTypes(), fnDef.ResultTypes(), wantSig.params, wantSig.results)
		}
	}

	// Instantiate with zero host modules registered; this also rejects any imported globals/tables.
	mod, err := rt.InstantiateModule(ctx, compiled, wazero.NewModuleConfig().WithName(""))
	if err != nil {
		return fmt.Errorf("instantiate zero-import wasm module: %w", err)
	}
	defer mod.Close(context.Background())

	mem := mod.Memory()
	if mem == nil {
		return errors.New("exported linear memory is nil")
	}

	res, err := mod.ExportedFunction("lp_audio_abi_version").Call(ctx)
	if err != nil {
		return fmt.Errorf("call lp_audio_abi_version: %w", err)
	}
	if got := api.DecodeI32(res[0]); got != ABIVersion {
		return fmt.Errorf("unexpected lp_audio_abi_version %d (want %d)", got, ABIVersion)
	}

	res, err = mod.ExportedFunction("lp_audio_init").Call(
		ctx,
		uint64(api.EncodeF32(validationSampleRate)),
		api.EncodeI32(validationBlockFrames),
	)
	if err != nil {
		return fmt.Errorf("call lp_audio_init: %w", err)
	}
	if rc := api.DecodeI32(res[0]); rc != 0 {
		return fmt.Errorf("lp_audio_init(48000, 128) failed with code %d", rc)
	}

	inPtrRes, err := mod.ExportedFunction("lp_audio_in_ptr").Call(ctx)
	if err != nil {
		return fmt.Errorf("call lp_audio_in_ptr: %w", err)
	}
	outPtrRes, err := mod.ExportedFunction("lp_audio_out_ptr").Call(ctx)
	if err != nil {
		return fmt.Errorf("call lp_audio_out_ptr: %w", err)
	}

	inPtr := api.DecodeU32(inPtrRes[0])
	outPtr := api.DecodeU32(outPtrRes[0])
	minBufBytes := uint64(validationBlockFrames) * 4
	memSize := uint64(mem.Size())

	if inPtr%4 != 0 || uint64(inPtr)+minBufBytes > memSize {
		return fmt.Errorf("lp_audio_in_ptr (%d) invalid or out of memory bounds (size=%d)", inPtr, memSize)
	}
	if outPtr%4 != 0 || uint64(outPtr)+minBufBytes > memSize {
		return fmt.Errorf("lp_audio_out_ptr (%d) invalid or out of memory bounds (size=%d)", outPtr, memSize)
	}

	if _, err := mod.ExportedFunction("lp_audio_reset").Call(ctx); err != nil {
		return fmt.Errorf("call lp_audio_reset: %w", err)
	}

	procRes, err := mod.ExportedFunction("lp_audio_process").Call(ctx, api.EncodeI32(validationBlockFrames))
	if err != nil {
		return fmt.Errorf("call lp_audio_process: %w", err)
	}
	if rc := api.DecodeI32(procRes[0]); rc < 0 {
		return fmt.Errorf("lp_audio_process(128) returned negative code %d", rc)
	}

	return nil
}

func equalValueTypes(a, b []api.ValueType) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
