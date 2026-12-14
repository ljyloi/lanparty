package audio

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
)

func TestValidateWasmModule_BuiltinPitchShift(t *testing.T) {
	if err := ValidateWasmModule(context.Background(), builtinPitchShiftWasm); err != nil {
		t.Fatalf("ValidateWasmModule(builtin pitch_shift.wasm) failed: %v", err)
	}
}

func TestValidateWasmModule_RejectsInvalidModules(t *testing.T) {
	ctx := context.Background()

	// 1. Corrupt bytes
	if err := ValidateWasmModule(ctx, []byte("not-a-wasm-binary")); err == nil {
		t.Fatal("expected error for corrupt wasm bytes")
	}

	// 2. Valid empty Wasm module (missing memory & exports)
	emptyWasm := []byte{0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00}
	if err := ValidateWasmModule(ctx, emptyWasm); err == nil {
		t.Fatal("expected error for empty wasm module missing exports")
	}

	// 3. Valid Wasm module with an imported function ("env.evil")
	wasmWithImport := buildWasmWithImport()
	err := ValidateWasmModule(ctx, wasmWithImport)
	if err == nil {
		t.Fatal("expected error for wasm module with external imports")
	}
	if !strings.Contains(err.Error(), "zero imports") {
		t.Fatalf("expected zero imports error, got: %v", err)
	}
}

func TestPitchShiftWasm_DSPAccuracy(t *testing.T) {
	const (
		sampleRate  = 48000.0
		blockFrames = 128
		totalSec    = 1.0
		inputFreqHz = 440.0
		inputAmp    = 0.6
	)
	totalSamples := int(sampleRate * totalSec)

	cases := []struct {
		name           string
		semitones      float32
		mix            float32
		expectedFreqHz float64
		tolerancePct   float64
	}{
		{
			name:           "pitch_up_4_semitones",
			semitones:      4.0,
			mix:            1.0,
			expectedFreqHz: inputFreqHz * math.Pow(2, 4.0/12.0), // ~554.37 Hz
			tolerancePct:   0.10,
		},
		{
			name:           "pitch_down_4_semitones",
			semitones:      -4.0,
			mix:            1.0,
			expectedFreqHz: inputFreqHz * math.Pow(2, -4.0/12.0), // ~349.23 Hz
			tolerancePct:   0.10,
		},
		{
			name:           "pitch_zero_semitones",
			semitones:      0.0,
			mix:            1.0,
			expectedFreqHz: inputFreqHz, // 440.0 Hz
			tolerancePct:   0.02,
		},
		{
			name:           "dry_mix_zero_bypass",
			semitones:      6.0,
			mix:            0.0,
			expectedFreqHz: inputFreqHz, // 440.0 Hz
			tolerancePct:   0.02,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out := runPitchShiftSine(t, sampleRate, blockFrames, totalSamples, inputFreqHz, inputAmp, tc.semitones, tc.mix)

			var maxAbs float64
			for i, v := range out {
				if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
					t.Fatalf("sample[%d] is non-finite: %v", i, v)
				}
				if a := math.Abs(float64(v)); a > maxAbs {
					maxAbs = a
				}
			}
			if maxAbs > 1.0001 {
				t.Fatalf("peak amplitude exceeded [-1, 1]: got %.6f", maxAbs)
			}
			if maxAbs < 0.2 {
				t.Fatalf("output signal too quiet (peak=%.6f)", maxAbs)
			}

			// Measure steady-state zero-crossing frequency after initial 100ms ring-buffer fill.
			steadyStart := int(sampleRate * 0.10)
			measuredHz := measureZeroCrossingFreq(out[steadyStart:], sampleRate)
			relErr := math.Abs(measuredHz-tc.expectedFreqHz) / tc.expectedFreqHz

			t.Logf("%s: expected=%.2f Hz, measured=%.2f Hz (relErr=%.2f%%), peak=%.4f",
				tc.name, tc.expectedFreqHz, measuredHz, relErr*100, maxAbs)

			if relErr > tc.tolerancePct {
				t.Fatalf("%s: measured frequency %.2f Hz deviates from expected %.2f Hz by %.2f%% (max %.2f%%)",
					tc.name, measuredHz, tc.expectedFreqHz, relErr*100, tc.tolerancePct*100)
			}
		})
	}

	t.Run("sample_rate_24khz_and_soft_clamp", func(t *testing.T) {
		const sr = 24000.0
		out := runPitchShiftSine(t, sr, 128, int(sr), 440.0, 2.5, 4.0, 1.0)
		var maxAbs float64
		for i, v := range out {
			if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
				t.Fatalf("sample[%d] is non-finite: %v", i, v)
			}
			if a := math.Abs(float64(v)); a > maxAbs {
				maxAbs = a
			}
		}
		if maxAbs > 1.0001 {
			t.Fatalf("soft clamp failed on hot input: peak=%.6f > 1.0", maxAbs)
		}
		measuredHz := measureZeroCrossingFreq(out[int(sr*0.10):], sr)
		expectedHz := 440.0 * math.Pow(2, 4.0/12.0)
		relErr := math.Abs(measuredHz-expectedHz) / expectedHz
		t.Logf("24kHz hot input: expected=%.2f Hz, measured=%.2f Hz (relErr=%.2f%%), peak=%.4f",
			expectedHz, measuredHz, relErr*100, maxAbs)
		if relErr > 0.10 {
			t.Fatalf("24kHz frequency %.2f Hz deviates from %.2f Hz by %.2f%%", measuredHz, expectedHz, relErr*100)
		}
	})
}

func runPitchShiftSine(
	t *testing.T,
	sampleRate float64,
	blockFrames int,
	totalSamples int,
	freqHz float64,
	amp float64,
	semitones float32,
	mix float32,
) []float32 {
	t.Helper()

	ctx := context.Background()
	rt := wazero.NewRuntime(ctx)
	defer rt.Close(ctx)

	mod, err := rt.Instantiate(ctx, builtinPitchShiftWasm)
	if err != nil {
		t.Fatalf("instantiate pitch_shift.wasm: %v", err)
	}
	defer mod.Close(ctx)

	res, err := mod.ExportedFunction("lp_audio_abi_version").Call(ctx)
	if err != nil {
		t.Fatalf("lp_audio_abi_version: %v", err)
	}
	if api.DecodeI32(res[0]) != ABIVersion {
		t.Fatalf("abi version = %d, want %d", api.DecodeI32(res[0]), ABIVersion)
	}

	res, err = mod.ExportedFunction("lp_audio_init").Call(
		ctx,
		uint64(api.EncodeF32(float32(sampleRate))),
		api.EncodeI32(int32(blockFrames)),
	)
	if err != nil || api.DecodeI32(res[0]) != 0 {
		t.Fatalf("lp_audio_init failed: res=%v err=%v", res, err)
	}

	setParam := mod.ExportedFunction("lp_audio_set_param")
	if _, err := setParam.Call(ctx, api.EncodeI32(0), uint64(api.EncodeF32(semitones))); err != nil {
		t.Fatalf("set param 0: %v", err)
	}
	if _, err := setParam.Call(ctx, api.EncodeI32(1), uint64(api.EncodeF32(mix))); err != nil {
		t.Fatalf("set param 1: %v", err)
	}

	inPtrRes, err := mod.ExportedFunction("lp_audio_in_ptr").Call(ctx)
	if err != nil {
		t.Fatalf("lp_audio_in_ptr: %v", err)
	}
	outPtrRes, err := mod.ExportedFunction("lp_audio_out_ptr").Call(ctx)
	if err != nil {
		t.Fatalf("lp_audio_out_ptr: %v", err)
	}
	inPtr := api.DecodeU32(inPtrRes[0])
	outPtr := api.DecodeU32(outPtrRes[0])

	mem := mod.Memory()
	processFn := mod.ExportedFunction("lp_audio_process")

	out := make([]float32, 0, totalSamples)
	blockBytes := make([]byte, blockFrames*4)

	for offset := 0; offset < totalSamples; offset += blockFrames {
		n := blockFrames
		if offset+n > totalSamples {
			n = totalSamples - offset
		}
		for i := 0; i < n; i++ {
			sample := float32(amp * math.Sin(2*math.Pi*freqHz*float64(offset+i)/sampleRate))
			binary.LittleEndian.PutUint32(blockBytes[i*4:(i+1)*4], math.Float32bits(sample))
		}
		if !mem.Write(inPtr, blockBytes[:n*4]) {
			t.Fatalf("memory write failed at offset %d", offset)
		}

		procRes, err := processFn.Call(ctx, api.EncodeI32(int32(n)))
		if err != nil {
			t.Fatalf("lp_audio_process failed at offset %d: %v", offset, err)
		}
		if got := int(api.DecodeI32(procRes[0])); got != n {
			t.Fatalf("lp_audio_process returned %d, want %d", got, n)
		}

		rawOut, ok := mem.Read(outPtr, uint32(n*4))
		if !ok {
			t.Fatalf("memory read failed at offset %d", offset)
		}
		for i := 0; i < n; i++ {
			bits := binary.LittleEndian.Uint32(rawOut[i*4 : (i+1)*4])
			out = append(out, math.Float32frombits(bits))
		}
	}

	return out
}

func measureZeroCrossingFreq(samples []float32, sampleRate float64) float64 {
	if len(samples) < 2 {
		return 0
	}
	crossings := 0
	for i := 1; i < len(samples); i++ {
		if samples[i-1] <= 0 && samples[i] > 0 {
			crossings++
		}
	}
	durationSec := float64(len(samples)) / sampleRate
	return float64(crossings) / durationSec
}

func TestManager_PersistenceAndBundles(t *testing.T) {
	baseDir := t.TempDir()

	mgr, err := NewManager(baseDir)
	if err != nil {
		t.Fatalf("NewManager failed: %v", err)
	}

	list := mgr.List()
	if len(list) != 1 {
		t.Fatalf("expected 1 builtin plugin, got %d", len(list))
	}
	p := list[0]
	if p.Manifest.ID != BuiltinPitchShiftID || !p.Manifest.Builtin {
		t.Fatalf("unexpected builtin plugin manifest: %+v", p.Manifest)
	}
	if p.State.Enabled {
		t.Fatal("builtin pitch-shift should default to enabled=false")
	}
	if got := p.State.Params[0]; got != 4.0 {
		t.Fatalf("default pitch_semitones = %v, want 4.0", got)
	}
	if got := p.State.Params[1]; got != 1.0 {
		t.Fatalf("default mix = %v, want 1.0", got)
	}

	if bundles := mgr.ActiveBundles(); len(bundles) != 0 {
		t.Fatalf("expected 0 active bundles while disabled, got %d", len(bundles))
	}

	// Enable and tune parameters.
	if err := mgr.SetEnabled(BuiltinPitchShiftID, true); err != nil {
		t.Fatalf("SetEnabled(true) failed: %v", err)
	}
	if err := mgr.SetParam(BuiltinPitchShiftID, 0, -3.5); err != nil {
		t.Fatalf("SetParam(0, -3.5) failed: %v", err)
	}
	// Out-of-range param should clamp to [min, max].
	if err := mgr.SetParam(BuiltinPitchShiftID, 1, 2.5); err != nil {
		t.Fatalf("SetParam(1, 2.5) failed: %v", err)
	}

	// Verify ActiveBundles returns valid base64 Wasm.
	bundles := mgr.ActiveBundles()
	if len(bundles) != 1 {
		t.Fatalf("expected 1 active bundle, got %d", len(bundles))
	}
	decodedWasm, err := base64.StdEncoding.DecodeString(bundles[0].WasmBase64)
	if err != nil {
		t.Fatalf("decode bundle WasmBase64: %v", err)
	}
	if !bytes.Equal(decodedWasm, builtinPitchShiftWasm) {
		t.Fatal("bundle WasmBase64 bytes do not match embedded pitch_shift.wasm")
	}
	if bundles[0].State.Params[0] != -3.5 || bundles[0].State.Params[1] != 1.0 {
		t.Fatalf("unexpected bundle params: %+v", bundles[0].State.Params)
	}

	// Reload manager from disk and verify state persistence.
	mgr2, err := NewManager(baseDir)
	if err != nil {
		t.Fatalf("reload NewManager failed: %v", err)
	}
	list2 := mgr2.List()
	if len(list2) != 1 || !list2[0].State.Enabled {
		t.Fatalf("expected persisted enabled=true after reload, got %+v", list2)
	}
	if list2[0].State.Params[0] != -3.5 || list2[0].State.Params[1] != 1.0 {
		t.Fatalf("expected persisted params {-3.5, 1.0}, got %+v", list2[0].State.Params)
	}

	// Verify built-in plugin cannot be uninstalled.
	if err := mgr2.Uninstall(BuiltinPitchShiftID); !errors.Is(err, ErrBuiltinProtected) {
		t.Fatalf("expected ErrBuiltinProtected when uninstalling builtin, got: %v", err)
	}
	if len(mgr2.List()) != 1 {
		t.Fatal("builtin plugin should remain installed after rejected uninstall")
	}

	// Verify unknown plugin/param errors.
	if err := mgr2.SetEnabled("does.not.exist", true); !errors.Is(err, ErrPluginNotFound) {
		t.Fatalf("expected ErrPluginNotFound, got: %v", err)
	}
	if err := mgr2.SetParam(BuiltinPitchShiftID, 99, 1.0); !errors.Is(err, ErrParamNotFound) {
		t.Fatalf("expected ErrParamNotFound, got: %v", err)
	}
	if err := mgr2.SetParam(BuiltinPitchShiftID, 0, math.NaN()); err == nil {
		t.Fatal("expected error for NaN param value")
	}
}

func TestManager_InstallZipAndUninstall(t *testing.T) {
	ctx := context.Background()
	baseDir := t.TempDir()
	mgr, err := NewManager(baseDir)
	if err != nil {
		t.Fatalf("NewManager failed: %v", err)
	}

	// 1. Valid user plugin zip (packaged inside a wrapper folder).
	userManifest := Manifest{
		ID:      "community.custom.pitch",
		Name:    "Custom Pitch Demo",
		Version: "0.1.0",
		Kind:    Kind,
		ABI:     ABI,
		Entry:   "dsp/custom.wasm",
		Builtin: true, // should be forced to false on user import
		Params: []ParamSpec{
			{
				ID:      0,
				Key:     "pitch_semitones",
				Label:   "Pitch",
				Type:    "float",
				Min:     -8,
				Max:     8,
				Step:    0.5,
				Default: 2.0,
				Unit:    "st",
			},
		},
	}
	manifestRaw, err := json.Marshal(userManifest)
	if err != nil {
		t.Fatalf("marshal user manifest: %v", err)
	}
	validZip := writeTestZip(t, map[string][]byte{
		"custom-pkg/manifest.json":   manifestRaw,
		"custom-pkg/dsp/custom.wasm": builtinPitchShiftWasm,
	})

	info, err := mgr.InstallZip(ctx, validZip)
	if err != nil {
		t.Fatalf("InstallZip(valid) failed: %v", err)
	}
	if info.Manifest.ID != "community.custom.pitch" {
		t.Fatalf("installed ID = %q, want community.custom.pitch", info.Manifest.ID)
	}
	if info.Manifest.Builtin {
		t.Fatal("user-installed plugin must have Builtin=false")
	}
	if info.State.Enabled {
		t.Fatal("newly installed plugin should default to Enabled=false")
	}

	// Enable and reload manager to ensure disk discovery works.
	if err := mgr.SetEnabled("community.custom.pitch", true); err != nil {
		t.Fatalf("SetEnabled(user plugin) failed: %v", err)
	}
	mgr2, err := NewManager(baseDir)
	if err != nil {
		t.Fatalf("reload NewManager failed: %v", err)
	}
	if len(mgr2.List()) != 2 {
		t.Fatalf("expected 2 plugins after reload, got %d", len(mgr2.List()))
	}
	bundles := mgr2.ActiveBundles()
	if len(bundles) != 1 || bundles[0].Manifest.ID != "community.custom.pitch" {
		t.Fatalf("unexpected active bundles after reload: %+v", bundles)
	}

	// Uninstall user plugin and verify removal from disk & state.
	if err := mgr2.Uninstall("community.custom.pitch"); err != nil {
		t.Fatalf("Uninstall(user plugin) failed: %v", err)
	}
	if len(mgr2.List()) != 1 {
		t.Fatalf("expected 1 plugin after uninstall, got %d", len(mgr2.List()))
	}
	if _, err := os.Stat(filepath.Join(baseDir, "audio", "community.custom.pitch")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected user plugin dir to be removed, stat err=%v", err)
	}

	// 2. Reject zip with path traversal entry.
	traversalZip := writeTestZip(t, map[string][]byte{
		"manifest.json":   manifestRaw,
		"../escape.wasm":  builtinPitchShiftWasm,
		"dsp/custom.wasm": builtinPitchShiftWasm,
	})
	if _, err := mgr2.InstallZip(ctx, traversalZip); err == nil {
		t.Fatal("expected path traversal zip to be rejected")
	}

	// 3. Reject zip containing wasm with external imports.
	badImportManifest := userManifest
	badImportManifest.ID = "community.evil.imports"
	badImportManifest.Entry = "evil.wasm"
	badImportRaw, _ := json.Marshal(badImportManifest)
	evilImportZip := writeTestZip(t, map[string][]byte{
		"manifest.json": badImportRaw,
		"evil.wasm":     buildWasmWithImport(),
	})
	if _, err := mgr2.InstallZip(ctx, evilImportZip); err == nil {
		t.Fatal("expected wasm with external imports to be rejected")
	}

	// 4. Reject zip attempting to overwrite built-in plugin ID.
	builtinCollisionManifest := userManifest
	builtinCollisionManifest.ID = BuiltinPitchShiftID
	builtinCollisionManifest.Entry = "pitch.wasm"
	collisionRaw, _ := json.Marshal(builtinCollisionManifest)
	collisionZip := writeTestZip(t, map[string][]byte{
		"manifest.json": collisionRaw,
		"pitch.wasm":    builtinPitchShiftWasm,
	})
	if _, err := mgr2.InstallZip(ctx, collisionZip); !errors.Is(err, ErrBuiltinProtected) {
		t.Fatalf("expected ErrBuiltinProtected on builtin ID collision, got: %v", err)
	}
}

func buildWasmWithImport() []byte {
	// Valid Wasm module importing function env.evil: () -> ()
	return []byte{
		0x00, 0x61, 0x73, 0x6d, // magic
		0x01, 0x00, 0x00, 0x00, // version 1
		// Type section (id=1): 1 func type () -> ()
		0x01, 0x04, 0x01, 0x60, 0x00, 0x00,
		// Import section (id=2): 1 import "env"."evil" func type 0
		0x02, 0x0c, 0x01,
		0x03, 'e', 'n', 'v',
		0x04, 'e', 'v', 'i', 'l',
		0x00, 0x00,
	}
}

func writeTestZip(t *testing.T, files map[string][]byte) string {
	t.Helper()
	zipPath := filepath.Join(t.TempDir(), "plugin.zip")
	f, err := os.Create(zipPath)
	if err != nil {
		t.Fatalf("create test zip: %v", err)
	}
	zw := zip.NewWriter(f)
	for name, content := range files {
		w, err := zw.Create(name)
		if err != nil {
			t.Fatalf("create zip entry %q: %v", name, err)
		}
		if _, err := w.Write(content); err != nil {
			t.Fatalf("write zip entry %q: %v", name, err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("close zip writer: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close zip file: %v", err)
	}
	return zipPath
}
