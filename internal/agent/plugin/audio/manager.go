package audio

import (
	"archive/zip"
	"context"
	_ "embed"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/ljyloi/lanparty/pkg/roomcrypto"
)

//go:embed builtin/manifest.json
var builtinPitchShiftManifestJSON []byte

//go:embed builtin/pitch_shift.wasm
var builtinPitchShiftWasm []byte

// BuiltinPitchShiftID is the plugin ID of the embedded pitch-shift Wasm demo plugin.
const BuiltinPitchShiftID = "lanparty.builtin.pitch-shift"

var (
	ErrPluginNotFound   = errors.New("audio plugin not found")
	ErrParamNotFound    = errors.New("audio plugin parameter not found")
	ErrBuiltinProtected = errors.New("built-in audio plugin cannot be modified or uninstalled")
)

type loadedPlugin struct {
	manifest   Manifest
	state      PluginState
	wasmBase64 string
}

type persistedState struct {
	Version int                    `json:"version"`
	Plugins map[string]PluginState `json:"plugins"`
}

// Manager discovers, validates, persists, and serves built-in and user-installed audio DSP Wasm plugins.
type Manager struct {
	mu        sync.RWMutex
	audioDir  string
	statePath string
	plugins   map[string]*loadedPlugin
	saved     map[string]PluginState
}

// NewManager initializes the audio DSP plugin manager using <baseDir>/audio/ for user plugins and state.
func NewManager(baseDir string) (*Manager, error) {
	if strings.TrimSpace(baseDir) == "" {
		return nil, errors.New("audio plugin baseDir is required")
	}
	audioDir := filepath.Join(baseDir, "audio")
	if err := os.MkdirAll(audioDir, 0o755); err != nil {
		return nil, fmt.Errorf("create audio plugin directory: %w", err)
	}

	m := &Manager{
		audioDir:  audioDir,
		statePath: filepath.Join(audioDir, "state.json"),
		plugins:   make(map[string]*loadedPlugin),
		saved:     make(map[string]PluginState),
	}

	if err := m.loadStateLocked(); err != nil {
		return nil, err
	}
	if err := m.registerBuiltinLocked(); err != nil {
		return nil, err
	}
	m.discoverUserPluginsLocked()

	return m, nil
}

// List returns all installed audio DSP plugins (built-ins first, then user plugins sorted by ID).
func (m *Manager) List() []PluginInfo {
	m.mu.RLock()
	defer m.mu.RUnlock()

	ordered := m.orderedPluginsLocked()
	out := make([]PluginInfo, 0, len(ordered))
	for _, p := range ordered {
		out = append(out, PluginInfo{
			Manifest: p.manifest.Clone(),
			State:    p.state.Clone(),
		})
	}
	return out
}

// ActiveBundles returns enabled plugins with their base64-encoded Wasm bytes ready for WebView AudioWorklet.
func (m *Manager) ActiveBundles() []PluginBundle {
	m.mu.RLock()
	defer m.mu.RUnlock()

	ordered := m.orderedPluginsLocked()
	out := make([]PluginBundle, 0, len(ordered))
	for _, p := range ordered {
		if !p.state.Enabled {
			continue
		}
		out = append(out, PluginBundle{
			Manifest:   p.manifest.Clone(),
			State:      p.state.Clone(),
			WasmBase64: p.wasmBase64,
		})
	}
	return out
}

// SetEnabled toggles an audio DSP plugin on or off and persists state.json.
func (m *Manager) SetEnabled(id string, enabled bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	p, ok := m.plugins[id]
	if !ok {
		return fmt.Errorf("%w: %s", ErrPluginNotFound, id)
	}
	prev := p.state.Clone()
	p.state.Enabled = enabled
	m.saved[id] = p.state.Clone()

	if err := m.saveStateLocked(); err != nil {
		p.state = prev
		m.saved[id] = prev
		return err
	}
	return nil
}

// SetParam updates a numeric parameter value (clamped to the manifest's [min, max]) and persists state.json.
func (m *Manager) SetParam(id string, paramID int32, value float64) error {
	if !isFinite(value) {
		return errors.New("parameter value must be finite")
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	p, ok := m.plugins[id]
	if !ok {
		return fmt.Errorf("%w: %s", ErrPluginNotFound, id)
	}
	spec, found := findParamSpec(p.manifest.Params, paramID)
	if !found {
		return fmt.Errorf("%w: plugin=%s param=%d", ErrParamNotFound, id, paramID)
	}

	clamped := clampFloat64(value, spec.Min, spec.Max)
	prev := p.state.Clone()
	if p.state.Params == nil {
		p.state.Params = DefaultParams(p.manifest)
	}
	p.state.Params[paramID] = clamped
	m.saved[id] = p.state.Clone()

	if err := m.saveStateLocked(); err != nil {
		p.state = prev
		m.saved[id] = prev
		return err
	}
	return nil
}

// InstallZip validates and extracts a user audio DSP plugin zip archive into <baseDir>/audio/<id>/.
func (m *Manager) InstallZip(ctx context.Context, zipPath string) (PluginInfo, error) {
	if strings.TrimSpace(zipPath) == "" {
		return PluginInfo{}, errors.New("zip path is required")
	}
	zr, err := zip.OpenReader(zipPath)
	if err != nil {
		return PluginInfo{}, fmt.Errorf("open plugin zip: %w", err)
	}
	defer zr.Close()

	if len(zr.File) == 0 {
		return PluginInfo{}, errors.New("plugin zip is empty")
	}
	if len(zr.File) > MaxZipEntries {
		return PluginInfo{}, fmt.Errorf("plugin zip has too many entries (%d > %d)", len(zr.File), MaxZipEntries)
	}

	rawFiles, err := readZipEntriesSafely(zr.File)
	if err != nil {
		return PluginInfo{}, err
	}
	files, err := normalizeZipLayout(rawFiles)
	if err != nil {
		return PluginInfo{}, err
	}

	manifestBytes, ok := files["manifest.json"]
	if !ok {
		return PluginInfo{}, errors.New("plugin zip missing manifest.json")
	}
	if len(manifestBytes) > MaxManifestBytes {
		return PluginInfo{}, fmt.Errorf("manifest.json too large (%d > %d bytes)", len(manifestBytes), MaxManifestBytes)
	}

	var manifest Manifest
	if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
		return PluginInfo{}, fmt.Errorf("parse manifest.json: %w", err)
	}
	// User-installed packages may never claim built-in status.
	manifest.Builtin = false
	if err := ValidateManifest(&manifest); err != nil {
		return PluginInfo{}, fmt.Errorf("invalid manifest: %w", err)
	}

	wasmBytes, ok := files[manifest.Entry]
	if !ok {
		return PluginInfo{}, fmt.Errorf("plugin zip missing wasm entry %q", manifest.Entry)
	}
	if len(wasmBytes) > MaxWasmBytes {
		return PluginInfo{}, fmt.Errorf("wasm entry %q too large (%d > %d bytes)", manifest.Entry, len(wasmBytes), MaxWasmBytes)
	}

	if err := ValidateWasmModule(ctx, wasmBytes); err != nil {
		return PluginInfo{}, fmt.Errorf("invalid audio wasm module: %w", err)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if existing, exists := m.plugins[manifest.ID]; exists && existing.manifest.Builtin {
		return PluginInfo{}, fmt.Errorf("%w: %s", ErrBuiltinProtected, manifest.ID)
	}

	targetDir, err := roomcrypto.SafeJoinPath(m.audioDir, manifest.ID)
	if err != nil {
		return PluginInfo{}, fmt.Errorf("unsafe plugin target path: %w", err)
	}

	stageDir, err := os.MkdirTemp(m.audioDir, ".install-*")
	if err != nil {
		return PluginInfo{}, fmt.Errorf("create staging dir: %w", err)
	}
	cleanupStage := true
	defer func() {
		if cleanupStage {
			_ = os.RemoveAll(stageDir)
		}
	}()

	for relPath, data := range files {
		destPath, err := roomcrypto.SafeJoinPath(stageDir, relPath)
		if err != nil {
			return PluginInfo{}, fmt.Errorf("unsafe archive path %q: %w", relPath, err)
		}
		if err := os.MkdirAll(filepath.Dir(destPath), 0o755); err != nil {
			return PluginInfo{}, fmt.Errorf("create parent dir for %q: %w", relPath, err)
		}
		if err := os.WriteFile(destPath, data, 0o644); err != nil {
			return PluginInfo{}, fmt.Errorf("write extracted file %q: %w", relPath, err)
		}
	}

	// Replace any previous installation for the same user plugin ID safely.
	var backupDir string
	if _, statErr := os.Stat(targetDir); statErr == nil {
		backupDir = targetDir + ".bak"
		_ = os.RemoveAll(backupDir)
		if err := os.Rename(targetDir, backupDir); err != nil {
			return PluginInfo{}, fmt.Errorf("backup existing plugin: %w", err)
		}
	}
	if err := os.Rename(stageDir, targetDir); err != nil {
		if backupDir != "" {
			_ = os.Rename(backupDir, targetDir)
		}
		return PluginInfo{}, fmt.Errorf("commit plugin install: %w", err)
	}
	cleanupStage = false
	if backupDir != "" {
		_ = os.RemoveAll(backupDir)
	}

	state := m.reconcileStateLocked(manifest)
	lp := &loadedPlugin{
		manifest:   manifest,
		state:      state,
		wasmBase64: base64.StdEncoding.EncodeToString(wasmBytes),
	}
	m.plugins[manifest.ID] = lp
	m.saved[manifest.ID] = state.Clone()
	if err := m.saveStateLocked(); err != nil {
		return PluginInfo{}, err
	}

	return PluginInfo{
		Manifest: lp.manifest.Clone(),
		State:    lp.state.Clone(),
	}, nil
}

// Uninstall removes a user-installed audio DSP plugin. Built-in plugins cannot be uninstalled.
func (m *Manager) Uninstall(id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	p, ok := m.plugins[id]
	if !ok {
		return fmt.Errorf("%w: %s", ErrPluginNotFound, id)
	}
	if p.manifest.Builtin {
		return fmt.Errorf("%w: %s", ErrBuiltinProtected, id)
	}

	targetDir, err := roomcrypto.SafeJoinPath(m.audioDir, id)
	if err != nil {
		return fmt.Errorf("unsafe plugin directory for %q: %w", id, err)
	}
	if err := os.RemoveAll(targetDir); err != nil {
		return fmt.Errorf("remove plugin directory: %w", err)
	}

	delete(m.plugins, id)
	delete(m.saved, id)
	return m.saveStateLocked()
}

func (m *Manager) registerBuiltinLocked() error {
	var manifest Manifest
	if err := json.Unmarshal(builtinPitchShiftManifestJSON, &manifest); err != nil {
		return fmt.Errorf("parse built-in manifest: %w", err)
	}
	manifest.Builtin = true
	if err := ValidateManifest(&manifest); err != nil {
		return fmt.Errorf("invalid built-in manifest: %w", err)
	}
	if err := ValidateWasmModule(context.Background(), builtinPitchShiftWasm); err != nil {
		return fmt.Errorf("invalid built-in wasm module: %w", err)
	}

	state := m.reconcileStateLocked(manifest)
	m.plugins[manifest.ID] = &loadedPlugin{
		manifest:   manifest,
		state:      state,
		wasmBase64: base64.StdEncoding.EncodeToString(builtinPitchShiftWasm),
	}
	return nil
}

func (m *Manager) discoverUserPluginsLocked() {
	entries, err := os.ReadDir(m.audioDir)
	if err != nil {
		return
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		name := entry.Name()
		if strings.HasPrefix(name, ".") || strings.HasSuffix(name, ".bak") {
			continue
		}
		if err := ValidatePluginID(name); err != nil {
			continue
		}
		pluginDir, err := roomcrypto.SafeJoinPath(m.audioDir, name)
		if err != nil {
			continue
		}
		lp, err := m.loadUserPluginDirLocked(name, pluginDir)
		if err != nil {
			continue
		}
		m.plugins[lp.manifest.ID] = lp
	}
}

func (m *Manager) loadUserPluginDirLocked(dirID, pluginDir string) (*loadedPlugin, error) {
	manifestPath, err := roomcrypto.SafeJoinPath(pluginDir, "manifest.json")
	if err != nil {
		return nil, err
	}
	manifestBytes, err := readFileBounded(manifestPath, MaxManifestBytes)
	if err != nil {
		return nil, err
	}
	var manifest Manifest
	if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
		return nil, err
	}
	manifest.Builtin = false
	if err := ValidateManifest(&manifest); err != nil {
		return nil, err
	}
	if manifest.ID != dirID {
		return nil, fmt.Errorf("manifest id %q does not match dir %q", manifest.ID, dirID)
	}
	if existing, exists := m.plugins[manifest.ID]; exists && existing.manifest.Builtin {
		return nil, ErrBuiltinProtected
	}

	wasmPath, err := roomcrypto.SafeJoinPath(pluginDir, manifest.Entry)
	if err != nil {
		return nil, err
	}
	wasmBytes, err := readFileBounded(wasmPath, MaxWasmBytes)
	if err != nil {
		return nil, err
	}
	if err := ValidateWasmModule(context.Background(), wasmBytes); err != nil {
		return nil, err
	}

	state := m.reconcileStateLocked(manifest)
	return &loadedPlugin{
		manifest:   manifest,
		state:      state,
		wasmBase64: base64.StdEncoding.EncodeToString(wasmBytes),
	}, nil
}

func (m *Manager) reconcileStateLocked(manifest Manifest) PluginState {
	state := PluginState{
		Enabled: false,
		Params:  DefaultParams(manifest),
	}
	saved, ok := m.saved[manifest.ID]
	if !ok {
		return state
	}
	state.Enabled = saved.Enabled
	for _, spec := range manifest.Params {
		if v, exists := saved.Params[spec.ID]; exists && isFinite(v) {
			state.Params[spec.ID] = clampFloat64(v, spec.Min, spec.Max)
		}
	}
	return state
}

func (m *Manager) loadStateLocked() error {
	data, err := os.ReadFile(m.statePath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read audio plugin state: %w", err)
	}
	var ps persistedState
	if err := json.Unmarshal(data, &ps); err != nil {
		// Corrupted state.json should not brick startup; fall back to defaults.
		return nil
	}
	if ps.Plugins != nil {
		for id, st := range ps.Plugins {
			m.saved[id] = st.Clone()
		}
	}
	return nil
}

func (m *Manager) saveStateLocked() error {
	ps := persistedState{
		Version: 1,
		Plugins: make(map[string]PluginState, len(m.plugins)),
	}
	for id, p := range m.plugins {
		ps.Plugins[id] = p.state.Clone()
	}
	raw, err := json.MarshalIndent(ps, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal audio plugin state: %w", err)
	}
	raw = append(raw, '\n')

	tmpFile, err := os.CreateTemp(m.audioDir, ".state-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp state file: %w", err)
	}
	tmpPath := tmpFile.Name()
	if _, err := tmpFile.Write(raw); err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("write temp state file: %w", err)
	}
	if err := tmpFile.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("close temp state file: %w", err)
	}
	if err := os.Rename(tmpPath, m.statePath); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("replace audio plugin state: %w", err)
	}
	return nil
}

func (m *Manager) orderedPluginsLocked() []*loadedPlugin {
	out := make([]*loadedPlugin, 0, len(m.plugins))
	for _, p := range m.plugins {
		out = append(out, p)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].manifest.Builtin != out[j].manifest.Builtin {
			return out[i].manifest.Builtin
		}
		return out[i].manifest.ID < out[j].manifest.ID
	})
	return out
}

func readZipEntriesSafely(entries []*zip.File) (map[string][]byte, error) {
	files := make(map[string][]byte, len(entries))
	var totalBytes int64

	for _, f := range entries {
		if f.Mode()&os.ModeSymlink != 0 {
			return nil, fmt.Errorf("zip entry %q is a symlink (not allowed)", f.Name)
		}
		if f.FileInfo().IsDir() {
			trimmed := strings.TrimRight(strings.ReplaceAll(f.Name, "\\", "/"), "/")
			if trimmed != "" {
				if _, err := roomcrypto.ValidateRelativePath(trimmed); err != nil {
					return nil, fmt.Errorf("unsafe zip directory %q: %w", f.Name, err)
				}
			}
			continue
		}

		cleanPath, err := roomcrypto.ValidateRelativePath(f.Name)
		if err != nil {
			return nil, fmt.Errorf("unsafe zip path %q: %w", f.Name, err)
		}
		if _, dup := files[cleanPath]; dup {
			return nil, fmt.Errorf("duplicate zip entry %q", cleanPath)
		}

		remaining := MaxZipTotalBytes - totalBytes
		if remaining < 0 {
			return nil, fmt.Errorf("zip archive exceeds max total size (%d bytes)", MaxZipTotalBytes)
		}

		rc, err := f.Open()
		if err != nil {
			return nil, fmt.Errorf("open zip entry %q: %w", cleanPath, err)
		}
		data, readErr := io.ReadAll(io.LimitReader(rc, remaining+1))
		closeErr := rc.Close()
		if readErr != nil {
			return nil, fmt.Errorf("read zip entry %q: %w", cleanPath, readErr)
		}
		if closeErr != nil {
			return nil, fmt.Errorf("close zip entry %q: %w", cleanPath, closeErr)
		}
		if int64(len(data)) > remaining {
			return nil, fmt.Errorf("zip archive exceeds max total size (%d bytes)", MaxZipTotalBytes)
		}
		totalBytes += int64(len(data))
		files[cleanPath] = data
	}

	return files, nil
}

// normalizeZipLayout allows either root-level manifest.json or a single wrapper folder containing manifest.json.
func normalizeZipLayout(files map[string][]byte) (map[string][]byte, error) {
	if _, ok := files["manifest.json"]; ok {
		return files, nil
	}
	// Check if all files share a single top-level directory containing manifest.json.
	var commonPrefix string
	for p := range files {
		idx := strings.IndexByte(p, '/')
		if idx <= 0 {
			return files, nil
		}
		prefix := p[:idx]
		if commonPrefix == "" {
			commonPrefix = prefix
		} else if commonPrefix != prefix {
			return files, nil
		}
	}
	if commonPrefix == "" {
		return files, nil
	}
	if _, ok := files[path.Join(commonPrefix, "manifest.json")]; !ok {
		return files, nil
	}

	stripped := make(map[string][]byte, len(files))
	prefixWithSlash := commonPrefix + "/"
	for p, data := range files {
		rel := strings.TrimPrefix(p, prefixWithSlash)
		cleanRel, err := roomcrypto.ValidateRelativePath(rel)
		if err != nil {
			return nil, fmt.Errorf("unsafe stripped zip path %q: %w", rel, err)
		}
		stripped[cleanRel] = data
	}
	return stripped, nil
}

func readFileBounded(filePath string, maxBytes int64) ([]byte, error) {
	f, err := os.Open(filePath)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	data, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("file %q exceeds max size (%d bytes)", filePath, maxBytes)
	}
	return data, nil
}

func findParamSpec(specs []ParamSpec, paramID int32) (ParamSpec, bool) {
	for _, s := range specs {
		if s.ID == paramID {
			return s, true
		}
	}
	return ParamSpec{}, false
}

func clampFloat64(v, lo, hi float64) float64 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}
