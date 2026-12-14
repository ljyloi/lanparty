package wasi

import (
	"archive/zip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/ljyloi/lanparty/pkg/roomcrypto"
)

const stateFilename = "state.json"

type pluginState struct {
	Enabled map[string]bool `json:"enabled"`
}

// Manager manages installed WASI tool plugins under <baseDir>/tools/<plugin-id>/
// and persists enabled/disabled state in <baseDir>/tools/state.json.
type Manager struct {
	mu        sync.RWMutex
	baseDir   string
	toolsDir  string
	statePath string
	state     pluginState
	plugins   map[string]PluginInfo
}

// NewManager initializes a WASI tool plugin manager rooted at baseDir.
// It creates <baseDir>/tools if missing, loads state.json, and discovers installed plugins.
func NewManager(baseDir string) (*Manager, error) {
	if strings.TrimSpace(baseDir) == "" {
		return nil, errors.New("baseDir is required")
	}
	absBase, err := filepath.Abs(baseDir)
	if err != nil {
		return nil, fmt.Errorf("resolve baseDir: %w", err)
	}
	toolsDir := filepath.Join(absBase, "tools")
	if err := os.MkdirAll(toolsDir, 0o755); err != nil {
		return nil, fmt.Errorf("create tools directory: %w", err)
	}

	m := &Manager{
		baseDir:   absBase,
		toolsDir:  toolsDir,
		statePath: filepath.Join(toolsDir, stateFilename),
		state:     pluginState{Enabled: make(map[string]bool)},
		plugins:   make(map[string]PluginInfo),
	}

	if err := m.loadStateLocked(); err != nil {
		return nil, err
	}
	if _, err := m.Discover(); err != nil {
		return nil, err
	}
	return m, nil
}

// Discover scans <baseDir>/tools/ for valid plugin directories, parses and validates
// their manifest.json, and verifies each entry .wasm resides inside its plugin directory.
func (m *Manager) Discover() ([]PluginInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if err := m.loadStateLocked(); err != nil {
		return nil, err
	}

	entries, err := os.ReadDir(m.toolsDir)
	if err != nil {
		return nil, fmt.Errorf("read tools directory: %w", err)
	}

	discovered := make(map[string]PluginInfo)
	for _, entry := range entries {
		name := entry.Name()
		if !entry.IsDir() || strings.HasPrefix(name, ".") {
			continue
		}
		if err := ValidatePluginID(name); err != nil {
			continue
		}

		pluginDir, err := roomcrypto.SafeJoinPath(m.toolsDir, name)
		if err != nil {
			continue
		}

		manifest, entryPath, err := loadPluginDir(pluginDir, name)
		if err != nil {
			continue
		}

		enabled, ok := m.state.Enabled[manifest.ID]
		if !ok {
			enabled = true
		}

		discovered[manifest.ID] = PluginInfo{
			Manifest:  manifest,
			Enabled:   enabled,
			Dir:       pluginDir,
			EntryPath: entryPath,
		}
	}

	m.plugins = discovered
	return m.sortedListLocked(), nil
}

// List returns a snapshot of all currently discovered plugins sorted by ID.
func (m *Manager) List() []PluginInfo {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.sortedListLocked()
}

// SetEnabled enables or disables an installed plugin and persists state.json.
func (m *Manager) SetEnabled(pluginID string, enabled bool) error {
	if err := ValidatePluginID(pluginID); err != nil {
		return err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	info, ok := m.plugins[pluginID]
	if !ok {
		return fmt.Errorf("%w: %s", ErrPluginNotFound, pluginID)
	}

	prev, hadPrev := m.state.Enabled[pluginID]
	m.state.Enabled[pluginID] = enabled
	if err := m.saveStateLocked(); err != nil {
		if hadPrev {
			m.state.Enabled[pluginID] = prev
		} else {
			delete(m.state.Enabled, pluginID)
		}
		return err
	}

	info.Enabled = enabled
	m.plugins[pluginID] = info
	return nil
}

// InstallZip safely extracts a plugin zip archive, validates manifest.json and its
// WebAssembly binary via wazero CompileModule, and atomically installs it under
// <baseDir>/tools/<plugin-id>/.
func (m *Manager) InstallZip(zipPath string) (PluginInfo, error) {
	if strings.TrimSpace(zipPath) == "" {
		return PluginInfo{}, errors.New("zip path is required")
	}

	zr, err := zip.OpenReader(zipPath)
	if err != nil {
		return PluginInfo{}, fmt.Errorf("open plugin zip: %w", err)
	}
	defer func() { _ = zr.Close() }()

	if len(zr.File) == 0 {
		return PluginInfo{}, errors.New("plugin zip is empty")
	}
	if len(zr.File) > MaxZipEntries {
		return PluginInfo{}, fmt.Errorf("plugin zip exceeds max entry count (%d)", MaxZipEntries)
	}

	stageDir, err := os.MkdirTemp(m.toolsDir, ".tmp-install-*")
	if err != nil {
		return PluginInfo{}, fmt.Errorf("create staging directory: %w", err)
	}
	cleanupStage := true
	defer func() {
		if cleanupStage {
			_ = os.RemoveAll(stageDir)
		}
	}()

	var totalExtracted int64
	for _, f := range zr.File {
		mode := f.Mode()
		if mode&os.ModeSymlink != 0 {
			return PluginInfo{}, fmt.Errorf("plugin zip contains disallowed symlink %q", f.Name)
		}

		isDir := f.FileInfo().IsDir() || strings.HasSuffix(f.Name, "/")
		rawName := f.Name
		if isDir {
			rawName = strings.TrimSuffix(rawName, "/")
			if rawName == "" {
				continue
			}
		} else if mode != 0 && !mode.IsRegular() {
			return PluginInfo{}, fmt.Errorf("plugin zip contains unsupported non-regular file %q", f.Name)
		}

		cleanRel, err := roomcrypto.ValidateRelativePath(rawName)
		if err != nil {
			return PluginInfo{}, fmt.Errorf("unsafe zip entry %q: %w", f.Name, err)
		}

		destPath, err := roomcrypto.SafeJoinPath(stageDir, cleanRel)
		if err != nil {
			return PluginInfo{}, fmt.Errorf("unsafe zip extraction path %q: %w", f.Name, err)
		}

		if isDir {
			if err := os.MkdirAll(destPath, 0o755); err != nil {
				return PluginInfo{}, fmt.Errorf("create zip dir %q: %w", cleanRel, err)
			}
			continue
		}

		if f.UncompressedSize64 > uint64(MaxZipTotalBytes) {
			return PluginInfo{}, fmt.Errorf("plugin zip exceeds max uncompressed size (%d bytes)", MaxZipTotalBytes)
		}

		if err := os.MkdirAll(filepath.Dir(destPath), 0o755); err != nil {
			return PluginInfo{}, fmt.Errorf("create parent dir for %q: %w", cleanRel, err)
		}

		n, err := extractZipFileCapped(f, destPath, MaxZipTotalBytes-totalExtracted)
		if err != nil {
			return PluginInfo{}, fmt.Errorf("extract %q: %w", cleanRel, err)
		}
		totalExtracted += n
	}

	contentRoot, err := resolveExtractedRoot(stageDir)
	if err != nil {
		return PluginInfo{}, err
	}

	manifest, entryPath, err := loadPluginDir(contentRoot, "")
	if err != nil {
		return PluginInfo{}, fmt.Errorf("validate staged plugin: %w", err)
	}

	wasmBytes, err := os.ReadFile(entryPath)
	if err != nil {
		return PluginInfo{}, fmt.Errorf("read staged wasm entry: %w", err)
	}

	compileCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := CompileCheck(compileCtx, wasmBytes); err != nil {
		return PluginInfo{}, fmt.Errorf("invalid wasm binary %q: %w", manifest.Entry, err)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	destDir, err := roomcrypto.SafeJoinPath(m.toolsDir, manifest.ID)
	if err != nil {
		return PluginInfo{}, fmt.Errorf("resolve destination dir for %q: %w", manifest.ID, err)
	}

	var backupDir string
	if _, statErr := os.Stat(destDir); statErr == nil {
		backupDir = filepath.Join(m.toolsDir, fmt.Sprintf(".tmp-backup-%s-%d", manifest.ID, time.Now().UnixNano()))
		if err := os.Rename(destDir, backupDir); err != nil {
			return PluginInfo{}, fmt.Errorf("backup existing plugin %q: %w", manifest.ID, err)
		}
	}

	if err := os.Rename(contentRoot, destDir); err != nil {
		if backupDir != "" {
			_ = os.Rename(backupDir, destDir)
		}
		return PluginInfo{}, fmt.Errorf("commit plugin %q: %w", manifest.ID, err)
	}
	if contentRoot == stageDir {
		cleanupStage = false
	}
	if backupDir != "" {
		_ = os.RemoveAll(backupDir)
	}

	finalEntryPath, err := roomcrypto.SafeJoinPath(destDir, manifest.Entry)
	if err != nil {
		return PluginInfo{}, fmt.Errorf("resolve installed entry path: %w", err)
	}

	enabled, hasState := m.state.Enabled[manifest.ID]
	if !hasState {
		enabled = true
		m.state.Enabled[manifest.ID] = true
		if err := m.saveStateLocked(); err != nil {
			return PluginInfo{}, err
		}
	}

	info := PluginInfo{
		Manifest:  manifest,
		Enabled:   enabled,
		Dir:       destDir,
		EntryPath: finalEntryPath,
	}
	m.plugins[manifest.ID] = info
	return clonePluginInfo(info), nil
}

// Uninstall removes an installed plugin directory and its persisted enabled state.
func (m *Manager) Uninstall(pluginID string) error {
	if err := ValidatePluginID(pluginID); err != nil {
		return err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if _, ok := m.plugins[pluginID]; !ok {
		return fmt.Errorf("%w: %s", ErrPluginNotFound, pluginID)
	}

	destDir, err := roomcrypto.SafeJoinPath(m.toolsDir, pluginID)
	if err != nil {
		return err
	}
	if err := os.RemoveAll(destDir); err != nil {
		return fmt.Errorf("remove plugin directory: %w", err)
	}

	delete(m.plugins, pluginID)
	delete(m.state.Enabled, pluginID)
	if err := m.saveStateLocked(); err != nil {
		return err
	}
	return nil
}

// Run verifies the plugin exists and is enabled, reads its WebAssembly binary,
// and executes it inside the sandbox with timeout and resource enforcement.
func (m *Manager) Run(ctx context.Context, pluginID string, workspaceDir string, input ToolInput) (ToolOutput, error) {
	if err := ValidatePluginID(pluginID); err != nil {
		return ToolOutput{Status: "error"}, err
	}

	m.mu.RLock()
	info, ok := m.plugins[pluginID]
	m.mu.RUnlock()
	if !ok {
		return ToolOutput{Status: "error"}, fmt.Errorf("%w: %s", ErrPluginNotFound, pluginID)
	}
	if !info.Enabled {
		return ToolOutput{Status: "error"}, fmt.Errorf("%w: %s", ErrPluginDisabled, pluginID)
	}

	entryPath, err := roomcrypto.SafeJoinPath(info.Dir, info.Entry)
	if err != nil {
		return ToolOutput{Status: "error"}, fmt.Errorf("unsafe plugin entry path: %w", err)
	}
	wasmBytes, err := os.ReadFile(entryPath)
	if err != nil {
		return ToolOutput{Status: "error"}, fmt.Errorf("read plugin wasm binary: %w", err)
	}

	return Execute(ctx, wasmBytes, info.Manifest, workspaceDir, input)
}

func (m *Manager) loadStateLocked() error {
	data, err := os.ReadFile(m.statePath)
	if errors.Is(err, os.ErrNotExist) {
		m.state = pluginState{Enabled: make(map[string]bool)}
		return nil
	}
	if err != nil {
		return fmt.Errorf("read plugin state: %w", err)
	}
	var st pluginState
	if err := json.Unmarshal(data, &st); err != nil {
		return fmt.Errorf("parse plugin state: %w", err)
	}
	if st.Enabled == nil {
		st.Enabled = make(map[string]bool)
	}
	m.state = st
	return nil
}

func (m *Manager) saveStateLocked() error {
	if m.state.Enabled == nil {
		m.state.Enabled = make(map[string]bool)
	}
	data, err := json.MarshalIndent(m.state, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal plugin state: %w", err)
	}
	tmp, err := os.CreateTemp(m.toolsDir, ".tmp-state-*")
	if err != nil {
		return fmt.Errorf("create temp state file: %w", err)
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return fmt.Errorf("write temp state file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("close temp state file: %w", err)
	}
	if err := os.Rename(tmpName, m.statePath); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("replace plugin state file: %w", err)
	}
	return nil
}

func (m *Manager) sortedListLocked() []PluginInfo {
	out := make([]PluginInfo, 0, len(m.plugins))
	for _, info := range m.plugins {
		out = append(out, clonePluginInfo(info))
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	return out
}

func clonePluginInfo(in PluginInfo) PluginInfo {
	out := in
	if in.Triggers != nil {
		out.Triggers = append([]string(nil), in.Triggers...)
	}
	if in.Params != nil {
		out.Params = append([]ParamSpec(nil), in.Params...)
	}
	return out
}

func loadPluginDir(pluginDir, expectedDirID string) (Manifest, string, error) {
	manifestPath, err := roomcrypto.SafeJoinPath(pluginDir, ManifestFilename)
	if err != nil {
		return Manifest{}, "", fmt.Errorf("manifest path: %w", err)
	}
	st, err := os.Stat(manifestPath)
	if err != nil {
		return Manifest{}, "", fmt.Errorf("stat manifest: %w", err)
	}
	if !st.Mode().IsRegular() {
		return Manifest{}, "", errors.New("manifest.json is not a regular file")
	}
	if st.Size() > MaxManifestBytes {
		return Manifest{}, "", fmt.Errorf("manifest.json exceeds %d bytes", MaxManifestBytes)
	}

	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		return Manifest{}, "", fmt.Errorf("read manifest: %w", err)
	}
	var manifest Manifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return Manifest{}, "", fmt.Errorf("parse manifest.json: %w", err)
	}
	if err := ValidateManifest(&manifest); err != nil {
		return Manifest{}, "", err
	}
	if expectedDirID != "" && manifest.ID != expectedDirID {
		return Manifest{}, "", fmt.Errorf("manifest id %q does not match directory name %q", manifest.ID, expectedDirID)
	}

	entryPath, err := roomcrypto.SafeJoinPath(pluginDir, manifest.Entry)
	if err != nil {
		return Manifest{}, "", fmt.Errorf("entry path %q: %w", manifest.Entry, err)
	}
	entryStat, err := os.Stat(entryPath)
	if err != nil {
		return Manifest{}, "", fmt.Errorf("stat entry %q: %w", manifest.Entry, err)
	}
	if !entryStat.Mode().IsRegular() {
		return Manifest{}, "", fmt.Errorf("entry %q is not a regular file", manifest.Entry)
	}

	return manifest, entryPath, nil
}

func resolveExtractedRoot(stageDir string) (string, error) {
	if _, err := os.Stat(filepath.Join(stageDir, ManifestFilename)); err == nil {
		return stageDir, nil
	}
	entries, err := os.ReadDir(stageDir)
	if err != nil {
		return "", fmt.Errorf("inspect staged plugin: %w", err)
	}
	if len(entries) == 1 && entries[0].IsDir() {
		subDir := filepath.Join(stageDir, entries[0].Name())
		if _, err := os.Stat(filepath.Join(subDir, ManifestFilename)); err == nil {
			return subDir, nil
		}
	}
	return "", fmt.Errorf("plugin zip missing %s", ManifestFilename)
}

func extractZipFileCapped(f *zip.File, destPath string, remainingBytes int64) (int64, error) {
	if remainingBytes < 0 {
		return 0, fmt.Errorf("exceeded max total uncompressed size (%d bytes)", MaxZipTotalBytes)
	}
	rc, err := f.Open()
	if err != nil {
		return 0, err
	}
	defer func() { _ = rc.Close() }()

	out, err := os.OpenFile(destPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return 0, err
	}
	defer func() { _ = out.Close() }()

	limited := io.LimitReader(rc, remainingBytes+1)
	n, err := io.Copy(out, limited)
	if err != nil {
		return 0, err
	}
	if n > remainingBytes {
		return 0, fmt.Errorf("exceeded max total uncompressed size (%d bytes)", MaxZipTotalBytes)
	}
	if err := out.Close(); err != nil {
		return 0, err
	}
	return n, nil
}
