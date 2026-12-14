package wasi

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// buildWASIFixture compiles a self-contained Go main package into a wasip1/wasm
// binary inside t.TempDir() so tests exercise real WASI execution with zero
// checked-in binary blobs.
func buildWASIFixture(t *testing.T, mainSrc string) []byte {
	t.Helper()

	dir := t.TempDir()
	goMod := "module fixture\n\ngo 1.24\n"
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte(goMod), 0o644); err != nil {
		t.Fatalf("write fixture go.mod: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "main.go"), []byte(mainSrc), 0o644); err != nil {
		t.Fatalf("write fixture main.go: %v", err)
	}

	outPath := filepath.Join(dir, "plugin.wasm")
	cmd := exec.Command("go", "build", "-o", outPath, ".")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(),
		"GOOS=wasip1",
		"GOARCH=wasm",
		"GOTOOLCHAIN=local",
		"CGO_ENABLED=0",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("build wasip1 fixture failed: %v\n%s", err, string(out))
	}

	wasmBytes, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatalf("read compiled wasm fixture: %v", err)
	}
	return wasmBytes
}

const inspectorFixtureSrc = `package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

type toolInput struct {
	ABI       string         ` + "`json:\"abi\"`" + `
	Trigger   string         ` + "`json:\"trigger\"`" + `
	Workspace string         ` + "`json:\"workspace\"`" + `
	Params    map[string]any ` + "`json:\"params\"`" + `
}

type diagnostic struct {
	Severity string ` + "`json:\"severity\"`" + `
	Code     string ` + "`json:\"code,omitempty\"`" + `
	Path     string ` + "`json:\"path,omitempty\"`" + `
	Message  string ` + "`json:\"message\"`" + `
}

type suggestedAction struct {
	Type    string         ` + "`json:\"type\"`" + `
	Label   string         ` + "`json:\"label\"`" + `
	Payload map[string]any ` + "`json:\"payload,omitempty\"`" + `
}

type toolOutput struct {
	Status           string            ` + "`json:\"status\"`" + `
	Summary          string            ` + "`json:\"summary\"`" + `
	Diagnostics      []diagnostic      ` + "`json:\"diagnostics,omitempty\"`" + `
	SuggestedActions []suggestedAction ` + "`json:\"suggested_actions,omitempty\"`" + `
}

func main() {
	raw, err := io.ReadAll(os.Stdin)
	if err != nil {
		fmt.Fprintf(os.Stderr, "read stdin: %v\n", err)
		os.Exit(2)
	}
	var in toolInput
	if err := json.Unmarshal(raw, &in); err != nil {
		fmt.Fprintf(os.Stderr, "parse stdin: %v\n", err)
		os.Exit(2)
	}

	// Verify only LP_ABI and LP_TRIGGER are exposed in the environment.
	for _, kv := range os.Environ() {
		parts := strings.SplitN(kv, "=", 2)
		if parts[0] != "LP_ABI" && parts[0] != "LP_TRIGGER" {
			fmt.Fprintf(os.Stderr, "unexpected host env leaked: %s\n", parts[0])
			os.Exit(3)
		}
	}

	// Verify sandbox blocks host /etc/passwd and parent traversal (../).
	if _, err := os.ReadFile("/etc/passwd"); err == nil {
		fmt.Fprintln(os.Stderr, "SANDBOX BREACH: read /etc/passwd succeeded")
		os.Exit(10)
	}
	if _, err := os.ReadDir(".."); err == nil {
		fmt.Fprintln(os.Stderr, "SANDBOX BREACH: readdir .. succeeded")
		os.Exit(11)
	}
	if _, err := os.ReadFile("../outside.txt"); err == nil {
		fmt.Fprintln(os.Stderr, "SANDBOX BREACH: read ../outside.txt succeeded")
		os.Exit(12)
	}
	if _, err := os.ReadFile("/workspace/../outside.txt"); err == nil {
		fmt.Fprintln(os.Stderr, "SANDBOX BREACH: read /workspace/../outside.txt succeeded")
		os.Exit(13)
	}

	// Verify /workspace is strictly read-only.
	if err := os.WriteFile("/workspace/escape_write.txt", []byte("nope"), 0o644); err == nil {
		fmt.Fprintln(os.Stderr, "SANDBOX BREACH: write to /workspace succeeded")
		os.Exit(14)
	}

	entries, err := os.ReadDir(in.Workspace)
	if err != nil {
		fmt.Fprintf(os.Stderr, "readdir workspace: %v\n", err)
		os.Exit(4)
	}

	var names []string
	var diags []diagnostic
	foundMarker := false
	for _, e := range entries {
		names = append(names, e.Name())
		if e.Name() == "marker.txt" {
			foundMarker = true
			data, err := os.ReadFile(filepath.Join(in.Workspace, e.Name()))
			if err != nil {
				fmt.Fprintf(os.Stderr, "read marker: %v\n", err)
				os.Exit(5)
			}
			diags = append(diags, diagnostic{
				Severity: "info",
				Code:     "MARKER_FOUND",
				Path:     "marker.txt",
				Message:  strings.TrimSpace(string(data)),
			})
		}
	}
	sort.Strings(names)

	status := "ok"
	if !foundMarker {
		status = "warn"
	}

	fmt.Fprintln(os.Stderr, "inspector ran cleanly")

	out := toolOutput{
		Status:      status,
		Summary:     fmt.Sprintf("files=%s abi=%s trigger=%s", strings.Join(names, ","), in.ABI, in.Trigger),
		Diagnostics: diags,
		SuggestedActions: []suggestedAction{
			{
				Type:    "copy_text",
				Label:   "Copy file list",
				Payload: map[string]any{"text": strings.Join(names, ",")},
			},
		},
	}
	if err := json.NewEncoder(os.Stdout).Encode(out); err != nil {
		fmt.Fprintf(os.Stderr, "encode stdout: %v\n", err)
		os.Exit(6)
	}
}
`

const infiniteLoopFixtureSrc = `package main

import "fmt"

func main() {
	var acc uint64
	for i := uint64(1); ; i++ {
		acc += i ^ (acc >> 3)
		if acc == 0xffffffffffffffff {
			fmt.Println(acc)
		}
	}
}
`

const memoryHogFixtureSrc = `package main

import (
	"fmt"
	"os"
)

func main() {
	// Keep allocating and touching 1 MiB chunks until the sandbox memory page limit stops us.
	var chunks [][]byte
	for i := 0; i < 128; i++ {
		b := make([]byte, 1024*1024)
		for j := 0; j < len(b); j += 4096 {
			b[j] = byte(i + j)
		}
		chunks = append(chunks, b)
	}
	fmt.Fprintf(os.Stdout, "{\"status\":\"ok\",\"summary\":\"allocated %d MB\"}\n", len(chunks))
}
`

const badJSONFixtureSrc = `package main

import "fmt"

func main() {
	fmt.Print("not valid json {{{")
}
`

const nonZeroExitFixtureSrc = `package main

import (
	"fmt"
	"os"
)

func main() {
	fmt.Fprintln(os.Stderr, "something went wrong inside plugin")
	os.Exit(42)
}
`

func writePluginZip(t *testing.T, zipPath string, files map[string][]byte) {
	t.Helper()
	f, err := os.Create(zipPath)
	if err != nil {
		t.Fatalf("create zip %s: %v", zipPath, err)
	}
	defer func() { _ = f.Close() }()

	zw := zip.NewWriter(f)
	for name, content := range files {
		w, err := zw.Create(name)
		if err != nil {
			t.Fatalf("create zip entry %s: %v", name, err)
		}
		if _, err := w.Write(content); err != nil {
			t.Fatalf("write zip entry %s: %v", name, err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("close zip writer: %v", err)
	}
}

func TestValidateManifest(t *testing.T) {
	t.Run("valid and clamped caps", func(t *testing.T) {
		m := Manifest{
			ID:      "mod.inspector-v1",
			Name:    "Mod Inspector",
			Version: "1.0.0",
			Kind:    Kind,
			ABI:     ABI,
			Entry:   "bin/tool.wasm",
			Permissions: Permissions{
				FS:          FSReadOnlyWorkspace,
				MaxMemoryMB: 9999,
				TimeoutMS:   999999,
			},
			Params: []ParamSpec{
				{Key: "strict", Label: "Strict Mode", Type: "bool", Default: true},
				{Key: "threshold", Label: "Threshold", Type: "float", Default: 0.5},
			},
		}
		if err := ValidateManifest(&m); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if m.Permissions.MaxMemoryMB != MaxMemoryMB {
			t.Fatalf("expected memory clamped to %d, got %d", MaxMemoryMB, m.Permissions.MaxMemoryMB)
		}
		if m.Permissions.TimeoutMS != MaxTimeoutMS {
			t.Fatalf("expected timeout clamped to %d, got %d", MaxTimeoutMS, m.Permissions.TimeoutMS)
		}
	})

	t.Run("defaults when zero", func(t *testing.T) {
		m := Manifest{
			ID:      "hello-tool",
			Name:    "Hello",
			Version: "0.1.0",
			Kind:    Kind,
			ABI:     ABI,
			Entry:   "plugin.wasm",
		}
		if err := ValidateManifest(&m); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if m.Permissions.FS != FSNone {
			t.Fatalf("expected default fs %q, got %q", FSNone, m.Permissions.FS)
		}
		if m.Permissions.MaxMemoryMB != DefaultMemoryMB {
			t.Fatalf("expected default memory %d, got %d", DefaultMemoryMB, m.Permissions.MaxMemoryMB)
		}
		if m.Permissions.TimeoutMS != DefaultTimeoutMS {
			t.Fatalf("expected default timeout %d, got %d", DefaultTimeoutMS, m.Permissions.TimeoutMS)
		}
	})

	invalidCases := []struct {
		name string
		mut  func(*Manifest)
	}{
		{"bad id uppercase", func(m *Manifest) { m.ID = "BadID" }},
		{"bad id short", func(m *Manifest) { m.ID = "a" }},
		{"bad id traversal", func(m *Manifest) { m.ID = "../evil" }},
		{"bad id double dot", func(m *Manifest) { m.ID = "a..b" }},
		{"bad kind", func(m *Manifest) { m.Kind = "native" }},
		{"bad abi", func(m *Manifest) { m.ABI = "lp.wasi.v99" }},
		{"bad entry traversal", func(m *Manifest) { m.Entry = "../plugin.wasm" }},
		{"bad entry ext", func(m *Manifest) { m.Entry = "plugin.exe" }},
		{"bad fs permission", func(m *Manifest) { m.Permissions.FS = "readwrite" }},
		{"negative memory", func(m *Manifest) { m.Permissions.MaxMemoryMB = -1 }},
		{"negative timeout", func(m *Manifest) { m.Permissions.TimeoutMS = -5 }},
		{"bad param type", func(m *Manifest) { m.Params = []ParamSpec{{Key: "k", Label: "K", Type: "object"}} }},
		{"duplicate param key", func(m *Manifest) {
			m.Params = []ParamSpec{
				{Key: "k", Label: "K1", Type: "string"},
				{Key: "k", Label: "K2", Type: "int"},
			}
		}},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			m := Manifest{
				ID:          "valid-tool",
				Name:        "Valid",
				Version:     "1.0.0",
				Kind:        Kind,
				ABI:         ABI,
				Entry:       "tool.wasm",
				Permissions: Permissions{FS: FSNone},
			}
			tc.mut(&m)
			if err := ValidateManifest(&m); err == nil {
				t.Fatalf("expected validation error for case %q, got nil", tc.name)
			}
		})
	}
}

func TestExecuteInspectorAndSandboxIsolation(t *testing.T) {
	t.Setenv("LP_HOST_SECRET_TEST", "do-not-leak")

	wasmBytes := buildWASIFixture(t, inspectorFixtureSrc)

	parentDir := t.TempDir()
	// Place a sensitive file outside the workspace to prove ../ traversal cannot read it.
	if err := os.WriteFile(filepath.Join(parentDir, "outside.txt"), []byte("host-secret"), 0o644); err != nil {
		t.Fatalf("write outside file: %v", err)
	}
	workspaceDir := filepath.Join(parentDir, "workspace")
	if err := os.MkdirAll(workspaceDir, 0o755); err != nil {
		t.Fatalf("mkdir workspace: %v", err)
	}
	if err := os.WriteFile(filepath.Join(workspaceDir, "marker.txt"), []byte("lanparty-ok"), 0o644); err != nil {
		t.Fatalf("write marker.txt: %v", err)
	}
	if err := os.WriteFile(filepath.Join(workspaceDir, "alpha.cfg"), []byte("a=1"), 0o644); err != nil {
		t.Fatalf("write alpha.cfg: %v", err)
	}

	manifest := Manifest{
		ID:      "workspace-inspector",
		Name:    "Workspace Inspector",
		Version: "1.0.0",
		Kind:    Kind,
		ABI:     ABI,
		Entry:   "inspector.wasm",
		Permissions: Permissions{
			FS:          FSReadOnlyWorkspace,
			MaxMemoryMB: 64,
			TimeoutMS:   5000,
		},
	}

	out, err := Execute(context.Background(), wasmBytes, manifest, workspaceDir, ToolInput{
		Trigger: "manual",
		Room: &RoomContext{
			RoomCode:  "ROOM42",
			Role:      "host",
			Game:      "factorio",
			VirtualIP: "10.10.0.1",
		},
		Params: map[string]any{"check": true},
	})
	if err != nil {
		t.Fatalf("Execute failed: %v (stderr=%q)", err, out.Stderr)
	}

	if out.Status != "ok" {
		t.Fatalf("expected status ok, got %q", out.Status)
	}
	expectedSummary := "files=alpha.cfg,marker.txt abi=lp.wasi.v1 trigger=manual"
	if out.Summary != expectedSummary {
		t.Fatalf("unexpected summary: got %q want %q", out.Summary, expectedSummary)
	}
	if len(out.Diagnostics) != 1 || out.Diagnostics[0].Code != "MARKER_FOUND" || out.Diagnostics[0].Message != "lanparty-ok" {
		t.Fatalf("unexpected diagnostics: %+v", out.Diagnostics)
	}
	if len(out.SuggestedActions) != 1 || out.SuggestedActions[0].Type != "copy_text" {
		t.Fatalf("unexpected suggested actions: %+v", out.SuggestedActions)
	}
	if !strings.Contains(out.Stderr, "inspector ran cleanly") {
		t.Fatalf("expected captured stderr, got %q", out.Stderr)
	}
	if _, err := os.Stat(filepath.Join(workspaceDir, "escape_write.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("workspace should remain untouched and read-only")
	}
}

func TestExecuteTimeoutAbortsInfiniteLoop(t *testing.T) {
	wasmBytes := buildWASIFixture(t, infiniteLoopFixtureSrc)

	manifest := Manifest{
		ID:      "infinite-loop",
		Name:    "Infinite Loop",
		Version: "1.0.0",
		Kind:    Kind,
		ABI:     ABI,
		Entry:   "loop.wasm",
		Permissions: Permissions{
			FS:          FSNone,
			MaxMemoryMB: 64,
			TimeoutMS:   200,
		},
	}

	out, err := Execute(context.Background(), wasmBytes, manifest, "", ToolInput{Trigger: "test"})

	if err == nil {
		t.Fatalf("expected timeout error, got nil (output=%+v)", out)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded error, got: %v", err)
	}
	if out.DurationMs > 3000 {
		t.Fatalf("plugin execution timeout took too long to abort: %dms", out.DurationMs)
	}
}

func TestExecuteMemoryLimitEnforced(t *testing.T) {
	wasmBytes := buildWASIFixture(t, memoryHogFixtureSrc)

	manifest := Manifest{
		ID:      "memory-hog",
		Name:    "Memory Hog",
		Version: "1.0.0",
		Kind:    Kind,
		ABI:     ABI,
		Entry:   "hog.wasm",
		Permissions: Permissions{
			FS:          FSNone,
			MaxMemoryMB: 24,
			TimeoutMS:   10000,
		},
	}

	out, err := Execute(context.Background(), wasmBytes, manifest, "", ToolInput{Trigger: "test"})
	if err == nil {
		t.Fatalf("expected memory limit failure, got nil (output=%+v)", out)
	}
	if out.Status != "error" {
		t.Fatalf("expected error status on OOM, got %q", out.Status)
	}
}

func TestExecuteErrorPaths(t *testing.T) {
	badJSONWasm := buildWASIFixture(t, badJSONFixtureSrc)
	nonZeroWasm := buildWASIFixture(t, nonZeroExitFixtureSrc)

	baseManifest := Manifest{
		ID:          "error-tester",
		Name:        "Error Tester",
		Version:     "1.0.0",
		Kind:        Kind,
		ABI:         ABI,
		Entry:       "err.wasm",
		Permissions: Permissions{FS: FSNone, MaxMemoryMB: 64, TimeoutMS: 5000},
	}

	t.Run("invalid JSON stdout", func(t *testing.T) {
		_, err := Execute(context.Background(), badJSONWasm, baseManifest, "", ToolInput{})
		if err == nil || !strings.Contains(err.Error(), "invalid JSON") {
			t.Fatalf("expected invalid JSON error, got %v", err)
		}
	})

	t.Run("non-zero exit with stderr", func(t *testing.T) {
		out, err := Execute(context.Background(), nonZeroWasm, baseManifest, "", ToolInput{})
		if err == nil || !strings.Contains(err.Error(), "exited with code 42") {
			t.Fatalf("expected exit code 42 error, got %v", err)
		}
		if !strings.Contains(out.Stderr, "something went wrong inside plugin") {
			t.Fatalf("expected stderr to be captured, got %q", out.Stderr)
		}
	})
}

func TestManagerLifecycleAndInstallSecurity(t *testing.T) {
	inspectorWasm := buildWASIFixture(t, inspectorFixtureSrc)

	baseDir := t.TempDir()
	mgr, err := NewManager(baseDir)
	if err != nil {
		t.Fatalf("NewManager failed: %v", err)
	}
	if got := mgr.List(); len(got) != 0 {
		t.Fatalf("expected empty plugin list, got %d", len(got))
	}

	validManifest := Manifest{
		ID:          "demo.inspector",
		Name:        "Demo Inspector",
		Version:     "1.2.3",
		Kind:        Kind,
		ABI:         ABI,
		Entry:       "inspector.wasm",
		Author:      "LANParty Tests",
		Description: "Inspects workspace files",
		Triggers:    []string{"manual", "pre_transfer"},
		Permissions: Permissions{
			FS:          FSReadOnlyWorkspace,
			MaxMemoryMB: 64,
			TimeoutMS:   5000,
		},
	}
	manifestJSON, err := json.Marshal(validManifest)
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}

	// 1. Malicious zip-slip archive must be rejected and leave nothing installed.
	zipSlipPath := filepath.Join(t.TempDir(), "evil-slip.zip")
	writePluginZip(t, zipSlipPath, map[string][]byte{
		"manifest.json":   manifestJSON,
		"../../evil.wasm": inspectorWasm,
		"inspector.wasm":  inspectorWasm,
	})
	if _, err := mgr.InstallZip(zipSlipPath); err == nil {
		t.Fatalf("expected zip-slip archive to be rejected")
	}
	if _, err := os.Stat(filepath.Join(baseDir, "evil.wasm")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("zip-slip wrote outside target directory")
	}

	// 2. Archive containing a symlink entry must be rejected.
	symlinkZipPath := filepath.Join(t.TempDir(), "evil-symlink.zip")
	{
		f, err := os.Create(symlinkZipPath)
		if err != nil {
			t.Fatalf("create symlink zip: %v", err)
		}
		zw := zip.NewWriter(f)
		hdr := &zip.FileHeader{Name: "link.wasm", Method: zip.Deflate}
		hdr.SetMode(os.ModeSymlink | 0o777)
		w, err := zw.CreateHeader(hdr)
		if err != nil {
			t.Fatalf("create symlink header: %v", err)
		}
		_, _ = w.Write([]byte("/etc/passwd"))
		_ = zw.Close()
		_ = f.Close()
	}
	if _, err := mgr.InstallZip(symlinkZipPath); err == nil {
		t.Fatalf("expected symlink zip to be rejected")
	}

	// 3. Invalid non-wasm binary must be rejected by wazero CompileModule before committing.
	badWasmZipPath := filepath.Join(t.TempDir(), "invalid-wasm.zip")
	writePluginZip(t, badWasmZipPath, map[string][]byte{
		"manifest.json":  manifestJSON,
		"inspector.wasm": []byte("definitely not valid webassembly bytes"),
	})
	if _, err := mgr.InstallZip(badWasmZipPath); err == nil {
		t.Fatalf("expected invalid non-wasm archive to be rejected")
	}
	if got := mgr.List(); len(got) != 0 {
		t.Fatalf("failed install should not register plugin, got %d", len(got))
	}

	// 4. Valid zip installs cleanly and is runnable.
	validZipPath := filepath.Join(t.TempDir(), "demo-inspector.zip")
	writePluginZip(t, validZipPath, map[string][]byte{
		"manifest.json":  manifestJSON,
		"inspector.wasm": inspectorWasm,
	})
	installed, err := mgr.InstallZip(validZipPath)
	if err != nil {
		t.Fatalf("InstallZip valid archive failed: %v", err)
	}
	if installed.ID != validManifest.ID || !installed.Enabled {
		t.Fatalf("unexpected installed plugin info: %+v", installed)
	}

	workspaceDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(workspaceDir, "marker.txt"), []byte("hello-mgr"), 0o644); err != nil {
		t.Fatalf("write marker: %v", err)
	}

	out, err := mgr.Run(context.Background(), installed.ID, workspaceDir, ToolInput{Trigger: "manual"})
	if err != nil {
		t.Fatalf("mgr.Run failed: %v", err)
	}
	if out.Status != "ok" || len(out.Diagnostics) != 1 || out.Diagnostics[0].Message != "hello-mgr" {
		t.Fatalf("unexpected mgr.Run output: %+v", out)
	}

	// 5. SetEnabled(false) blocks Run and persists across Discover / fresh Manager.
	if err := mgr.SetEnabled(installed.ID, false); err != nil {
		t.Fatalf("SetEnabled(false) failed: %v", err)
	}
	if _, err := mgr.Run(context.Background(), installed.ID, workspaceDir, ToolInput{Trigger: "manual"}); !errors.Is(err, ErrPluginDisabled) {
		t.Fatalf("expected ErrPluginDisabled when disabled, got %v", err)
	}

	// Corrupt sibling directory in tools/ should be safely ignored by Discover.
	if err := os.MkdirAll(filepath.Join(baseDir, "tools", "broken-plugin"), 0o755); err != nil {
		t.Fatalf("mkdir broken-plugin: %v", err)
	}
	if err := os.WriteFile(filepath.Join(baseDir, "tools", "broken-plugin", "manifest.json"), []byte("{bad"), 0o644); err != nil {
		t.Fatalf("write broken manifest: %v", err)
	}

	mgr2, err := NewManager(baseDir)
	if err != nil {
		t.Fatalf("re-open NewManager failed: %v", err)
	}
	list := mgr2.List()
	if len(list) != 1 || list[0].ID != installed.ID || list[0].Enabled {
		t.Fatalf("expected 1 disabled plugin after rediscovery, got %+v", list)
	}

	// Re-enable and run again.
	if err := mgr2.SetEnabled(installed.ID, true); err != nil {
		t.Fatalf("SetEnabled(true) failed: %v", err)
	}
	if _, err := mgr2.Run(context.Background(), installed.ID, workspaceDir, ToolInput{Trigger: "manual"}); err != nil {
		t.Fatalf("mgr2.Run after re-enable failed: %v", err)
	}

	// 6. Uninstall removes plugin directory and state.
	if err := mgr2.Uninstall(installed.ID); err != nil {
		t.Fatalf("Uninstall failed: %v", err)
	}
	if len(mgr2.List()) != 0 {
		t.Fatalf("expected empty list after Uninstall")
	}
	if _, err := os.Stat(filepath.Join(baseDir, "tools", installed.ID)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected plugin directory to be deleted")
	}
	if _, err := mgr2.Run(context.Background(), installed.ID, workspaceDir, ToolInput{}); !errors.Is(err, ErrPluginNotFound) {
		t.Fatalf("expected ErrPluginNotFound after Uninstall, got %v", err)
	}
}

func TestLimitedBufferCap(t *testing.T) {
	b := newLimitedBuffer(10)
	_, _ = b.Write([]byte("123456"))
	_, _ = b.Write([]byte("7890abcdef"))
	if !b.truncated {
		t.Fatalf("expected truncated=true")
	}
	if !bytes.Equal(b.Bytes(), []byte("1234567890")) {
		t.Fatalf("unexpected captured bytes: %q", string(b.Bytes()))
	}
}
