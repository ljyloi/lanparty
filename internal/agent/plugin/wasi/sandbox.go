package wasi

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/imports/wasi_snapshot_preview1"
	"github.com/tetratelabs/wazero/sys"
)

const wasmPagesPerMB = 16 // 1 Wasm memory page = 64 KiB; 16 pages = 1 MiB.

// limitedBuffer captures at most limit bytes without failing the writer,
// preventing untrusted plugins from causing unbounded host memory growth.
type limitedBuffer struct {
	buf       bytes.Buffer
	limit     int
	truncated bool
}

func newLimitedBuffer(limit int) *limitedBuffer {
	return &limitedBuffer{limit: limit}
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	remaining := b.limit - b.buf.Len()
	if remaining <= 0 {
		b.truncated = true
		return len(p), nil
	}
	if len(p) > remaining {
		_, _ = b.buf.Write(p[:remaining])
		b.truncated = true
		return len(p), nil
	}
	_, _ = b.buf.Write(p)
	return len(p), nil
}

func (b *limitedBuffer) Bytes() []byte {
	return b.buf.Bytes()
}

func (b *limitedBuffer) String() string {
	s := b.buf.String()
	if b.truncated {
		return s + "\n[truncated]"
	}
	return s
}

// CompileCheck compiles wasmBytes with wazero to verify it is a valid WebAssembly
// module without instantiating or running it.
func CompileCheck(ctx context.Context, wasmBytes []byte) error {
	if len(wasmBytes) == 0 {
		return errors.New("empty wasm module")
	}
	rt := wazero.NewRuntimeWithConfig(ctx, wazero.NewRuntimeConfigInterpreter().WithCloseOnContextDone(true))
	defer func() { _ = rt.Close(context.Background()) }()

	compiled, err := rt.CompileModule(ctx, wasmBytes)
	if err != nil {
		return fmt.Errorf("compile wasm module: %w", err)
	}
	_ = compiled.Close(context.Background())
	return nil
}

// Execute runs a WASI tool plugin inside a strict pure-Go wazero sandbox.
//
// Sandbox guarantees:
//   - Hard wall-clock timeout via context cancellation + WithCloseOnContextDone(true)
//   - Hard Wasm linear memory page cap via WithMemoryLimitPages
//   - Capped stdout and stderr buffers (MaxOutputBytes)
//   - Zero host environment variables leaked (only LP_ABI and LP_TRIGGER)
//   - Zero network capabilities
//   - Optional single read-only host workspace mount at /workspace (only when manifest.Permissions.FS == "readonly_workspace")
func Execute(ctx context.Context, wasmBytes []byte, manifest Manifest, hostWorkspaceDir string, input ToolInput) (ToolOutput, error) {
	if len(wasmBytes) == 0 {
		return ToolOutput{Status: "error"}, errors.New("wasm module bytes are empty")
	}
	if err := ValidateManifest(&manifest); err != nil {
		return ToolOutput{Status: "error"}, fmt.Errorf("invalid manifest: %w", err)
	}

	input.ABI = ABI

	var resolvedWorkspace string
	if manifest.Permissions.FS == FSReadOnlyWorkspace && hostWorkspaceDir != "" {
		resolved, err := filepath.EvalSymlinks(hostWorkspaceDir)
		if err != nil {
			return ToolOutput{Status: "error"}, fmt.Errorf("resolve workspace directory: %w", err)
		}
		info, err := os.Stat(resolved)
		if err != nil {
			return ToolOutput{Status: "error"}, fmt.Errorf("stat workspace directory: %w", err)
		}
		if !info.IsDir() {
			return ToolOutput{Status: "error"}, fmt.Errorf("workspace path %q is not a directory", hostWorkspaceDir)
		}
		resolvedWorkspace = resolved
		input.Workspace = WorkspaceMountPath
		if input.TargetKind == "" {
			input.TargetKind = "directory"
		}
	} else {
		input.Workspace = ""
		if input.TargetKind == "" {
			input.TargetKind = "none"
		}
	}

	inputJSON, err := json.Marshal(input)
	if err != nil {
		return ToolOutput{Status: "error"}, fmt.Errorf("marshal tool input: %w", err)
	}

	pages := uint32(manifest.Permissions.MaxMemoryMB) * wasmPagesPerMB
	// Use wazero's pure-Go interpreter rather than AOT JIT:
	//  - One-shot local tool runs start in ~20ms instead of multi-second JIT compilation;
	//  - Allocates zero executable JIT pages (friendlier to Windows Defender & anti-cheat);
	//  - Enforces deterministic context-cancellation checks on every loop/call edge.
	rtCfg := wazero.NewRuntimeConfigInterpreter().
		WithCloseOnContextDone(true).
		WithMemoryLimitPages(pages)

	rt := wazero.NewRuntimeWithConfig(ctx, rtCfg)
	defer func() { _ = rt.Close(context.Background()) }()

	if _, err := wasi_snapshot_preview1.Instantiate(ctx, rt); err != nil {
		return ToolOutput{Status: "error"}, fmt.Errorf("instantiate wasi_snapshot_preview1: %w", err)
	}

	// Compile before starting the execution deadline so timeout_ms enforces
	// plugin execution time rather than host JIT compilation latency.
	compiled, err := rt.CompileModule(ctx, wasmBytes)
	if err != nil {
		return ToolOutput{Status: "error"}, fmt.Errorf("compile wasi plugin %q: %w", manifest.ID, err)
	}

	timeout := time.Duration(manifest.Permissions.TimeoutMS) * time.Millisecond
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	limitedStdout := newLimitedBuffer(MaxOutputBytes)
	limitedStderr := newLimitedBuffer(MaxOutputBytes)

	modCfg := wazero.NewModuleConfig().
		WithName(manifest.ID).
		WithArgs(manifest.ID).
		WithStdin(bytes.NewReader(inputJSON)).
		WithStdout(limitedStdout).
		WithStderr(limitedStderr).
		WithEnv("LP_ABI", ABI).
		WithEnv("LP_TRIGGER", input.Trigger).
		WithSysWalltime().
		WithSysNanotime().
		WithNanosleep(func(ns int64) {
			if ns <= 0 {
				return
			}
			timer := time.NewTimer(time.Duration(ns))
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-runCtx.Done():
			}
		}).
		WithRandSource(rand.Reader)

	if resolvedWorkspace != "" {
		// Strictly mount only the verified workspace directory read-only at /workspace.
		// Never mount "/" or any other host directory.
		modCfg = modCfg.WithFSConfig(
			wazero.NewFSConfig().WithReadOnlyDirMount(resolvedWorkspace, WorkspaceMountPath),
		)
	}

	execStart := time.Now()
	_, execErr := rt.InstantiateModule(runCtx, compiled, modCfg)
	durationMs := time.Since(execStart).Milliseconds()
	stderrStr := strings.TrimSpace(limitedStderr.String())

	if execErr != nil {
		var exitErr *sys.ExitError
		isExitErr := errors.As(execErr, &exitErr)

		switch {
		case errors.Is(runCtx.Err(), context.DeadlineExceeded) ||
			errors.Is(execErr, context.DeadlineExceeded) ||
			(isExitErr && exitErr.ExitCode() == sys.ExitCodeDeadlineExceeded):
			return ToolOutput{
				Status:     "error",
				Summary:    fmt.Sprintf("plugin timed out after %dms", manifest.Permissions.TimeoutMS),
				DurationMs: durationMs,
				Stderr:     stderrStr,
			}, fmt.Errorf("wasi plugin %q timed out after %dms: %w", manifest.ID, manifest.Permissions.TimeoutMS, context.DeadlineExceeded)

		case errors.Is(runCtx.Err(), context.Canceled) ||
			errors.Is(execErr, context.Canceled) ||
			(isExitErr && exitErr.ExitCode() == sys.ExitCodeContextCanceled):
			return ToolOutput{
				Status:     "error",
				Summary:    "plugin execution canceled",
				DurationMs: durationMs,
				Stderr:     stderrStr,
			}, fmt.Errorf("wasi plugin %q canceled: %w", manifest.ID, context.Canceled)

		case isExitErr && exitErr.ExitCode() == 0:
			// Clean WASI exit(0).

		case isExitErr:
			msg := fmt.Sprintf("wasi plugin %q exited with code %d", manifest.ID, exitErr.ExitCode())
			if stderrStr != "" {
				msg = fmt.Sprintf("%s: %s", msg, truncateForErr(stderrStr, 512))
			}
			return ToolOutput{
				Status:     "error",
				Summary:    msg,
				DurationMs: durationMs,
				Stderr:     stderrStr,
			}, errors.New(msg)

		default:
			return ToolOutput{
				Status:     "error",
				Summary:    fmt.Sprintf("plugin execution failed: %v", execErr),
				DurationMs: durationMs,
				Stderr:     stderrStr,
			}, fmt.Errorf("wasi plugin %q execution failed: %w", manifest.ID, execErr)
		}
	}

	if limitedStdout.truncated {
		return ToolOutput{
			Status:     "error",
			Summary:    fmt.Sprintf("plugin stdout exceeded %d bytes", MaxOutputBytes),
			DurationMs: durationMs,
			Stderr:     stderrStr,
		}, fmt.Errorf("wasi plugin %q stdout exceeded max size (%d bytes)", manifest.ID, MaxOutputBytes)
	}

	rawOut := bytes.TrimSpace(limitedStdout.Bytes())
	if len(rawOut) == 0 {
		return ToolOutput{
			Status:     "error",
			Summary:    "plugin produced empty output",
			DurationMs: durationMs,
			Stderr:     stderrStr,
		}, fmt.Errorf("wasi plugin %q produced empty stdout", manifest.ID)
	}

	var out ToolOutput
	if err := json.Unmarshal(rawOut, &out); err != nil {
		return ToolOutput{
			Status:     "error",
			Summary:    "plugin returned invalid JSON output",
			DurationMs: durationMs,
			Stderr:     stderrStr,
		}, fmt.Errorf("wasi plugin %q returned invalid JSON output: %w", manifest.ID, err)
	}

	switch out.Status {
	case "ok", "warn", "error":
	default:
		return ToolOutput{
			Status:     "error",
			Summary:    fmt.Sprintf("plugin returned invalid status %q", out.Status),
			DurationMs: durationMs,
			Stderr:     stderrStr,
		}, fmt.Errorf("wasi plugin %q returned invalid status %q", manifest.ID, out.Status)
	}

	out.DurationMs = durationMs
	out.Stderr = stderrStr
	return out, nil
}

func truncateForErr(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max] + "..."
}
