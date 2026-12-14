package wasi

import (
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/ljyloi/lanparty/pkg/roomcrypto"
)

const (
	// ABI is the current LANParty WASI tool plugin contract version.
	ABI = "lp.wasi.v1"
	// Kind identifies a WASI tool plugin in manifest.json.
	Kind = "wasi_tool"

	// Filesystem permission modes.
	FSNone              = "none"
	FSReadOnlyWorkspace = "readonly_workspace"

	// WorkspaceMountPath is the guest path where the read-only host workspace is mounted.
	WorkspaceMountPath = "/workspace"

	// ManifestFilename is the required metadata file inside each plugin directory.
	ManifestFilename = "manifest.json"

	// Hard runtime and packaging safety limits.
	DefaultMemoryMB  = 64
	MaxMemoryMB      = 256
	DefaultTimeoutMS = 10000
	MaxTimeoutMS     = 60000
	MaxOutputBytes   = 2 * 1024 * 1024
	MaxZipTotalBytes = 32 * 1024 * 1024
	MaxZipEntries    = 1024
	MaxManifestBytes = 256 * 1024
)

var (
	ErrPluginNotFound = errors.New("wasi plugin not found")
	ErrPluginDisabled = errors.New("wasi plugin is disabled")

	pluginIDRegex = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{1,63}$`)
)

// Manifest describes a WASI tool plugin packaged in manifest.json.
type Manifest struct {
	ID          string      `json:"id"`
	Name        string      `json:"name"`
	Version     string      `json:"version"`
	Kind        string      `json:"kind"`
	ABI         string      `json:"abi"`
	Entry       string      `json:"entry"`
	Author      string      `json:"author,omitempty"`
	Description string      `json:"description,omitempty"`
	Triggers    []string    `json:"triggers,omitempty"`
	Permissions Permissions `json:"permissions"`
	Params      []ParamSpec `json:"params,omitempty"`
}

// Permissions declares the sandbox capabilities and resource limits requested by a plugin.
type Permissions struct {
	FS          string `json:"fs"`
	MaxMemoryMB int    `json:"max_memory_mb,omitempty"`
	TimeoutMS   int    `json:"timeout_ms,omitempty"`
}

// ParamSpec describes a user-configurable tool parameter rendered by clients.
type ParamSpec struct {
	Key         string `json:"key"`
	Label       string `json:"label"`
	Type        string `json:"type"`
	Default     any    `json:"default,omitempty"`
	Description string `json:"description,omitempty"`
}

// PluginInfo combines a validated plugin manifest with its local runtime installation metadata.
type PluginInfo struct {
	Manifest
	Enabled   bool   `json:"enabled"`
	Dir       string `json:"dir,omitempty"`
	EntryPath string `json:"entry_path,omitempty"`
}

// RoomContext provides optional read-only LANParty room metadata to a tool plugin.
type RoomContext struct {
	RoomCode  string `json:"room_code,omitempty"`
	Role      string `json:"role,omitempty"`
	Game      string `json:"game,omitempty"`
	VirtualIP string `json:"virtual_ip,omitempty"`
}

// ToolInput is serialized as JSON and passed to the WASI plugin via stdin.
type ToolInput struct {
	ABI        string         `json:"abi"`
	Trigger    string         `json:"trigger,omitempty"`
	Workspace  string         `json:"workspace,omitempty"`
	TargetKind string         `json:"target_kind,omitempty"`
	Room       *RoomContext   `json:"room,omitempty"`
	Context    map[string]any `json:"context,omitempty"`
	Params     map[string]any `json:"params,omitempty"`
}

// ToolDiagnostic is a structured finding emitted by a tool plugin.
type ToolDiagnostic struct {
	Severity string `json:"severity"`
	Code     string `json:"code,omitempty"`
	Path     string `json:"path,omitempty"`
	Message  string `json:"message"`
}

// SuggestedAction is an advisory follow-up action proposed by a tool plugin.
// The host/UI always decides whether and how to execute it.
type SuggestedAction struct {
	Type    string         `json:"type"`
	Label   string         `json:"label"`
	Payload map[string]any `json:"payload,omitempty"`
}

// ToolOutput is parsed from JSON emitted on the WASI plugin's stdout, augmented
// with host-measured runtime metadata.
type ToolOutput struct {
	Status           string            `json:"status"`
	Summary          string            `json:"summary"`
	Diagnostics      []ToolDiagnostic  `json:"diagnostics,omitempty"`
	SuggestedActions []SuggestedAction `json:"suggested_actions,omitempty"`
	DurationMs       int64             `json:"duration_ms"`
	Stderr           string            `json:"stderr,omitempty"`
}

// ValidatePluginID checks that id conforms to the strict plugin identifier format
// and is safe to use as a single path segment across platforms.
func ValidatePluginID(id string) error {
	if !pluginIDRegex.MatchString(id) {
		return fmt.Errorf("invalid plugin id %q: must match %s", id, pluginIDRegex.String())
	}
	if strings.Contains(id, "..") {
		return fmt.Errorf("invalid plugin id %q: must not contain '..'", id)
	}
	if _, err := roomcrypto.ValidateRelativePath(id); err != nil {
		return fmt.Errorf("invalid plugin id %q: %w", id, err)
	}
	return nil
}

// ValidateManifest validates m and normalizes/clamps resource permission caps in place.
func ValidateManifest(m *Manifest) error {
	if m == nil {
		return errors.New("manifest is nil")
	}
	if err := ValidatePluginID(m.ID); err != nil {
		return err
	}
	if strings.TrimSpace(m.Name) == "" {
		return errors.New("manifest name is required")
	}
	if len(m.Name) > 128 {
		return errors.New("manifest name exceeds 128 bytes")
	}
	if strings.TrimSpace(m.Version) == "" {
		return errors.New("manifest version is required")
	}
	if len(m.Version) > 64 {
		return errors.New("manifest version exceeds 64 bytes")
	}
	if m.Kind != Kind {
		return fmt.Errorf("unsupported manifest kind %q: expected %q", m.Kind, Kind)
	}
	if m.ABI != ABI {
		return fmt.Errorf("unsupported manifest abi %q: expected %q", m.ABI, ABI)
	}

	cleanEntry, err := roomcrypto.ValidateRelativePath(m.Entry)
	if err != nil {
		return fmt.Errorf("invalid manifest entry %q: %w", m.Entry, err)
	}
	if !strings.HasSuffix(strings.ToLower(cleanEntry), ".wasm") {
		return fmt.Errorf("invalid manifest entry %q: must end with .wasm", m.Entry)
	}
	m.Entry = cleanEntry

	switch m.Permissions.FS {
	case "":
		m.Permissions.FS = FSNone
	case FSNone, FSReadOnlyWorkspace:
	default:
		return fmt.Errorf("unsupported permissions.fs %q: must be %q or %q", m.Permissions.FS, FSNone, FSReadOnlyWorkspace)
	}

	if m.Permissions.MaxMemoryMB < 0 {
		return fmt.Errorf("invalid permissions.max_memory_mb %d: must be non-negative", m.Permissions.MaxMemoryMB)
	}
	if m.Permissions.MaxMemoryMB == 0 {
		m.Permissions.MaxMemoryMB = DefaultMemoryMB
	} else if m.Permissions.MaxMemoryMB > MaxMemoryMB {
		m.Permissions.MaxMemoryMB = MaxMemoryMB
	}

	if m.Permissions.TimeoutMS < 0 {
		return fmt.Errorf("invalid permissions.timeout_ms %d: must be non-negative", m.Permissions.TimeoutMS)
	}
	if m.Permissions.TimeoutMS == 0 {
		m.Permissions.TimeoutMS = DefaultTimeoutMS
	} else if m.Permissions.TimeoutMS > MaxTimeoutMS {
		m.Permissions.TimeoutMS = MaxTimeoutMS
	}

	seenParams := make(map[string]struct{}, len(m.Params))
	for i, p := range m.Params {
		if strings.TrimSpace(p.Key) == "" {
			return fmt.Errorf("params[%d]: key is required", i)
		}
		if _, dup := seenParams[p.Key]; dup {
			return fmt.Errorf("params[%d]: duplicate key %q", i, p.Key)
		}
		seenParams[p.Key] = struct{}{}
		switch p.Type {
		case "bool", "string", "float", "int":
		default:
			return fmt.Errorf("params[%d] (%q): unsupported type %q", i, p.Key, p.Type)
		}
	}

	return nil
}
