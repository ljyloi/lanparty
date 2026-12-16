//go:build linux

package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// registerOSProtocolHandler registers a per-user XDG .desktop handler for lanparty:// URIs.
func registerOSProtocolHandler() error {
	exe, err := os.Executable()
	if err != nil || exe == "" {
		return err
	}
	if strings.HasSuffix(exe, ".test") || strings.Contains(exe, "/go-build") {
		return nil
	}

	dataHome := strings.TrimSpace(os.Getenv("XDG_DATA_HOME"))
	if dataHome == "" {
		home, err := os.UserHomeDir()
		if err != nil || home == "" {
			return err
		}
		dataHome = filepath.Join(home, ".local", "share")
	}
	appsDir := filepath.Join(dataHome, "applications")
	if err := os.MkdirAll(appsDir, 0o755); err != nil {
		return err
	}

	desktopPath := filepath.Join(appsDir, "lanparty-url-handler.desktop")
	escapedExe := strings.ReplaceAll(exe, `"`, `\"`)
	content := fmt.Sprintf(`[Desktop Entry]
Type=Application
Name=LANParty
Comment=Virtual LAN P2P Gaming Workbench
Exec="%s" %%u
Terminal=false
NoDisplay=true
Categories=Game;Network;
MimeType=x-scheme-handler/lanparty;
`, escapedExe)

	if err := os.WriteFile(desktopPath, []byte(content), 0o644); err != nil {
		return err
	}
	if xdgMime, err := exec.LookPath("xdg-mime"); err == nil {
		_ = exec.Command(xdgMime, "default", "lanparty-url-handler.desktop", "x-scheme-handler/lanparty").Run()
	}
	return nil
}
