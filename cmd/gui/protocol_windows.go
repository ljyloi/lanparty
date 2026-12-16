//go:build windows

package main

import (
	"fmt"
	"os"
	"strings"

	"golang.org/x/sys/windows/registry"
)

// registerOSProtocolHandler registers the lanparty:// URI scheme under HKCU\Software\Classes\lanparty
// so both installed and portable Windows builds open lanparty:// links without requiring elevation.
func registerOSProtocolHandler() error {
	exe, err := os.Executable()
	if err != nil || exe == "" {
		return err
	}
	lower := strings.ToLower(exe)
	if strings.HasSuffix(lower, ".test.exe") {
		return nil
	}

	wantCmd := fmt.Sprintf(`"%s" "%%1"`, exe)
	// If machine-wide HKLM registration (from Inno Setup) already points to this exact binary,
	// avoid creating a redundant HKCU override that could outlive uninstall.
	if hklmCmd, err := registry.OpenKey(registry.LOCAL_MACHINE, `Software\Classes\lanparty\shell\open\command`, registry.QUERY_VALUE); err == nil {
		existing, _, valErr := hklmCmd.GetStringValue("")
		_ = hklmCmd.Close()
		if valErr == nil && strings.EqualFold(strings.TrimSpace(existing), wantCmd) {
			return nil
		}
	}

	rootKey, _, err := registry.CreateKey(registry.CURRENT_USER, `Software\Classes\lanparty`, registry.SET_VALUE)
	if err != nil {
		return err
	}
	defer rootKey.Close()
	if err := rootKey.SetStringValue("", "URL:LANParty Protocol"); err != nil {
		return err
	}
	if err := rootKey.SetStringValue("URL Protocol", ""); err != nil {
		return err
	}

	iconKey, _, err := registry.CreateKey(registry.CURRENT_USER, `Software\Classes\lanparty\DefaultIcon`, registry.SET_VALUE)
	if err == nil {
		_ = iconKey.SetStringValue("", fmt.Sprintf(`"%s",0`, exe))
		_ = iconKey.Close()
	}

	cmdKey, _, err := registry.CreateKey(registry.CURRENT_USER, `Software\Classes\lanparty\shell\open\command`, registry.SET_VALUE)
	if err != nil {
		return err
	}
	defer cmdKey.Close()
	return cmdKey.SetStringValue("", wantCmd)
}
