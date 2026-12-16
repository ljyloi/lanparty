//go:build !windows && !linux

package main

// registerOSProtocolHandler is a no-op on macOS (where CFBundleURLTypes in Info.plist
// registers the lanparty:// URI scheme) and other platforms.
func registerOSProtocolHandler() error {
	return nil
}
