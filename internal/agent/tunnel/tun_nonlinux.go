//go:build !linux

package tunnel

import (
	"fmt"
	"runtime"

	"golang.zx2c4.com/wireguard/tun"
)

func createSystemTUN(name string, mtu int) (tun.Device, error) {
	if runtime.GOOS == "darwin" {
		name = normalizeDarwinTUNName(name)
	}
	dev, err := tun.CreateTUN(name, mtu)
	if err == nil {
		return dev, nil
	}
	switch runtime.GOOS {
	case "windows":
		return nil, fmt.Errorf("create TUN adapter %q (ensure Administrator rights and wintun.dll): %w", name, err)
	case "darwin":
		return nil, fmt.Errorf("create macOS utun adapter %q (ensure root/sudo privileges): %w", name, err)
	default:
		return nil, fmt.Errorf("create TUN adapter %q: %w", name, err)
	}
}
