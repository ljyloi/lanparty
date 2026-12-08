//go:build !linux

package tunnel

import (
	"fmt"
	"runtime"

	"golang.zx2c4.com/wireguard/tun"
)

func createSystemTUN(name string, mtu int) (tun.Device, error) {
	dev, err := tun.CreateTUN(name, mtu)
	if err == nil {
		return dev, nil
	}
	if runtime.GOOS == "windows" {
		return nil, fmt.Errorf("create TUN adapter %q (ensure Administrator rights and wintun.dll): %w", name, err)
	}
	return nil, fmt.Errorf("create TUN adapter %q: %w", name, err)
}
