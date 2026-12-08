package tunnel

import (
	"fmt"
	"os"

	"golang.org/x/sys/unix"
	"golang.zx2c4.com/wireguard/tun"
)

func createSystemTUN(name string, mtu int) (tun.Device, error) {
	ifr, err := unix.NewIfreq(name)
	if err != nil {
		return nil, fmt.Errorf("invalid TUN adapter name %q: %w", name, err)
	}
	const path = "/dev/net/tun"
	fd, err := unix.Open(path, unix.O_RDWR|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open %s for TUN adapter %q: %w", path, name, err)
	}
	// Use the WireGuard flags with IFF_TUN_EXCL to avoid modifying an existing adapter.
	ifr.SetUint16(unix.IFF_TUN | unix.IFF_NO_PI | unix.IFF_VNET_HDR | unix.IFF_TUN_EXCL)
	if err := unix.IoctlIfreq(fd, unix.TUNSETIFF, ifr); err != nil {
		_ = unix.Close(fd)
		return nil, fmt.Errorf("create TUN adapter %q (requires CAP_NET_ADMIN and an unused name): %w", name, err)
	}
	if err := unix.SetNonblock(fd, true); err != nil {
		_ = unix.Close(fd)
		return nil, fmt.Errorf("set TUN adapter %q nonblocking: %w", name, err)
	}
	file := os.NewFile(uintptr(fd), path)
	dev, err := tun.CreateTUNFromFile(file, mtu)
	if err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("initialize TUN adapter %q: %w", name, err)
	}
	return dev, nil
}
