//go:build darwin

package netstack

import (
	"errors"
	"net"
	"syscall"

	"golang.org/x/sys/unix"
)

// DetectPhysicalUplink detects proxy TUNs (e.g. Clash Verge / Surge / Mihomo utun*)
// and locates the host's primary physical interface (such as en0) on macOS.
func DetectPhysicalUplink() PhysicalUplink {
	return detectUnixPhysicalUplink()
}

// bindUDPSocketToInterfaceV4 pins an IPv4 UDP socket to ifIndex using macOS IP_BOUND_IF (0 clears).
func bindUDPSocketToInterfaceV4(conn *net.UDPConn, ifIndex uint32) error {
	if conn == nil {
		return errors.New("nil udp4 conn")
	}
	raw, err := conn.SyscallConn()
	if err != nil {
		return err
	}
	return bindRawConnToInterfaceV4(raw, ifIndex)
}

func bindRawConnToInterfaceV4(raw syscall.RawConn, ifIndex uint32) error {
	var setErr error
	if err := raw.Control(func(fd uintptr) {
		setErr = unix.SetsockoptInt(int(fd), unix.IPPROTO_IP, unix.IP_BOUND_IF, int(ifIndex))
	}); err != nil {
		return err
	}
	return setErr
}

// bindUDPSocketToInterfaceV6 pins an IPv6 UDP socket to ifIndex using macOS IPV6_BOUND_IF (0 clears).
func bindUDPSocketToInterfaceV6(conn *net.UDPConn, ifIndex uint32) error {
	if conn == nil {
		return errors.New("nil udp6 conn")
	}
	raw, err := conn.SyscallConn()
	if err != nil {
		return err
	}
	var setErr error
	if err := raw.Control(func(fd uintptr) {
		setErr = unix.SetsockoptInt(int(fd), unix.IPPROTO_IPV6, unix.IPV6_BOUND_IF, int(ifIndex))
	}); err != nil {
		return err
	}
	return setErr
}

func bindUDPSocketMulticastInterfaceV4(_ *net.UDPConn, _ uint32) error {
	// IP_BOUND_IF already covers multicast egress on macOS.
	return nil
}
