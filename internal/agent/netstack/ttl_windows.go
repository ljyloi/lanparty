//go:build windows

package netstack

import (
	"errors"
	"net"
	"syscall"
)

const defaultWindowsIPv4TTL = 128

func getIPv4TTL(conn *net.UDPConn) (int, error) {
	if conn == nil {
		return 0, errors.New("nil udp conn")
	}
	return defaultWindowsIPv4TTL, nil
}

func setIPv4TTL(conn *net.UDPConn, ttl int) error {
	if conn == nil {
		return errors.New("nil udp conn")
	}
	raw, err := conn.SyscallConn()
	if err != nil {
		return err
	}
	var setErr error
	if err := raw.Control(func(fd uintptr) {
		setErr = syscall.SetsockoptInt(syscall.Handle(fd), syscall.IPPROTO_IP, syscall.IP_TTL, ttl)
	}); err != nil {
		return err
	}
	return setErr
}
