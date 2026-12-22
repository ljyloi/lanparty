//go:build !windows && !darwin && !linux

package netstack

import (
	"net"
	"syscall"
)

// DetectPhysicalUplink provides best-effort proxy TUN detection and physical uplink discovery on other OSes.
func DetectPhysicalUplink() PhysicalUplink {
	return detectUnixPhysicalUplink()
}

func bindUDPSocketToInterfaceV4(_ *net.UDPConn, _ uint32) error        { return nil }
func bindUDPSocketMulticastInterfaceV4(_ *net.UDPConn, _ uint32) error { return nil }
func bindUDPSocketToInterfaceV6(_ *net.UDPConn, _ uint32) error        { return nil }
func bindRawConnToInterfaceV4(_ syscall.RawConn, _ uint32) error       { return nil }
