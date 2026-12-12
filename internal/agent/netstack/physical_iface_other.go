//go:build !windows

package netstack

import (
	"net"
	"syscall"
)

// DetectPhysicalUplink provides best-effort proxy TUN detection and physical uplink discovery on non-Windows hosts.
func DetectPhysicalUplink() PhysicalUplink {
	var uplink PhysicalUplink

	if conn, err := net.Dial("udp4", "1.1.1.1:80"); err == nil {
		if ua, ok := conn.LocalAddr().(*net.UDPAddr); ok && isProxyTUNIPv4(ua.IP) {
			uplink.V4ProxyTUN = true
		}
		_ = conn.Close()
	}
	if conn, err := net.Dial("udp6", "[2606:4700:4700::1111]:80"); err == nil {
		if ua, ok := conn.LocalAddr().(*net.UDPAddr); ok && isProxyTUNIPv6(ua.IP) {
			uplink.V6ProxyTUN = true
		}
		_ = conn.Close()
	}

	ifaces, err := net.Interfaces()
	if err != nil {
		return uplink
	}
	for _, iface := range ifaces {
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
			continue
		}
		if isVirtualAdapterName(iface.Name) {
			continue
		}
		addrs, err := iface.Addrs()
		if err != nil {
			continue
		}
		for _, a := range addrs {
			ipNet, ok := a.(*net.IPNet)
			if !ok {
				continue
			}
			if uplink.V4IP == nil && isUsablePhysicalIPv4(ipNet.IP) {
				uplink.V4IfIndex = uint32(iface.Index)
				uplink.V4IfName = iface.Name
				uplink.V4IP = append(net.IP(nil), ipNet.IP.To4()...)
			}
			if uplink.V6IP == nil && isUsableGlobalIPv6(ipNet.IP) {
				uplink.V6IfIndex = uint32(iface.Index)
				uplink.V6IfName = iface.Name
				uplink.V6IP = append(net.IP(nil), ipNet.IP.To16()...)
			}
		}
	}
	return uplink
}

func bindUDPSocketToInterfaceV4(_ *net.UDPConn, _ uint32) error  { return nil }
func bindUDPSocketToInterfaceV6(_ *net.UDPConn, _ uint32) error  { return nil }
func bindRawConnToInterfaceV4(_ syscall.RawConn, _ uint32) error { return nil }
