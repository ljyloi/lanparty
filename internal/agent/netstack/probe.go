package netstack

import (
	"fmt"
	"net"
)

var (
	virtualLANSubnet = mustCIDR("10.10.0.0/24")
	proxyTUNSubnet   = mustCIDR("198.18.0.0/15") // Clash / Mihomo / sing-box fake-IP TUN
	cgnatSubnet      = mustCIDR("100.64.0.0/10") // Tailscale / carrier-grade NAT

	ipv6DocSubnet       = mustCIDR("2001:db8::/32") // RFC 3849 documentation
	ipv6BenchmarkSubnet = mustCIDR("2001:2::/48")   // RFC 5180 benchmarking
	ipv6TeredoSubnet    = mustCIDR("2001::/32")     // RFC 4380 Teredo
	ipv66to4Subnet      = mustCIDR("2002::/16")     // RFC 3056 6to4
)

func mustCIDR(s string) *net.IPNet {
	_, ipNet, err := net.ParseCIDR(s)
	if err != nil {
		panic(err)
	}
	return ipNet
}

func isUsableLANIPv4(ip net.IP) bool {
	ip4 := ip.To4()
	if ip4 == nil || ip4.IsLoopback() || ip4.IsLinkLocalUnicast() {
		return false
	}
	if virtualLANSubnet.Contains(ip4) || proxyTUNSubnet.Contains(ip4) || cgnatSubnet.Contains(ip4) {
		return false
	}
	return ip4.IsPrivate()
}

func isUsableGlobalIPv6(ip net.IP) bool {
	if ip == nil || ip.To4() != nil {
		return false
	}
	ip16 := ip.To16()
	if ip16 == nil || len(ip16) != net.IPv6len {
		return false
	}
	// Require IANA Global Unicast range 2000::/3 and exclude ULA / special-purpose ranges.
	if ip16[0]&0xe0 != 0x20 {
		return false
	}
	if ip16.IsLoopback() || ip16.IsLinkLocalUnicast() || ip16.IsPrivate() || !ip16.IsGlobalUnicast() {
		return false
	}
	if ipv6DocSubnet.Contains(ip16) || ipv6BenchmarkSubnet.Contains(ip16) ||
		ipv6TeredoSubnet.Contains(ip16) || ipv66to4Subnet.Contains(ip16) {
		return false
	}
	return true
}

// DiscoverLANAddr picks the most suitable local physical LAN IPv4 address combined with v4Port
// so peers on the same Wi-Fi / campus network can connect directly (<2ms).
// It skips LANParty's own 10.10.0.0/24, proxy TUN (198.18.0.0/15), and CGNAT/VPN (100.64.0.0/10).
func DiscoverLANAddr(v4Port int) string {
	if v4Port <= 0 {
		return ""
	}

	// If a proxy/VPN TUN (e.g. Clash Meta, sing-box 172.19.0.1, WireGuard) owns the default route,
	// prefer the real physical internet uplink adapter before OS route lookup so we never advertise
	// a virtual TUN IP as our LAN endpoint.
	uplink := DetectPhysicalUplink()
	if uplink.V4ProxyTUN && uplink.V4IP != nil && isUsableLANIPv4(uplink.V4IP) {
		return net.JoinHostPort(uplink.V4IP.To4().String(), fmt.Sprintf("%d", v4Port))
	}

	// Fast path: ask the OS routing table for our primary outbound IPv4 address.
	if conn, err := net.Dial("udp4", "1.1.1.1:80"); err == nil {
		localIP := conn.LocalAddr().(*net.UDPAddr).IP.To4()
		_ = conn.Close()
		if isUsableLANIPv4(localIP) {
			return net.JoinHostPort(localIP.String(), fmt.Sprintf("%d", v4Port))
		}
	}

	// Fallback 1: physical uplink discovered via OS adapter enumeration.
	if uplink.V4IP != nil && isUsableLANIPv4(uplink.V4IP) {
		return net.JoinHostPort(uplink.V4IP.To4().String(), fmt.Sprintf("%d", v4Port))
	}

	// Fallback: inspect active non-loopback interfaces for a real RFC 1918 LAN address.
	ifaces, err := net.Interfaces()
	if err == nil {
		for _, iface := range ifaces {
			if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 || isVirtualAdapterName(iface.Name) {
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
				if isUsableLANIPv4(ipNet.IP) {
					return net.JoinHostPort(ipNet.IP.To4().String(), fmt.Sprintf("%d", v4Port))
				}
			}
		}
	}

	return ""
}

// DiscoverLocalGlobalIPv6 inspects the host's physical IPv6 uplink (filtering out deprecated
// RFC 4941 addresses and proxy/VPN TUNs) to find a public global unicast IPv6 address. This enables
// direct 4-over-6 P2P between dual-stack players even when the signaling/relay VPS is IPv4-only.
func DiscoverLocalGlobalIPv6() string {
	// If a VPN/proxy TUN owns ::/0 (e.g. WireGuard/WARP), prefer the real physical NIC IPv6 first.
	uplink := DetectPhysicalUplink()
	if uplink.V6ProxyTUN && uplink.V6IP != nil && isUsableGlobalIPv6(uplink.V6IP) {
		return uplink.V6IP.String()
	}

	// Fast path 1: OS route lookup when no proxy TUN hijacks ::/0.
	if conn, err := net.Dial("udp6", "[2606:4700:4700::1111]:80"); err == nil {
		localIP := conn.LocalAddr().(*net.UDPAddr).IP
		_ = conn.Close()
		if isUsableGlobalIPv6(localIP) {
			return localIP.String()
		}
	}

	// Fast path 2: Platform-aware physical uplink discovery (on Windows, uses GetAdaptersAddresses
	// to strictly pick a Preferred non-deprecated global unicast address on a physical NIC).
	if uplink.V6IP != nil && isUsableGlobalIPv6(uplink.V6IP) {
		return uplink.V6IP.String()
	}

	// Fallback: enumerate active physical interfaces.
	ifaces, err := net.Interfaces()
	if err == nil {
		for _, iface := range ifaces {
			if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 || isVirtualAdapterName(iface.Name) {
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
				if isUsableGlobalIPv6(ipNet.IP) {
					return ipNet.IP.String()
				}
			}
		}
	}
	return ""
}

// DiscoverGlobalIPv6Addr combines DiscoverLocalGlobalIPv6 with the bound udp6 socket port.
func DiscoverGlobalIPv6Addr(v6Port int) string {
	if v6Port <= 0 {
		return ""
	}
	ip := DiscoverLocalGlobalIPv6()
	if ip == "" {
		return ""
	}
	return net.JoinHostPort(ip, fmt.Sprintf("%d", v6Port))
}

// discoverGlobalIPv6AddrFn is a package-level hook overridden in unit tests.
var discoverGlobalIPv6AddrFn = DiscoverGlobalIPv6Addr

// ParseUDPAddr parses an IPv4 ("ip:port") or IPv6 ("[ip]:port") candidate string.
func ParseUDPAddr(raw string) (*net.UDPAddr, error) {
	if raw == "" {
		return nil, fmt.Errorf("empty UDP address")
	}
	return net.ResolveUDPAddr("udp", raw)
}
