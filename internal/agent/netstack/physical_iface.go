package netstack

import (
	"net"
	"strings"
)

// PhysicalUplink describes the host's real physical internet uplink and whether
// a system proxy TUN (such as Clash / Mihomo / sing-box) currently hijacks the default route.
type PhysicalUplink struct {
	V4IfIndex   uint32
	V4IfName    string
	V4IP        net.IP
	V4ProxyTUN  bool
	V4ProxyName string

	V6IfIndex   uint32
	V6IfName    string
	V6IP        net.IP // Preferred (non-deprecated) global unicast IPv6
	V6ProxyTUN  bool
	V6ProxyName string
}

// HasProxyTUN reports whether either address family's default route is currently owned by a proxy TUN.
func (u PhysicalUplink) HasProxyTUN() bool {
	return u.V4ProxyTUN || u.V6ProxyTUN
}

// ProxyAdapterName returns a human-readable adapter name for the detected proxy TUN, if any.
func (u PhysicalUplink) ProxyAdapterName() string {
	if u.V6ProxyName != "" {
		return u.V6ProxyName
	}
	if u.V4ProxyName != "" {
		return u.V4ProxyName
	}
	if u.HasProxyTUN() {
		return "Proxy TUN"
	}
	return ""
}

// isVirtualAdapterName matches common proxy/VPN/hypervisor virtual adapter names or descriptions.
func isVirtualAdapterName(name string) bool {
	s := strings.ToLower(strings.TrimSpace(name))
	if s == "" {
		return false
	}
	for _, marker := range []string{
		"meta", "clash", "mihomo", "sing-box", "singbox", "v2ray", "nekoray", "flclash",
		"wintun", "wireguard", "tailscale", "lanparty", "zerotier", "radmin", "hamachi",
		"oraybox", "virtualbox", "vmware", "hyper-v", "vethernet", "tap-windows", "tap-win32",
		"uu tap", "verykuai", "openvpn", "utun", "docker", "veth", "loopback",
	} {
		if strings.Contains(s, marker) {
			return true
		}
	}
	return false
}

func isProxyTUNIPv4(ip net.IP) bool {
	ip4 := ip.To4()
	if ip4 == nil {
		return false
	}
	return proxyTUNSubnet.Contains(ip4)
}

func isProxyTUNIPv6(ip net.IP) bool {
	if ip == nil || ip.To4() != nil {
		return false
	}
	// Proxy TUNs such as Clash/Mihomo typically assign ULA addresses (e.g. fdfe:dcba:9876::1).
	return ip.IsPrivate() && !ip.IsLoopback() && !ip.IsLinkLocalUnicast()
}

func isUsablePhysicalIPv4(ip net.IP) bool {
	ip4 := ip.To4()
	if ip4 == nil || ip4.IsLoopback() || ip4.IsLinkLocalUnicast() || ip4.IsUnspecified() || ip4.IsMulticast() {
		return false
	}
	if virtualLANSubnet.Contains(ip4) || proxyTUNSubnet.Contains(ip4) || cgnatSubnet.Contains(ip4) {
		return false
	}
	return ip4.IsPrivate() || IsPublicIPv4(ip4)
}

// IsLoopbackTarget reports whether a host:port or host target resolves to a loopback address.
func IsLoopbackTarget(target string) bool {
	target = strings.TrimSpace(target)
	if target == "" {
		return false
	}
	host := target
	if h, _, err := net.SplitHostPort(target); err == nil {
		host = h
	}
	host = strings.Trim(host, "[]")
	if strings.EqualFold(host, "localhost") {
		return true
	}
	if ip := net.ParseIP(host); ip != nil {
		return ip.IsLoopback()
	}
	return false
}
