package netstack

import (
	"fmt"
	"net"
)

var (
	virtualLANSubnet = mustCIDR("10.10.0.0/24")
	proxyTUNSubnet   = mustCIDR("198.18.0.0/15") // Clash / Mihomo / sing-box fake-IP TUN
	cgnatSubnet      = mustCIDR("100.64.0.0/10") // Tailscale / carrier-grade NAT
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

// DiscoverLANAddr picks the most suitable local physical LAN IPv4 address combined with v4Port
// so peers on the same Wi-Fi / campus network can connect directly (<2ms).
// It skips LANParty's own 10.10.0.0/24, proxy TUN (198.18.0.0/15), and CGNAT/VPN (100.64.0.0/10).
func DiscoverLANAddr(v4Port int) string {
	if v4Port <= 0 {
		return ""
	}

	// Fast path: ask the OS routing table for our primary outbound IPv4 address.
	if conn, err := net.Dial("udp4", "1.1.1.1:80"); err == nil {
		localIP := conn.LocalAddr().(*net.UDPAddr).IP.To4()
		_ = conn.Close()
		if isUsableLANIPv4(localIP) {
			return net.JoinHostPort(localIP.String(), fmt.Sprintf("%d", v4Port))
		}
	}

	// Fallback: inspect active non-loopback interfaces for a real RFC 1918 LAN address
	// (essential when a proxy/accelerator TUN owns the default route).
	ifaces, err := net.Interfaces()
	if err == nil {
		for _, iface := range ifaces {
			if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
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

	return net.JoinHostPort("127.0.0.1", fmt.Sprintf("%d", v4Port))
}

// ParseUDPAddr parses an IPv4 ("ip:port") or IPv6 ("[ip]:port") candidate string.
func ParseUDPAddr(raw string) (*net.UDPAddr, error) {
	if raw == "" {
		return nil, fmt.Errorf("empty UDP address")
	}
	return net.ResolveUDPAddr("udp", raw)
}
