package netstack

import (
	"context"
	"errors"
	"net"
	"strconv"
	"syscall"
	"time"
)

var directPhysicalDNSServers = []string{
	"223.5.5.5:53",
	"119.29.29.29:53",
	"1.1.1.1:53",
}

// resolveUDPAddrForUplink resolves target to a real *net.UDPAddr.
// When a proxy TUN with Fake-IP DNS (e.g. Clash/Mihomo returning 198.18.0.0/15 or ULA) is active,
// it transparently re-resolves via public DNS pinned to the physical IPv4 interface (IP_UNICAST_IF)
// so both UDP relay probing and STUN NAT classification bypass Fake-IP blackholes.
func resolveUDPAddrForUplink(ctx context.Context, network, target string, uplink PhysicalUplink) (*net.UDPAddr, error) {
	if target == "" {
		return nil, errors.New("empty UDP target")
	}
	host, portStr, err := net.SplitHostPort(target)
	if err != nil {
		return nil, err
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port <= 0 || port > 65535 {
		return nil, errors.New("invalid UDP port")
	}

	// Literal IP needs no DNS lookup.
	if ip := net.ParseIP(host); ip != nil {
		if network == "udp4" && ip.To4() == nil {
			return nil, errors.New("not an IPv4 address")
		}
		if network == "udp6" && ip.To4() != nil {
			return nil, errors.New("not an IPv6 address")
		}
		return &net.UDPAddr{IP: ip, Port: port}, nil
	}

	// First try system resolver. If it returns a real non-Fake-IP address, use it directly.
	addr, sysErr := net.ResolveUDPAddr(network, target)
	isFakeIP := addr != nil && (isProxyTUNIPv4(addr.IP) || isProxyTUNIPv6(addr.IP))
	if sysErr == nil && addr != nil && !isFakeIP {
		return addr, nil
	}

	// If a proxy TUN is active and we have a physical IPv4 uplink, query public DNS directly
	// over the physical interface (bypassing Clash's `dns-hijack: any:53` and Fake-IP pool).
	if uplink.HasProxyTUN() && uplink.V4IfIndex != 0 {
		ipNet := "ip4"
		if network == "udp6" {
			ipNet = "ip6"
		}
		if ip, dErr := lookupIPViaPhysicalDNS(ctx, ipNet, host, uplink.V4IfIndex); dErr == nil && ip != nil {
			return &net.UDPAddr{IP: ip, Port: port}, nil
		}
	}

	if sysErr != nil {
		return nil, sysErr
	}
	if isFakeIP {
		return nil, errors.New("resolved only to proxy Fake-IP")
	}
	return addr, nil
}

func lookupIPViaPhysicalDNS(ctx context.Context, ipNetwork, host string, v4IfIndex uint32) (net.IP, error) {
	for _, dnsServer := range directPhysicalDNSServers {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		qCtx, cancel := context.WithTimeout(ctx, 700*time.Millisecond)
		r := &net.Resolver{
			PreferGo: true,
			Dial: func(dCtx context.Context, _, _ string) (net.Conn, error) {
				d := &net.Dialer{
					Timeout: 600 * time.Millisecond,
					Control: func(_, _ string, rawConn syscall.RawConn) error {
						return bindRawConnToInterfaceV4(rawConn, v4IfIndex)
					},
				}
				return d.DialContext(dCtx, "udp4", dnsServer)
			},
		}
		ips, err := r.LookupIP(qCtx, ipNetwork, host)
		cancel()
		if err != nil {
			continue
		}
		for _, ip := range ips {
			if ipNetwork == "ip4" {
				if ip4 := ip.To4(); ip4 != nil && !isProxyTUNIPv4(ip4) {
					return ip4, nil
				}
			} else if ip.To4() == nil && !isProxyTUNIPv6(ip) {
				return ip, nil
			}
		}
	}
	return nil, errors.New("physical DNS lookup failed")
}
