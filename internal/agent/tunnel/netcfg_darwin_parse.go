package tunnel

import (
	"fmt"
	"net/netip"
	"strconv"
	"strings"
)

// normalizeDarwinTUNName ensures the TUN name passed to wireguard-go on macOS
// matches "utun" or "utun[0-9]+". Any other name (such as the cross-platform
// default "LANParty") is mapped to "utun" so the kernel auto-assigns an unused
// utunN interface.
func normalizeDarwinTUNName(name string) string {
	trimmed := strings.TrimSpace(name)
	if trimmed == "utun" || isValidDarwinUTunName(trimmed) {
		return trimmed
	}
	return "utun"
}

// isValidDarwinUTunName reports whether name is a concrete macOS utun interface
// such as "utun0" or "utun12".
func isValidDarwinUTunName(name string) bool {
	if !strings.HasPrefix(name, "utun") || len(name) <= len("utun") {
		return false
	}
	suffix := name[len("utun"):]
	for i := 0; i < len(suffix); i++ {
		if suffix[i] < '0' || suffix[i] > '9' {
			return false
		}
	}
	_, err := strconv.Atoi(suffix)
	return err == nil
}

// parseDarwinIPv4Destination parses a destination column from `netstat -rn -f inet`
// on macOS/BSD, which uses compact CIDR notations such as "default", "10/8",
// "10.10.0/24", "192.168.1", or host addresses like "10.10.0.1".
func parseDarwinIPv4Destination(dest string) (netip.Prefix, bool) {
	dest = strings.TrimSpace(dest)
	if dest == "" {
		return netip.Prefix{}, false
	}
	if dest == "default" {
		return netip.MustParsePrefix("0.0.0.0/0"), true
	}
	// Ignore link-layer or scoped destinations (e.g. "224.0.0.0%en0").
	if idx := strings.IndexByte(dest, '%'); idx >= 0 {
		dest = dest[:idx]
	}

	prefixPart := dest
	bits := -1
	if slash := strings.IndexByte(dest, '/'); slash >= 0 {
		prefixPart = dest[:slash]
		parsedBits, err := strconv.Atoi(dest[slash+1:])
		if err != nil || parsedBits < 0 || parsedBits > 32 {
			return netip.Prefix{}, false
		}
		bits = parsedBits
	}

	rawOctets := strings.Split(prefixPart, ".")
	if len(rawOctets) < 1 || len(rawOctets) > 4 {
		return netip.Prefix{}, false
	}
	var octets [4]byte
	for i, part := range rawOctets {
		if part == "" {
			return netip.Prefix{}, false
		}
		v, err := strconv.Atoi(part)
		if err != nil || v < 0 || v > 255 {
			return netip.Prefix{}, false
		}
		octets[i] = byte(v)
	}

	if bits < 0 {
		// BSD netstat omits /N for full 4-octet host routes and for classful/octet-aligned networks.
		bits = len(rawOctets) * 8
	}
	addr := netip.AddrFrom4(octets)
	return netip.PrefixFrom(addr, bits).Masked(), true
}

// checkDarwinRouteTableConflicts inspects the output of `netstat -rn -f inet`
// and returns an error if another interface already holds a route overlapping
// subnet (excluding default routes and OpenVPN-style /1 split-default routes).
func checkDarwinRouteTableConflicts(netstatOutput string, subnet netip.Prefix, ownIface string) error {
	subnet = subnet.Masked()
	netifCol := 3 // macOS 13+ default: Destination Gateway Flags Netif
	for _, rawLine := range strings.Split(netstatOutput, "\n") {
		fields := strings.Fields(rawLine)
		if len(fields) < 4 {
			continue
		}
		dest := fields[0]
		if dest == "Destination" {
			for i, col := range fields {
				if col == "Netif" {
					netifCol = i
					break
				}
			}
			continue
		}
		if dest == "Routing" || dest == "Internet:" || dest == "Internet6:" {
			continue
		}
		if len(fields) <= netifCol {
			continue
		}
		iface := fields[netifCol]
		if ownIface != "" && iface == ownIface {
			continue
		}
		prefix, ok := parseDarwinIPv4Destination(dest)
		if !ok || prefix.Bits() == 0 {
			continue
		}
		if !subnet.Overlaps(prefix) {
			continue
		}
		// Allow split-default /1 routes (0.0.0.0/1, 128.0.0.0/1) to coexist with LANParty's /24 route.
		if prefix.Bits() == 1 {
			continue
		}
		return fmt.Errorf("virtual subnet %s overlaps existing macOS route %s on interface %s", subnet, prefix, iface)
	}
	return nil
}
