//go:build windows

package netstack

import (
	"encoding/binary"
	"errors"
	"net"
	"syscall"
	"unsafe"

	"golang.org/x/sys/windows"
)

const (
	winIfTypePropVirtual = 53
	winIfTypeEthernet    = 6
	winIfTypeWifi        = 71

	winGAASkipAnycast     = 0x0002
	winGAASkipMulticast   = 0x0004
	winGAASkipDNSServer   = 0x0008
	winGAAIncludeGateways = 0x0080

	// NL_DAD_STATE (nldef.h): 0=Invalid, 1=Tentative, 2=Duplicate, 3=Deprecated, 4=Preferred
	winIpDadStatePreferred = 4
	// NL_SUFFIX_ORIGIN (nldef.h): 0=Other, 1=Manual, 2=WellKnown, 3=Dhcp, 4=LinkLayerAddress, 5=Random
	winIpSuffixOriginRandom = 5

	winIPUnicastIf   = 31 // IP_UNICAST_IF (IPPROTO_IP) — expects network byte order uint32
	winIPv6UnicastIf = 31 // IPV6_UNICAST_IF (IPPROTO_IPV6) — expects host byte order uint32
)

// DetectPhysicalUplink inspects Windows network adapters via GetAdaptersAddresses to:
//  1. Detect whether a proxy TUN (e.g. Clash/Mihomo Meta) currently owns the IPv4 or IPv6 default route.
//  2. Locate the best real physical IPv4/IPv6 uplink interface (with gateway and lowest metric).
//  3. Select a Preferred (non-deprecated, PreferredLifetime > 0) global unicast IPv6 address.
func DetectPhysicalUplink() PhysicalUplink {
	var uplink PhysicalUplink

	// Check which local IP the OS currently picks for outbound Internet traffic.
	var defV4, defV6 net.IP
	if conn, err := net.Dial("udp4", "1.1.1.1:80"); err == nil {
		if ua, ok := conn.LocalAddr().(*net.UDPAddr); ok && ua.IP != nil {
			defV4 = append(net.IP(nil), ua.IP.To4()...)
		}
		_ = conn.Close()
	}
	if conn, err := net.Dial("udp6", "[2606:4700:4700::1111]:80"); err == nil {
		if ua, ok := conn.LocalAddr().(*net.UDPAddr); ok && ua.IP != nil {
			defV6 = append(net.IP(nil), ua.IP.To16()...)
		}
		_ = conn.Close()
	}

	if isProxyTUNIPv4(defV4) {
		uplink.V4ProxyTUN = true
	}
	if isProxyTUNIPv6(defV6) {
		uplink.V6ProxyTUN = true
	}

	adapters, err := listWindowsAdapters()
	if err != nil {
		return uplink
	}

	bestV4Score := int(^uint(0) >> 1)
	bestV6Score := int(^uint(0) >> 1)

	for _, ad := range adapters {
		if ad.operStatus != windows.IfOperStatusUp {
			continue
		}
		isVirtual := isWindowsVirtualAdapter(ad)

		// Identify which adapter owns the hijacked default route so we can display its friendly name.
		if defV4 != nil && ad.hasIP(defV4) && (isVirtual || isProxyTUNIPv4(defV4)) {
			uplink.V4ProxyTUN = true
			if uplink.V4ProxyName == "" {
				uplink.V4ProxyName = ad.friendlyName
			}
		}
		if defV6 != nil && ad.hasIP(defV6) && (isVirtual || isProxyTUNIPv6(defV6)) {
			uplink.V6ProxyTUN = true
			if uplink.V6ProxyName == "" {
				uplink.V6ProxyName = ad.friendlyName
			}
		}

		if isVirtual {
			continue
		}

		// Candidate physical IPv4 uplink: requires an IPv4 gateway and usable IPv4 address.
		if ad.ifIndex != 0 && ad.hasV4Gateway && ad.bestV4 != nil {
			score := int(ad.v4Metric)
			if ad.ifType != winIfTypeEthernet && ad.ifType != winIfTypeWifi {
				score += 500
			}
			if score < bestV4Score {
				bestV4Score = score
				uplink.V4IfIndex = ad.ifIndex
				uplink.V4IfName = ad.friendlyName
				uplink.V4IP = ad.bestV4
				uplink.V4Gateway = ad.v4Gateway
			}
		}

		// Candidate physical IPv6 uplink: requires a Preferred (non-deprecated) global unicast IPv6.
		if ad.ipv6IfIndex != 0 && ad.bestV6 != nil {
			score := int(ad.v6Metric)
			if !ad.hasV6Gateway {
				score += 1000
			}
			if ad.ifType != winIfTypeEthernet && ad.ifType != winIfTypeWifi {
				score += 500
			}
			if score < bestV6Score {
				bestV6Score = score
				uplink.V6IfIndex = ad.ipv6IfIndex
				uplink.V6IfName = ad.friendlyName
				uplink.V6IP = ad.bestV6
			}
		}
	}

	return uplink
}

type winAdapterSummary struct {
	ifIndex      uint32
	ipv6IfIndex  uint32
	ifType       uint32
	operStatus   uint32
	v4Metric     uint32
	v6Metric     uint32
	friendlyName string
	description  string
	hasV4Gateway bool
	v4Gateway    net.IP
	hasV6Gateway bool
	hasProxyAddr bool
	allIPs       []net.IP
	bestV4       net.IP
	bestV6       net.IP
}

func (a winAdapterSummary) hasIP(target net.IP) bool {
	for _, ip := range a.allIPs {
		if ip.Equal(target) {
			return true
		}
	}
	return false
}

func isWindowsVirtualAdapter(ad winAdapterSummary) bool {
	if ad.ifType == windows.IF_TYPE_SOFTWARE_LOOPBACK ||
		ad.ifType == windows.IF_TYPE_TUNNEL ||
		ad.ifType == winIfTypePropVirtual {
		return true
	}
	if ad.hasProxyAddr {
		return true
	}
	if isVirtualAdapterName(ad.friendlyName) || isVirtualAdapterName(ad.description) {
		return true
	}
	return false
}

func listWindowsAdapters() ([]winAdapterSummary, error) {
	const flags = winGAAIncludeGateways |
		winGAASkipAnycast |
		winGAASkipMulticast |
		winGAASkipDNSServer

	size := uint32(32 * 1024)
	var buf []byte
	for i := 0; i < 4; i++ {
		buf = make([]byte, size)
		aa := (*windows.IpAdapterAddresses)(unsafe.Pointer(&buf[0]))
		err := windows.GetAdaptersAddresses(windows.AF_UNSPEC, flags, 0, aa, &size)
		if err == nil {
			break
		}
		if !errors.Is(err, windows.ERROR_BUFFER_OVERFLOW) {
			return nil, err
		}
		if i == 3 {
			return nil, err
		}
	}

	var out []winAdapterSummary
	for aa := (*windows.IpAdapterAddresses)(unsafe.Pointer(&buf[0])); aa != nil; aa = aa.Next {
		sum := winAdapterSummary{
			ifIndex:      aa.IfIndex,
			ipv6IfIndex:  aa.Ipv6IfIndex,
			ifType:       aa.IfType,
			operStatus:   aa.OperStatus,
			v4Metric:     aa.Ipv4Metric,
			v6Metric:     aa.Ipv6Metric,
			friendlyName: windows.UTF16PtrToString(aa.FriendlyName),
			description:  windows.UTF16PtrToString(aa.Description),
		}

		for gw := aa.FirstGatewayAddress; gw != nil; gw = gw.Next {
			ip := sockaddrToIP(gw.Address.Sockaddr)
			if ip == nil {
				continue
			}
			if ip4 := ip.To4(); ip4 != nil {
				sum.hasV4Gateway = true
				if sum.v4Gateway == nil && !ip4.IsUnspecified() {
					sum.v4Gateway = append(net.IP(nil), ip4...)
				}
			} else {
				sum.hasV6Gateway = true
			}
		}

		var preferredRandomV6 net.IP
		var preferredStableV6 net.IP
		var fallbackValidV6 net.IP

		for ua := aa.FirstUnicastAddress; ua != nil; ua = ua.Next {
			ip := sockaddrToIP(ua.Address.Sockaddr)
			if ip == nil {
				continue
			}
			sum.allIPs = append(sum.allIPs, ip)

			if ip4 := ip.To4(); ip4 != nil {
				if proxyTUNSubnet.Contains(ip4) || virtualLANSubnet.Contains(ip4) {
					sum.hasProxyAddr = true
				}
				if sum.bestV4 == nil && isUsablePhysicalIPv4(ip4) {
					sum.bestV4 = append(net.IP(nil), ip4...)
				}
				continue
			}

			if !isUsableGlobalIPv6(ip) {
				continue
			}
			ipCopy := append(net.IP(nil), ip.To16()...)
			isPreferred := ua.DadState == winIpDadStatePreferred && ua.PreferredLifetime > 0
			if isPreferred {
				if ua.SuffixOrigin == winIpSuffixOriginRandom {
					if preferredRandomV6 == nil {
						preferredRandomV6 = ipCopy
					}
				} else if preferredStableV6 == nil {
					preferredStableV6 = ipCopy
				}
			} else if ua.DadState == winIpDadStatePreferred && ua.ValidLifetime > 0 && fallbackValidV6 == nil {
				fallbackValidV6 = ipCopy
			}
		}

		switch {
		case preferredRandomV6 != nil:
			sum.bestV6 = preferredRandomV6
		case preferredStableV6 != nil:
			sum.bestV6 = preferredStableV6
		case fallbackValidV6 != nil:
			sum.bestV6 = fallbackValidV6
		}

		out = append(out, sum)
	}
	return out, nil
}

func sockaddrToIP(sa *syscall.RawSockaddrAny) net.IP {
	if sa == nil {
		return nil
	}
	switch sa.Addr.Family {
	case windows.AF_INET:
		in := (*syscall.RawSockaddrInet4)(unsafe.Pointer(sa))
		return net.IPv4(in.Addr[0], in.Addr[1], in.Addr[2], in.Addr[3])
	case windows.AF_INET6:
		in6 := (*syscall.RawSockaddrInet6)(unsafe.Pointer(sa))
		ip := make(net.IP, net.IPv6len)
		copy(ip, in6.Addr[:])
		return ip
	default:
		return nil
	}
}

// bindUDPSocketToInterfaceV4 pins an IPv4 UDP socket's outbound routing to ifIndex (0 clears).
// On Windows, IP_UNICAST_IF takes the interface index in network byte order (big-endian).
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
	var nbo [4]byte
	binary.BigEndian.PutUint32(nbo[:], ifIndex)
	val := *(*int32)(unsafe.Pointer(&nbo[0]))

	var setErr error
	if err := raw.Control(func(fd uintptr) {
		setErr = windows.SetsockoptInt(windows.Handle(fd), windows.IPPROTO_IP, winIPUnicastIf, int(val))
	}); err != nil {
		return err
	}
	return setErr
}

const winIPMulticastIf = 9

// bindUDPSocketMulticastInterfaceV4 pins IPv4 multicast egress (e.g. UPnP SSDP 239.255.255.250)
// to ifIndex on Windows so proxy TUN default routes do not hijack LAN multicast discovery.
// On Windows, IP_MULTICAST_IF accepts a network-byte-order interface index (0.0.0.ifIndex).
func bindUDPSocketMulticastInterfaceV4(conn *net.UDPConn, ifIndex uint32) error {
	if conn == nil {
		return errors.New("nil udp4 conn")
	}
	raw, err := conn.SyscallConn()
	if err != nil {
		return err
	}
	var nbo [4]byte
	binary.BigEndian.PutUint32(nbo[:], ifIndex)
	val := *(*int32)(unsafe.Pointer(&nbo[0]))
	var setErr error
	if err := raw.Control(func(fd uintptr) {
		setErr = windows.SetsockoptInt(windows.Handle(fd), windows.IPPROTO_IP, winIPMulticastIf, int(val))
	}); err != nil {
		return err
	}
	return setErr
}

// bindUDPSocketToInterfaceV6 pins an IPv6 UDP socket's outbound routing to ifIndex (0 clears).
// On Windows, IPV6_UNICAST_IF takes the interface index in host byte order.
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
		setErr = windows.SetsockoptInt(windows.Handle(fd), windows.IPPROTO_IPV6, winIPv6UnicastIf, int(ifIndex))
	}); err != nil {
		return err
	}
	return setErr
}
