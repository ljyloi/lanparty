package netstack

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

const (
	// MaxPredictableStride is the maximum absolute port step between two
	// consecutive Echo destinations considered a predictable sequential symmetric NAT.
	MaxPredictableStride = 16

	ephemeralPortMin  = 1024
	ephemeralPortSpan = 65535 - ephemeralPortMin + 1 // 64512
)

// ClassifyNAT classifies IPv4 NAT port-mapping behavior by comparing reflexive ports
// observed from two distinct Echo server ports on the exact same local UDP socket.
//   - port1 == port2             -> NATCone (Endpoint-Independent Mapping)
//   - 0 < |delta| <= 16          -> NATSymmetricSeq with signed stride delta
//   - otherwise                  -> NATSymmetricRand (unpredictable port allocation)
func ClassifyNAT(port1, port2 uint16) (protocol.NATType, int) {
	if port1 == 0 || port2 == 0 {
		return protocol.NATUnknown, 0
	}
	if port1 == port2 {
		return protocol.NATCone, 0
	}

	diff := int(port2) - int(port1)
	if diff < -ephemeralPortSpan/2 {
		diff += ephemeralPortSpan
	} else if diff > ephemeralPortSpan/2 {
		diff -= ephemeralPortSpan
	}
	if diff != 0 && diff >= -MaxPredictableStride && diff <= MaxPredictableStride {
		return protocol.NATSymmetricSeq, diff
	}
	return protocol.NATSymmetricRand, 0
}

// ShiftPort shifts a UDP port by delta while keeping ephemeral ports within [1024, 65535].
func ShiftPort(base uint16, delta int) uint16 {
	if base < ephemeralPortMin {
		p := (int(base) - 1 + delta) % 65535
		if p < 0 {
			p += 65535
		}
		return uint16(p + 1)
	}
	offset := (int(base) - ephemeralPortMin + delta) % ephemeralPortSpan
	if offset < 0 {
		offset += ephemeralPortSpan
	}
	return uint16(ephemeralPortMin + offset)
}

// IsPublicIPv4 reports whether ip is a globally routable IPv4 address
// (excluding loopback, RFC 1918 private, RFC 6598 CGNAT 100.64.0.0/10, link-local, and multicast).
func IsPublicIPv4(ip net.IP) bool {
	ip4 := ip.To4()
	if ip4 == nil {
		return false
	}
	if ip4.IsLoopback() || ip4.IsPrivate() || ip4.IsLinkLocalUnicast() ||
		ip4.IsLinkLocalMulticast() || ip4.IsMulticast() || ip4.IsUnspecified() {
		return false
	}
	// RFC 6598 Carrier-Grade NAT (100.64.0.0/10)
	if ip4[0] == 100 && ip4[1] >= 64 && ip4[1] <= 127 {
		return false
	}
	return true
}

// IsDirectPublicIPv4 reports whether the Echo-observed public IPv4 endpoint matches
// a local socket's exact IP and port with zero NAT translation.
func IsDirectPublicIPv4(localIP net.IP, localPort uint16, observed *net.UDPAddr) bool {
	if observed == nil || localPort == 0 || observed.Port != int(localPort) || !IsPublicIPv4(observed.IP) {
		return false
	}
	if localIP != nil && !localIP.IsUnspecified() {
		return localIP.Equal(observed.IP)
	}
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return false
	}
	for _, a := range addrs {
		var ip net.IP
		switch v := a.(type) {
		case *net.IPNet:
			ip = v.IP
		case *net.IPAddr:
			ip = v.IP
		}
		if ip != nil && ip.Equal(observed.IP) {
			return true
		}
	}
	return false
}

// NATTypeLabel returns a human-readable Chinese description of the detected NAT type.
func NATTypeLabel(t protocol.NATType, stride int) string {
	switch t {
	case protocol.NATPublic:
		return "公网 IPv4（无 NAT 直连）"
	case protocol.NATCone:
		return "Cone NAT（直连友好）"
	case protocol.NATSymmetricSeq:
		return fmt.Sprintf("对称型 NAT · 端口线性递增（步长 %+d，支持预测/反对角打洞）", stride)
	case protocol.NATSymmetricRand:
		return "对称型 NAT · 端口随机（支持生日悖论打洞）"
	default:
		return "未检测"
	}
}

// MeasureIPv4NAT probes primaryTarget and (when provided) secondaryTarget sequentially
// from a single unbound udp4 socket to measure IPv4 UDP latency and classify NAT behavior.
func MeasureIPv4NAT(ctx context.Context, primaryTarget, secondaryTarget string) (UDPMeasurement, protocol.NATType, int) {
	m, natType, stride, _ := MeasureIPv4NATWithUplink(ctx, primaryTarget, secondaryTarget, PhysicalUplink{})
	return m, natType, stride
}

// MeasureIPv4NATWithUplink probes IPv4 latency and NAT behavior, bypassing a hijacking proxy TUN
// via IP_UNICAST_IF when possible and gracefully falling back to the OS default route if needed.
func MeasureIPv4NATWithUplink(ctx context.Context, primaryTarget, secondaryTarget string, uplink PhysicalUplink) (UDPMeasurement, protocol.NATType, int, bool) {
	p1Addr, err := resolveUDPAddrForUplink(ctx, "udp4", primaryTarget, uplink)
	if err != nil {
		return UDPMeasurement{Err: err}, protocol.NATUnknown, 0, false
	}

	if !p1Addr.IP.IsLoopback() && uplink.V4ProxyTUN && uplink.V4IfIndex != 0 {
		m, natType, stride, ok := measureIPv4NATOnInterface(ctx, p1Addr, secondaryTarget, uplink)
		if ok && m.Err == nil {
			return m, natType, stride, true
		}
	}

	bindIP := net.IPv4zero
	if probeConn, err := (&net.Dialer{}).DialContext(ctx, "udp4", p1Addr.String()); err == nil {
		if ua, ok := probeConn.LocalAddr().(*net.UDPAddr); ok && ua.IP != nil {
			bindIP = ua.IP
		}
		_ = probeConn.Close()
	}

	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: bindIP, Port: 0})
	if err != nil {
		return UDPMeasurement{Err: err}, protocol.NATUnknown, 0, false
	}
	defer conn.Close()

	local := conn.LocalAddr().(*net.UDPAddr).AddrPort()
	local = netip.AddrPortFrom(local.Addr().Unmap().WithZone(""), local.Port())
	m, natType, stride := measureIPv4NATWithConn(ctx, conn, p1Addr, secondaryTarget, local, uplink)
	return m, natType, stride, false
}

// ProbeLocalIPv4NATWithSTUN classifies the host's IPv4 NAT behavior using two distinct public
// STUN servers on a single physical udp4 socket. Used when the relay itself is IPv6-only or
// unreachable over IPv4 so the user still sees their local IPv4 NAT type.
func ProbeLocalIPv4NATWithSTUN(ctx context.Context, uplink PhysicalUplink) (protocol.NATType, int, netip.AddrPort) {
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4zero, Port: 0})
	if err != nil {
		return protocol.NATUnknown, 0, netip.AddrPort{}
	}
	defer conn.Close()

	if uplink.V4ProxyTUN && uplink.V4IfIndex != 0 {
		_ = bindUDPSocketToInterfaceV4(conn, uplink.V4IfIndex)
	}

	local := conn.LocalAddr().(*net.UDPAddr).AddrPort()
	local = netip.AddrPortFrom(local.Addr().Unmap().WithZone(""), local.Port())
	if uplink.V4IP != nil && local.Addr().IsUnspecified() {
		if ipAddr, ok := netip.AddrFromSlice(uplink.V4IP.To4()); ok {
			local = netip.AddrPortFrom(ipAddr.Unmap(), local.Port())
		}
	}

	targets := resolveSTUNTargetsParallel(ctx, defaultFallbackSTUNServers, nil, uplink)
	var first netip.AddrPort
	var firstServerIP net.IP
	var anyFirst netip.AddrPort
	for _, target := range targets {
		if ctx.Err() != nil {
			return protocol.NATUnknown, 0, anyFirst
		}
		if firstServerIP != nil && target.IP.Equal(firstServerIP) {
			continue
		}
		ap, err := probeSTUNAddrOnConn(ctx, conn, target, stunPerServerTimeout)
		if err != nil || !ap.IsValid() || !ap.Addr().Is4() {
			// A timed-out STUN probe still allocates a NAT port on sequential symmetric NAT;
			// reset consecutive baseline so stride is computed across back-to-back responses.
			first = netip.AddrPort{}
			firstServerIP = nil
			continue
		}
		if !anyFirst.IsValid() {
			anyFirst = ap
		}
		if !first.IsValid() {
			first = ap
			firstServerIP = target.IP
			obs1 := &net.UDPAddr{IP: net.IP(ap.Addr().AsSlice()), Port: int(ap.Port())}
			if IsDirectPublicIPv4(net.IP(local.Addr().AsSlice()), local.Port(), obs1) {
				return protocol.NATPublic, 0, ap
			}
			continue
		}
		natType, stride := ClassifyNAT(first.Port(), ap.Port())
		return natType, stride, first
	}
	return protocol.NATUnknown, 0, anyFirst
}

func measureIPv4NATOnInterface(ctx context.Context, p1Addr *net.UDPAddr, secondaryTarget string, uplink PhysicalUplink) (UDPMeasurement, protocol.NATType, int, bool) {
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4zero, Port: 0})
	if err != nil {
		return UDPMeasurement{}, protocol.NATUnknown, 0, false
	}
	defer conn.Close()

	if err := bindUDPSocketToInterfaceV4(conn, uplink.V4IfIndex); err != nil {
		return UDPMeasurement{}, protocol.NATUnknown, 0, false
	}

	local := conn.LocalAddr().(*net.UDPAddr).AddrPort()
	local = netip.AddrPortFrom(local.Addr().Unmap().WithZone(""), local.Port())
	if uplink.V4IP != nil {
		if ipAddr, ok := netip.AddrFromSlice(uplink.V4IP.To4()); ok {
			local = netip.AddrPortFrom(ipAddr.Unmap(), local.Port())
		}
	}
	m, natType, stride := measureIPv4NATWithConn(ctx, conn, p1Addr, secondaryTarget, local, uplink)
	return m, natType, stride, true
}

func measureIPv4NATWithConn(ctx context.Context, conn *net.UDPConn, p1Addr *net.UDPAddr, secondaryTarget string, local netip.AddrPort, uplink PhysicalUplink) (UDPMeasurement, protocol.NATType, int) {
	m1 := echoOnceOnConn(ctx, conn, p1Addr, local)
	if m1.Err != nil {
		return m1, protocol.NATUnknown, 0
	}
	obs1 := &net.UDPAddr{IP: net.IP(m1.Observed.Addr().AsSlice()), Port: int(m1.Observed.Port())}
	if IsDirectPublicIPv4(net.IP(local.Addr().AsSlice()), local.Port(), obs1) {
		return m1, protocol.NATPublic, 0
	}

	if secondaryTarget != "" {
		if p2Addr, err := resolveUDPAddrForUplink(ctx, "udp4", secondaryTarget, uplink); err == nil && !(p1Addr.IP.Equal(p2Addr.IP) && p1Addr.Port == p2Addr.Port) {
			if m2 := echoOnceOnConn(ctx, conn, p2Addr, local); m2.Err == nil {
				natType, stride := ClassifyNAT(m1.Observed.Port(), m2.Observed.Port())
				return m1, natType, stride
			}
		}
	}

	// Fallback: when server Echo2 (UDP 3479) is disabled or blocked by VPS firewall,
	// prefer two consecutive responsive RFC 5389 STUN servers on this exact same udp4 socket
	// so failed Echo2/STUN probes do not skew sequential symmetric NAT stride.
	if !p1Addr.IP.IsLoopback() {
		targets := resolveSTUNTargetsParallel(ctx, defaultFallbackSTUNServers, p1Addr.IP, uplink)
		var prev netip.AddrPort
		var anyResp netip.AddrPort
		for _, target := range targets {
			if ctx.Err() != nil {
				break
			}
			ap, err := probeSTUNAddrOnConn(ctx, conn, target, stunPerServerTimeout)
			if err != nil || !ap.IsValid() || !ap.Addr().Is4() {
				prev = netip.AddrPort{}
				continue
			}
			if !anyResp.IsValid() {
				anyResp = ap
			}
			if !prev.IsValid() {
				prev = ap
				continue
			}
			natType, stride := ClassifyNAT(prev.Port(), ap.Port())
			return m1, natType, stride
		}
		if anyResp.IsValid() {
			natType, stride := ClassifyNAT(m1.Observed.Port(), anyResp.Port())
			return m1, natType, stride
		}
	}
	return m1, protocol.NATUnknown, 0
}

func echoOnceOnConn(ctx context.Context, conn *net.UDPConn, target *net.UDPAddr, local netip.AddrPort) UDPMeasurement {
	probeCtx, cancel := context.WithTimeout(ctx, echoTimeout)
	defer cancel()

	deadline, _ := probeCtx.Deadline()
	_ = conn.SetDeadline(deadline)
	stop := context.AfterFunc(probeCtx, func() { _ = conn.SetDeadline(time.Now()) })
	defer stop()

	echoPkt := []byte{protocol.CustomMagic, protocol.FrameEchoReq}
	sentAt := time.Now()
	if _, err := conn.WriteToUDP(echoPkt, target); err != nil {
		return UDPMeasurement{Local: local, Err: err}
	}

	var reply [256]byte
	for {
		n, src, err := conn.ReadFromUDP(reply[:])
		rtt := time.Since(sentAt)
		if err != nil {
			return UDPMeasurement{Local: local, Err: err}
		}
		if src == nil || src.Port != target.Port {
			continue
		}
		if protocol.ClassifyPacket(reply[:n]) != protocol.PacketEchoResp {
			continue
		}
		observed, err := netip.ParseAddrPort(string(reply[2:n]))
		if err != nil || observed.Port() == 0 {
			continue
		}
		observedIP := observed.Addr().Unmap().WithZone("")
		return UDPMeasurement{
			Local:    local,
			Observed: netip.AddrPortFrom(observedIP, observed.Port()),
			RTT:      rtt,
		}
	}
}
