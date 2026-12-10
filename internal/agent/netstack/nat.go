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

// NATTypeLabel returns a human-readable Chinese description of the detected NAT type.
func NATTypeLabel(t protocol.NATType, stride int) string {
	switch t {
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
	p1Addr, err := net.ResolveUDPAddr("udp4", primaryTarget)
	if err != nil {
		return UDPMeasurement{Err: err}, protocol.NATUnknown, 0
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
		return UDPMeasurement{Err: err}, protocol.NATUnknown, 0
	}
	defer conn.Close()

	local := conn.LocalAddr().(*net.UDPAddr).AddrPort()
	local = netip.AddrPortFrom(local.Addr().Unmap().WithZone(""), local.Port())

	m1 := echoOnceOnConn(ctx, conn, p1Addr, local)
	if m1.Err != nil || secondaryTarget == "" {
		return m1, protocol.NATUnknown, 0
	}

	p2Addr, err := net.ResolveUDPAddr("udp4", secondaryTarget)
	if err != nil || (p1Addr.IP.Equal(p2Addr.IP) && p1Addr.Port == p2Addr.Port) {
		return m1, protocol.NATUnknown, 0
	}

	m2 := echoOnceOnConn(ctx, conn, p2Addr, local)
	if m2.Err != nil {
		return m1, protocol.NATUnknown, 0
	}
	natType, stride := ClassifyNAT(m1.Observed.Port(), m2.Observed.Port())
	return m1, natType, stride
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
