package netstack

import (
	"context"
	"net"
	"net/netip"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

const echoTimeout = 1800 * time.Millisecond

// UDPMeasurement records one round trip to the configured relay.
// Observed is the address and port reported by the relay.
type UDPMeasurement struct {
	Local    netip.AddrPort
	Observed netip.AddrPort
	RTT      time.Duration
	Err      error
}

// MeasureRelayUDP probes the relay using the existing Echo protocol.
// A connected socket receives only replies from the selected relay endpoint.
func MeasureRelayUDP(ctx context.Context, network, target string) UDPMeasurement {
	return MeasureRelayUDPWithUplink(ctx, network, target, PhysicalUplink{})
}

// MeasureRelayUDPWithUplink probes the relay using Echo and, when a proxy TUN hijacks
// the default route for non-loopback targets, bypasses the TUN via the physical uplink.
func MeasureRelayUDPWithUplink(ctx context.Context, network, target string, uplink PhysicalUplink) UDPMeasurement {
	if !IsLoopbackTarget(target) {
		if network == "udp6" && uplink.V6ProxyTUN && uplink.V6IfIndex != 0 && uplink.V6IP != nil {
			if targetAddr, err := resolveUDPAddrForUplink(ctx, "udp6", target, uplink); err == nil {
				if m, ok := measureUnconnectedEcho(ctx, "udp6", &net.UDPAddr{IP: uplink.V6IP, Port: 0}, uplink.V6IfIndex, targetAddr, uplink.V6IP); ok {
					return m
				}
			}
		}
		if network == "udp4" && uplink.V4ProxyTUN && uplink.V4IfIndex != 0 {
			if targetAddr, err := resolveUDPAddrForUplink(ctx, "udp4", target, uplink); err == nil {
				if m, ok := measureUnconnectedEcho(ctx, "udp4", &net.UDPAddr{IP: net.IPv4zero, Port: 0}, uplink.V4IfIndex, targetAddr, uplink.V4IP); ok && m.Err == nil {
					return m
				}
			}
		}
	}

	ctx, cancel := context.WithTimeout(ctx, echoTimeout)
	defer cancel()

	conn, err := (&net.Dialer{}).DialContext(ctx, network, target)
	if err != nil {
		return UDPMeasurement{Err: err}
	}
	defer conn.Close()

	deadline, _ := ctx.Deadline()
	if err := conn.SetDeadline(deadline); err != nil {
		return UDPMeasurement{Err: err}
	}
	stop := context.AfterFunc(ctx, func() { _ = conn.SetDeadline(time.Now()) })
	defer stop()

	local := conn.LocalAddr().(*net.UDPAddr).AddrPort()
	local = netip.AddrPortFrom(local.Addr().Unmap().WithZone(""), local.Port())
	sentAt := time.Now()
	if _, err := conn.Write([]byte{protocol.CustomMagic, protocol.FrameEchoReq}); err != nil {
		return UDPMeasurement{Local: local, Err: err}
	}
	var reply [256]byte
	for {
		n, err := conn.Read(reply[:])
		rtt := time.Since(sentAt)
		if err != nil {
			return UDPMeasurement{Local: local, Err: err}
		}
		if protocol.ClassifyPacket(reply[:n]) != protocol.PacketEchoResp {
			continue
		}
		observed, err := netip.ParseAddrPort(string(reply[2:n]))
		if err != nil || observed.Port() == 0 {
			continue
		}
		// A relay reached through translation can report either IP family.
		// Interface zones have meaning only on the machine that named them.
		observedIP := observed.Addr().Unmap().WithZone("")
		return UDPMeasurement{Local: local, Observed: netip.AddrPortFrom(observedIP, observed.Port()), RTT: rtt}
	}
}

func measureUnconnectedEcho(ctx context.Context, network string, localBind *net.UDPAddr, ifIndex uint32, target *net.UDPAddr, displayIP net.IP) (UDPMeasurement, bool) {
	conn, err := net.ListenUDP(network, localBind)
	if err != nil {
		return UDPMeasurement{}, false
	}
	defer conn.Close()

	if network == "udp6" {
		if err := bindUDPSocketToInterfaceV6(conn, ifIndex); err != nil {
			return UDPMeasurement{}, false
		}
	} else {
		if err := bindUDPSocketToInterfaceV4(conn, ifIndex); err != nil {
			return UDPMeasurement{}, false
		}
	}

	local := conn.LocalAddr().(*net.UDPAddr).AddrPort()
	local = netip.AddrPortFrom(local.Addr().Unmap().WithZone(""), local.Port())
	if displayIP != nil && local.Addr().IsUnspecified() {
		if ipAddr, ok := netip.AddrFromSlice(displayIP); ok {
			local = netip.AddrPortFrom(ipAddr.Unmap(), local.Port())
		}
	}
	return echoOnceOnConn(ctx, conn, target, local), true
}
