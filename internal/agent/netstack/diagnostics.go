package netstack

import (
	"context"
	"net"
	"net/netip"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

const echoTimeout = time.Second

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
