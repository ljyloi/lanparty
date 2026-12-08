package netstack

import (
	"context"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestMeasureRelayUDPAcceptsTranslatedIPv4Endpoint(t *testing.T) {
	relay, err := net.ListenUDP("udp6", &net.UDPAddr{IP: net.IPv6loopback})
	if err != nil {
		t.Skipf("IPv6 loopback unavailable: %v", err)
	}
	defer relay.Close()

	const observed = "192.0.2.4:4000"
	go func() {
		var probe [32]byte
		n, peer, err := relay.ReadFromUDP(probe[:])
		if err != nil || protocol.ClassifyPacket(probe[:n]) != protocol.PacketEchoReq {
			return
		}
		reply := append([]byte{protocol.CustomMagic, protocol.FrameEchoResp}, observed...)
		_, _ = relay.WriteToUDP(reply, peer)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	m := MeasureRelayUDP(ctx, "udp6", relay.LocalAddr().String())
	if m.Err != nil || !m.Local.Addr().Is6() || m.Observed != netip.MustParseAddrPort(observed) || m.RTT <= 0 {
		t.Fatalf("unexpected translated IPv6 measurement: %+v", m)
	}
}
