package netstack

import (
	"context"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestMeasureRelayUDPObservedEndpoint(t *testing.T) {
	t.Run("translated IPv4", func(t *testing.T) {
		testObservedEndpoint(t, "192.0.2.4:4000", "192.0.2.4:4000")
	})
	t.Run("relay-local IPv6 zone", func(t *testing.T) {
		testObservedEndpoint(t, "[fe80::1%relay-interface]:4000", "[fe80::1]:4000")
	})
}

func testObservedEndpoint(t *testing.T, observed, want string) {
	t.Helper()
	relay, err := net.ListenUDP("udp6", &net.UDPAddr{IP: net.IPv6loopback})
	if err != nil {
		t.Skipf("IPv6 loopback unavailable: %v", err)
	}
	defer relay.Close()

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
	if m.Err != nil || !m.Local.Addr().Is6() || m.Observed != netip.MustParseAddrPort(want) || m.RTT <= 0 {
		t.Fatalf("unexpected measurement: %+v, want observed endpoint %s", m, want)
	}
}
