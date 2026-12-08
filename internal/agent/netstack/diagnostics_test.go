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
		testObservedEndpoint(t, "udp6", net.IPv6loopback, "192.0.2.4:4000", "192.0.2.4:4000")
	})
	t.Run("translated IPv6 with relay-local zone", func(t *testing.T) {
		testObservedEndpoint(t, "udp4", net.IPv4(127, 0, 0, 1), "[fe80::1%relay-interface]:4000", "[fe80::1]:4000")
	})
}

func testObservedEndpoint(t *testing.T, network string, ip net.IP, observed, want string) {
	t.Helper()
	relay, err := net.ListenUDP(network, &net.UDPAddr{IP: ip})
	if err != nil && network == "udp6" {
		t.Skipf("IPv6 loopback unavailable: %v", err)
	}
	if err != nil {
		t.Fatal(err)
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
	m := MeasureRelayUDP(ctx, network, relay.LocalAddr().String())
	if m.Err != nil || !m.Local.Addr().IsLoopback() || m.Observed != netip.MustParseAddrPort(want) || m.RTT <= 0 {
		t.Fatalf("unexpected measurement: %+v, want observed endpoint %s", m, want)
	}
}
