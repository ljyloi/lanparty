package netstack

import (
	"context"
	"encoding/binary"
	"net"
	"net/netip"
	"os"
	"testing"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestParseSTUNBindingResponseXorMappedIPv4(t *testing.T) {
	_, txID := buildSTUNBindingRequest()
	want := netip.MustParseAddrPort("203.0.113.42:54321")

	// Build a valid RFC 5389 Binding Success Response with XOR-MAPPED-ADDRESS (0x0020).
	resp := make([]byte, 32)
	binary.BigEndian.PutUint16(resp[0:2], stunBindingResponse)
	binary.BigEndian.PutUint16(resp[2:4], 12)
	binary.BigEndian.PutUint32(resp[4:8], protocol.STUNMagicCookie)
	copy(resp[8:20], txID[:])

	binary.BigEndian.PutUint16(resp[20:22], stunAttrXorMapped)
	binary.BigEndian.PutUint16(resp[22:24], 8)
	resp[24] = 0
	resp[25] = 0x01 // IPv4
	binary.BigEndian.PutUint16(resp[26:28], want.Port()^uint16(protocol.STUNMagicCookie>>16))
	ip4 := want.Addr().As4()
	for i := 0; i < 4; i++ {
		resp[28+i] = ip4[i] ^ resp[4+i]
	}

	got, err := parseSTUNBindingResponse(resp, txID[:])
	if err != nil {
		t.Fatalf("parseSTUNBindingResponse failed: %v", err)
	}
	if got != want {
		t.Fatalf("got %s, want %s", got, want)
	}
	if protocol.ClassifyPacket(resp) != protocol.PacketSTUN {
		t.Fatalf("ClassifyPacket did not recognize STUN response")
	}
}

func TestProbeSTUNOnConnLocalMock(t *testing.T) {
	srvConn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatalf("listen mock stun: %v", err)
	}
	defer srvConn.Close()

	go func() {
		buf := make([]byte, 256)
		for {
			n, src, err := srvConn.ReadFromUDP(buf)
			if err != nil {
				return
			}
			if n < stunHeaderSize || protocol.ClassifyPacket(buf[:n]) != protocol.PacketSTUN {
				continue
			}
			resp := make([]byte, 32)
			binary.BigEndian.PutUint16(resp[0:2], stunBindingResponse)
			binary.BigEndian.PutUint16(resp[2:4], 12)
			binary.BigEndian.PutUint32(resp[4:8], protocol.STUNMagicCookie)
			copy(resp[8:20], buf[8:20])
			binary.BigEndian.PutUint16(resp[20:22], stunAttrXorMapped)
			binary.BigEndian.PutUint16(resp[22:24], 8)
			resp[25] = 0x01
			binary.BigEndian.PutUint16(resp[26:28], uint16(src.Port)^uint16(protocol.STUNMagicCookie>>16))
			ip4 := src.IP.To4()
			for i := 0; i < 4; i++ {
				resp[28+i] = ip4[i] ^ resp[4+i]
			}
			_, _ = srvConn.WriteToUDP(resp, src)
		}
	}()

	cliConn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatalf("listen client: %v", err)
	}
	defer cliConn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	got, srvIP, err := probeSTUNOnConn(ctx, cliConn, srvConn.LocalAddr().String(), nil, PhysicalUplink{})
	if err != nil {
		t.Fatalf("probeSTUNOnConn failed: %v", err)
	}
	wantPort := uint16(cliConn.LocalAddr().(*net.UDPAddr).Port)
	if !got.Addr().Is4() || got.Port() != wantPort || !srvIP.Equal(net.IPv4(127, 0, 0, 1)) {
		t.Fatalf("unexpected STUN mock result: got=%v srvIP=%v wantPort=%d", got, srvIP, wantPort)
	}
}

func TestProbeLocalIPv4NATWithSTUNLive(t *testing.T) {
	if os.Getenv("LANPARTY_LIVE_TEST") != "1" {
		t.Skip("set LANPARTY_LIVE_TEST=1 to run live internet STUN probe")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()

	uplink := DetectPhysicalUplink()
	natType, stride, obs := ProbeLocalIPv4NATWithSTUN(ctx, uplink)
	t.Logf("live STUN NAT detection: type=%q stride=%d observed=%v (v4_proxy=%v:%q phys=%q)",
		natType, stride, obs, uplink.V4ProxyTUN, uplink.V4ProxyName, uplink.V4IfName)
}
