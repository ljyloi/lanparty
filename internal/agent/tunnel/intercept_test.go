package tunnel

import (
	"net"
	"testing"
)

func makeIPv4Packet(src, dst string) []byte {
	pkt := make([]byte, 28)
	pkt[0] = 0x45 // IPv4, IHL=5
	copy(pkt[12:16], net.ParseIP(src).To4())
	copy(pkt[16:20], net.ParseIP(dst).To4())
	return pkt
}

func TestClassifyOutbound(t *testing.T) {
	_, subnet, _ := net.ParseCIDR("10.10.0.0/24")
	hostIP := net.ParseIP("10.10.0.1")

	cases := []struct {
		name string
		pkt  []byte
		want PacketAction
	}{
		{"civ6_limited_broadcast", makeIPv4Packet("10.10.0.1", "255.255.255.255"), ActionBroadcastFanout},
		{"subnet_broadcast", makeIPv4Packet("10.10.0.1", "10.10.0.255"), ActionBroadcastFanout},
		{"minecraft_multicast", makeIPv4Packet("10.10.0.1", "224.0.2.60"), ActionBroadcastFanout},
		{"normal_unicast", makeIPv4Packet("10.10.0.1", "10.10.0.2"), ActionPass},
		{"foreign_src_loop_guard", makeIPv4Packet("10.10.0.2", "255.255.255.255"), ActionPass},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := ClassifyOutbound(tc.pkt, hostIP, subnet); got != tc.want {
				t.Fatalf("ClassifyOutbound(%s) = %v, want %v", tc.name, got, tc.want)
			}
		})
	}
}

func TestClassifyInbound(t *testing.T) {
	_, subnet, _ := net.ParseCIDR("10.10.0.0/24")
	hostIP := net.ParseIP("10.10.0.1")
	guestIP := net.ParseIP("10.10.0.2")

	// Guest A -> Guest B arriving at Host Hub must be L3 forwarded in user space.
	p2pPkt := makeIPv4Packet("10.10.0.2", "10.10.0.3")
	if got := ClassifyInbound(p2pPkt, hostIP, subnet, true); got != ActionHostL3Forward {
		t.Fatalf("expected ActionHostL3Forward on host, got %v", got)
	}

	// Guest A -> Host delivers normally to Host OS.
	toHostPkt := makeIPv4Packet("10.10.0.2", "10.10.0.1")
	if got := ClassifyInbound(toHostPkt, hostIP, subnet, true); got != ActionPass {
		t.Fatalf("expected ActionPass for packet destined to host, got %v", got)
	}

	// Non-host agent never performs hub forwarding.
	if got := ClassifyInbound(p2pPkt, guestIP, subnet, false); got != ActionPass {
		t.Fatalf("expected ActionPass on guest, got %v", got)
	}
}
