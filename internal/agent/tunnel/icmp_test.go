package tunnel

import (
	"encoding/binary"
	"net"
	"testing"
)

func TestBuildICMPEchoReply(t *testing.T) {
	req := make([]byte, 32)
	req[0] = 0x45
	binary.BigEndian.PutUint16(req[2:4], 32)
	req[8] = 128
	req[9] = 1 // ICMP
	copy(req[12:16], net.ParseIP("10.10.0.1").To4())
	copy(req[16:20], net.ParseIP("10.10.0.2").To4())
	binary.BigEndian.PutUint16(req[10:12], inetChecksum(req[:20]))

	req[20] = 8 // Echo Request
	req[21] = 0
	copy(req[28:], []byte("ping"))
	binary.BigEndian.PutUint16(req[22:24], inetChecksum(req[20:]))

	reply, ok := BuildICMPEchoReply(req)
	if !ok {
		t.Fatalf("expected ICMP Echo Reply to be generated")
	}
	if !net.IP(reply[12:16]).Equal(net.ParseIP("10.10.0.2").To4()) {
		t.Fatalf("unexpected reply src: %v", net.IP(reply[12:16]))
	}
	if !net.IP(reply[16:20]).Equal(net.ParseIP("10.10.0.1").To4()) {
		t.Fatalf("unexpected reply dst: %v", net.IP(reply[16:20]))
	}
	if reply[20] != 0 {
		t.Fatalf("expected ICMP type 0, got %d", reply[20])
	}
	if inetChecksum(reply[:20]) != 0 {
		t.Fatalf("invalid IPv4 header checksum")
	}
	if inetChecksum(reply[20:]) != 0 {
		t.Fatalf("invalid ICMP checksum")
	}
}
