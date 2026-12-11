package tunnel

import (
	"bytes"
	"encoding/binary"
	"net"
	"testing"
)

func buildTestUDPPacket(src, dst string, sport, dport uint16, payload []byte) []byte {
	udpLen := 8 + len(payload)
	total := 20 + udpLen
	pkt := make([]byte, total)
	pkt[0] = 0x45
	binary.BigEndian.PutUint16(pkt[2:4], uint16(total))
	pkt[8] = 64
	pkt[9] = 17
	copy(pkt[12:16], net.ParseIP(src).To4())
	copy(pkt[16:20], net.ParseIP(dst).To4())
	binary.BigEndian.PutUint16(pkt[10:12], inetChecksum(pkt[:20]))
	binary.BigEndian.PutUint16(pkt[20:22], sport)
	binary.BigEndian.PutUint16(pkt[22:24], dport)
	binary.BigEndian.PutUint16(pkt[24:26], uint16(udpLen))
	copy(pkt[28:], payload)
	return pkt
}

func TestBroadcastWrapUnwrapAndRewrite(t *testing.T) {
	// Simulate Civ VI broadcast originally tagged with a physical LAN IP, rewritten to 10.10.0.1.
	raw := buildTestUDPPacket("192.168.1.23", "255.255.255.255", 62900, 62900, []byte("CIV6_LAN_LOBBY"))
	rewritten, ok := RewriteBroadcastSource(raw, net.ParseIP("10.10.0.1"))
	if !ok {
		t.Fatalf("RewriteBroadcastSource failed")
	}
	if !net.IP(rewritten[12:16]).Equal(net.ParseIP("10.10.0.1").To4()) {
		t.Fatalf("expected rewritten src 10.10.0.1, got %v", net.IP(rewritten[12:16]))
	}
	if inetChecksum(rewritten[:20]) != 0 {
		t.Fatalf("invalid rewritten IPv4 header checksum")
	}
	if udpIPv4Checksum(rewritten[12:16], rewritten[16:20], rewritten[20:]) != 0 {
		t.Fatalf("invalid rewritten UDP checksum")
	}

	wrapped, ok := WrapBroadcastPacket(net.ParseIP("10.10.0.1"), net.ParseIP("10.10.0.2"), rewritten)
	if !ok {
		t.Fatalf("WrapBroadcastPacket failed")
	}
	if inetChecksum(wrapped[:20]) != 0 {
		t.Fatalf("invalid outer IPv4 checksum")
	}

	unwrapped, ok := UnwrapBroadcastPacket(wrapped, net.ParseIP("10.10.0.2"))
	if !ok {
		t.Fatalf("UnwrapBroadcastPacket failed")
	}
	if !bytes.Equal(unwrapped, rewritten) {
		t.Fatalf("unwrapped packet does not match original")
	}
}

func TestDecrementIPv4TTL(t *testing.T) {
	pkt := buildTestUDPPacket("10.10.0.2", "10.10.0.3", 50000, 50001, []byte("sync"))
	fwd, ok := DecrementIPv4TTL(pkt)
	if !ok {
		t.Fatalf("DecrementIPv4TTL failed")
	}
	if fwd[8] != 63 {
		t.Fatalf("TTL = %d, want 63", fwd[8])
	}
	if inetChecksum(fwd[:20]) != 0 {
		t.Fatalf("invalid IPv4 checksum after TTL decrement")
	}

	pkt[8] = 1
	if _, ok := DecrementIPv4TTL(pkt); ok {
		t.Fatalf("expected TTL=1 packet to be dropped")
	}
}

func TestUnwrapBroadcastPacketRejectsSpoofingAndNonUDP(t *testing.T) {
	_, subnet, _ := net.ParseCIDR("10.10.0.0/24")
	hostIP := net.ParseIP("10.10.0.1")
	guestIP := net.ParseIP("10.10.0.2")

	// Valid subnet broadcast from 10.10.0.1 -> 10.10.0.255 wrapped from 10.10.0.1 -> 10.10.0.2.
	validSubBcast := buildTestUDPPacket("10.10.0.1", "10.10.0.255", 62900, 62900, []byte("LOBBY"))
	wrappedValid, ok := WrapBroadcastPacket(hostIP, guestIP, validSubBcast)
	if !ok {
		t.Fatal("WrapBroadcastPacket failed for valid subnet broadcast")
	}
	if _, ok := UnwrapBroadcastPacketWithSubnet(wrappedValid, guestIP, subnet); !ok {
		t.Fatal("expected valid subnet broadcast to be accepted")
	}

	// 1. Spoofed inner source IP (127.0.0.1 inside outer packet from 10.10.0.1).
	spoofSrc := buildTestUDPPacket("127.0.0.1", "255.255.255.255", 62900, 62900, []byte("SPOOF"))
	wrappedSpoofSrc, _ := WrapBroadcastPacket(hostIP, guestIP, spoofSrc)
	if _, ok := UnwrapBroadcastPacketWithSubnet(wrappedSpoofSrc, guestIP, subnet); ok {
		t.Fatal("UnwrapBroadcastPacket accepted spoofed inner source IP")
	}

	// 2. Inner unicast destination (not broadcast/multicast).
	unicast := buildTestUDPPacket("10.10.0.1", "10.10.0.2", 80, 12345, []byte("UNICAST"))
	wrappedUnicast, _ := WrapBroadcastPacket(hostIP, guestIP, unicast)
	if _, ok := UnwrapBroadcastPacketWithSubnet(wrappedUnicast, guestIP, subnet); ok {
		t.Fatal("UnwrapBroadcastPacket accepted inner unicast destination")
	}

	// 3. Inner non-UDP protocol (TCP proto 6).
	tcpPkt := buildTestUDPPacket("10.10.0.1", "255.255.255.255", 80, 80, []byte("TCP"))
	tcpPkt[9] = 6
	wrappedTCP, _ := WrapBroadcastPacket(hostIP, guestIP, tcpPkt)
	if _, ok := UnwrapBroadcastPacketWithSubnet(wrappedTCP, guestIP, subnet); ok {
		t.Fatal("UnwrapBroadcastPacket accepted non-UDP inner protocol")
	}

	// 4. Inner fragmented packet (MF=1).
	fragPkt := buildTestUDPPacket("10.10.0.1", "255.255.255.255", 62900, 62900, []byte("FRAG"))
	fragPkt[6] = 0x20 // More Fragments
	wrappedFrag, _ := WrapBroadcastPacket(hostIP, guestIP, fragPkt)
	if _, ok := UnwrapBroadcastPacketWithSubnet(wrappedFrag, guestIP, subnet); ok {
		t.Fatal("UnwrapBroadcastPacket accepted fragmented inner packet")
	}

	// 5. Inner mismatched IPv4 Total Length (trailing junk).
	badLen := buildTestUDPPacket("10.10.0.1", "255.255.255.255", 62900, 62900, []byte("OK"))
	badLen = append(badLen, 0xde, 0xad)
	wrappedBadLen, _ := WrapBroadcastPacket(hostIP, guestIP, badLen)
	if _, ok := UnwrapBroadcastPacketWithSubnet(wrappedBadLen, guestIP, subnet); ok {
		t.Fatal("UnwrapBroadcastPacket accepted inner packet with mismatched total length")
	}
}
