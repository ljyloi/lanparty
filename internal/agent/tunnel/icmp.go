package tunnel

import (
	"encoding/binary"
	"net"
)

// lanpartyPingID tags built-in in-tunnel virtual LAN ping packets so InterceptTUN
// can reply in user space (bypassing OS ICMP firewall blocks) without leaking noise.
const lanpartyPingID uint16 = 0x4C50 // "LP"

// BuildICMPEchoRequest constructs a valid IPv4 ICMP Echo Request packet.
func BuildICMPEchoRequest(srcIP, dstIP net.IP, id, seq uint16, payload []byte) ([]byte, bool) {
	s4 := srcIP.To4()
	d4 := dstIP.To4()
	if s4 == nil || d4 == nil {
		return nil, false
	}
	totalLen := 20 + 8 + len(payload)
	if totalLen > 1280 {
		return nil, false
	}
	pkt := make([]byte, totalLen)
	pkt[0] = 0x45 // IPv4, IHL=5 (20 bytes)
	binary.BigEndian.PutUint16(pkt[2:4], uint16(totalLen))
	binary.BigEndian.PutUint16(pkt[4:6], seq)
	pkt[8] = 64 // TTL
	pkt[9] = 1  // Protocol = ICMP
	copy(pkt[12:16], s4)
	copy(pkt[16:20], d4)
	binary.BigEndian.PutUint16(pkt[10:12], inetChecksum(pkt[:20]))

	// ICMP Echo Request (Type=8, Code=0)
	pkt[20] = 8
	pkt[21] = 0
	binary.BigEndian.PutUint16(pkt[24:26], id)
	binary.BigEndian.PutUint16(pkt[26:28], seq)
	copy(pkt[28:], payload)
	binary.BigEndian.PutUint16(pkt[22:24], inetChecksum(pkt[20:]))
	return pkt, true
}

// ParseICMPEcho parses an IPv4 ICMP Echo Request (type 8) or Echo Reply (type 0).
func ParseICMPEcho(pkt []byte) (icmpType uint8, srcIP, dstIP net.IP, id, seq uint16, ok bool) {
	if len(pkt) < 28 || (pkt[0]>>4) != 4 {
		return 0, nil, nil, 0, 0, false
	}
	// Reject fragmented IPv4 packets.
	if pkt[6]&0x3f != 0 || pkt[7] != 0 {
		return 0, nil, nil, 0, 0, false
	}
	ihl := int(pkt[0]&0x0f) * 4
	totalLen := int(binary.BigEndian.Uint16(pkt[2:4]))
	if ihl < 20 || totalLen < ihl+8 || totalLen > len(pkt) || pkt[9] != 1 {
		return 0, nil, nil, 0, 0, false
	}
	t := pkt[ihl]
	if (t != 8 && t != 0) || pkt[ihl+1] != 0 {
		return 0, nil, nil, 0, 0, false
	}
	src := make(net.IP, 4)
	dst := make(net.IP, 4)
	copy(src, pkt[12:16])
	copy(dst, pkt[16:20])
	return t, src, dst, binary.BigEndian.Uint16(pkt[ihl+4 : ihl+6]), binary.BigEndian.Uint16(pkt[ihl+6 : ihl+8]), true
}

// BuildICMPEchoReply constructs an IPv4 ICMP Echo Reply packet for an incoming
// IPv4 ICMP Echo Request packet. Returns (nil, false) for non-ICMP-Echo packets.
func BuildICMPEchoReply(req []byte) ([]byte, bool) {
	if len(req) < 28 || (req[0]>>4) != 4 {
		return nil, false
	}
	// Reject fragmented IPv4 packets.
	if req[6]&0x3f != 0 || req[7] != 0 {
		return nil, false
	}
	ihl := int(req[0]&0x0f) * 4
	totalLen := int(binary.BigEndian.Uint16(req[2:4]))
	if ihl < 20 || totalLen < ihl+8 || totalLen > len(req) {
		return nil, false
	}
	// Protocol 1 = ICMP
	if req[9] != 1 {
		return nil, false
	}
	// ICMP Type 8, Code 0 = Echo Request
	if req[ihl] != 8 || req[ihl+1] != 0 {
		return nil, false
	}

	reply := make([]byte, totalLen)
	copy(reply, req[:totalLen])

	// Swap IPv4 src and dst addresses, reset TTL=64.
	copy(reply[12:16], req[16:20])
	copy(reply[16:20], req[12:16])
	reply[8] = 64

	// Recompute IPv4 header checksum.
	reply[10], reply[11] = 0, 0
	binary.BigEndian.PutUint16(reply[10:12], inetChecksum(reply[:ihl]))

	// Set ICMP Type 0 (Echo Reply) and recompute ICMP checksum.
	reply[ihl] = 0
	reply[ihl+2], reply[ihl+3] = 0, 0
	binary.BigEndian.PutUint16(reply[ihl+2:ihl+4], inetChecksum(reply[ihl:]))

	return reply, true
}

func inetChecksum(data []byte) uint16 {
	var sum uint32
	n := len(data)
	for i := 0; i+1 < n; i += 2 {
		sum += uint32(binary.BigEndian.Uint16(data[i : i+2]))
	}
	if n%2 == 1 {
		sum += uint32(data[n-1]) << 8
	}
	for sum>>16 != 0 {
		sum = (sum & 0xffff) + (sum >> 16)
	}
	return ^uint16(sum)
}
