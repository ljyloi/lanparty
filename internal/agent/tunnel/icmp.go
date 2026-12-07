package tunnel

import "encoding/binary"

// BuildICMPEchoReply constructs an IPv4 ICMP Echo Reply packet for an incoming
// IPv4 ICMP Echo Request packet. Returns (nil, false) for non-ICMP-Echo packets.
func BuildICMPEchoReply(req []byte) ([]byte, bool) {
	if len(req) < 28 || (req[0]>>4) != 4 {
		return nil, false
	}
	ihl := int(req[0]&0x0f) * 4
	if ihl < 20 || len(req) < ihl+8 {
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

	reply := make([]byte, len(req))
	copy(reply, req)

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
