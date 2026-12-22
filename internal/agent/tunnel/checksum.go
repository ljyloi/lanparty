package tunnel

import (
	"encoding/binary"
	"net"
)

const (
	// BroadcastTunnelPort is the internal virtual-LAN UDP port used by InterceptTUN
	// to carry encapsulated LAN broadcast/multicast IPv4 frames over WireGuard unicast.
	BroadcastTunnelPort uint16 = 51999

	broadcastMagicSize = 4
	maxEncapInnerSize  = 1200 // Leave headroom below 1280 MTU for IPv4(20)+UDP(8)+Magic(4)
)

var broadcastMagic = [broadcastMagicSize]byte{'L', 'P', 'B', 'C'}

// RewriteBroadcastSource ensures an outbound IPv4 broadcast/multicast packet carries
// newSrcIP as its source IPv4 address and recomputes IPv4 + UDP checksums cleanly.
func RewriteBroadcastSource(rawPkt []byte, newSrcIP net.IP) ([]byte, bool) {
	ip4 := newSrcIP.To4()
	if ip4 == nil || len(rawPkt) < 20 || (rawPkt[0]>>4) != 4 {
		return nil, false
	}
	ihl := int(rawPkt[0]&0x0f) * 4
	if ihl < 20 || len(rawPkt) < ihl {
		return nil, false
	}

	out := make([]byte, len(rawPkt))
	copy(out, rawPkt)

	if !net.IP(out[12:16]).Equal(ip4) {
		copy(out[12:16], ip4)
	}

	// Recompute IPv4 header checksum.
	out[10], out[11] = 0, 0
	binary.BigEndian.PutUint16(out[10:12], inetChecksum(out[:ihl]))

	// If UDP (protocol 17), recompute UDP checksum (with IPv4 pseudo-header).
	if out[9] == 17 && len(out) >= ihl+8 {
		udpLen := int(binary.BigEndian.Uint16(out[ihl+4 : ihl+6]))
		if udpLen >= 8 && ihl+udpLen <= len(out) {
			out[ihl+6], out[ihl+7] = 0, 0
			csum := udpIPv4Checksum(out[12:16], out[16:20], out[ihl:ihl+udpLen])
			if csum == 0 {
				csum = 0xffff // RFC 768: transmitted zero means no checksum
			}
			binary.BigEndian.PutUint16(out[ihl+6:ihl+8], csum)
		}
	}

	return out, true
}

// WrapBroadcastPacket encapsulates a raw IPv4 broadcast/multicast packet into a standard
// unicast IPv4/UDP datagram addressed from srcIP -> dstIP on BroadcastTunnelPort so it
// traverses WireGuard's L3 AllowedIPs routing with full end-to-end encryption.
func WrapBroadcastPacket(srcIP, dstIP net.IP, innerBroadcast []byte) ([]byte, bool) {
	src4 := srcIP.To4()
	dst4 := dstIP.To4()
	if src4 == nil || dst4 == nil || len(innerBroadcast) < 28 || len(innerBroadcast) > maxEncapInnerSize {
		return nil, false
	}

	payloadLen := broadcastMagicSize + len(innerBroadcast)
	udpLen := 8 + payloadLen
	totalLen := 20 + udpLen

	pkt := make([]byte, totalLen)
	pkt[0] = 0x45 // IPv4, IHL=5
	binary.BigEndian.PutUint16(pkt[2:4], uint16(totalLen))
	pkt[8] = 64 // TTL
	pkt[9] = 17 // UDP
	copy(pkt[12:16], src4)
	copy(pkt[16:20], dst4)
	binary.BigEndian.PutUint16(pkt[10:12], inetChecksum(pkt[:20]))

	binary.BigEndian.PutUint16(pkt[20:22], BroadcastTunnelPort)
	binary.BigEndian.PutUint16(pkt[22:24], BroadcastTunnelPort)
	binary.BigEndian.PutUint16(pkt[24:26], uint16(udpLen))
	copy(pkt[28:28+broadcastMagicSize], broadcastMagic[:])
	copy(pkt[28+broadcastMagicSize:], innerBroadcast)

	// UDP checksum (optional in IPv4, computed for strict integrity).
	csum := udpIPv4Checksum(src4, dst4, pkt[20:])
	if csum == 0 {
		csum = 0xffff
	}
	binary.BigEndian.PutUint16(pkt[26:28], csum)

	return pkt, true
}

// UnwrapBroadcastPacket checks whether an inbound WireGuard packet is an encapsulated
// LANParty broadcast frame destined for localIP and extracts the original IPv4 broadcast/multicast packet.
func UnwrapBroadcastPacket(pkt []byte, localIP net.IP) ([]byte, bool) {
	return UnwrapBroadcastPacketWithSubnet(pkt, localIP, nil)
}

// UnwrapBroadcastPacketWithSubnet validates and extracts an encapsulated LANParty broadcast/multicast
// UDP IPv4 frame, verifying that the inner packet is non-fragmented UDP, matches the cryptographically
// authenticated outer source IP, and targets a broadcast or multicast destination.
func UnwrapBroadcastPacketWithSubnet(pkt []byte, localIP net.IP, subnet *net.IPNet) ([]byte, bool) {
	return UnwrapBroadcastPacketWithHub(pkt, localIP, firstHostIPv4(subnet), subnet)
}

// UnwrapBroadcastPacketWithHub unwraps an encapsulated LAN broadcast/multicast frame while
// enforcing source-IP authenticity against the active Star Hub IP (hubIP).
// When hubIP is nil (e.g. Mesh topology), only direct broadcasts whose inner source equals
// the WireGuard-authenticated outer source are accepted.
func UnwrapBroadcastPacketWithHub(pkt []byte, localIP, hubIP net.IP, subnet *net.IPNet) ([]byte, bool) {
	if len(pkt) < 20+8+broadcastMagicSize+28 || (pkt[0]>>4) != 4 {
		return nil, false
	}
	// Reject fragmented outer IPv4 packets.
	if pkt[6]&0x3f != 0 || pkt[7] != 0 {
		return nil, false
	}
	ihl := int(pkt[0]&0x0f) * 4
	if ihl < 20 || len(pkt) < ihl+8+broadcastMagicSize+28 {
		return nil, false
	}
	// Must be UDP destined to localIP:BroadcastTunnelPort.
	if pkt[9] != 17 {
		return nil, false
	}
	outerSrc := net.IP(pkt[12:16])
	if localIP != nil && !net.IP(pkt[16:20]).Equal(localIP.To4()) {
		return nil, false
	}
	dstPort := binary.BigEndian.Uint16(pkt[ihl+2 : ihl+4])
	if dstPort != BroadcastTunnelPort {
		return nil, false
	}

	udpLen := int(binary.BigEndian.Uint16(pkt[ihl+4 : ihl+6]))
	if udpLen < 8+broadcastMagicSize+28 || ihl+udpLen > len(pkt) {
		return nil, false
	}

	payload := pkt[ihl+8 : ihl+udpLen]
	if payload[0] != broadcastMagic[0] || payload[1] != broadcastMagic[1] ||
		payload[2] != broadcastMagic[2] || payload[3] != broadcastMagic[3] {
		return nil, false
	}

	inner := make([]byte, len(payload)-broadcastMagicSize)
	copy(inner, payload[broadcastMagicSize:])
	if len(inner) < 28 || (inner[0]>>4) != 4 {
		return nil, false
	}
	// Reject fragmented inner IPv4 packets and mismatched total length.
	if inner[6]&0x3f != 0 || inner[7] != 0 {
		return nil, false
	}
	innerIHL := int(inner[0]&0x0f) * 4
	innerTotalLen := int(binary.BigEndian.Uint16(inner[2:4]))
	if innerIHL < 20 || innerTotalLen != len(inner) || innerTotalLen < innerIHL+8 {
		return nil, false
	}
	// Inner packet must be UDP (proto 17) targeting broadcast/multicast.
	if inner[9] != 17 {
		return nil, false
	}
	innerSrc := net.IP(inner[12:16])
	innerDst := net.IP(inner[16:20])
	// Prevent WireGuard AllowedIPs spoofing: inner source must match authenticated outer source,
	// except when the active Star Hub relays a validated spoke-originated broadcast from another
	// unicast peer inside the same virtual LAN subnet.
	if !innerSrc.Equal(outerSrc) {
		if !isHubRelayedSubnetBroadcast(outerSrc, innerSrc, localIP, hubIP, subnet) {
			return nil, false
		}
	}
	if localIP != nil && innerSrc.Equal(localIP.To4()) {
		return nil, false
	}
	if !isBroadcastOrMulticast(innerDst, subnet) {
		return nil, false
	}
	return inner, true
}

func isHubRelayedSubnetBroadcast(outerSrc, innerSrc, localIP, hubIP net.IP, subnet *net.IPNet) bool {
	if subnet == nil || hubIP == nil {
		return false
	}
	hub4 := hubIP.To4()
	if hub4 == nil || !outerSrc.Equal(hub4) {
		return false
	}
	// Hub itself never receives a "hub-relayed" packet from itself.
	if localIP != nil && localIP.To4().Equal(hub4) {
		return false
	}
	inner4 := innerSrc.To4()
	if inner4 == nil || !subnet.Contains(inner4) {
		return false
	}
	if inner4.Equal(subnet.IP.To4()) || isBroadcastOrMulticast(inner4, subnet) {
		return false
	}
	return true
}

func firstHostIPv4(subnet *net.IPNet) net.IP {
	if subnet == nil {
		return nil
	}
	netIP := subnet.IP.To4()
	if netIP == nil {
		return nil
	}
	host := make(net.IP, 4)
	copy(host, netIP)
	host[3]++
	if !subnet.Contains(host) {
		return nil
	}
	return host
}

// DecrementIPv4TTL clones an IPv4 packet, decrements its TTL by 1, and recomputes
// the IPv4 header checksum. Returns (nil, false) if TTL would expire (<= 1).
func DecrementIPv4TTL(pkt []byte) ([]byte, bool) {
	if len(pkt) < 20 || (pkt[0]>>4) != 4 {
		return nil, false
	}
	ihl := int(pkt[0]&0x0f) * 4
	if ihl < 20 || len(pkt) < ihl {
		return nil, false
	}
	if pkt[8] <= 1 {
		return nil, false
	}
	out := make([]byte, len(pkt))
	copy(out, pkt)
	out[8]--
	out[10], out[11] = 0, 0
	binary.BigEndian.PutUint16(out[10:12], inetChecksum(out[:ihl]))
	return out, true
}

func udpIPv4Checksum(srcIP, dstIP, udpSegment []byte) uint16 {
	var sum uint32
	// IPv4 pseudo-header: src(4) + dst(4) + zero(1) + proto(1=17) + udpLen(2)
	sum += uint32(binary.BigEndian.Uint16(srcIP[0:2]))
	sum += uint32(binary.BigEndian.Uint16(srcIP[2:4]))
	sum += uint32(binary.BigEndian.Uint16(dstIP[0:2]))
	sum += uint32(binary.BigEndian.Uint16(dstIP[2:4]))
	sum += 17
	sum += uint32(len(udpSegment))

	n := len(udpSegment)
	for i := 0; i+1 < n; i += 2 {
		sum += uint32(binary.BigEndian.Uint16(udpSegment[i : i+2]))
	}
	if n%2 == 1 {
		sum += uint32(udpSegment[n-1]) << 8
	}
	for sum>>16 != 0 {
		sum = (sum & 0xffff) + (sum >> 16)
	}
	return ^uint16(sum)
}
