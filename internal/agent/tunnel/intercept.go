package tunnel

import "net"

// PacketAction describes how InterceptTUN should handle an IPv4 packet passing
// between the OS virtual adapter (Wintun) and wireguard-go.
type PacketAction uint8

const (
	// ActionPass delivers the packet normally (OS <-> WireGuard).
	ActionPass PacketAction = iota
	// ActionBroadcastFanout captures local LAN discovery broadcast/multicast
	// (e.g. Civ VI 255.255.255.255 or Minecraft 224.0.2.60) for unicast fan-out.
	ActionBroadcastFanout
	// ActionHostL3Forward is used on the Host Hub when a packet decrypted from
	// Guest A (10.10.0.2) is destined for Guest B (10.10.0.3): re-inject into
	// wireguard-go in user space without touching Windows system routing.
	ActionHostL3Forward
)

// ClassifyOutbound inspects an IP packet read from the local TUN adapter (OS -> WireGuard).
func ClassifyOutbound(pkt []byte, localIP net.IP, subnet *net.IPNet) PacketAction {
	src, dst, ok := parseIPv4Endpoints(pkt)
	if !ok {
		return ActionPass
	}
	// Only fan out broadcasts originated by our own virtual IP to prevent forwarding loops.
	if localIP != nil && src.Equal(localIP) && isBroadcastOrMulticast(dst, subnet) {
		return ActionBroadcastFanout
	}
	return ActionPass
}

// ClassifyInbound inspects an IP packet decrypted by WireGuard (WireGuard -> OS).
func ClassifyInbound(pkt []byte, localIP net.IP, subnet *net.IPNet, isHost bool) PacketAction {
	if !isHost || localIP == nil || subnet == nil {
		return ActionPass
	}
	_, dst, ok := parseIPv4Endpoints(pkt)
	if !ok {
		return ActionPass
	}
	// Star-topology Hub L3 forwarding: destination is another guest inside 10.10.0.0/24.
	if subnet.Contains(dst) && !dst.Equal(localIP) && !isSubnetBroadcast(dst, subnet) {
		return ActionHostL3Forward
	}
	return ActionPass
}

func parseIPv4Endpoints(pkt []byte) (src, dst net.IP, ok bool) {
	if len(pkt) < 20 || (pkt[0]>>4) != 4 {
		return nil, nil, false
	}
	return net.IP(pkt[12:16]), net.IP(pkt[16:20]), true
}

func isBroadcastOrMulticast(dst net.IP, subnet *net.IPNet) bool {
	ip4 := dst.To4()
	if ip4 == nil {
		return false
	}
	// Limited broadcast 255.255.255.255
	if ip4.Equal(net.IPv4bcast) {
		return true
	}
	// IPv4 multicast 224.0.0.0/4 (includes Minecraft LAN 224.0.2.60)
	if ip4[0]&0xF0 == 0xE0 {
		return true
	}
	return isSubnetBroadcast(ip4, subnet)
}

func isSubnetBroadcast(dst net.IP, subnet *net.IPNet) bool {
	if subnet == nil {
		return false
	}
	ip4 := dst.To4()
	netIP := subnet.IP.To4()
	if ip4 == nil || netIP == nil || len(subnet.Mask) != 4 {
		return false
	}
	bcast := make(net.IP, 4)
	for i := 0; i < 4; i++ {
		bcast[i] = netIP[i] | ^subnet.Mask[i]
	}
	return ip4.Equal(bcast)
}
