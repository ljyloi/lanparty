package tunnel

import (
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"sync"
)

type virtualUDPPacket struct {
	src  *net.UDPAddr
	data []byte
}

// VirtualUDPConn is an in-process IPv4/UDP socket bound directly to InterceptTUN's local virtual IP.
// It enables Android (where VpnService excludes LANParty itself via addDisallowedApplication) and
// in-memory tests to send/receive live-stream UDP packets through the WireGuard tunnel with full
// 3-tier P2 QoS enforcement and zero OS routing conflicts.
type VirtualUDPConn struct {
	it        *InterceptTUN
	localAddr *net.UDPAddr
	port      uint16
	rxCh      chan virtualUDPPacket
	closed    chan struct{}
	closeOnce sync.Once
}

// LocalAddr returns the bound virtual IP and UDP port.
func (c *VirtualUDPConn) LocalAddr() net.Addr {
	return c.localAddr
}

// ReadFromUDP blocks until an inbound UDP datagram arrives for this port or the socket closes.
func (c *VirtualUDPConn) ReadFromUDP(b []byte) (int, *net.UDPAddr, error) {
	select {
	case <-c.closed:
		return 0, nil, net.ErrClosed
	case <-c.it.closed:
		return 0, nil, net.ErrClosed
	case pkt := <-c.rxCh:
		n := copy(b, pkt.data)
		return n, pkt.src, nil
	}
}

// WriteToUDP encapsulates payload into an IPv4/UDP datagram from localIP:port to addr and
// injects it into InterceptTUN's QoS pipeline (or delivers locally if targeting localIP).
func (c *VirtualUDPConn) WriteToUDP(b []byte, addr *net.UDPAddr) (int, error) {
	select {
	case <-c.closed:
		return 0, net.ErrClosed
	case <-c.it.closed:
		return 0, net.ErrClosed
	default:
	}
	if addr == nil || addr.IP == nil || addr.Port <= 0 || addr.Port > 65535 {
		return 0, errors.New("invalid destination UDP address")
	}
	dst4 := addr.IP.To4()
	if dst4 == nil {
		return 0, errors.New("virtual UDP requires an IPv4 destination")
	}
	pkt, ok := buildIPv4UDPPacket(c.it.localIP, c.port, dst4, uint16(addr.Port), b)
	if !ok {
		return 0, errors.New("failed to construct IPv4 UDP packet")
	}
	if dst4.Equal(c.it.localIP) {
		c.it.deliverLocalUDP(pkt)
		return len(b), nil
	}
	c.it.enqueueToWG(pkt)
	return len(b), nil
}

// Close detaches this virtual UDP socket from InterceptTUN and unblocks any waiting readers.
func (c *VirtualUDPConn) Close() error {
	c.closeOnce.Do(func() {
		close(c.closed)
		c.it.removeLocalUDP(c.port, c)
	})
	return nil
}

// OpenLocalUDP registers an in-process virtual UDP socket on InterceptTUN bound to localIP:port.
// If port is 0, an unused ephemeral port is allocated automatically.
func (it *InterceptTUN) OpenLocalUDP(port uint16) (*VirtualUDPConn, error) {
	if it.localIP == nil {
		return nil, errors.New("local virtual IP not configured")
	}
	select {
	case <-it.closed:
		return nil, net.ErrClosed
	default:
	}

	it.udpMu.Lock()
	defer it.udpMu.Unlock()
	if it.udpConns == nil {
		it.udpConns = make(map[uint16]*VirtualUDPConn)
	}
	if port == 0 {
		for candidate := uint16(48210); candidate < 60000; candidate++ {
			if _, exists := it.udpConns[candidate]; !exists {
				port = candidate
				break
			}
		}
		if port == 0 {
			return nil, errors.New("no ephemeral virtual UDP port available")
		}
	} else if _, exists := it.udpConns[port]; exists {
		return nil, fmt.Errorf("virtual UDP port %d already bound", port)
	}

	ipCopy := make(net.IP, 4)
	copy(ipCopy, it.localIP)
	vc := &VirtualUDPConn{
		it:        it,
		localAddr: &net.UDPAddr{IP: ipCopy, Port: int(port)},
		port:      port,
		rxCh:      make(chan virtualUDPPacket, 512),
		closed:    make(chan struct{}),
	}
	it.udpConns[port] = vc
	it.hasLocalUDP.Store(true)
	return vc, nil
}

func (it *InterceptTUN) removeLocalUDP(port uint16, vc *VirtualUDPConn) {
	it.udpMu.Lock()
	if cur, ok := it.udpConns[port]; ok && cur == vc {
		delete(it.udpConns, port)
	}
	it.hasLocalUDP.Store(len(it.udpConns) > 0)
	it.udpMu.Unlock()
}

func (it *InterceptTUN) closeAllLocalUDP() {
	it.udpMu.Lock()
	conns := make([]*VirtualUDPConn, 0, len(it.udpConns))
	for _, vc := range it.udpConns {
		conns = append(conns, vc)
	}
	it.udpConns = nil
	it.hasLocalUDP.Store(false)
	it.udpMu.Unlock()
	for _, vc := range conns {
		vc.closeOnce.Do(func() {
			close(vc.closed)
		})
	}
}

// deliverLocalUDP intercepts an inbound decrypted IPv4/UDP packet if its destination port is
// bound to an in-process VirtualUDPConn. Returns true when consumed.
func (it *InterceptTUN) deliverLocalUDP(pkt []byte) bool {
	if !it.hasLocalUDP.Load() || it.localIP == nil {
		return false
	}
	if len(pkt) < 28 || (pkt[0]>>4) != 4 || pkt[9] != 17 {
		return false
	}
	// Reject fragmented IPv4 datagrams.
	if pkt[6]&0x3F != 0 || pkt[7] != 0 {
		return false
	}
	ihl := int(pkt[0]&0x0F) * 4
	if ihl < 20 || len(pkt) < ihl+8 {
		return false
	}
	if !net.IP(pkt[16:20]).Equal(it.localIP) {
		return false
	}
	dstPort := binary.BigEndian.Uint16(pkt[ihl+2 : ihl+4])

	it.udpMu.RLock()
	vc := it.udpConns[dstPort]
	it.udpMu.RUnlock()
	if vc == nil {
		return false
	}

	udpLen := int(binary.BigEndian.Uint16(pkt[ihl+4 : ihl+6]))
	if udpLen < 8 || ihl+udpLen > len(pkt) {
		return true
	}
	srcIP := make(net.IP, 4)
	copy(srcIP, pkt[12:16])
	srcPort := int(binary.BigEndian.Uint16(pkt[ihl : ihl+2]))
	payload := make([]byte, udpLen-8)
	copy(payload, pkt[ihl+8:ihl+udpLen])

	select {
	case vc.rxCh <- virtualUDPPacket{
		src:  &net.UDPAddr{IP: srcIP, Port: srcPort},
		data: payload,
	}:
	default:
		// Drop-tail when receiver falls behind so wireguard-go's decrypt goroutine never stalls.
	}
	return true
}

func buildIPv4UDPPacket(srcIP net.IP, srcPort uint16, dstIP net.IP, dstPort uint16, payload []byte) ([]byte, bool) {
	src4 := srcIP.To4()
	dst4 := dstIP.To4()
	if src4 == nil || dst4 == nil || len(payload) > 65507 {
		return nil, false
	}
	udpLen := 8 + len(payload)
	totalLen := 20 + udpLen
	pkt := make([]byte, totalLen)

	pkt[0] = 0x45 // IPv4, IHL=5
	binary.BigEndian.PutUint16(pkt[2:4], uint16(totalLen))
	pkt[8] = 64 // TTL
	pkt[9] = 17 // UDP
	copy(pkt[12:16], src4)
	copy(pkt[16:20], dst4)
	binary.BigEndian.PutUint16(pkt[10:12], inetChecksum(pkt[:20]))

	binary.BigEndian.PutUint16(pkt[20:22], srcPort)
	binary.BigEndian.PutUint16(pkt[22:24], dstPort)
	binary.BigEndian.PutUint16(pkt[24:26], uint16(udpLen))
	copy(pkt[28:], payload)

	csum := udpIPv4Checksum(src4, dst4, pkt[20:])
	if csum == 0 {
		csum = 0xffff
	}
	binary.BigEndian.PutUint16(pkt[26:28], csum)
	return pkt, true
}
