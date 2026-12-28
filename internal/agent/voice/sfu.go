package voice

import (
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

// HostSFUStats reports operational counters for a local HostSFU instance.
type HostSFUStats struct {
	PacketsReceived  uint64
	PacketsForwarded uint64
	BytesForwarded   uint64
	PingsReplied     uint64
	ActiveEndpoints  int
}

// PacketConn is the minimal UDP socket contract used by HostSFU and VoiceEngine's
// virtual-LAN Host SFU transport. Both *net.UDPConn and *tunnel.VirtualUDPConn satisfy it.
type PacketConn interface {
	LocalAddr() net.Addr
	ReadFromUDP(b []byte) (int, *net.UDPAddr, error)
	WriteToUDP(b []byte, addr *net.UDPAddr) (int, error)
	Close() error
}

// HostSFU is a lightweight, zero-decryption user-space UDP forwarding hub run by a room host
// inside the virtual LAN (e.g. 10.10.0.1:48100). It learns each member's virtual-LAN UDP
// endpoint on incoming VoicePing/VoiceData frames, replies immediately to pings, and fans out
// encrypted VoiceData packets to all other active channel members.
type HostSFU struct {
	conn   PacketConn
	bindIP net.IP

	mu            sync.RWMutex
	channelID     uint64
	strictMembers bool
	members       map[uint64]struct{}
	memberIPs     map[uint64]net.IP
	mutedPeers    map[uint64]bool
	peerAddrs     map[uint64]*net.UDPAddr

	closed    atomic.Bool
	closeOnce sync.Once
	wg        sync.WaitGroup

	pktsRecv   atomic.Uint64
	pktsFwd    atomic.Uint64
	bytesFwd   atomic.Uint64
	pingsReply atomic.Uint64
}

// NewHostSFU binds an OS UDP socket on bindAddr (e.g. "10.10.0.1:48100" or "127.0.0.1:0")
// and starts forwarding voice frames for channelID (0 accepts any channel ID).
func NewHostSFU(bindAddr string, channelID uint64) (*HostSFU, error) {
	if bindAddr == "" {
		bindAddr = fmt.Sprintf(":%d", DefaultHostVoicePort)
	}
	udpAddr, err := net.ResolveUDPAddr("udp", bindAddr)
	if err != nil {
		return nil, fmt.Errorf("resolve host sfu addr %q: %w", bindAddr, err)
	}
	conn, err := net.ListenUDP("udp", udpAddr)
	if err != nil {
		return nil, fmt.Errorf("listen host sfu %q: %w", bindAddr, err)
	}
	_ = conn.SetReadBuffer(2 << 20)
	_ = conn.SetWriteBuffer(2 << 20)

	s, err := NewHostSFUWithConn(conn, channelID)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	if s.bindIP == nil && udpAddr.IP != nil && !udpAddr.IP.IsUnspecified() {
		s.bindIP = append(net.IP(nil), udpAddr.IP...)
	}
	return s, nil
}

// NewHostSFUWithConn starts a HostSFU on a caller-supplied PacketConn (such as
// InterceptTUN's VirtualUDPConn), bypassing OS firewall and tentative-IP bind races.
func NewHostSFUWithConn(conn PacketConn, channelID uint64) (*HostSFU, error) {
	if conn == nil {
		return nil, errors.New("host sfu packet conn is nil")
	}
	var bindIP net.IP
	if la, ok := conn.LocalAddr().(*net.UDPAddr); ok && la.IP != nil && !la.IP.IsUnspecified() {
		bindIP = append(net.IP(nil), la.IP...)
	}

	s := &HostSFU{
		conn:       conn,
		bindIP:     bindIP,
		channelID:  channelID,
		members:    make(map[uint64]struct{}),
		memberIPs:  make(map[uint64]net.IP),
		mutedPeers: make(map[uint64]bool),
		peerAddrs:  make(map[uint64]*net.UDPAddr),
	}
	s.wg.Add(1)
	go s.readLoop()
	return s, nil
}

// Addr returns the local bound UDP address of the HostSFU.
func (s *HostSFU) Addr() *net.UDPAddr {
	if s.conn == nil {
		return nil
	}
	ua, _ := s.conn.LocalAddr().(*net.UDPAddr)
	return cloneUDPAddr(ua)
}

// Port returns the bound UDP port of the HostSFU.
func (s *HostSFU) Port() uint16 {
	ua := s.Addr()
	if ua == nil {
		return 0
	}
	return uint16(ua.Port)
}

// SetChannelID updates the expected numeric channel ID (0 disables channel filtering).
func (s *HostSFU) SetChannelID(channelID uint64) {
	s.mu.Lock()
	s.channelID = channelID
	s.mu.Unlock()
}

// SetMembers updates the authorized voice channel member list and evicts endpoints of removed peers.
func (s *HostSFU) SetMembers(peerIDs []uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.strictMembers = true
	next := make(map[uint64]struct{}, len(peerIDs))
	for _, id := range peerIDs {
		if id != 0 {
			next[id] = struct{}{}
		}
	}
	s.members = next
	for id := range s.peerAddrs {
		if _, ok := next[id]; !ok {
			delete(s.peerAddrs, id)
		}
	}
	for id := range s.memberIPs {
		if _, ok := next[id]; !ok {
			delete(s.memberIPs, id)
		}
	}
	for id := range s.mutedPeers {
		if _, ok := next[id]; !ok {
			delete(s.mutedPeers, id)
		}
	}
}

// SetMemberIPs updates the authorized voice channel members together with their assigned
// virtual-LAN IPs. When an IP is registered for a peerID, incoming UDP frames claiming that
// SenderPeerID are accepted only from that VirtualIP (or from loopback / host's own bind IP
// for non-loopback virtual IPs), blocking peer-ID spoofing inside the virtual LAN.
func (s *HostSFU) SetMemberIPs(members map[uint64]net.IP) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.strictMembers = true
	nextMembers := make(map[uint64]struct{}, len(members))
	nextIPs := make(map[uint64]net.IP, len(members))
	for id, ip := range members {
		if id == 0 {
			continue
		}
		nextMembers[id] = struct{}{}
		if ip != nil && !ip.IsUnspecified() {
			nextIPs[id] = append(net.IP(nil), ip...)
		}
	}
	s.members = nextMembers
	s.memberIPs = nextIPs

	for id, addr := range s.peerAddrs {
		if _, ok := nextMembers[id]; !ok {
			delete(s.peerAddrs, id)
			continue
		}
		if expectedIP, hasIP := nextIPs[id]; hasIP {
			if addr == nil || !s.ipAllowedLocked(addr.IP, expectedIP) {
				delete(s.peerAddrs, id)
			}
		}
	}
	for id := range s.mutedPeers {
		if _, ok := nextMembers[id]; !ok {
			delete(s.mutedPeers, id)
		}
	}
}

// SetMutedPeers updates the set of server-muted peers whose PacketVoiceData frames
// must be dropped at the HostSFU without disrupting VoicePing health checks.
func (s *HostSFU) SetMutedPeers(peerIDs []uint64) {
	s.mu.Lock()
	next := make(map[uint64]bool, len(peerIDs))
	for _, id := range peerIDs {
		if id != 0 {
			next[id] = true
		}
	}
	s.mutedPeers = next
	s.mu.Unlock()
}

// SetMemberState atomically updates the authorized voice channel members, their
// VirtualIP bindings, and the server-muted peer set under a single lock acquisition.
func (s *HostSFU) SetMemberState(members map[uint64]net.IP, mutedPeerIDs []uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.strictMembers = true
	nextMembers := make(map[uint64]struct{}, len(members))
	nextIPs := make(map[uint64]net.IP, len(members))
	for id, ip := range members {
		if id == 0 {
			continue
		}
		nextMembers[id] = struct{}{}
		if ip != nil && !ip.IsUnspecified() {
			nextIPs[id] = append(net.IP(nil), ip...)
		}
	}
	nextMuted := make(map[uint64]bool, len(mutedPeerIDs))
	for _, id := range mutedPeerIDs {
		if id != 0 {
			if _, ok := nextMembers[id]; ok {
				nextMuted[id] = true
			}
		}
	}

	s.members = nextMembers
	s.memberIPs = nextIPs
	s.mutedPeers = nextMuted

	for id, addr := range s.peerAddrs {
		if _, ok := nextMembers[id]; !ok {
			delete(s.peerAddrs, id)
			continue
		}
		if expectedIP, hasIP := nextIPs[id]; hasIP {
			if addr == nil || !s.ipAllowedLocked(addr.IP, expectedIP) {
				delete(s.peerAddrs, id)
			}
		}
	}
}

// Stats returns a snapshot of HostSFU forwarding counters.
func (s *HostSFU) Stats() HostSFUStats {
	s.mu.RLock()
	active := len(s.peerAddrs)
	s.mu.RUnlock()
	return HostSFUStats{
		PacketsReceived:  s.pktsRecv.Load(),
		PacketsForwarded: s.pktsFwd.Load(),
		BytesForwarded:   s.bytesFwd.Load(),
		PingsReplied:     s.pingsReply.Load(),
		ActiveEndpoints:  active,
	}
}

// Close shuts down the UDP socket and waits for the receive loop to terminate cleanly.
func (s *HostSFU) Close() error {
	var err error
	s.closeOnce.Do(func() {
		s.closed.Store(true)
		if s.conn != nil {
			err = s.conn.Close()
		}
		s.wg.Wait()
	})
	return err
}

func (s *HostSFU) readLoop() {
	defer s.wg.Done()
	buf := make([]byte, 4096)
	for {
		n, src, err := s.conn.ReadFromUDP(buf)
		if err != nil {
			if s.closed.Load() || errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		if n <= 0 || src == nil {
			continue
		}
		pkt := buf[:n]
		s.pktsRecv.Add(1)

		switch protocol.ClassifyPacket(pkt) {
		case protocol.PacketVoicePing:
			s.handlePing(src, pkt)
		case protocol.PacketVoiceData:
			s.handleData(src, pkt)
		}
	}
}

func (s *HostSFU) handlePing(src *net.UDPAddr, pkt []byte) {
	f, err := protocol.DecodeVoicePingFrame(pkt)
	if err != nil || f.IsPong || f.SenderPeerID == 0 {
		return
	}
	if !s.learnPeerAddr(f.ChannelID, f.SenderPeerID, src) {
		return
	}
	pong := protocol.EncodeVoicePingFrame(protocol.VoicePingFrame{
		IsPong:       true,
		SessionToken: 0, // Always scrub secret SessionToken bytes [2:10] on Host SFU.
		ChannelID:    f.ChannelID,
		SenderPeerID: f.SenderPeerID,
		Nonce:        f.Nonce,
		Timestamp:    f.Timestamp,
	})
	clear(pong[2:10])
	if _, err := s.conn.WriteToUDP(pong, src); err == nil {
		s.pingsReply.Add(1)
	}
}

func (s *HostSFU) handleData(src *net.UDPAddr, pkt []byte) {
	f, err := protocol.DecodeVoiceFrame(pkt)
	if err != nil || f.SenderPeerID == 0 {
		return
	}
	if !s.learnPeerAddr(f.ChannelID, f.SenderPeerID, src) {
		return
	}

	// Always scrub bytes [2:10] (SessionToken) before forwarding so Host SFU never leaks relay tokens.
	clear(pkt[2:10])

	// Collect forwarding targets under read lock, dropping voice data from server-muted peers
	// while still allowing them to receive others' audio and keep VoicePing alive.
	s.mu.RLock()
	if s.mutedPeers[f.SenderPeerID] {
		s.mu.RUnlock()
		return
	}
	targets := make([]*net.UDPAddr, 0, len(s.peerAddrs))
	for peerID, addr := range s.peerAddrs {
		if peerID == f.SenderPeerID || addr == nil {
			continue
		}
		targets = append(targets, addr)
	}
	s.mu.RUnlock()

	for _, dst := range targets {
		if n, err := s.conn.WriteToUDP(pkt, dst); err == nil {
			s.pktsFwd.Add(1)
			s.bytesFwd.Add(uint64(n))
		}
	}
}

func (s *HostSFU) learnPeerAddr(channelID, peerID uint64, src *net.UDPAddr) bool {
	if src == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.channelID != 0 && channelID != s.channelID {
		return false
	}
	if s.strictMembers {
		if _, ok := s.members[peerID]; !ok {
			return false
		}
	}
	if expectedIP, hasIP := s.memberIPs[peerID]; hasIP {
		if !s.ipAllowedLocked(src.IP, expectedIP) {
			return false
		}
	}
	if cur, ok := s.peerAddrs[peerID]; !ok || !udpAddrEqual(cur, src) {
		s.peerAddrs[peerID] = cloneUDPAddr(src)
	}
	return true
}

func (s *HostSFU) ipAllowedLocked(srcIP, expectedIP net.IP) bool {
	if expectedIP == nil || expectedIP.IsUnspecified() {
		return true
	}
	if srcIP == nil {
		return false
	}
	if srcIP.Equal(expectedIP) {
		return true
	}
	// If expectedIP is itself a loopback address (e.g. local tests), require exact match
	// so distinct loopback addresses cannot spoof one another.
	if expectedIP.IsLoopback() {
		return false
	}
	// Allow local host loopback or host's own bound VirtualIP when talking to its own HostSFU.
	if srcIP.IsLoopback() || (s.bindIP != nil && srcIP.Equal(s.bindIP)) {
		return true
	}
	return false
}

func cloneUDPAddr(a *net.UDPAddr) *net.UDPAddr {
	if a == nil {
		return nil
	}
	cp := *a
	if a.IP != nil {
		cp.IP = append(net.IP(nil), a.IP...)
	}
	return &cp
}

func udpAddrEqual(a, b *net.UDPAddr) bool {
	if a == nil || b == nil {
		return false
	}
	return a.Port == b.Port && a.IP.Equal(b.IP) && a.Zone == b.Zone
}
