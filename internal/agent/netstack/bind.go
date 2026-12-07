package netstack

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
	"golang.zx2c4.com/wireguard/conn"
)

const logicalEndpointPrefix = "peer:"

// FormatPeerEndpoint formats a logical WireGuard endpoint string parsed by RelayBind.
func FormatPeerEndpoint(peerID uint64) string {
	return fmt.Sprintf("%s%d", logicalEndpointPrefix, peerID)
}

// LogicalEndpoint implements wireguard-go's conn.Endpoint using a logical PeerID.
// This decouples WireGuard's peer identity from physical UDP addresses so Phase 2
// path selection (LAN / IPv6 / IPv4 / Relay) cannot be overridden by WG roaming.
type LogicalEndpoint struct {
	PeerID uint64
}

func (e *LogicalEndpoint) ClearSrc() {}

func (e *LogicalEndpoint) SrcToString() string { return "" }

func (e *LogicalEndpoint) DstToString() string {
	return FormatPeerEndpoint(e.PeerID)
}

func (e *LogicalEndpoint) DstToBytes() []byte {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], e.PeerID)
	return b[:]
}

func (e *LogicalEndpoint) DstIP() netip.Addr {
	// Deterministic synthetic ULA IPv6 address derived from PeerID so wireguard-go
	// cookie/ratelimit internals always receive a valid non-zero netip.Addr.
	var b [16]byte
	b[0] = 0xfd
	b[1] = 0x1a
	binary.BigEndian.PutUint64(b[8:], e.PeerID)
	return netip.AddrFrom16(b)
}

func (e *LogicalEndpoint) SrcIP() netip.Addr {
	return netip.Addr{}
}

type incomingWG struct {
	ep   conn.Endpoint
	data []byte
}

// RelayBind implements wireguard-go's conn.Bind over DualStackMux.
// In Phase 1 it tunnels all WireGuard datagrams through the authenticated UDP relay;
// in Phase 2 it will consult PeerPathState to send directly via LAN / IPv6 / IPv4 when available.
type RelayBind struct {
	mux *DualStackMux

	dispatchOnce sync.Once

	mu           sync.RWMutex
	relayAddr    *net.UDPAddr
	sessionToken uint64
	opened       bool
	keepaliveCtx context.CancelFunc
	recvCh       chan incomingWG
	closedCh     chan struct{}
}

// NewRelayBind creates a wireguard-go conn.Bind backed by DualStackMux.
func NewRelayBind(mux *DualStackMux) *RelayBind {
	return &RelayBind{
		mux: mux,
	}
}

// SetRelay configures the relay server UDP address and session token, immediately sending
// an empty relay bind frame so the server learns this agent's public UDP address.
func (b *RelayBind) SetRelay(relayAddr *net.UDPAddr, sessionToken uint64) error {
	b.mu.Lock()
	b.relayAddr = relayAddr
	b.sessionToken = sessionToken
	b.mu.Unlock()

	return b.SendRelayKeepalive()
}

// SendRelayKeepalive sends an authenticated empty RelayFrame to register or refresh
// this agent's reflexive UDP address on the relay server.
func (b *RelayBind) SendRelayKeepalive() error {
	b.mu.RLock()
	addr := b.relayAddr
	token := b.sessionToken
	b.mu.RUnlock()

	if addr == nil || token == 0 {
		return nil
	}
	frame := protocol.EncodeRelayFrame(protocol.RelayFrame{
		SessionToken: token,
		TargetPeerID: 0,
		Payload:      nil,
	})
	return b.mux.SendTo(addr, frame)
}

// Open activates the receive pipeline for wireguard-go.
// Note: wireguard-go may call Close()+Open() multiple times during IpcSet / EventUp,
// so the underlying UDP socket read loop is started once and always delivers to the
// currently active receive channel.
func (b *RelayBind) Open(_ uint16) ([]conn.ReceiveFunc, uint16, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.opened {
		return nil, 0, conn.ErrBindAlreadyOpen
	}

	ctx, cancel := context.WithCancel(context.Background())
	b.keepaliveCtx = cancel
	b.recvCh = make(chan incomingWG, 256)
	b.closedCh = make(chan struct{})
	b.opened = true

	recvCh := b.recvCh
	closedCh := b.closedCh

	b.dispatchOnce.Do(func() {
		// Dispatch loop lifetime is bound to mux.Close(), avoiding duplicate socket readers
		// when wireguard-go reopens the Bind.
		b.mux.RunDispatch(context.Background(), b.handlePacket)
	})

	// Background keepalive keeps NAT/firewall mapping fresh on the relay server.
	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				_ = b.SendRelayKeepalive()
			}
		}
	}()

	var port uint16
	if v4 := b.mux.V4LocalAddr(); v4 != nil {
		port = uint16(v4.Port)
	} else if v6 := b.mux.V6LocalAddr(); v6 != nil {
		port = uint16(v6.Port)
	}

	fn := func(packets [][]byte, sizes []int, eps []conn.Endpoint) (int, error) {
		select {
		case <-closedCh:
			return 0, net.ErrClosed
		case item := <-recvCh:
			n := copy(packets[0], item.data)
			sizes[0] = n
			eps[0] = item.ep
			return 1, nil
		}
	}
	return []conn.ReceiveFunc{fn}, port, nil
}

func (b *RelayBind) handlePacket(kind protocol.PacketKind, _ *net.UDPAddr, payload []byte) {
	switch kind {
	case protocol.PacketRelayData:
		frame, err := protocol.DecodeRelayFrame(payload)
		if err != nil || len(frame.Payload) == 0 {
			return
		}
		// Only hand valid inner WireGuard packets to wireguard-go.
		if protocol.ClassifyPacket(frame.Payload) != protocol.PacketWireGuard {
			return
		}
		cp := make([]byte, len(frame.Payload))
		copy(cp, frame.Payload)

		b.mu.RLock()
		opened := b.opened
		recvCh := b.recvCh
		b.mu.RUnlock()

		if !opened || recvCh == nil {
			return
		}
		select {
		case recvCh <- incomingWG{
			ep:   &LogicalEndpoint{PeerID: frame.TargetPeerID},
			data: cp,
		}:
		default:
			// Drop if receive queue is saturated; WireGuard/game protocols handle UDP loss.
		}
	default:
		// Phase 2 will handle direct PacketWireGuard, PacketPunchPing/Pong, and PacketEchoResp here.
	}
}

// Close stops receiving packets and unblocks wireguard-go receive goroutines.
func (b *RelayBind) Close() error {
	b.mu.Lock()
	if !b.opened {
		b.mu.Unlock()
		return nil
	}
	b.opened = false
	cancel := b.keepaliveCtx
	closedCh := b.closedCh
	b.keepaliveCtx = nil
	b.recvCh = nil
	b.closedCh = nil
	b.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if closedCh != nil {
		close(closedCh)
	}
	return nil
}

func (b *RelayBind) SetMark(_ uint32) error { return nil }

func (b *RelayBind) BatchSize() int { return 1 }

// ParseEndpoint parses logical "peer:<uint64>" endpoint strings used in UAPI config.
func (b *RelayBind) ParseEndpoint(s string) (conn.Endpoint, error) {
	if !strings.HasPrefix(s, logicalEndpointPrefix) {
		return nil, fmt.Errorf("invalid logical endpoint %q: expected prefix %q", s, logicalEndpointPrefix)
	}
	id, err := strconv.ParseUint(strings.TrimPrefix(s, logicalEndpointPrefix), 10, 64)
	if err != nil || id == 0 {
		return nil, fmt.Errorf("invalid peer id in endpoint %q", s)
	}
	return &LogicalEndpoint{PeerID: id}, nil
}

// Send wraps outbound WireGuard ciphertext in an authenticated RelayFrame and sends it via UDP.
func (b *RelayBind) Send(bufs [][]byte, ep conn.Endpoint) error {
	lep, ok := ep.(*LogicalEndpoint)
	if !ok {
		return errors.New("unexpected endpoint type")
	}

	b.mu.RLock()
	addr := b.relayAddr
	token := b.sessionToken
	b.mu.RUnlock()

	if addr == nil || token == 0 {
		return errors.New("relay not configured")
	}

	for _, buf := range bufs {
		frame := protocol.EncodeRelayFrame(protocol.RelayFrame{
			SessionToken: token,
			TargetPeerID: lep.PeerID,
			Payload:      buf,
		})
		if err := b.mux.SendTo(addr, frame); err != nil {
			return err
		}
	}
	return nil
}
