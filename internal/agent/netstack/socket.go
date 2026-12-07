package netstack

import (
	"context"
	"errors"
	"fmt"
	"net"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

// PacketHandler receives classified non-WireGuard or WireGuard packets from the socket mux.
type PacketHandler func(kind protocol.PacketKind, src *net.UDPAddr, payload []byte)

// DualStackMux maintains one dedicated udp4 socket and one dedicated udp6 socket.
// Keeping v4 and v6 sockets separate avoids Windows IPV6_V6ONLY quirks while still
// guaranteeing per-family single-socket port consistency for NAT/firewall punching.
type DualStackMux struct {
	v4Conn *net.UDPConn
	v6Conn *net.UDPConn
}

// ListenDualStack binds ephemeral or specified UDP ports on IPv4 and IPv6 independently.
func ListenDualStack(v4Addr, v6Addr string) (*DualStackMux, error) {
	mux := &DualStackMux{}

	if v4Addr != "" {
		addr, err := net.ResolveUDPAddr("udp4", v4Addr)
		if err != nil {
			return nil, fmt.Errorf("resolve udp4 %q: %w", v4Addr, err)
		}
		conn, err := net.ListenUDP("udp4", addr)
		if err != nil {
			return nil, fmt.Errorf("listen udp4 %q: %w", v4Addr, err)
		}
		mux.v4Conn = conn
	}

	if v6Addr != "" {
		addr, err := net.ResolveUDPAddr("udp6", v6Addr)
		if err != nil {
			_ = mux.Close()
			return nil, fmt.Errorf("resolve udp6 %q: %w", v6Addr, err)
		}
		// IPv6 is best-effort: hosts without IPv6 stack still work via IPv4 / Relay.
		if conn, err := net.ListenUDP("udp6", addr); err == nil {
			mux.v6Conn = conn
		}
	}

	return mux, nil
}

// V4LocalAddr returns the bound IPv4 UDP address, if available.
func (m *DualStackMux) V4LocalAddr() *net.UDPAddr {
	if m.v4Conn == nil {
		return nil
	}
	return m.v4Conn.LocalAddr().(*net.UDPAddr)
}

// V6LocalAddr returns the bound IPv6 UDP address, if available.
func (m *DualStackMux) V6LocalAddr() *net.UDPAddr {
	if m.v6Conn == nil {
		return nil
	}
	return m.v6Conn.LocalAddr().(*net.UDPAddr)
}

// SendTo writes a UDP datagram via the matching address-family socket.
func (m *DualStackMux) SendTo(dst *net.UDPAddr, data []byte) error {
	if dst == nil {
		return errors.New("nil destination address")
	}
	if dst.IP.To4() != nil {
		if m.v4Conn == nil {
			return errors.New("ipv4 socket unavailable")
		}
		_, err := m.v4Conn.WriteToUDP(data, dst)
		return err
	}
	if m.v6Conn == nil {
		return errors.New("ipv6 socket unavailable")
	}
	_, err := m.v6Conn.WriteToUDP(data, dst)
	return err
}

// Close shuts down both sockets.
func (m *DualStackMux) Close() error {
	var firstErr error
	if m.v4Conn != nil {
		if err := m.v4Conn.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if m.v6Conn != nil {
		if err := m.v6Conn.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// RunDispatch starts read loops on available sockets and routes packets via protocol.ClassifyPacket.
func (m *DualStackMux) RunDispatch(ctx context.Context, handler PacketHandler) {
	if m.v4Conn != nil {
		go dispatchLoop(ctx, m.v4Conn, handler)
	}
	if m.v6Conn != nil {
		go dispatchLoop(ctx, m.v6Conn, handler)
	}
}

func dispatchLoop(ctx context.Context, conn *net.UDPConn, handler PacketHandler) {
	buf := make([]byte, 2048)
	for {
		n, src, err := conn.ReadFromUDP(buf)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		pkt := make([]byte, n)
		copy(pkt, buf[:n])
		if handler != nil {
			handler(protocol.ClassifyPacket(pkt), src, pkt)
		}
	}
}
