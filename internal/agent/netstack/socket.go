package netstack

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

// udpConn is the minimal UDP socket interface satisfied by *net.UDPConn in production
// and by in-process simulated NAT sockets in tests.
type udpConn interface {
	ReadFromUDP(b []byte) (int, *net.UDPAddr, error)
	WriteToUDP(b []byte, addr *net.UDPAddr) (int, error)
	LocalAddr() net.Addr
	SetReadDeadline(t time.Time) error
	Close() error
}

// ttlUDPConn is optionally implemented by test sockets to observe low-TTL pre-open packets.
type ttlUDPConn interface {
	WriteToUDPWithTTL(b []byte, addr *net.UDPAddr, ttl int) (int, error)
}

const clientUDPSocketBufBytes = 4 << 20 // 4 MiB socket buffers for bursty LAN game traffic

// PacketHandler receives classified non-WireGuard or WireGuard packets from the socket mux.
// Implementations must not retain payload after returning, as the underlying buffer is reused.
type PacketHandler func(kind protocol.PacketKind, src *net.UDPAddr, payload []byte)

// DualStackMux maintains one dedicated udp4 socket and one dedicated udp6 socket.
// Keeping v4 and v6 sockets separate avoids Windows IPV6_V6ONLY quirks while still
// guaranteeing per-family single-socket port consistency for NAT/firewall punching.
type DualStackMux struct {
	v4Conn       udpConn
	v6Conn       udpConn
	v4SendMu     sync.RWMutex
	uplink       PhysicalUplink
	v4BoundIfIdx uint32
	v6BoundIfIdx uint32
	v4BypassedIf string
	v6BypassedIf string
}

// ListenDualStack binds ephemeral or specified UDP ports on IPv4 and IPv6 independently.
func ListenDualStack(v4Addr, v6Addr string) (*DualStackMux, error) {
	return ListenDualStackWithBypass(v4Addr, v6Addr, PhysicalUplink{})
}

// ListenDualStackWithBypass binds IPv4 and IPv6 UDP sockets and, when a system proxy TUN
// (such as Clash/Mihomo Meta) is hijacking the default route, pins outbound packets to the
// host's real physical uplink interface so P2P hole punching and IPv6 4-over-6 bypass the TUN.
func ListenDualStackWithBypass(v4Addr, v6Addr string, uplink PhysicalUplink) (*DualStackMux, error) {
	mux := &DualStackMux{uplink: uplink}

	if v4Addr != "" {
		addr, err := net.ResolveUDPAddr("udp4", v4Addr)
		if err != nil {
			return nil, fmt.Errorf("resolve udp4 %q: %w", v4Addr, err)
		}
		conn, err := net.ListenUDP("udp4", addr)
		if err != nil {
			return nil, fmt.Errorf("listen udp4 %q: %w", v4Addr, err)
		}
		_ = conn.SetReadBuffer(clientUDPSocketBufBytes)
		_ = conn.SetWriteBuffer(clientUDPSocketBufBytes)
		if uplink.V4ProxyTUN && uplink.V4IfIndex != 0 && (addr.IP == nil || addr.IP.IsUnspecified()) {
			if err := bindUDPSocketToInterfaceV4(conn, uplink.V4IfIndex); err == nil {
				mux.v4BoundIfIdx = uplink.V4IfIndex
				mux.v4BypassedIf = uplink.V4IfName
			}
		}
		mux.v4Conn = conn
	}

	if v6Addr != "" {
		addr, err := net.ResolveUDPAddr("udp6", v6Addr)
		if err != nil {
			_ = mux.Close()
			return nil, fmt.Errorf("resolve udp6 %q: %w", v6Addr, err)
		}
		var conn *net.UDPConn
		// When a proxy TUN hijacks ::/0 and we have a Preferred physical global IPv6,
		// bind directly to that IPv6 address + IPV6_UNICAST_IF so outbound 4-over-6 punches
		// leave via the physical NIC with exact source IP & port consistency.
		if uplink.V6ProxyTUN && uplink.V6IfIndex != 0 && uplink.V6IP != nil && (addr.IP == nil || addr.IP.IsUnspecified()) {
			physAddr := &net.UDPAddr{IP: uplink.V6IP, Port: addr.Port}
			if c, lErr := net.ListenUDP("udp6", physAddr); lErr == nil {
				if bErr := bindUDPSocketToInterfaceV6(c, uplink.V6IfIndex); bErr == nil {
					conn = c
					mux.v6BoundIfIdx = uplink.V6IfIndex
					mux.v6BypassedIf = uplink.V6IfName
				} else {
					_ = c.Close()
				}
			}
		}
		if conn == nil {
			// IPv6 is best-effort: hosts without IPv6 stack still work via IPv4 / Relay.
			if c, lErr := net.ListenUDP("udp6", addr); lErr == nil {
				if uplink.V6ProxyTUN && uplink.V6IfIndex != 0 && (addr.IP == nil || addr.IP.IsUnspecified()) {
					if bErr := bindUDPSocketToInterfaceV6(c, uplink.V6IfIndex); bErr == nil {
						mux.v6BoundIfIdx = uplink.V6IfIndex
						mux.v6BypassedIf = uplink.V6IfName
					}
				}
				conn = c
			}
		}
		if conn != nil {
			_ = conn.SetReadBuffer(clientUDPSocketBufBytes)
			_ = conn.SetWriteBuffer(clientUDPSocketBufBytes)
			mux.v6Conn = conn
		}
	}

	return mux, nil
}

// BypassedInterfaces returns the physical interface names pinned for IPv4/IPv6 proxy TUN bypass.
func (m *DualStackMux) BypassedInterfaces() (v4If, v6If string) {
	m.v4SendMu.RLock()
	v4If = m.v4BypassedIf
	v6If = m.v6BypassedIf
	m.v4SendMu.RUnlock()
	return v4If, v6If
}

// HasV4InterfaceBypass reports whether the IPv4 socket is currently pinned to a physical NIC.
func (m *DualStackMux) HasV4InterfaceBypass() bool {
	m.v4SendMu.RLock()
	has := m.v4BoundIfIdx != 0
	m.v4SendMu.RUnlock()
	return has
}

// ClearV4InterfaceBypass removes the IPv4 IP_UNICAST_IF pin so traffic falls back to the OS default route
// (used automatically when the relay VPS is only reachable through the active proxy TUN).
func (m *DualStackMux) ClearV4InterfaceBypass() error {
	m.v4SendMu.Lock()
	defer m.v4SendMu.Unlock()
	if m.v4BoundIfIdx == 0 {
		return nil
	}
	rawConn, ok := m.v4Conn.(*net.UDPConn)
	if !ok || rawConn == nil {
		m.v4BoundIfIdx = 0
		m.v4BypassedIf = ""
		return nil
	}
	err := bindUDPSocketToInterfaceV4(rawConn, 0)
	if err == nil {
		m.v4BoundIfIdx = 0
		m.v4BypassedIf = ""
	}
	return err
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
		m.v4SendMu.RLock()
		_, err := m.v4Conn.WriteToUDP(data, dst)
		m.v4SendMu.RUnlock()
		return err
	}
	if m.v6Conn == nil {
		return errors.New("ipv6 socket unavailable")
	}
	_, err := m.v6Conn.WriteToUDP(data, dst)
	return err
}

// SendToWithV4TTL writes a single IPv4 UDP datagram with a temporary IP_TTL value
// (used for Wei et al. 2008 / Tobe et al. 2010 low-TTL NAT pre-opening), then restores
// the original TTL while holding the write lock so normal traffic is never affected.
func (m *DualStackMux) SendToWithV4TTL(dst *net.UDPAddr, data []byte, ttl int) error {
	if dst == nil || dst.IP.To4() == nil {
		return errors.New("ipv4 destination required")
	}
	if m.v4Conn == nil {
		return errors.New("ipv4 socket unavailable")
	}
	if ttl <= 0 {
		return m.SendTo(dst, data)
	}

	if tc, ok := m.v4Conn.(ttlUDPConn); ok {
		m.v4SendMu.RLock()
		_, err := tc.WriteToUDPWithTTL(data, dst, ttl)
		m.v4SendMu.RUnlock()
		return err
	}

	rawConn, ok := m.v4Conn.(*net.UDPConn)
	if !ok {
		return m.SendTo(dst, data)
	}

	m.v4SendMu.Lock()
	defer m.v4SendMu.Unlock()

	origTTL, err := getIPv4TTL(rawConn)
	if err != nil || origTTL <= 0 {
		origTTL = 64
	}
	if err := setIPv4TTL(rawConn, ttl); err != nil {
		// Best-effort fallback if the platform rejects IP_TTL.
		_, wErr := rawConn.WriteToUDP(data, dst)
		return wErr
	}
	defer func() {
		_ = setIPv4TTL(rawConn, origTTL)
	}()
	_, err = rawConn.WriteToUDP(data, dst)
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

func dispatchLoop(ctx context.Context, conn udpConn, handler PacketHandler) {
	buf := make([]byte, 4096)
	for {
		n, src, err := conn.ReadFromUDP(buf)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		if handler != nil && n > 0 {
			pkt := buf[:n]
			handler(protocol.ClassifyPacket(pkt), src, pkt)
		}
	}
}
