package tunnel

import (
	"context"
	"errors"
	"net"
	"os"
	"sync"

	"golang.zx2c4.com/wireguard/tun"
)

// MemoryTUN is an in-memory tun.Device implementation that allows full end-to-end
// wireguard-go encryption, Noise handshakes, and packet routing tests without
// requiring Wintun/administrator privileges.
type MemoryTUN struct {
	name     string
	mtu      int
	outbound chan []byte // Host/App -> wireguard-go (Read)
	inbound  chan []byte // wireguard-go -> Host/App (Write)
	events   chan tun.Event
	closed   chan struct{}
	once     sync.Once
}

// NewMemoryTUN creates a ready-to-use in-memory TUN device with EventUp queued.
func NewMemoryTUN(name string, mtu int) *MemoryTUN {
	events := make(chan tun.Event, 4)
	events <- tun.EventUp
	return &MemoryTUN{
		name:     name,
		mtu:      mtu,
		outbound: make(chan []byte, 128),
		inbound:  make(chan []byte, 128),
		events:   events,
		closed:   make(chan struct{}),
	}
}

// InjectOutbound injects a raw IP packet as if sent by the local OS into the WireGuard tunnel.
func (m *MemoryTUN) InjectOutbound(pkt []byte) error {
	cp := make([]byte, len(pkt))
	copy(cp, pkt)
	select {
	case <-m.closed:
		return net.ErrClosed
	case m.outbound <- cp:
		return nil
	}
}

// ReadInbound waits for a decrypted IP packet delivered by WireGuard to the local OS.
func (m *MemoryTUN) ReadInbound(ctx context.Context) ([]byte, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-m.closed:
		return nil, net.ErrClosed
	case pkt := <-m.inbound:
		return pkt, nil
	}
}

func (m *MemoryTUN) File() *os.File { return nil }

func (m *MemoryTUN) Read(bufs [][]byte, sizes []int, offset int) (int, error) {
	select {
	case <-m.closed:
		return 0, os.ErrClosed
	case pkt := <-m.outbound:
		if len(bufs) == 0 || len(bufs[0]) < offset+len(pkt) {
			return 0, errors.New("buffer too small")
		}
		n := copy(bufs[0][offset:], pkt)
		sizes[0] = n
		return 1, nil
	}
}

func (m *MemoryTUN) Write(bufs [][]byte, offset int) (int, error) {
	written := 0
	for _, buf := range bufs {
		if len(buf) <= offset {
			continue
		}
		cp := make([]byte, len(buf)-offset)
		copy(cp, buf[offset:])
		select {
		case <-m.closed:
			return written, os.ErrClosed
		case m.inbound <- cp:
			written++
		}
	}
	return written, nil
}

func (m *MemoryTUN) MTU() (int, error) { return m.mtu, nil }

func (m *MemoryTUN) Name() (string, error) { return m.name, nil }

func (m *MemoryTUN) Events() <-chan tun.Event { return m.events }

func (m *MemoryTUN) Close() error {
	m.once.Do(func() {
		close(m.closed)
		close(m.events)
	})
	return nil
}

func (m *MemoryTUN) BatchSize() int { return 1 }
