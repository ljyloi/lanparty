package tunnel

import (
	"os"
	"sync"
	"testing"

	"golang.zx2c4.com/wireguard/tun"
)

type gsoMockTUN struct {
	mu      sync.Mutex
	step    int
	packets [][]byte
	closed  chan struct{}
	events  chan tun.Event
}

func newGSOMockTUN(packets [][]byte) *gsoMockTUN {
	return &gsoMockTUN{
		packets: packets,
		closed:  make(chan struct{}),
		events:  make(chan tun.Event, 2),
	}
}

func (m *gsoMockTUN) File() *os.File { return nil }
func (m *gsoMockTUN) Read(bufs [][]byte, sizes []int, offset int) (int, error) {
	m.mu.Lock()
	step := m.step
	m.step++
	m.mu.Unlock()

	switch step {
	case 0:
		// First packet succeeds alongside tun.ErrTooManySegments (Linux GSO split overflow).
		n := copy(bufs[0][offset:], m.packets[0])
		sizes[0] = n
		return 1, tun.ErrTooManySegments
	case 1:
		// Second packet succeeds cleanly after recovering from ErrTooManySegments.
		n := copy(bufs[0][offset:], m.packets[1])
		sizes[0] = n
		return 1, nil
	default:
		<-m.closed
		return 0, os.ErrClosed
	}
}
func (m *gsoMockTUN) Write(bufs [][]byte, offset int) (int, error) { return len(bufs), nil }
func (m *gsoMockTUN) MTU() (int, error)                            { return 1280, nil }
func (m *gsoMockTUN) Name() (string, error)                        { return "gso0", nil }
func (m *gsoMockTUN) Events() <-chan tun.Event                     { return m.events }
func (m *gsoMockTUN) Close() error {
	select {
	case <-m.closed:
	default:
		close(m.closed)
	}
	return nil
}
func (m *gsoMockTUN) BatchSize() int { return 1 }

func TestInterceptTUNSurvivesErrTooManySegments(t *testing.T) {
	pkt1 := buildTestUDPPacket("10.10.0.1", "10.10.0.2", 5000, 5001, []byte("first-with-gso-warn"))
	pkt2 := buildTestUDPPacket("10.10.0.1", "10.10.0.2", 5000, 5002, []byte("second-after-recovery"))
	mock := newGSOMockTUN([][]byte{pkt1, pkt2})

	it := NewInterceptTUN(mock, "10.10.0.1", "10.10.0.0/24", true)
	defer it.Close()

	bufs := [][]byte{make([]byte, 2048)}
	sizes := []int{0}

	n1, err := it.Read(bufs, sizes, 16)
	if err != nil || n1 != 1 || sizes[0] != len(pkt1) {
		t.Fatalf("first Read = (%d, %d, %v), want (1, %d, nil)", n1, sizes[0], err, len(pkt1))
	}

	n2, err := it.Read(bufs, sizes, 16)
	if err != nil || n2 != 1 || sizes[0] != len(pkt2) {
		t.Fatalf("second Read after ErrTooManySegments = (%d, %d, %v), want (1, %d, nil)", n2, sizes[0], err, len(pkt2))
	}
}
