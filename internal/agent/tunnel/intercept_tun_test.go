package tunnel

import (
	"net"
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

func TestInterceptTUN_SetHubModeAndUnwrapBroadcastWithHub(t *testing.T) {
	_, subnet, _ := net.ParseCIDR("10.10.0.0/24")
	localIP := net.ParseIP("10.10.0.3").To4()
	hubB := net.ParseIP("10.10.0.2").To4()

	// Build a Hub-B-relayed broadcast packet carrying innerSrc=10.10.0.1 (Alice) -> dst=10.10.0.255.
	orig := buildTestUDPPacket("10.10.0.1", "10.10.0.255", 5000, 62900, []byte("lan-discover"))
	wrapped, ok := WrapBroadcastPacket(hubB, localIP, orig)
	if !ok {
		t.Fatalf("WrapBroadcastPacket failed")
	}

	// 1. Star mode with Hub=10.10.0.2 trusts Hub B and unwraps innerSrc=10.10.0.1.
	unwrapped, ok := UnwrapBroadcastPacketWithHub(wrapped, localIP, hubB, subnet)
	if !ok {
		t.Fatalf("expected Hub B relayed broadcast to unwrap cleanly")
	}
	if gotSrc := net.IP(unwrapped[12:16]).String(); gotSrc != "10.10.0.1" {
		t.Fatalf("unwrapped src = %s, want 10.10.0.1", gotSrc)
	}

	// 2. Spoofed relay from old Hub 10.10.0.1 (or another peer 10.10.0.4) when active Hub is 10.10.0.2 must be rejected.
	spoofed, ok := WrapBroadcastPacket(net.ParseIP("10.10.0.4").To4(), localIP, orig)
	if !ok {
		t.Fatalf("WrapBroadcastPacket spoofed failed")
	}
	if _, ok := UnwrapBroadcastPacketWithHub(spoofed, localIP, hubB, subnet); ok {
		t.Fatalf("expected broadcast relayed by non-hub IP 10.10.0.4 to be rejected when Hub is 10.10.0.2")
	}

	// 3. Mesh mode (hubIP == nil) rejects any relayed broadcast where outerSrc != innerSrc,
	// while still accepting direct peer broadcasts where outerSrc == innerSrc.
	if _, ok := UnwrapBroadcastPacketWithHub(wrapped, localIP, nil, subnet); ok {
		t.Fatalf("expected relayed broadcast (outerSrc!=innerSrc) to be rejected in Mesh mode")
	}
	directBcast, ok := WrapBroadcastPacket(net.ParseIP("10.10.0.1").To4(), localIP, orig)
	if !ok {
		t.Fatalf("WrapBroadcastPacket direct failed")
	}
	// Direct broadcast: outerSrc == innerSrc == 10.10.0.1 (not spoofed).
	if unwrappedMesh, ok := UnwrapBroadcastPacketWithHub(directBcast, localIP, nil, subnet); !ok {
		t.Fatalf("expected direct Mesh broadcast (outerSrc==innerSrc) to unwrap cleanly")
	} else if gotSrc := net.IP(unwrappedMesh[12:16]).String(); gotSrc != "10.10.0.1" {
		t.Fatalf("mesh unwrapped src = %s, want 10.10.0.1", gotSrc)
	}

	// 4. Dynamic InterceptTUN.SetHubMode toggles L3 unicast forwarding live without restart.
	mem := NewMemoryTUN("dyn-hub", 1280)
	defer mem.Close()
	it := NewInterceptTUN(mem, "10.10.0.2", "10.10.0.0/24", false)
	defer it.Close()

	// Transit packet 10.10.0.1 -> 10.10.0.3 while NOT Hub: should NOT be L3-forwarded.
	transit := buildTestUDPPacket("10.10.0.1", "10.10.0.3", 5000, 6000, []byte("transit-1"))
	if _, err := it.Write([][]byte{append([]byte(nil), transit...)}, 0); err != nil {
		t.Fatalf("Write non-hub: %v", err)
	}
	if _, _, fwd := it.Stats(); fwd != 0 {
		t.Fatalf("expected 0 forwards while non-hub, got %d", fwd)
	}

	// Promote to Star Hub dynamically -> same transit packet MUST be L3-forwarded with TTL 64 -> 63!
	it.SetHubMode(true, net.ParseIP("10.10.0.2"))
	if _, err := it.Write([][]byte{append([]byte(nil), transit...)}, 0); err != nil {
		t.Fatalf("Write as hub: %v", err)
	}
	if _, _, fwd := it.Stats(); fwd != 1 {
		t.Fatalf("expected 1 L3 forward after SetHubMode(true), got %d", fwd)
	}
	bufs := [][]byte{make([]byte, 2048)}
	sizes := []int{0}
	n, err := it.Read(bufs, sizes, 0)
	if err != nil || n != 1 {
		t.Fatalf("Read forwarded packet = (%d, %v), want (1, nil)", n, err)
	}
	fwdPkt := bufs[0][:sizes[0]]
	if fwdPkt[8] != 63 {
		t.Fatalf("forwarded packet TTL = %d, want 63", fwdPkt[8])
	}

	// Demote to Mesh mode -> L3 forwarding stops immediately.
	it.SetHubMode(false, nil)
	if _, err := it.Write([][]byte{append([]byte(nil), transit...)}, 0); err != nil {
		t.Fatalf("Write in mesh: %v", err)
	}
	if _, _, fwd := it.Stats(); fwd != 1 {
		t.Fatalf("expected L3 forward count to remain 1 in Mesh mode, got %d", fwd)
	}
}
