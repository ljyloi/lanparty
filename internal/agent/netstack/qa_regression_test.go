package netstack

import (
	"net"
	"testing"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestTouchCandidateDoesNotPromoteUnverifiedPath(t *testing.T) {
	now := time.Now()
	st := NewPeerPathState(1, "pub-1")
	relayAddr := &net.UDPAddr{IP: net.IPv4(203, 0, 113, 1), Port: 3478}
	st.SetRelayFallback(relayAddr, now)

	// TouchCandidate for an unverified direct address must NOT create a new PathIPv4Direct candidate.
	spoofAddr := &net.UDPAddr{IP: net.IPv4(198, 51, 100, 9), Port: 44444}
	active := st.TouchCandidate(PathIPv4Direct, spoofAddr, now)
	if active == nil || active.Kind != PathRelay {
		t.Fatalf("expected path to remain PathRelay on unverified TouchCandidate, got %+v", active)
	}

	// Once verified via UpdateCandidate, TouchCandidate refreshes liveness for the same addr,
	// but refuses to overwrite with a different addr.
	realAddr := &net.UDPAddr{IP: net.IPv4(198, 51, 100, 2), Port: 51820}
	st.UpdateCandidate(PathIPv4Direct, realAddr, 10*time.Millisecond, now)
	active = st.TouchCandidate(PathIPv4Direct, spoofAddr, now.Add(time.Second))
	if active == nil || !active.Addr.IP.Equal(realAddr.IP) {
		t.Fatalf("TouchCandidate must not hijack verified candidate addr: got %+v", active)
	}
}

func TestClassifyPacketRequiresMinWireGuardLength(t *testing.T) {
	if got := protocol.ClassifyPacket([]byte{4, 0, 0, 0}); got != protocol.PacketUnknown {
		t.Fatalf("expected 4-byte frame to be PacketUnknown, got %v", got)
	}
	wg := make([]byte, 32)
	wg[0] = 4
	if got := protocol.ClassifyPacket(wg); got != protocol.PacketWireGuard {
		t.Fatalf("expected 32-byte WG frame to be PacketWireGuard, got %v", got)
	}
}
