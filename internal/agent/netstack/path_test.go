package netstack

import (
	"net"
	"testing"
	"time"
)

func TestPeerPathStatePriorityAndFallback(t *testing.T) {
	now := time.Now()
	st := NewPeerPathState(1, "pubkey-host")

	relayAddr, _ := net.ResolveUDPAddr("udp4", "1.2.3.4:3478")
	v4Addr, _ := net.ResolveUDPAddr("udp4", "112.1.2.3:43210")
	v6Addr, _ := net.ResolveUDPAddr("udp6", "[240e::1]:51820")
	lanAddr, _ := net.ResolveUDPAddr("udp4", "192.168.1.5:51820")

	// Start on relay.
	active := st.UpdateCandidate(PathRelay, relayAddr, 45*time.Millisecond, now)
	if active.Kind != PathRelay {
		t.Fatalf("got %v, want Relay", active.Kind)
	}

	// Upgrade to IPv4 direct.
	active = st.UpdateCandidate(PathIPv4Direct, v4Addr, 25*time.Millisecond, now.Add(time.Second))
	if active.Kind != PathIPv4Direct {
		t.Fatalf("got %v, want IPv4Direct", active.Kind)
	}

	// Upgrade to IPv6 direct (4-over-6).
	active = st.UpdateCandidate(PathIPv6Direct, v6Addr, 20*time.Millisecond, now.Add(2*time.Second))
	if active.Kind != PathIPv6Direct {
		t.Fatalf("got %v, want IPv6Direct", active.Kind)
	}

	// Relay packet arriving later must NOT downgrade an active IPv6 direct path.
	active = st.UpdateCandidate(PathRelay, relayAddr, 40*time.Millisecond, now.Add(3*time.Second))
	if active.Kind != PathIPv6Direct {
		t.Fatalf("relay packet downgraded direct path to %v", active.Kind)
	}

	// LAN beats IPv6 direct.
	active = st.UpdateCandidate(PathLAN, lanAddr, time.Millisecond, now.Add(4*time.Second))
	if active.Kind != PathLAN {
		t.Fatalf("got %v, want LAN", active.Kind)
	}

	// After LAN & direct paths go stale (>15s), updating relay cleanly falls back to Relay.
	active = st.UpdateCandidate(PathRelay, relayAddr, 42*time.Millisecond, now.Add(25*time.Second))
	if active.Kind != PathRelay {
		t.Fatalf("expected fallback to Relay after stale timeout, got %v", active.Kind)
	}
}
