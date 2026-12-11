package netstack

import (
	"context"
	"net"
	"testing"
	"time"
)

func TestClassifyDirectAddr(t *testing.T) {
	cases := []struct {
		addr string
		want PathKind
	}{
		{"192.168.1.5:51820", PathLAN},
		{"10.0.0.2:51820", PathLAN},
		{"127.0.0.1:51820", PathLAN},
		{"112.1.2.3:43210", PathIPv4Direct},
		{"[fe80::1]:51820", PathLAN},
		{"[240e:1234::1]:51820", PathIPv6Direct},
		{"[::1]:51820", PathIPv6Direct},
	}

	for _, tc := range cases {
		udpAddr, err := net.ResolveUDPAddr("udp", tc.addr)
		if err != nil {
			t.Fatalf("resolve %s: %v", tc.addr, err)
		}
		if got := ClassifyDirectAddr(udpAddr); got != tc.want {
			t.Fatalf("ClassifyDirectAddr(%s) = %v, want %v", tc.addr, got, tc.want)
		}
	}
}

func TestMagicBindDirectIPv6PunchAndFallback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	muxA, err := ListenDualStack("127.0.0.1:0", "[::1]:0")
	if err != nil {
		t.Fatalf("listen muxA: %v", err)
	}
	defer muxA.Close()

	muxB, err := ListenDualStack("127.0.0.1:0", "[::1]:0")
	if err != nil {
		t.Fatalf("listen muxB: %v", err)
	}
	defer muxB.Close()

	bindA := NewMagicBind(muxA)
	bindB := NewMagicBind(muxB)
	bindA.SetLocalPeerID(101)
	bindB.SetLocalPeerID(202)
	bindA.EnsureDispatch()
	bindB.EnsureDispatch()

	relayAddr, _ := net.ResolveUDPAddr("udp4", "127.0.0.1:3478")
	_ = bindA.SetRelay(relayAddr, 1)
	_ = bindB.SetRelay(relayAddr, 2)

	// Prefer testing IPv6 4-over-6 direct punch if IPv6 loopback is available on this host.
	var candForA, candForB string
	var wantKind PathKind
	if muxA.V6LocalAddr() != nil && muxB.V6LocalAddr() != nil {
		candForA = muxB.V6LocalAddr().String()
		candForB = muxA.V6LocalAddr().String()
		wantKind = PathIPv6Direct
	} else {
		candForA = muxB.V4LocalAddr().String()
		candForB = muxA.V4LocalAddr().String()
		wantKind = PathLAN
	}

	upgraded := make(chan PathChangeEvent, 4)
	bindA.SetOnPathChange(func(evt PathChangeEvent) {
		upgraded <- evt
	})

	bindA.StartPunch(ctx, 202, []string{candForA}, 0)
	bindB.StartPunch(ctx, 101, []string{candForB}, 0)

	select {
	case evt := <-upgraded:
		if evt.NewKind != wantKind {
			t.Fatalf("expected upgrade to %v, got %v", wantKind, evt.NewKind)
		}
	case <-ctx.Done():
		t.Fatalf("timeout waiting for direct punch upgrade (%v)", wantKind)
	}

	if path := bindA.PeerPath(202); path == nil || path.Kind != wantKind {
		t.Fatalf("bindA PeerPath = %+v, want %v", path, wantKind)
	}

	// Simulate direct path loss (peer B stops responding on direct UDP) -> immediate fallback to VPS Relay.
	_ = muxB.Close()
	bindA.InvalidatePeerDirect(202)
	if path := bindA.PeerPath(202); path == nil || path.Kind != PathRelay {
		t.Fatalf("expected fallback to PathRelay after invalidation, got %+v", path)
	}
}

func TestSelectBestRelayAddr(t *testing.T) {
	v4 := &net.UDPAddr{IP: net.ParseIP("203.0.113.10"), Port: 3478}
	v6 := &net.UDPAddr{IP: net.ParseIP("2001:db8::10"), Port: 3478}

	if got := selectBestRelayAddr(v4, v6, 0, 20*time.Millisecond, false, true); got != v6 {
		t.Fatalf("v6-only reachable = %v, want %v", got, v6)
	}
	if got := selectBestRelayAddr(v4, v6, 20*time.Millisecond, 0, true, false); got != v4 {
		t.Fatalf("v4-only reachable = %v, want %v", got, v4)
	}
	// Both reachable with comparable RTT -> prefer IPv6.
	if got := selectBestRelayAddr(v4, v6, 25*time.Millisecond, 30*time.Millisecond, true, true); got != v6 {
		t.Fatalf("comparable RTT = %v, want IPv6 %v", got, v6)
	}
	// IPv4 faster by > 15ms -> pick IPv4.
	if got := selectBestRelayAddr(v4, v6, 15*time.Millisecond, 50*time.Millisecond, true, true); got != v4 {
		t.Fatalf("much faster IPv4 = %v, want IPv4 %v", got, v4)
	}
}
