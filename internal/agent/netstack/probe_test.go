package netstack

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestIsUsableGlobalIPv6(t *testing.T) {
	cases := []struct {
		ip   string
		want bool
	}{
		// Public ISP / global unicast IPv6 ranges
		{"240e:3b0:1234::1", true},     // China Telecom
		{"2408:8207:100::42", true},    // China Unicom
		{"2409:8a00:200::99", true},    // China Mobile
		{"2606:4700:4700::1111", true}, // Cloudflare
		{"2001:4860:4860::8888", true}, // Google
		{"2a00:1450:4001::1", true},    // RIPE NCC

		// Non-global, link-local, ULA, documentation, transition, and IPv4
		{"::1", false},               // loopback
		{"::", false},                // unspecified
		{"fe80::1", false},           // link-local
		{"fc00::1", false},           // ULA
		{"fd12:3456:789a::1", false}, // ULA
		{"ff02::1", false},           // multicast
		{"2001:db8::1", false},       // RFC 3849 documentation
		{"2001:2::1", false},         // RFC 5180 benchmarking
		{"2001::1", false},           // RFC 4380 Teredo
		{"2002:c000:0201::1", false}, // RFC 3056 6to4
		{"::ffff:192.0.2.1", false},  // IPv4-mapped IPv6
		{"192.168.1.10", false},      // IPv4 private
		{"1.1.1.1", false},           // IPv4 public
	}

	if isUsableGlobalIPv6(nil) {
		t.Fatal("isUsableGlobalIPv6(nil) = true, want false")
	}
	for _, tc := range cases {
		ip := net.ParseIP(tc.ip)
		if ip == nil {
			t.Fatalf("failed to parse %q", tc.ip)
		}
		if got := isUsableGlobalIPv6(ip); got != tc.want {
			t.Errorf("isUsableGlobalIPv6(%s) = %v, want %v", tc.ip, got, tc.want)
		}
	}
}

func startTestEchoServer(t *testing.T, network, addr string) (*net.UDPConn, string) {
	t.Helper()
	udpAddr, err := net.ResolveUDPAddr(network, addr)
	if err != nil {
		t.Fatalf("resolve %s %s: %v", network, addr, err)
	}
	conn, err := net.ListenUDP(network, udpAddr)
	if err != nil {
		t.Fatalf("listen %s %s: %v", network, addr, err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	go func() {
		buf := make([]byte, 512)
		for {
			n, src, err := conn.ReadFromUDP(buf)
			if err != nil {
				return
			}
			if n >= 2 && buf[0] == protocol.CustomMagic && buf[1] == protocol.FrameEchoReq {
				resp := append([]byte{protocol.CustomMagic, protocol.FrameEchoResp}, []byte(src.String())...)
				_, _ = conn.WriteToUDP(resp, src)
			}
		}
	}()
	return conn, conn.LocalAddr().String()
}

func TestProbeEndpointsWithRelayLocalIPv6Fallback(t *testing.T) {
	mux, err := ListenDualStack("0.0.0.0:0", "[::]:0")
	if err != nil {
		t.Fatalf("ListenDualStack: %v", err)
	}
	defer mux.Close()

	if mux.V6LocalAddr() == nil {
		t.Skip("IPv6 socket not available on this host")
	}

	bind := NewMagicBind(mux)
	v6Port := mux.V6LocalAddr().Port
	fakeGlobalV6 := net.JoinHostPort("240e:3b0:1234::88", fmt.Sprintf("%d", v6Port))

	origDiscover := discoverGlobalIPv6AddrFn
	defer func() { discoverGlobalIPv6AddrFn = origDiscover }()

	t.Run("non-loopback IPv4-only relay triggers local IPv6 fallback while keeping IPv4 BestRelay", func(t *testing.T) {
		var gotPort int
		discoverGlobalIPv6AddrFn = func(port int) string {
			gotPort = port
			return fakeGlobalV6
		}

		// Use a non-loopback local IPv4 address if available to verify full Echo + fallback;
		// otherwise fall back to TEST-NET-1 with a short context timeout.
		lanAddr := DiscoverLANAddr(1)
		host, _, _ := net.SplitHostPort(lanAddr)
		ip := net.ParseIP(host)

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		var probeTarget string
		expectV4Echo := false
		if ip != nil && ip.To4() != nil && !ip.IsLoopback() {
			_, probeTarget = startTestEchoServer(t, "udp4", net.JoinHostPort(host, "0"))
			expectV4Echo = true
		} else {
			ctx, cancel = context.WithTimeout(context.Background(), 120*time.Millisecond)
			defer cancel()
			probeTarget = "192.0.2.1:3478"
		}

		res := bind.ProbeEndpointsWithRelay(ctx, probeTarget)
		if gotPort != v6Port {
			t.Fatalf("discoverGlobalIPv6AddrFn called with port %d, want %d", gotPort, v6Port)
		}
		if res.Endpoints.V6 != fakeGlobalV6 {
			t.Fatalf("Endpoints.V6 = %q, want %q", res.Endpoints.V6, fakeGlobalV6)
		}
		if expectV4Echo {
			if res.Endpoints.V4 == "" {
				t.Fatalf("expected IPv4 Echo endpoint, got empty")
			}
			if res.BestRelay == nil || res.BestRelay.IP.To4() == nil {
				t.Fatalf("BestRelay = %v, want IPv4 relay", res.BestRelay)
			}
		}
	})

	t.Run("loopback IPv4-only relay skips local IPv6 fallback", func(t *testing.T) {
		called := false
		discoverGlobalIPv6AddrFn = func(port int) string {
			called = true
			return fakeGlobalV6
		}

		_, loopbackRelay := startTestEchoServer(t, "udp4", "127.0.0.1:0")
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		res := bind.ProbeEndpointsWithRelay(ctx, loopbackRelay)
		if called {
			t.Fatal("discoverGlobalIPv6AddrFn should not be called for loopback-only IPv4 relay")
		}
		if res.Endpoints.V6 != "" {
			t.Fatalf("Endpoints.V6 = %q, want empty for loopback-only IPv4 relay", res.Endpoints.V6)
		}
		if res.Endpoints.V4 == "" || res.BestRelay == nil || res.BestRelay.IP.To4() == nil {
			t.Fatalf("expected IPv4 loopback echo and BestRelay, got %+v", res)
		}
	})

	t.Run("real IPv6 Echo takes precedence over local fallback", func(t *testing.T) {
		called := false
		discoverGlobalIPv6AddrFn = func(port int) string {
			called = true
			return fakeGlobalV6
		}

		_, v6Relay := startTestEchoServer(t, "udp6", "[::1]:0")
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		res := bind.ProbeEndpointsWithRelay(ctx, v6Relay)
		if called {
			t.Fatal("discoverGlobalIPv6AddrFn should not be called when IPv6 Echo succeeded")
		}
		if res.Endpoints.V6 == "" || res.Endpoints.V6 == fakeGlobalV6 {
			t.Fatalf("Endpoints.V6 = %q, want Echo-observed IPv6 address", res.Endpoints.V6)
		}
		if res.BestRelay == nil || res.BestRelay.IP.To4() != nil {
			t.Fatalf("BestRelay = %v, want IPv6 relay", res.BestRelay)
		}
	})
}
