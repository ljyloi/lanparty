package netstack

import (
	"testing"
)

func TestIsVirtualAdapterName(t *testing.T) {
	for _, v := range []string{"Meta", "Meta Tunnel", "LANParty", "Tailscale", "Clash", "Mihomo", "VirtualBox Host-Only Ethernet Adapter", "utun3"} {
		if !isVirtualAdapterName(v) {
			t.Errorf("isVirtualAdapterName(%q) = false, want true", v)
		}
	}
	for _, p := range []string{"以太网", "WLAN", "Realtek Gaming 2.5GbE Family Controller", "en0", "eth0"} {
		if isVirtualAdapterName(p) {
			t.Errorf("isVirtualAdapterName(%q) = true, want false", p)
		}
	}
}

func TestIsLoopbackTarget(t *testing.T) {
	for _, l := range []string{"127.0.0.1:8080", "127.0.0.1", "[::1]:3478", "::1", "localhost:8080", "LOCALHOST"} {
		if !IsLoopbackTarget(l) {
			t.Errorf("IsLoopbackTarget(%q) = false, want true", l)
		}
	}
	for _, r := range []string{"104.248.70.44:3478", "party.example.com:8443", "[2408:8207::1]:3478", ""} {
		if IsLoopbackTarget(r) {
			t.Errorf("IsLoopbackTarget(%q) = true, want false", r)
		}
	}
}

func TestDetectPhysicalUplinkAndBypassListen(t *testing.T) {
	uplink := DetectPhysicalUplink()
	t.Logf("uplink: v4_if=%q(idx=%d ip=%v proxy=%v:%q) v6_if=%q(idx=%d ip=%v proxy=%v:%q)",
		uplink.V4IfName, uplink.V4IfIndex, uplink.V4IP, uplink.V4ProxyTUN, uplink.V4ProxyName,
		uplink.V6IfName, uplink.V6IfIndex, uplink.V6IP, uplink.V6ProxyTUN, uplink.V6ProxyName)

	if uplink.V6IP != nil && !isUsableGlobalIPv6(uplink.V6IP) {
		t.Fatalf("DetectPhysicalUplink returned non-global V6IP: %v", uplink.V6IP)
	}
	if uplink.V4IP != nil && !isUsablePhysicalIPv4(uplink.V4IP) {
		t.Fatalf("DetectPhysicalUplink returned unusable V4IP: %v", uplink.V4IP)
	}

	mux, err := ListenDualStackWithBypass("0.0.0.0:0", "[::]:0", uplink)
	if err != nil {
		t.Fatalf("ListenDualStackWithBypass failed: %v", err)
	}
	defer mux.Close()

	v4If, v6If := mux.BypassedInterfaces()
	t.Logf("mux local v4=%v v6=%v bypassed=(v4=%q, v6=%q)", mux.V4LocalAddr(), mux.V6LocalAddr(), v4If, v6If)

	if uplink.V6ProxyTUN && uplink.V6IfIndex != 0 && uplink.V6IP != nil {
		if v6If == "" {
			t.Fatalf("expected IPv6 proxy bypass on interface %q, got empty", uplink.V6IfName)
		}
		if mux.V6LocalAddr() == nil || !mux.V6LocalAddr().IP.Equal(uplink.V6IP) {
			t.Fatalf("expected v6 socket bound to physical global IPv6 %v, got %v", uplink.V6IP, mux.V6LocalAddr())
		}
	}
	if uplink.V4ProxyTUN && uplink.V4IfIndex != 0 {
		if v4If == "" {
			t.Fatalf("expected IPv4 proxy bypass on interface %q, got empty", uplink.V4IfName)
		}
		if err := mux.ClearV4InterfaceBypass(); err != nil {
			t.Fatalf("ClearV4InterfaceBypass failed: %v", err)
		}
		if afterV4, _ := mux.BypassedInterfaces(); afterV4 != "" {
			t.Fatalf("expected cleared v4 bypass, still %q", afterV4)
		}
	}
}
