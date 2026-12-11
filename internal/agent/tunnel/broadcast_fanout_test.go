package tunnel

import (
	"context"
	"net"
	"testing"
	"time"
)

func TestHostHubFansOutGuestBroadcastToOtherGuests(t *testing.T) {
	_, subnet, _ := net.ParseCIDR("10.10.0.0/24")
	hostIP := net.ParseIP("10.10.0.1")
	guestAIP := net.ParseIP("10.10.0.2")
	guestBIP := net.ParseIP("10.10.0.3")

	hostMem := NewMemoryTUN("host0", 1280)
	hostTUN := NewInterceptTUN(hostMem, "10.10.0.1", "10.10.0.0/24", true)
	defer hostTUN.Close()

	hostTUN.AddPeerIP("guest-a-key", "10.10.0.2")
	hostTUN.AddPeerIP("guest-b-key", "10.10.0.3")

	// Guest A sends a LAN broadcast wrapped to Host (10.10.0.2 -> 10.10.0.1:51999).
	guestABcast := buildTestUDPPacket("10.10.0.2", "255.255.255.255", 62900, 62900, []byte("GUEST_A_LOBBY"))
	wrappedFromA, ok := WrapBroadcastPacket(guestAIP, hostIP, guestABcast)
	if !ok {
		t.Fatal("WrapBroadcastPacket failed")
	}

	writeBuf := make([]byte, interceptTunnelOffset+len(wrappedFromA))
	copy(writeBuf[interceptTunnelOffset:], wrappedFromA)
	if _, err := hostTUN.Write([][]byte{writeBuf}, interceptTunnelOffset); err != nil {
		t.Fatalf("hostTUN.Write failed: %v", err)
	}

	// 1. Host OS TUN must receive the unwrapped broadcast.
	readCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	hostRecv, err := hostMem.ReadInbound(readCtx)
	if err != nil {
		t.Fatalf("expected Host OS TUN to receive Guest A's broadcast: %v", err)
	}
	if !net.IP(hostRecv[12:16]).Equal(guestAIP.To4()) {
		t.Fatalf("Host received inner src %v, want 10.10.0.2", net.IP(hostRecv[12:16]))
	}

	// 2. Host must re-fan-out to Guest B (10.10.0.3) and NOT loop back to Guest A (10.10.0.2).
	readBufs := [][]byte{make([]byte, 2048)}
	sizes := make([]int, 1)
	n, err := hostTUN.Read(readBufs, sizes, interceptTunnelOffset)
	if err != nil || n != 1 {
		t.Fatalf("hostTUN.Read failed: n=%d err=%v", n, err)
	}
	relayed := readBufs[0][interceptTunnelOffset : interceptTunnelOffset+sizes[0]]
	if !net.IP(relayed[12:16]).Equal(hostIP.To4()) || !net.IP(relayed[16:20]).Equal(guestBIP.To4()) {
		t.Fatalf("unexpected relayed outer header %v -> %v, want 10.10.0.1 -> 10.10.0.3",
			net.IP(relayed[12:16]), net.IP(relayed[16:20]))
	}

	sent, injected, _ := hostTUN.Stats()
	if sent != 1 || injected != 1 {
		t.Fatalf("hostTUN.Stats() sent=%d injected=%d, want sent=1 injected=1", sent, injected)
	}

	// 3. Guest B accepts the Host-relayed broadcast and preserves original innerSrc (10.10.0.2).
	unwrappedAtB, ok := UnwrapBroadcastPacketWithSubnet(relayed, guestBIP, subnet)
	if !ok {
		t.Fatal("Guest B rejected valid Host-relayed Guest A broadcast")
	}
	if !net.IP(unwrappedAtB[12:16]).Equal(guestAIP.To4()) {
		t.Fatalf("Guest B unwrapped inner src %v, want 10.10.0.2", net.IP(unwrappedAtB[12:16]))
	}

	// 4. Security: Guest A still cannot spoof Guest B's IP when sending to Host.
	spoofFromA := buildTestUDPPacket("10.10.0.3", "255.255.255.255", 62900, 62900, []byte("SPOOF"))
	wrappedSpoof, _ := WrapBroadcastPacket(guestAIP, hostIP, spoofFromA)
	if _, ok := UnwrapBroadcastPacketWithSubnet(wrappedSpoof, hostIP, subnet); ok {
		t.Fatal("Host accepted spoofed Guest A broadcast claiming innerSrc=10.10.0.3")
	}

	// 5. Security: Guest B rejects a Host-relayed broadcast claiming Guest B's own IP or loopback.
	selfSpoof := buildTestUDPPacket("10.10.0.3", "255.255.255.255", 62900, 62900, []byte("SELF"))
	wrappedSelf, _ := WrapBroadcastPacket(hostIP, guestBIP, selfSpoof)
	if _, ok := UnwrapBroadcastPacketWithSubnet(wrappedSelf, guestBIP, subnet); ok {
		t.Fatal("Guest B accepted Host-relayed broadcast claiming its own IP")
	}
}
