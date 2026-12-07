package agent_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"net"
	"net/url"
	"testing"
	"time"

	"github.com/ljyloi/lanparty/internal/agent"
	"github.com/ljyloi/lanparty/internal/agent/netstack"
	"github.com/ljyloi/lanparty/internal/agent/tunnel"
	"github.com/ljyloi/lanparty/internal/server"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

func buildIPv4UDPPacket(srcIP, dstIP string, srcPort, dstPort uint16, payload []byte) []byte {
	udpLen := 8 + len(payload)
	totalLen := 20 + udpLen
	pkt := make([]byte, totalLen)

	// IPv4 header
	pkt[0] = 0x45 // version 4, IHL 5
	binary.BigEndian.PutUint16(pkt[2:4], uint16(totalLen))
	pkt[8] = 64 // TTL
	pkt[9] = 17 // UDP
	copy(pkt[12:16], net.ParseIP(srcIP).To4())
	copy(pkt[16:20], net.ParseIP(dstIP).To4())

	// IPv4 header checksum
	var sum uint32
	for i := 0; i < 20; i += 2 {
		sum += uint32(binary.BigEndian.Uint16(pkt[i : i+2]))
	}
	for sum>>16 != 0 {
		sum = (sum & 0xffff) + (sum >> 16)
	}
	binary.BigEndian.PutUint16(pkt[10:12], ^uint16(sum))

	// UDP header (checksum 0 = optional in IPv4)
	binary.BigEndian.PutUint16(pkt[20:22], srcPort)
	binary.BigEndian.PutUint16(pkt[22:24], dstPort)
	binary.BigEndian.PutUint16(pkt[24:26], uint16(udpLen))
	copy(pkt[28:], payload)
	return pkt
}

func TestPhase1EndToEndRelayTunnel(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. Start real signaling + UDP relay server on loopback ephemeral ports.
	srvCfg := server.DefaultConfig()
	srvCfg.HTTPAddr = "127.0.0.1:0"
	srvCfg.UDPAddr = "127.0.0.1:0"
	srvCfg.GroupSecret = "phase1-secret"

	srv := server.New(srvCfg)
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatalf("start server: %v", err)
	}

	wsURL := (&url.URL{Scheme: "ws", Host: httpAddr, Path: "/ws"}).String()

	// 2. Start Host Agent (10.10.0.1) forced to relay-only mode.
	hostTUN := tunnel.NewMemoryTUN("host-tun", 1280)
	defer hostTUN.Close()

	hostReady := make(chan protocol.RoomJoinedResponse, 1)
	hostCfg := agent.DefaultConfig()
	hostCfg.ServerURL = wsURL
	hostCfg.GroupSecret = "phase1-secret"
	hostCfg.RoomCode = "8848"
	hostCfg.Role = protocol.RoleHost
	hostCfg.PlayerName = "Alice"
	hostCfg.Game = "Civilization VI"
	hostCfg.AdapterName = "host-tun"
	hostCfg.DisableDirect = true

	hostErr := make(chan error, 1)
	go func() {
		a := agent.New(hostCfg,
			agent.WithCustomTUN(hostTUN),
			agent.WithOnReady(func(resp protocol.RoomJoinedResponse) {
				hostReady <- resp
			}),
		)
		hostErr <- a.Run(ctx)
	}()

	var hostJoined protocol.RoomJoinedResponse
	select {
	case hostJoined = <-hostReady:
	case err := <-hostErr:
		t.Fatalf("host agent exited prematurely: %v", err)
	case <-ctx.Done():
		t.Fatalf("timeout waiting for host ready")
	}
	if hostJoined.AssignedIP != "10.10.0.1" {
		t.Fatalf("host IP = %s, want 10.10.0.1", hostJoined.AssignedIP)
	}

	// 3. Start Guest Agent (10.10.0.2) forced to relay-only mode.
	guestTUN := tunnel.NewMemoryTUN("guest-tun", 1280)
	defer guestTUN.Close()

	guestReady := make(chan protocol.RoomJoinedResponse, 1)
	guestCfg := agent.DefaultConfig()
	guestCfg.ServerURL = wsURL
	guestCfg.GroupSecret = "phase1-secret"
	guestCfg.RoomCode = "8848"
	guestCfg.Role = protocol.RoleGuest
	guestCfg.PlayerName = "Bob"
	guestCfg.AdapterName = "guest-tun"
	guestCfg.DisableDirect = true

	guestErr := make(chan error, 1)
	go func() {
		a := agent.New(guestCfg,
			agent.WithCustomTUN(guestTUN),
			agent.WithOnReady(func(resp protocol.RoomJoinedResponse) {
				guestReady <- resp
			}),
		)
		guestErr <- a.Run(ctx)
	}()

	var guestJoined protocol.RoomJoinedResponse
	select {
	case guestJoined = <-guestReady:
	case err := <-guestErr:
		t.Fatalf("guest agent exited prematurely: %v", err)
	case <-ctx.Done():
		t.Fatalf("timeout waiting for guest ready")
	}
	if guestJoined.AssignedIP != "10.10.0.2" {
		t.Fatalf("guest IP = %s, want 10.10.0.2", guestJoined.AssignedIP)
	}

	time.Sleep(150 * time.Millisecond)

	// 4. Guest -> Host encrypted packet over WireGuard + UDP Relay.
	msgToHost := []byte("hello host over wireguard relay!")
	pktToHost := buildIPv4UDPPacket("10.10.0.2", "10.10.0.1", 50000, 62900, msgToHost)
	if err := guestTUN.InjectOutbound(pktToHost); err != nil {
		t.Fatalf("inject guest->host packet: %v", err)
	}

	gotOnHost, err := hostTUN.ReadInbound(ctx)
	if err != nil {
		t.Fatalf("host failed to receive decrypted packet: %v", err)
	}
	if !bytes.Equal(gotOnHost, pktToHost) {
		t.Fatalf("host received packet mismatch:\ngot:  %x\nwant: %x", gotOnHost, pktToHost)
	}

	// 5. Host -> Guest encrypted reply packet over WireGuard + UDP Relay.
	msgToGuest := []byte("welcome to civ6 lan room!")
	pktToGuest := buildIPv4UDPPacket("10.10.0.1", "10.10.0.2", 62900, 50000, msgToGuest)
	if err := hostTUN.InjectOutbound(pktToGuest); err != nil {
		t.Fatalf("inject host->guest packet: %v", err)
	}

	gotOnGuest, err := guestTUN.ReadInbound(ctx)
	if err != nil {
		t.Fatalf("guest failed to receive decrypted packet: %v", err)
	}
	if !bytes.Equal(gotOnGuest, pktToGuest) {
		t.Fatalf("guest received packet mismatch:\ngot:  %x\nwant: %x", gotOnGuest, pktToGuest)
	}

	if srv.RelayForwardedPackets() == 0 {
		t.Fatalf("expected relay server to forward packets in relay-only mode")
	}

	cancel()
}

func TestPhase2DirectPunchZeroRelayAndFallback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. Start real signaling + UDP relay/echo server.
	srvCfg := server.DefaultConfig()
	srvCfg.HTTPAddr = "127.0.0.1:0"
	srvCfg.UDPAddr = "127.0.0.1:0"
	srvCfg.GroupSecret = "phase2-secret"

	srv := server.New(srvCfg)
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatalf("start server: %v", err)
	}

	wsURL := (&url.URL{Scheme: "ws", Host: httpAddr, Path: "/ws"}).String()

	// 2. Start Host Agent (direct punch enabled by default).
	hostTUN := tunnel.NewMemoryTUN("host-p2", 1280)
	defer hostTUN.Close()

	hostReady := make(chan protocol.RoomJoinedResponse, 1)
	hostDirect := make(chan netstack.PathChangeEvent, 4)
	var hostBind *netstack.MagicBind

	hostCfg := agent.DefaultConfig()
	hostCfg.ServerURL = wsURL
	hostCfg.GroupSecret = "phase2-secret"
	hostCfg.RoomCode = "p2-direct"
	hostCfg.Role = protocol.RoleHost
	hostCfg.PlayerName = "Alice"
	hostCfg.AdapterName = "host-p2"

	go func() {
		a := agent.New(hostCfg,
			agent.WithCustomTUN(hostTUN),
			agent.WithBindObserver(func(b *netstack.MagicBind) { hostBind = b }),
			agent.WithOnReady(func(resp protocol.RoomJoinedResponse) { hostReady <- resp }),
			agent.WithOnPathChange(func(evt netstack.PathChangeEvent) {
				if evt.NewKind.IsDirect() {
					hostDirect <- evt
				}
			}),
		)
		_ = a.Run(ctx)
	}()

	hostJoined := <-hostReady

	// 3. Start Guest Agent (direct punch enabled by default).
	guestTUN := tunnel.NewMemoryTUN("guest-p2", 1280)
	defer guestTUN.Close()

	guestReady := make(chan protocol.RoomJoinedResponse, 1)
	guestDirect := make(chan netstack.PathChangeEvent, 4)
	var guestBind *netstack.MagicBind

	guestCfg := agent.DefaultConfig()
	guestCfg.ServerURL = wsURL
	guestCfg.GroupSecret = "phase2-secret"
	guestCfg.RoomCode = "p2-direct"
	guestCfg.Role = protocol.RoleGuest
	guestCfg.PlayerName = "Bob"
	guestCfg.AdapterName = "guest-p2"

	go func() {
		a := agent.New(guestCfg,
			agent.WithCustomTUN(guestTUN),
			agent.WithBindObserver(func(b *netstack.MagicBind) { guestBind = b }),
			agent.WithOnReady(func(resp protocol.RoomJoinedResponse) { guestReady <- resp }),
			agent.WithOnPathChange(func(evt netstack.PathChangeEvent) {
				if evt.NewKind.IsDirect() {
					guestDirect <- evt
				}
			}),
		)
		_ = a.Run(ctx)
	}()

	guestJoined := <-guestReady

	// 4. Wait for BOTH sides to upgrade to a direct P2P path via simultaneous punch.
	select {
	case evt := <-hostDirect:
		t.Logf("host upgraded to direct path: %s (%s rtt=%s)", evt.NewKind, evt.Addr, evt.RTT)
	case <-ctx.Done():
		t.Fatalf("timeout waiting for host to upgrade to direct path")
	}
	select {
	case evt := <-guestDirect:
		t.Logf("guest upgraded to direct path: %s (%s rtt=%s)", evt.NewKind, evt.Addr, evt.RTT)
	case <-ctx.Done():
		t.Fatalf("timeout waiting for guest to upgrade to direct path")
	}

	// Let initial WireGuard handshake settle, then snapshot relay packet counter.
	warmup := buildIPv4UDPPacket("10.10.0.2", "10.10.0.1", 51000, 62900, []byte("warmup"))
	if err := guestTUN.InjectOutbound(warmup); err != nil {
		t.Fatalf("inject warmup: %v", err)
	}
	if _, err := hostTUN.ReadInbound(ctx); err != nil {
		t.Fatalf("host warmup read failed: %v", err)
	}

	relayBefore := srv.RelayForwardedPackets()

	// 5. Exchange multiple bidirectional encrypted packets and verify ZERO relay traffic!
	for i := 0; i < 3; i++ {
		toHost := buildIPv4UDPPacket("10.10.0.2", "10.10.0.1", 51001, 62900, []byte("direct-to-host"))
		if err := guestTUN.InjectOutbound(toHost); err != nil {
			t.Fatalf("inject direct to host: %v", err)
		}
		got, err := hostTUN.ReadInbound(ctx)
		if err != nil {
			t.Fatalf("read direct on host: %v", err)
		}
		if !bytes.Equal(got, toHost) {
			t.Fatalf("direct packet mismatch on host")
		}

		toGuest := buildIPv4UDPPacket("10.10.0.1", "10.10.0.2", 62900, 51001, []byte("direct-to-guest"))
		if err := hostTUN.InjectOutbound(toGuest); err != nil {
			t.Fatalf("inject direct to guest: %v", err)
		}
		got, err = guestTUN.ReadInbound(ctx)
		if err != nil {
			t.Fatalf("read direct on guest: %v", err)
		}
		if !bytes.Equal(got, toGuest) {
			t.Fatalf("direct packet mismatch on guest")
		}
	}

	relayAfterDirect := srv.RelayForwardedPackets()
	if relayAfterDirect != relayBefore {
		t.Fatalf("expected 0 relayed packets during direct P2P traffic, delta=%d", relayAfterDirect-relayBefore)
	}

	// 6. Simulate direct path drop on both peers -> seamless fallback to VPS Relay without breaking tunnel!
	hostBind.SetDisableDirectPunch(true)
	guestBind.SetDisableDirectPunch(true)
	hostBind.InvalidatePeerDirect(guestJoined.PeerID)
	guestBind.InvalidatePeerDirect(hostJoined.PeerID)

	fallbackPkt := buildIPv4UDPPacket("10.10.0.2", "10.10.0.1", 51002, 62900, []byte("fallback-over-relay"))
	if err := guestTUN.InjectOutbound(fallbackPkt); err != nil {
		t.Fatalf("inject fallback packet: %v", err)
	}
	gotFallback, err := hostTUN.ReadInbound(ctx)
	if err != nil {
		t.Fatalf("host failed to receive fallback packet over relay: %v", err)
	}
	if !bytes.Equal(gotFallback, fallbackPkt) {
		t.Fatalf("fallback packet mismatch")
	}
	if srv.RelayForwardedPackets() <= relayAfterDirect {
		t.Fatalf("expected relay forwarded counter to increase after direct fallback")
	}

	cancel()
}
