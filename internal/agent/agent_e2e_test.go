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
	"github.com/ljyloi/lanparty/internal/agent/signaling"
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
					select {
					case hostDirect <- evt:
					default:
					}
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
					select {
					case guestDirect <- evt:
					default:
					}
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

func TestPhase3BroadcastAndHostL3Forwarding(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. Start signaling + UDP relay server.
	srvCfg := server.DefaultConfig()
	srvCfg.HTTPAddr = "127.0.0.1:0"
	srvCfg.UDPAddr = "127.0.0.1:0"
	srvCfg.GroupSecret = "phase3-secret"

	srv := server.New(srvCfg)
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatalf("start server: %v", err)
	}
	wsURL := (&url.URL{Scheme: "ws", Host: httpAddr, Path: "/ws"}).String()

	// Helper to launch an Agent backed by MemoryTUN and wait until ready.
	startNode := func(role protocol.Role, name string) (*tunnel.MemoryTUN, protocol.RoomJoinedResponse) {
		memTUN := tunnel.NewMemoryTUN("tun-"+name, 1280)
		t.Cleanup(func() { _ = memTUN.Close() })

		readyCh := make(chan protocol.RoomJoinedResponse, 1)
		errCh := make(chan error, 1)

		cfg := agent.DefaultConfig()
		cfg.ServerURL = wsURL
		cfg.GroupSecret = "phase3-secret"
		cfg.RoomCode = "civ6-party"
		cfg.Role = role
		cfg.PlayerName = name
		cfg.Game = "Civilization VI"
		cfg.AdapterName = "tun-" + name

		go func() {
			a := agent.New(cfg,
				agent.WithCustomTUN(memTUN),
				agent.WithOnReady(func(resp protocol.RoomJoinedResponse) { readyCh <- resp }),
			)
			errCh <- a.Run(ctx)
		}()

		select {
		case resp := <-readyCh:
			return memTUN, resp
		case err := <-errCh:
			t.Fatalf("%s exited early: %v", name, err)
		case <-ctx.Done():
			t.Fatalf("timeout waiting for %s ready", name)
		}
		return nil, protocol.RoomJoinedResponse{}
	}

	// 2. Spin up 1 Host (10.10.0.1) + 2 Guests: Bob (10.10.0.2) and Charlie (10.10.0.3).
	hostTUN, hostJoined := startNode(protocol.RoleHost, "Alice")
	bobTUN, bobJoined := startNode(protocol.RoleGuest, "Bob")
	charlieTUN, charlieJoined := startNode(protocol.RoleGuest, "Charlie")

	if hostJoined.AssignedIP != "10.10.0.1" || bobJoined.AssignedIP != "10.10.0.2" || charlieJoined.AssignedIP != "10.10.0.3" {
		t.Fatalf("unexpected IPs: host=%s bob=%s charlie=%s",
			hostJoined.AssignedIP, bobJoined.AssignedIP, charlieJoined.AssignedIP)
	}

	// Allow peer_sync & simultaneous punch to settle between Host and both Guests.
	time.Sleep(200 * time.Millisecond)

	// 3. Civilization VI limited broadcast (255.255.255.255:62900) from Host -> both Guests.
	civPayload := []byte("CIV6_ROOM:FridayNight:62900")
	civBroadcast := buildIPv4UDPPacket("10.10.0.1", "255.255.255.255", 62900, 62900, civPayload)
	if err := hostTUN.InjectOutbound(civBroadcast); err != nil {
		t.Fatalf("inject Civ VI broadcast: %v", err)
	}

	for _, guest := range []struct {
		name string
		tun  *tunnel.MemoryTUN
	}{{"Bob", bobTUN}, {"Charlie", charlieTUN}} {
		got, err := guest.tun.ReadInbound(ctx)
		if err != nil {
			t.Fatalf("%s failed to receive Civ VI broadcast: %v", guest.name, err)
		}
		if !net.IP(got[12:16]).Equal(net.ParseIP("10.10.0.1").To4()) ||
			!net.IP(got[16:20]).Equal(net.IPv4bcast) {
			t.Fatalf("%s got wrong Civ VI broadcast endpoints: %v -> %v",
				guest.name, net.IP(got[12:16]), net.IP(got[16:20]))
		}
		if !bytes.Equal(got[28:], civPayload) {
			t.Fatalf("%s got wrong Civ VI payload: %q", guest.name, got[28:])
		}
	}

	// 4. Minecraft LAN discovery multicast (224.0.2.60:4445) from Host -> both Guests.
	mcPayload := []byte("[MOTD]LANParty Survival[/MOTD][AD]25565[/AD]")
	mcMulticast := buildIPv4UDPPacket("10.10.0.1", "224.0.2.60", 4445, 4445, mcPayload)
	if err := hostTUN.InjectOutbound(mcMulticast); err != nil {
		t.Fatalf("inject Minecraft multicast: %v", err)
	}

	for _, guest := range []struct {
		name string
		tun  *tunnel.MemoryTUN
	}{{"Bob", bobTUN}, {"Charlie", charlieTUN}} {
		got, err := guest.tun.ReadInbound(ctx)
		if err != nil {
			t.Fatalf("%s failed to receive Minecraft multicast: %v", guest.name, err)
		}
		if !net.IP(got[12:16]).Equal(net.ParseIP("10.10.0.1").To4()) ||
			!net.IP(got[16:20]).Equal(net.ParseIP("224.0.2.60").To4()) {
			t.Fatalf("%s got wrong Minecraft multicast endpoints: %v -> %v",
				guest.name, net.IP(got[12:16]), net.IP(got[16:20]))
		}
		if !bytes.Equal(got[28:], mcPayload) {
			t.Fatalf("%s got wrong Minecraft payload: %q", guest.name, got[28:])
		}
	}

	// 5. Guest-to-Guest player sync via Host Hub user-space L3 forwarding:
	//    Bob (10.10.0.2) -> Host Hub -> Charlie (10.10.0.3), and reverse Charlie -> Bob.
	bobToCharliePayload := []byte("civ6-turn-sync-bob-to-charlie")
	bobToCharlie := buildIPv4UDPPacket("10.10.0.2", "10.10.0.3", 52000, 52001, bobToCharliePayload)
	if err := bobTUN.InjectOutbound(bobToCharlie); err != nil {
		t.Fatalf("inject Bob->Charlie packet: %v", err)
	}

	gotOnCharlie, err := charlieTUN.ReadInbound(ctx)
	if err != nil {
		t.Fatalf("Charlie failed to receive L3-forwarded packet from Bob: %v", err)
	}
	if !net.IP(gotOnCharlie[12:16]).Equal(net.ParseIP("10.10.0.2").To4()) ||
		!net.IP(gotOnCharlie[16:20]).Equal(net.ParseIP("10.10.0.3").To4()) {
		t.Fatalf("Charlie got wrong endpoints: %v -> %v", net.IP(gotOnCharlie[12:16]), net.IP(gotOnCharlie[16:20]))
	}
	if gotOnCharlie[8] != 63 {
		t.Fatalf("expected TTL decremented to 63 by Host L3 forwarder, got %d", gotOnCharlie[8])
	}
	if !bytes.Equal(gotOnCharlie[28:], bobToCharliePayload) {
		t.Fatalf("Charlie payload mismatch: %q", gotOnCharlie[28:])
	}

	charlieToBobPayload := []byte("civ6-turn-sync-charlie-to-bob")
	charlieToBob := buildIPv4UDPPacket("10.10.0.3", "10.10.0.2", 52001, 52000, charlieToBobPayload)
	if err := charlieTUN.InjectOutbound(charlieToBob); err != nil {
		t.Fatalf("inject Charlie->Bob packet: %v", err)
	}

	gotOnBob, err := bobTUN.ReadInbound(ctx)
	if err != nil {
		t.Fatalf("Bob failed to receive L3-forwarded packet from Charlie: %v", err)
	}
	if !net.IP(gotOnBob[12:16]).Equal(net.ParseIP("10.10.0.3").To4()) ||
		!net.IP(gotOnBob[16:20]).Equal(net.ParseIP("10.10.0.2").To4()) ||
		gotOnBob[8] != 63 ||
		!bytes.Equal(gotOnBob[28:], charlieToBobPayload) {
		t.Fatalf("Bob got unexpected L3-forwarded packet")
	}

	// Host OS TUN should NOT receive Guest-to-Guest transit traffic.
	hostLeakCtx, hostLeakCancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer hostLeakCancel()
	if leaked, err := hostTUN.ReadInbound(hostLeakCtx); err == nil {
		t.Fatalf("unexpected packet leaked to Host OS TUN: %v -> %v", net.IP(leaked[12:16]), net.IP(leaked[16:20]))
	}

	cancel()
}

func TestAgentReconnectKeepsWireGuardTunnelAlive(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	srvCfg := server.DefaultConfig()
	srvCfg.HTTPAddr = "127.0.0.1:0"
	srvCfg.UDPAddr = "127.0.0.1:0"
	srvCfg.GroupSecret = "reconnect-secret"
	srvCfg.ReconnectGrace = 3 * time.Second

	srv := server.New(srvCfg)
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatalf("start server: %v", err)
	}
	wsURL := (&url.URL{Scheme: "ws", Host: httpAddr, Path: "/ws"}).String()

	hostTUN := tunnel.NewMemoryTUN("host-reconn", 1280)
	defer hostTUN.Close()
	hostReady := make(chan protocol.RoomJoinedResponse, 1)
	hostSigCh := make(chan *signaling.Client, 4)
	hostReconnected := make(chan agent.SignalingState, 4)

	hostCfg := agent.DefaultConfig()
	hostCfg.ServerURL = wsURL
	hostCfg.GroupSecret = "reconnect-secret"
	hostCfg.RoomCode = "reconn-8848"
	hostCfg.Role = protocol.RoleHost
	hostCfg.PlayerName = "Alice"
	hostCfg.AdapterName = "host-reconn"
	hostCfg.DisableDirect = true

	hostErr := make(chan error, 1)
	go func() {
		a := agent.New(hostCfg,
			agent.WithCustomTUN(hostTUN),
			agent.WithReconnectBackoff(40*time.Millisecond, 100*time.Millisecond),
			agent.WithOnReady(func(resp protocol.RoomJoinedResponse) { hostReady <- resp }),
			agent.WithSignalingObserver(func(c *signaling.Client) {
				select {
				case hostSigCh <- c:
				default:
				}
			}),
			agent.WithOnSignalingState(func(st agent.SignalingState) {
				if st.Connected && st.Attempt > 0 {
					select {
					case hostReconnected <- st:
					default:
					}
				}
			}),
		)
		hostErr <- a.Run(ctx)
	}()

	select {
	case <-hostReady:
	case err := <-hostErr:
		t.Fatalf("host exited early: %v", err)
	case <-ctx.Done():
		t.Fatalf("timeout waiting for host ready")
	}
	hostSig1 := <-hostSigCh

	guestTUN := tunnel.NewMemoryTUN("guest-reconn", 1280)
	defer guestTUN.Close()
	guestReady := make(chan protocol.RoomJoinedResponse, 1)
	guestSigCh := make(chan *signaling.Client, 4)
	guestReconnected := make(chan agent.SignalingState, 4)
	guestRosterCh := make(chan []protocol.RoomMember, 8)

	guestCfg := agent.DefaultConfig()
	guestCfg.ServerURL = wsURL
	guestCfg.GroupSecret = "reconnect-secret"
	guestCfg.RoomCode = "reconn-8848"
	guestCfg.Role = protocol.RoleGuest
	guestCfg.PlayerName = "Bob"
	guestCfg.AdapterName = "guest-reconn"
	guestCfg.DisableDirect = true

	guestErr := make(chan error, 1)
	go func() {
		a := agent.New(guestCfg,
			agent.WithCustomTUN(guestTUN),
			agent.WithReconnectBackoff(40*time.Millisecond, 100*time.Millisecond),
			agent.WithOnReady(func(resp protocol.RoomJoinedResponse) { guestReady <- resp }),
			agent.WithSignalingObserver(func(c *signaling.Client) {
				select {
				case guestSigCh <- c:
				default:
				}
			}),
			agent.WithOnRosterChange(func(members []protocol.RoomMember) {
				select {
				case guestRosterCh <- members:
				default:
				}
			}),
			agent.WithOnSignalingState(func(st agent.SignalingState) {
				if st.Connected && st.Attempt > 0 {
					select {
					case guestReconnected <- st:
					default:
					}
				}
			}),
		)
		guestErr <- a.Run(ctx)
	}()

	select {
	case resp := <-guestReady:
		if len(resp.Members) != 2 {
			t.Fatalf("expected 2 members on guest join, got %+v", resp.Members)
		}
	case err := <-guestErr:
		t.Fatalf("guest exited early: %v", err)
	case <-ctx.Done():
		t.Fatalf("timeout waiting for guest ready")
	}
	guestSig1 := <-guestSigCh

	// Verify initial tunnel traffic works before dropping signaling.
	initial := buildIPv4UDPPacket("10.10.0.2", "10.10.0.1", 50010, 62900, []byte("before-drop"))
	if err := guestTUN.InjectOutbound(initial); err != nil {
		t.Fatalf("inject initial: %v", err)
	}
	if got, err := hostTUN.ReadInbound(ctx); err != nil || !bytes.Equal(got, initial) {
		t.Fatalf("initial packet failed: err=%v", err)
	}

	// 1. Force-close Host's signaling WebSocket abruptly (simulating host network blip).
	_ = hostSig1.Close()

	// Tunnel traffic MUST continue flowing uninterrupted during host's signaling reconnect!
	duringBlip := buildIPv4UDPPacket("10.10.0.2", "10.10.0.1", 50011, 62900, []byte("during-host-ws-blip"))
	if err := guestTUN.InjectOutbound(duringBlip); err != nil {
		t.Fatalf("inject during blip: %v", err)
	}
	if got, err := hostTUN.ReadInbound(ctx); err != nil || !bytes.Equal(got, duringBlip) {
		t.Fatalf("packet during host signaling drop failed: err=%v", err)
	}

	// Wait for Host to automatically reconnect and reclaim its session.
	select {
	case <-hostReconnected:
	case err := <-hostErr:
		t.Fatalf("host exited instead of reconnecting: %v", err)
	case <-ctx.Done():
		t.Fatalf("timeout waiting for host signaling reconnect")
	}

	// 2. Force-close Guest's signaling WebSocket abruptly and verify automatic reconnect + traffic.
	_ = guestSig1.Close()
	select {
	case <-guestReconnected:
	case err := <-guestErr:
		t.Fatalf("guest exited instead of reconnecting: %v", err)
	case <-ctx.Done():
		t.Fatalf("timeout waiting for guest signaling reconnect")
	}

	afterReconnect := buildIPv4UDPPacket("10.10.0.1", "10.10.0.2", 62900, 50011, []byte("after-both-reconnected"))
	if err := hostTUN.InjectOutbound(afterReconnect); err != nil {
		t.Fatalf("inject after reconnect: %v", err)
	}
	if got, err := guestTUN.ReadInbound(ctx); err != nil || !bytes.Equal(got, afterReconnect) {
		t.Fatalf("packet after reconnect failed: err=%v", err)
	}

	cancel()
}

func TestInTunnelVirtualLANPingAndTelemetry(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	srvCfg := server.DefaultConfig()
	srvCfg.HTTPAddr = "127.0.0.1:0"
	srvCfg.UDPAddr = "127.0.0.1:0"
	srvCfg.GroupSecret = "ping-secret"

	srv := server.New(srvCfg)
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatalf("start server: %v", err)
	}
	wsURL := (&url.URL{Scheme: "ws", Host: httpAddr, Path: "/ws"}).String()

	startPeer := func(role protocol.Role, name string) (protocol.RoomJoinedResponse, *netstack.MagicBind, tunnel.Engine, func()) {
		mem := tunnel.NewMemoryTUN(name, 1280)
		readyCh := make(chan protocol.RoomJoinedResponse, 1)
		bindCh := make(chan *netstack.MagicBind, 1)
		engCh := make(chan tunnel.Engine, 1)
		errCh := make(chan error, 1)

		cfg := agent.DefaultConfig()
		cfg.ServerURL = wsURL
		cfg.GroupSecret = "ping-secret"
		cfg.RoomCode = "ping-8848"
		cfg.Role = role
		cfg.PlayerName = name
		cfg.AdapterName = name

		go func() {
			a := agent.New(cfg,
				agent.WithCustomTUN(mem),
				agent.WithOnReady(func(r protocol.RoomJoinedResponse) { readyCh <- r }),
				agent.WithBindObserver(func(b *netstack.MagicBind) { bindCh <- b }),
				agent.WithEngineObserver(func(e tunnel.Engine) { engCh <- e }),
			)
			errCh <- a.Run(ctx)
		}()

		select {
		case resp := <-readyCh:
			return resp, <-bindCh, <-engCh, func() { _ = mem.Close() }
		case err := <-errCh:
			t.Fatalf("%s exited early: %v", name, err)
			return protocol.RoomJoinedResponse{}, nil, nil, func() {}
		case <-ctx.Done():
			t.Fatalf("timeout waiting for %s ready", name)
			return protocol.RoomJoinedResponse{}, nil, nil, func() {}
		}
	}

	hostResp, hostBind, _, closeHost := startPeer(protocol.RoleHost, "Alice")
	defer closeHost()
	_, guestABind, guestAEng, closeA := startPeer(protocol.RoleGuest, "Bob")
	defer closeA()
	guestBResp, _, guestBEng, closeB := startPeer(protocol.RoleGuest, "Charlie")
	defer closeB()

	// Warm up both WireGuard Noise handshakes (Guest A <-> Host and Guest B <-> Host)
	// before asserting 0% packet loss on the multi-packet ping probes.
	waitPingReady := func(eng tunnel.Engine, targetIP string) {
		deadline := time.Now().Add(6 * time.Second)
		for time.Now().Before(deadline) {
			res, err := eng.PingVirtualIP(ctx, targetIP, 1, 800*time.Millisecond)
			if err == nil && res.Received == 1 {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Fatalf("timeout warming up encrypted tunnel to %s", targetIP)
	}
	waitPingReady(guestAEng, hostResp.AssignedIP)
	waitPingReady(guestBEng, hostResp.AssignedIP)
	waitPingReady(guestAEng, guestBResp.AssignedIP)

	// 1. Guest A pings Host (10.10.0.1) directly through the encrypted WireGuard tunnel.
	hostPing, err := guestAEng.PingVirtualIP(ctx, hostResp.AssignedIP, 3, 2*time.Second)
	if err != nil {
		t.Fatalf("guestA ping host failed: %v", err)
	}
	if hostPing.Sent != 3 || hostPing.Received != 3 || hostPing.LossPct != 0 {
		t.Fatalf("unexpected guest->host ping result: %+v", hostPing)
	}

	// 2. Guest A pings Guest B (10.10.0.3) through Host user-space L3 forwarding!
	peerPing, err := guestAEng.PingVirtualIP(ctx, guestBResp.AssignedIP, 3, 2*time.Second)
	if err != nil {
		t.Fatalf("guestA ping guestB failed: %v", err)
	}
	if peerPing.Sent != 3 || peerPing.Received != 3 || peerPing.LossPct != 0 {
		t.Fatalf("unexpected guest->guest L3 ping result: %+v", peerPing)
	}

	// 3. Verify MagicBind recorded non-zero TX/RX WireGuard byte and packet counters.
	gStats := guestABind.AllPeerStats()
	st, ok := gStats[hostResp.PeerID]
	if !ok || st.TxBytes == 0 || st.RxBytes == 0 || st.TxPackets == 0 || st.RxPackets == 0 {
		t.Fatalf("expected non-zero guest->host traffic stats, got %+v", gStats)
	}
	hStats := hostBind.AllPeerStats()
	if len(hStats) < 2 {
		t.Fatalf("expected host traffic stats for both guests, got %+v", hStats)
	}

	cancel()
}
