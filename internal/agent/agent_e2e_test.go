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

	// 2. Start Host Agent (10.10.0.1) with in-memory TUN.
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

	// 3. Start Guest Agent (10.10.0.2) with in-memory TUN.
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

	// Give Host a brief moment to process peer_sync from signaling before sending first packet.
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

	// Clean shutdown.
	cancel()
}
