package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/netip"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/ljyloi/lanparty/internal/agent/netstack"
	"github.com/ljyloi/lanparty/internal/server"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestConnectConfigDefaultsAndValidation(t *testing.T) {
	cfg, err := connectConfig(ConnectRequest{RoomCode: "8848", Role: "guest"})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Role != protocol.RoleGuest || cfg.PlayerName != "Player" || cfg.ServerURL == "" {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}

	if _, err := connectConfig(ConnectRequest{Role: "guest"}); err == nil {
		t.Fatal("empty room code accepted")
	}
	if _, err := connectConfig(ConnectRequest{RoomCode: "8848", Role: "owner"}); err == nil {
		t.Fatal("invalid role accepted")
	}
	if _, err := connectConfig(ConnectRequest{RoomCode: "8848", Role: "host", GamePort: 65536}); err == nil {
		t.Fatal("invalid game port accepted")
	}
}

func TestGenerateRoomCode(t *testing.T) {
	for i := 0; i < 20; i++ {
		code, err := NewApp().GenerateRoomCode()
		if err != nil {
			t.Fatal(err)
		}
		if len(code) != 4 || code < "1000" || code > "9999" {
			t.Fatalf("invalid room code %q", code)
		}
	}
}

func TestGUIListRoomsAndCheckNetwork(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	serverCfg := server.DefaultConfig()
	serverCfg.HTTPAddr = "127.0.0.1:0"
	serverCfg.UDPAddr = "0.0.0.0:0"
	httpAddr, _, _, err := server.New(serverCfg).Start(ctx)
	if err != nil {
		t.Fatal(err)
	}
	serverURL := (&url.URL{Scheme: "ws", Host: httpAddr, Path: "/ws"}).String()

	app := NewApp()
	rooms, err := app.ListRooms(serverURL, "")
	if err != nil {
		t.Fatal(err)
	}
	if rooms == nil || len(rooms) != 0 {
		t.Fatalf("unexpected rooms: %+v", rooms)
	}

	network, err := app.CheckNetwork(serverURL, "")
	if err != nil {
		t.Fatal(err)
	}
	if network.IPv4.Error != "" || !network.IPv4.Reachable || network.Preference == "" {
		t.Fatalf("unexpected network result: %+v", network)
	}

	connRes := app.ConnectSignaling(serverURL, "", "")
	if !connRes.Connected || connRes.Error != "" || connRes.RoomsError != "" {
		t.Fatalf("unexpected ConnectSignaling result: %+v", connRes)
	}
	if connRes.Network == nil || !connRes.Network.IPv4.Reachable {
		t.Fatalf("expected ConnectSignaling to include reachable network diagnostics: %+v", connRes.Network)
	}
	if app.Status().Running {
		t.Fatal("ConnectSignaling should not start the TUN agent before entering a room")
	}
}

func TestMeasurementResult(t *testing.T) {
	m := measurementResult(netstack.UDPMeasurement{
		Local:    netip.MustParseAddrPort("[2001:db8::10]:5000"),
		Observed: netip.MustParseAddrPort("192.0.2.8:5000"),
		RTT:      25 * time.Millisecond,
	})
	if !m.Reachable || m.Result != "经 IPv6 转换到 IPv4" || m.RTTms != 25 {
		t.Fatalf("unexpected translated measurement: %+v", m)
	}

	failed := measurementResult(netstack.UDPMeasurement{Err: errors.New("timeout")})
	if failed.Reachable || failed.Error != "timeout" {
		t.Fatalf("unexpected failed measurement: %+v", failed)
	}
}

func TestBuildMemberViewsAndPreflight(t *testing.T) {
	roster := []protocol.RoomMember{
		{PeerID: 1, PlayerName: "Alice", Role: protocol.RoleHost, VirtualIP: "10.10.0.1", Online: true, HasIPv6: true, HasIPv4: true, NATType: protocol.NATPublic},
		{PeerID: 2, PlayerName: "Bob", Role: protocol.RoleGuest, VirtualIP: "10.10.0.2", Online: true, HasIPv4: true, NATType: protocol.NATSymmetricSeq, PortStride: 2},
		{PeerID: 3, PlayerName: "Charlie", Role: protocol.RoleGuest, VirtualIP: "10.10.0.3", Online: false, HasIPv4: true, NATType: protocol.NATSymmetricRand},
	}
	paths := map[uint64]netstack.Candidate{
		1: {Kind: netstack.PathIPv6Direct, RTT: 12500 * time.Microsecond, Jitter: 1500 * time.Microsecond},
	}
	strategies := map[uint64]protocol.PunchStrategy{
		1: protocol.PunchAntiDiagDown,
	}
	stats := map[uint64]netstack.PeerStats{
		1: {TxBytes: 4096, RxBytes: 8192, DirectTxPackets: 9, RelayTxPackets: 1, DirectRxPackets: 10},
	}
	rates := map[uint64][2]float64{
		1: {1200, 3400},
	}

	guestViews := buildMemberViews(roster, 2, protocol.RoleGuest, paths, strategies, stats, rates)
	if len(guestViews) != 3 {
		t.Fatalf("got %d views, want 3", len(guestViews))
	}
	if guestViews[0].PathKind != "IPv6 直连" || guestViews[0].PathTier != "v6" || !guestViews[0].HasRTT || guestViews[0].RTTms != 12.5 || !guestViews[0].HasJitter || guestViews[0].JitterMs != 1.5 {
		t.Fatalf("unexpected host view from guest: %+v", guestViews[0])
	}
	if guestViews[0].TxBytes != 4096 || guestViews[0].RxBytes != 8192 || guestViews[0].TxBps != 1200 || guestViews[0].RxBps != 3400 || guestViews[0].DirectPct != 95 {
		t.Fatalf("unexpected host traffic telemetry: %+v", guestViews[0])
	}
	if guestViews[0].NetworkLabel != "IPv6 · 公网 IPv4" || guestViews[0].NetworkTier != "public" || guestViews[0].PunchStrategy != "反对角" {
		t.Fatalf("unexpected host network profile: %+v", guestViews[0])
	}
	if !guestViews[1].IsSelf || guestViews[1].PathKind != "本机" || guestViews[1].PathTier != "self" || guestViews[1].NetworkLabel != "IPv4 · 对称 +2" || guestViews[1].NetworkTier != "warn" {
		t.Fatalf("unexpected self view: %+v", guestViews[1])
	}
	if guestViews[2].Online || guestViews[2].PathKind != "经房主转发" || guestViews[2].PathTier != "hub" || guestViews[2].NetworkLabel != "IPv4 · 随机对称" || guestViews[2].NetworkTier != "hard" {
		t.Fatalf("unexpected peer guest view: %+v", guestViews[2])
	}

	app := NewApp()
	code, err := protocol.EncodeInvite(protocol.InvitePayload{
		ServerURL: "wss://party.example.com/ws",
		RoomCode:  "8848",
		RoomPass:  "civ6",
		Game:      "Civilization VI",
	})
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := app.ParseInvite(code)
	if err != nil || parsed.RoomCode != "8848" || parsed.RoomPass != "civ6" {
		t.Fatalf("unexpected ParseInvite result: %+v err=%v", parsed, err)
	}

	pf := app.Preflight()
	if pf.Platform == "" || pf.Warnings == nil {
		t.Fatalf("unexpected preflight status: %+v", pf)
	}
}

func TestDynamicTopologyConfigAndMemberViews(t *testing.T) {
	cfg, err := connectConfig(ConnectRequest{RoomCode: "8848", Role: "host", Topology: "mesh"})
	if err != nil || cfg.Topology != protocol.TopologyMesh {
		t.Fatalf("mesh connectConfig = (%+v, %v)", cfg, err)
	}
	if _, err := connectConfig(ConnectRequest{RoomCode: "8848", Role: "host", Topology: "ring"}); err == nil {
		t.Fatal("invalid topology accepted")
	}

	roster := []protocol.RoomMember{
		{PeerID: 1, PlayerName: "Alice", Role: protocol.RoleHost, IsOwner: true, IsHub: false, VirtualIP: "10.10.0.1", Online: true},
		{PeerID: 2, PlayerName: "Bob", Role: protocol.RoleGuest, IsOwner: false, IsHub: true, VirtualIP: "10.10.0.2", Online: true},
		{PeerID: 3, PlayerName: "Carol", Role: protocol.RoleGuest, IsOwner: false, IsHub: false, VirtualIP: "10.10.0.3", Online: true},
	}

	// Decoupled Star(Owner=1, Hub=2) viewed by Alice (1):
	starViews := buildMemberViewsWithTopology(roster, 1, protocol.RoleHost, protocol.TopologyStar, 1, 2, map[uint64]netstack.Candidate{
		2: {Kind: netstack.PathLAN, RTT: 2 * time.Millisecond},
	}, nil, nil, nil)
	if !starViews[0].IsOwner || starViews[0].IsHub {
		t.Fatalf("expected Alice IsOwner=true IsHub=false, got %+v", starViews[0])
	}
	if starViews[1].IsOwner || !starViews[1].IsHub || starViews[1].PathKind != "LAN 直连" {
		t.Fatalf("expected Bob IsHub=true LAN direct, got %+v", starViews[1])
	}
	if starViews[2].PathKind != "经中心转发" || starViews[2].PathTier != "hub" {
		t.Fatalf("expected Carol path 经中心转发 from non-hub Alice, got %+v", starViews[2])
	}

	// Full Mesh viewed by Alice (1): no IsHub, Carol shows 协商中 (never 经中心转发/经房主转发).
	meshViews := buildMemberViewsWithTopology(roster, 1, protocol.RoleHost, protocol.TopologyMesh, 1, 0, nil, nil, nil, nil)
	if meshViews[1].IsHub || meshViews[2].PathKind != "协商中" {
		t.Fatalf("unexpected mesh views: %+v", meshViews)
	}

	// Verify stale roster IsOwner/IsHub flags do NOT create duplicate Owner/Hub badges
	// when authoritative ownerPeerID/hubPeerID have already moved to Carol (3).
	switchedViews := buildMemberViewsWithTopology(roster, 1, protocol.RoleGuest, protocol.TopologyStar, 3, 3, nil, nil, nil, nil)
	if switchedViews[0].IsOwner || switchedViews[1].IsHub || !switchedViews[2].IsOwner || !switchedViews[2].IsHub {
		t.Fatalf("stale roster flags leaked after topology/owner transition: %+v", switchedViews)
	}

	// Verify SessionStatus explicitly serializes is_hub:false (never omitted by omitempty).
	rawStatus, err := json.Marshal(SessionStatus{
		Running:      true,
		TopologyMode: "star",
		IsOwner:      true,
		IsHub:        false,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(rawStatus), `"is_hub":false`) {
		t.Fatalf("expected explicit is_hub:false in JSON, got %s", string(rawStatus))
	}

	app := NewApp()
	if err := app.SetRoomTopology("ring", ""); err == nil {
		t.Fatal("expected error for invalid mode")
	}
	if err := app.SetRoomTopology("star", "not-a-uint64"); err == nil {
		t.Fatal("expected error for invalid hubPeerID")
	}
	if err := app.TransferRoomOwner("0"); err == nil {
		t.Fatal("expected error for zero targetPeerID")
	}
}
