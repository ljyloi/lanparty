package main

import (
	"context"
	"errors"
	"net/netip"
	"net/url"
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
		1: {Kind: netstack.PathIPv6Direct, RTT: 12500 * time.Microsecond},
	}
	strategies := map[uint64]protocol.PunchStrategy{
		1: protocol.PunchAntiDiagDown,
	}

	guestViews := buildMemberViews(roster, 2, protocol.RoleGuest, paths, strategies)
	if len(guestViews) != 3 {
		t.Fatalf("got %d views, want 3", len(guestViews))
	}
	if guestViews[0].PathKind != "IPv6 直连" || guestViews[0].PathTier != "v6" || !guestViews[0].HasRTT || guestViews[0].RTTms != 12.5 {
		t.Fatalf("unexpected host view from guest: %+v", guestViews[0])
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

	pf := NewApp().Preflight()
	if pf.Platform == "" || pf.Warnings == nil {
		t.Fatalf("unexpected preflight status: %+v", pf)
	}
}
