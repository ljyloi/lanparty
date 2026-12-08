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
