package server

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestStartRejectsNonLoopbackWithoutTLS(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cfg := DefaultConfig()
	cfg.HTTPAddr = "0.0.0.0:0"
	cfg.UDPAddr = "127.0.0.1:0"

	if _, _, _, err := New(cfg).Start(ctx); err == nil || !strings.Contains(err.Error(), "requires TLS") {
		t.Fatalf("Start without TLS returned %v, want TLS requirement error", err)
	}
}

func TestHTTPListRoomsRequiresGroupSecret(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"
	cfg.GroupSecret = "party-secret"

	srv := New(cfg)
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatalf("server start failed: %v", err)
	}
	if _, _, err := srv.lobby.Join(protocol.JoinRoomRequest{
		RoomCode:    "civ8848",
		GroupSecret: "party-secret",
		Role:        protocol.RoleHost,
		PlayerName:  "Alice",
		Game:        "Civilization VI",
		WGPubKey:    "host-pubkey",
	}); err != nil {
		t.Fatalf("host join failed: %v", err)
	}

	getRooms := func(secret string) *http.Response {
		req, err := http.NewRequest(http.MethodGet, "http://"+httpAddr+"/api/rooms", nil)
		if err != nil {
			t.Fatalf("build request: %v", err)
		}
		if secret != "" {
			req.Header.Set(protocol.GroupSecretHeader, secret)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("GET /api/rooms: %v", err)
		}
		return resp
	}

	for _, secret := range []string{"", "wrong-secret"} {
		resp := getRooms(secret)
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("secret %q: status = %d, want 401", secret, resp.StatusCode)
		}
	}

	resp := getRooms("party-secret")
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	var rooms []protocol.RoomSummary
	if err := json.NewDecoder(resp.Body).Decode(&rooms); err != nil {
		t.Fatalf("decode rooms: %v", err)
	}
	if len(rooms) != 1 || rooms[0].RoomCode != "civ8848" || rooms[0].HostName != "Alice" || rooms[0].PlayerCount != 1 {
		t.Fatalf("unexpected rooms: %+v", rooms)
	}
}

func TestHTTPStatsRequiresGroupSecret(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"
	cfg.GroupSecret = "stats-secret"

	srv := New(cfg)
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatalf("server start failed: %v", err)
	}
	if _, _, err := srv.lobby.Join(protocol.JoinRoomRequest{
		RoomCode:    "stats-room",
		GroupSecret: "stats-secret",
		Role:        protocol.RoleHost,
		PlayerName:  "Alice",
		WGPubKey:    "host-pk",
	}); err != nil {
		t.Fatalf("join failed: %v", err)
	}

	reqNoAuth, _ := http.NewRequest(http.MethodGet, "http://"+httpAddr+"/api/stats", nil)
	respNoAuth, err := http.DefaultClient.Do(reqNoAuth)
	if err != nil {
		t.Fatal(err)
	}
	respNoAuth.Body.Close()
	if respNoAuth.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated /api/stats status = %d, want 401", respNoAuth.StatusCode)
	}

	req, _ := http.NewRequest(http.MethodGet, "http://"+httpAddr+"/api/stats", nil)
	req.Header.Set(protocol.GroupSecretHeader, "stats-secret")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/api/stats status = %d, want 200", resp.StatusCode)
	}
	var body map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode stats: %v", err)
	}
	if body["active_rooms"] != float64(1) || body["active_players"] != float64(1) {
		t.Fatalf("unexpected stats body: %+v", body)
	}
	if _, ok := body["event_bus"].(map[string]any); !ok {
		t.Fatalf("expected event_bus object in stats body, got %+v", body["event_bus"])
	}
}
