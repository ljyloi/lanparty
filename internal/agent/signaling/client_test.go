package signaling

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/ljyloi/lanparty/internal/server"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestDialRejectsNonLoopbackPlaintext(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	if conn, err := Dial(ctx, "ws://192.0.2.1:8080/ws"); err == nil || !strings.Contains(err.Error(), "requires wss://") {
		if conn != nil {
			conn.Close()
		}
		t.Fatalf("Dial returned %v, want WSS requirement error", err)
	}
}

func TestClientListRooms(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	cfg := server.DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"
	cfg.GroupSecret = "party-secret"

	httpAddr, _, _, err := server.New(cfg).Start(ctx)
	if err != nil {
		t.Fatalf("server start failed: %v", err)
	}
	wsURL := (&url.URL{Scheme: "ws", Host: httpAddr, Path: "/ws"}).String()

	host, err := Dial(ctx, wsURL)
	if err != nil {
		t.Fatalf("host dial: %v", err)
	}
	defer host.Close()
	if _, err := host.JoinRoom(ctx, protocol.JoinRoomRequest{
		RoomCode:    "mc2024",
		GroupSecret: "party-secret",
		RoomPass:    "creeper",
		Role:        protocol.RoleHost,
		PlayerName:  "Alice",
		Game:        "Minecraft",
		Title:       "Survival",
		GamePort:    25565,
		WGPubKey:    "host-pubkey",
	}); err != nil {
		t.Fatalf("host join: %v", err)
	}

	browser, err := Dial(ctx, wsURL)
	if err != nil {
		t.Fatalf("browser dial: %v", err)
	}
	defer browser.Close()

	if _, err := browser.ListRooms(ctx, "wrong-secret"); err == nil || !strings.Contains(err.Error(), "unauthorized") {
		t.Fatalf("ListRooms with wrong secret err = %v, want unauthorized", err)
	}

	rooms, err := browser.ListRooms(ctx, "party-secret")
	if err != nil {
		t.Fatalf("ListRooms: %v", err)
	}
	want := protocol.RoomSummary{
		RoomCode:    "mc2024",
		Game:        "Minecraft",
		Title:       "Survival",
		HostName:    "Alice",
		HubName:     "Alice",
		Topology:    protocol.TopologyStar,
		GamePort:    25565,
		PlayerCount: 1,
		MaxPlayers:  server.DefaultMaxPlayers,
		HasPassword: true,
	}
	if len(rooms) != 1 || rooms[0] != want {
		t.Fatalf("rooms = %+v, want [%+v]", rooms, want)
	}
}

func TestAwaitReplyCancelsPromptlyOnContextCancel(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		// Intentionally stay silent until client disconnects.
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	client, err := Dial(context.Background(), wsURL)
	if err != nil {
		t.Fatalf("dial silent server: %v", err)
	}
	defer client.Close()

	reqCtx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()

	start := time.Now()
	if _, err := client.ListRooms(reqCtx, ""); err == nil {
		t.Fatal("expected error when context is canceled while awaiting reply")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("awaitReply did not unblock promptly on ctx cancel: elapsed=%s", elapsed)
	}
}
