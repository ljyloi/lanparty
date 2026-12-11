package server

import (
	"context"
	"net"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestServerRejectsBrowserOriginWS(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"

	srv := New(cfg)
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatalf("server start failed: %v", err)
	}
	wsURL := (&url.URL{Scheme: "ws", Host: httpAddr, Path: "/ws"}).String()

	headers := http.Header{}
	headers.Set("Origin", "https://evil.example")
	conn, resp, err := websocket.DefaultDialer.Dial(wsURL, headers)
	if err == nil {
		_ = conn.Close()
		t.Fatal("expected WebSocket dial with Origin header to be rejected")
	}
	if resp == nil || resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected HTTP 403 Forbidden for browser Origin, got resp=%v err=%v", resp, err)
	}

	// Native clients without Origin header connect normally.
	okConn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("expected native dial without Origin to succeed, got %v", err)
	}
	_ = okConn.Close()
}

func TestServerEnforcesMaxWSConnsAndMaxRooms(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"
	cfg.MaxWSConns = 2
	cfg.MaxRooms = 1

	srv := New(cfg)
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatalf("server start failed: %v", err)
	}
	wsURL := (&url.URL{Scheme: "ws", Host: httpAddr, Path: "/ws"}).String()

	c1, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial 1 failed: %v", err)
	}
	defer c1.Close()

	c2, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial 2 failed: %v", err)
	}
	defer c2.Close()

	// 3rd connection exceeds MaxWSConns=2 and receives HTTP 503.
	c3, resp, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err == nil {
		_ = c3.Close()
		t.Fatal("expected 3rd WebSocket connection to fail with 503")
	}
	if resp == nil || resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected HTTP 503 for MaxWSConns, got resp=%v err=%v", resp, err)
	}

	// Create 1st room -> succeeds.
	sendEnvelope(t, c1, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode:   "room-one",
		Role:       protocol.RoleHost,
		PlayerName: "Alice",
		WGPubKey:   "key-1",
	})
	if env := readEnvelope(t, c1); env.Type != protocol.MsgRoomJoined {
		t.Fatalf("expected room_joined for room 1, got %s", env.Type)
	}

	// Create 2nd room -> exceeds MaxRooms=1 -> too_many_rooms.
	sendEnvelope(t, c2, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode:   "room-two",
		Role:       protocol.RoleHost,
		PlayerName: "Bob",
		WGPubKey:   "key-2",
	})
	errEnv := readEnvelope(t, c2)
	if errEnv.Type != protocol.MsgError {
		t.Fatalf("expected error for room 2, got %s", errEnv.Type)
	}
	ep, _ := protocol.UnmarshalPayload[protocol.ErrorPayload](errEnv)
	if ep.Code != "too_many_rooms" {
		t.Fatalf("expected error code too_many_rooms, got %q (%s)", ep.Code, ep.Message)
	}
}

func TestServerRejectsInvalidInputsAndSelfRelay(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"

	srv := New(cfg)
	httpAddr, udpAddr, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatalf("server start failed: %v", err)
	}
	wsURL := (&url.URL{Scheme: "ws", Host: httpAddr, Path: "/ws"}).String()

	ws, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ws.Close()

	badCases := []protocol.JoinRoomRequest{
		{RoomCode: "bad1", Role: protocol.RoleHost, PlayerName: "A", WGPubKey: ""},
		{RoomCode: "bad2", Role: protocol.RoleHost, PlayerName: "A", WGPubKey: "k", Endpoints: protocol.Endpoints{V4: "not-an-addr"}},
		{RoomCode: "bad3", Role: protocol.RoleHost, PlayerName: "A", WGPubKey: "k", Endpoints: protocol.Endpoints{NATType: protocol.NATType("bogus")}},
		{RoomCode: "bad4", Role: protocol.RoleHost, PlayerName: "A", WGPubKey: "k", Endpoints: protocol.Endpoints{PortStride: 999}},
	}
	for i, req := range badCases {
		sendEnvelope(t, ws, protocol.MsgJoinRoom, req)
		env := readEnvelope(t, ws)
		if env.Type != protocol.MsgError {
			t.Fatalf("case %d: expected MsgError, got %s", i, env.Type)
		}
		ep, _ := protocol.UnmarshalPayload[protocol.ErrorPayload](env)
		if ep.Code != "invalid_input" {
			t.Fatalf("case %d: expected invalid_input, got %q (%s)", i, ep.Code, ep.Message)
		}
	}

	// Verify self-targeted relay frames are dropped instead of reflected back.
	sendEnvelope(t, ws, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode:   "self-relay",
		Role:       protocol.RoleHost,
		PlayerName: "Alice",
		WGPubKey:   "alice-pk",
	})
	joined, err := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, ws, protocol.MsgRoomJoined))
	if err != nil {
		t.Fatal(err)
	}

	relayUDP, err := net.ResolveUDPAddr("udp4", udpAddr)
	if err != nil {
		t.Fatal(err)
	}
	udpClient, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer udpClient.Close()

	wgPayload := make([]byte, 32)
	wgPayload[0] = 4 // WireGuard transport data
	selfFrame := protocol.EncodeRelayFrame(protocol.RelayFrame{
		SessionToken: joined.RelayToken,
		TargetPeerID: joined.PeerID,
		Payload:      wgPayload,
	})
	if _, err := udpClient.WriteToUDP(selfFrame, relayUDP); err != nil {
		t.Fatal(err)
	}
	_ = udpClient.SetReadDeadline(time.Now().Add(150 * time.Millisecond))
	buf := make([]byte, 256)
	if n, _, err := udpClient.ReadFromUDP(buf); err == nil && n > 0 {
		t.Fatalf("expected self-targeted relay packet to be dropped, but received %d bytes", n)
	}
}

func TestRelayEchoRateLimiting(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	relay := NewRelayServer("127.0.0.1:0")
	relay.SetEchoLimits(2, 4)
	conn, err := relay.Listen()
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = relay.Serve(ctx, conn) }()

	serverAddr := conn.LocalAddr().(*net.UDPAddr)
	client, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	echoReq := []byte{protocol.CustomMagic, protocol.FrameEchoReq}
	for i := 0; i < 12; i++ {
		if _, err := client.WriteToUDP(echoReq, serverAddr); err != nil {
			t.Fatal(err)
		}
	}

	replies := 0
	buf := make([]byte, 256)
	for {
		_ = client.SetReadDeadline(time.Now().Add(120 * time.Millisecond))
		n, _, err := client.ReadFromUDP(buf)
		if err != nil || n == 0 {
			break
		}
		replies++
	}
	if replies == 0 || replies > 4 {
		t.Fatalf("expected Echo replies to be rate-limited to [1..4], got %d", replies)
	}
	if relay.droppedEchoLimit.Load() == 0 {
		t.Fatal("expected droppedEchoLimit counter to increment under Echo flood")
	}
}

func TestServerGracefulShutdownClosesHijackedWS(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"
	cfg.ReconnectGrace = 30 * time.Second

	srv := New(cfg)
	httpAddr, _, done, err := srv.Start(ctx)
	if err != nil {
		t.Fatalf("server start failed: %v", err)
	}
	wsURL := (&url.URL{Scheme: "ws", Host: httpAddr, Path: "/ws"}).String()

	ws, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ws.Close()

	sendEnvelope(t, ws, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode:   "shutdown-room",
		Role:       protocol.RoleHost,
		PlayerName: "Alice",
		WGPubKey:   "pk-shutdown",
	})
	_ = readUntilType(t, ws, protocol.MsgRoomJoined)

	start := time.Now()
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("unexpected shutdown error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("server shutdown hung with active WebSocket connection")
	}

	_ = ws.SetReadDeadline(time.Now().Add(time.Second))
	if _, _, err := ws.ReadMessage(); err == nil {
		t.Fatal("expected hijacked WebSocket to be closed on server shutdown")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("graceful shutdown took too long: %s", elapsed)
	}
}
