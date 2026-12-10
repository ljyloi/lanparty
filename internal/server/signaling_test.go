package server

import (
	"context"
	"encoding/json"
	"net/url"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

func readEnvelope(t *testing.T, conn *websocket.Conn) protocol.Envelope {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	_, raw, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("ws read failed: %v", err)
	}
	var env protocol.Envelope
	if err := json.Unmarshal(raw, &env); err != nil {
		t.Fatalf("unmarshal envelope: %v", err)
	}
	return env
}

func sendEnvelope(t *testing.T, conn *websocket.Conn, msgType protocol.MessageType, payload any) {
	t.Helper()
	raw, err := protocol.MarshalEnvelope(msgType, payload)
	if err != nil {
		t.Fatalf("marshal envelope: %v", err)
	}
	if err := conn.WriteMessage(websocket.TextMessage, raw); err != nil {
		t.Fatalf("ws write failed: %v", err)
	}
}

func TestSignalingHostGuestLifecycle(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"
	cfg.GroupSecret = "party-secret"

	srv := New(cfg)
	httpAddr, udpAddr, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatalf("server start failed: %v", err)
	}

	wsURL := (&url.URL{Scheme: "ws", Host: httpAddr, Path: "/ws"}).String()

	// 1. Host connects and creates room.
	hostWS, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("host dial failed: %v", err)
	}
	defer hostWS.Close()

	sendEnvelope(t, hostWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode:    "civ8848",
		GroupSecret: "party-secret",
		Role:        protocol.RoleHost,
		PlayerName:  "Alice",
		Game:        "Civilization VI",
		Title:       "Friday Night",
		GamePort:    62900,
		WGPubKey:    "host-pubkey",
	})

	env := readEnvelope(t, hostWS)
	if env.Type != protocol.MsgRoomJoined {
		t.Fatalf("expected room_joined, got %s", env.Type)
	}
	hostJoined, err := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](env)
	if err != nil {
		t.Fatalf("unmarshal host joined: %v", err)
	}
	if hostJoined.AssignedIP != "10.10.0.1" || hostJoined.RelayAddr != udpAddr || hostJoined.RelayToken == 0 {
		t.Fatalf("unexpected host joined response: %+v", hostJoined)
	}

	// 2. Guest connects and joins room.
	guestWS, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("guest dial failed: %v", err)
	}
	defer guestWS.Close()

	sendEnvelope(t, guestWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode:    "civ8848",
		GroupSecret: "party-secret",
		Role:        protocol.RoleGuest,
		PlayerName:  "Bob",
		WGPubKey:    "guest-pubkey",
	})

	guestEnv := readEnvelope(t, guestWS)
	if guestEnv.Type != protocol.MsgRoomJoined {
		t.Fatalf("expected room_joined for guest, got %s", guestEnv.Type)
	}
	guestJoined, err := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](guestEnv)
	if err != nil {
		t.Fatalf("unmarshal guest joined: %v", err)
	}
	if guestJoined.AssignedIP != "10.10.0.2" || len(guestJoined.Peers) != 1 || guestJoined.Peers[0].PeerID != hostJoined.PeerID {
		t.Fatalf("unexpected guest joined response: %+v", guestJoined)
	}

	// 3. Host receives real-time peer_sync for Bob.
	syncEnv := readEnvelope(t, hostWS)
	if syncEnv.Type != protocol.MsgPeerSync {
		t.Fatalf("expected peer_sync on host, got %s", syncEnv.Type)
	}
	syncEvt, err := protocol.UnmarshalPayload[protocol.PeerSyncEvent](syncEnv)
	if err != nil {
		t.Fatalf("unmarshal peer_sync: %v", err)
	}
	if syncEvt.Peer.PeerID != guestJoined.PeerID || syncEvt.Peer.VirtualIP != "10.10.0.2" {
		t.Fatalf("unexpected peer_sync event: %+v", syncEvt)
	}

	// 4. Host disconnects -> guest receives peer_left with RoomClosed=true and lobby empties.
	_ = hostWS.Close()
	leftEnv := readEnvelope(t, guestWS)
	if leftEnv.Type != protocol.MsgPeerLeft {
		t.Fatalf("expected peer_left on guest, got %s", leftEnv.Type)
	}
	leftEvt, err := protocol.UnmarshalPayload[protocol.PeerLeftEvent](leftEnv)
	if err != nil {
		t.Fatalf("unmarshal peer_left: %v", err)
	}
	if !leftEvt.RoomClosed {
		t.Fatalf("expected RoomClosed=true when host leaves")
	}
}

func TestSignalingConcurrentJoinAndHostDisconnect(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"
	cfg.GroupSecret = "race-secret"

	srv := New(cfg)
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatalf("server start failed: %v", err)
	}
	wsURL := (&url.URL{Scheme: "ws", Host: httpAddr, Path: "/ws"}).String()

	for round := 0; round < 5; round++ {
		roomCode := "race-room-" + string(rune('0'+round))
		hostWS, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
		if err != nil {
			t.Fatalf("host dial failed: %v", err)
		}
		sendEnvelope(t, hostWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
			RoomCode:    roomCode,
			GroupSecret: "race-secret",
			Role:        protocol.RoleHost,
			PlayerName:  "Alice",
			WGPubKey:    "host-key",
		})
		if env := readEnvelope(t, hostWS); env.Type != protocol.MsgRoomJoined {
			t.Fatalf("expected room_joined, got %s", env.Type)
		}

		// Launch multiple guests joining concurrently while the host disconnects.
		const numGuests = 4
		done := make(chan struct{}, numGuests)
		for i := 0; i < numGuests; i++ {
			go func(idx int) {
				defer func() { done <- struct{}{} }()
				gws, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
				if err != nil {
					return
				}
				defer gws.Close()
				raw, err := protocol.MarshalEnvelope(protocol.MsgJoinRoom, protocol.JoinRoomRequest{
					RoomCode:    roomCode,
					GroupSecret: "race-secret",
					Role:        protocol.RoleGuest,
					PlayerName:  "Guest",
					WGPubKey:    "guest-key-" + string(rune('a'+idx)),
				})
				if err != nil {
					return
				}
				_ = gws.WriteMessage(websocket.TextMessage, raw)
				_ = gws.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
				_, _, _ = gws.ReadMessage()
			}(i)
		}

		time.Sleep(15 * time.Millisecond)
		_ = hostWS.Close()
		for i := 0; i < numGuests; i++ {
			<-done
		}
	}
}
