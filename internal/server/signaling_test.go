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

func readUntilType(t *testing.T, conn *websocket.Conn, want protocol.MessageType) protocol.Envelope {
	t.Helper()
	for i := 0; i < 8; i++ {
		env := readEnvelope(t, conn)
		if env.Type == want {
			return env
		}
	}
	t.Fatalf("did not receive message type %s", want)
	return protocol.Envelope{}
}

func TestSignalingHostGuestLifecycle(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"
	cfg.GroupSecret = "party-secret"
	cfg.ReconnectGrace = 60 * time.Millisecond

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
	if hostJoined.AssignedIP != "10.10.0.1" || hostJoined.RelayAddr != udpAddr || hostJoined.RelayToken == 0 || hostJoined.ResumeToken == "" {
		t.Fatalf("unexpected host joined response: %+v", hostJoined)
	}
	if len(hostJoined.Members) != 1 || hostJoined.Members[0].PlayerName != "Alice" || !hostJoined.Members[0].Online {
		t.Fatalf("unexpected initial host roster: %+v", hostJoined.Members)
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
	if len(guestJoined.Members) != 2 {
		t.Fatalf("expected 2 members in guest roster, got %+v", guestJoined.Members)
	}

	// 3. Host receives real-time peer_sync and updated room_roster for Bob.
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
	rosterEnv := readEnvelope(t, hostWS)
	if rosterEnv.Type != protocol.MsgRoomRoster {
		t.Fatalf("expected room_roster on host, got %s", rosterEnv.Type)
	}

	// 4. Host disconnects abruptly -> guest sees host offline in roster, then after grace period
	//    host leaves with RoomClosed=false and guest is promoted to Owner & Hub via RoomTopologyUpdate.
	_ = hostWS.Close()
	offlineRosterEnv := readUntilType(t, guestWS, protocol.MsgRoomRoster)
	offlineRoster, err := protocol.UnmarshalPayload[protocol.RoomRosterEvent](offlineRosterEnv)
	if err != nil {
		t.Fatalf("unmarshal offline roster: %v", err)
	}
	if len(offlineRoster.Members) != 2 || offlineRoster.Members[0].Online {
		t.Fatalf("expected host marked offline in grace roster, got %+v", offlineRoster.Members)
	}

	leftEnv := readUntilType(t, guestWS, protocol.MsgPeerLeft)
	leftEvt, err := protocol.UnmarshalPayload[protocol.PeerLeftEvent](leftEnv)
	if err != nil {
		t.Fatalf("unmarshal peer_left: %v", err)
	}
	if leftEvt.RoomClosed {
		t.Fatalf("expected RoomClosed=false when remaining guest keeps room alive")
	}
	topoEnv := readUntilType(t, guestWS, protocol.MsgRoomTopologyUpdate)
	topoEvt, err := protocol.UnmarshalPayload[protocol.RoomTopologyUpdateEvent](topoEnv)
	if err != nil {
		t.Fatalf("unmarshal topology update: %v", err)
	}
	if topoEvt.OwnerPeerID != guestJoined.PeerID || topoEvt.HubPeerID != guestJoined.PeerID {
		t.Fatalf("expected guest %d promoted to owner+hub, got %+v", guestJoined.PeerID, topoEvt)
	}
}

func TestSignalingGracefulLeaveClosesImmediately(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"
	cfg.ReconnectGrace = 30 * time.Second

	srv := New(cfg)
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatalf("server start failed: %v", err)
	}
	wsURL := (&url.URL{Scheme: "ws", Host: httpAddr, Path: "/ws"}).String()

	hostWS, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer hostWS.Close()

	sendEnvelope(t, hostWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "quick-close", Role: protocol.RoleHost, PlayerName: "Alice", WGPubKey: "h-key",
	})
	_ = readUntilType(t, hostWS, protocol.MsgRoomJoined)

	guestWS, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer guestWS.Close()
	sendEnvelope(t, guestWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "quick-close", Role: protocol.RoleGuest, PlayerName: "Bob", WGPubKey: "g-key",
	})
	guestJoined, err := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, guestWS, protocol.MsgRoomJoined))
	if err != nil {
		t.Fatal(err)
	}

	// Intentional leave_room bypasses the 30s grace window: room immediately promotes Bob.
	start := time.Now()
	sendEnvelope(t, hostWS, protocol.MsgLeaveRoom, nil)
	leftEnv := readUntilType(t, guestWS, protocol.MsgPeerLeft)
	leftEvt, err := protocol.UnmarshalPayload[protocol.PeerLeftEvent](leftEnv)
	if err != nil {
		t.Fatal(err)
	}
	if leftEvt.RoomClosed {
		t.Fatalf("expected RoomClosed=false while Bob remains in room")
	}
	topoEvt, err := protocol.UnmarshalPayload[protocol.RoomTopologyUpdateEvent](readUntilType(t, guestWS, protocol.MsgRoomTopologyUpdate))
	if err != nil {
		t.Fatal(err)
	}
	if topoEvt.OwnerPeerID != guestJoined.PeerID || topoEvt.HubPeerID != guestJoined.PeerID {
		t.Fatalf("expected Bob promoted immediately, got %+v", topoEvt)
	}
	// When the last member leaves gracefully, the room closes immediately without waiting for grace.
	sendEnvelope(t, guestWS, protocol.MsgLeaveRoom, nil)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if rooms, _ := srv.lobby.Stats(); rooms == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if rooms, _ := srv.lobby.Stats(); rooms != 0 {
		t.Fatalf("expected room closed immediately after last member leave_room, rooms=%d", rooms)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("graceful leave took too long: %s", elapsed)
	}
}

func TestSignalingHostAndGuestReconnectWithinGrace(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"
	cfg.ReconnectGrace = 3 * time.Second

	srv := New(cfg)
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatalf("server start failed: %v", err)
	}
	wsURL := (&url.URL{Scheme: "ws", Host: httpAddr, Path: "/ws"}).String()

	hostWS, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	sendEnvelope(t, hostWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "resume-room", Role: protocol.RoleHost, PlayerName: "Alice", WGPubKey: "host-k",
	})
	hostJoined, err := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, hostWS, protocol.MsgRoomJoined))
	if err != nil {
		t.Fatal(err)
	}

	guestWS, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	sendEnvelope(t, guestWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "resume-room", Role: protocol.RoleGuest, PlayerName: "Bob", WGPubKey: "guest-k",
	})
	guestJoined, err := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, guestWS, protocol.MsgRoomJoined))
	if err != nil {
		t.Fatal(err)
	}
	_ = readUntilType(t, hostWS, protocol.MsgRoomRoster)

	// 1. Host drops abruptly; guest observes host offline but stays connected.
	_ = hostWS.Close()
	rEvt, err := protocol.UnmarshalPayload[protocol.RoomRosterEvent](readUntilType(t, guestWS, protocol.MsgRoomRoster))
	if err != nil {
		t.Fatal(err)
	}
	if len(rEvt.Members) != 2 || rEvt.Members[0].Online {
		t.Fatalf("expected host offline in roster, got %+v", rEvt.Members)
	}

	// 2. Forged resume token must be rejected.
	badWS, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	sendEnvelope(t, badWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "resume-room", Role: protocol.RoleHost, PlayerName: "Mallory", WGPubKey: "host-k", ResumeToken: "wrong-token",
	})
	errEnv := readEnvelope(t, badWS)
	if errEnv.Type != protocol.MsgError {
		t.Fatalf("expected error for forged resume token, got %s", errEnv.Type)
	}
	_ = badWS.Close()

	// 3. Host reconnects with valid ResumeToken -> preserves PeerID/IP and restores guest roster.
	hostWS2, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer hostWS2.Close()
	sendEnvelope(t, hostWS2, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "resume-room", Role: protocol.RoleHost, PlayerName: "Alice", WGPubKey: "host-k", ResumeToken: hostJoined.ResumeToken,
	})
	hostResumed, err := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, hostWS2, protocol.MsgRoomJoined))
	if err != nil {
		t.Fatal(err)
	}
	if hostResumed.PeerID != hostJoined.PeerID || hostResumed.AssignedIP != "10.10.0.1" || len(hostResumed.Peers) != 1 {
		t.Fatalf("unexpected resumed host state: %+v", hostResumed)
	}
	rEvt2, err := protocol.UnmarshalPayload[protocol.RoomRosterEvent](readUntilType(t, guestWS, protocol.MsgRoomRoster))
	if err != nil {
		t.Fatal(err)
	}
	if len(rEvt2.Members) != 2 || !rEvt2.Members[0].Online || !rEvt2.Members[1].Online {
		t.Fatalf("expected both online after host resume, got %+v", rEvt2.Members)
	}

	// 4. Guest drops and reconnects with valid ResumeToken -> preserves 10.10.0.2 & PeerID.
	_ = guestWS.Close()
	_ = readUntilType(t, hostWS2, protocol.MsgRoomRoster)

	guestWS2, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer guestWS2.Close()
	sendEnvelope(t, guestWS2, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "resume-room", Role: protocol.RoleGuest, PlayerName: "Bob", WGPubKey: "guest-k", ResumeToken: guestJoined.ResumeToken,
	})
	guestResumed, err := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, guestWS2, protocol.MsgRoomJoined))
	if err != nil {
		t.Fatal(err)
	}
	if guestResumed.PeerID != guestJoined.PeerID || guestResumed.AssignedIP != "10.10.0.2" {
		t.Fatalf("unexpected resumed guest state: %+v", guestResumed)
	}
}

func TestSignalingEndpointsUpdateTriggersRepunch(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"
	srv := New(cfg)
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatal(err)
	}
	wsURL := (&url.URL{Scheme: "ws", Host: httpAddr, Path: "/ws"}).String()

	hostWS, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer hostWS.Close()
	sendEnvelope(t, hostWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "ep-room", Role: protocol.RoleHost, PlayerName: "Alice", WGPubKey: "h-pk",
		Endpoints: protocol.Endpoints{V4: "198.51.100.1:50000"},
	})
	_ = readUntilType(t, hostWS, protocol.MsgRoomJoined)

	guestWS, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer guestWS.Close()
	sendEnvelope(t, guestWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "ep-room", Role: protocol.RoleGuest, PlayerName: "Bob", WGPubKey: "g-pk",
		Endpoints: protocol.Endpoints{V4: "203.0.113.10:50001"},
	})
	_ = readUntilType(t, guestWS, protocol.MsgRoomJoined)
	_ = readUntilType(t, hostWS, protocol.MsgRoomRoster)

	// Guest sends endpoints_update after simulated NAT port rebind.
	sendEnvelope(t, guestWS, protocol.MsgEndpointsUpdate, protocol.EndpointsUpdateRequest{
		Endpoints: protocol.Endpoints{V4: "203.0.113.10:59999"},
	})

	syncEvt, err := protocol.UnmarshalPayload[protocol.PeerSyncEvent](readUntilType(t, hostWS, protocol.MsgPeerSync))
	if err != nil {
		t.Fatal(err)
	}
	if len(syncEvt.Peer.Candidates) != 1 || syncEvt.Peer.Candidates[0] != "203.0.113.10:59999" {
		t.Fatalf("expected refreshed candidate on host peer_sync, got %+v", syncEvt.Peer.Candidates)
	}
	punchEvt, err := protocol.UnmarshalPayload[protocol.PunchStartEvent](readUntilType(t, hostWS, protocol.MsgPunchStart))
	if err != nil {
		t.Fatal(err)
	}
	if len(punchEvt.Candidates) != 1 || punchEvt.Candidates[0] != "203.0.113.10:59999" {
		t.Fatalf("expected refreshed candidate on host punch_start, got %+v", punchEvt.Candidates)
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

func TestNegotiatePunchStrategy(t *testing.T) {
	pub := protocol.Endpoints{V4: "203.0.113.9:30000", NATType: protocol.NATPublic}
	cone := protocol.Endpoints{V4: "203.0.113.1:30000", NATType: protocol.NATCone}
	seqA := protocol.Endpoints{V4: "203.0.113.2:40000", NATType: protocol.NATSymmetricSeq, PortStride: 1}
	seqB := protocol.Endpoints{V4: "203.0.113.3:50000", NATType: protocol.NATSymmetricSeq, PortStride: 2}
	rnd := protocol.Endpoints{V4: "203.0.113.4:55000", NATType: protocol.NATSymmetricRand}
	v6Only := protocol.Endpoints{V6: "[2001:db8::1]:30000"}

	cases := []struct {
		name  string
		a, b  protocol.Endpoints
		wantA protocol.PunchStrategy
		wantB protocol.PunchStrategy
	}{
		{"Public_Cone", pub, cone, protocol.PunchStandard, protocol.PunchStandard},
		{"Public_SymSeq", pub, seqA, protocol.PunchPortPredict, protocol.PunchStandard},
		{"Public_SymRand", pub, rnd, protocol.PunchBirthdayScanner, protocol.PunchBirthdayOpener},
		{"Cone_Cone", cone, cone, protocol.PunchStandard, protocol.PunchStandard},
		{"Cone_SymSeq", cone, seqA, protocol.PunchPortPredict, protocol.PunchStandard},
		{"SymSeq_Cone", seqA, cone, protocol.PunchStandard, protocol.PunchPortPredict},
		{"Cone_SymRand", cone, rnd, protocol.PunchBirthdayScanner, protocol.PunchBirthdayOpener},
		{"SymRand_Cone", rnd, cone, protocol.PunchBirthdayOpener, protocol.PunchBirthdayScanner},
		{"SymSeq_SymSeq", seqA, seqB, protocol.PunchAntiDiagUp, protocol.PunchAntiDiagDown},
		{"SymRand_SymSeq_Fallback", rnd, seqA, protocol.PunchStandard, protocol.PunchStandard},
		{"SymRand_SymRand_Fallback", rnd, rnd, protocol.PunchStandard, protocol.PunchStandard},
		{"V6Only_Standard", v6Only, seqA, protocol.PunchStandard, protocol.PunchStandard},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotA, gotB := negotiatePunchStrategy(tc.a, tc.b)
			if gotA != tc.wantA || gotB != tc.wantB {
				t.Fatalf("negotiatePunchStrategy(%s) = (%q, %q), want (%q, %q)", tc.name, gotA, gotB, tc.wantA, tc.wantB)
			}
		})
	}
}

func TestSignalingSymmetricStrategyAndEcho2(t *testing.T) {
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
	if srv.Echo2Addr() == "" || srv.Echo2Addr() == udpAddr {
		t.Fatalf("expected distinct auto-derived Echo2Addr, got primary=%q echo2=%q", udpAddr, srv.Echo2Addr())
	}

	wsURL := (&url.URL{Scheme: "ws", Host: httpAddr, Path: "/ws"}).String()
	hostWS, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer hostWS.Close()

	sendEnvelope(t, hostWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode:   "sym-8848",
		Role:       protocol.RoleHost,
		PlayerName: "Alice",
		WGPubKey:   "host-sym-key",
		Endpoints: protocol.Endpoints{
			V6:         "[2001:db8::1]:41000",
			V4:         "203.0.113.10:41000",
			NATType:    protocol.NATSymmetricSeq,
			PortStride: 1,
		},
	})
	hostJoined, err := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, hostWS, protocol.MsgRoomJoined))
	if err != nil {
		t.Fatal(err)
	}
	if hostJoined.Echo2Addr != srv.Echo2Addr() {
		t.Fatalf("expected Echo2Addr=%q in room_joined, got %q", srv.Echo2Addr(), hostJoined.Echo2Addr)
	}

	guestWS, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer guestWS.Close()

	sendEnvelope(t, guestWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode:   "sym-8848",
		Role:       protocol.RoleGuest,
		PlayerName: "Bob",
		WGPubKey:   "guest-sym-key",
		Endpoints: protocol.Endpoints{
			V4:         "203.0.113.20:52000",
			NATType:    protocol.NATSymmetricSeq,
			PortStride: 2,
		},
	})
	guestJoined, err := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, guestWS, protocol.MsgRoomJoined))
	if err != nil {
		t.Fatal(err)
	}
	if len(guestJoined.Members) != 2 || !guestJoined.Members[0].HasIPv6 || guestJoined.Members[0].NATType != protocol.NATSymmetricSeq || guestJoined.Members[0].PortStride != 1 || guestJoined.Members[1].PortStride != 2 {
		t.Fatalf("expected per-member network profile in room_joined roster, got %+v", guestJoined.Members)
	}

	hostPunch, err := protocol.UnmarshalPayload[protocol.PunchStartEvent](readUntilType(t, hostWS, protocol.MsgPunchStart))
	if err != nil {
		t.Fatal(err)
	}
	guestPunch, err := protocol.UnmarshalPayload[protocol.PunchStartEvent](readUntilType(t, guestWS, protocol.MsgPunchStart))
	if err != nil {
		t.Fatal(err)
	}
	if hostPunch.Strategy != protocol.PunchAntiDiagUp || hostPunch.PeerPortStride != 2 || hostPunch.LocalStride != 1 {
		t.Fatalf("unexpected host PunchStartEvent: %+v", hostPunch)
	}
	if guestPunch.Strategy != protocol.PunchAntiDiagDown || guestPunch.PeerPortStride != 1 || guestPunch.LocalStride != 2 {
		t.Fatalf("unexpected guest PunchStartEvent: %+v", guestPunch)
	}
}
