package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

func dialTestWS(t *testing.T, httpAddr string) *websocket.Conn {
	t.Helper()
	wsURL := (&url.URL{Scheme: "ws", Host: httpAddr, Path: "/ws"}).String()
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("ws dial failed: %v", err)
	}
	return conn
}

func TestLobbyVoiceJoinListKeyDistributeLeaveWithoutGameRoom(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"
	cfg.GroupSecret = "voice-secret"

	srv := New(cfg)
	httpAddr, udpAddr, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatalf("server start failed: %v", err)
	}

	// 1. HTTP GET /api/voice-channels requires group secret and returns pre-seeded permanent channels.
	reqNoAuth, _ := http.NewRequest(http.MethodGet, "http://"+httpAddr+"/api/voice-channels", nil)
	respNoAuth, err := http.DefaultClient.Do(reqNoAuth)
	if err != nil {
		t.Fatal(err)
	}
	respNoAuth.Body.Close()
	if respNoAuth.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated /api/voice-channels status = %d, want 401", respNoAuth.StatusCode)
	}

	reqAuth, _ := http.NewRequest(http.MethodGet, "http://"+httpAddr+"/api/voice-channels", nil)
	reqAuth.Header.Set(protocol.GroupSecretHeader, "voice-secret")
	respAuth, err := http.DefaultClient.Do(reqAuth)
	if err != nil {
		t.Fatal(err)
	}
	var httpChannels []protocol.VoiceChannelSummary
	if err := json.NewDecoder(respAuth.Body).Decode(&httpChannels); err != nil {
		respAuth.Body.Close()
		t.Fatalf("decode /api/voice-channels: %v", err)
	}
	respAuth.Body.Close()
	if len(httpChannels) < 2 || httpChannels[0].ChannelID != "lobby:general" || !httpChannels[0].IsPermanent || httpChannels[1].ChannelID != "lobby:team-1" {
		t.Fatalf("unexpected pre-seeded voice channels: %+v", httpChannels)
	}

	// 2. Alice connects over WS (without joining any game room) and creates a custom lobby voice channel.
	aliceWS := dialTestWS(t, httpAddr)
	defer aliceWS.Close()

	// Wrong secret is rejected.
	sendEnvelope(t, aliceWS, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{
		ChannelID:   "lobby:chill",
		GroupSecret: "wrong-secret",
		PlayerName:  "Alice",
		VoicePubKey: "alice-vpk",
	})
	errEnv := readEnvelope(t, aliceWS)
	if errEnv.Type != protocol.MsgError {
		t.Fatalf("expected error on bad secret, got %s", errEnv.Type)
	}

	sendEnvelope(t, aliceWS, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{
		ChannelID:   "lobby:chill",
		Title:       "深夜开黑",
		GroupSecret: "voice-secret",
		PlayerName:  "Alice",
		VoicePubKey: "alice-vpk",
	})
	aliceJoined, err := protocol.UnmarshalPayload[protocol.VoiceJoinedResponse](readUntilType(t, aliceWS, protocol.MsgVoiceJoined))
	if err != nil {
		t.Fatal(err)
	}
	if aliceJoined.PeerID == 0 || aliceJoined.RelayToken == 0 || aliceJoined.Route.VPSChannelID == 0 {
		t.Fatalf("expected non-zero PeerID, RelayToken, VPSChannelID: %+v", aliceJoined)
	}
	if aliceJoined.Route.ActiveHub != protocol.VoiceHubVPS || aliceJoined.Route.Reason != protocol.VoiceReasonLobbyChannel {
		t.Fatalf("expected lobby VPS route, got %+v", aliceJoined.Route)
	}
	if aliceJoined.Route.VPSRelayAddr != udpAddr || aliceJoined.Route.KeyCoordinator != aliceJoined.PeerID {
		t.Fatalf("unexpected route metadata: %+v", aliceJoined.Route)
	}

	// 3. Bob lists voice channels over WS and joins lobby:chill.
	bobWS := dialTestWS(t, httpAddr)
	defer bobWS.Close()

	sendEnvelope(t, bobWS, protocol.MsgListVoiceChannels, protocol.ListVoiceChannelsRequest{GroupSecret: "voice-secret"})
	listEnv := readUntilType(t, bobWS, protocol.MsgVoiceChannelList)
	wsChannels, err := protocol.UnmarshalPayload[[]protocol.VoiceChannelSummary](listEnv)
	if err != nil {
		t.Fatal(err)
	}
	foundChill := false
	for _, ch := range wsChannels {
		if ch.ChannelID == "lobby:chill" && ch.Title == "深夜开黑" && ch.MemberCount == 1 {
			foundChill = true
		}
	}
	if !foundChill {
		t.Fatalf("expected custom lobby:chill in WS voice channel list, got %+v", wsChannels)
	}

	sendEnvelope(t, bobWS, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{
		ChannelID:   "lobby:chill",
		PlayerName:  "Bob",
		VoicePubKey: "bob-vpk",
	})
	bobJoined, err := protocol.UnmarshalPayload[protocol.VoiceJoinedResponse](readUntilType(t, bobWS, protocol.MsgVoiceJoined))
	if err != nil {
		t.Fatal(err)
	}
	if len(bobJoined.Members) != 2 {
		t.Fatalf("expected 2 members in bob voice_joined, got %+v", bobJoined.Members)
	}
	// Alice receives updated roster.
	aliceRoster, err := protocol.UnmarshalPayload[protocol.VoiceRosterEvent](readUntilType(t, aliceWS, protocol.MsgVoiceRoster))
	if err != nil {
		t.Fatal(err)
	}
	if len(aliceRoster.Members) != 2 {
		t.Fatalf("expected 2 members in alice roster, got %+v", aliceRoster.Members)
	}

	// 4. Non-coordinator is rejected with unauthorized; elected KeyCoordinator can distribute
	//    E2EE voice key with spoofed FromPeerID/FromPubKey -> server MUST overwrite from auth sender.
	coordWS, targetWS := aliceWS, bobWS
	coordPeerID, coordPubKey := aliceJoined.PeerID, "alice-vpk"
	targetPeerID := bobJoined.PeerID
	if bobJoined.Route.KeyCoordinator == bobJoined.PeerID {
		coordWS, targetWS = bobWS, aliceWS
		coordPeerID, coordPubKey = bobJoined.PeerID, "bob-vpk"
		targetPeerID = aliceJoined.PeerID
	}

	sendEnvelope(t, targetWS, protocol.MsgVoiceKeyDistribute, protocol.VoiceKeyDistribute{
		ChannelID:    "lobby:chill",
		TargetPeerID: coordPeerID,
		Epoch:        1,
		NonceBase64:  "bm9uY2U=",
		SealedKeyB64: "dW5hdXRob3JpemVk",
	})
	unauthErr, err := protocol.UnmarshalPayload[protocol.ErrorPayload](readUntilType(t, targetWS, protocol.MsgError))
	if err != nil {
		t.Fatal(err)
	}
	if unauthErr.Code != "unauthorized" {
		t.Fatalf("expected unauthorized when non-coordinator distributes key, got %+v", unauthErr)
	}

	sendEnvelope(t, coordWS, protocol.MsgVoiceKeyDistribute, protocol.VoiceKeyDistribute{
		ChannelID:    "lobby:chill",
		TargetPeerID: targetPeerID,
		FromPeerID:   999999,
		FromPubKey:   "spoofed-key",
		Epoch:        1,
		NonceBase64:  "bm9uY2U=",
		SealedKeyB64: "c2VhbGVkLWtleQ==",
	})
	keyEvt, err := protocol.UnmarshalPayload[protocol.VoiceKeyDistribute](readUntilType(t, targetWS, protocol.MsgVoiceKeyDistribute))
	if err != nil {
		t.Fatal(err)
	}
	if keyEvt.FromPeerID != coordPeerID || keyEvt.FromPubKey != coordPubKey || keyEvt.SealedKeyB64 != "c2VhbGVkLWtleQ==" {
		t.Fatalf("expected server-stamped FromPeerID/FromPubKey, got %+v", keyEvt)
	}

	// 5. Alice toggles mute -> Bob receives updated VoiceRoster.
	sendEnvelope(t, aliceWS, protocol.MsgVoiceStateUpdate, protocol.VoiceStateUpdate{
		ChannelID: "lobby:chill",
		Muted:     true,
		Deafened:  false,
	})
	bobRoster, err := protocol.UnmarshalPayload[protocol.VoiceRosterEvent](readUntilType(t, bobWS, protocol.MsgVoiceRoster))
	if err != nil {
		t.Fatal(err)
	}
	aliceMuted := false
	for _, m := range bobRoster.Members {
		if m.PeerID == aliceJoined.PeerID && m.Muted {
			aliceMuted = true
		}
	}
	if !aliceMuted {
		t.Fatalf("expected Alice muted in Bob's roster, got %+v", bobRoster.Members)
	}

	// 6. Both leave -> custom lobby:chill is auto-destroyed, permanent channels remain.
	sendEnvelope(t, aliceWS, protocol.MsgVoiceLeave, protocol.VoiceLeaveRequest{ChannelID: "lobby:chill"})
	bobRoster2, err := protocol.UnmarshalPayload[protocol.VoiceRosterEvent](readUntilType(t, bobWS, protocol.MsgVoiceRoster))
	if err != nil {
		t.Fatal(err)
	}
	if len(bobRoster2.Members) != 1 || bobRoster2.Members[0].PeerID != bobJoined.PeerID {
		t.Fatalf("expected only Bob after Alice left, got %+v", bobRoster2.Members)
	}

	sendEnvelope(t, bobWS, protocol.MsgVoiceLeave, protocol.VoiceLeaveRequest{ChannelID: "lobby:chill"})
	sendEnvelope(t, bobWS, protocol.MsgListVoiceChannels, protocol.ListVoiceChannelsRequest{})
	afterList, err := protocol.UnmarshalPayload[[]protocol.VoiceChannelSummary](readUntilType(t, bobWS, protocol.MsgVoiceChannelList))
	if err != nil {
		t.Fatal(err)
	}
	for _, ch := range afterList {
		if ch.ChannelID == "lobby:chill" {
			t.Fatalf("expected empty custom lobby channel lobby:chill to be destroyed, got %+v", afterList)
		}
	}
}

func TestRelayVPSVoiceSFUFanOutPingAndAntiSpoof(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	relay := NewRelayServer("127.0.0.1:0")
	// Set very tight bulk relay limits to prove voice has an independent generous bucket.
	relay.SetLimits(1, 64)
	conn, err := relay.Listen()
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = relay.Serve(ctx, conn) }()

	relayAddr, err := net.ResolveUDPAddr("udp4", relay.BoundAddr())
	if err != nil {
		t.Fatal(err)
	}

	const (
		chanID = uint64(42)
		peerA  = uint64(1001)
		tokA   = uint64(9001)
		peerB  = uint64(1002)
		tokB   = uint64(9002)
		peerC  = uint64(1003)
		tokC   = uint64(9003)
	)
	relay.RegisterVoiceSession(chanID, peerA, tokA)
	relay.RegisterVoiceSession(chanID, peerB, tokB)
	relay.RegisterVoiceSession(chanID, peerC, tokC)

	sockA, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer sockA.Close()
	sockB, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer sockB.Close()
	sockC, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer sockC.Close()

	// 1. All 3 peers complete VoicePing return-routability handshake -> verify challenge & address learning.
	for _, tc := range []struct {
		sock  *net.UDPConn
		peer  uint64
		tok   uint64
		nonce uint64
	}{
		{sockA, peerA, tokA, 111},
		{sockB, peerB, tokB, 222},
		{sockC, peerC, tokC, 333},
	} {
		pong := completeVoiceUDPHandshake(t, tc.sock, relayAddr, tc.tok, chanID, 777777, tc.nonce, 123456789)
		if !pong.IsPong || pong.ChannelID != chanID || pong.SenderPeerID != tc.peer || pong.Nonce != tc.nonce+1 || pong.Timestamp != 123456789 {
			t.Fatalf("unexpected verified VoicePong for peer %d: %+v", tc.peer, pong)
		}
	}

	// 2. Peer A sends encrypted VoiceData with a SPOOFED SenderPeerID.
	//    SFU must overwrite SenderPeerID -> peerA, scrub SessionToken -> 0, and fan out to B and C (not A).
	cipherPayload := []byte("opaque-chacha20-poly1305-opus-payload")
	voicePkt := protocol.EncodeVoiceFrame(protocol.VoiceFrame{
		SessionToken: tokA,
		ChannelID:    chanID,
		SenderPeerID: 999999999, // spoofed!
		Epoch:        2,
		Seq:          77,
		Timestamp:    48000,
		Flags:        protocol.VoiceFlagSpeaking,
		Payload:      cipherPayload,
	})
	if _, err := sockA.WriteToUDP(voicePkt, relayAddr); err != nil {
		t.Fatal(err)
	}

	for name, sock := range map[string]*net.UDPConn{"B": sockB, "C": sockC} {
		buf := make([]byte, 512)
		_ = sock.SetReadDeadline(time.Now().Add(2 * time.Second))
		n, _, err := sock.ReadFromUDP(buf)
		if err != nil {
			t.Fatalf("peer %s did not receive fanned-out voice frame: %v", name, err)
		}
		got, err := protocol.DecodeVoiceFrame(buf[:n])
		if err != nil {
			t.Fatalf("decode voice frame on %s: %v", name, err)
		}
		if got.SessionToken != 0 {
			t.Fatalf("peer %s received non-zero SessionToken %d (token leak!)", name, got.SessionToken)
		}
		if got.SenderPeerID != peerA {
			t.Fatalf("peer %s got SenderPeerID=%d, want authenticated %d", name, got.SenderPeerID, peerA)
		}
		if got.ChannelID != chanID || got.Epoch != 2 || got.Seq != 77 || !bytes.Equal(got.Payload, cipherPayload) {
			t.Fatalf("peer %s got corrupted voice frame: %+v", name, got)
		}
	}

	// Sender A must not receive echo of its own voice packet.
	_ = sockA.SetReadDeadline(time.Now().Add(80 * time.Millisecond))
	buf := make([]byte, 256)
	if n, _, err := sockA.ReadFromUDP(buf); err == nil && n > 0 {
		t.Fatalf("sender A unexpectedly received %d bytes back from SFU", n)
	}

	// Verify independent voice rate bucket allows >= 20 voice packets immediately even though bulk maxPPS=1.
	for i := 0; i < 20; i++ {
		f := protocol.EncodeVoiceFrame(protocol.VoiceFrame{
			SessionToken: tokA,
			ChannelID:    chanID,
			SenderPeerID: peerA,
			Epoch:        2,
			Seq:          uint16(100 + i),
			Payload:      cipherPayload,
		})
		if _, err := sockA.WriteToUDP(f, relayAddr); err != nil {
			t.Fatal(err)
		}
	}
	gotCount := 0
	for gotCount < 20 {
		_ = sockB.SetReadDeadline(time.Now().Add(time.Second))
		if _, _, err := sockB.ReadFromUDP(buf); err != nil {
			t.Fatalf("voice bucket throttled prematurely after %d/20 packets: %v", gotCount, err)
		}
		gotCount++
	}
}

func TestRoomVoiceHostSFUAndHostDisconnectResilience(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"
	cfg.ReconnectGrace = 80 * time.Millisecond

	srv := New(cfg)
	httpAddr, udpAddr, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Host, Guest A, Guest B join game room "mc-voice".
	hostWS := dialTestWS(t, httpAddr)
	defer hostWS.Close()
	sendEnvelope(t, hostWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "mc-voice", Role: protocol.RoleHost, PlayerName: "Host", WGPubKey: "host-wg",
	})
	hostJoined, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, hostWS, protocol.MsgRoomJoined))

	guestAWS := dialTestWS(t, httpAddr)
	defer guestAWS.Close()
	sendEnvelope(t, guestAWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "mc-voice", Role: protocol.RoleGuest, PlayerName: "GuestA", WGPubKey: "ga-wg",
	})
	guestAJoined, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, guestAWS, protocol.MsgRoomJoined))

	guestBWS := dialTestWS(t, httpAddr)
	defer guestBWS.Close()
	sendEnvelope(t, guestBWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "mc-voice", Role: protocol.RoleGuest, PlayerName: "GuestB", WGPubKey: "gb-wg",
	})
	guestBJoined, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, guestBWS, protocol.MsgRoomJoined))

	// 2. All three join the room voice channel "mc-voice".
	sendEnvelope(t, hostWS, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{ChannelID: "mc-voice", VoicePubKey: "host-vpk"})
	hostVoice, _ := protocol.UnmarshalPayload[protocol.VoiceJoinedResponse](readUntilType(t, hostWS, protocol.MsgVoiceJoined))
	if hostVoice.PeerID != hostJoined.PeerID {
		t.Fatalf("expected host voice PeerID=%d, got %d", hostJoined.PeerID, hostVoice.PeerID)
	}

	sendEnvelope(t, guestAWS, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{ChannelID: "mc-voice", VoicePubKey: "ga-vpk"})
	guestAVoice, _ := protocol.UnmarshalPayload[protocol.VoiceJoinedResponse](readUntilType(t, guestAWS, protocol.MsgVoiceJoined))
	sendEnvelope(t, guestBWS, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{ChannelID: "mc-voice", VoicePubKey: "gb-vpk"})
	guestBVoice, _ := protocol.UnmarshalPayload[protocol.VoiceJoinedResponse](readUntilType(t, guestBWS, protocol.MsgVoiceJoined))

	// 3. Host advertises Host SFU ready on port 48100 -> switches everyone to VoiceHubHost (host_direct).
	sendEnvelope(t, hostWS, protocol.MsgVoiceHostStatus, protocol.VoiceHostStatusReport{
		ChannelID:     "mc-voice",
		HostVoicePort: 48100,
		Ready:         true,
	})
	routeDirect, err := protocol.UnmarshalPayload[protocol.VoiceRouteUpdate](readUntilType(t, guestAWS, protocol.MsgVoiceRouteUpdate))
	if err != nil {
		t.Fatal(err)
	}
	if routeDirect.ActiveHub != protocol.VoiceHubHost || routeDirect.Reason != protocol.VoiceReasonHostDirect || routeDirect.HostVoicePort != 48100 || !routeDirect.HostOnline || routeDirect.KeyCoordinator != hostJoined.PeerID {
		t.Fatalf("expected host_direct route update, got %+v", routeDirect)
	}
	_ = readUntilType(t, guestBWS, protocol.MsgVoiceRouteUpdate)

	// 4. Guest A reports host degraded -> switches to VPS SFU (host_degraded).
	sendEnvelope(t, guestAWS, protocol.MsgVoiceHostStatus, protocol.VoiceHostStatusReport{
		ChannelID: "mc-voice",
		Degraded:  true,
	})
	routeDeg, _ := protocol.UnmarshalPayload[protocol.VoiceRouteUpdate](readUntilType(t, guestBWS, protocol.MsgVoiceRouteUpdate))
	if routeDeg.ActiveHub != protocol.VoiceHubVPS || routeDeg.Reason != protocol.VoiceReasonHostDegraded {
		t.Fatalf("expected host_degraded failover, got %+v", routeDeg)
	}
	_ = readUntilType(t, guestAWS, protocol.MsgVoiceRouteUpdate)

	// 5. Routine Host Ready=true heartbeat must NOT clear Guest A's degradation (prevents 10s flapping);
	//    recovery back to VoiceHubHost happens when Guest A reports Degraded=false.
	sendEnvelope(t, hostWS, protocol.MsgVoiceHostStatus, protocol.VoiceHostStatusReport{
		ChannelID: "mc-voice", HostVoicePort: 48100, Ready: true,
	})
	sendEnvelope(t, guestAWS, protocol.MsgVoiceHostStatus, protocol.VoiceHostStatusReport{
		ChannelID: "mc-voice", Degraded: false,
	})
	routeRec, _ := protocol.UnmarshalPayload[protocol.VoiceRouteUpdate](readUntilType(t, guestAWS, protocol.MsgVoiceRouteUpdate))
	if routeRec.ActiveHub != protocol.VoiceHubHost || routeRec.Reason != protocol.VoiceReasonHostDirect {
		t.Fatalf("expected host_direct after Guest A cleared degradation, got %+v", routeRec)
	}
	_ = readUntilType(t, guestBWS, protocol.MsgVoiceRouteUpdate)

	sendEnvelope(t, hostWS, protocol.MsgVoiceSetPolicy, protocol.VoiceSetPolicyRequest{
		ChannelID: "mc-voice", ForceVPS: true,
	})
	routeForced, _ := protocol.UnmarshalPayload[protocol.VoiceRouteUpdate](readUntilType(t, guestAWS, protocol.MsgVoiceRouteUpdate))
	if routeForced.ActiveHub != protocol.VoiceHubVPS || routeForced.Reason != protocol.VoiceReasonForcedVPS || !routeForced.ForceVPS {
		t.Fatalf("expected forced_vps route, got %+v", routeForced)
	}
	_ = readUntilType(t, guestBWS, protocol.MsgVoiceRouteUpdate)

	// Switch back to auto (Host SFU) before testing host disconnect.
	sendEnvelope(t, hostWS, protocol.MsgVoiceSetPolicy, protocol.VoiceSetPolicyRequest{
		ChannelID: "mc-voice", ForceVPS: false,
	})
	routeBack, _ := protocol.UnmarshalPayload[protocol.VoiceRouteUpdate](readUntilType(t, guestAWS, protocol.MsgVoiceRouteUpdate))
	if routeBack.ActiveHub != protocol.VoiceHubHost || routeBack.Reason != protocol.VoiceReasonHostDirect {
		t.Fatalf("expected return to host_direct, got %+v", routeBack)
	}
	_ = readUntilType(t, guestBWS, protocol.MsgVoiceRouteUpdate)

	// 6. Host disconnects abruptly!
	//    Remaining guests MUST immediately receive VoiceRouteUpdate(active_hub="vps", reason="host_offline", host_online=false)
	//    with reassigned KeyCoordinator, AND keep voice working even AFTER game room closes on grace expiry!
	_ = hostWS.Close()

	wantCoord := guestAJoined.PeerID
	if guestBJoined.PeerID < wantCoord {
		wantCoord = guestBJoined.PeerID
	}

	failoverRoute, err := protocol.UnmarshalPayload[protocol.VoiceRouteUpdate](readUntilType(t, guestAWS, protocol.MsgVoiceRouteUpdate))
	if err != nil {
		t.Fatal(err)
	}
	if failoverRoute.ActiveHub != protocol.VoiceHubVPS || failoverRoute.Reason != protocol.VoiceReasonHostOffline || failoverRoute.HostOnline || failoverRoute.KeyCoordinator != wantCoord {
		t.Fatalf("unexpected failover route on host disconnect: %+v (want coord=%d)", failoverRoute, wantCoord)
	}

	// Wait for game room grace window to expire: room stays alive (RoomClosed=false) and promotes GuestA!
	leftEvt, err := protocol.UnmarshalPayload[protocol.PeerLeftEvent](readUntilType(t, guestAWS, protocol.MsgPeerLeft))
	if err != nil {
		t.Fatal(err)
	}
	if leftEvt.RoomClosed {
		t.Fatalf("expected RoomClosed=false after host grace expiry while guests remain")
	}
	topoEvt, err := protocol.UnmarshalPayload[protocol.RoomTopologyUpdateEvent](readUntilType(t, guestAWS, protocol.MsgRoomTopologyUpdate))
	if err != nil {
		t.Fatal(err)
	}
	if topoEvt.OwnerPeerID != guestAJoined.PeerID || topoEvt.HubPeerID != guestAJoined.PeerID {
		t.Fatalf("expected GuestA %d promoted to owner+hub, got %+v", guestAJoined.PeerID, topoEvt)
	}
	_ = readUntilType(t, guestBWS, protocol.MsgPeerLeft)
	_ = readUntilType(t, guestBWS, protocol.MsgRoomTopologyUpdate)

	// 7. While new Hub has not started HostSFU yet (and even after game room closes), Guest A and Guest B MUST still be able to exchange UDP voice over VPS SFU!
	relayUDP, err := net.ResolveUDPAddr("udp4", udpAddr)
	if err != nil {
		t.Fatal(err)
	}
	udpA, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer udpA.Close()
	udpB, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer udpB.Close()

	for _, tc := range []struct {
		sock *net.UDPConn
		tok  uint64
		peer uint64
	}{
		{udpA, guestAVoice.RelayToken, guestAVoice.PeerID},
		{udpB, guestBVoice.RelayToken, guestBVoice.PeerID},
	} {
		_ = completeVoiceUDPHandshake(t, tc.sock, relayUDP, tc.tok, failoverRoute.VPSChannelID, tc.peer, 99, 0)
	}

	voicePayload := []byte("still-talking-after-host-left")
	_, _ = udpA.WriteToUDP(protocol.EncodeVoiceFrame(protocol.VoiceFrame{
		SessionToken: guestAVoice.RelayToken,
		ChannelID:    failoverRoute.VPSChannelID,
		SenderPeerID: guestAVoice.PeerID,
		Epoch:        1,
		Seq:          1,
		Payload:      voicePayload,
	}), relayUDP)

	buf := make([]byte, 256)
	_ = udpB.SetReadDeadline(time.Now().Add(2 * time.Second))
	n, _, err := udpB.ReadFromUDP(buf)
	if err != nil {
		t.Fatalf("Guest B did not receive voice frame after room close: %v", err)
	}
	gotFrame, err := protocol.DecodeVoiceFrame(buf[:n])
	if err != nil || gotFrame.SenderPeerID != guestAVoice.PeerID || !bytes.Equal(gotFrame.Payload, voicePayload) {
		t.Fatalf("unexpected voice frame after room close: frame=%+v err=%v", gotFrame, err)
	}

	// 8. When Guest A leaves voice, Guest B sees roster shrink to 1; when Guest B leaves,
	//    the empty room voice channel is hidden from /api/voice-channels listing.
	sendEnvelope(t, guestAWS, protocol.MsgVoiceLeave, protocol.VoiceLeaveRequest{ChannelID: "mc-voice"})
	var rosterAfterA protocol.VoiceRosterEvent
	for {
		var err error
		rosterAfterA, err = protocol.UnmarshalPayload[protocol.VoiceRosterEvent](readUntilType(t, guestBWS, protocol.MsgVoiceRoster))
		if err != nil {
			t.Fatal(err)
		}
		if len(rosterAfterA.Members) == 1 {
			break
		}
	}
	if rosterAfterA.Members[0].PeerID != guestBVoice.PeerID {
		t.Fatalf("expected only Guest B remaining in voice channel, got %+v", rosterAfterA.Members)
	}

	sendEnvelope(t, guestBWS, protocol.MsgVoiceLeave, protocol.VoiceLeaveRequest{ChannelID: "mc-voice"})
	sendEnvelope(t, guestBWS, protocol.MsgListVoiceChannels, protocol.ListVoiceChannelsRequest{})
	chList, _ := protocol.UnmarshalPayload[[]protocol.VoiceChannelSummary](readUntilType(t, guestBWS, protocol.MsgVoiceChannelList))
	for _, ch := range chList {
		if ch.ChannelID == "mc-voice" {
			t.Fatalf("expected surviving room voice channel mc-voice to be destroyed after last member left")
		}
	}
}

func TestRoomShelfCRUDPolicyGraceAndPullSignaling(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"
	cfg.ReconnectGrace = 90 * time.Millisecond

	srv := New(cfg)
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatal(err)
	}

	hostWS := dialTestWS(t, httpAddr)
	defer hostWS.Close()
	sendEnvelope(t, hostWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "shelf-room", Role: protocol.RoleHost, PlayerName: "Alice", WGPubKey: "h-wg",
	})
	hostJoined, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, hostWS, protocol.MsgRoomJoined))

	// 1. Host publishes a modpack before Guest A joins (with spoofed owner fields -> must be stamped by server).
	sendEnvelope(t, hostWS, protocol.MsgShelfPublish, protocol.ShelfPublishRequest{
		Item: protocol.ShelfItem{
			ShareID:     "sh-modpack",
			OwnerPeerID: 1234567,
			OwnerName:   "Spoofer",
			OwnerIP:     "10.10.0.99",
			Name:        "MC-Modpack-1.20.1",
			Kind:        "directory",
			Category:    "modpack",
			TotalBytes:  6_000_000_000,
			FileCount:   1428,
			RootHash:    "blake3:abc123",
			OwnerOnline: false,
		},
	})
	sync1, _ := protocol.UnmarshalPayload[protocol.ShelfSyncEvent](readUntilType(t, hostWS, protocol.MsgShelfSync))
	if len(sync1.Items) != 1 || sync1.Items[0].OwnerPeerID != hostJoined.PeerID || sync1.Items[0].OwnerName != "Alice" || sync1.Items[0].OwnerIP != "10.10.0.1" || !sync1.Items[0].OwnerOnline {
		t.Fatalf("unexpected shelf_sync after host publish: %+v", sync1)
	}

	// 2. Guest A joins -> automatically receives current MsgShelfSync right after MsgRoomJoined.
	guestAWS := dialTestWS(t, httpAddr)
	defer guestAWS.Close()
	sendEnvelope(t, guestAWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "shelf-room", Role: protocol.RoleGuest, PlayerName: "Bob", WGPubKey: "ga-wg",
	})
	guestAJoined, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, guestAWS, protocol.MsgRoomJoined))
	guestInitialShelf, _ := protocol.UnmarshalPayload[protocol.ShelfSyncEvent](readUntilType(t, guestAWS, protocol.MsgShelfSync))
	if len(guestInitialShelf.Items) != 1 || guestInitialShelf.Items[0].ShareID != "sh-modpack" {
		t.Fatalf("expected newly joined guest to receive shelf_sync, got %+v", guestInitialShelf)
	}

	// 3. Guest A publishes a save file; Host enforces HostOnly=true; Guest A's next publish is rejected.
	sendEnvelope(t, guestAWS, protocol.MsgShelfPublish, protocol.ShelfPublishRequest{
		Item: protocol.ShelfItem{
			ShareID:    "sh-save",
			Name:       "Day14-Save.zip",
			Kind:       "file",
			Category:   "save",
			TotalBytes: 42_000_000,
			FileCount:  1,
		},
	})
	sync2, _ := protocol.UnmarshalPayload[protocol.ShelfSyncEvent](readUntilType(t, hostWS, protocol.MsgShelfSync))
	if len(sync2.Items) != 2 {
		t.Fatalf("expected 2 shelf items, got %+v", sync2.Items)
	}
	_ = readUntilType(t, guestAWS, protocol.MsgShelfSync)

	// Guest cannot toggle policy.
	sendEnvelope(t, guestAWS, protocol.MsgShelfSetPolicy, protocol.ShelfSetPolicyRequest{HostOnly: true})
	errEnv := readUntilType(t, guestAWS, protocol.MsgError)
	ep, _ := protocol.UnmarshalPayload[protocol.ErrorPayload](errEnv)
	if ep.Code != "forbidden" {
		t.Fatalf("expected forbidden for guest shelf_set_policy, got %+v", ep)
	}

	// Host enables HostOnly=true.
	sendEnvelope(t, hostWS, protocol.MsgShelfSetPolicy, protocol.ShelfSetPolicyRequest{HostOnly: true})
	policySync, _ := protocol.UnmarshalPayload[protocol.ShelfSyncEvent](readUntilType(t, guestAWS, protocol.MsgShelfSync))
	if !policySync.HostOnly {
		t.Fatalf("expected HostOnly=true in shelf_sync")
	}
	_ = readUntilType(t, hostWS, protocol.MsgShelfSync)

	// Guest publish is now forbidden.
	sendEnvelope(t, guestAWS, protocol.MsgShelfPublish, protocol.ShelfPublishRequest{
		Item: protocol.ShelfItem{ShareID: "sh-blocked", Name: "blocked.zip", Kind: "file"},
	})
	ep2, _ := protocol.UnmarshalPayload[protocol.ErrorPayload](readUntilType(t, guestAWS, protocol.MsgError))
	if ep2.Code != "forbidden" {
		t.Fatalf("expected forbidden when publishing under HostOnly, got %+v", ep2)
	}

	// 4. Guest A sends ShelfPullRequest for Host's modpack -> Host receives stamped request -> grants -> Guest A receives grant.
	sendEnvelope(t, guestAWS, protocol.MsgShelfPullRequest, protocol.ShelfPullRequest{
		PullID:      "pull-1",
		ShareID:     "sh-modpack",
		OwnerPeerID: hostJoined.PeerID,
	})
	pullReq, _ := protocol.UnmarshalPayload[protocol.ShelfPullRequest](readUntilType(t, hostWS, protocol.MsgShelfPullRequest))
	if pullReq.FromPeerID != guestAJoined.PeerID || pullReq.FromName != "Bob" || pullReq.ShareID != "sh-modpack" {
		t.Fatalf("unexpected forwarded shelf_pull_request: %+v", pullReq)
	}

	sendEnvelope(t, hostWS, protocol.MsgShelfPullGrant, protocol.ShelfPullGrant{
		PullID:        "pull-1",
		ShareID:       "sh-modpack",
		TargetPeerID:  guestAJoined.PeerID,
		Port:          49123,
		TransferToken: "tok-xyz",
	})
	pullGrant, _ := protocol.UnmarshalPayload[protocol.ShelfPullGrant](readUntilType(t, guestAWS, protocol.MsgShelfPullGrant))
	if pullGrant.OwnerPeerID != hostJoined.PeerID || pullGrant.VirtualIP != "10.10.0.1" || pullGrant.Port != 49123 || pullGrant.TransferToken != "tok-xyz" {
		t.Fatalf("unexpected shelf_pull_grant: %+v", pullGrant)
	}

	// 5. Guest A disconnects abruptly -> during grace window sh-save is marked OwnerOnline=false;
	//    after grace expiry sh-save is permanently removed!
	_ = guestAWS.Close()

	graceSync, _ := protocol.UnmarshalPayload[protocol.ShelfSyncEvent](readUntilType(t, hostWS, protocol.MsgShelfSync))
	foundOfflineSave := false
	for _, it := range graceSync.Items {
		if it.ShareID == "sh-save" && !it.OwnerOnline {
			foundOfflineSave = true
		}
	}
	if !foundOfflineSave {
		t.Fatalf("expected sh-save marked OwnerOnline=false during grace, got %+v", graceSync.Items)
	}

	// After grace expiry, sh-save must be removed leaving only Host's sh-modpack.
	cleanedSync, _ := protocol.UnmarshalPayload[protocol.ShelfSyncEvent](readUntilType(t, hostWS, protocol.MsgShelfSync))
	if len(cleanedSync.Items) != 1 || cleanedSync.Items[0].ShareID != "sh-modpack" {
		t.Fatalf("expected sh-save removed after permanent departure, got %+v", cleanedSync.Items)
	}
}

func TestDirectTransferAndOnDemandGuestShortcutSignaling(t *testing.T) {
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

	hostWS := dialTestWS(t, httpAddr)
	defer hostWS.Close()
	sendEnvelope(t, hostWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "xfer-room", Role: protocol.RoleHost, PlayerName: "Host", WGPubKey: "host-wg",
		Endpoints: protocol.Endpoints{V4: "198.51.100.1:40000", NATType: protocol.NATPublic},
	})
	_ = readUntilType(t, hostWS, protocol.MsgRoomJoined)

	guestAWS := dialTestWS(t, httpAddr)
	defer guestAWS.Close()
	sendEnvelope(t, guestAWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "xfer-room", Role: protocol.RoleGuest, PlayerName: "GuestA", WGPubKey: "guestA-wg",
		Endpoints: protocol.Endpoints{V4: "203.0.113.10:51000", NATType: protocol.NATSymmetricSeq, PortStride: 1},
	})
	guestAJoined, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, guestAWS, protocol.MsgRoomJoined))

	guestBWS := dialTestWS(t, httpAddr)
	defer guestBWS.Close()
	sendEnvelope(t, guestBWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "xfer-room", Role: protocol.RoleGuest, PlayerName: "GuestB", WGPubKey: "guestB-wg",
		Endpoints: protocol.Endpoints{V4: "203.0.113.20:52000", NATType: protocol.NATSymmetricSeq, PortStride: 2},
	})
	guestBJoined, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, guestBWS, protocol.MsgRoomJoined))

	// 1. Direct transfer offer -> accept -> ready between Guest A and Guest B.
	sendEnvelope(t, guestAWS, protocol.MsgTransferOffer, protocol.TransferOffer{
		TransferID: "tr-001",
		TargetID:   guestBJoined.PeerID,
		Name:       "BaldursGate3-Patch.bin",
		Kind:       "file",
		TotalBytes: 256 * 1024 * 1024,
		FileCount:  1,
	})
	offer, _ := protocol.UnmarshalPayload[protocol.TransferOffer](readUntilType(t, guestBWS, protocol.MsgTransferOffer))
	if offer.FromPeerID != guestAJoined.PeerID || offer.FromName != "GuestA" || offer.TransferID != "tr-001" {
		t.Fatalf("unexpected transfer_offer: %+v", offer)
	}

	sendEnvelope(t, guestBWS, protocol.MsgTransferAccept, protocol.TransferAccept{
		TransferID: "tr-001",
		TargetID:   guestAJoined.PeerID,
	})
	accept, _ := protocol.UnmarshalPayload[protocol.TransferAccept](readUntilType(t, guestAWS, protocol.MsgTransferAccept))
	if accept.FromPeerID != guestBJoined.PeerID || accept.TransferID != "tr-001" {
		t.Fatalf("unexpected transfer_accept: %+v", accept)
	}

	sendEnvelope(t, guestAWS, protocol.MsgTransferReady, protocol.TransferReady{
		TransferID:    "tr-001",
		TargetID:      guestBJoined.PeerID,
		Port:          55443,
		TransferToken: "one-time-tok",
	})
	ready, _ := protocol.UnmarshalPayload[protocol.TransferReady](readUntilType(t, guestBWS, protocol.MsgTransferReady))
	if ready.FromPeerID != guestAJoined.PeerID || ready.VirtualIP != guestAJoined.AssignedIP || ready.Port != 55443 || ready.TransferToken != "one-time-tok" {
		t.Fatalf("unexpected transfer_ready: %+v", ready)
	}

	// 2. Guest A requests on-demand Guest<->Guest Shortcut to Guest B.
	//    BOTH sides must receive MsgShortcutSync (with peer WGPubKey/VirtualIP/Candidates)
	//    AND coordinated MsgPunchStart with negotiated Anti-Diagonal strategies!
	sendEnvelope(t, guestAWS, protocol.MsgShortcutRequest, protocol.ShortcutRequest{
		TargetPeerID: guestBJoined.PeerID,
		Reason:       "file_transfer",
	})

	syncA, _ := protocol.UnmarshalPayload[protocol.ShortcutSyncEvent](readUntilType(t, guestAWS, protocol.MsgShortcutSync))
	if syncA.Peer.PeerID != guestBJoined.PeerID || syncA.Peer.WGPubKey != "guestB-wg" || syncA.Peer.VirtualIP != guestBJoined.AssignedIP || len(syncA.Peer.Candidates) == 0 {
		t.Fatalf("unexpected shortcut_sync on Guest A: %+v", syncA)
	}
	syncB, _ := protocol.UnmarshalPayload[protocol.ShortcutSyncEvent](readUntilType(t, guestBWS, protocol.MsgShortcutSync))
	if syncB.Peer.PeerID != guestAJoined.PeerID || syncB.Peer.WGPubKey != "guestA-wg" || syncB.Peer.VirtualIP != guestAJoined.AssignedIP || len(syncB.Peer.Candidates) == 0 {
		t.Fatalf("unexpected shortcut_sync on Guest B: %+v", syncB)
	}

	punchA, _ := protocol.UnmarshalPayload[protocol.PunchStartEvent](readUntilType(t, guestAWS, protocol.MsgPunchStart))
	if punchA.TargetID != guestBJoined.PeerID || punchA.Strategy != protocol.PunchAntiDiagUp || punchA.PeerPortStride != 2 || punchA.LocalStride != 1 {
		t.Fatalf("unexpected shortcut punch_start on Guest A: %+v", punchA)
	}
	punchB, _ := protocol.UnmarshalPayload[protocol.PunchStartEvent](readUntilType(t, guestBWS, protocol.MsgPunchStart))
	if punchB.TargetID != guestAJoined.PeerID || punchB.Strategy != protocol.PunchAntiDiagDown || punchB.PeerPortStride != 1 || punchB.LocalStride != 2 {
		t.Fatalf("unexpected shortcut punch_start on Guest B: %+v", punchB)
	}

	// 3. Shortcut teardown forwards stamped FromPeerID.
	sendEnvelope(t, guestAWS, protocol.MsgShortcutTeardown, protocol.ShortcutTeardown{
		TargetPeerID: guestBJoined.PeerID,
	})
	teardown, _ := protocol.UnmarshalPayload[protocol.ShortcutTeardown](readUntilType(t, guestBWS, protocol.MsgShortcutTeardown))
	if teardown.FromPeerID != guestAJoined.PeerID {
		t.Fatalf("unexpected shortcut_teardown: %+v", teardown)
	}

	// 4. Transfer reject & cancel forward stamped FromPeerID.
	sendEnvelope(t, guestBWS, protocol.MsgTransferReject, protocol.TransferReject{
		TransferID: "tr-002", TargetID: guestAJoined.PeerID, Reason: "disk_full",
	})
	rej, _ := protocol.UnmarshalPayload[protocol.TransferReject](readUntilType(t, guestAWS, protocol.MsgTransferReject))
	if rej.FromPeerID != guestBJoined.PeerID || rej.Reason != "disk_full" {
		t.Fatalf("unexpected transfer_reject: %+v", rej)
	}

	sendEnvelope(t, guestAWS, protocol.MsgTransferCancel, protocol.TransferCancel{
		TransferID: "tr-001", TargetID: guestBJoined.PeerID, Reason: "user_canceled",
	})
	can, _ := protocol.UnmarshalPayload[protocol.TransferCancel](readUntilType(t, guestBWS, protocol.MsgTransferCancel))
	if can.FromPeerID != guestAJoined.PeerID || can.Reason != "user_canceled" {
		t.Fatalf("unexpected transfer_cancel: %+v", can)
	}
}

func TestVoiceLeaveKeepsGameRoomAndShelfUnpublishPermissions(t *testing.T) {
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

	hostWS := dialTestWS(t, httpAddr)
	defer hostWS.Close()
	sendEnvelope(t, hostWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "keep-room", Role: protocol.RoleHost, PlayerName: "Host", WGPubKey: "h-wg",
	})
	_ = readUntilType(t, hostWS, protocol.MsgRoomJoined)

	g1WS := dialTestWS(t, httpAddr)
	defer g1WS.Close()
	sendEnvelope(t, g1WS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "keep-room", Role: protocol.RoleGuest, PlayerName: "G1", WGPubKey: "g1-wg",
	})
	g1Joined, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, g1WS, protocol.MsgRoomJoined))

	g2WS := dialTestWS(t, httpAddr)
	defer g2WS.Close()
	sendEnvelope(t, g2WS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "keep-room", Role: protocol.RoleGuest, PlayerName: "G2", WGPubKey: "g2-wg",
	})
	_ = readUntilType(t, g2WS, protocol.MsgRoomJoined)

	// G1 joins voice, then leaves voice -> must NOT be kicked out of the game room!
	sendEnvelope(t, g1WS, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{ChannelID: "keep-room", VoicePubKey: "g1-vpk"})
	_ = readUntilType(t, g1WS, protocol.MsgVoiceJoined)
	sendEnvelope(t, g1WS, protocol.MsgVoiceLeave, protocol.VoiceLeaveRequest{ChannelID: "keep-room"})

	// G1 can still publish to the room's shelf because G1 is still in the game room.
	sendEnvelope(t, g1WS, protocol.MsgShelfPublish, protocol.ShelfPublishRequest{
		Item: protocol.ShelfItem{ShareID: "g1-item", Name: "map.zip", Kind: "file"},
	})
	syncEvt, _ := protocol.UnmarshalPayload[protocol.ShelfSyncEvent](readUntilType(t, g1WS, protocol.MsgShelfSync))
	if len(syncEvt.Items) != 1 || syncEvt.Items[0].OwnerPeerID != g1Joined.PeerID {
		t.Fatalf("expected G1 to remain in game room after MsgVoiceLeave, got shelf sync: %+v", syncEvt)
	}
	_ = readUntilType(t, hostWS, protocol.MsgShelfSync)
	_ = readUntilType(t, g2WS, protocol.MsgShelfSync)

	// G2 cannot unpublish G1's item -> forbidden.
	sendEnvelope(t, g2WS, protocol.MsgShelfUnpublish, protocol.ShelfUnpublishRequest{ShareID: "g1-item"})
	ep, _ := protocol.UnmarshalPayload[protocol.ErrorPayload](readUntilType(t, g2WS, protocol.MsgError))
	if ep.Code != "forbidden" {
		t.Fatalf("expected forbidden when G2 tries to unpublish G1's item, got %+v", ep)
	}

	// Host CAN unpublish G1's item -> succeeds and broadcasts empty shelf.
	sendEnvelope(t, hostWS, protocol.MsgShelfUnpublish, protocol.ShelfUnpublishRequest{ShareID: "g1-item"})
	emptySync, _ := protocol.UnmarshalPayload[protocol.ShelfSyncEvent](readUntilType(t, g1WS, protocol.MsgShelfSync))
	if len(emptySync.Items) != 0 {
		t.Fatalf("expected host unpublish to remove G1's item, got %+v", emptySync.Items)
	}
}

func TestVoicePasswordProtectedRoomSurvivalWithTokenAndGrace(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"
	cfg.GroupSecret = "party-secret"
	cfg.ReconnectGrace = 60 * time.Millisecond

	srv := New(cfg)
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatal(err)
	}

	hostWS := dialTestWS(t, httpAddr)
	defer hostWS.Close()
	sendEnvelope(t, hostWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "secret-party", GroupSecret: "party-secret", RoomPass: "hunter2",
		Role: protocol.RoleHost, PlayerName: "Host", WGPubKey: "h-wg",
	})
	_ = readUntilType(t, hostWS, protocol.MsgRoomJoined)

	guestAWS := dialTestWS(t, httpAddr)
	sendEnvelope(t, guestAWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "secret-party", GroupSecret: "party-secret", RoomPass: "hunter2",
		Role: protocol.RoleGuest, PlayerName: "GuestA", WGPubKey: "ga-wg",
	})
	_ = readUntilType(t, guestAWS, protocol.MsgRoomJoined)

	guestBWS := dialTestWS(t, httpAddr)
	sendEnvelope(t, guestBWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "secret-party", GroupSecret: "party-secret", RoomPass: "hunter2",
		Role: protocol.RoleGuest, PlayerName: "GuestB", WGPubKey: "gb-wg",
	})
	_ = readUntilType(t, guestBWS, protocol.MsgRoomJoined)

	// Join password-protected room voice channel and receive SurvivalTokens.
	sendEnvelope(t, hostWS, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{ChannelID: "secret-party", VoicePubKey: "h-vpk"})
	hostVoice, _ := protocol.UnmarshalPayload[protocol.VoiceJoinedResponse](readUntilType(t, hostWS, protocol.MsgVoiceJoined))
	if len(hostVoice.SurvivalToken) != 32 {
		t.Fatalf("expected 32-char hex SurvivalToken for host, got %q", hostVoice.SurvivalToken)
	}

	sendEnvelope(t, guestAWS, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{ChannelID: "secret-party", VoicePubKey: "ga-vpk"})
	guestAVoice, _ := protocol.UnmarshalPayload[protocol.VoiceJoinedResponse](readUntilType(t, guestAWS, protocol.MsgVoiceJoined))
	if len(guestAVoice.SurvivalToken) != 32 {
		t.Fatalf("expected 32-char hex SurvivalToken for GuestA, got %q", guestAVoice.SurvivalToken)
	}

	sendEnvelope(t, guestBWS, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{ChannelID: "secret-party", VoicePubKey: "gb-vpk"})
	guestBVoice, _ := protocol.UnmarshalPayload[protocol.VoiceJoinedResponse](readUntilType(t, guestBWS, protocol.MsgVoiceJoined))
	if len(guestBVoice.SurvivalToken) != 32 {
		t.Fatalf("expected 32-char hex SurvivalToken for GuestB, got %q", guestBVoice.SurvivalToken)
	}

	// Verify VoiceChannelSummary exposes HasPassword=true.
	req, _ := http.NewRequest(http.MethodGet, "http://"+httpAddr+"/api/voice-channels", nil)
	req.Header.Set(protocol.GroupSecretHeader, "party-secret")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var summaries []protocol.VoiceChannelSummary
	if err := json.NewDecoder(resp.Body).Decode(&summaries); err != nil {
		resp.Body.Close()
		t.Fatal(err)
	}
	resp.Body.Close()
	foundSecret := false
	for _, s := range summaries {
		if s.ChannelID == "secret-party" {
			foundSecret = true
			if !s.HasPassword {
				t.Fatalf("expected HasPassword=true on room voice summary, got %+v", s)
			}
		}
	}
	if !foundSecret {
		t.Fatalf("expected secret-party in /api/voice-channels, got %+v", summaries)
	}

	// Host leaves room -> room survives with GuestA & GuestB promoted; then GuestA & GuestB also
	// leave the game room (while remaining in voice) -> room closes (0 members), triggering
	// onRoomClosedVoice which sets SurviveUntil = now + 30s while GuestA & GuestB are still in voice.
	sendEnvelope(t, hostWS, protocol.MsgLeaveRoom, nil)
	leftA, _ := protocol.UnmarshalPayload[protocol.PeerLeftEvent](readUntilType(t, guestAWS, protocol.MsgPeerLeft))
	if leftA.RoomClosed {
		t.Fatalf("expected RoomClosed=false on GuestA while guests remain")
	}
	_ = readUntilType(t, guestBWS, protocol.MsgPeerLeft)
	_ = hostWS.Close()

	sendEnvelope(t, guestAWS, protocol.MsgLeaveRoom, nil)
	sendEnvelope(t, guestBWS, protocol.MsgLeaveRoom, nil)
	closeDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(closeDeadline) {
		if rooms, _ := srv.lobby.Stats(); rooms == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if rooms, _ := srv.lobby.Stats(); rooms != 0 {
		t.Fatalf("expected room closed after all members sent MsgLeaveRoom, rooms=%d", rooms)
	}

	// Simulate Race 2 & 3: BOTH guests close their game-room WS connections before either
	// opens a standalone voice WS, dropping ch.Members temporarily to 0 inside SurviveUntil.
	_ = guestAWS.Close()
	_ = guestBWS.Close()

	// Wait until server processes all WS disconnects and ch.Members drops to 0 while channel survives.
	deadline := time.Now().Add(2 * time.Second)
	channelSurvivedEmpty := false
	for time.Now().Before(deadline) {
		srv.voice.mu.RLock()
		ch := srv.voice.channels["secret-party"]
		if ch != nil && len(ch.Members) == 0 {
			channelSurvivedEmpty = true
			srv.voice.mu.RUnlock()
			break
		}
		srv.voice.mu.RUnlock()
		time.Sleep(10 * time.Millisecond)
	}
	if !channelSurvivedEmpty {
		t.Fatalf("expected secret-party voice channel to survive while temporarily empty inside SurviveUntil")
	}

	// Stranger with valid GroupSecret but NO SurvivalToken (or wrong token) MUST be rejected!
	strangerWS := dialTestWS(t, httpAddr)
	defer strangerWS.Close()
	sendEnvelope(t, strangerWS, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{
		ChannelID:     "secret-party",
		GroupSecret:   "party-secret",
		SurvivalToken: "deadbeef",
		PlayerName:    "Stranger",
		VoicePubKey:   "stranger-vpk",
	})
	strangerErr, _ := protocol.UnmarshalPayload[protocol.ErrorPayload](readUntilType(t, strangerWS, protocol.MsgError))
	if strangerErr.Code != "invalid_password" {
		t.Fatalf("expected invalid_password for stranger on surviving password room, got %+v", strangerErr)
	}

	// Guest A reconnects via standalone WS using SurvivalToken -> MUST succeed (no ErrRoomNotFound / ErrInvalidPassword)!
	standaloneA := dialTestWS(t, httpAddr)
	defer standaloneA.Close()
	sendEnvelope(t, standaloneA, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{
		ChannelID:     "secret-party",
		GroupSecret:   "party-secret",
		SurvivalToken: guestAVoice.SurvivalToken,
		PlayerName:    "GuestA",
		VoicePubKey:   "ga-vpk",
	})
	rejoinedA, err := protocol.UnmarshalPayload[protocol.VoiceJoinedResponse](readUntilType(t, standaloneA, protocol.MsgVoiceJoined))
	if err != nil {
		t.Fatal(err)
	}
	if rejoinedA.Route.ActiveHub != protocol.VoiceHubVPS || rejoinedA.SurvivalToken == "" || len(rejoinedA.Members) != 1 {
		t.Fatalf("unexpected standalone GuestA rejoin response: %+v", rejoinedA)
	}

	// Guest B also reconnects via standalone WS using SurvivalToken -> sees 2 members!
	standaloneB := dialTestWS(t, httpAddr)
	defer standaloneB.Close()
	sendEnvelope(t, standaloneB, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{
		ChannelID:     "secret-party",
		GroupSecret:   "party-secret",
		SurvivalToken: guestBVoice.SurvivalToken,
		PlayerName:    "GuestB",
		VoicePubKey:   "gb-vpk",
	})
	rejoinedB, err := protocol.UnmarshalPayload[protocol.VoiceJoinedResponse](readUntilType(t, standaloneB, protocol.MsgVoiceJoined))
	if err != nil {
		t.Fatal(err)
	}
	if len(rejoinedB.Members) != 2 {
		t.Fatalf("expected 2 members after GuestB standalone rejoin, got %+v", rejoinedB.Members)
	}
}

func TestVoiceSurvivalGraceCleanupTimerDeletesEmptyChannel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"

	srv := New(cfg)
	srv.voiceSurvivalGrace = 80 * time.Millisecond
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatal(err)
	}

	hostWS := dialTestWS(t, httpAddr)
	defer hostWS.Close()
	sendEnvelope(t, hostWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "ephemeral-voice", Role: protocol.RoleHost, PlayerName: "Host", WGPubKey: "h-wg",
	})
	_ = readUntilType(t, hostWS, protocol.MsgRoomJoined)

	guestWS := dialTestWS(t, httpAddr)
	sendEnvelope(t, guestWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "ephemeral-voice", Role: protocol.RoleGuest, PlayerName: "Guest", WGPubKey: "g-wg",
	})
	_ = readUntilType(t, guestWS, protocol.MsgRoomJoined)

	sendEnvelope(t, guestWS, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{ChannelID: "ephemeral-voice", VoicePubKey: "g-vpk"})
	guestVoice, _ := protocol.UnmarshalPayload[protocol.VoiceJoinedResponse](readUntilType(t, guestWS, protocol.MsgVoiceJoined))

	// Host and Guest both leave game room (Guest stays in voice) -> room closes -> SurviveUntil = now + 80ms + cleanup timer scheduled.
	sendEnvelope(t, hostWS, protocol.MsgLeaveRoom, nil)
	_ = readUntilType(t, guestWS, protocol.MsgPeerLeft)
	sendEnvelope(t, guestWS, protocol.MsgLeaveRoom, nil)
	closeDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(closeDeadline) {
		if rooms, _ := srv.lobby.Stats(); rooms == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Guest disconnects immediately -> channel becomes empty during grace window.
	_ = guestWS.Close()

	// Wait for the 80ms survival grace cleanup timer to reap the empty channel.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		srv.voice.mu.RLock()
		_, stillThere := srv.voice.channels["ephemeral-voice"]
		srv.voice.mu.RUnlock()
		if !stillThere {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	srv.voice.mu.RLock()
	_, stillThere := srv.voice.channels["ephemeral-voice"]
	srv.voice.mu.RUnlock()
	if stillThere {
		t.Fatalf("expected empty surviving voice channel to be garbage-collected after SurviveUntil")
	}

	// Attempting to join after expiry returns room_not_found.
	lateWS := dialTestWS(t, httpAddr)
	defer lateWS.Close()
	sendEnvelope(t, lateWS, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{
		ChannelID:     "ephemeral-voice",
		SurvivalToken: guestVoice.SurvivalToken,
		PlayerName:    "LateGuest",
		VoicePubKey:   "late-vpk",
	})
	lateErr, _ := protocol.UnmarshalPayload[protocol.ErrorPayload](readUntilType(t, lateWS, protocol.MsgError))
	if lateErr.Code != "room_not_found" {
		t.Fatalf("expected room_not_found after survival grace expiry, got %+v", lateErr)
	}
}

func TestVoiceLeaveBroadcastsRosterBeforeRouteAndEnforcesKeyCoordinator(t *testing.T) {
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

	hostWS := dialTestWS(t, httpAddr)
	defer hostWS.Close()
	sendEnvelope(t, hostWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "coord-room", Role: protocol.RoleHost, PlayerName: "Host", WGPubKey: "h-wg",
	})
	hostJoined, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, hostWS, protocol.MsgRoomJoined))

	guestAWS := dialTestWS(t, httpAddr)
	defer guestAWS.Close()
	sendEnvelope(t, guestAWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "coord-room", Role: protocol.RoleGuest, PlayerName: "GuestA", WGPubKey: "ga-wg",
	})
	guestAJoined, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, guestAWS, protocol.MsgRoomJoined))

	guestBWS := dialTestWS(t, httpAddr)
	defer guestBWS.Close()
	sendEnvelope(t, guestBWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "coord-room", Role: protocol.RoleGuest, PlayerName: "GuestB", WGPubKey: "gb-wg",
	})
	guestBJoined, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, guestBWS, protocol.MsgRoomJoined))

	sendEnvelope(t, hostWS, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{ChannelID: "coord-room", VoicePubKey: "h-vpk"})
	_ = readUntilType(t, hostWS, protocol.MsgVoiceJoined)
	sendEnvelope(t, guestAWS, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{ChannelID: "coord-room", VoicePubKey: "ga-vpk"})
	_ = readUntilType(t, guestAWS, protocol.MsgVoiceJoined)
	sendEnvelope(t, guestBWS, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{ChannelID: "coord-room", VoicePubKey: "gb-vpk"})
	_ = readUntilType(t, guestBWS, protocol.MsgVoiceJoined)
	// Drain GuestB join roster broadcast on GuestA.
	_ = readUntilType(t, guestAWS, protocol.MsgVoiceRoster)

	// Host is KeyCoordinator: GuestA attempting key distribute MUST be rejected with unauthorized.
	sendEnvelope(t, guestAWS, protocol.MsgVoiceKeyDistribute, protocol.VoiceKeyDistribute{
		ChannelID: "coord-room", TargetPeerID: guestBJoined.PeerID, Epoch: 1, NonceBase64: "bm9uY2U=", SealedKeyB64: "c2VhbGVk",
	})
	errPayload, _ := protocol.UnmarshalPayload[protocol.ErrorPayload](readUntilType(t, guestAWS, protocol.MsgError))
	if errPayload.Code != "unauthorized" {
		t.Fatalf("expected unauthorized for non-coordinator GuestA, got %+v", errPayload)
	}

	// Host (KeyCoordinator) distributes key to GuestA -> succeeds.
	sendEnvelope(t, hostWS, protocol.MsgVoiceKeyDistribute, protocol.VoiceKeyDistribute{
		ChannelID: "coord-room", TargetPeerID: guestAJoined.PeerID, Epoch: 1, NonceBase64: "bm9uY2U=", SealedKeyB64: "aG9zdC1rZXk=",
	})
	kEvt, _ := protocol.UnmarshalPayload[protocol.VoiceKeyDistribute](readUntilType(t, guestAWS, protocol.MsgVoiceKeyDistribute))
	if kEvt.FromPeerID != hostJoined.PeerID {
		t.Fatalf("expected key from host %d, got %+v", hostJoined.PeerID, kEvt)
	}

	// Host leaves voice -> remaining guests MUST receive MsgVoiceRoster STRICTLY BEFORE MsgVoiceRouteUpdate!
	sendEnvelope(t, hostWS, protocol.MsgVoiceLeave, protocol.VoiceLeaveRequest{ChannelID: "coord-room"})

	var seqA []protocol.MessageType
	var routeAfterLeave protocol.VoiceRouteUpdate
	for len(seqA) < 2 {
		env := readEnvelope(t, guestAWS)
		if env.Type == protocol.MsgVoiceRoster || env.Type == protocol.MsgVoiceRouteUpdate {
			seqA = append(seqA, env.Type)
			if env.Type == protocol.MsgVoiceRouteUpdate {
				routeAfterLeave, _ = protocol.UnmarshalPayload[protocol.VoiceRouteUpdate](env)
			}
		}
	}
	if seqA[0] != protocol.MsgVoiceRoster || seqA[1] != protocol.MsgVoiceRouteUpdate {
		t.Fatalf("expected MsgVoiceRoster strictly before MsgVoiceRouteUpdate on leave, got order %v", seqA)
	}

	wantNewCoord := guestAJoined.PeerID
	if guestBJoined.PeerID < wantNewCoord {
		wantNewCoord = guestBJoined.PeerID
	}
	if routeAfterLeave.KeyCoordinator != wantNewCoord {
		t.Fatalf("expected newly elected KeyCoordinator=%d, got %+v", wantNewCoord, routeAfterLeave)
	}
}

func TestVoiceHostSFUDegradationAndRecovery(t *testing.T) {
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

	hostWS := dialTestWS(t, httpAddr)
	defer hostWS.Close()
	sendEnvelope(t, hostWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "deg-room", Role: protocol.RoleHost, PlayerName: "Host", WGPubKey: "h-wg",
	})
	_ = readUntilType(t, hostWS, protocol.MsgRoomJoined)

	guestAWS := dialTestWS(t, httpAddr)
	defer guestAWS.Close()
	sendEnvelope(t, guestAWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "deg-room", Role: protocol.RoleGuest, PlayerName: "GuestA", WGPubKey: "ga-wg",
	})
	guestAJoined, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, guestAWS, protocol.MsgRoomJoined))

	guestBWS := dialTestWS(t, httpAddr)
	defer guestBWS.Close()
	sendEnvelope(t, guestBWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "deg-room", Role: protocol.RoleGuest, PlayerName: "GuestB", WGPubKey: "gb-wg",
	})
	_ = readUntilType(t, guestBWS, protocol.MsgRoomJoined)

	sendEnvelope(t, hostWS, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{ChannelID: "deg-room", VoicePubKey: "h-vpk"})
	_ = readUntilType(t, hostWS, protocol.MsgVoiceJoined)
	sendEnvelope(t, guestAWS, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{ChannelID: "deg-room", VoicePubKey: "ga-vpk"})
	_ = readUntilType(t, guestAWS, protocol.MsgVoiceJoined)
	sendEnvelope(t, guestBWS, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{ChannelID: "deg-room", VoicePubKey: "gb-vpk"})
	_ = readUntilType(t, guestBWS, protocol.MsgVoiceJoined)

	// 1. Host advertises Ready=true -> switches to Host SFU (host_direct).
	sendEnvelope(t, hostWS, protocol.MsgVoiceHostStatus, protocol.VoiceHostStatusReport{
		ChannelID: "deg-room", HostVoicePort: 48200, Ready: true,
	})
	r1, _ := protocol.UnmarshalPayload[protocol.VoiceRouteUpdate](readUntilType(t, guestAWS, protocol.MsgVoiceRouteUpdate))
	if r1.ActiveHub != protocol.VoiceHubHost || r1.Reason != protocol.VoiceReasonHostDirect {
		t.Fatalf("expected host_direct, got %+v", r1)
	}
	_ = readUntilType(t, guestBWS, protocol.MsgVoiceRouteUpdate)
	_ = readUntilType(t, hostWS, protocol.MsgVoiceRouteUpdate)

	// 2. Both GuestA and GuestB report Degraded=true -> switches to VPS (host_degraded).
	sendEnvelope(t, guestAWS, protocol.MsgVoiceHostStatus, protocol.VoiceHostStatusReport{
		ChannelID: "deg-room", Degraded: true,
	})
	r2, _ := protocol.UnmarshalPayload[protocol.VoiceRouteUpdate](readUntilType(t, guestAWS, protocol.MsgVoiceRouteUpdate))
	if r2.ActiveHub != protocol.VoiceHubVPS || r2.Reason != protocol.VoiceReasonHostDegraded {
		t.Fatalf("expected host_degraded on VPS, got %+v", r2)
	}
	_ = readUntilType(t, guestBWS, protocol.MsgVoiceRouteUpdate)
	_ = readUntilType(t, hostWS, protocol.MsgVoiceRouteUpdate)

	sendEnvelope(t, guestBWS, protocol.MsgVoiceHostStatus, protocol.VoiceHostStatusReport{
		ChannelID: "deg-room", Degraded: true,
	})
	// Sync via ping on guestBWS so GuestB's Degraded=true is guaranteed processed before GuestA recovers.
	sendEnvelope(t, guestBWS, protocol.MsgPing, nil)
	_ = readUntilType(t, guestBWS, protocol.MsgPong)

	// 3. GuestA recovers (Degraded=false), but GuestB is still degraded -> stays on VPS.
	sendEnvelope(t, guestAWS, protocol.MsgVoiceHostStatus, protocol.VoiceHostStatusReport{
		ChannelID: "deg-room", Degraded: false,
	})
	// Sync via ping to ensure server processed GuestA's Degraded=false before checking state.
	sendEnvelope(t, guestAWS, protocol.MsgPing, nil)
	_ = readUntilType(t, guestAWS, protocol.MsgPong)

	srv.voice.mu.RLock()
	ch := srv.voice.channels["deg-room"]
	hubWhileBDegraded := ch.ActiveHub
	degCount := len(ch.DegradedPeers)
	srv.voice.mu.RUnlock()
	if hubWhileBDegraded != protocol.VoiceHubVPS || degCount != 1 {
		t.Fatalf("expected VPS while GuestB still degraded, got hub=%s degCount=%d", hubWhileBDegraded, degCount)
	}

	// 4. GuestB recovers (Degraded=false) -> all DegradedPeers cleared -> restores VoiceHubHost!
	sendEnvelope(t, guestBWS, protocol.MsgVoiceHostStatus, protocol.VoiceHostStatusReport{
		ChannelID: "deg-room", Degraded: false,
	})
	r3, _ := protocol.UnmarshalPayload[protocol.VoiceRouteUpdate](readUntilType(t, guestAWS, protocol.MsgVoiceRouteUpdate))
	if r3.ActiveHub != protocol.VoiceHubHost || r3.Reason != protocol.VoiceReasonHostDirect {
		t.Fatalf("expected automatic recovery to host_direct, got %+v", r3)
	}
	_ = readUntilType(t, guestBWS, protocol.MsgVoiceRouteUpdate)
	_ = readUntilType(t, hostWS, protocol.MsgVoiceRouteUpdate)

	// 5. GuestA reports Degraded=true again, then leaves voice -> leaving removes GuestA from
	//    DegradedPeers and automatically restores VoiceHubHost for remaining members!
	sendEnvelope(t, guestAWS, protocol.MsgVoiceHostStatus, protocol.VoiceHostStatusReport{
		ChannelID: "deg-room", Degraded: true,
	})
	r4, _ := protocol.UnmarshalPayload[protocol.VoiceRouteUpdate](readUntilType(t, guestBWS, protocol.MsgVoiceRouteUpdate))
	if r4.ActiveHub != protocol.VoiceHubVPS || r4.Reason != protocol.VoiceReasonHostDegraded {
		t.Fatalf("expected host_degraded, got %+v", r4)
	}
	_ = readUntilType(t, hostWS, protocol.MsgVoiceRouteUpdate)

	sendEnvelope(t, guestAWS, protocol.MsgVoiceLeave, protocol.VoiceLeaveRequest{ChannelID: "deg-room"})
	r5, _ := protocol.UnmarshalPayload[protocol.VoiceRouteUpdate](readUntilType(t, guestBWS, protocol.MsgVoiceRouteUpdate))
	if r5.ActiveHub != protocol.VoiceHubHost || r5.Reason != protocol.VoiceReasonHostDirect {
		t.Fatalf("expected recovery to host_direct after degraded guest left, got %+v", r5)
	}

	// 6. Verify stale (>30s) DegradedPeers entries are pruned automatically on recompute.
	srv.voice.mu.Lock()
	ch = srv.voice.channels["deg-room"]
	ch.DegradedPeers[guestAJoined.PeerID] = time.Now().Add(-35 * time.Second)
	ch.recomputeRouteLocked()
	staleCount := len(ch.DegradedPeers)
	recoveredHub := ch.ActiveHub
	srv.voice.mu.Unlock()
	if staleCount != 0 || recoveredHub != protocol.VoiceHubHost {
		t.Fatalf("expected stale degraded peer pruned and hub=host, got count=%d hub=%s", staleCount, recoveredHub)
	}
}

func TestShelfSSRFProtectionOwnershipValidationAndUnsafeNames(t *testing.T) {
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

	hostWS := dialTestWS(t, httpAddr)
	defer hostWS.Close()
	sendEnvelope(t, hostWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "ssrf-room", Role: protocol.RoleHost, PlayerName: "Host", WGPubKey: "h-wg",
	})
	hostJoined, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, hostWS, protocol.MsgRoomJoined))

	guestAWS := dialTestWS(t, httpAddr)
	defer guestAWS.Close()
	sendEnvelope(t, guestAWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "ssrf-room", Role: protocol.RoleGuest, PlayerName: "GuestA", WGPubKey: "ga-wg",
	})
	guestAJoined, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, guestAWS, protocol.MsgRoomJoined))

	guestBWS := dialTestWS(t, httpAddr)
	defer guestBWS.Close()
	sendEnvelope(t, guestBWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "ssrf-room", Role: protocol.RoleGuest, PlayerName: "GuestB", WGPubKey: "gb-wg",
	})
	guestBJoined, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, guestBWS, protocol.MsgRoomJoined))

	// 1. Unsafe shelf item names MUST be rejected.
	for _, badName := range []string{
		"../evil.zip",
		"sub/dir.zip",
		`sub\dir.zip`,
		"/etc/passwd",
		"C:evil.exe",
		"file:stream",
		"CON",
		"NUL.txt",
		"COM1",
		"..",
	} {
		sendEnvelope(t, hostWS, protocol.MsgShelfPublish, protocol.ShelfPublishRequest{
			Item: protocol.ShelfItem{ShareID: "sh-bad", Name: badName, Kind: "file"},
		})
		ep, _ := protocol.UnmarshalPayload[protocol.ErrorPayload](readUntilType(t, hostWS, protocol.MsgError))
		if ep.Code != "invalid_input" {
			t.Fatalf("name %q: expected invalid_input, got %+v", badName, ep)
		}
	}

	// Publish valid item owned by Host.
	sendEnvelope(t, hostWS, protocol.MsgShelfPublish, protocol.ShelfPublishRequest{
		Item: protocol.ShelfItem{ShareID: "sh-valid", Name: "ValidPack-1.0.zip", Kind: "file"},
	})
	_ = readUntilType(t, hostWS, protocol.MsgShelfSync)
	_ = readUntilType(t, guestAWS, protocol.MsgShelfSync)
	_ = readUntilType(t, guestBWS, protocol.MsgShelfSync)

	// 2. Ownership check: GuestB cannot grant pull for Host's shelf item -> forbidden.
	sendEnvelope(t, guestBWS, protocol.MsgShelfPullGrant, protocol.ShelfPullGrant{
		PullID:        "pull-spoof",
		ShareID:       "sh-valid",
		TargetPeerID:  guestAJoined.PeerID,
		VirtualIP:     "169.254.169.254",
		Port:          80,
		TransferToken: "evil-tok",
	})
	ep, _ := protocol.UnmarshalPayload[protocol.ErrorPayload](readUntilType(t, guestBWS, protocol.MsgError))
	if ep.Code != "forbidden" {
		t.Fatalf("expected forbidden when non-owner grants shelf pull, got %+v", ep)
	}

	// 3. SSRF protection on ShelfPullGrant: Host spoofs VirtualIP -> server UNCONDITIONALLY overwrites to 10.10.0.1!
	sendEnvelope(t, hostWS, protocol.MsgShelfPullGrant, protocol.ShelfPullGrant{
		PullID:        "pull-ssrf",
		ShareID:       "sh-valid",
		TargetPeerID:  guestAJoined.PeerID,
		VirtualIP:     "169.254.169.254",
		Port:          49000,
		TransferToken: "tok-1",
	})
	grant, _ := protocol.UnmarshalPayload[protocol.ShelfPullGrant](readUntilType(t, guestAWS, protocol.MsgShelfPullGrant))
	if grant.VirtualIP != hostJoined.AssignedIP || grant.OwnerPeerID != hostJoined.PeerID {
		t.Fatalf("SSRF vulnerability: expected server-overwritten VirtualIP=%s, got %+v", hostJoined.AssignedIP, grant)
	}

	// 4. SSRF protection on TransferReady: GuestA spoofs VirtualIP -> server UNCONDITIONALLY overwrites!
	sendEnvelope(t, guestAWS, protocol.MsgTransferReady, protocol.TransferReady{
		TransferID:    "tr-ssrf",
		TargetID:      guestBJoined.PeerID,
		VirtualIP:     "127.0.0.1",
		Port:          50000,
		TransferToken: "tok-2",
	})
	ready, _ := protocol.UnmarshalPayload[protocol.TransferReady](readUntilType(t, guestBWS, protocol.MsgTransferReady))
	if ready.VirtualIP != guestAJoined.AssignedIP || ready.FromPeerID != guestAJoined.PeerID {
		t.Fatalf("SSRF vulnerability: expected server-overwritten VirtualIP=%s, got %+v", guestAJoined.AssignedIP, ready)
	}
}

func TestShortcutRejectsHostCallerOrTarget(t *testing.T) {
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

	hostWS := dialTestWS(t, httpAddr)
	defer hostWS.Close()
	sendEnvelope(t, hostWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "sc-room", Role: protocol.RoleHost, PlayerName: "Host", WGPubKey: "h-wg",
	})
	hostJoined, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, hostWS, protocol.MsgRoomJoined))

	guestAWS := dialTestWS(t, httpAddr)
	defer guestAWS.Close()
	sendEnvelope(t, guestAWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "sc-room", Role: protocol.RoleGuest, PlayerName: "GuestA", WGPubKey: "ga-wg",
	})
	guestAJoined, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, guestAWS, protocol.MsgRoomJoined))

	// Guest targeting Host -> invalid_input.
	sendEnvelope(t, guestAWS, protocol.MsgShortcutRequest, protocol.ShortcutRequest{
		TargetPeerID: hostJoined.PeerID,
		Reason:       "file_transfer",
	})
	ep1, _ := protocol.UnmarshalPayload[protocol.ErrorPayload](readUntilType(t, guestAWS, protocol.MsgError))
	if ep1.Code != "invalid_input" {
		t.Fatalf("expected invalid_input for guest->host shortcut, got %+v", ep1)
	}

	// Host targeting Guest -> invalid_input.
	sendEnvelope(t, hostWS, protocol.MsgShortcutRequest, protocol.ShortcutRequest{
		TargetPeerID: guestAJoined.PeerID,
		Reason:       "file_transfer",
	})
	ep2, _ := protocol.UnmarshalPayload[protocol.ErrorPayload](readUntilType(t, hostWS, protocol.MsgError))
	if ep2.Code != "invalid_input" {
		t.Fatalf("expected invalid_input for host->guest shortcut, got %+v", ep2)
	}
}

func TestTransferDoneAndOfflineDenyReject(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"
	cfg.ReconnectGrace = 5 * time.Second

	srv := New(cfg)
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatal(err)
	}

	hostWS := dialTestWS(t, httpAddr)
	defer hostWS.Close()
	sendEnvelope(t, hostWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "done-room", Role: protocol.RoleHost, PlayerName: "Host", WGPubKey: "h-wg",
	})
	hostJoined, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, hostWS, protocol.MsgRoomJoined))

	guestAWS := dialTestWS(t, httpAddr)
	defer guestAWS.Close()
	sendEnvelope(t, guestAWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "done-room", Role: protocol.RoleGuest, PlayerName: "GuestA", WGPubKey: "ga-wg",
	})
	guestAJoined, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, guestAWS, protocol.MsgRoomJoined))

	guestBWS := dialTestWS(t, httpAddr)
	sendEnvelope(t, guestBWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "done-room", Role: protocol.RoleGuest, PlayerName: "GuestB", WGPubKey: "gb-wg",
	})
	guestBJoined, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, guestBWS, protocol.MsgRoomJoined))

	// 1. MsgTransferDone forwards with server-stamped FromPeerID.
	sendEnvelope(t, guestBWS, protocol.MsgTransferDone, protocol.TransferDone{
		TransferID:       "tr-done-1",
		FromPeerID:       999999, // spoofed
		TargetID:         guestAJoined.PeerID,
		TransferredBytes: 1024 * 1024,
		SkippedBytes:     4096,
		OK:               true,
	})
	doneEvt, _ := protocol.UnmarshalPayload[protocol.TransferDone](readUntilType(t, guestAWS, protocol.MsgTransferDone))
	if doneEvt.FromPeerID != guestBJoined.PeerID || doneEvt.TransferID != "tr-done-1" || doneEvt.TransferredBytes != 1024*1024 || doneEvt.SkippedBytes != 4096 || !doneEvt.OK {
		t.Fatalf("unexpected transfer_done: %+v", doneEvt)
	}

	// 2. ShelfPullRequest for missing ShareID returns MsgShelfPullDeny (NOT MsgError).
	sendEnvelope(t, guestAWS, protocol.MsgShelfPullRequest, protocol.ShelfPullRequest{
		PullID:  "pull-missing",
		ShareID: "does-not-exist",
	})
	denyMissing, _ := protocol.UnmarshalPayload[protocol.ShelfPullDeny](readUntilType(t, guestAWS, protocol.MsgShelfPullDeny))
	if denyMissing.PullID != "pull-missing" || denyMissing.ShareID != "does-not-exist" || denyMissing.TargetPeerID != guestAJoined.PeerID || denyMissing.Reason == "" {
		t.Fatalf("unexpected shelf_pull_deny for missing item: %+v", denyMissing)
	}

	// 3. GuestB publishes a shelf item then disconnects (entering grace window) ->
	//    pull request from GuestA receives MsgShelfPullDeny (owner_offline), and
	//    transfer offer from Host receives MsgTransferReject (peer_offline)!
	sendEnvelope(t, guestBWS, protocol.MsgShelfPublish, protocol.ShelfPublishRequest{
		Item: protocol.ShelfItem{ShareID: "sh-gb", Name: "gb-save.zip", Kind: "file"},
	})
	_ = readUntilType(t, guestAWS, protocol.MsgShelfSync)
	_ = readUntilType(t, hostWS, protocol.MsgShelfSync)

	_ = guestBWS.Close()
	// Wait until GuestB's shelf item is marked offline (detached from hub).
	offlineSync, _ := protocol.UnmarshalPayload[protocol.ShelfSyncEvent](readUntilType(t, guestAWS, protocol.MsgShelfSync))
	if len(offlineSync.Items) != 1 || offlineSync.Items[0].OwnerOnline {
		t.Fatalf("expected gb-save.zip marked offline, got %+v", offlineSync)
	}

	sendEnvelope(t, guestAWS, protocol.MsgShelfPullRequest, protocol.ShelfPullRequest{
		PullID:      "pull-offline",
		ShareID:     "sh-gb",
		OwnerPeerID: guestBJoined.PeerID,
	})
	denyOffline, _ := protocol.UnmarshalPayload[protocol.ShelfPullDeny](readUntilType(t, guestAWS, protocol.MsgShelfPullDeny))
	if denyOffline.PullID != "pull-offline" || denyOffline.ShareID != "sh-gb" || denyOffline.TargetPeerID != guestAJoined.PeerID || denyOffline.Reason != "owner_offline" {
		t.Fatalf("unexpected shelf_pull_deny for offline owner: %+v", denyOffline)
	}

	sendEnvelope(t, hostWS, protocol.MsgTransferOffer, protocol.TransferOffer{
		TransferID: "tr-offline",
		TargetID:   guestBJoined.PeerID,
		Name:       "patch.zip",
		Kind:       "file",
		TotalBytes: 1234,
		FileCount:  1,
	})
	rejOffline, _ := protocol.UnmarshalPayload[protocol.TransferReject](readUntilType(t, hostWS, protocol.MsgTransferReject))
	if rejOffline.TransferID != "tr-offline" || rejOffline.FromPeerID != guestBJoined.PeerID || rejOffline.TargetID != hostJoined.PeerID || rejOffline.Reason != "peer_offline" {
		t.Fatalf("unexpected transfer_reject for offline target: %+v", rejOffline)
	}
}

func TestResumedClientAlwaysReceivesShelfSyncWhenEmpty(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"
	cfg.ReconnectGrace = 5 * time.Second

	srv := New(cfg)
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatal(err)
	}

	hostWS := dialTestWS(t, httpAddr)
	defer hostWS.Close()
	sendEnvelope(t, hostWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "resume-shelf", Role: protocol.RoleHost, PlayerName: "Host", WGPubKey: "h-wg",
	})
	_ = readUntilType(t, hostWS, protocol.MsgRoomJoined)

	sendEnvelope(t, hostWS, protocol.MsgShelfPublish, protocol.ShelfPublishRequest{
		Item: protocol.ShelfItem{ShareID: "sh-old", Name: "old.zip", Kind: "file"},
	})
	_ = readUntilType(t, hostWS, protocol.MsgShelfSync)

	guestWS := dialTestWS(t, httpAddr)
	sendEnvelope(t, guestWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "resume-shelf", Role: protocol.RoleGuest, PlayerName: "Guest", WGPubKey: "g-wg",
	})
	guestJoined, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, guestWS, protocol.MsgRoomJoined))
	initShelf, _ := protocol.UnmarshalPayload[protocol.ShelfSyncEvent](readUntilType(t, guestWS, protocol.MsgShelfSync))
	if len(initShelf.Items) != 1 {
		t.Fatalf("expected 1 initial shelf item, got %+v", initShelf)
	}

	// Guest disconnects; while offline, Host deletes the only shelf item (shelf becomes empty & !HostOnly).
	_ = guestWS.Close()
	_ = readUntilType(t, hostWS, protocol.MsgRoomRoster)

	sendEnvelope(t, hostWS, protocol.MsgShelfUnpublish, protocol.ShelfUnpublishRequest{ShareID: "sh-old"})
	hostEmpty, _ := protocol.UnmarshalPayload[protocol.ShelfSyncEvent](readUntilType(t, hostWS, protocol.MsgShelfSync))
	if len(hostEmpty.Items) != 0 || hostEmpty.HostOnly {
		t.Fatalf("expected empty non-host-only shelf, got %+v", hostEmpty)
	}

	// Guest reconnects with ResumeToken -> MUST receive MsgShelfSync with empty items to clear stale cache!
	resumedWS := dialTestWS(t, httpAddr)
	defer resumedWS.Close()
	sendEnvelope(t, resumedWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode:    "resume-shelf",
		Role:        protocol.RoleGuest,
		PlayerName:  "Guest",
		WGPubKey:    "g-wg",
		ResumeToken: guestJoined.ResumeToken,
	})
	_ = readUntilType(t, resumedWS, protocol.MsgRoomJoined)
	resumedShelf, err := protocol.UnmarshalPayload[protocol.ShelfSyncEvent](readUntilType(t, resumedWS, protocol.MsgShelfSync))
	if err != nil {
		t.Fatal(err)
	}
	if len(resumedShelf.Items) != 0 || resumedShelf.HostOnly {
		t.Fatalf("expected empty MsgShelfSync on resume, got %+v", resumedShelf)
	}
}

func TestStatsVoiceAndShelfTelemetryAndVoiceLimitsConfig(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"
	cfg.GroupSecret = "stats-voice-secret"
	cfg.VoiceMaxMembers = 2
	cfg.VoiceMaxPPS = 4
	cfg.VoiceMaxBytesPerSec = 4096

	srv := New(cfg)
	httpAddr, udpAddr, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// Create room and publish 2 shelf items.
	hostWS := dialTestWS(t, httpAddr)
	defer hostWS.Close()
	sendEnvelope(t, hostWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "tel-room", GroupSecret: "stats-voice-secret", Role: protocol.RoleHost, PlayerName: "Host", WGPubKey: "h-wg",
	})
	_ = readUntilType(t, hostWS, protocol.MsgRoomJoined)

	sendEnvelope(t, hostWS, protocol.MsgShelfPublish, protocol.ShelfPublishRequest{
		Item: protocol.ShelfItem{ShareID: "s1", Name: "pack1.zip", Kind: "file"},
	})
	_ = readUntilType(t, hostWS, protocol.MsgShelfSync)
	sendEnvelope(t, hostWS, protocol.MsgShelfPublish, protocol.ShelfPublishRequest{
		Item: protocol.ShelfItem{ShareID: "s2", Name: "pack2.zip", Kind: "file"},
	})
	_ = readUntilType(t, hostWS, protocol.MsgShelfSync)

	// Two peers join lobby:general (max members = 2 via cfg.VoiceMaxMembers).
	v1WS := dialTestWS(t, httpAddr)
	defer v1WS.Close()
	sendEnvelope(t, v1WS, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{
		ChannelID: "lobby:general", GroupSecret: "stats-voice-secret", PlayerName: "V1", VoicePubKey: "v1-pk",
	})
	v1, _ := protocol.UnmarshalPayload[protocol.VoiceJoinedResponse](readUntilType(t, v1WS, protocol.MsgVoiceJoined))

	v2WS := dialTestWS(t, httpAddr)
	defer v2WS.Close()
	sendEnvelope(t, v2WS, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{
		ChannelID: "lobby:general", GroupSecret: "stats-voice-secret", PlayerName: "V2", VoicePubKey: "v2-pk",
	})
	v2, _ := protocol.UnmarshalPayload[protocol.VoiceJoinedResponse](readUntilType(t, v2WS, protocol.MsgVoiceJoined))

	// Third peer is rejected with channel_full because cfg.VoiceMaxMembers == 2 is wired!
	v3WS := dialTestWS(t, httpAddr)
	defer v3WS.Close()
	sendEnvelope(t, v3WS, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{
		ChannelID: "lobby:general", GroupSecret: "stats-voice-secret", PlayerName: "V3", VoicePubKey: "v3-pk",
	})
	fullErr, _ := protocol.UnmarshalPayload[protocol.ErrorPayload](readUntilType(t, v3WS, protocol.MsgError))
	if fullErr.Code != "channel_full" {
		t.Fatalf("expected channel_full with VoiceMaxMembers=2, got %+v", fullErr)
	}

	// Send UDP voice packets over VPS SFU and burst past VoiceMaxPPS=4 to trigger rate-limit drops.
	relayUDP, err := net.ResolveUDPAddr("udp4", udpAddr)
	if err != nil {
		t.Fatal(err)
	}
	sock1, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer sock1.Close()
	sock2, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer sock2.Close()

	for _, tc := range []struct {
		sock *net.UDPConn
		tok  uint64
		peer uint64
	}{
		{sock1, v1.RelayToken, v1.PeerID},
		{sock2, v2.RelayToken, v2.PeerID},
	} {
		_ = completeVoiceUDPHandshake(t, tc.sock, relayUDP, tc.tok, v1.Route.VPSChannelID, tc.peer, 7, 0)
	}

	// Send 8 voice frames back-to-back with VoiceMaxPPS=2 -> at least 2 forwarded and >= 1 dropped.
	for i := 0; i < 8; i++ {
		pkt := protocol.EncodeVoiceFrame(protocol.VoiceFrame{
			SessionToken: v1.RelayToken,
			ChannelID:    v1.Route.VPSChannelID,
			SenderPeerID: v1.PeerID,
			Epoch:        1,
			Seq:          uint16(i + 1),
			Payload:      []byte("opus-encrypted-frame"),
		})
		_, _ = sock1.WriteToUDP(pkt, relayUDP)
	}
	// Read at least one forwarded frame on sock2 so server has processed the burst.
	buf := make([]byte, 256)
	_ = sock2.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, _, err := sock2.ReadFromUDP(buf); err != nil {
		t.Fatalf("expected forwarded voice frame on sock2: %v", err)
	}

	// Wait briefly until rate-limit drops are reflected in stats.
	var stats map[string]float64
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		req, _ := http.NewRequest(http.MethodGet, "http://"+httpAddr+"/api/stats", nil)
		req.Header.Set(protocol.GroupSecretHeader, "stats-voice-secret")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		stats = make(map[string]float64)
		_ = json.NewDecoder(resp.Body).Decode(&stats)
		resp.Body.Close()
		if stats["voice_dropped_rate_limited"] >= 1 && stats["voice_forwarded_packets"] >= 1 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	if stats["active_rooms"] != 1 || stats["active_players"] != 1 {
		t.Fatalf("unexpected room stats: %+v", stats)
	}
	if stats["active_voice_channels"] != 1 || stats["active_voice_members"] != 2 {
		t.Fatalf("unexpected voice channel/member stats: %+v", stats)
	}
	if stats["active_shelf_items"] != 2 {
		t.Fatalf("unexpected active_shelf_items: %+v", stats)
	}
	if stats["voice_active_sessions"] != 2 || stats["voice_forwarded_packets"] < 1 || stats["voice_forwarded_bytes"] < 1 || stats["voice_dropped_rate_limited"] < 1 {
		t.Fatalf("unexpected voice SFU relay stats: %+v", stats)
	}
}

func TestRoomCodeReuseIsolatesVoiceChannelAndHostRosterSync(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"
	cfg.ReconnectGrace = 60 * time.Millisecond

	srv := New(cfg)
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Public Room A ("reuse-room") with Host A + Guest A (in voice).
	hostAWS := dialTestWS(t, httpAddr)
	defer hostAWS.Close()
	sendEnvelope(t, hostAWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "reuse-room", Role: protocol.RoleHost, PlayerName: "HostA", WGPubKey: "ha-wg",
	})
	_ = readUntilType(t, hostAWS, protocol.MsgRoomJoined)

	guestAWS := dialTestWS(t, httpAddr)
	defer guestAWS.Close()
	sendEnvelope(t, guestAWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "reuse-room", Role: protocol.RoleGuest, PlayerName: "GuestA", WGPubKey: "ga-wg",
	})
	_ = readUntilType(t, guestAWS, protocol.MsgRoomJoined)

	sendEnvelope(t, guestAWS, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{
		ChannelID: "reuse-room", PlayerName: "GuestA", VoicePubKey: "ga-vpk",
	})
	guestAVoice, err := protocol.UnmarshalPayload[protocol.VoiceJoinedResponse](readUntilType(t, guestAWS, protocol.MsgVoiceJoined))
	if err != nil {
		t.Fatal(err)
	}
	if guestAVoice.SurvivalToken == "" {
		t.Fatalf("expected non-empty SurvivalToken for Room A voice member")
	}
	// Non-voice Host A must ALSO receive MsgVoiceRoster so HostSFU ACL stays populated.
	hostARoster, err := protocol.UnmarshalPayload[protocol.VoiceRosterEvent](readUntilType(t, hostAWS, protocol.MsgVoiceRoster))
	if err != nil {
		t.Fatal(err)
	}
	if len(hostARoster.Members) != 1 || hostARoster.Members[0].PeerID != guestAVoice.PeerID {
		t.Fatalf("non-voice HostA did not receive GuestA voice roster: %+v", hostARoster)
	}

	// 2. Host A disconnects -> after grace Guest A is promoted (RoomClosed=false); Guest A then
	//    leaves the game room while remaining in detached voice -> Room A closes.
	_ = hostAWS.Close()
	leftEvt, err := protocol.UnmarshalPayload[protocol.PeerLeftEvent](readUntilType(t, guestAWS, protocol.MsgPeerLeft))
	if err != nil || leftEvt.RoomClosed {
		t.Fatalf("expected RoomClosed=false for GuestA while GuestA remains, got %+v err=%v", leftEvt, err)
	}
	sendEnvelope(t, guestAWS, protocol.MsgLeaveRoom, nil)
	closeDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(closeDeadline) {
		if rooms, _ := srv.lobby.Stats(); rooms == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if rooms, _ := srv.lobby.Stats(); rooms != 0 {
		t.Fatalf("expected Room A closed after GuestA left game room, rooms=%d", rooms)
	}

	// 3. Host B creates a NEW password-protected Room B reusing room code "reuse-room".
	hostBWS := dialTestWS(t, httpAddr)
	defer hostBWS.Close()
	sendEnvelope(t, hostBWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "reuse-room", RoomPass: "topsecret-password", Role: protocol.RoleHost, PlayerName: "HostB", WGPubKey: "hb-wg",
	})
	_ = readUntilType(t, hostBWS, protocol.MsgRoomJoined)

	// Guest A from Room A must be evicted from voice (receiving channel_superseded error) and MUST NOT be able
	// to rejoin Room B's password-protected voice using Room A's SurvivalToken!
	evictedErr, err := protocol.UnmarshalPayload[protocol.ErrorPayload](readUntilType(t, guestAWS, protocol.MsgError))
	if err != nil {
		t.Fatal(err)
	}
	if evictedErr.Code != "channel_superseded" {
		t.Fatalf("expected GuestA to receive channel_superseded on room reuse, got %+v", evictedErr)
	}

	staleWS := dialTestWS(t, httpAddr)
	defer staleWS.Close()
	sendEnvelope(t, staleWS, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{
		ChannelID:     "reuse-room",
		SurvivalToken: guestAVoice.SurvivalToken,
		PlayerName:    "AttackerFromRoomA",
		VoicePubKey:   "atk-vpk",
	})
	errPayload, err := protocol.UnmarshalPayload[protocol.ErrorPayload](readUntilType(t, staleWS, protocol.MsgError))
	if err != nil {
		t.Fatal(err)
	}
	if errPayload.Code != "invalid_password" && errPayload.Code != "forbidden" {
		t.Fatalf("expected Room A SurvivalToken to be rejected on Room B, got %+v", errPayload)
	}

	// 4. Guest B joins Room B legitimately and joins voice -> Host B (not in voice) gets Guest B's roster,
	//    with zero members from Room A.
	guestBWS := dialTestWS(t, httpAddr)
	defer guestBWS.Close()
	sendEnvelope(t, guestBWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "reuse-room", RoomPass: "topsecret-password", Role: protocol.RoleGuest, PlayerName: "GuestB", WGPubKey: "gb-wg",
	})
	_ = readUntilType(t, guestBWS, protocol.MsgRoomJoined)

	sendEnvelope(t, guestBWS, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{
		ChannelID: "reuse-room", PlayerName: "GuestB", VoicePubKey: "gb-vpk",
	})
	guestBVoice, err := protocol.UnmarshalPayload[protocol.VoiceJoinedResponse](readUntilType(t, guestBWS, protocol.MsgVoiceJoined))
	if err != nil {
		t.Fatal(err)
	}
	if len(guestBVoice.Members) != 1 || guestBVoice.Members[0].PlayerName != "GuestB" {
		t.Fatalf("Room B voice contaminated with stale members: %+v", guestBVoice.Members)
	}
	hostBRoster, err := protocol.UnmarshalPayload[protocol.VoiceRosterEvent](readUntilType(t, hostBWS, protocol.MsgVoiceRoster))
	if err != nil {
		t.Fatal(err)
	}
	if len(hostBRoster.Members) != 1 || hostBRoster.Members[0].PeerID != guestBVoice.PeerID {
		t.Fatalf("non-voice HostB did not receive clean Room B voice roster: %+v", hostBRoster)
	}
}

func TestJoinRoomTrimsRoomCodeAndResumeDetachesVoice(t *testing.T) {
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

	// 1. P0-1: Join with leading/trailing whitespace in RoomCode -> normalized room_code,
	//    and MsgLeaveRoom cleans up room, relay session, and hub with zero leak.
	ws := dialTestWS(t, httpAddr)
	defer ws.Close()
	sendEnvelope(t, ws, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "  trim-room  ", Role: protocol.RoleHost, PlayerName: "Host", WGPubKey: "h-wg",
	})
	joined, err := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, ws, protocol.MsgRoomJoined))
	if err != nil {
		t.Fatal(err)
	}
	if joined.RoomCode != "trim-room" {
		t.Fatalf("expected trimmed room_code=%q, got %q", "trim-room", joined.RoomCode)
	}
	sendEnvelope(t, ws, protocol.MsgLeaveRoom, struct{}{})
	// Sync via list_rooms to verify room was completely removed.
	sendEnvelope(t, ws, protocol.MsgListRooms, protocol.ListRoomsRequest{})
	rooms, err := protocol.UnmarshalPayload[[]protocol.RoomSummary](readUntilType(t, ws, protocol.MsgRoomList))
	if err != nil {
		t.Fatal(err)
	}
	if len(rooms) != 0 {
		t.Fatalf("expected 0 rooms after leaving trimmed room, got %+v", rooms)
	}

	// 2. P1-7 & P0-3: Host joins room + voice, Guest joins room + voice;
	//    Host resumes room on a second WS without rejoining voice -> old voice membership MUST be detached
	//    (no ghost KeyCoordinator left behind), and Guest is promoted with MinEpoch >= 1!
	host1 := dialTestWS(t, httpAddr)
	defer host1.Close()
	sendEnvelope(t, host1, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "resume-voice", Role: protocol.RoleHost, PlayerName: "Host", WGPubKey: "rv-h-wg",
	})
	hostJoined, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, host1, protocol.MsgRoomJoined))

	sendEnvelope(t, host1, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{
		ChannelID: "resume-voice", PlayerName: "Host", VoicePubKey: "rv-h-vpk",
	})
	_ = readUntilType(t, host1, protocol.MsgVoiceJoined)

	guest := dialTestWS(t, httpAddr)
	defer guest.Close()
	sendEnvelope(t, guest, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "resume-voice", Role: protocol.RoleGuest, PlayerName: "Guest", WGPubKey: "rv-g-wg",
	})
	_ = readUntilType(t, guest, protocol.MsgRoomJoined)
	sendEnvelope(t, guest, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{
		ChannelID: "resume-voice", PlayerName: "Guest", VoicePubKey: "rv-g-vpk",
	})
	guestVoice, _ := protocol.UnmarshalPayload[protocol.VoiceJoinedResponse](readUntilType(t, guest, protocol.MsgVoiceJoined))

	// Host resumes room on host2 while host1 is still open.
	host2 := dialTestWS(t, httpAddr)
	defer host2.Close()
	sendEnvelope(t, host2, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode:    "resume-voice",
		Role:        protocol.RoleHost,
		PlayerName:  "Host",
		WGPubKey:    "rv-h-wg",
		ResumeToken: hostJoined.ResumeToken,
	})
	_ = readUntilType(t, host2, protocol.MsgRoomJoined)

	// Guest should receive an updated voice route promoting Guest to KeyCoordinator with MinEpoch >= 1
	// and updated roster containing only Guest (no ghost Host1 entry).
	promotedRoute, err := protocol.UnmarshalPayload[protocol.VoiceRouteUpdate](readUntilType(t, guest, protocol.MsgVoiceRouteUpdate))
	if err != nil {
		t.Fatal(err)
	}
	if promotedRoute.KeyCoordinator != guestVoice.PeerID {
		t.Fatalf("expected Guest (%d) promoted to KeyCoordinator after Host1 replaced, got %+v", guestVoice.PeerID, promotedRoute)
	}
	if promotedRoute.MinEpoch < 1 {
		t.Fatalf("expected MinEpoch >= 1 after coordinator handoff, got %+v", promotedRoute)
	}
}

func completeVoiceUDPHandshake(t *testing.T, sock *net.UDPConn, relayAddr *net.UDPAddr, token, chanID, senderPeerID, nonce uint64, ts int64) protocol.VoicePingFrame {
	t.Helper()
	ping1 := protocol.EncodeVoicePingFrame(protocol.VoicePingFrame{
		IsPong:       false,
		SessionToken: token,
		ChannelID:    chanID,
		SenderPeerID: senderPeerID,
		Nonce:        nonce,
		Timestamp:    ts,
	})
	if _, err := sock.WriteToUDP(ping1, relayAddr); err != nil {
		t.Fatalf("write initial VoicePing: %v", err)
	}
	buf := make([]byte, 256)
	_ = sock.SetReadDeadline(time.Now().Add(2 * time.Second))
	n, _, err := sock.ReadFromUDP(buf)
	if err != nil {
		t.Fatalf("waiting for challenge VoicePong: %v", err)
	}
	pong1, err := protocol.DecodeVoicePingFrame(buf[:n])
	if err != nil {
		t.Fatalf("decode challenge VoicePong: %v", err)
	}
	if !pong1.IsPong || pong1.Challenge == 0 {
		t.Fatalf("expected non-zero return-routability challenge in initial VoicePong, got %+v", pong1)
	}

	ping2 := protocol.EncodeVoicePingFrame(protocol.VoicePingFrame{
		IsPong:       false,
		SessionToken: token,
		ChannelID:    chanID,
		SenderPeerID: senderPeerID,
		Nonce:        nonce + 1,
		Timestamp:    ts,
		Challenge:    pong1.Challenge,
	})
	if _, err := sock.WriteToUDP(ping2, relayAddr); err != nil {
		t.Fatalf("write challenge-echo VoicePing: %v", err)
	}
	_ = sock.SetReadDeadline(time.Now().Add(2 * time.Second))
	n, _, err = sock.ReadFromUDP(buf)
	if err != nil {
		t.Fatalf("waiting for verified VoicePong: %v", err)
	}
	pong2, err := protocol.DecodeVoicePingFrame(buf[:n])
	if err != nil {
		t.Fatalf("decode verified VoicePong: %v", err)
	}
	if !pong2.IsPong || pong2.Challenge != 0 {
		t.Fatalf("expected Challenge==0 once return-routability verified, got %+v", pong2)
	}
	return pong2
}

func TestRelayAndHubRoomIDIsolation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	relay := NewRelayServer("127.0.0.1:0")
	conn, err := relay.Listen()
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = relay.Serve(ctx, conn) }()
	relayAddr, err := net.ResolveUDPAddr("udp4", relay.BoundAddr())
	if err != nil {
		t.Fatal(err)
	}

	// Register two peers under the SAME roomCode "reuse" but DIFFERENT RoomIDs (1 vs 2).
	const (
		peerOld = uint64(5001)
		tokOld  = uint64(8001)
		peerNew = uint64(5002)
		tokNew  = uint64(8002)
	)
	relay.RegisterSessionInRoom("reuse", 1, peerOld, tokOld)
	relay.RegisterSessionInRoom("reuse", 2, peerNew, tokNew)

	sockOld, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer sockOld.Close()
	sockNew, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer sockNew.Close()

	// Both register their reflexive UDP endpoints with the relay.
	_, _ = sockOld.WriteToUDP(protocol.EncodeRelayFrame(protocol.RelayFrame{SessionToken: tokOld}), relayAddr)
	_, _ = sockNew.WriteToUDP(protocol.EncodeRelayFrame(protocol.RelayFrame{SessionToken: tokNew}), relayAddr)
	time.Sleep(30 * time.Millisecond)

	// Old room peer attempts to forward a packet to new room peer -> MUST be blocked by RoomID mismatch!
	_, _ = sockOld.WriteToUDP(protocol.EncodeRelayFrame(protocol.RelayFrame{
		SessionToken: tokOld,
		TargetPeerID: peerNew,
		Payload:      []byte("cross-room-injection"),
	}), relayAddr)

	buf := make([]byte, 256)
	_ = sockNew.SetReadDeadline(time.Now().Add(120 * time.Millisecond))
	if n, _, err := sockNew.ReadFromUDP(buf); err == nil && n > 0 {
		t.Fatalf("peer in RoomID=2 unexpectedly received %d bytes from peer in RoomID=1!", n)
	}
	if relay.ForwardedPackets() != 0 {
		t.Fatalf("expected 0 forwarded cross-RoomID packets, got %d", relay.ForwardedPackets())
	}

	// Verify signalingHub RoomID isolation across hostOfRoom / membersOfRoom / memberInRoomID.
	hub := newSignalingHub()
	clOld := &wsClient{roomCode: "reuse", roomID: 1, peerID: peerOld}
	clNew := &wsClient{roomCode: "reuse", roomID: 2, peerID: peerNew}
	hub.register("reuse", 1, peerOld, protocol.RoleGuest, clOld)
	hub.register("reuse", 2, peerNew, protocol.RoleHost, clNew)

	if got := hub.hostOfRoom("reuse", 1); got != nil {
		t.Fatalf("expected nil host for superseded RoomID=1, got %v", got)
	}
	if got := hub.hostOfRoom("reuse", 2); got != clNew {
		t.Fatalf("expected clNew as host for RoomID=2, got %v", got)
	}
	if got := hub.memberInRoomID("reuse", 2, peerOld); got != nil {
		t.Fatalf("expected peerOld (RoomID=1) invisible in RoomID=2, got %v", got)
	}
	if got := hub.membersOfRoom("reuse", 2, 0); len(got) != 1 || got[0] != clNew {
		t.Fatalf("expected only clNew in RoomID=2 members, got %d", len(got))
	}
}

func TestVPSVoiceSFUReturnRoutabilityAndPerIPFanOutCap(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	relay := NewRelayServer("127.0.0.1:0")
	conn, err := relay.Listen()
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = relay.Serve(ctx, conn) }()
	relayAddr, err := net.ResolveUDPAddr("udp4", relay.BoundAddr())
	if err != nil {
		t.Fatal(err)
	}

	const chanID = uint64(777)
	// Create 1 sender + 6 receivers all on 127.0.0.1 (different ports).
	const totalPeers = 7
	socks := make([]*net.UDPConn, totalPeers)
	for i := 0; i < totalPeers; i++ {
		s, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		socks[i] = s
		relay.RegisterVoiceSession(chanID, uint64(100+i), uint64(200+i))
	}

	// 1. Unverified peer 0 sends VoiceData directly without completing return-routability challenge,
	//    and peer 1 only sends initial VoicePing without echoing challenge -> ZERO packets forwarded!
	_, _ = socks[1].WriteToUDP(protocol.EncodeVoicePingFrame(protocol.VoicePingFrame{
		SessionToken: 201, ChannelID: chanID, SenderPeerID: 101, Nonce: 1,
	}), relayAddr)
	buf := make([]byte, 256)
	_ = socks[1].SetReadDeadline(time.Now().Add(time.Second))
	n, _, err := socks[1].ReadFromUDP(buf)
	if err != nil {
		t.Fatalf("peer 1 waiting for challenge: %v", err)
	}
	chalPong, err := protocol.DecodeVoicePingFrame(buf[:n])
	if err != nil || chalPong.Challenge == 0 {
		t.Fatalf("expected challenge pong, got %+v err=%v", chalPong, err)
	}

	// Send wrong challenge from peer 1 -> must NOT verify.
	_, _ = socks[1].WriteToUDP(protocol.EncodeVoicePingFrame(protocol.VoicePingFrame{
		SessionToken: 201, ChannelID: chanID, SenderPeerID: 101, Nonce: 2, Challenge: chalPong.Challenge ^ 0xFF,
	}), relayAddr)
	_ = socks[1].SetReadDeadline(time.Now().Add(time.Second))
	n, _, err = socks[1].ReadFromUDP(buf)
	if err != nil {
		t.Fatalf("peer 1 waiting for retry challenge: %v", err)
	}
	retryPong, _ := protocol.DecodeVoicePingFrame(buf[:n])
	if retryPong.Challenge == 0 {
		t.Fatalf("wrong challenge unexpectedly verified peer 1!")
	}

	// Unverified sender 0 tries to fan out VoiceData -> dropped!
	_, _ = socks[0].WriteToUDP(protocol.EncodeVoiceFrame(protocol.VoiceFrame{
		SessionToken: 200, ChannelID: chanID, SenderPeerID: 100, Epoch: 1, Seq: 1, Payload: []byte("unverified"),
	}), relayAddr)
	time.Sleep(60 * time.Millisecond)
	if got := relay.VoiceForwardedPackets(); got != 0 {
		t.Fatalf("expected 0 forwarded packets from unverified sender, got %d", got)
	}

	// 2. Verify all 7 peers properly via challenge-response.
	for i := 0; i < totalPeers; i++ {
		_ = completeVoiceUDPHandshake(t, socks[i], relayAddr, uint64(200+i), chanID, uint64(100+i), uint64(10+i*10), 0)
	}

	// 3. Verified sender 0 sends 1 voice packet -> per-IP fan-out cap (maxVoiceTargetsPerIP = 4)
	//    must cap deliveries to at most 4 receivers on 127.0.0.1 instead of all 6!
	_, _ = socks[0].WriteToUDP(protocol.EncodeVoiceFrame(protocol.VoiceFrame{
		SessionToken: 200, ChannelID: chanID, SenderPeerID: 100, Epoch: 1, Seq: 2, Payload: []byte("capped-fanout"),
	}), relayAddr)

	received := 0
	for i := 1; i < totalPeers; i++ {
		_ = socks[i].SetReadDeadline(time.Now().Add(150 * time.Millisecond))
		if n, _, err := socks[i].ReadFromUDP(buf); err == nil && n > 0 {
			received++
		}
	}
	if received != maxVoiceTargetsPerIP {
		t.Fatalf("expected per-IP fan-out capped at %d targets on 127.0.0.1, got %d", maxVoiceTargetsPerIP, received)
	}
}

func TestExplicitVoiceLeaveRevokesSurvivalTokenAndEndpointHardening(t *testing.T) {
	// 1. validateEndpoints rejects unspecified, multicast, and 4-in-6 addresses.
	badEndpoints := []protocol.Endpoints{
		{V4: "0.0.0.0:51820"},
		{V4: "224.0.0.1:51820"},
		{V6: "[::]:51820"},
		{V6: "[ff02::1]:51820"},
		{V6: "[::ffff:1.2.3.4]:51820"},
		{LAN: "0.0.0.0:51820"},
	}
	for _, ep := range badEndpoints {
		epCopy := ep
		if err := validateEndpoints(&epCopy); err == nil {
			t.Fatalf("expected validateEndpoints to reject %+v", ep)
		}
	}

	// 2. Explicit MsgVoiceLeave revokes survival token on password-protected surviving channel,
	//    and onShortcutRequest enforces per-client cooldown.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"
	cfg.ReconnectGrace = 0
	srv := New(cfg)
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatal(err)
	}

	hostWS := dialTestWS(t, httpAddr)
	defer hostWS.Close()
	sendEnvelope(t, hostWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "surv-revoke", RoomPass: "pw123", Role: protocol.RoleHost, PlayerName: "Host", WGPubKey: "sr-h",
	})
	_ = readUntilType(t, hostWS, protocol.MsgRoomJoined)

	g1WS := dialTestWS(t, httpAddr)
	defer g1WS.Close()
	sendEnvelope(t, g1WS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "surv-revoke", RoomPass: "pw123", Role: protocol.RoleGuest, PlayerName: "G1", WGPubKey: "sr-g1",
	})
	_ = readUntilType(t, g1WS, protocol.MsgRoomJoined)

	g2WS := dialTestWS(t, httpAddr)
	defer g2WS.Close()
	sendEnvelope(t, g2WS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "surv-revoke", RoomPass: "pw123", Role: protocol.RoleGuest, PlayerName: "G2", WGPubKey: "sr-g2",
	})
	g2Joined, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, g2WS, protocol.MsgRoomJoined))

	// Test shortcut request cooldown: first succeeds, immediate second is rate_limited.
	sendEnvelope(t, g1WS, protocol.MsgShortcutRequest, protocol.ShortcutRequest{TargetPeerID: g2Joined.PeerID})
	_ = readUntilType(t, g1WS, protocol.MsgShortcutSync)
	sendEnvelope(t, g1WS, protocol.MsgShortcutRequest, protocol.ShortcutRequest{TargetPeerID: g2Joined.PeerID})
	scErr, _ := protocol.UnmarshalPayload[protocol.ErrorPayload](readUntilType(t, g1WS, protocol.MsgError))
	if scErr.Code != "rate_limited" {
		t.Fatalf("expected rate_limited on immediate duplicate shortcut request, got %+v", scErr)
	}

	// Both guests join voice channel; G1 explicitly leaves voice -> G1's survival token is revoked.
	sendEnvelope(t, g1WS, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{
		ChannelID: "surv-revoke", PlayerName: "G1", VoicePubKey: "g1-vpk",
	})
	g1Voice, _ := protocol.UnmarshalPayload[protocol.VoiceJoinedResponse](readUntilType(t, g1WS, protocol.MsgVoiceJoined))
	sendEnvelope(t, g2WS, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{
		ChannelID: "surv-revoke", PlayerName: "G2", VoicePubKey: "g2-vpk",
	})
	_ = readUntilType(t, g2WS, protocol.MsgVoiceJoined)

	sendEnvelope(t, g1WS, protocol.MsgVoiceLeave, protocol.VoiceLeaveRequest{ChannelID: "surv-revoke"})
	_ = readUntilType(t, g2WS, protocol.MsgVoiceRoster)

	// Host closes the game room (G2 keeps voice channel surviving).
	sendEnvelope(t, hostWS, protocol.MsgLeaveRoom, struct{}{})
	_ = readUntilType(t, g1WS, protocol.MsgPeerLeft)

	// G1 tries to re-enter surviving passworded voice channel with revoked SurvivalToken -> rejected!
	standaloneG1 := dialTestWS(t, httpAddr)
	defer standaloneG1.Close()
	sendEnvelope(t, standaloneG1, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{
		ChannelID:     "surv-revoke",
		SurvivalToken: g1Voice.SurvivalToken,
		PlayerName:    "G1",
		VoicePubKey:   "g1-vpk",
	})
	errResp, _ := protocol.UnmarshalPayload[protocol.ErrorPayload](readUntilType(t, standaloneG1, protocol.MsgError))
	if errResp.Code != "invalid_password" {
		t.Fatalf("expected revoked survival token to fail with invalid_password, got %+v", errResp)
	}
}

func TestRoomVoiceHostOnlineNotReadyReasonAndLateBindRecovery(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"
	cfg.ReconnectGrace = 0

	srv := New(cfg)
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatal(err)
	}

	hostWS := dialTestWS(t, httpAddr)
	defer hostWS.Close()
	sendEnvelope(t, hostWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "late-sfu", Role: protocol.RoleHost, PlayerName: "Host", WGPubKey: "ls-h",
	})
	_ = readUntilType(t, hostWS, protocol.MsgRoomJoined)

	guestWS := dialTestWS(t, httpAddr)
	defer guestWS.Close()
	sendEnvelope(t, guestWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "late-sfu", Role: protocol.RoleGuest, PlayerName: "Guest1", WGPubKey: "ls-g1",
	})
	_ = readUntilType(t, guestWS, protocol.MsgRoomJoined)

	// Guest joins room voice BEFORE Host has bound HostSFU (HostOnline=true, HostReady=false).
	// Route must fall back to VPS with Reason=host_degraded, NOT misleading host_offline.
	sendEnvelope(t, guestWS, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{
		ChannelID: "late-sfu", PlayerName: "Guest1", VoicePubKey: "g1-vpk",
	})
	joined, err := protocol.UnmarshalPayload[protocol.VoiceJoinedResponse](readUntilType(t, guestWS, protocol.MsgVoiceJoined))
	if err != nil {
		t.Fatal(err)
	}
	if joined.Route.ActiveHub != protocol.VoiceHubVPS || !joined.Route.HostOnline {
		t.Fatalf("expected VPS fallback with HostOnline=true before HostSFU binds, got %+v", joined.Route)
	}
	if joined.Route.Reason != protocol.VoiceReasonHostDegraded {
		t.Fatalf("expected Reason=%q when Host is online but HostSFU not ready, got %q", protocol.VoiceReasonHostDegraded, joined.Route.Reason)
	}

	// Host (not even in voice) must receive MsgVoiceRoster with Guest1 so HostSFU ACL can be primed.
	hostRoster, err := protocol.UnmarshalPayload[protocol.VoiceRosterEvent](readUntilType(t, hostWS, protocol.MsgVoiceRoster))
	if err != nil {
		t.Fatal(err)
	}
	if len(hostRoster.Members) != 1 || hostRoster.Members[0].PeerID != joined.PeerID {
		t.Fatalf("expected Host to receive VoiceRoster containing Guest1, got %+v", hostRoster.Members)
	}

	// Host finishes delayed HostSFU bind and reports Ready=true, HostVoicePort=48100.
	// Guest must immediately receive VoiceRouteUpdate promoting channel to Host SFU (host_direct).
	sendEnvelope(t, hostWS, protocol.MsgVoiceHostStatus, protocol.VoiceHostStatusReport{
		ChannelID:     "late-sfu",
		HostVoicePort: 48100,
		Ready:         true,
	})
	promoted, err := protocol.UnmarshalPayload[protocol.VoiceRouteUpdate](readUntilType(t, guestWS, protocol.MsgVoiceRouteUpdate))
	if err != nil {
		t.Fatal(err)
	}
	if promoted.ActiveHub != protocol.VoiceHubHost || promoted.Reason != protocol.VoiceReasonHostDirect || promoted.HostVoicePort != 48100 || !promoted.HostOnline {
		t.Fatalf("expected promotion to host_direct on port 48100 after late HostSFU bind, got %+v", promoted)
	}

	// If Host itself transiently reports Degraded=true, server must clear HostVoicePort=0
	// (distinguishing Host-not-ready from Guest-only degradation) so Host's agent can
	// re-announce its real port and restore HostDirect cleanly instead of deadlocking on VPS.
	sendEnvelope(t, hostWS, protocol.MsgVoiceHostStatus, protocol.VoiceHostStatusReport{
		ChannelID: "late-sfu",
		Ready:     false,
		Degraded:  true,
	})
	degraded, err := protocol.UnmarshalPayload[protocol.VoiceRouteUpdate](readUntilType(t, guestWS, protocol.MsgVoiceRouteUpdate))
	if err != nil {
		t.Fatal(err)
	}
	if degraded.ActiveHub != protocol.VoiceHubVPS || degraded.Reason != protocol.VoiceReasonHostDegraded || degraded.HostVoicePort != 0 || !degraded.HostOnline {
		t.Fatalf("expected Host self-degraded to switch to VPS with HostVoicePort=0, got %+v", degraded)
	}

	sendEnvelope(t, hostWS, protocol.MsgVoiceHostStatus, protocol.VoiceHostStatusReport{
		ChannelID:     "late-sfu",
		HostVoicePort: 48100,
		Ready:         true,
	})
	recovered, err := protocol.UnmarshalPayload[protocol.VoiceRouteUpdate](readUntilType(t, guestWS, protocol.MsgVoiceRouteUpdate))
	if err != nil {
		t.Fatal(err)
	}
	if recovered.ActiveHub != protocol.VoiceHubHost || recovered.Reason != protocol.VoiceReasonHostDirect || recovered.HostVoicePort != 48100 {
		t.Fatalf("expected clean recovery back to host_direct after Host re-announced port, got %+v", recovered)
	}
}

func TestActiveRoomVoiceRejectsNonRoomOutsiderWithoutDowngradingHostSFU(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"
	cfg.GroupSecret = "secret123"
	cfg.ReconnectGrace = 0

	srv := New(cfg)
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Host creates an UNPASSWORDED active game room and advertises HostSFU ready.
	hostWS := dialTestWS(t, httpAddr)
	defer hostWS.Close()
	sendEnvelope(t, hostWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		GroupSecret: "secret123",
		RoomCode:    "open-room",
		Role:        protocol.RoleHost,
		PlayerName:  "Host",
		WGPubKey:    "host-wg-open",
	})
	_ = readUntilType(t, hostWS, protocol.MsgRoomJoined)
	sendEnvelope(t, hostWS, protocol.MsgVoiceHostStatus, protocol.VoiceHostStatusReport{
		ChannelID:     "open-room",
		HostVoicePort: 48100,
		Ready:         true,
	})

	// 2. Guest joins the game room and both Host & Guest join the room's voice channel -> HostDirect.
	guestWS := dialTestWS(t, httpAddr)
	defer guestWS.Close()
	sendEnvelope(t, guestWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		GroupSecret: "secret123",
		RoomCode:    "open-room",
		Role:        protocol.RoleGuest,
		PlayerName:  "Guest1",
		WGPubKey:    "guest-wg-open",
	})
	_ = readUntilType(t, guestWS, protocol.MsgRoomJoined)

	sendEnvelope(t, hostWS, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{
		ChannelID:   "open-room",
		PlayerName:  "Host",
		VoicePubKey: "host-vpk-open",
	})
	hostJoined, err := protocol.UnmarshalPayload[protocol.VoiceJoinedResponse](readUntilType(t, hostWS, protocol.MsgVoiceJoined))
	if err != nil {
		t.Fatal(err)
	}
	if hostJoined.Route.ActiveHub != protocol.VoiceHubHost {
		t.Fatalf("expected Host in open-room voice to start on HostSFU, got %+v", hostJoined.Route)
	}

	sendEnvelope(t, guestWS, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{
		ChannelID:   "open-room",
		PlayerName:  "Guest1",
		VoicePubKey: "guest-vpk-open",
	})
	guestJoined, err := protocol.UnmarshalPayload[protocol.VoiceJoinedResponse](readUntilType(t, guestWS, protocol.MsgVoiceJoined))
	if err != nil {
		t.Fatal(err)
	}
	if guestJoined.Route.ActiveHub != protocol.VoiceHubHost {
		t.Fatalf("expected Guest1 in open-room voice to use HostSFU, got %+v", guestJoined.Route)
	}

	// 3. Outsider (authenticated with GroupSecret, NOT in the game room) attempts to join
	//    the unpassworded active room's voice channel -> MUST be rejected with forbidden so
	//    they cannot report HostSFU unreachable and force the room onto VPS relay!
	outsiderWS := dialTestWS(t, httpAddr)
	defer outsiderWS.Close()
	sendEnvelope(t, outsiderWS, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{
		ChannelID:   "open-room",
		GroupSecret: "secret123",
		PlayerName:  "Outsider",
		VoicePubKey: "outsider-vpk",
	})
	errPayload, err := protocol.UnmarshalPayload[protocol.ErrorPayload](readUntilType(t, outsiderWS, protocol.MsgError))
	if err != nil {
		t.Fatal(err)
	}
	if errPayload.Code != "forbidden" {
		t.Fatalf("expected forbidden for non-room outsider joining active unpassworded room voice, got %+v", errPayload)
	}

	// 4. Outsider CAN join a lobby voice channel cleanly, and open-room MUST stay on HostSFU.
	sendEnvelope(t, outsiderWS, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{
		ChannelID:   "lobby:general",
		GroupSecret: "secret123",
		PlayerName:  "Outsider",
		VoicePubKey: "outsider-vpk",
	})
	lobbyJoined, err := protocol.UnmarshalPayload[protocol.VoiceJoinedResponse](readUntilType(t, outsiderWS, protocol.MsgVoiceJoined))
	if err != nil {
		t.Fatal(err)
	}
	if lobbyJoined.ChannelID != "lobby:general" || lobbyJoined.Route.ActiveHub != protocol.VoiceHubVPS {
		t.Fatalf("expected outsider lobby voice join on VPS, got %+v", lobbyJoined)
	}

	srv.voice.mu.RLock()
	ch := srv.voice.channels["open-room"]
	gotHub := ch.ActiveHub
	gotMembers := len(ch.Members)
	srv.voice.mu.RUnlock()
	if gotHub != protocol.VoiceHubHost || gotMembers != 2 {
		t.Fatalf("expected open-room voice untouched on HostSFU with 2 members, got hub=%s members=%d", gotHub, gotMembers)
	}
}
