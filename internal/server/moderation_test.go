package server

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestModeration_RoomLockUnlockAndResume(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"
	cfg.GroupSecret = "mod-sec"
	cfg.ReconnectGrace = 5 * time.Second

	srv := New(cfg)
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatal(err)
	}

	wsOwner := dialTestWS(t, httpAddr)
	defer wsOwner.Close()
	wsGuest := dialTestWS(t, httpAddr)

	sendEnvelope(t, wsOwner, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		GroupSecret: "mod-sec", RoomCode: "lock-room", Role: protocol.RoleHost,
		PlayerName: "Alice", WGPubKey: "wg-owner", SupportsDynamicTopology: true,
	})
	joinedOwner, err := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, wsOwner, protocol.MsgRoomJoined))
	if err != nil {
		t.Fatal(err)
	}
	if joinedOwner.Locked {
		t.Fatalf("new room should start unlocked")
	}

	sendEnvelope(t, wsGuest, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		GroupSecret: "mod-sec", RoomCode: "lock-room", Role: protocol.RoleGuest,
		PlayerName: "Bob", WGPubKey: "wg-bob", SupportsDynamicTopology: true,
	})
	joinedBob, err := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, wsGuest, protocol.MsgRoomJoined))
	if err != nil {
		t.Fatal(err)
	}

	// Non-owner cannot lock the room.
	sendEnvelope(t, wsGuest, protocol.MsgRoomSetLock, protocol.RoomSetLockRequest{Locked: true})
	errPayload, _ := protocol.UnmarshalPayload[protocol.ErrorPayload](readUntilType(t, wsGuest, protocol.MsgError))
	if errPayload.Code != "forbidden" {
		t.Fatalf("expected forbidden for non-owner lock, got %+v", errPayload)
	}

	// Owner locks the room -> both members receive MsgRoomModerationUpdate.
	sendEnvelope(t, wsOwner, protocol.MsgRoomSetLock, protocol.RoomSetLockRequest{Locked: true})
	modOwner, _ := protocol.UnmarshalPayload[protocol.RoomModerationUpdate](readUntilType(t, wsOwner, protocol.MsgRoomModerationUpdate))
	modGuest, _ := protocol.UnmarshalPayload[protocol.RoomModerationUpdate](readUntilType(t, wsGuest, protocol.MsgRoomModerationUpdate))
	if !modOwner.Locked || !modGuest.Locked || modOwner.ByPeerID != joinedOwner.PeerID {
		t.Fatalf("unexpected lock moderation events: owner=%+v guest=%+v", modOwner, modGuest)
	}

	// Lobby ListRooms exposes Locked: true.
	rooms, err := srv.lobby.ListRooms("mod-sec")
	if err != nil || len(rooms) != 1 || !rooms[0].Locked {
		t.Fatalf("expected ListRooms to report Locked=true, got %+v err=%v", rooms, err)
	}

	// Fresh guest is rejected with room_locked.
	wsIntruder := dialTestWS(t, httpAddr)
	defer wsIntruder.Close()
	sendEnvelope(t, wsIntruder, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		GroupSecret: "mod-sec", RoomCode: "lock-room", Role: protocol.RoleGuest,
		PlayerName: "Carol", WGPubKey: "wg-carol", SupportsDynamicTopology: true,
	})
	lockErr, _ := protocol.UnmarshalPayload[protocol.ErrorPayload](readUntilType(t, wsIntruder, protocol.MsgError))
	if lockErr.Code != "room_locked" {
		t.Fatalf("expected room_locked for new guest, got %+v", lockErr)
	}

	// Disconnected existing member (Bob) CAN resume with valid ResumeToken while locked.
	_ = wsGuest.Close()
	time.Sleep(50 * time.Millisecond)

	wsBobResume := dialTestWS(t, httpAddr)
	defer wsBobResume.Close()
	sendEnvelope(t, wsBobResume, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		GroupSecret: "mod-sec", RoomCode: "lock-room", Role: protocol.RoleGuest,
		PlayerName: "Bob", WGPubKey: "wg-bob", ResumeToken: joinedBob.ResumeToken, SupportsDynamicTopology: true,
	})
	resumedBob, err := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, wsBobResume, protocol.MsgRoomJoined))
	if err != nil {
		t.Fatal(err)
	}
	if resumedBob.PeerID != joinedBob.PeerID || !resumedBob.Locked {
		t.Fatalf("expected Bob resume to preserve PeerID and report Locked=true, got %+v", resumedBob)
	}

	// Owner unlocks the room -> Carol can now join cleanly.
	sendEnvelope(t, wsOwner, protocol.MsgRoomSetLock, protocol.RoomSetLockRequest{Locked: false})
	unlockEvt, _ := protocol.UnmarshalPayload[protocol.RoomModerationUpdate](readUntilType(t, wsOwner, protocol.MsgRoomModerationUpdate))
	if unlockEvt.Locked {
		t.Fatalf("expected Locked=false after unlock, got %+v", unlockEvt)
	}

	sendEnvelope(t, wsIntruder, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		GroupSecret: "mod-sec", RoomCode: "lock-room", Role: protocol.RoleGuest,
		PlayerName: "Carol", WGPubKey: "wg-carol", SupportsDynamicTopology: true,
	})
	joinedCarol, err := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, wsIntruder, protocol.MsgRoomJoined))
	if err != nil {
		t.Fatal(err)
	}
	if joinedCarol.Locked || joinedCarol.PeerID == 0 {
		t.Fatalf("expected Carol to join unlocked room cleanly, got %+v", joinedCarol)
	}
}

func TestModeration_KickMemberAndStarHubFailover(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"
	cfg.GroupSecret = "kick-sec"
	cfg.ReconnectGrace = 5 * time.Second

	srv := New(cfg)
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatal(err)
	}

	wsAlice := dialTestWS(t, httpAddr)
	defer wsAlice.Close()
	wsBob := dialTestWS(t, httpAddr)
	defer wsBob.Close()
	wsCarol := dialTestWS(t, httpAddr)
	defer wsCarol.Close()

	sendEnvelope(t, wsAlice, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		GroupSecret: "kick-sec", RoomCode: "kick-room", Role: protocol.RoleHost,
		PlayerName: "Alice", WGPubKey: "wg-a", SupportsDynamicTopology: true,
		Endpoints: protocol.Endpoints{V4: "203.0.113.1:5001", NATType: protocol.NATCone},
	})
	joinedA, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, wsAlice, protocol.MsgRoomJoined))

	sendEnvelope(t, wsBob, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		GroupSecret: "kick-sec", RoomCode: "kick-room", Role: protocol.RoleGuest,
		PlayerName: "Bob", WGPubKey: "wg-b", SupportsDynamicTopology: true,
		Endpoints: protocol.Endpoints{V4: "203.0.113.2:5002", NATType: protocol.NATPublic},
	})
	joinedB, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, wsBob, protocol.MsgRoomJoined))

	sendEnvelope(t, wsCarol, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		GroupSecret: "kick-sec", RoomCode: "kick-room", Role: protocol.RoleGuest,
		PlayerName: "Carol", WGPubKey: "wg-c", SupportsDynamicTopology: true,
		Endpoints: protocol.Endpoints{V4: "203.0.113.3:5003", NATType: protocol.NATCone},
	})
	joinedC, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, wsCarol, protocol.MsgRoomJoined))

	// Non-owner cannot kick anyone.
	sendEnvelope(t, wsBob, protocol.MsgRoomKickPeer, protocol.RoomKickPeerRequest{TargetPeerID: joinedC.PeerID})
	nonOwnerErr, _ := protocol.UnmarshalPayload[protocol.ErrorPayload](readUntilType(t, wsBob, protocol.MsgError))
	if nonOwnerErr.Code != "forbidden" {
		t.Fatalf("expected forbidden for non-owner kick, got %+v", nonOwnerErr)
	}

	// Owner cannot kick self.
	sendEnvelope(t, wsAlice, protocol.MsgRoomKickPeer, protocol.RoomKickPeerRequest{TargetPeerID: joinedA.PeerID})
	selfErr, _ := protocol.UnmarshalPayload[protocol.ErrorPayload](readUntilType(t, wsAlice, protocol.MsgError))
	if selfErr.Code != "invalid_input" {
		t.Fatalf("expected invalid_input for self kick, got %+v", selfErr)
	}

	// Delegate Star Hub to Bob, then have Bob & Carol join room voice, Bob publish shelf & start stream.
	sendEnvelope(t, wsAlice, protocol.MsgRoomSetTopology, protocol.RoomSetTopologyRequest{
		Mode: protocol.TopologyStar, HubPeerID: joinedB.PeerID,
	})
	topo2 := readUntilTopologyRev(t, wsAlice, 2)
	if topo2.HubPeerID != joinedB.PeerID {
		t.Fatalf("expected Bob to be Star Hub, got %+v", topo2)
	}
	_ = readUntilTopologyRev(t, wsBob, 2)
	_ = readUntilTopologyRev(t, wsCarol, 2)

	sendEnvelope(t, wsBob, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{
		ChannelID: "kick-room", VoicePubKey: "vpk-b", SupportsOpus: true,
	})
	voiceB, _ := protocol.UnmarshalPayload[protocol.VoiceJoinedResponse](readUntilType(t, wsBob, protocol.MsgVoiceJoined))
	if voiceB.SurvivalToken == "" {
		t.Fatalf("expected survival token for Bob in room voice")
	}

	sendEnvelope(t, wsCarol, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{
		ChannelID: "kick-room", VoicePubKey: "vpk-c", SupportsOpus: true,
	})
	_, _ = protocol.UnmarshalPayload[protocol.VoiceJoinedResponse](readUntilType(t, wsCarol, protocol.MsgVoiceJoined))

	sendEnvelope(t, wsBob, protocol.MsgShelfPublish, protocol.ShelfPublishRequest{
		Item: protocol.ShelfItem{ShareID: "share-bob", Name: "modpack.zip", Kind: "file", TotalBytes: 1024, FileCount: 1},
	})
	_ = readUntilType(t, wsAlice, protocol.MsgShelfSync)

	sendEnvelope(t, wsBob, protocol.MsgStreamStart, protocol.StreamStartRequest{
		Title: "Bob Stream", Codec: protocol.StreamCodecH264, Width: 1280, Height: 720, FPS: 60,
	})
	streamStart, _ := protocol.UnmarshalPayload[protocol.StreamSyncEvent](readUntilType(t, wsAlice, protocol.MsgStreamSync))
	if !streamStart.Active {
		t.Fatalf("expected active stream from Bob before kick")
	}

	// Alice kicks Bob (who is currently Star Hub, voice member, shelf owner, and active streamer).
	sendEnvelope(t, wsAlice, protocol.MsgRoomKickPeer, protocol.RoomKickPeerRequest{
		TargetPeerID: joinedB.PeerID,
		Reason:       "AFK",
	})

	// Bob receives MsgRoomKicked.
	kickedEvt, _ := protocol.UnmarshalPayload[protocol.RoomKickedEvent](readUntilType(t, wsBob, protocol.MsgRoomKicked))
	if kickedEvt.RoomCode != "kick-room" || kickedEvt.ByPeerID != joinedA.PeerID || kickedEvt.Reason != "AFK" {
		t.Fatalf("unexpected RoomKickedEvent: %+v", kickedEvt)
	}

	// Remaining peers receive topology failover (hub_left -> HubPeerID != Bob).
	waitTopoRev := func(conn *websocket.Conn, minRev uint64) protocol.RoomTopologyUpdateEvent {
		t.Helper()
		for i := 0; i < 32; i++ {
			env := readEnvelope(t, conn)
			if env.Type == protocol.MsgRoomTopologyUpdate {
				evt, err := protocol.UnmarshalPayload[protocol.RoomTopologyUpdateEvent](env)
				if err != nil {
					t.Fatal(err)
				}
				if evt.TopologyRev >= minRev {
					return evt
				}
			}
		}
		t.Fatalf("did not receive room_topology_update >= %d", minRev)
		return protocol.RoomTopologyUpdateEvent{}
	}
	topo3 := waitTopoRev(wsAlice, 3)
	if topo3.HubPeerID == 0 || topo3.HubPeerID == joinedB.PeerID || topo3.Reason != "hub_left" {
		t.Fatalf("expected hub failover after kicking Star Hub, got %+v", topo3)
	}
	_ = waitTopoRev(wsCarol, 3)

	// Bob's shelf item & stream must be cleaned up, and Bob removed from room voice.
	if shelf, ok := srv.lobby.ShelfSnapshot("kick-room"); !ok || len(shelf.Items) != 0 {
		t.Fatalf("expected Bob's shelf item removed on kick, got %+v", shelf)
	}
	if streamSnap, ok := srv.lobby.StreamSnapshot("kick-room"); !ok || streamSnap.Active {
		t.Fatalf("expected Bob's stream stopped on kick, got %+v", streamSnap)
	}

	srv.voice.mu.RLock()
	ch := srv.voice.channels["kick-room"]
	_, bobInVoice := ch.Members[joinedB.PeerID]
	_, bobHasSurvival := ch.SurvivalTokens[joinedB.PeerID]
	srv.voice.mu.RUnlock()
	if bobInVoice || bobHasSurvival {
		t.Fatalf("expected Bob evicted from room voice and survival token revoked (inVoice=%v, survival=%v)", bobInVoice, bobHasSurvival)
	}

	// Bob's ResumeToken is permanently invalidated.
	wsBobRetry := dialTestWS(t, httpAddr)
	defer wsBobRetry.Close()
	sendEnvelope(t, wsBobRetry, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		GroupSecret: "kick-sec", RoomCode: "kick-room", Role: protocol.RoleGuest,
		PlayerName: "Bob", WGPubKey: "wg-b", ResumeToken: joinedB.ResumeToken, SupportsDynamicTopology: true,
	})
	resumeErr, _ := protocol.UnmarshalPayload[protocol.ErrorPayload](readUntilType(t, wsBobRetry, protocol.MsgError))
	if resumeErr.Code != "invalid_resume_token" {
		t.Fatalf("expected invalid_resume_token after kick, got %+v", resumeErr)
	}
}

func TestModeration_VoiceServerMutePersistenceAndAuth(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"
	cfg.GroupSecret = "vmute-sec"

	srv := New(cfg)
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatal(err)
	}

	wsOwner := dialTestWS(t, httpAddr)
	defer wsOwner.Close()
	wsBob := dialTestWS(t, httpAddr)
	defer wsBob.Close()

	sendEnvelope(t, wsOwner, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		GroupSecret: "vmute-sec", RoomCode: "vmute-room", Role: protocol.RoleHost,
		PlayerName: "Alice", WGPubKey: "wg-owner", SupportsDynamicTopology: true,
	})
	joinedOwner, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, wsOwner, protocol.MsgRoomJoined))

	sendEnvelope(t, wsBob, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		GroupSecret: "vmute-sec", RoomCode: "vmute-room", Role: protocol.RoleGuest,
		PlayerName: "Bob", WGPubKey: "wg-bob", SupportsDynamicTopology: true,
	})
	joinedBob, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, wsBob, protocol.MsgRoomJoined))

	// Bob joins room voice (Owner intentionally stays OUT of voice to verify owner still gets roster updates!).
	sendEnvelope(t, wsBob, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{
		ChannelID: "vmute-room", VoicePubKey: "vpk-bob", SupportsOpus: true,
	})
	_, _ = protocol.UnmarshalPayload[protocol.VoiceJoinedResponse](readUntilType(t, wsBob, protocol.MsgVoiceJoined))
	ownerInitialVoiceRoster, _ := protocol.UnmarshalPayload[protocol.VoiceRosterEvent](readUntilType(t, wsOwner, protocol.MsgVoiceRoster))
	if len(ownerInitialVoiceRoster.Members) != 1 || ownerInitialVoiceRoster.Members[0].ServerMuted {
		t.Fatalf("unexpected initial voice roster at owner: %+v", ownerInitialVoiceRoster)
	}

	// Non-owner cannot server-mute.
	sendEnvelope(t, wsBob, protocol.MsgVoiceMuteMember, protocol.VoiceMuteMemberRequest{
		ChannelID: "vmute-room", TargetPeerID: joinedOwner.PeerID, ServerMuted: true,
	})
	nonOwnerErr, _ := protocol.UnmarshalPayload[protocol.ErrorPayload](readUntilType(t, wsBob, protocol.MsgError))
	if nonOwnerErr.Code != "forbidden" {
		t.Fatalf("expected forbidden for non-owner voice mute, got %+v", nonOwnerErr)
	}

	// Owner server-mutes Bob -> both Bob and Owner receive updated MsgVoiceRoster with ServerMuted=true.
	sendEnvelope(t, wsOwner, protocol.MsgVoiceMuteMember, protocol.VoiceMuteMemberRequest{
		ChannelID: "vmute-room", TargetPeerID: joinedBob.PeerID, ServerMuted: true,
	})
	bobMutedRoster, _ := protocol.UnmarshalPayload[protocol.VoiceRosterEvent](readUntilType(t, wsBob, protocol.MsgVoiceRoster))
	ownerMutedRoster, _ := protocol.UnmarshalPayload[protocol.VoiceRosterEvent](readUntilType(t, wsOwner, protocol.MsgVoiceRoster))
	if len(bobMutedRoster.Members) != 1 || !bobMutedRoster.Members[0].ServerMuted {
		t.Fatalf("expected Bob roster ServerMuted=true, got %+v", bobMutedRoster)
	}
	if len(ownerMutedRoster.Members) != 1 || !ownerMutedRoster.Members[0].ServerMuted {
		t.Fatalf("expected Owner roster ServerMuted=true, got %+v", ownerMutedRoster)
	}

	// Bob leaves and rejoins room voice -> ServerMuted MUST persist until owner lifts it.
	sendEnvelope(t, wsBob, protocol.MsgVoiceLeave, protocol.VoiceLeaveRequest{ChannelID: "vmute-room"})
	_ = readUntilType(t, wsOwner, protocol.MsgVoiceRoster)

	sendEnvelope(t, wsBob, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{
		ChannelID: "vmute-room", VoicePubKey: "vpk-bob", SupportsOpus: true,
	})
	bobRejoined, _ := protocol.UnmarshalPayload[protocol.VoiceJoinedResponse](readUntilType(t, wsBob, protocol.MsgVoiceJoined))
	if len(bobRejoined.Members) != 1 || !bobRejoined.Members[0].ServerMuted {
		t.Fatalf("expected ServerMuted=true to persist across voice rejoin, got %+v", bobRejoined.Members)
	}

	// Owner lifts server-mute -> Bob's ServerMuted becomes false.
	sendEnvelope(t, wsOwner, protocol.MsgVoiceMuteMember, protocol.VoiceMuteMemberRequest{
		ChannelID: "vmute-room", TargetPeerID: joinedBob.PeerID, ServerMuted: false,
	})
	bobUnmutedRoster, _ := protocol.UnmarshalPayload[protocol.VoiceRosterEvent](readUntilType(t, wsBob, protocol.MsgVoiceRoster))
	if len(bobUnmutedRoster.Members) != 1 || bobUnmutedRoster.Members[0].ServerMuted {
		t.Fatalf("expected Bob ServerMuted=false after owner unmute, got %+v", bobUnmutedRoster)
	}
}

func TestModeration_VPSSFUServerMuteDropsAndUnmutes(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"
	cfg.GroupSecret = "vpsmute-sec"

	srv := New(cfg)
	httpAddr, udpAddr, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatal(err)
	}
	relayUDP, err := net.ResolveUDPAddr("udp", udpAddr)
	if err != nil {
		t.Fatal(err)
	}

	wsOwner := dialTestWS(t, httpAddr)
	defer wsOwner.Close()
	wsBob := dialTestWS(t, httpAddr)
	defer wsBob.Close()
	wsCarol := dialTestWS(t, httpAddr)
	defer wsCarol.Close()

	sendEnvelope(t, wsOwner, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		GroupSecret: "vpsmute-sec", RoomCode: "vpsmute-room", Role: protocol.RoleHost,
		PlayerName: "Alice", WGPubKey: "wg-a", SupportsDynamicTopology: true,
	})
	_, _ = protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, wsOwner, protocol.MsgRoomJoined))

	sendEnvelope(t, wsBob, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		GroupSecret: "vpsmute-sec", RoomCode: "vpsmute-room", Role: protocol.RoleGuest,
		PlayerName: "Bob", WGPubKey: "wg-b", SupportsDynamicTopology: true,
	})
	joinedBob, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, wsBob, protocol.MsgRoomJoined))

	sendEnvelope(t, wsCarol, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		GroupSecret: "vpsmute-sec", RoomCode: "vpsmute-room", Role: protocol.RoleGuest,
		PlayerName: "Carol", WGPubKey: "wg-c", SupportsDynamicTopology: true,
	})
	_, _ = protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, wsCarol, protocol.MsgRoomJoined))

	// Bob and Carol join room voice (route defaults to VPS SFU).
	sendEnvelope(t, wsBob, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{
		ChannelID: "vpsmute-room", VoicePubKey: "vpk-b", SupportsOpus: true,
	})
	voiceB, _ := protocol.UnmarshalPayload[protocol.VoiceJoinedResponse](readUntilType(t, wsBob, protocol.MsgVoiceJoined))

	sendEnvelope(t, wsCarol, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{
		ChannelID: "vpsmute-room", VoicePubKey: "vpk-c", SupportsOpus: true,
	})
	voiceC, _ := protocol.UnmarshalPayload[protocol.VoiceJoinedResponse](readUntilType(t, wsCarol, protocol.MsgVoiceJoined))

	bindVoiceUDP := func(token, chanID, peerID uint64) *net.UDPConn {
		t.Helper()
		conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
		if err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 512)
		ping := protocol.EncodeVoicePingFrame(protocol.VoicePingFrame{
			SessionToken: token, ChannelID: chanID, SenderPeerID: peerID, Nonce: 1,
		})
		if _, err := conn.WriteToUDP(ping, relayUDP); err != nil {
			t.Fatal(err)
		}
		_ = conn.SetReadDeadline(time.Now().Add(time.Second))
		n, _, err := conn.ReadFromUDP(buf)
		if err != nil {
			t.Fatalf("read challenge pong: %v", err)
		}
		pong, err := protocol.DecodeVoicePingFrame(buf[:n])
		if err != nil || !pong.IsPong || pong.Challenge == 0 {
			t.Fatalf("unexpected challenge pong: %+v err=%v", pong, err)
		}
		echo := protocol.EncodeVoicePingFrame(protocol.VoicePingFrame{
			SessionToken: token, ChannelID: chanID, SenderPeerID: peerID, Nonce: 2, Challenge: pong.Challenge,
		})
		if _, err := conn.WriteToUDP(echo, relayUDP); err != nil {
			t.Fatal(err)
		}
		_ = conn.SetReadDeadline(time.Now().Add(time.Second))
		n, _, err = conn.ReadFromUDP(buf)
		if err != nil {
			t.Fatalf("read bound pong: %v", err)
		}
		pong2, err := protocol.DecodeVoicePingFrame(buf[:n])
		if err != nil || !pong2.IsPong || pong2.Challenge != 0 {
			t.Fatalf("expected bound pong with zero challenge, got %+v err=%v", pong2, err)
		}
		return conn
	}

	udpBob := bindVoiceUDP(voiceB.RelayToken, voiceB.Route.VPSChannelID, voiceB.PeerID)
	defer udpBob.Close()
	udpCarol := bindVoiceUDP(voiceC.RelayToken, voiceC.Route.VPSChannelID, voiceC.PeerID)
	defer udpCarol.Close()

	// Owner server-mutes Bob -> VPS SFU must drop Bob's PacketVoiceData while still answering VoicePing.
	sendEnvelope(t, wsOwner, protocol.MsgVoiceMuteMember, protocol.VoiceMuteMemberRequest{
		ChannelID: "vpsmute-room", TargetPeerID: joinedBob.PeerID, ServerMuted: true,
	})
	_ = readUntilType(t, wsBob, protocol.MsgVoiceRoster)
	_ = readUntilType(t, wsCarol, protocol.MsgVoiceRoster)

	buf := make([]byte, 512)
	pingMuted := protocol.EncodeVoicePingFrame(protocol.VoicePingFrame{
		SessionToken: voiceB.RelayToken, ChannelID: voiceB.Route.VPSChannelID, SenderPeerID: voiceB.PeerID, Nonce: 99,
	})
	_, _ = udpBob.WriteToUDP(pingMuted, relayUDP)
	_ = udpBob.SetReadDeadline(time.Now().Add(time.Second))
	if n, _, err := udpBob.ReadFromUDP(buf); err != nil || protocol.ClassifyPacket(buf[:n]) != protocol.PacketVoicePong {
		t.Fatalf("expected VPS SFU to answer VoicePing for muted Bob, n=%d err=%v", n, err)
	}

	voicePkt := protocol.EncodeVoiceFrame(protocol.VoiceFrame{
		SessionToken: voiceB.RelayToken,
		ChannelID:    voiceB.Route.VPSChannelID,
		SenderPeerID: voiceB.PeerID,
		Epoch:        1,
		Seq:          1,
		Timestamp:    960,
		Payload:      []byte("forged-audio-from-muted-bob"),
	})
	_, _ = udpBob.WriteToUDP(voicePkt, relayUDP)
	_ = udpCarol.SetReadDeadline(time.Now().Add(150 * time.Millisecond))
	if n, _, err := udpCarol.ReadFromUDP(buf); err == nil {
		t.Fatalf("expected VPS SFU to drop PacketVoiceData from muted Bob, but Carol received %d bytes", n)
	}

	// Owner unmutes Bob -> VPS SFU immediately resumes forwarding Bob's PacketVoiceData to Carol.
	sendEnvelope(t, wsOwner, protocol.MsgVoiceMuteMember, protocol.VoiceMuteMemberRequest{
		ChannelID: "vpsmute-room", TargetPeerID: joinedBob.PeerID, ServerMuted: false,
	})
	_ = readUntilType(t, wsBob, protocol.MsgVoiceRoster)
	_ = readUntilType(t, wsCarol, protocol.MsgVoiceRoster)

	_, _ = udpBob.WriteToUDP(voicePkt, relayUDP)
	_ = udpCarol.SetReadDeadline(time.Now().Add(time.Second))
	if n, _, err := udpCarol.ReadFromUDP(buf); err != nil || protocol.ClassifyPacket(buf[:n]) != protocol.PacketVoiceData {
		t.Fatalf("expected VPS SFU to forward Bob's PacketVoiceData after unmute, n=%d err=%v", n, err)
	}
}

func TestModeration_NonVoiceOwnerTransferSyncAndOutOfVoiceUnmute(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"
	cfg.GroupSecret = "xfer-sec"

	srv := New(cfg)
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatal(err)
	}

	wsAlice := dialTestWS(t, httpAddr)
	defer wsAlice.Close()
	wsBob := dialTestWS(t, httpAddr)
	defer wsBob.Close()
	wsCarol := dialTestWS(t, httpAddr)
	defer wsCarol.Close()

	sendEnvelope(t, wsAlice, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		GroupSecret: "xfer-sec", RoomCode: "xfer-room", Role: protocol.RoleHost,
		PlayerName: "Alice", WGPubKey: "wg-a", SupportsDynamicTopology: true,
	})
	_, _ = protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, wsAlice, protocol.MsgRoomJoined))

	sendEnvelope(t, wsBob, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		GroupSecret: "xfer-sec", RoomCode: "xfer-room", Role: protocol.RoleGuest,
		PlayerName: "Bob", WGPubKey: "wg-b", SupportsDynamicTopology: true,
	})
	joinedBob, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, wsBob, protocol.MsgRoomJoined))

	sendEnvelope(t, wsCarol, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		GroupSecret: "xfer-sec", RoomCode: "xfer-room", Role: protocol.RoleGuest,
		PlayerName: "Carol", WGPubKey: "wg-c", SupportsDynamicTopology: true,
	})
	joinedCarol, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, wsCarol, protocol.MsgRoomJoined))

	// Carol joins room voice; Alice mutes Carol; Carol then leaves voice while still in room.
	sendEnvelope(t, wsCarol, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{
		ChannelID: "xfer-room", VoicePubKey: "vpk-c", SupportsOpus: true,
	})
	_, _ = protocol.UnmarshalPayload[protocol.VoiceJoinedResponse](readUntilType(t, wsCarol, protocol.MsgVoiceJoined))
	_ = readUntilType(t, wsAlice, protocol.MsgVoiceRoster)

	sendEnvelope(t, wsAlice, protocol.MsgVoiceMuteMember, protocol.VoiceMuteMemberRequest{
		ChannelID: "xfer-room", TargetPeerID: joinedCarol.PeerID, ServerMuted: true,
	})
	mutedEvt, _ := protocol.UnmarshalPayload[protocol.VoiceRosterEvent](readUntilType(t, wsAlice, protocol.MsgVoiceRoster))
	if len(mutedEvt.ServerMutedPeerIDs) != 1 || mutedEvt.ServerMutedPeerIDs[0] != joinedCarol.PeerID {
		t.Fatalf("expected ServerMutedPeerIDs=[Carol], got %+v", mutedEvt.ServerMutedPeerIDs)
	}

	sendEnvelope(t, wsCarol, protocol.MsgVoiceLeave, protocol.VoiceLeaveRequest{ChannelID: "xfer-room"})
	afterLeaveEvt, _ := protocol.UnmarshalPayload[protocol.VoiceRosterEvent](readUntilType(t, wsAlice, protocol.MsgVoiceRoster))
	if len(afterLeaveEvt.Members) != 0 || len(afterLeaveEvt.ServerMutedPeerIDs) != 1 || afterLeaveEvt.ServerMutedPeerIDs[0] != joinedCarol.PeerID {
		t.Fatalf("expected Carol to remain in ServerMutedPeerIDs after leaving voice, got %+v", afterLeaveEvt)
	}

	// Alice transfers ownership to Bob in Star mode (Alice remains Star Hub; Bob is NOT in voice).
	sendEnvelope(t, wsAlice, protocol.MsgRoomTransferOwner, protocol.RoomTransferOwnerRequest{
		TargetPeerID: joinedBob.PeerID,
	})
	bobSyncedRoster, _ := protocol.UnmarshalPayload[protocol.VoiceRosterEvent](readUntilType(t, wsBob, protocol.MsgVoiceRoster))
	if len(bobSyncedRoster.ServerMutedPeerIDs) != 1 || bobSyncedRoster.ServerMutedPeerIDs[0] != joinedCarol.PeerID {
		t.Fatalf("expected new non-hub owner Bob to receive ServerMutedPeerIDs=[Carol], got %+v", bobSyncedRoster)
	}

	// Bob unmutes Carol while Carol is STILL outside voice -> Bob receives updated VoiceRosterEvent with empty ServerMutedPeerIDs.
	sendEnvelope(t, wsBob, protocol.MsgVoiceMuteMember, protocol.VoiceMuteMemberRequest{
		ChannelID: "xfer-room", TargetPeerID: joinedCarol.PeerID, ServerMuted: false,
	})
	bobUnmutedEvt, _ := protocol.UnmarshalPayload[protocol.VoiceRosterEvent](readUntilType(t, wsBob, protocol.MsgVoiceRoster))
	if len(bobUnmutedEvt.ServerMutedPeerIDs) != 0 {
		t.Fatalf("expected empty ServerMutedPeerIDs after out-of-voice unmute, got %+v", bobUnmutedEvt)
	}

	// Carol rejoins voice -> ServerMuted must be false.
	sendEnvelope(t, wsCarol, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{
		ChannelID: "xfer-room", VoicePubKey: "vpk-c", SupportsOpus: true,
	})
	carolRejoined, _ := protocol.UnmarshalPayload[protocol.VoiceJoinedResponse](readUntilType(t, wsCarol, protocol.MsgVoiceJoined))
	if len(carolRejoined.Members) != 1 || carolRejoined.Members[0].ServerMuted || len(carolRejoined.ServerMutedPeerIDs) != 0 {
		t.Fatalf("expected Carol unmuted on rejoin, got %+v", carolRejoined)
	}
}

func TestModeration_RoomClosedClearsServerMutesOnSurvivingVoice(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"
	cfg.GroupSecret = "closemute-sec"

	srv := New(cfg)
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatal(err)
	}

	wsOwner := dialTestWS(t, httpAddr)
	defer wsOwner.Close()
	wsBob := dialTestWS(t, httpAddr)
	defer wsBob.Close()

	sendEnvelope(t, wsOwner, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		GroupSecret: "closemute-sec", RoomCode: "closemute-room", Role: protocol.RoleHost,
		PlayerName: "Alice", WGPubKey: "wg-a", SupportsDynamicTopology: true,
	})
	joinedOwner, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, wsOwner, protocol.MsgRoomJoined))

	sendEnvelope(t, wsBob, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		GroupSecret: "closemute-sec", RoomCode: "closemute-room", Role: protocol.RoleGuest,
		PlayerName: "Bob", WGPubKey: "wg-b", SupportsDynamicTopology: true,
	})
	joinedBob, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, wsBob, protocol.MsgRoomJoined))

	sendEnvelope(t, wsBob, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{
		ChannelID: "closemute-room", VoicePubKey: "vpk-b", SupportsOpus: true,
	})
	_, _ = protocol.UnmarshalPayload[protocol.VoiceJoinedResponse](readUntilType(t, wsBob, protocol.MsgVoiceJoined))
	_ = readUntilType(t, wsOwner, protocol.MsgVoiceRoster)

	sendEnvelope(t, wsOwner, protocol.MsgVoiceMuteMember, protocol.VoiceMuteMemberRequest{
		ChannelID: "closemute-room", TargetPeerID: joinedBob.PeerID, ServerMuted: true,
	})
	bobMuted, _ := protocol.UnmarshalPayload[protocol.VoiceRosterEvent](readUntilType(t, wsBob, protocol.MsgVoiceRoster))
	if len(bobMuted.Members) != 1 || !bobMuted.Members[0].ServerMuted {
		t.Fatalf("expected Bob muted before room close, got %+v", bobMuted)
	}

	// Simulate permanent room teardown while Bob's voice channel survives on VPS SFU.
	srv.onRoomClosedVoice("closemute-room", joinedOwner.PeerID*0) // roomID=0 matches channel directly
	bobAfterClose, _ := protocol.UnmarshalPayload[protocol.VoiceRosterEvent](readUntilType(t, wsBob, protocol.MsgVoiceRoster))
	if len(bobAfterClose.Members) != 1 || bobAfterClose.Members[0].ServerMuted || len(bobAfterClose.ServerMutedPeerIDs) != 0 {
		t.Fatalf("expected surviving voice member to be unmuted on room close, got %+v", bobAfterClose)
	}
}
