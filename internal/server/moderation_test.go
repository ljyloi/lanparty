package server

import (
	"context"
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
