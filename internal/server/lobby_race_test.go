package server

import (
	"testing"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestConnIDPreventsStaleDisconnectFromEvictingResumedPeer(t *testing.T) {
	lobby := NewLobby("secret", 8)

	host, _, _, err := lobby.JoinOrResume(protocol.JoinRoomRequest{
		GroupSecret: "secret",
		RoomCode:    "8848",
		Role:        protocol.RoleHost,
		PlayerName:  "Alice",
		WGPubKey:    "host-key",
	})
	if err != nil {
		t.Fatalf("host join failed: %v", err)
	}
	oldConnID := host.ConnID

	// Simulate peer resuming on a new WebSocket connection before old connection cleanup runs.
	resumedHost, _, resumed, err := lobby.JoinOrResume(protocol.JoinRoomRequest{
		GroupSecret: "secret",
		RoomCode:    "8848",
		Role:        protocol.RoleHost,
		PlayerName:  "Alice",
		WGPubKey:    "host-key",
		ResumeToken: host.ResumeToken,
	})
	if err != nil || !resumed {
		t.Fatalf("host resume failed: resumed=%v err=%v", resumed, err)
	}
	if resumedHost.ConnID == oldConnID {
		t.Fatalf("expected new ConnID on resume, still %d", oldConnID)
	}

	// Stale old connection calling MarkDisconnectedForConn or LeaveForConn must be rejected.
	if _, ok := lobby.MarkDisconnectedForConn("8848", host.PeerID, oldConnID); ok {
		t.Fatal("stale ConnID should not mark resumed peer disconnected")
	}
	if left, _, closed := lobby.LeaveForConn("8848", host.PeerID, oldConnID); left != nil || closed {
		t.Fatalf("stale ConnID should not evict resumed peer: left=%+v closed=%v", left, closed)
	}

	roster := lobby.RoomRoster("8848")
	if len(roster) != 1 || !roster[0].Online {
		t.Fatalf("resumed host should still be online in room, got %+v", roster)
	}
}

func TestRoomReuseNotAffectedByOldRoomTeardown(t *testing.T) {
	lobby := NewLobby("secret", 8)
	relay := NewRelayServer("127.0.0.1:0")
	hub := newSignalingHub()

	// Create Room #1 with code "8848" (Host A + Guest B).
	hostA, _, _, err := lobby.JoinOrResume(protocol.JoinRoomRequest{
		GroupSecret: "secret",
		RoomCode:    "8848",
		Role:        protocol.RoleHost,
		PlayerName:  "HostA",
		WGPubKey:    "key-a",
	})
	if err != nil {
		t.Fatal(err)
	}
	guestB, _, _, err := lobby.JoinOrResume(protocol.JoinRoomRequest{
		GroupSecret: "secret",
		RoomCode:    "8848",
		Role:        protocol.RoleGuest,
		PlayerName:  "GuestB",
		WGPubKey:    "key-b",
	})
	if err != nil {
		t.Fatal(err)
	}

	relay.RegisterSessionInRoom("8848", hostA.RoomID, hostA.PeerID, hostA.RelayToken)
	relay.RegisterSessionInRoom("8848", guestB.RoomID, guestB.PeerID, guestB.RelayToken)
	clA := &wsClient{roomCode: "8848", roomID: hostA.RoomID, connID: hostA.ConnID, peerID: hostA.PeerID}
	clB := &wsClient{roomCode: "8848", roomID: guestB.RoomID, connID: guestB.ConnID, peerID: guestB.PeerID}
	hub.register("8848", hostA.RoomID, hostA.PeerID, protocol.RoleHost, clA)
	hub.register("8848", guestB.RoomID, guestB.PeerID, protocol.RoleGuest, clB)

	// Host A leaves Room #1 -> room survives with Guest B promoted.
	leftA, evictedA, closedA := lobby.LeaveForConn("8848", hostA.PeerID, hostA.ConnID)
	if leftA == nil || closedA || len(evictedA) != 1 {
		t.Fatalf("expected Room #1 to survive Host A leave, got left=%v closed=%v evicted=%v", leftA, closedA, evictedA)
	}
	relay.UnregisterSessionInRoom(hostA.PeerID, leftA.RoomID)
	_, _ = hub.unregisterPeers("8848", leftA.RoomID, hostA.PeerID, evictedA, false)

	// Guest B (now last member) leaves Room #1 in Lobby -> Room #1 closes.
	leftB, evicted1, roomClosed := lobby.LeaveForConn("8848", guestB.PeerID, guestB.ConnID)
	if leftB == nil || !roomClosed || len(evicted1) != 1 {
		t.Fatalf("expected Room #1 closed on last member leave, got left=%v closed=%v evicted=%v", leftB, roomClosed, evicted1)
	}

	// Before Room #1 finishes relay/hub teardown, Host C creates a brand-new Room #2 with the same code "8848".
	hostC, _, _, err := lobby.JoinOrResume(protocol.JoinRoomRequest{
		GroupSecret: "secret",
		RoomCode:    "8848",
		Role:        protocol.RoleHost,
		PlayerName:  "HostC",
		WGPubKey:    "key-c",
	})
	if err != nil {
		t.Fatalf("Host C room recreation failed: %v", err)
	}
	if hostC.RoomID == hostA.RoomID {
		t.Fatalf("expected distinct RoomID for recreated room, got %d", hostC.RoomID)
	}
	relay.RegisterSession("8848", hostC.PeerID, hostC.RelayToken)
	clC := &wsClient{roomCode: "8848", roomID: hostC.RoomID, connID: hostC.ConnID, peerID: hostC.PeerID}
	hub.register("8848", hostC.RoomID, hostC.PeerID, protocol.RoleHost, clC)

	// Now Room #1's delayed relay & hub teardown runs.
	relay.UnregisterPeers(evicted1)
	_, others := hub.unregisterPeers("8848", leftB.RoomID, guestB.PeerID, evicted1, true)

	// Host C from Room #2 must remain completely untouched.
	if len(others) != 0 {
		t.Fatalf("expected no Room #2 clients evicted, got %d clients", len(others))
	}
	if hub.hostOf("8848") != clC {
		t.Fatal("Room #1 teardown wiped Room #2's host from signalingHub")
	}
	if relay.Stats().ActiveSessions != 1 {
		t.Fatalf("expected Room #2 host C relay session to survive, active=%d", relay.Stats().ActiveSessions)
	}
}
