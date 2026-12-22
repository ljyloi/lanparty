package server

import (
	"errors"
	"testing"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestLobbyLifecycle(t *testing.T) {
	lobby := NewLobby("secret-123", 4)

	// Reject wrong group secret.
	_, _, err := lobby.Join(protocol.JoinRoomRequest{
		RoomCode:    "8848",
		GroupSecret: "wrong",
		Role:        protocol.RoleHost,
		WGPubKey:    "host-key",
	})
	if !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("expected ErrUnauthorized, got %v", err)
	}

	// Host creates room -> gets 10.10.0.1.
	host, peers, err := lobby.Join(protocol.JoinRoomRequest{
		RoomCode:    "8848",
		GroupSecret: "secret-123",
		RoomPass:    "civ6",
		Role:        protocol.RoleHost,
		PlayerName:  "Alice",
		Game:        "Civilization VI",
		Title:       "Friday Night Civ",
		GamePort:    62900,
		WGPubKey:    "host-key",
	})
	if err != nil {
		t.Fatalf("host join failed: %v", err)
	}
	if host.VirtualIP != "10.10.0.1" {
		t.Fatalf("host IP = %s, want 10.10.0.1", host.VirtualIP)
	}
	if len(peers) != 0 {
		t.Fatalf("expected 0 peers for host on creation, got %d", len(peers))
	}

	// Guest rejected on wrong room password.
	_, _, err = lobby.Join(protocol.JoinRoomRequest{
		RoomCode:    "8848",
		GroupSecret: "secret-123",
		RoomPass:    "bad-pass",
		Role:        protocol.RoleGuest,
		WGPubKey:    "guest-1-key",
	})
	if !errors.Is(err, ErrInvalidPassword) {
		t.Fatalf("expected ErrInvalidPassword, got %v", err)
	}

	// Guest 1 joins -> gets 10.10.0.2 and receives host peer.
	g1, g1Peers, err := lobby.Join(protocol.JoinRoomRequest{
		RoomCode:    "8848",
		GroupSecret: "secret-123",
		RoomPass:    "civ6",
		Role:        protocol.RoleGuest,
		PlayerName:  "Bob",
		WGPubKey:    "guest-1-key",
	})
	if err != nil {
		t.Fatalf("guest1 join failed: %v", err)
	}
	if g1.VirtualIP != "10.10.0.2" {
		t.Fatalf("guest1 IP = %s, want 10.10.0.2", g1.VirtualIP)
	}
	if len(g1Peers) != 1 || g1Peers[0].VirtualIP != "10.10.0.1" {
		t.Fatalf("expected guest1 peer to be host 10.10.0.1, got %+v", g1Peers)
	}

	// Guest 2 joins -> gets 10.10.0.3.
	g2, _, err := lobby.Join(protocol.JoinRoomRequest{
		RoomCode:    "8848",
		GroupSecret: "secret-123",
		RoomPass:    "civ6",
		Role:        protocol.RoleGuest,
		PlayerName:  "Charlie",
		WGPubKey:    "guest-2-key",
	})
	if err != nil {
		t.Fatalf("guest2 join failed: %v", err)
	}
	if g2.VirtualIP != "10.10.0.3" {
		t.Fatalf("guest2 IP = %s, want 10.10.0.3", g2.VirtualIP)
	}

	// Guest 1 leaves -> IP 10.10.0.2 should be recycled for next guest.
	_, closed := lobby.Leave("8848", g1.PeerID)
	if closed {
		t.Fatalf("room should stay open when guest leaves")
	}

	g3, _, err := lobby.Join(protocol.JoinRoomRequest{
		RoomCode:    "8848",
		GroupSecret: "secret-123",
		RoomPass:    "civ6",
		Role:        protocol.RoleGuest,
		PlayerName:  "Dave",
		WGPubKey:    "guest-3-key",
	})
	if err != nil {
		t.Fatalf("guest3 join failed: %v", err)
	}
	if g3.VirtualIP != "10.10.0.2" {
		t.Fatalf("guest3 IP = %s, want recycled 10.10.0.2", g3.VirtualIP)
	}

	// Verify lobby listing.
	rooms, err := lobby.ListRooms("secret-123")
	if err != nil || len(rooms) != 1 || rooms[0].PlayerCount != 3 || !rooms[0].HasPassword {
		t.Fatalf("unexpected room list: %+v", rooms)
	}
	if _, err := lobby.ListRooms("wrong-secret"); err != ErrUnauthorized {
		t.Fatalf("ListRooms with wrong secret err = %v, want ErrUnauthorized", err)
	}

	// Host leaves -> room survives and transfers ownership/hub to earliest remaining member (g2).
	_, closed = lobby.Leave("8848", host.PeerID)
	if closed {
		t.Fatalf("room should stay open when remaining members exist")
	}
	rooms, _ = lobby.ListRooms("secret-123")
	if len(rooms) != 1 || rooms[0].PlayerCount != 2 || rooms[0].HostName != "Charlie" || rooms[0].HubName != "Charlie" {
		t.Fatalf("expected Charlie promoted to owner/hub, got %+v", rooms)
	}

	// Remaining members leave -> room closes only when empty.
	_, closed = lobby.Leave("8848", g2.PeerID)
	if closed {
		t.Fatalf("room should stay open while g3 remains")
	}
	_, closed = lobby.Leave("8848", g3.PeerID)
	if !closed {
		t.Fatalf("room should close when last member leaves")
	}
	if rooms, _ := lobby.ListRooms("secret-123"); len(rooms) != 0 {
		t.Fatalf("expected 0 rooms after last member leaves")
	}
}
