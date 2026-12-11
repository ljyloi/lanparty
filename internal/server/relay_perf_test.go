package server

import (
	"bytes"
	"context"
	"net"
	"testing"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestRelayRoomIndexAndZeroCopyForwarding(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	relay := NewRelayServer("127.0.0.1:0")
	conn, err := relay.Listen()
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = relay.Serve(ctx, conn) }()
	serverAddr := conn.LocalAddr().(*net.UDPAddr)

	// Re-registering same peerID with a new token cleans up the old token.
	relay.RegisterSession("room-a", 1, 1001)
	relay.RegisterSession("room-a", 1, 1002)
	relay.RegisterSession("room-a", 2, 2001)
	relay.RegisterSession("room-b", 3, 3001)

	relay.mu.RLock()
	if _, leaked := relay.byToken[1001]; leaked {
		relay.mu.RUnlock()
		t.Fatal("old SessionToken 1001 leaked in byToken after re-register")
	}
	if len(relay.byRoom["room-a"]) != 2 || len(relay.byRoom["room-b"]) != 1 {
		relay.mu.RUnlock()
		t.Fatalf("unexpected byRoom counts: room-a=%d room-b=%d", len(relay.byRoom["room-a"]), len(relay.byRoom["room-b"]))
	}
	relay.mu.RUnlock()

	// Bind two UDP clients for peers 1 and 2, send keepalives, and verify zero-copy forward.
	c1, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer c1.Close()
	c2, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()

	_, _ = c1.WriteToUDP(protocol.EncodeRelayFrame(protocol.RelayFrame{SessionToken: 1002}), serverAddr)
	_, _ = c2.WriteToUDP(protocol.EncodeRelayFrame(protocol.RelayFrame{SessionToken: 2001}), serverAddr)
	time.Sleep(30 * time.Millisecond)

	payload := bytes.Repeat([]byte{0x04, 0x00, 0x00, 0x00, 0xde, 0xad, 0xbe, 0xef}, 16)
	_, err = c1.WriteToUDP(protocol.EncodeRelayFrame(protocol.RelayFrame{
		SessionToken: 1002,
		TargetPeerID: 2,
		Payload:      payload,
	}), serverAddr)
	if err != nil {
		t.Fatal(err)
	}

	buf := make([]byte, 512)
	_ = c2.SetReadDeadline(time.Now().Add(time.Second))
	n, _, err := c2.ReadFromUDP(buf)
	if err != nil {
		t.Fatalf("peer 2 read failed: %v", err)
	}
	got, err := protocol.DecodeRelayFrame(buf[:n])
	if err != nil {
		t.Fatalf("DecodeRelayFrame failed: %v", err)
	}
	if got.SessionToken != 0 || got.TargetPeerID != 1 || !bytes.Equal(got.Payload, payload) {
		t.Fatalf("unexpected forwarded frame: token=%d sender=%d payloadMatch=%v",
			got.SessionToken, got.TargetPeerID, bytes.Equal(got.Payload, payload))
	}

	// UnregisterRoom removes only room-a sessions and leaves room-b intact.
	relay.UnregisterRoom("room-a")
	relay.mu.RLock()
	if len(relay.byRoom["room-a"]) != 0 || len(relay.byPeerID) != 1 || len(relay.byToken) != 1 {
		relay.mu.RUnlock()
		t.Fatalf("unexpected maps after UnregisterRoom(room-a): peers=%d tokens=%d rooms=%d",
			len(relay.byPeerID), len(relay.byToken), len(relay.byRoom))
	}
	relay.mu.RUnlock()
}
