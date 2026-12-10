package server

import (
	"bytes"
	"context"
	"net"
	"testing"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestRelayForwardedCounterVisibleOnReceipt(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	relay := NewRelayServer("127.0.0.1:0")
	conn, err := relay.Listen()
	if err != nil {
		t.Fatalf("relay listen: %v", err)
	}
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- relay.Serve(ctx, conn)
	}()

	relayAddr, err := net.ResolveUDPAddr("udp4", relay.BoundAddr())
	if err != nil {
		t.Fatalf("resolve relay addr: %v", err)
	}

	const (
		roomCode   = "race-room"
		peerA      = uint64(101)
		tokenA     = uint64(1001)
		peerB      = uint64(202)
		tokenB     = uint64(2002)
		numPackets = 50
	)
	relay.RegisterSession(roomCode, peerA, tokenA)
	relay.RegisterSession(roomCode, peerB, tokenB)

	sockA, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatalf("listen sockA: %v", err)
	}
	defer sockA.Close()

	sockB, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatalf("listen sockB: %v", err)
	}
	defer sockB.Close()

	// Register both peers' reflexive addresses with empty keepalive frames.
	keepA := protocol.EncodeRelayFrame(protocol.RelayFrame{SessionToken: tokenA})
	keepB := protocol.EncodeRelayFrame(protocol.RelayFrame{SessionToken: tokenB})
	if _, err := sockA.WriteToUDP(keepA, relayAddr); err != nil {
		t.Fatalf("register A: %v", err)
	}
	if _, err := sockB.WriteToUDP(keepB, relayAddr); err != nil {
		t.Fatalf("register B: %v", err)
	}

	// Wait briefly until sockB's registration is processed by sending a probe from A to B.
	probePayload := []byte{0x04, 0x00, 0x00, 0x00, 'o', 'k'}
	buf := make([]byte, 256)
	deadline := time.Now().Add(2 * time.Second)
	var received uint64
	for received < numPackets {
		frame := protocol.EncodeRelayFrame(protocol.RelayFrame{
			SessionToken: tokenA,
			TargetPeerID: peerB,
			Payload:      probePayload,
		})
		if _, err := sockA.WriteToUDP(frame, relayAddr); err != nil {
			t.Fatalf("send packet: %v", err)
		}
		_ = sockB.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
		n, _, err := sockB.ReadFromUDP(buf)
		if err != nil {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for relayed packets (received %d/%d)", received, numPackets)
			}
			continue
		}
		got, err := protocol.DecodeRelayFrame(buf[:n])
		if err != nil {
			t.Fatalf("decode forwarded frame: %v", err)
		}
		if got.TargetPeerID != peerA || !bytes.Equal(got.Payload, probePayload) {
			t.Fatalf("unexpected forwarded frame: %+v", got)
		}
		received++
		if count := relay.ForwardedPackets(); count < received {
			t.Fatalf("forwarded counter lagged behind receipt: got %d, want >= %d", count, received)
		}
	}

	cancel()
	if err := <-serveDone; err != nil {
		t.Fatalf("relay serve exited with error: %v", err)
	}
}

func TestRelayRateLimiterEnforcesPPSAndBytes(t *testing.T) {
	relay := NewRelayServer("127.0.0.1:0")
	relay.SetLimits(3, 4096)
	relay.RegisterSession("room1", 1, 1001)

	relay.mu.Lock()
	sess := relay.byPeerID[1]
	t0 := time.Unix(1000, 0)
	// First 3 packets fit inside 3 PPS and 4096 bytes burst.
	for i := 0; i < 3; i++ {
		if !relay.allowLocked(sess, 1000, t0) {
			t.Fatalf("packet %d unexpectedly throttled", i)
		}
	}
	// 4th packet at same instant exceeds 3 PPS.
	if relay.allowLocked(sess, 1000, t0) {
		t.Fatalf("4th packet should be throttled by PPS limit")
	}
	// After 1 second refill, tokens are replenished.
	if !relay.allowLocked(sess, 1000, t0.Add(time.Second)) {
		t.Fatalf("packet after 1s refill should be allowed")
	}
	relay.mu.Unlock()
}
