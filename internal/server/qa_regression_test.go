package server

import (
	"net"
	"testing"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestEchoPerIPRateLimiterNoQuadraticInflation(t *testing.T) {
	r := &RelayServer{
		echoPerIPRate: 10,
		echoIPBuckets: make(map[string]*echoBucket),
	}
	src := net.IPv4(203, 0, 113, 5)
	now := time.Now()

	// Drain initial burst (10 tokens = 1x rate).
	allowedBurst := 0
	for i := 0; i < 40; i++ {
		if r.allowEcho(src, now) {
			allowedBurst++
		}
	}
	if allowedBurst != 10 {
		t.Fatalf("expected initial burst 10, got %d", allowedBurst)
	}

	// Hammer at 1000 pps for 1 second (1ms steps). At 10 pps rate, at most ~10 packets should be allowed.
	allowedDuringFlood := 0
	for i := 1; i <= 1000; i++ {
		if r.allowEcho(src, now.Add(time.Duration(i)*time.Millisecond)) {
			allowedDuringFlood++
		}
	}
	if allowedDuringFlood > 12 {
		t.Fatalf("per-IP Echo rate limiter allowed %d packets in 1s under flood (rate=10 pps); quadratic refill bug?", allowedDuringFlood)
	}
}

func TestStreamTreePrunesUnplacedSubscribersOnMutation(t *testing.T) {
	lobby := NewLobby("", 16)
	hostJoin, _, err := lobby.Join(protocol.JoinRoomRequest{RoomCode: "st-prune", Role: protocol.RoleHost, PlayerName: "Host", WGPubKey: "h"})
	if err != nil {
		t.Fatalf("host join: %v", err)
	}
	var peers []uint64
	for i := 1; i <= 4; i++ {
		res, _, err := lobby.Join(protocol.JoinRoomRequest{
			RoomCode:   "st-prune",
			Role:       protocol.RoleGuest,
			PlayerName: "G",
			WGPubKey:   string(rune('a' + i)),
		})
		if err != nil {
			t.Fatalf("guest %d join: %v", i, err)
		}
		peers = append(peers, res.PeerID)
	}

	if _, err := lobby.StartStream("st-prune", hostJoin.PeerID, protocol.StreamStartRequest{
		Codec:    protocol.StreamCodecHEVC,
		Encoders: []protocol.StreamCodec{protocol.StreamCodecHEVC, protocol.StreamCodecH264},
	}); err != nil {
		t.Fatalf("StartStream: %v", err)
	}

	// G1 allows relay (D1), G2 disables relay (D1), G3 & G4 attach under G1 (D2).
	for i, pid := range peers {
		_, err := lobby.SubscribeStream("st-prune", pid, protocol.StreamSubscribeRequest{
			AllowRelay:       i == 0,
			UploadBudgetMbps: 12,
			HWDecoders:       []protocol.StreamCodec{protocol.StreamCodecHEVC, protocol.StreamCodecH264},
			SWDecoders:       []protocol.StreamCodec{protocol.StreamCodecH264},
		})
		if err != nil {
			t.Fatalf("SubscribeStream peer[%d]: %v", i, err)
		}
	}

	// G1 leaves: remaining 3 viewers all have AllowRelay=false, so only 2 can sit at D1 and 1 cannot be placed.
	evt, changed := lobby.UnsubscribeStream("st-prune", peers[0], "")
	if !changed || evt.Stream == nil || evt.Topology == nil {
		t.Fatalf("expected stream sync after G1 leaves")
	}
	if evt.Stream.ViewerCount != 2 {
		t.Fatalf("expected unplaced ghost subscriber to be pruned (ViewerCount=2), got %d", evt.Stream.ViewerCount)
	}
}
