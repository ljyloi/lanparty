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

func TestBroadcasterHubLeaveDoesNotResurrectZombieStream(t *testing.T) {
	lobby := NewLobby("", 16)
	host, _, _, _, _, err := lobby.JoinOrResumeWithTopology(protocol.JoinRoomRequest{
		RoomCode:                "zombie-stream",
		Role:                    protocol.RoleHost,
		PlayerName:              "Alice",
		WGPubKey:                "alice-key",
		SupportsDynamicTopology: true,
	})
	if err != nil {
		t.Fatalf("host join: %v", err)
	}
	guest, _, _, _, _, err := lobby.JoinOrResumeWithTopology(protocol.JoinRoomRequest{
		RoomCode:                "zombie-stream",
		Role:                    protocol.RoleGuest,
		PlayerName:              "Bob",
		WGPubKey:                "bob-key",
		SupportsDynamicTopology: true,
	})
	if err != nil {
		t.Fatalf("guest join: %v", err)
	}
	if _, err := lobby.StartStream("zombie-stream", host.PeerID, protocol.StreamStartRequest{
		Codec: protocol.StreamCodecSynthetic,
	}); err != nil {
		t.Fatalf("StartStream: %v", err)
	}
	if _, err := lobby.SubscribeStream("zombie-stream", guest.PeerID, protocol.StreamSubscribeRequest{
		AllowRelay: true,
	}); err != nil {
		t.Fatalf("SubscribeStream: %v", err)
	}

	res := lobby.LeaveDetailed("zombie-stream", host.PeerID, host.ConnID)
	if res.RoomClosed {
		t.Fatalf("expected dynamic-topology room to survive host leave")
	}
	if res.NextTopo == nil {
		t.Fatalf("expected NextTopo after host/hub leave")
	}
	if res.NextTopo.StreamSync != nil {
		t.Fatalf("NextTopo.StreamSync must be nil when the departing Hub/Owner IS the broadcaster, got active=%v", res.NextTopo.StreamSync.Active)
	}
}

func TestMixedLegacyGuestEvictedOnHostLeaveAndRejectedOnMigratedRoom(t *testing.T) {
	lobby := NewLobby("", 16)
	host, _, _, _, _, err := lobby.JoinOrResumeWithTopology(protocol.JoinRoomRequest{
		RoomCode:                "mixed-legacy",
		Role:                    protocol.RoleHost,
		PlayerName:              "Alice",
		WGPubKey:                "k-alice",
		SupportsDynamicTopology: true,
	})
	if err != nil {
		t.Fatalf("host join: %v", err)
	}
	v7Guest, _, _, _, _, err := lobby.JoinOrResumeWithTopology(protocol.JoinRoomRequest{
		RoomCode:                "mixed-legacy",
		Role:                    protocol.RoleGuest,
		PlayerName:              "BobV7",
		WGPubKey:                "k-bob",
		SupportsDynamicTopology: true,
	})
	if err != nil {
		t.Fatalf("v7 guest join: %v", err)
	}
	legacyGuest, _, _, _, _, err := lobby.JoinOrResumeWithTopology(protocol.JoinRoomRequest{
		RoomCode:                "mixed-legacy",
		Role:                    protocol.RoleGuest,
		PlayerName:              "CarolV6",
		WGPubKey:                "k-carol",
		SupportsDynamicTopology: false,
	})
	if err != nil {
		t.Fatalf("legacy guest join: %v", err)
	}

	res := lobby.LeaveDetailed("mixed-legacy", host.PeerID, host.ConnID)
	if res.RoomClosed {
		t.Fatalf("expected room to survive for v0.7.0 guest BobV7")
	}
	foundLegacyEvicted := false
	for _, pid := range res.EvictedPeerIDs {
		if pid == legacyGuest.PeerID {
			foundLegacyEvicted = true
		}
	}
	if !foundLegacyEvicted {
		t.Fatalf("expected legacy guest %d to be evicted on host leave, got evicted=%v", legacyGuest.PeerID, res.EvictedPeerIDs)
	}

	// Surviving v0.7.0 owner BobV7 must now be able to switch to Mesh (not poisoned by legacy zombie).
	if _, _, err := lobby.SetRoomTopology("mixed-legacy", host.RoomID, v7Guest.PeerID, protocol.RoomSetTopologyRequest{
		Mode: protocol.TopologyMesh,
	}); err != nil {
		t.Fatalf("SetRoomTopology after legacy eviction failed: %v", err)
	}

	// Switch back to Star (Hub=BobV7 with VirtualIP 10.10.0.2 != 10.10.0.1); a new legacy guest must be rejected.
	if _, _, err := lobby.SetRoomTopology("mixed-legacy", host.RoomID, v7Guest.PeerID, protocol.RoomSetTopologyRequest{
		Mode:      protocol.TopologyStar,
		HubPeerID: v7Guest.PeerID,
	}); err != nil {
		t.Fatalf("SetRoomTopology back to Star failed: %v", err)
	}
	if _, _, _, _, _, err := lobby.JoinOrResumeWithTopology(protocol.JoinRoomRequest{
		RoomCode:                "mixed-legacy",
		Role:                    protocol.RoleGuest,
		PlayerName:              "DaveV6",
		WGPubKey:                "k-dave",
		SupportsDynamicTopology: false,
	}); err == nil {
		t.Fatalf("expected legacy guest joining migrated non-10.10.0.1 Hub room to be rejected")
	}
}

func TestSyncVoiceHubResetsStaleHostReadyOnHubChange(t *testing.T) {
	ch := &VoiceChannelState{
		ChannelID:      "room-1",
		VoiceHubPeerID: 101,
		HostVoiceIP:    "10.10.0.1",
		HostOnline:     true,
		HostReady:      true,
		HostVoicePort:  48100,
		TopologyRev:    1,
		DegradedPeers:  map[uint64]time.Time{202: time.Now()},
		Members: map[uint64]*voiceMemberEntry{
			101: {Member: protocol.VoiceMember{PeerID: 101, IsHost: true}},
			202: {Member: protocol.VoiceMember{PeerID: 202, IsHost: false}},
		},
	}

	hubChanged, rosterChanged := ch.syncVoiceHubLocked(2, 202, "10.10.0.2", true)
	if !hubChanged || !rosterChanged {
		t.Fatalf("expected hubChanged=true & rosterChanged=true, got %v/%v", hubChanged, rosterChanged)
	}
	if ch.HostReady || ch.HostVoicePort != 0 || len(ch.DegradedPeers) != 0 {
		t.Fatalf("expected stale HostReady/Port/DegradedPeers cleared on hub change, got ready=%v port=%d degraded=%d",
			ch.HostReady, ch.HostVoicePort, len(ch.DegradedPeers))
	}
	if ch.Members[101].Member.IsHost || !ch.Members[202].Member.IsHost {
		t.Fatalf("expected IsHost updated to new hub 202, got 101=%v 202=%v",
			ch.Members[101].Member.IsHost, ch.Members[202].Member.IsHost)
	}
}
