package server

import (
	"fmt"
	"testing"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

func addStreamTestRoom(t *testing.T, l *Lobby, roomCode string, guestSpecs []struct {
	name string
	eps  protocol.Endpoints
}) (*Member, []*Member) {
	t.Helper()
	host, _, err := l.Join(protocol.JoinRoomRequest{
		RoomCode:   roomCode,
		Role:       protocol.RoleHost,
		PlayerName: "Host",
		WGPubKey:   "host-pubkey-" + roomCode,
		Endpoints:  protocol.Endpoints{V4: "1.1.1.1:5000", NATType: protocol.NATCone},
	})
	if err != nil {
		t.Fatalf("host join: %v", err)
	}
	guests := make([]*Member, 0, len(guestSpecs))
	for i, g := range guestSpecs {
		m, _, err := l.Join(protocol.JoinRoomRequest{
			RoomCode:   roomCode,
			Role:       protocol.RoleGuest,
			PlayerName: g.name,
			WGPubKey:   fmt.Sprintf("guest-%s-%d", roomCode, i),
			Endpoints:  g.eps,
		})
		if err != nil {
			t.Fatalf("guest %s join: %v", g.name, err)
		}
		guests = append(guests, m)
	}
	return host, guests
}

func TestStreamSingleBroadcasterLockAndHostTakeover(t *testing.T) {
	l := NewLobby("", 16)
	host, guests := addStreamTestRoom(t, l, "LOCK1", []struct {
		name string
		eps  protocol.Endpoints
	}{
		{name: "Alice", eps: protocol.Endpoints{V4: "2.2.2.2:5000", NATType: protocol.NATCone}},
		{name: "Bob", eps: protocol.Endpoints{V4: "3.3.3.3:5000", NATType: protocol.NATCone}},
	})

	evt, err := l.StartStream("LOCK1", guests[0].PeerID, protocol.StreamStartRequest{
		Title: "Alice Gameplay",
		Codec: protocol.StreamCodecSynthetic,
	})
	if err != nil {
		t.Fatalf("Alice start stream: %v", err)
	}
	if !evt.Active || evt.Stream == nil || evt.Stream.StreamerPeerID != guests[0].PeerID {
		t.Fatalf("unexpected start sync: %+v", evt)
	}

	// Second guest cannot steal the lock, even with ForceTakeover=true.
	if _, err := l.StartStream("LOCK1", guests[1].PeerID, protocol.StreamStartRequest{ForceTakeover: true}); err != ErrStreamAlreadyActive {
		t.Fatalf("expected ErrStreamAlreadyActive for guest takeover, got %v", err)
	}

	// Guest cannot stop another guest's stream.
	if _, err := l.StopStream("LOCK1", guests[1].PeerID, ""); err != ErrForbidden {
		t.Fatalf("expected ErrForbidden for guest stop, got %v", err)
	}

	// Host without ForceTakeover is also rejected so accidental double-clicks don't steal.
	if _, err := l.StartStream("LOCK1", host.PeerID, protocol.StreamStartRequest{ForceTakeover: false}); err != ErrStreamAlreadyActive {
		t.Fatalf("expected ErrStreamAlreadyActive for host without force_takeover, got %v", err)
	}

	// Host with ForceTakeover succeeds.
	evt2, err := l.StartStream("LOCK1", host.PeerID, protocol.StreamStartRequest{
		Title:         "Host Takeover",
		ForceTakeover: true,
	})
	if err != nil {
		t.Fatalf("host force takeover: %v", err)
	}
	if !evt2.Active || evt2.Stream.StreamerPeerID != host.PeerID || evt2.Stream.StreamID == evt.Stream.StreamID {
		t.Fatalf("expected fresh host stream, got %+v", evt2)
	}

	// Host stops stream cleanly.
	stopEvt, err := l.StopStream("LOCK1", host.PeerID, evt2.Stream.StreamID)
	if err != nil {
		t.Fatalf("host stop stream: %v", err)
	}
	if stopEvt.Active || stopEvt.Stream != nil {
		t.Fatalf("expected inactive stream after stop, got %+v", stopEvt)
	}
}

func TestStreamTwoLevelTreeSevenNodesAndPreferences(t *testing.T) {
	l := NewLobby("", 16)
	host, guests := addStreamTestRoom(t, l, "TREE7", []struct {
		name string
		eps  protocol.Endpoints
	}{
		{name: "G1-Broadcaster", eps: protocol.Endpoints{V4: "2.0.0.1:5000", NATType: protocol.NATCone}},
		{name: "G2-ConeRelay", eps: protocol.Endpoints{V4: "2.0.0.2:5000", NATType: protocol.NATCone}},
		{name: "G3-LANRelay", eps: protocol.Endpoints{LAN: "192.168.1.3:5000", V4: "2.0.0.3:5000", NATType: protocol.NATCone}},
		{name: "G4-SymNAT", eps: protocol.Endpoints{V4: "2.0.0.4:5000", NATType: protocol.NATSymmetricRand}},
		{name: "G5-OptOut", eps: protocol.Endpoints{V4: "2.0.0.5:5000", NATType: protocol.NATCone}},
		{name: "G6-ConeExtra", eps: protocol.Endpoints{V4: "2.0.0.6:5000", NATType: protocol.NATCone}},
		{name: "G7-Overflow", eps: protocol.Endpoints{V4: "2.0.0.7:5000", NATType: protocol.NATCone}},
	})

	broadcaster := guests[0]
	_, err := l.StartStream("TREE7", broadcaster.PeerID, protocol.StreamStartRequest{
		Codec:       protocol.StreamCodecH264,
		Encoders:    []protocol.StreamCodec{protocol.StreamCodecAV1, protocol.StreamCodecHEVC, protocol.StreamCodecH264},
		BitrateKbps: 3000,
	})
	if err != nil {
		t.Fatalf("start stream: %v", err)
	}

	// Subscribe 6 viewers (Host + G2..G6). G4 is symmetric NAT, G5 opts out of relay, Host should be avoided as Depth-1 when non-host relays exist.
	subs := []struct {
		peerID     uint64
		allowRelay bool
		budgetMbps int
		rttMs      int
	}{
		{peerID: host.PeerID, allowRelay: true, budgetMbps: 20, rttMs: 15},
		{peerID: guests[1].PeerID, allowRelay: true, budgetMbps: 12, rttMs: 22},
		{peerID: guests[2].PeerID, allowRelay: true, budgetMbps: 12, rttMs: 18},
		{peerID: guests[3].PeerID, allowRelay: true, budgetMbps: 20, rttMs: 10},  // Symmetric NAT -> must NOT be Depth-1 relay
		{peerID: guests[4].PeerID, allowRelay: false, budgetMbps: 20, rttMs: 12}, // Opt-out -> must NOT be Depth-1 relay
		{peerID: guests[5].PeerID, allowRelay: true, budgetMbps: 12, rttMs: 30},
	}

	var lastEvt protocol.StreamSyncEvent
	for _, s := range subs {
		lastEvt, err = l.SubscribeStream("TREE7", s.peerID, protocol.StreamSubscribeRequest{
			AllowRelay:       s.allowRelay,
			UploadBudgetMbps: s.budgetMbps,
			RTTMs:            s.rttMs,
			HWDecoders:       []protocol.StreamCodec{protocol.StreamCodecH264, protocol.StreamCodecHEVC},
			SWDecoders:       []protocol.StreamCodec{protocol.StreamCodecH264},
		})
		if err != nil {
			t.Fatalf("subscribe peer %d: %v", s.peerID, err)
		}
	}

	// 7th viewer exceeds StreamMaxViewers (6).
	if _, err := l.SubscribeStream("TREE7", guests[6].PeerID, protocol.StreamSubscribeRequest{AllowRelay: true, UploadBudgetMbps: 12}); err != ErrStreamFull {
		t.Fatalf("expected ErrStreamFull for 7th viewer, got %v", err)
	}

	topo := lastEvt.Topology
	if topo == nil || len(topo.Nodes) != 7 {
		t.Fatalf("expected 7 nodes in topology, got %+v", topo)
	}
	if topo.NegotiatedCodec != protocol.StreamCodecHEVC {
		t.Fatalf("expected negotiated codec hevc, got %s", topo.NegotiatedCodec)
	}

	depthByPeer := make(map[uint64]int)
	childrenByPeer := make(map[uint64]int)
	for _, n := range topo.Nodes {
		depthByPeer[n.PeerID] = n.Depth
		childrenByPeer[n.PeerID] = len(n.Children)
		if n.Depth > protocol.StreamMaxTreeDepth {
			t.Fatalf("node %d exceeded max depth: %d", n.PeerID, n.Depth)
		}
		if len(n.Children) > protocol.StreamMaxFanout {
			t.Fatalf("node %d exceeded max fanout: %d", n.PeerID, len(n.Children))
		}
	}

	// Symmetric NAT (G4) and Opt-Out (G5) must have 0 children (Depth-2 leaves).
	if childrenByPeer[guests[3].PeerID] != 0 || depthByPeer[guests[3].PeerID] != 2 {
		t.Fatalf("symmetric NAT guest should be Depth-2 leaf, got depth=%d children=%d", depthByPeer[guests[3].PeerID], childrenByPeer[guests[3].PeerID])
	}
	if childrenByPeer[guests[4].PeerID] != 0 || depthByPeer[guests[4].PeerID] != 2 {
		t.Fatalf("opt-out guest should be Depth-2 leaf, got depth=%d children=%d", depthByPeer[guests[4].PeerID], childrenByPeer[guests[4].PeerID])
	}
	// Host should be protected (Depth-2) since non-host relayable guests (G2, G3, G6) exist.
	if depthByPeer[host.PeerID] != 2 {
		t.Fatalf("expected game host to be protected from Depth-1 relay, got depth=%d", depthByPeer[host.PeerID])
	}
	// Broadcaster must have exactly 2 children.
	if childrenByPeer[broadcaster.PeerID] != 2 {
		t.Fatalf("expected broadcaster fanout 2, got %d", childrenByPeer[broadcaster.PeerID])
	}
}

func TestStreamParentFailureMigrationAndWeakParentDemotion(t *testing.T) {
	l := NewLobby("", 16)
	host, guests := addStreamTestRoom(t, l, "FAIL1", []struct {
		name string
		eps  protocol.Endpoints
	}{
		{name: "G1", eps: protocol.Endpoints{V4: "2.0.0.1:5000", NATType: protocol.NATCone}},
		{name: "G2", eps: protocol.Endpoints{V4: "2.0.0.2:5000", NATType: protocol.NATCone}},
		{name: "G3", eps: protocol.Endpoints{V4: "2.0.0.3:5000", NATType: protocol.NATCone}},
		{name: "G4", eps: protocol.Endpoints{V4: "2.0.0.4:5000", NATType: protocol.NATCone}},
	})

	_, err := l.StartStream("FAIL1", host.PeerID, protocol.StreamStartRequest{
		Codec:       protocol.StreamCodecH264,
		Encoders:    []protocol.StreamCodec{protocol.StreamCodecAV1, protocol.StreamCodecH264},
		BitrateKbps: 3000,
	})
	if err != nil {
		t.Fatalf("start stream: %v", err)
	}

	// G1 supports AV1 HW, G2 supports AV1 SW, G3 supports only H.264 SW -> should negotiate H.264.
	for i, g := range guests {
		hw := []protocol.StreamCodec{protocol.StreamCodecAV1, protocol.StreamCodecH264}
		sw := []protocol.StreamCodec{protocol.StreamCodecH264}
		if i == 2 {
			hw = nil
			sw = []protocol.StreamCodec{protocol.StreamCodecH264}
		}
		if _, err := l.SubscribeStream("FAIL1", g.PeerID, protocol.StreamSubscribeRequest{
			AllowRelay:       true,
			UploadBudgetMbps: 12,
			RTTMs:            20 + i*2,
			HWDecoders:       hw,
			SWDecoders:       sw,
		}); err != nil {
			t.Fatalf("subscribe G%d: %v", i+1, err)
		}
	}

	snap, ok := l.StreamSnapshot("FAIL1")
	if !ok || !snap.Active || snap.Topology == nil {
		t.Fatalf("expected active stream snapshot")
	}
	if snap.Topology.NegotiatedCodec != protocol.StreamCodecH264 {
		t.Fatalf("expected H.264 fallback when one viewer only has H.264 SW, got %s", snap.Topology.NegotiatedCodec)
	}

	// Find a Depth-1 parent that has at least 1 child, and demote it via LatencyBreach report.
	var weakParent uint64
	var reporterChild uint64
	for _, n := range snap.Topology.Nodes {
		if n.Depth == 1 && len(n.Children) > 0 {
			weakParent = n.PeerID
			reporterChild = n.Children[0].PeerID
			break
		}
	}
	if weakParent == 0 {
		t.Fatalf("expected a Depth-1 parent with children in 4-viewer tree: %+v", snap.Topology.Nodes)
	}

	demotedEvt, changed := l.ReportStreamParent("FAIL1", reporterChild, protocol.StreamParentReport{
		StreamID:      snap.Stream.StreamID,
		ParentPeerID:  weakParent,
		RTTMs:         145,
		LatencyBreach: true,
	})
	if !changed || demotedEvt.Topology == nil {
		t.Fatalf("expected topology change on parent demotion")
	}
	for _, n := range demotedEvt.Topology.Nodes {
		if n.PeerID == weakParent && len(n.Children) != 0 {
			t.Fatalf("demoted weak parent %d still has %d children", weakParent, len(n.Children))
		}
		if n.PeerID == reporterChild && n.ParentPeerID == weakParent {
			t.Fatalf("reporter child %d was not migrated off weak parent %d", reporterChild, weakParent)
		}
	}

	// Now remove an active Depth-1 parent via HandleStreamPeerUnavailable(stopBroadcaster=false)
	// and verify all remaining viewers stay connected.
	var activeD1 uint64
	for _, n := range demotedEvt.Topology.Nodes {
		if n.Depth == 1 {
			activeD1 = n.PeerID
			break
		}
	}
	migratedEvt, changed := l.HandleStreamPeerUnavailable("FAIL1", activeD1, false)
	if !changed || !migratedEvt.Active || migratedEvt.Topology == nil {
		t.Fatalf("expected migrated topology after D1 disconnect")
	}
	if len(migratedEvt.Topology.Nodes) != 4 { // broadcaster + 3 remaining viewers
		t.Fatalf("expected 4 nodes after 1 viewer dropped, got %d", len(migratedEvt.Topology.Nodes))
	}

	// Broadcaster permanent departure stops stream cleanly.
	endedEvt, changed := l.HandleStreamPeerUnavailable("FAIL1", host.PeerID, true)
	if !changed || endedEvt.Active || endedEvt.Stream != nil {
		t.Fatalf("expected stream teardown when broadcaster leaves, got %+v", endedEvt)
	}
}

func TestStreamDemotionExpiresAfterWindow(t *testing.T) {
	l := NewLobby("", 16)
	host, guests := addStreamTestRoom(t, l, "EXP1", []struct {
		name string
		eps  protocol.Endpoints
	}{
		{name: "G1", eps: protocol.Endpoints{V4: "2.0.0.1:5000", NATType: protocol.NATCone}},
	})
	_, _ = l.StartStream("EXP1", host.PeerID, protocol.StreamStartRequest{BitrateKbps: 3000})
	_, _ = l.SubscribeStream("EXP1", guests[0].PeerID, protocol.StreamSubscribeRequest{AllowRelay: true, UploadBudgetMbps: 12})

	// Demotion is active immediately and expires after streamDemoteDuration.
	now := time.Now()
	sub := &streamSubscriber{peerID: guests[0].PeerID, allowRelay: true, uploadBudgetMbps: 12}
	if capNow := relayFanoutCapacity(sub, guests[0], 3000, now.Add(5*time.Second), now); capNow != 0 {
		t.Fatalf("expected 0 capacity while demoted, got %d", capNow)
	}
	if capAfter := relayFanoutCapacity(sub, guests[0], 3000, now.Add(-1*time.Second), now); capAfter != 2 {
		t.Fatalf("expected capacity 2 after demotion expired, got %d", capAfter)
	}
}

func TestStreamReportParentAuthUnlimitedBudgetAndGhostPruning(t *testing.T) {
	l := NewLobby("", 16)
	host, guests := addStreamTestRoom(t, l, "AUTH1", []struct {
		name string
		eps  protocol.Endpoints
	}{
		{name: "G1", eps: protocol.Endpoints{V4: "2.0.0.1:5000", NATType: protocol.NATCone}},
		{name: "G2", eps: protocol.Endpoints{V4: "2.0.0.2:5000", NATType: protocol.NATCone}},
		{name: "G3", eps: protocol.Endpoints{V4: "2.0.0.3:5000", NATType: protocol.NATCone}},
		{name: "G4-Bystander", eps: protocol.Endpoints{V4: "2.0.0.4:5000", NATType: protocol.NATCone}},
	})

	// Unlimited upload budget (0) must be preserved, not overwritten to 12.
	evt, err := l.StartStream("AUTH1", host.PeerID, protocol.StreamStartRequest{
		BitrateKbps:      3000,
		UploadBudgetMbps: 0,
	})
	if err != nil {
		t.Fatalf("StartStream: %v", err)
	}
	if evt.Stream.UploadBudgetMbps != 0 {
		t.Fatalf("expected UploadBudgetMbps=0 (unlimited) to be preserved, got %d", evt.Stream.UploadBudgetMbps)
	}

	// G1 (relay=true), G2 (relay=false), G3 (relay=false) -> G1 is Depth-1 carrying G3 as Depth-2, G2 is Depth-1 leaf.
	_, err = l.SubscribeStream("AUTH1", guests[0].PeerID, protocol.StreamSubscribeRequest{AllowRelay: true, UploadBudgetMbps: 12})
	if err != nil {
		t.Fatalf("sub G1: %v", err)
	}
	_, err = l.SubscribeStream("AUTH1", guests[1].PeerID, protocol.StreamSubscribeRequest{AllowRelay: false, UploadBudgetMbps: 12})
	if err != nil {
		t.Fatalf("sub G2: %v", err)
	}
	syncEvt, err := l.SubscribeStream("AUTH1", guests[2].PeerID, protocol.StreamSubscribeRequest{AllowRelay: false, UploadBudgetMbps: 12})
	if err != nil {
		t.Fatalf("sub G3: %v", err)
	}
	if syncEvt.Stream.ViewerCount != 3 {
		t.Fatalf("expected 3 viewers, got %d", syncEvt.Stream.ViewerCount)
	}

	// Bystander G4 (not subscribed) MUST NOT be able to demote G1.
	if _, changed := l.ReportStreamParent("AUTH1", guests[3].PeerID, protocol.StreamParentReport{
		StreamID:     evt.Stream.StreamID,
		ParentPeerID: guests[0].PeerID,
		Congested:    true,
	}); changed {
		t.Fatalf("unsubscribed bystander must not be allowed to demote Depth-1 parent")
	}

	// Find whichever non-relay guest is placed at Depth-1 directly under Host (not under G1).
	// On Windows where consecutive SubscribeStream calls can share the same clock tick,
	// PeerID tie-breaking determines which of G2/G3 is Depth-1 vs Depth-2 under G1.
	var siblingUnderHost uint64
	for _, n := range syncEvt.Topology.Nodes {
		if n.Depth == 1 && n.PeerID != guests[0].PeerID && n.ParentPeerID == host.PeerID {
			siblingUnderHost = n.PeerID
			break
		}
	}
	if siblingUnderHost == 0 {
		t.Fatalf("expected another Depth-1 sibling under host in topology: %+v", syncEvt.Topology.Nodes)
	}

	// Sibling subscribed under Host (NOT under G1) MUST NOT be able to demote G1.
	if _, changed := l.ReportStreamParent("AUTH1", siblingUnderHost, protocol.StreamParentReport{
		StreamID:      evt.Stream.StreamID,
		ParentPeerID:  guests[0].PeerID,
		LatencyBreach: true,
	}); changed {
		t.Fatalf("unrelated subscriber must not be allowed to demote another Depth-1 parent")
	}

	// Now G1 opts out of relay (allow_relay=false): no Depth-1 node has relay capacity left,
	// so the unplaced Depth-2 leaf must be pruned cleanly (no ghost subscriber counted in ViewerCount).
	prunedEvt, err := l.SubscribeStream("AUTH1", guests[0].PeerID, protocol.StreamSubscribeRequest{AllowRelay: false, UploadBudgetMbps: 12})
	if err != nil {
		t.Fatalf("G1 opt-out update failed: %v", err)
	}
	if prunedEvt.Stream.ViewerCount != len(prunedEvt.Topology.Nodes)-1 {
		t.Fatalf("ViewerCount (%d) diverged from placed topology viewers (%d)", prunedEvt.Stream.ViewerCount, len(prunedEvt.Topology.Nodes)-1)
	}
	if prunedEvt.Stream.ViewerCount != 2 {
		t.Fatalf("expected 2 placed viewers after all relays opted out, got %d", prunedEvt.Stream.ViewerCount)
	}
}

func TestLobbyStreamAudioCodecNegotiation(t *testing.T) {
	l := NewLobby("", 16)
	host, guests := addStreamTestRoom(t, l, "AUD1", []struct {
		name string
		eps  protocol.Endpoints
	}{
		{name: "NewViewer", eps: protocol.Endpoints{V4: "2.2.2.2:5001", NATType: protocol.NATCone}},
		{name: "OldViewer", eps: protocol.Endpoints{V4: "3.3.3.3:5002", NATType: protocol.NATCone}},
	})
	gOpus, gLegacy := guests[0], guests[1]

	// 1. Opus-capable broadcaster starts stream -> defaults to Opus.
	evt, err := l.StartStream("AUD1", host.PeerID, protocol.StreamStartRequest{
		Codec:             protocol.StreamCodecH264,
		Encoders:          []protocol.StreamCodec{protocol.StreamCodecH264},
		AudioEnabled:      true,
		SupportsAudioOpus: true,
	})
	if err != nil {
		t.Fatalf("StartStream: %v", err)
	}
	if evt.Topology.NegotiatedAudioCodec != protocol.StreamAudioCodecOpus || evt.Stream.AudioCodec != protocol.StreamAudioCodecOpus {
		t.Fatalf("initial audio codec = (%q, %q), want opus", evt.Topology.NegotiatedAudioCodec, evt.Stream.AudioCodec)
	}

	// 2. Opus-capable viewer subscribes -> stays Opus.
	evt, err = l.SubscribeStream("AUD1", gOpus.PeerID, protocol.StreamSubscribeRequest{
		HWDecoders:        []protocol.StreamCodec{protocol.StreamCodecH264},
		SupportsAudioOpus: true,
	})
	if err != nil {
		t.Fatalf("SubscribeStream gOpus: %v", err)
	}
	if evt.Topology.NegotiatedAudioCodec != protocol.StreamAudioCodecOpus {
		t.Fatalf("audio codec with Opus viewer = %q, want opus", evt.Topology.NegotiatedAudioCodec)
	}

	// 3. Legacy v0.8.x viewer (SupportsAudioOpus=false) subscribes -> downgrades to ADPCM.
	evt, err = l.SubscribeStream("AUD1", gLegacy.PeerID, protocol.StreamSubscribeRequest{
		HWDecoders:        []protocol.StreamCodec{protocol.StreamCodecH264},
		SupportsAudioOpus: false,
	})
	if err != nil {
		t.Fatalf("SubscribeStream gLegacy: %v", err)
	}
	if evt.Topology.NegotiatedAudioCodec != protocol.StreamAudioCodecADPCM || evt.Stream.AudioCodec != protocol.StreamAudioCodecADPCM {
		t.Fatalf("audio codec with legacy viewer = (%q, %q), want adpcm", evt.Topology.NegotiatedAudioCodec, evt.Stream.AudioCodec)
	}

	// 4. Legacy viewer unsubscribes -> upgrades cleanly back to Opus.
	evt, changed := l.UnsubscribeStream("AUD1", gLegacy.PeerID, evt.Stream.StreamID)
	if !changed {
		t.Fatalf("expected UnsubscribeStream to change topology")
	}
	if evt.Topology.NegotiatedAudioCodec != protocol.StreamAudioCodecOpus || evt.Stream.AudioCodec != protocol.StreamAudioCodecOpus {
		t.Fatalf("audio codec after legacy viewer leaves = (%q, %q), want opus", evt.Topology.NegotiatedAudioCodec, evt.Stream.AudioCodec)
	}

	// 5. Legacy broadcaster (SupportsAudioOpus=false) stays on ADPCM even with Opus viewers.
	evt, err = l.StartStream("AUD1", host.PeerID, protocol.StreamStartRequest{
		Codec:             protocol.StreamCodecH264,
		Encoders:          []protocol.StreamCodec{protocol.StreamCodecH264},
		AudioEnabled:      true,
		SupportsAudioOpus: false,
	})
	if err != nil {
		t.Fatalf("StartStream legacy broadcaster update: %v", err)
	}
	if evt.Topology.NegotiatedAudioCodec != protocol.StreamAudioCodecADPCM {
		t.Fatalf("audio codec for legacy broadcaster = %q, want adpcm", evt.Topology.NegotiatedAudioCodec)
	}
}

func TestStreamTree_PruneUnplacedLegacyViewerUpgradesAudioToOpus(t *testing.T) {
	l := NewLobby("", 16)
	host, guests := addStreamTestRoom(t, l, "PRUNE1", []struct {
		name string
		eps  protocol.Endpoints
	}{
		{name: "V1", eps: protocol.Endpoints{V4: "1.1.1.2:5000", NATType: protocol.NATCone}},
		{name: "V2", eps: protocol.Endpoints{V4: "1.1.1.3:5000", NATType: protocol.NATCone}},
		{name: "V3", eps: protocol.Endpoints{V4: "1.1.1.4:5000", LAN: "192.168.1.4:5000", NATType: protocol.NATPublic}},
		{name: "Legacy", eps: protocol.Endpoints{V4: "1.1.1.5:5000", NATType: protocol.NATSymmetricRand}},
	})
	v1, v2, v3, legacy := guests[0], guests[1], guests[2], guests[3]

	_, err := l.StartStream("PRUNE1", host.PeerID, protocol.StreamStartRequest{
		Title:             "Prune Test",
		Codec:             protocol.StreamCodecH264,
		Encoders:          []protocol.StreamCodec{protocol.StreamCodecH264},
		BitrateKbps:       3000,
		AudioEnabled:      true,
		SupportsAudioOpus: true,
	})
	if err != nil {
		t.Fatalf("StartStream: %v", err)
	}

	// StreamMaxFanout=2: v1 (relay-enabled) and v2 (no-relay) occupy the 2 Depth-1 slots.
	if _, err := l.SubscribeStream("PRUNE1", v1.PeerID, protocol.StreamSubscribeRequest{
		HWDecoders: []protocol.StreamCodec{protocol.StreamCodecH264}, SupportsAudioOpus: true, AllowRelay: true, UploadBudgetMbps: 12,
	}); err != nil {
		t.Fatalf("subscribe v1: %v", err)
	}
	if _, err := l.SubscribeStream("PRUNE1", v2.PeerID, protocol.StreamSubscribeRequest{
		HWDecoders: []protocol.StreamCodec{protocol.StreamCodecH264}, SupportsAudioOpus: true, AllowRelay: false,
	}); err != nil {
		t.Fatalf("subscribe v2: %v", err)
	}
	// v3 (Opus, higher Depth-1 score) and legacy (ADPCM-only) are placed at Depth-2 under v1.
	if _, err := l.SubscribeStream("PRUNE1", v3.PeerID, protocol.StreamSubscribeRequest{
		HWDecoders: []protocol.StreamCodec{protocol.StreamCodecH264}, SupportsAudioOpus: true, AllowRelay: false,
	}); err != nil {
		t.Fatalf("subscribe v3: %v", err)
	}
	evt, err := l.SubscribeStream("PRUNE1", legacy.PeerID, protocol.StreamSubscribeRequest{
		HWDecoders: []protocol.StreamCodec{protocol.StreamCodecH264}, SupportsAudioOpus: false, AllowRelay: false,
	})
	if err != nil {
		t.Fatalf("subscribe legacy: %v", err)
	}
	if evt.Topology.NegotiatedAudioCodec != protocol.StreamAudioCodecADPCM {
		t.Fatalf("expected ADPCM with legacy Depth-2 viewer present, got %q", evt.Topology.NegotiatedAudioCodec)
	}

	// Now v1 (the sole Depth-1 relay) leaves: v2 & v3 fill both Depth-1 slots with AllowRelay=false,
	// so legacy cannot be placed anywhere and is pruned by pruneUnplacedAndRefreshLocked!
	evt, changed := l.HandleStreamPeerUnavailable("PRUNE1", v1.PeerID, false)
	if !changed {
		t.Fatalf("expected stream topology update when v1 left")
	}
	if evt.Stream.ViewerCount != 2 {
		t.Fatalf("expected ViewerCount=2 after pruning unplaced legacy viewer, got %d", evt.Stream.ViewerCount)
	}
	if evt.Topology.NegotiatedAudioCodec != protocol.StreamAudioCodecOpus || evt.Stream.AudioCodec != protocol.StreamAudioCodecOpus {
		t.Fatalf("expected audio codec to upgrade back to opus after pruning legacy viewer, got topo=%q info=%q",
			evt.Topology.NegotiatedAudioCodec, evt.Stream.AudioCodec)
	}
}
