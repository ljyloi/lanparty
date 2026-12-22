package server

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

func readUntilTopologyRev(t *testing.T, conn *websocket.Conn, minRev uint64) protocol.RoomTopologyUpdateEvent {
	t.Helper()
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		env := readUntilType(t, conn, protocol.MsgRoomTopologyUpdate)
		evt, err := protocol.UnmarshalPayload[protocol.RoomTopologyUpdateEvent](env)
		if err != nil {
			t.Fatalf("unmarshal topology update: %v", err)
		}
		if evt.TopologyRev >= minRev {
			return evt
		}
	}
	t.Fatalf("timeout waiting for topology_rev >= %d", minRev)
	return protocol.RoomTopologyUpdateEvent{}
}

func peerAllowedMap(peers []protocol.PeerInfo) map[uint64][]string {
	out := make(map[uint64][]string, len(peers))
	for _, p := range peers {
		out[p.PeerID] = append([]string(nil), p.AllowedIPs...)
	}
	return out
}

func TestDynamicTopology_CreateMeshInitialPeersAndListRooms(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"
	cfg.GroupSecret = "topo-sec"

	srv := New(cfg)
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatal(err)
	}

	wsA := dialTestWS(t, httpAddr)
	defer wsA.Close()
	wsB := dialTestWS(t, httpAddr)
	defer wsB.Close()
	wsC := dialTestWS(t, httpAddr)
	defer wsC.Close()

	sendEnvelope(t, wsA, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		GroupSecret: "topo-sec", RoomCode: "mesh-room", Role: protocol.RoleHost,
		PlayerName: "Alice", WGPubKey: "wg-a", Topology: protocol.TopologyMesh, SupportsDynamicTopology: true,
		Endpoints: protocol.Endpoints{V4: "203.0.113.1:5001", NATType: protocol.NATCone},
	})
	joinedA, err := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, wsA, protocol.MsgRoomJoined))
	if err != nil {
		t.Fatal(err)
	}
	if joinedA.Topology != protocol.TopologyMesh || joinedA.OwnerPeerID != joinedA.PeerID || joinedA.HubPeerID != 0 || joinedA.HubIP != "" {
		t.Fatalf("unexpected mesh joinedA: %+v", joinedA)
	}

	// Legacy v0.6.1 client (SupportsDynamicTopology=false) trying to join a Mesh room must receive upgrade_required!
	wsLegacy := dialTestWS(t, httpAddr)
	defer wsLegacy.Close()
	sendEnvelope(t, wsLegacy, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		GroupSecret: "topo-sec", RoomCode: "mesh-room", Role: protocol.RoleGuest,
		PlayerName: "OldClient", WGPubKey: "wg-old",
	})
	legacyErr, _ := protocol.UnmarshalPayload[protocol.ErrorPayload](readUntilType(t, wsLegacy, protocol.MsgError))
	if legacyErr.Code != "upgrade_required" {
		t.Fatalf("expected upgrade_required for legacy client joining mesh room, got %+v", legacyErr)
	}

	sendEnvelope(t, wsB, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		GroupSecret: "topo-sec", RoomCode: "mesh-room", Role: protocol.RoleGuest,
		PlayerName: "Bob", WGPubKey: "wg-b", SupportsDynamicTopology: true,
		Endpoints: protocol.Endpoints{V4: "203.0.113.2:5002", NATType: protocol.NATCone},
	})
	joinedB, err := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, wsB, protocol.MsgRoomJoined))
	if err != nil {
		t.Fatal(err)
	}
	if joinedB.Topology != protocol.TopologyMesh || joinedB.OwnerPeerID != joinedA.PeerID || joinedB.HubPeerID != 0 {
		t.Fatalf("unexpected mesh joinedB: %+v", joinedB)
	}
	if got := peerAllowedMap(joinedB.Peers); len(got) != 1 || !slices.Equal(got[joinedA.PeerID], []string{"10.10.0.1/32"}) {
		t.Fatalf("mesh joinedB peers = %+v, want only Alice /32", got)
	}

	sendEnvelope(t, wsC, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		GroupSecret: "topo-sec", RoomCode: "mesh-room", Role: protocol.RoleGuest,
		PlayerName: "Carol", WGPubKey: "wg-c", SupportsDynamicTopology: true,
		Endpoints: protocol.Endpoints{V4: "203.0.113.3:5003", NATType: protocol.NATPublic},
	})
	joinedC, err := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, wsC, protocol.MsgRoomJoined))
	if err != nil {
		t.Fatal(err)
	}
	gotC := peerAllowedMap(joinedC.Peers)
	if len(gotC) != 2 || !slices.Equal(gotC[joinedA.PeerID], []string{"10.10.0.1/32"}) || !slices.Equal(gotC[joinedB.PeerID], []string{"10.10.0.2/32"}) {
		t.Fatalf("mesh joinedC peers = %+v, want Alice /32 and Bob /32", gotC)
	}

	// Both A and B must have received PeerSync for Carol with /32 AllowedIPs.
	syncA, _ := protocol.UnmarshalPayload[protocol.PeerSyncEvent](readUntilType(t, wsA, protocol.MsgPeerSync))
	for syncA.Peer.PeerID != joinedC.PeerID {
		syncA, _ = protocol.UnmarshalPayload[protocol.PeerSyncEvent](readUntilType(t, wsA, protocol.MsgPeerSync))
	}
	if !slices.Equal(syncA.Peer.AllowedIPs, []string{"10.10.0.3/32"}) {
		t.Fatalf("Alice PeerSync for Carol AllowedIPs = %v, want [10.10.0.3/32]", syncA.Peer.AllowedIPs)
	}
	syncB, _ := protocol.UnmarshalPayload[protocol.PeerSyncEvent](readUntilType(t, wsB, protocol.MsgPeerSync))
	if syncB.Peer.PeerID != joinedC.PeerID || !slices.Equal(syncB.Peer.AllowedIPs, []string{"10.10.0.3/32"}) {
		t.Fatalf("Bob PeerSync for Carol = %+v, want Carol /32", syncB)
	}

	// Shortcuts in Mesh mode must be rejected as unnecessary.
	sendEnvelope(t, wsB, protocol.MsgShortcutRequest, protocol.ShortcutRequest{TargetPeerID: joinedC.PeerID})
	errPayload, _ := protocol.UnmarshalPayload[protocol.ErrorPayload](readUntilType(t, wsB, protocol.MsgError))
	if errPayload.Code != "invalid_input" {
		t.Fatalf("expected invalid_input for mesh shortcut, got %+v", errPayload)
	}

	// ListRooms must report Topology=mesh and empty HubName.
	rooms, err := srv.lobby.ListRooms("topo-sec")
	if err != nil || len(rooms) != 1 || rooms[0].Topology != protocol.TopologyMesh || rooms[0].HubName != "" || rooms[0].HostName != "Alice" {
		t.Fatalf("unexpected mesh room summary: %+v err=%v", rooms, err)
	}
}

func TestDynamicTopology_StarHubSwitchDecoupledOwnerShortcutAndVoiceMigration(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"

	srv := New(cfg)
	srv.topoCooldown = 0 // test exercises rapid multi-step topology transitions
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatal(err)
	}

	wsA := dialTestWS(t, httpAddr)
	defer wsA.Close()
	wsB := dialTestWS(t, httpAddr)
	defer wsB.Close()
	wsC := dialTestWS(t, httpAddr)
	defer wsC.Close()

	sendEnvelope(t, wsA, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "star-room", Role: protocol.RoleHost, PlayerName: "Alice", WGPubKey: "wg-a", SupportsDynamicTopology: true,
		Endpoints: protocol.Endpoints{V4: "203.0.113.1:5001", NATType: protocol.NATSymmetricRand},
	})
	joinedA, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, wsA, protocol.MsgRoomJoined))

	sendEnvelope(t, wsB, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "star-room", Role: protocol.RoleGuest, PlayerName: "Bob", WGPubKey: "wg-b", SupportsDynamicTopology: true,
		Endpoints: protocol.Endpoints{V4: "203.0.113.2:5002", NATType: protocol.NATPublic},
	})
	joinedB, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, wsB, protocol.MsgRoomJoined))

	sendEnvelope(t, wsC, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "star-room", Role: protocol.RoleGuest, PlayerName: "Carol", WGPubKey: "wg-c", SupportsDynamicTopology: true,
		Endpoints: protocol.Endpoints{V4: "203.0.113.3:5003", NATType: protocol.NATCone},
	})
	joinedC, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, wsC, protocol.MsgRoomJoined))

	// Join room voice for Alice and Carol; Alice reports HostSFU ready initially.
	sendEnvelope(t, wsA, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{ChannelID: "star-room", VoicePubKey: "vpk-a"})
	_ = readUntilType(t, wsA, protocol.MsgVoiceJoined)
	sendEnvelope(t, wsC, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{ChannelID: "star-room", VoicePubKey: "vpk-c"})
	_ = readUntilType(t, wsC, protocol.MsgVoiceJoined)
	sendEnvelope(t, wsA, protocol.MsgVoiceHostStatus, protocol.VoiceHostStatusReport{
		ChannelID: "star-room", Ready: true, HostVoicePort: 48100,
	})
	initRoute, _ := protocol.UnmarshalPayload[protocol.VoiceRouteUpdate](readUntilType(t, wsC, protocol.MsgVoiceRouteUpdate))
	if initRoute.ActiveHub != protocol.VoiceHubHost || initRoute.HostVoiceIP != "10.10.0.1" {
		t.Fatalf("expected initial HostSFU on Alice (10.10.0.1), got %+v", initRoute)
	}

	// Non-owner Bob attempts to change topology -> must be rejected with forbidden.
	sendEnvelope(t, wsB, protocol.MsgRoomSetTopology, protocol.RoomSetTopologyRequest{
		Mode: protocol.TopologyStar, HubPeerID: joinedB.PeerID,
	})
	errB, _ := protocol.UnmarshalPayload[protocol.ErrorPayload](readUntilType(t, wsB, protocol.MsgError))
	if errB.Code != "forbidden" {
		t.Fatalf("expected forbidden for non-owner topology switch, got %+v", errB)
	}

	// Owner Alice designates Bob as Star Hub (decoupled: Owner=Alice, Hub=Bob).
	sendEnvelope(t, wsA, protocol.MsgRoomSetTopology, protocol.RoomSetTopologyRequest{
		Mode: protocol.TopologyStar, HubPeerID: joinedB.PeerID,
	})

	// P1-1 ordering check: VoiceRouteUpdate (VPS fallback targeting Bob) is sent BEFORE RoomTopologyUpdate!
	migratedRoute, _ := protocol.UnmarshalPayload[protocol.VoiceRouteUpdate](readUntilType(t, wsC, protocol.MsgVoiceRouteUpdate))
	if migratedRoute.ActiveHub != protocol.VoiceHubVPS || migratedRoute.HostVoiceIP != "10.10.0.2" {
		t.Fatalf("expected VPS fallback targeting new Hub Bob (10.10.0.2), got %+v", migratedRoute)
	}
	// Non-voice Hub Bob must also receive MsgVoiceRoster before RoomTopologyUpdate so HostSFU ACL is populated.
	bobVoiceRoster, _ := protocol.UnmarshalPayload[protocol.VoiceRosterEvent](readUntilType(t, wsB, protocol.MsgVoiceRoster))
	if len(bobVoiceRoster.Members) != 2 {
		t.Fatalf("expected non-voice new Hub Bob to receive 2 voice members, got %+v", bobVoiceRoster)
	}

	topoA := readUntilTopologyRev(t, wsA, joinedA.TopologyRev+1)
	topoB := readUntilTopologyRev(t, wsB, joinedA.TopologyRev+1)
	topoC := readUntilTopologyRev(t, wsC, joinedA.TopologyRev+1)

	for name, ev := range map[string]protocol.RoomTopologyUpdateEvent{"Alice": topoA, "Bob": topoB, "Carol": topoC} {
		if ev.Mode != protocol.TopologyStar || ev.OwnerPeerID != joinedA.PeerID || ev.HubPeerID != joinedB.PeerID || ev.HubIP != "10.10.0.2" {
			t.Fatalf("%s received unexpected topology update: %+v", name, ev)
		}
	}
	// Verify tailored AllowedIPs: Alice & Carol only peer with Bob (/24); Bob peers with Alice & Carol (/32).
	if mA := peerAllowedMap(topoA.Peers); len(mA) != 1 || !slices.Equal(mA[joinedB.PeerID], []string{"10.10.0.0/24"}) {
		t.Fatalf("Alice AllowedIPs = %+v, want only Bob /24", mA)
	}
	if mC := peerAllowedMap(topoC.Peers); len(mC) != 1 || !slices.Equal(mC[joinedB.PeerID], []string{"10.10.0.0/24"}) {
		t.Fatalf("Carol AllowedIPs = %+v, want only Bob /24", mC)
	}
	if mB := peerAllowedMap(topoB.Peers); len(mB) != 2 ||
		!slices.Equal(mB[joinedA.PeerID], []string{"10.10.0.1/32"}) ||
		!slices.Equal(mB[joinedC.PeerID], []string{"10.10.0.3/32"}) {
		t.Fatalf("Bob AllowedIPs = %+v, want Alice /32 & Carol /32", mB)
	}

	// Verify roster flags reflect decoupled Owner vs Hub.
	roster := srv.lobby.RoomRoster("star-room")
	flagsByPeer := make(map[uint64]protocol.RoomMember, len(roster))
	for _, m := range roster {
		flagsByPeer[m.PeerID] = m
	}
	if !flagsByPeer[joinedA.PeerID].IsOwner || flagsByPeer[joinedA.PeerID].IsHub {
		t.Fatalf("Alice flags wrong: %+v", flagsByPeer[joinedA.PeerID])
	}
	if flagsByPeer[joinedB.PeerID].IsOwner || !flagsByPeer[joinedB.PeerID].IsHub {
		t.Fatalf("Bob flags wrong: %+v", flagsByPeer[joinedB.PeerID])
	}
	if flagsByPeer[joinedC.PeerID].IsOwner || flagsByPeer[joinedC.PeerID].IsHub {
		t.Fatalf("Carol flags wrong: %+v", flagsByPeer[joinedC.PeerID])
	}

	// New Hub Bob reports HostSFU ready -> switches cleanly to VoiceHubHost on 10.10.0.2:48200!
	sendEnvelope(t, wsB, protocol.MsgVoiceHostStatus, protocol.VoiceHostStatusReport{
		ChannelID: "star-room", Ready: true, HostVoicePort: 48200,
	})
	bobReadyRoute, _ := protocol.UnmarshalPayload[protocol.VoiceRouteUpdate](readUntilType(t, wsC, protocol.MsgVoiceRouteUpdate))
	if bobReadyRoute.ActiveHub != protocol.VoiceHubHost || bobReadyRoute.HostVoiceIP != "10.10.0.2" || bobReadyRoute.HostVoicePort != 48200 {
		t.Fatalf("expected HostSFU on Bob (10.10.0.2:48200), got %+v", bobReadyRoute)
	}

	// Owner Alice (NOT Hub Bob) retains MsgVoiceSetPolicy authority.
	sendEnvelope(t, wsB, protocol.MsgVoiceSetPolicy, protocol.VoiceSetPolicyRequest{ChannelID: "star-room", ForceVPS: true})
	bobPolErr, _ := protocol.UnmarshalPayload[protocol.ErrorPayload](readUntilType(t, wsB, protocol.MsgError))
	if bobPolErr.Code != "forbidden" {
		t.Fatalf("expected Hub-only Bob forbidden from MsgVoiceSetPolicy, got %+v", bobPolErr)
	}
	sendEnvelope(t, wsA, protocol.MsgVoiceSetPolicy, protocol.VoiceSetPolicyRequest{ChannelID: "star-room", ForceVPS: true})
	forcedRoute, _ := protocol.UnmarshalPayload[protocol.VoiceRouteUpdate](readUntilType(t, wsC, protocol.MsgVoiceRouteUpdate))
	if !forcedRoute.ForceVPS || forcedRoute.ActiveHub != protocol.VoiceHubVPS {
		t.Fatalf("expected Owner Alice ForceVPS to take effect, got %+v", forcedRoute)
	}

	// Shortcut rules in decoupled Star mode:
	// Alice <-> Carol (both non-Hub, even though Alice is Owner) MUST succeed!
	sendEnvelope(t, wsA, protocol.MsgShortcutRequest, protocol.ShortcutRequest{TargetPeerID: joinedC.PeerID})
	scA, _ := protocol.UnmarshalPayload[protocol.ShortcutSyncEvent](readUntilType(t, wsA, protocol.MsgShortcutSync))
	scC, _ := protocol.UnmarshalPayload[protocol.ShortcutSyncEvent](readUntilType(t, wsC, protocol.MsgShortcutSync))
	if scA.Peer.PeerID != joinedC.PeerID || scC.Peer.PeerID != joinedA.PeerID {
		t.Fatalf("unexpected non-hub shortcut sync: scA=%+v scC=%+v", scA, scC)
	}
	// Alice <-> Bob (Bob is Hub) MUST be rejected!
	sendEnvelope(t, wsA, protocol.MsgShortcutRequest, protocol.ShortcutRequest{TargetPeerID: joinedB.PeerID})
	scErr, _ := protocol.UnmarshalPayload[protocol.ErrorPayload](readUntilType(t, wsA, protocol.MsgError))
	if scErr.Code != "invalid_input" {
		t.Fatalf("expected invalid_input for shortcut involving Hub, got %+v", scErr)
	}

	// Endpoints update from spoke Alice must notify Hub Bob (with /32 AllowedIPs).
	sendEnvelope(t, wsA, protocol.MsgEndpointsUpdate, protocol.EndpointsUpdateRequest{
		Endpoints: protocol.Endpoints{V4: "203.0.113.11:5111", NATType: protocol.NATCone},
	})
	syncOnBob, _ := protocol.UnmarshalPayload[protocol.PeerSyncEvent](readUntilType(t, wsB, protocol.MsgPeerSync))
	if syncOnBob.Peer.PeerID != joinedA.PeerID || !slices.Equal(syncOnBob.Peer.AllowedIPs, []string{"10.10.0.1/32"}) {
		t.Fatalf("expected Hub Bob to receive Alice PeerSync on endpoints update, got %+v", syncOnBob)
	}

	// Switch Star -> Mesh: VoiceHub migrates back to Owner Alice (10.10.0.1) BEFORE RoomTopologyUpdate.
	sendEnvelope(t, wsA, protocol.MsgRoomSetTopology, protocol.RoomSetTopologyRequest{Mode: protocol.TopologyMesh})
	meshVoiceRoute, _ := protocol.UnmarshalPayload[protocol.VoiceRouteUpdate](readUntilType(t, wsC, protocol.MsgVoiceRouteUpdate))
	if meshVoiceRoute.HostVoiceIP != "10.10.0.1" {
		t.Fatalf("expected Mesh mode VoiceHub on Owner Alice (10.10.0.1), got %+v", meshVoiceRoute)
	}
	meshA := readUntilTopologyRev(t, wsA, topoA.TopologyRev+1)
	if meshA.Mode != protocol.TopologyMesh || meshA.HubPeerID != 0 || len(meshA.Peers) != 2 {
		t.Fatalf("expected Mesh mode with 2 peers on Alice, got %+v", meshA)
	}

	// Switch back to Star with HubPeerID=0 -> server auto-elects Bob (NATPublic beats Cone/Cone).
	sendEnvelope(t, wsA, protocol.MsgRoomSetTopology, protocol.RoomSetTopologyRequest{Mode: protocol.TopologyStar})
	starBackA := readUntilTopologyRev(t, wsA, meshA.TopologyRev+1)
	if starBackA.Mode != protocol.TopologyStar || starBackA.HubPeerID != joinedB.PeerID {
		t.Fatalf("expected auto-elected Star Hub Bob (%d), got %+v", joinedB.PeerID, starBackA)
	}
}

func TestDynamicTopology_ActiveOwnerTransferCooldownAndLegacyGuardrail(t *testing.T) {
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

	wsA := dialTestWS(t, httpAddr)
	defer wsA.Close()
	wsB := dialTestWS(t, httpAddr)
	defer wsB.Close()

	sendEnvelope(t, wsA, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "xfer-room", Role: protocol.RoleHost, PlayerName: "Alice", WGPubKey: "wg-a", SupportsDynamicTopology: true,
	})
	joinedA, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, wsA, protocol.MsgRoomJoined))

	sendEnvelope(t, wsB, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "xfer-room", Role: protocol.RoleGuest, PlayerName: "Bob", WGPubKey: "wg-b", SupportsDynamicTopology: true,
	})
	joinedB, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, wsB, protocol.MsgRoomJoined))

	// Alice transfers room ownership to Bob; Star Hub remains Alice (decoupled).
	sendEnvelope(t, wsA, protocol.MsgRoomTransferOwner, protocol.RoomTransferOwnerRequest{
		TargetPeerID: joinedB.PeerID,
	})
	topoA := readUntilTopologyRev(t, wsA, joinedA.TopologyRev+1)
	topoB := readUntilTopologyRev(t, wsB, joinedA.TopologyRev+1)
	if topoA.OwnerPeerID != joinedB.PeerID || topoA.HubPeerID != joinedA.PeerID || topoB.OwnerPeerID != joinedB.PeerID {
		t.Fatalf("expected Owner=Bob Hub=Alice, got topoA=%+v topoB=%+v", topoA, topoB)
	}

	// Old Owner Alice loses admin rights on topology and shelf policy.
	sendEnvelope(t, wsA, protocol.MsgRoomSetTopology, protocol.RoomSetTopologyRequest{Mode: protocol.TopologyMesh})
	errA1, _ := protocol.UnmarshalPayload[protocol.ErrorPayload](readUntilType(t, wsA, protocol.MsgError))
	if errA1.Code != "forbidden" {
		t.Fatalf("expected old owner Alice forbidden on topology change, got %+v", errA1)
	}
	sendEnvelope(t, wsA, protocol.MsgShelfSetPolicy, protocol.ShelfSetPolicyRequest{HostOnly: true})
	errA2, _ := protocol.UnmarshalPayload[protocol.ErrorPayload](readUntilType(t, wsA, protocol.MsgError))
	if errA2.Code != "forbidden" {
		t.Fatalf("expected old owner Alice forbidden on shelf policy, got %+v", errA2)
	}

	// New Owner Bob succeeds on shelf policy and topology switch (and old owner's rejected call did NOT consume Bob's cooldown!).
	sendEnvelope(t, wsB, protocol.MsgShelfSetPolicy, protocol.ShelfSetPolicyRequest{HostOnly: true})
	shelfEvt, _ := protocol.UnmarshalPayload[protocol.ShelfSyncEvent](readUntilType(t, wsB, protocol.MsgShelfSync))
	if !shelfEvt.HostOnly {
		t.Fatalf("expected new owner Bob shelf HostOnly=true, got %+v", shelfEvt)
	}
	sendEnvelope(t, wsB, protocol.MsgRoomSetTopology, protocol.RoomSetTopologyRequest{Mode: protocol.TopologyMesh})
	topoMesh := readUntilTopologyRev(t, wsB, topoB.TopologyRev+1)
	if topoMesh.Mode != protocol.TopologyMesh || topoMesh.OwnerPeerID != joinedB.PeerID {
		t.Fatalf("expected new owner Bob to switch room to Mesh, got %+v", topoMesh)
	}

	// Immediate second switch within cooldown must be rate_limited (P2-3).
	sendEnvelope(t, wsB, protocol.MsgRoomSetTopology, protocol.RoomSetTopologyRequest{Mode: protocol.TopologyStar})
	rlErr, _ := protocol.UnmarshalPayload[protocol.ErrorPayload](readUntilType(t, wsB, protocol.MsgError))
	if rlErr.Code != "rate_limited" {
		t.Fatalf("expected rate_limited on rapid topology toggle, got %+v", rlErr)
	}

	// Mixed room guardrail: if a legacy client joins a default Star room, switching to Mesh is rejected with upgrade_required.
	wsH := dialTestWS(t, httpAddr)
	defer wsH.Close()
	wsOld := dialTestWS(t, httpAddr)
	defer wsOld.Close()
	sendEnvelope(t, wsH, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "mixed-room", Role: protocol.RoleHost, PlayerName: "NewHost", WGPubKey: "wg-nh", SupportsDynamicTopology: true,
	})
	_ = readUntilType(t, wsH, protocol.MsgRoomJoined)
	sendEnvelope(t, wsOld, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "mixed-room", Role: protocol.RoleGuest, PlayerName: "LegacyGuest", WGPubKey: "wg-lg",
	})
	_ = readUntilType(t, wsOld, protocol.MsgRoomJoined)
	sendEnvelope(t, wsH, protocol.MsgRoomSetTopology, protocol.RoomSetTopologyRequest{Mode: protocol.TopologyMesh})
	upgErr, _ := protocol.UnmarshalPayload[protocol.ErrorPayload](readUntilType(t, wsH, protocol.MsgError))
	if upgErr.Code != "upgrade_required" {
		t.Fatalf("expected upgrade_required when legacy client is in room, got %+v", upgErr)
	}
}

func TestDynamicTopology_SurvivalAutoElectionStreamRecomputeAndResumeAfterPromotion(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"
	cfg.ReconnectGrace = 5 * time.Second

	srv := New(cfg)
	srv.topoCooldown = 0
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// Part 1: Deterministic Owner (earliest online) vs Hub (best NAT quality) auto-election + Stream tree recompute (P2-2).
	wsA := dialTestWS(t, httpAddr)
	defer wsA.Close()
	wsB := dialTestWS(t, httpAddr)
	defer wsB.Close()
	wsC := dialTestWS(t, httpAddr)
	defer wsC.Close()
	wsD := dialTestWS(t, httpAddr)
	defer wsD.Close()

	sendEnvelope(t, wsA, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "survive-elect", Role: protocol.RoleHost, PlayerName: "Alice", WGPubKey: "wg-a", SupportsDynamicTopology: true,
		Endpoints: protocol.Endpoints{V4: "203.0.113.1:5001", NATType: protocol.NATCone},
	})
	_ = readUntilType(t, wsA, protocol.MsgRoomJoined)

	sendEnvelope(t, wsB, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "survive-elect", Role: protocol.RoleGuest, PlayerName: "Bob", WGPubKey: "wg-b", SupportsDynamicTopology: true,
		Endpoints: protocol.Endpoints{V4: "203.0.113.2:5002", NATType: protocol.NATSymmetricRand},
	})
	joinedB, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, wsB, protocol.MsgRoomJoined))

	time.Sleep(5 * time.Millisecond)
	sendEnvelope(t, wsC, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "survive-elect", Role: protocol.RoleGuest, PlayerName: "Carol", WGPubKey: "wg-c", SupportsDynamicTopology: true,
		Endpoints: protocol.Endpoints{V4: "203.0.113.3:5003", V6: "[2001:db8::3]:5003", NATType: protocol.NATPublic},
	})
	joinedC, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, wsC, protocol.MsgRoomJoined))

	time.Sleep(5 * time.Millisecond)
	sendEnvelope(t, wsD, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "survive-elect", Role: protocol.RoleGuest, PlayerName: "Dave", WGPubKey: "wg-d", SupportsDynamicTopology: true,
		Endpoints: protocol.Endpoints{V4: "203.0.113.4:5004", NATType: protocol.NATCone},
	})
	_ = readUntilType(t, wsD, protocol.MsgRoomJoined)

	// Start a live stream on Bob (broadcaster), with Carol & Dave subscribed.
	sendEnvelope(t, wsB, protocol.MsgStreamStart, protocol.StreamStartRequest{
		Title: "Bob Plays", Codec: protocol.StreamCodecH264, BitrateKbps: 3000,
	})
	streamStart, _ := protocol.UnmarshalPayload[protocol.StreamSyncEvent](readUntilType(t, wsB, protocol.MsgStreamSync))
	sendEnvelope(t, wsC, protocol.MsgStreamSubscribe, protocol.StreamSubscribeRequest{
		StreamID: streamStart.Stream.StreamID, AllowRelay: true, UploadBudgetMbps: 20,
	})
	_ = readUntilType(t, wsB, protocol.MsgStreamSync)
	sendEnvelope(t, wsD, protocol.MsgStreamSubscribe, protocol.StreamSubscribeRequest{
		StreamID: streamStart.Stream.StreamID, AllowRelay: true, UploadBudgetMbps: 20,
	})
	streamBefore, _ := protocol.UnmarshalPayload[protocol.StreamSyncEvent](readUntilType(t, wsB, protocol.MsgStreamSync))
	prevStreamVer := streamBefore.Topology.Version

	// Alice (Owner + Hub) leaves -> Bob becomes Owner (earliest), Carol becomes Hub (NATPublic + IPv6),
	// AND active stream relay tree is automatically recomputed & broadcast!
	sendEnvelope(t, wsA, protocol.MsgLeaveRoom, nil)
	leftB, _ := protocol.UnmarshalPayload[protocol.PeerLeftEvent](readUntilType(t, wsB, protocol.MsgPeerLeft))
	if leftB.RoomClosed {
		t.Fatalf("expected RoomClosed=false on Alice leave")
	}
	topoB := readUntilTopologyRev(t, wsB, 2)
	if topoB.OwnerPeerID != joinedB.PeerID || topoB.HubPeerID != joinedC.PeerID || topoB.HubIP != "10.10.0.3" || topoB.Reason != "hub_left" {
		t.Fatalf("expected Owner=Bob(%d) Hub=Carol(%d, 10.10.0.3), got %+v", joinedB.PeerID, joinedC.PeerID, topoB)
	}
	streamAfter, _ := protocol.UnmarshalPayload[protocol.StreamSyncEvent](readUntilType(t, wsB, protocol.MsgStreamSync))
	if !streamAfter.Active || streamAfter.Topology == nil || streamAfter.Topology.Version <= prevStreamVer {
		t.Fatalf("expected active stream tree recomputed after Hub change, got %+v (prev ver=%d)", streamAfter, prevStreamVer)
	}

	// Part 2: Guest promoted to Owner while temporarily disconnected in grace window can resume cleanly!
	wsHost := dialTestWS(t, httpAddr)
	defer wsHost.Close()
	wsGuest := dialTestWS(t, httpAddr)

	sendEnvelope(t, wsHost, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "resume-promo", Role: protocol.RoleHost, PlayerName: "Host1", WGPubKey: "wg-h1", SupportsDynamicTopology: true,
	})
	_ = readUntilType(t, wsHost, protocol.MsgRoomJoined)

	sendEnvelope(t, wsGuest, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "resume-promo", Role: protocol.RoleGuest, PlayerName: "Guest1", WGPubKey: "wg-g1", SupportsDynamicTopology: true,
	})
	joinedGuest, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, wsGuest, protocol.MsgRoomJoined))

	// Guest disconnects briefly (enters 5s grace window), then Host leaves -> Guest is promoted while offline!
	_ = wsGuest.Close()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		roster := srv.lobby.RoomRoster("resume-promo")
		if len(roster) == 2 && !roster[1].Online {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	sendEnvelope(t, wsHost, protocol.MsgLeaveRoom, nil)
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if srv.lobby.IsRoomOwner("resume-promo", joinedGuest.PeerID) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !srv.lobby.IsRoomOwner("resume-promo", joinedGuest.PeerID) {
		t.Fatalf("expected disconnected Guest1 to be promoted to Owner when Host1 left")
	}

	// Guest1 reconnects with original ResumeToken and original Role=RoleGuest -> must succeed as Owner!
	wsGuestRe := dialTestWS(t, httpAddr)
	defer wsGuestRe.Close()
	sendEnvelope(t, wsGuestRe, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode:                "resume-promo",
		Role:                    protocol.RoleGuest,
		PlayerName:              "Guest1",
		WGPubKey:                "wg-g1",
		ResumeToken:             joinedGuest.ResumeToken,
		SupportsDynamicTopology: true,
	})
	resumedEnv := readUntilType(t, wsGuestRe, protocol.MsgRoomJoined)
	var resumed protocol.RoomJoinedResponse
	if err := json.Unmarshal(resumedEnv.Payload, &resumed); err != nil {
		t.Fatal(err)
	}
	if resumed.PeerID != joinedGuest.PeerID || resumed.AssignedIP != "10.10.0.2" || resumed.Role != protocol.RoleHost || resumed.OwnerPeerID != joinedGuest.PeerID || resumed.HubPeerID != joinedGuest.PeerID {
		t.Fatalf("unexpected resumed promoted guest response: %+v", resumed)
	}
}

// TestDynamicTopology_ConcurrentMeshJoinNoAsymmetricPartition hammers concurrent Mesh joins
// (regression test for P0-2) and verifies every single member converges to knowing every
// other member's WGPubKey with zero asymmetric blackholes and zero data races.
func TestDynamicTopology_ConcurrentMeshJoinNoAsymmetricPartition(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"

	srv := New(cfg)
	srv.topoCooldown = 0
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatal(err)
	}

	const guestCount = 7 // total 8 peers in Full Mesh
	hostWS := dialTestWS(t, httpAddr)
	defer hostWS.Close()
	sendEnvelope(t, hostWS, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
		RoomCode: "mesh-race", Role: protocol.RoleHost, PlayerName: "Host",
		WGPubKey: "wg-host", Topology: protocol.TopologyMesh, SupportsDynamicTopology: true,
		Endpoints: protocol.Endpoints{V4: "203.0.113.100:5000", NATType: protocol.NATPublic},
	})
	hostJoined, _ := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](readUntilType(t, hostWS, protocol.MsgRoomJoined))

	type nodeState struct {
		ws     *websocket.Conn
		peerID uint64
		mu     sync.Mutex
		known  map[uint64]string // peerID -> WGPubKey
	}

	nodes := make([]*nodeState, guestCount+1)
	nodes[0] = &nodeState{ws: hostWS, peerID: hostJoined.PeerID, known: make(map[uint64]string)}
	for i := 1; i <= guestCount; i++ {
		ws := dialTestWS(t, httpAddr)
		defer ws.Close()
		nodes[i] = &nodeState{ws: ws, known: make(map[uint64]string)}
	}

	// Start background readers on every node to accumulate RoomJoined + PeerSync + TopologyUpdate peers.
	readerDone := make(chan struct{})
	var readersWG sync.WaitGroup
	joinedIDs := make([]chan uint64, guestCount+1)
	for i := 0; i <= guestCount; i++ {
		joinedIDs[i] = make(chan uint64, 1)
		idx := i
		readersWG.Add(1)
		go func() {
			defer readersWG.Done()
			n := nodes[idx]
			for {
				_ = n.ws.SetReadDeadline(time.Now().Add(4 * time.Second))
				_, raw, err := n.ws.ReadMessage()
				if err != nil {
					return
				}
				var env protocol.Envelope
				if json.Unmarshal(raw, &env) != nil {
					continue
				}
				switch env.Type {
				case protocol.MsgRoomJoined:
					resp, err := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](env)
					if err == nil {
						n.mu.Lock()
						n.peerID = resp.PeerID
						for _, p := range resp.Peers {
							n.known[p.PeerID] = p.WGPubKey
						}
						n.mu.Unlock()
						select {
						case joinedIDs[idx] <- resp.PeerID:
						default:
						}
					}
				case protocol.MsgPeerSync:
					evt, err := protocol.UnmarshalPayload[protocol.PeerSyncEvent](env)
					if err == nil {
						n.mu.Lock()
						n.known[evt.Peer.PeerID] = evt.Peer.WGPubKey
						n.mu.Unlock()
					}
				case protocol.MsgRoomTopologyUpdate:
					evt, err := protocol.UnmarshalPayload[protocol.RoomTopologyUpdateEvent](env)
					if err == nil {
						n.mu.Lock()
						clear(n.known)
						for _, p := range evt.Peers {
							n.known[p.PeerID] = p.WGPubKey
						}
						n.mu.Unlock()
					}
				}
				select {
				case <-readerDone:
					return
				default:
				}
			}
		}()
	}

	// Fire all 7 guest joins simultaneously to maximize onJoinRoom interleaving!
	startGate := make(chan struct{})
	var joinWG sync.WaitGroup
	for i := 1; i <= guestCount; i++ {
		idx := i
		joinWG.Add(1)
		go func() {
			defer joinWG.Done()
			<-startGate
			sendEnvelope(t, nodes[idx].ws, protocol.MsgJoinRoom, protocol.JoinRoomRequest{
				RoomCode:                "mesh-race",
				Role:                    protocol.RoleGuest,
				PlayerName:              fmt.Sprintf("Guest-%d", idx),
				WGPubKey:                fmt.Sprintf("wg-g-%d", idx),
				SupportsDynamicTopology: true,
				Endpoints:               protocol.Endpoints{V4: fmt.Sprintf("203.0.113.%d:%d", 100+idx, 5000+idx), NATType: protocol.NATCone},
			})
		}()
	}
	close(startGate)
	joinWG.Wait()

	// Wait for all 7 guests to receive RoomJoined.
	for i := 1; i <= guestCount; i++ {
		select {
		case <-joinedIDs[i]:
		case <-time.After(4 * time.Second):
			t.Fatalf("guest %d timed out waiting for RoomJoined", i)
		}
	}

	// Verify full symmetric N*(N-1) convergence: every node knows all 7 other peers' WGPubKeys!
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		allComplete := true
		for i := 0; i <= guestCount; i++ {
			nodes[i].mu.Lock()
			cnt := len(nodes[i].known)
			nodes[i].mu.Unlock()
			if cnt < guestCount {
				allComplete = false
				break
			}
		}
		if allComplete {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	for i := 0; i <= guestCount; i++ {
		nodes[i].mu.Lock()
		gotCount := len(nodes[i].known)
		for j := 0; j <= guestCount; j++ {
			if i == j {
				continue
			}
			targetID := nodes[j].peerID
			if nodes[i].known[targetID] == "" {
				nodes[i].mu.Unlock()
				t.Fatalf("asymmetric Mesh partition: node %d (%d) missing WGPubKey for node %d (%d) (known=%d/%d)",
					i, nodes[i].peerID, j, targetID, gotCount, guestCount)
			}
		}
		nodes[i].mu.Unlock()
	}

	close(readerDone)
	for _, n := range nodes {
		_ = n.ws.Close()
	}
	readersWG.Wait()
}
