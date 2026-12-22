package agent_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/ljyloi/lanparty/internal/agent"
	"github.com/ljyloi/lanparty/internal/agent/netstack"
	"github.com/ljyloi/lanparty/internal/agent/signaling"
	"github.com/ljyloi/lanparty/internal/agent/tunnel"
	"github.com/ljyloi/lanparty/internal/server"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

// TestE2E_LegacyAgentBackwardCompatibility verifies that deployed v0.6.1 agents
// (which do not set SupportsDynamicTopology) continue to work with zero regressions:
// 1. Default Star room forwards encrypted packets GuestA <-> Host <-> GuestB.
// 2. When Host leaves a legacy-only room, Guests cleanly receive onRoomClosed and exit.
// 3. A legacy agent attempting to join a Mesh room fails fast with upgrade_required.
func TestE2E_LegacyAgentBackwardCompatibility(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	srvCfg := server.DefaultConfig()
	srvCfg.HTTPAddr = "127.0.0.1:0"
	srvCfg.UDPAddr = "127.0.0.1:0"
	srvCfg.GroupSecret = "legacy-compat-secret"
	srvCfg.ReconnectGrace = 100 * time.Millisecond

	srv := server.New(srvCfg)
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatalf("start server: %v", err)
	}
	wsURL := (&url.URL{Scheme: "ws", Host: httpAddr, Path: "/ws"}).String()

	// 1. Start legacy Host + GuestA + GuestB agents.
	startLegacyAgent := func(role protocol.Role, name string) (tun *tunnel.MemoryTUN, joined protocol.RoomJoinedResponse, closedCh chan string, errCh chan error, stop context.CancelFunc) {
		tun = tunnel.NewMemoryTUN("legacy-"+name, 1280)
		t.Cleanup(func() { _ = tun.Close() })
		nodeCtx, nodeCancel := context.WithCancel(ctx)
		t.Cleanup(nodeCancel)
		readyCh := make(chan protocol.RoomJoinedResponse, 1)
		closedCh = make(chan string, 1)
		errCh = make(chan error, 1)

		cfg := agent.DefaultConfig()
		cfg.ServerURL = wsURL
		cfg.GroupSecret = srvCfg.GroupSecret
		cfg.RoomCode = "legacy-star"
		cfg.Role = role
		cfg.PlayerName = name
		cfg.AdapterName = "legacy-" + name
		cfg.DisableDirect = true

		go func() {
			a := agent.New(cfg,
				agent.WithCustomTUN(tun),
				agent.WithOnReady(func(r protocol.RoomJoinedResponse) { readyCh <- r }),
				agent.WithOnRoomClosed(func(rc string) {
					select {
					case closedCh <- rc:
					default:
					}
				}),
			)
			errCh <- a.Run(nodeCtx)
		}()

		select {
		case joined = <-readyCh:
		case err := <-errCh:
			t.Fatalf("%s exited early: %v", name, err)
		case <-ctx.Done():
			t.Fatalf("timeout waiting for %s ready", name)
		}
		return tun, joined, closedCh, errCh, nodeCancel
	}

	_, hostJoined, _, hostErr, stopHost := startLegacyAgent(protocol.RoleHost, "Host")
	tunA, joinedA, closedA, errA, _ := startLegacyAgent(protocol.RoleGuest, "GuestA")
	tunB, joinedB, closedB, errB, _ := startLegacyAgent(protocol.RoleGuest, "GuestB")

	if hostJoined.AssignedIP != "10.10.0.1" || joinedA.AssignedIP != "10.10.0.2" || joinedB.AssignedIP != "10.10.0.3" {
		t.Fatalf("unexpected legacy IPs: host=%s A=%s B=%s", hostJoined.AssignedIP, joinedA.AssignedIP, joinedB.AssignedIP)
	}
	time.Sleep(150 * time.Millisecond)

	// Verify GuestA -> Host -> GuestB encrypted data path works (Host L3 router decrements TTL 64 -> 63).
	wantPayload := []byte("legacy-guest-to-guest")
	pkt := buildIPv4UDPPacket("10.10.0.2", "10.10.0.3", 51000, 62900, wantPayload)
	if err := tunA.InjectOutbound(pkt); err != nil {
		t.Fatalf("inject GuestA->GuestB: %v", err)
	}
	got, err := tunB.ReadInbound(ctx)
	if err != nil {
		t.Fatalf("GuestB read: %v", err)
	}
	if len(got) < 28 || got[8] != 63 || !bytes.Equal(got[12:16], pkt[12:16]) || !bytes.Equal(got[16:20], pkt[16:20]) || !bytes.Equal(got[28:], wantPayload) {
		t.Fatalf("GuestB packet mismatch: len=%d ttl=%d payload=%q", len(got), got[8], string(got[28:]))
	}

	// 2. Host exits -> both legacy Guests MUST receive onRoomClosed and exit cleanly (no zombie tunnels!).
	stopHost()
	select {
	case <-hostErr:
	case <-ctx.Done():
		t.Fatalf("timeout waiting for legacy Host exit")
	}
	for name, ch := range map[string]chan string{"GuestA": closedA, "GuestB": closedB} {
		select {
		case rc := <-ch:
			if rc != "legacy-star" {
				t.Fatalf("%s onRoomClosed got %q, want legacy-star", name, rc)
			}
		case <-ctx.Done():
			t.Fatalf("timeout waiting for %s onRoomClosed", name)
		}
	}
	for name, ch := range map[string]chan error{"GuestA": errA, "GuestB": errB} {
		select {
		case <-ch:
		case <-ctx.Done():
			t.Fatalf("timeout waiting for %s exit after room close", name)
		}
	}

	// 3. Create a Mesh room and verify a legacy v0.6.1 agent trying to join fails fast with upgrade_required.
	meshSig, err := signaling.Dial(ctx, wsURL)
	if err != nil {
		t.Fatalf("dial mesh host: %v", err)
	}
	defer meshSig.Close()
	if _, err := meshSig.JoinRoom(ctx, protocol.JoinRoomRequest{
		GroupSecret:             srvCfg.GroupSecret,
		RoomCode:                "mesh-only",
		Role:                    protocol.RoleHost,
		PlayerName:              "MeshOwner",
		WGPubKey:                "mesh-owner-key",
		Topology:                protocol.TopologyMesh,
		SupportsDynamicTopology: true,
	}); err != nil {
		t.Fatalf("create mesh room: %v", err)
	}

	legacySig, err := signaling.Dial(ctx, wsURL)
	if err != nil {
		t.Fatalf("dial legacy guest: %v", err)
	}
	defer legacySig.Close()
	_, err = legacySig.JoinRoom(ctx, protocol.JoinRoomRequest{
		GroupSecret: srvCfg.GroupSecret,
		RoomCode:    "mesh-only",
		Role:        protocol.RoleGuest,
		PlayerName:  "OldGuest",
		WGPubKey:    "old-guest-key",
	})
	var rej *signaling.RejectionError
	if !errors.As(err, &rej) || rej.Code != "upgrade_required" {
		t.Fatalf("expected RejectionError(upgrade_required) for legacy guest joining Mesh room, got %v", err)
	}
}

type wgTopoNode struct {
	name      string
	ws        *websocket.Conn
	wsWriteMu sync.Mutex
	tun       *tunnel.MemoryTUN
	mux       *netstack.DualStackMux
	bind      *netstack.MagicBind
	engine    *tunnel.WireGuardEngine
	keys      tunnel.KeyPair
	peerID    uint64
	virtIP    string

	peersMu     sync.Mutex
	mountedKeys map[uint64]string // peerID -> WGPubKey
	topoCh      chan protocol.RoomTopologyUpdateEvent
	peerLeftCh  chan protocol.PeerLeftEvent
	errCh       chan protocol.ErrorPayload
	doneCh      chan struct{}
}

func (n *wgTopoNode) send(msgType protocol.MessageType, payload any) error {
	raw, err := protocol.MarshalEnvelope(msgType, payload)
	if err != nil {
		return err
	}
	n.wsWriteMu.Lock()
	defer n.wsWriteMu.Unlock()
	return n.ws.WriteMessage(websocket.TextMessage, raw)
}

func (n *wgTopoNode) applyPeer(p protocol.PeerInfo) error {
	n.bind.RegisterPeer(p.PeerID, p.WGPubKey, p.Candidates)
	allowed := p.AllowedIPs
	if len(allowed) == 0 && p.VirtualIP != "" {
		allowed = []string{p.VirtualIP + "/32"}
	}
	keepalive := 0
	for _, cidr := range allowed {
		if !strings.HasSuffix(cidr, "/32") {
			keepalive = 20
			break
		}
	}
	if err := n.engine.AddOrUpdatePeer(tunnel.PeerConfig{
		PeerID:              p.PeerID,
		VirtualIP:           p.VirtualIP,
		PublicKeyBase64:     p.WGPubKey,
		Endpoint:            netstack.FormatPeerEndpoint(p.PeerID),
		AllowedIPs:          allowed,
		PersistentKeepalive: keepalive,
	}); err != nil {
		return err
	}
	n.peersMu.Lock()
	n.mountedKeys[p.PeerID] = p.WGPubKey
	n.peersMu.Unlock()
	return nil
}

func (n *wgTopoNode) reconcilePeers(peers []protocol.PeerInfo) error {
	desired := make(map[uint64]protocol.PeerInfo, len(peers))
	for _, p := range peers {
		desired[p.PeerID] = p
	}

	// Remove peers no longer in the desired topology set BEFORE adding/widening AllowedIPs.
	n.peersMu.Lock()
	var toRemove []uint64
	var toRemoveKeys []string
	for pid, key := range n.mountedKeys {
		if _, keep := desired[pid]; !keep {
			toRemove = append(toRemove, pid)
			toRemoveKeys = append(toRemoveKeys, key)
		}
	}
	for _, pid := range toRemove {
		delete(n.mountedKeys, pid)
	}
	n.peersMu.Unlock()

	for i, pid := range toRemove {
		_ = n.engine.RemovePeer(toRemoveKeys[i])
		n.bind.RemovePeer(pid)
	}
	for _, p := range peers {
		if err := n.applyPeer(p); err != nil {
			return err
		}
	}
	return nil
}

func (n *wgTopoNode) close() {
	_ = n.ws.Close()
	<-n.doneCh
	_ = n.engine.Close()
	_ = n.mux.Close()
	_ = n.tun.Close()
}

// TestE2E_DynamicTopologyRealWireGuardMeshAndStarHubSwitch drives 3 real wireguard-go
// encrypted tunnels over real MagicBind + UDP Relay + Stage 1 Signaling Server through:
//  1. Initial Full Mesh (direct Alice<->Carol without Bob forwarding),
//  2. Live dynamic switch Mesh -> Star with decoupled Hub=Bob (Owner=Alice, Hub=Bob;
//     Alice<->Carol packets now route through Bob's real WireGuard+InterceptTUN!),
//  3. Active Owner transfer Alice -> Carol (Hub stays Bob; packets keep flowing;
//     Carol gains admin rights and switches back Star -> Mesh!),
//  4. Hub/member departure with room survival (RoomClosed=false) and final room reclaim on empty.
func TestE2E_DynamicTopologyRealWireGuardMeshAndStarHubSwitch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	srvCfg := server.DefaultConfig()
	srvCfg.HTTPAddr = "127.0.0.1:0"
	srvCfg.UDPAddr = "127.0.0.1:0"
	srvCfg.GroupSecret = "topo-e2e-sec"

	srv := server.New(srvCfg)
	httpAddr, udpAddr, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatalf("start server: %v", err)
	}
	wsURL := (&url.URL{Scheme: "ws", Host: httpAddr, Path: "/ws"}).String()
	relayUDP, err := net.ResolveUDPAddr("udp4", udpAddr)
	if err != nil {
		t.Fatalf("resolve relay udp: %v", err)
	}

	startNode := func(name string, role protocol.Role, topo protocol.TopologyMode, enableHubFwd bool) *wgTopoNode {
		keys, err := tunnel.GenerateKeyPair()
		if err != nil {
			t.Fatalf("%s keygen: %v", name, err)
		}
		tun := tunnel.NewMemoryTUN("e2e-"+name, 1280)
		mux, err := netstack.ListenDualStack("127.0.0.1:0", "")
		if err != nil {
			t.Fatalf("%s udpmux: %v", name, err)
		}
		bind := netstack.NewMagicBind(mux)
		bind.SetDisableDirectPunch(true) // deterministic relay-backed WireGuard transport
		eng := tunnel.NewWireGuardEngine(bind, tun)

		ws, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
		if err != nil {
			t.Fatalf("%s ws dial: %v", name, err)
		}
		node := &wgTopoNode{
			name:        name,
			ws:          ws,
			tun:         tun,
			mux:         mux,
			bind:        bind,
			engine:      eng,
			keys:        keys,
			mountedKeys: make(map[uint64]string),
			topoCh:      make(chan protocol.RoomTopologyUpdateEvent, 8),
			peerLeftCh:  make(chan protocol.PeerLeftEvent, 8),
			errCh:       make(chan protocol.ErrorPayload, 8),
			doneCh:      make(chan struct{}),
		}

		if err := node.send(protocol.MsgJoinRoom, protocol.JoinRoomRequest{
			GroupSecret:             srvCfg.GroupSecret,
			RoomCode:                "dyn-wg-e2e",
			Role:                    role,
			PlayerName:              name,
			Topology:                topo,
			SupportsDynamicTopology: true,
			WGPubKey:                keys.PublicBase64(),
		}); err != nil {
			t.Fatalf("%s send join: %v", name, err)
		}

		// Read until RoomJoined before spawning async event loop.
		var joined protocol.RoomJoinedResponse
		for {
			_, raw, err := ws.ReadMessage()
			if err != nil {
				t.Fatalf("%s read join response: %v", name, err)
			}
			var env protocol.Envelope
			if err := json.Unmarshal(raw, &env); err != nil {
				continue
			}
			if env.Type == protocol.MsgError {
				ep, _ := protocol.UnmarshalPayload[protocol.ErrorPayload](env)
				t.Fatalf("%s join rejected: %+v", name, ep)
			}
			if env.Type == protocol.MsgRoomJoined {
				joined, err = protocol.UnmarshalPayload[protocol.RoomJoinedResponse](env)
				if err != nil {
					t.Fatalf("%s unmarshal joined: %v", name, err)
				}
				break
			}
		}

		node.peerID = joined.PeerID
		node.virtIP = joined.AssignedIP
		if err := bind.SetRelay(relayUDP, joined.RelayToken); err != nil {
			t.Fatalf("%s SetRelay: %v", name, err)
		}
		if err := eng.Start(ctx, tunnel.EngineConfig{
			AdapterName:   "e2e-" + name,
			PrivateKeyHex: keys.PrivateHex(),
			VirtualIP:     joined.AssignedIP,
			SubnetCIDR:    joined.SubnetCIDR,
			MTU:           joined.MTU,
			IsHost:        enableHubFwd,
		}); err != nil {
			t.Fatalf("%s start wireguard: %v", name, err)
		}
		if err := node.reconcilePeers(joined.Peers); err != nil {
			t.Fatalf("%s initial reconcile: %v", name, err)
		}

		go func() {
			defer close(node.doneCh)
			for {
				_, raw, err := ws.ReadMessage()
				if err != nil {
					return
				}
				var env protocol.Envelope
				if err := json.Unmarshal(raw, &env); err != nil {
					continue
				}
				switch env.Type {
				case protocol.MsgPeerSync:
					evt, err := protocol.UnmarshalPayload[protocol.PeerSyncEvent](env)
					if err == nil {
						_ = node.applyPeer(evt.Peer)
					}
				case protocol.MsgRoomTopologyUpdate:
					evt, err := protocol.UnmarshalPayload[protocol.RoomTopologyUpdateEvent](env)
					if err == nil {
						_ = node.reconcilePeers(evt.Peers)
						select {
						case node.topoCh <- evt:
						default:
						}
					}
				case protocol.MsgPeerLeft:
					evt, err := protocol.UnmarshalPayload[protocol.PeerLeftEvent](env)
					if err == nil {
						node.peersMu.Lock()
						if key, ok := node.mountedKeys[evt.PeerID]; ok {
							delete(node.mountedKeys, evt.PeerID)
							node.peersMu.Unlock()
							_ = node.engine.RemovePeer(key)
							node.bind.RemovePeer(evt.PeerID)
						} else {
							node.peersMu.Unlock()
						}
						select {
						case node.peerLeftCh <- evt:
						default:
						}
					}
				case protocol.MsgError:
					ep, err := protocol.UnmarshalPayload[protocol.ErrorPayload](env)
					if err == nil {
						select {
						case node.errCh <- ep:
						default:
						}
					}
				}
			}
		}()

		t.Cleanup(node.close)
		return node
	}

	sendAndVerifyPacket := func(src, dst *wgTopoNode, wantTTL byte, label string) {
		t.Helper()
		payload := []byte(fmt.Sprintf("%s:%s->%s", label, src.virtIP, dst.virtIP))
		pkt := buildIPv4UDPPacket(src.virtIP, dst.virtIP, 52000, 62900, payload)

		// Retry injection briefly while WireGuard handshake completes on newly mounted peers.
		sendDone := make(chan struct{})
		go func() {
			ticker := time.NewTicker(80 * time.Millisecond)
			defer ticker.Stop()
			_ = src.tun.InjectOutbound(pkt)
			for {
				select {
				case <-sendDone:
					return
				case <-ticker.C:
					_ = src.tun.InjectOutbound(pkt)
				}
			}
		}()
		defer close(sendDone)

		readCtx, readCancel := context.WithTimeout(ctx, 5*time.Second)
		defer readCancel()
		for {
			got, err := dst.tun.ReadInbound(readCtx)
			if err != nil {
				t.Fatalf("[%s] %s->%s failed waiting for decrypted packet: %v", label, src.name, dst.name, err)
			}
			if len(got) >= 28 && bytes.Equal(got[12:16], pkt[12:16]) && bytes.Equal(got[16:20], pkt[16:20]) && bytes.Equal(got[28:], payload) {
				if got[8] != wantTTL {
					t.Fatalf("[%s] %s->%s TTL = %d, want %d", label, src.name, dst.name, got[8], wantTTL)
				}
				return
			}
		}
	}

	waitTopoRev := func(n *wgTopoNode, wantRev uint64) protocol.RoomTopologyUpdateEvent {
		t.Helper()
		for {
			select {
			case ev := <-n.topoCh:
				if ev.TopologyRev >= wantRev {
					return ev
				}
			case <-time.After(4 * time.Second):
				t.Fatalf("%s timed out waiting for TopologyRev >= %d", n.name, wantRev)
			}
		}
	}

	// Phase 1: Create Full Mesh room (Alice=10.10.0.1, Bob=10.10.0.2 with L3 fwd ready, Carol=10.10.0.3).
	alice := startNode("Alice", protocol.RoleHost, protocol.TopologyMesh, false)
	bob := startNode("Bob", protocol.RoleGuest, "", true)
	carol := startNode("Carol", protocol.RoleGuest, "", false)

	time.Sleep(200 * time.Millisecond)

	// Verify full pairwise direct Mesh WireGuard connectivity (TTL=64, 0 Bob L3 forwards!).
	_, _, bobFwdBefore := bob.engine.InterceptStats()
	sendAndVerifyPacket(alice, bob, 64, "mesh-1")
	sendAndVerifyPacket(bob, carol, 64, "mesh-2")
	sendAndVerifyPacket(alice, carol, 64, "mesh-direct-ac")
	sendAndVerifyPacket(carol, alice, 64, "mesh-direct-ca")
	_, _, bobFwdAfterMesh := bob.engine.InterceptStats()
	if bobFwdAfterMesh != bobFwdBefore {
		t.Fatalf("expected 0 Bob L3 forwards in Mesh mode, got delta=%d", bobFwdAfterMesh-bobFwdBefore)
	}

	// Phase 2: Owner Alice dynamically switches Mesh -> Star with DECOUPLED Hub=Bob!
	if err := alice.send(protocol.MsgRoomSetTopology, protocol.RoomSetTopologyRequest{
		Mode:      protocol.TopologyStar,
		HubPeerID: bob.peerID,
	}); err != nil {
		t.Fatalf("send SetRoomTopology(star, bob): %v", err)
	}
	evA := waitTopoRev(alice, 2)
	evB := waitTopoRev(bob, 2)
	evC := waitTopoRev(carol, 2)
	if evA.Mode != protocol.TopologyStar || evA.OwnerPeerID != alice.peerID || evA.HubPeerID != bob.peerID ||
		evB.HubPeerID != bob.peerID || evC.HubPeerID != bob.peerID {
		t.Fatalf("unexpected Star(Hub=Bob) topology events: A=%+v B=%+v C=%+v", evA, evB, evC)
	}

	// Alice and Carol now ONLY have Bob as their WireGuard peer -> Alice<->Carol MUST route through
	// Bob's InterceptTUN (TTL=63 and Bob hostL3Forwarded increments!).
	sendAndVerifyPacket(alice, carol, 63, "star-via-bob-ac")
	sendAndVerifyPacket(carol, alice, 63, "star-via-bob-ca")
	_, _, bobFwdAfterStar := bob.engine.InterceptStats()
	if bobFwdAfterStar <= bobFwdAfterMesh {
		t.Fatalf("expected Bob InterceptTUN L3 forwarding > 0 in Star(Hub=Bob) mode, before=%d after=%d", bobFwdAfterMesh, bobFwdAfterStar)
	}

	// Phase 3: Active Owner Transfer Alice -> Carol (Hub stays Bob!).
	if err := alice.send(protocol.MsgRoomTransferOwner, protocol.RoomTransferOwnerRequest{
		TargetPeerID: carol.peerID,
	}); err != nil {
		t.Fatalf("send TransferRoomOwner(carol): %v", err)
	}
	trA := waitTopoRev(alice, 3)
	_ = waitTopoRev(bob, 3)
	trC := waitTopoRev(carol, 3)
	if trA.OwnerPeerID != carol.peerID || trA.HubPeerID != bob.peerID || trC.OwnerPeerID != carol.peerID {
		t.Fatalf("expected Owner=Carol Hub=Bob after transfer, got A=%+v C=%+v", trA, trC)
	}

	// Packets still flow uninterrupted through Bob after Owner transfer (TTL=63)!
	sendAndVerifyPacket(alice, carol, 63, "post-transfer-via-bob")

	// Wait past the 400ms server topology cooldown, then new Owner Carol switches Star -> Mesh!
	time.Sleep(450 * time.Millisecond)
	if err := carol.send(protocol.MsgRoomSetTopology, protocol.RoomSetTopologyRequest{
		Mode: protocol.TopologyMesh,
	}); err != nil {
		t.Fatalf("new owner Carol switch to Mesh: %v", err)
	}
	_ = waitTopoRev(alice, 4)
	_ = waitTopoRev(bob, 4)
	mC := waitTopoRev(carol, 4)
	if mC.Mode != protocol.TopologyMesh || mC.HubPeerID != 0 {
		t.Fatalf("expected Mesh mode after Carol switch, got %+v", mC)
	}

	// Alice <-> Carol now flows directly again (TTL=64, Bob L3 forward count stops increasing!).
	_, _, bobFwdBeforeMesh2 := bob.engine.InterceptStats()
	sendAndVerifyPacket(alice, carol, 64, "mesh-again-ac")
	sendAndVerifyPacket(carol, alice, 64, "mesh-again-ca")
	_, _, bobFwdAfterMesh2 := bob.engine.InterceptStats()
	if bobFwdAfterMesh2 != bobFwdBeforeMesh2 {
		t.Fatalf("expected 0 Bob L3 forwards after switching back to Mesh, got delta=%d", bobFwdAfterMesh2-bobFwdBeforeMesh2)
	}

	// Phase 4: Owner Carol leaves -> Room SURVIVES (RoomClosed=false), Alice is promoted to Owner,
	// and Alice <-> Bob keep exchanging real encrypted WireGuard packets (TTL=64)!
	if err := carol.send(protocol.MsgLeaveRoom, nil); err != nil {
		t.Fatalf("carol leave: %v", err)
	}
	select {
	case leftEvt := <-alice.peerLeftCh:
		if leftEvt.RoomClosed || leftEvt.PeerID != carol.peerID {
			t.Fatalf("expected RoomClosed=false on Carol leave, got %+v", leftEvt)
		}
	case <-time.After(4 * time.Second):
		t.Fatalf("timeout waiting for Carol PeerLeft on Alice")
	}
	survA := waitTopoRev(alice, 5)
	if survA.OwnerPeerID != alice.peerID {
		t.Fatalf("expected Alice (%d) promoted to Owner after Carol left, got %+v", alice.peerID, survA)
	}
	sendAndVerifyPacket(alice, bob, 64, "post-owner-exit-ab")
	sendAndVerifyPacket(bob, alice, 64, "post-owner-exit-ba")

	// Phase 5: Remaining members leave -> room is cleanly reclaimed when 0 members remain!
	_ = alice.send(protocol.MsgLeaveRoom, nil)
	_ = bob.send(protocol.MsgLeaveRoom, nil)
	browser, err := signaling.Dial(ctx, wsURL)
	if err != nil {
		t.Fatalf("dial browser: %v", err)
	}
	defer browser.Close()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if rooms, err := browser.ListRooms(ctx, srvCfg.GroupSecret); err == nil && len(rooms) == 0 {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("expected room cleanly reclaimed after last member exited")
}
