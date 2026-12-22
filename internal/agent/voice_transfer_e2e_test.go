package agent_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/ljyloi/lanparty/internal/agent"
	"github.com/ljyloi/lanparty/internal/agent/netstack"
	"github.com/ljyloi/lanparty/internal/agent/shortcut"
	"github.com/ljyloi/lanparty/internal/agent/signaling"
	"github.com/ljyloi/lanparty/internal/agent/transfer"
	"github.com/ljyloi/lanparty/internal/agent/tunnel"
	"github.com/ljyloi/lanparty/internal/agent/voice"
	"github.com/ljyloi/lanparty/internal/server"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

func generateSineFrame(freqHz, amplitude float64, frameIndex int) []int16 {
	pcm := make([]int16, voice.FrameSamples)
	baseSample := frameIndex * voice.FrameSamples
	for i := 0; i < voice.FrameSamples; i++ {
		t := float64(baseSample+i) / float64(voice.SampleRate)
		v := amplitude * math.Sin(2*math.Pi*freqHz*t)
		pcm[i] = int16(v)
	}
	return pcm
}

func pcmPeakAbs(pcm []int16) int {
	peak := 0
	for _, s := range pcm {
		v := int(s)
		if v < 0 {
			v = -v
		}
		if v > peak {
			peak = v
		}
	}
	return peak
}

func waitCondition(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %s", desc)
}

func assertAudioFlows(t *testing.T, ctx context.Context, sender, receiver *voice.VoiceEngine, label string) {
	t.Helper()
	deadline := time.Now().Add(4 * time.Second)
	frameIdx := 0
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			t.Fatalf("%s: context canceled while waiting for audio", label)
		}
		if err := sender.FeedCapturePCM(generateSineFrame(440, 16000, frameIdx)); err != nil {
			t.Fatalf("%s: FeedCapturePCM failed: %v", label, err)
		}
		frameIdx++

		for i := 0; i < 3; i++ {
			out := receiver.PullPlaybackPCM()
			if pcmPeakAbs(out) > 500 {
				return
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("%s: receiver did not receive non-zero decrypted audio within timeout", label)
}

func TestE2E_InRoomVoiceJoinHostSFUAndHostOfflineSurvival(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// 1. Start real signaling + UDP relay/VPS voice SFU server on loopback.
	srvCfg := server.DefaultConfig()
	srvCfg.HTTPAddr = "127.0.0.1:0"
	srvCfg.UDPAddr = "127.0.0.1:0"
	srvCfg.GroupSecret = "e2e-voice-secret"
	srvCfg.ReconnectGrace = 250 * time.Millisecond

	srv := server.New(srvCfg)
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatalf("start server: %v", err)
	}
	wsURL := (&url.URL{Scheme: "ws", Host: httpAddr, Path: "/ws"}).String()

	const (
		roomCode = "voice-party-8848"
		roomPass = "party-pass"
	)

	// Start a real HostSFU bound on loopback (since MemoryTUN has no OS 10.10.0.1 interface).
	hostSFU, err := voice.NewHostSFU("127.0.0.1:0", 0)
	if err != nil {
		t.Fatalf("start HostSFU: %v", err)
	}
	defer hostSFU.Close()

	type voiceNode struct {
		name         string
		role         protocol.Role
		tun          *tunnel.MemoryTUN
		joined       protocol.RoomJoinedResponse
		sig          *signaling.Client
		bind         *netstack.MagicBind
		engine       *voice.VoiceEngine
		voiceJoined  chan protocol.VoiceJoinedResponse
		routeUpdates chan protocol.VoiceRouteUpdate
		roomClosed   chan string
		agentErr     chan error
		cancelAgent  context.CancelFunc
	}

	startVoiceNode := func(parentCtx context.Context, role protocol.Role, name string) *voiceNode {
		nodeCtx, cancelNode := context.WithCancel(parentCtx)
		memTUN := tunnel.NewMemoryTUN("voice-"+name, 1280)
		t.Cleanup(func() { _ = memTUN.Close() })

		var (
			sigMu   sync.RWMutex
			curSig  *signaling.Client
			bindMu  sync.RWMutex
			curBind *netstack.MagicBind
		)

		var eng *voice.VoiceEngine
		settings := voice.DefaultSettings()
		settings.VADThreshold = 0.01

		eng, err := voice.NewEngine(voice.Config{
			HostBindAddr: "127.0.0.1:0",
			Settings:     settings,
			PingInterval: 60 * time.Millisecond,
			HostTimeout:  400 * time.Millisecond,
			TunnelPath: func() netstack.PathKind {
				if role == protocol.RoleHost {
					return netstack.PathLAN
				}
				return netstack.PathIPv4Direct
			},
			SendSignaling: func(msgType protocol.MessageType, payload any) error {
				sigMu.RLock()
				s := curSig
				sigMu.RUnlock()
				if s == nil {
					return errors.New("signaling unavailable")
				}
				return s.Send(msgType, payload)
			},
			SendVPS: func(frame []byte) error {
				bindMu.RLock()
				b := curBind
				bindMu.RUnlock()
				if b == nil {
					return errors.New("bind unavailable")
				}
				return b.SendRawToRelay(frame)
			},
		})
		if err != nil {
			t.Fatalf("create VoiceEngine for %s: %v", name, err)
		}
		if err := eng.Start(ctx); err != nil {
			t.Fatalf("start VoiceEngine for %s: %v", name, err)
		}
		t.Cleanup(func() { _ = eng.Close() })

		readyCh := make(chan protocol.RoomJoinedResponse, 1)
		sigReadyCh := make(chan *signaling.Client, 4)
		bindReadyCh := make(chan *netstack.MagicBind, 1)
		voiceJoinedCh := make(chan protocol.VoiceJoinedResponse, 4)
		routeUpdCh := make(chan protocol.VoiceRouteUpdate, 16)
		roomClosedCh := make(chan string, 2)
		errCh := make(chan error, 1)

		rewriteLoopbackHost := func(r protocol.VoiceRouteUpdate) protocol.VoiceRouteUpdate {
			if r.HostVoiceIP == "10.10.0.1" {
				r.HostVoiceIP = "127.0.0.1"
			}
			return r
		}

		cfg := agent.DefaultConfig()
		cfg.ServerURL = wsURL
		cfg.GroupSecret = srvCfg.GroupSecret
		cfg.RoomCode = roomCode
		cfg.RoomPass = roomPass
		cfg.Role = role
		cfg.PlayerName = name
		cfg.Game = "Civilization VI"
		cfg.AdapterName = "voice-" + name

		go func() {
			a := agent.New(cfg,
				agent.WithCustomTUN(memTUN),
				agent.WithOnReady(func(resp protocol.RoomJoinedResponse) {
					readyCh <- resp
				}),
				agent.WithBindObserver(func(b *netstack.MagicBind) {
					bindMu.Lock()
					curBind = b
					bindMu.Unlock()
					b.SetVoiceHandler(func(kind protocol.PacketKind, src *net.UDPAddr, payload []byte) {
						eng.HandleInboundUDP(kind, src, payload)
					})
					bindReadyCh <- b
				}),
				agent.WithSignalingObserver(func(c *signaling.Client) {
					sigMu.Lock()
					curSig = c
					sigMu.Unlock()
					select {
					case sigReadyCh <- c:
					default:
					}
				}),
				agent.WithOnVoiceJoined(func(evt protocol.VoiceJoinedResponse) {
					select {
					case voiceJoinedCh <- evt:
					default:
					}
					adj := evt
					adj.Route = rewriteLoopbackHost(adj.Route)
					eng.ApplyJoined(adj)
				}),
				agent.WithVoiceCallbacks(
					func(evt protocol.VoiceRosterEvent) {
						eng.ApplyRoster(evt)
					},
					func(evt protocol.VoiceRouteUpdate) {
						select {
						case routeUpdCh <- evt:
						default:
						}
						eng.ApplyRouteUpdate(rewriteLoopbackHost(evt))
					},
					func(evt protocol.VoiceKeyDistribute) {
						_ = eng.HandleKeyDistribute(evt)
					},
				),
				agent.WithOnRoomClosed(func(rc string) {
					select {
					case roomClosedCh <- rc:
					default:
					}
				}),
			)
			errCh <- a.Run(nodeCtx)
		}()

		var joined protocol.RoomJoinedResponse
		select {
		case joined = <-readyCh:
		case err := <-errCh:
			t.Fatalf("%s agent exited early: %v", name, err)
		case <-ctx.Done():
			t.Fatalf("timeout waiting for %s ready", name)
		}

		var sig *signaling.Client
		select {
		case sig = <-sigReadyCh:
		case <-ctx.Done():
			t.Fatalf("timeout waiting for %s signaling client", name)
		}
		var bind *netstack.MagicBind
		select {
		case bind = <-bindReadyCh:
		case <-ctx.Done():
			t.Fatalf("timeout waiting for %s MagicBind", name)
		}

		return &voiceNode{
			name:         name,
			role:         role,
			tun:          memTUN,
			joined:       joined,
			sig:          sig,
			bind:         bind,
			engine:       eng,
			voiceJoined:  voiceJoinedCh,
			routeUpdates: routeUpdCh,
			roomClosed:   roomClosedCh,
			agentErr:     errCh,
			cancelAgent:  cancelNode,
		}
	}

	// 2. Start Host + Guest A + Guest B in the password-protected room.
	host := startVoiceNode(ctx, protocol.RoleHost, "Alice")
	guestA := startVoiceNode(ctx, protocol.RoleGuest, "Bob")
	guestB := startVoiceNode(ctx, protocol.RoleGuest, "Charlie")

	// 3. Host reports its real HostSFU port over its live room signaling connection.
	if err := host.sig.Send(protocol.MsgVoiceHostStatus, protocol.VoiceHostStatusReport{
		ChannelID:     roomCode,
		HostVoicePort: hostSFU.Port(),
		Ready:         true,
	}); err != nil {
		t.Fatalf("host report voice host status: %v", err)
	}

	// 4. All three members join room voice over their live signaling connections.
	joinInRoomVoice := func(n *voiceNode) protocol.VoiceJoinedResponse {
		if err := n.sig.Send(protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{
			ChannelID:   roomCode,
			PlayerName:  n.name,
			VoicePubKey: n.engine.PublicKeyBase64(),
		}); err != nil {
			t.Fatalf("%s send voice_join: %v", n.name, err)
		}
		select {
		case resp := <-n.voiceJoined:
			return resp
		case <-ctx.Done():
			t.Fatalf("timeout waiting for %s MsgVoiceJoined", n.name)
			return protocol.VoiceJoinedResponse{}
		}
	}

	hostVJ := joinInRoomVoice(host)
	guestAVJ := joinInRoomVoice(guestA)
	guestBVJ := joinInRoomVoice(guestB)

	for _, pair := range []struct {
		name string
		resp protocol.VoiceJoinedResponse
	}{
		{"Host", hostVJ},
		{"GuestA", guestAVJ},
		{"GuestB", guestBVJ},
	} {
		if pair.resp.SurvivalToken == "" {
			t.Fatalf("%s expected non-empty SurvivalToken", pair.name)
		}
		if pair.resp.Route.ActiveHub != protocol.VoiceHubHost {
			t.Fatalf("%s ActiveHub = %q, want %q", pair.name, pair.resp.Route.ActiveHub, protocol.VoiceHubHost)
		}
		if pair.resp.Route.HostVoiceIP != "10.10.0.1" {
			t.Fatalf("%s HostVoiceIP = %q, want 10.10.0.1", pair.name, pair.resp.Route.HostVoiceIP)
		}
		if pair.resp.Route.HostVoicePort != hostSFU.Port() {
			t.Fatalf("%s HostVoicePort = %d, want %d", pair.name, pair.resp.Route.HostVoicePort, hostSFU.Port())
		}
	}

	hostSFU.SetChannelID(hostVJ.Route.VPSChannelID)
	hostSFU.SetMemberIPs(map[uint64]net.IP{
		host.joined.PeerID:   net.ParseIP(host.joined.AssignedIP),
		guestA.joined.PeerID: net.ParseIP(guestA.joined.AssignedIP),
		guestB.joined.PeerID: net.ParseIP(guestB.joined.AssignedIP),
	})

	// Wait for Host KeyCoordinator E2EE voice key distribution to reach both Guests via real server.
	waitCondition(t, 4*time.Second, "GuestA & GuestB E2EE voice key installation", func() bool {
		return host.engine.CurrentEpoch() > 0 &&
			guestA.engine.CurrentEpoch() == host.engine.CurrentEpoch() &&
			guestB.engine.CurrentEpoch() == host.engine.CurrentEpoch()
	})

	// 5. Feed 440Hz PCM sine wave into Guest A -> verify Guest B receives decrypted audio via HostSFU.
	assertAudioFlows(t, ctx, guestA.engine, guestB.engine, "HostSFU audio GuestA->GuestB")

	if hostSFU.Stats().PacketsForwarded == 0 {
		t.Fatalf("expected HostSFU PacketsForwarded > 0")
	}
	hostModeBadge := guestB.engine.RouteBadge()
	if hostModeBadge.ActiveHub != protocol.VoiceHubHost {
		t.Fatalf("GuestB RouteBadge.ActiveHub = %q, want %q (badge=%+v)", hostModeBadge.ActiveHub, protocol.VoiceHubHost, hostModeBadge)
	}
	if hostModeBadge.Mode != voice.BadgeHostLAN && hostModeBadge.Mode != voice.BadgeHostP2P {
		t.Fatalf("GuestB RouteBadge.Mode = %q, want host_lan or host_p2p", hostModeBadge.Mode)
	}

	// 6. Kill Host (close HostSFU & cancel Host Agent) -> room survives with GuestA promoted,
	//    and active room voice immediately fails over to VPS SFU without dropping audio!
	_ = hostSFU.Close()
	_ = host.engine.Close()
	host.cancelAgent()

	select {
	case <-host.agentErr:
	case <-ctx.Done():
		t.Fatalf("timeout waiting for Host agent exit")
	}

	// Verify voice audio keeps flowing between GuestA & GuestB over VPS SFU while room survives!
	waitCondition(t, 4*time.Second, "GuestA & GuestB failover to VPS SFU after Host exit", func() bool {
		return guestA.engine.RouteBadge().ActiveHub == protocol.VoiceHubVPS &&
			guestB.engine.RouteBadge().ActiveHub == protocol.VoiceHubVPS
	})
	assertAudioFlows(t, ctx, guestA.engine, guestB.engine, "VPS failover audio while room survives")

	// Now both guests leave the game room cleanly (closing the room to 0 members while voice is active)
	// so the password-protected voice channel enters standalone SurvivalToken grace mode.
	for _, g := range []*voiceNode{guestA, guestB} {
		g.cancelAgent()
		select {
		case <-g.agentErr:
		case <-ctx.Done():
			t.Fatalf("timeout waiting for %s agent exit", g.name)
		}
		_ = g.engine.Close()
	}

	// Negative security check: an outsider WITHOUT a valid SurvivalToken must be rejected on a
	// password-protected surviving room voice channel!
	outsiderSig, err := signaling.Dial(ctx, wsURL)
	if err != nil {
		t.Fatalf("outsider dial: %v", err)
	}
	defer outsiderSig.Close()
	if _, err := outsiderSig.JoinVoice(ctx, protocol.VoiceJoinRequest{
		ChannelID:   roomCode,
		GroupSecret: srvCfg.GroupSecret,
		PlayerName:  "Mallory",
		VoicePubKey: guestA.engine.PublicKeyBase64(),
	}); err == nil {
		t.Fatalf("expected outsider without SurvivalToken to be rejected on surviving password room voice")
	} else {
		var rej *signaling.RejectionError
		if !errors.As(err, &rej) || rej.Code != "invalid_password" {
			t.Fatalf("expected RejectionError(invalid_password), got %v", err)
		}
	}

	// 7. Guest A and Guest B reconnect over standalone WS using their SurvivalToken (no TUN!).
	startStandaloneVoice := func(name, survivalTok string) (*signaling.Client, *voice.VoiceEngine, protocol.VoiceJoinedResponse) {
		sig, err := signaling.Dial(ctx, wsURL)
		if err != nil {
			t.Fatalf("%s standalone dial: %v", name, err)
		}
		t.Cleanup(func() { _ = sig.Close() })

		settings := voice.DefaultSettings()
		settings.VADThreshold = 0.01
		eng, err := voice.NewEngine(voice.Config{
			Settings:     settings,
			PingInterval: 60 * time.Millisecond,
			HostTimeout:  400 * time.Millisecond,
			SendSignaling: func(msgType protocol.MessageType, payload any) error {
				return sig.Send(msgType, payload)
			},
		})
		if err != nil {
			t.Fatalf("%s standalone VoiceEngine: %v", name, err)
		}
		t.Cleanup(func() { _ = eng.Close() })

		joined, err := sig.JoinVoice(ctx, protocol.VoiceJoinRequest{
			ChannelID:     roomCode,
			GroupSecret:   srvCfg.GroupSecret,
			PlayerName:    name,
			VoicePubKey:   eng.PublicKeyBase64(),
			SurvivalToken: survivalTok,
		})
		if err != nil {
			t.Fatalf("%s standalone JoinVoice with SurvivalToken failed: %v", name, err)
		}
		if err := eng.Start(ctx); err != nil {
			t.Fatalf("%s start standalone VoiceEngine: %v", name, err)
		}
		eng.ApplyJoined(joined)

		go func() {
			_ = sig.RunLoop(ctx, signaling.EventHandlers{
				OnVoiceRoster: func(evt protocol.VoiceRosterEvent) {
					eng.ApplyRoster(evt)
				},
				OnVoiceRouteUpdate: func(evt protocol.VoiceRouteUpdate) {
					eng.ApplyRouteUpdate(evt)
				},
				OnVoiceKeyDistribute: func(evt protocol.VoiceKeyDistribute) {
					_ = eng.HandleKeyDistribute(evt)
				},
			})
		}()

		return sig, eng, joined
	}

	_, standaloneA, saJoined := startStandaloneVoice("Bob", guestAVJ.SurvivalToken)
	_, standaloneB, sbJoined := startStandaloneVoice("Charlie", guestBVJ.SurvivalToken)

	for _, pair := range []struct {
		name string
		resp protocol.VoiceJoinedResponse
	}{
		{"StandaloneGuestA", saJoined},
		{"StandaloneGuestB", sbJoined},
	} {
		if pair.resp.Route.ActiveHub != protocol.VoiceHubVPS {
			t.Fatalf("%s ActiveHub = %q, want %q", pair.name, pair.resp.Route.ActiveHub, protocol.VoiceHubVPS)
		}
		if pair.resp.Route.Reason != protocol.VoiceReasonHostOffline {
			t.Fatalf("%s Reason = %q, want %q", pair.name, pair.resp.Route.Reason, protocol.VoiceReasonHostOffline)
		}
	}

	// Wait for the newly elected KeyCoordinator (lowest surviving PeerID) to distribute a fresh E2EE key.
	waitCondition(t, 4*time.Second, "standalone E2EE key distribution after host offline", func() bool {
		return standaloneA.CurrentEpoch() > 0 && standaloneA.CurrentEpoch() == standaloneB.CurrentEpoch()
	})

	// Feed 440Hz audio from Guest A -> verify Guest B receives decrypted audio via REAL server.RelayServer VPS Voice SFU!
	assertAudioFlows(t, ctx, standaloneA, standaloneB, "VPS SFU survival audio GuestA->GuestB")

	vpsBadge := standaloneB.RouteBadge()
	if vpsBadge.Mode != voice.BadgeVPSSFU {
		t.Fatalf("GuestB survival RouteBadge.Mode = %q, want %q (badge=%+v)", vpsBadge.Mode, voice.BadgeVPSSFU, vpsBadge)
	}
	if vpsBadge.ActiveHub != protocol.VoiceHubVPS || vpsBadge.Reason != protocol.VoiceReasonHostOffline {
		t.Fatalf("GuestB survival RouteBadge hub/reason = (%q, %q), want (%q, %q)",
			vpsBadge.ActiveHub, vpsBadge.Reason, protocol.VoiceHubVPS, protocol.VoiceReasonHostOffline)
	}

	cancel()
}

func TestE2E_RoomShelfDirectTransferAndShortcutSignaling(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	// 1. Start real signaling + UDP relay server on loopback.
	srvCfg := server.DefaultConfig()
	srvCfg.HTTPAddr = "127.0.0.1:0"
	srvCfg.UDPAddr = "127.0.0.1:0"
	srvCfg.GroupSecret = "e2e-transfer-secret"

	srv := server.New(srvCfg)
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatalf("start server: %v", err)
	}
	wsURL := (&url.URL{Scheme: "ws", Host: httpAddr, Path: "/ws"}).String()

	// =========================================================================
	// Part A & C: Real Host + Guest A + Guest B Agents (MemoryTUN)
	//   - Shelf publish/sync identity & VirtualIP stamping
	//   - Host shortcut rejection guardrail
	//   - Real Guest A <-> Guest B shortcut_request -> MsgShortcutSync + MsgPunchStart
	//     -> direct /32 WireGuard shortcut + noRelay enforcement
	// =========================================================================
	type agentPeer struct {
		name          string
		tun           *tunnel.MemoryTUN
		joined        protocol.RoomJoinedResponse
		sig           *signaling.Client
		bind          *netstack.MagicBind
		shortcutMgr   *shortcut.Manager
		transferMgr   *transfer.Manager
		shelfSyncCh   chan protocol.ShelfSyncEvent
		shortcutEvtCh chan bool
		sigErrCh      chan protocol.ErrorPayload
		agentErrCh    chan error
	}

	startAgentPeer := func(roomCode string, role protocol.Role, name string) *agentPeer {
		memTUN := tunnel.NewMemoryTUN("tr-"+name, 1280)
		t.Cleanup(func() { _ = memTUN.Close() })

		readyCh := make(chan protocol.RoomJoinedResponse, 1)
		sigCh := make(chan *signaling.Client, 4)
		bindCh := make(chan *netstack.MagicBind, 1)
		smCh := make(chan *shortcut.Manager, 1)
		tmCh := make(chan *transfer.Manager, 1)
		shelfCh := make(chan protocol.ShelfSyncEvent, 8)
		scEvtCh := make(chan bool, 8)
		sigErrCh := make(chan protocol.ErrorPayload, 8)
		errCh := make(chan error, 1)

		cfg := agent.DefaultConfig()
		cfg.ServerURL = wsURL
		cfg.GroupSecret = srvCfg.GroupSecret
		cfg.RoomCode = roomCode
		cfg.Role = role
		cfg.PlayerName = name
		cfg.Game = "Minecraft"
		cfg.AdapterName = "tr-" + name

		go func() {
			a := agent.New(cfg,
				agent.WithCustomTUN(memTUN),
				agent.WithOnReady(func(resp protocol.RoomJoinedResponse) { readyCh <- resp }),
				agent.WithSignalingObserver(func(c *signaling.Client) {
					select {
					case sigCh <- c:
					default:
					}
				}),
				agent.WithBindObserver(func(b *netstack.MagicBind) { bindCh <- b }),
				agent.WithShortcutObserver(func(sm *shortcut.Manager) { smCh <- sm }),
				agent.WithTransferObserver(func(tm *transfer.Manager) { tmCh <- tm }),
				agent.WithOnShortcutChange(func(_ shortcut.ShortcutInfo, active bool) {
					select {
					case scEvtCh <- active:
					default:
					}
				}),
				agent.WithTransferCallbacks(
					nil,
					nil,
					func(evt protocol.ShelfSyncEvent) {
						select {
						case shelfCh <- evt:
						default:
						}
					},
					nil,
				),
				agent.WithOnSignalingError(func(ep protocol.ErrorPayload) {
					select {
					case sigErrCh <- ep:
					default:
					}
				}),
			)
			errCh <- a.Run(ctx)
		}()

		var joined protocol.RoomJoinedResponse
		select {
		case joined = <-readyCh:
		case err := <-errCh:
			t.Fatalf("%s exited early: %v", name, err)
		case <-ctx.Done():
			t.Fatalf("timeout waiting for %s ready", name)
		}

		return &agentPeer{
			name:          name,
			tun:           memTUN,
			joined:        joined,
			sig:           <-sigCh,
			bind:          <-bindCh,
			shortcutMgr:   <-smCh,
			transferMgr:   <-tmCh,
			shelfSyncCh:   shelfCh,
			shortcutEvtCh: scEvtCh,
			sigErrCh:      sigErrCh,
			agentErrCh:    errCh,
		}
	}

	const agentRoom = "shelf-shortcut-room"
	host := startAgentPeer(agentRoom, protocol.RoleHost, "Alice")
	guestA := startAgentPeer(agentRoom, protocol.RoleGuest, "Bob")
	guestB := startAgentPeer(agentRoom, protocol.RoleGuest, "Charlie")

	// A1. Server blocks Guest A requesting a shortcut to Host.
	if err := guestA.sig.Send(protocol.MsgShortcutRequest, protocol.ShortcutRequest{
		TargetPeerID: host.joined.PeerID,
		Reason:       "invalid_host_shortcut",
	}); err != nil {
		t.Fatalf("send host shortcut_request: %v", err)
	}
	select {
	case ep := <-guestA.sigErrCh:
		if ep.Code != "invalid_input" {
			t.Fatalf("expected invalid_input for guest->host shortcut, got %+v", ep)
		}
	case <-ctx.Done():
		t.Fatalf("timeout waiting for server rejection of guest->host shortcut")
	}

	// A2. Real Agent shelf publish with spoofed OwnerIP -> server stamps authoritative VirtualIP & broadcasts MsgShelfSync.
	if err := guestA.sig.Send(protocol.MsgShelfPublish, protocol.ShelfPublishRequest{
		Item: protocol.ShelfItem{
			ShareID:     "sh_spoof_check",
			OwnerPeerID: 999999,
			OwnerName:   "Spoofed",
			OwnerIP:     "169.254.169.254",
			Name:        "modpack-meta",
			Kind:        "directory",
			Category:    "modpack",
			TotalBytes:  1024,
			FileCount:   3,
		},
	}); err != nil {
		t.Fatalf("send shelf_publish: %v", err)
	}
	select {
	case evt := <-guestB.shelfSyncCh:
		if len(evt.Items) != 1 {
			t.Fatalf("expected 1 shelf item on GuestB, got %+v", evt.Items)
		}
		it := evt.Items[0]
		if it.OwnerPeerID != guestA.joined.PeerID || it.OwnerIP != guestA.joined.AssignedIP || it.OwnerName != "Bob" {
			t.Fatalf("server failed to stamp authoritative shelf owner: got %+v", it)
		}
	case <-ctx.Done():
		t.Fatalf("timeout waiting for GuestB MsgShelfSync")
	}
	if list := guestB.transferMgr.ListShelf(); len(list) != 1 || list[0].ShareID != "sh_spoof_check" {
		t.Fatalf("GuestB transfer.Manager did not cache shelf item: %+v", list)
	}

	// C. Real Guest A <-> Guest B shortcut_request over real server.Server -> MsgShortcutSync + MsgPunchStart
	//    -> direct /32 WireGuard shortcut active on BOTH Guests with strict noRelay enforcement!
	directOK, directKind := guestA.shortcutMgr.EnsureDirect(ctx, guestB.joined.PeerID, "file_transfer")
	if !directOK || !directKind.IsDirect() {
		t.Fatalf("GuestA->GuestB EnsureDirect failed: ok=%v kind=%s", directOK, directKind)
	}

	// Both Guest A and Guest B must have mounted the /32 shortcut.
	waitCondition(t, 4*time.Second, "both guests have active direct /32 shortcut", func() bool {
		aOK, aKind := guestA.shortcutMgr.IsDirectActive(guestB.joined.PeerID)
		bOK, bKind := guestB.shortcutMgr.IsDirectActive(guestA.joined.PeerID)
		return aOK && aKind.IsDirect() && bOK && bKind.IsDirect()
	})

	// Send encrypted UDP packet Guest A -> Guest B over the live /32 shortcut:
	// TTL remains 64 (not decremented to 63 by Host L3 forwarder) and 0 packets go through VPS Relay!
	warmupPkt := buildIPv4UDPPacket(guestA.joined.AssignedIP, guestB.joined.AssignedIP, 54000, 54001, []byte("shortcut-warmup"))
	if err := guestA.tun.InjectOutbound(warmupPkt); err != nil {
		t.Fatalf("inject shortcut warmup: %v", err)
	}
	gotWarmup, err := guestB.tun.ReadInbound(ctx)
	if err != nil {
		t.Fatalf("GuestB failed to receive shortcut warmup packet: %v", err)
	}
	if gotWarmup[8] != 64 {
		t.Fatalf("expected direct /32 shortcut packet TTL=64 (bypassing Host L3 forwarder), got %d", gotWarmup[8])
	}

	relayBefore := srv.RelayForwardedPackets()
	shortcutPayload := []byte("direct-guest-to-guest-shortcut-data")
	scPkt := buildIPv4UDPPacket(guestA.joined.AssignedIP, guestB.joined.AssignedIP, 54002, 54003, shortcutPayload)
	if err := guestA.tun.InjectOutbound(scPkt); err != nil {
		t.Fatalf("inject shortcut data packet: %v", err)
	}
	gotSC, err := guestB.tun.ReadInbound(ctx)
	if err != nil {
		t.Fatalf("GuestB failed to receive shortcut data packet: %v", err)
	}
	if !bytes.Equal(gotSC[28:], shortcutPayload) || gotSC[8] != 64 {
		t.Fatalf("shortcut packet mismatch: ttl=%d payload=%q", gotSC[8], gotSC[28:])
	}
	if delta := srv.RelayForwardedPackets() - relayBefore; delta != 0 {
		t.Fatalf("expected 0 relayed packets over active /32 shortcut, got delta=%d", delta)
	}

	// Enforce noRelay guardrail: invalidate direct path between Guest A & Guest B -> shortcut.Manager
	// MUST immediately unmount /32 instead of falling back to VPS Relay!
	guestA.bind.SetDisableDirectPunch(true)
	guestB.bind.SetDisableDirectPunch(true)
	guestA.bind.InvalidatePeerDirect(guestB.joined.PeerID)
	guestB.bind.InvalidatePeerDirect(guestA.joined.PeerID)

	waitCondition(t, 4*time.Second, "shortcut unmount on direct path loss (noRelay guardrail)", func() bool {
		aOK, _ := guestA.shortcutMgr.IsDirectActive(guestB.joined.PeerID)
		bOK, _ := guestB.shortcutMgr.IsDirectActive(guestA.joined.PeerID)
		return !aOK && !bOK
	})
	if cand := guestA.bind.PeerPath(guestB.joined.PeerID); cand != nil && cand.Kind == netstack.PathRelay {
		t.Fatalf("noRelay guardrail violated: GuestA shortcut peer fell back to PathRelay")
	}

	// =========================================================================
	// Part B: Real Server Signaling + Loopback transfer.Manager Pair
	//   - Mixed small (< chunkSize -> LPB1 bundle) + large (>= chunkSize -> /v1/chunk)
	//     Room Shared Shelf publish -> MsgShelfSync -> MsgShelfPullRequest -> MsgShelfPullGrant
	//   - Server VirtualIP SSRF stamping check on MsgShelfPullGrant & MsgTransferReady
	//   - Byte-for-byte verification + Incremental Mod Sync skipping unchanged files
	//   - Direct 1-to-1 Transfer + MsgTransferDone sender StateCompleted verification
	// =========================================================================
	const transferRoom = "transfer-loopback-room"

	dialAndJoinSig := func(role protocol.Role, name string) (*signaling.Client, protocol.RoomJoinedResponse) {
		c, err := signaling.Dial(ctx, wsURL)
		if err != nil {
			t.Fatalf("%s dial transfer room: %v", name, err)
		}
		t.Cleanup(func() { _ = c.Close() })
		keys, err := tunnel.GenerateKeyPair()
		if err != nil {
			t.Fatalf("generate WG keys: %v", err)
		}
		resp, err := c.JoinRoom(ctx, protocol.JoinRoomRequest{
			RoomCode:    transferRoom,
			GroupSecret: srvCfg.GroupSecret,
			Role:        role,
			PlayerName:  name,
			WGPubKey:    keys.PublicBase64(),
		})
		if err != nil {
			t.Fatalf("%s join transfer room: %v", name, err)
		}
		return c, resp
	}

	tHostSig, _ := dialAndJoinSig(protocol.RoleHost, "THost")
	tGuestASig, tGuestAJoined := dialAndJoinSig(protocol.RoleGuest, "TGuestA")
	tGuestBSig, tGuestBJoined := dialAndJoinSig(protocol.RoleGuest, "TGuestB")

	go func() { _ = tHostSig.RunLoop(ctx, signaling.EventHandlers{}) }()

	tGuestAShelfCh := make(chan protocol.ShelfSyncEvent, 8)
	tGuestBShelfCh := make(chan protocol.ShelfSyncEvent, 8)
	tGuestBOfferCh := make(chan protocol.TransferOffer, 4)

	const testChunkSize = 256 * 1024 // 256 KiB -> small files use LPB1 bundle, >=256 KiB use /v1/chunk

	tmA := transfer.NewManager(transfer.ManagerConfig{
		LocalPeerID: tGuestAJoined.PeerID,
		LocalName:   "TGuestA",
		LocalRole:   protocol.RoleGuest,
		BindIP:      "127.0.0.1",
		ChunkSize:   testChunkSize,
		Send:        tGuestASig.Send,
		PeerName: func(id uint64) string {
			if id == tGuestBJoined.PeerID {
				return "TGuestB"
			}
			return ""
		},
		OnShelfSync: func(evt protocol.ShelfSyncEvent) {
			select {
			case tGuestAShelfCh <- evt:
			default:
			}
		},
	})
	t.Cleanup(func() { _ = tmA.Close() })

	tmB := transfer.NewManager(transfer.ManagerConfig{
		LocalPeerID: tGuestBJoined.PeerID,
		LocalName:   "TGuestB",
		LocalRole:   protocol.RoleGuest,
		BindIP:      "127.0.0.1",
		ChunkSize:   testChunkSize,
		Send:        tGuestBSig.Send,
		PeerName: func(id uint64) string {
			if id == tGuestAJoined.PeerID {
				return "TGuestA"
			}
			return ""
		},
		OnOffer: func(offer protocol.TransferOffer) {
			select {
			case tGuestBOfferCh <- offer:
			default:
			}
		},
		OnShelfSync: func(evt protocol.ShelfSyncEvent) {
			select {
			case tGuestBShelfCh <- evt:
			default:
			}
		},
	})
	t.Cleanup(func() { _ = tmB.Close() })

	var (
		ssrfMu          sync.Mutex
		grantStampedIPs []string
		readyStampedIPs []string
	)

	go func() {
		_ = tGuestASig.RunLoop(ctx, signaling.EventHandlers{
			OnShelfSync:        tmA.HandleShelfSync,
			OnShelfPullRequest: tmA.HandleShelfPullRequest,
			OnShelfPullGrant:   tmA.HandleShelfPullGrant,
			OnShelfPullDeny:    tmA.HandleShelfPullDeny,
			OnTransferOffer:    tmA.HandleOffer,
			OnTransferAccept:   tmA.HandleAccept,
			OnTransferReject:   tmA.HandleReject,
			OnTransferReady:    tmA.HandleReady,
			OnTransferCancel:   tmA.HandleCancel,
			OnTransferDone:     tmA.HandleTransferDone,
		})
	}()

	go func() {
		_ = tGuestBSig.RunLoop(ctx, signaling.EventHandlers{
			OnShelfSync:        tmB.HandleShelfSync,
			OnShelfPullRequest: tmB.HandleShelfPullRequest,
			OnShelfPullGrant: func(evt protocol.ShelfPullGrant) {
				ssrfMu.Lock()
				grantStampedIPs = append(grantStampedIPs, evt.VirtualIP)
				ssrfMu.Unlock()
				// Translate server-stamped virtual IP (10.10.0.2) to loopback for MemoryTUN test server.
				if evt.VirtualIP == tGuestAJoined.AssignedIP {
					evt.VirtualIP = "127.0.0.1"
				}
				tmB.HandleShelfPullGrant(evt)
			},
			OnShelfPullDeny:  tmB.HandleShelfPullDeny,
			OnTransferOffer:  tmB.HandleOffer,
			OnTransferAccept: tmB.HandleAccept,
			OnTransferReject: tmB.HandleReject,
			OnTransferReady: func(evt protocol.TransferReady) {
				ssrfMu.Lock()
				readyStampedIPs = append(readyStampedIPs, evt.VirtualIP)
				ssrfMu.Unlock()
				if evt.VirtualIP == tGuestAJoined.AssignedIP {
					evt.VirtualIP = "127.0.0.1"
				}
				tmB.HandleReady(evt)
			},
			OnTransferCancel: tmB.HandleCancel,
			OnTransferDone:   tmB.HandleTransferDone,
		})
	}()

	// Create mixed small (LPB1 bundle) + large (multi-chunk) game modpack directory.
	srcModDir := filepath.Join(t.TempDir(), "mc-modpack")
	if err := os.MkdirAll(filepath.Join(srcModDir, "config"), 0o755); err != nil {
		t.Fatalf("mkdir config: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(srcModDir, "mods"), 0o755); err != nil {
		t.Fatalf("mkdir mods: %v", err)
	}

	expectedFiles := make(map[string][]byte)
	for i := 0; i < 12; i++ {
		rel := filepath.ToSlash(filepath.Join("config", fmt.Sprintf("mod-%02d.toml", i)))
		data := bytes.Repeat([]byte(fmt.Sprintf("setting_%02d = true\n", i)), 60+i*10)
		if err := os.WriteFile(filepath.Join(srcModDir, filepath.FromSlash(rel)), data, 0o644); err != nil {
			t.Fatalf("write small file %s: %v", rel, err)
		}
		expectedFiles[rel] = data
	}

	// Large incompressible-style pseudo-random payload (700 KiB = 3 chunks of 256 KiB).
	largeSize := 700 * 1024
	largeData := make([]byte, largeSize)
	for i := range largeData {
		largeData[i] = byte((i*31 + 17) ^ (i >> 7))
	}
	largeRel := "mods/create-mod.jar"
	if err := os.WriteFile(filepath.Join(srcModDir, filepath.FromSlash(largeRel)), largeData, 0o644); err != nil {
		t.Fatalf("write large file: %v", err)
	}
	expectedFiles[largeRel] = largeData

	// B1. Publish mixed directory to Room Shared Shelf and pull from Guest B.
	v1Item, err := tmA.PublishToShelf(ctx, srcModDir, "modpack", "v1.0 mixed", false)
	if err != nil {
		t.Fatalf("PublishToShelf v1: %v", err)
	}

	waitCondition(t, 4*time.Second, "TGuestB receives v1 MsgShelfSync", func() bool {
		for _, it := range tmB.ListShelf() {
			if it.ShareID == v1Item.ShareID {
				return it.OwnerIP == tGuestAJoined.AssignedIP && it.OwnerPeerID == tGuestAJoined.PeerID
			}
		}
		return false
	})

	shelfSaveRoot := t.TempDir()
	pullID1, err := tmB.DownloadFromShelf(v1Item.ShareID, shelfSaveRoot, false)
	if err != nil {
		t.Fatalf("DownloadFromShelf v1: %v", err)
	}
	pullView1, err := tmB.WaitTransfer(ctx, pullID1)
	if err != nil {
		t.Fatalf("WaitTransfer shelf v1: %v", err)
	}
	if pullView1.State != transfer.StateCompleted {
		t.Fatalf("shelf v1 transfer state = %s (err=%q), want completed", pullView1.State, pullView1.Error)
	}

	// Verify server stamped TGuestA's real VirtualIP (10.10.0.2) on MsgShelfPullGrant (SSRF protection).
	ssrfMu.Lock()
	if len(grantStampedIPs) == 0 || grantStampedIPs[0] != tGuestAJoined.AssignedIP {
		t.Fatalf("expected server to stamp MsgShelfPullGrant VirtualIP=%q, got %v", tGuestAJoined.AssignedIP, grantStampedIPs)
	}
	ssrfMu.Unlock()

	syncedDir := filepath.Join(shelfSaveRoot, "mc-modpack")
	for rel, want := range expectedFiles {
		got, err := os.ReadFile(filepath.Join(syncedDir, filepath.FromSlash(rel)))
		if err != nil {
			t.Fatalf("read pulled file %s: %v", rel, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("pulled file %s content mismatch", rel)
		}
	}

	// B2. Incremental Mod Sync: modify 1 small file + add 1 new file, keep 700 KiB jar & 11 small files untouched.
	updatedSmall := []byte("setting_00 = false\nupdated_in_v2 = true\n")
	if err := os.WriteFile(filepath.Join(srcModDir, "config", "mod-00.toml"), updatedSmall, 0o644); err != nil {
		t.Fatalf("update mod-00.toml: %v", err)
	}
	expectedFiles["config/mod-00.toml"] = updatedSmall

	addedSmall := []byte("new_mod_enabled = true\n")
	if err := os.WriteFile(filepath.Join(srcModDir, "config", "mod-new.toml"), addedSmall, 0o644); err != nil {
		t.Fatalf("write mod-new.toml: %v", err)
	}
	expectedFiles["config/mod-new.toml"] = addedSmall

	v2Item, err := tmA.PublishToShelf(ctx, srcModDir, "modpack", "v1.1 incremental", false)
	if err != nil {
		t.Fatalf("PublishToShelf v2: %v", err)
	}
	waitCondition(t, 4*time.Second, "TGuestB receives v2 MsgShelfSync", func() bool {
		for _, it := range tmB.ListShelf() {
			if it.ShareID == v2Item.ShareID {
				return true
			}
		}
		return false
	})

	pullID2, err := tmB.DownloadFromShelf(v2Item.ShareID, syncedDir, true)
	if err != nil {
		t.Fatalf("DownloadFromShelf v2 incremental: %v", err)
	}
	pullView2, err := tmB.WaitTransfer(ctx, pullID2)
	if err != nil {
		t.Fatalf("WaitTransfer shelf v2: %v", err)
	}
	if pullView2.State != transfer.StateCompleted {
		t.Fatalf("shelf v2 incremental state = %s (err=%q), want completed", pullView2.State, pullView2.Error)
	}
	if pullView2.SkippedBytes < int64(largeSize) {
		t.Fatalf("expected incremental sync to skip unchanged %d-byte jar + unchanged small files, got SkippedBytes=%d",
			largeSize, pullView2.SkippedBytes)
	}
	if pullView2.TransferredBytes >= pullView2.TotalBytes {
		t.Fatalf("expected incremental sync TransferredBytes (%d) < TotalBytes (%d)",
			pullView2.TransferredBytes, pullView2.TotalBytes)
	}
	for rel, want := range expectedFiles {
		got, err := os.ReadFile(filepath.Join(syncedDir, filepath.FromSlash(rel)))
		if err != nil {
			t.Fatalf("read synced file %s: %v", rel, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("synced file %s content mismatch after incremental sync", rel)
		}
	}

	// B3. Direct 1-to-1 Transfer + MsgTransferDone sender completion check.
	directSrc := filepath.Join(t.TempDir(), "world-save.zip")
	directData := make([]byte, 320*1024)
	for i := range directData {
		directData[i] = byte((i*13 + 7) & 0xff)
	}
	if err := os.WriteFile(directSrc, directData, 0o644); err != nil {
		t.Fatalf("write direct save file: %v", err)
	}

	trID, err := tmA.SendToPeer(ctx, tGuestBJoined.PeerID, directSrc)
	if err != nil {
		t.Fatalf("SendToPeer: %v", err)
	}

	var offer protocol.TransferOffer
	select {
	case offer = <-tGuestBOfferCh:
		if offer.TransferID != trID || offer.FromPeerID != tGuestAJoined.PeerID {
			t.Fatalf("unexpected direct TransferOffer: %+v", offer)
		}
	case <-ctx.Done():
		t.Fatalf("timeout waiting for direct TransferOffer on TGuestB")
	}

	directSaveDir := t.TempDir()
	if err := tmB.AcceptOffer(trID, directSaveDir); err != nil {
		t.Fatalf("AcceptOffer: %v", err)
	}

	recvView, err := tmB.WaitTransfer(ctx, trID)
	if err != nil {
		t.Fatalf("WaitTransfer receiver: %v", err)
	}
	if recvView.State != transfer.StateCompleted {
		t.Fatalf("direct receiver state = %s (err=%q), want completed", recvView.State, recvView.Error)
	}

	// Verify MsgTransferDone propagated back through real server.Server so SENDER hits StateCompleted!
	sendView, err := tmA.WaitTransfer(ctx, trID)
	if err != nil {
		t.Fatalf("WaitTransfer sender: %v", err)
	}
	if sendView.State != transfer.StateCompleted {
		t.Fatalf("direct sender state = %s (err=%q), want completed", sendView.State, sendView.Error)
	}
	if sendView.TransferredBytes != int64(len(directData)) {
		t.Fatalf("direct sender TransferredBytes = %d, want %d", sendView.TransferredBytes, len(directData))
	}

	ssrfMu.Lock()
	if len(readyStampedIPs) == 0 || readyStampedIPs[0] != tGuestAJoined.AssignedIP {
		t.Fatalf("expected server to stamp MsgTransferReady VirtualIP=%q, got %v", tGuestAJoined.AssignedIP, readyStampedIPs)
	}
	ssrfMu.Unlock()

	gotDirect, err := os.ReadFile(filepath.Join(directSaveDir, "world-save.zip"))
	if err != nil {
		t.Fatalf("read direct received file: %v", err)
	}
	if !bytes.Equal(gotDirect, directData) {
		t.Fatalf("direct received file content mismatch")
	}

	cancel()
}
