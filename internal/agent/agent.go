package agent

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"sync"
	"time"

	"github.com/ljyloi/lanparty/internal/agent/netstack"
	"github.com/ljyloi/lanparty/internal/agent/signaling"
	"github.com/ljyloi/lanparty/internal/agent/tunnel"
	"github.com/ljyloi/lanparty/pkg/protocol"
	"golang.zx2c4.com/wireguard/tun"
)

const (
	defaultReconnectInitial = 500 * time.Millisecond
	defaultReconnectMax     = 5 * time.Second
)

// SignalingState reports control-plane connection transitions for UI/telemetry.
type SignalingState struct {
	Connected bool
	Attempt   int
	Message   string
}

// Agent coordinates signaling, dual-stack UDP transport, path selection,
// and the local user-space WireGuard tunnel.
type Agent struct {
	cfg              Config
	customTUN        tun.Device
	staleTimeout     time.Duration
	reconnectInitial time.Duration
	reconnectMax     time.Duration
	onReady          func(resp protocol.RoomJoinedResponse)
	onPathChange     func(evt netstack.PathChangeEvent)
	onRosterChange   func(members []protocol.RoomMember)
	onSignalingState func(state SignalingState)
	onBindReady      func(bind *netstack.MagicBind)
	onSignalingReady func(client *signaling.Client)
}

// Option customizes Agent behavior (primarily for testing or GUI callbacks).
type Option func(*Agent)

// WithCustomTUN injects a custom tun.Device (such as tunnel.MemoryTUN) instead of creating a real OS TUN.
func WithCustomTUN(dev tun.Device) Option {
	return func(a *Agent) {
		a.customTUN = dev
	}
}

// WithOnReady registers a callback invoked once the room is joined and the WireGuard tunnel is up.
func WithOnReady(fn func(resp protocol.RoomJoinedResponse)) Option {
	return func(a *Agent) {
		a.onReady = fn
	}
}

// WithOnPathChange registers a callback invoked whenever a peer's transport path upgrades or falls back.
func WithOnPathChange(fn func(evt netstack.PathChangeEvent)) Option {
	return func(a *Agent) {
		a.onPathChange = fn
	}
}

// WithOnRosterChange registers a callback invoked whenever the room member roster updates.
func WithOnRosterChange(fn func(members []protocol.RoomMember)) Option {
	return func(a *Agent) {
		a.onRosterChange = fn
	}
}

// WithOnSignalingState registers a callback invoked when signaling disconnects or reconnects.
func WithOnSignalingState(fn func(state SignalingState)) Option {
	return func(a *Agent) {
		a.onSignalingState = fn
	}
}

// WithPathStaleTimeout overrides how quickly an unresponsive direct path falls back to VPS Relay.
func WithPathStaleTimeout(d time.Duration) Option {
	return func(a *Agent) {
		a.staleTimeout = d
	}
}

// WithReconnectBackoff overrides the initial and maximum delay between signaling reconnect attempts.
func WithReconnectBackoff(initial, max time.Duration) Option {
	return func(a *Agent) {
		if initial > 0 {
			a.reconnectInitial = initial
		}
		if max > 0 {
			a.reconnectMax = max
		}
	}
}

// WithBindObserver exposes the active MagicBind instance to tests or UI telemetry.
func WithBindObserver(fn func(bind *netstack.MagicBind)) Option {
	return func(a *Agent) {
		a.onBindReady = fn
	}
}

// WithSignalingObserver exposes each active signaling.Client (including after reconnects) to tests.
func WithSignalingObserver(fn func(client *signaling.Client)) Option {
	return func(a *Agent) {
		a.onSignalingReady = fn
	}
}

// New creates a new client Agent instance.
func New(cfg Config, opts ...Option) *Agent {
	a := &Agent{
		cfg:              cfg,
		reconnectInitial: defaultReconnectInitial,
		reconnectMax:     defaultReconnectMax,
	}
	for _, opt := range opts {
		opt(a)
	}
	if a.reconnectMax < a.reconnectInitial {
		a.reconnectMax = a.reconnectInitial
	}
	return a
}

// Run starts the client agent lifecycle until ctx is canceled or the host closes the room.
func (a *Agent) Run(ctx context.Context) error {
	if a.cfg.RoomCode == "" {
		return fmt.Errorf("room code is required")
	}

	keys, err := tunnel.GenerateKeyPair()
	if err != nil {
		return fmt.Errorf("generate wireguard keypair: %w", err)
	}

	mux, err := netstack.ListenDualStack("0.0.0.0:0", "[::]:0")
	if err != nil {
		return fmt.Errorf("init dual-stack socket: %w", err)
	}
	defer mux.Close()

	bind := netstack.NewMagicBind(mux)
	bind.SetDisableDirectPunch(a.cfg.DisableDirect)
	if a.staleTimeout > 0 {
		bind.SetStaleTimeout(a.staleTimeout)
	}
	bind.SetOnPathChange(func(evt netstack.PathChangeEvent) {
		log.Printf("[path] peer=%d %s -> %s (addr=%s rtt=%s)",
			evt.PeerID, evt.OldKind, evt.NewKind, evt.Addr, evt.RTT.Round(time.Millisecond))
		if a.onPathChange != nil {
			a.onPathChange(evt)
		}
	})
	if a.onBindReady != nil {
		a.onBindReady(bind)
	}

	// Discover local LAN + reflexive public IPv4/IPv6 endpoints on the exact same UDP sockets
	// before sending join_room so NAT/firewall pinholes match what we advertise.
	var endpoints protocol.Endpoints
	if !a.cfg.DisableDirect {
		probeTarget, _ := resolveProbeTarget(ctx, a.cfg)
		endpoints = bind.ProbeEndpoints(ctx, probeTarget)
		log.Printf("[probe] discovered endpoints lan=%q v6=%q v4=%q",
			endpoints.LAN, endpoints.V6, endpoints.V4)
	}

	sigClient, err := signaling.Dial(ctx, a.cfg.ServerURL)
	if err != nil {
		return err
	}
	defer func() {
		if sigClient != nil {
			_ = sigClient.Close()
		}
	}()

	joinReq := protocol.JoinRoomRequest{
		RoomCode:    a.cfg.RoomCode,
		GroupSecret: a.cfg.GroupSecret,
		RoomPass:    a.cfg.RoomPass,
		Role:        a.cfg.Role,
		PlayerName:  a.cfg.PlayerName,
		Game:        a.cfg.Game,
		Title:       a.cfg.Title,
		GamePort:    a.cfg.GamePort,
		WGPubKey:    keys.PublicBase64(),
		Endpoints:   endpoints,
	}

	joined, err := sigClient.JoinRoom(ctx, joinReq)
	if err != nil {
		return fmt.Errorf("join room %q: %w", a.cfg.RoomCode, err)
	}

	resumeToken := joined.ResumeToken
	bind.SetLocalPeerID(joined.PeerID)

	relayTarget, err := a.applyRelay(bind, joined.RelayAddr, joined.RelayToken)
	if err != nil {
		return err
	}

	mtu := joined.MTU
	if mtu <= 0 {
		mtu = a.cfg.MTU
	}
	if mtu <= 0 {
		mtu = DefaultMTU
	}

	engine := tunnel.NewWireGuardEngine(bind, a.customTUN)
	if err := engine.Start(ctx, tunnel.EngineConfig{
		AdapterName:   a.cfg.AdapterName,
		PrivateKeyHex: keys.PrivateHex(),
		VirtualIP:     joined.AssignedIP,
		SubnetCIDR:    joined.SubnetCIDR,
		MTU:           mtu,
		IsHost:        joined.Role == protocol.RoleHost,
	}); err != nil {
		return err
	}
	defer engine.Close()

	// Re-send relay keepalive right after WireGuard brings the bind up so server mapping is guaranteed fresh.
	_ = bind.SendRelayKeepalive()

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	var peersMu sync.Mutex
	activePeers := make(map[uint64]string) // peerID -> WGPubKey

	syncPeer := func(p protocol.PeerInfo, startPunch bool) {
		bind.RegisterPeer(p.PeerID, p.WGPubKey, p.Candidates)
		if err := applyPeer(engine, joined.Role, joined.SubnetCIDR, p); err != nil {
			log.Printf("[agent] failed to apply peer %d: %v", p.PeerID, err)
			return
		}
		peersMu.Lock()
		activePeers[p.PeerID] = p.WGPubKey
		peersMu.Unlock()
		if startPunch && len(p.Candidates) > 0 {
			bind.StartPunch(runCtx, p.PeerID, p.Candidates, 0)
		}
	}

	reconcilePeers := func(peers []protocol.PeerInfo) {
		wanted := make(map[uint64]struct{}, len(peers))
		for _, p := range peers {
			wanted[p.PeerID] = struct{}{}
			syncPeer(p, true)
		}
		peersMu.Lock()
		var stale []struct {
			peerID uint64
			pubKey string
		}
		for pid, pub := range activePeers {
			if _, ok := wanted[pid]; !ok {
				stale = append(stale, struct {
					peerID uint64
					pubKey string
				}{peerID: pid, pubKey: pub})
				delete(activePeers, pid)
			}
		}
		peersMu.Unlock()
		for _, s := range stale {
			bind.RemovePeer(s.peerID)
			_ = engine.RemovePeer(s.pubKey)
		}
	}

	// Apply initial peers (for Guest, this is the Host hub with AllowedIPs = 10.10.0.0/24).
	for _, p := range joined.Peers {
		syncPeer(p, true)
	}

	log.Printf("[agent] ready room=%s role=%s ip=%s peer_id=%d relay=%s",
		joined.RoomCode, joined.Role, joined.AssignedIP, joined.PeerID, relayTarget)

	if a.onReady != nil {
		a.onReady(joined)
	}
	if a.onRosterChange != nil && len(joined.Members) > 0 {
		a.onRosterChange(joined.Members)
	}
	if a.onSignalingState != nil {
		a.onSignalingState(SignalingState{Connected: true, Message: "信令已连接"})
	}

	handlers := signaling.EventHandlers{
		OnPeerSync: func(evt protocol.PeerSyncEvent) {
			syncPeer(evt.Peer, false)
			log.Printf("[agent] peer synced peer_id=%d ip=%s name=%s candidates=%v",
				evt.Peer.PeerID, evt.Peer.VirtualIP, evt.Peer.PlayerName, evt.Peer.Candidates)
		},
		OnPunchStart: func(evt protocol.PunchStartEvent) {
			log.Printf("[punch] starting simultaneous punch target=%d candidates=%v",
				evt.TargetID, evt.Candidates)
			bind.StartPunch(runCtx, evt.TargetID, evt.Candidates, evt.StartAtMs)
		},
		OnRoomRoster: func(evt protocol.RoomRosterEvent) {
			if a.onRosterChange != nil {
				a.onRosterChange(evt.Members)
			}
		},
		OnPeerLeft: func(evt protocol.PeerLeftEvent) {
			if evt.RoomClosed {
				log.Printf("[agent] host closed room %s, shutting down tunnel", evt.RoomCode)
				cancelRun()
				return
			}
			bind.RemovePeer(evt.PeerID)
			peersMu.Lock()
			delete(activePeers, evt.PeerID)
			peersMu.Unlock()
			if err := engine.RemovePeer(evt.WGPubKey); err != nil {
				log.Printf("[agent] failed to remove peer %d: %v", evt.PeerID, err)
				return
			}
			log.Printf("[agent] peer left peer_id=%d ip=%s", evt.PeerID, evt.VirtualIP)
		},
		OnError: func(ep protocol.ErrorPayload) {
			log.Printf("[agent] server error (%s): %s", ep.Code, ep.Message)
		},
	}

	for {
		if a.onSignalingReady != nil {
			a.onSignalingReady(sigClient)
		}
		loopErr := sigClient.RunLoop(runCtx, handlers)
		_ = sigClient.Close()
		sigClient = nil

		if runCtx.Err() != nil {
			return nil
		}

		log.Printf("[agent] signaling disconnected (%v); keeping tunnel alive and reconnecting", loopErr)
		backoff := a.reconnectInitial
		attempt := 0
		for {
			attempt++
			if a.onSignalingState != nil {
				a.onSignalingState(SignalingState{
					Connected: false,
					Attempt:   attempt,
					Message:   fmt.Sprintf("信令断开，正在第 %d 次重连（虚拟局域网保活中）", attempt),
				})
			}

			select {
			case <-runCtx.Done():
				return nil
			case <-time.After(backoff):
			}
			if backoff < a.reconnectMax {
				backoff *= 2
				if backoff > a.reconnectMax {
					backoff = a.reconnectMax
				}
			}

			if !a.cfg.DisableDirect {
				probeTarget, _ := resolveProbeTarget(runCtx, a.cfg)
				endpoints = bind.ProbeEndpoints(runCtx, probeTarget)
			}

			nextClient, dialErr := signaling.Dial(runCtx, a.cfg.ServerURL)
			if dialErr != nil {
				log.Printf("[agent] reconnect dial attempt %d failed: %v", attempt, dialErr)
				continue
			}

			resumeReq := joinReq
			resumeReq.Endpoints = endpoints
			resumeReq.ResumeToken = resumeToken

			rejoined, joinErr := nextClient.JoinRoom(runCtx, resumeReq)
			if joinErr != nil {
				_ = nextClient.Close()
				if isPermanentJoinError(joinErr) {
					return fmt.Errorf("reconnect room %q failed: %w", a.cfg.RoomCode, joinErr)
				}
				log.Printf("[agent] reconnect join attempt %d failed: %v", attempt, joinErr)
				continue
			}

			sigClient = nextClient
			if rejoined.ResumeToken != "" {
				resumeToken = rejoined.ResumeToken
			}
			if _, err := a.applyRelay(bind, rejoined.RelayAddr, rejoined.RelayToken); err != nil {
				log.Printf("[agent] refresh relay after reconnect failed: %v", err)
			} else {
				_ = bind.SendRelayKeepalive()
			}

			reconcilePeers(rejoined.Peers)
			if a.onRosterChange != nil && len(rejoined.Members) > 0 {
				a.onRosterChange(rejoined.Members)
			}
			if a.onSignalingState != nil {
				a.onSignalingState(SignalingState{
					Connected: true,
					Attempt:   attempt,
					Message:   "信令已重连，会话已恢复",
				})
			}
			log.Printf("[agent] signaling reconnected room=%s ip=%s peer_id=%d attempt=%d",
				rejoined.RoomCode, rejoined.AssignedIP, rejoined.PeerID, attempt)
			break
		}
	}
}

func (a *Agent) applyRelay(bind *netstack.MagicBind, serverRelay string, token uint64) (string, error) {
	relayTarget := serverRelay
	if a.cfg.RelayAddr != "" {
		relayTarget = a.cfg.RelayAddr
	}
	relayUDPAddr, err := net.ResolveUDPAddr("udp", relayTarget)
	if err != nil {
		return "", fmt.Errorf("resolve relay addr %q: %w", relayTarget, err)
	}
	if err := bind.SetRelay(relayUDPAddr, token); err != nil {
		return "", fmt.Errorf("register relay session: %w", err)
	}
	return relayTarget, nil
}

func isPermanentJoinError(err error) bool {
	var rej *signaling.RejectionError
	if !errors.As(err, &rej) {
		return false
	}
	switch rej.Code {
	case "unauthorized", "invalid_password", "room_not_found", "invalid_resume_token", "room_full":
		return true
	default:
		return false
	}
}

func applyPeer(engine tunnel.Engine, localRole protocol.Role, subnetCIDR string, p protocol.PeerInfo) error {
	allowed := []string{p.VirtualIP + "/32"}
	keepalive := 0
	if localRole == protocol.RoleGuest && p.Role == protocol.RoleHost {
		// In star topology, Guest routes the entire 10.10.0.0/24 virtual LAN via Host
		// and initiates persistent keepalives toward the Host hub.
		if subnetCIDR != "" {
			allowed = []string{subnetCIDR}
		}
		keepalive = 15
	}
	return engine.AddOrUpdatePeer(tunnel.PeerConfig{
		PeerID:              p.PeerID,
		VirtualIP:           p.VirtualIP,
		PublicKeyBase64:     p.WGPubKey,
		Endpoint:            netstack.FormatPeerEndpoint(p.PeerID),
		AllowedIPs:          allowed,
		PersistentKeepalive: keepalive,
	})
}
