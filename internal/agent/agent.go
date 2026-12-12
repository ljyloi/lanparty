package agent

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/ljyloi/lanparty/internal/agent/netstack"
	"github.com/ljyloi/lanparty/internal/agent/signaling"
	"github.com/ljyloi/lanparty/internal/agent/tunnel"
	"github.com/ljyloi/lanparty/pkg/protocol"
	"golang.zx2c4.com/wireguard/tun"
)

const (
	defaultReconnectInitial        = 500 * time.Millisecond
	defaultReconnectMax            = 5 * time.Second
	defaultEndpointRefreshCooldown = 10 * time.Second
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
	cfg                     Config
	customTUN               tun.Device
	staleTimeout            time.Duration
	reconnectInitial        time.Duration
	reconnectMax            time.Duration
	endpointRefreshCooldown time.Duration
	onReady                 func(resp protocol.RoomJoinedResponse)
	onPathChange            func(evt netstack.PathChangeEvent)
	onRosterChange          func(members []protocol.RoomMember)
	onSignalingState        func(state SignalingState)
	onBindReady             func(bind *netstack.MagicBind)
	onEngineReady           func(engine tunnel.Engine)
	onSignalingReady        func(client *signaling.Client)
	onLog                   func(tag, message string)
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

// WithEndpointRefreshCooldown overrides the minimum interval between automatic endpoint re-probes
// triggered after a direct path falls back to VPS Relay.
func WithEndpointRefreshCooldown(d time.Duration) Option {
	return func(a *Agent) {
		if d > 0 {
			a.endpointRefreshCooldown = d
		}
	}
}

// WithBindObserver exposes the active MagicBind instance to tests or UI telemetry.
func WithBindObserver(fn func(bind *netstack.MagicBind)) Option {
	return func(a *Agent) {
		a.onBindReady = fn
	}
}

// WithEngineObserver exposes the active WireGuard tunnel Engine once started (e.g. for in-tunnel ping).
func WithEngineObserver(fn func(engine tunnel.Engine)) Option {
	return func(a *Agent) {
		a.onEngineReady = fn
	}
}

// WithSignalingObserver exposes each active signaling.Client (including after reconnects) to tests.
func WithSignalingObserver(fn func(client *signaling.Client)) Option {
	return func(a *Agent) {
		a.onSignalingReady = fn
	}
}

// WithOnLog registers a callback for structured agent lifecycle / probe / punch events.
func WithOnLog(fn func(tag, message string)) Option {
	return func(a *Agent) {
		a.onLog = fn
	}
}

func (a *Agent) emitLog(tag, format string, args ...any) {
	if a.onLog != nil {
		a.onLog(tag, fmt.Sprintf(format, args...))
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

	var (
		mux    *netstack.DualStackMux
		uplink netstack.PhysicalUplink
	)
	if !isLoopbackEndpointConfig(a.cfg) {
		uplink = netstack.DetectPhysicalUplink()
		mux, err = netstack.ListenDualStackWithBypass("0.0.0.0:0", "[::]:0", uplink)
	} else {
		mux, err = netstack.ListenDualStack("0.0.0.0:0", "[::]:0")
	}
	if err != nil {
		return fmt.Errorf("init dual-stack socket: %w", err)
	}
	defer mux.Close()
	if uplink.HasProxyTUN() {
		v4If, v6If := mux.BypassedInterfaces()
		log.Printf("[agent] proxy TUN detected (%s); physical bypass v4=%q v6=%q", uplink.ProxyAdapterName(), v4If, v6If)
		if v4If != "" || v6If != "" {
			a.emitLog("net", "检测到代理 TUN (%s)，直连已绑定物理网卡绕过 (IPv4=%s, IPv6=%s)",
				uplink.ProxyAdapterName(), fallbackDash(v4If), fallbackDash(v6If))
		} else {
			a.emitLog("net", "检测到代理 TUN (%s) 接管默认路由，若无法直连请为 LANParty 添加直连分流",
				uplink.ProxyAdapterName())
		}
	}

	bind := netstack.NewMagicBind(mux)
	bind.SetDisableDirectPunch(a.cfg.DisableDirect)
	if a.staleTimeout > 0 {
		bind.SetStaleTimeout(a.staleTimeout)
	}
	var (
		sigMu       sync.Mutex
		activeSig   *signaling.Client
		refreshMu   sync.Mutex
		lastRefresh time.Time
		refreshing  bool
	)
	refreshCooldown := a.endpointRefreshCooldown
	if refreshCooldown <= 0 {
		refreshCooldown = defaultEndpointRefreshCooldown
	}

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	var currentRelayTarget string
	var currentEcho2Target string
	var currentRelayToken uint64

	triggerEndpointRefresh := func(reason string) {
		if a.cfg.DisableDirect {
			return
		}
		refreshMu.Lock()
		if refreshing || (!lastRefresh.IsZero() && time.Since(lastRefresh) < refreshCooldown) {
			refreshMu.Unlock()
			return
		}
		refreshing = true
		refreshMu.Unlock()

		go func() {
			defer func() {
				refreshMu.Lock()
				lastRefresh = time.Now()
				refreshing = false
				refreshMu.Unlock()
			}()

			refreshMu.Lock()
			probeTarget := currentRelayTarget
			echo2Target := currentEcho2Target
			relayToken := currentRelayToken
			refreshMu.Unlock()
			if probeTarget == "" {
				var targets signaling.ServerEndpoints
				targets, _ = resolveProbeTargets(runCtx, a.cfg)
				probeTarget = targets.RelayAddr
				if echo2Target == "" {
					echo2Target = targets.Echo2Addr
				}
			}
			res := bind.ProbeEndpointsWithEcho2(runCtx, probeTarget, echo2Target)
			if runCtx.Err() != nil {
				return
			}
			if res.BestRelay != nil && relayToken != 0 {
				_ = bind.SetRelay(res.BestRelay, relayToken)
			}
			if res.Endpoints.LAN == "" && res.Endpoints.V4 == "" && res.Endpoints.V6 == "" {
				log.Printf("[agent] endpoints refresh (%s) yielded no reachable endpoints; keeping existing server endpoints", reason)
				return
			}

			sigMu.Lock()
			sig := activeSig
			sigMu.Unlock()
			if sig == nil {
				return
			}
			if err := sig.UpdateEndpoints(res.Endpoints); err != nil {
				log.Printf("[agent] endpoints refresh (%s) failed: %v", reason, err)
				return
			}
			log.Printf("[agent] refreshed endpoints (%s) lan=%q v6=%q v4=%q nat=%s stride=%d",
				reason, res.Endpoints.LAN, res.Endpoints.V6, res.Endpoints.V4, res.Endpoints.NATType, res.Endpoints.PortStride)
		}()
	}

	bind.SetOnPathChange(func(evt netstack.PathChangeEvent) {
		log.Printf("[path] peer=%d %s -> %s (addr=%s rtt=%s)",
			evt.PeerID, evt.OldKind, evt.NewKind, evt.Addr, evt.RTT.Round(time.Millisecond))
		if a.onPathChange != nil {
			a.onPathChange(evt)
		}
		if evt.OldKind.IsDirect() && evt.NewKind == netstack.PathRelay {
			triggerEndpointRefresh("direct_fallback")
		}
	})
	if a.onBindReady != nil {
		a.onBindReady(bind)
	}

	// Discover local LAN + reflexive public IPv4/IPv6 endpoints, dual-port NAT type,
	// and optimal dual-stack relay on the exact same UDP sockets before join_room.
	var probeRes netstack.ProbeResult
	var probeTarget string
	var echo2Target string
	if !a.cfg.DisableDirect {
		targets, _ := resolveProbeTargets(ctx, a.cfg)
		probeTarget = targets.RelayAddr
		echo2Target = targets.Echo2Addr
		probeRes = bind.ProbeEndpointsWithEcho2(ctx, probeTarget, echo2Target)
		log.Printf("[probe] discovered endpoints lan=%q v6=%q v4=%q nat=%s stride=%d relay=%v",
			probeRes.Endpoints.LAN, probeRes.Endpoints.V6, probeRes.Endpoints.V4,
			probeRes.Endpoints.NATType, probeRes.Endpoints.PortStride, probeRes.BestRelay)
		a.emitLog("probe", "本机端点：LAN=%s · IPv6=%s · IPv4=%s · NAT=%s",
			fallbackDash(probeRes.Endpoints.LAN),
			fallbackDash(probeRes.Endpoints.V6),
			fallbackDash(probeRes.Endpoints.V4),
			formatNATShort(probeRes.Endpoints.NATType, probeRes.Endpoints.PortStride))
	}
	endpoints := probeRes.Endpoints

	sigClient, err := signaling.Dial(ctx, a.cfg.ServerURL)
	if err != nil {
		return err
	}
	defer func() {
		sigMu.Lock()
		if activeSig == sigClient {
			activeSig = nil
		}
		sigMu.Unlock()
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

	var preferredRelay *net.UDPAddr
	if probeRes.BestRelay != nil && (a.cfg.RelayAddr == "" || a.cfg.RelayAddr == probeTarget) && (joined.RelayAddr == probeTarget || a.cfg.RelayAddr == probeTarget) {
		preferredRelay = probeRes.BestRelay
	}
	relayTarget, err := a.applyRelay(ctx, bind, joined.RelayAddr, joined.RelayToken, preferredRelay)
	if err != nil {
		return err
	}
	refreshMu.Lock()
	currentRelayTarget = relayTarget
	if joined.Echo2Addr != "" {
		currentEcho2Target = joined.Echo2Addr
	} else {
		currentEcho2Target = echo2Target
	}
	currentRelayToken = joined.RelayToken
	refreshMu.Unlock()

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
	defer func() {
		cancelRun()
		_ = engine.Close()
	}()
	if a.onEngineReady != nil {
		a.onEngineReady(engine)
	}

	// Re-send relay keepalive right after WireGuard brings the bind up so server mapping is guaranteed fresh.
	_ = bind.SendRelayKeepalive()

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
			a.emitLog("peer", "节点 %s (%s) 候选端点：%s",
				fallbackDash(evt.Peer.PlayerName), evt.Peer.VirtualIP, formatCandidatesLog(evt.Peer.Candidates))
		},
		OnPunchStart: func(evt protocol.PunchStartEvent) {
			strat := string(evt.Strategy)
			if strat == "" {
				strat = "standard"
			}
			log.Printf("[punch] starting simultaneous punch target=%d strategy=%s peer_nat=%s peer_stride=%d local_stride=%d candidates=%v",
				evt.TargetID, strat, evt.PeerNATType, evt.PeerPortStride, evt.LocalStride, evt.Candidates)
			a.emitLog("punch", "并发打洞 peer=%d 策略=%s 候选=%s",
				evt.TargetID, strat, formatCandidatesLog(evt.Candidates))
			bind.StartPunchWithPlan(runCtx, netstack.PunchPlan{
				PeerID:         evt.TargetID,
				Candidates:     evt.Candidates,
				StartAtMs:      evt.StartAtMs,
				Strategy:       evt.Strategy,
				PeerNATType:    evt.PeerNATType,
				PeerPortStride: evt.PeerPortStride,
				LocalStride:    evt.LocalStride,
			})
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
		sigMu.Lock()
		activeSig = sigClient
		sigMu.Unlock()
		if a.onSignalingReady != nil {
			a.onSignalingReady(sigClient)
		}
		loopErr := sigClient.RunLoop(runCtx, handlers)
		sigMu.Lock()
		if activeSig == sigClient {
			activeSig = nil
		}
		sigMu.Unlock()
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

			var reprobe netstack.ProbeResult
			if !a.cfg.DisableDirect {
				targets, _ := resolveProbeTargets(runCtx, a.cfg)
				probeTarget = targets.RelayAddr
				if targets.Echo2Addr != "" {
					echo2Target = targets.Echo2Addr
				}
				reprobe = bind.ProbeEndpointsWithEcho2(runCtx, probeTarget, echo2Target)
				endpoints = reprobe.Endpoints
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
			var resumedRelay *net.UDPAddr
			if reprobe.BestRelay != nil && (rejoined.RelayAddr == probeTarget || a.cfg.RelayAddr == probeTarget) {
				resumedRelay = reprobe.BestRelay
			}
			if nextRelay, err := a.applyRelay(runCtx, bind, rejoined.RelayAddr, rejoined.RelayToken, resumedRelay); err != nil {
				log.Printf("[agent] refresh relay after reconnect failed: %v", err)
			} else {
				refreshMu.Lock()
				currentRelayTarget = nextRelay
				if rejoined.Echo2Addr != "" {
					currentEcho2Target = rejoined.Echo2Addr
				}
				currentRelayToken = rejoined.RelayToken
				refreshMu.Unlock()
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

func (a *Agent) applyRelay(ctx context.Context, bind *netstack.MagicBind, serverRelay string, token uint64, preselected *net.UDPAddr) (string, error) {
	relayTarget := serverRelay
	if a.cfg.RelayAddr != "" {
		relayTarget = a.cfg.RelayAddr
	}
	relayUDPAddr := preselected
	if relayUDPAddr == nil {
		var err error
		relayUDPAddr, err = bind.ResolveBestRelay(ctx, relayTarget)
		if err != nil {
			return "", fmt.Errorf("resolve relay addr %q: %w", relayTarget, err)
		}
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

func isLoopbackEndpointConfig(cfg Config) bool {
	if cfg.RelayAddr != "" {
		return netstack.IsLoopbackTarget(cfg.RelayAddr)
	}
	if u, err := url.Parse(strings.TrimSpace(cfg.ServerURL)); err == nil && u.Host != "" {
		return netstack.IsLoopbackTarget(u.Host)
	}
	return false
}

func fallbackDash(s string) string {
	if strings.TrimSpace(s) == "" {
		return "-"
	}
	return s
}

func formatNATShort(t protocol.NATType, stride int) string {
	switch t {
	case protocol.NATPublic:
		return "公网IPv4"
	case protocol.NATCone:
		return "Cone"
	case protocol.NATSymmetricSeq:
		return fmt.Sprintf("对称(%+d)", stride)
	case protocol.NATSymmetricRand:
		return "随机对称"
	default:
		return "未测"
	}
}

func formatCandidatesLog(cands []string) string {
	if len(cands) == 0 {
		return "无"
	}
	return strings.Join(cands, ", ")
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
