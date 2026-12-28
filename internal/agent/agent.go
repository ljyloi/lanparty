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
	"github.com/ljyloi/lanparty/internal/agent/shortcut"
	"github.com/ljyloi/lanparty/internal/agent/signaling"
	"github.com/ljyloi/lanparty/internal/agent/stream"
	"github.com/ljyloi/lanparty/internal/agent/transfer"
	"github.com/ljyloi/lanparty/internal/agent/tunnel"
	"github.com/ljyloi/lanparty/internal/agent/voice"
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
	tunFactory              func(cfg tunnel.EngineConfig) (tun.Device, error)
	staleTimeout            time.Duration
	reconnectInitial        time.Duration
	reconnectMax            time.Duration
	endpointRefreshCooldown time.Duration
	onReady                 func(resp protocol.RoomJoinedResponse)
	onPathChange            func(evt netstack.PathChangeEvent)
	onRosterChange          func(members []protocol.RoomMember)
	onTopologyChange        func(evt protocol.RoomTopologyUpdateEvent)
	onSignalingState        func(state SignalingState)
	onBindReady             func(bind *netstack.MagicBind)
	onEngineReady           func(engine tunnel.Engine)
	onSignalingReady        func(client *signaling.Client)
	onShortcutReady         func(mgr *shortcut.Manager)
	onTransferReady         func(mgr *transfer.Manager)
	onStreamReady           func(eng *stream.Engine)
	onStreamState           func(snap stream.TelemetrySnapshot)
	onStreamFrame           func(frame stream.DecodedFrame)
	onStreamAudio           func(audio stream.DecodedAudio)
	onShortcutChange        func(info shortcut.ShortcutInfo, active bool)
	onTransferProgress      func(view transfer.TransferView)
	onTransferOffer         func(offer protocol.TransferOffer)
	onShelfSync             func(evt protocol.ShelfSyncEvent)
	onShelfPullRequest      func(req protocol.ShelfPullRequest)
	onVoiceJoined           func(evt protocol.VoiceJoinedResponse)
	onVoiceRoster           func(evt protocol.VoiceRosterEvent)
	onVoiceRoute            func(evt protocol.VoiceRouteUpdate)
	onVoiceKey              func(evt protocol.VoiceKeyDistribute)
	onSignalingError        func(ep protocol.ErrorPayload)
	onRoomClosed            func(roomCode string)
	onRoomKicked            func(evt protocol.RoomKickedEvent)
	onRoomModeration        func(evt protocol.RoomModerationUpdate)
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

// WithTUNFactory injects a dynamic TUN factory called right after JoinRoom assigns
// VirtualIP, SubnetCIDR, and MTU (used by Android VpnService.Builder.establish).
func WithTUNFactory(fn func(cfg tunnel.EngineConfig) (tun.Device, error)) Option {
	return func(a *Agent) {
		a.tunFactory = fn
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

// WithOnTopologyChange registers a callback invoked whenever room topology, Star Hub, or Owner changes.
func WithOnTopologyChange(fn func(evt protocol.RoomTopologyUpdateEvent)) Option {
	return func(a *Agent) {
		a.onTopologyChange = fn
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

// WithShortcutObserver exposes the room's active on-demand shortcut Manager.
func WithShortcutObserver(fn func(mgr *shortcut.Manager)) Option {
	return func(a *Agent) {
		a.onShortcutReady = fn
	}
}

// WithTransferObserver exposes the room's unified file transfer & shelf Manager.
func WithTransferObserver(fn func(mgr *transfer.Manager)) Option {
	return func(a *Agent) {
		a.onTransferReady = fn
	}
}

// WithStreamObserver exposes the room's live stream Engine once bound to the virtual IP.
func WithStreamObserver(fn func(eng *stream.Engine)) Option {
	return func(a *Agent) {
		a.onStreamReady = fn
	}
}

// WithStreamCallbacks registers UI/bridge callbacks for live stream telemetry and decoded video frames.
func WithStreamCallbacks(
	onState func(stream.TelemetrySnapshot),
	onFrame func(stream.DecodedFrame),
) Option {
	return func(a *Agent) {
		a.onStreamState = onState
		a.onStreamFrame = onFrame
	}
}

// WithStreamAudioCallback registers a callback for decoded live stream stereo game audio frames.
func WithStreamAudioCallback(onAudio func(stream.DecodedAudio)) Option {
	return func(a *Agent) {
		a.onStreamAudio = onAudio
	}
}

// WithOnShortcutChange registers a callback invoked when an on-demand /32 shortcut mounts or unmounts.
func WithOnShortcutChange(fn func(info shortcut.ShortcutInfo, active bool)) Option {
	return func(a *Agent) {
		a.onShortcutChange = fn
	}
}

// WithTransferCallbacks registers UI/telemetry callbacks for direct offers, shelf updates, and progress.
func WithTransferCallbacks(
	onProgress func(transfer.TransferView),
	onOffer func(protocol.TransferOffer),
	onShelfSync func(protocol.ShelfSyncEvent),
	onShelfPullReq func(protocol.ShelfPullRequest),
) Option {
	return func(a *Agent) {
		a.onTransferProgress = onProgress
		a.onTransferOffer = onOffer
		a.onShelfSync = onShelfSync
		a.onShelfPullRequest = onShelfPullReq
	}
}

// WithVoiceCallbacks registers callbacks for room-scoped voice signaling pushed over the agent WS.
func WithVoiceCallbacks(
	onRoster func(protocol.VoiceRosterEvent),
	onRoute func(protocol.VoiceRouteUpdate),
	onKey func(protocol.VoiceKeyDistribute),
) Option {
	return func(a *Agent) {
		a.onVoiceRoster = onRoster
		a.onVoiceRoute = onRoute
		a.onVoiceKey = onKey
	}
}

// WithOnVoiceJoined registers a callback invoked when the server confirms an in-room voice_join.
func WithOnVoiceJoined(fn func(protocol.VoiceJoinedResponse)) Option {
	return func(a *Agent) {
		a.onVoiceJoined = fn
	}
}

// WithOnSignalingError registers a callback invoked when the signaling server sends an error payload.
func WithOnSignalingError(fn func(protocol.ErrorPayload)) Option {
	return func(a *Agent) {
		a.onSignalingError = fn
	}
}

// WithOnRoomClosed registers a callback invoked when the host permanently closes the game room
// (allowing the GUI to keep voice alive via VPS SFU failover).
func WithOnRoomClosed(fn func(roomCode string)) Option {
	return func(a *Agent) {
		a.onRoomClosed = fn
	}
}

// WithOnRoomKicked registers a callback invoked when this member is kicked from the room by the owner.
func WithOnRoomKicked(fn func(evt protocol.RoomKickedEvent)) Option {
	return func(a *Agent) {
		a.onRoomKicked = fn
	}
}

// WithOnRoomModeration registers a callback invoked when room moderation state (such as lock status) changes.
func WithOnRoomModeration(fn func(evt protocol.RoomModerationUpdate)) Option {
	return func(a *Agent) {
		a.onRoomModeration = fn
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
	var activePortMapping *netstack.PortMapping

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
			refreshMu.Lock()
			pm := activePortMapping
			refreshMu.Unlock()
			if pm != nil {
				applyVerifiedPortMapping(pm, &res.Endpoints)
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

	var (
		shortcutMu  sync.RWMutex
		shortcutMgr *shortcut.Manager
	)

	bind.SetOnPathChange(func(evt netstack.PathChangeEvent) {
		log.Printf("[path] peer=%d %s -> %s (addr=%s rtt=%s)",
			evt.PeerID, evt.OldKind, evt.NewKind, evt.Addr, evt.RTT.Round(time.Millisecond))
		shortcutMu.RLock()
		sm := shortcutMgr
		shortcutMu.RUnlock()
		if sm != nil {
			sm.HandlePathChange(evt)
		}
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

	defer func() {
		refreshMu.Lock()
		pm := activePortMapping
		activePortMapping = nil
		refreshMu.Unlock()
		if pm != nil {
			rCtx, rCancel := context.WithTimeout(context.Background(), time.Second)
			_ = pm.Release(rCtx)
			rCancel()
		}
	}()

	// Discover local LAN + reflexive public IPv4/IPv6 endpoints, dual-port NAT type,
	// optional router UPnP/NAT-PMP port mapping, and optimal dual-stack relay before join_room.
	var probeRes netstack.ProbeResult
	var probeTarget string
	var echo2Target string
	if !a.cfg.DisableDirect {
		var (
			portMapCh     chan *netstack.PortMapping
			portMapCancel context.CancelFunc
		)
		if !isLoopbackEndpointConfig(a.cfg) && mux.V4LocalAddr() != nil && mux.V4LocalAddr().Port > 0 {
			var pmCtx context.Context
			pmCtx, portMapCancel = context.WithCancel(runCtx)
			defer portMapCancel()
			portMapCh = make(chan *netstack.PortMapping, 1)
			localPort := uint16(mux.V4LocalAddr().Port)
			go func() {
				m, _ := netstack.MapUDPPort(pmCtx, localPort, uplink)
				portMapCh <- m
			}()
		}

		targets, _ := resolveProbeTargets(ctx, a.cfg)
		probeTarget = targets.RelayAddr
		echo2Target = targets.Echo2Addr
		probeRes = bind.ProbeEndpointsWithEcho2(ctx, probeTarget, echo2Target)

		if portMapCh != nil {
			var mapping *netstack.PortMapping
			grace := time.NewTimer(350 * time.Millisecond)
			select {
			case mapping = <-portMapCh:
				grace.Stop()
				portMapCancel()
			case <-grace.C:
				portMapCancel()
				mapping = <-portMapCh
			case <-ctx.Done():
				grace.Stop()
				portMapCancel()
				mapping = <-portMapCh
			}

			if mapping != nil {
				if ctx.Err() != nil {
					rCtx, rCancel := context.WithTimeout(context.Background(), time.Second)
					_ = mapping.Release(rCtx)
					rCancel()
					return ctx.Err()
				}
				if applyVerifiedPortMapping(mapping, &probeRes.Endpoints) {
					refreshMu.Lock()
					activePortMapping = mapping
					refreshMu.Unlock()
					log.Printf("[portmap] %s mapped UDP %d -> %s (NAT upgraded to public)",
						mapping.Protocol, mapping.InternalPort, mapping.ExternalAddr())
					a.emitLog("net", "路由器 %s 自动端口映射成功：%s（已升级为直连）",
						mapping.Protocol, mapping.ExternalAddr())
					if mapping.LeaseSeconds > 0 {
						go renewPortMappingLoop(runCtx, mapping)
					}
				} else {
					log.Printf("[portmap] ignoring %s mapping %s (non-public WAN or double NAT vs echo %q)",
						mapping.Protocol, mapping.ExternalAddr(), probeRes.Endpoints.V4)
					rCtx, rCancel := context.WithTimeout(context.Background(), time.Second)
					_ = mapping.Release(rCtx)
					rCancel()
				}
			}
		}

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
		RoomCode:                a.cfg.RoomCode,
		GroupSecret:             a.cfg.GroupSecret,
		RoomPass:                a.cfg.RoomPass,
		Role:                    a.cfg.Role,
		PlayerName:              a.cfg.PlayerName,
		Game:                    a.cfg.Game,
		Title:                   a.cfg.Title,
		GamePort:                a.cfg.GamePort,
		Topology:                a.cfg.Topology,
		SupportsDynamicTopology: !a.cfg.LegacyMode,
		WGPubKey:                keys.PublicBase64(),
		Endpoints:               endpoints,
	}

	joined, err := sigClient.JoinRoom(ctx, joinReq)
	if err != nil {
		return fmt.Errorf("join room %q: %w", a.cfg.RoomCode, err)
	}

	sigMu.Lock()
	activeSig = sigClient
	sigMu.Unlock()

	resumeToken := joined.ResumeToken
	bind.SetLocalPeerID(joined.PeerID)

	var (
		topoMu      sync.RWMutex
		topoMode    protocol.TopologyMode
		topoRev     uint64
		ownerPeerID uint64
		hubPeerID   uint64
		hubIP       string
		localRole   protocol.Role
	)
	initTopologyState := func(resp protocol.RoomJoinedResponse) {
		mode := resp.Topology
		if mode == "" {
			mode = protocol.TopologyStar
		}
		oID := resp.OwnerPeerID
		if oID == 0 {
			for _, m := range resp.Members {
				if m.Role == protocol.RoleHost {
					oID = m.PeerID
					break
				}
			}
			if oID == 0 && resp.Role == protocol.RoleHost {
				oID = resp.PeerID
			}
		}
		hID := resp.HubPeerID
		hIP := strings.TrimSpace(resp.HubIP)
		if mode == protocol.TopologyMesh {
			hID = 0
			hIP = ""
		} else {
			if hID == 0 {
				hID = oID
			}
			if hIP == "" {
				for _, m := range resp.Members {
					if m.PeerID == hID {
						hIP = strings.TrimSpace(m.VirtualIP)
						break
					}
				}
				if hIP == "" && hID == resp.PeerID {
					hIP = strings.TrimSpace(resp.AssignedIP)
				}
			}
		}
		role := resp.Role
		if oID != 0 {
			if oID == resp.PeerID {
				role = protocol.RoleHost
			} else {
				role = protocol.RoleGuest
			}
		}
		topoMu.Lock()
		topoMode = mode
		topoRev = resp.TopologyRev
		ownerPeerID = oID
		hubPeerID = hID
		hubIP = hIP
		localRole = role
		topoMu.Unlock()
	}
	initTopologyState(joined)

	snapshotTopology := func() (protocol.TopologyMode, uint64, uint64, uint64, string, protocol.Role) {
		topoMu.RLock()
		defer topoMu.RUnlock()
		return topoMode, topoRev, ownerPeerID, hubPeerID, hubIP, localRole
	}
	isLocalHub := func() bool {
		topoMu.RLock()
		defer topoMu.RUnlock()
		if topoMode != protocol.TopologyStar {
			return false
		}
		if hubPeerID != 0 {
			return hubPeerID == joined.PeerID
		}
		return localRole == protocol.RoleHost
	}
	isLocalVoiceHub := func() bool {
		topoMu.RLock()
		defer topoMu.RUnlock()
		if topoMode == protocol.TopologyStar && hubPeerID != 0 {
			return hubPeerID == joined.PeerID
		}
		if ownerPeerID != 0 {
			return ownerPeerID == joined.PeerID
		}
		return localRole == protocol.RoleHost
	}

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

	_, _, _, _, initHubIP, _ := snapshotTopology()
	engineCfg := tunnel.EngineConfig{
		AdapterName:   a.cfg.AdapterName,
		PrivateKeyHex: keys.PrivateHex(),
		VirtualIP:     joined.AssignedIP,
		SubnetCIDR:    joined.SubnetCIDR,
		MTU:           mtu,
		IsHost:        isLocalHub(),
	}
	engineTUN := a.customTUN
	factoryOwnedTUN := false
	if engineTUN == nil && a.tunFactory != nil {
		var factoryErr error
		engineTUN, factoryErr = a.tunFactory(engineCfg)
		if factoryErr != nil {
			return fmt.Errorf("create tunnel device: %w", factoryErr)
		}
		factoryOwnedTUN = true
	}

	engine := tunnel.NewWireGuardEngine(bind, engineTUN)
	if err := engine.Start(ctx, engineCfg); err != nil {
		if factoryOwnedTUN && engineTUN != nil {
			_ = engineTUN.Close()
		}
		return err
	}
	engine.SetHubMode(isLocalHub(), initHubIP)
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
		curMode, _, _, curHubID, _, curRole := snapshotTopology()
		bind.RegisterPeerWithNoRelay(p.PeerID, p.WGPubKey, p.Candidates, false)
		if err := applyPeer(engine, curMode, curHubID, joined.PeerID, curRole, joined.SubnetCIDR, p); err != nil {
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
		wanted := make(map[uint64]string, len(peers))
		for _, p := range peers {
			wanted[p.PeerID] = p.WGPubKey
		}
		// Phase 1: remove stale peers (or rotated WGPubKeys) BEFORE adding/updating new peers so moving a /24 or /32
		// prefix between peers (e.g. Star(A) -> Star(B) or Star -> Mesh) never overlaps in wireguard-go.
		peersMu.Lock()
		var stale []struct {
			peerID uint64
			pubKey string
		}
		for pid, pub := range activePeers {
			wantPub, ok := wanted[pid]
			if !ok || (wantPub != "" && wantPub != pub) {
				stale = append(stale, struct {
					peerID uint64
					pubKey string
				}{peerID: pid, pubKey: pub})
				delete(activePeers, pid)
			}
		}
		peersMu.Unlock()
		for _, s := range stale {
			_ = engine.RemovePeer(s.pubKey)
			bind.RemovePeer(s.peerID)
		}
		// Phase 2: add new peers and update surviving peers in-place (preserving live WG sessions).
		for _, p := range peers {
			// Let the server's coordinated MsgPunchStart drive strategy-aware punching
			// so NATSymmetricSeq clients do not waste a port stride on premature PunchStandard.
			syncPeer(p, false)
		}
	}

	// Track peers that already received a server-coordinated MsgPunchStart so the 1.5s
	// initial-join fallback never cancels an in-flight Symmetric NAT / Birthday punch.
	punchStarted := make(map[uint64]bool)

	// Apply initial peers (tailored by server according to active Star/Mesh topology).
	// Do not trigger premature PunchStandard before RunLoop dispatches the server's strategy-aware
	// MsgPunchStart (buffered across JoinRoom); keep a fallback punch only if no MsgPunchStart arrives.
	for _, p := range joined.Peers {
		syncPeer(p, false)
		if len(p.Candidates) > 0 {
			peerSnap := p
			go func() {
				t := time.NewTimer(1500 * time.Millisecond)
				defer t.Stop()
				select {
				case <-runCtx.Done():
					return
				case <-t.C:
				}
				peersMu.Lock()
				_, stillActive := activePeers[peerSnap.PeerID]
				alreadyCoordinated := punchStarted[peerSnap.PeerID]
				peersMu.Unlock()
				if !stillActive || alreadyCoordinated {
					return
				}
				if path := bind.PeerPath(peerSnap.PeerID); path == nil || !path.Kind.IsDirect() {
					bind.StartPunch(runCtx, peerSnap.PeerID, peerSnap.Candidates, 0)
				}
			}()
		}
	}

	sendActiveSig := func(msgType protocol.MessageType, payload any) error {
		sigMu.Lock()
		sig := activeSig
		sigMu.Unlock()
		if sig == nil {
			return errors.New("signaling disconnected")
		}
		return sig.Send(msgType, payload)
	}

	var (
		rosterMu  sync.RWMutex
		rosterMap = make(map[uint64]protocol.RoomMember)
	)
	updateRosterMap := func(members []protocol.RoomMember) {
		rosterMu.Lock()
		rosterMap = make(map[uint64]protocol.RoomMember, len(members))
		for _, m := range members {
			rosterMap[m.PeerID] = m
		}
		rosterMu.Unlock()
	}
	updateRosterMap(joined.Members)

	isMainTopologyPeer := func(peerID uint64) bool {
		if peerID == 0 {
			return false
		}
		peersMu.Lock()
		_, exists := activePeers[peerID]
		peersMu.Unlock()
		return exists
	}

	canUseShortcut := func(peerID uint64) bool {
		if peerID == 0 || peerID == joined.PeerID {
			return false
		}
		curMode, _, _, curHubID, _, curRole := snapshotTopology()
		if curMode == protocol.TopologyMesh {
			return false
		}
		if (curHubID != 0 && (curHubID == joined.PeerID || curHubID == peerID)) ||
			(curHubID == 0 && curRole == protocol.RoleHost) {
			return false
		}
		return !isMainTopologyPeer(peerID)
	}

	sm := shortcut.NewManager(shortcut.Config{
		Bind:        bind,
		Engine:      engine,
		Send:        sendActiveSig,
		CanShortcut: canUseShortcut,
		IsMainPeer:  isMainTopologyPeer,
		OnChange: func(info shortcut.ShortcutInfo, active bool) {
			if active {
				a.emitLog("shortcut", "已建立临时直连 %s (%s · %s · %dms)",
					fallbackDash(info.PlayerName), info.VirtualIP, info.PathLabel, info.RTTMs)
			} else {
				a.emitLog("shortcut", "已释放临时直连 %s (%s)，回归房主星型路径",
					fallbackDash(info.PlayerName), info.VirtualIP)
			}
			if a.onShortcutChange != nil {
				a.onShortcutChange(info, active)
			}
		},
	})
	shortcutMu.Lock()
	shortcutMgr = sm
	shortcutMu.Unlock()
	defer func() {
		shortcutMu.Lock()
		shortcutMgr = nil
		shortcutMu.Unlock()
		_ = sm.Close()
	}()
	if a.onShortcutReady != nil {
		a.onShortcutReady(sm)
	}

	initTopoMode, _, initOwnerID, initHubID, _, _ := snapshotTopology()
	tm := transfer.NewManager(transfer.ManagerConfig{
		LocalPeerID:  joined.PeerID,
		LocalName:    a.cfg.PlayerName,
		LocalRole:    joined.Role,
		TopologyMode: initTopoMode,
		HubPeerID:    initHubID,
		BindIP:       joined.AssignedIP,
		Send:         sendActiveSig,
		Shortcut:     sm,
		GameProtect:  true,
		PeerName: func(peerID uint64) string {
			rosterMu.RLock()
			m, ok := rosterMap[peerID]
			rosterMu.RUnlock()
			if ok {
				return m.PlayerName
			}
			return ""
		},
		PeerLookup: func(peerID uint64) (protocol.Role, netstack.PathKind, bool) {
			rosterMu.RLock()
			m, ok := rosterMap[peerID]
			rosterMu.RUnlock()
			if !ok {
				return "", netstack.PathUnknown, false
			}
			curMode, _, _, curHubID, _, _ := snapshotTopology()
			var kind netstack.PathKind
			if cand := bind.PeerPath(peerID); cand != nil {
				kind = cand.Kind
			} else if curMode != protocol.TopologyMesh && curHubID != 0 && joined.PeerID != curHubID && peerID != curHubID {
				// For Spoke<->Spoke fallback through Star Hub, surface Hub's path kind if Hub is relayed
				// so transfer.Manager enforces VPS Relay throttling (1 MB/s) instead of 4 MB/s HostForward.
				if hCand := bind.PeerPath(curHubID); hCand != nil && hCand.Kind == netstack.PathRelay {
					kind = netstack.PathRelay
				}
			}
			return m.Role, kind, true
		},
		OnProgress:         a.onTransferProgress,
		OnOffer:            a.onTransferOffer,
		OnShelfSync:        a.onShelfSync,
		OnShelfPullRequest: a.onShelfPullRequest,
	})
	tm.SetTopology(initTopoMode, initOwnerID, initHubID)
	defer tm.Close()
	if a.onTransferReady != nil {
		a.onTransferReady(tm)
	}

	var (
		streamMu  sync.RWMutex
		streamEng *stream.Engine
	)
	enableStream := joined.AssignedIP != "" &&
		(a.customTUN == nil || a.onStreamReady != nil || a.onStreamFrame != nil || a.onStreamState != nil)
	isMobile := a.tunFactory != nil
	if enableStream {
		streamPathCheck := func(peerID uint64) (netstack.PathKind, time.Duration) {
			if cand := bind.PeerPath(peerID); cand != nil {
				return cand.Kind, cand.RTT
			}
			// If a Spoke<->Spoke edge is currently falling back through the Star Hub, inspect the Hub's path
			// so live stream traffic is still blocked whenever the Hub tunnel is degraded to VPS Relay.
			curMode, _, _, curHubID, _, _ := snapshotTopology()
			if curMode != protocol.TopologyMesh && curHubID != 0 && joined.PeerID != curHubID {
				if hCand := bind.PeerPath(curHubID); hCand != nil {
					return hCand.Kind, hCand.RTT
				}
			}
			return netstack.PathUnknown, 0
		}
		seCfg := stream.EngineConfig{
			LocalPeerID:      joined.PeerID,
			LocalVirtualIP:   joined.AssignedIP,
			LocalRole:        joined.Role,
			HostPeerID:       initOwnerID,
			TopologyMode:     initTopoMode,
			HubPeerID:        initHubID,
			ListenPort:       protocol.DefaultStreamUDPPort,
			AllowRelay:       !isMobile, // desktop defaults to allow relay; mobile/Android defaults off to save battery
			UploadBudgetMbps: 12,
			SendSignaling:    sendActiveSig,
			PathCheck:        streamPathCheck,
			DirectEnsurer:    sm,
			BulkDroppedFn:    engine.BulkDropped,
			OnFrame:          a.onStreamFrame,
			OnAudio:          a.onStreamAudio,
			OnStateChange:    a.onStreamState,
		}
		var (
			se    *stream.Engine
			seErr error
		)
		// Bind stream UDP directly inside InterceptTUN (VirtualUDPConn) on all platforms:
		// 1. Immune to Windows WinTUN / macOS utun tentative-IP WSAEADDRNOTAVAIL bind races (0 ms ready);
		// 2. Immune to Windows Defender / third-party firewall blocking UDP 48200;
		// 3. Works identically inside Android VpnService (addDisallowedApplication) and skips extra TUN copies;
		// 4. Produces standard IPv4/UDP packets inside WireGuard with full P2 QoS enforcement.
		vconn, vErr := engine.OpenVirtualUDP(protocol.DefaultStreamUDPPort)
		if vErr != nil {
			vconn, vErr = engine.OpenVirtualUDP(0)
		}
		if vErr != nil {
			seErr = vErr
		} else {
			seCfg.PacketConn = vconn
			se, seErr = stream.NewEngine(seCfg)
			if seErr != nil {
				_ = vconn.Close()
			}
		}
		if seErr == nil && se != nil {
			se.SetTopology(initTopoMode, initOwnerID, initHubID)
			engine.SetStreamBulkPort(se.LocalPort())
			streamMu.Lock()
			streamEng = se
			streamMu.Unlock()
			defer func() {
				streamMu.Lock()
				streamEng = nil
				streamMu.Unlock()
				se.Close()
			}()
			log.Printf("[stream] live stream UDP engine listening on %s:%d (VirtualUDP/InterceptTUN, P2 QoS)", joined.AssignedIP, se.LocalPort())
			a.emitLog("stream", "房间直播引擎已就绪 (%s:%d, P2 QoS)", joined.AssignedIP, se.LocalPort())
			if a.onStreamReady != nil {
				a.onStreamReady(se)
			}
		} else if seErr != nil {
			log.Printf("[stream] live stream UDP init failed on %s: %v", joined.AssignedIP, seErr)
			a.emitLog("stream", "房间直播引擎初始化失败 (%s): %v", joined.AssignedIP, seErr)
		}
	}

	var (
		hostSFUMu         sync.Mutex
		hostSFU           *voice.HostSFU
		hostSFUClosed     bool
		hostSFUChanID     uint64
		hostSFUMembers    []protocol.VoiceMember
		hasHostSFUMembers bool
		hostSFUMemberGen  uint64
		lastHostSFUReport time.Time
		reannouncePending bool
	)
	buildMemberIPs := func(members []protocol.VoiceMember) map[uint64]net.IP {
		memberIPs := make(map[uint64]net.IP, len(members))
		for _, m := range members {
			ip := net.ParseIP(strings.TrimSpace(m.VirtualIP))
			if ip == nil {
				rosterMu.RLock()
				if rm, ok := rosterMap[m.PeerID]; ok {
					ip = net.ParseIP(strings.TrimSpace(rm.VirtualIP))
				}
				rosterMu.RUnlock()
			}
			memberIPs[m.PeerID] = ip
		}
		return memberIPs
	}
	setHostSFUChannelID := func(chanID uint64) {
		if chanID == 0 {
			return
		}
		hostSFUMu.Lock()
		hostSFUChanID = chanID
		sfu := hostSFU
		hostSFUMu.Unlock()
		if sfu != nil {
			sfu.SetChannelID(chanID)
		}
	}
	buildMutedPeers := func(members []protocol.VoiceMember) []uint64 {
		var muted []uint64
		for _, m := range members {
			if m.ServerMuted && m.PeerID != 0 {
				muted = append(muted, m.PeerID)
			}
		}
		return muted
	}
	updateHostSFUMembers := func(members []protocol.VoiceMember) {
		copied := append([]protocol.VoiceMember(nil), members...)
		memberIPs := buildMemberIPs(copied)
		mutedPeers := buildMutedPeers(copied)
		hostSFUMu.Lock()
		hostSFUMembers = copied
		hasHostSFUMembers = true
		hostSFUMemberGen++
		if hostSFU != nil {
			hostSFU.SetMemberState(memberIPs, mutedPeers)
		}
		hostSFUMu.Unlock()
	}
	reportHostSFU := func(sig *signaling.Client) {
		if sig == nil {
			return
		}
		hostSFUMu.Lock()
		sfu := hostSFU
		if sfu != nil {
			lastHostSFUReport = time.Now()
		}
		hostSFUMu.Unlock()
		if sfu == nil {
			return
		}
		_ = sig.Send(protocol.MsgVoiceHostStatus, protocol.VoiceHostStatusReport{
			ChannelID:     joined.RoomCode,
			HostVoicePort: sfu.Port(),
			Ready:         true,
		})
	}
	maybeReannounceHostSFU := func(route protocol.VoiceRouteUpdate) {
		if !isLocalVoiceHub() || route.ForceVPS || route.ActiveHub != protocol.VoiceHubVPS {
			return
		}
		// If server already knows HostVoicePort > 0 and Reason is HostDegraded,
		// remote Guests are degraded while HostSFU itself is ready — let Guests recover.
		if route.HostVoicePort > 0 && route.Reason != protocol.VoiceReasonHostOffline {
			return
		}
		now := time.Now()
		cooldown := 2 * time.Second
		if route.Reason == protocol.VoiceReasonHostDegraded && route.HostVoicePort == 0 {
			// Host itself was marked not-ready (e.g. transient Host VoiceEngine blip); wait
			// 10s before re-announcing so we break any VPS deadlock without flapping.
			cooldown = 10 * time.Second
		}
		var (
			reportNow     bool
			scheduleDelay time.Duration
		)
		hostSFUMu.Lock()
		sfu := hostSFU
		if sfu != nil && !hostSFUClosed {
			if lastHostSFUReport.IsZero() || now.Sub(lastHostSFUReport) >= cooldown {
				lastHostSFUReport = now
				reportNow = true
			} else if !reannouncePending {
				reannouncePending = true
				scheduleDelay = cooldown - now.Sub(lastHostSFUReport)
			}
		}
		hostSFUMu.Unlock()
		if reportNow {
			sigMu.Lock()
			sig := activeSig
			sigMu.Unlock()
			reportHostSFU(sig)
			return
		}
		if scheduleDelay > 0 {
			go func(wait time.Duration) {
				timer := time.NewTimer(wait)
				defer timer.Stop()
				select {
				case <-runCtx.Done():
					hostSFUMu.Lock()
					reannouncePending = false
					hostSFUMu.Unlock()
					return
				case <-timer.C:
				}
				hostSFUMu.Lock()
				reannouncePending = false
				closed := hostSFUClosed
				hostSFUMu.Unlock()
				if closed || runCtx.Err() != nil {
					return
				}
				sigMu.Lock()
				sig := activeSig
				sigMu.Unlock()
				reportHostSFU(sig)
			}(scheduleDelay)
		}
	}
	attachHostSFU := func(sfu *voice.HostSFU) bool {
		// Enforce strict member ACL immediately from startup before attaching.
		sfu.SetMemberState(map[uint64]net.IP{}, nil)

		hostSFUMu.Lock()
		if hostSFUClosed || hostSFU != nil {
			hostSFUMu.Unlock()
			_ = sfu.Close()
			return false
		}
		chanID := hostSFUChanID
		hasMembers := hasHostSFUMembers
		gen := hostSFUMemberGen
		members := append([]protocol.VoiceMember(nil), hostSFUMembers...)
		hostSFU = sfu
		hostSFUMu.Unlock()

		if chanID != 0 {
			sfu.SetChannelID(chanID)
		}
		if hasMembers {
			memberIPs := buildMemberIPs(members)
			mutedPeers := buildMutedPeers(members)
			hostSFUMu.Lock()
			if hostSFU == sfu && hostSFUMemberGen == gen {
				sfu.SetMemberState(memberIPs, mutedPeers)
			}
			hostSFUMu.Unlock()
		}
		engine.SetVoicePriorityPort(sfu.Port())
		log.Printf("[voice] host SFU listening on %s (VirtualUDP/InterceptTUN, P0 QoS)", sfu.Addr())
		a.emitLog("voice", "房间语音 SFU 已就绪 (%s, VirtualUDP/P0 QoS)", sfu.Addr())
		return true
	}
	ensureHostSFUState := func(sig *signaling.Client, forceReport bool) {
		if a.customTUN != nil || joined.AssignedIP == "" {
			return
		}
		if isLocalVoiceHub() {
			hostSFUMu.Lock()
			closed := hostSFUClosed
			existing := hostSFU
			hostSFUMu.Unlock()
			if closed {
				return
			}
			if existing != nil {
				if forceReport && sig != nil {
					reportHostSFU(sig)
				}
				return
			}
			// Bind HostSFU directly inside InterceptTUN (VirtualUDPConn):
			// 1. 0 ms ready with zero Windows WinTUN / macOS utun tentative-IP bind races;
			// 2. Completely immune to Windows Defender / third-party firewall blocking UDP 48100;
			// 3. 100% wire-compatible standard IPv4/UDP inside WireGuard with strict P0 QoS.
			vconn, vErr := engine.OpenVirtualUDP(voice.DefaultHostVoicePort)
			if vErr != nil {
				vconn, vErr = engine.OpenVirtualUDP(0)
			}
			if vErr != nil {
				log.Printf("[voice] host SFU virtual UDP open failed on %s: %v", joined.AssignedIP, vErr)
				a.emitLog("voice", "房间语音 SFU 初始化失败（%s: %v），房间语音将由 VPS 兜底", joined.AssignedIP, vErr)
				return
			}
			sfu, sfuErr := voice.NewHostSFUWithConn(vconn, 0)
			if sfuErr != nil {
				_ = vconn.Close()
				log.Printf("[voice] host SFU start failed on %s: %v", joined.AssignedIP, sfuErr)
				a.emitLog("voice", "房间语音 SFU 启动失败（%s: %v），房间语音将由 VPS 兜底", joined.AssignedIP, sfuErr)
				return
			}
			if attachHostSFU(sfu) && sig != nil {
				reportHostSFU(sig)
			}
			return
		}

		// Local node is no longer the Voice Hub: close any running local HostSFU cleanly
		// and clear cached member allowlist so a future re-promotion starts from fresh roster state.
		hostSFUMu.Lock()
		oldSFU := hostSFU
		hostSFU = nil
		hostSFUMembers = nil
		hasHostSFUMembers = false
		lastHostSFUReport = time.Time{}
		reannouncePending = false
		hostSFUMu.Unlock()
		if oldSFU != nil {
			_ = oldSFU.Close()
			log.Printf("[voice] local host SFU stopped after topology/hub migration")
			a.emitLog("voice", "本地语音转发 SFU 已关闭（转发中心已迁移）")
		}
	}
	defer func() {
		hostSFUMu.Lock()
		hostSFUClosed = true
		sfu := hostSFU
		hostSFU = nil
		hostSFUMu.Unlock()
		if sfu != nil {
			_ = sfu.Close()
		}
	}()

	ensureHostSFUState(nil, false)

	reconcileTopology := func(evt protocol.RoomTopologyUpdateEvent, force bool) {
		topoMu.Lock()
		if !force && evt.TopologyRev != 0 && topoRev != 0 && evt.TopologyRev <= topoRev {
			topoMu.Unlock()
			return
		}
		prevMode := topoMode
		prevHub := hubPeerID
		prevHubIP := hubIP
		prevVoiceHub := (prevMode == protocol.TopologyStar && prevHub != 0 && prevHub == joined.PeerID) ||
			((prevMode != protocol.TopologyStar || prevHub == 0) &&
				((ownerPeerID != 0 && ownerPeerID == joined.PeerID) || (ownerPeerID == 0 && localRole == protocol.RoleHost)))

		newMode := evt.Mode
		if newMode == "" {
			newMode = prevMode
		}
		if newMode == "" {
			newMode = protocol.TopologyStar
		}
		newOwner := evt.OwnerPeerID
		if newOwner == 0 {
			newOwner = ownerPeerID
		}
		newHub := evt.HubPeerID
		newHubIP := strings.TrimSpace(evt.HubIP)
		if newMode == protocol.TopologyMesh {
			newHub = 0
			newHubIP = ""
		} else if newHub == 0 {
			newHub = prevHub
			if newHubIP == "" {
				newHubIP = prevHubIP
			}
		}
		if newMode == protocol.TopologyStar && newHub != 0 && newHubIP == "" {
			if newHub == joined.PeerID {
				newHubIP = joined.AssignedIP
			} else {
				for _, p := range evt.Peers {
					if p.PeerID == newHub && p.VirtualIP != "" {
						newHubIP = p.VirtualIP
						break
					}
				}
			}
		}
		newRole := localRole
		if newOwner != 0 {
			if newOwner == joined.PeerID {
				newRole = protocol.RoleHost
			} else {
				newRole = protocol.RoleGuest
			}
		}

		topoMode = newMode
		if evt.TopologyRev > topoRev || force {
			topoRev = evt.TopologyRev
		}
		ownerPeerID = newOwner
		hubPeerID = newHub
		hubIP = newHubIP
		localRole = newRole
		topoMu.Unlock()

		if newMode == protocol.TopologyStar && newHub != 0 && newHubIP == "" {
			rosterMu.RLock()
			if rm, ok := rosterMap[newHub]; ok && rm.VirtualIP != "" {
				newHubIP = rm.VirtualIP
			}
			rosterMu.RUnlock()
			if newHubIP != "" {
				topoMu.Lock()
				if topoMode == protocol.TopologyStar && hubPeerID == newHub && hubIP == "" {
					hubIP = newHubIP
				}
				topoMu.Unlock()
			}
		}

		topologyChanged := (newMode != prevMode) || (newHub != prevHub) || (newHubIP != prevHubIP)
		newVoiceHub := isLocalVoiceHub()

		// Two-phase zero-restart hot-switch:
		// 1. Propagate updated topology to Transfer & Live Stream subsystems first so they
		//    immediately stop initiating new /32 shortcut probes for peers becoming main peers.
		tm.SetTopology(newMode, newOwner, newHub)
		streamMu.RLock()
		se := streamEng
		streamMu.RUnlock()
		if se != nil {
			se.SetTopology(newMode, newOwner, newHub)
		}
		// 2. Clear any conflicting /32 shortcuts before updating WireGuard routes.
		if topologyChanged {
			sm.ResetForTopologyChange()
		}
		// 3. Atomically flip InterceptTUN Star Hub L3 forwarding & trusted Hub IP.
		engine.SetHubMode(isLocalHub(), newHubIP)
		// 4. Differentially reconcile WireGuard peers (remove stale first, update surviving in-place).
		reconcilePeers(evt.Peers)
		// 5. Dynamically start/stop VirtualUDPConn HostSFU when Voice Hub changes.
		sigMu.Lock()
		sig := activeSig
		sigMu.Unlock()
		ensureHostSFUState(sig, newVoiceHub && !prevVoiceHub)

		log.Printf("[topology] reconciled rev=%d mode=%s owner=%d hub=%d hub_ip=%s peers=%d reason=%s",
			evt.TopologyRev, newMode, newOwner, newHub, newHubIP, len(evt.Peers), evt.Reason)
		if newMode == protocol.TopologyMesh {
			a.emitLog("topology", "房间拓扑已切换为全互联 Mesh（rev=%d，直连节点 %d 个）", evt.TopologyRev, len(evt.Peers))
		} else {
			a.emitLog("topology", "房间拓扑更新为星形 Star（rev=%d，中心 IP=%s）", evt.TopologyRev, fallbackDash(newHubIP))
		}

		if a.onTopologyChange != nil {
			evt.Mode = newMode
			evt.OwnerPeerID = newOwner
			evt.HubPeerID = newHub
			evt.HubIP = newHubIP
			a.onTopologyChange(evt)
		}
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
			// Defense-in-depth against stale PeerSync racing with a Star Hub switch:
			// in Star mode a spoke must only mount the active Hub as its main WireGuard peer.
			curMode, _, _, curHubID, _, _ := snapshotTopology()
			if curMode == protocol.TopologyStar && curHubID != 0 && joined.PeerID != curHubID && evt.Peer.PeerID != curHubID {
				log.Printf("[agent] ignoring stale star peer_sync peer_id=%d (active hub=%d)", evt.Peer.PeerID, curHubID)
				return
			}
			syncPeer(evt.Peer, false)
			log.Printf("[agent] peer synced peer_id=%d ip=%s name=%s candidates=%v",
				evt.Peer.PeerID, evt.Peer.VirtualIP, evt.Peer.PlayerName, evt.Peer.Candidates)
			a.emitLog("peer", "节点 %s (%s) 候选端点：%s",
				fallbackDash(evt.Peer.PlayerName), evt.Peer.VirtualIP, formatCandidatesLog(evt.Peer.Candidates))
		},
		OnPunchStart: func(evt protocol.PunchStartEvent) {
			peersMu.Lock()
			_, isMainPeer := activePeers[evt.TargetID]
			if isMainPeer {
				punchStarted[evt.TargetID] = true
			}
			peersMu.Unlock()
			if !isMainPeer {
				// Route Guest<->Guest shortcut punch plans through shortcut.Manager so noRelay guardrail holds.
				sm.HandlePunchStart(evt)
				return
			}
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
			updateRosterMap(evt.Members)
			// Keep /32 shortcuts alive across transient reconnect-grace Online:false blips
			// so Guests do not enter an asymmetric WireGuard reverse-path blackhole;
			// permanent departures remove the peer from evt.Members (and fire OnPeerLeft).
			present := make(map[uint64]bool, len(evt.Members))
			for _, m := range evt.Members {
				present[m.PeerID] = true
			}
			sm.PruneMissingPeers(present)
			if a.onRosterChange != nil {
				a.onRosterChange(evt.Members)
			}
		},
		OnRoomTopologyUpdate: func(evt protocol.RoomTopologyUpdateEvent) {
			reconcileTopology(evt, false)
		},
		OnRoomKicked: func(evt protocol.RoomKickedEvent) {
			log.Printf("[agent] kicked from room %s by %s (reason=%q), shutting down tunnel", evt.RoomCode, evt.ByName, evt.Reason)
			a.emitLog("room", "已被房主 %s 移出房间", fallbackDash(evt.ByName))
			if a.onRoomKicked != nil {
				a.onRoomKicked(evt)
			}
			cancelRun()
		},
		OnRoomModerationUpdate: func(evt protocol.RoomModerationUpdate) {
			if evt.Locked {
				a.emitLog("room", "房主已锁定房间（仅允许断线重连成员恢复）")
			} else {
				a.emitLog("room", "房主已解锁房间（允许新成员加入）")
			}
			if a.onRoomModeration != nil {
				a.onRoomModeration(evt)
			}
		},
		OnPeerLeft: func(evt protocol.PeerLeftEvent) {
			if evt.RoomClosed {
				log.Printf("[agent] host closed room %s, shutting down tunnel", evt.RoomCode)
				if a.onRoomClosed != nil {
					a.onRoomClosed(evt.RoomCode)
				}
				cancelRun()
				return
			}
			sm.Teardown(evt.PeerID)
			peersMu.Lock()
			delete(activePeers, evt.PeerID)
			peersMu.Unlock()
			if err := engine.RemovePeer(evt.WGPubKey); err != nil {
				log.Printf("[agent] failed to remove peer %d: %v", evt.PeerID, err)
			}
			bind.RemovePeer(evt.PeerID)
			log.Printf("[agent] peer left peer_id=%d ip=%s", evt.PeerID, evt.VirtualIP)
		},
		OnShortcutSync: func(evt protocol.ShortcutSyncEvent) {
			peersMu.Lock()
			_, isMainPeer := activePeers[evt.Peer.PeerID]
			peersMu.Unlock()
			curMode, _, _, curHubID, _, curRole := snapshotTopology()
			if isMainPeer || curMode == protocol.TopologyMesh ||
				(curHubID != 0 && (joined.PeerID == curHubID || evt.Peer.PeerID == curHubID)) ||
				(curHubID == 0 && (evt.Peer.Role == protocol.RoleHost || curRole == protocol.RoleHost)) {
				return
			}
			sm.HandleShortcutSync(evt)
		},
		OnShortcutTeardown: func(evt protocol.ShortcutTeardown) {
			target := evt.FromPeerID
			if target == 0 {
				target = evt.TargetPeerID
			}
			peersMu.Lock()
			_, isMainPeer := activePeers[target]
			peersMu.Unlock()
			if isMainPeer {
				return
			}
			sm.HandleTeardown(evt)
		},
		OnTransferOffer: func(evt protocol.TransferOffer) {
			tm.HandleOffer(evt)
		},
		OnTransferAccept: func(evt protocol.TransferAccept) {
			tm.HandleAccept(evt)
		},
		OnTransferReject: func(evt protocol.TransferReject) {
			tm.HandleReject(evt)
		},
		OnTransferReady: func(evt protocol.TransferReady) {
			tm.HandleReady(evt)
		},
		OnTransferCancel: func(evt protocol.TransferCancel) {
			tm.HandleCancel(evt)
		},
		OnTransferDone: func(evt protocol.TransferDone) {
			tm.HandleTransferDone(evt)
		},
		OnShelfSync: func(evt protocol.ShelfSyncEvent) {
			tm.HandleShelfSync(evt)
		},
		OnShelfPullRequest: func(evt protocol.ShelfPullRequest) {
			tm.HandleShelfPullRequest(evt)
		},
		OnShelfPullGrant: func(evt protocol.ShelfPullGrant) {
			tm.HandleShelfPullGrant(evt)
		},
		OnShelfPullDeny: func(evt protocol.ShelfPullDeny) {
			tm.HandleShelfPullDeny(evt)
		},
		OnVoiceJoined: func(evt protocol.VoiceJoinedResponse) {
			if evt.ChannelID == joined.RoomCode {
				if evt.Route.HostVoicePort > 0 {
					engine.SetVoicePriorityPort(evt.Route.HostVoicePort)
				}
				setHostSFUChannelID(evt.Route.VPSChannelID)
				updateHostSFUMembers(evt.Members)
				maybeReannounceHostSFU(evt.Route)
			}
			if a.onVoiceJoined != nil {
				a.onVoiceJoined(evt)
			}
		},
		OnVoiceRoster: func(evt protocol.VoiceRosterEvent) {
			if evt.ChannelID == joined.RoomCode {
				updateHostSFUMembers(evt.Members)
			}
			if a.onVoiceRoster != nil {
				a.onVoiceRoster(evt)
			}
		},
		OnVoiceRouteUpdate: func(evt protocol.VoiceRouteUpdate) {
			if evt.ChannelID == joined.RoomCode {
				if evt.HostVoicePort > 0 {
					engine.SetVoicePriorityPort(evt.HostVoicePort)
				}
				setHostSFUChannelID(evt.VPSChannelID)
				maybeReannounceHostSFU(evt)
			}
			if a.onVoiceRoute != nil {
				a.onVoiceRoute(evt)
			}
		},
		OnVoiceKeyDistribute: func(evt protocol.VoiceKeyDistribute) {
			if a.onVoiceKey != nil {
				a.onVoiceKey(evt)
			}
		},
		OnStreamSync: func(evt protocol.StreamSyncEvent) {
			streamMu.RLock()
			se := streamEng
			streamMu.RUnlock()
			if se != nil {
				se.ApplyStreamSync(evt)
			}
		},
		OnStreamTopology: func(evt protocol.StreamTopologyEvent) {
			streamMu.RLock()
			se := streamEng
			streamMu.RUnlock()
			if se != nil {
				se.ApplyTopology(evt)
			}
		},
		OnError: func(ep protocol.ErrorPayload) {
			log.Printf("[agent] server error (%s): %s", ep.Code, ep.Message)
			if a.onSignalingError != nil {
				a.onSignalingError(ep)
			}
		},
	}

	for {
		sigMu.Lock()
		activeSig = sigClient
		sigMu.Unlock()
		reportHostSFU(sigClient)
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
				if targets.RelayAddr != "" {
					probeTarget = targets.RelayAddr
				} else if probeTarget == "" {
					refreshMu.Lock()
					probeTarget = currentRelayTarget
					refreshMu.Unlock()
				}
				if targets.Echo2Addr != "" {
					echo2Target = targets.Echo2Addr
				}
				reprobe = bind.ProbeEndpointsWithEcho2(runCtx, probeTarget, echo2Target)
				if reprobe.Endpoints.V4 != "" || reprobe.Endpoints.V6 != "" || reprobe.Endpoints.LAN != "" {
					endpoints = reprobe.Endpoints
				}
				refreshMu.Lock()
				pm := activePortMapping
				refreshMu.Unlock()
				if pm != nil {
					applyVerifiedPortMapping(pm, &endpoints)
				}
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
			sigMu.Lock()
			activeSig = sigClient
			sigMu.Unlock()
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

			if len(rejoined.Members) > 0 {
				updateRosterMap(rejoined.Members)
				present := make(map[uint64]bool, len(rejoined.Members))
				for _, m := range rejoined.Members {
					present[m.PeerID] = true
				}
				sm.PruneMissingPeers(present)
			}
			reconcileTopology(protocol.RoomTopologyUpdateEvent{
				RoomCode:    rejoined.RoomCode,
				TopologyRev: rejoined.TopologyRev,
				Mode:        rejoined.Topology,
				OwnerPeerID: rejoined.OwnerPeerID,
				HubPeerID:   rejoined.HubPeerID,
				HubIP:       rejoined.HubIP,
				Reason:      "reconnected",
				Peers:       rejoined.Peers,
			}, true)
			if a.onRoomModeration != nil {
				a.onRoomModeration(protocol.RoomModerationUpdate{
					RoomCode: rejoined.RoomCode,
					Locked:   rejoined.Locked,
					Reason:   "reconnected",
				})
			}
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
	case "unauthorized", "invalid_password", "room_not_found", "invalid_resume_token", "room_full", "room_locked", "upgrade_required":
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

func applyPeer(
	engine tunnel.Engine,
	mode protocol.TopologyMode,
	hubPeerID uint64,
	localPeerID uint64,
	localRole protocol.Role,
	subnetCIDR string,
	p protocol.PeerInfo,
) error {
	// Always derive AllowedIPs from the local node's current topology state rather than
	// blindly trusting p.AllowedIPs, so a delayed PeerSync from a previous topology revision
	// can never overwrite a Star Hub's /24 route with /32 (or vice versa in Mesh).
	allowed := []string{p.VirtualIP + "/32"}
	if mode != protocol.TopologyMesh {
		isSpokeToHub := (hubPeerID != 0 && localPeerID != hubPeerID && p.PeerID == hubPeerID) ||
			(hubPeerID == 0 && localRole == protocol.RoleGuest && p.Role == protocol.RoleHost)
		if isSpokeToHub && subnetCIDR != "" {
			allowed = []string{subnetCIDR}
		}
	}

	keepalive := 0
	if mode == protocol.TopologyMesh {
		// Deterministic initiator tie-breaker avoids simultaneous WireGuard handshake
		// collisions (which stall for RekeyTimeout ~5.3s) when switching rooms to Mesh.
		if localPeerID < p.PeerID {
			keepalive = 15
		}
	} else {
		for _, cidr := range allowed {
			if !strings.HasSuffix(strings.TrimSpace(cidr), "/32") {
				keepalive = 15
				break
			}
		}
		if keepalive == 0 {
			isSpokeToHub := (hubPeerID != 0 && localPeerID != hubPeerID && p.PeerID == hubPeerID) ||
				(hubPeerID == 0 && localRole == protocol.RoleGuest && p.Role == protocol.RoleHost)
			if isSpokeToHub {
				keepalive = 15
			}
		}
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

// applyVerifiedPortMapping upgrades endpoints.V4 to NATPublic using a router UPnP/NAT-PMP
// port mapping only when the router's external IP is genuinely public and does not conflict
// with the Echo-observed public IPv4 (protecting against CGNAT and double-NAT false positives).
func applyVerifiedPortMapping(m *netstack.PortMapping, eps *protocol.Endpoints) bool {
	if m == nil || eps == nil || m.ExternalPort == 0 || !netstack.IsPublicIPv4(m.ExternalIP) {
		return false
	}
	if eps.V4 != "" {
		obs, err := netstack.ParseUDPAddr(eps.V4)
		if err != nil || obs.IP == nil || !obs.IP.Equal(m.ExternalIP) {
			return false
		}
	}
	eps.V4 = m.ExternalAddr()
	eps.NATType = protocol.NATPublic
	eps.PortStride = 0
	return true
}

func portMappingRenewInterval(leaseSeconds uint32) time.Duration {
	if leaseSeconds == 0 {
		return 0
	}
	interval := time.Duration(leaseSeconds/2) * time.Second
	if interval < 15*time.Second {
		interval = 15 * time.Second
	}
	if interval > 25*time.Minute {
		interval = 25 * time.Minute
	}
	return interval
}

func renewPortMappingLoop(ctx context.Context, m *netstack.PortMapping) {
	if m == nil {
		return
	}
	interval := portMappingRenewInterval(m.LeaseSeconds)
	if interval <= 0 {
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			rCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			if err := m.Renew(rCtx); err != nil {
				log.Printf("[portmap] %s lease renewal failed: %v", m.Protocol, err)
			}
			cancel()
		}
	}
}
