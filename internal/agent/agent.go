package agent

import (
	"context"
	"fmt"
	"log"
	"net"

	"github.com/ljyloi/lanparty/internal/agent/netstack"
	"github.com/ljyloi/lanparty/internal/agent/signaling"
	"github.com/ljyloi/lanparty/internal/agent/tunnel"
	"github.com/ljyloi/lanparty/pkg/protocol"
	"golang.zx2c4.com/wireguard/tun"
)

// Agent coordinates signaling, dual-stack UDP transport, path selection,
// and the local user-space WireGuard tunnel.
type Agent struct {
	cfg       Config
	customTUN tun.Device
	onReady   func(resp protocol.RoomJoinedResponse)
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

// New creates a new client Agent instance.
func New(cfg Config, opts ...Option) *Agent {
	a := &Agent{cfg: cfg}
	for _, opt := range opts {
		opt(a)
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

	bind := netstack.NewRelayBind(mux)

	sigClient, err := signaling.Dial(ctx, a.cfg.ServerURL)
	if err != nil {
		return err
	}
	defer sigClient.Close()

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
		Endpoints: protocol.Endpoints{
			LAN: localAddrString(mux.V4LocalAddr()),
		},
	}

	joined, err := sigClient.JoinRoom(ctx, joinReq)
	if err != nil {
		return fmt.Errorf("join room %q: %w", a.cfg.RoomCode, err)
	}

	relayTarget := joined.RelayAddr
	if a.cfg.RelayAddr != "" {
		relayTarget = a.cfg.RelayAddr
	}
	relayUDPAddr, err := net.ResolveUDPAddr("udp", relayTarget)
	if err != nil {
		return fmt.Errorf("resolve relay addr %q: %w", relayTarget, err)
	}

	if err := bind.SetRelay(relayUDPAddr, joined.RelayToken); err != nil {
		return fmt.Errorf("register relay session: %w", err)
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

	// Apply initial peers (for Guest, this is the Host hub with AllowedIPs = 10.10.0.0/24).
	for _, p := range joined.Peers {
		if err := applyPeer(engine, joined.Role, joined.SubnetCIDR, p); err != nil {
			log.Printf("[agent] failed to apply initial peer %d: %v", p.PeerID, err)
		}
	}

	log.Printf("[agent] ready room=%s role=%s ip=%s peer_id=%d relay=%s",
		joined.RoomCode, joined.Role, joined.AssignedIP, joined.PeerID, relayTarget)

	if a.onReady != nil {
		a.onReady(joined)
	}

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	return sigClient.RunLoop(runCtx, signaling.EventHandlers{
		OnPeerSync: func(evt protocol.PeerSyncEvent) {
			if err := applyPeer(engine, joined.Role, joined.SubnetCIDR, evt.Peer); err != nil {
				log.Printf("[agent] failed to sync peer %d: %v", evt.Peer.PeerID, err)
				return
			}
			log.Printf("[agent] peer synced peer_id=%d ip=%s name=%s",
				evt.Peer.PeerID, evt.Peer.VirtualIP, evt.Peer.PlayerName)
		},
		OnPeerLeft: func(evt protocol.PeerLeftEvent) {
			if evt.RoomClosed {
				log.Printf("[agent] host closed room %s, shutting down tunnel", evt.RoomCode)
				cancelRun()
				return
			}
			if err := engine.RemovePeer(evt.WGPubKey); err != nil {
				log.Printf("[agent] failed to remove peer %d: %v", evt.PeerID, err)
				return
			}
			log.Printf("[agent] peer left peer_id=%d ip=%s", evt.PeerID, evt.VirtualIP)
		},
		OnError: func(ep protocol.ErrorPayload) {
			log.Printf("[agent] server error (%s): %s", ep.Code, ep.Message)
		},
	})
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
		PublicKeyBase64:     p.WGPubKey,
		Endpoint:            netstack.FormatPeerEndpoint(p.PeerID),
		AllowedIPs:          allowed,
		PersistentKeepalive: keepalive,
	})
}

func localAddrString(addr *net.UDPAddr) string {
	if addr == nil {
		return ""
	}
	return addr.String()
}
