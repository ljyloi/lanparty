package agent

import (
	"context"
	"fmt"
	"log"
	"net"

	"github.com/ljyloi/lanparty/internal/agent/netstack"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

// Agent coordinates signaling, dual-stack UDP transport, path selection,
// and the local user-space WireGuard tunnel.
type Agent struct {
	cfg Config
	mux *netstack.DualStackMux
}

// New creates a new client Agent instance.
func New(cfg Config) *Agent {
	return &Agent{cfg: cfg}
}

// Run starts the client agent lifecycle until ctx is canceled.
func (a *Agent) Run(ctx context.Context) error {
	if a.cfg.RoomCode == "" {
		return fmt.Errorf("room code is required")
	}

	mux, err := netstack.ListenDualStack("0.0.0.0:0", "[::]:0")
	if err != nil {
		return fmt.Errorf("init dual-stack socket: %w", err)
	}
	a.mux = mux
	defer mux.Close()

	log.Printf("[agent] starting role=%s room=%s server=%s v4=%v v6=%v",
		a.cfg.Role, a.cfg.RoomCode, a.cfg.ServerURL, mux.V4LocalAddr(), mux.V6LocalAddr())

	mux.RunDispatch(ctx, func(kind protocol.PacketKind, srcAddr *net.UDPAddr, _ []byte) {
		log.Printf("[agent/mux] recv kind=%d from=%s", kind, srcAddr)
	})

	// TODO(Phase 1):
	// 1. Discover public IPv4 / IPv6 endpoints via server UDP EchoReq.
	// 2. Connect to signaling WebSocket and send join_room.
	// 3. Spin up user-space wireguard-go + Wintun adapter with assigned IP & MTU 1280.
	// 4. Bring up relay path immediately, then run Happy Eyeballs direct hole-punching in Phase 2.
	<-ctx.Done()
	return nil
}
