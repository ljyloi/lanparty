package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/ljyloi/lanparty/internal/agent"
	"github.com/ljyloi/lanparty/internal/agent/tunnel"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

func main() {
	cfg := agent.DefaultConfig()
	var role string
	var gamePort uint
	var memPing bool

	flag.StringVar(&cfg.ServerURL, "server", cfg.ServerURL, "Signaling WebSocket URL")
	flag.StringVar(&cfg.RelayAddr, "relay", "", "Override UDP relay address (optional)")
	flag.StringVar(&cfg.GroupSecret, "secret", os.Getenv("LANPARTY_SECRET"), "Shared group secret")
	flag.StringVar(&cfg.RoomCode, "room", "", "Room code to create or join")
	flag.StringVar(&cfg.RoomPass, "password", "", "Optional room password")
	flag.StringVar(&role, "role", string(protocol.RoleGuest), "Participant role: host or guest")
	flag.StringVar(&cfg.PlayerName, "name", "Player", "Display name in lobby")
	flag.StringVar(&cfg.Game, "game", "", "Game title (host only, e.g. Civilization VI)")
	flag.StringVar(&cfg.Title, "title", "", "Room title (host only)")
	flag.UintVar(&gamePort, "game-port", 0, "Game LAN port (host only)")
	flag.StringVar(&cfg.AdapterName, "adapter", cfg.AdapterName, "Virtual TUN adapter name")
	flag.BoolVar(&cfg.DisableDirect, "relay-only", false, "Disable P2P direct hole punching and force VPS relay")
	flag.BoolVar(&memPing, "mem-ping", false, "Run with in-memory TUN that auto-replies to ICMP pings (for single-host testing)")
	flag.Parse()

	cfg.Role = protocol.Role(role)
	cfg.GamePort = uint16(gamePort)

	if cfg.RoomCode == "" {
		flag.Usage()
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var opts []agent.Option
	if memPing {
		memTUN := tunnel.NewMemoryTUN("mem-ping", cfg.MTU)
		defer memTUN.Close()
		opts = append(opts, agent.WithCustomTUN(memTUN))

		go func() {
			for {
				pkt, err := memTUN.ReadInbound(ctx)
				if err != nil {
					return
				}
				if reply, ok := tunnel.BuildICMPEchoReply(pkt); ok {
					_ = memTUN.InjectOutbound(reply)
				}
			}
		}()
		log.Println("[agent] running in -mem-ping debug mode (in-memory TUN + ICMP Echo responder)")
	}

	a := agent.New(cfg, opts...)
	if err := a.Run(ctx); err != nil {
		log.Fatalf("agent exited with error: %v", err)
	}
	log.Println("agent stopped cleanly")
}
