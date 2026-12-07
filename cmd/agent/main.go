package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/ljyloi/lanparty/internal/agent"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

func main() {
	cfg := agent.DefaultConfig()
	var role string
	var gamePort uint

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
	flag.Parse()

	cfg.Role = protocol.Role(role)
	cfg.GamePort = uint16(gamePort)

	if cfg.RoomCode == "" {
		flag.Usage()
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	a := agent.New(cfg)
	if err := a.Run(ctx); err != nil {
		log.Fatalf("agent exited with error: %v", err)
	}
	log.Println("agent stopped cleanly")
}
