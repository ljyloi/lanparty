package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/ljyloi/lanparty/internal/server"
)

func main() {
	cfg := server.DefaultConfig()
	flag.StringVar(&cfg.HTTPAddr, "http", cfg.HTTPAddr, "HTTP/WebSocket signaling listen address")
	flag.StringVar(&cfg.TLSCertFile, "tls-cert", "", "PEM certificate chain for HTTPS and WSS")
	flag.StringVar(&cfg.TLSKeyFile, "tls-key", "", "PEM private key for HTTPS and WSS")
	flag.StringVar(&cfg.UDPAddr, "udp", cfg.UDPAddr, "UDP relay and echo listen address")
	flag.StringVar(&cfg.PublicRelay, "public-relay", "", "Public host:port advertised to clients for UDP relay")
	flag.StringVar(&cfg.GroupSecret, "secret", os.Getenv("LANPARTY_SECRET"), "Shared group secret (optional)")
	flag.IntVar(&cfg.MaxPlayers, "max-players", cfg.MaxPlayers, "Maximum players per room")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	srv := server.New(cfg)
	if err := srv.Run(ctx); err != nil {
		log.Fatalf("server exited with error: %v", err)
	}
	log.Println("server stopped cleanly")
}
