package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/ljyloi/lanparty/internal/server"
	"github.com/ljyloi/lanparty/internal/version"
)

func main() {
	cfg := server.DefaultConfig()
	var (
		showVersion     bool
		eventTokensFile string
	)
	flag.StringVar(&cfg.HTTPAddr, "http", cfg.HTTPAddr, "HTTP/WebSocket signaling listen address")
	flag.StringVar(&cfg.TLSCertFile, "tls-cert", "", "PEM certificate chain for HTTPS and WSS")
	flag.StringVar(&cfg.TLSKeyFile, "tls-key", "", "PEM private key for HTTPS and WSS")
	flag.StringVar(&cfg.UDPAddr, "udp", cfg.UDPAddr, "UDP relay and echo listen address")
	flag.StringVar(&cfg.UDPAddr2, "udp-echo2", "", "Secondary UDP echo listen address for NAT type detection (default: primary port + 1; 'off' disables)")
	flag.StringVar(&cfg.PublicRelay, "public-relay", "", "Public host:port advertised to clients for UDP relay")
	flag.StringVar(&cfg.PublicEcho2, "public-echo2", "", "Public host:port advertised for secondary UDP echo (optional)")
	flag.StringVar(&cfg.GroupSecret, "secret", os.Getenv("LANPARTY_SECRET"), "Shared group secret (optional)")
	flag.IntVar(&cfg.MaxPlayers, "max-players", cfg.MaxPlayers, "Maximum players per room")
	flag.DurationVar(&cfg.ReconnectGrace, "reconnect-grace", cfg.ReconnectGrace, "Grace period to retain disconnected members and host rooms before teardown")
	flag.IntVar(&cfg.RelayMaxPPS, "relay-max-pps", cfg.RelayMaxPPS, "Per-peer UDP relay packet rate limit (packets/sec, 0 to disable)")
	flag.IntVar(&cfg.RelayMaxBytesPerSec, "relay-max-bytes-per-sec", cfg.RelayMaxBytesPerSec, "Per-peer UDP relay bandwidth limit (bytes/sec, 0 to disable)")
	flag.IntVar(&cfg.VoiceMaxPPS, "voice-max-pps", cfg.VoiceMaxPPS, "Per-peer VPS voice SFU packet rate limit (packets/sec, 0 to disable)")
	flag.IntVar(&cfg.VoiceMaxBytesPerSec, "voice-max-bytes-per-sec", cfg.VoiceMaxBytesPerSec, "Per-peer VPS voice SFU bandwidth limit (bytes/sec, 0 to disable)")
	flag.IntVar(&cfg.VoiceMaxMembers, "voice-max-members", cfg.VoiceMaxMembers, "Maximum members per voice channel")
	flag.StringVar(&eventTokensFile, "event-tokens-file", "", "Path to JSON file containing scoped Event Bus bot/app tokens")
	flag.BoolVar(&cfg.DisableLobbyEventPublish, "disable-lobby-event-publish", false, "Disallow room/signaling clients from publishing lobby-scoped events")
	flag.BoolVar(&showVersion, "version", false, "Print build version and exit")
	flag.Parse()

	if showVersion {
		fmt.Printf("lanparty-server %s\n", version.String())
		return
	}

	if eventTokensFile != "" {
		tokens, err := server.LoadEventTokensFile(eventTokensFile)
		if err != nil {
			log.Fatalf("load -event-tokens-file: %v", err)
		}
		cfg.EventTokens = tokens
	}

	log.Printf("lanparty-server %s starting", version.String())
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	srv := server.New(cfg)
	if err := srv.Run(ctx); err != nil {
		log.Fatalf("server exited with error: %v", err)
	}
	log.Println("server stopped cleanly")
}
