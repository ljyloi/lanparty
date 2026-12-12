package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"
	"unicode"

	"github.com/ljyloi/lanparty/internal/agent"
	"github.com/ljyloi/lanparty/internal/agent/netstack"
	"github.com/ljyloi/lanparty/internal/agent/signaling"
	"github.com/ljyloi/lanparty/internal/agent/tunnel"
	"github.com/ljyloi/lanparty/internal/version"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

func main() {
	cfg := agent.DefaultConfig()
	var role string
	var gamePort uint
	var memPing bool
	var listRooms bool
	var netCheck bool
	var showVersion bool
	var inviteCode string

	flag.StringVar(&cfg.ServerURL, "server", cfg.ServerURL, "Signaling WebSocket URL")
	flag.StringVar(&cfg.RelayAddr, "relay", "", "Override UDP relay address (optional)")
	flag.StringVar(&cfg.GroupSecret, "secret", os.Getenv("LANPARTY_SECRET"), "Shared group secret")
	flag.StringVar(&cfg.RoomCode, "room", "", "Room code to create or join")
	flag.StringVar(&cfg.RoomPass, "password", "", "Optional room password")
	flag.StringVar(&inviteCode, "invite", "", "One-click room invite code (LP1-...)")
	flag.StringVar(&role, "role", string(protocol.RoleGuest), "Participant role: host or guest")
	flag.StringVar(&cfg.PlayerName, "name", "Player", "Display name in lobby")
	flag.StringVar(&cfg.Game, "game", "", "Game title (host only, e.g. Civilization VI)")
	flag.StringVar(&cfg.Title, "title", "", "Room title (host only)")
	flag.UintVar(&gamePort, "game-port", 0, "Game LAN port (host only)")
	flag.StringVar(&cfg.AdapterName, "adapter", cfg.AdapterName, "Virtual TUN adapter name")
	flag.BoolVar(&cfg.DisableDirect, "relay-only", false, "Disable P2P direct hole punching and force VPS relay")
	flag.BoolVar(&memPing, "mem-ping", false, "Run with in-memory TUN that auto-replies to ICMP pings (for single-host testing)")
	flag.BoolVar(&listRooms, "list", false, "List rooms in the server lobby and exit")
	flag.BoolVar(&netCheck, "net-check", false, "Check IPv4 and IPv6 UDP connectivity to the relay and exit")
	flag.BoolVar(&showVersion, "version", false, "Print build version and exit")
	flag.Parse()

	if showVersion {
		fmt.Printf("lanparty-agent %s\n", version.String())
		return
	}

	if strings.TrimSpace(inviteCode) != "" {
		inv, err := protocol.DecodeInvite(inviteCode)
		if err != nil {
			log.Fatalf("invalid -invite code: %v", err)
		}
		cfg.ServerURL = inv.ServerURL
		cfg.RoomCode = inv.RoomCode
		if inv.GroupSecret != "" {
			cfg.GroupSecret = inv.GroupSecret
		}
		if inv.RoomPass != "" {
			cfg.RoomPass = inv.RoomPass
		}
		if inv.RelayAddr != "" {
			cfg.RelayAddr = inv.RelayAddr
		}
		if inv.Game != "" && cfg.Game == "" {
			cfg.Game = inv.Game
		}
		if inv.Title != "" && cfg.Title == "" {
			cfg.Title = inv.Title
		}
		if inv.GamePort != 0 && gamePort == 0 {
			gamePort = uint(inv.GamePort)
		}
	}

	if netCheck {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		report, err := agent.CheckNetwork(ctx, cfg)
		if err != nil {
			log.Fatalf("network check failed: %v", err)
		}
		if err := writeNetworkReport(os.Stdout, report); err != nil {
			log.Fatalf("write network report: %v", err)
		}
		return
	}

	if listRooms {
		if err := printRoomList(cfg.ServerURL, cfg.GroupSecret); err != nil {
			log.Fatalf("list rooms failed: %v", err)
		}
		return
	}

	if gamePort > 65535 {
		log.Fatalf("invalid -game-port %d: must be between 0 and 65535", gamePort)
	}
	cfg.Role = protocol.Role(role)
	cfg.GamePort = uint16(gamePort)

	if cfg.RoomCode == "" {
		flag.Usage()
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var opts []agent.Option
	if cfg.Role == protocol.RoleHost {
		opts = append(opts, agent.WithOnReady(func(_ protocol.RoomJoinedResponse) {
			if code, err := protocol.EncodeInvite(protocol.InvitePayload{
				ServerURL:   cfg.ServerURL,
				GroupSecret: cfg.GroupSecret,
				RoomCode:    cfg.RoomCode,
				RoomPass:    cfg.RoomPass,
				RelayAddr:   cfg.RelayAddr,
				Game:        cfg.Game,
				Title:       cfg.Title,
				GamePort:    cfg.GamePort,
			}); err == nil {
				log.Printf("[invite] share with friends: %s", code)
			}
		}))
	}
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

func printRoomList(serverURL, groupSecret string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	client, err := signaling.Dial(ctx, serverURL)
	if err != nil {
		return err
	}
	defer client.Close()

	rooms, err := client.ListRooms(ctx, groupSecret)
	if err != nil {
		return err
	}
	return writeRoomList(os.Stdout, rooms)
}

func writeRoomList(out io.Writer, rooms []protocol.RoomSummary) error {
	if len(rooms) == 0 {
		_, err := fmt.Fprintln(out, "No rooms in the lobby.")
		return err
	}

	w := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "ROOM\tGAME\tTITLE\tHOST\tPLAYERS\tPORT\tPASSWORD")
	for _, room := range rooms {
		port := "-"
		if room.GamePort != 0 {
			port = strconv.Itoa(int(room.GamePort))
		}
		password := "no"
		if room.HasPassword {
			password = "yes"
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%d/%d\t%s\t%s\n",
			terminalField(room.RoomCode), terminalField(room.Game), terminalField(room.Title), terminalField(room.HostName),
			room.PlayerCount, room.MaxPlayers, port, password)
	}
	return w.Flush()
}

// terminalField keeps host-provided text from inserting terminal controls or table delimiters.
func terminalField(value string) string {
	return strings.Map(func(r rune) rune {
		if !unicode.IsGraphic(r) {
			return ' '
		}
		return r
	}, value)
}

func writeNetworkReport(out io.Writer, report agent.NetworkReport) error {
	w := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintf(w, "UDP relay: %s\n", terminalField(report.Relay))
	if report.IPv4NATType != protocol.NATUnknown {
		fmt.Fprintf(w, "IPv4 NAT:  %s\n", terminalField(netstack.NATTypeLabel(report.IPv4NATType, report.IPv4PortStride)))
	}
	if report.ProxyTUNDetected {
		status := "direct bypass unavailable"
		if report.ProxyTUNBypassed {
			status = fmt.Sprintf("auto-bypassed via physical NIC (v4=%s, v6=%s)", terminalField(report.PhysicalV4If), terminalField(report.PhysicalV6If))
		}
		fmt.Fprintf(w, "Proxy TUN: %s (%s)\n", terminalField(report.ProxyTUNName), status)
	}
	fmt.Fprintln(w)
	fmt.Fprintln(w, "PATH\tRTT\tLOCAL ENDPOINT\tOBSERVED ENDPOINT\tRESULT")
	writeMeasurement(w, "IPv4", report.IPv4)
	writeMeasurement(w, "IPv6", report.IPv6)
	if report.IPv6.Err != nil && report.LocalGlobalIPv6 != "" {
		fmt.Fprintf(w, "\nLocal IPv6: %s (relay has no IPv6; direct 4-over-6 P2P will still be attempted with dual-stack peers)\n",
			terminalField(report.LocalGlobalIPv6))
	}
	fmt.Fprintln(w)
	switch {
	case report.IPv6.Observed.Addr().Is6():
		fmt.Fprintln(w, "Host preference: IPv6 UDP available.")
	case report.IPv4.Observed.Addr().Is4():
		switch report.IPv4NATType {
		case protocol.NATPublic:
			fmt.Fprintln(w, "Host preference: Direct Public IPv4 (no NAT) available (ideal host candidate).")
		case protocol.NATCone:
			fmt.Fprintln(w, "Host preference: IPv4 Cone NAT available (good host candidate).")
		case protocol.NATSymmetricSeq:
			fmt.Fprintf(w, "Host preference: IPv4 Symmetric NAT (stride %+d); prefers IPv6/Public/Cone host, or uses predicted/anti-diagonal punching.\n", report.IPv4PortStride)
		case protocol.NATSymmetricRand:
			fmt.Fprintln(w, "Host preference: IPv4 Symmetric NAT (random ports); prefers IPv6/Public/Cone host (supports Birthday Paradox vs Cone).")
		default:
			fmt.Fprintln(w, "Host preference: IPv4 UDP available.")
		}
	case report.IPv6.Observed.IsValid():
		fmt.Fprintln(w, "Host preference: IPv6 UDP available via translation to IPv4.")
	case report.IPv4.Observed.IsValid():
		fmt.Fprintln(w, "Host preference: IPv4 UDP available via translation to IPv6.")
	default:
		fmt.Fprintln(w, "Host preference: no UDP echo received from this relay.")
	}
	return w.Flush()
}

func writeMeasurement(w io.Writer, family string, m netstack.UDPMeasurement) {
	local := "-"
	if m.Local.IsValid() {
		local = m.Local.String()
	}
	if m.Err != nil {
		fmt.Fprintf(w, "%s\t-\t%s\t-\t%s\n", family, local, terminalField(m.Err.Error()))
		return
	}

	result := "reachable"
	if m.Local.Addr().Is6() && m.Observed.Addr().Is4() {
		result = "reachable, translated to IPv4"
	} else if m.Local.Addr().Is4() && m.Observed.Addr().Is6() {
		result = "reachable, translated to IPv6"
	} else if m.Local != m.Observed {
		result = "reachable, endpoint differs"
	}
	fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\n", family, m.RTT.Round(time.Microsecond), local, m.Observed, result)
}
