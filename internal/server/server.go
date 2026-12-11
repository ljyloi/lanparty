package server

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

// Server composes the HTTP/WebSocket control plane, in-memory Lobby, and UDP RelayServer.
type Server struct {
	cfg       Config
	startedAt time.Time
	lobby     *Lobby
	relay     *RelayServer
	echo2     *RelayServer // optional secondary UDP Echo port for dual-port symmetric NAT detection
	hub       *signalingHub
}

// New creates a configured Server instance.
func New(cfg Config) *Server {
	relay := NewRelayServer(cfg.UDPAddr)
	relay.SetLimits(cfg.RelayMaxPPS, cfg.RelayMaxBytesPerSec)
	return &Server{
		cfg:       cfg,
		startedAt: time.Now(),
		lobby:     NewLobby(cfg.GroupSecret, cfg.MaxPlayers),
		relay:     relay,
		hub:       newSignalingHub(),
	}
}

// Handler constructs the HTTP mux for health checks, lobby listing, stats, and WebSocket signaling.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.handleHealth)
	mux.HandleFunc("/api/info", s.handleInfo)
	mux.HandleFunc("/api/rooms", s.handleListRooms)
	mux.HandleFunc("/api/stats", s.handleStats)
	mux.HandleFunc("/ws", s.handleSignalingWS)
	return mux
}

// RelayAddr returns the active bound UDP relay address (useful when UDPAddr is ":0").
func (s *Server) RelayAddr() string {
	return s.advertisedRelayAddr()
}

// Echo2Addr returns the active secondary UDP Echo address used for dual-port NAT detection,
// or empty string if disabled.
func (s *Server) Echo2Addr() string {
	return s.advertisedEcho2Addr()
}

// RelayForwardedPackets returns total WireGuard packets forwarded through the UDP relay.
func (s *Server) RelayForwardedPackets() uint64 {
	return s.relay.ForwardedPackets()
}

// Start binds both the HTTP/WS listener and the UDP relay listener immediately,
// runs both serve loops in background goroutines, and returns their bound addresses.
func (s *Server) Start(ctx context.Context) (httpAddr, udpAddr string, done <-chan error, err error) {
	httpSrv := &http.Server{
		Handler:           s.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	useTLS := s.cfg.TLSCertFile != "" || s.cfg.TLSKeyFile != ""
	if useTLS {
		if s.cfg.TLSCertFile == "" || s.cfg.TLSKeyFile == "" {
			return "", "", nil, errors.New("both -tls-cert and -tls-key are required")
		}
		cert, err := tls.LoadX509KeyPair(s.cfg.TLSCertFile, s.cfg.TLSKeyFile)
		if err != nil {
			return "", "", nil, fmt.Errorf("load signaling TLS certificate: %w", err)
		}
		httpSrv.TLSConfig = &tls.Config{
			MinVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{cert},
		}
	}

	httpLn, err := net.Listen("tcp", s.cfg.HTTPAddr)
	if err != nil {
		return "", "", nil, err
	}
	if !useTLS && !httpLn.Addr().(*net.TCPAddr).IP.IsLoopback() {
		_ = httpLn.Close()
		return "", "", nil, errors.New("listening outside loopback requires TLS (-tls-cert and -tls-key)")
	}

	udpConn, err := s.relay.Listen()
	if err != nil {
		_ = httpLn.Close()
		return "", "", nil, err
	}

	var echo2Conn *net.UDPConn
	if echo2Bind, explicit := deriveEcho2Addr(s.cfg.UDPAddr, s.cfg.UDPAddr2); echo2Bind != "" {
		echo2Srv := NewRelayServer(echo2Bind)
		c, eErr := echo2Srv.Listen()
		if eErr != nil {
			if explicit {
				_ = udpConn.Close()
				_ = httpLn.Close()
				return "", "", nil, fmt.Errorf("listen secondary UDP echo %s: %w", echo2Bind, eErr)
			}
			log.Printf("[echo2] optional secondary UDP Echo on %s unavailable (%v); symmetric NAT detection disabled", echo2Bind, eErr)
		} else {
			s.echo2 = echo2Srv
			echo2Conn = c
			log.Printf("[echo2] listening on UDP %s (dual-port NAT detection)", echo2Conn.LocalAddr())
		}
	}

	errCh := make(chan error, 2)
	doneCh := make(chan error, 1)

	go func() {
		errCh <- s.relay.Serve(ctx, udpConn)
	}()

	if echo2Conn != nil {
		echo2Srv := s.echo2
		go func() {
			if err := echo2Srv.Serve(ctx, echo2Conn); err != nil {
				log.Printf("[echo2] stopped: %v", err)
			}
		}()
	}

	go func() {
		var err error
		if useTLS {
			log.Printf("[signaling] listening on HTTPS %s", httpLn.Addr())
			err = httpSrv.ServeTLS(httpLn, "", "")
		} else {
			log.Printf("[signaling] listening on HTTP %s", httpLn.Addr())
			err = httpSrv.Serve(httpLn)
		}
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		errCh <- err
	}()

	go func() {
		select {
		case <-ctx.Done():
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = httpSrv.Shutdown(shutdownCtx)
			doneCh <- nil
		case err := <-errCh:
			doneCh <- err
		}
	}()

	return httpLn.Addr().String(), udpConn.LocalAddr().String(), doneCh, nil
}

// deriveEcho2Addr resolves the secondary UDP Echo listen address.
// "off" disables it; an explicit value is required to bind; empty auto-derives
// an ephemeral port (when primary uses :0) or primaryPort+1 (best-effort).
func deriveEcho2Addr(primaryAddr, configured string) (addr string, explicit bool) {
	trimmed := strings.TrimSpace(configured)
	if strings.EqualFold(trimmed, "off") || strings.EqualFold(trimmed, "none") {
		return "", false
	}
	if trimmed != "" {
		return trimmed, true
	}
	host, portStr, err := net.SplitHostPort(primaryAddr)
	if err != nil {
		return "", false
	}
	if portStr == "" || portStr == "0" {
		return net.JoinHostPort(host, "0"), false
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port <= 0 || port >= 65535 {
		return "", false
	}
	return net.JoinHostPort(host, strconv.Itoa(port+1)), false
}

// Run starts both the HTTP signaling server and the UDP relay server until ctx is canceled.
func (s *Server) Run(ctx context.Context) error {
	_, _, done, err := s.Start(ctx)
	if err != nil {
		return err
	}
	return <-done
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

func (s *Server) handleInfo(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	info := map[string]any{
		"relay_addr":  s.advertisedRelayAddr(),
		"subnet_cidr": s.cfg.SubnetCIDR,
		"mtu":         s.cfg.MTU,
	}
	if echo2 := s.advertisedEcho2Addr(); echo2 != "" {
		info["echo2_addr"] = echo2
	}
	_ = json.NewEncoder(w).Encode(info)
}

func (s *Server) handleListRooms(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	rooms, err := s.lobby.ListRooms(r.Header.Get(protocol.GroupSecretHeader))
	if err != nil {
		w.WriteHeader(http.StatusUnauthorized)
		_ = json.NewEncoder(w).Encode(protocol.ErrorPayload{
			Code:    errorCodeFor(err),
			Message: err.Error(),
		})
		return
	}
	_ = json.NewEncoder(w).Encode(rooms)
}

func (s *Server) handleStats(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if err := s.lobby.Authorize(r.Header.Get(protocol.GroupSecretHeader)); err != nil {
		w.WriteHeader(http.StatusUnauthorized)
		_ = json.NewEncoder(w).Encode(protocol.ErrorPayload{
			Code:    errorCodeFor(err),
			Message: err.Error(),
		})
		return
	}
	rooms, players := s.lobby.Stats()
	rs := s.relay.Stats()
	_ = json.NewEncoder(w).Encode(map[string]any{
		"uptime_seconds":             int64(time.Since(s.startedAt).Seconds()),
		"active_rooms":               rooms,
		"active_players":             players,
		"relay_active_sessions":      rs.ActiveSessions,
		"relay_forwarded_packets":    rs.ForwardedPackets,
		"relay_forwarded_bytes":      rs.ForwardedBytes,
		"relay_dropped_rate_limited": rs.DroppedRateLimited,
	})
}
