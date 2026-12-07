package server

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"time"
)

// Server composes the HTTP/WebSocket control plane, in-memory Lobby, and UDP RelayServer.
type Server struct {
	cfg   Config
	lobby *Lobby
	relay *RelayServer
}

// New creates a configured Server instance.
func New(cfg Config) *Server {
	return &Server{
		cfg:   cfg,
		lobby: NewLobby(cfg.GroupSecret, cfg.MaxPlayers),
		relay: NewRelayServer(cfg.UDPAddr),
	}
}

// Run starts both the HTTP signaling server and the UDP relay server until ctx is canceled.
func (s *Server) Run(ctx context.Context) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.handleHealth)
	mux.HandleFunc("/api/rooms", s.handleListRooms)
	mux.HandleFunc("/ws", s.handleSignalingWS)

	httpSrv := &http.Server{
		Addr:              s.cfg.HTTPAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	errCh := make(chan error, 2)

	go func() {
		errCh <- s.relay.Run(ctx)
	}()

	go func() {
		log.Printf("[signaling] listening on HTTP %s", s.cfg.HTTPAddr)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
			return
		}
		errCh <- nil
	}()

	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(shutdownCtx)
		return nil
	case err := <-errCh:
		return err
	}
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

func (s *Server) handleListRooms(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(s.lobby.ListRooms())
}

func (s *Server) handleSignalingWS(w http.ResponseWriter, _ *http.Request) {
	// TODO(Phase 1): Upgrade to WebSocket (e.g. coder/websocket or gorilla/websocket),
	// bind connection lifecycle to Lobby.Join/Leave and RelayServer.RegisterSession/UnregisterSession,
	// and broadcast peer_sync / peer_left / punch_start events.
	http.Error(w, "WebSocket signaling endpoint scaffolded (Phase 1 TODO)", http.StatusNotImplemented)
}
