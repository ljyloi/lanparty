package sdkbridge

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

const (
	// DiscoveryFileName is written inside ConfigDir with 0600 permissions so local games/mods
	// running under the same OS user can discover the ephemeral loopback gateway and session token.
	DiscoveryFileName = "sdk-discovery.json"
	AppsStateFileName = "sdk-apps.json"

	defaultConsentTimeout = 30 * time.Second
	maxLocalWSClients     = 32
	wsReadLimit           = 32 * 1024
	wsWriteTimeout        = 5 * time.Second
	rateLimitPerSec       = 10.0
	rateLimitBurst        = 20.0
)

// DiscoveryInfo is the JSON schema written to sdk-discovery.json.
type DiscoveryInfo struct {
	Version  int    `json:"version"`
	PID      int    `json:"pid"`
	HTTPBase string `json:"http_base"`
	WSURL    string `json:"ws_url"`
	Token    string `json:"token"`
}

// AppStatus represents the authorization state of a local external app.
type AppStatus string

const (
	AppStatusPending AppStatus = "pending"
	AppStatusAllowed AppStatus = "allowed"
	AppStatusOnce    AppStatus = "once"
	AppStatusDenied  AppStatus = "denied"
)

// AuthorizedApp describes a local external app that has requested or received SDK access.
type AuthorizedApp struct {
	AppID      string    `json:"app_id"`
	AppName    string    `json:"app_name"`
	Status     AppStatus `json:"status"`
	Scopes     []string  `json:"scopes,omitempty"`
	FirstSeen  int64     `json:"first_seen"`
	LastSeen   int64     `json:"last_seen"`
	Connected  int       `json:"connected"`
	Persistent bool      `json:"persistent"`
}

// AppConsentRequest is emitted to the host UI when an unknown local app attempts to connect
// while RequireAppConsent is enabled.
type AppConsentRequest struct {
	RequestID string   `json:"request_id"`
	AppID     string   `json:"app_id"`
	AppName   string   `json:"app_name"`
	Scopes    []string `json:"scopes"`
}

// RoomStatusSnapshot is the safe, minimal room context exposed by GET /sdk/v1/status.
// It intentionally excludes WireGuard keys, relay tokens, voice E2EE keys, and transfer grants.
type RoomStatusSnapshot struct {
	Connected  bool               `json:"connected"`
	RoomCode   string             `json:"room_code,omitempty"`
	Role       protocol.Role      `json:"role,omitempty"`
	PeerID     uint64             `json:"peer_id,omitempty"`
	PlayerName string             `json:"player_name,omitempty"`
	VirtualIP  string             `json:"virtual_ip,omitempty"`
	Game       string             `json:"game,omitempty"`
	Members    []StatusMember     `json:"members,omitempty"`
	Shelf      []StatusShelfEntry `json:"shelf,omitempty"`
}

// StatusMember is a sanitized room member entry exposed to local SDK apps.
type StatusMember struct {
	PeerID     uint64        `json:"peer_id"`
	PlayerName string        `json:"player_name"`
	Role       protocol.Role `json:"role"`
	VirtualIP  string        `json:"virtual_ip"`
	Online     bool          `json:"online"`
}

// StatusShelfEntry is a sanitized Room Shared Shelf summary exposed to local SDK apps.
type StatusShelfEntry struct {
	ShareID    string `json:"share_id"`
	Name       string `json:"name"`
	Kind       string `json:"kind"`
	Category   string `json:"category,omitempty"`
	OwnerName  string `json:"owner_name"`
	OwnerIP    string `json:"owner_ip"`
	TotalBytes int64  `json:"total_bytes"`
	FileCount  int    `json:"file_count"`
	Online     bool   `json:"online"`
}

// SignalingSender transmits signaling messages over the active server WebSocket.
type SignalingSender func(msgType protocol.MessageType, payload any) error

// Config configures a local loopback SDK Gateway.
type Config struct {
	ConfigDir         string
	RequireAppConsent bool
	ConsentTimeout    time.Duration
	StatusProvider    func() RoomStatusSnapshot
	OnConsentRequest  func(req AppConsentRequest)
	OnAppsChanged     func(apps []AuthorizedApp)
	OnEvent           func(evt protocol.EventMessage)
	OnEventAck        func(ack protocol.EventAck)
}

type tokenBucket struct {
	tokens float64
	last   time.Time
}

func (b *tokenBucket) allow(now time.Time) bool {
	if b.last.IsZero() {
		b.tokens = rateLimitBurst
		b.last = now
	} else {
		elapsed := now.Sub(b.last).Seconds()
		if elapsed > 0 {
			b.tokens += elapsed * rateLimitPerSec
			if b.tokens > rateLimitBurst {
				b.tokens = rateLimitBurst
			}
			b.last = now
		}
	}
	if b.tokens < 1.0 {
		return false
	}
	b.tokens -= 1.0
	return true
}

type pendingConsent struct {
	req   AppConsentRequest
	reply chan AppStatus
}

type localWSClient struct {
	id      uint64
	appID   string
	appName string
	conn    *websocket.Conn
	writeMu sync.Mutex
	closed  chan struct{}
	once    sync.Once

	subMu      sync.RWMutex
	roomTopics []string
	lobbyTopic []string
}

func (c *localWSClient) sendEnvelope(msgType protocol.MessageType, payload any) error {
	raw, err := protocol.MarshalEnvelope(msgType, payload)
	if err != nil {
		return err
	}
	return c.sendRaw(raw)
}

func (c *localWSClient) sendRaw(raw []byte) error {
	select {
	case <-c.closed:
		return errors.New("closed")
	default:
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	_ = c.conn.SetWriteDeadline(time.Now().Add(wsWriteTimeout))
	return c.conn.WriteMessage(websocket.TextMessage, raw)
}

func (c *localWSClient) close() {
	c.once.Do(func() {
		close(c.closed)
		_ = c.conn.Close()
	})
}

func (c *localWSClient) matches(scope protocol.EventScope, topic string) bool {
	c.subMu.RLock()
	defer c.subMu.RUnlock()
	var pats []string
	if scope == protocol.EventScopeLobby {
		pats = c.lobbyTopic
	} else {
		pats = c.roomTopics
	}
	for _, p := range pats {
		if protocol.MatchEventTopic(p, topic) {
			return true
		}
	}
	return false
}

// Gateway exposes a hardened localhost-only HTTP + WebSocket Event SDK Bridge so local games,
// mods, and launchers can publish/subscribe to LANParty room & lobby events without credentials.
type Gateway struct {
	cfg            Config
	consentTimeout time.Duration

	mu              sync.Mutex
	started         bool
	closed          bool
	enabled         bool
	ln              net.Listener
	httpSrv         *http.Server
	boundHost       string // "127.0.0.1:<port>"
	token           string // 256-bit CSPRNG hex token
	discoveryPath   string
	appsStatePath   string
	requireConsent  bool
	sendSig         SignalingSender
	nextClientID    uint64
	clients         map[uint64]*localWSClient
	apps            map[string]*AuthorizedApp
	pendingConsents map[string]*pendingConsent
	limiters        map[string]*tokenBucket
	retainedCache   map[string]protocol.EventMessage // key -> latest retained event
	recentEvents    []protocol.EventMessage
}

// NewGateway creates a local SDK Gateway (call Start to bind 127.0.0.1:0).
func NewGateway(cfg Config) (*Gateway, error) {
	if cfg.ConsentTimeout <= 0 {
		cfg.ConsentTimeout = defaultConsentTimeout
	}
	tokBytes := make([]byte, 32)
	if _, err := rand.Read(tokBytes); err != nil {
		return nil, fmt.Errorf("generate sdk session token: %w", err)
	}
	g := &Gateway{
		cfg:             cfg,
		consentTimeout:  cfg.ConsentTimeout,
		enabled:         true,
		token:           hex.EncodeToString(tokBytes),
		requireConsent:  cfg.RequireAppConsent,
		clients:         make(map[uint64]*localWSClient),
		apps:            make(map[string]*AuthorizedApp),
		pendingConsents: make(map[string]*pendingConsent),
		limiters:        make(map[string]*tokenBucket),
		retainedCache:   make(map[string]protocol.EventMessage),
	}
	if cfg.ConfigDir != "" {
		g.discoveryPath = filepath.Join(cfg.ConfigDir, DiscoveryFileName)
		g.appsStatePath = filepath.Join(cfg.ConfigDir, AppsStateFileName)
		g.loadPersistentApps()
	}
	return g, nil
}

// Start binds 127.0.0.1:0, writes the 0600 sdk-discovery.json file, and serves SDK requests.
func (g *Gateway) Start() (DiscoveryInfo, error) {
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return DiscoveryInfo{}, errors.New("sdk gateway closed")
	}
	if g.started {
		info := g.discoveryInfoLocked()
		g.mu.Unlock()
		return info, nil
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		g.mu.Unlock()
		return DiscoveryInfo{}, fmt.Errorf("listen local sdk gateway: %w", err)
	}
	boundHost := ln.Addr().String()

	mux := http.NewServeMux()
	mux.HandleFunc("/sdk/v1/status", g.handleStatus)
	mux.HandleFunc("/sdk/v1/events", g.handleEvents)

	httpSrv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    64 * 1024,
	}

	g.ln = ln
	g.httpSrv = httpSrv
	g.boundHost = boundHost
	g.started = true
	info := g.discoveryInfoLocked()
	discPath := g.discoveryPath
	g.mu.Unlock()

	if discPath != "" {
		if err := writeDiscoveryFile(discPath, info); err != nil {
			_ = g.Close()
			return DiscoveryInfo{}, err
		}
	}

	go func() {
		_ = httpSrv.Serve(ln)
	}()

	return info, nil
}

// DiscoveryInfo returns the current loopback discovery metadata.
func (g *Gateway) DiscoveryInfo() DiscoveryInfo {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.discoveryInfoLocked()
}

func (g *Gateway) discoveryInfoLocked() DiscoveryInfo {
	if !g.started || g.boundHost == "" {
		return DiscoveryInfo{}
	}
	return DiscoveryInfo{
		Version:  1,
		PID:      os.Getpid(),
		HTTPBase: "http://" + g.boundHost + "/sdk/v1",
		WSURL:    "ws://" + g.boundHost + "/sdk/v1/events",
		Token:    g.token,
	}
}

// SetSignalingSender attaches (or clears on nil) the active server signaling sender.
// When non-nil, automatically synchronizes active local subscriptions to the server.
func (g *Gateway) SetSignalingSender(fn SignalingSender) {
	g.mu.Lock()
	g.sendSig = fn
	if fn == nil {
		g.retainedCache = make(map[string]protocol.EventMessage)
	}
	roomPats, lobbyPats := g.unionSubscriptionsLocked()
	g.mu.Unlock()

	if fn != nil {
		// Always subscribe to room "**" so GUI live event feed + local SDK apps receive room events
		// seamlessly; add explicit union patterns for lobby if any local app subscribed to lobby.
		if len(roomPats) == 0 {
			roomPats = []string{"**"}
		}
		_ = fn(protocol.MsgEventSubscribe, protocol.EventSubscribeRequest{
			Scope:           protocol.EventScopeRoom,
			Topics:          roomPats,
			IncludeRetained: true,
		})
		if len(lobbyPats) > 0 {
			_ = fn(protocol.MsgEventSubscribe, protocol.EventSubscribeRequest{
				Scope:           protocol.EventScopeLobby,
				Topics:          lobbyPats,
				IncludeRetained: true,
			})
		}
	}
}

// SetEnabled toggles whether external SDK requests are accepted.
// Disabling immediately closes active local SDK WebSocket connections and removes sdk-discovery.json.
func (g *Gateway) SetEnabled(enabled bool) {
	g.mu.Lock()
	g.enabled = enabled
	discPath := g.discoveryPath
	info := g.discoveryInfoLocked()
	var toClose []*localWSClient
	if !enabled {
		for _, c := range g.clients {
			toClose = append(toClose, c)
		}
		g.clients = make(map[uint64]*localWSClient)
		for _, app := range g.apps {
			app.Connected = 0
		}
	}
	g.mu.Unlock()

	for _, c := range toClose {
		c.close()
	}
	if discPath != "" {
		if enabled && info.HTTPBase != "" {
			_ = writeDiscoveryFile(discPath, info)
		} else {
			_ = os.Remove(discPath)
		}
	}
	g.notifyAppsChanged()
}

// IsEnabled reports whether the local SDK gateway is currently accepting requests.
func (g *Gateway) IsEnabled() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.enabled && g.started && !g.closed
}

// SetRequireAppConsent toggles interactive per-app consent enforcement.
func (g *Gateway) SetRequireAppConsent(require bool) {
	g.mu.Lock()
	g.requireConsent = require
	g.mu.Unlock()
}

// RequireAppConsent reports whether unknown apps must be interactively approved.
func (g *Gateway) RequireAppConsent() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.requireConsent
}

// ResolveAppConsent approves ("allowed" / "once") or rejects ("denied") a pending app consent request.
func (g *Gateway) ResolveAppConsent(appID string, decision AppStatus) error {
	if decision != AppStatusAllowed && decision != AppStatusOnce && decision != AppStatusDenied {
		return fmt.Errorf("invalid consent decision %q", decision)
	}

	g.mu.Lock()
	app, ok := g.apps[appID]
	if !ok {
		app = &AuthorizedApp{
			AppID:     appID,
			AppName:   appID,
			FirstSeen: time.Now().UnixMilli(),
		}
		g.apps[appID] = app
	}
	app.Status = decision
	app.Persistent = decision == AppStatusAllowed || decision == AppStatusDenied
	app.LastSeen = time.Now().UnixMilli()

	var waiters []chan AppStatus
	for reqID, p := range g.pendingConsents {
		if p.req.AppID == appID {
			waiters = append(waiters, p.reply)
			delete(g.pendingConsents, reqID)
		}
	}
	g.savePersistentAppsLocked()
	g.mu.Unlock()

	for _, ch := range waiters {
		select {
		case ch <- decision:
		default:
		}
	}
	g.notifyAppsChanged()
	return nil
}

// RevokeApp revokes authorization for appID and immediately disconnects all its active WS sessions.
func (g *Gateway) RevokeApp(appID string) {
	g.mu.Lock()
	delete(g.apps, appID)
	var toClose []*localWSClient
	for id, c := range g.clients {
		if c.appID == appID {
			toClose = append(toClose, c)
			delete(g.clients, id)
		}
	}
	for reqID, p := range g.pendingConsents {
		if p.req.AppID == appID {
			select {
			case p.reply <- AppStatusDenied:
			default:
			}
			delete(g.pendingConsents, reqID)
		}
	}
	g.savePersistentAppsLocked()
	g.mu.Unlock()

	for _, c := range toClose {
		c.close()
	}
	g.notifyAppsChanged()
}

// ListApps returns a deterministic snapshot of all known local apps.
func (g *Gateway) ListApps() []AuthorizedApp {
	g.mu.Lock()
	out := make([]AuthorizedApp, 0, len(g.apps))
	for _, a := range g.apps {
		cp := *a
		if len(a.Scopes) > 0 {
			cp.Scopes = append([]string(nil), a.Scopes...)
		}
		out = append(out, cp)
	}
	g.mu.Unlock()
	sort.Slice(out, func(i, j int) bool { return out[i].AppID < out[j].AppID })
	return out
}

// PendingConsents returns currently awaiting interactive app consent prompts.
func (g *Gateway) PendingConsents() []AppConsentRequest {
	g.mu.Lock()
	out := make([]AppConsentRequest, 0, len(g.pendingConsents))
	for _, p := range g.pendingConsents {
		out = append(out, p.req)
	}
	g.mu.Unlock()
	sort.Slice(out, func(i, j int) bool { return out[i].RequestID < out[j].RequestID })
	return out
}

// RecentEvents returns a snapshot of the most recent delivered events (for GUI feed).
func (g *Gateway) RecentEvents() []protocol.EventMessage {
	g.mu.Lock()
	out := make([]protocol.EventMessage, len(g.recentEvents))
	copy(out, g.recentEvents)
	g.mu.Unlock()
	return out
}

// RetainedEvents returns active retained events cached locally (for GUI room cards).
func (g *Gateway) RetainedEvents() []protocol.EventMessage {
	g.mu.Lock()
	out := make([]protocol.EventMessage, 0, len(g.retainedCache))
	for _, evt := range g.retainedCache {
		out = append(out, evt)
	}
	g.mu.Unlock()
	sort.Slice(out, func(i, j int) bool { return out[i].TimestampMs > out[j].TimestampMs })
	return out
}

// PublishFromHost publishes an event directly from the LANParty GUI/Agent itself.
func (g *Gateway) PublishFromHost(req protocol.EventPublishRequest) error {
	return g.forwardPublish(req, "lanparty.gui", "LANParty")
}

// SendAckFromHost sends an event_ack directly from the LANParty GUI/Agent.
func (g *Gateway) SendAckFromHost(ack protocol.EventAck) error {
	g.mu.Lock()
	send := g.sendSig
	g.mu.Unlock()
	if send == nil {
		return errors.New("not connected to room signaling")
	}
	return send(protocol.MsgEventAck, ack)
}

// DeliverEvent handles an incoming MsgEventDeliver from the server and fans it out to matching
// local SDK WebSocket clients and the host UI callback.
func (g *Gateway) DeliverEvent(evt protocol.EventMessage) {
	raw, err := protocol.MarshalEnvelope(protocol.MsgEventDeliver, evt)
	if err != nil {
		return
	}

	g.mu.Lock()
	if evt.RetainKey != "" {
		rKey := retainedCacheKey(evt.Scope, evt.RoomCode, evt.Topic, evt.RetainKey)
		if evt.Deleted {
			delete(g.retainedCache, rKey)
		} else {
			g.retainedCache[rKey] = evt
		}
	}
	if !evt.Deleted {
		g.recentEvents = append(g.recentEvents, evt)
		if len(g.recentEvents) > 64 {
			g.recentEvents = g.recentEvents[len(g.recentEvents)-64:]
		}
	}
	targets := make([]*localWSClient, 0, len(g.clients))
	for _, c := range g.clients {
		if c.matches(evt.Scope, evt.Topic) {
			targets = append(targets, c)
		}
	}
	cb := g.cfg.OnEvent
	g.mu.Unlock()

	for _, c := range targets {
		_ = c.sendRaw(raw)
	}
	if cb != nil {
		cb(evt)
	}
}

// DeliverRetained handles an incoming MsgEventRetained snapshot from the server.
func (g *Gateway) DeliverRetained(snap protocol.EventRetainedSnapshot) {
	g.mu.Lock()
	for _, evt := range snap.Events {
		if evt.RetainKey != "" && !evt.Deleted {
			rKey := retainedCacheKey(evt.Scope, evt.RoomCode, evt.Topic, evt.RetainKey)
			g.retainedCache[rKey] = evt
		}
	}
	clients := make([]*localWSClient, 0, len(g.clients))
	for _, c := range g.clients {
		clients = append(clients, c)
	}
	cb := g.cfg.OnEvent
	g.mu.Unlock()

	for _, c := range clients {
		var matched []protocol.EventMessage
		for _, evt := range snap.Events {
			if c.matches(evt.Scope, evt.Topic) {
				matched = append(matched, evt)
			}
		}
		if len(matched) > 0 {
			_ = c.sendEnvelope(protocol.MsgEventRetained, protocol.EventRetainedSnapshot{
				Scope:    snap.Scope,
				RoomCode: snap.RoomCode,
				Events:   matched,
			})
		}
	}
	if cb != nil {
		for _, evt := range snap.Events {
			cb(evt)
		}
	}
}

// DeliverAck forwards an incoming MsgEventAck to local SDK clients and the host UI callback.
func (g *Gateway) DeliverAck(ack protocol.EventAck) {
	raw, err := protocol.MarshalEnvelope(protocol.MsgEventAck, ack)
	if err != nil {
		return
	}
	g.mu.Lock()
	clients := make([]*localWSClient, 0, len(g.clients))
	for _, c := range g.clients {
		if ack.AppID == "" || c.appID == ack.AppID {
			clients = append(clients, c)
		}
	}
	cb := g.cfg.OnEventAck
	g.mu.Unlock()

	for _, c := range clients {
		_ = c.sendRaw(raw)
	}
	if cb != nil {
		cb(ack)
	}
}

// Close shuts down the local HTTP/WS listener, disconnects all local SDK clients, and removes sdk-discovery.json.
func (g *Gateway) Close() error {
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return nil
	}
	g.closed = true
	srv := g.httpSrv
	ln := g.ln
	discPath := g.discoveryPath
	clients := make([]*localWSClient, 0, len(g.clients))
	for _, c := range g.clients {
		clients = append(clients, c)
	}
	g.clients = make(map[uint64]*localWSClient)
	for reqID, p := range g.pendingConsents {
		select {
		case p.reply <- AppStatusDenied:
		default:
		}
		delete(g.pendingConsents, reqID)
	}
	g.mu.Unlock()

	for _, c := range clients {
		c.close()
	}
	if srv != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = srv.Shutdown(ctx)
		cancel()
	}
	if ln != nil {
		_ = ln.Close()
	}
	if discPath != "" {
		_ = os.Remove(discPath)
	}
	return nil
}

// =========================================================================
// Hardened Request Authentication & App Consent Guard
// =========================================================================

func (g *Gateway) authenticateRequest(w http.ResponseWriter, r *http.Request, requiredScope string) (appID, appName string, ok bool) {
	g.mu.Lock()
	enabled := g.enabled && !g.closed
	boundHost := g.boundHost
	expectedToken := g.token
	g.mu.Unlock()

	if !enabled {
		writeJSONError(w, http.StatusServiceUnavailable, "sdk_disabled", "local SDK gateway is disabled")
		return "", "", false
	}

	// 1. Block ALL browser cross-origin / CSRF requests (browsers always attach Origin on cross-origin calls).
	if strings.TrimSpace(r.Header.Get("Origin")) != "" {
		writeJSONError(w, http.StatusForbidden, "origin_forbidden", "browser Origin header is not permitted on local SDK gateway")
		return "", "", false
	}

	// 2. Strict Host header validation defeats DNS rebinding attacks.
	if boundHost != "" && !strings.EqualFold(strings.TrimSpace(r.Host), boundHost) {
		writeJSONError(w, http.StatusForbidden, "host_mismatch", "Host header must match loopback gateway address")
		return "", "", false
	}

	// 3. Reject token in URL query string to prevent accidental leakage.
	if r.URL.Query().Get("token") != "" {
		writeJSONError(w, http.StatusBadRequest, "token_in_query_forbidden", "pass session token via Authorization: Bearer header")
		return "", "", false
	}

	// 4. Constant-time Bearer token check.
	authHdr := strings.TrimSpace(r.Header.Get("Authorization"))
	if !strings.HasPrefix(authHdr, "Bearer ") {
		writeJSONError(w, http.StatusUnauthorized, "unauthorized", "missing Bearer session token")
		return "", "", false
	}
	gotToken := strings.TrimSpace(strings.TrimPrefix(authHdr, "Bearer "))
	if len(gotToken) != len(expectedToken) || subtle.ConstantTimeCompare([]byte(gotToken), []byte(expectedToken)) != 1 {
		writeJSONError(w, http.StatusUnauthorized, "unauthorized", "invalid session token")
		return "", "", false
	}

	// 5. Validate App identity header.
	appID = strings.TrimSpace(r.Header.Get("X-LP-App-ID"))
	if err := validateAppID(appID); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid_app_id", err.Error())
		return "", "", false
	}
	appName = strings.TrimSpace(r.Header.Get("X-LP-App-Name"))
	if appName == "" {
		appName = appID
	}
	if len(appName) > protocol.MaxEventAppFieldLen {
		appName = appName[:protocol.MaxEventAppFieldLen]
	}

	// 6. Enforce per-app interactive consent when enabled.
	decision, err := g.ensureAppAuthorized(r.Context(), appID, appName, requiredScope)
	if err != nil {
		writeJSONError(w, http.StatusForbidden, "app_consent_denied", err.Error())
		return "", "", false
	}
	if decision != AppStatusAllowed && decision != AppStatusOnce {
		writeJSONError(w, http.StatusForbidden, "app_consent_denied", "local app access was denied")
		return "", "", false
	}

	return appID, appName, true
}

func (g *Gateway) ensureAppAuthorized(ctx context.Context, appID, appName, scope string) (AppStatus, error) {
	now := time.Now().UnixMilli()

	g.mu.Lock()
	requireConsent := g.requireConsent
	app, exists := g.apps[appID]
	if !exists {
		status := AppStatusAllowed
		if requireConsent {
			status = AppStatusPending
		}
		app = &AuthorizedApp{
			AppID:     appID,
			AppName:   appName,
			Status:    status,
			Scopes:    []string{scope},
			FirstSeen: now,
			LastSeen:  now,
		}
		g.apps[appID] = app
	} else {
		if appName != "" {
			app.AppName = appName
		}
		app.LastSeen = now
		if !containsString(app.Scopes, scope) {
			app.Scopes = append(app.Scopes, scope)
		}
	}

	switch app.Status {
	case AppStatusAllowed, AppStatusOnce:
		st := app.Status
		g.mu.Unlock()
		return st, nil
	case AppStatusDenied:
		g.mu.Unlock()
		return AppStatusDenied, errors.New("app is blocked by user policy")
	}

	if !requireConsent {
		app.Status = AppStatusAllowed
		g.mu.Unlock()
		g.notifyAppsChanged()
		return AppStatusAllowed, nil
	}

	// App is pending user consent: create waiter and notify UI.
	reqID := randomShortID("consent")
	req := AppConsentRequest{
		RequestID: reqID,
		AppID:     appID,
		AppName:   appName,
		Scopes:    append([]string(nil), app.Scopes...),
	}
	replyCh := make(chan AppStatus, 1)
	g.pendingConsents[reqID] = &pendingConsent{req: req, reply: replyCh}
	consentCB := g.cfg.OnConsentRequest
	g.mu.Unlock()

	if consentCB != nil {
		consentCB(req)
	}
	g.notifyAppsChanged()

	timer := time.NewTimer(g.consentTimeout)
	defer timer.Stop()

	select {
	case dec := <-replyCh:
		if dec == AppStatusAllowed || dec == AppStatusOnce {
			return dec, nil
		}
		return AppStatusDenied, errors.New("user denied local app access")
	case <-timer.C:
		g.mu.Lock()
		delete(g.pendingConsents, reqID)
		g.mu.Unlock()
		g.notifyAppsChanged()
		return AppStatusDenied, errors.New("app consent request timed out")
	case <-ctx.Done():
		g.mu.Lock()
		delete(g.pendingConsents, reqID)
		g.mu.Unlock()
		return AppStatusDenied, ctx.Err()
	}
}

// =========================================================================
// HTTP & WebSocket Endpoints (/sdk/v1/status & /sdk/v1/events)
// =========================================================================

func (g *Gateway) handleStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "method_not_allowed", "use GET")
		return
	}
	if _, _, ok := g.authenticateRequest(w, r, "room:read"); !ok {
		return
	}
	var snap RoomStatusSnapshot
	if g.cfg.StatusProvider != nil {
		snap = g.cfg.StatusProvider()
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(snap)
}

func (g *Gateway) handleEvents(w http.ResponseWriter, r *http.Request) {
	if websocket.IsWebSocketUpgrade(r) {
		g.handleEventsWS(w, r)
		return
	}
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "method_not_allowed", "use POST or WebSocket upgrade")
		return
	}
	appID, appName, ok := g.authenticateRequest(w, r, "event:publish")
	if !ok {
		return
	}
	if !g.allowRate(appID) {
		writeJSONError(w, http.StatusTooManyRequests, "rate_limited", "publish rate limit exceeded")
		return
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, protocol.MaxEventPayloadBytes+4096+1))
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "bad_request", "failed to read request body")
		return
	}
	if len(body) > protocol.MaxEventPayloadBytes+4096 {
		writeJSONError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body exceeds maximum event size")
		return
	}

	var req protocol.EventPublishRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid_json", err.Error())
		return
	}
	if err := g.forwardPublish(req, appID, appName); err != nil {
		writeJSONError(w, http.StatusBadRequest, "publish_failed", err.Error())
		return
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
}

func (g *Gateway) handleEventsWS(w http.ResponseWriter, r *http.Request) {
	appID, appName, ok := g.authenticateRequest(w, r, "event:subscribe")
	if !ok {
		return
	}

	// Parse initial subscription query parameters (?topics=game.*,system.room.*&scope=room&include_retained=true).
	initialScope := protocol.EventScope(strings.TrimSpace(r.URL.Query().Get("scope")))
	if initialScope == "" {
		initialScope = protocol.EventScopeRoom
	}
	if err := protocol.ValidateEventScope(initialScope); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid_scope", err.Error())
		return
	}
	rawTopics := strings.TrimSpace(r.URL.Query().Get("topics"))
	var initialTopics []string
	if rawTopics != "" {
		for _, t := range strings.Split(rawTopics, ",") {
			t = strings.TrimSpace(t)
			if t == "" {
				continue
			}
			if err := protocol.ValidateTopicPattern(t); err != nil {
				writeJSONError(w, http.StatusBadRequest, "invalid_topic", err.Error())
				return
			}
			initialTopics = append(initialTopics, t)
		}
		if len(initialTopics) > protocol.MaxEventTopicsPerSub {
			writeJSONError(w, http.StatusBadRequest, "too_many_topics", "topic subscription limit exceeded")
			return
		}
	}
	includeRetained := strings.EqualFold(r.URL.Query().Get("include_retained"), "true") || r.URL.Query().Get("include_retained") == "1"

	g.mu.Lock()
	if len(g.clients) >= maxLocalWSClients {
		g.mu.Unlock()
		writeJSONError(w, http.StatusServiceUnavailable, "too_many_clients", "local SDK WebSocket client limit reached")
		return
	}
	g.mu.Unlock()

	upgrader := websocket.Upgrader{
		ReadBufferSize:  4096,
		WriteBufferSize: 4096,
		// Strictly reject any browser Origin header on WS upgrade.
		CheckOrigin: func(req *http.Request) bool {
			return strings.TrimSpace(req.Header.Get("Origin")) == ""
		},
	}
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	conn.SetReadLimit(wsReadLimit)

	g.mu.Lock()
	g.nextClientID++
	client := &localWSClient{
		id:      g.nextClientID,
		appID:   appID,
		appName: appName,
		conn:    conn,
		closed:  make(chan struct{}),
	}
	if len(initialTopics) > 0 {
		if initialScope == protocol.EventScopeLobby {
			client.lobbyTopic = append([]string(nil), initialTopics...)
		} else {
			client.roomTopics = append([]string(nil), initialTopics...)
		}
	}
	g.clients[client.id] = client
	if app, exists := g.apps[appID]; exists {
		app.Connected++
	}
	send := g.sendSig
	var cachedMatched []protocol.EventMessage
	if includeRetained && len(initialTopics) > 0 {
		for _, evt := range g.retainedCache {
			if evt.Scope == initialScope && client.matches(evt.Scope, evt.Topic) {
				cachedMatched = append(cachedMatched, evt)
			}
		}
	}
	g.mu.Unlock()

	g.notifyAppsChanged()

	defer func() {
		client.close()
		g.mu.Lock()
		delete(g.clients, client.id)
		if app, exists := g.apps[appID]; exists && app.Connected > 0 {
			app.Connected--
		}
		g.mu.Unlock()
		g.notifyAppsChanged()
	}()

	if len(cachedMatched) > 0 {
		_ = client.sendEnvelope(protocol.MsgEventRetained, protocol.EventRetainedSnapshot{
			Scope:  initialScope,
			Events: cachedMatched,
		})
	}
	if send != nil && len(initialTopics) > 0 {
		_ = send(protocol.MsgEventSubscribe, protocol.EventSubscribeRequest{
			Scope:           initialScope,
			Topics:          initialTopics,
			IncludeRetained: includeRetained,
		})
	}

	// Read loop for bidirectional publish/subscribe/ack/ping over the local WS.
	for {
		_, data, err := conn.ReadMessage()
		if err != nil {
			return
		}
		var env protocol.Envelope
		if err := json.Unmarshal(data, &env); err != nil {
			_ = client.sendEnvelope(protocol.MsgError, protocol.ErrorPayload{
				Code:    "invalid_json",
				Message: "malformed envelope",
			})
			continue
		}

		switch env.Type {
		case protocol.MsgPing:
			_ = client.sendEnvelope(protocol.MsgPong, nil)

		case protocol.MsgEventSubscribe:
			req, err := protocol.UnmarshalPayload[protocol.EventSubscribeRequest](env)
			if err != nil {
				_ = client.sendEnvelope(protocol.MsgError, protocol.ErrorPayload{Code: "invalid_payload", Message: err.Error()})
				continue
			}
			if req.Scope == "" {
				req.Scope = protocol.EventScopeRoom
			}
			if err := protocol.ValidateEventScope(req.Scope); err != nil {
				_ = client.sendEnvelope(protocol.MsgError, protocol.ErrorPayload{Code: "invalid_scope", Message: err.Error()})
				continue
			}
			if len(req.Topics) == 0 || len(req.Topics) > protocol.MaxEventTopicsPerSub {
				_ = client.sendEnvelope(protocol.MsgError, protocol.ErrorPayload{Code: "invalid_topics", Message: "provide 1..32 topic patterns"})
				continue
			}
			valid := true
			for _, pat := range req.Topics {
				if err := protocol.ValidateTopicPattern(pat); err != nil {
					_ = client.sendEnvelope(protocol.MsgError, protocol.ErrorPayload{Code: "invalid_topic", Message: err.Error()})
					valid = false
					break
				}
			}
			if !valid {
				continue
			}
			client.subMu.Lock()
			if req.Scope == protocol.EventScopeLobby {
				client.lobbyTopic = mergeUnique(client.lobbyTopic, req.Topics, protocol.MaxEventTopicsPerSub)
			} else {
				client.roomTopics = mergeUnique(client.roomTopics, req.Topics, protocol.MaxEventTopicsPerSub)
			}
			client.subMu.Unlock()

			g.mu.Lock()
			sendFn := g.sendSig
			var matched []protocol.EventMessage
			if req.IncludeRetained {
				for _, evt := range g.retainedCache {
					if evt.Scope == req.Scope && client.matches(evt.Scope, evt.Topic) {
						matched = append(matched, evt)
					}
				}
			}
			g.mu.Unlock()
			if len(matched) > 0 {
				_ = client.sendEnvelope(protocol.MsgEventRetained, protocol.EventRetainedSnapshot{
					Scope:  req.Scope,
					Events: matched,
				})
			}
			if sendFn != nil {
				_ = sendFn(protocol.MsgEventSubscribe, req)
			}

		case protocol.MsgEventUnsubscribe:
			req, err := protocol.UnmarshalPayload[protocol.EventUnsubscribeRequest](env)
			if err != nil {
				continue
			}
			client.subMu.Lock()
			if req.Scope == protocol.EventScopeLobby {
				client.lobbyTopic = removeStrings(client.lobbyTopic, req.Topics)
			} else {
				client.roomTopics = removeStrings(client.roomTopics, req.Topics)
			}
			client.subMu.Unlock()

		case protocol.MsgEventPublish:
			if !g.allowRate(appID) {
				_ = client.sendEnvelope(protocol.MsgError, protocol.ErrorPayload{Code: "rate_limited", Message: "publish rate limit exceeded"})
				continue
			}
			req, err := protocol.UnmarshalPayload[protocol.EventPublishRequest](env)
			if err != nil {
				_ = client.sendEnvelope(protocol.MsgError, protocol.ErrorPayload{Code: "invalid_payload", Message: err.Error()})
				continue
			}
			if err := g.forwardPublish(req, appID, appName); err != nil {
				_ = client.sendEnvelope(protocol.MsgError, protocol.ErrorPayload{Code: "publish_failed", Message: err.Error()})
			}

		case protocol.MsgEventAck:
			ack, err := protocol.UnmarshalPayload[protocol.EventAck](env)
			if err != nil {
				continue
			}
			ack.AppID = appID
			g.mu.Lock()
			sendFn := g.sendSig
			g.mu.Unlock()
			if sendFn != nil {
				_ = sendFn(protocol.MsgEventAck, ack)
			}
		}
	}
}

func (g *Gateway) forwardPublish(req protocol.EventPublishRequest, appID, appName string) error {
	if err := protocol.ValidateEventTopic(req.Topic); err != nil {
		return err
	}
	if protocol.IsSystemTopic(req.Topic) {
		return errors.New("publishing to reserved system.* namespace is forbidden")
	}
	if req.Scope == "" {
		req.Scope = protocol.EventScopeRoom
	}
	if err := protocol.ValidateEventScope(req.Scope); err != nil {
		return err
	}
	if err := protocol.ValidateRetainKey(req.RetainKey); err != nil {
		return err
	}
	if len(req.Payload) > protocol.MaxEventPayloadBytes {
		return fmt.Errorf("event payload exceeds %d bytes", protocol.MaxEventPayloadBytes)
	}
	if len(req.Payload) > 0 && !json.Valid(req.Payload) {
		return errors.New("event payload must be valid JSON")
	}

	// Expand "$self.virtual_ip" placeholder safely using local room snapshot.
	if len(req.Payload) > 0 && bytes.Contains(req.Payload, []byte("$self.virtual_ip")) {
		var vip string
		if g.cfg.StatusProvider != nil {
			vip = g.cfg.StatusProvider().VirtualIP
		}
		if vip != "" {
			if expanded, err := expandVirtualIPPlaceholder(req.Payload, vip); err == nil {
				req.Payload = expanded
			}
		}
	}

	req.AppID = appID
	req.AppName = appName

	g.mu.Lock()
	send := g.sendSig
	g.mu.Unlock()
	if send == nil {
		return errors.New("not connected to room signaling")
	}
	return send(protocol.MsgEventPublish, req)
}

func expandVirtualIPPlaceholder(raw json.RawMessage, virtualIP string) (json.RawMessage, error) {
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		return raw, err
	}
	v = walkReplaceString(v, "$self.virtual_ip", virtualIP)
	out, err := json.Marshal(v)
	if err != nil {
		return raw, err
	}
	if len(out) > protocol.MaxEventPayloadBytes {
		return raw, errors.New("expanded payload exceeds maximum size")
	}
	return out, nil
}

func walkReplaceString(v any, placeholder, replacement string) any {
	switch val := v.(type) {
	case string:
		if strings.Contains(val, placeholder) {
			return strings.ReplaceAll(val, placeholder, replacement)
		}
		return val
	case []any:
		for i, elem := range val {
			val[i] = walkReplaceString(elem, placeholder, replacement)
		}
		return val
	case map[string]any:
		for k, elem := range val {
			val[k] = walkReplaceString(elem, placeholder, replacement)
		}
		return val
	default:
		return v
	}
}

func (g *Gateway) allowRate(appID string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	b, ok := g.limiters[appID]
	if !ok {
		b = &tokenBucket{}
		g.limiters[appID] = b
	}
	return b.allow(time.Now())
}

func (g *Gateway) unionSubscriptionsLocked() (roomPats, lobbyPats []string) {
	for _, c := range g.clients {
		c.subMu.RLock()
		roomPats = mergeUnique(roomPats, c.roomTopics, protocol.MaxEventTopicsPerSub)
		lobbyPats = mergeUnique(lobbyPats, c.lobbyTopic, protocol.MaxEventTopicsPerSub)
		c.subMu.RUnlock()
	}
	return roomPats, lobbyPats
}

func (g *Gateway) notifyAppsChanged() {
	if g.cfg.OnAppsChanged == nil {
		return
	}
	g.cfg.OnAppsChanged(g.ListApps())
}

func (g *Gateway) loadPersistentApps() {
	if g.appsStatePath == "" {
		return
	}
	data, err := os.ReadFile(g.appsStatePath)
	if err != nil {
		return
	}
	var saved []AuthorizedApp
	if err := json.Unmarshal(data, &saved); err != nil {
		return
	}
	for i := range saved {
		a := saved[i]
		if a.AppID == "" || !a.Persistent {
			continue
		}
		a.Connected = 0
		g.apps[a.AppID] = &a
	}
}

func (g *Gateway) savePersistentAppsLocked() {
	if g.appsStatePath == "" {
		return
	}
	var toSave []AuthorizedApp
	for _, a := range g.apps {
		if a.Persistent {
			cp := *a
			cp.Connected = 0
			toSave = append(toSave, cp)
		}
	}
	sort.Slice(toSave, func(i, j int) bool { return toSave[i].AppID < toSave[j].AppID })
	raw, err := json.MarshalIndent(toSave, "", "  ")
	if err != nil {
		return
	}
	_ = atomicWritePrivateFile(g.appsStatePath, raw)
}

func writeDiscoveryFile(path string, info DiscoveryInfo) error {
	raw, err := json.MarshalIndent(info, "", "  ")
	if err != nil {
		return err
	}
	return atomicWritePrivateFile(path, raw)
}

func atomicWritePrivateFile(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	if err := os.Chmod(tmp, 0o600); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

func validateAppID(id string) error {
	if len(id) < 2 || len(id) > protocol.MaxEventAppFieldLen {
		return errors.New("X-LP-App-ID must be 2..64 characters")
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-' {
			continue
		}
		return fmt.Errorf("X-LP-App-ID contains invalid character %q (lowercase alphanumeric, '.', '_', '-' only)", c)
	}
	return nil
}

func retainedCacheKey(scope protocol.EventScope, roomCode, topic, retainKey string) string {
	return string(scope) + "|" + roomCode + "|" + topic + "|" + retainKey
}

func writeJSONError(w http.ResponseWriter, status int, code, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{
		"code":    code,
		"message": msg,
	})
}

func randomShortID(prefix string) string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return prefix + "_" + hex.EncodeToString(b[:])
}

func containsString(list []string, target string) bool {
	for _, s := range list {
		if s == target {
			return true
		}
	}
	return false
}

func mergeUnique(dst, add []string, limit int) []string {
	for _, item := range add {
		if containsString(dst, item) {
			continue
		}
		if limit > 0 && len(dst) >= limit {
			break
		}
		dst = append(dst, item)
	}
	return dst
}

func removeStrings(src, rem []string) []string {
	if len(rem) == 0 {
		return nil
	}
	out := src[:0]
	for _, s := range src {
		if !containsString(rem, s) {
			out = append(out, s)
		}
	}
	return out
}
