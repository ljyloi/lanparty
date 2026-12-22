package transfer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ljyloi/lanparty/internal/agent/netstack"
	"github.com/ljyloi/lanparty/internal/agent/shortcut"
	"github.com/ljyloi/lanparty/pkg/protocol"
	"github.com/ljyloi/lanparty/pkg/roomcrypto"
)

var virtualSubnetCIDR = mustParseCIDR(protocol.VirtualSubnetCIDR)

func mustParseCIDR(cidr string) *net.IPNet {
	_, ipNet, err := net.ParseCIDR(cidr)
	if err != nil {
		panic("invalid VirtualSubnetCIDR: " + err.Error())
	}
	return ipNet
}

// parseAllowedTransferIP verifies that targetIP is inside the virtual subnet (10.10.0.0/24),
// or is a loopback IP (127.0.0.1 / ::1) strictly when localBindIP itself is loopback (for unit tests).
// This prevents SSRF attacks against localhost services, LAN devices, or cloud metadata endpoints.
func parseAllowedTransferIP(targetIP, localBindIP string) (net.IP, bool) {
	ip := net.ParseIP(strings.TrimSpace(targetIP))
	if ip == nil {
		return nil, false
	}
	if ip4 := ip.To4(); ip4 != nil && virtualSubnetCIDR.Contains(ip4) {
		return ip4, true
	}
	if ip.IsLoopback() {
		localIP := net.ParseIP(strings.TrimSpace(localBindIP))
		if localIP != nil && localIP.IsLoopback() {
			if ip4 := ip.To4(); ip4 != nil {
				return ip4, true
			}
			return ip, true
		}
	}
	return nil, false
}

// ShortcutController abstracts *shortcut.Manager for Guest<->Guest direct path negotiation.
type ShortcutController interface {
	EnsureDirect(ctx context.Context, targetPeerID uint64, reason string) (bool, netstack.PathKind)
	Touch(peerID uint64)
	IsDirectActive(peerID uint64) (bool, netstack.PathKind)
}

var _ ShortcutController = (*shortcut.Manager)(nil)

// SignalingSender transmits a typed signaling message over the active control connection.
type SignalingSender func(msgType protocol.MessageType, payload any) error

// PeerLookupFunc returns a remote peer's role and current direct/relay PathKind if known.
type PeerLookupFunc func(peerID uint64) (role protocol.Role, pathKind netstack.PathKind, ok bool)

// TransferDirection indicates whether the local node is sending or receiving.
type TransferDirection string

const (
	DirectionSend    TransferDirection = "send"
	DirectionReceive TransferDirection = "receive"
)

// TransferMode indicates Direct 1-to-1 Push/Offer vs Room Shared Shelf pull.
type TransferMode string

const (
	ModeDirect TransferMode = "direct"
	ModeShelf  TransferMode = "shelf"
)

// TransferView is an immutable UI/telemetry snapshot of an active or completed transfer.
type TransferView struct {
	TransferID       string            `json:"transfer_id"`
	ShareID          string            `json:"share_id,omitempty"`
	Mode             TransferMode      `json:"mode"`
	Direction        TransferDirection `json:"direction"`
	PeerID           uint64            `json:"peer_id,string"`
	PeerName         string            `json:"peer_name,omitempty"`
	Name             string            `json:"name"`
	Kind             string            `json:"kind"`
	DestDir          string            `json:"dest_dir,omitempty"`
	State            TransferState     `json:"state"`
	TransferredBytes int64             `json:"transferred_bytes"`
	SkippedBytes     int64             `json:"skipped_bytes"`
	TotalBytes       int64             `json:"total_bytes"`
	CompletedFiles   int               `json:"completed_files"`
	TotalFiles       int               `json:"total_files"`
	SkippedChunks    int               `json:"skipped_chunks"`
	BytesPerSec      float64           `json:"bytes_per_sec"`
	ETASeconds       int64             `json:"eta_seconds,omitempty"`
	Route            RouteKind         `json:"route"`
	PathBadge        string            `json:"path_badge"`
	Warning          string            `json:"warning,omitempty"`
	Error            string            `json:"error,omitempty"`
	UpdatedAt        time.Time         `json:"updated_at"`
}

// ManagerConfig configures a unified transfer Manager.
type ManagerConfig struct {
	LocalPeerID        uint64
	LocalName          string
	LocalRole          protocol.Role
	TopologyMode       protocol.TopologyMode
	HubPeerID          uint64
	BindIP             string
	Send               SignalingSender
	Shortcut           ShortcutController
	PeerLookup         PeerLookupFunc
	PeerName           func(peerID uint64) string
	ShortcutThreshold  int64
	ChunkSize          int64
	MaxConcurrentServe int
	GameProtect        bool
	OnProgress         func(TransferView)
	OnOffer            func(protocol.TransferOffer)
	OnShelfSync        func(protocol.ShelfSyncEvent)
	OnShelfPullRequest func(protocol.ShelfPullRequest)
}

type outgoingOffer struct {
	transferID   string
	targetPeerID uint64
	localPath    string
	manifest     *Manifest
	grantToken   string
}

type localShelfEntry struct {
	item      protocol.ShelfItem
	localPath string
	manifest  *Manifest
}

const (
	maxPendingOffers   = 64
	maxPendingPullReqs = 64
)

type managedTransfer struct {
	view             TransferView
	destDir          string
	saveDir          string
	baseURL          string
	token            string
	shareID          string
	expectedRootHash string
	remotePeerID     uint64
	incrementalSync  bool
	pausedByUser     bool
	canceledByUsr    bool
	grantRetried     bool
	cancel           context.CancelFunc
	limiter          *RateLimiter
	doneCh           chan struct{}
	doneClosed       bool
	manifest         *Manifest
	speed            speedEstimator
	lastSendEmit     time.Time
}

// Manager coordinates Direct 1-to-1 Push/Offer transfers, Room Shared Shelf publishing/pulling,
// on-demand Guest<->Guest Shortcut negotiation, path-aware rate limiting, and progress reporting.
type Manager struct {
	cfg    ManagerConfig
	server *Server
	client *Client

	ctx    context.Context
	cancel context.CancelFunc

	topoMu       sync.RWMutex
	topologyMode protocol.TopologyMode
	ownerPeerID  uint64
	hubPeerID    uint64

	mu              sync.Mutex
	send            SignalingSender
	userRateLimit   int64
	gameProtect     bool
	closed          bool
	serverStarted   bool
	transfers       map[string]*managedTransfer
	outgoingOffers  map[string]*outgoingOffer
	pendingOffers   map[string]protocol.TransferOffer
	localShelf      map[string]*localShelfEntry
	roomShelf       []protocol.ShelfItem
	shelfHostOnly   bool
	pendingPullReqs map[string]protocol.ShelfPullRequest
	activePullWG    sync.WaitGroup
}

// NewManager creates a unified transfer Manager.
func NewManager(cfg ManagerConfig) *Manager {
	if cfg.ShortcutThreshold <= 0 {
		cfg.ShortcutThreshold = ShortcutThresholdBytes
	}
	if cfg.ChunkSize <= 0 {
		cfg.ChunkSize = DefaultChunkSize
	}
	if cfg.MaxConcurrentServe <= 0 {
		cfg.MaxConcurrentServe = DefaultMaxConcurrentDownloads
	}

	ctx, cancel := context.WithCancel(context.Background())
	m := &Manager{
		cfg:             cfg,
		server:          NewServer(cfg.MaxConcurrentServe),
		client:          NewClient(),
		ctx:             ctx,
		cancel:          cancel,
		topologyMode:    cfg.TopologyMode,
		hubPeerID:       cfg.HubPeerID,
		send:            cfg.Send,
		gameProtect:     cfg.GameProtect,
		transfers:       make(map[string]*managedTransfer),
		outgoingOffers:  make(map[string]*outgoingOffer),
		pendingOffers:   make(map[string]protocol.TransferOffer),
		localShelf:      make(map[string]*localShelfEntry),
		pendingPullReqs: make(map[string]protocol.ShelfPullRequest),
	}
	m.server.SetActivityHook(m.handleServerActivity)
	return m
}

// SetTopology dynamically updates the room's active topology (Star vs Mesh) and designated
// Star Hub / Room Owner without restarting active transfers.
func (m *Manager) SetTopology(mode protocol.TopologyMode, ownerPeerID, hubPeerID uint64) {
	m.topoMu.Lock()
	if mode != "" {
		m.topologyMode = mode
	}
	if ownerPeerID != 0 {
		m.ownerPeerID = ownerPeerID
	}
	m.hubPeerID = hubPeerID
	m.topoMu.Unlock()
}

// handleServerActivity runs whenever the local transfer server serves a manifest, chunk, or bundle:
// 1. Touches the responder's Guest<->Guest shortcut so long >60s transfers never get reaped.
// 2. Updates the sender's DirectionSend TransferView live with rolling EWMA speed & ETA.
func (m *Manager) handleServerActivity(g Grant, bytesServed int64) {
	if m.cfg.Shortcut != nil && g.PeerID != 0 {
		m.cfg.Shortcut.Touch(g.PeerID)
	}
	if g.TransferID == "" || bytesServed <= 0 {
		return
	}

	now := time.Now()
	var (
		snap         TransferView
		shouldEmit   bool
		remotePeerID uint64
		gameProtect  bool
		needRefresh  bool
	)

	m.mu.Lock()
	if mt, ok := m.transfers[g.TransferID]; ok && mt.view.Direction == DirectionSend && mt.view.State == StateTransferring {
		mt.view.TransferredBytes += bytesServed
		if mt.view.TotalBytes > 0 && mt.view.TransferredBytes > mt.view.TotalBytes {
			mt.view.TransferredBytes = mt.view.TotalBytes
		}
		mt.speed.add(bytesServed, now)
		bps := mt.speed.sample(now)
		mt.view.BytesPerSec = bps
		mt.view.ETASeconds = estimateETASeconds(mt.view.TotalBytes, mt.view.TransferredBytes+mt.view.SkippedBytes, bps)
		mt.view.UpdatedAt = now

		if mt.lastSendEmit.IsZero() || now.Sub(mt.lastSendEmit) >= 50*time.Millisecond ||
			(mt.view.TotalBytes > 0 && mt.view.TransferredBytes >= mt.view.TotalBytes) {
			mt.lastSendEmit = now
			remotePeerID = mt.remotePeerID
			if remotePeerID == 0 {
				remotePeerID = mt.view.PeerID
			}
			gameProtect = m.gameProtect
			needRefresh = remotePeerID != 0
			snap = mt.view
			shouldEmit = true
		}
	}
	m.mu.Unlock()

	if needRefresh {
		route, policy, _ := m.resolveLiveRoute(remotePeerID, gameProtect)
		m.mu.Lock()
		if mt, ok := m.transfers[g.TransferID]; ok && mt.view.Direction == DirectionSend && mt.view.State == StateTransferring {
			if mt.view.Route != route || mt.view.PathBadge != policy.FullBadge || mt.view.Warning != policy.Warning {
				mt.view.Route = route
				mt.view.PathBadge = policy.FullBadge
				mt.view.Warning = policy.Warning
			}
			snap = mt.view
		}
		m.mu.Unlock()
	}

	if shouldEmit {
		m.emitProgress(snap)
	}
}

// Start binds and starts the local virtual-IP transfer HTTP server.
func (m *Manager) Start() error {
	return m.ensureServerStarted()
}

// ServerPort returns the listening TCP port of the local transfer server (0 if not started).
func (m *Manager) ServerPort() uint16 {
	return m.server.Port()
}

// ServerBaseURL returns the local transfer server HTTP base URL.
func (m *Manager) ServerBaseURL() string {
	return m.server.BaseURL()
}

// ActiveShelfDownloads returns the number of active remote download sessions grouped by ShareID.
func (m *Manager) ActiveShelfDownloads() map[string]int {
	return m.server.ActiveDownloadsByShare()
}

// SetSignalingSender replaces the signaling sender (e.g., after reconnect).
func (m *Manager) SetSignalingSender(fn SignalingSender) {
	m.mu.Lock()
	m.send = fn
	m.mu.Unlock()
}

// SetRateLimit updates the global upload/download rate limit (<= 0 for policy default) and GameProtect toggle.
func (m *Manager) SetRateLimit(maxBytesPerSec int64, gameProtect bool) {
	if maxBytesPerSec < 0 {
		maxBytesPerSec = 0
	}
	m.server.SetUploadRateLimit(maxBytesPerSec)

	m.mu.Lock()
	m.userRateLimit = maxBytesPerSec
	m.gameProtect = gameProtect
	for _, mt := range m.transfers {
		if mt.limiter != nil && mt.view.State == StateTransferring {
			eff := effectiveLimit(mt.view.Route, maxBytesPerSec, gameProtect)
			mt.limiter.SetLimit(eff)
		}
	}
	m.mu.Unlock()
}

func (m *Manager) ensureServerStarted() error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return errors.New("transfer manager closed")
	}
	if m.serverStarted {
		m.mu.Unlock()
		return nil
	}
	bindIP := m.cfg.BindIP
	m.mu.Unlock()

	if _, err := m.server.Serve(bindIP); err != nil {
		return err
	}
	m.mu.Lock()
	m.serverStarted = true
	m.mu.Unlock()
	return nil
}

func (m *Manager) sendSignal(msgType protocol.MessageType, payload any) error {
	m.mu.Lock()
	fn := m.send
	m.mu.Unlock()
	if fn == nil {
		return errors.New("signaling sender not configured")
	}
	return fn(msgType, payload)
}

func (m *Manager) lookupPeerName(peerID uint64) string {
	if m.cfg.PeerName == nil || peerID == 0 {
		return ""
	}
	return m.cfg.PeerName(peerID)
}

// --- Direct 1-to-1 Push / Offer ---

// SendToPeer scans localPath, registers an outgoing offer, and sends MsgTransferOffer to targetPeerID.
func (m *Manager) SendToPeer(ctx context.Context, targetPeerID uint64, localPath string) (string, error) {
	if targetPeerID == 0 {
		return "", errors.New("target peer ID is required")
	}
	if err := m.ensureServerStarted(); err != nil {
		return "", err
	}
	idSuffix, err := generateRandomToken(6)
	if err != nil {
		return "", err
	}
	transferID := "tr_" + idSuffix

	manifest, err := BuildManifest(ctx, transferID, localPath, m.cfg.ChunkSize)
	if err != nil {
		return "", err
	}

	route, policy := m.initialRoutePolicy(targetPeerID, false)
	now := time.Now()
	view := TransferView{
		TransferID: transferID,
		Mode:       ModeDirect,
		Direction:  DirectionSend,
		PeerID:     targetPeerID,
		PeerName:   m.lookupPeerName(targetPeerID),
		Name:       manifest.Name,
		Kind:       manifest.Kind,
		State:      StatePending,
		TotalBytes: manifest.TotalBytes,
		TotalFiles: manifest.FileCount,
		Route:      route,
		PathBadge:  policy.FullBadge,
		Warning:    policy.Warning,
		UpdatedAt:  now,
	}

	m.mu.Lock()
	m.outgoingOffers[transferID] = &outgoingOffer{
		transferID:   transferID,
		targetPeerID: targetPeerID,
		localPath:    localPath,
		manifest:     manifest,
	}
	m.transfers[transferID] = &managedTransfer{
		view:         view,
		remotePeerID: targetPeerID,
		manifest:     manifest,
		doneCh:       make(chan struct{}),
		speed:        newSpeedEstimator(now),
	}
	m.mu.Unlock()

	offer := protocol.TransferOffer{
		TransferID: transferID,
		FromPeerID: m.cfg.LocalPeerID,
		FromName:   m.cfg.LocalName,
		TargetID:   targetPeerID,
		Name:       manifest.Name,
		Kind:       manifest.Kind,
		TotalBytes: manifest.TotalBytes,
		FileCount:  manifest.FileCount,
		RootHash:   manifest.RootHash,
	}
	if err := m.sendSignal(protocol.MsgTransferOffer, offer); err != nil {
		m.mu.Lock()
		delete(m.outgoingOffers, transferID)
		if mt, ok := m.transfers[transferID]; ok {
			mt.view.State = StateFailed
			mt.view.Error = err.Error()
			closeTransferDoneLocked(mt)
		}
		m.mu.Unlock()
		return "", err
	}

	m.emitProgress(view)
	return transferID, nil
}

// HandleOffer stores an incoming 1-to-1 TransferOffer and notifies OnOffer.
func (m *Manager) HandleOffer(offer protocol.TransferOffer) {
	if offer.TransferID == "" || offer.FromPeerID == 0 {
		return
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	if _, active := m.transfers[offer.TransferID]; active {
		m.mu.Unlock()
		return
	}
	if _, dup := m.pendingOffers[offer.TransferID]; dup {
		m.mu.Unlock()
		return
	}
	if len(m.pendingOffers) >= maxPendingOffers {
		m.mu.Unlock()
		return
	}
	m.pendingOffers[offer.TransferID] = offer
	cb := m.cfg.OnOffer
	m.mu.Unlock()

	if cb != nil {
		cb(offer)
	}
}

// AcceptOffer accepts a pending incoming TransferOffer and saves into saveDir.
func (m *Manager) AcceptOffer(transferID, saveDir string) error {
	return m.AcceptOfferIncremental(transferID, saveDir, false)
}

// AcceptOfferIncremental accepts a pending TransferOffer; when incremental is true for a directory,
// files are synced directly into saveDir instead of saveDir/<offer.Name>.
func (m *Manager) AcceptOfferIncremental(transferID, saveDir string, incremental bool) error {
	if saveDir == "" {
		return errors.New("save directory is required")
	}

	m.mu.Lock()
	offer, ok := m.pendingOffers[transferID]
	if !ok {
		m.mu.Unlock()
		return fmt.Errorf("transfer offer %q not found", transferID)
	}
	destDir := saveDir
	if offer.Kind == "directory" && !incremental {
		joined, err := roomcrypto.SafeJoinPath(saveDir, offer.Name)
		if err != nil {
			m.mu.Unlock()
			return fmt.Errorf("unsafe offer name %q: %w", offer.Name, err)
		}
		destDir = joined
	}
	if err := m.checkActiveReceiveTargetConflictLocked(destDir, offer.Kind, offer.Name); err != nil {
		m.mu.Unlock()
		return err
	}
	delete(m.pendingOffers, transferID)

	route, policy := m.initialRoutePolicyLocked(offer.FromPeerID, false)
	view := TransferView{
		TransferID: offer.TransferID,
		Mode:       ModeDirect,
		Direction:  DirectionReceive,
		PeerID:     offer.FromPeerID,
		PeerName:   offer.FromName,
		Name:       offer.Name,
		Kind:       offer.Kind,
		DestDir:    destDir,
		State:      StatePending,
		TotalBytes: offer.TotalBytes,
		TotalFiles: offer.FileCount,
		Route:      route,
		PathBadge:  policy.FullBadge,
		Warning:    policy.Warning,
		UpdatedAt:  time.Now(),
	}
	m.transfers[offer.TransferID] = &managedTransfer{
		view:             view,
		destDir:          destDir,
		saveDir:          saveDir,
		expectedRootHash: offer.RootHash,
		remotePeerID:     offer.FromPeerID,
		incrementalSync:  incremental,
		doneCh:           make(chan struct{}),
	}
	m.mu.Unlock()

	if err := m.sendSignal(protocol.MsgTransferAccept, protocol.TransferAccept{
		TransferID: offer.TransferID,
		FromPeerID: m.cfg.LocalPeerID,
		TargetID:   offer.FromPeerID,
	}); err != nil {
		m.failTransfer(offer.TransferID, err.Error())
		return err
	}

	m.emitProgress(view)
	return nil
}

// RejectOffer declines a pending incoming TransferOffer.
func (m *Manager) RejectOffer(transferID, reason string) error {
	m.mu.Lock()
	offer, ok := m.pendingOffers[transferID]
	if !ok {
		m.mu.Unlock()
		return fmt.Errorf("transfer offer %q not found", transferID)
	}
	delete(m.pendingOffers, transferID)
	m.mu.Unlock()

	return m.sendSignal(protocol.MsgTransferReject, protocol.TransferReject{
		TransferID: offer.TransferID,
		FromPeerID: m.cfg.LocalPeerID,
		TargetID:   offer.FromPeerID,
		Reason:     reason,
	})
}

// HandleAccept handles receiver acceptance on the sender side by creating a one-time server grant
// and sending MsgTransferReady with the virtual-IP HTTP endpoint and token.
func (m *Manager) HandleAccept(evt protocol.TransferAccept) {
	if err := m.ensureServerStarted(); err != nil {
		return
	}

	m.mu.Lock()
	offer, ok := m.outgoingOffers[evt.TransferID]
	if !ok || (evt.FromPeerID != 0 && offer.targetPeerID != 0 && evt.FromPeerID != offer.targetPeerID) {
		m.mu.Unlock()
		return
	}
	m.mu.Unlock()

	token, err := m.server.RegisterGrant(Grant{
		TransferID: offer.transferID,
		BasePath:   offer.localPath,
		Manifest:   offer.manifest,
		PeerID:     offer.targetPeerID,
	})
	if err != nil {
		m.failTransfer(evt.TransferID, err.Error())
		return
	}

	now := time.Now()
	liveRoute, livePolicy, _ := m.resolveLiveRoute(offer.targetPeerID, m.isGameProtect())
	m.mu.Lock()
	offer.grantToken = token
	var view TransferView
	if mt, exists := m.transfers[evt.TransferID]; exists {
		mt.view.State = StateTransferring
		mt.view.Route = liveRoute
		mt.view.PathBadge = livePolicy.FullBadge
		mt.view.Warning = livePolicy.Warning
		mt.view.UpdatedAt = now
		mt.speed = newSpeedEstimator(now)
		view = mt.view
	}
	m.mu.Unlock()

	_ = m.sendSignal(protocol.MsgTransferReady, protocol.TransferReady{
		TransferID:    offer.transferID,
		FromPeerID:    m.cfg.LocalPeerID,
		TargetID:      offer.targetPeerID,
		VirtualIP:     m.server.BindIP(),
		Port:          m.server.Port(),
		TransferToken: token,
	})
	if view.TransferID != "" {
		m.emitProgress(view)
	}
}

// HandleReject handles receiver rejection on the sender side.
func (m *Manager) HandleReject(evt protocol.TransferReject) {
	m.mu.Lock()
	offer, ok := m.outgoingOffers[evt.TransferID]
	if ok && evt.FromPeerID != 0 && offer.targetPeerID != 0 && evt.FromPeerID != offer.targetPeerID {
		m.mu.Unlock()
		return
	}
	mt := m.transfers[evt.TransferID]
	if mt != nil && evt.FromPeerID != 0 && mt.view.PeerID != 0 && evt.FromPeerID != mt.view.PeerID {
		m.mu.Unlock()
		return
	}
	delete(m.outgoingOffers, evt.TransferID)
	var view TransferView
	if mt != nil {
		mt.view.State = StateCanceled
		mt.view.Error = evt.Reason
		mt.view.BytesPerSec = 0
		mt.view.ETASeconds = 0
		mt.view.UpdatedAt = time.Now()
		closeTransferDoneLocked(mt)
		view = mt.view
	}
	m.mu.Unlock()

	if ok && offer.grantToken != "" {
		m.server.RevokeGrant(offer.grantToken)
	}
	if view.TransferID != "" {
		m.emitProgress(view)
	}
}

// HandleReady validates the sender's virtual IP against the SSRF guard and starts pulling
// an accepted 1-to-1 transfer.
func (m *Manager) HandleReady(evt protocol.TransferReady) {
	if evt.TransferID == "" || evt.VirtualIP == "" || evt.Port == 0 || evt.TransferToken == "" {
		return
	}
	m.mu.Lock()
	mt, ok := m.transfers[evt.TransferID]
	if !ok || mt.view.Direction != DirectionReceive || mt.view.Mode != ModeDirect ||
		(evt.FromPeerID != 0 && mt.remotePeerID != 0 && evt.FromPeerID != mt.remotePeerID) {
		m.mu.Unlock()
		return
	}
	m.mu.Unlock()

	ip, allowed := parseAllowedTransferIP(evt.VirtualIP, m.cfg.BindIP)
	if !allowed {
		m.failTransfer(evt.TransferID, fmt.Sprintf("rejected non-virtual transfer IP %q", evt.VirtualIP))
		return
	}
	baseURL := "http://" + net.JoinHostPort(ip.String(), strconv.Itoa(int(evt.Port)))
	m.runReceiveTransfer(evt.TransferID, baseURL, evt.TransferToken)
}

// HandleTransferDone processes a receiver's completion or failure notification on the sender side:
// marks the sender's DirectionSend TransferView completed/failed, immediately revokes the grant
// token, closes doneCh, and emits OnProgress.
func (m *Manager) HandleTransferDone(evt protocol.TransferDone) {
	if evt.TransferID == "" {
		return
	}

	m.mu.Lock()
	offer := m.outgoingOffers[evt.TransferID]
	mt := m.transfers[evt.TransferID]

	if mt != nil && mt.view.Direction == DirectionSend &&
		evt.FromPeerID != 0 && mt.view.PeerID != 0 && evt.FromPeerID != mt.view.PeerID {
		m.mu.Unlock()
		return
	}
	delete(m.outgoingOffers, evt.TransferID)

	var view TransferView
	if mt != nil && mt.view.Direction == DirectionSend {
		if evt.OK {
			mt.view.State = StateCompleted
			mt.view.TransferredBytes = evt.TransferredBytes
			mt.view.SkippedBytes = evt.SkippedBytes
			mt.view.CompletedFiles = mt.view.TotalFiles
			mt.view.Error = ""
		} else {
			mt.view.State = StateFailed
			if evt.TransferredBytes > mt.view.TransferredBytes {
				mt.view.TransferredBytes = evt.TransferredBytes
			}
			if evt.SkippedBytes > 0 {
				mt.view.SkippedBytes = evt.SkippedBytes
			}
			mt.view.Error = evt.Error
		}
		mt.view.BytesPerSec = 0
		mt.view.ETASeconds = 0
		mt.view.UpdatedAt = time.Now()
		closeTransferDoneLocked(mt)
		view = mt.view
	}
	m.mu.Unlock()

	if offer != nil && offer.grantToken != "" {
		m.server.RevokeGrant(offer.grantToken)
	}
	m.server.RevokeByTransferID(evt.TransferID)

	if view.TransferID != "" {
		m.emitProgress(view)
	}
}

// HandleCancel cancels an active transfer upon receiving MsgTransferCancel from the peer.
func (m *Manager) HandleCancel(evt protocol.TransferCancel) {
	if evt.TransferID == "" {
		return
	}
	m.mu.Lock()
	mt := m.transfers[evt.TransferID]
	offer := m.outgoingOffers[evt.TransferID]
	if mt != nil && evt.FromPeerID != 0 && mt.view.PeerID != 0 && evt.FromPeerID != mt.view.PeerID {
		m.mu.Unlock()
		return
	}
	if offer != nil && evt.FromPeerID != 0 && offer.targetPeerID != 0 && evt.FromPeerID != offer.targetPeerID {
		m.mu.Unlock()
		return
	}
	if po, hasPending := m.pendingOffers[evt.TransferID]; hasPending {
		if evt.FromPeerID == 0 || po.FromPeerID == 0 || evt.FromPeerID == po.FromPeerID {
			delete(m.pendingOffers, evt.TransferID)
		}
	}
	delete(m.outgoingOffers, evt.TransferID)

	var (
		cancelFn  context.CancelFunc
		view      TransferView
		destDir   string
		kind      string
		name      string
		manifest  *Manifest
		direction TransferDirection
	)
	if mt != nil {
		mt.canceledByUsr = true
		cancelFn = mt.cancel
		destDir = mt.destDir
		kind = mt.view.Kind
		name = mt.view.Name
		manifest = mt.manifest
		direction = mt.view.Direction
		if cancelFn == nil {
			mt.view.State = StateCanceled
			mt.view.Error = evt.Reason
			mt.view.BytesPerSec = 0
			mt.view.ETASeconds = 0
			mt.view.UpdatedAt = time.Now()
			closeTransferDoneLocked(mt)
		}
		view = mt.view
	}
	m.mu.Unlock()

	if cancelFn != nil {
		cancelFn()
	} else if direction == DirectionReceive && destDir != "" {
		cleanupTransferTempFiles(destDir, evt.TransferID, kind, name, manifest)
	}
	if offer != nil && offer.grantToken != "" {
		m.server.RevokeGrant(offer.grantToken)
	}
	m.server.RevokeByTransferID(evt.TransferID)
	if cancelFn == nil && view.TransferID != "" {
		m.emitProgress(view)
	}
}

// --- Room Shared Shelf ---

// PublishToShelf scans localPath, caches its manifest locally, and publishes metadata to the room shelf.
func (m *Manager) PublishToShelf(ctx context.Context, localPath, category, note string, requireAck bool) (protocol.ShelfItem, error) {
	if err := m.ensureServerStarted(); err != nil {
		return protocol.ShelfItem{}, err
	}
	idSuffix, err := generateRandomToken(6)
	if err != nil {
		return protocol.ShelfItem{}, err
	}
	shareID := "sh_" + idSuffix

	manifest, err := BuildManifest(ctx, shareID, localPath, m.cfg.ChunkSize)
	if err != nil {
		return protocol.ShelfItem{}, err
	}

	item := protocol.ShelfItem{
		ShareID:     shareID,
		OwnerPeerID: m.cfg.LocalPeerID,
		OwnerName:   m.cfg.LocalName,
		OwnerIP:     m.server.BindIP(),
		Name:        manifest.Name,
		Kind:        manifest.Kind,
		Category:    category,
		Note:        note,
		TotalBytes:  manifest.TotalBytes,
		FileCount:   manifest.FileCount,
		RootHash:    manifest.RootHash,
		RequireAck:  requireAck,
		OwnerOnline: true,
		PublishedAt: time.Now().UnixMilli(),
	}

	m.mu.Lock()
	m.localShelf[shareID] = &localShelfEntry{
		item:      item,
		localPath: localPath,
		manifest:  manifest,
	}
	m.mu.Unlock()

	if err := m.sendSignal(protocol.MsgShelfPublish, protocol.ShelfPublishRequest{
		Item: item,
	}); err != nil {
		m.mu.Lock()
		delete(m.localShelf, shareID)
		m.mu.Unlock()
		return protocol.ShelfItem{}, err
	}
	return item, nil
}

// UnpublishFromShelf removes a locally published shelf item and revokes its active grants.
func (m *Manager) UnpublishFromShelf(shareID string) error {
	m.mu.Lock()
	delete(m.localShelf, shareID)
	m.mu.Unlock()
	m.server.RevokeByShareID(shareID)

	return m.sendSignal(protocol.MsgShelfUnpublish, protocol.ShelfUnpublishRequest{
		ShareID: shareID,
	})
}

// HandleShelfSync updates the cached room shelf list from a server ShelfSyncEvent.
func (m *Manager) HandleShelfSync(evt protocol.ShelfSyncEvent) {
	items := make([]protocol.ShelfItem, len(evt.Items))
	copy(items, evt.Items)

	m.mu.Lock()
	m.roomShelf = items
	m.shelfHostOnly = evt.HostOnly
	cb := m.cfg.OnShelfSync
	m.mu.Unlock()

	if cb != nil {
		cb(evt)
	}
}

// ListShelf returns a copy of the latest synchronized room shared shelf items.
func (m *Manager) ListShelf() []protocol.ShelfItem {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]protocol.ShelfItem, len(m.roomShelf))
	copy(out, m.roomShelf)
	return out
}

// DownloadFromShelf requests a pull grant from the owner of shareID and prepares to pull into saveDir.
// When incrementalSync is true (or item is a single file), files are synced directly into saveDir.
func (m *Manager) DownloadFromShelf(shareID, saveDir string, incrementalSync bool) (string, error) {
	if saveDir == "" {
		return "", errors.New("save directory is required")
	}

	m.mu.Lock()
	var (
		item  protocol.ShelfItem
		found bool
	)
	for _, it := range m.roomShelf {
		if it.ShareID == shareID {
			item = it
			found = true
			break
		}
	}
	if !found {
		if local, ok := m.localShelf[shareID]; ok {
			item = local.item
			found = true
		}
	}
	if !found {
		m.mu.Unlock()
		return "", fmt.Errorf("shelf item %q not found", shareID)
	}

	destDir := saveDir
	if item.Kind == "directory" && !incrementalSync {
		joined, err := roomcrypto.SafeJoinPath(saveDir, item.Name)
		if err != nil {
			m.mu.Unlock()
			return "", fmt.Errorf("unsafe shelf item name %q: %w", item.Name, err)
		}
		destDir = joined
	}
	if err := m.checkActiveReceiveTargetConflictLocked(destDir, item.Kind, item.Name); err != nil {
		m.mu.Unlock()
		return "", err
	}

	idSuffix, err := generateRandomToken(6)
	if err != nil {
		m.mu.Unlock()
		return "", err
	}
	pullID := "pl_" + idSuffix

	route, policy := m.initialRoutePolicyLocked(item.OwnerPeerID, false)
	view := TransferView{
		TransferID: pullID,
		ShareID:    item.ShareID,
		Mode:       ModeShelf,
		Direction:  DirectionReceive,
		PeerID:     item.OwnerPeerID,
		PeerName:   item.OwnerName,
		Name:       item.Name,
		Kind:       item.Kind,
		DestDir:    destDir,
		State:      StatePending,
		TotalBytes: item.TotalBytes,
		TotalFiles: item.FileCount,
		Route:      route,
		PathBadge:  policy.FullBadge,
		Warning:    policy.Warning,
		UpdatedAt:  time.Now(),
	}
	m.transfers[pullID] = &managedTransfer{
		view:             view,
		destDir:          destDir,
		saveDir:          saveDir,
		shareID:          item.ShareID,
		expectedRootHash: item.RootHash,
		remotePeerID:     item.OwnerPeerID,
		incrementalSync:  incrementalSync,
		doneCh:           make(chan struct{}),
	}
	m.mu.Unlock()

	if err := m.sendSignal(protocol.MsgShelfPullRequest, protocol.ShelfPullRequest{
		PullID:      pullID,
		ShareID:     item.ShareID,
		OwnerPeerID: item.OwnerPeerID,
		FromPeerID:  m.cfg.LocalPeerID,
		FromName:    m.cfg.LocalName,
	}); err != nil {
		m.failTransfer(pullID, err.Error())
		return "", err
	}

	m.emitProgress(view)
	return pullID, nil
}

// HandleShelfPullRequest handles an incoming download request for a locally published shelf item.
// If !RequireAck and under concurrency limit, it automatically grants the pull;
// if RequireAck is true, it stores the request and notifies OnShelfPullRequest for manual RespondShelfPull.
func (m *Manager) HandleShelfPullRequest(req protocol.ShelfPullRequest) {
	if req.PullID == "" || req.ShareID == "" {
		return
	}
	if err := m.ensureServerStarted(); err != nil {
		_ = m.sendSignal(protocol.MsgShelfPullDeny, protocol.ShelfPullDeny{
			PullID:       req.PullID,
			ShareID:      req.ShareID,
			TargetPeerID: req.FromPeerID,
			Reason:       "server_unavailable",
		})
		return
	}

	m.mu.Lock()
	entry, ok := m.localShelf[req.ShareID]
	if !ok {
		m.mu.Unlock()
		_ = m.sendSignal(protocol.MsgShelfPullDeny, protocol.ShelfPullDeny{
			PullID:       req.PullID,
			ShareID:      req.ShareID,
			TargetPeerID: req.FromPeerID,
			Reason:       "not_found",
		})
		return
	}
	if entry.item.RequireAck {
		if _, dup := m.pendingPullReqs[req.PullID]; dup || len(m.pendingPullReqs) >= maxPendingPullReqs {
			m.mu.Unlock()
			return
		}
		m.pendingPullReqs[req.PullID] = req
		cb := m.cfg.OnShelfPullRequest
		m.mu.Unlock()
		if cb != nil {
			cb(req)
		}
		return
	}
	m.mu.Unlock()

	if m.server.ActiveDownloadCount() >= m.server.MaxConcurrent() {
		_ = m.sendSignal(protocol.MsgShelfPullDeny, protocol.ShelfPullDeny{
			PullID:       req.PullID,
			ShareID:      req.ShareID,
			TargetPeerID: req.FromPeerID,
			Reason:       "concurrency_limit",
		})
		return
	}
	_ = m.issueShelfGrant(req, entry)
}

// RespondShelfPull manually approves or denies a pending RequireAck shelf pull request.
func (m *Manager) RespondShelfPull(pullID string, allow bool, reason string) error {
	m.mu.Lock()
	req, ok := m.pendingPullReqs[pullID]
	if !ok {
		m.mu.Unlock()
		return fmt.Errorf("shelf pull request %q not found", pullID)
	}
	delete(m.pendingPullReqs, pullID)
	entry := m.localShelf[req.ShareID]
	m.mu.Unlock()

	if !allow || entry == nil {
		if reason == "" {
			if entry == nil {
				reason = "not_found"
			} else {
				reason = "denied"
			}
		}
		return m.sendSignal(protocol.MsgShelfPullDeny, protocol.ShelfPullDeny{
			PullID:       req.PullID,
			ShareID:      req.ShareID,
			TargetPeerID: req.FromPeerID,
			Reason:       reason,
		})
	}
	return m.issueShelfGrant(req, entry)
}

func (m *Manager) issueShelfGrant(req protocol.ShelfPullRequest, entry *localShelfEntry) error {
	if err := m.ensureServerStarted(); err != nil {
		return err
	}
	token, err := m.server.RegisterGrant(Grant{
		TransferID: req.PullID,
		ShareID:    req.ShareID,
		BasePath:   entry.localPath,
		Manifest:   entry.manifest,
		PeerID:     req.FromPeerID,
	})
	if err != nil {
		return err
	}
	return m.sendSignal(protocol.MsgShelfPullGrant, protocol.ShelfPullGrant{
		PullID:        req.PullID,
		ShareID:       req.ShareID,
		OwnerPeerID:   m.cfg.LocalPeerID,
		TargetPeerID:  req.FromPeerID,
		VirtualIP:     m.server.BindIP(),
		Port:          m.server.Port(),
		TransferToken: token,
	})
}

// HandleShelfPullGrant validates the owner's virtual IP against the SSRF guard and starts pulling.
func (m *Manager) HandleShelfPullGrant(grant protocol.ShelfPullGrant) {
	if grant.PullID == "" || grant.VirtualIP == "" || grant.Port == 0 || grant.TransferToken == "" {
		return
	}
	m.mu.Lock()
	mt, ok := m.transfers[grant.PullID]
	if !ok || mt.view.Direction != DirectionReceive || mt.view.Mode != ModeShelf ||
		(grant.OwnerPeerID != 0 && mt.remotePeerID != 0 && grant.OwnerPeerID != mt.remotePeerID) ||
		(grant.ShareID != "" && mt.shareID != "" && grant.ShareID != mt.shareID) {
		m.mu.Unlock()
		return
	}
	m.mu.Unlock()

	ip, allowed := parseAllowedTransferIP(grant.VirtualIP, m.cfg.BindIP)
	if !allowed {
		m.failTransfer(grant.PullID, fmt.Sprintf("rejected non-virtual transfer IP %q", grant.VirtualIP))
		return
	}
	baseURL := "http://" + net.JoinHostPort(ip.String(), strconv.Itoa(int(grant.Port)))
	m.runReceiveTransfer(grant.PullID, baseURL, grant.TransferToken)
}

// HandleShelfPullDeny marks a requested shelf download as failed/denied.
func (m *Manager) HandleShelfPullDeny(deny protocol.ShelfPullDeny) {
	if deny.PullID == "" {
		return
	}
	m.mu.Lock()
	mt, ok := m.transfers[deny.PullID]
	if !ok || mt.view.Mode != ModeShelf || (deny.ShareID != "" && mt.shareID != "" && deny.ShareID != mt.shareID) {
		m.mu.Unlock()
		return
	}
	m.mu.Unlock()

	reason := deny.Reason
	if reason == "" {
		reason = "denied"
	}
	m.failTransfer(deny.PullID, reason)
}

// --- Shared Pull Execution with Shortcut Negotiation & Live Path Badges ---

func (m *Manager) runReceiveTransfer(transferID, baseURL, token string) {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	mt, ok := m.transfers[transferID]
	if !ok || mt.canceledByUsr {
		m.mu.Unlock()
		return
	}
	// Always retain endpoint & token so a paused transfer can later ResumeTransfer.
	mt.baseURL = baseURL
	mt.token = token
	if mt.pausedByUser {
		m.mu.Unlock()
		return
	}
	if mt.cancel != nil {
		// Already actively pulling.
		m.mu.Unlock()
		return
	}
	pullCtx, cancelPull := context.WithCancel(m.ctx)
	mt.cancel = cancelPull
	mt.pausedByUser = false
	myDoneCh := mt.doneCh
	destDir := mt.destDir
	remotePeerID := mt.remotePeerID
	if remotePeerID == 0 {
		remotePeerID = mt.view.PeerID
	}
	totalBytes := mt.view.TotalBytes
	expectedRootHash := mt.expectedRootHash
	userLimit := m.userRateLimit
	gameProtect := m.gameProtect
	mode := mt.view.Mode
	shareID := mt.shareID
	kind := mt.view.Kind
	name := mt.view.Name
	m.mu.Unlock()

	m.activePullWG.Add(1)
	go func() {
		defer m.activePullWG.Done()
		defer cancelPull()

		usedShortcut := false
		route, policy := m.negotiateRoute(pullCtx, transferID, remotePeerID, totalBytes)
		if route == RouteShortcutDirect {
			usedShortcut = true
		}

		// Fix PauseTransfer/CancelTransfer race during StateProbing: verify pullCtx.Err()
		// BEFORE transitioning to StateTransferring or starting HTTP pull.
		m.mu.Lock()
		if pullCtx.Err() != nil || mt.pausedByUser || mt.canceledByUsr || m.closed {
			mt.cancel = nil
			mt.limiter = nil
			manifest := mt.manifest
			canceled := mt.canceledByUsr
			switch {
			case mt.pausedByUser:
				mt.view.State = StatePaused
				mt.view.Error = ""
			case mt.canceledByUsr || errors.Is(pullCtx.Err(), context.Canceled):
				mt.view.State = StateCanceled
				mt.view.Error = ""
			default:
				mt.view.State = StateFailed
				mt.view.Error = pullCtx.Err().Error()
			}
			mt.view.BytesPerSec = 0
			mt.view.ETASeconds = 0
			mt.view.UpdatedAt = time.Now()
			finalView := mt.view
			if canceled && destDir != "" {
				m.mu.Unlock()
				cleanupTransferTempFiles(destDir, transferID, kind, name, manifest)
				m.mu.Lock()
			}
			closeTransferDoneIfMatchLocked(mt, myDoneCh)
			m.mu.Unlock()
			m.emitProgress(finalView)
			return
		}

		// Refresh rate-limit settings after route negotiation so SetRateLimit calls
		// during StateProbing are never lost.
		userLimit = m.userRateLimit
		gameProtect = m.gameProtect
		limiter := NewRateLimiter(effectiveLimit(route, userLimit, gameProtect))
		mt.limiter = limiter
		mt.view.Route = route
		mt.view.PathBadge = policy.FullBadge
		mt.view.Warning = policy.Warning
		mt.view.State = StateTransferring
		mt.view.UpdatedAt = time.Now()
		initView := mt.view
		m.mu.Unlock()
		m.emitProgress(initView)

		var (
			routeMu            sync.Mutex
			shortcutActiveFlag = usedShortcut
			currentRoute       = route
			currentBadge       = policy.FullBadge
			currentWarn        = policy.Warning
		)

		// Keep active /32 shortcut alive during long local incremental disk scans or slow chunks
		// so the 60s idle reaper never tears down a healthy direct transfer mid-flight.
		if usedShortcut && m.cfg.Shortcut != nil && remotePeerID != 0 {
			go func() {
				ticker := time.NewTicker(20 * time.Second)
				defer ticker.Stop()
				for {
					select {
					case <-pullCtx.Done():
						return
					case <-ticker.C:
						routeMu.Lock()
						stillShortcut := shortcutActiveFlag
						routeMu.Unlock()
						if !stillShortcut {
							return
						}
						m.cfg.Shortcut.Touch(remotePeerID)
					}
				}
			}()
		}

		onTouch := func() {
			if remotePeerID == 0 {
				return
			}
			gp := m.isGameProtect()
			ul := m.currentUserRateLimit()

			routeMu.Lock()
			checkShortcut := shortcutActiveFlag
			routeMu.Unlock()

			if checkShortcut && m.cfg.Shortcut != nil {
				m.cfg.Shortcut.Touch(remotePeerID)
				if active, _ := m.cfg.Shortcut.IsDirectActive(remotePeerID); active {
					return
				}
				// Direct shortcut dropped mid-transfer -> clear shortcutActiveFlag so future
				// onTouch calls keep tracking PeerLookup (e.g. Host falling back to VPS Relay).
				_, fbPathKind, hasPeer := m.lookupPeer(remotePeerID)
				fallbackRoute := RouteHostForward
				if hasPeer && fbPathKind == netstack.PathRelay {
					fallbackRoute = RouteVPSRelay
				}
				var (
					changed  bool
					newRoute RouteKind
					newBadge string
					newWarn  string
				)
				routeMu.Lock()
				shortcutActiveFlag = false
				if currentRoute == RouteShortcutDirect {
					fbPolicy := PolicyForRoute(fallbackRoute, gp)
					currentRoute = fallbackRoute
					currentBadge = fbPolicy.FullBadge
					currentWarn = fbPolicy.Warning
					newRoute, newBadge, newWarn = currentRoute, currentBadge, currentWarn
					changed = true
				}
				routeMu.Unlock()
				if changed {
					limiter.SetLimit(effectiveLimit(newRoute, ul, gp))
					m.mu.Lock()
					mt.view.Route = newRoute
					mt.view.PathBadge = newBadge
					mt.view.Warning = newWarn
					mt.view.UpdatedAt = time.Now()
					m.mu.Unlock()
				}
				return
			}

			// Re-check both active /32 shortcut and PeerLookup for ALL non-shortcut routes
			// (including Guest<->Guest upgrading into an active /32 shortcut or Host<->Guest
			// falling back from RouteDirectP2P to RouteVPSRelay) and immediately adjust limiter + PathBadge.
			nextRoute, nextPolicy, isShortcutNow := m.resolveLiveRoute(remotePeerID, gp)

			var (
				changed  bool
				newRoute RouteKind
				newBadge string
				newWarn  string
			)
			routeMu.Lock()
			if isShortcutNow {
				shortcutActiveFlag = true
			}
			if nextRoute != currentRoute {
				currentRoute = nextRoute
				currentBadge = nextPolicy.FullBadge
				currentWarn = nextPolicy.Warning
				newRoute, newBadge, newWarn = currentRoute, currentBadge, currentWarn
				changed = true
			}
			routeMu.Unlock()
			if changed {
				limiter.SetLimit(effectiveLimit(newRoute, ul, gp))
				m.mu.Lock()
				mt.view.Route = newRoute
				mt.view.PathBadge = newBadge
				mt.view.Warning = newWarn
				mt.view.UpdatedAt = time.Now()
				m.mu.Unlock()
			}
		}

		res, err := m.client.Pull(pullCtx, PullOptions{
			TransferID:            transferID,
			BaseURL:               baseURL,
			Token:                 token,
			DestDir:               destDir,
			Concurrency:           policy.Concurrency,
			Limiter:               limiter,
			PathLabel:             policy.FullBadge,
			ExpectedRootHash:      expectedRootHash,
			ExpectedKind:          kind,
			ExpectedName:          name,
			ExpectedTotalBytes:    totalBytes,
			HasExpectedTotalBytes: expectedRootHash != "",
			OnManifest: func(man *Manifest) {
				m.mu.Lock()
				mt.manifest = man
				mt.grantRetried = false
				m.mu.Unlock()
			},
			OnTouch: onTouch,
			OnProgress: func(p Progress) {
				routeMu.Lock()
				r := currentRoute
				badge := currentBadge
				warn := currentWarn
				routeMu.Unlock()

				m.mu.Lock()
				mt.view.TransferredBytes = p.TransferredBytes
				mt.view.SkippedBytes = p.SkippedBytes
				mt.view.TotalBytes = p.TotalBytes
				mt.view.CompletedFiles = p.CompletedFiles
				mt.view.TotalFiles = p.TotalFiles
				mt.view.SkippedChunks = p.SkippedChunks
				mt.view.BytesPerSec = p.BytesPerSec
				mt.view.ETASeconds = p.ETASeconds
				mt.view.Route = r
				mt.view.PathBadge = badge
				mt.view.Warning = warn
				if p.State == StateTransferring {
					mt.view.State = StateTransferring
				}
				mt.view.UpdatedAt = time.Now()
				snap := mt.view
				m.mu.Unlock()
				m.emitProgress(snap)
			},
		})

		// If a resumed shelf transfer hit HTTP 401 (grant expired/revoked while paused),
		// transparently re-request a fresh shelf pull grant once without failing the transfer.
		if err != nil && errors.Is(err, ErrUnauthorized) && mode == ModeShelf && shareID != "" {
			var shouldReRequest bool
			m.mu.Lock()
			if !mt.pausedByUser && !mt.canceledByUsr && !m.closed && !mt.grantRetried {
				mt.grantRetried = true
				mt.cancel = nil
				mt.limiter = nil
				mt.token = ""
				mt.view.State = StatePending
				mt.view.BytesPerSec = 0
				mt.view.ETASeconds = 0
				mt.view.Error = ""
				mt.view.UpdatedAt = time.Now()
				shouldReRequest = true
			}
			pendingView := mt.view
			m.mu.Unlock()

			if shouldReRequest {
				m.emitProgress(pendingView)
				if sigErr := m.sendSignal(protocol.MsgShelfPullRequest, protocol.ShelfPullRequest{
					PullID:      transferID,
					ShareID:     shareID,
					OwnerPeerID: remotePeerID,
					FromPeerID:  m.cfg.LocalPeerID,
					FromName:    m.cfg.LocalName,
				}); sigErr != nil {
					m.failTransfer(transferID, sigErr.Error())
				}
				return
			}
		}

		var (
			finalView      TransferView
			shouldCleanTmp bool
			manifestSnap   *Manifest
			sendDone       bool
			donePayload    protocol.TransferDone
		)

		m.mu.Lock()
		mt.cancel = nil
		mt.limiter = nil
		manifestSnap = mt.manifest
		if err != nil {
			switch {
			case mt.pausedByUser:
				mt.view.State = StatePaused
				mt.view.Error = ""
			case mt.canceledByUsr || errors.Is(err, context.Canceled):
				mt.view.State = StateCanceled
				mt.view.Error = ""
				// Only delete resume .lp-part/.lp-state files on explicit cancel, NOT on Manager.Close() shutdown!
				shouldCleanTmp = mt.canceledByUsr
			default:
				mt.view.State = StateFailed
				mt.view.Error = err.Error()
				if remotePeerID != 0 {
					sendDone = true
					donePayload = protocol.TransferDone{
						TransferID:       transferID,
						FromPeerID:       m.cfg.LocalPeerID,
						TargetID:         remotePeerID,
						TransferredBytes: mt.view.TransferredBytes,
						SkippedBytes:     mt.view.SkippedBytes,
						OK:               false,
						Error:            err.Error(),
					}
				}
			}
			mt.view.BytesPerSec = 0
			mt.view.ETASeconds = 0
		} else {
			mt.view.State = StateCompleted
			mt.view.TransferredBytes = res.TransferredBytes
			mt.view.SkippedBytes = res.SkippedBytes
			mt.view.TotalBytes = res.TotalBytes
			mt.view.CompletedFiles = res.TotalFiles
			mt.view.TotalFiles = res.TotalFiles
			mt.view.SkippedChunks = res.SkippedChunks
			mt.view.ETASeconds = 0
			mt.view.Error = ""
			if remotePeerID != 0 {
				sendDone = true
				donePayload = protocol.TransferDone{
					TransferID:       transferID,
					FromPeerID:       m.cfg.LocalPeerID,
					TargetID:         remotePeerID,
					TransferredBytes: res.TransferredBytes,
					SkippedBytes:     res.SkippedBytes,
					OK:               true,
				}
			}
		}
		mt.view.UpdatedAt = time.Now()
		finalView = mt.view
		m.mu.Unlock()

		// Clean up partial files AFTER Pull has closed all file handles and BEFORE closing doneCh.
		if shouldCleanTmp && destDir != "" {
			cleanupTransferTempFiles(destDir, transferID, kind, name, manifestSnap)
		}

		m.mu.Lock()
		closeTransferDoneIfMatchLocked(mt, myDoneCh)
		m.mu.Unlock()

		if sendDone {
			_ = m.sendSignal(protocol.MsgTransferDone, donePayload)
		}

		m.emitProgress(finalView)
	}()
}

func (m *Manager) isSpokeToSpoke(remotePeerID uint64, remoteRole protocol.Role, hasPeer bool) bool {
	if !hasPeer || remotePeerID == 0 {
		return false
	}
	m.topoMu.RLock()
	mode := m.topologyMode
	hubID := m.hubPeerID
	m.topoMu.RUnlock()
	if mode == protocol.TopologyMesh {
		return false
	}
	if hubID != 0 {
		return m.cfg.LocalPeerID != hubID && remotePeerID != hubID
	}
	return m.cfg.LocalRole == protocol.RoleGuest && remoteRole == protocol.RoleGuest
}

func (m *Manager) negotiateRoute(ctx context.Context, transferID string, remotePeerID uint64, totalBytes int64) (RouteKind, PathPolicy) {
	gameProtect := m.isGameProtect()
	remoteRole, pathKind, hasPeer := m.lookupPeer(remotePeerID)

	isSpokePair := m.isSpokeToSpoke(remotePeerID, remoteRole, hasPeer)
	if isSpokePair {
		// Reuse an already-active /32 direct shortcut regardless of file size so small files
		// never display as HostForward/VPSRelay or get throttled while traversing direct P2P.
		if m.cfg.Shortcut != nil {
			if active, directKind := m.cfg.Shortcut.IsDirectActive(remotePeerID); active && directKind.IsDirect() {
				m.cfg.Shortcut.Touch(remotePeerID)
				return RouteShortcutDirect, PolicyForRoute(RouteShortcutDirect, gameProtect)
			}
		}
		if m.cfg.Shortcut != nil && totalBytes >= m.cfg.ShortcutThreshold {
			m.mu.Lock()
			if mt, ok := m.transfers[transferID]; ok {
				mt.view.State = StateProbing
				mt.view.UpdatedAt = time.Now()
				v := mt.view
				m.mu.Unlock()
				m.emitProgress(v)
			} else {
				m.mu.Unlock()
			}

			ok, directKind := m.cfg.Shortcut.EnsureDirect(ctx, remotePeerID, "file_transfer")
			if ok && directKind.IsDirect() {
				return RouteShortcutDirect, PolicyForRoute(RouteShortcutDirect, gameProtect)
			}
		}
		if pathKind == netstack.PathRelay {
			return RouteVPSRelay, PolicyForRoute(RouteVPSRelay, gameProtect)
		}
		return RouteHostForward, PolicyForRoute(RouteHostForward, gameProtect)
	}

	if hasPeer {
		r := RouteFromPathKind(pathKind, false, false)
		return r, PolicyForRoute(r, gameProtect)
	}
	return RouteDirectP2P, PolicyForRoute(RouteDirectP2P, gameProtect)
}

func (m *Manager) resolveLiveRoute(remotePeerID uint64, gameProtect bool) (RouteKind, PathPolicy, bool) {
	remoteRole, pathKind, hasPeer := m.lookupPeer(remotePeerID)
	isSpokePair := m.isSpokeToSpoke(remotePeerID, remoteRole, hasPeer)
	if isSpokePair {
		if m.cfg.Shortcut != nil {
			if active, directKind := m.cfg.Shortcut.IsDirectActive(remotePeerID); active && directKind.IsDirect() {
				return RouteShortcutDirect, PolicyForRoute(RouteShortcutDirect, gameProtect), true
			}
		}
		if pathKind == netstack.PathRelay {
			return RouteVPSRelay, PolicyForRoute(RouteVPSRelay, gameProtect), false
		}
		return RouteHostForward, PolicyForRoute(RouteHostForward, gameProtect), false
	}
	if hasPeer {
		r := RouteFromPathKind(pathKind, false, false)
		return r, PolicyForRoute(r, gameProtect), false
	}
	return RouteDirectP2P, PolicyForRoute(RouteDirectP2P, gameProtect), false
}

func (m *Manager) initialRoutePolicy(remotePeerID uint64, isShortcut bool) (RouteKind, PathPolicy) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.initialRoutePolicyLocked(remotePeerID, isShortcut)
}

func (m *Manager) initialRoutePolicyLocked(remotePeerID uint64, isShortcut bool) (RouteKind, PathPolicy) {
	if isShortcut {
		return RouteShortcutDirect, PolicyForRoute(RouteShortcutDirect, m.gameProtect)
	}
	route, policy, _ := m.resolveLiveRoute(remotePeerID, m.gameProtect)
	return route, policy
}

func (m *Manager) lookupPeer(peerID uint64) (protocol.Role, netstack.PathKind, bool) {
	if m.cfg.PeerLookup == nil || peerID == 0 {
		return "", netstack.PathUnknown, false
	}
	return m.cfg.PeerLookup(peerID)
}

func (m *Manager) isGameProtect() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.gameProtect
}

func (m *Manager) currentUserRateLimit() int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.userRateLimit
}

// effectiveLimit computes the enforced bytes/sec rate limit for a route.
// For RouteVPSRelay, the VPS relay ceiling (1 MB/s) is strictly enforced as a hard cap
// (min(userLimit, relayCap)) so user settings cannot overwhelm the VPS relay.
func effectiveLimit(route RouteKind, userLimit int64, gameProtect bool) int64 {
	policyDefault := PolicyForRoute(route, gameProtect).DefaultBytesPerSec
	if route == RouteVPSRelay {
		relayCap := policyDefault
		if userLimit > 0 && userLimit < relayCap {
			return userLimit
		}
		return relayCap
	}
	if userLimit > 0 {
		return userLimit
	}
	return policyDefault
}

// --- Control & Inspection ---

// PauseTransfer pauses an in-flight download while preserving .lp-part and .lp-state for resume.
func (m *Manager) PauseTransfer(transferID string) error {
	m.mu.Lock()
	mt, ok := m.transfers[transferID]
	if !ok {
		m.mu.Unlock()
		return fmt.Errorf("transfer %q not found", transferID)
	}
	if mt.view.Direction != DirectionReceive {
		m.mu.Unlock()
		return fmt.Errorf("transfer %q cannot be paused from sender side", transferID)
	}
	mt.pausedByUser = true
	cancelFn := mt.cancel
	var (
		emitNow bool
		view    TransferView
	)
	if cancelFn == nil && mt.view.State == StatePending {
		mt.view.State = StatePaused
		mt.view.BytesPerSec = 0
		mt.view.ETASeconds = 0
		mt.view.UpdatedAt = time.Now()
		closeTransferDoneLocked(mt)
		view = mt.view
		emitNow = true
	}
	m.mu.Unlock()

	if cancelFn != nil {
		cancelFn()
	}
	if emitNow {
		m.emitProgress(view)
	}
	return nil
}

// ResumeTransfer resumes a paused receive transfer, recreating doneCh and restarting
// runReceiveTransfer using the retained endpoint/token (or automatically re-requesting a
// shelf pull grant if the shelf grant expired or was not yet issued).
func (m *Manager) ResumeTransfer(transferID string) error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return errors.New("transfer manager closed")
	}
	mt, ok := m.transfers[transferID]
	if !ok {
		m.mu.Unlock()
		return fmt.Errorf("transfer %q not found", transferID)
	}
	if mt.view.Direction != DirectionReceive {
		m.mu.Unlock()
		return fmt.Errorf("transfer %q is not a receive transfer", transferID)
	}
	if mt.view.State != StatePaused || mt.cancel != nil {
		state := mt.view.State
		m.mu.Unlock()
		return fmt.Errorf("transfer %q is not paused (state=%s)", transferID, state)
	}
	if err := m.checkReceiveTargetConflictLocked(mt.destDir, mt.view.Kind, mt.view.Name, transferID); err != nil {
		m.mu.Unlock()
		return err
	}

	baseURL := mt.baseURL
	token := mt.token
	mode := mt.view.Mode
	shareID := mt.shareID
	remotePeerID := mt.remotePeerID
	if remotePeerID == 0 {
		remotePeerID = mt.view.PeerID
	}

	if baseURL == "" || token == "" {
		if mode != ModeShelf || shareID == "" {
			m.mu.Unlock()
			return fmt.Errorf("transfer %q cannot be resumed: no active endpoint or grant", transferID)
		}
		mt.doneCh = make(chan struct{})
		mt.doneClosed = false
		mt.pausedByUser = false
		mt.canceledByUsr = false
		mt.grantRetried = false
		mt.view.State = StatePending
		mt.view.Error = ""
		mt.view.UpdatedAt = time.Now()
		view := mt.view
		m.mu.Unlock()

		if err := m.sendSignal(protocol.MsgShelfPullRequest, protocol.ShelfPullRequest{
			PullID:      transferID,
			ShareID:     shareID,
			OwnerPeerID: remotePeerID,
			FromPeerID:  m.cfg.LocalPeerID,
			FromName:    m.cfg.LocalName,
		}); err != nil {
			m.failTransfer(transferID, err.Error())
			return err
		}
		m.emitProgress(view)
		return nil
	}

	mt.doneCh = make(chan struct{})
	mt.doneClosed = false
	mt.pausedByUser = false
	mt.canceledByUsr = false
	mt.grantRetried = false
	mt.view.Error = ""
	mt.view.UpdatedAt = time.Now()
	m.mu.Unlock()

	m.runReceiveTransfer(transferID, baseURL, token)
	return nil
}

// CancelTransfer aborts an active or paused transfer, cleans up any .lp-part/.lp-state/.lp-state.tmp
// files created under destDir for that transfer, and notifies the remote peer if direct.
func (m *Manager) CancelTransfer(transferID string) error {
	m.mu.Lock()
	mt, ok := m.transfers[transferID]
	if !ok {
		m.mu.Unlock()
		return fmt.Errorf("transfer %q not found", transferID)
	}
	mt.canceledByUsr = true
	mt.pausedByUser = false
	cancelFn := mt.cancel
	peerID := mt.view.PeerID
	mode := mt.view.Mode
	direction := mt.view.Direction
	destDir := mt.destDir
	kind := mt.view.Kind
	name := mt.view.Name
	manifest := mt.manifest
	offer := m.outgoingOffers[transferID]
	delete(m.outgoingOffers, transferID)
	if cancelFn == nil {
		mt.view.State = StateCanceled
		mt.view.BytesPerSec = 0
		mt.view.ETASeconds = 0
		mt.view.UpdatedAt = time.Now()
		closeTransferDoneLocked(mt)
	}
	view := mt.view
	m.mu.Unlock()

	if cancelFn != nil {
		cancelFn()
	} else if direction == DirectionReceive && destDir != "" {
		cleanupTransferTempFiles(destDir, transferID, kind, name, manifest)
	}
	if offer != nil && offer.grantToken != "" {
		m.server.RevokeGrant(offer.grantToken)
	}
	m.server.RevokeByTransferID(transferID)
	if mode == ModeDirect && peerID != 0 {
		_ = m.sendSignal(protocol.MsgTransferCancel, protocol.TransferCancel{
			TransferID: transferID,
			FromPeerID: m.cfg.LocalPeerID,
			TargetID:   peerID,
			Reason:     "canceled",
		})
	}
	if cancelFn == nil {
		m.emitProgress(view)
	}
	return nil
}

// ClearCompleted prunes all completed, canceled, and failed transfers from the queue
// and returns the number of removed rows.
func (m *Manager) ClearCompleted() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	removed := 0
	for id, mt := range m.transfers {
		switch mt.view.State {
		case StateCompleted, StateCanceled, StateFailed:
			delete(m.transfers, id)
			removed++
		}
	}
	return removed
}

// ActiveTransfers returns a deterministic snapshot of all tracked transfers.
func (m *Manager) ActiveTransfers() []TransferView {
	m.mu.Lock()
	out := make([]TransferView, 0, len(m.transfers))
	for _, mt := range m.transfers {
		out = append(out, mt.view)
	}
	m.mu.Unlock()

	sort.Slice(out, func(i, j int) bool {
		return out[i].TransferID < out[j].TransferID
	})
	return out
}

// GetTransfer returns the latest TransferView snapshot for transferID.
func (m *Manager) GetTransfer(transferID string) (TransferView, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	mt, ok := m.transfers[transferID]
	if !ok {
		return TransferView{}, false
	}
	return mt.view, true
}

// WaitTransfer blocks until transferID reaches a terminal state (completed, paused, canceled, failed) or ctx expires.
func (m *Manager) WaitTransfer(ctx context.Context, transferID string) (TransferView, error) {
	m.mu.Lock()
	mt, ok := m.transfers[transferID]
	if !ok {
		m.mu.Unlock()
		return TransferView{}, fmt.Errorf("transfer %q not found", transferID)
	}
	doneCh := mt.doneCh
	m.mu.Unlock()

	select {
	case <-ctx.Done():
		return TransferView{}, ctx.Err()
	case <-doneCh:
		v, _ := m.GetTransfer(transferID)
		return v, nil
	}
}

// PendingOffers returns all unresponded incoming 1-to-1 TransferOffers.
func (m *Manager) PendingOffers() []protocol.TransferOffer {
	m.mu.Lock()
	out := make([]protocol.TransferOffer, 0, len(m.pendingOffers))
	for _, o := range m.pendingOffers {
		out = append(out, o)
	}
	m.mu.Unlock()
	sort.Slice(out, func(i, j int) bool {
		return out[i].TransferID < out[j].TransferID
	})
	return out
}

// PendingShelfPullRequests returns all pending RequireAck shelf pull requests awaiting approval.
func (m *Manager) PendingShelfPullRequests() []protocol.ShelfPullRequest {
	m.mu.Lock()
	out := make([]protocol.ShelfPullRequest, 0, len(m.pendingPullReqs))
	for _, req := range m.pendingPullReqs {
		out = append(out, req)
	}
	m.mu.Unlock()
	sort.Slice(out, func(i, j int) bool {
		return out[i].PullID < out[j].PullID
	})
	return out
}

func (m *Manager) checkActiveReceiveTargetConflictLocked(destDir, kind, name string) error {
	return m.checkReceiveTargetConflictLocked(destDir, kind, name, "")
}

func sameTransferPath(a, b string) bool {
	if runtime.GOOS == "windows" {
		return strings.EqualFold(a, b)
	}
	return a == b
}

func hasTransferPathPrefix(path, prefix string) bool {
	if runtime.GOOS == "windows" {
		return strings.HasPrefix(strings.ToLower(path), strings.ToLower(prefix))
	}
	return strings.HasPrefix(path, prefix)
}

func (m *Manager) checkReceiveTargetConflictLocked(destDir, kind, name, skipTransferID string) error {
	cleanDest := filepath.Clean(destDir)
	for id, mt := range m.transfers {
		if mt == nil || mt.view.Direction != DirectionReceive || (skipTransferID != "" && id == skipTransferID) {
			continue
		}
		switch mt.view.State {
		case StatePending, StateProbing, StateTransferring, StatePaused:
		default:
			continue
		}
		otherDest := filepath.Clean(mt.destDir)
		if kind == "file" && mt.view.Kind == "file" {
			if sameTransferPath(otherDest, cleanDest) && sameTransferPath(mt.view.Name, name) {
				return fmt.Errorf("another active or paused download is already writing %q in %s", name, cleanDest)
			}
			continue
		}
		sep := string(filepath.Separator)
		if sameTransferPath(otherDest, cleanDest) ||
			hasTransferPathPrefix(otherDest, cleanDest+sep) ||
			hasTransferPathPrefix(cleanDest, otherDest+sep) {
			return fmt.Errorf("another active or paused download is already writing to destination %s", cleanDest)
		}
	}
	return nil
}

// Close stops all active transfers and shuts down the local transfer HTTP server.
func (m *Manager) Close() error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	for _, mt := range m.transfers {
		if mt.cancel != nil {
			mt.cancel()
		}
		closeTransferDoneLocked(mt)
	}
	m.mu.Unlock()

	m.cancel()
	m.activePullWG.Wait()
	if m.client != nil && m.client.httpClient != nil {
		m.client.httpClient.CloseIdleConnections()
	}
	return m.server.Close()
}

func (m *Manager) failTransfer(transferID, reason string) {
	m.mu.Lock()
	mt, ok := m.transfers[transferID]
	if !ok {
		m.mu.Unlock()
		return
	}
	mt.view.State = StateFailed
	mt.view.Error = reason
	mt.view.BytesPerSec = 0
	mt.view.ETASeconds = 0
	mt.view.UpdatedAt = time.Now()
	closeTransferDoneLocked(mt)
	view := mt.view
	m.mu.Unlock()
	m.emitProgress(view)
}

func (m *Manager) emitProgress(view TransferView) {
	if m.cfg.OnProgress != nil {
		m.cfg.OnProgress(view)
	}
}

func closeTransferDoneLocked(mt *managedTransfer) {
	if mt != nil && !mt.doneClosed && mt.doneCh != nil {
		close(mt.doneCh)
		mt.doneClosed = true
	}
}

func closeTransferDoneIfMatchLocked(mt *managedTransfer, ch chan struct{}) {
	if mt != nil && mt.doneCh == ch && !mt.doneClosed && ch != nil {
		close(ch)
		mt.doneClosed = true
	}
}

// cleanupTransferTempFiles removes .lp-part, .lp-state, and .lp-state.tmp files created under
// destDir for transferID without disturbing unrelated files or other transfers' resume state.
func cleanupTransferTempFiles(destDir, transferID, kind, name string, manifest *Manifest) {
	if destDir == "" {
		return
	}

	removeSet := func(targetPath string) {
		statePath := targetPath + ".lp-state"
		// If a state file exists for a different transfer, do not clobber it.
		if transferID != "" {
			if raw, err := os.ReadFile(statePath); err == nil {
				var st chunkResumeState
				if json.Unmarshal(raw, &st) == nil && st.TransferID != "" && st.TransferID != transferID {
					return
				}
			}
		}
		_ = os.Remove(targetPath + ".lp-part")
		_ = os.Remove(statePath)
		_ = os.Remove(statePath + ".tmp")
	}

	if manifest != nil {
		for _, entry := range manifest.Entries {
			if p, err := roomcrypto.SafeJoinPath(destDir, entry.Path); err == nil {
				removeSet(p)
			}
		}
	} else if kind == "file" && name != "" {
		if p, err := roomcrypto.SafeJoinPath(destDir, name); err == nil {
			removeSet(p)
		}
	}

	// Fallback walk: catch any .lp-state / .lp-state.tmp files under destDir belonging to transferID.
	if transferID == "" {
		return
	}
	_ = filepath.WalkDir(destDir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || d.Type()&os.ModeSymlink != 0 {
			return nil
		}
		var baseTarget string
		switch {
		case strings.HasSuffix(p, ".lp-state"):
			baseTarget = strings.TrimSuffix(p, ".lp-state")
		case strings.HasSuffix(p, ".lp-state.tmp"):
			baseTarget = strings.TrimSuffix(p, ".lp-state.tmp")
		default:
			return nil
		}
		raw, rerr := os.ReadFile(p)
		if rerr != nil {
			return nil
		}
		var st chunkResumeState
		if json.Unmarshal(raw, &st) == nil && st.TransferID == transferID {
			_ = os.Remove(baseTarget + ".lp-part")
			_ = os.Remove(baseTarget + ".lp-state")
			_ = os.Remove(baseTarget + ".lp-state.tmp")
		}
		return nil
	})
}
