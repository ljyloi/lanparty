package shortcut

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"

	"github.com/ljyloi/lanparty/internal/agent/netstack"
	"github.com/ljyloi/lanparty/internal/agent/tunnel"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

const (
	DefaultProbeTimeout = 2500 * time.Millisecond
	DefaultIdleTTL      = 60 * time.Second
	DefaultPollInterval = 25 * time.Millisecond
	DefaultKeepaliveSec = 15
)

// BindController abstracts the subset of *netstack.MagicBind used for on-demand shortcuts.
type BindController interface {
	RegisterPeer(peerID uint64, wgPubKey string, candidates []string)
	SetPeerNoRelay(peerID uint64, noRelay bool)
	RemovePeer(peerID uint64)
	PeerPath(peerID uint64) *netstack.Candidate
	StartPunch(ctx context.Context, peerID uint64, candidates []string, startAtMs int64)
	StartPunchWithPlan(ctx context.Context, plan netstack.PunchPlan)
}

// TunnelController abstracts the subset of tunnel.Engine used to mount/unmount /32 shortcut peers.
type TunnelController interface {
	AddOrUpdatePeer(peer tunnel.PeerConfig) error
	RemovePeer(publicKeyBase64 string) error
}

// Compile-time interface assertions against the concrete LANParty implementations.
var (
	_ BindController   = (*netstack.MagicBind)(nil)
	_ TunnelController = (tunnel.Engine)(nil)
	_ TunnelController = (*tunnel.WireGuardEngine)(nil)
)

// SignalingSender sends a typed signaling message over the active control channel.
type SignalingSender func(msgType protocol.MessageType, payload any) error

// State represents the lifecycle stage of an on-demand Guest<->Guest shortcut.
type State string

const (
	StateProbing      State = "probing"
	StateDirectActive State = "direct_active"
)

// ShortcutInfo is an immutable UI/telemetry snapshot of a shortcut peer (e.g. for Topology SVG).
type ShortcutInfo struct {
	PeerID     uint64            `json:"peer_id"`
	PlayerName string            `json:"player_name,omitempty"`
	VirtualIP  string            `json:"virtual_ip"`
	State      State             `json:"state"`
	PathKind   netstack.PathKind `json:"path_kind"`
	PathLabel  string            `json:"path_label"`
	RTTMs      int64             `json:"rtt_ms"`
	LastUsed   time.Time         `json:"last_used"`
	CreatedAt  time.Time         `json:"created_at"`
}

// Config configures a shortcut Manager.
type Config struct {
	Bind         BindController
	Engine       TunnelController
	Send         SignalingSender
	CanShortcut  func(peerID uint64) bool
	IsMainPeer   func(peerID uint64) bool
	ProbeTimeout time.Duration
	IdleTTL      time.Duration
	PollInterval time.Duration
	ReapInterval time.Duration
	OnChange     func(info ShortcutInfo, active bool)
}

type shortcutEntry struct {
	peerID        uint64
	peer          protocol.PeerInfo
	state         State
	mounted       bool
	mounting      bool
	tornDown      bool
	responderOnly bool
	pathKind      netstack.PathKind
	rtt           time.Duration
	createdAt     time.Time
	lastUsed      time.Time
	gen           uint64
	waiters       int
	probeCh       chan struct{}
	cancelWatch   context.CancelFunc
}

// Manager orchestrates on-demand temporary /32 direct WireGuard shortcuts between two Guests.
//
// Strict No-Relay Guardrail:
//   - Probing registers the peer in MagicBind and IMMEDIATELY enforces SetPeerNoRelay(peerID, true).
//   - The /32 peer is NEVER added to WireGuard Engine until MagicBind confirms a direct path
//     (PathLAN, PathIPv6Direct, or PathIPv4Direct).
//   - If probing fails or a direct path drops mid-transfer, the /32 peer is immediately unmounted
//     and removed from MagicBind so traffic remains transparently on the Star Host path and
//     never leaks onto VPS Relay.
type Manager struct {
	bind         BindController
	engine       TunnelController
	canShortcut  func(peerID uint64) bool
	isMainPeer   func(peerID uint64) bool
	probeTimeout time.Duration
	idleTTL      time.Duration
	pollInterval time.Duration
	reapInterval time.Duration
	onChange     func(info ShortcutInfo, active bool)

	ctx    context.Context
	cancel context.CancelFunc

	opMu    sync.Mutex
	mu      sync.Mutex
	send    SignalingSender
	entries map[uint64]*shortcutEntry
	nextGen uint64
	closed  bool

	reapDone chan struct{}
}

// NewManager creates and starts a shortcut Manager with its background idle reaper.
func NewManager(cfg Config) *Manager {
	probeTimeout := cfg.ProbeTimeout
	if probeTimeout <= 0 {
		probeTimeout = DefaultProbeTimeout
	}
	idleTTL := cfg.IdleTTL
	if idleTTL <= 0 {
		idleTTL = DefaultIdleTTL
	}
	pollInterval := cfg.PollInterval
	if pollInterval <= 0 {
		pollInterval = DefaultPollInterval
	}
	reapInterval := cfg.ReapInterval
	if reapInterval <= 0 {
		reapInterval = idleTTL / 4
		if reapInterval > 5*time.Second {
			reapInterval = 5 * time.Second
		}
		if reapInterval < 10*time.Millisecond {
			reapInterval = 10 * time.Millisecond
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	m := &Manager{
		bind:         cfg.Bind,
		engine:       cfg.Engine,
		canShortcut:  cfg.CanShortcut,
		isMainPeer:   cfg.IsMainPeer,
		send:         cfg.Send,
		probeTimeout: probeTimeout,
		idleTTL:      idleTTL,
		pollInterval: pollInterval,
		reapInterval: reapInterval,
		onChange:     cfg.OnChange,
		ctx:          ctx,
		cancel:       cancel,
		entries:      make(map[uint64]*shortcutEntry),
		reapDone:     make(chan struct{}),
	}

	go m.reapLoop()
	return m
}

func (m *Manager) allowShortcut(peerID uint64) bool {
	if peerID == 0 {
		return false
	}
	if m.isMainPeer != nil && m.isMainPeer(peerID) {
		return false
	}
	if m.canShortcut != nil && !m.canShortcut(peerID) {
		return false
	}
	return true
}

func (m *Manager) ownsPeerInDataplane(peerID uint64) bool {
	return m.isMainPeer == nil || !m.isMainPeer(peerID)
}

// SetSignalingSender replaces the signaling sender (e.g. after WebSocket reconnect).
func (m *Manager) SetSignalingSender(fn SignalingSender) {
	m.mu.Lock()
	m.send = fn
	m.mu.Unlock()
}

// EnsureDirect attempts to establish (or refresh) a direct /32 WireGuard shortcut to targetPeerID.
// Returns (true, directPathKind) if direct connectivity was verified and /32 is mounted,
// or (false, netstack.PathUnknown) if direct probing failed (traffic stays safely on Star path).
func (m *Manager) EnsureDirect(ctx context.Context, targetPeerID uint64, reason string) (bool, netstack.PathKind) {
	if targetPeerID == 0 || m.bind == nil || m.engine == nil || !m.allowShortcut(targetPeerID) {
		return false, netstack.PathUnknown
	}
	if ctx == nil {
		ctx = context.Background()
	}

	// Fast path: check existing active shortcut.
	if ok, kind := m.checkExistingActive(targetPeerID); ok {
		return true, kind
	}

	now := time.Now()
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return false, netstack.PathUnknown
	}

	entry, exists := m.entries[targetPeerID]
	needRequest := false
	if !exists || entry.tornDown {
		m.nextGen++
		entry = &shortcutEntry{
			peerID:    targetPeerID,
			state:     StateProbing,
			createdAt: now,
			lastUsed:  now,
			gen:       m.nextGen,
			probeCh:   make(chan struct{}, 1),
		}
		m.entries[targetPeerID] = entry
		needRequest = true
	} else {
		if entry.state == StateDirectActive && entry.mounted {
			kind := entry.pathKind
			entry.lastUsed = now
			m.mu.Unlock()
			return true, kind
		}
		entry.responderOnly = false
		entry.lastUsed = now
		if entry.cancelWatch != nil {
			entry.cancelWatch()
			entry.cancelWatch = nil
		}
		if entry.waiters == 0 {
			needRequest = true
		}
	}
	entry.waiters++
	gen := entry.gen
	probeCh := entry.probeCh
	sendFn := m.send
	m.mu.Unlock()

	defer m.releaseWaiter(targetPeerID, gen)

	if needRequest && sendFn != nil {
		if err := sendFn(protocol.MsgShortcutRequest, protocol.ShortcutRequest{
			TargetPeerID: targetPeerID,
			Reason:       reason,
		}); err != nil {
			m.abortProbeIfUnmounted(targetPeerID, gen, true)
			return false, netstack.PathUnknown
		}
	}

	probeCtx, cancel := context.WithTimeout(ctx, m.probeTimeout)
	defer cancel()

	ticker := time.NewTicker(m.pollInterval)
	defer ticker.Stop()

	for {
		if ok, kind, done := m.tryCompleteProbe(targetPeerID, gen); done {
			return ok, kind
		}

		select {
		case <-m.ctx.Done():
			m.abortProbeIfUnmounted(targetPeerID, gen, true)
			return false, netstack.PathUnknown
		case <-probeCtx.Done():
			// One final check in case the direct path arrived concurrently with timer firing.
			if ok, kind, done := m.tryCompleteProbe(targetPeerID, gen); done && ok {
				return true, kind
			}
			m.abortProbeIfUnmounted(targetPeerID, gen, true)
			return false, netstack.PathUnknown
		case <-probeCh:
		case <-ticker.C:
		}
	}
}

func (m *Manager) checkExistingActive(targetPeerID uint64) (bool, netstack.PathKind) {
	m.mu.Lock()
	entry, ok := m.entries[targetPeerID]
	if !ok || entry.state != StateDirectActive || !entry.mounted || entry.tornDown {
		m.mu.Unlock()
		return false, netstack.PathUnknown
	}
	gen := entry.gen
	m.mu.Unlock()

	cand := m.bind.PeerPath(targetPeerID)
	if cand != nil && cand.Kind.IsDirect() {
		m.mu.Lock()
		if cur, exists := m.entries[targetPeerID]; exists && cur.gen == gen && cur.state == StateDirectActive && !cur.tornDown {
			cur.pathKind = cand.Kind
			cur.rtt = cand.RTT
			cur.lastUsed = time.Now()
			m.mu.Unlock()
			return true, cand.Kind
		}
		m.mu.Unlock()
		return false, netstack.PathUnknown
	}

	// Active shortcut lost direct connectivity; immediately unmount /32.
	m.unmountEntry(targetPeerID, gen, true)
	return false, netstack.PathUnknown
}

// HandleShortcutSync processes a server-pushed ShortcutSyncEvent for a peer.
// It registers the peer in MagicBind and IMMEDIATELY enforces SetPeerNoRelay(peerID, true),
// WITHOUT mounting the /32 peer into WireGuard until a direct path is verified.
func (m *Manager) HandleShortcutSync(evt protocol.ShortcutSyncEvent) {
	p := evt.Peer
	if p.PeerID == 0 || m.bind == nil || !m.allowShortcut(p.PeerID) {
		return
	}

	now := time.Now()
	var (
		startResponderWatch bool
		watchCtx            context.Context
		gen                 uint64
		probeCh             chan struct{}
	)

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	entry, ok := m.entries[p.PeerID]
	if !ok || entry.tornDown {
		m.nextGen++
		wCtx, wCancel := context.WithTimeout(m.ctx, m.probeTimeout)
		entry = &shortcutEntry{
			peerID:        p.PeerID,
			peer:          p,
			state:         StateProbing,
			responderOnly: true,
			createdAt:     now,
			lastUsed:      now,
			gen:           m.nextGen,
			probeCh:       make(chan struct{}, 1),
			cancelWatch:   wCancel,
		}
		m.entries[p.PeerID] = entry
		startResponderWatch = true
		watchCtx = wCtx
	} else {
		entry.peer = p
		entry.lastUsed = now
	}
	gen = entry.gen
	probeCh = entry.probeCh
	m.mu.Unlock()

	// Serialize bind registration under opMu and re-verify entry liveness so concurrent
	// Close()/unmountEntry() or topology promotion to main peer cannot be raced.
	m.opMu.Lock()
	allowed := m.allowShortcut(p.PeerID)
	m.mu.Lock()
	live, okLive := m.entries[p.PeerID]
	stillLive := allowed && okLive && live.gen == gen && !live.tornDown && !m.closed
	var cancelWatch context.CancelFunc
	if !stillLive && okLive && live.gen == gen {
		live.tornDown = true
		cancelWatch = live.cancelWatch
		live.cancelWatch = nil
		delete(m.entries, p.PeerID)
		signalProbe(live.probeCh)
	}
	m.mu.Unlock()
	if cancelWatch != nil {
		cancelWatch()
	}
	if stillLive {
		// Strict No-Relay Guardrail: atomically register in MagicBind with noRelay=true so
		// the peer is never visible with VPS Relay enabled.
		// Do NOT call Engine.AddOrUpdatePeer here; wait for direct path confirmation.
		if ab, ok := m.bind.(interface {
			RegisterPeerWithNoRelay(peerID uint64, wgPubKey string, candidates []string, noRelay bool)
		}); ok {
			ab.RegisterPeerWithNoRelay(p.PeerID, p.WGPubKey, p.Candidates, true)
		} else {
			m.bind.RegisterPeer(p.PeerID, p.WGPubKey, p.Candidates)
			m.bind.SetPeerNoRelay(p.PeerID, true)
		}
	}
	m.opMu.Unlock()

	if !stillLive {
		return
	}

	signalProbe(probeCh)

	if startResponderWatch {
		go m.watchResponderProbe(watchCtx, p.PeerID, gen, probeCh)
	}
}

// HandlePunchStart starts coordinated hole punching for a tracked shortcut peer.
// Returns true if targetPeerID is tracked as a shortcut peer.
func (m *Manager) HandlePunchStart(evt protocol.PunchStartEvent) bool {
	if evt.TargetID == 0 || m.bind == nil || !m.ownsPeerInDataplane(evt.TargetID) {
		return false
	}

	m.mu.Lock()
	entry, ok := m.entries[evt.TargetID]
	if !ok || entry.tornDown || m.closed {
		m.mu.Unlock()
		return false
	}
	probeCh := entry.probeCh
	m.mu.Unlock()

	// Re-enforce no-relay before and after initiating punch since StartPunchWithPlan may
	// update candidates inside MagicBind; NoRelay=true prevents recreating deleted peers.
	m.bind.SetPeerNoRelay(evt.TargetID, true)
	m.bind.StartPunchWithPlan(m.ctx, netstack.PunchPlan{
		PeerID:         evt.TargetID,
		Candidates:     evt.Candidates,
		StartAtMs:      evt.StartAtMs,
		Strategy:       evt.Strategy,
		PeerNATType:    evt.PeerNATType,
		PeerPortStride: evt.PeerPortStride,
		LocalStride:    evt.LocalStride,
		NoRelay:        true,
	})
	m.bind.SetPeerNoRelay(evt.TargetID, true)

	signalProbe(probeCh)
	return true
}

// HandlePathChange reacts to live MagicBind path transitions for shortcut peers.
//   - If a probing shortcut confirms a direct path, mounts /32 immediately.
//   - If an active (or currently mounting) shortcut loses direct connectivity (!NewKind.IsDirect()),
//     immediately unmounts /32 from WireGuard Engine and removes it from MagicBind so traffic falls
//     back cleanly to Host forwarding without ever touching VPS Relay.
func (m *Manager) HandlePathChange(evt netstack.PathChangeEvent) {
	if evt.PeerID == 0 {
		return
	}

	m.mu.Lock()
	entry, ok := m.entries[evt.PeerID]
	if !ok || entry.tornDown || m.closed {
		m.mu.Unlock()
		return
	}
	gen := entry.gen
	state := entry.state
	mounting := entry.mounting
	probeCh := entry.probeCh
	if evt.NewKind.IsDirect() {
		entry.pathKind = evt.NewKind
		entry.rtt = evt.RTT
	} else if mounting {
		// Mark tornDown immediately so an in-flight tryCompleteProbe rolls back instead of committing.
		entry.tornDown = true
	}
	m.mu.Unlock()

	if evt.NewKind.IsDirect() {
		if state == StateProbing {
			_, _, _ = m.tryCompleteProbe(evt.PeerID, gen)
		}
		signalProbe(probeCh)
		return
	}

	// Non-direct path (PathUnknown, PathRelay, stale): immediately unmount active shortcut.
	if state == StateDirectActive {
		m.unmountEntry(evt.PeerID, gen, true)
	}
}

// HandleTeardown tears down a shortcut upon receiving MsgShortcutTeardown from the peer.
func (m *Manager) HandleTeardown(evt protocol.ShortcutTeardown) {
	m.mu.Lock()
	var (
		peerID uint64
		gen    uint64
	)
	if evt.FromPeerID != 0 {
		if e, ok := m.entries[evt.FromPeerID]; ok && !e.tornDown {
			peerID = evt.FromPeerID
			gen = e.gen
		}
	}
	if peerID == 0 && evt.TargetPeerID != 0 {
		if e, ok := m.entries[evt.TargetPeerID]; ok && !e.tornDown {
			peerID = evt.TargetPeerID
			gen = e.gen
		}
	}
	m.mu.Unlock()

	if peerID != 0 {
		m.unmountEntry(peerID, gen, false)
	}
}

// Teardown explicitly unmounts a shortcut and notifies the remote peer.
func (m *Manager) Teardown(peerID uint64) {
	m.mu.Lock()
	entry, ok := m.entries[peerID]
	if !ok || entry.tornDown {
		m.mu.Unlock()
		return
	}
	gen := entry.gen
	m.mu.Unlock()

	m.unmountEntry(peerID, gen, true)
}

// Touch refreshes the idle timestamp of an active or probing shortcut during data transfer.
func (m *Manager) Touch(peerID uint64) {
	if peerID == 0 {
		return
	}
	m.mu.Lock()
	if entry, ok := m.entries[peerID]; ok && !entry.tornDown {
		entry.lastUsed = time.Now()
	}
	m.mu.Unlock()
}

// IsDirectActive reports whether peerID currently has an active, mounted direct /32 shortcut.
func (m *Manager) IsDirectActive(peerID uint64) (bool, netstack.PathKind) {
	m.mu.Lock()
	defer m.mu.Unlock()
	entry, ok := m.entries[peerID]
	if !ok || entry.tornDown || entry.state != StateDirectActive || !entry.mounted {
		return false, netstack.PathUnknown
	}
	return true, entry.pathKind
}

// ActiveShortcuts returns a deterministic sorted snapshot of all mounted direct /32 shortcuts
// (used for Topology SVG rendering and status reporting).
func (m *Manager) ActiveShortcuts() []ShortcutInfo {
	m.mu.Lock()
	out := make([]ShortcutInfo, 0, len(m.entries))
	for _, entry := range m.entries {
		if entry.tornDown || entry.state != StateDirectActive || !entry.mounted {
			continue
		}
		out = append(out, snapshotEntry(entry))
	}
	m.mu.Unlock()

	sort.Slice(out, func(i, j int) bool {
		return out[i].PeerID < out[j].PeerID
	})
	return out
}

// PruneMissingPeers immediately tears down any tracked shortcut whose peer is no longer online
// in the room roster, preventing stale /32 WireGuard routes from blackholing reallocated virtual IPs.
func (m *Manager) PruneMissingPeers(onlinePeerIDs map[uint64]bool) {
	type staleEntry struct {
		peerID uint64
		gen    uint64
	}
	var stale []staleEntry

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	for pid, entry := range m.entries {
		if entry.tornDown {
			continue
		}
		if !onlinePeerIDs[pid] {
			stale = append(stale, staleEntry{peerID: pid, gen: entry.gen})
		}
	}
	m.mu.Unlock()

	sort.Slice(stale, func(i, j int) bool {
		return stale[i].peerID < stale[j].peerID
	})
	for _, item := range stale {
		m.unmountEntry(item.peerID, item.gen, false)
	}
}

// ResetForTopologyChange tears down all active and probing /32 shortcuts before reconciling
// a room topology or Star Hub transition, preventing overlapping AllowedIPs in WireGuard.
func (m *Manager) ResetForTopologyChange() {
	m.PruneMissingPeers(nil)
}

// Close shuts down the background reaper, sends best-effort MsgShortcutTeardown for all active
// direct shortcuts, and cleanly unmounts all /32 WireGuard peers and Bind entries.
func (m *Manager) Close() error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true

	type cleanupItem struct {
		peerID      uint64
		pubKey      string
		state       State
		mounted     bool
		cancelWatch context.CancelFunc
	}
	sendFn := m.send
	items := make([]cleanupItem, 0, len(m.entries))
	for pid, entry := range m.entries {
		entry.tornDown = true
		items = append(items, cleanupItem{
			peerID:      pid,
			pubKey:      entry.peer.WGPubKey,
			state:       entry.state,
			mounted:     entry.mounted,
			cancelWatch: entry.cancelWatch,
		})
		signalProbe(entry.probeCh)
	}
	m.entries = make(map[uint64]*shortcutEntry)
	m.mu.Unlock()

	sort.Slice(items, func(i, j int) bool {
		return items[i].peerID < items[j].peerID
	})

	m.cancel()
	<-m.reapDone

	// Serialize cleanup with any in-flight tryCompleteProbe / HandleShortcutSync so
	// Engine/Bind mutations never race with agent shutdown.
	m.opMu.Lock()
	for _, it := range items {
		if it.cancelWatch != nil {
			it.cancelWatch()
		}
		// Notify remote peer best-effort BEFORE unmounting /32 WG peer and removing from Bind.
		if it.mounted && it.state == StateDirectActive && sendFn != nil {
			_ = sendFn(protocol.MsgShortcutTeardown, protocol.ShortcutTeardown{
				TargetPeerID: it.peerID,
			})
		}
		if m.ownsPeerInDataplane(it.peerID) {
			if it.mounted && it.pubKey != "" && m.engine != nil {
				_ = m.engine.RemovePeer(it.pubKey)
			}
			if m.bind != nil {
				m.bind.RemovePeer(it.peerID)
			}
		}
	}
	m.opMu.Unlock()
	return nil
}

func (m *Manager) watchResponderProbe(ctx context.Context, peerID, gen uint64, probeCh chan struct{}) {
	ticker := time.NewTicker(m.pollInterval)
	defer ticker.Stop()

	for {
		if ok, _, done := m.tryCompleteProbe(peerID, gen); done {
			if ok {
				return
			}
			return
		}
		select {
		case <-m.ctx.Done():
			return
		case <-ctx.Done():
			// Final direct check before cleaning up responder-side probe.
			if ok, _, done := m.tryCompleteProbe(peerID, gen); done && ok {
				return
			}
			m.abortProbeIfUnmounted(peerID, gen, false)
			return
		case <-probeCh:
		case <-ticker.C:
		}
	}
}

// tryCompleteProbe checks whether a probing entry now has both peer identity and a confirmed
// direct path on MagicBind, and if so mounts the /32 WireGuard peer.
// Returns (directActive, pathKind, doneWaiting).
func (m *Manager) tryCompleteProbe(peerID, gen uint64) (bool, netstack.PathKind, bool) {
	if !m.allowShortcut(peerID) {
		m.unmountEntry(peerID, gen, false)
		return false, netstack.PathUnknown, true
	}

	m.mu.Lock()
	entry, ok := m.entries[peerID]
	if !ok || entry.gen != gen || entry.tornDown || m.closed {
		m.mu.Unlock()
		return false, netstack.PathUnknown, true
	}
	if entry.state == StateDirectActive && entry.mounted {
		kind := entry.pathKind
		entry.lastUsed = time.Now()
		m.mu.Unlock()
		return true, kind, true
	}
	if entry.mounting || entry.peer.WGPubKey == "" || entry.peer.VirtualIP == "" {
		m.mu.Unlock()
		return false, netstack.PathUnknown, false
	}
	m.mu.Unlock()

	// Query MagicBind without holding m.mu.
	cand := m.bind.PeerPath(peerID)
	if cand == nil || !cand.Kind.IsDirect() {
		return false, netstack.PathUnknown, false
	}

	// Serialize WireGuard/Bind mount & unmount operations across generations.
	m.opMu.Lock()
	defer m.opMu.Unlock()

	if !m.allowShortcut(peerID) {
		m.mu.Lock()
		var (
			cancelWatch context.CancelFunc
			deleted     bool
		)
		if cur, still := m.entries[peerID]; still && cur.gen == gen && !cur.tornDown {
			cur.tornDown = true
			cancelWatch = cur.cancelWatch
			cur.cancelWatch = nil
			delete(m.entries, peerID)
			signalProbe(cur.probeCh)
			deleted = true
		}
		m.mu.Unlock()
		if cancelWatch != nil {
			cancelWatch()
		}
		if deleted && m.bind != nil && m.ownsPeerInDataplane(peerID) {
			m.bind.RemovePeer(peerID)
		}
		return false, netstack.PathUnknown, true
	}

	// Re-acquire lock to claim exclusive mounting responsibility.
	m.mu.Lock()
	entry, ok = m.entries[peerID]
	if !ok || entry.gen != gen || entry.tornDown || m.closed {
		m.mu.Unlock()
		return false, netstack.PathUnknown, true
	}
	if entry.state == StateDirectActive && entry.mounted {
		kind := entry.pathKind
		entry.lastUsed = time.Now()
		m.mu.Unlock()
		return true, kind, true
	}
	if entry.mounting {
		m.mu.Unlock()
		return false, netstack.PathUnknown, false
	}
	entry.mounting = true
	peer := entry.peer
	m.mu.Unlock()

	// Ensure no-relay is active right before mounting /32 into WireGuard.
	m.bind.SetPeerNoRelay(peerID, true)

	// Do not set PersistentKeepalive on /32 shortcut peers: both Guests mount
	// within ~1 RTT of each other, so enabling PersistentKeepalive on both sides
	// triggers simultaneous WireGuard HandshakeInitiation collisions (and can stall
	// wireguard-go's 5s retransmit timer when SendHandshakeResponse updates
	// lastSentHandshake). MagicBind's 4s punch probes already maintain NAT pinholes,
	// and WireGuard initiates cleanly on the first outbound transfer packet.
	err := m.engine.AddOrUpdatePeer(tunnel.PeerConfig{
		PeerID:              peer.PeerID,
		VirtualIP:           peer.VirtualIP,
		PublicKeyBase64:     peer.WGPubKey,
		Endpoint:            netstack.FormatPeerEndpoint(peer.PeerID),
		AllowedIPs:          []string{peer.VirtualIP + "/32"},
		PersistentKeepalive: 0,
		SkipBroadcastFanout: true,
	})

	// Re-verify the direct path is still active after mounting so a concurrent path drop
	// during AddOrUpdatePeer cannot strand a dead /32 peer with noRelay=true.
	freshCand := m.bind.PeerPath(peerID)
	pathStillDirect := freshCand != nil && freshCand.Kind.IsDirect()

	var (
		cb   func(ShortcutInfo, bool)
		info ShortcutInfo
	)

	m.mu.Lock()
	cur, stillExists := m.entries[peerID]
	sameEntry := stillExists && cur.gen == gen
	if err != nil {
		if sameEntry {
			cur.mounting = false
			cur.tornDown = true
			if cur.cancelWatch != nil {
				cur.cancelWatch()
				cur.cancelWatch = nil
			}
			delete(m.entries, peerID)
			signalProbe(cur.probeCh)
		}
		newerExists := stillExists && cur.gen != gen
		m.mu.Unlock()
		if !newerExists && m.ownsPeerInDataplane(peerID) {
			m.bind.RemovePeer(peerID)
		}
		return false, netstack.PathUnknown, true
	}

	if !sameEntry || cur.tornDown || m.closed || !pathStillDirect {
		if sameEntry {
			cur.mounting = false
			cur.tornDown = true
			if cur.cancelWatch != nil {
				cur.cancelWatch()
				cur.cancelWatch = nil
			}
			delete(m.entries, peerID)
			signalProbe(cur.probeCh)
		}
		newerExists := stillExists && cur.gen != gen
		m.mu.Unlock()
		// Entry was torn down or path dropped concurrently while mounting; roll back cleanly.
		if !newerExists && m.ownsPeerInDataplane(peerID) {
			_ = m.engine.RemovePeer(peer.WGPubKey)
			m.bind.RemovePeer(peerID)
		}
		return false, netstack.PathUnknown, true
	}

	cur.mounting = false
	cur.mounted = true
	cur.state = StateDirectActive
	cur.pathKind = freshCand.Kind
	cur.rtt = freshCand.RTT
	cur.lastUsed = time.Now()
	if cur.cancelWatch != nil {
		cur.cancelWatch()
		cur.cancelWatch = nil
	}
	info = snapshotEntry(cur)
	cb = m.onChange
	signalProbe(cur.probeCh)
	m.mu.Unlock()

	if cb != nil {
		cb(info, true)
	}
	return true, freshCand.Kind, true
}

func (m *Manager) releaseWaiter(peerID, gen uint64) {
	m.mu.Lock()
	if entry, ok := m.entries[peerID]; ok && entry.gen == gen && entry.waiters > 0 {
		entry.waiters--
	}
	m.mu.Unlock()
}

// abortProbeIfUnmounted cleans up a failed probe in MagicBind without ever touching WireGuard Engine.
func (m *Manager) abortProbeIfUnmounted(peerID, gen uint64, fromWaiter bool) {
	m.opMu.Lock()
	defer m.opMu.Unlock()

	m.mu.Lock()
	entry, ok := m.entries[peerID]
	if !ok || entry.gen != gen || entry.tornDown || entry.mounted || entry.state == StateDirectActive {
		m.mu.Unlock()
		return
	}
	// If active EnsureDirect waiters remain, do not abort the probe.
	if (fromWaiter && entry.waiters > 1) || (!fromWaiter && entry.waiters > 0) {
		m.mu.Unlock()
		return
	}
	entry.tornDown = true
	cancelWatch := entry.cancelWatch
	entry.cancelWatch = nil
	delete(m.entries, peerID)
	signalProbe(entry.probeCh)
	m.mu.Unlock()

	if cancelWatch != nil {
		cancelWatch()
	}
	if m.bind != nil && m.ownsPeerInDataplane(peerID) {
		m.bind.RemovePeer(peerID)
	}
}

func (m *Manager) unmountEntry(peerID, gen uint64, notifyPeer bool) {
	m.opMu.Lock()
	m.mu.Lock()
	entry, ok := m.entries[peerID]
	if !ok || entry.gen != gen || entry.tornDown {
		m.mu.Unlock()
		m.opMu.Unlock()
		return
	}
	entry.tornDown = true
	mounted := entry.mounted
	pubKey := entry.peer.WGPubKey
	info := snapshotEntry(entry)
	cancelWatch := entry.cancelWatch
	entry.cancelWatch = nil
	sendFn := m.send
	cb := m.onChange
	delete(m.entries, peerID)
	signalProbe(entry.probeCh)
	m.mu.Unlock()

	if cancelWatch != nil {
		cancelWatch()
	}
	if m.ownsPeerInDataplane(peerID) {
		if mounted && pubKey != "" && m.engine != nil {
			_ = m.engine.RemovePeer(pubKey)
		}
		if m.bind != nil {
			m.bind.RemovePeer(peerID)
		}
	}
	m.opMu.Unlock()

	if notifyPeer && sendFn != nil {
		_ = sendFn(protocol.MsgShortcutTeardown, protocol.ShortcutTeardown{
			TargetPeerID: peerID,
		})
	}
	if mounted && cb != nil {
		cb(info, false)
	}
}

func (m *Manager) reapLoop() {
	defer close(m.reapDone)
	ticker := time.NewTicker(m.reapInterval)
	defer ticker.Stop()

	for {
		select {
		case <-m.ctx.Done():
			return
		case <-ticker.C:
			m.reapIdle()
		}
	}
}

func (m *Manager) reapIdle() {
	now := time.Now()
	type expired struct {
		peerID uint64
		gen    uint64
	}
	var toReap []expired

	m.mu.Lock()
	for pid, entry := range m.entries {
		if entry.tornDown || entry.state != StateDirectActive || !entry.mounted {
			continue
		}
		if now.Sub(entry.lastUsed) > m.idleTTL {
			toReap = append(toReap, expired{peerID: pid, gen: entry.gen})
		}
	}
	m.mu.Unlock()

	for _, item := range toReap {
		m.unmountEntry(item.peerID, item.gen, true)
	}
}

func snapshotEntry(entry *shortcutEntry) ShortcutInfo {
	return ShortcutInfo{
		PeerID:     entry.peerID,
		PlayerName: entry.peer.PlayerName,
		VirtualIP:  entry.peer.VirtualIP,
		State:      entry.state,
		PathKind:   entry.pathKind,
		PathLabel:  entry.pathKind.String(),
		RTTMs:      entry.rtt.Milliseconds(),
		LastUsed:   entry.lastUsed,
		CreatedAt:  entry.createdAt,
	}
}

func signalProbe(ch chan struct{}) {
	if ch == nil {
		return
	}
	select {
	case ch <- struct{}{}:
	default:
	}
}

// ErrShortcutUnavailable indicates that a direct shortcut could not be established.
var ErrShortcutUnavailable = errors.New("direct shortcut unavailable")
