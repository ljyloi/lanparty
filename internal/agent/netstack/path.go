package netstack

import (
	"net"
	"sync"
	"time"
)

// DefaultPathStaleTimeout is how long a direct path remains valid without a fresh
// probe/pong before automatically falling back to a lower-priority path or VPS Relay.
const DefaultPathStaleTimeout = 12 * time.Second

// PathKind represents the active transport path to a remote WireGuard peer.
type PathKind uint8

const (
	PathUnknown    PathKind = iota
	PathLAN                 // Priority 1: Same LAN / Campus Wi-Fi (< 2ms)
	PathIPv6Direct          // Priority 2: 4-over-6 direct (firewall simultaneous punch)
	PathIPv4Direct          // Priority 3: 4-over-4 direct (NAT UDP hole punch)
	PathRelay               // Priority 4: VPS encrypted UDP relay fallback
)

func (p PathKind) String() string {
	switch p {
	case PathLAN:
		return "LAN"
	case PathIPv6Direct:
		return "IPv6 Direct (4-over-6)"
	case PathIPv4Direct:
		return "IPv4 Direct (NAT Punch)"
	case PathRelay:
		return "VPS Relay"
	default:
		return "Disconnected"
	}
}

// IsDirect reports whether this path transmits directly to the peer without VPS relay.
func (p PathKind) IsDirect() bool {
	return p == PathLAN || p == PathIPv6Direct || p == PathIPv4Direct
}

// ClassifyDirectAddr classifies a direct peer UDP address into LAN, IPv6 Direct, or IPv4 Direct.
func ClassifyDirectAddr(addr *net.UDPAddr) PathKind {
	if addr == nil || addr.IP == nil {
		return PathUnknown
	}
	if ip4 := addr.IP.To4(); ip4 != nil {
		if ip4.IsPrivate() || ip4.IsLoopback() || ip4.IsLinkLocalUnicast() {
			return PathLAN
		}
		return PathIPv4Direct
	}
	if addr.IP.IsLinkLocalUnicast() {
		return PathLAN
	}
	return PathIPv6Direct
}

// Candidate represents one reachable network path to a peer.
type Candidate struct {
	Kind     PathKind
	Addr     *net.UDPAddr
	RTT      time.Duration
	Jitter   time.Duration
	LastSeen time.Time
}

// PeerPathState manages Happy Eyeballs path selection for a single logical WireGuard peer.
// By mapping WireGuard to a logical peer instead of raw UDP addresses, we prevent
// WireGuard's built-in endpoint roaming from reverting a direct path back to a slower relay.
type PeerPathState struct {
	mu           sync.RWMutex
	PeerID       uint64
	WGPubKey     string
	staleTimeout time.Duration
	lastRTT      time.Duration
	jitter       time.Duration
	Active       *Candidate
	Candidates   map[PathKind]*Candidate
}

// NewPeerPathState initializes path tracking for a remote peer.
func NewPeerPathState(peerID uint64, wgPubKey string) *PeerPathState {
	return &PeerPathState{
		PeerID:       peerID,
		WGPubKey:     wgPubKey,
		staleTimeout: DefaultPathStaleTimeout,
		Candidates:   make(map[PathKind]*Candidate),
	}
}

// SetStaleTimeout overrides how quickly an unresponsive direct path expires.
func (p *PeerPathState) SetStaleTimeout(d time.Duration) {
	if d <= 0 {
		return
	}
	p.mu.Lock()
	p.staleTimeout = d
	p.mu.Unlock()
}

// UpdateCandidate records a fresh probe/pong response and re-evaluates the preferred path.
func (p *PeerPathState) UpdateCandidate(kind PathKind, addr *net.UDPAddr, rtt time.Duration, now time.Time) *Candidate {
	p.mu.Lock()
	defer p.mu.Unlock()

	if rtt > 0 {
		if p.lastRTT > 0 {
			diff := rtt - p.lastRTT
			if diff < 0 {
				diff = -diff
			}
			// RFC 3550-style smoothed jitter estimator (alpha = 1/4 for responsive telemetry).
			p.jitter += (diff - p.jitter) / 4
		}
		p.lastRTT = rtt
	}

	c := &Candidate{
		Kind:     kind,
		Addr:     addr,
		RTT:      rtt,
		Jitter:   p.jitter,
		LastSeen: now,
	}
	p.Candidates[kind] = c
	p.Active = p.selectBestLocked(now)
	if p.Active == nil {
		return nil
	}
	cp := *p.Active
	return &cp
}

// TouchCandidate refreshes an already-verified direct candidate's liveness timestamp on incoming
// data packets without feeding synthetic duplicate RTT samples into the jitter estimator and
// without promoting brand-new unverified addresses before WireGuard crypto/PunchPong verification.
func (p *PeerPathState) TouchCandidate(kind PathKind, addr *net.UDPAddr, now time.Time) *Candidate {
	p.mu.Lock()
	defer p.mu.Unlock()

	if c, ok := p.Candidates[kind]; ok && c != nil {
		if addr != nil && c.Addr != nil && (!c.Addr.IP.Equal(addr.IP) || c.Addr.Port != addr.Port) {
			// Address does not match the verified candidate for this path tier; do not hijack.
			if p.Active == nil {
				return nil
			}
			cp := *p.Active
			return &cp
		}
		if addr != nil && c.Addr == nil {
			c.Addr = addr
		}
		c.LastSeen = now
		c.Jitter = p.jitter
	}
	p.Active = p.selectBestLocked(now)
	if p.Active == nil {
		return nil
	}
	cp := *p.Active
	return &cp
}

// SetRelayFallback registers a persistent VPS relay address that never expires on its own.
func (p *PeerPathState) SetRelayFallback(addr *net.UDPAddr, now time.Time) *Candidate {
	return p.UpdateCandidate(PathRelay, addr, 0, now)
}

// ClearRelayFallback explicitly removes PathRelay from the candidate set (used for
// no-relay on-demand shortcuts so bulk traffic never falls back to VPS Relay).
func (p *PeerPathState) ClearRelayFallback(now time.Time) *Candidate {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.Candidates, PathRelay)
	p.Active = p.selectBestLocked(now)
	if p.Active == nil {
		return nil
	}
	cp := *p.Active
	return &cp
}

// InvalidateDirect removes all cached direct paths, forcing immediate fallback to VPS Relay.
func (p *PeerPathState) InvalidateDirect(now time.Time) *Candidate {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.Candidates, PathLAN)
	delete(p.Candidates, PathIPv6Direct)
	delete(p.Candidates, PathIPv4Direct)
	p.Active = p.selectBestLocked(now)
	if p.Active == nil {
		return nil
	}
	cp := *p.Active
	return &cp
}

// InvalidateKind removes a specific failing direct path kind and immediately re-selects
// the next highest-priority candidate (such as another direct path or VPS Relay).
func (p *PeerPathState) InvalidateKind(kind PathKind, now time.Time) *Candidate {
	if kind == PathRelay {
		return p.CurrentPathAt(now)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.Candidates, kind)
	p.Active = p.selectBestLocked(now)
	if p.Active == nil {
		return nil
	}
	cp := *p.Active
	return &cp
}

// CurrentPath returns the currently selected active transport path, automatically
// expiring stale direct candidates and falling back to VPS Relay when needed.
func (p *PeerPathState) CurrentPath() *Candidate {
	return p.CurrentPathAt(time.Now())
}

// CurrentPathAt evaluates the best active path at the given timestamp.
func (p *PeerPathState) CurrentPathAt(now time.Time) *Candidate {
	p.mu.Lock()
	defer p.mu.Unlock()
	best := p.selectBestLocked(now)
	p.Active = best
	if best == nil {
		return nil
	}
	cp := *best
	return &cp
}

func (p *PeerPathState) selectBestLocked(now time.Time) *Candidate {
	timeout := p.staleTimeout
	if timeout <= 0 {
		timeout = DefaultPathStaleTimeout
	}
	for _, kind := range []PathKind{PathLAN, PathIPv6Direct, PathIPv4Direct} {
		c, ok := p.Candidates[kind]
		if ok && c.Addr != nil && now.Sub(c.LastSeen) <= timeout {
			return c
		}
	}
	if relay, ok := p.Candidates[PathRelay]; ok && relay.Addr != nil {
		return relay
	}
	return nil
}
