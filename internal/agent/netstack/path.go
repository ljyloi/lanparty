package netstack

import (
	"net"
	"sync"
	"time"
)

// PathKind represents the active transport path to a remote WireGuard peer.
type PathKind uint8

const (
	PathUnknown PathKind = iota
	PathLAN              // Priority 1: Same LAN / Campus Wi-Fi (< 2ms)
	PathIPv6Direct       // Priority 2: 4-over-6 direct (firewall simultaneous punch)
	PathIPv4Direct       // Priority 3: 4-over-4 direct (NAT UDP hole punch)
	PathRelay            // Priority 4: VPS encrypted UDP relay fallback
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

// Candidate represents one reachable network path to a peer.
type Candidate struct {
	Kind     PathKind
	Addr     *net.UDPAddr
	RTT      time.Duration
	LastSeen time.Time
}

// PeerPathState manages Happy Eyeballs path selection for a single logical WireGuard peer.
// By mapping WireGuard to a logical peer instead of raw UDP addresses, we prevent
// WireGuard's built-in endpoint roaming from reverting a direct path back to a slower relay.
type PeerPathState struct {
	mu         sync.RWMutex
	PeerID     uint64
	WGPubKey   string
	Active     *Candidate
	Candidates map[PathKind]*Candidate
}

// NewPeerPathState initializes path tracking for a remote peer.
func NewPeerPathState(peerID uint64, wgPubKey string) *PeerPathState {
	return &PeerPathState{
		PeerID:     peerID,
		WGPubKey:   wgPubKey,
		Candidates: make(map[PathKind]*Candidate),
	}
}

// UpdateCandidate records a fresh probe/pong response and re-evaluates the preferred path.
func (p *PeerPathState) UpdateCandidate(kind PathKind, addr *net.UDPAddr, rtt time.Duration, now time.Time) *Candidate {
	p.mu.Lock()
	defer p.mu.Unlock()

	c := &Candidate{
		Kind:     kind,
		Addr:     addr,
		RTT:      rtt,
		LastSeen: now,
	}
	p.Candidates[kind] = c
	p.Active = p.selectBestLocked(now)
	return p.Active
}

// CurrentPath returns the currently selected active transport path.
func (p *PeerPathState) CurrentPath() *Candidate {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.Active == nil {
		return nil
	}
	cp := *p.Active
	return &cp
}

func (p *PeerPathState) selectBestLocked(now time.Time) *Candidate {
	const staleThreshold = 15 * time.Second
	order := []PathKind{PathLAN, PathIPv6Direct, PathIPv4Direct, PathRelay}
	for _, kind := range order {
		c, ok := p.Candidates[kind]
		if ok && c.Addr != nil && now.Sub(c.LastSeen) <= staleThreshold {
			return c
		}
	}
	return nil
}
