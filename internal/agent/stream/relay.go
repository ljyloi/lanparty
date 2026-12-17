package stream

import (
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// CutThroughRelay implements Depth-1 zero-decode, zero-frame-reassembly UDP packet forwarding.
// Incoming media packets are immediately cached in a 250ms local ring buffer for hop-by-hop
// NACK recovery and enqueued to Depth-2 children through InterleavedPacer in <1ms.
type CutThroughRelay struct {
	mu           sync.Mutex
	allowRelay   bool
	pacer        *InterleavedPacer
	cache        *RetransmitCache
	sendUpstream func(subType PacketSubType, payload []byte)
	lastPLIFwd   time.Time

	forwardedPackets atomic.Uint64
	forwardedBytes   atomic.Uint64
	localNACKHits    atomic.Uint64
	upstreamNACKFwds atomic.Uint64

	// Congestion tracking for Depth-1 weak-parent self-demotion (3s sustained congestion).
	congestedSince time.Time
	onCongested    func()
	congestedSent  bool
}

// NewCutThroughRelay creates a Depth-1 Cut-Through relay backed by pacer and cache.
func NewCutThroughRelay(pacer *InterleavedPacer, cache *RetransmitCache, sendUpstream func(PacketSubType, []byte), onCongested func()) *CutThroughRelay {
	if cache == nil {
		cache = NewRetransmitCache(defaultCacheSize, defaultCacheTTL)
	}
	return &CutThroughRelay{
		allowRelay:   true,
		pacer:        pacer,
		cache:        cache,
		sendUpstream: sendUpstream,
		onCongested:  onCongested,
	}
}

// SetAllowRelay enables or disables forwarding packets to downstream children.
func (r *CutThroughRelay) SetAllowRelay(allow bool) {
	r.mu.Lock()
	r.allowRelay = allow
	r.mu.Unlock()
}

// AllowRelay reports whether forwarding is currently enabled.
func (r *CutThroughRelay) AllowRelay() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.allowRelay
}

// OnMediaPacket handles an incoming PacketVideo or PacketAudio datagram in cut-through mode:
// it stores the raw datagram in the 250ms hop cache and immediately enqueues it for children.
func (r *CutThroughRelay) OnMediaPacket(hdr PacketHeader, raw []byte, now time.Time) {
	if len(raw) == 0 {
		return
	}
	r.cache.Put(hdr.Seq, raw, now)

	r.mu.Lock()
	allow := r.allowRelay
	pacer := r.pacer
	r.mu.Unlock()

	if !allow || pacer == nil {
		return
	}
	pacer.EnqueueAll(raw, hdr.IsKeyframe())
	r.forwardedPackets.Add(1)
	r.forwardedBytes.Add(uint64(len(raw)))
}

// OnChildNACK serves missing packets from the local 250ms cache first; any cache misses are
// forwarded upstream to the broadcaster so Depth-2 recovers locally in 1 RTT whenever possible.
func (r *CutThroughRelay) OnChildNACK(nack NACKPayload, now time.Time) {
	if len(nack.Seqs) == 0 || nack.SenderPeerID == 0 {
		return
	}
	var misses []uint32
	for _, seq := range nack.Seqs {
		if raw, ok := r.cache.Get(seq, now); ok {
			if r.pacer != nil {
				hdr, _, err := DecodePacket(raw)
				r.pacer.EnqueuePeer(nack.SenderPeerID, raw, err == nil && hdr.IsKeyframe())
				r.localNACKHits.Add(1)
			}
		} else {
			misses = append(misses, seq)
		}
	}
	if len(misses) > 0 && r.sendUpstream != nil {
		r.upstreamNACKFwds.Add(uint64(len(misses)))
		r.sendUpstream(PacketNACK, EncodeNACKPayload(NACKPayload{
			SenderPeerID: nack.SenderPeerID,
			Seqs:         misses,
		}))
	}
}

// OnChildPLI throttles downstream PLI requests (at most once per 1.5s) and forwards upstream.
func (r *CutThroughRelay) OnChildPLI(pli PLIPayload, now time.Time) {
	r.mu.Lock()
	if !r.lastPLIFwd.IsZero() && now.Sub(r.lastPLIFwd) < 1500*time.Millisecond {
		r.mu.Unlock()
		return
	}
	r.lastPLIFwd = now
	sendUp := r.sendUpstream
	r.mu.Unlock()

	if sendUp != nil {
		sendUp(PacketPLI, EncodePLIPayload(pli))
	}
}

// CheckSelfCongestion monitors whether local P2 drops or majority child loss persist for >=3s;
// when triggered, notifies onCongested so the server demotes this Depth-1 relay to leaf-only.
func (r *CutThroughRelay) CheckSelfCongestion(congested bool, now time.Time) {
	r.mu.Lock()
	var fire func()
	if congested {
		if r.congestedSince.IsZero() {
			r.congestedSince = now
		} else if !r.congestedSent && now.Sub(r.congestedSince) >= 3*time.Second {
			r.congestedSent = true
			fire = r.onCongested
		}
	} else {
		r.congestedSince = time.Time{}
		r.congestedSent = false
	}
	r.mu.Unlock()

	if fire != nil {
		fire()
	}
}

// Stats returns relay forwarding and local NACK cache counters.
func (r *CutThroughRelay) Stats() (forwardedPkts, forwardedBytes, localNACKHits, upstreamNACKs uint64) {
	return r.forwardedPackets.Load(), r.forwardedBytes.Load(), r.localNACKHits.Load(), r.upstreamNACKFwds.Load()
}

// SetChildren updates downstream targets on the relay's pacer.
func (r *CutThroughRelay) SetChildren(children []PacerChild) {
	if r.pacer != nil {
		r.pacer.SetChildren(children)
	}
}

// SetChildIsolation applies slow-viewer isolation on a specific Depth-2 child.
func (r *CutThroughRelay) SetChildIsolation(peerID uint64, keyframeOnly, paused bool) {
	if r.pacer != nil {
		r.pacer.SetChildIsolation(peerID, keyframeOnly, paused)
	}
}

// ResolveUDPAddr parses virtualIP:port into *net.UDPAddr safely.
func ResolveUDPAddr(ip string, port uint16) *net.UDPAddr {
	parsed := net.ParseIP(ip)
	if parsed == nil || port == 0 {
		return nil
	}
	return &net.UDPAddr{IP: parsed, Port: int(port)}
}
