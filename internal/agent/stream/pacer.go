package stream

import (
	"net"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultPacerInterval = 2 * time.Millisecond
	defaultMaxQueueDepth = 1024
	defaultCacheTTL      = 250 * time.Millisecond
	defaultCacheSize     = 1024
)

// PacketSender writes a raw UDP datagram to the target peer's address.
type PacketSender func(peerID uint64, addr *net.UDPAddr, data []byte) error

// PacerChild describes one downstream child target managed by InterleavedPacer.
type PacerChild struct {
	PeerID       uint64
	Addr         *net.UDPAddr
	KeyframeOnly bool
	Paused       bool
}

type queuedPacket struct {
	data       []byte
	isKeyframe bool
	priority   bool
}

type childQueue struct {
	child PacerChild
	items []queuedPacket
}

// InterleavedPacer smooths video bursts across K<=2 children using a 2ms token bucket and
// round-robin interleaving (Child1.Pkt1 -> Child2.Pkt1 -> Child1.Pkt2 -> ...) so keyframe
// spikes do not bloat home router / ONT upload queues.
type InterleavedPacer struct {
	mu           sync.Mutex
	sendFn       PacketSender
	interval     time.Duration
	maxQueue     int
	targetKbps   int
	overheadKbps int
	burstMaxByte int
	tokens       float64
	children     []*childQueue
	hasChildren  atomic.Bool
	rrCursor     int

	stopCh  chan struct{}
	doneCh  chan struct{}
	running bool

	packetsSent atomic.Uint64
	bytesSent   atomic.Uint64
	dropped     atomic.Uint64
}

// NewInterleavedPacer creates a 2ms interleaved pacer. Call Start() to begin pacing ticks.
func NewInterleavedPacer(sendFn PacketSender, interval time.Duration, initialKbps int) *InterleavedPacer {
	if interval <= 0 {
		interval = defaultPacerInterval
	}
	if initialKbps <= 0 {
		initialKbps = 3000
	}
	p := &InterleavedPacer{
		sendFn:       sendFn,
		interval:     interval,
		maxQueue:     defaultMaxQueueDepth,
		targetKbps:   initialKbps,
		burstMaxByte: 10 * MaxPacketSize,
	}
	return p
}

// SetTargetKbps updates the per-link target video bitrate in kbps; total pacing budget scales by active fanout.
func (p *InterleavedPacer) SetTargetKbps(kbps int) {
	if kbps < 200 {
		kbps = 200
	}
	p.mu.Lock()
	p.targetKbps = kbps
	p.mu.Unlock()
}

// SetOverheadKbps adds fixed per-link bandwidth headroom (e.g. 500 kbps for 48 kHz stereo game audio + headers)
// so concurrent audio never starves video pacing even during ABR downshifts.
func (p *InterleavedPacer) SetOverheadKbps(kbps int) {
	if kbps < 0 {
		kbps = 0
	}
	p.mu.Lock()
	p.overheadKbps = kbps
	p.mu.Unlock()
}

// SetChildren replaces the active downstream child set while preserving existing queues for unchanged children.
func (p *InterleavedPacer) SetChildren(children []PacerChild) {
	p.mu.Lock()
	defer p.mu.Unlock()

	oldByID := make(map[uint64]*childQueue, len(p.children))
	for _, cq := range p.children {
		oldByID[cq.child.PeerID] = cq
	}
	next := make([]*childQueue, 0, len(children))
	for _, ch := range children {
		if ch.PeerID == 0 || ch.Addr == nil {
			continue
		}
		if prev, ok := oldByID[ch.PeerID]; ok {
			// Preserve active slow-viewer isolation state across topology refreshes.
			ch.KeyframeOnly = prev.child.KeyframeOnly
			ch.Paused = prev.child.Paused
			prev.child = ch
			next = append(next, prev)
		} else {
			next = append(next, &childQueue{child: ch})
		}
	}
	p.children = next
	p.hasChildren.Store(len(next) > 0)
	if p.rrCursor >= len(p.children) {
		p.rrCursor = 0
	}
}

// HasChildren reports whether at least one downstream child is currently attached.
func (p *InterleavedPacer) HasChildren() bool {
	return p.hasChildren.Load()
}

// SetChildIsolation updates per-child slow-viewer isolation state (KeyframeOnly / Paused).
func (p *InterleavedPacer) SetChildIsolation(peerID uint64, keyframeOnly, paused bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, cq := range p.children {
		if cq.child.PeerID == peerID {
			cq.child.KeyframeOnly = keyframeOnly
			cq.child.Paused = paused
			if paused {
				cq.items = cq.items[:0]
			}
			return
		}
	}
}

// EnqueueAll fans a single packet out to all active, non-paused children (respecting KeyframeOnly isolation).
// The caller retains ownership of data; EnqueueAll copies it once for safe async transmission.
func (p *InterleavedPacer) EnqueueAll(data []byte, isKeyframe bool) {
	if len(data) == 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.children) == 0 {
		return
	}
	var pktCopy []byte
	for _, cq := range p.children {
		if cq.child.Paused {
			continue
		}
		if cq.child.KeyframeOnly && !isKeyframe {
			continue
		}
		if pktCopy == nil {
			pktCopy = append([]byte(nil), data...)
		}
		p.pushLocked(cq, queuedPacket{data: pktCopy, isKeyframe: isKeyframe})
	}
}

// EnqueuePeer queues a high-priority packet (e.g., NACK retransmit) for one specific child.
func (p *InterleavedPacer) EnqueuePeer(peerID uint64, data []byte, isKeyframe bool) {
	if len(data) == 0 {
		return
	}
	pktCopy := append([]byte(nil), data...)
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, cq := range p.children {
		if cq.child.PeerID == peerID {
			if cq.child.Paused {
				return
			}
			// Insert high-priority retransmits near the front of that child's queue.
			if len(cq.items) >= p.maxQueue {
				cq.items = cq.items[:len(cq.items)-1]
				p.dropped.Add(1)
			}
			cq.items = append([]queuedPacket{{data: pktCopy, isKeyframe: isKeyframe, priority: true}}, cq.items...)
			return
		}
	}
}

func (p *InterleavedPacer) pushLocked(cq *childQueue, pkt queuedPacket) {
	if len(cq.items) >= p.maxQueue {
		// Drop oldest non-keyframe first to preserve IDR recoverability.
		dropIdx := 0
		for i, item := range cq.items {
			if !item.isKeyframe && !item.priority {
				dropIdx = i
				break
			}
		}
		cq.items = append(cq.items[:dropIdx], cq.items[dropIdx+1:]...)
		p.dropped.Add(1)
	}
	cq.items = append(cq.items, pkt)
}

// Start launches the background 2ms pacing loop.
func (p *InterleavedPacer) Start() {
	p.mu.Lock()
	if p.running {
		p.mu.Unlock()
		return
	}
	p.running = true
	p.stopCh = make(chan struct{})
	p.doneCh = make(chan struct{})
	p.mu.Unlock()

	go p.loop()
}

// Stop stops the pacing loop and waits for it to exit cleanly.
func (p *InterleavedPacer) Stop() {
	p.mu.Lock()
	if !p.running {
		p.mu.Unlock()
		return
	}
	p.running = false
	stopCh := p.stopCh
	doneCh := p.doneCh
	p.mu.Unlock()

	close(stopCh)
	<-doneCh
}

func (p *InterleavedPacer) loop() {
	defer close(p.doneCh)
	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()

	lastTick := time.Now()
	for {
		select {
		case <-p.stopCh:
			return
		case now := <-ticker.C:
			dt := now.Sub(lastTick)
			lastTick = now
			minDt := p.interval / 2
			maxDt := p.interval * 10
			if dt < minDt {
				dt = minDt
			} else if dt > maxDt {
				dt = maxDt
			}
			p.flushWithElapsed(dt)
		}
	}
}

// FlushTick executes one pacing interval tick, refilling tokens and sending interleaved packets.
// Exported so unit tests can also deterministically verify burst bounds and interleaving order.
func (p *InterleavedPacer) FlushTick() int {
	return p.flushWithElapsed(p.interval)
}

func (p *InterleavedPacer) flushWithElapsed(dt time.Duration) int {
	type sendOp struct {
		peerID uint64
		addr   *net.UDPAddr
		data   []byte
	}
	var ops []sendOp

	p.mu.Lock()
	activeChildren := 0
	for _, cq := range p.children {
		if !cq.child.Paused && len(cq.items) > 0 {
			activeChildren++
		}
	}
	if activeChildren == 0 {
		p.tokens = 0
		p.mu.Unlock()
		return 0
	}

	fanout := 0
	for _, cq := range p.children {
		if !cq.child.Paused {
			fanout++
		}
	}
	if fanout < 1 {
		fanout = 1
	}
	// Total bytes per tick across non-paused children (1.50x video headroom for IDR bursts + explicit audio overhead).
	perLinkKbps := float64(p.targetKbps)*1.50 + float64(p.overheadKbps)
	totalBps := perLinkKbps * 1000.0 * float64(fanout)
	bytesPerTick := (totalBps / 8.0) * dt.Seconds()
	p.tokens += bytesPerTick
	maxBurst := float64(p.burstMaxByte)
	if maxBurst < float64(MaxPacketSize) {
		maxBurst = float64(MaxPacketSize)
	}
	if bytesPerTick*2 > maxBurst {
		maxBurst = bytesPerTick * 2
	}
	if p.tokens > maxBurst {
		p.tokens = maxBurst
	}

	// Round-robin interleave: send at most 1 packet per child per pass until tokens run low.
	n := len(p.children)
	for p.tokens > 0 {
		sentInPass := false
		start := p.rrCursor
		for step := 0; step < n && p.tokens > 0; step++ {
			idx := (start + step) % n
			cq := p.children[idx]
			if cq.child.Paused || len(cq.items) == 0 {
				continue
			}
			pkt := cq.items[0]
			cq.items[0] = queuedPacket{}
			cq.items = cq.items[1:]
			if len(cq.items) == 0 {
				cq.items = cq.items[:0]
			}
			p.tokens -= float64(len(pkt.data))
			ops = append(ops, sendOp{
				peerID: cq.child.PeerID,
				addr:   cq.child.Addr,
				data:   pkt.data,
			})
			p.rrCursor = (idx + 1) % n
			sentInPass = true
		}
		if !sentInPass {
			break
		}
	}
	sendFn := p.sendFn
	p.mu.Unlock()

	sent := 0
	for _, op := range ops {
		if sendFn != nil {
			if err := sendFn(op.peerID, op.addr, op.data); err == nil {
				p.packetsSent.Add(1)
				p.bytesSent.Add(uint64(len(op.data)))
				sent++
			}
		}
	}
	return sent
}

// Stats returns cumulative pacing counters.
func (p *InterleavedPacer) Stats() (packetsSent, bytesSent, dropped uint64) {
	return p.packetsSent.Load(), p.bytesSent.Load(), p.dropped.Load()
}

// RetransmitCache is a bounded ring buffer storing recently transmitted UDP packets
// for local hop-by-hop NACK recovery within the 250ms live window.
type RetransmitCache struct {
	mu      sync.RWMutex
	entries []cacheSlot
	ttl     time.Duration
}

type cacheSlot struct {
	seq      uint32
	storedAt time.Time
	data     []byte
}

// NewRetransmitCache creates a ring buffer of capacity size (default 1024) and TTL (default 250ms).
func NewRetransmitCache(size int, ttl time.Duration) *RetransmitCache {
	if size <= 0 {
		size = defaultCacheSize
	}
	if ttl <= 0 {
		ttl = defaultCacheTTL
	}
	return &RetransmitCache{
		entries: make([]cacheSlot, size),
		ttl:     ttl,
	}
}

// Put stores a copy of raw packet bytes indexed by seq.
func (c *RetransmitCache) Put(seq uint32, raw []byte, now time.Time) {
	if len(raw) == 0 {
		return
	}
	cp := append([]byte(nil), raw...)
	idx := int(seq) % len(c.entries)
	c.mu.Lock()
	c.entries[idx] = cacheSlot{seq: seq, storedAt: now, data: cp}
	c.mu.Unlock()
}

// Get retrieves the cached raw packet bytes for seq if present and not expired past TTL.
func (c *RetransmitCache) Get(seq uint32, now time.Time) ([]byte, bool) {
	idx := int(seq) % len(c.entries)
	c.mu.RLock()
	slot := c.entries[idx]
	c.mu.RUnlock()
	if len(slot.data) == 0 || slot.seq != seq {
		return nil, false
	}
	if now.Sub(slot.storedAt) > c.ttl {
		return nil, false
	}
	return slot.data, true
}
