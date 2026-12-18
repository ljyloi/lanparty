package stream

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

const (
	defaultNACKDelay          = 15 * time.Millisecond
	defaultNACKRetry          = 45 * time.Millisecond
	defaultNACKMaxAge         = 240 * time.Millisecond
	defaultPLICooldown        = 1500 * time.Millisecond
	defaultParentSilenceLimit = 300 * time.Millisecond
	defaultDepth2RTTLimitMs   = 120
	maxInFlightFrames         = 16
	MaxFragmentsPerFrame      = 512
)

// DecodedFrame is a completely reassembled video/synthetic frame ready for the player bridge.
type DecodedFrame struct {
	StreamID    string               `json:"stream_id"`
	FrameID     uint32               `json:"frame_id"`
	Codec       protocol.StreamCodec `json:"codec"`
	IsKeyframe  bool                 `json:"is_keyframe"`
	TimestampUs uint32               `json:"timestamp_us"`
	Payload     []byte               `json:"-"`
}

// ReceiverConfig configures a FrameReceiver instance.
type ReceiverConfig struct {
	LocalPeerID        uint64
	StreamID           string
	ParentPeerID       uint64
	HopDepth           uint8
	NACKDelay          time.Duration
	ParentSilenceLimit time.Duration
	SendControl        func(subType PacketSubType, payload []byte)
	OnFrame            func(frame DecodedFrame)
	OnAudio            func(audio DecodedAudio)
	OnParentSilence    func(parentPeerID uint64)
	OnLatencyBreach    func(parentPeerID uint64, rttMs int)
}

type pendingNACK struct {
	detectedAt time.Time
	lastSentAt time.Time
	attempts   int
}

type frameAssembler struct {
	frameID     uint32
	codec       protocol.StreamCodec
	isKeyframe  bool
	timestampUs uint32
	fragCnt     uint16
	received    int
	frags       [][]byte
	firstSeenAt time.Time
}

// FrameReceiver handles out-of-order UDP video fragment reassembly, 15ms delayed NACK generation,
// 1.5s throttled PLI requests, 1s ReceiverReport emission, 300ms parent-silence failover, and
// Depth-2 >120ms latency circuit breaking.
type FrameReceiver struct {
	mu                 sync.Mutex
	localPeerID        uint64
	streamID           string
	streamHash         uint32
	parentPeerID       uint64
	hopDepth           uint8
	nackDelay          time.Duration
	parentSilenceLimit time.Duration

	sendControl     func(PacketSubType, []byte)
	onFrame         func(DecodedFrame)
	onAudio         func(DecodedAudio)
	onParentSilence func(uint64)
	onLatencyBreach func(uint64, int)

	hasSeq          bool
	highestSeq      uint32
	missing         map[uint32]*pendingNACK
	frames          map[uint32]*frameAssembler
	lastDeliveredID uint32
	lastPLISent     time.Time

	subscribedAt   time.Time
	lastPacketAt   time.Time
	silenceFired   bool
	breachStreak   int
	breachFired    bool
	lastReportAt   time.Time
	windowExpected uint32
	windowLost     uint32
	windowBytes    uint64
	lastLossPerm   uint16
	lastRTTMs      uint16
	lastRecvKbps   uint32

	packetsRecv     atomic.Uint64
	framesDelivered atomic.Uint64
	nacksSent       atomic.Uint64
	plisSent        atomic.Uint64
}

// NewFrameReceiver creates a FrameReceiver for an active subscription.
func NewFrameReceiver(cfg ReceiverConfig) *FrameReceiver {
	if cfg.NACKDelay <= 0 {
		cfg.NACKDelay = defaultNACKDelay
	}
	if cfg.ParentSilenceLimit <= 0 {
		cfg.ParentSilenceLimit = defaultParentSilenceLimit
	}
	now := time.Now()
	return &FrameReceiver{
		localPeerID:        cfg.LocalPeerID,
		streamID:           cfg.StreamID,
		streamHash:         HashStreamID(cfg.StreamID),
		parentPeerID:       cfg.ParentPeerID,
		hopDepth:           cfg.HopDepth,
		nackDelay:          cfg.NACKDelay,
		parentSilenceLimit: cfg.ParentSilenceLimit,
		sendControl:        cfg.SendControl,
		onFrame:            cfg.OnFrame,
		onAudio:            cfg.OnAudio,
		onParentSilence:    cfg.OnParentSilence,
		onLatencyBreach:    cfg.OnLatencyBreach,
		missing:            make(map[uint32]*pendingNACK),
		frames:             make(map[uint32]*frameAssembler),
		subscribedAt:       now,
		lastReportAt:       now,
	}
}

// UpdateParent updates the expected parent peer and hop depth after topology failover without destroying state.
func (r *FrameReceiver) UpdateParent(parentPeerID uint64, hopDepth uint8, now time.Time) {
	r.mu.Lock()
	if r.parentPeerID != parentPeerID {
		r.parentPeerID = parentPeerID
		r.subscribedAt = now
		r.lastPacketAt = time.Time{}
		r.silenceFired = false
		r.breachStreak = 0
		r.breachFired = false
	}
	r.hopDepth = hopDepth
	r.mu.Unlock()
}

// UpdateObservedRTT feeds external transport RTT (e.g. from MagicBind / ping) into receiver reports
// and Depth-2 latency circuit breaking.
func (r *FrameReceiver) UpdateObservedRTT(rttMs int) {
	if rttMs < 0 {
		rttMs = 0
	}
	if rttMs > 65535 {
		rttMs = 65535
	}
	r.mu.Lock()
	r.lastRTTMs = uint16(rttMs)
	r.mu.Unlock()
}

// OnPacket ingests a decoded video or audio packet, tracks missing sequence gaps, and delivers completed frames.
func (r *FrameReceiver) OnPacket(hdr PacketHeader, payload []byte, now time.Time) {
	if r.streamHash != 0 && hdr.StreamHash != r.streamHash {
		return
	}
	if hdr.SubType == PacketAudio {
		r.packetsRecv.Add(1)
		r.mu.Lock()
		r.lastPacketAt = now
		r.silenceFired = false
		r.windowBytes += uint64(StreamHeaderSize + len(payload))
		onAudio := r.onAudio
		streamID := r.streamID
		r.mu.Unlock()
		if onAudio != nil && len(payload) >= streamAudioADPCMHeaderSize {
			if pcm, err := DecodeStereoADPCM(payload); err == nil && len(pcm) > 0 {
				onAudio(DecodedAudio{
					StreamID:    streamID,
					TimestampUs: hdr.TimestampUs,
					SampleRate:  StreamAudioSampleRate,
					Channels:    StreamAudioChannels,
					PCM:         pcm,
				})
			}
		}
		return
	}
	if hdr.SubType != PacketVideo {
		return
	}
	if hdr.FragCnt == 0 || hdr.FragCnt > MaxFragmentsPerFrame || hdr.FragIdx >= hdr.FragCnt {
		return
	}

	r.packetsRecv.Add(1)

	var completed *DecodedFrame
	var onFrame func(DecodedFrame)

	r.mu.Lock()
	r.lastPacketAt = now
	r.silenceFired = false
	r.windowBytes += uint64(StreamHeaderSize + len(payload))

	if !r.hasSeq {
		r.hasSeq = true
		r.highestSeq = hdr.Seq
		r.windowExpected++
	} else if seqGreater(hdr.Seq, r.highestSeq) {
		gap := hdr.Seq - r.highestSeq
		r.windowExpected += gap
		if gap > 1 && gap <= 256 {
			for s := r.highestSeq + 1; s < hdr.Seq; s++ {
				if _, exists := r.missing[s]; !exists {
					r.missing[s] = &pendingNACK{detectedAt: now}
				}
			}
		}
		r.highestSeq = hdr.Seq
	} else {
		// Out-of-order arrival or NACK retransmission filled a gap!
		delete(r.missing, hdr.Seq)
	}

	// Ignore very old frames already passed by delivery.
	if r.lastDeliveredID != 0 && hdr.FrameID <= r.lastDeliveredID {
		r.mu.Unlock()
		return
	}

	fa, ok := r.frames[hdr.FrameID]
	if !ok {
		if len(r.frames) >= maxInFlightFrames {
			r.evictOldestFrameLocked()
		}
		fa = &frameAssembler{
			frameID:     hdr.FrameID,
			codec:       hdr.Codec(),
			isKeyframe:  hdr.IsKeyframe(),
			timestampUs: hdr.TimestampUs,
			fragCnt:     hdr.FragCnt,
			frags:       make([][]byte, hdr.FragCnt),
			firstSeenAt: now,
		}
		r.frames[hdr.FrameID] = fa
	}

	if int(hdr.FragIdx) < len(fa.frags) && fa.frags[hdr.FragIdx] == nil {
		fa.frags[hdr.FragIdx] = append([]byte(nil), payload...)
		fa.received++
	}

	if fa.received == int(fa.fragCnt) {
		totalLen := 0
		for _, f := range fa.frags {
			totalLen += len(f)
		}
		buf := make([]byte, 0, totalLen)
		for _, f := range fa.frags {
			buf = append(buf, f...)
		}
		completed = &DecodedFrame{
			StreamID:    r.streamID,
			FrameID:     fa.frameID,
			Codec:       fa.codec,
			IsKeyframe:  fa.isKeyframe,
			TimestampUs: fa.timestampUs,
			Payload:     buf,
		}
		r.lastDeliveredID = fa.frameID
		delete(r.frames, fa.frameID)
		// Drop any older incomplete frames once a newer frame is complete.
		for fid := range r.frames {
			if fid < fa.frameID {
				delete(r.frames, fid)
			}
		}
		onFrame = r.onFrame
	}
	r.mu.Unlock()

	if completed != nil {
		r.framesDelivered.Add(1)
		if onFrame != nil {
			onFrame(*completed)
		}
	}
}

func (r *FrameReceiver) evictOldestFrameLocked() {
	var oldestID uint32
	var oldestAt time.Time
	first := true
	for fid, fa := range r.frames {
		if first || fa.firstSeenAt.Before(oldestAt) {
			oldestID = fid
			oldestAt = fa.firstSeenAt
			first = false
		}
	}
	if !first {
		delete(r.frames, oldestID)
	}
}

// Tick runs periodic maintenance (recommended every 10ms):
//   - emits delayed NACKs for packets still missing past NACKDelay
//   - expires unrecoverable gaps past 240ms and issues throttled PLI
//   - emits 1s ReceiverReport upstream
//   - checks 300ms parent-silence failover and Depth-2 >120ms latency circuit breaker
func (r *FrameReceiver) Tick(now time.Time) {
	var (
		nackSeqs      []uint32
		needPLI       bool
		lastFrameID   uint32
		sendReport    *ReceiverReportPayload
		silenceParent uint64
		breachParent  uint64
		breachRTT     int
		sendCtrl      func(PacketSubType, []byte)
		onSilence     func(uint64)
		onBreach      func(uint64, int)
	)

	r.mu.Lock()
	sendCtrl = r.sendControl
	onSilence = r.onParentSilence
	onBreach = r.onLatencyBreach

	// 1. NACK & unrecoverable gap check.
	for seq, pn := range r.missing {
		age := now.Sub(pn.detectedAt)
		if age >= defaultNACKMaxAge {
			delete(r.missing, seq)
			r.windowLost++
			needPLI = true
			continue
		}
		if age >= r.nackDelay && (pn.lastSentAt.IsZero() || now.Sub(pn.lastSentAt) >= defaultNACKRetry) {
			if len(nackSeqs) < 64 {
				nackSeqs = append(nackSeqs, seq)
				pn.lastSentAt = now
				pn.attempts++
			}
		}
	}

	// Expire stale incomplete frames (> 240ms) and trigger PLI.
	for fid, fa := range r.frames {
		if now.Sub(fa.firstSeenAt) >= defaultNACKMaxAge {
			delete(r.frames, fid)
			needPLI = true
		}
	}

	if needPLI {
		if !r.lastPLISent.IsZero() && now.Sub(r.lastPLISent) < defaultPLICooldown {
			needPLI = false
		} else {
			r.lastPLISent = now
			lastFrameID = r.lastDeliveredID
		}
	}

	// 2. Parent-silence 300ms failover check.
	if r.parentPeerID != 0 && !r.silenceFired {
		ref := r.lastPacketAt
		if ref.IsZero() {
			// Give a brand-new subscription a slightly wider grace before first packet arrives (2x silence limit).
			if now.Sub(r.subscribedAt) >= r.parentSilenceLimit*2 {
				r.silenceFired = true
				silenceParent = r.parentPeerID
			}
		} else if now.Sub(ref) >= r.parentSilenceLimit {
			r.silenceFired = true
			silenceParent = r.parentPeerID
		}
	}

	// 3. Periodic 1s ReceiverReport & Depth-2 >120ms circuit breaker.
	if now.Sub(r.lastReportAt) >= time.Second {
		elapsed := now.Sub(r.lastReportAt).Seconds()
		r.lastReportAt = now

		lossPerm := uint16(0)
		if r.windowExpected > 0 {
			lost := r.windowLost
			if lost > r.windowExpected {
				lost = r.windowExpected
			}
			lossPerm = uint16((uint64(lost) * 1000) / uint64(r.windowExpected))
		}
		recvKbps := uint32(0)
		if elapsed > 0 {
			recvKbps = uint32(float64(r.windowBytes*8) / (elapsed * 1000.0))
		}
		r.lastLossPerm = lossPerm
		r.lastRecvKbps = recvKbps
		r.windowExpected = 0
		r.windowLost = 0
		r.windowBytes = 0

		rep := ReceiverReportPayload{
			SenderPeerID: r.localPeerID,
			LossPermille: lossPerm,
			RTTMs:        r.lastRTTMs,
			HopDepth:     r.hopDepth,
			RecvKbps:     recvKbps,
		}
		sendReport = &rep

		if r.hopDepth >= 2 && r.parentPeerID != 0 {
			if int(r.lastRTTMs) > defaultDepth2RTTLimitMs {
				r.breachStreak++
				if r.breachStreak >= 2 && !r.breachFired {
					r.breachFired = true
					breachParent = r.parentPeerID
					breachRTT = int(r.lastRTTMs)
				}
			} else {
				r.breachStreak = 0
			}
		}
	}
	localPeerID := r.localPeerID
	r.mu.Unlock()

	if len(nackSeqs) > 0 && sendCtrl != nil {
		r.nacksSent.Add(uint64(len(nackSeqs)))
		sendCtrl(PacketNACK, EncodeNACKPayload(NACKPayload{
			SenderPeerID: localPeerID,
			Seqs:         nackSeqs,
		}))
	}
	if needPLI && sendCtrl != nil {
		r.plisSent.Add(1)
		sendCtrl(PacketPLI, EncodePLIPayload(PLIPayload{
			SenderPeerID: localPeerID,
			LastFrameID:  lastFrameID,
		}))
	}
	if sendReport != nil && sendCtrl != nil {
		sendCtrl(PacketReceiverReport, EncodeReceiverReport(*sendReport))
	}
	if silenceParent != 0 && onSilence != nil {
		onSilence(silenceParent)
	}
	if breachParent != 0 && onBreach != nil {
		onBreach(breachParent, breachRTT)
	}
}

// ReceiverStats summarizes live viewer reception metrics.
type ReceiverStats struct {
	PacketsRecv     uint64
	FramesDelivered uint64
	NACKsSent       uint64
	PLIsSent        uint64
	LossPermille    uint16
	RTTMs           uint16
	RecvKbps        uint32
}

// Stats returns the latest receiver telemetry snapshot.
func (r *FrameReceiver) Stats() ReceiverStats {
	r.mu.Lock()
	loss := r.lastLossPerm
	rtt := r.lastRTTMs
	kbps := r.lastRecvKbps
	r.mu.Unlock()
	return ReceiverStats{
		PacketsRecv:     r.packetsRecv.Load(),
		FramesDelivered: r.framesDelivered.Load(),
		NACKsSent:       r.nacksSent.Load(),
		PLIsSent:        r.plisSent.Load(),
		LossPermille:    loss,
		RTTMs:           rtt,
		RecvKbps:        kbps,
	}
}

func seqGreater(a, b uint32) bool {
	return int32(a-b) > 0
}
