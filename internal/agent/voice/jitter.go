package voice

import (
	"math"
	"sync"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

const (
	// MinJitterDelay is the minimum adaptive jitter buffer target depth (1 frame = 20 ms).
	MinJitterDelay = 20 * time.Millisecond
	// DefaultJitterDelay is the initial target jitter buffer depth (2 frames = 40 ms).
	DefaultJitterDelay = 40 * time.Millisecond
	// MaxJitterDelay is the maximum adaptive jitter buffer depth (6 frames = 120 ms).
	MaxJitterDelay = 120 * time.Millisecond

	minJitterFrames     = 1
	defaultJitterFrames = 2
	maxJitterFrames     = 6
	maxPLCFrames        = 5
)

// JitterPacket holds a single sequenced voice frame stored inside a peer's JitterBuffer.
type JitterPacket struct {
	Seq       uint16
	Timestamp uint32
	Codec     protocol.VoiceCodec
	Payload   []byte
	PCM       []int16
	Speaking  bool
}

// JitterStats exposes live packet loss, RFC 3550 jitter, and buffering telemetry.
type JitterStats struct {
	LossPct        float64
	JitterMs       float64
	TargetDelayMs  float64
	BufferedFrames int
	Received       uint64
	Lost           uint64
	PLCCount       uint64
}

// JitterBuffer is a per-peer adaptive jitter buffer supporting wrap-around uint16 reordering,
// RFC 3550 inter-arrival jitter estimation, packet loss tracking, and smooth fade-out PLC.
type JitterBuffer struct {
	mu sync.Mutex

	packets map[uint16]JitterPacket

	initialized  bool
	primed       bool
	primeWaits   int
	nextSeq      uint16
	highestSeq   uint16
	targetFrames int

	// RFC 3550 inter-arrival jitter estimator (in milliseconds).
	hasPrevTransit bool
	prevTransitMs  float64
	jitterMs       float64

	// Loss tracking counters.
	receivedTotal uint64
	lostTotal     uint64
	plcCount      uint64

	// Sliding window of recent delivery outcomes (true=received, false=lost) for responsive LossPct.
	lossWin     [100]bool
	lossWinIdx  int
	lossWinLen  int
	lossWinLost int

	// Discontinuity detection for non-empty buffers (e.g. sender rejoin with new random txSeq).
	jumpCandidateSeq   uint16
	jumpCandidateCount int

	// Smooth fade-out PLC state.
	lastGoodPCM       []int16
	consecutiveMisses int
}

// NewJitterBuffer creates a new adaptive JitterBuffer with targetDelay=40ms (20ms..120ms range).
func NewJitterBuffer() *JitterBuffer {
	return &JitterBuffer{
		packets:      make(map[uint16]JitterPacket, 16),
		targetFrames: defaultJitterFrames,
	}
}

// Reset clears buffered audio and resets sequence tracking (e.g. on channel rejoin).
func (jb *JitterBuffer) Reset() {
	jb.mu.Lock()
	defer jb.mu.Unlock()
	jb.packets = make(map[uint16]JitterPacket, 16)
	jb.initialized = false
	jb.primed = false
	jb.primeWaits = 0
	jb.targetFrames = defaultJitterFrames
	jb.hasPrevTransit = false
	jb.prevTransitMs = 0
	jb.jitterMs = 0
	jb.jumpCandidateSeq = 0
	jb.jumpCandidateCount = 0
	jb.lastGoodPCM = nil
	jb.consecutiveMisses = 0
}

// Push inserts a received packet into the jitter buffer and updates RFC 3550 jitter statistics.
func (jb *JitterBuffer) Push(pkt JitterPacket, arrival time.Time) {
	jb.mu.Lock()
	defer jb.mu.Unlock()

	if arrival.IsZero() {
		arrival = time.Now()
	}

	// 1. Update RFC 3550 inter-arrival jitter estimate:
	//    D = |(R_j - R_i) - (S_j - S_i)|, J += (D - J) / 16.
	senderMs := float64(pkt.Timestamp) / float64(SampleRate/1000)
	if pkt.Timestamp == 0 {
		senderMs = float64(pkt.Seq) * float64(FrameDurationMs)
	}
	arrivalMs := float64(arrival.UnixNano()) / 1e6
	transitMs := arrivalMs - senderMs
	if jb.hasPrevTransit {
		d := math.Abs(transitMs - jb.prevTransitMs)
		// Ignore huge jumps from talkspurt pauses (> 500 ms) so jitter reflects real network variance.
		if d < 500.0 {
			jb.jitterMs += (d - jb.jitterMs) / 16.0
		}
	} else {
		jb.hasPrevTransit = true
	}
	jb.prevTransitMs = transitMs

	// Adapt target playout depth between 20 ms (1 frame) and 120 ms (6 frames).
	desired := int(math.Ceil((jb.jitterMs*2.0 + float64(FrameDurationMs)) / float64(FrameDurationMs)))
	if desired < minJitterFrames {
		desired = minJitterFrames
	} else if desired > maxJitterFrames {
		desired = maxJitterFrames
	}
	jb.targetFrames = desired

	// 2. First packet or large sequence discontinuity (new talkspurt or sender rejoin).
	if !jb.initialized {
		jb.initialized = true
		jb.nextSeq = pkt.Seq
		jb.highestSeq = pkt.Seq
		jb.primed = false
		jb.primeWaits = 0
		jb.jumpCandidateCount = 0
		jb.packets[pkt.Seq] = cloneJitterPacket(pkt)
		jb.receivedTotal++
		jb.recordOutcomeLocked(true)
		return
	}

	deltaFromNext := seqDiff(pkt.Seq, jb.nextSeq)
	if deltaFromNext > 25 || deltaFromNext < -25 {
		// Resync immediately when idle; when buffered packets remain, require 2 consecutive
		// packets near the new sequence cursor so a single stray packet cannot disrupt playout,
		// while a sender reconnecting with a freshly randomized txSeq resyncs within 40ms.
		shouldResync := len(jb.packets) == 0
		if !shouldResync {
			jumpDelta := seqDiff(pkt.Seq, jb.jumpCandidateSeq)
			if jb.jumpCandidateCount > 0 && jumpDelta >= -4 && jumpDelta <= 4 {
				shouldResync = true
			} else {
				jb.jumpCandidateSeq = pkt.Seq
				jb.jumpCandidateCount = 1
				return
			}
		}
		if shouldResync {
			clear(jb.packets)
			jb.nextSeq = pkt.Seq
			jb.highestSeq = pkt.Seq
			jb.primed = false
			jb.primeWaits = 0
			jb.consecutiveMisses = 0
			jb.jumpCandidateCount = 0
			jb.packets[pkt.Seq] = cloneJitterPacket(pkt)
			jb.receivedTotal++
			jb.recordOutcomeLocked(true)
			return
		}
	}
	jb.jumpCandidateCount = 0

	// Drop packets that arrived strictly too late (already played out).
	if deltaFromNext < 0 {
		return
	}

	// Ignore exact duplicate sequence numbers.
	if _, exists := jb.packets[pkt.Seq]; exists {
		return
	}

	jb.packets[pkt.Seq] = cloneJitterPacket(pkt)
	jb.receivedTotal++
	jb.recordOutcomeLocked(true)

	if seqDiff(pkt.Seq, jb.highestSeq) > 0 {
		jb.highestSeq = pkt.Seq
	}

	// Prevent unbounded latency buildup if producer bursts ahead of consumer.
	// Evict the earliest buffered sequence directly in O(len(packets)) rather than stepping nextSeq++ linearly.
	for len(jb.packets) > maxJitterFrames+2 {
		var (
			found    bool
			earliest uint16
			minDelta int32
		)
		for seq := range jb.packets {
			d := seqDiff(seq, jb.nextSeq)
			if !found || d < minDelta {
				found = true
				earliest = seq
				minDelta = d
			}
		}
		if !found {
			break
		}
		delete(jb.packets, earliest)
		jb.nextSeq = earliest + 1
	}
}

// JitterPopResult carries the popped packet plus loss-concealment metadata needed for
// sequential Opus decoding, In-Band FEC recovery, mid-stream PLC, and DTX tail fade-out.
type JitterPopResult struct {
	Packet      JitterPacket
	OK          bool
	PLC         bool
	HasFuture   bool   // true = genuine mid-stream packet loss; false = end-of-talkspurt DTX fade-out
	NextPayload []byte // raw encoded payload of seq+1 when already buffered (for Opus In-Band FEC)
}

// UpdateLastGoodPCM records externally decoded PCM (e.g. post-jitter-buffer Opus decoding)
// so end-of-talkspurt DTX fade-out smoothly tapers the real decoded waveform.
func (jb *JitterBuffer) UpdateLastGoodPCM(pcm []int16) {
	if len(pcm) == 0 {
		return
	}
	jb.mu.Lock()
	if cap(jb.lastGoodPCM) < len(pcm) {
		jb.lastGoodPCM = make([]int16, len(pcm))
	}
	jb.lastGoodPCM = jb.lastGoodPCM[:len(pcm)]
	copy(jb.lastGoodPCM, pcm)
	jb.mu.Unlock()
}

// Pop pulls the next 20 ms PCM frame in sequence order.
// Returns (pcm, ok, plc):
//   - ok == false: buffer is empty / priming / idle (caller treats as silence)
//   - ok == true, plc == false: authentic decoded audio frame
//   - ok == true, plc == true: smooth fade-out packet loss concealment frame
func (jb *JitterBuffer) Pop() (pcm []int16, ok bool, plc bool) {
	pkt, hasPkt, isPLC := jb.PopPacket()
	if !hasPkt {
		return nil, false, false
	}
	return pkt.PCM, true, isPLC
}

// PopPacket pulls the next sequenced JitterPacket (or generates a smooth fade-out PLC frame on drop).
func (jb *JitterBuffer) PopPacket() (pkt JitterPacket, ok bool, plc bool) {
	res := jb.PopEx()
	if !res.OK {
		return JitterPacket{}, false, false
	}
	// Preserve legacy contract for PopPacket callers: do not emit empty-PCM PLC frames when lastGoodPCM is empty.
	if res.PLC && len(res.Packet.PCM) == 0 {
		return JitterPacket{}, false, false
	}
	return res.Packet, true, res.PLC
}

// PopEx pulls the next sequenced JitterPacket with explicit HasFuture and NextPayload hints so
// stateful codecs like Opus can decode strictly in-order, recover lost frames via In-Band FEC,
// invoke native PLC only on genuine mid-stream loss, and smoothly fade out on DTX silence.
func (jb *JitterBuffer) PopEx() JitterPopResult {
	jb.mu.Lock()
	defer jb.mu.Unlock()

	if !jb.initialized {
		return JitterPopResult{}
	}

	// Wait until target playout depth is primed (bounded to 2 ticks so single-packet bursts aren't stuck).
	if !jb.primed {
		if len(jb.packets) == 0 {
			return JitterPopResult{}
		}
		if len(jb.packets) < jb.targetFrames && jb.primeWaits < jb.targetFrames {
			jb.primeWaits++
			return JitterPopResult{}
		}
		jb.primed = true
		jb.primeWaits = 0
	}

	// Normal in-order hit.
	if p, exists := jb.packets[jb.nextSeq]; exists {
		delete(jb.packets, jb.nextSeq)
		jb.nextSeq++
		jb.consecutiveMisses = 0
		if len(p.PCM) > 0 {
			if cap(jb.lastGoodPCM) < len(p.PCM) {
				jb.lastGoodPCM = make([]int16, len(p.PCM))
			}
			jb.lastGoodPCM = jb.lastGoodPCM[:len(p.PCM)]
			copy(jb.lastGoodPCM, p.PCM)
		}
		return JitterPopResult{
			Packet: p,
			OK:     true,
			PLC:    false,
		}
	}

	// Missing frame: check whether future packets exist (definite packet loss) or stream is fading out.
	hasFuture := jb.hasFuturePacketLocked()
	var nextPayload []byte
	missingSeq := jb.nextSeq
	if hasFuture {
		if np, ok := jb.packets[missingSeq+1]; ok && len(np.Payload) > 0 {
			nextPayload = append([]byte(nil), np.Payload...)
		}
		jb.lostTotal++
		jb.recordOutcomeLocked(false)
		jb.nextSeq++
	} else if jb.consecutiveMisses == 0 && len(jb.lastGoodPCM) == 0 {
		jb.primed = false
		return JitterPopResult{}
	} else {
		// Stream may have ended or packet is delayed; still advance smoothly for up to maxPLCFrames
		// only if future frames arrive or to gracefully fade out the tail.
		if jb.consecutiveMisses >= maxPLCFrames {
			jb.primed = false
			jb.lastGoodPCM = nil
			return JitterPopResult{}
		}
	}

	jb.consecutiveMisses++
	if jb.consecutiveMisses > maxPLCFrames {
		if !hasFuture {
			jb.primed = false
			jb.lastGoodPCM = nil
		}
		return JitterPopResult{}
	}

	if len(jb.lastGoodPCM) == 0 {
		if !hasFuture {
			jb.primed = false
			return JitterPopResult{}
		}
		// Genuine mid-stream loss on an encoded-only stream (e.g. Opus before first decoded PCM):
		// still signal PLC+HasFuture+NextPayload so caller can invoke DecodeFEC/DecodePLC.
		jb.plcCount++
		return JitterPopResult{
			Packet:      JitterPacket{Seq: missingSeq, Speaking: true},
			OK:          true,
			PLC:         true,
			HasFuture:   true,
			NextPayload: nextPayload,
		}
	}

	// Smooth fade-out PLC: ramp attenuation smoothly across the frame to avoid clicks.
	n := len(jb.lastGoodPCM)
	concealed := make([]int16, n)
	startGain := math.Pow(0.65, float64(jb.consecutiveMisses-1))
	endGain := math.Pow(0.65, float64(jb.consecutiveMisses))
	invN := 1.0 / float64(n)
	for i, s := range jb.lastGoodPCM {
		g := startGain + (endGain-startGain)*float64(i)*invN
		concealed[i] = clampInt16(int(math.Round(float64(s) * g)))
	}
	jb.plcCount++
	return JitterPopResult{
		Packet: JitterPacket{
			Seq:      missingSeq,
			PCM:      concealed,
			Speaking: true,
		},
		OK:          true,
		PLC:         true,
		HasFuture:   hasFuture,
		NextPayload: nextPayload,
	}
}

// Stats returns a snapshot of packet loss percentage, jitter in ms, and buffer metrics.
func (jb *JitterBuffer) Stats() JitterStats {
	jb.mu.Lock()
	defer jb.mu.Unlock()
	var lossPct float64
	if jb.lossWinLen > 0 {
		lossPct = (float64(jb.lossWinLost) / float64(jb.lossWinLen)) * 100.0
	}
	return JitterStats{
		LossPct:        lossPct,
		JitterMs:       jb.jitterMs,
		TargetDelayMs:  float64(jb.targetFrames * FrameDurationMs),
		BufferedFrames: len(jb.packets),
		Received:       jb.receivedTotal,
		Lost:           jb.lostTotal,
		PLCCount:       jb.plcCount,
	}
}

func (jb *JitterBuffer) hasFuturePacketLocked() bool {
	for seq := range jb.packets {
		if seqDiff(seq, jb.nextSeq) > 0 {
			return true
		}
	}
	return false
}

func (jb *JitterBuffer) recordOutcomeLocked(received bool) {
	if jb.lossWinLen < len(jb.lossWin) {
		jb.lossWin[jb.lossWinIdx] = received
		if !received {
			jb.lossWinLost++
		}
		jb.lossWinLen++
	} else {
		old := jb.lossWin[jb.lossWinIdx]
		if !old {
			jb.lossWinLost--
		}
		jb.lossWin[jb.lossWinIdx] = received
		if !received {
			jb.lossWinLost++
		}
	}
	jb.lossWinIdx = (jb.lossWinIdx + 1) % len(jb.lossWin)
}

// seqDiff computes signed wrap-around-safe sequence difference (a - b).
func seqDiff(a, b uint16) int32 {
	return int32(int16(a - b))
}

func cloneJitterPacket(pkt JitterPacket) JitterPacket {
	cp := pkt
	if len(pkt.Payload) > 0 {
		cp.Payload = append([]byte(nil), pkt.Payload...)
	}
	if len(pkt.PCM) > 0 {
		cp.PCM = append([]int16(nil), pkt.PCM...)
	}
	return cp
}
