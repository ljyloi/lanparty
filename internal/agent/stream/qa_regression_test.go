package stream

import (
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestReceiverPreservesIncompleteKeyframeDuringNACKWindow(t *testing.T) {
	var delivered []uint32
	rx := NewFrameReceiver(ReceiverConfig{
		LocalPeerID:  2,
		StreamID:     "stream-nack",
		ParentPeerID: 1,
		HopDepth:     1,
		OnFrame: func(frame DecodedFrame) {
			delivered = append(delivered, frame.FrameID)
		},
	})
	hash := HashStreamID("stream-nack")
	t0 := time.Now()

	// Frame 1 (keyframe, 2 fragments): frag 0 arrives, frag 1 is dropped initially.
	rx.OnPacket(PacketHeader{
		SubType:    PacketVideo,
		Flags:      MakeHeaderFlags(protocol.StreamCodecH264, true, false),
		StreamHash: hash,
		Seq:        1,
		FrameID:    1,
		FragIdx:    0,
		FragCnt:    2,
	}, []byte("kf-part0"), t0)

	// Frame 2 (delta, 1 fragment) completes before Frame 1's NACK retransmit arrives.
	rx.OnPacket(PacketHeader{
		SubType:    PacketVideo,
		Flags:      MakeHeaderFlags(protocol.StreamCodecH264, false, false),
		StreamHash: hash,
		Seq:        3,
		FrameID:    2,
		FragIdx:    0,
		FragCnt:    1,
	}, []byte("delta-2"), t0.Add(10*time.Millisecond))

	if len(delivered) != 0 {
		t.Fatalf("delta frame 2 should wait while keyframe 1 is in NACK recovery window, got delivered=%v", delivered)
	}

	// NACK retransmit for Frame 1 frag 1 arrives 20ms later.
	rx.OnPacket(PacketHeader{
		SubType:    PacketVideo,
		Flags:      MakeHeaderFlags(protocol.StreamCodecH264, true, false),
		StreamHash: hash,
		Seq:        2,
		FrameID:    1,
		FragIdx:    1,
		FragCnt:    2,
	}, []byte("kf-part1"), t0.Add(30*time.Millisecond))

	if len(delivered) != 2 || delivered[0] != 1 || delivered[1] != 2 {
		t.Fatalf("expected in-order delivery [1 2] after NACK recovery, got %v", delivered)
	}
}

func TestABRAllViewersSevereCongestionStepsDown(t *testing.T) {
	abr := NewABRController(ABRConfig{
		RequestedWidth:   1280,
		RequestedHeight:  720,
		RequestedFPS:     30,
		RequestedBitrate: 4000,
		UploadBudgetMbps: 12,
	})
	abr.SyncChildren([]uint64{10, 20})
	t0 := time.Now()

	// Both Depth-1 viewers report severe 30% loss (genuine uploader bottleneck).
	abr.RecordReport(ReceiverReportPayload{SenderPeerID: 10, LossPermille: 300, RTTMs: 50}, t0)
	abr.RecordReport(ReceiverReportPayload{SenderPeerID: 20, LossPermille: 300, RTTMs: 50}, t0)

	target, isos := abr.Evaluate(0, t0.Add(time.Second))
	if target.BitrateKbps >= 4000 {
		t.Fatalf("expected ABR to step down bitrate when all viewers suffer 30%% loss, got %d kbps", target.BitrateKbps)
	}
	for _, iso := range isos {
		if iso.Paused || iso.KeyframeOnly {
			t.Fatalf("expected no viewer isolation when all viewers are congested (0 healthy), got %+v", iso)
		}
	}
}

func TestPacerNo49MbpsFloorAndQueueFitsMaxIDR(t *testing.T) {
	var sentBytes atomic.Int64
	p := NewInterleavedPacer(func(peerID uint64, addr *net.UDPAddr, data []byte) error {
		sentBytes.Add(int64(len(data)))
		return nil
	}, 2*time.Millisecond, 1000)

	if p.maxQueue < MaxFragmentsPerFrame {
		t.Fatalf("pacer maxQueue=%d must be >= MaxFragmentsPerFrame=%d", p.maxQueue, MaxFragmentsPerFrame)
	}

	p.SetChildren([]PacerChild{
		{PeerID: 1, Addr: &net.UDPAddr{IP: net.IPv4(10, 10, 0, 2), Port: 48200}},
		{PeerID: 2, Addr: &net.UDPAddr{IP: net.IPv4(10, 10, 0, 3), Port: 48200}, Paused: true},
	})

	pkt := make([]byte, MaxPacketSize)
	for i := 0; i < 40; i++ {
		p.EnqueueAll(pkt, true)
	}
	// Run 50 ticks (= 100ms). At 1000 kbps * 1.15 = 1150 kbps (~14.4 KB / 100ms),
	// should stay well below the old 4.9 Mbps (~61 KB / 100ms) floor.
	for i := 0; i < 50; i++ {
		p.FlushTick()
	}
	if got := sentBytes.Load(); got > 25000 {
		t.Fatalf("expected 1000 kbps paced output <= 25 KB in 100ms, got %d bytes", got)
	}
}

func TestCutThroughRelaySeparatesBulkAndChildCongestion(t *testing.T) {
	var demoted atomic.Bool
	r := NewCutThroughRelay(nil, nil, nil, func() {
		demoted.Store(true)
	})
	t0 := time.Now()
	r.SetLocalBulkCongested(true, t0)
	// Healthy child report at +1s must NOT erase ongoing local P2 bulk congestion.
	r.OnChildReport(ReceiverReportPayload{SenderPeerID: 3, LossPermille: 0, RTTMs: 20}, 1, t0.Add(1*time.Second))
	r.SetLocalBulkCongested(true, t0.Add(3500*time.Millisecond))
	if !demoted.Load() {
		t.Fatalf("expected Depth-1 relay to self-demote after 3.5s of sustained local P2 bulk congestion despite healthy child report")
	}
}
