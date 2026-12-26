package stream

import (
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ljyloi/lanparty/internal/agent/netstack"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestPacketEncodeDecodeRoundTrip(t *testing.T) {
	hdr := PacketHeader{
		SubType:     PacketVideo,
		Flags:       MakeHeaderFlags(protocol.StreamCodecHEVC, true, false),
		StreamHash:  HashStreamID("stream-abc"),
		Seq:         42,
		FrameID:     7,
		TimestampUs: 123456,
		FragIdx:     1,
		FragCnt:     3,
	}
	payload := []byte("hello-hevc-nalu")
	wire, err := EncodePacket(nil, hdr, payload)
	if err != nil {
		t.Fatalf("EncodePacket: %v", err)
	}
	if len(wire) != StreamHeaderSize+len(payload) {
		t.Fatalf("expected wire len %d, got %d", StreamHeaderSize+len(payload), len(wire))
	}

	gotHdr, gotPayload, err := DecodePacket(wire)
	if err != nil {
		t.Fatalf("DecodePacket: %v", err)
	}
	if gotHdr.SubType != PacketVideo || !gotHdr.IsKeyframe() || gotHdr.Codec() != protocol.StreamCodecHEVC {
		t.Fatalf("unexpected decoded header: %+v", gotHdr)
	}
	if gotHdr.Seq != 42 || gotHdr.FrameID != 7 || gotHdr.FragIdx != 1 || gotHdr.FragCnt != 3 {
		t.Fatalf("decoded metadata mismatch: %+v", gotHdr)
	}
	if string(gotPayload) != string(payload) {
		t.Fatalf("payload mismatch: %q vs %q", gotPayload, payload)
	}

	// Reject oversized payload (> 1200B).
	if _, err := EncodePacket(nil, hdr, make([]byte, MaxFragmentPayload+1)); err != ErrPayloadTooLarge {
		t.Fatalf("expected ErrPayloadTooLarge, got %v", err)
	}

	// Control payload codecs.
	nackWire := EncodeNACKPayload(NACKPayload{SenderPeerID: 99, Seqs: []uint32{10, 12, 15}})
	gotNack, err := DecodeNACKPayload(nackWire)
	if err != nil || gotNack.SenderPeerID != 99 || len(gotNack.Seqs) != 3 || gotNack.Seqs[2] != 15 {
		t.Fatalf("NACK roundtrip mismatch: %+v err=%v", gotNack, err)
	}

	pliWire := EncodePLIPayload(PLIPayload{SenderPeerID: 77, LastFrameID: 123})
	gotPLI, err := DecodePLIPayload(pliWire)
	if err != nil || gotPLI.SenderPeerID != 77 || gotPLI.LastFrameID != 123 {
		t.Fatalf("PLI roundtrip mismatch: %+v err=%v", gotPLI, err)
	}

	rrWire := EncodeReceiverReport(ReceiverReportPayload{
		SenderPeerID: 55, LossPermille: 45, RTTMs: 28, HopDepth: 2, RecvKbps: 3100,
	})
	gotRR, err := DecodeReceiverReport(rrWire)
	if err != nil || gotRR.SenderPeerID != 55 || gotRR.LossPermille != 45 || gotRR.RTTMs != 28 || gotRR.HopDepth != 2 {
		t.Fatalf("ReceiverReport roundtrip mismatch: %+v err=%v", gotRR, err)
	}
}

func TestInterleavedPacerBurstAndRoundRobinOrder(t *testing.T) {
	var sentOrder []uint64
	var sentBytes int
	p := NewInterleavedPacer(func(peerID uint64, _ *net.UDPAddr, data []byte) error {
		sentOrder = append(sentOrder, peerID)
		sentBytes += len(data)
		return nil
	}, 2*time.Millisecond, 6000)

	addr1 := &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 50001}
	addr2 := &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 50002}
	p.SetChildren([]PacerChild{
		{PeerID: 1, Addr: addr1},
		{PeerID: 2, Addr: addr2},
	})

	// Enqueue 10 full-size packets (each fans out to both Child 1 and Child 2 = 20 packets total).
	pkt := make([]byte, 1200)
	for i := 0; i < 10; i++ {
		p.EnqueueAll(pkt, i == 0)
	}

	// One 2ms tick at 6000 kbps * 2 * 1.15 = 13.8 Mbps => ~3450 bytes (~3 packets),
	// well below dumping all 20 packets at once, and strictly interleaved between Peer 1 & Peer 2.
	sent := p.FlushTick()
	if sent < 2 || sent > 5 {
		t.Fatalf("expected bounded 2ms burst (2..5 packets), got %d packets (%d bytes)", sent, sentBytes)
	}
	for i := 1; i < len(sentOrder); i++ {
		if sentOrder[i] == sentOrder[i-1] {
			t.Fatalf("expected strict round-robin interleaving across children, got order %v", sentOrder)
		}
	}
}

func TestABRThreeLayerAdaptationAndSingleSlowViewerIsolation(t *testing.T) {
	// Layer 1: Upload budget ceiling formula.
	if got := MaxBitratePerLinkKbps(12, 2, 400, 10000); got != 5454 {
		t.Fatalf("expected 5454 kbps ceiling for 12 Mbps / 2 children, got %d", got)
	}
	if got := MaxBitratePerLinkKbps(6, 2, 400, 10000); got != 2727 {
		t.Fatalf("expected 2727 kbps ceiling for 6 Mbps / 2 children, got %d", got)
	}

	abr := NewABRController(ABRConfig{
		RequestedWidth:   1920,
		RequestedHeight:  1080,
		RequestedFPS:     60,
		RequestedBitrate: 5000,
		UploadBudgetMbps: 12,
		StepDownCooldown: 2 * time.Second,
		StepUpWindow:     15 * time.Second,
		SeverePauseDelay: 5 * time.Second,
	})
	abr.SyncChildren([]uint64{101, 102})

	t0 := time.Now()

	// Layer 3: Peer 101 is healthy (0% loss), Peer 102 is lagging (15% loss -> keyframe-only).
	// Global bitrate MUST remain untouched at 5000 kbps!
	abr.RecordReport(ReceiverReportPayload{SenderPeerID: 101, LossPermille: 0, RTTMs: 20}, t0)
	abr.RecordReport(ReceiverReportPayload{SenderPeerID: 102, LossPermille: 150, RTTMs: 90}, t0)
	target, isos := abr.Evaluate(0, t0)
	if target.BitrateKbps != 5000 {
		t.Fatalf("single lagging viewer must not drag down healthy viewer bitrate, got %d", target.BitrateKbps)
	}
	isoMap := map[uint64]ChildIsolationState{}
	for _, iso := range isos {
		isoMap[iso.PeerID] = iso
	}
	if !isoMap[102].KeyframeOnly || isoMap[102].Paused || isoMap[101].KeyframeOnly {
		t.Fatalf("unexpected isolation states: %+v", isoMap)
	}

	// Peer 102 degrades to 30% loss for 5s -> Peer 102 is auto-paused while Peer 101 stays at 5000 kbps.
	abr.RecordReport(ReceiverReportPayload{SenderPeerID: 101, LossPermille: 0, RTTMs: 20}, t0.Add(1*time.Second))
	abr.RecordReport(ReceiverReportPayload{SenderPeerID: 102, LossPermille: 300, RTTMs: 140}, t0.Add(1*time.Second))
	abr.Evaluate(0, t0.Add(1*time.Second))
	abr.RecordReport(ReceiverReportPayload{SenderPeerID: 101, LossPermille: 0, RTTMs: 20}, t0.Add(6*time.Second))
	abr.RecordReport(ReceiverReportPayload{SenderPeerID: 102, LossPermille: 300, RTTMs: 140}, t0.Add(6*time.Second))
	target, isos = abr.Evaluate(0, t0.Add(6*time.Second))
	for _, iso := range isos {
		isoMap[iso.PeerID] = iso
	}
	if !isoMap[102].Paused || target.BitrateKbps != 5000 {
		t.Fatalf("expected Peer 102 auto-paused and global bitrate preserved at 5000, got iso=%+v target=%+v", isoMap[102], target)
	}

	// Layer 2: Local P2 BulkDropped increases -> fast 2s step-down x0.75 (5000 -> 3750 -> 2813 -> FPS drops to 30!).
	t1 := t0.Add(8 * time.Second)
	target, _ = abr.Evaluate(5, t1)
	if target.BitrateKbps != 3750 {
		t.Fatalf("expected first x0.75 step-down to 3750, got %d", target.BitrateKbps)
	}
	// Second congestion at +2s -> 2813 kbps (<3000 kbps comfort threshold -> FPS drops from 60 to 30!).
	target, _ = abr.Evaluate(12, t1.Add(2*time.Second))
	if target.BitrateKbps != 2813 || target.FPS != 30 {
		t.Fatalf("expected 2813 kbps @ 30fps comfort step-down, got %+v", target)
	}

	// Clean network for 15s -> slow step-up +15% (2813 -> 3235).
	tClean := t1.Add(3 * time.Second)
	abr.RecordReport(ReceiverReportPayload{SenderPeerID: 101, LossPermille: 0, RTTMs: 20}, tClean)
	abr.RecordReport(ReceiverReportPayload{SenderPeerID: 102, LossPermille: 0, RTTMs: 22}, tClean)
	abr.Evaluate(12, tClean)
	abr.RecordReport(ReceiverReportPayload{SenderPeerID: 101, LossPermille: 0, RTTMs: 20}, tClean.Add(15*time.Second))
	abr.RecordReport(ReceiverReportPayload{SenderPeerID: 102, LossPermille: 0, RTTMs: 22}, tClean.Add(15*time.Second))
	target, _ = abr.Evaluate(12, tClean.Add(15*time.Second))
	if target.BitrateKbps <= 2813 {
		t.Fatalf("expected +15%% step-up after 15s clean window, got %+v", target)
	}
}

func TestNACKRecoveryUnderSimulatedPacketLoss(t *testing.T) {
	cache := NewRetransmitCache(512, 250*time.Millisecond)
	streamID := "nack-test"
	streamHash := HashStreamID(streamID)

	var delivered int
	var nackRetransmits int
	var rx *FrameReceiver

	rx = NewFrameReceiver(ReceiverConfig{
		LocalPeerID:  2,
		StreamID:     streamID,
		ParentPeerID: 1,
		HopDepth:     1,
		NACKDelay:    10 * time.Millisecond,
		SendControl: func(subType PacketSubType, payload []byte) {
			if subType != PacketNACK {
				return
			}
			nack, err := DecodeNACKPayload(payload)
			if err != nil {
				return
			}
			now := time.Now()
			for _, seq := range nack.Seqs {
				if raw, ok := cache.Get(seq, now); ok {
					nackRetransmits++
					hdr, p, err := DecodePacket(raw)
					if err == nil {
						rx.OnPacket(hdr, p, now)
					}
				}
			}
		},
		OnFrame: func(frame DecodedFrame) {
			delivered++
		},
	})

	// Send 20 frames (each split into 4 fragments = 80 packets), dropping every 20th packet (5% loss).
	now := time.Now()
	var seq uint32
	for fid := uint32(1); fid <= 20; fid++ {
		for frag := uint16(0); frag < 4; frag++ {
			seq++
			hdr := PacketHeader{
				SubType:    PacketVideo,
				Flags:      MakeHeaderFlags(protocol.StreamCodecSynthetic, fid == 1, false),
				StreamHash: streamHash,
				Seq:        seq,
				FrameID:    fid,
				FragIdx:    frag,
				FragCnt:    4,
			}
			raw, err := EncodePacket(nil, hdr, make([]byte, 400))
			if err != nil {
				t.Fatalf("encode: %v", err)
			}
			cache.Put(seq, raw, now)
			if seq%20 == 5 {
				// Simulate 5% packet loss on the wire.
				continue
			}
			rx.OnPacket(hdr, raw[StreamHeaderSize:], now)
		}
		// Advance past 15ms NACK delay so receiver requests and receives missing fragment immediately.
		now = now.Add(20 * time.Millisecond)
		rx.Tick(now)
	}

	if nackRetransmits == 0 {
		t.Fatalf("expected NACK retransmits to recover dropped packets")
	}
	if delivered < 18 {
		t.Fatalf("expected >=18/20 frames recovered under 5%% loss, got %d (retransmits=%d)", delivered, nackRetransmits)
	}
}

func TestVPSRelayZeroVideoTrafficCutoff(t *testing.T) {
	var path atomic.Int32
	path.Store(int32(netstack.PathIPv4Direct))

	var viewerFrames atomic.Uint64
	broadcaster, err := NewEngine(EngineConfig{
		LocalPeerID:      1,
		LocalVirtualIP:   "127.0.0.1",
		ListenPort:       0,
		AllowRelay:       true,
		UploadBudgetMbps: 12,
		PacerInterval:    2 * time.Millisecond,
		WatchdogInterval: 80 * time.Millisecond,
		PathCheck: func(peerID uint64) (netstack.PathKind, time.Duration) {
			return netstack.PathKind(path.Load()), 15 * time.Millisecond
		},
	})
	if err != nil {
		t.Fatalf("new broadcaster: %v", err)
	}
	defer broadcaster.Close()

	viewer, err := NewEngine(EngineConfig{
		LocalPeerID:      2,
		LocalVirtualIP:   "127.0.0.1",
		ListenPort:       0,
		AllowRelay:       true,
		UploadBudgetMbps: 12,
		PacerInterval:    2 * time.Millisecond,
		WatchdogInterval: 80 * time.Millisecond,
		OnFrame: func(frame DecodedFrame) {
			viewerFrames.Add(1)
		},
	})
	if err != nil {
		t.Fatalf("new viewer: %v", err)
	}
	defer viewer.Close()

	streamInfo := &protocol.StreamInfo{
		StreamID:       "vps-guard-1",
		StreamerPeerID: 1,
		StreamerName:   "Host",
		StreamerIP:     "127.0.0.1",
		StreamPort:     broadcaster.LocalPort(),
		Codec:          protocol.StreamCodecSynthetic,
		Width:          1280,
		Height:         720,
		FPS:            30,
		BitrateKbps:    2000,
	}
	topo := &protocol.StreamTopologyEvent{
		RoomCode:        "GUARD",
		StreamID:        streamInfo.StreamID,
		Version:         1,
		Active:          true,
		NegotiatedCodec: protocol.StreamCodecSynthetic,
		Nodes: []protocol.StreamTreeEdge{
			{
				PeerID: 1, VirtualIP: "127.0.0.1", StreamPort: broadcaster.LocalPort(), Depth: 0,
				Children: []protocol.StreamChildEndpoint{
					{PeerID: 2, VirtualIP: "127.0.0.1", StreamPort: viewer.LocalPort()},
				},
			},
			{
				PeerID: 2, VirtualIP: "127.0.0.1", StreamPort: viewer.LocalPort(), Depth: 1,
				ParentPeerID: 1, ParentIP: "127.0.0.1", ParentPort: broadcaster.LocalPort(),
			},
		},
	}
	syncEvt := protocol.StreamSyncEvent{RoomCode: "GUARD", Active: true, Stream: streamInfo, Topology: topo}
	viewer.ApplyStreamSync(syncEvt)
	broadcaster.ApplyStreamSync(syncEvt)

	// Wait until viewer receives frames over direct path.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && viewerFrames.Load() < 3 {
		time.Sleep(20 * time.Millisecond)
	}
	if viewerFrames.Load() < 3 {
		t.Fatalf("expected >=3 frames delivered over direct path, got %d", viewerFrames.Load())
	}

	// Flip path to VPS Relay -> broadcaster must cut off video bytes within 1 watchdog cycle.
	path.Store(int32(netstack.PathRelay))
	time.Sleep(180 * time.Millisecond)

	snap := broadcaster.Snapshot()
	if !snap.RelayBlocked {
		t.Fatalf("expected broadcaster RelayBlocked=true after path degraded to PathRelay")
	}
	sentBefore := snap.PacketsSent
	time.Sleep(220 * time.Millisecond)
	sentAfter := broadcaster.Snapshot().PacketsSent
	if sentAfter != sentBefore {
		t.Fatalf("expected 0 video packets sent while on PathRelay, got delta %d", sentAfter-sentBefore)
	}
}

func TestSevenNodeTwoLevelCutThroughRelayAndParentFailover(t *testing.T) {
	// Spin up 7 real UDP engines on 127.0.0.1:0:
	//   Peer 1 = Broadcaster (Root, Depth 0)
	//   Peer 2, 3 = Depth-1 Cut-Through Relays
	//   Peer 4, 5 = Depth-2 leaves under Peer 2
	//   Peer 6, 7 = Depth-2 leaves under Peer 3
	engines := make(map[uint64]*Engine, 7)
	frameCounts := make(map[uint64]*atomic.Uint64, 7)
	var failoverMu sync.Mutex
	failoverTriggered := make(map[uint64]uint64) // viewerID -> excludedParentID

	for i := uint64(1); i <= 7; i++ {
		id := i
		cnt := &atomic.Uint64{}
		frameCounts[id] = cnt
		eng, err := NewEngine(EngineConfig{
			LocalPeerID:       id,
			LocalVirtualIP:    "127.0.0.1",
			ListenPort:        0,
			AllowRelay:        true,
			UploadBudgetMbps:  12,
			PacerInterval:     2 * time.Millisecond,
			WatchdogInterval:  200 * time.Millisecond,
			ParentSilenceTime: 180 * time.Millisecond,
			SendSignaling: func(msgType protocol.MessageType, payload any) error {
				if msgType == protocol.MsgStreamSubscribe {
					if req, ok := payload.(protocol.StreamSubscribeRequest); ok && req.Resubscribe && req.ExcludeParentID != 0 {
						failoverMu.Lock()
						failoverTriggered[id] = req.ExcludeParentID
						failoverMu.Unlock()
					}
				}
				return nil
			},
			OnFrame: func(frame DecodedFrame) {
				cnt.Add(1)
			},
		})
		if err != nil {
			t.Fatalf("new engine %d: %v", id, err)
		}
		engines[id] = eng
		defer eng.Close()
	}

	streamInfo := &protocol.StreamInfo{
		StreamID:       "tree-7-node",
		StreamerPeerID: 1,
		StreamerName:   "Broadcaster",
		StreamerIP:     "127.0.0.1",
		StreamPort:     engines[1].LocalPort(),
		Codec:          protocol.StreamCodecSynthetic,
		Width:          1280,
		Height:         720,
		FPS:            30,
		BitrateKbps:    2000,
	}

	buildSync := func(ver uint64, killPeer2 bool) protocol.StreamSyncEvent {
		nodes := []protocol.StreamTreeEdge{}
		if !killPeer2 {
			nodes = []protocol.StreamTreeEdge{
				{
					PeerID: 1, PlayerName: "P1", VirtualIP: "127.0.0.1", StreamPort: engines[1].LocalPort(), Depth: 0,
					Children: []protocol.StreamChildEndpoint{
						{PeerID: 2, PlayerName: "P2", VirtualIP: "127.0.0.1", StreamPort: engines[2].LocalPort()},
						{PeerID: 3, PlayerName: "P3", VirtualIP: "127.0.0.1", StreamPort: engines[3].LocalPort()},
					},
				},
				{
					PeerID: 2, PlayerName: "P2", VirtualIP: "127.0.0.1", StreamPort: engines[2].LocalPort(), Depth: 1,
					ParentPeerID: 1, ParentIP: "127.0.0.1", ParentPort: engines[1].LocalPort(), AllowRelay: true,
					Children: []protocol.StreamChildEndpoint{
						{PeerID: 4, PlayerName: "P4", VirtualIP: "127.0.0.1", StreamPort: engines[4].LocalPort()},
						{PeerID: 5, PlayerName: "P5", VirtualIP: "127.0.0.1", StreamPort: engines[5].LocalPort()},
					},
				},
				{
					PeerID: 3, PlayerName: "P3", VirtualIP: "127.0.0.1", StreamPort: engines[3].LocalPort(), Depth: 1,
					ParentPeerID: 1, ParentIP: "127.0.0.1", ParentPort: engines[1].LocalPort(), AllowRelay: true,
					Children: []protocol.StreamChildEndpoint{
						{PeerID: 6, PlayerName: "P6", VirtualIP: "127.0.0.1", StreamPort: engines[6].LocalPort()},
						{PeerID: 7, PlayerName: "P7", VirtualIP: "127.0.0.1", StreamPort: engines[7].LocalPort()},
					},
				},
				{PeerID: 4, PlayerName: "P4", VirtualIP: "127.0.0.1", StreamPort: engines[4].LocalPort(), Depth: 2, ParentPeerID: 2, ParentIP: "127.0.0.1", ParentPort: engines[2].LocalPort()},
				{PeerID: 5, PlayerName: "P5", VirtualIP: "127.0.0.1", StreamPort: engines[5].LocalPort(), Depth: 2, ParentPeerID: 2, ParentIP: "127.0.0.1", ParentPort: engines[2].LocalPort()},
				{PeerID: 6, PlayerName: "P6", VirtualIP: "127.0.0.1", StreamPort: engines[6].LocalPort(), Depth: 2, ParentPeerID: 3, ParentIP: "127.0.0.1", ParentPort: engines[3].LocalPort()},
				{PeerID: 7, PlayerName: "P7", VirtualIP: "127.0.0.1", StreamPort: engines[7].LocalPort(), Depth: 2, ParentPeerID: 3, ParentIP: "127.0.0.1", ParentPort: engines[3].LocalPort()},
			}
		} else {
			// Peer 2 died -> Peer 4 promoted to Depth-1 and serves Peer 5!
			nodes = []protocol.StreamTreeEdge{
				{
					PeerID: 1, PlayerName: "P1", VirtualIP: "127.0.0.1", StreamPort: engines[1].LocalPort(), Depth: 0,
					Children: []protocol.StreamChildEndpoint{
						{PeerID: 3, PlayerName: "P3", VirtualIP: "127.0.0.1", StreamPort: engines[3].LocalPort()},
						{PeerID: 4, PlayerName: "P4", VirtualIP: "127.0.0.1", StreamPort: engines[4].LocalPort()},
					},
				},
				{
					PeerID: 3, PlayerName: "P3", VirtualIP: "127.0.0.1", StreamPort: engines[3].LocalPort(), Depth: 1,
					ParentPeerID: 1, ParentIP: "127.0.0.1", ParentPort: engines[1].LocalPort(), AllowRelay: true,
					Children: []protocol.StreamChildEndpoint{
						{PeerID: 6, PlayerName: "P6", VirtualIP: "127.0.0.1", StreamPort: engines[6].LocalPort()},
						{PeerID: 7, PlayerName: "P7", VirtualIP: "127.0.0.1", StreamPort: engines[7].LocalPort()},
					},
				},
				{
					PeerID: 4, PlayerName: "P4", VirtualIP: "127.0.0.1", StreamPort: engines[4].LocalPort(), Depth: 1,
					ParentPeerID: 1, ParentIP: "127.0.0.1", ParentPort: engines[1].LocalPort(), AllowRelay: true,
					Children: []protocol.StreamChildEndpoint{
						{PeerID: 5, PlayerName: "P5", VirtualIP: "127.0.0.1", StreamPort: engines[5].LocalPort()},
					},
				},
				{PeerID: 5, PlayerName: "P5", VirtualIP: "127.0.0.1", StreamPort: engines[5].LocalPort(), Depth: 2, ParentPeerID: 4, ParentIP: "127.0.0.1", ParentPort: engines[4].LocalPort()},
				{PeerID: 6, PlayerName: "P6", VirtualIP: "127.0.0.1", StreamPort: engines[6].LocalPort(), Depth: 2, ParentPeerID: 3, ParentIP: "127.0.0.1", ParentPort: engines[3].LocalPort()},
				{PeerID: 7, PlayerName: "P7", VirtualIP: "127.0.0.1", StreamPort: engines[7].LocalPort(), Depth: 2, ParentPeerID: 3, ParentIP: "127.0.0.1", ParentPort: engines[3].LocalPort()},
			}
		}
		return protocol.StreamSyncEvent{
			RoomCode: "TREE7",
			Active:   true,
			Stream:   streamInfo,
			Topology: &protocol.StreamTopologyEvent{
				RoomCode:        "TREE7",
				StreamID:        streamInfo.StreamID,
				Version:         ver,
				Active:          true,
				NegotiatedCodec: protocol.StreamCodecSynthetic,
				Nodes:           nodes,
			},
		}
	}

	// Apply initial 7-node topology (viewers first, then broadcaster).
	initSync := buildSync(1, false)
	for id := uint64(7); id >= 1; id-- {
		engines[id].mu.Lock()
		engines[id].watchingDesired = id != 1
		engines[id].mu.Unlock()
		engines[id].ApplyStreamSync(initSync)
	}

	// Verify ALL 6 viewers (including all 4 Depth-2 leaves!) receive frames via Cut-Through relay.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		allReady := true
		for id := uint64(2); id <= 7; id++ {
			if frameCounts[id].Load() < 3 {
				allReady = false
				break
			}
		}
		if allReady {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	for id := uint64(2); id <= 7; id++ {
		if got := frameCounts[id].Load(); got < 3 {
			t.Fatalf("peer %d received only %d frames in 7-node 2-level tree", id, got)
		}
	}

	// Verify broadcaster fanout is 2 and Depth-1 relays are in "relaying" mode.
	if snap1 := engines[1].Snapshot(); len(snap1.Children) != 2 || snap1.Mode != "broadcasting" {
		t.Fatalf("unexpected broadcaster snapshot: %+v", snap1)
	}
	if snap2 := engines[2].Snapshot(); snap2.Mode != "relaying" || len(snap2.Children) != 2 {
		t.Fatalf("unexpected Depth-1 relay snapshot: %+v", snap2)
	}

	// Kill Depth-1 parent Peer 2 suddenly! Peer 4 and Peer 5 must detect silence (<300ms) and trigger failover.
	engines[2].Close()

	failoverDeadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(failoverDeadline) {
		failoverMu.Lock()
		_, ok4 := failoverTriggered[4]
		_, ok5 := failoverTriggered[5]
		failoverMu.Unlock()
		if ok4 && ok5 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	failoverMu.Lock()
	ex4, ok4 := failoverTriggered[4]
	ex5, ok5 := failoverTriggered[5]
	failoverMu.Unlock()
	if !ok4 || ex4 != 2 || !ok5 || ex5 != 2 {
		t.Fatalf("expected Peer 4 & 5 to trigger parent-silence failover excluding Peer 2, got P4=(%v,%d) P5=(%v,%d)", ok4, ex4, ok5, ex5)
	}

	// Push migrated topology (Peer 4 promoted to Depth-1 -> serves Peer 5) and verify Peer 5 resumes receiving frames!
	p5Before := frameCounts[5].Load()
	migratedSync := buildSync(2, true)
	for _, id := range []uint64{1, 3, 4, 5, 6, 7} {
		engines[id].ApplyStreamSync(migratedSync)
	}

	resumeDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(resumeDeadline) && frameCounts[5].Load() < p5Before+3 {
		time.Sleep(25 * time.Millisecond)
	}
	if frameCounts[5].Load() < p5Before+3 {
		t.Fatalf("expected Depth-2 Peer 5 to resume receiving frames after failover migration, before=%d after=%d", p5Before, frameCounts[5].Load())
	}
}

func TestWindowHiddenTrayAutoPause(t *testing.T) {
	var sigMu sync.Mutex
	var events []string

	eng, err := NewEngine(EngineConfig{
		LocalPeerID:      2,
		LocalVirtualIP:   "127.0.0.1",
		ListenPort:       0,
		AllowRelay:       true,
		UploadBudgetMbps: 12,
		SendSignaling: func(msgType protocol.MessageType, payload any) error {
			sigMu.Lock()
			events = append(events, fmt.Sprintf("%s", msgType))
			sigMu.Unlock()
			return nil
		},
	})
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	defer eng.Close()

	eng.ApplyStreamSync(protocol.StreamSyncEvent{
		RoomCode: "TRAY",
		Active:   true,
		Stream:   &protocol.StreamInfo{StreamID: "s1", StreamerPeerID: 1, StreamerIP: "127.0.0.1", StreamPort: 48200},
		Topology: &protocol.StreamTopologyEvent{
			RoomCode: "TRAY", StreamID: "s1", Version: 1, Active: true,
			Nodes: []protocol.StreamTreeEdge{
				{PeerID: 1, VirtualIP: "127.0.0.1", StreamPort: 48200, Depth: 0},
				{PeerID: 2, VirtualIP: "127.0.0.1", StreamPort: eng.LocalPort(), Depth: 1, ParentPeerID: 1, ParentIP: "127.0.0.1", ParentPort: 48200},
			},
		},
	})
	eng.mu.Lock()
	eng.watchingDesired = true
	eng.mu.Unlock()

	// Hide window to tray -> auto-unsubscribes and marks PausedByBackground.
	eng.SetWindowVisible(false)
	if !eng.Snapshot().PausedByBackground {
		t.Fatalf("expected PausedByBackground=true when hidden")
	}

	// Restore window -> auto-resubscribes.
	eng.SetWindowVisible(true)
	if eng.Snapshot().PausedByBackground {
		t.Fatalf("expected PausedByBackground=false when restored")
	}

	sigMu.Lock()
	defer sigMu.Unlock()
	if len(events) != 2 || events[0] != string(protocol.MsgStreamUnsubscribe) || events[1] != string(protocol.MsgStreamSubscribe) {
		t.Fatalf("expected [stream_unsubscribe stream_subscribe], got %v", events)
	}
}

func TestConcurrentStartStopCloseNoDeadlock(t *testing.T) {
	// Rapidly start/stop broadcasting & viewing while synthetic frames and 2ms pacer ticks fire
	// continuously, verifying that Close()/ApplyStreamSync() never AB-BA deadlock on e.mu.
	eng, err := NewEngine(EngineConfig{
		LocalPeerID:      1,
		LocalVirtualIP:   "127.0.0.1",
		ListenPort:       0,
		AllowRelay:       true,
		UploadBudgetMbps: 0, // unlimited
		PacerInterval:    1 * time.Millisecond,
		WatchdogInterval: 20 * time.Millisecond,
		PathCheck: func(peerID uint64) (netstack.PathKind, time.Duration) {
			return netstack.PathIPv4Direct, 5 * time.Millisecond
		},
	})
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 8; i++ {
			sid := fmt.Sprintf("stress-%d", i)
			eng.ApplyStreamSync(protocol.StreamSyncEvent{
				RoomCode: "STRESS",
				Active:   true,
				Stream:   &protocol.StreamInfo{StreamID: sid, StreamerPeerID: 1, StreamerIP: "127.0.0.1", StreamPort: eng.LocalPort(), Width: 1280, Height: 720, FPS: 60, BitrateKbps: 4000},
				Topology: &protocol.StreamTopologyEvent{
					RoomCode: "STRESS", StreamID: sid, Version: uint64(i + 1), Active: true,
					Nodes: []protocol.StreamTreeEdge{
						{
							PeerID: 1, VirtualIP: "127.0.0.1", StreamPort: eng.LocalPort(), Depth: 0,
							Children: []protocol.StreamChildEndpoint{{PeerID: 2, VirtualIP: "127.0.0.1", StreamPort: 59999}},
						},
					},
				},
			})
			time.Sleep(15 * time.Millisecond)
			eng.ApplyStreamSync(protocol.StreamSyncEvent{RoomCode: "STRESS", Active: false})
		}
		eng.Close()
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("deadlock detected during concurrent broadcast start/stop/close")
	}
}

func TestUDPSourceAuthFragCapLeaveWatchAndRelayMajorityCongestion(t *testing.T) {
	var delivered atomic.Uint64
	viewer, err := NewEngine(EngineConfig{
		LocalPeerID:      2,
		LocalVirtualIP:   "127.0.0.1",
		ListenPort:       0,
		AllowRelay:       true,
		UploadBudgetMbps: 12,
		OnFrame: func(frame DecodedFrame) {
			delivered.Add(1)
		},
	})
	if err != nil {
		t.Fatalf("new viewer: %v", err)
	}
	defer viewer.Close()

	// Configure authoritative parent on 127.0.0.1:49991.
	streamID := "auth-stream"
	viewer.ApplyStreamSync(protocol.StreamSyncEvent{
		RoomCode: "AUTH",
		Active:   true,
		Stream:   &protocol.StreamInfo{StreamID: streamID, StreamerPeerID: 1, StreamerIP: "127.0.0.1", StreamPort: 49991},
		Topology: &protocol.StreamTopologyEvent{
			RoomCode: "AUTH", StreamID: streamID, Version: 1, Active: true,
			Nodes: []protocol.StreamTreeEdge{
				{PeerID: 1, VirtualIP: "127.0.0.1", StreamPort: 49991, Depth: 0},
				{PeerID: 2, VirtualIP: "127.0.0.1", StreamPort: viewer.LocalPort(), Depth: 1, ParentPeerID: 1, ParentIP: "127.0.0.1", ParentPort: 49991},
			},
		},
	})

	// 1. Spoofed video packet from unauthorized port must be dropped.
	spoofHdr := PacketHeader{
		SubType: PacketVideo, Flags: MakeHeaderFlags(protocol.StreamCodecSynthetic, true, false),
		StreamHash: HashStreamID(streamID), Seq: 1, FrameID: 1, FragIdx: 0, FragCnt: 1, PayloadLen: 12,
	}
	spoofWire, _ := EncodePacket(nil, spoofHdr, []byte("spoofed-data"))
	viewer.handlePacket(&net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 49999}, spoofHdr, spoofWire[StreamHeaderSize:], spoofWire, time.Now())
	if delivered.Load() != 0 {
		t.Fatalf("spoofed video packet from unauthorized port should be dropped")
	}

	// 2. Oversized FragCnt (> MaxFragmentsPerFrame) must be rejected without allocating huge slices.
	badFragHdr := spoofHdr
	badFragHdr.FragCnt = MaxFragmentsPerFrame + 100
	viewer.handlePacket(&net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 49991}, badFragHdr, []byte("x"), spoofWire, time.Now())
	if delivered.Load() != 0 {
		t.Fatalf("oversized FragCnt packet should be dropped")
	}

	// 3. Authorized parent packet succeeds.
	viewer.handlePacket(&net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 49991}, spoofHdr, spoofWire[StreamHeaderSize:], spoofWire, time.Now())
	if delivered.Load() != 1 {
		t.Fatalf("expected authorized parent packet to deliver 1 frame, got %d", delivered.Load())
	}

	// 4. LeaveWatch immediately transitions Snapshot().Mode to "idle".
	_ = viewer.LeaveWatch("done")
	if snap := viewer.Snapshot(); snap.Mode != "idle" || snap.ParentPeerID != 0 {
		t.Fatalf("expected immediate idle state after LeaveWatch, got mode=%q parent=%d", snap.Mode, snap.ParentPeerID)
	}

	// 5. CutThroughRelay single slow child (1 of 2 children) must NOT trigger Depth-1 self-demotion.
	var demoted atomic.Bool
	relay := NewCutThroughRelay(nil, nil, nil, func() { demoted.Store(true) })
	t0 := time.Now()
	for sec := 0; sec <= 5; sec++ {
		now := t0.Add(time.Duration(sec) * time.Second)
		relay.OnChildReport(ReceiverReportPayload{SenderPeerID: 10, LossPermille: 0}, 2, now)
		relay.OnChildReport(ReceiverReportPayload{SenderPeerID: 11, LossPermille: 300}, 2, now)
	}
	if demoted.Load() {
		t.Fatalf("single lagging child (1/2) must not trigger Depth-1 self-demotion")
	}
}

func TestInterleavedPacerVideoPlusAudioNoStarvation(t *testing.T) {
	// Reproduce 2500 kbps video + 400 kbps stereo ADPCM audio AND low-ABR 800 kbps video + 400 kbps audio:
	// with audio overhead configured, the pacer must drain cleanly without overflowing or dropping packets.
	for _, videoKbps := range []int{2500, 800} {
		var sentBytes uint64
		p := NewInterleavedPacer(func(_ uint64, _ *net.UDPAddr, data []byte) error {
			sentBytes += uint64(len(data))
			return nil
		}, 2*time.Millisecond, videoKbps)
		p.SetOverheadKbps(500)
		p.SetChildren([]PacerChild{
			{PeerID: 1, Addr: &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 50001}},
		})

		videoPkt := make([]byte, MaxPacketSize)
		audioPkt := make([]byte, StreamHeaderSize+968) // 20ms 48kHz stereo IMA-ADPCM

		// Simulate 1 second (500 x 2ms ticks) of sustained high-motion video + 50fps stereo audio.
		videoBytesPerSec := videoKbps * 1000 / 8
		videoPktsPerSec := (videoBytesPerSec + MaxFragmentPayload - 1) / MaxFragmentPayload
		enqueuedVideo := 0
		for tick := 0; tick < 500; tick++ {
			wantVideo := (tick + 1) * videoPktsPerSec / 500
			for enqueuedVideo < wantVideo {
				p.EnqueueAll(videoPkt, enqueuedVideo%60 == 0)
				enqueuedVideo++
			}
			if tick%10 == 0 { // 50 audio packets/sec (every 20ms)
				p.EnqueueAll(audioPkt, true)
			}
			p.FlushTick()
		}
		// Allow 25ms tail drain for the last frame.
		for i := 0; i < 15; i++ {
			p.FlushTick()
		}
		sent, _, dropped := p.Stats()
		expected := uint64(enqueuedVideo + 50)
		if dropped != 0 {
			t.Fatalf("videoKbps=%d: expected 0 dropped packets with audio overhead, got dropped=%d (sent=%d/%d)", videoKbps, dropped, sent, expected)
		}
		if sent != expected {
			t.Fatalf("videoKbps=%d: expected all %d packets drained, got %d (sentBytes=%d)", videoKbps, expected, sent, sentBytes)
		}
	}
}

func TestFrameReceiverEvictionTriggersImmediatePLIAndDrain(t *testing.T) {
	streamID := "evict-pli-test"
	streamHash := HashStreamID(streamID)

	var deliveredIDs []uint32
	var pliCount int
	rx := NewFrameReceiver(ReceiverConfig{
		LocalPeerID:  2,
		StreamID:     streamID,
		ParentPeerID: 1,
		HopDepth:     1,
		SendControl: func(subType PacketSubType, _ []byte) {
			if subType == PacketPLI {
				pliCount++
			}
		},
		OnFrame: func(frame DecodedFrame) {
			deliveredIDs = append(deliveredIDs, frame.FrameID)
		},
	})

	now := time.Now()
	// Frame 1 is incomplete (1 of 2 fragments arrives), blocking Frames 2..maxInFlightFrames.
	rx.OnPacket(PacketHeader{
		SubType: PacketVideo, Flags: MakeHeaderFlags(protocol.StreamCodecH264, false, false),
		StreamHash: streamHash, Seq: 1, FrameID: 1, FragIdx: 0, FragCnt: 2, PayloadLen: 4,
	}, []byte("part"), now)

	// Frames 2..(maxInFlightFrames+1) arrive complete (1 fragment each).
	// When Frame maxInFlightFrames+1 arrives, Frame 1 is evicted, unblocking Frames 2..maxInFlightFrames+1
	// and flagging an immediate PLI on the next Tick without waiting 240ms.
	for fid := uint32(2); fid <= uint32(maxInFlightFrames+1); fid++ {
		rx.OnPacket(PacketHeader{
			SubType: PacketVideo, Flags: MakeHeaderFlags(protocol.StreamCodecH264, false, false),
			StreamHash: streamHash, Seq: fid + 1, FrameID: fid, FragIdx: 0, FragCnt: 1, PayloadLen: 4,
		}, []byte("done"), now.Add(time.Duration(fid)*time.Millisecond))
	}

	if len(deliveredIDs) != maxInFlightFrames {
		t.Fatalf("expected %d unblocked frames drained after evicting stuck incomplete frame, got %d (%v)", maxInFlightFrames, len(deliveredIDs), deliveredIDs)
	}
	rx.Tick(now.Add(25 * time.Millisecond))
	if pliCount == 0 {
		t.Fatalf("expected immediate PLI after evicting incomplete frame, got pliCount=0")
	}
}

func TestFrameReceiverActivelyArrivingLargeKeyframeNotExpired(t *testing.T) {
	streamID := "large-kf-test"
	streamHash := HashStreamID(streamID)
	var delivered int
	var pliCount int
	rx := NewFrameReceiver(ReceiverConfig{
		LocalPeerID:  2,
		StreamID:     streamID,
		ParentPeerID: 1,
		HopDepth:     1,
		SendControl: func(subType PacketSubType, _ []byte) {
			if subType == PacketPLI {
				pliCount++
			}
		},
		OnFrame: func(_ DecodedFrame) {
			delivered++
		},
	})

	t0 := time.Now()
	const frags = 100
	// Drip 100 fragments over 300ms (3ms each): exceeds 240ms from firstSeenAt, but lastSeenAt is
	// always <=3ms old so the actively-arriving IDR keyframe must NOT be killed mid-flight.
	for i := 0; i < frags; i++ {
		now := t0.Add(time.Duration(i*3) * time.Millisecond)
		rx.OnPacket(PacketHeader{
			SubType: PacketVideo, Flags: MakeHeaderFlags(protocol.StreamCodecH264, true, false),
			StreamHash: streamHash, Seq: uint32(i + 1), FrameID: 1,
			FragIdx: uint16(i), FragCnt: frags, PayloadLen: 4,
		}, []byte("abcd"), now)
		if i%5 == 0 {
			rx.Tick(now)
		}
	}
	if delivered != 1 || pliCount != 0 {
		t.Fatalf("expected large actively-paced keyframe delivered without PLI, got delivered=%d pli=%d", delivered, pliCount)
	}
}

func TestFrameReceiverBackwardKeyframeReset(t *testing.T) {
	streamID := "restart-kf-test"
	streamHash := HashStreamID(streamID)
	var deliveredIDs []uint32
	rx := NewFrameReceiver(ReceiverConfig{
		LocalPeerID:  2,
		StreamID:     streamID,
		ParentPeerID: 1,
		HopDepth:     1,
		OnFrame: func(fr DecodedFrame) {
			deliveredIDs = append(deliveredIDs, fr.FrameID)
		},
	})

	now := time.Now()
	rx.OnPacket(PacketHeader{
		SubType: PacketVideo, Flags: MakeHeaderFlags(protocol.StreamCodecH264, true, false),
		StreamHash: streamHash, Seq: 1, FrameID: 500, FragIdx: 0, FragCnt: 1, PayloadLen: 4,
	}, []byte("old!"), now)
	// Broadcaster restarts and sends IDR keyframe with FrameID=1: must reset and deliver.
	rx.OnPacket(PacketHeader{
		SubType: PacketVideo, Flags: MakeHeaderFlags(protocol.StreamCodecH264, true, false),
		StreamHash: streamHash, Seq: 2, FrameID: 1, FragIdx: 0, FragCnt: 1, PayloadLen: 4,
	}, []byte("new!"), now.Add(50*time.Millisecond))

	if len(deliveredIDs) != 2 || deliveredIDs[0] != 500 || deliveredIDs[1] != 1 {
		t.Fatalf("expected backward IDR keyframe to reset delivery state, got %v", deliveredIDs)
	}
}

func TestRelayClearsStaleChildCongestionWhenChildLeaves(t *testing.T) {
	var demoted atomic.Bool
	pacer := NewInterleavedPacer(func(_ uint64, _ *net.UDPAddr, _ []byte) error { return nil }, 2*time.Millisecond, 3000)
	relay := NewCutThroughRelay(pacer, nil, nil, func() { demoted.Store(true) })
	relay.SetChildren([]PacerChild{{PeerID: 10, Addr: &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 50010}}})

	t0 := time.Now()
	relay.OnChildReport(ReceiverReportPayload{SenderPeerID: 10, LossPermille: 120}, 1, t0)
	// Congested child leaves!
	relay.SetChildren(nil)
	relay.SetLocalBulkCongested(false, t0.Add(4*time.Second))
	if demoted.Load() {
		t.Fatalf("healthy Depth-1 relay must not self-demote after its congested child disconnects")
	}
}

func TestABRInitialBulkDropsBaselineNoFalseStepDown(t *testing.T) {
	abr := NewABRController(ABRConfig{
		RequestedWidth:   1920,
		RequestedHeight:  1080,
		RequestedFPS:     60,
		RequestedBitrate: 5000,
		UploadBudgetMbps: 12,
	})
	abr.SetInitialBulkDrops(42)
	target, _ := abr.Evaluate(42, time.Now())
	if target.BitrateKbps != 5000 {
		t.Fatalf("historical bulk drops must not cause false first-second ABR step-down, got %d", target.BitrateKbps)
	}
}
