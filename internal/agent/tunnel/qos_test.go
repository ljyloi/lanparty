package tunnel

import (
	"encoding/binary"
	"testing"
)

func buildTestIPv4Packet(proto byte, srcPort, dstPort uint16, marker byte) []byte {
	pkt := make([]byte, 32)
	pkt[0] = 0x45
	binary.BigEndian.PutUint16(pkt[2:4], uint16(len(pkt)))
	pkt[8] = 64
	pkt[9] = proto
	copy(pkt[12:16], []byte{10, 10, 0, 2})
	copy(pkt[16:20], []byte{10, 10, 0, 1})
	binary.BigEndian.PutUint16(pkt[20:22], srcPort)
	binary.BigEndian.PutUint16(pkt[22:24], dstPort)
	pkt[28] = marker
	return pkt
}

func TestInterceptTUNStrictVoiceQoSPriority(t *testing.T) {
	mem := NewMemoryTUN("qos0", 1280)
	it := NewInterceptTUN(mem, "10.10.0.2", "10.10.0.0/24", false)
	defer it.Close()
	it.SetVoicePriorityPort(48100)

	// Enqueue 10 bulk TCP transfer packets BEFORE enqueueing 2 voice UDP packets.
	for i := 0; i < 10; i++ {
		it.enqueueToWG(buildTestIPv4Packet(6, 50000, 9000, byte(i)))
	}
	it.enqueueToWG(buildTestIPv4Packet(17, 55000, 48100, 0xAA))
	it.enqueueToWG(buildTestIPv4Packet(17, 48100, 55000, 0xBB))

	bufs := make([][]byte, 12)
	sizes := make([]int, 12)
	for i := range bufs {
		bufs[i] = make([]byte, 256)
	}
	n, err := it.Read(bufs, sizes, 0)
	if err != nil {
		t.Fatalf("InterceptTUN.Read: %v", err)
	}
	if n < 3 {
		t.Fatalf("expected >= 3 packets, got %d", n)
	}
	// First two packets drained MUST be the voice UDP frames (0xAA, 0xBB) ahead of all bulk TCP packets.
	if bufs[0][28] != 0xAA || bufs[1][28] != 0xBB {
		t.Fatalf("expected voice packets 0xAA, 0xBB strictly before bulk TCP, got 0x%X, 0x%X", bufs[0][28], bufs[1][28])
	}
	if bufs[2][9] != 6 {
		t.Fatalf("expected bulk TCP packet after voice packets, got proto=%d", bufs[2][9])
	}
}

func TestInterceptTUNStrictThreeTierQoS(t *testing.T) {
	mem := NewMemoryTUN("qos3", 1280)
	it := NewInterceptTUN(mem, "10.10.0.2", "10.10.0.0/24", false)
	defer it.Close()
	it.SetVoicePriorityPort(48100)
	it.SetStreamBulkPort(48200)

	// Enqueue in reverse priority order: P2 live stream first, then P1 game UDP, then P0 voice UDP.
	for i := 0; i < 8; i++ {
		it.enqueueToWG(buildTestIPv4Packet(17, 48200, 48200, byte(0x10+i)))
	}
	for i := 0; i < 4; i++ {
		it.enqueueToWG(buildTestIPv4Packet(17, 51000, 25565, byte(0x50+i)))
	}
	it.enqueueToWG(buildTestIPv4Packet(17, 55000, 48100, 0xAA))
	it.enqueueToWG(buildTestIPv4Packet(17, 48100, 55000, 0xBB))

	bufs := make([][]byte, 14)
	sizes := make([]int, 14)
	for i := range bufs {
		bufs[i] = make([]byte, 256)
	}
	n, err := it.Read(bufs, sizes, 0)
	if err != nil {
		t.Fatalf("InterceptTUN.Read: %v", err)
	}
	if n != 14 {
		t.Fatalf("expected all 14 packets drained in one batch, got %d", n)
	}
	// Indices 0..1 must be P0 voice.
	if bufs[0][28] != 0xAA || bufs[1][28] != 0xBB {
		t.Fatalf("expected P0 voice packets first, got 0x%X, 0x%X", bufs[0][28], bufs[1][28])
	}
	// Indices 2..5 must be P1 game packets.
	for i := 0; i < 4; i++ {
		if bufs[2+i][28] != byte(0x50+i) {
			t.Fatalf("slot %d: expected P1 game marker 0x%X, got 0x%X", 2+i, 0x50+i, bufs[2+i][28])
		}
	}
	// Indices 6..13 must be P2 live stream packets.
	for i := 0; i < 8; i++ {
		if bufs[6+i][28] != byte(0x10+i) {
			t.Fatalf("slot %d: expected P2 stream marker 0x%X, got 0x%X", 6+i, 0x10+i, bufs[6+i][28])
		}
	}
}

func TestInterceptTUNBulkDropTailDoesNotBlockGame(t *testing.T) {
	mem := NewMemoryTUN("qosdrop", 1280)
	it := NewInterceptTUN(mem, "10.10.0.2", "10.10.0.0/24", false)
	defer it.Close()
	it.SetVoicePriorityPort(48100)
	it.SetStreamBulkPort(48200)

	// Flood 400 P2 stream packets (> 256 cap); enqueue must never block and must count drops.
	for i := 0; i < 400; i++ {
		it.enqueueToWG(buildTestIPv4Packet(17, 48200, 48200, 0x22))
	}
	if got := it.BulkDropped(); got == 0 {
		t.Fatalf("expected BulkDropped() > 0 after saturating P2 queue, got 0")
	}

	// Enqueue fresh P0 voice and P1 game packets while P2 is completely saturated.
	it.enqueueToWG(buildTestIPv4Packet(17, 52000, 25565, 0x77))
	it.enqueueToWG(buildTestIPv4Packet(17, 52001, 48100, 0x99))

	bufs := make([][]byte, 8)
	sizes := make([]int, 8)
	for i := range bufs {
		bufs[i] = make([]byte, 256)
	}
	n, err := it.Read(bufs, sizes, 0)
	if err != nil {
		t.Fatalf("InterceptTUN.Read: %v", err)
	}
	if n < 3 {
		t.Fatalf("expected >= 3 packets, got %d", n)
	}
	if bufs[0][28] != 0x99 || bufs[1][28] != 0x77 || bufs[2][28] != 0x22 {
		t.Fatalf("expected strict P0(0x99) -> P1(0x77) -> P2(0x22) under saturation, got 0x%X, 0x%X, 0x%X",
			bufs[0][28], bufs[1][28], bufs[2][28])
	}
}
