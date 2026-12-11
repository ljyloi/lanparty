package tunnel

import (
	"bytes"
	"context"
	"net"
	"testing"
	"time"
)

func TestInterceptTUNBatchedReadAndZeroCopyWrite(t *testing.T) {
	mem := NewMemoryTUN("batch0", 1280)
	it := NewInterceptTUN(mem, "10.10.0.2", "10.10.0.0/24", false)
	defer it.Close()

	if got := it.BatchSize(); got != interceptBatchSize {
		t.Fatalf("BatchSize() = %d, want %d", got, interceptBatchSize)
	}

	// Enqueue 8 outbound unicast packets directly into toWG and verify a single batched Read drains them.
	const count = 8
	for i := 0; i < count; i++ {
		pkt := buildTestUDPPacket("10.10.0.2", "10.10.0.1", uint16(5000+i), 62900, []byte{byte(i), 0xaa, 0xbb})
		it.enqueueToWG(pkt)
	}

	bufs := make([][]byte, 16)
	sizes := make([]int, 16)
	for i := range bufs {
		bufs[i] = make([]byte, 2048)
	}
	n, err := it.Read(bufs, sizes, interceptTunnelOffset)
	if err != nil {
		t.Fatalf("batched Read failed: %v", err)
	}
	if n != count {
		t.Fatalf("batched Read returned %d packets, want %d", n, count)
	}
	for i := 0; i < count; i++ {
		pkt := bufs[i][interceptTunnelOffset : interceptTunnelOffset+sizes[i]]
		if pkt[len(pkt)-3] != byte(i) {
			t.Fatalf("packet %d payload mismatch: got %x", i, pkt[len(pkt)-3:])
		}
	}

	// Verify pure fast-path Write delivers a batch of normal unicast packets intact.
	inBatch := make([][]byte, 4)
	for i := range inBatch {
		u := buildTestUDPPacket("10.10.0.1", "10.10.0.2", 62900, uint16(40000+i), []byte("FAST"))
		frame := make([]byte, interceptTunnelOffset+len(u))
		copy(frame[interceptTunnelOffset:], u)
		inBatch[i] = frame
	}
	written, err := it.Write(inBatch, interceptTunnelOffset)
	if err != nil || written != 4 {
		t.Fatalf("fast-path Write returned (%d, %v), want (4, nil)", written, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	for i := 0; i < 4; i++ {
		got, err := mem.ReadInbound(ctx)
		if err != nil {
			t.Fatalf("ReadInbound %d failed: %v", i, err)
		}
		if !bytes.HasSuffix(got, []byte("FAST")) {
			t.Fatalf("inbound packet %d unexpected suffix: %x", i, got)
		}
	}
}

func TestICMPEchoRejectsFragmentsAndTrimsPadding(t *testing.T) {
	req, ok := BuildICMPEchoRequest(net.ParseIP("10.10.0.2"), net.ParseIP("10.10.0.1"), lanpartyPingID, 7, []byte("ping"))
	if !ok {
		t.Fatal("BuildICMPEchoRequest failed")
	}

	// Trailing padding beyond IPv4 TotalLength should be trimmed by BuildICMPEchoReply.
	padded := append(append([]byte(nil), req...), 0xde, 0xad, 0xbe, 0xef)
	if _, _, _, id, seq, ok := ParseICMPEcho(padded); !ok || id != lanpartyPingID || seq != 7 {
		t.Fatalf("ParseICMPEcho failed on padded packet: ok=%v id=%x seq=%d", ok, id, seq)
	}
	reply, ok := BuildICMPEchoReply(padded)
	if !ok {
		t.Fatal("BuildICMPEchoReply failed on padded packet")
	}
	if len(reply) != len(req) {
		t.Fatalf("BuildICMPEchoReply length = %d, want %d (trailing padding must be trimmed)", len(reply), len(req))
	}

	// Fragmented IPv4 packet (MF=1) must be rejected by both ParseICMPEcho and BuildICMPEchoReply.
	frag := append([]byte(nil), req...)
	frag[6] = 0x20
	if _, _, _, _, _, ok := ParseICMPEcho(frag); ok {
		t.Fatal("ParseICMPEcho accepted fragmented IPv4 packet")
	}
	if _, ok := BuildICMPEchoReply(frag); ok {
		t.Fatal("BuildICMPEchoReply accepted fragmented IPv4 packet")
	}
}
