package tunnel

import (
	"bytes"
	"net"
	"testing"
	"time"
)

func TestVirtualUDPConnRoundTripAndQoS(t *testing.T) {
	inner := NewMemoryTUN("mem0", 1280)
	it := NewInterceptTUN(inner, "10.10.0.2", "10.10.0.0/24", false)
	defer it.Close()
	it.SetStreamBulkPort(48200)

	vc, err := it.OpenLocalUDP(48200)
	if err != nil {
		t.Fatalf("OpenLocalUDP(48200) failed: %v", err)
	}
	defer vc.Close()

	// 1. Outbound write to remote peer 10.10.0.1:48200 must appear on InterceptTUN.Read as valid IPv4/UDP.
	dst := &net.UDPAddr{IP: net.ParseIP("10.10.0.1"), Port: 48200}
	wantOut := []byte("hello-stream-p2")
	if _, err := vc.WriteToUDP(wantOut, dst); err != nil {
		t.Fatalf("WriteToUDP failed: %v", err)
	}

	bufs := [][]byte{make([]byte, 2048)}
	sizes := []int{0}
	n, err := it.Read(bufs, sizes, 16)
	if err != nil || n != 1 {
		t.Fatalf("InterceptTUN.Read failed: n=%d err=%v", n, err)
	}
	rawOut := bufs[0][16 : 16+sizes[0]]
	if it.classifyQoSTier(rawOut) != qosTierBulk {
		t.Fatalf("expected port 48200 virtual UDP packet to be classified as qosTierBulk")
	}
	if !bytes.Equal(rawOut[28:], wantOut) {
		t.Fatalf("outbound payload mismatch: got %q want %q", rawOut[28:], wantOut)
	}

	// 2. Inbound decrypted IPv4/UDP packet from 10.10.0.1:48200 -> 10.10.0.2:48200 must be delivered to vc.ReadFromUDP.
	wantIn := []byte("video-frame-chunk")
	inPkt, ok := buildIPv4UDPPacket(net.ParseIP("10.10.0.1"), 48200, net.ParseIP("10.10.0.2"), 48200, wantIn)
	if !ok {
		t.Fatalf("buildIPv4UDPPacket failed")
	}
	inBuf := make([]byte, 16+len(inPkt))
	copy(inBuf[16:], inPkt)
	handled, err := it.Write([][]byte{inBuf}, 16)
	if err != nil || handled != 1 {
		t.Fatalf("InterceptTUN.Write failed: handled=%d err=%v", handled, err)
	}

	done := make(chan struct{})
	var gotIn []byte
	var gotSrc *net.UDPAddr
	go func() {
		defer close(done)
		b := make([]byte, 2048)
		rn, src, rerr := vc.ReadFromUDP(b)
		if rerr == nil {
			gotIn = append([]byte(nil), b[:rn]...)
			gotSrc = src
		}
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for VirtualUDPConn.ReadFromUDP")
	}
	if !bytes.Equal(gotIn, wantIn) || gotSrc == nil || gotSrc.IP.String() != "10.10.0.1" || gotSrc.Port != 48200 {
		t.Fatalf("unexpected inbound datagram: src=%v payload=%q", gotSrc, gotIn)
	}
}
