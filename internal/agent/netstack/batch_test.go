package netstack

import (
	"bytes"
	"testing"
	"time"

	"golang.zx2c4.com/wireguard/conn"
)

func TestMagicBindBatchedReceiveAndPooling(t *testing.T) {
	mux, err := ListenDualStack("127.0.0.1:0", "")
	if err != nil {
		t.Fatal(err)
	}
	defer mux.Close()

	bind := NewMagicBind(mux)
	if got := bind.BatchSize(); got != bindBatchSize {
		t.Fatalf("BatchSize() = %d, want %d", got, bindBatchSize)
	}

	fns, _, err := bind.Open(0)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer bind.Close()

	// Deliver 10 packets into recvCh and ensure ReceiveFunc drains them in one batch.
	const total = 10
	for i := 0; i < total; i++ {
		payload := make([]byte, 48)
		payload[0] = 4 // WG transport
		payload[4] = byte(i)
		bind.deliverWG(uint64(100+i), payload)
	}

	packets := make([][]byte, bindBatchSize)
	sizes := make([]int, bindBatchSize)
	eps := make([]conn.Endpoint, bindBatchSize)
	for i := range packets {
		packets[i] = make([]byte, 2048)
	}

	n, err := fns[0](packets, sizes, eps)
	if err != nil {
		t.Fatalf("ReceiveFunc failed: %v", err)
	}
	if n != total {
		t.Fatalf("ReceiveFunc returned %d packets, want %d", n, total)
	}
	for i := 0; i < total; i++ {
		if sizes[i] != 48 || packets[i][4] != byte(i) {
			t.Fatalf("packet %d corrupted: size=%d marker=%d", i, sizes[i], packets[i][4])
		}
		if lep, ok := eps[i].(*LogicalEndpoint); !ok || lep.PeerID != uint64(100+i) {
			t.Fatalf("packet %d unexpected endpoint: %#v", i, eps[i])
		}
	}

	// Verify pooled RelayFrame send round-trip preserves exact ciphertext.
	relaySrv, err := ListenDualStack("127.0.0.1:0", "")
	if err != nil {
		t.Fatal(err)
	}
	defer relaySrv.Close()

	bind.RegisterPeer(202, "pk", nil)
	if err := bind.SetRelay(relaySrv.V4LocalAddr(), 0xdeadbeef); err != nil {
		t.Fatal(err)
	}
	// Drain initial relay keepalive.
	tmp := make([]byte, 256)
	_ = relaySrv.v4Conn.SetReadDeadline(time.Now().Add(time.Second))
	_, _, _ = relaySrv.v4Conn.ReadFromUDP(tmp)

	want := bytes.Repeat([]byte{0x04, 0x00, 0x00, 0x00, 0x11, 0x22, 0x33, 0x44}, 8)
	if err := bind.Send([][]byte{want}, &LogicalEndpoint{PeerID: 202}); err != nil {
		t.Fatalf("Send via relay failed: %v", err)
	}
	_ = relaySrv.v4Conn.SetReadDeadline(time.Now().Add(time.Second))
	rn, _, err := relaySrv.v4Conn.ReadFromUDP(tmp)
	if err != nil {
		t.Fatalf("read relayed packet failed: %v", err)
	}
	if !bytes.Equal(tmp[18:rn], want) {
		t.Fatalf("relayed payload mismatch: got %x, want %x", tmp[18:rn], want)
	}
}
