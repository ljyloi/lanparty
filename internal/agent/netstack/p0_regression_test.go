package netstack

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestHandlePunchPongRejectsForgedNonce(t *testing.T) {
	mux, err := ListenDualStack("127.0.0.1:0", "")
	if err != nil {
		t.Fatalf("ListenDualStack: %v", err)
	}
	defer mux.Close()

	bind := NewMagicBind(mux)
	bind.SetLocalPeerID(101)
	relayAddr, _ := net.ResolveUDPAddr("udp4", "127.0.0.1:3478")
	_ = bind.SetRelay(relayAddr, 999)
	bind.RegisterPeer(202, "pub", []string{"127.0.0.1:40000"})

	attackerAddr, _ := net.ResolveUDPAddr("udp4", "192.168.99.99:55555")
	forgedPong := protocol.EncodePunchFrame(protocol.PunchFrame{
		IsPong:    true,
		Nonce:     0xdeadbeefcafebabe,
		SenderID:  202,
		Timestamp: time.Now().UnixNano(),
	})

	bind.handlePunchPong(attackerAddr, forgedPong)

	if p := bind.PeerPath(202); p == nil || p.Kind != PathRelay {
		t.Fatalf("forged PunchPong must not hijack peer path, got %+v", p)
	}

	// Now send a real ping and echo its exact nonce back -> must promote cleanly.
	pingBytes := bind.newPunchPing(202, 101)
	pingFrame, err := protocol.DecodePunchFrame(pingBytes)
	if err != nil {
		t.Fatalf("decode ping: %v", err)
	}
	legitAddr, _ := net.ResolveUDPAddr("udp4", "127.0.0.1:40000")
	legitPong := protocol.EncodePunchFrame(protocol.PunchFrame{
		IsPong:    true,
		Nonce:     pingFrame.Nonce,
		SenderID:  202,
		Timestamp: pingFrame.Timestamp,
	})

	bind.handlePunchPong(legitAddr, legitPong)
	if p := bind.PeerPath(202); p == nil || p.Kind != PathLAN {
		t.Fatalf("valid PunchPong with matching nonce should promote to PathLAN, got %+v", p)
	}
}

type failingDirectConn struct {
	closed atomic.Bool
}

func (f *failingDirectConn) ReadFromUDP(_ []byte) (int, *net.UDPAddr, error) {
	return 0, nil, net.ErrClosed
}
func (f *failingDirectConn) WriteToUDP(_ []byte, _ *net.UDPAddr) (int, error) {
	return 0, errors.New("network is unreachable")
}
func (f *failingDirectConn) LocalAddr() net.Addr {
	return &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 55555}
}
func (f *failingDirectConn) SetReadDeadline(_ time.Time) error { return nil }
func (f *failingDirectConn) Close() error {
	f.closed.Store(true)
	return nil
}

func TestSendFallsBackToRelayOnDirectWriteError(t *testing.T) {
	relayConn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatalf("listen mock relay: %v", err)
	}
	defer relayConn.Close()

	mux, err := ListenDualStack("127.0.0.1:0", "")
	if err != nil {
		t.Fatalf("ListenDualStack: %v", err)
	}
	defer mux.Close()

	bind := NewMagicBind(mux)
	bind.SetLocalPeerID(101)
	_ = bind.SetRelay(relayConn.LocalAddr().(*net.UDPAddr), 0x12345678)
	bind.RegisterPeer(202, "pub", nil)

	brokenConn := &failingDirectConn{}
	remotePublic := &net.UDPAddr{IP: net.ParseIP("203.0.113.50"), Port: 41234}
	if !bind.promoteDirectConn(202, brokenConn, remotePublic, 15*time.Millisecond) {
		t.Fatal("promoteDirectConn failed")
	}

	payload := []byte{0x04, 0x00, 0x00, 0x00, 1, 2, 3, 4}
	if err := bind.Send([][]byte{payload}, &LogicalEndpoint{PeerID: 202}); err != nil {
		t.Fatalf("Send should fall back to relay on direct write error, got: %v", err)
	}

	if !brokenConn.closed.Load() {
		t.Fatal("broken directConn should be closed after fallback")
	}
	if p := bind.PeerPath(202); p == nil || p.Kind != PathRelay {
		t.Fatalf("peer path should demote immediately to PathRelay, got %+v", p)
	}

	// Verify the fallback packet actually arrived at the mock relay (skipping the initial SetRelay keepalive).
	_ = relayConn.SetReadDeadline(time.Now().Add(time.Second))
	buf := make([]byte, 512)
	for {
		n, _, err := relayConn.ReadFromUDP(buf)
		if err != nil {
			t.Fatalf("expected fallback packet at relay: %v", err)
		}
		frame, err := protocol.DecodeRelayFrame(buf[:n])
		if err != nil {
			t.Fatalf("decode relay frame: %v", err)
		}
		if frame.TargetPeerID == 0 && len(frame.Payload) == 0 {
			continue // initial SetRelay keepalive
		}
		if frame.TargetPeerID != 202 || len(frame.Payload) != len(payload) {
			t.Fatalf("unexpected relay frame: %+v", frame)
		}
		break
	}
}

type connResetOnceConn struct {
	reads  atomic.Int32
	peerID uint64
	remote *net.UDPAddr
	closed chan struct{}
}

func (c *connResetOnceConn) ReadFromUDP(b []byte) (int, *net.UDPAddr, error) {
	step := c.reads.Add(1)
	if step == 1 {
		// Simulate Windows WSAECONNRESET from ICMP Port Unreachable.
		return 0, nil, &net.OpError{Op: "read", Net: "udp", Err: errors.New("forcibly closed by the remote host")}
	}
	if step == 2 {
		ping := protocol.EncodePunchFrame(protocol.PunchFrame{
			IsPong:    false,
			Nonce:     777,
			SenderID:  c.peerID,
			Timestamp: time.Now().UnixNano(),
		})
		n := copy(b, ping)
		return n, c.remote, nil
	}
	<-c.closed
	return 0, nil, net.ErrClosed
}
func (c *connResetOnceConn) WriteToUDP(b []byte, _ *net.UDPAddr) (int, error) { return len(b), nil }
func (c *connResetOnceConn) LocalAddr() net.Addr {
	return &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 54321}
}
func (c *connResetOnceConn) SetReadDeadline(_ time.Time) error { return nil }
func (c *connResetOnceConn) Close() error {
	select {
	case <-c.closed:
	default:
		close(c.closed)
	}
	return nil
}

func TestBirthdayOpenerSurvivesTransientReadError(t *testing.T) {
	mux, err := ListenDualStack("127.0.0.1:0", "")
	if err != nil {
		t.Fatalf("ListenDualStack: %v", err)
	}
	defer mux.Close()

	bind := NewMagicBind(mux)
	bind.SetLocalPeerID(101)
	bind.SetBirthdayParams(1, 1, 1)
	remotePublic := &net.UDPAddr{IP: net.ParseIP("203.0.113.88"), Port: 45000}
	bind.RegisterPeer(202, "pub", []string{remotePublic.String()})

	mockConn := &connResetOnceConn{
		peerID: 202,
		remote: remotePublic,
		closed: make(chan struct{}),
	}
	bind.listenV4 = func() (udpConn, error) { return mockConn, nil }

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	bind.runBirthdayOpener(ctx, 202, remotePublic)
	defer bind.Close()

	if p := bind.PeerPath(202); p == nil || p.Kind != PathIPv4Direct {
		t.Fatalf("expected birthday opener to survive WSAECONNRESET and promote PathIPv4Direct, got %+v", p)
	}
}
