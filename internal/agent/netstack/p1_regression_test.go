package netstack

import (
	"context"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestTouchCandidatePreservesJitter(t *testing.T) {
	st := NewPeerPathState(42, "pub-42")
	addr := &net.UDPAddr{IP: net.IPv4(198, 51, 100, 10), Port: 51820}
	now := time.Now()

	// Seed real RTT variation via PunchPong updates.
	st.UpdateCandidate(PathIPv4Direct, addr, 10*time.Millisecond, now)
	st.UpdateCandidate(PathIPv4Direct, addr, 30*time.Millisecond, now.Add(time.Second))
	st.UpdateCandidate(PathIPv4Direct, addr, 10*time.Millisecond, now.Add(2*time.Second))
	cand := st.UpdateCandidate(PathIPv4Direct, addr, 30*time.Millisecond, now.Add(3*time.Second))
	if cand == nil || cand.Jitter <= 0 {
		t.Fatalf("expected non-zero jitter after varying RTT samples, got %+v", cand)
	}
	wantJitter := cand.Jitter

	// Simulate 50 incoming direct WireGuard packets refreshing liveness.
	for i := 1; i <= 50; i++ {
		touched := st.TouchCandidate(PathIPv4Direct, addr, now.Add(3*time.Second+time.Duration(i)*100*time.Millisecond))
		if touched == nil {
			t.Fatalf("TouchCandidate returned nil at step %d", i)
		}
		if touched.Jitter != wantJitter {
			t.Fatalf("TouchCandidate decayed jitter from %s to %s at step %d", wantJitter, touched.Jitter, i)
		}
	}

	// Verify liveness was actually extended beyond the original stale timeout.
	cur := st.CurrentPathAt(now.Add(8*time.Second + DefaultPathStaleTimeout - time.Second))
	if cur == nil || cur.Kind != PathIPv4Direct {
		t.Fatalf("expected touched direct path to stay alive, got %+v", cur)
	}
}

func TestRegisterPeerReplacesStaleCandidatesAndCapsGrowth(t *testing.T) {
	mux, err := ListenDualStack("127.0.0.1:0", "")
	if err != nil {
		t.Fatal(err)
	}
	defer mux.Close()

	bind := NewMagicBind(mux)
	bind.SetLocalPeerID(100)

	// 1. RegisterPeer replaces stale server-advertised candidates and prunes addrToPeer.
	bind.RegisterPeer(200, "pk-200", []string{"198.51.100.1:40001"})
	bind.RegisterPeer(200, "pk-200", []string{"198.51.100.1:40002"})

	bind.mu.RLock()
	pe := bind.peers[200]
	if len(pe.candidates) != 1 || pe.candidates[0].String() != "198.51.100.1:40002" {
		bind.mu.RUnlock()
		t.Fatalf("expected stale candidate to be replaced, got %v", pe.candidates)
	}
	if _, stale := bind.addrToPeer["198.51.100.1:40001"]; stale {
		bind.mu.RUnlock()
		t.Fatal("stale address remained in addrToPeer after RegisterPeer update")
	}
	bind.mu.RUnlock()

	// 2. Repeated punch pings from many ports never exceed maxPeerCandidates.
	for i := 0; i < maxPeerCandidates+15; i++ {
		src := &net.UDPAddr{IP: net.IPv4(198, 51, 100, 9), Port: 50000 + i}
		ping := protocol.EncodePunchFrame(protocol.PunchFrame{
			IsPong:    false,
			Nonce:     uint64(i + 1),
			SenderID:  200,
			Timestamp: time.Now().UnixNano(),
		})
		bind.handlePunchPing(src, ping)
	}

	bind.mu.RLock()
	gotCands := len(pe.candidates)
	gotIndex := 0
	for _, pid := range bind.addrToPeer {
		if pid == 200 {
			gotIndex++
		}
	}
	bind.mu.RUnlock()

	if gotCands > maxPeerCandidates {
		t.Fatalf("expected candidates <= %d, got %d", maxPeerCandidates, gotCands)
	}
	if gotIndex > maxPeerCandidates {
		t.Fatalf("expected addrToPeer entries for peer <= %d, got %d", maxPeerCandidates, gotIndex)
	}
}

func TestStartPunchWithPlanCancelsPreviousAndSuppressesProbe(t *testing.T) {
	mux, err := ListenDualStack("127.0.0.1:0", "")
	if err != nil {
		t.Fatal(err)
	}
	defer mux.Close()

	bind := NewMagicBind(mux)
	bind.SetLocalPeerID(100)
	defer bind.Close()

	// Start a symmetric punch delayed by 2s so it stays active during the assertion.
	startAt := time.Now().Add(2 * time.Second).UnixMilli()
	bind.StartPunchWithPlan(context.Background(), PunchPlan{
		PeerID:     300,
		Candidates: []string{"198.51.100.20:41000"},
		StartAtMs:  startAt,
		Strategy:   protocol.PunchPortPredict,
	})

	bind.mu.RLock()
	pe := bind.peers[300]
	firstSeq := pe.punchSeq
	symActive := pe.symmetricPunch.Load()
	bind.mu.RUnlock()

	if !symActive {
		t.Fatal("expected symmetricPunch to be active during scheduled symmetric punch")
	}

	// probeAllPeers must not panic or clear symmetricPunch while active.
	bind.probeAllPeers()

	// Replacing with a new plan bumps punchSeq and cancels the previous plan.
	bind.StartPunchWithPlan(context.Background(), PunchPlan{
		PeerID:     300,
		Candidates: []string{"198.51.100.20:41001"},
		StartAtMs:  startAt,
		Strategy:   protocol.PunchStandard,
	})

	bind.mu.RLock()
	secondSeq := pe.punchSeq
	symAfter := pe.symmetricPunch.Load()
	bind.mu.RUnlock()

	if secondSeq != firstSeq+1 {
		t.Fatalf("expected punchSeq=%d, got %d", firstSeq+1, secondSeq)
	}
	if symAfter {
		t.Fatal("expected symmetricPunch=false after switching to PunchStandard")
	}
}

func TestProbeEndpointsRejectsSpoofedEchoAndSerializesConcurrentProbes(t *testing.T) {
	mux, err := ListenDualStack("127.0.0.1:0", "")
	if err != nil {
		t.Fatal(err)
	}
	defer mux.Close()

	bind := NewMagicBind(mux)
	_, realEchoAddr := startTestEchoServer(t, "udp4", "127.0.0.1:0")

	// Start a rogue UDP sender that injects a spoofed EchoResp from a different port.
	rogue, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer rogue.Close()

	stopRogue := make(chan struct{})
	var rogueWG sync.WaitGroup
	rogueWG.Add(1)
	go func() {
		defer rogueWG.Done()
		spoof := append([]byte{protocol.CustomMagic, protocol.FrameEchoResp}, []byte("203.0.113.250:6666")...)
		for {
			select {
			case <-stopRogue:
				return
			default:
				_, _ = rogue.WriteToUDP(spoof, mux.V4LocalAddr())
				time.Sleep(2 * time.Millisecond)
			}
		}
	}()
	defer func() {
		close(stopRogue)
		rogueWG.Wait()
	}()

	// Run two concurrent probes to verify probeMu serialization + source validation.
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			res := bind.ProbeEndpointsWithRelay(ctx, realEchoAddr)
			if res.Endpoints.V4 == "" {
				errs <- fmt.Errorf("empty V4 endpoint from concurrent probe")
				return
			}
			if res.Endpoints.V4 == "203.0.113.250:6666" {
				errs <- fmt.Errorf("accepted spoofed EchoResp from wrong source port")
				return
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}
