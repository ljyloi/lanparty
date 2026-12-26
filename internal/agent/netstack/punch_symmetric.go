package netstack

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"net"
	"os"
	"sync"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

const (
	defaultBirthdayOpenerSockets = 128
	defaultBirthdayScannerProbes = 256
	defaultBirthdayWaves         = 4
	defaultAntiDiagWindow        = 48 // Round 1 uses W+1 (odd, 49); Round 2 uses W (even, 48)
	defaultAntiDiagPreOpenTTL    = 4
	portPredictForwardWindow     = 24
	portPredictBackwardWindow    = 4
)

// PunchPlan describes a coordinated hole-punching session negotiated by the signaling server.
type PunchPlan struct {
	PeerID         uint64
	Candidates     []string
	StartAtMs      int64
	Strategy       protocol.PunchStrategy
	PeerNATType    protocol.NATType
	PeerPortStride int
	LocalStride    int
	NoRelay        bool
}

// StartPunchWithPlan initiates simultaneous UDP hole punching using the negotiated strategy:
//   - PunchStandard: 5-round burst across all LAN / IPv6 / IPv4 candidates
//   - PunchPortPredict: Cone <-> Symmetric-Seq predicted port window scan
//   - PunchBirthdayOpener / PunchBirthdayScanner: Cone <-> Symmetric-Rand Birthday Paradox
//   - PunchAntiDiagUp / PunchAntiDiagDown: Symmetric-Seq <-> Symmetric-Seq Anti-Diagonal + Low-TTL
//     (Wei et al. 2008 / Tobe et al. 2010)
func (b *MagicBind) StartPunchWithPlan(ctx context.Context, plan PunchPlan) {
	b.mu.RLock()
	disabled := b.disablePunch
	b.mu.RUnlock()
	if disabled || plan.PeerID == 0 {
		return
	}

	if plan.NoRelay {
		// Never recreate a torn-down shortcut peer; only update candidates if still registered.
		if !b.UpdateExistingPeerCandidates(plan.PeerID, plan.Candidates, true) {
			return
		}
	} else {
		b.RegisterPeer(plan.PeerID, "", plan.Candidates)
	}
	peerV4 := extractReflexiveIPv4(plan.Candidates)
	isSymmetric := plan.Strategy != protocol.PunchStandard && peerV4 != nil

	punchCtx, punchCancel := context.WithCancel(ctx)
	var (
		prevCancel context.CancelFunc
		pe         *peerEntry
		mySeq      uint64
	)

	b.mu.Lock()
	pe = b.peers[plan.PeerID]
	if pe == nil || b.closed {
		b.mu.Unlock()
		punchCancel()
		return
	}
	prevCancel = pe.punchCancel
	pe.punchCancel = punchCancel
	pe.punchSeq++
	mySeq = pe.punchSeq
	pe.symmetricPunch.Store(isSymmetric)
	if plan.Strategy != protocol.PunchStandard {
		pe.lastStrategy = plan.Strategy
	}
	b.mu.Unlock()

	if prevCancel != nil {
		prevCancel()
	}

	go func() {
		defer func() {
			punchCancel()
			b.mu.Lock()
			if pe.punchSeq == mySeq {
				pe.punchCancel = nil
				pe.symmetricPunch.Store(false)
			}
			b.mu.Unlock()
		}()

		if plan.StartAtMs > 0 {
			if wait := time.Until(time.UnixMilli(plan.StartAtMs)); wait > 0 && wait < 5*time.Second {
				select {
				case <-punchCtx.Done():
					return
				case <-time.After(wait):
				}
			}
		}

		if !isSymmetric {
			b.runStandardPunch(punchCtx, plan.PeerID, nil)
			return
		}

		// Only throttle socket/packet-heavy symmetric NAT strategies on punchSem so
		// lightweight 5-round standard punches in large Mesh rooms never miss StartAtMs.
		if b.punchSem != nil {
			select {
			case b.punchSem <- struct{}{}:
				defer func() { <-b.punchSem }()
			case <-punchCtx.Done():
				return
			}
		}

		// Keep LAN and IPv6 candidates punching in parallel without perturbing our
		// IPv4 Symmetric NAT port sequence with extra packets to peerV4.
		go b.runStandardPunch(punchCtx, plan.PeerID, peerV4)

		switch plan.Strategy {
		case protocol.PunchPortPredict:
			b.runPortPredictPunch(punchCtx, plan.PeerID, peerV4, plan.PeerPortStride)
		case protocol.PunchBirthdayOpener:
			b.runBirthdayOpener(punchCtx, plan.PeerID, peerV4)
		case protocol.PunchBirthdayScanner:
			b.runBirthdayScanner(punchCtx, plan.PeerID, peerV4)
		case protocol.PunchAntiDiagUp, protocol.PunchAntiDiagDown:
			b.runAntiDiagPunch(punchCtx, plan.PeerID, peerV4, plan.Strategy, plan.LocalStride, plan.PeerPortStride)
		default:
			b.runStandardPunch(punchCtx, plan.PeerID, nil)
		}
	}()
}

// extractReflexiveIPv4 returns the last IPv4 candidate in the server-ordered list
// ([LAN, V6, V4]), which corresponds to Endpoints.V4.
func extractReflexiveIPv4(candidates []string) *net.UDPAddr {
	var lastV4 *net.UDPAddr
	for _, raw := range candidates {
		addr, err := ParseUDPAddr(raw)
		if err != nil || addr.IP.To4() == nil || addr.Port <= 0 {
			continue
		}
		lastV4 = addr
	}
	return lastV4
}

func (b *MagicBind) isPeerDirect(peerID uint64) bool {
	cur := b.PeerPath(peerID)
	return cur != nil && cur.Kind.IsDirect()
}

func (b *MagicBind) runStandardPunch(ctx context.Context, peerID uint64, skipAddr *net.UDPAddr) {
	// Burst 5 rounds of simultaneous PunchPing packets (200ms apart)
	// to pierce stateful IPv6 firewalls, LAN paths, and IPv4 cone NATs.
	for round := 0; round < 5; round++ {
		if (skipAddr != nil || round > 0) && b.isPeerDirect(peerID) {
			return
		}
		b.sendPunchBurstFiltered(peerID, skipAddr)
		if round == 4 {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// runPortPredictPunch scans predicted sequential ports around a Symmetric-Seq peer's
// observed IPv4 port while the Symmetric-Seq peer punches our Cone IPv4 endpoint.
func (b *MagicBind) runPortPredictPunch(ctx context.Context, peerID uint64, peerV4 *net.UDPAddr, peerStride int) {
	localID := b.getLocalPeerID()
	if localID == 0 {
		return
	}
	if peerStride == 0 {
		peerStride = 1
	}

	basePort := uint16(peerV4.Port)
	offsets := make([]int, 0, 1+portPredictForwardWindow+portPredictBackwardWindow)
	offsets = append(offsets, 0)
	for k := 1; k <= portPredictForwardWindow; k++ {
		offsets = append(offsets, k*peerStride)
	}
	for k := 1; k <= portPredictBackwardWindow; k++ {
		offsets = append(offsets, -k*peerStride)
	}

	for wave := 0; wave < 3; wave++ {
		if b.isPeerDirect(peerID) {
			return
		}
		for i, delta := range offsets {
			if ctx.Err() != nil || b.isPeerDirect(peerID) {
				return
			}
			dst := &net.UDPAddr{
				IP:   append(net.IP(nil), peerV4.IP...),
				Port: int(ShiftPort(basePort, delta)),
			}
			ping := b.newPunchPing(peerID, localID)
			_ = b.mux.SendTo(dst, ping)
			if i%4 == 3 {
				if !sleepCtx(ctx, 4*time.Millisecond) {
					return
				}
			}
		}
		if wave < 2 {
			if !sleepCtx(ctx, 140*time.Millisecond) {
				return
			}
		}
	}
}

type birthdayWin struct {
	conn   udpConn
	remote *net.UDPAddr
	rtt    time.Duration
}

// runBirthdayOpener implements the Symmetric-Rand side of Tailscale's Birthday Paradox
// NAT traversal: open M ephemeral udp4 sockets, send PunchPing to the Cone peer from
// each socket, and promote the first socket that receives a valid peer reply to directConn.
func (b *MagicBind) runBirthdayOpener(ctx context.Context, peerID uint64, peerV4 *net.UDPAddr) {
	b.mu.RLock()
	localID := b.localPeerID
	numSockets := b.birthdayOpenerSockets
	listenFn := b.listenV4
	b.mu.RUnlock()

	if localID == 0 || numSockets <= 0 {
		return
	}
	if listenFn == nil {
		b.mux.v4SendMu.RLock()
		boundIfIdx := b.mux.v4BoundIfIdx
		b.mux.v4SendMu.RUnlock()
		listenFn = func() (udpConn, error) {
			c, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4zero, Port: 0})
			if err != nil {
				return nil, err
			}
			if boundIfIdx != 0 {
				_ = bindUDPSocketToInterfaceV4(c, boundIfIdx)
			}
			return c, nil
		}
	}

	conns := make([]udpConn, 0, numSockets)
	for i := 0; i < numSockets; i++ {
		c, err := listenFn()
		if err != nil {
			break
		}
		conns = append(conns, c)
	}
	if len(conns) == 0 {
		return
	}

	var (
		winMu     sync.Mutex
		finished  bool
		winnerIdx = -1
		wg        sync.WaitGroup
	)
	winCh := make(chan birthdayWin, 1)
	deadline := time.Now().Add(4 * time.Second)

	for idx, c := range conns {
		_ = c.SetReadDeadline(deadline)
		wg.Add(1)
		go func(i int, uc udpConn) {
			defer wg.Done()
			buf := make([]byte, 2048)
			for {
				n, src, err := uc.ReadFromUDP(buf)
				if err != nil {
					if errors.Is(err, net.ErrClosed) || errors.Is(err, os.ErrClosed) || ctx.Err() != nil {
						return
					}
					if ne, ok := err.(net.Error); ok && ne.Timeout() {
						return
					}
					winMu.Lock()
					done := finished
					winMu.Unlock()
					if done {
						return
					}
					// On Windows, ICMP Port Unreachable surfaces as WSAECONNRESET on unconnected
					// UDP sockets; ignore transient read errors and keep listening until deadline.
					continue
				}
				kind := protocol.ClassifyPacket(buf[:n])
				if kind != protocol.PacketPunchPing && kind != protocol.PacketPunchPong {
					continue
				}
				frame, err := protocol.DecodePunchFrame(buf[:n])
				if err != nil || frame.SenderID != peerID {
					continue
				}

				now := time.Now()
				var rtt time.Duration
				if kind == protocol.PacketPunchPong {
					verifiedRTT, okNonce := b.verifyPunchNonce(peerID, frame.Nonce, now)
					if !okNonce {
						continue
					}
					rtt = verifiedRTT
				}

				winMu.Lock()
				if finished {
					winMu.Unlock()
					return
				}
				finished = true
				winnerIdx = i
				winMu.Unlock()

				_ = uc.SetReadDeadline(time.Time{})

				if kind == protocol.PacketPunchPing {
					pong := protocol.EncodePunchFrame(protocol.PunchFrame{
						IsPong:    true,
						Nonce:     frame.Nonce,
						SenderID:  localID,
						Timestamp: frame.Timestamp,
					})
					_, _ = uc.WriteToUDP(pong, src)
					// Also send a PunchPing so both sides verify direct RTT cleanly.
					_, _ = uc.WriteToUDP(b.newPunchPing(peerID, localID), src)
				}
				winCh <- birthdayWin{
					conn:   uc,
					remote: cloneUDPAddr(src),
					rtt:    rtt,
				}
				return
			}
		}(idx, c)
	}

	sendAll := func() bool {
		for i, c := range conns {
			winMu.Lock()
			done := finished
			winMu.Unlock()
			if done || ctx.Err() != nil || b.isPeerDirect(peerID) {
				return false
			}
			_, _ = c.WriteToUDP(b.newPunchPing(peerID, localID), peerV4)
			if i%16 == 15 {
				if !sleepCtx(ctx, 2*time.Millisecond) {
					return false
				}
			}
		}
		return true
	}

	cleanup := func(keepIdx int) {
		for i, c := range conns {
			if i == keepIdx {
				continue
			}
			_ = c.Close()
		}
		wg.Wait()
	}

	if sendAll() {
		reburst := time.NewTicker(800 * time.Millisecond)
		timeout := time.NewTimer(3800 * time.Millisecond)
		defer reburst.Stop()
		defer timeout.Stop()

	waitLoop:
		for {
			select {
			case win := <-winCh:
				winMu.Lock()
				keep := winnerIdx
				winMu.Unlock()
				cleanup(keep)
				if !b.promoteDirectConn(peerID, win.conn, win.remote, win.rtt) {
					_ = win.conn.Close()
				}
				return
			case <-reburst.C:
				if b.isPeerDirect(peerID) {
					break waitLoop
				}
				if !sendAll() {
					break waitLoop
				}
			case <-timeout.C:
				break waitLoop
			case <-ctx.Done():
				break waitLoop
			}
		}
	}

	// Either timed out, canceled, or a higher-priority direct path (LAN/IPv6) succeeded.
	winMu.Lock()
	if !finished {
		finished = true
		winnerIdx = -1
	}
	keep := winnerIdx
	winMu.Unlock()

	if keep >= 0 {
		win := <-winCh
		cleanup(keep)
		if !b.promoteDirectConn(peerID, win.conn, win.remote, win.rtt) {
			_ = win.conn.Close()
		}
		return
	}
	cleanup(-1)
}

// runBirthdayScanner implements the Cone side of Tailscale's Birthday Paradox traversal:
// spray N unique random ephemeral ports per wave toward the Symmetric-Rand peer's IP
// until one probe lands on an open pinhole.
func (b *MagicBind) runBirthdayScanner(ctx context.Context, peerID uint64, peerV4 *net.UDPAddr) {
	b.mu.RLock()
	localID := b.localPeerID
	probesPerWave := b.birthdayScannerProbes
	waves := b.birthdayWaves
	b.mu.RUnlock()

	if localID == 0 || probesPerWave <= 0 || waves <= 0 {
		return
	}

	// Brief head start so the Symmetric-Rand Opener finishes opening its M sockets first.
	if !sleepCtx(ctx, 60*time.Millisecond) {
		return
	}

	used := make(map[uint16]struct{}, probesPerWave*waves)
	for wave := 0; wave < waves; wave++ {
		if b.isPeerDirect(peerID) {
			return
		}
		for i := 0; i < probesPerWave; i++ {
			if ctx.Err() != nil || b.isPeerDirect(peerID) {
				return
			}
			port := randomUnusedEphemeralPort(used)
			dst := &net.UDPAddr{
				IP:   append(net.IP(nil), peerV4.IP...),
				Port: int(port),
			}
			_ = b.mux.SendTo(dst, b.newPunchPing(peerID, localID))
			if i%8 == 7 {
				if !sleepCtx(ctx, 6*time.Millisecond) {
					return
				}
			}
		}
		if wave < waves-1 {
			if !sleepCtx(ctx, 180*time.Millisecond) {
				return
			}
		}
	}
}

// runAntiDiagPunch implements symmetric-to-symmetric traversal based on
// Wei et al. (2008) & Tobe et al. (2010) opposite-direction multi-hole punching
// combined with low-TTL local NAT pre-opening.
//
// Side A (PunchAntiDiagUp) scans peer ports upward:   pB + (base + 1 + k)*ΔB
// Side B (PunchAntiDiagDown) scans peer ports downward: pA + (base + W - m)*ΔA
// Running Round 1 with odd W+1 (handles εA=εB=0 and all even εA-εB) and Round 2
// with even W shifted by +(W+1) (handles all odd εA-εB) guarantees an exact
// bidirectional 4-tuple intersection whenever εA + εB < W.
func (b *MagicBind) runAntiDiagPunch(
	ctx context.Context,
	peerID uint64,
	peerV4 *net.UDPAddr,
	strategy protocol.PunchStrategy,
	localStride, peerStride int,
) {
	b.mu.RLock()
	localID := b.localPeerID
	baseWindow := b.antiDiagWindow
	preOpenTTL := b.antiDiagPreOpenTTL
	b.mu.RUnlock()

	if localID == 0 {
		return
	}
	if localStride == 0 {
		localStride = 1
	}
	if peerStride == 0 {
		peerStride = 1
	}
	evenW := baseWindow
	if evenW < 4 {
		evenW = 4
	}
	if evenW%2 != 0 {
		evenW--
	}
	oddW := evenW + 1

	// Round 1: odd window (matches immediately when εA - εB is even, including zero jitter).
	b.runAntiDiagRound(ctx, peerID, localID, peerV4, strategy, peerStride, 0, oddW, preOpenTTL)
	if ctx.Err() != nil || b.isPeerDirect(peerID) {
		return
	}

	if !sleepCtx(ctx, 220*time.Millisecond) || b.isPeerDirect(peerID) {
		return
	}

	// Round 2: even window shifted by +oddW (matches whenever εA - εB is odd).
	b.runAntiDiagRound(ctx, peerID, localID, peerV4, strategy, peerStride, oddW, evenW, preOpenTTL)
}

func (b *MagicBind) runAntiDiagRound(
	ctx context.Context,
	peerID, localID uint64,
	peerV4 *net.UDPAddr,
	strategy protocol.PunchStrategy,
	peerStride, baseShift, window, preOpenTTL int,
) {
	basePort := uint16(peerV4.Port)
	targets := make([]*net.UDPAddr, window)
	for i := 0; i < window; i++ {
		var step int
		if strategy == protocol.PunchAntiDiagUp {
			step = baseShift + 1 + i
		} else {
			step = baseShift + window - i
		}
		targets[i] = &net.UDPAddr{
			IP:   append(net.IP(nil), peerV4.IP...),
			Port: int(ShiftPort(basePort, step*peerStride)),
		}
	}

	// Pass 1 (best-effort short TTL): pre-open local Symmetric NAT mappings without
	// prematurely hitting the remote firewall/NAT.
	if preOpenTTL > 0 {
		for i, dst := range targets {
			if ctx.Err() != nil || b.isPeerDirect(peerID) {
				return
			}
			_ = b.mux.SendToWithV4TTL(dst, b.newPunchPing(peerID, localID), preOpenTTL)
			if i%8 == 7 {
				if !sleepCtx(ctx, 2*time.Millisecond) {
					return
				}
			}
		}
		if !sleepCtx(ctx, 35*time.Millisecond) || b.isPeerDirect(peerID) {
			return
		}
	}

	// Pass 2 (normal TTL): reuse the exact same 4-tuple mappings to complete
	// bidirectional hole punching across the intersecting port pair.
	for i, dst := range targets {
		if ctx.Err() != nil || b.isPeerDirect(peerID) {
			return
		}
		_ = b.mux.SendTo(dst, b.newPunchPing(peerID, localID))
		if i%8 == 7 {
			if !sleepCtx(ctx, 2*time.Millisecond) {
				return
			}
		}
	}
}

func (b *MagicBind) getLocalPeerID() uint64 {
	b.mu.RLock()
	id := b.localPeerID
	b.mu.RUnlock()
	return id
}

func randomUnusedEphemeralPort(used map[uint16]struct{}) uint16 {
	var buf [2]byte
	for tries := 0; tries < 32; tries++ {
		_, _ = rand.Read(buf[:])
		p := uint16(ephemeralPortMin + int(binary.BigEndian.Uint16(buf[:]))%ephemeralPortSpan)
		if _, exists := used[p]; !exists {
			used[p] = struct{}{}
			return p
		}
	}
	// Linear fallback if map is very dense.
	for p := uint16(ephemeralPortMin); p < 65535; p++ {
		if _, exists := used[p]; !exists {
			used[p] = struct{}{}
			return p
		}
	}
	return ephemeralPortMin
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func cloneUDPAddr(a *net.UDPAddr) *net.UDPAddr {
	if a == nil {
		return nil
	}
	cp := *a
	if a.IP != nil {
		cp.IP = append(net.IP(nil), a.IP...)
	}
	return &cp
}
