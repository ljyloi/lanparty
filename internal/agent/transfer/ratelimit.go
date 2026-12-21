package transfer

import (
	"context"
	"io"
	"sync"
	"time"

	"github.com/ljyloi/lanparty/internal/agent/netstack"
)

const (
	defaultPacingSlice = 32 * 1024 // 32 KiB per WaitN chunk for smooth pacing
)

// RateLimiter is a thread-safe dynamic token bucket supporting runtime speed updates,
// unlimited mode (<= 0 bytes/sec), and context-aware WaitN.
type RateLimiter struct {
	mu          sync.Mutex
	bytesPerSec int64
	burst       float64
	tokens      float64
	last        time.Time
	notifyCh    chan struct{}
}

// NewRateLimiter creates a RateLimiter with the given bytes/sec limit (<= 0 means unlimited).
func NewRateLimiter(bytesPerSec int64) *RateLimiter {
	rl := &RateLimiter{
		last:     time.Now(),
		notifyCh: make(chan struct{}),
	}
	rl.SetLimit(bytesPerSec)
	return rl
}

// SetLimit dynamically updates the rate limit in bytes/sec (<= 0 disables limiting).
// Any blocked WaitN calls are woken immediately so speed increases take effect at once.
func (r *RateLimiter) SetLimit(bytesPerSec int64) {
	if r == nil {
		return
	}
	r.mu.Lock()
	if bytesPerSec < 0 {
		bytesPerSec = 0
	}
	r.bytesPerSec = bytesPerSec
	if bytesPerSec > 0 {
		burst := float64(bytesPerSec) / 4.0
		if burst < float64(defaultPacingSlice) {
			burst = float64(defaultPacingSlice)
		}
		if burst > float64(bytesPerSec) {
			burst = float64(bytesPerSec)
		}
		if burst > 1<<20 {
			burst = 1 << 20
		}
		r.burst = burst
		if r.tokens > r.burst {
			r.tokens = r.burst
		}
	} else {
		r.burst = 0
		r.tokens = 0
	}
	r.last = time.Now()
	close(r.notifyCh)
	r.notifyCh = make(chan struct{})
	r.mu.Unlock()
}

// Limit returns the current rate limit in bytes/sec (0 means unlimited).
func (r *RateLimiter) Limit() int64 {
	if r == nil {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.bytesPerSec
}

// WaitN blocks until n bytes of capacity are available or ctx is canceled.
func (r *RateLimiter) WaitN(ctx context.Context, n int) error {
	if n <= 0 {
		return ctx.Err()
	}
	if r == nil {
		return ctx.Err()
	}

	remaining := float64(n)
	for remaining > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}

		r.mu.Lock()
		bps := r.bytesPerSec
		if bps <= 0 {
			r.mu.Unlock()
			return nil
		}

		now := time.Now()
		elapsed := now.Sub(r.last).Seconds()
		if elapsed > 0 {
			r.tokens += elapsed * float64(bps)
			if r.tokens > r.burst {
				r.tokens = r.burst
			}
			r.last = now
		}

		need := remaining
		if need > r.burst {
			need = r.burst
		}

		if r.tokens >= need {
			r.tokens -= need
			remaining -= need
			r.mu.Unlock()
			continue
		}

		deficit := need - r.tokens
		// Consume whatever tokens are already available so partial progress is preserved.
		if r.tokens > 0 {
			remaining -= r.tokens
			deficit = need - r.tokens
			r.tokens = 0
			if remaining < deficit {
				deficit = remaining
			}
		}

		waitDur := time.Duration((deficit / float64(bps)) * float64(time.Second))
		if waitDur < time.Millisecond {
			waitDur = time.Millisecond
		}
		notify := r.notifyCh
		r.mu.Unlock()

		timer := time.NewTimer(waitDur)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-notify:
			timer.Stop()
		case <-timer.C:
		}
	}
	return nil
}

// WrapReader returns an io.Reader paced by r and bounded by ctx.
func (r *RateLimiter) WrapReader(ctx context.Context, src io.Reader) io.Reader {
	if r == nil {
		return src
	}
	return &limitedReader{ctx: ctx, r: src, limiter: r}
}

// WrapWriter returns an io.Writer paced by r and bounded by ctx.
func (r *RateLimiter) WrapWriter(ctx context.Context, dst io.Writer) io.Writer {
	if r == nil {
		return dst
	}
	return &limitedWriter{ctx: ctx, w: dst, limiter: r}
}

type limitedReader struct {
	ctx     context.Context
	r       io.Reader
	limiter *RateLimiter
}

func (l *limitedReader) Read(p []byte) (int, error) {
	if len(p) > defaultPacingSlice {
		p = p[:defaultPacingSlice]
	}
	n, err := l.r.Read(p)
	if n > 0 {
		if werr := l.limiter.WaitN(l.ctx, n); werr != nil {
			return n, werr
		}
	}
	return n, err
}

type limitedWriter struct {
	ctx     context.Context
	w       io.Writer
	limiter *RateLimiter
}

func (l *limitedWriter) Write(p []byte) (int, error) {
	written := 0
	for written < len(p) {
		end := written + defaultPacingSlice
		if end > len(p) {
			end = len(p)
		}
		chunk := p[written:end]
		if err := l.limiter.WaitN(l.ctx, len(chunk)); err != nil {
			return written, err
		}
		n, err := l.w.Write(chunk)
		written += n
		if err != nil {
			return written, err
		}
	}
	return written, nil
}

// RouteKind classifies the effective transport path for a file transfer.
type RouteKind string

const (
	RouteLAN            RouteKind = "lan"
	RouteDirectP2P      RouteKind = "p2p_direct"
	RouteShortcutDirect RouteKind = "shortcut_direct"
	RouteHostForward    RouteKind = "host_forward"
	RouteVPSRelay       RouteKind = "vps_relay"
)

// PathPolicy describes default transfer speed limits, concurrency, and Chinese UI badges
// for a given transport route and GameProtect setting.
type PathPolicy struct {
	Route              RouteKind `json:"route"`
	Badge              string    `json:"badge"`
	BadgeIcon          string    `json:"badge_icon"`
	FullBadge          string    `json:"full_badge"`
	DefaultBytesPerSec int64     `json:"default_bytes_per_sec"` // 0 = unlimited
	Concurrency        int       `json:"concurrency"`
	RequireConfirm     bool      `json:"require_confirm"`
	Warning            string    `json:"warning,omitempty"`
}

// PolicyForRoute returns the recommended PathPolicy for route and gameProtect.
func PolicyForRoute(route RouteKind, gameProtect bool) PathPolicy {
	switch route {
	case RouteLAN:
		return PathPolicy{
			Route:              RouteLAN,
			Badge:              "LAN 直连",
			BadgeIcon:          "🟢",
			FullBadge:          "🟢 LAN 直连",
			DefaultBytesPerSec: 0,
			Concurrency:        6,
		}
	case RouteDirectP2P:
		var limit int64
		if gameProtect {
			limit = 8 << 20 // 8 MB/s
		}
		return PathPolicy{
			Route:              RouteDirectP2P,
			Badge:              "P2P 直连",
			BadgeIcon:          "🟢",
			FullBadge:          "🟢 P2P 直连",
			DefaultBytesPerSec: limit,
			Concurrency:        4,
		}
	case RouteShortcutDirect:
		var limit int64
		if gameProtect {
			limit = 8 << 20 // 8 MB/s
		}
		return PathPolicy{
			Route:              RouteShortcutDirect,
			Badge:              "临时直连",
			BadgeIcon:          "🟢",
			FullBadge:          "🟢 临时直连",
			DefaultBytesPerSec: limit,
			Concurrency:        4,
		}
	case RouteVPSRelay:
		return PathPolicy{
			Route:              RouteVPSRelay,
			Badge:              "经 VPS 中继",
			BadgeIcon:          "🟠",
			FullBadge:          "🟠 经 VPS 中继",
			DefaultBytesPerSec: 1 << 20, // 1 MB/s
			Concurrency:        1,
			RequireConfirm:     true,
			Warning:            "当前经 VPS 隧道中继，已默认限速 1 MB/s",
		}
	default:
		return PathPolicy{
			Route:              RouteHostForward,
			Badge:              "经房主转发",
			BadgeIcon:          "🟡",
			FullBadge:          "🟡 经房主转发",
			DefaultBytesPerSec: 4 << 20, // 4 MB/s
			Concurrency:        2,
			Warning:            "对方无法直连，正由房主转发，已限速防卡顿",
		}
	}
}

// RouteFromPathKind maps a MagicBind PathKind and routing context into a transfer RouteKind.
func RouteFromPathKind(kind netstack.PathKind, isShortcut bool, viaHostForward bool) RouteKind {
	if kind == netstack.PathRelay {
		return RouteVPSRelay
	}
	if viaHostForward {
		return RouteHostForward
	}
	if isShortcut && kind.IsDirect() {
		return RouteShortcutDirect
	}
	switch kind {
	case netstack.PathLAN:
		return RouteLAN
	case netstack.PathIPv6Direct, netstack.PathIPv4Direct:
		return RouteDirectP2P
	default:
		return RouteDirectP2P
	}
}
