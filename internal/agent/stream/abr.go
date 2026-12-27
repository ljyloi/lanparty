package stream

import (
	"math"
	"sync"
	"time"
)

const (
	DefaultMinBitrateKbps = 400
	DefaultMaxBitrateKbps = 10000
	DefaultStepDownWindow = 2 * time.Second
	DefaultStepUpWindow   = 15 * time.Second
	DefaultPauseWindow    = 5 * time.Second
)

// ABRTarget is the active encoder target produced by ABRController.
type ABRTarget struct {
	Width       int
	Height      int
	FPS         int
	BitrateKbps int
}

// ChildIsolationState describes per-child slow-viewer isolation decisions.
type ChildIsolationState struct {
	PeerID       uint64
	KeyframeOnly bool
	Paused       bool
	LossPermille uint16
	RTTMs        uint16
}

type childTelemetry struct {
	peerID        uint64
	lossPermille  uint16
	rttMs         uint16
	baselineRTTMs uint16
	lastReportAt  time.Time
	severeSince   time.Time
	keyframeOnly  bool
	paused        bool
}

// ABRConfig tunes the three-layer bitrate adaptation controller.
type ABRConfig struct {
	RequestedWidth   int
	RequestedHeight  int
	RequestedFPS     int
	RequestedBitrate int // kbps
	MinBitrateKbps   int
	MaxBitrateKbps   int
	UploadBudgetMbps int // 0 = unlimited
	StepDownCooldown time.Duration
	StepUpWindow     time.Duration
	SeverePauseDelay time.Duration
}

// ABRController implements the 3-layer bandwidth & bitrate adaptation strategy:
//  1. Static upload budget ceiling: MaxBitratePerLink = floor(UploadBudgetMbps / (K * 1.10)).
//  2. Dynamic AIMD ABR: fast 2s step-down (x0.75) on majority loss >3%, RTT spike >30ms, or
//     local P2 BulkDropped increase; comfort-threshold FPS/res step-down; slow 15s step-up (+15%).
//  3. Single slow-viewer isolation: >10% loss throttles only that viewer to keyframe-only;
//     >25% loss for 5s auto-pauses only that viewer without dragging down healthy viewers.
type ABRController struct {
	mu               sync.Mutex
	reqWidth         int
	reqHeight        int
	reqFPS           int
	minBitrate       int
	maxBitrate       int
	uploadBudgetMbps int
	fanout           int

	stepDownCooldown time.Duration
	stepUpWindow     time.Duration
	severePauseDelay time.Duration

	currentBitrate int
	lastStepDown   time.Time
	cleanSince     time.Time
	lastBulkDrops  uint64

	children map[uint64]*childTelemetry
}

// NewABRController creates an ABRController initialized within the static upload ceiling.
func NewABRController(cfg ABRConfig) *ABRController {
	if cfg.RequestedWidth <= 0 {
		cfg.RequestedWidth = 1280
	}
	if cfg.RequestedHeight <= 0 {
		cfg.RequestedHeight = 720
	}
	if cfg.RequestedFPS <= 0 {
		cfg.RequestedFPS = 30
	}
	if cfg.MinBitrateKbps <= 0 {
		cfg.MinBitrateKbps = DefaultMinBitrateKbps
	}
	if cfg.MaxBitrateKbps <= 0 {
		cfg.MaxBitrateKbps = DefaultMaxBitrateKbps
	}
	if cfg.RequestedBitrate <= 0 {
		cfg.RequestedBitrate = 3000
	}
	if cfg.RequestedBitrate > cfg.MaxBitrateKbps {
		cfg.MaxBitrateKbps = cfg.RequestedBitrate
	}
	if cfg.StepDownCooldown <= 0 {
		cfg.StepDownCooldown = DefaultStepDownWindow
	}
	if cfg.StepUpWindow <= 0 {
		cfg.StepUpWindow = DefaultStepUpWindow
	}
	if cfg.SeverePauseDelay <= 0 {
		cfg.SeverePauseDelay = DefaultPauseWindow
	}

	c := &ABRController{
		reqWidth:         cfg.RequestedWidth,
		reqHeight:        cfg.RequestedHeight,
		reqFPS:           cfg.RequestedFPS,
		minBitrate:       cfg.MinBitrateKbps,
		maxBitrate:       cfg.RequestedBitrate,
		uploadBudgetMbps: cfg.UploadBudgetMbps,
		fanout:           1,
		stepDownCooldown: cfg.StepDownCooldown,
		stepUpWindow:     cfg.StepUpWindow,
		severePauseDelay: cfg.SeverePauseDelay,
		children:         make(map[uint64]*childTelemetry),
	}
	c.currentBitrate = c.ceilingLocked()
	return c
}

// SetInitialBulkDrops seeds the cumulative P2 BulkDropped baseline so starting or restarting a
// stream never triggers a false first-second ABR step-down from historical drops.
func (c *ABRController) SetInitialBulkDrops(initial uint64) {
	c.mu.Lock()
	c.lastBulkDrops = initial
	c.mu.Unlock()
}

// MaxBitratePerLinkKbps computes the Layer-1 upload budget ceiling per downstream link.
func MaxBitratePerLinkKbps(uploadBudgetMbps int, fanout int, minKbps, maxKbps int) int {
	if maxKbps <= 0 {
		maxKbps = DefaultMaxBitrateKbps
	}
	if minKbps <= 0 {
		minKbps = DefaultMinBitrateKbps
	}
	if uploadBudgetMbps <= 0 {
		return maxKbps
	}
	if fanout < 1 {
		fanout = 1
	}
	perLink := int(math.Floor(float64(uploadBudgetMbps*1000) / (float64(fanout) * 1.10)))
	if perLink > maxKbps {
		perLink = maxKbps
	}
	if perLink < minKbps {
		perLink = minKbps
	}
	return perLink
}

func (c *ABRController) ceilingLocked() int {
	return MaxBitratePerLinkKbps(c.uploadBudgetMbps, c.fanout, c.minBitrate, c.maxBitrate)
}

// SetUploadBudgetAndFanout updates Layer-1 constraints immediately (e.g. when K changes 1->2 or user edits budget).
func (c *ABRController) SetUploadBudgetAndFanout(uploadBudgetMbps int, fanout int) ABRTarget {
	c.mu.Lock()
	defer c.mu.Unlock()
	if uploadBudgetMbps >= 0 {
		c.uploadBudgetMbps = uploadBudgetMbps
	}
	if fanout < 1 {
		fanout = 1
	}
	c.fanout = fanout
	ceil := c.ceilingLocked()
	if c.currentBitrate > ceil {
		c.currentBitrate = ceil
	}
	return c.targetLocked()
}

// SyncChildren prunes telemetry for children that are no longer attached.
func (c *ABRController) SyncChildren(activePeerIDs []uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	keep := make(map[uint64]bool, len(activePeerIDs))
	for _, id := range activePeerIDs {
		keep[id] = true
	}
	for id := range c.children {
		if !keep[id] {
			delete(c.children, id)
		}
	}
	fanout := len(activePeerIDs)
	if fanout < 1 {
		fanout = 1
	}
	c.fanout = fanout
	ceil := c.ceilingLocked()
	if c.currentBitrate > ceil {
		c.currentBitrate = ceil
	}
}

// RecordReport ingests a child's periodic ReceiverReport.
func (c *ABRController) RecordReport(rep ReceiverReportPayload, now time.Time) {
	if rep.SenderPeerID == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	ct, ok := c.children[rep.SenderPeerID]
	if !ok {
		ct = &childTelemetry{
			peerID:        rep.SenderPeerID,
			baselineRTTMs: rep.RTTMs,
		}
		c.children[rep.SenderPeerID] = ct
	}
	ct.lossPermille = rep.LossPermille
	ct.rttMs = rep.RTTMs
	ct.lastReportAt = now
	if rep.RTTMs > 0 {
		if ct.baselineRTTMs == 0 || rep.RTTMs < ct.baselineRTTMs {
			ct.baselineRTTMs = rep.RTTMs
		} else {
			// Gentle EWMA upward drift so real route changes eventually establish a new baseline.
			ct.baselineRTTMs = uint16((int(ct.baselineRTTMs)*15 + int(rep.RTTMs)) / 16)
		}
	}
}

// Evaluate runs one ABR decision step given current local P2 BulkDropped count and timestamp.
// Returns the updated encoder target and per-child slow-viewer isolation states.
func (c *ABRController) Evaluate(bulkDropped uint64, now time.Time) (ABRTarget, []ChildIsolationState) {
	c.mu.Lock()
	defer c.mu.Unlock()

	bulkDelta := uint64(0)
	if bulkDropped > c.lastBulkDrops {
		bulkDelta = bulkDropped - c.lastBulkDrops
	}
	c.lastBulkDrops = bulkDropped

	// Gather fresh child reports (within last 6s).
	fresh := make([]*childTelemetry, 0, len(c.children))
	for _, ct := range c.children {
		if now.Sub(ct.lastReportAt) <= 6*time.Second {
			fresh = append(fresh, ct)
		}
	}

	congestedCount := 0
	healthyCount := 0
	for _, ct := range fresh {
		rttRise := int(ct.rttMs) - int(ct.baselineRTTMs)
		if ct.lossPermille > 30 || (ct.baselineRTTMs > 0 && rttRise > 30) {
			congestedCount++
		} else if ct.lossPermille <= 10 {
			healthyCount++
		}
	}

	// Layer 3: Single slow-viewer isolation (only isolate when at least one other viewer is healthy,
	// so genuine broadcaster upload congestion affecting all viewers steps down bitrate instead of
	// isolating/pausing everyone).
	isolations := make([]ChildIsolationState, 0, len(fresh))
	isolatedCount := 0
	for _, ct := range fresh {
		otherHealthy := len(fresh) > 1 && healthyCount > 0
		if ct.lossPermille > 250 && otherHealthy {
			if ct.severeSince.IsZero() {
				ct.severeSince = now
			}
			ct.keyframeOnly = true
			if now.Sub(ct.severeSince) >= c.severePauseDelay {
				ct.paused = true
			}
		} else if !otherHealthy {
			ct.severeSince = time.Time{}
			ct.paused = false
			ct.keyframeOnly = false
		} else {
			ct.severeSince = time.Time{}
			ct.paused = false
			if ct.lossPermille > 100 {
				ct.keyframeOnly = true
			} else if ct.lossPermille < 50 {
				ct.keyframeOnly = false
			}
		}
		if ct.keyframeOnly || ct.paused {
			isolatedCount++
		}
		isolations = append(isolations, ChildIsolationState{
			PeerID:       ct.peerID,
			KeyframeOnly: ct.keyframeOnly,
			Paused:       ct.paused,
			LossPermille: ct.lossPermille,
			RTTMs:        ct.rttMs,
		})
	}

	// Layer 2: Global congestion check (local P2 drops OR majority of non-isolated viewers congested).
	globalCongested := bulkDelta > 0
	if !globalCongested && len(fresh) > 0 {
		nonIsolated := len(fresh) - isolatedCount
		if nonIsolated > 0 {
			nonIsolatedCongested := 0
			for _, ct := range fresh {
				if ct.keyframeOnly || ct.paused {
					continue
				}
				rttRise := int(ct.rttMs) - int(ct.baselineRTTMs)
				if ct.lossPermille > 30 || (ct.baselineRTTMs > 0 && rttRise > 30) {
					nonIsolatedCongested++
				}
			}
			// Majority (>50%) of healthy/non-isolated receivers are congested -> real uploader bottleneck.
			if nonIsolatedCongested*2 > nonIsolated {
				globalCongested = true
			}
		} else if congestedCount*2 > len(fresh) {
			globalCongested = true
		}
	}

	ceil := c.ceilingLocked()
	if globalCongested {
		c.cleanSince = time.Time{}
		if c.lastStepDown.IsZero() || now.Sub(c.lastStepDown) >= c.stepDownCooldown {
			next := int(math.Round(float64(c.currentBitrate) * 0.75))
			if next < c.minBitrate {
				next = c.minBitrate
			}
			c.currentBitrate = next
			c.lastStepDown = now
		}
	} else {
		// Clean network: after continuous StepUpWindow (15s), probe +15% up to ceiling.
		allClean := bulkDelta == 0 && (len(fresh) == 0 || isolatedCount < len(fresh))
		if allClean {
			for _, ct := range fresh {
				if !ct.keyframeOnly && !ct.paused && ct.lossPermille > 10 {
					allClean = false
					break
				}
			}
		}
		if allClean {
			if c.cleanSince.IsZero() {
				c.cleanSince = now
			} else if now.Sub(c.cleanSince) >= c.stepUpWindow {
				if c.currentBitrate < ceil {
					next := int(math.Round(float64(c.currentBitrate) * 1.15))
					if next == c.currentBitrate {
						next += 100
					}
					if next > ceil {
						next = ceil
					}
					c.currentBitrate = next
				}
				c.cleanSince = now
			}
		} else {
			c.cleanSince = time.Time{}
		}
	}

	if c.currentBitrate > ceil {
		c.currentBitrate = ceil
	}
	return c.targetLocked(), isolations
}

// Target returns the current ABR encoder target without advancing state.
func (c *ABRController) Target() ABRTarget {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.targetLocked()
}

// targetLocked maps bitrate to comfort-threshold resolution & FPS so motion stays crisp instead of blocky.
func (c *ABRController) targetLocked() ABRTarget {
	w, h, fps := c.reqWidth, c.reqHeight, c.reqFPS
	br := c.currentBitrate

	switch {
	case br < 800:
		if w > 1280 {
			w, h = 1280, 720
		}
		if fps > 15 {
			fps = 15
		}
	case br < 1800:
		if w > 1280 {
			w, h = 1280, 720
		}
		if fps > 30 {
			fps = 30
		}
	case br < 3000:
		if fps > 30 {
			fps = 30
		}
	}

	return ABRTarget{
		Width:       w,
		Height:      h,
		FPS:         fps,
		BitrateKbps: br,
	}
}
