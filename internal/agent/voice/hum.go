package voice

import "math"

const (
	// humBlockSamples is 100 ms at 48 kHz (5 x 20 ms voice frames).
	// A 100 ms Hann-windowed Goertzel block gives exact integer-cycle bins for
	// 50/60 Hz and all their harmonics while keeping ±25 Hz neighbor sidelobes < -40 dB.
	humBlockSamples = 4800
	humHarmonics    = 4
	humNumFreqs     = 16 // 4x 50Hz + 4x 50Hz ref + 4x 60Hz + 4x 60Hz ref

	humMinAmpSq       = 4e-7 // ~ -64 dBFS minimum hum line amplitude^2
	humTonalityThresh = 9.0  // ~ 9.5 dB sharp narrowband peak over ±25 Hz neighbors
	humHarmSubThresh  = 6.0  // ~ 7.8 dB threshold for upper harmonics once fundamental locks
	humHoldBlocks     = 40   // 4.0 s hold once a hum line is confirmed
)

var (
	// Analysis frequency layout:
	//   [0..3]:   50, 100, 150, 200 Hz (50 Hz mains harmonics)
	//   [4..7]:   75, 125, 175, 225 Hz (50 Hz neighbor references)
	//   [8..11]:  60, 120, 180, 240 Hz (60 Hz mains harmonics)
	//   [12..15]: 85, 145, 205, 265 Hz (60 Hz neighbor references)
	humFreqHz = [humNumFreqs]float64{
		50, 100, 150, 200,
		75, 125, 175, 225,
		60, 120, 180, 240,
		85, 145, 205, 265,
	}
	humHarmonicQ = [humHarmonics]float64{10.0, 18.0, 22.0, 25.0}

	humHannWin      [humBlockSamples]float64
	humGoertzelCoef [humNumFreqs]float64
	humNotch50Coef  [humHarmonics]biquadNotchCoef
	humNotch60Coef  [humHarmonics]biquadNotchCoef
)

type biquadNotchCoef struct {
	b0, b1, b2 float64
	a1, a2     float64
}

func makeBiquadNotch(freqHz, q float64) biquadNotchCoef {
	w0 := 2.0 * math.Pi * freqHz / float64(SampleRate)
	cosW0 := math.Cos(w0)
	alpha := math.Sin(w0) / (2.0 * q)
	invA0 := 1.0 / (1.0 + alpha)
	return biquadNotchCoef{
		b0: 1.0 * invA0,
		b1: (-2.0 * cosW0) * invA0,
		b2: 1.0 * invA0,
		a1: (-2.0 * cosW0) * invA0,
		a2: (1.0 - alpha) * invA0,
	}
}

func init() {
	for n := 0; n < humBlockSamples; n++ {
		humHannWin[n] = 0.5 * (1.0 - math.Cos(2.0*math.Pi*float64(n)/float64(humBlockSamples)))
	}
	for i, f := range humFreqHz {
		humGoertzelCoef[i] = 2.0 * math.Cos(2.0*math.Pi*f/float64(SampleRate))
	}
	for h := 0; h < humHarmonics; h++ {
		humNotch50Coef[h] = makeBiquadNotch(humFreqHz[h], humHarmonicQ[h])
		humNotch60Coef[h] = makeBiquadNotch(humFreqHz[8+h], humHarmonicQ[h])
	}
}

type biquadState struct {
	x1, x2 float64
	y1, y2 float64
}

func (s *biquadState) process(x float64, c biquadNotchCoef) float64 {
	y := c.b0*x + c.b1*s.x1 + c.b2*s.x2 - c.a1*s.y1 - c.a2*s.y2
	s.x2 = s.x1
	s.x1 = x
	s.y2 = s.y1
	s.y1 = y
	return y
}

func (s *biquadState) reset() {
	s.x1, s.x2, s.y1, s.y2 = 0, 0, 0, 0
}

// adaptiveHumNotch detects persistent narrowband 50 Hz or 60 Hz AC mains hum
// (plus its 2nd, 3rd, and 4th harmonics) on the pre-notch microphone stream
// and smoothly engages surgical high-Q biquad notches only for detected lines.
// Clean microphones stay at exact unity bypass (depth = 0).
type adaptiveHumNotch struct {
	// Incremental Hann-windowed Goertzel state (updated on pre-notch input).
	blockIdx int
	s1       [humNumFreqs]float64
	s2       [humNumFreqs]float64

	// Per-harmonic persistence tracking for both 50 Hz and 60 Hz grids.
	activeGrid   int // 0 = none, 50 = 50 Hz family, 60 = 60 Hz family
	harmStreak50 [humHarmonics]int
	harmStreak60 [humHarmonics]int
	holdBlocks   [humHarmonics]int

	// Cascaded notch states and smooth per-sample dry/wet blend depths.
	stages      [humHarmonics]biquadState
	depth       [humHarmonics]float64
	targetDepth [humHarmonics]float64
}

func newAdaptiveHumNotch() *adaptiveHumNotch {
	return &adaptiveHumNotch{}
}

// Process applies adaptive 50/60 Hz harmonic hum removal in place on a 48 kHz slice.
func (h *adaptiveHumNotch) Process(samples []float64) {
	if len(samples) == 0 {
		return
	}

	var coefs *[humHarmonics]biquadNotchCoef
	if h.activeGrid == 50 {
		coefs = &humNotch50Coef
	} else if h.activeGrid == 60 {
		coefs = &humNotch60Coef
	}

	const depthStep = 0.002 // ~10 ms smooth ramp at 48 kHz (zero switching click)

	for i, x := range samples {
		// 1. Feed pre-notch sample into incremental Hann-windowed Goertzel bank.
		w := humHannWin[h.blockIdx]
		wx := w * x
		for f := 0; f < humNumFreqs; f++ {
			s0 := wx + humGoertzelCoef[f]*h.s1[f] - h.s2[f]
			h.s2[f] = h.s1[f]
			h.s1[f] = s0
		}
		h.blockIdx++
		if h.blockIdx >= humBlockSamples {
			h.evaluateBlock()
			if h.activeGrid == 50 {
				coefs = &humNotch50Coef
			} else if h.activeGrid == 60 {
				coefs = &humNotch60Coef
			} else {
				coefs = nil
			}
		}

		// 2. Apply active cascaded high-Q notches with smooth dry/wet blending.
		if coefs == nil {
			continue
		}
		y := x
		for k := 0; k < humHarmonics; k++ {
			d := h.depth[k]
			td := h.targetDepth[k]
			if d != td {
				d += (td - d) * depthStep
				if math.Abs(td-d) < 1e-4 {
					d = td
				}
				h.depth[k] = d
			}
			// Keep biquad state warm whenever a grid is locked so ramping depth never clicks.
			notched := h.stages[k].process(y, coefs[k])
			if d > 0 {
				y = y*(1.0-d) + notched*d
			}
		}
		samples[i] = y
	}
}

func (h *adaptiveHumNotch) evaluateBlock() {
	// Normalized squared amplitude for Hann window of length 4800:
	// coherent gain = N / 4 = 1200 -> scale = 1 / 1200^2.
	const invScale = 1.0 / (1200.0 * 1200.0)

	var ampSq [humNumFreqs]float64
	for f := 0; f < humNumFreqs; f++ {
		s1 := h.s1[f]
		s2 := h.s2[f]
		p := s1*s1 + s2*s2 - humGoertzelCoef[f]*s1*s2
		if p < 0 {
			p = 0
		}
		ampSq[f] = p * invScale
		h.s1[f] = 0
		h.s2[f] = 0
	}
	h.blockIdx = 0

	score50, ton50, amp50 := scoreHumFamily(ampSq[0:4], ampSq[4:8])
	score60, ton60, amp60 := scoreHumFamily(ampSq[8:12], ampSq[12:16])

	updateHarmStreaks := func(streaks *[humHarmonics]int, ton, amp [humHarmonics]float64, favored bool) (lockedCount int, lockScore float64) {
		fundActive := favored && ton[0] >= humTonalityThresh && amp[0] >= humMinAmpSq
		for k := 0; k < humHarmonics; k++ {
			thresh := humTonalityThresh
			if k > 0 && (fundActive || streaks[0] >= 2) {
				thresh = humHarmSubThresh
			}
			if favored && ton[k] >= thresh && amp[k] >= humMinAmpSq {
				if streaks[k] < 6 {
					streaks[k]++
				}
			} else if streaks[k] > 0 {
				streaks[k]--
			}
			need := 3
			if k == 0 {
				need = 2
			}
			if streaks[k] >= need {
				lockedCount++
				w := 1.0
				if k == 0 {
					w = 1.6
				}
				lockScore += w * float64(streaks[k])
			}
		}
		return lockedCount, lockScore
	}

	fav50 := score50 > 0 && score50 >= score60*1.25
	fav60 := score60 > 0 && score60 >= score50*1.25
	locked50, lockScore50 := updateHarmStreaks(&h.harmStreak50, ton50, amp50, fav50)
	locked60, lockScore60 := updateHarmStreaks(&h.harmStreak60, ton60, amp60, fav60)

	if h.activeGrid == 0 {
		if locked50 > 0 && lockScore50 >= lockScore60 {
			h.switchGrid(50)
		} else if locked60 > 0 && lockScore60 > lockScore50 {
			h.switchGrid(60)
		}
	} else if h.activeGrid == 50 && locked60 > 0 && locked50 == 0 && lockScore60 >= 4.0 {
		h.switchGrid(60)
	} else if h.activeGrid == 60 && locked50 > 0 && locked60 == 0 && lockScore50 >= 4.0 {
		h.switchGrid(50)
	}

	if h.activeGrid == 0 {
		return
	}

	var streaks *[humHarmonics]int
	if h.activeGrid == 50 {
		streaks = &h.harmStreak50
	} else {
		streaks = &h.harmStreak60
	}

	anyActive := false
	for k := 0; k < humHarmonics; k++ {
		need := 3
		if k == 0 {
			need = 2
		}
		if streaks[k] >= need {
			h.targetDepth[k] = 1.0
			h.holdBlocks[k] = humHoldBlocks
		} else if h.holdBlocks[k] > 0 {
			h.holdBlocks[k]--
			if h.holdBlocks[k] == 0 {
				h.targetDepth[k] = 0
			}
		} else {
			h.targetDepth[k] = 0
		}
		if h.holdBlocks[k] > 0 || h.targetDepth[k] > 0 || h.depth[k] > 0.01 {
			anyActive = true
		}
	}

	if !anyActive {
		h.activeGrid = 0
	}
}

func (h *adaptiveHumNotch) switchGrid(grid int) {
	if h.activeGrid == grid {
		return
	}
	h.activeGrid = grid
	for k := 0; k < humHarmonics; k++ {
		h.stages[k].reset()
		h.depth[k] = 0
		h.targetDepth[k] = 0
		h.holdBlocks[k] = 0
	}
}

func scoreHumFamily(harm, ref []float64) (score float64, tonality [humHarmonics]float64, amp [humHarmonics]float64) {
	for k := 0; k < humHarmonics; k++ {
		amp[k] = harm[k]
		var neighbor float64
		if k == 0 {
			neighbor = ref[0]
		} else {
			neighbor = 0.5 * (ref[k-1] + ref[k])
		}
		t := harm[k] / (neighbor + 1e-12)
		tonality[k] = t
		if harm[k] >= humMinAmpSq && t >= humTonalityThresh {
			w := 1.0
			if k == 0 {
				w = 1.6 // Stronger preference for fundamental 50/60 Hz line
			}
			score += w * math.Log10(t)
		}
	}
	return score, tonality, amp
}
