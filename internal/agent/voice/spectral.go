package voice

import "math"

const (
	stftHop     = 480  // 10 ms @ 48 kHz (2 hops per 20 ms voice frame)
	stftWinLen  = 960  // 20 ms analysis/synthesis window (50% overlap -> exact COLA)
	stftFFTSize = 1024 // Next power of 2 for radix-2 FFT (46.875 Hz/bin @ 48 kHz)
	stftBins    = stftFFTSize/2 + 1

	numBarkBands = 24
	minTrackHops = 60 // 600 ms block for dual-window MCRA minimum statistics (~0.6-1.2 s lookback)
)

// barkBandEdges defines 24 perceptually-spaced Bark/ERB subbands spanning bins [2..512]
// (~94 Hz to 24 kHz at 48 kHz / 1024-pt FFT). Bins 0..1 (<94 Hz) carry DC/rumble.
var barkBandEdges = [numBarkBands + 1]int{
	2, 4, 6, 8, 10, 13, 16, 20, 24, 29, 35, 42,
	50, 60, 72, 86, 104, 126, 154, 188, 232, 290, 380, 450, 513,
}

// Speech-band subband indices (~140 Hz - 3400 Hz, bins 3..72).
const (
	speechBandFirst = 1  // ~187 Hz..281 Hz
	speechBandLast  = 13 // up to ~3375 Hz
	clickBandFirst  = 15 // ~4031 Hz+
	clickBandLast   = 21 // up to ~13594 Hz
)

var (
	stftSqrtHann  [stftWinLen]float64
	stftBitRev    [stftFFTSize]int
	stftCosTable  [stftFFTSize / 2]float64
	stftSinTable  [stftFFTSize / 2]float64
	barkCenterBin [numBarkBands]float64
)

func init() {
	// Square-root periodic Hann window of length 960:
	//   w[k]^2 + w[k+480]^2 == 1.0 identically for all k in [0, 480) -> exact COLA.
	for k := 0; k < stftWinLen; k++ {
		h := 0.5 * (1.0 - math.Cos(2.0*math.Pi*float64(k)/float64(stftWinLen)))
		stftSqrtHann[k] = math.Sqrt(h)
	}
	// Precompute radix-2 bit-reversal and twiddle factors for 1024-point FFT.
	const bits = 10
	for i := 0; i < stftFFTSize; i++ {
		r := 0
		x := i
		for b := 0; b < bits; b++ {
			r = (r << 1) | (x & 1)
			x >>= 1
		}
		stftBitRev[i] = r
	}
	for k := 0; k < stftFFTSize/2; k++ {
		ang := -2.0 * math.Pi * float64(k) / float64(stftFFTSize)
		stftCosTable[k] = math.Cos(ang)
		stftSinTable[k] = math.Sin(ang)
	}
	for b := 0; b < numBarkBands; b++ {
		barkCenterBin[b] = 0.5 * float64(barkBandEdges[b]+barkBandEdges[b+1]-1)
	}
}

// spectralProfile tunes spectral suppression strength for a given DenoiseMode.
type spectralProfile struct {
	enabled      bool
	gMin         float64 // Minimum spectral floor gain
	overSub      float64 // Noise PSD oversubtraction factor
	alphaDD      float64 // Decision-Directed smoothing factor (prevents musical noise)
	clickAtten   float64 // High-frequency gain multiplier on impulsive keyboard/mouse clicks
	rumbleGain   float64 // Gain for DC/sub-80 Hz bins (0..1)
	maxNoiseInit float64 // Cap on initial noise PSD during warmup so early speech isn't learned as noise
}

func profileForMode(mode string, externalActive bool) spectralProfile {
	kind := ExternalDenoiseNone
	if externalActive {
		kind = ExternalDenoiseRNNoise
	}
	return profileForModeKind(mode, kind)
}

func profileForModeKind(mode string, externalKind string) spectralProfile {
	switch mode {
	case DenoiseModeOff:
		return spectralProfile{enabled: false}
	case DenoiseModeAI:
		switch externalKind {
		case ExternalDenoiseDFN3:
			// Desktop DeepFilterNet3 48 kHz two-stage neural suppression + Pause Gate already
			// performs fullband noise reduction; bypass Go STFT completely to avoid double-suppression
			// artifacts and eliminate the extra 10 ms STFT overlap-add latency.
			return spectralProfile{enabled: false}
		case ExternalDenoiseRNNoise:
			// Desktop RNNoise WASM already cleaned the audio stream in AudioWorklet.
			// Avoid double-suppression artifacts: apply only gentle sub-80Hz rumble removal
			// and ultra-light residual floor polish (never aggressively subtracting voice).
			return spectralProfile{
				enabled:      true,
				gMin:         0.35,
				overSub:      1.05,
				alphaDD:      0.95,
				clickAtten:   0.85,
				rumbleGain:   0.10,
				maxNoiseInit: 2e-5,
			}
		}
		// Fallback when frontend neural WASM is unavailable (Android, CLI, older WebView):
		// engage strong pure-Go STFT MMSE-LSA spectral suppression.
		return spectralProfile{
			enabled:      true,
			gMin:         0.025,
			overSub:      1.65,
			alphaDD:      0.96,
			clickAtten:   0.18,
			rumbleGain:   0.04,
			maxNoiseInit: 2e-4,
		}
	case DenoiseModeStrong:
		return spectralProfile{
			enabled:      true,
			gMin:         0.025,
			overSub:      1.65,
			alphaDD:      0.96,
			clickAtten:   0.18,
			rumbleGain:   0.04,
			maxNoiseInit: 2e-4,
		}
	default: // DenoiseModeStandard
		return spectralProfile{
			enabled:      true,
			gMin:         0.08,
			overSub:      1.25,
			alphaDD:      0.96,
			clickAtten:   0.35,
			rumbleGain:   0.06,
			maxNoiseInit: 2e-4,
		}
	}
}

// hopMetrics summarizes cleaned speech-band activity for one 10 ms STFT hop.
type hopMetrics struct {
	inRMS         float64
	postRMS       float64
	speechBandRMS float64
	speechBandSNR float64
	isClick       bool
}

// spectralDenoiser implements a pure-Go 48 kHz 24-Bark STFT noise suppressor using:
//   - 960-sample sqrt-Hann window / 480-sample (10 ms) hop / 1024-pt radix-2 FFT (exact COLA)
//   - Dual-window MCRA-2 per-band noise PSD tracking (freezes during speech)
//   - Ephraim-Malah Decision-Directed MMSE-LSA log-spectral gain (eliminates musical noise)
//   - Impulsive broadband transient (keyboard/mouse click) detector & suppressor
type spectralDenoiser struct {
	// Overlap-add rolling buffers (single hop = 480 samples).
	inPrev   [stftHop]float64
	olaTail  [stftHop]float64
	fftRe    [stftFFTSize]float64
	fftIm    [stftFFTSize]float64
	binGains [stftBins]float64

	// Per-Bark-band MCRA-2 noise PSD & Decision-Directed state.
	bandInit   bool
	hopCount   int
	blockHops  int
	smoothPSD  [numBarkBands]float64
	minCur     [numBarkBands]float64
	minPrev    [numBarkBands]float64
	noisePSD   [numBarkBands]float64
	speechProb [numBarkBands]float64
	prevGain   [numBarkBands]float64
	prevGamma  [numBarkBands]float64

	// High-frequency click envelope tracker.
	hfSmooth float64
}

func newSpectralDenoiser() *spectralDenoiser {
	sd := &spectralDenoiser{}
	sd.reset()
	return sd
}

// reset clears rolling overlap-add buffers and MCRA-2 noise tracking state so resuming
// Go STFT after a bypass period (e.g., DFN3 fallback or denoise toggle) produces no stale pop.
func (sd *spectralDenoiser) reset() {
	*sd = spectralDenoiser{}
	for b := 0; b < numBarkBands; b++ {
		sd.prevGain[b] = 1.0
		sd.prevGamma[b] = 1.0
	}
}

// processHop runs one 480-sample (10 ms) STFT overlap-add hop in place (writing cleaned output
// into dst, which must have len >= stftHop) and returns cleaned speech-band metrics.
func (sd *spectralDenoiser) processHop(dst, src []float64, prof spectralProfile) hopMetrics {
	// 1. Assemble 960-sample analysis frame [inPrev | src], apply sqrt-Hann, zero-pad to 1024.
	var hopSumSq float64
	for i := 0; i < stftHop; i++ {
		sd.fftRe[i] = sd.inPrev[i] * stftSqrtHann[i]
		sd.fftIm[i] = 0
	}
	for i := 0; i < stftHop; i++ {
		s := src[i]
		hopSumSq += s * s
		sd.inPrev[i] = s
		sd.fftRe[stftHop+i] = s * stftSqrtHann[stftHop+i]
		sd.fftIm[stftHop+i] = 0
	}
	hopRMS := math.Sqrt(hopSumSq / float64(stftHop))
	for i := stftWinLen; i < stftFFTSize; i++ {
		sd.fftRe[i] = 0
		sd.fftIm[i] = 0
	}

	// 2. Forward 1024-point radix-2 FFT.
	fft1024(&sd.fftRe, &sd.fftIm, false)

	// Normalize power by FFT size so PSD matches time-domain variance scale.
	const normScale = 1.0 / (float64(stftFFTSize) * float64(stftWinLen) * 0.5)

	// 3. Compute 24 Bark-band powers.
	var bandPower [numBarkBands]float64
	for b := 0; b < numBarkBands; b++ {
		lo := barkBandEdges[b]
		hi := barkBandEdges[b+1]
		var sum float64
		for k := lo; k < hi; k++ {
			re := sd.fftRe[k]
			im := sd.fftIm[k]
			sum += re*re + im*im
		}
		bandPower[b] = (sum / float64(hi-lo)) * normScale
	}

	// 4. Update MCRA-2 per-band noise floor estimate.
	// Only treat initial hops as ambient noise when hopRMS is below -26 dBFS (0.05) so speaking
	// immediately on frame 0 is never learned as background noise.
	const ambientWarmupMaxRMS = 0.05
	sd.hopCount++
	if !sd.bandInit {
		sd.bandInit = true
		for b := 0; b < numBarkBands; b++ {
			p := bandPower[b]
			initN := 1e-8
			if hopRMS < ambientWarmupMaxRMS {
				initN = p
				if prof.maxNoiseInit > 0 && initN > prof.maxNoiseInit {
					initN = prof.maxNoiseInit
				}
			}
			if initN < 1e-10 {
				initN = 1e-10
			}
			sd.smoothPSD[b] = initN
			sd.minCur[b] = initN
			sd.minPrev[b] = initN
			sd.noisePSD[b] = initN
			sd.speechProb[b] = 0
		}
	} else {
		sd.blockHops++
		rotateBlock := sd.blockHops >= minTrackHops
		if rotateBlock {
			sd.blockHops = 0
		}
		for b := 0; b < numBarkBands; b++ {
			p := bandPower[b]
			sd.smoothPSD[b] = 0.72*sd.smoothPSD[b] + 0.28*p
			s := sd.smoothPSD[b]

			if rotateBlock {
				sd.minPrev[b] = sd.minCur[b]
				sd.minCur[b] = s
			} else if s < sd.minCur[b] {
				sd.minCur[b] = s
			}
			sMin := sd.minCur[b]
			if sd.minPrev[b] < sMin {
				sMin = sd.minPrev[b]
			}
			if sMin < 1e-12 {
				sMin = 1e-12
			}

			// Speech presence indicator per band (higher threshold in high-freq bands).
			delta := 2.0
			if b > speechBandLast {
				delta = 2.6
			}
			ind := 0.0
			if s/sMin > delta || p > sd.noisePSD[b]*2.8 {
				ind = 1.0
			}
			if ind > 0 {
				// Fast attack on speech presence so speech onset immediately freezes noisePSD.
				sd.speechProb[b] = 0.30*sd.speechProb[b] + 0.70*1.0
			} else {
				sd.speechProb[b] = 0.85 * sd.speechProb[b]
			}

			// During initial 100 ms warmup (10 hops), converge stationary noise floor fast
			// as long as the signal is ambient-level (< -26 dBFS).
			if sd.hopCount <= 10 && hopRMS < ambientWarmupMaxRMS {
				cand := p
				if prof.maxNoiseInit > 0 && cand > prof.maxNoiseInit {
					cand = prof.maxNoiseInit
				}
				sd.noisePSD[b] = 0.70*sd.noisePSD[b] + 0.30*cand
			} else if p < sd.noisePSD[b] {
				// Track decreasing noise floor quickly.
				sd.noisePSD[b] = 0.82*sd.noisePSD[b] + 0.18*p
			} else if ind == 0 && sd.speechProb[b] < 0.35 && hopRMS < ambientWarmupMaxRMS {
				// Stationary background noise increase (e.g. fan/AC spinning up): track smoothly
				// without ever letting speech leak into the noise floor.
				target := p
				maxStep := sd.noisePSD[b] * 1.15
				if target > maxStep {
					target = maxStep
				}
				sd.noisePSD[b] = 0.90*sd.noisePSD[b] + 0.10*target
			}
			// Pull floor toward bias-compensated minimum if stuck above true ambient floor.
			biasMin := sMin * 1.45
			if biasMin < sd.noisePSD[b] && sd.speechProb[b] < 0.25 {
				sd.noisePSD[b] = 0.90*sd.noisePSD[b] + 0.10*biasMin
			}
			if sd.noisePSD[b] < 1e-10 {
				sd.noisePSD[b] = 1e-10
			}
		}
	}

	// 5. Detect impulsive broadband keyboard/mouse clicks (sharp high-freq burst with weak voice band).
	var speechRawE, speechNoiseE, hfE float64
	for b := speechBandFirst; b <= speechBandLast; b++ {
		speechRawE += bandPower[b]
		speechNoiseE += sd.noisePSD[b]
	}
	for b := clickBandFirst; b <= clickBandLast; b++ {
		hfE += bandPower[b]
	}
	isClick := false
	if sd.hfSmooth > 0 && hfE > sd.hfSmooth*5.0 && hfE > speechRawE*0.45 && speechRawE < speechNoiseE*6.0 {
		isClick = true
	}
	if sd.hfSmooth == 0 {
		sd.hfSmooth = hfE
	} else if !isClick {
		sd.hfSmooth = 0.88*sd.hfSmooth + 0.12*hfE
	}

	// 6. Compute per-band Ephraim-Malah Decision-Directed MMSE-LSA gains.
	var bandGain [numBarkBands]float64
	if !prof.enabled {
		for b := 0; b < numBarkBands; b++ {
			bandGain[b] = 1.0
		}
	} else {
		for b := 0; b < numBarkBands; b++ {
			noiseEst := math.Max(sd.noisePSD[b]*prof.overSub, 1e-12)
			gamma := clampFloat64(bandPower[b]/noiseEst, 0.01, 1000.0)

			// Decision-Directed a priori SNR (prevents musical noise).
			instSNR := gamma - 1.0
			if instSNR < 0 {
				instSNR = 0
			}
			xi := prof.alphaDD*(sd.prevGain[b]*sd.prevGain[b]*sd.prevGamma[b]) + (1.0-prof.alphaDD)*instSNR
			xi = clampFloat64(xi, 1e-4, 1000.0)

			// MMSE-LSA gain: G = (xi / (1 + xi)) * exp(0.5 * E1(v)), v = (xi / (1 + xi)) * gamma.
			ratio := xi / (1.0 + xi)
			v := ratio * gamma
			g := ratio * math.Exp(0.5*expIntE1(v))
			if isClick && b >= speechBandLast {
				g *= prof.clickAtten
			}
			g = clampFloat64(g, prof.gMin, 1.0)

			bandGain[b] = g
			sd.prevGain[b] = g
			sd.prevGamma[b] = gamma
		}
	}

	// 7. Interpolate smooth per-bin gains and apply to complex spectrum.
	if prof.enabled {
		sd.binGains[0] = prof.rumbleGain
		sd.binGains[1] = prof.rumbleGain
		bIdx := 0
		for k := 2; k < stftBins; k++ {
			fk := float64(k)
			for bIdx+1 < numBarkBands && barkCenterBin[bIdx+1] < fk {
				bIdx++
			}
			var g float64
			if fk <= barkCenterBin[0] {
				g = bandGain[0]
			} else if bIdx+1 >= numBarkBands {
				g = bandGain[numBarkBands-1]
			} else {
				c0 := barkCenterBin[bIdx]
				c1 := barkCenterBin[bIdx+1]
				t := (fk - c0) / math.Max(c1-c0, 1e-6)
				g = bandGain[bIdx] + (bandGain[bIdx+1]-bandGain[bIdx])*t
			}
			sd.binGains[k] = g
		}

		sd.fftRe[0] *= sd.binGains[0]
		sd.fftIm[0] = 0
		for k := 1; k < stftFFTSize/2; k++ {
			g := sd.binGains[k]
			sd.fftRe[k] *= g
			sd.fftIm[k] *= g
			// Maintain exact Hermitian symmetry for real-valued IFFT output.
			mirror := stftFFTSize - k
			sd.fftRe[mirror] = sd.fftRe[k]
			sd.fftIm[mirror] = -sd.fftIm[k]
		}
		sd.fftRe[stftFFTSize/2] *= sd.binGains[stftFFTSize/2]
		sd.fftIm[stftFFTSize/2] = 0
	}

	// Compute post-denoise speech-band RMS & SNR for accurate voice-band VAD.
	var cleanSpeechSum, cleanNoiseSum float64
	for b := speechBandFirst; b <= speechBandLast; b++ {
		g := bandGain[b]
		w := float64(barkBandEdges[b+1] - barkBandEdges[b])
		cleanSpeechSum += bandPower[b] * g * g * w
		cleanNoiseSum += sd.noisePSD[b] * w
	}
	speechBandBins := float64(barkBandEdges[speechBandLast+1] - barkBandEdges[speechBandFirst])
	speechBandRMS := math.Sqrt(math.Max(cleanSpeechSum/speechBandBins, 0) * (speechBandBins / float64(stftBins)) * 2.0)
	speechBandSNR := cleanSpeechSum / math.Max(cleanNoiseSum, 1e-12)

	// 8. Inverse 1024-point FFT, apply synthesis sqrt-Hann, and overlap-add.
	fft1024(&sd.fftRe, &sd.fftIm, true)

	var postSumSq float64
	for i := 0; i < stftHop; i++ {
		y := sd.olaTail[i] + sd.fftRe[i]*stftSqrtHann[i]
		dst[i] = y
		postSumSq += y * y
	}
	for i := 0; i < stftHop; i++ {
		sd.olaTail[i] = sd.fftRe[stftHop+i] * stftSqrtHann[stftHop+i]
	}

	return hopMetrics{
		inRMS:         hopRMS,
		postRMS:       math.Sqrt(postSumSq / float64(stftHop)),
		speechBandRMS: speechBandRMS,
		speechBandSNR: speechBandSNR,
		isClick:       isClick,
	}
}

// fft1024 computes an in-place 1024-point radix-2 Cooley-Tukey FFT (inverse=true divides by N).
func fft1024(re, im *[stftFFTSize]float64, inverse bool) {
	for i := 0; i < stftFFTSize; i++ {
		j := stftBitRev[i]
		if j > i {
			re[i], re[j] = re[j], re[i]
			im[i], im[j] = im[j], im[i]
		}
	}

	for size := 2; size <= stftFFTSize; size <<= 1 {
		half := size >> 1
		step := stftFFTSize / size
		for start := 0; start < stftFFTSize; start += size {
			idx := 0
			for k := 0; k < half; k++ {
				wr := stftCosTable[idx]
				wi := stftSinTable[idx]
				if inverse {
					wi = -wi
				}
				idx += step

				a := start + k
				b := a + half
				tr := wr*re[b] - wi*im[b]
				ti := wr*im[b] + wi*re[b]
				re[b] = re[a] - tr
				im[b] = im[a] - ti
				re[a] += tr
				im[a] += ti
			}
		}
	}

	if inverse {
		const invN = 1.0 / float64(stftFFTSize)
		for i := 0; i < stftFFTSize; i++ {
			re[i] *= invN
			im[i] *= invN
		}
	}
}

// expIntE1 computes the exponential integral E_1(x) = \int_x^\infty (e^{-t}/t) dt for x > 0
// using Abramowitz & Stegun 5.1.53 / 5.1.56 (max relative error < 2e-7).
func expIntE1(x float64) float64 {
	if x <= 1e-6 {
		x = 1e-6
	}
	if x > 40.0 {
		return 0.0
	}
	if x <= 1.0 {
		return -math.Log(x) +
			(-0.57721566 +
				x*(0.99999193+
					x*(-0.24991055+
						x*(0.05519968+
							x*(-0.00976004+x*0.00107857)))))
	}
	num := x*(x*(x*(x+8.5733287401)+18.0590169730)+8.6347608925) + 0.2677737343
	den := x*(x*(x*(x+9.5733223454)+25.6329561486)+21.0996530827) + 3.9584969228
	return (math.Exp(-x) / x) * (num / den)
}
