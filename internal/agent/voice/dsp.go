package voice

import (
	"math"
	"sync"
)

const (
	// VADHangoverFrames keeps speech active for 300 ms (15 x 20 ms frames) after level drops
	// below threshold so word endings are never clipped.
	VADHangoverFrames = 15

	// hpfAlpha is the 1st-order 80 Hz high-pass filter coefficient at 48 kHz:
	// alpha = RC / (RC + dt), RC = 1 / (2*pi*80), dt = 1 / 48000.
	hpfAlpha = 0.989635
)

// CaptureResult holds the processed capture frame and real-time voice activity metrics.
type CaptureResult struct {
	PCM      []int16
	Speaking bool
	Level    float32
}

// CaptureDSP implements a pure-Go 48 kHz voice front-end:
// 80 Hz high-pass / DC blocker -> 48 kHz 24-Bark STFT MMSE-LSA spectral denoiser
// (or light residual polish when desktop RNNoise WASM is active) -> echo reference ducking ->
// post-denoise gentle AGC -> speech-band VAD with 300 ms hangover.
type CaptureDSP struct {
	mu sync.Mutex

	settings              Settings
	externalDenoiseActive bool

	// 80 Hz high-pass / DC-blocking state.
	hpfPrevIn  float64
	hpfPrevOut float64

	// Adaptive 50/60 Hz AC mains hum harmonic notch filter.
	hum *adaptiveHumNotch

	// 48 kHz STFT MMSE-LSA spectral denoiser.
	spectral *spectralDenoiser

	// Fallback broadband noise-floor estimator (used only for non-480-multiple test frames).
	noiseFloor   float64
	noiseInit    bool
	suppressGain float64

	// Post-denoise soft Automatic Gain Control state.
	agcGain float64

	// Lightweight playback reference energy tracker for echo suppression.
	refEnergy float64

	// VAD 300 ms hangover counter.
	hangoverLeft int
}

// NewCaptureDSP initializes a CaptureDSP processor with the provided settings.
func NewCaptureDSP(settings Settings) *CaptureDSP {
	return &CaptureDSP{
		settings:     settings.Normalized(),
		hum:          newAdaptiveHumNotch(),
		spectral:     newSpectralDenoiser(),
		noiseFloor:   0.002,
		suppressGain: 1.0,
		agcGain:      1.0,
	}
}

// Configure updates the DSP settings live without resetting audio filter continuity.
func (d *CaptureDSP) Configure(settings Settings) {
	norm := settings.Normalized()
	d.mu.Lock()
	d.settings = norm
	if norm.LoopbackTest {
		d.refEnergy = 0
	}
	d.mu.Unlock()
}

// SetExternalDenoiseActive informs CaptureDSP whether an upstream neural denoiser
// (such as desktop AudioWorklet RNNoise WASM) is actively cleaning the microphone stream,
// avoiding double-suppression voice artifacts while preserving automatic Go STFT fallback.
func (d *CaptureDSP) SetExternalDenoiseActive(active bool) {
	d.mu.Lock()
	d.externalDenoiseActive = active
	d.mu.Unlock()
}

// FeedPlaybackReference records the energy of the most recent mixed playback frame
// to aid echo suppression when AECEnabled is true.
func (d *CaptureDSP) FeedPlaybackReference(ref48k []int16) {
	if len(ref48k) == 0 {
		return
	}
	var sumSq float64
	for _, s := range ref48k {
		v := float64(s) / 32768.0
		sumSq += v * v
	}
	rms := math.Sqrt(sumSq / float64(len(ref48k)))
	d.mu.Lock()
	// Smooth decay so short acoustic room reverberation (~40-60ms) is covered.
	if rms > d.refEnergy {
		d.refEnergy = 0.6*d.refEnergy + 0.4*rms
	} else {
		d.refEnergy = 0.85*d.refEnergy + 0.15*rms
	}
	d.mu.Unlock()
}

// Process processes one 48 kHz mono capture frame and returns the cleaned PCM,
// speaking gate state, and normalized RMS level in [0, 1].
func (d *CaptureDSP) Process(pcm48k []int16, pttActive bool) CaptureResult {
	n := len(pcm48k)
	if n == 0 {
		return CaptureResult{}
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	cfg := d.settings
	work := make([]float64, n)

	// 1. 80 Hz high-pass / DC-blocking filter (removes mic rumble and breath pops).
	for i, s := range pcm48k {
		x := float64(s) / 32768.0
		y := hpfAlpha * (d.hpfPrevOut + x - d.hpfPrevIn)
		d.hpfPrevIn = x
		d.hpfPrevOut = y
		work[i] = y
	}

	// 1b. Adaptive 50/60 Hz AC mains hum & harmonic notch filter (runs in all active
	//     denoise modes, including alongside external RNNoise WASM to clean residual
	//     100/150/200 Hz ground-loop hum that neural models can mistake for low voice pitch).
	if cfg.DenoiseEnabled && cfg.DenoiseMode != DenoiseModeOff && d.hum != nil {
		d.hum.Process(work)
	}

	var sumSq float64
	for _, y := range work {
		sumSq += y * y
	}
	rawRMS := math.Sqrt(sumSq / float64(n))

	// 2. Frequency-domain 48 kHz STFT MMSE-LSA spectral denoiser (for standard 480-sample hops),
	//    or broadband fallback if an unusual non-480-multiple frame length is supplied.
	prof := profileForMode(cfg.DenoiseMode, d.externalDenoiseActive)
	if !cfg.DenoiseEnabled {
		prof.enabled = false
	}

	cleaned := work
	usedSTFT := false
	var (
		anyHopActive  bool
		lastHopActive bool
		maxSpeechSNR  float64
		frameClick    bool
	)

	if prof.enabled && n >= stftHop && n%stftHop == 0 {
		usedSTFT = true
		cleaned = make([]float64, n)
		numHops := n / stftHop
		frameClick = true
		for h := 0; h < numHops; h++ {
			off := h * stftHop
			m := d.spectral.processHop(cleaned[off:off+stftHop], work[off:off+stftHop], prof)
			if m.speechBandSNR > maxSpeechSNR {
				maxSpeechSNR = m.speechBandSNR
			}
			if !m.isClick {
				frameClick = false
			}
			// A hop is speech-active if its cleaned RMS crosses VADThreshold (after AGC
			// preview or raw) and is not purely an isolated high-frequency click.
			hopLevel := m.postRMS * d.agcGain
			active := !m.isClick && hopLevel >= float64(cfg.VADThreshold) && (m.speechBandSNR >= 1.35 || m.speechBandRMS >= float64(cfg.VADThreshold)*0.55)
			if active {
				anyHopActive = true
			}
			if h == numHops-1 {
				lastHopActive = active
			}
		}
	}

	// Track lightweight broadband floor for echo ducking and non-STFT fallback frames.
	if !d.noiseInit {
		if rawRMS > 0 {
			d.noiseFloor = clampFloat64(rawRMS, 0.0005, 0.04)
		}
		d.noiseInit = true
	} else {
		if rawRMS < d.noiseFloor {
			d.noiseFloor = 0.80*d.noiseFloor + 0.20*rawRMS
		} else if rawRMS < d.noiseFloor*2.2 {
			d.noiseFloor = 0.96*d.noiseFloor + 0.04*rawRMS
		}
		d.noiseFloor = clampFloat64(d.noiseFloor, 0.0005, 0.12)
	}

	targetSuppress := 1.0
	if !usedSTFT && cfg.DenoiseEnabled {
		snr := rawRMS / math.Max(d.noiseFloor, 1e-6)
		const lowSNR = 1.5
		const highSNR = 3.2
		const minGain = 0.06
		switch {
		case snr <= lowSNR:
			targetSuppress = minGain
		case snr >= highSNR:
			targetSuppress = 1.0
		default:
			t := (snr - lowSNR) / (highSNR - lowSNR)
			smooth := t * t * (3.0 - 2.0*t)
			targetSuppress = minGain + (1.0-minGain)*smooth
		}
	}

	// Lightweight playback-reference echo ducking when AEC is enabled and remote speaker is loud
	// while near-end mic signal is below likely echo residual energy.
	// Skipped during LoopbackTest so local self-monitoring never self-ducks.
	if cfg.AECEnabled && !cfg.LoopbackTest && d.refEnergy > 0.03 && rawRMS < d.refEnergy*0.35 {
		echoAtten := clampFloat64(rawRMS/(d.refEnergy*0.35), 0.15, 1.0)
		if echoAtten < targetSuppress {
			targetSuppress = echoAtten
		}
	}

	// Smooth per-frame suppressor gain ramp.
	startSuppress := d.suppressGain
	if targetSuppress > d.suppressGain {
		d.suppressGain = 0.35*d.suppressGain + 0.65*targetSuppress
	} else {
		d.suppressGain = 0.75*d.suppressGain + 0.25*targetSuppress
	}
	endSuppress := d.suppressGain

	// Compute post-denoise RMS before AGC so AGC only amplifies genuinely clean speech
	// (eliminating the noise-pumping defect of pre-denoise AGC).
	var cleanedSumSq float64
	for _, s := range cleaned {
		cleanedSumSq += s * s
	}
	cleanedRMS := math.Sqrt(cleanedSumSq / float64(n))

	// 3. Gentle post-denoise Automatic Gain Control (max 2.4x, only boosts verified speech).
	startAGC := d.agcGain
	if cfg.AGCEnabled {
		const targetSpeechRMS = 0.14
		var speechPresent bool
		if usedSTFT {
			speechPresent = !frameClick && cleanedRMS > float64(cfg.VADThreshold)*0.8 && maxSpeechSNR > 2.0
		} else {
			speechPresent = cleanedRMS > math.Max(d.noiseFloor*2.2, float64(cfg.VADThreshold)*0.8)
		}
		if speechPresent && cleanedRMS > 1e-5 {
			desired := clampFloat64(targetSpeechRMS/cleanedRMS, 0.40, 2.4)
			if desired < d.agcGain {
				// Fast attack to tame sudden shouting.
				d.agcGain = 0.70*d.agcGain + 0.30*desired
			} else {
				// Gentle release to lift quiet voices without pumping ambient noise.
				d.agcGain = 0.92*d.agcGain + 0.08*desired
			}
		} else {
			// Drift back to unity during silence/noise so residual floor is never boosted.
			d.agcGain = 0.95*d.agcGain + 0.05*1.0
		}
	} else {
		d.agcGain = 1.0
	}
	endAGC := d.agcGain

	// 4. Apply smoothly interpolated residual suppressor + AGC gains and soft-limit into int16.
	out := make([]int16, n)
	var postSumSq float64
	invN := 1.0 / float64(n)
	for i, x := range cleaned {
		frac := float64(i) * invN
		g := (startSuppress + (endSuppress-startSuppress)*frac) * (startAGC + (endAGC-startAGC)*frac)
		y := softLimitSample(x * g)
		postSumSq += y * y
		out[i] = floatToInt16(y)
	}
	postRMS := math.Sqrt(postSumSq * invN)
	level := float32(clampFloat64(postRMS, 0, 1))

	// 5. Speaking gate: PTT or speech-band VAD with exact 300 ms (15-frame) hangover.
	var speaking bool
	if cfg.InputMode == "ptt" {
		speaking = pttActive
		d.hangoverLeft = 0
	} else {
		var triggered bool
		if usedSTFT {
			if d.hangoverLeft == 0 {
				// Onset: open immediately if either 10 ms hop contains speech.
				triggered = anyHopActive
			} else {
				// Continuation: require the newest 10 ms hop to still carry speech so the
				// 10 ms overlap-add tail on abrupt silence does not extend hangover by 1 frame.
				triggered = lastHopActive
			}
		} else {
			triggered = level >= cfg.VADThreshold
		}
		if triggered {
			d.hangoverLeft = VADHangoverFrames
			speaking = true
		} else if d.hangoverLeft > 0 {
			d.hangoverLeft--
			speaking = true
		} else {
			speaking = false
		}
	}

	return CaptureResult{
		PCM:      out,
		Speaking: speaking,
		Level:    level,
	}
}

// MixInput represents one peer's decoded audio frame and per-peer mix controls.
type MixInput struct {
	PeerID     uint64
	PCM        []int16
	Gain       float32 // 0.0..2.0
	LocalMuted bool
}

// AudioMixer sums multiple peer PCM streams with independent per-peer gain (0..200%),
// local mute support, and a smooth math.Tanh soft-clipping limiter to prevent harsh clipping.
type AudioMixer struct {
	mu  sync.Mutex
	acc []float64
}

// NewAudioMixer constructs a reusable multi-peer AudioMixer.
func NewAudioMixer() *AudioMixer {
	return &AudioMixer{
		acc: make([]float64, FrameSamples),
	}
}

// Mix sums all active non-muted inputs into a single frameSamples-length int16 PCM slice.
func (m *AudioMixer) Mix(inputs []MixInput, frameSamples int) []int16 {
	if frameSamples <= 0 {
		frameSamples = FrameSamples
	}
	out := make([]int16, frameSamples)
	if len(inputs) == 0 {
		return out
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if cap(m.acc) < frameSamples {
		m.acc = make([]float64, frameSamples)
	} else {
		m.acc = m.acc[:frameSamples]
		for i := range m.acc {
			m.acc[i] = 0
		}
	}

	anyActive := false
	for _, in := range inputs {
		if in.LocalMuted || len(in.PCM) == 0 {
			continue
		}
		gain := float64(in.Gain)
		if gain <= 0 {
			continue
		}
		if gain > 2.0 {
			gain = 2.0
		}
		anyActive = true
		limit := len(in.PCM)
		if limit > frameSamples {
			limit = frameSamples
		}
		scale := gain / 32768.0
		for i := 0; i < limit; i++ {
			m.acc[i] += float64(in.PCM[i]) * scale
		}
	}
	if !anyActive {
		return out
	}

	for i := 0; i < frameSamples; i++ {
		// Smooth tanh soft-clipping limiter keeps multiple 200% speakers strictly in (-1, 1)
		// with zero digital wrap-around or harsh flat-top clipping.
		limited := math.Tanh(m.acc[i])
		out[i] = floatToInt16(limited)
	}
	return out
}

// FrameRMS computes the normalized RMS level in [0, 1] of an int16 PCM frame.
func FrameRMS(pcm []int16) float32 {
	if len(pcm) == 0 {
		return 0
	}
	var sumSq float64
	for _, s := range pcm {
		v := float64(s) / 32768.0
		sumSq += v * v
	}
	return float32(clampFloat64(math.Sqrt(sumSq/float64(len(pcm))), 0, 1))
}

func softLimitSample(x float64) float64 {
	// Keep normal levels linear up to 0.75, then smoothly saturate via tanh into (-1, 1).
	const knee = 0.75
	const headroom = 0.25
	if x > knee {
		return knee + headroom*math.Tanh((x-knee)/headroom)
	}
	if x < -knee {
		return -knee + headroom*math.Tanh((x+knee)/headroom)
	}
	return x
}

func floatToInt16(x float64) int16 {
	v := math.Round(x * 32767.0)
	if v > 32767 {
		return 32767
	}
	if v < -32768 {
		return -32768
	}
	return int16(v)
}

func clampFloat64(v, lo, hi float64) float64 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}
