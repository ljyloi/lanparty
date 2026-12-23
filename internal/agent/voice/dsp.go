package voice

import (
	"math"
	"sync"
)

const (
	// VADHangoverFrames keeps speech active for 500 ms (25 x 20 ms frames) after level drops
	// below hold threshold so trailing syllables and quiet word endings are never clipped.
	VADHangoverFrames = 25

	// VADFadeOutFrames smoothly tapers the final 100 ms (5 x 20 ms frames) of the VAD hangover
	// window with a half-cosine envelope before DTX silence cutoff, eliminating abrupt clicks.
	VADFadeOutFrames = 5

	// vadHoldRatio lowers the continuation threshold to 45% (~-7 dB) of the onset threshold
	// while speech is already active (dual-threshold hysteresis) to protect quiet word endings.
	vadHoldRatio = 0.45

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
// 80 Hz high-pass / DC blocker -> adaptive 50/60 Hz hum notch ->
// 48 kHz 24-Bark STFT MMSE-LSA spectral denoiser (bypassed when DeepFilterNet3 is active,
// light polish when RNNoise is active) -> echo reference ducking -> post-denoise gentle AGC ->
// dual-threshold hysteresis speech-band VAD with 500 ms hangover and 100 ms cosine fade-out.
type CaptureDSP struct {
	mu sync.Mutex

	settings            Settings
	externalDenoiseKind string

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

	// VAD 500 ms hangover counter.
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

// Configure updates the DSP settings live without resetting unrelated audio filter continuity.
func (d *CaptureDSP) Configure(settings Settings) {
	norm := settings.Normalized()
	d.mu.Lock()
	denoiseChanged := norm.DenoiseEnabled != d.settings.DenoiseEnabled || norm.DenoiseMode != d.settings.DenoiseMode
	d.settings = norm
	if denoiseChanged && d.spectral != nil {
		d.spectral.reset()
	}
	if norm.LoopbackTest {
		d.refEnergy = 0
	}
	d.mu.Unlock()
}

// SetExternalDenoiseActive informs CaptureDSP whether an upstream neural denoiser
// (such as desktop AudioWorklet RNNoise WASM) is actively cleaning the microphone stream,
// avoiding double-suppression voice artifacts while preserving automatic Go STFT fallback.
func (d *CaptureDSP) SetExternalDenoiseActive(active bool) {
	if active {
		d.SetExternalDenoise(ExternalDenoiseRNNoise)
	} else {
		d.SetExternalDenoise(ExternalDenoiseNone)
	}
}

// SetExternalDenoise sets the exact upstream frontend neural denoiser kind
// (ExternalDenoiseDFN3, ExternalDenoiseRNNoise, or ExternalDenoiseNone).
func (d *CaptureDSP) SetExternalDenoise(kind string) {
	switch kind {
	case ExternalDenoiseDFN3, ExternalDenoiseRNNoise:
	default:
		kind = ExternalDenoiseNone
	}
	d.mu.Lock()
	if kind != d.externalDenoiseKind {
		d.externalDenoiseKind = kind
		if d.spectral != nil {
			d.spectral.reset()
		}
	}
	d.mu.Unlock()
}

// ActiveDenoiserEngine reports the effective denoiser label for live UI telemetry.
func (d *CaptureDSP) ActiveDenoiserEngine() string {
	d.mu.Lock()
	cfg := d.settings
	ext := d.externalDenoiseKind
	d.mu.Unlock()

	if !cfg.DenoiseEnabled || cfg.DenoiseMode == DenoiseModeOff {
		return "off"
	}
	if cfg.DenoiseMode == DenoiseModeAI {
		switch ext {
		case ExternalDenoiseDFN3:
			return "deepfilternet3"
		case ExternalDenoiseRNNoise:
			return "rnnoise"
		}
		return "stft_strong"
	}
	if cfg.DenoiseMode == DenoiseModeStrong {
		return "stft_strong"
	}
	return "stft_standard"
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
	return d.ProcessWithHint(pcm48k, pttActive, 0)
}

// ProcessWithHint processes one 48 kHz mono capture frame with an optional upstream neural
// speech hint (>0 = speech active, <0 = confirmed background pause, 0 = none).
func (d *CaptureDSP) ProcessWithHint(pcm48k []int16, pttActive bool, speechHint int8) CaptureResult {
	n := len(pcm48k)
	if n == 0 {
		return CaptureResult{}
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	cfg := d.settings
	extKind := d.externalDenoiseKind
	externalFullband := cfg.DenoiseEnabled &&
		cfg.DenoiseMode == DenoiseModeAI &&
		extKind == ExternalDenoiseDFN3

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
	//     denoise modes, including alongside external neural denoisers to clean residual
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
	//    completely bypassed when desktop DeepFilterNet3 fullband neural suppression is active.
	prof := profileForModeKind(cfg.DenoiseMode, extKind)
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

	openThresh := float64(cfg.VADThreshold)
	holdThresh := openThresh * vadHoldRatio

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
			// Dual-threshold hysteresis: onset uses openThresh; continuation uses holdThresh
			// so decaying vowels and quiet word endings stay cleanly above gate, while checking
			// m.inRMS prevents overlap-add ringout on abrupt silence from extending hangover by 1 frame.
			hopLevel := m.postRMS * d.agcGain
			onsetActive := !m.isClick && m.inRMS*d.agcGain >= openThresh*0.5 && hopLevel >= openThresh && (m.speechBandSNR >= 1.35 || m.speechBandRMS >= openThresh*0.55)
			holdActive := !m.isClick && m.inRMS*d.agcGain >= holdThresh*0.5 && hopLevel >= holdThresh && (m.speechBandSNR >= 1.15 || m.speechBandRMS >= holdThresh*0.55)
			if onsetActive {
				anyHopActive = true
			}
			if h == numHops-1 {
				if d.hangoverLeft > 0 {
					lastHopActive = holdActive
				} else {
					lastHopActive = onsetActive
				}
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
	if !usedSTFT && cfg.DenoiseEnabled && !externalFullband {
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
			speechPresent = !frameClick && cleanedRMS > openThresh*0.8 && maxSpeechSNR > 2.0
		} else if externalFullband {
			speechPresent = cleanedRMS > openThresh*0.7 && speechHint >= 0
		} else {
			speechPresent = cleanedRMS > math.Max(d.noiseFloor*2.2, openThresh*0.8)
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

	// 4. Apply smoothly interpolated residual suppressor + AGC gains and soft-limit.
	processed := make([]float64, n)
	var postSumSq float64
	var tailSumSq float64
	tailStart := n / 2
	invN := 1.0 / float64(n)
	for i, x := range cleaned {
		frac := float64(i) * invN
		g := (startSuppress + (endSuppress-startSuppress)*frac) * (startAGC + (endAGC-startAGC)*frac)
		y := softLimitSample(x * g)
		sq := y * y
		postSumSq += sq
		if i >= tailStart {
			tailSumSq += sq
		}
		processed[i] = y
	}
	postRMS := math.Sqrt(postSumSq * invN)
	tailRMS := postRMS
	if tailLen := n - tailStart; tailLen > 0 {
		tailRMS = math.Sqrt(tailSumSq / float64(tailLen))
	}
	level := float32(clampFloat64(postRMS, 0, 1))

	// 5. Speaking gate: PTT or dual-threshold hysteresis VAD with 500 ms hangover + 100 ms cosine fade-out.
	var speaking bool
	applyFadeIdx := -1
	if cfg.InputMode == "ptt" {
		speaking = pttActive
		d.hangoverLeft = 0
	} else {
		var triggered bool
		if usedSTFT {
			if d.hangoverLeft == 0 {
				// Onset: open immediately if either 10 ms hop contains speech.
				triggered = anyHopActive
			} else if d.hangoverLeft == VADHangoverFrames {
				// First frame after active speech: check hop 1 so the 80 Hz HPF / 10 ms OLA
				// decay tail at the start of abrupt silence never extends hangover by 1 frame.
				triggered = lastHopActive
			} else {
				// Mid/late hangover & fade-out: allow fresh speech onset in hop 0 OR continuation in hop 1.
				triggered = anyHopActive || lastHopActive
			}
		} else {
			if d.hangoverLeft == 0 {
				thresh := openThresh
				if speechHint > 0 {
					thresh = openThresh * 0.70
				} else if speechHint < 0 {
					thresh = openThresh * 1.45
				}
				triggered = postRMS >= thresh
			} else {
				// Continuation checks the newest half-frame (last 10 ms) so 80 Hz HPF decay
				// at the start of abrupt silence does not falsely re-trigger holdThresh.
				thresh := holdThresh
				if speechHint > 0 {
					thresh = openThresh * 0.30
				}
				triggered = tailRMS >= thresh
			}
		}
		if triggered {
			d.hangoverLeft = VADHangoverFrames
			speaking = true
		} else if d.hangoverLeft > 0 {
			d.hangoverLeft--
			speaking = true
			if d.hangoverLeft < VADFadeOutFrames {
				applyFadeIdx = VADFadeOutFrames - 1 - d.hangoverLeft
			}
		} else {
			speaking = false
		}
	}

	out := make([]int16, n)
	if applyFadeIdx >= 0 {
		t0 := float64(applyFadeIdx) / float64(VADFadeOutFrames)
		t1 := float64(applyFadeIdx+1) / float64(VADFadeOutFrames)
		for i, y := range processed {
			t := t0 + (t1-t0)*float64(i)*invN
			fade := 0.5 * (1.0 + math.Cos(math.Pi*t))
			out[i] = floatToInt16(y * fade)
		}
	} else {
		for i, y := range processed {
			out[i] = floatToInt16(y)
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
