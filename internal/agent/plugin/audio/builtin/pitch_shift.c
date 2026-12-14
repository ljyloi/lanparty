#include <stdint.h>

#define LP_AUDIO_ABI_VERSION 1
#define LP_MAX_FRAMES 1024
#define LP_RING_SIZE 4096
#define LP_RING_MASK (LP_RING_SIZE - 1)

#define LP_PI 3.14159265358979323846f
#define LP_HALF_PI 1.57079632679489661923f
#define LP_TWO_PI 6.28318530717958647692f
#define LP_LN2 0.69314718055994530942f

static float in_buf[LP_MAX_FRAMES];
static float out_buf[LP_MAX_FRAMES];
static float ring[LP_RING_SIZE];

static float sample_rate = 48000.0f;
static int32_t max_frames = 128;
static float window_len = 1440.0f;

static float pitch_semitones = 4.0f;
static float pitch_ratio = 1.25992105f;
static float mix = 1.0f;

static int32_t write_idx = 0;
static float phase = 0.0f;

static float lp_clampf(float v, float lo, float hi) {
    if (v < lo) {
        return lo;
    }
    if (v > hi) {
        return hi;
    }
    return v;
}

static float lp_pow2f(float x) {
    int32_t k = (x >= 0.0f) ? (int32_t)(x + 0.5f) : (int32_t)(x - 0.5f);
    if (k > 16) {
        k = 16;
    } else if (k < -16) {
        k = -16;
    }
    float f = x - (float)k;
    float u = f * LP_LN2;
    float e = 1.0f + u * (1.0f + u * (0.5f + u * (0.16666667f +
              u * (0.041666668f + u * (0.008333334f + u * 0.0013888889f)))));
    float scale = 1.0f;
    if (k > 0) {
        for (int32_t i = 0; i < k; i++) {
            scale *= 2.0f;
        }
    } else if (k < 0) {
        for (int32_t i = 0; i < -k; i++) {
            scale *= 0.5f;
        }
    }
    return e * scale;
}

static float lp_cosf(float x) {
    if (x < 0.0f) {
        x = -x;
    }
    while (x >= LP_TWO_PI) {
        x -= LP_TWO_PI;
    }
    if (x > LP_PI) {
        x = LP_TWO_PI - x;
    }
    float sign = 1.0f;
    if (x > LP_HALF_PI) {
        x = LP_PI - x;
        sign = -1.0f;
    }
    float x2 = x * x;
    float c = 1.0f + x2 * (-0.5f + x2 * (0.041666668f + x2 * (-0.0013888889f +
              x2 * (2.4801587e-5f + x2 * (-2.7557319e-7f)))));
    return sign * c;
}

static float lp_soft_clamp(float y) {
    if (y != y) {
        return 0.0f;
    }
    float sign = 1.0f;
    float ay = y;
    if (ay < 0.0f) {
        sign = -1.0f;
        ay = -ay;
    }
    if (ay > 0.9f) {
        float excess = ay - 0.9f;
        ay = 0.9f + 0.1f * (excess / (0.1f + excess));
    }
    if (ay > 1.0f) {
        ay = 1.0f;
    }
    return sign * ay;
}

static float lp_read_delay(float delay) {
    float pos = (float)write_idx - delay;
    if (pos < 0.0f) {
        pos += (float)LP_RING_SIZE;
    }
    int32_t i0 = (int32_t)pos;
    float frac = pos - (float)i0;
    int32_t i1 = (i0 + 1) & LP_RING_MASK;
    i0 &= LP_RING_MASK;
    return ring[i0] + frac * (ring[i1] - ring[i0]);
}

#define LP_EXPORT(name) __attribute__((visibility("default"), export_name(name)))

LP_EXPORT("lp_audio_abi_version")
int32_t lp_audio_abi_version(void) {
    return LP_AUDIO_ABI_VERSION;
}

LP_EXPORT("lp_audio_reset")
void lp_audio_reset(void) {
    volatile float *vr = ring;
    for (int32_t i = 0; i < LP_RING_SIZE; i++) {
        vr[i] = 0.0f;
    }
    write_idx = 0;
    phase = 0.0f;
}

LP_EXPORT("lp_audio_init")
int32_t lp_audio_init(float sr, int32_t max_f) {
    if (sr != sr || sr <= 0.0f) {
        sr = 48000.0f;
    }
    sample_rate = lp_clampf(sr, 8000.0f, 192000.0f);

    if (max_f <= 0) {
        max_f = 128;
    }
    if (max_f > LP_MAX_FRAMES) {
        max_f = LP_MAX_FRAMES;
    }
    max_frames = max_f;

    float w = sample_rate * 0.030f;
    window_len = lp_clampf(w, 128.0f, (float)(LP_RING_SIZE / 2));

    lp_audio_reset();
    return 0;
}

LP_EXPORT("lp_audio_set_param")
void lp_audio_set_param(int32_t param_id, float value) {
    if (value != value) {
        return;
    }
    if (param_id == 0) {
        pitch_semitones = lp_clampf(value, -8.0f, 8.0f);
        pitch_ratio = lp_pow2f(pitch_semitones / 12.0f);
    } else if (param_id == 1) {
        mix = lp_clampf(value, 0.0f, 1.0f);
    }
}

LP_EXPORT("lp_audio_in_ptr")
float *lp_audio_in_ptr(void) {
    return in_buf;
}

LP_EXPORT("lp_audio_out_ptr")
float *lp_audio_out_ptr(void) {
    return out_buf;
}

LP_EXPORT("lp_audio_process")
int32_t lp_audio_process(int32_t frames) {
    if (frames <= 0) {
        return 0;
    }
    int32_t n = frames;
    if (n > max_frames) {
        n = max_frames;
    }
    if (n > LP_MAX_FRAMES) {
        n = LP_MAX_FRAMES;
    }

    int32_t bypass_shift = (pitch_semitones > -1e-4f && pitch_semitones < 1e-4f);
    float phase_inc = (1.0f - pitch_ratio) / window_len;
    float wet_gain = mix;
    float dry_gain = 1.0f - mix;

    for (int32_t i = 0; i < n; i++) {
        float dry = in_buf[i];
        if (dry != dry) {
            dry = 0.0f;
        }
        ring[write_idx] = dry;

        float wet;
        if (bypass_shift) {
            wet = dry;
        } else {
            float phi1 = phase;
            float phi2 = phase + 0.5f;
            if (phi2 >= 1.0f) {
                phi2 -= 1.0f;
            }

            float w1 = 0.5f * (1.0f - lp_cosf(LP_TWO_PI * phi1));
            float w2 = 0.5f * (1.0f - lp_cosf(LP_TWO_PI * phi2));

            float d1 = phi1 * window_len + 2.0f;
            float d2 = phi2 * window_len + 2.0f;

            float s1 = lp_read_delay(d1);
            float s2 = lp_read_delay(d2);
            wet = s1 * w1 + s2 * w2;

            phase += phase_inc;
            if (phase >= 1.0f) {
                phase -= 1.0f;
            } else if (phase < 0.0f) {
                phase += 1.0f;
            }
        }

        float out = dry * dry_gain + wet * wet_gain;
        out_buf[i] = lp_soft_clamp(out);

        write_idx = (write_idx + 1) & LP_RING_MASK;
    }

    return n;
}
