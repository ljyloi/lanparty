#ifndef LANPARTY_CAPTURE_DARWIN_H
#define LANPARTY_CAPTURE_DARWIN_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct {
    char     id[64];
    char     kind[16];
    char     title[256];
    char     process_name[128];
    uint32_t pid;
    int      width;
    int      height;
    int      is_primary;
} lp_darwin_target_t;

typedef struct {
    int  has_hevc_hw;
    int  has_h264_hw;
    int  has_sck;
    int  has_sck_audio;
    char encoder_label[128];
} lp_darwin_caps_t;

typedef struct lp_darwin_session lp_darwin_session_t;

int lp_darwin_list_targets(lp_darwin_target_t *out, int max_count);
void lp_darwin_probe_caps(lp_darwin_caps_t *out);

// codec_id: 1 = H.264, 2 = HEVC
lp_darwin_session_t *lp_darwin_session_start(
    uint64_t session_id,
    const char *source_id,
    const char *source_kind,
    uint32_t source_pid,
    int codec_id,
    int width,
    int height,
    int fps,
    int bitrate_kbps,
    int capture_audio
);

void lp_darwin_session_update(
    lp_darwin_session_t *s,
    int codec_id,
    int width,
    int height,
    int fps,
    int bitrate_kbps
);

void lp_darwin_session_force_keyframe(lp_darwin_session_t *s);
void lp_darwin_session_stop(lp_darwin_session_t *s);

// Implemented in Go (source_darwin.go). Note: CGo //export emits non-const pointer types.
extern void lpDarwinOnVideoFrame(
    uint64_t sessionID,
    int codecID,
    int isKey,
    uint32_t tsUs,
    int width,
    int height,
    uint8_t *data,
    int dataLen
);

extern void lpDarwinOnAudioPCM(
    uint64_t sessionID,
    int sampleRate,
    int channels,
    uint32_t tsUs,
    float *interleaved,
    int frameCount
);

#ifdef __cplusplus
}
#endif

#endif // LANPARTY_CAPTURE_DARWIN_H
