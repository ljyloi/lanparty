//go:build darwin && cgo

#import "capture_darwin.h"

#import <CoreAudio/CoreAudio.h>
#import <CoreGraphics/CoreGraphics.h>
#import <CoreMedia/CoreMedia.h>
#import <CoreVideo/CoreVideo.h>
#import <Foundation/Foundation.h>
#import <ScreenCaptureKit/ScreenCaptureKit.h>
#import <VideoToolbox/VideoToolbox.h>

#include <mach/mach_time.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static uint64_t lp_now_us(void) {
    static mach_timebase_info_data_t tb = {0, 0};
    static dispatch_once_t onceToken;
    dispatch_once(&onceToken, ^{
        mach_timebase_info(&tb);
        if (tb.denom == 0) {
            tb.numer = 1;
            tb.denom = 1;
        }
    });
    uint64_t t = mach_absolute_time();
    return (uint64_t)(((__uint128_t)t * tb.numer) / ((__uint128_t)tb.denom * 1000ULL));
}

static void lp_copy_cstr(char *dst, size_t dst_sz, NSString *src) {
    if (!dst || dst_sz == 0) return;
    dst[0] = '\0';
    if (!src) return;
    const char *utf8 = [src UTF8String];
    if (!utf8) return;
    strlcpy(dst, utf8, dst_sz);
}

// --- Display & Window Enumeration ---

int lp_darwin_list_targets(lp_darwin_target_t *out, int max_count) {
    if (!out || max_count <= 0) return 0;
    int count = 0;

    @autoreleasepool {
        // 1. Enumerate active physical displays.
        CGDirectDisplayID displays[16];
        uint32_t dispCount = 0;
        CGDirectDisplayID mainID = CGMainDisplayID();
        if (CGGetActiveDisplayList(16, displays, &dispCount) == kCGErrorSuccess) {
            for (uint32_t i = 0; i < dispCount && count < max_count; i++) {
                CGDirectDisplayID did = displays[i];
                CGRect bounds = CGDisplayBounds(did);
                int w = (int)bounds.size.width;
                int h = (int)bounds.size.height;
                if (w <= 0 || h <= 0) continue;

                // Multiply by backing scale factor so Retina displays report real pixel resolution.
                CGDisplayModeRef mode = CGDisplayCopyDisplayMode(did);
                if (mode) {
                    size_t pw = CGDisplayModeGetPixelWidth(mode);
                    size_t ph = CGDisplayModeGetPixelHeight(mode);
                    if (pw > 0 && ph > 0) {
                        w = (int)pw;
                        h = (int)ph;
                    }
                    CGDisplayModeRelease(mode);
                }

                BOOL isPrimary = (did == mainID);
                lp_darwin_target_t *t = &out[count++];
                memset(t, 0, sizeof(*t));
                snprintf(t->id, sizeof(t->id), "display:%u", (unsigned int)did);
                strlcpy(t->kind, "monitor", sizeof(t->kind));
                NSString *label = isPrimary
                    ? [NSString stringWithFormat:@"显示器 %u（主屏）", i + 1]
                    : [NSString stringWithFormat:@"显示器 %u", i + 1];
                lp_copy_cstr(t->title, sizeof(t->title), label);
                t->width = w;
                t->height = h;
                t->is_primary = isPrimary ? 1 : 0;
            }
        }

        // 2. Enumerate visible on-screen application / game windows (excluding self and tiny chrome windows).
        pid_t selfPID = getpid();
        CFArrayRef winList = CGWindowListCopyWindowInfo(
            kCGWindowListOptionOnScreenOnly | kCGWindowListExcludeDesktopElements,
            kCGNullWindowID
        );
        if (winList) {
            CFIndex n = CFArrayGetCount(winList);
            for (CFIndex i = 0; i < n && count < max_count; i++) {
                NSDictionary *info = (__bridge NSDictionary *)CFArrayGetValueAtIndex(winList, i);
                if (![info isKindOfClass:[NSDictionary class]]) continue;

                NSNumber *layerNum = info[(__bridge NSString *)kCGWindowLayer];
                if (!layerNum || [layerNum intValue] != 0) continue;

                NSNumber *pidNum = info[(__bridge NSString *)kCGWindowOwnerPID];
                pid_t pid = pidNum ? (pid_t)[pidNum intValue] : 0;
                if (pid <= 0 || pid == selfPID) continue;

                NSNumber *winIDNum = info[(__bridge NSString *)kCGWindowNumber];
                uint32_t winID = winIDNum ? [winIDNum unsignedIntValue] : 0;
                if (winID == 0) continue;

                NSDictionary *boundsDict = info[(__bridge NSString *)kCGWindowBounds];
                CGRect rect = CGRectZero;
                if (!boundsDict || !CGRectMakeWithDictionaryRepresentation((__bridge CFDictionaryRef)boundsDict, &rect)) {
                    continue;
                }
                int w = (int)rect.size.width;
                int h = (int)rect.size.height;
                if (w < 200 || h < 150) continue;

                NSString *ownerName = info[(__bridge NSString *)kCGWindowOwnerName];
                NSString *winName = info[(__bridge NSString *)kCGWindowName];
                NSString *title = nil;
                if (winName && [winName length] > 0) {
                    title = winName;
                } else if (ownerName && [ownerName length] > 0) {
                    title = ownerName;
                } else {
                    continue;
                }

                lp_darwin_target_t *t = &out[count++];
                memset(t, 0, sizeof(*t));
                snprintf(t->id, sizeof(t->id), "window:%u", (unsigned int)winID);
                strlcpy(t->kind, "window", sizeof(t->kind));
                lp_copy_cstr(t->title, sizeof(t->title), title);
                lp_copy_cstr(t->process_name, sizeof(t->process_name), ownerName);
                t->pid = (uint32_t)pid;
                t->width = w;
                t->height = h;
                t->is_primary = 0;
            }
            CFRelease(winList);
        }
    }

    return count;
}

// --- Hardware Capability Probe ---

void lp_darwin_probe_caps(lp_darwin_caps_t *out) {
    if (!out) return;
    memset(out, 0, sizeof(*out));

    @autoreleasepool {
        if (@available(macOS 12.3, *)) {
            if (NSClassFromString(@"SCStream") != nil) {
                out->has_sck = 1;
            }
        }
        if (@available(macOS 13.0, *)) {
            if (out->has_sck) {
                out->has_sck_audio = 1;
            }
        }

        CFArrayRef encoderList = NULL;
        if (VTCopyVideoEncoderList(NULL, &encoderList) == noErr && encoderList != NULL) {
            CFIndex n = CFArrayGetCount(encoderList);
            for (CFIndex i = 0; i < n; i++) {
                CFDictionaryRef entry = (CFDictionaryRef)CFArrayGetValueAtIndex(encoderList, i);
                if (!entry) continue;
                CFNumberRef codecRef = (CFNumberRef)CFDictionaryGetValue(entry, kVTVideoEncoderList_CodecType);
                int32_t codecType = 0;
                if (!codecRef || !CFNumberGetValue(codecRef, kCFNumberSInt32Type, &codecType)) continue;

                Boolean isHW = false;
                CFBooleanRef hwRef = (CFBooleanRef)CFDictionaryGetValue(entry, kVTVideoEncoderList_IsHardwareAccelerated);
                if (hwRef && CFBooleanGetValue(hwRef)) {
                    isHW = true;
                }
                if (codecType == kCMVideoCodecType_HEVC && isHW) {
                    out->has_hevc_hw = 1;
                } else if (codecType == kCMVideoCodecType_H264 && isHW) {
                    out->has_h264_hw = 1;
                }
            }
            CFRelease(encoderList);
        }

        if (out->has_hevc_hw && out->has_h264_hw) {
            strlcpy(out->encoder_label, "Apple VideoToolbox 硬件编码 · HEVC / H.264", sizeof(out->encoder_label));
        } else if (out->has_h264_hw) {
            strlcpy(out->encoder_label, "Apple VideoToolbox 硬件编码 · H.264", sizeof(out->encoder_label));
        } else {
            strlcpy(out->encoder_label, "Apple VideoToolbox · H.264", sizeof(out->encoder_label));
        }
    }
}

// --- VideoToolbox + ScreenCaptureKit Live Session ---

struct lp_darwin_session {
    uint64_t session_id;
    uint64_t start_us;
    pthread_mutex_t mu;
    atomic_int stopped;
    atomic_int force_keyframe;
    atomic_int cur_width;
    atomic_int cur_height;

    int requested_codec_id; // last codec requested by Go (prevents 1Hz HEVC fallback thrashing)
    int codec_id;           // actual active codec: 1 = H.264, 2 = HEVC
    int width;
    int height;
    int fps;
    int bitrate_kbps;
    int capture_audio;

    VTCompressionSessionRef vt;

    // Retained via __bridge_retained so C struct holds ObjC/GCD objects legally under ARC.
    void *video_queue;
    void *audio_queue;
    void *sc_stream;
    void *sc_delegate;
};

static BOOL lp_append_bytes(uint8_t **buf, size_t *len, size_t *cap, const uint8_t *src, size_t n) {
    if (n == 0) return YES;
    if (*len + n > *cap) {
        size_t newCap = (*cap == 0) ? 65536 : *cap * 2;
        while (newCap < *len + n) newCap *= 2;
        uint8_t *nb = (uint8_t *)realloc(*buf, newCap);
        if (!nb) return NO;
        *buf = nb;
        *cap = newCap;
    }
    memcpy(*buf + *len, src, n);
    *len += n;
    return YES;
}

static void lp_vt_output_callback(
    void *outputCallbackRefCon,
    void *sourceFrameRefCon,
    OSStatus status,
    VTEncodeInfoFlags infoFlags,
    CMSampleBufferRef sampleBuffer
) {
    (void)sourceFrameRefCon;
    (void)infoFlags;

    lp_darwin_session_t *s = (lp_darwin_session_t *)outputCallbackRefCon;
    if (!s || atomic_load(&s->stopped) != 0) return;
    if (status != noErr || !sampleBuffer || !CMSampleBufferDataIsReady(sampleBuffer)) return;

    int isKey = 1;
    CFArrayRef attachments = CMSampleBufferGetSampleAttachmentsArray(sampleBuffer, false);
    if (attachments && CFArrayGetCount(attachments) > 0) {
        CFDictionaryRef att = (CFDictionaryRef)CFArrayGetValueAtIndex(attachments, 0);
        if (att) {
            CFBooleanRef notSync = (CFBooleanRef)CFDictionaryGetValue(att, kCMSampleAttachmentKey_NotSync);
            if (notSync && CFBooleanGetValue(notSync)) {
                isKey = 0;
            }
        }
    }

    CMFormatDescriptionRef fmt = CMSampleBufferGetFormatDescription(sampleBuffer);
    if (!fmt) return;

    FourCharCode subType = CMFormatDescriptionGetMediaSubType(fmt);
    int codecID = (subType == kCMVideoCodecType_HEVC) ? 2 : 1;
    CMVideoDimensions dims = CMVideoFormatDescriptionGetDimensions(fmt);
    int width = (dims.width > 0) ? (int)dims.width : atomic_load(&s->cur_width);
    int height = (dims.height > 0) ? (int)dims.height : atomic_load(&s->cur_height);
    int nalHeaderLen = 4;

    uint8_t *outBuf = NULL;
    size_t outLen = 0;
    size_t outCap = 0;
    static const uint8_t startCode[4] = {0, 0, 0, 1};

    BOOL allocOK = YES;
    if (codecID == 2) {
        size_t psCount = 0;
        CMVideoFormatDescriptionGetHEVCParameterSetAtIndex(fmt, 0, NULL, NULL, &psCount, &nalHeaderLen);
        if (isKey) {
            for (size_t i = 0; i < psCount && allocOK; i++) {
                const uint8_t *psPtr = NULL;
                size_t psLen = 0;
                if (CMVideoFormatDescriptionGetHEVCParameterSetAtIndex(fmt, i, &psPtr, &psLen, NULL, NULL) == noErr && psPtr && psLen > 0) {
                    allocOK = lp_append_bytes(&outBuf, &outLen, &outCap, startCode, 4) &&
                              lp_append_bytes(&outBuf, &outLen, &outCap, psPtr, psLen);
                }
            }
        }
    } else {
        size_t psCount = 0;
        CMVideoFormatDescriptionGetH264ParameterSetAtIndex(fmt, 0, NULL, NULL, &psCount, &nalHeaderLen);
        if (isKey) {
            for (size_t i = 0; i < psCount && allocOK; i++) {
                const uint8_t *psPtr = NULL;
                size_t psLen = 0;
                if (CMVideoFormatDescriptionGetH264ParameterSetAtIndex(fmt, i, &psPtr, &psLen, NULL, NULL) == noErr && psPtr && psLen > 0) {
                    allocOK = lp_append_bytes(&outBuf, &outLen, &outCap, startCode, 4) &&
                              lp_append_bytes(&outBuf, &outLen, &outCap, psPtr, psLen);
                }
            }
        }
    }
    if (!allocOK) {
        free(outBuf);
        return;
    }

    if (nalHeaderLen <= 0 || nalHeaderLen > 4) {
        nalHeaderLen = 4;
    }

    CMBlockBufferRef blockBuf = CMSampleBufferGetDataBuffer(sampleBuffer);
    if (!blockBuf) {
        free(outBuf);
        return;
    }

    size_t lengthAtOffset = 0;
    size_t totalLength = 0;
    char *dataPtr = NULL;
    OSStatus bbErr = CMBlockBufferGetDataPointer(blockBuf, 0, &lengthAtOffset, &totalLength, &dataPtr);
    uint8_t *contig = NULL;
    if (bbErr != kCMBlockBufferNoErr || !dataPtr || lengthAtOffset < totalLength) {
        totalLength = CMBlockBufferGetDataLength(blockBuf);
        if (totalLength == 0) {
            free(outBuf);
            return;
        }
        contig = (uint8_t *)malloc(totalLength);
        if (!contig) {
            free(outBuf);
            return;
        }
        if (CMBlockBufferCopyDataBytes(blockBuf, 0, totalLength, contig) != kCMBlockBufferNoErr) {
            free(contig);
            free(outBuf);
            return;
        }
        dataPtr = (char *)contig;
    }

    size_t offset = 0;
    const uint8_t *src = (const uint8_t *)dataPtr;
    while (allocOK && offset + (size_t)nalHeaderLen <= totalLength) {
        uint32_t naluLen = 0;
        for (int b = 0; b < nalHeaderLen; b++) {
            naluLen = (naluLen << 8) | src[offset + b];
        }
        offset += (size_t)nalHeaderLen;
        if (naluLen == 0 || offset + naluLen > totalLength) break;
        allocOK = lp_append_bytes(&outBuf, &outLen, &outCap, startCode, 4) &&
                  lp_append_bytes(&outBuf, &outLen, &outCap, src + offset, naluLen);
        offset += naluLen;
    }

    if (contig) free(contig);

    if (allocOK && outBuf && outLen > 0 && atomic_load(&s->stopped) == 0) {
        uint32_t tsUs = (uint32_t)(lp_now_us() - s->start_us);
        lpDarwinOnVideoFrame(s->session_id, codecID, isKey, tsUs, width, height, outBuf, (int)outLen);
    }
    free(outBuf);
}

static void lp_vt_apply_bitrate(VTCompressionSessionRef vt, int bitrate_kbps) {
    if (!vt) return;
    if (bitrate_kbps < 400) bitrate_kbps = 400;
    int32_t bps = bitrate_kbps * 1000;
    CFNumberRef bpsRef = CFNumberCreate(kCFAllocatorDefault, kCFNumberSInt32Type, &bps);
    if (bpsRef) {
        VTSessionSetProperty(vt, kVTCompressionPropertyKey_AverageBitRate, bpsRef);
        CFRelease(bpsRef);
    }

    // Tight 1-second data rate cap for smooth CBR-like streaming.
    int64_t bytesPerSec = ((int64_t)bitrate_kbps * 1000 / 8) * 11 / 10;
    double oneSec = 1.0;
    CFNumberRef bytesRef = CFNumberCreate(kCFAllocatorDefault, kCFNumberSInt64Type, &bytesPerSec);
    CFNumberRef secRef = CFNumberCreate(kCFAllocatorDefault, kCFNumberFloat64Type, &oneSec);
    if (bytesRef && secRef) {
        const void *vals[2] = {bytesRef, secRef};
        CFArrayRef limits = CFArrayCreate(kCFAllocatorDefault, vals, 2, &kCFTypeArrayCallBacks);
        if (limits) {
            VTSessionSetProperty(vt, kVTCompressionPropertyKey_DataRateLimits, limits);
            CFRelease(limits);
        }
    }
    if (bytesRef) CFRelease(bytesRef);
    if (secRef) CFRelease(secRef);
}

static VTCompressionSessionRef lp_vt_create_session(lp_darwin_session_t *s, int codec_id, int width, int height, int fps, int bitrate_kbps) {
    CMVideoCodecType ctype = (codec_id == 2) ? kCMVideoCodecType_HEVC : kCMVideoCodecType_H264;
    CFMutableDictionaryRef spec = CFDictionaryCreateMutable(
        kCFAllocatorDefault, 1, &kCFTypeDictionaryKeyCallBacks, &kCFTypeDictionaryValueCallBacks
    );
    if (spec) {
        CFDictionarySetValue(spec, kVTVideoEncoderSpecification_EnableHardwareAcceleratedVideoEncoder, kCFBooleanTrue);
    }

    VTCompressionSessionRef vt = NULL;
    OSStatus err = VTCompressionSessionCreate(
        kCFAllocatorDefault,
        width,
        height,
        ctype,
        spec,
        NULL,
        NULL,
        lp_vt_output_callback,
        s,
        &vt
    );
    if (spec) CFRelease(spec);

    if (err != noErr || !vt) {
        // If HEVC failed to initialize, gracefully fall back to H.264.
        if (codec_id == 2) {
            s->codec_id = 1;
            return lp_vt_create_session(s, 1, width, height, fps, bitrate_kbps);
        }
        return NULL;
    }

    VTSessionSetProperty(vt, kVTCompressionPropertyKey_RealTime, kCFBooleanTrue);
    VTSessionSetProperty(vt, kVTCompressionPropertyKey_AllowFrameReordering, kCFBooleanFalse);
    if (codec_id == 2) {
        VTSessionSetProperty(vt, kVTCompressionPropertyKey_ProfileLevel, kVTProfileLevel_HEVC_Main_AutoLevel);
    } else {
        VTSessionSetProperty(vt, kVTCompressionPropertyKey_ProfileLevel, kVTProfileLevel_H264_Main_AutoLevel);
    }

    int32_t gop = fps * 2;
    CFNumberRef gopRef = CFNumberCreate(kCFAllocatorDefault, kCFNumberSInt32Type, &gop);
    if (gopRef) {
        VTSessionSetProperty(vt, kVTCompressionPropertyKey_MaxKeyFrameInterval, gopRef);
        CFRelease(gopRef);
    }
    double gopSec = 2.0;
    CFNumberRef gopSecRef = CFNumberCreate(kCFAllocatorDefault, kCFNumberFloat64Type, &gopSec);
    if (gopSecRef) {
        VTSessionSetProperty(vt, kVTCompressionPropertyKey_MaxKeyFrameIntervalDuration, gopSecRef);
        CFRelease(gopSecRef);
    }
    int32_t fpsVal = fps;
    CFNumberRef fpsRef = CFNumberCreate(kCFAllocatorDefault, kCFNumberSInt32Type, &fpsVal);
    if (fpsRef) {
        VTSessionSetProperty(vt, kVTCompressionPropertyKey_ExpectedFrameRate, fpsRef);
        CFRelease(fpsRef);
    }

    lp_vt_apply_bitrate(vt, bitrate_kbps);
    VTCompressionSessionPrepareToEncodeFrames(vt);
    return vt;
}

API_AVAILABLE(macos(12.3))
@interface LPDarwinStreamDelegate : NSObject <SCStreamOutput, SCStreamDelegate> {
    _Atomic(lp_darwin_session_t *) _session;
}
- (void)setSessionPtr:(lp_darwin_session_t *)session;
- (lp_darwin_session_t *)sessionPtr;
@end

@implementation LPDarwinStreamDelegate

- (void)setSessionPtr:(lp_darwin_session_t *)session {
    atomic_store_explicit(&_session, session, memory_order_release);
}

- (lp_darwin_session_t *)sessionPtr {
    return atomic_load_explicit(&_session, memory_order_acquire);
}

- (void)stream:(SCStream *)stream didOutputSampleBuffer:(CMSampleBufferRef)sampleBuffer ofType:(SCStreamOutputType)type {
    (void)stream;
    lp_darwin_session_t *s = [self sessionPtr];
    if (!s || atomic_load(&s->stopped) != 0 || !sampleBuffer || !CMSampleBufferIsValid(sampleBuffer)) {
        return;
    }

    if (type == SCStreamOutputTypeScreen) {
        // Only encode complete frames; skip idle/blank/suspended ScreenCaptureKit notifications.
        CFArrayRef attachments = CMSampleBufferGetSampleAttachmentsArray(sampleBuffer, false);
        if (attachments && CFArrayGetCount(attachments) > 0) {
            NSDictionary *att = (__bridge NSDictionary *)CFArrayGetValueAtIndex(attachments, 0);
            NSNumber *statusNum = att ? att[SCStreamFrameInfoStatus] : nil;
            if (statusNum && (SCFrameStatus)[statusNum integerValue] != SCFrameStatusComplete) {
                return;
            }
        }

        CVImageBufferRef imgBuf = CMSampleBufferGetImageBuffer(sampleBuffer);
        if (!imgBuf) return;

        CMTime pts = CMSampleBufferGetPresentationTimeStamp(sampleBuffer);
        if (!CMTIME_IS_VALID(pts)) {
            pts = CMTimeMake((int64_t)(lp_now_us() - s->start_us), 1000000);
        }

        // Retain vt and snapshot fps under s->mu, then unlock BEFORE VTCompressionSessionEncodeFrame
        // so synchronous VT callbacks can never invert lock ordering with Engine.mu / s->mu.
        VTCompressionSessionRef vt = NULL;
        int fps = 30;
        pthread_mutex_lock(&s->mu);
        if (s->vt && atomic_load(&s->stopped) == 0) {
            vt = s->vt;
            CFRetain(vt);
            fps = s->fps > 0 ? s->fps : 30;
        }
        pthread_mutex_unlock(&s->mu);

        if (vt) {
            CMTime dur = CMTimeMake(1, fps);
            CFDictionaryRef frameProps = NULL;
            if (atomic_exchange(&s->force_keyframe, 0) != 0) {
                const void *keys[1] = {kVTEncodeFrameOptionKey_ForceKeyFrame};
                const void *vals[1] = {kCFBooleanTrue};
                frameProps = CFDictionaryCreate(
                    kCFAllocatorDefault, keys, vals, 1,
                    &kCFTypeDictionaryKeyCallBacks, &kCFTypeDictionaryValueCallBacks
                );
            }
            VTCompressionSessionEncodeFrame(vt, imgBuf, pts, dur, frameProps, NULL, NULL);
            if (frameProps) CFRelease(frameProps);
            CFRelease(vt);
        }
        return;
    }

    if (@available(macOS 13.0, *)) {
        if (type == SCStreamOutputTypeAudio && s->capture_audio) {
            CMFormatDescriptionRef fmt = CMSampleBufferGetFormatDescription(sampleBuffer);
            const AudioStreamBasicDescription *asbd = fmt ? CMAudioFormatDescriptionGetStreamBasicDescription(fmt) : NULL;
            if (!asbd || asbd->mSampleRate <= 0 || asbd->mChannelsPerFrame == 0) return;
            if ((asbd->mFormatFlags & kAudioFormatFlagIsFloat) == 0 || asbd->mBitsPerChannel != 32) return;

            CMItemCount numFrames = CMSampleBufferGetNumSamples(sampleBuffer);
            if (numFrames <= 0) return;

            // Allocate enough space for up to 8 buffers in AudioBufferList (non-interleaved stereo uses 2).
            size_t ablSize = sizeof(AudioBufferList) + sizeof(AudioBuffer) * 7;
            AudioBufferList *abl = (AudioBufferList *)calloc(1, ablSize);
            if (!abl) return;
            CMBlockBufferRef blockRef = NULL;
            OSStatus st = CMSampleBufferGetAudioBufferListWithRetainedBlockBuffer(
                sampleBuffer,
                NULL,
                abl,
                ablSize,
                kCFAllocatorDefault,
                kCFAllocatorDefault,
                kCMSampleBufferFlag_AudioBufferList_Assure16ByteAlignment,
                &blockRef
            );
            if (st == noErr && abl->mNumberBuffers > 0) {
                int rate = (int)asbd->mSampleRate;
                int frames = (int)numFrames;

                if (abl->mNumberBuffers == 1 && abl->mBuffers[0].mData) {
                    // Already interleaved float32.
                    float *src = (float *)abl->mBuffers[0].mData;
                    int availFrames = (int)(abl->mBuffers[0].mDataByteSize / (sizeof(float) * (size_t)asbd->mChannelsPerFrame));
                    if (availFrames < frames) frames = availFrames;
                    if (frames > 0 && atomic_load(&s->stopped) == 0) {
                        uint32_t tsUs = (uint32_t)(lp_now_us() - s->start_us);
                        lpDarwinOnAudioPCM(s->session_id, rate, (int)asbd->mChannelsPerFrame, tsUs, src, frames);
                    }
                } else if (abl->mNumberBuffers >= 2 && abl->mBuffers[0].mData && abl->mBuffers[1].mData) {
                    // Non-interleaved planar float32 (ScreenCaptureKit default).
                    const float *left = (const float *)abl->mBuffers[0].mData;
                    const float *right = (const float *)abl->mBuffers[1].mData;
                    int availL = (int)(abl->mBuffers[0].mDataByteSize / sizeof(float));
                    int availR = (int)(abl->mBuffers[1].mDataByteSize / sizeof(float));
                    if (availL < frames) frames = availL;
                    if (availR < frames) frames = availR;
                    if (frames > 0) {
                        float *inter = (float *)malloc((size_t)frames * 2 * sizeof(float));
                        if (inter) {
                            for (int i = 0; i < frames; i++) {
                                inter[i * 2] = left[i];
                                inter[i * 2 + 1] = right[i];
                            }
                            if (atomic_load(&s->stopped) == 0) {
                                uint32_t tsUs = (uint32_t)(lp_now_us() - s->start_us);
                                lpDarwinOnAudioPCM(s->session_id, rate, 2, tsUs, inter, frames);
                            }
                            free(inter);
                        }
                    }
                }
            }
            if (blockRef) CFRelease(blockRef);
            free(abl);
        }
    }
}

- (void)stream:(SCStream *)stream didStopWithError:(NSError *)error {
    (void)stream;
    (void)error;
}

@end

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
) {
    (void)source_pid;
    if (@available(macOS 12.3, *)) {
        if (NSClassFromString(@"SCStream") == nil) return NULL;

        @autoreleasepool {
            width &= ~1;
            height &= ~1;
            if (width < 64 || height < 64) {
                width = 1280;
                height = 720;
            }
            if (fps < 10) fps = 30;
            if (bitrate_kbps < 400) bitrate_kbps = 2500;

            __block SCShareableContent *shareContent = nil;
            dispatch_semaphore_t sem = dispatch_semaphore_create(0);
            [SCShareableContent getShareableContentExcludingDesktopWindows:YES
                                                       onScreenWindowsOnly:YES
                                                         completionHandler:^(SCShareableContent *content, NSError *error) {
                (void)error;
                shareContent = content;
                dispatch_semaphore_signal(sem);
            }];
            if (dispatch_semaphore_wait(sem, dispatch_time(DISPATCH_TIME_NOW, 3 * NSEC_PER_SEC)) != 0 || !shareContent) {
                return NULL;
            }

            SCContentFilter *filter = nil;
            BOOL isWindow = (source_kind && strcmp(source_kind, "window") == 0) ||
                            (source_id && strncmp(source_id, "window:", 7) == 0);
            if (isWindow) {
                if (source_id && strncmp(source_id, "window:", 7) == 0) {
                    uint32_t targetWinID = (uint32_t)strtoul(source_id + 7, NULL, 10);
                    for (SCWindow *w in shareContent.windows) {
                        if (w.windowID == targetWinID) {
                            filter = [[SCContentFilter alloc] initWithDesktopIndependentWindow:w];
                            break;
                        }
                    }
                }
                // Never silently fall back to capturing the entire primary display when a specific window was requested.
                if (!filter) {
                    return NULL;
                }
            }
            if (!filter) {
                uint32_t targetDispID = 0;
                if (source_id && strncmp(source_id, "display:", 8) == 0) {
                    targetDispID = (uint32_t)strtoul(source_id + 8, NULL, 10);
                }
                SCDisplay *chosen = nil;
                for (SCDisplay *d in shareContent.displays) {
                    if (targetDispID != 0 && d.displayID == targetDispID) {
                        chosen = d;
                        break;
                    }
                }
                if (!chosen) {
                    chosen = shareContent.displays.firstObject;
                }
                if (!chosen) return NULL;
                filter = [[SCContentFilter alloc] initWithDisplay:chosen excludingWindows:@[]];
            }

            lp_darwin_session_t *s = (lp_darwin_session_t *)calloc(1, sizeof(lp_darwin_session_t));
            if (!s) return NULL;
            pthread_mutex_init(&s->mu, NULL);
            atomic_init(&s->stopped, 0);
            atomic_init(&s->force_keyframe, 1);
            atomic_init(&s->cur_width, width);
            atomic_init(&s->cur_height, height);
            s->session_id = session_id;
            s->start_us = lp_now_us();
            s->requested_codec_id = (codec_id == 2) ? 2 : 1;
            s->codec_id = s->requested_codec_id;
            s->width = width;
            s->height = height;
            s->fps = fps;
            s->bitrate_kbps = bitrate_kbps;
            s->capture_audio = capture_audio;

            s->vt = lp_vt_create_session(s, s->codec_id, width, height, fps, bitrate_kbps);
            if (!s->vt) {
                pthread_mutex_destroy(&s->mu);
                free(s);
                return NULL;
            }

            SCStreamConfiguration *cfg = [[SCStreamConfiguration alloc] init];
            cfg.width = (size_t)width;
            cfg.height = (size_t)height;
            cfg.minimumFrameInterval = CMTimeMake(1, fps);
            cfg.pixelFormat = kCVPixelFormatType_420YpCbCr8BiPlanarVideoRange;
            cfg.queueDepth = 3;
            cfg.showsCursor = YES;
            if (@available(macOS 13.0, *)) {
                if (capture_audio) {
                    cfg.capturesAudio = YES;
                    cfg.excludesCurrentProcessAudio = YES;
                    cfg.sampleRate = 48000;
                    cfg.channelCount = 2;
                }
            }

            LPDarwinStreamDelegate *delegate = [[LPDarwinStreamDelegate alloc] init];
            [delegate setSessionPtr:s];

            SCStream *stream = [[SCStream alloc] initWithFilter:filter configuration:cfg delegate:delegate];
            dispatch_queue_t vq = dispatch_queue_create("lanparty.stream.video", DISPATCH_QUEUE_SERIAL);
            dispatch_queue_t aq = nil;
            NSError *addErr = nil;
            if (![stream addStreamOutput:delegate type:SCStreamOutputTypeScreen sampleHandlerQueue:vq error:&addErr]) {
                atomic_store(&s->stopped, 1);
                [delegate setSessionPtr:NULL];
                VTCompressionSessionInvalidate(s->vt);
                CFRelease(s->vt);
                pthread_mutex_destroy(&s->mu);
                free(s);
                return NULL;
            }

            if (@available(macOS 13.0, *)) {
                if (capture_audio) {
                    aq = dispatch_queue_create("lanparty.stream.audio", DISPATCH_QUEUE_SERIAL);
                    NSError *audErr = nil;
                    [stream addStreamOutput:delegate type:SCStreamOutputTypeAudio sampleHandlerQueue:aq error:&audErr];
                }
            }

            __block BOOL startedOK = NO;
            dispatch_semaphore_t startSem = dispatch_semaphore_create(0);
            [stream startCaptureWithCompletionHandler:^(NSError *error) {
                startedOK = (error == nil);
                dispatch_semaphore_signal(startSem);
            }];
            if (dispatch_semaphore_wait(startSem, dispatch_time(DISPATCH_TIME_NOW, 3 * NSEC_PER_SEC)) != 0 || !startedOK) {
                atomic_store(&s->stopped, 1);
                [delegate setSessionPtr:NULL];
                dispatch_semaphore_t stopSem = dispatch_semaphore_create(0);
                [stream stopCaptureWithCompletionHandler:^(NSError *err) {
                    (void)err;
                    dispatch_semaphore_signal(stopSem);
                }];
                dispatch_semaphore_wait(stopSem, dispatch_time(DISPATCH_TIME_NOW, 500 * NSEC_PER_MSEC));
                if (vq) dispatch_sync(vq, ^{});
                if (aq) dispatch_sync(aq, ^{});
                VTCompressionSessionInvalidate(s->vt);
                CFRelease(s->vt);
                pthread_mutex_destroy(&s->mu);
                free(s);
                return NULL;
            }

            s->video_queue = vq ? (__bridge_retained void *)vq : NULL;
            s->audio_queue = aq ? (__bridge_retained void *)aq : NULL;
            s->sc_delegate = (__bridge_retained void *)delegate;
            s->sc_stream = (__bridge_retained void *)stream;
            return s;
        }
    }
    return NULL;
}

void lp_darwin_session_update(
    lp_darwin_session_t *s,
    int codec_id,
    int width,
    int height,
    int fps,
    int bitrate_kbps
) {
    if (!s || atomic_load(&s->stopped) != 0) return;
    width &= ~1;
    height &= ~1;
    if (width < 64 || height < 64) return;
    if (fps < 10) fps = 15;
    if (bitrate_kbps < 400) bitrate_kbps = 400;
    int normCodec = (codec_id == 2) ? 2 : 1;

    pthread_mutex_lock(&s->mu);
    if (atomic_load(&s->stopped) != 0) {
        pthread_mutex_unlock(&s->mu);
        return;
    }

    BOOL sizeOrFpsChanged = (width != s->width || height != s->height || fps != s->fps);
    BOOL codecChanged = (normCodec != s->requested_codec_id);
    if (codecChanged || sizeOrFpsChanged) {
        // Create new VT session before swapping so a transient VT init failure never blacks out the working encoder.
        int prevCodec = s->codec_id;
        s->codec_id = normCodec;
        VTCompressionSessionRef newVT = lp_vt_create_session(s, normCodec, width, height, fps, bitrate_kbps);
        if (!newVT) {
            s->codec_id = prevCodec;
            pthread_mutex_unlock(&s->mu);
            return;
        }
        VTCompressionSessionRef oldVT = s->vt;
        s->requested_codec_id = normCodec;
        s->width = width;
        s->height = height;
        s->fps = fps;
        s->bitrate_kbps = bitrate_kbps;
        atomic_store(&s->cur_width, width);
        atomic_store(&s->cur_height, height);
        s->vt = newVT;
        atomic_store(&s->force_keyframe, 1);

        int capAudio = s->capture_audio;
        id streamObj = nil;
        if (@available(macOS 12.3, *)) {
            if (sizeOrFpsChanged && s->sc_stream) {
                streamObj = (__bridge SCStream *)s->sc_stream;
            }
        }
        pthread_mutex_unlock(&s->mu);

        if (oldVT) {
            VTCompressionSessionInvalidate(oldVT);
            CFRelease(oldVT);
        }

        if (@available(macOS 12.3, *)) {
            if (streamObj) {
                @autoreleasepool {
                    SCStream *stream = (SCStream *)streamObj;
                    SCStreamConfiguration *cfg = [[SCStreamConfiguration alloc] init];
                    cfg.width = (size_t)width;
                    cfg.height = (size_t)height;
                    cfg.minimumFrameInterval = CMTimeMake(1, fps);
                    cfg.pixelFormat = kCVPixelFormatType_420YpCbCr8BiPlanarVideoRange;
                    cfg.queueDepth = 3;
                    cfg.showsCursor = YES;
                    if (@available(macOS 13.0, *)) {
                        if (capAudio) {
                            cfg.capturesAudio = YES;
                            cfg.excludesCurrentProcessAudio = YES;
                            cfg.sampleRate = 48000;
                            cfg.channelCount = 2;
                        }
                    }
                    [stream updateConfiguration:cfg completionHandler:^(NSError *error) {
                        (void)error;
                    }];
                }
            }
        }
        return;
    }

    if (bitrate_kbps != s->bitrate_kbps) {
        s->bitrate_kbps = bitrate_kbps;
        lp_vt_apply_bitrate(s->vt, bitrate_kbps);
    }
    pthread_mutex_unlock(&s->mu);
}

void lp_darwin_session_force_keyframe(lp_darwin_session_t *s) {
    if (!s || atomic_load(&s->stopped) != 0) return;
    atomic_store(&s->force_keyframe, 1);
}

void lp_darwin_session_stop(lp_darwin_session_t *s) {
    if (!s) return;
    atomic_store(&s->stopped, 1);

    void *rawStream = NULL;
    void *rawDelegate = NULL;
    void *rawVQ = NULL;
    void *rawAQ = NULL;

    pthread_mutex_lock(&s->mu);
    rawStream = s->sc_stream;
    s->sc_stream = NULL;
    rawDelegate = s->sc_delegate;
    s->sc_delegate = NULL;
    rawVQ = s->video_queue;
    s->video_queue = NULL;
    rawAQ = s->audio_queue;
    s->audio_queue = NULL;
    pthread_mutex_unlock(&s->mu);

    if (@available(macOS 12.3, *)) {
        // Detach delegate session pointer atomically BEFORE stopping stream and draining queues.
        if (rawDelegate) {
            @autoreleasepool {
                LPDarwinStreamDelegate *del = (__bridge_transfer LPDarwinStreamDelegate *)rawDelegate;
                [del setSessionPtr:NULL];
            }
        }
        if (rawStream) {
            @autoreleasepool {
                SCStream *stream = (__bridge_transfer SCStream *)rawStream;
                dispatch_semaphore_t stopSem = dispatch_semaphore_create(0);
                [stream stopCaptureWithCompletionHandler:^(NSError *error) {
                    (void)error;
                    dispatch_semaphore_signal(stopSem);
                }];
                dispatch_semaphore_wait(stopSem, dispatch_time(DISPATCH_TIME_NOW, 1500 * NSEC_PER_MSEC));
            }
        }
    }

    // Drain serial dispatch queues before destroying VT session & freeing s.
    if (rawVQ) {
        @autoreleasepool {
            dispatch_queue_t vq = (__bridge_transfer dispatch_queue_t)rawVQ;
            dispatch_sync(vq, ^{});
        }
    }
    if (rawAQ) {
        @autoreleasepool {
            dispatch_queue_t aq = (__bridge_transfer dispatch_queue_t)rawAQ;
            dispatch_sync(aq, ^{});
        }
    }

    pthread_mutex_lock(&s->mu);
    VTCompressionSessionRef vt = s->vt;
    s->vt = NULL;
    pthread_mutex_unlock(&s->mu);

    if (vt) {
        VTCompressionSessionCompleteFrames(vt, kCMTimeInvalid);
        VTCompressionSessionInvalidate(vt);
        CFRelease(vt);
    }
    pthread_mutex_destroy(&s->mu);
    free(s);
}
