package io.github.ljyloi.lanparty.stream

import android.graphics.SurfaceTexture
import android.media.AudioAttributes
import android.media.AudioFormat
import android.media.AudioTrack
import android.media.MediaCodec
import android.media.MediaCodecInfo
import android.media.MediaCodecList
import android.media.MediaFormat
import android.os.Build
import android.view.Surface
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import org.json.JSONObject
import java.nio.ByteBuffer
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong

data class SyntheticFrameUi(
    val frameId: Long = 0L,
    val width: Int = 1280,
    val height: Int = 720,
    val fps: Int = 30,
    val bitrateKbps: Int = 2500,
    val isKeyframe: Boolean = false,
    val label: String = "LANParty Live Stream",
)

data class DecoderCapabilities(
    val hwCsv: String,
    val swCsv: String,
    val summary: String,
)

private data class QueuedVideoFrame(
    val codec: String,
    val isKey: Boolean,
    val frameId: Long,
    val timestampUs: Long,
    val payload: ByteArray,
)

private data class QueuedAudioChunk(
    val sampleRate: Int,
    val channels: Int,
    val pcm16LE: ByteArray,
)

private data class DecoderCandidate(
    val name: String,
    val isHardware: Boolean,
    val supportsLowLatency: Boolean,
    val supportsAdaptivePlayback: Boolean,
)

/**
 * AndroidStreamPlayer decodes incoming P2P live stream video access units (Annex-B H.264/HEVC or
 * AV1 OBU) directly onto a TextureView Surface via Android MediaCodec hardware acceleration (with
 * automatic CSD extraction, dynamic input buffer sizing, 64-bit PTS unwrap, and SW fallback), and
 * plays decoded 48 kHz stereo PCM16 game audio via non-blocking low-latency AudioTrack.
 */
class AndroidStreamPlayer {
    private val videoLock = Any()
    private val videoQueue = ArrayBlockingQueue<QueuedVideoFrame>(8)
    private val videoExecutor = Executors.newSingleThreadExecutor { r ->
        Thread(r, "lanparty-stream-video").apply { isDaemon = true }
    }
    private val videoWorkerScheduled = AtomicBoolean(false)

    private val audioQueue = ArrayBlockingQueue<QueuedAudioChunk>(12)
    private val audioExecutor = Executors.newSingleThreadExecutor { r ->
        Thread(r, "lanparty-stream-audio").apply { isDaemon = true }
    }
    private val audioWorkerScheduled = AtomicBoolean(false)

    @Volatile
    private var surface: Surface? = null
    @Volatile
    private var expectedWidth: Int = 1280
    @Volatile
    private var expectedHeight: Int = 720
    @Volatile
    private var decodedWidth: Int = 0
    @Volatile
    private var decodedHeight: Int = 0

    private val playbackActive = AtomicBoolean(false)
    private val playbackEpoch = AtomicLong(0L)
    private val queueDropped = AtomicBoolean(false)

    private var codec: MediaCodec? = null
    private var activeCodecName: String = ""
    private var waitingForKeyframe: Boolean = true
    private var needsCodecFlush: Boolean = false
    private var lastFedFrameId: Long = -1L
    private var configuredSurface: Surface? = null
    private var configuredMaxInputSize: Int = 0
    private var configuredWidth: Int = 0
    private var configuredHeight: Int = 0
    private var configuredMaxWidth: Int = 0
    private var configuredMaxHeight: Int = 0
    private var configuredAdaptive: Boolean = false
    private var lastRawTsUs: Long = -1L
    private var tsWrapEpoch: Long = 0L

    private var audioTrack: AudioTrack? = null
    private var audioRate: Int = 0
    private var audioChannels: Int = 0

    private val _syntheticFrame = MutableStateFlow<SyntheticFrameUi?>(null)
    val syntheticFrame: StateFlow<SyntheticFrameUi?> = _syntheticFrame.asStateFlow()

    private val _decodeStatus = MutableStateFlow("")
    val decodeStatus: StateFlow<String> = _decodeStatus.asStateFlow()

    private val _muted = MutableStateFlow(false)
    val muted: StateFlow<Boolean> = _muted.asStateFlow()

    private val _videoAspectRatio = MutableStateFlow(16f / 9f)
    val videoAspectRatio: StateFlow<Float> = _videoAspectRatio.asStateFlow()

    fun updateExpectedDimensions(width: Int, height: Int) {
        if (width >= 320 && height >= 180) {
            expectedWidth = width
            expectedHeight = height
            if (decodedWidth == 0 || decodedHeight == 0) {
                _videoAspectRatio.value = (width.toFloat() / height.toFloat()).coerceIn(0.5f, 3.0f)
            }
        }
    }

    fun setPlaybackActive(active: Boolean) {
        if (active) {
            if (playbackActive.compareAndSet(false, true)) {
                val startEpoch = playbackEpoch.incrementAndGet()
                // Guarantee clean keyframe sync & frameId/PTS state if stopPlayback() cleanup was
                // superseded by a fast restart before videoExecutor ran.
                videoExecutor.execute {
                    if (playbackEpoch.get() != startEpoch) return@execute
                    synchronized(videoLock) {
                        waitingForKeyframe = true
                        needsCodecFlush = codec != null
                        lastFedFrameId = -1L
                        lastRawTsUs = -1L
                        tsWrapEpoch = 0L
                    }
                }
            }
        } else {
            stopPlayback()
        }
    }

    fun resetForNewStream() {
        videoQueue.clear()
        audioQueue.clear()
        queueDropped.set(false)
        decodedWidth = 0
        decodedHeight = 0
        videoExecutor.execute {
            synchronized(videoLock) {
                waitingForKeyframe = true
                releaseCodecLocked()
            }
        }
    }

    fun attachSurface(newSurface: Surface?) {
        videoExecutor.execute {
            synchronized(videoLock) {
                if (surface === newSurface) {
                    return@execute
                }
                surface = newSurface
                val mc = codec
                if (newSurface != null && newSurface.isValid && mc != null) {
                    // Seamless Surface handoff (e.g. inline <-> fullscreen toggle) without tearing
                    // down MediaCodec or waiting up to 2s for the next GOP keyframe.
                    val switched = runCatching {
                        mc.setOutputSurface(newSurface)
                        configuredSurface = newSurface
                    }.isSuccess
                    if (switched) {
                        return@execute
                    }
                }
                waitingForKeyframe = true
                releaseCodecLocked()
            }
        }
    }

    /**
     * Asynchronously detaches the Surface (and optionally releases the Surface & SurfaceTexture)
     * on the decoder thread so Android's Main UI thread never stalls during TextureView teardown.
     * Never detaches an active, unrelated Surface when oldSurface is null.
     */
    fun detachSurfaceAsync(
        oldSurface: Surface?,
        oldTexture: SurfaceTexture? = null,
        releaseSurface: Boolean = true,
    ) {
        videoExecutor.execute {
            synchronized(videoLock) {
                if (oldSurface != null && surface === oldSurface) {
                    surface = null
                    waitingForKeyframe = true
                    releaseCodecLocked()
                }
            }
            if (releaseSurface) {
                runCatching { oldSurface?.release() }
            }
            runCatching { oldTexture?.release() }
        }
    }

    fun setMuted(isMuted: Boolean) {
        _muted.value = isMuted
        if (isMuted) {
            audioQueue.clear()
            audioExecutor.execute {
                val t = audioTrack
                if (t != null) {
                    runCatching { t.pause() }
                    runCatching { t.flush() }
                }
            }
        } else {
            audioExecutor.execute {
                val t = audioTrack
                if (t != null && playbackActive.get()) {
                    runCatching { t.play() }
                }
            }
        }
    }

    fun stopPlayback() {
        playbackActive.set(false)
        val stopEpoch = playbackEpoch.incrementAndGet()
        videoQueue.clear()
        audioQueue.clear()
        queueDropped.set(false)
        _syntheticFrame.value = null
        _decodeStatus.value = ""
        videoExecutor.execute {
            if (playbackEpoch.get() != stopEpoch) return@execute
            synchronized(videoLock) {
                if (playbackEpoch.get() != stopEpoch) return@synchronized
                waitingForKeyframe = true
                releaseCodecLocked()
            }
        }
        audioExecutor.execute {
            if (playbackEpoch.get() != stopEpoch) return@execute
            releaseAudioTrack()
        }
    }

    fun submitVideoFrame(codecName: String, isKey: Boolean, frameId: Long, timestampUs: Long, payload: ByteArray) {
        if (!playbackActive.get() || payload.isEmpty()) return
        val norm = codecName.lowercase()
        if (norm == "synthetic") {
            parseSyntheticFrame(payload, frameId, isKey)
            return
        }
        if (_syntheticFrame.value != null) {
            _syntheticFrame.value = null
        }

        // Keep latency bounded: if decoder lags, drop stale frames and re-sync on the next keyframe.
        if (videoQueue.remainingCapacity() == 0) {
            if (isKey) {
                videoQueue.clear()
            } else {
                videoQueue.poll()
                queueDropped.set(true)
            }
        }
        if (!videoQueue.offer(QueuedVideoFrame(norm, isKey, frameId, timestampUs, payload))) {
            queueDropped.set(true)
        }
        if (videoWorkerScheduled.compareAndSet(false, true)) {
            videoExecutor.execute { drainVideoQueue() }
        }
    }

    fun submitAudioPcm(sampleRate: Int, channels: Int, pcm16LE: ByteArray) {
        if (!playbackActive.get() || _muted.value || pcm16LE.isEmpty()) return
        if (audioQueue.remainingCapacity() == 0) {
            audioQueue.poll()
        }
        audioQueue.offer(QueuedAudioChunk(sampleRate, channels, pcm16LE))
        if (audioWorkerScheduled.compareAndSet(false, true)) {
            audioExecutor.execute { drainAudioQueue() }
        }
    }

    private fun parseSyntheticFrame(payload: ByteArray, frameId: Long, isKey: Boolean) {
        try {
            // SyntheticSource frames are encoded as [4-byte BE metaLen][UTF-8 JSON][zero padding].
            val jsonStr = when {
                payload.size >= 6 -> {
                    val metaLen = ((payload[0].toInt() and 0xFF) shl 24) or
                        ((payload[1].toInt() and 0xFF) shl 16) or
                        ((payload[2].toInt() and 0xFF) shl 8) or
                        (payload[3].toInt() and 0xFF)
                    if (metaLen in 2..(payload.size - 4) && payload[4] == '{'.code.toByte()) {
                        String(payload, 4, metaLen, Charsets.UTF_8)
                    } else if (payload[0] == '{'.code.toByte()) {
                        String(payload, Charsets.UTF_8)
                    } else {
                        return
                    }
                }
                payload.isNotEmpty() && payload[0] == '{'.code.toByte() -> String(payload, Charsets.UTF_8)
                else -> return
            }
            val obj = JSONObject(jsonStr)
            _syntheticFrame.value = SyntheticFrameUi(
                frameId = obj.optLong("frame_id", frameId),
                width = obj.optInt("width", 1280),
                height = obj.optInt("height", 720),
                fps = obj.optInt("fps", 30),
                bitrateKbps = obj.optInt("bitrate_kbps", 2500),
                isKeyframe = obj.optBoolean("is_keyframe", isKey),
                label = obj.optString("label", "LANParty Stage-1 测试流"),
            )
            _decodeStatus.value = "Stage-1 联调测试流"
        } catch (_: Exception) {
        }
    }

    private fun unwrapTimestampUsLocked(rawTsUs: Long): Long {
        val raw = rawTsUs and 0xFFFFFFFFL
        if (lastRawTsUs >= 0L && raw + 0x40000000L < lastRawTsUs) {
            tsWrapEpoch += 0x100000000L
        }
        lastRawTsUs = raw
        return tsWrapEpoch + raw
    }

    private fun drainVideoQueue() {
        try {
            while (playbackActive.get()) {
                val frame = videoQueue.poll() ?: break
                decodeOneFrame(frame)
            }
        } finally {
            videoWorkerScheduled.set(false)
            if (playbackActive.get() && videoQueue.isNotEmpty() && videoWorkerScheduled.compareAndSet(false, true)) {
                videoExecutor.execute { drainVideoQueue() }
            }
        }
    }

    private fun drainCodecOutputsLocked(mc: MediaCodec, firstWaitUs: Long = 0L) {
        val info = MediaCodec.BufferInfo()
        var timeoutUs = firstWaitUs
        while (true) {
            val outIdx = mc.dequeueOutputBuffer(info, timeoutUs)
            timeoutUs = 0L
            if (outIdx >= 0) {
                mc.releaseOutputBuffer(outIdx, true)
            } else if (outIdx == MediaCodec.INFO_OUTPUT_FORMAT_CHANGED) {
                val fmt = mc.outputFormat
                val w = if (fmt.containsKey("crop-right") && fmt.containsKey("crop-left")) {
                    fmt.getInteger("crop-right") - fmt.getInteger("crop-left") + 1
                } else if (fmt.containsKey(MediaFormat.KEY_WIDTH)) {
                    fmt.getInteger(MediaFormat.KEY_WIDTH)
                } else {
                    0
                }
                val h = if (fmt.containsKey("crop-bottom") && fmt.containsKey("crop-top")) {
                    fmt.getInteger("crop-bottom") - fmt.getInteger("crop-top") + 1
                } else if (fmt.containsKey(MediaFormat.KEY_HEIGHT)) {
                    fmt.getInteger(MediaFormat.KEY_HEIGHT)
                } else {
                    0
                }
                if (w > 0 && h > 0) {
                    decodedWidth = w
                    decodedHeight = h
                    _videoAspectRatio.value = (w.toFloat() / h.toFloat()).coerceIn(0.5f, 3.0f)
                }
            } else {
                break
            }
        }
    }

    private fun decodeOneFrame(frame: QueuedVideoFrame) {
        synchronized(videoLock) {
            if (!playbackActive.get()) return
            val targetSurface = surface
            if (targetSurface == null || !targetSurface.isValid) {
                waitingForKeyframe = true
                return
            }

            if (queueDropped.getAndSet(false) && !frame.isKey) {
                waitingForKeyframe = true
                needsCodecFlush = true
            }
            // If an intermediate frame was lost or stream restarted backwards, never feed a broken
            // delta frame into MediaCodec; resync cleanly on the next IDR keyframe.
            if (!frame.isKey && !waitingForKeyframe && lastFedFrameId > 0L && frame.frameId != lastFedFrameId + 1L) {
                waitingForKeyframe = true
                needsCodecFlush = true
                return
            }

            val mime = codecToMime(frame.codec) ?: return
            for (attempt in 0..1) {
                val exceedsAdaptiveMax = configuredAdaptive &&
                    decodedWidth > 0 && decodedHeight > 0 &&
                    (decodedWidth > configuredMaxWidth || decodedHeight > configuredMaxHeight)
                val needsReconfigure = codec == null ||
                    activeCodecName != frame.codec ||
                    configuredSurface !== targetSurface ||
                    (frame.isKey && (frame.payload.size > configuredMaxInputSize || exceedsAdaptiveMax))

                if (needsReconfigure) {
                    if (!frame.isKey) {
                        waitingForKeyframe = true
                        return
                    }
                    if (!configureCodecLocked(frame.codec, mime, targetSurface, frame.payload)) {
                        waitingForKeyframe = true
                        return
                    }
                } else if (waitingForKeyframe && !frame.isKey) {
                    return
                }

                var mc = codec ?: return
                try {
                    if (frame.isKey && needsCodecFlush && !needsReconfigure) {
                        runCatching { mc.flush() }
                        needsCodecFlush = false
                    }
                    // Drain ready outputs first so hardware buffer pools do not starve input dequeue.
                    drainCodecOutputsLocked(mc, 0L)

                    val waitUs = if (frame.isKey) 50_000L else 10_000L
                    var inIdx = mc.dequeueInputBuffer(waitUs)
                    if (inIdx < 0) {
                        drainCodecOutputsLocked(mc, 5_000L)
                        inIdx = mc.dequeueInputBuffer(if (frame.isKey) 30_000L else 10_000L)
                    }
                    if (inIdx < 0) {
                        waitingForKeyframe = true
                        needsCodecFlush = true
                        return
                    }
                    var inBuf = mc.getInputBuffer(inIdx)
                    if (inBuf == null || frame.payload.size > inBuf.capacity()) {
                        mc.queueInputBuffer(inIdx, 0, 0, 0L, 0)
                        if (frame.isKey && configureCodecLocked(frame.codec, mime, targetSurface, frame.payload, frame.payload.size * 2)) {
                            mc = codec ?: return
                            inIdx = mc.dequeueInputBuffer(50_000L)
                            inBuf = if (inIdx >= 0) mc.getInputBuffer(inIdx) else null
                            if (inIdx < 0 || inBuf == null || frame.payload.size > inBuf.capacity()) {
                                if (inIdx >= 0) mc.queueInputBuffer(inIdx, 0, 0, 0L, 0)
                                waitingForKeyframe = true
                                return
                            }
                        } else {
                            waitingForKeyframe = true
                            return
                        }
                    }
                    inBuf.clear()
                    inBuf.put(frame.payload)
                    val flags = if (frame.isKey) MediaCodec.BUFFER_FLAG_KEY_FRAME else 0
                    val ptsUs = unwrapTimestampUsLocked(frame.timestampUs)
                    mc.queueInputBuffer(inIdx, 0, frame.payload.size, ptsUs, flags)
                    if (frame.frameId > 0L) {
                        lastFedFrameId = frame.frameId
                    }
                    if (frame.isKey) {
                        waitingForKeyframe = false
                        needsCodecFlush = false
                    }

                    // Short 3ms wait lets fast HW decoders present this frame immediately instead of
                    // sitting until the next frame arrives 16-33ms later.
                    drainCodecOutputsLocked(mc, 3_000L)
                    return
                } catch (e: Exception) {
                    _decodeStatus.value = "解码恢复中 (${e.javaClass.simpleName})"
                    waitingForKeyframe = true
                    releaseCodecLocked()
                    if (!frame.isKey || attempt == 1) {
                        return
                    }
                }
            }
        }
    }

    private fun configureCodecLocked(
        codecName: String,
        mime: String,
        targetSurface: Surface,
        keyframePayload: ByteArray,
        minInputOverride: Int = 0,
    ): Boolean {
        releaseCodecLocked()
        val rawW = if (decodedWidth >= 320) decodedWidth else expectedWidth
        val rawH = if (decodedHeight >= 180) decodedHeight else expectedHeight
        val w = rawW.coerceIn(320, 3840)
        val h = rawH.coerceIn(180, 2160)
        val maxInput = maxOf(minInputOverride, keyframePayload.size * 2, w * h * 3 / 2, 1024 * 1024)
        val candidates = findDecoderCandidates(mime)

        for (cand in candidates) {
            val attempts = if (cand.supportsLowLatency && Build.VERSION.SDK_INT >= Build.VERSION_CODES.R) {
                listOf(true, false)
            } else {
                listOf(false)
            }
            for (useLowLatency in attempts) {
                var mc: MediaCodec? = null
                try {
                    mc = MediaCodec.createByCodecName(cand.name)
                    val format = buildVideoFormat(
                        codecName,
                        mime,
                        w,
                        h,
                        maxInput,
                        keyframePayload,
                        useLowLatency,
                        cand.supportsAdaptivePlayback,
                    )
                    mc.configure(format, targetSurface, null, 0)
                    mc.start()
                    codec = mc
                    activeCodecName = codecName
                    configuredSurface = targetSurface
                    configuredMaxInputSize = maxInput
                    configuredWidth = w
                    configuredHeight = h
                    configuredMaxWidth = maxOf(w, 1920)
                    configuredMaxHeight = maxOf(h, 1080)
                    configuredAdaptive = cand.supportsAdaptivePlayback
                    val tier = if (cand.isHardware) "硬解" else "软解"
                    _decodeStatus.value = "MediaCodec ${codecName.uppercase()} $tier"
                    return true
                } catch (_: Exception) {
                    runCatching { mc?.release() }
                }
            }
        }

        // Last-resort fallback to platform default decoder without low-latency hints.
        var mc: MediaCodec? = null
        return try {
            mc = MediaCodec.createDecoderByType(mime)
            val format = buildVideoFormat(codecName, mime, w, h, maxInput, keyframePayload, false, false)
            mc.configure(format, targetSurface, null, 0)
            mc.start()
            codec = mc
            activeCodecName = codecName
            configuredSurface = targetSurface
            configuredMaxInputSize = maxInput
            configuredWidth = w
            configuredHeight = h
            configuredAdaptive = false
            _decodeStatus.value = "MediaCodec ${codecName.uppercase()}"
            true
        } catch (e: Exception) {
            runCatching { mc?.release() }
            _decodeStatus.value = "解码器初始化失败：${e.message ?: codecName}"
            releaseCodecLocked()
            false
        }
    }

    private fun buildVideoFormat(
        codecName: String,
        mime: String,
        width: Int,
        height: Int,
        maxInputSize: Int,
        keyframePayload: ByteArray,
        useLowLatency: Boolean,
        supportsAdaptive: Boolean,
    ): MediaFormat {
        val format = MediaFormat.createVideoFormat(mime, width, height)
        format.setInteger(MediaFormat.KEY_MAX_INPUT_SIZE, maxInputSize)
        if (supportsAdaptive) {
            format.setInteger(MediaFormat.KEY_MAX_WIDTH, maxOf(width, 1920))
            format.setInteger(MediaFormat.KEY_MAX_HEIGHT, maxOf(height, 1080))
        }
        if (useLowLatency && Build.VERSION.SDK_INT >= Build.VERSION_CODES.R) {
            format.setInteger(MediaFormat.KEY_LOW_LATENCY, 1)
        }
        // Extract inline Annex-B parameter sets (SPS/PPS or VPS/SPS/PPS) into csd-0/csd-1 so
        // older API 24-29 OMX hardware decoders configure cleanly on first keyframe.
        if (codecName == "h264") {
            val (sps, pps) = extractH264ParameterSets(keyframePayload)
            if (sps != null && pps != null) {
                format.setByteBuffer("csd-0", ByteBuffer.wrap(sps))
                format.setByteBuffer("csd-1", ByteBuffer.wrap(pps))
            }
        } else if (codecName == "hevc") {
            val csd = extractHevcParameterSets(keyframePayload)
            if (csd != null) format.setByteBuffer("csd-0", ByteBuffer.wrap(csd))
        }
        return format
    }

    private fun releaseCodecLocked() {
        val mc = codec
        codec = null
        activeCodecName = ""
        configuredSurface = null
        configuredMaxInputSize = 0
        configuredWidth = 0
        configuredHeight = 0
        configuredMaxWidth = 0
        configuredMaxHeight = 0
        configuredAdaptive = false
        needsCodecFlush = false
        lastFedFrameId = -1L
        lastRawTsUs = -1L
        tsWrapEpoch = 0L
        if (mc != null) {
            runCatching { mc.stop() }
            runCatching { mc.release() }
        }
    }

    private fun drainAudioQueue() {
        try {
            while (playbackActive.get()) {
                val chunk = audioQueue.poll() ?: break
                if (_muted.value) continue
                val track = ensureAudioTrack(chunk.sampleRate, chunk.channels) ?: continue
                val written = runCatching {
                    track.write(chunk.pcm16LE, 0, chunk.pcm16LE.size, AudioTrack.WRITE_NON_BLOCKING)
                }.getOrDefault(AudioTrack.ERROR_INVALID_OPERATION)
                if (written < 0) {
                    // Device route changed (Bluetooth/USB) or AudioFlinger died; recreate on next chunk.
                    releaseAudioTrack()
                }
            }
        } finally {
            audioWorkerScheduled.set(false)
            if (playbackActive.get() && !_muted.value && audioQueue.isNotEmpty() && audioWorkerScheduled.compareAndSet(false, true)) {
                audioExecutor.execute { drainAudioQueue() }
            }
        }
    }

    private fun ensureAudioTrack(sampleRate: Int, channels: Int): AudioTrack? {
        if (!playbackActive.get() || _muted.value) return null
        val sr = if (sampleRate > 0) sampleRate else 48000
        val ch = if (channels == 1) 1 else 2
        if (audioTrack != null && audioRate == sr && audioChannels == ch) {
            return audioTrack
        }
        releaseAudioTrack()
        var track: AudioTrack? = null
        return try {
            val chMask = if (ch == 1) AudioFormat.CHANNEL_OUT_MONO else AudioFormat.CHANNEL_OUT_STEREO
            val minBuf = AudioTrack.getMinBufferSize(sr, chMask, AudioFormat.ENCODING_PCM_16BIT).coerceAtLeast(3840)
            val builder = AudioTrack.Builder()
                .setAudioAttributes(
                    AudioAttributes.Builder()
                        .setUsage(AudioAttributes.USAGE_MEDIA)
                        .setContentType(AudioAttributes.CONTENT_TYPE_MOVIE)
                        .build()
                )
                .setAudioFormat(
                    AudioFormat.Builder()
                        .setEncoding(AudioFormat.ENCODING_PCM_16BIT)
                        .setSampleRate(sr)
                        .setChannelMask(chMask)
                        .build()
                )
                .setBufferSizeInBytes(minBuf * 2)
                .setTransferMode(AudioTrack.MODE_STREAM)
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
                builder.setPerformanceMode(AudioTrack.PERFORMANCE_MODE_LOW_LATENCY)
            }
            track = builder.build()
            if (track.state != AudioTrack.STATE_INITIALIZED) {
                runCatching { track.release() }
                return null
            }
            track.play()
            audioTrack = track
            audioRate = sr
            audioChannels = ch
            track
        } catch (_: Exception) {
            runCatching { track?.release() }
            null
        }
    }

    private fun releaseAudioTrack() {
        val t = audioTrack
        audioTrack = null
        audioRate = 0
        audioChannels = 0
        if (t != null) {
            runCatching { t.pause() }
            runCatching { t.flush() }
            runCatching { t.release() }
        }
    }

    companion object {
        private fun codecToMime(codecName: String): String? = when (codecName.lowercase()) {
            "h264" -> MediaFormat.MIMETYPE_VIDEO_AVC
            "hevc" -> MediaFormat.MIMETYPE_VIDEO_HEVC
            "av1" -> "video/av01"
            else -> null
        }

        private fun isHardwareDecoder(info: MediaCodecInfo): Boolean {
            return if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
                info.isHardwareAccelerated && !info.isSoftwareOnly
            } else {
                val name = info.name.lowercase()
                !name.startsWith("omx.google.") && !name.startsWith("c2.android.")
            }
        }

        private fun findDecoderCandidates(mime: String): List<DecoderCandidate> {
            val hw = mutableListOf<DecoderCandidate>()
            val sw = mutableListOf<DecoderCandidate>()
            try {
                val list = MediaCodecList(MediaCodecList.REGULAR_CODECS).codecInfos
                for (info in list) {
                    if (info.isEncoder) continue
                    val matchedType = info.supportedTypes.firstOrNull { it.equals(mime, ignoreCase = true) } ?: continue
                    val isHw = isHardwareDecoder(info)
                    val caps = runCatching { info.getCapabilitiesForType(matchedType) }.getOrNull()
                    val lowLat = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.R && caps != null) {
                        runCatching {
                            caps.isFeatureSupported(MediaCodecInfo.CodecCapabilities.FEATURE_LowLatency)
                        }.getOrDefault(false)
                    } else {
                        false
                    }
                    val adaptive = caps?.let {
                        runCatching {
                            it.isFeatureSupported(MediaCodecInfo.CodecCapabilities.FEATURE_AdaptivePlayback)
                        }.getOrDefault(false)
                    } ?: false
                    val cand = DecoderCandidate(info.name, isHw, lowLat, adaptive)
                    if (isHw) hw.add(cand) else sw.add(cand)
                }
            } catch (_: Exception) {
            }
            return hw + sw
        }

        private fun splitAnnexBNalus(data: ByteArray): List<ByteArray> {
            val out = mutableListOf<ByteArray>()
            var pos = 0
            val n = data.size
            fun findStart(from: Int): Pair<Int, Int>? {
                var i = from
                while (i + 2 < n) {
                    if (data[i].toInt() == 0 && data[i + 1].toInt() == 0) {
                        if (data[i + 2].toInt() == 1) return i to 3
                        if (i + 3 < n && data[i + 2].toInt() == 0 && data[i + 3].toInt() == 1) return i to 4
                    }
                    i++
                }
                return null
            }
            var cur = findStart(pos) ?: return out
            while (true) {
                val naluStart = cur.first + cur.second
                val next = findStart(naluStart)
                val naluEnd = next?.first ?: n
                if (naluEnd > naluStart) {
                    out.add(data.copyOfRange(naluStart, naluEnd))
                }
                if (next == null) break
                cur = next
            }
            return out
        }

        private fun withStartCode(nalu: ByteArray): ByteArray {
            val out = ByteArray(4 + nalu.size)
            out[0] = 0
            out[1] = 0
            out[2] = 0
            out[3] = 1
            System.arraycopy(nalu, 0, out, 4, nalu.size)
            return out
        }

        private fun extractH264ParameterSets(annexB: ByteArray): Pair<ByteArray?, ByteArray?> {
            var sps: ByteArray? = null
            var pps: ByteArray? = null
            for (nalu in splitAnnexBNalus(annexB)) {
                if (nalu.isEmpty()) continue
                when (nalu[0].toInt() and 0x1F) {
                    7 -> if (sps == null) sps = withStartCode(nalu)
                    8 -> if (pps == null) pps = withStartCode(nalu)
                }
            }
            return sps to pps
        }

        private fun extractHevcParameterSets(annexB: ByteArray): ByteArray? {
            var vps: ByteArray? = null
            var sps: ByteArray? = null
            var pps: ByteArray? = null
            for (nalu in splitAnnexBNalus(annexB)) {
                if (nalu.size < 2) continue
                when ((nalu[0].toInt() ushr 1) and 0x3F) {
                    32 -> if (vps == null) vps = withStartCode(nalu)
                    33 -> if (sps == null) sps = withStartCode(nalu)
                    34 -> if (pps == null) pps = withStartCode(nalu)
                }
            }
            if (vps == null || sps == null || pps == null) return null
            val out = ByteArray(vps.size + sps.size + pps.size)
            System.arraycopy(vps, 0, out, 0, vps.size)
            System.arraycopy(sps, 0, out, vps.size, sps.size)
            System.arraycopy(pps, 0, out, vps.size + sps.size, pps.size)
            return out
        }

        fun probeDecoderCapabilities(): DecoderCapabilities {
            val hw = linkedSetOf<String>()
            val sw = linkedSetOf<String>()
            val targets = listOf(
                "av1" to "video/av01",
                "hevc" to MediaFormat.MIMETYPE_VIDEO_HEVC,
                "h264" to MediaFormat.MIMETYPE_VIDEO_AVC,
            )
            try {
                val list = MediaCodecList(MediaCodecList.REGULAR_CODECS).codecInfos
                for ((id, mime) in targets) {
                    for (info in list) {
                        if (info.isEncoder) continue
                        if (!info.supportedTypes.any { it.equals(mime, ignoreCase = true) }) continue
                        if (isHardwareDecoder(info)) hw.add(id) else sw.add(id)
                    }
                }
            } catch (_: Exception) {
            }
            if (sw.isEmpty()) {
                sw.add("h264")
            }
            val hwOrder = listOf("av1", "hevc", "h264").filter { it in hw }
            val swOrder = listOf("av1", "hevc", "h264").filter { it in sw }
            val hwLabel = if (hwOrder.isNotEmpty()) hwOrder.joinToString("/") { it.uppercase() } else "无"
            val swLabel = swOrder.joinToString("/") { it.uppercase() }
            return DecoderCapabilities(
                hwCsv = hwOrder.joinToString(","),
                swCsv = swOrder.joinToString(","),
                summary = "MediaCodec 硬解：$hwLabel · 软解：$swLabel",
            )
        }
    }
}
