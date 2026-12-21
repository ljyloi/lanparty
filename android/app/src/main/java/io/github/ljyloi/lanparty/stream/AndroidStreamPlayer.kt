package io.github.ljyloi.lanparty.stream

import android.media.AudioAttributes
import android.media.AudioFormat
import android.media.AudioTrack
import android.media.MediaCodec
import android.media.MediaCodecList
import android.media.MediaFormat
import android.os.Build
import android.view.Surface
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import org.json.JSONObject
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicBoolean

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

/**
 * AndroidStreamPlayer decodes incoming P2P live stream video access units (Annex-B H.264/HEVC or
 * AV1 OBU) directly onto a Surface via Android MediaCodec hardware acceleration, and plays decoded
 * 48 kHz stereo PCM16 game audio via low-latency AudioTrack.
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
    private var videoWidth: Int = 1280
    @Volatile
    private var videoHeight: Int = 720
    @Volatile
    private var muted: Boolean = false

    private var codec: MediaCodec? = null
    private var activeCodecName: String = ""
    private var waitingForKeyframe: Boolean = true
    private var configuredSurface: Surface? = null
    private val queueDropped = AtomicBoolean(false)

    private var audioTrack: AudioTrack? = null
    private var audioRate: Int = 0
    private var audioChannels: Int = 0

    private val _syntheticFrame = MutableStateFlow<SyntheticFrameUi?>(null)
    val syntheticFrame: StateFlow<SyntheticFrameUi?> = _syntheticFrame.asStateFlow()

    private val _decodeStatus = MutableStateFlow("")
    val decodeStatus: StateFlow<String> = _decodeStatus.asStateFlow()

    fun updateExpectedDimensions(width: Int, height: Int) {
        if (width >= 320 && height >= 180) {
            videoWidth = width
            videoHeight = height
        }
    }

    fun attachSurface(newSurface: Surface?) {
        synchronized(videoLock) {
            if (surface === newSurface) {
                return
            }
            surface = newSurface
            waitingForKeyframe = true
            releaseCodecLocked()
        }
    }

    fun detachSurface(oldSurface: Surface? = null) {
        synchronized(videoLock) {
            if (oldSurface != null && surface !== oldSurface) {
                return
            }
            surface = null
            waitingForKeyframe = true
            releaseCodecLocked()
        }
    }

    fun setMuted(isMuted: Boolean) {
        muted = isMuted
        if (isMuted) {
            audioQueue.clear()
        }
    }

    fun stopPlayback() {
        videoQueue.clear()
        audioQueue.clear()
        queueDropped.set(false)
        _syntheticFrame.value = null
        _decodeStatus.value = ""
        videoExecutor.execute {
            synchronized(videoLock) {
                waitingForKeyframe = true
                releaseCodecLocked()
            }
        }
        audioExecutor.execute {
            releaseAudioTrack()
        }
    }

    fun submitVideoFrame(codecName: String, isKey: Boolean, frameId: Long, timestampUs: Long, payload: ByteArray) {
        if (payload.isEmpty()) return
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
        if (muted || pcm16LE.isEmpty()) return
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
            val obj = JSONObject(String(payload, Charsets.UTF_8))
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

    private fun drainVideoQueue() {
        try {
            while (true) {
                val frame = videoQueue.poll() ?: break
                decodeOneFrame(frame)
            }
        } finally {
            videoWorkerScheduled.set(false)
            if (videoQueue.isNotEmpty() && videoWorkerScheduled.compareAndSet(false, true)) {
                videoExecutor.execute { drainVideoQueue() }
            }
        }
    }

    private fun drainCodecOutputsLocked(mc: MediaCodec) {
        val info = MediaCodec.BufferInfo()
        while (true) {
            val outIdx = mc.dequeueOutputBuffer(info, 0L)
            if (outIdx >= 0) {
                mc.releaseOutputBuffer(outIdx, true)
            } else if (outIdx == MediaCodec.INFO_OUTPUT_FORMAT_CHANGED) {
                val fmt = mc.outputFormat
                if (fmt.containsKey(MediaFormat.KEY_WIDTH) && fmt.containsKey(MediaFormat.KEY_HEIGHT)) {
                    val w = fmt.getInteger(MediaFormat.KEY_WIDTH)
                    val h = fmt.getInteger(MediaFormat.KEY_HEIGHT)
                    if (w > 0 && h > 0) {
                        videoWidth = w
                        videoHeight = h
                    }
                }
            } else {
                break
            }
        }
    }

    private fun decodeOneFrame(frame: QueuedVideoFrame) {
        synchronized(videoLock) {
            val targetSurface = surface
            if (targetSurface == null || !targetSurface.isValid) {
                waitingForKeyframe = true
                return
            }

            if (queueDropped.getAndSet(false) && !frame.isKey) {
                waitingForKeyframe = true
            }

            val mime = codecToMime(frame.codec) ?: return
            val needsReconfigure = codec == null ||
                activeCodecName != frame.codec ||
                configuredSurface !== targetSurface

            if (needsReconfigure) {
                if (!frame.isKey) {
                    waitingForKeyframe = true
                    return
                }
                if (!configureCodecLocked(frame.codec, mime, targetSurface)) {
                    waitingForKeyframe = true
                    return
                }
            } else if (waitingForKeyframe && !frame.isKey) {
                return
            }

            val mc = codec ?: return
            try {
                // Drain ready outputs first so hardware buffer pools do not starve input dequeue.
                drainCodecOutputsLocked(mc)

                val waitUs = if (frame.isKey) 50_000L else 10_000L
                val inIdx = mc.dequeueInputBuffer(waitUs)
                if (inIdx < 0) {
                    waitingForKeyframe = true
                    return
                }
                val inBuf = mc.getInputBuffer(inIdx)
                if (inBuf == null || frame.payload.size > inBuf.capacity()) {
                    mc.queueInputBuffer(inIdx, 0, 0, 0L, 0)
                    waitingForKeyframe = true
                    return
                }
                inBuf.clear()
                inBuf.put(frame.payload)
                val flags = if (frame.isKey) MediaCodec.BUFFER_FLAG_KEY_FRAME else 0
                mc.queueInputBuffer(inIdx, 0, frame.payload.size, frame.timestampUs, flags)
                if (frame.isKey) {
                    waitingForKeyframe = false
                }

                drainCodecOutputsLocked(mc)
            } catch (e: Exception) {
                _decodeStatus.value = "解码恢复中 (${e.javaClass.simpleName})"
                waitingForKeyframe = true
                releaseCodecLocked()
            }
        }
    }

    private fun configureCodecLocked(codecName: String, mime: String, targetSurface: Surface): Boolean {
        releaseCodecLocked()
        return try {
            val mc = MediaCodec.createDecoderByType(mime)
            val w = videoWidth.coerceIn(320, 3840)
            val h = videoHeight.coerceIn(180, 2160)
            val format = MediaFormat.createVideoFormat(mime, w, h)
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.R) {
                format.setInteger(MediaFormat.KEY_LOW_LATENCY, 1)
            }
            mc.configure(format, targetSurface, null, 0)
            mc.start()
            codec = mc
            activeCodecName = codecName
            configuredSurface = targetSurface
            _decodeStatus.value = "MediaCodec ${codecName.uppercase()} 硬解"
            true
        } catch (e: Exception) {
            _decodeStatus.value = "解码器初始化失败：${e.message ?: codecName}"
            releaseCodecLocked()
            false
        }
    }

    private fun releaseCodecLocked() {
        val mc = codec
        codec = null
        activeCodecName = ""
        configuredSurface = null
        if (mc != null) {
            runCatching { mc.stop() }
            runCatching { mc.release() }
        }
    }

    private fun drainAudioQueue() {
        try {
            while (true) {
                val chunk = audioQueue.poll() ?: break
                if (muted) continue
                val track = ensureAudioTrack(chunk.sampleRate, chunk.channels) ?: continue
                runCatching {
                    track.write(chunk.pcm16LE, 0, chunk.pcm16LE.size)
                }
            }
        } finally {
            audioWorkerScheduled.set(false)
            if (audioQueue.isNotEmpty() && audioWorkerScheduled.compareAndSet(false, true)) {
                audioExecutor.execute { drainAudioQueue() }
            }
        }
    }

    private fun ensureAudioTrack(sampleRate: Int, channels: Int): AudioTrack? {
        val sr = if (sampleRate > 0) sampleRate else 48000
        val ch = if (channels == 1) 1 else 2
        if (audioTrack != null && audioRate == sr && audioChannels == ch) {
            return audioTrack
        }
        releaseAudioTrack()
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
            val track = builder.build()
            track.play()
            audioTrack = track
            audioRate = sr
            audioChannels = ch
            track
        } catch (_: Exception) {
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
                        val isHw = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
                            info.isHardwareAccelerated && !info.isSoftwareOnly
                        } else {
                            val name = info.name.lowercase()
                            !name.startsWith("omx.google.") && !name.startsWith("c2.android.")
                        }
                        if (isHw) hw.add(id) else sw.add(id)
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
