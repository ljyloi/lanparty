package io.github.ljyloi.lanparty.vpn

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.content.Context
import android.content.Intent
import android.content.pm.ServiceInfo
import android.net.VpnService
import android.os.Build
import android.os.Handler
import android.os.Looper
import androidx.core.app.NotificationCompat
import io.github.ljyloi.lanparty.R
import io.github.ljyloi.lanparty.core.mobile.Callback
import io.github.ljyloi.lanparty.core.mobile.Mobile
import io.github.ljyloi.lanparty.core.mobile.Session
import io.github.ljyloi.lanparty.core.mobile.StreamCallback
import io.github.ljyloi.lanparty.model.ConnectionConfig
import io.github.ljyloi.lanparty.model.JsonParsers
import io.github.ljyloi.lanparty.model.LogLineUi
import io.github.ljyloi.lanparty.model.PingResultUi
import io.github.ljyloi.lanparty.model.StreamStateUi
import io.github.ljyloi.lanparty.model.VpnUiState
import io.github.ljyloi.lanparty.stream.AndroidStreamPlayer
import io.github.ljyloi.lanparty.stream.DecoderCapabilities
import io.github.ljyloi.lanparty.ui.MainActivity
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.update
import org.json.JSONObject
import java.net.Inet4Address
import java.net.InetAddress
import java.text.SimpleDateFormat
import java.util.Date
import java.util.Locale

object VpnStateStore {
    private val _state = MutableStateFlow(VpnUiState())
    val state: StateFlow<VpnUiState> = _state.asStateFlow()

    private val _streamState = MutableStateFlow(StreamStateUi())
    val streamState: StateFlow<StreamStateUi> = _streamState.asStateFlow()

    val streamPlayer: AndroidStreamPlayer = AndroidStreamPlayer()
    val decoderCaps: DecoderCapabilities by lazy { AndroidStreamPlayer.probeDecoderCapabilities() }
    private val controlExecutor = java.util.concurrent.Executors.newSingleThreadExecutor { r ->
        Thread(r, "lanparty-stream-ctrl").apply { isDaemon = true }
    }

    @Volatile
    internal var activeSession: Session? = null
    @Volatile
    private var uiVisible: Boolean = true

    private val timeFmt = SimpleDateFormat("HH:mm:ss", Locale.US)

    fun appendLog(tag: String, message: String) {
        val ts = synchronized(timeFmt) { timeFmt.format(Date()) }
        _state.update { cur ->
            val next = (cur.logs + LogLineUi(ts, tag, message)).takeLast(80)
            cur.copy(logs = next)
        }
    }

    fun updateState(transform: (VpnUiState) -> VpnUiState) {
        _state.update(transform)
    }

    fun updateStreamState(next: StreamStateUi) {
        val prev = _streamState.value
        if (prev.streamId.isNotBlank() && next.streamId.isNotBlank() && prev.streamId != next.streamId) {
            streamPlayer.resetForNewStream()
        }
        if (next.width > 0 && next.height > 0) {
            streamPlayer.updateExpectedDimensions(next.width, next.height)
        }
        val shouldPlay = uiVisible && (next.mode == "watching" || next.mode == "relaying") && !next.pausedByBackground
        streamPlayer.setPlaybackActive(shouldPlay)
        _streamState.value = next
    }

    fun resetStreamState() {
        streamPlayer.stopPlayback()
        _streamState.value = StreamStateUi()
    }

    fun pingVirtualIp(targetIp: String, count: Int = 4): PingResultUi {
        val sess = activeSession ?: throw IllegalStateException("隧道尚未就绪")
        val raw = sess.pingVirtualIP(targetIp, count)
        return JsonParsers.parsePingResult(raw)
    }

    fun watchStream() {
        val sess = activeSession ?: throw IllegalStateException("隧道尚未就绪")
        if (uiVisible) {
            streamPlayer.setPlaybackActive(true)
        }
        try {
            sess.watchStream()
        } catch (e: Throwable) {
            streamPlayer.stopPlayback()
            throw e
        }
    }

    fun leaveStream() {
        streamPlayer.stopPlayback()
        activeSession?.leaveStream()
    }

    fun setStreamRelayAllowed(allow: Boolean) {
        activeSession?.setStreamRelayAllowed(allow)
    }

    fun setStreamVisible(visible: Boolean) {
        uiVisible = visible
        if (!visible) {
            streamPlayer.stopPlayback()
        } else {
            val cur = _streamState.value
            if ((cur.mode == "watching" || cur.mode == "relaying") && !cur.pausedByBackground) {
                streamPlayer.setPlaybackActive(true)
            }
        }
        controlExecutor.execute {
            runCatching { activeSession?.setStreamVisible(visible) }
        }
    }
}

class LanPartyVpnService : VpnService() {

    private val sessionLock = Any()
    private val mainHandler = Handler(Looper.getMainLooper())
    @Volatile
    private var session: Session? = null
    @Volatile
    private var sessionGen: Long = 0L
    @Volatile
    private var lastStartId: Int = 0
    @Volatile
    private var lastNotificationText: String = ""

    override fun onCreate() {
        super.onCreate()
        ensureNotificationChannel()
    }

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        lastStartId = startId
        when (intent?.action) {
            ACTION_STOP -> {
                stopActiveSession()
                return START_NOT_STICKY
            }
            ACTION_START -> {
                startForegroundCompat(buildNotification("正在连接房间..."))
                val cfgJson = intent.getStringExtra(EXTRA_CONFIG_JSON).orEmpty()
                if (cfgJson.isBlank()) {
                    stopForegroundAndSelf(startId)
                    return START_NOT_STICKY
                }
                startNewSession(cfgJson)
            }
        }
        return START_NOT_STICKY
    }

    override fun onRevoke() {
        VpnStateStore.appendLog("vpn", "系统收回了 VPN 权限，正在断开")
        stopActiveSession()
        super.onRevoke()
    }

    override fun onDestroy() {
        stopActiveSession()
        super.onDestroy()
    }

    private fun startNewSession(configJson: String) {
        val prev: Session?
        val myGen: Long
        synchronized(sessionLock) {
            prev = session
            session = null
            myGen = ++sessionGen
            VpnStateStore.activeSession = null
        }
        prev?.stop()
        VpnStateStore.resetStreamState()

        VpnStateStore.updateState { cur ->
            cur.copy(
                running = true,
                signalingState = "connecting",
                roomCode = "",
                virtualIp = "",
                hostIp = "",
                hubIp = "",
                topologyMode = "star",
                topologyRev = 0L,
                isOwner = false,
                isHub = false,
                subnetCidr = "",
                hostPathKind = "",
                hostPathTier = "",
                hostRttMs = 0.0,
                hostHasRtt = false,
                members = emptyList(),
                message = "正在探测网络并连接房间...",
                lastError = "",
            )
        }
        VpnStateStore.appendLog("vpn", "启动 LANParty 核心引擎")

        val scopedCallback = object : Callback {
            override fun openTunnel(virtualIP: String, subnetCIDR: String, mtu: Int): Int =
                this@LanPartyVpnService.openTunnel(myGen, virtualIP, subnetCIDR, mtu)

            override fun closeTunnel() = this@LanPartyVpnService.closeTunnel(myGen)

            override fun onEvent(eventJSON: String) =
                this@LanPartyVpnService.onSessionEvent(myGen, eventJSON)
        }

        val scopedStreamCallback = object : StreamCallback {
            override fun onStreamState(stateJSON: String) {
                synchronized(sessionLock) {
                    if (sessionGen != myGen) return
                    runCatching {
                        VpnStateStore.updateStreamState(JsonParsers.parseStreamState(stateJSON))
                    }
                }
            }

            override fun onVideoFrame(codec: String, isKey: Boolean, frameID: Long, timestampUs: Long, payload: ByteArray) {
                if (sessionGen != myGen) return
                VpnStateStore.streamPlayer.submitVideoFrame(codec, isKey, frameID, timestampUs, payload)
            }

            override fun onAudioPCM(sampleRate: Int, channels: Int, timestampUs: Long, pcm16LE: ByteArray) {
                if (sessionGen != myGen) return
                VpnStateStore.streamPlayer.submitAudioPcm(sampleRate, channels, pcm16LE)
            }
        }

        try {
            val newSession = Mobile.startSession(configJson, scopedCallback)
            val caps = VpnStateStore.decoderCaps
            newSession.setStreamDecoders(caps.hwCsv, caps.swCsv)
            newSession.setStreamCallback(scopedStreamCallback)
            val stale = synchronized(sessionLock) {
                if (sessionGen != myGen) {
                    true
                } else {
                    session = newSession
                    VpnStateStore.activeSession = newSession
                    false
                }
            }
            if (stale) {
                newSession.setStreamCallback(null)
                newSession.stop()
            }
        } catch (e: Exception) {
            val errMsg = e.message ?: "启动失败"
            VpnStateStore.appendLog("error", errMsg)
            var stopGen = -1L
            var stopId = 0
            synchronized(sessionLock) {
                if (sessionGen == myGen) {
                    stopGen = ++sessionGen
                    stopId = lastStartId
                    VpnStateStore.updateState { cur ->
                        cur.copy(
                            running = false,
                            signalingState = "disconnected",
                            roomCode = "",
                            virtualIp = "",
                            hostIp = "",
                            subnetCidr = "",
                            hostPathKind = "",
                            hostPathTier = "",
                            hostRttMs = 0.0,
                            hostHasRtt = false,
                            members = emptyList(),
                            message = "启动失败",
                            lastError = errMsg,
                        )
                    }
                }
            }
            if (stopGen > 0L) {
                scheduleStopForegroundAndSelf(stopGen, stopId)
            }
        }
    }

    private fun stopActiveSession() {
        val current: Session?
        val stopGen: Long
        val stopId: Int
        synchronized(sessionLock) {
            current = session
            session = null
            stopGen = ++sessionGen
            stopId = lastStartId
            VpnStateStore.activeSession = null
            VpnStateStore.resetStreamState()
            VpnStateStore.updateState { cur ->
                cur.copy(
                    running = false,
                    signalingState = "disconnected",
                    roomCode = "",
                    virtualIp = "",
                    hostIp = "",
                    subnetCidr = "",
                    hostPathKind = "",
                    hostPathTier = "",
                    hostRttMs = 0.0,
                    hostHasRtt = false,
                    members = emptyList(),
                    message = "已断开",
                )
            }
        }
        if (current != null) {
            runCatching { current.setStreamCallback(null) }
            current.stop()
        }
        scheduleStopForegroundAndSelf(stopGen, stopId)
    }

    private fun openTunnel(gen: Long, virtualIP: String, subnetCIDR: String, mtu: Int): Int {
        if (synchronized(sessionLock) { sessionGen != gen }) {
            throw IllegalStateException("会话已过期，取消建立旧虚拟网卡")
        }
        val (networkAddr, prefixLen) = parseIpv4Cidr(subnetCIDR)
        val safeMtu = mtu.coerceIn(1200, 1500)

        val builder = Builder()
            .setSession("LANParty")
            .setMtu(safeMtu)
            .addAddress(virtualIP, prefixLen)
            .addRoute(networkAddr, prefixLen)

        // Exclude LANParty itself from VPN routing so signaling WS, STUN, UDP hole punching,
        // and Relay packets always use the real physical Wi-Fi / 5G uplink without looping.
        try {
            builder.addDisallowedApplication(packageName)
        } catch (_: Exception) {
        }

        val pfd = builder.establish()
            ?: throw IllegalStateException("Android VpnService.establish() 返回空句柄，请重新授予 VPN 权限")

        if (synchronized(sessionLock) { sessionGen != gen }) {
            runCatching { pfd.close() }
            throw IllegalStateException("会话已切换，关闭过期虚拟网卡句柄")
        }

        VpnStateStore.appendLog("vpn", "虚拟网卡已就绪：$virtualIP/$prefixLen (MTU=$safeMtu)")
        // Detach FD ownership to Go's FDTUN (closed cleanly when WireGuard engine shuts down).
        return pfd.detachFd()
    }

    private fun closeTunnel(gen: Long) {
        if (synchronized(sessionLock) { sessionGen == gen }) {
            VpnStateStore.appendLog("vpn", "虚拟网卡已关闭")
        }
    }

    private fun onSessionEvent(gen: Long, eventJSON: String) {
        try {
            val evt = JSONObject(eventJSON)
            val type = evt.optString("type")
            if (type == "log") {
                if (synchronized(sessionLock) { sessionGen == gen }) {
                    VpnStateStore.appendLog(
                        evt.optString("tag", "core"),
                        evt.optString("message"),
                    )
                }
                return
            }

            var notifSubtitle: String? = null
            var stopGen = -1L
            var stopId = 0

            synchronized(sessionLock) {
                if (sessionGen != gen) {
                    return
                }
                val snapObj = evt.optJSONObject("snapshot")
                if (snapObj != null) {
                    VpnStateStore.updateState { cur ->
                        JsonParsers.parseSnapshot(snapObj, cur.logs)
                    }
                }
                val latest = VpnStateStore.state.value
                when (type) {
                    "ready", "path", "snapshot", "signaling", "topology" -> {
                        notifSubtitle = buildNotificationText(latest)
                    }
                    "error" -> {
                        val errMsg = evt.optString("message").ifBlank { evt.optString("error") }
                        if (errMsg.isNotBlank()) {
                            VpnStateStore.updateState { cur -> cur.copy(lastError = errMsg) }
                        }
                    }
                    "stopped" -> {
                        val err = evt.optString("error")
                        if (err.isNotBlank()) {
                            VpnStateStore.appendLog("error", err)
                        }
                        session = null
                        VpnStateStore.activeSession = null
                        stopGen = ++sessionGen
                        stopId = lastStartId
                        VpnStateStore.resetStreamState()
                    }
                }
            }

            if (notifSubtitle != null) {
                val text = notifSubtitle!!
                mainHandler.post {
                    if (synchronized(sessionLock) { sessionGen == gen }) {
                        updateNotification(text)
                    }
                }
            }
            if (stopGen > 0L) {
                scheduleStopForegroundAndSelf(stopGen, stopId)
            }
        } catch (_: Exception) {
        }
    }

    private fun buildNotificationText(st: VpnUiState): String {
        if (st.virtualIp.isBlank()) {
            return st.message.ifBlank { "正在连接..." }
        }
        val pathPart = if (st.hostPathKind.isNotBlank()) {
            if (st.hostHasRtt) {
                "${st.hostPathKind} · ${st.hostRttMs.toInt()}ms"
            } else {
                st.hostPathKind
            }
        } else {
            "房间 ${st.roomCode}"
        }
        return "${st.virtualIp} · $pathPart"
    }

    private fun ensureNotificationChannel() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            val mgr = getSystemService(NotificationManager::class.java)
            val channel = NotificationChannel(
                CHANNEL_ID,
                "LANParty 虚拟局域网连接",
                NotificationManager.IMPORTANCE_LOW,
            ).apply {
                description = "保持 LANParty P2P 虚拟局域网通道后台在线"
                setShowBadge(false)
            }
            mgr.createNotificationChannel(channel)
        }
    }

    private fun buildNotification(contentText: String): Notification {
        val openIntent = PendingIntent.getActivity(
            this,
            0,
            Intent(this, MainActivity::class.java).apply {
                flags = Intent.FLAG_ACTIVITY_SINGLE_TOP or Intent.FLAG_ACTIVITY_CLEAR_TOP
            },
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE,
        )
        val stopIntent = PendingIntent.getService(
            this,
            1,
            Intent(this, LanPartyVpnService::class.java).apply { action = ACTION_STOP },
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE,
        )
        return NotificationCompat.Builder(this, CHANNEL_ID)
            .setSmallIcon(R.drawable.ic_vpn_key)
            .setContentTitle("LANParty 虚拟局域网运行中")
            .setContentText(contentText)
            .setOngoing(true)
            .setOnlyAlertOnce(true)
            .setContentIntent(openIntent)
            .addAction(0, "断开连接", stopIntent)
            .build()
    }

    private fun startForegroundCompat(notification: Notification) {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.UPSIDE_DOWN_CAKE) {
            startForeground(
                NOTIFICATION_ID,
                notification,
                ServiceInfo.FOREGROUND_SERVICE_TYPE_SPECIAL_USE,
            )
        } else {
            startForeground(NOTIFICATION_ID, notification)
        }
    }

    private fun updateNotification(text: String) {
        if (text == lastNotificationText) {
            return
        }
        lastNotificationText = text
        val mgr = getSystemService(NotificationManager::class.java)
        mgr.notify(NOTIFICATION_ID, buildNotification(text))
    }

    private fun scheduleStopForegroundAndSelf(expectedGen: Long, startId: Int) {
        val action = Runnable {
            if (synchronized(sessionLock) { sessionGen == expectedGen }) {
                stopForegroundAndSelf(startId)
            }
        }
        if (Looper.myLooper() == Looper.getMainLooper()) {
            action.run()
        } else {
            mainHandler.post(action)
        }
    }

    private fun stopForegroundAndSelf(startId: Int = 0) {
        lastNotificationText = ""
        stopForeground(STOP_FOREGROUND_REMOVE)
        if (startId > 0) {
            stopSelfResult(startId)
        } else {
            stopSelf()
        }
    }

    private fun parseIpv4Cidr(cidr: String): Pair<String, Int> {
        val parts = cidr.trim().split("/")
        val ipStr = parts.getOrNull(0).orEmpty().ifBlank { "10.10.0.0" }
        val prefix = parts.getOrNull(1)?.toIntOrNull()?.coerceIn(8, 30) ?: 24
        val octets = ipStr.split(".")
        if (octets.size != 4) {
            return "10.10.0.0" to 24
        }
        val bytes = IntArray(4)
        for (i in 0 until 4) {
            val v = octets[i].toIntOrNull()
            if (v == null || v < 0 || v > 255) {
                return "10.10.0.0" to 24
            }
            bytes[i] = v
        }
        val mask = if (prefix == 0) 0 else (-1 shl (32 - prefix))
        val ipInt = (bytes[0] shl 24) or (bytes[1] shl 16) or (bytes[2] shl 8) or bytes[3]
        val netInt = ipInt and mask
        val netStr = "${(netInt ushr 24) and 0xFF}.${(netInt ushr 16) and 0xFF}.${(netInt ushr 8) and 0xFF}.${netInt and 0xFF}"
        return netStr to prefix
    }

    companion object {
        private const val CHANNEL_ID = "lanparty_vpn_channel"
        private const val NOTIFICATION_ID = 1042
        const val ACTION_START = "io.github.ljyloi.lanparty.ACTION_START"
        const val ACTION_STOP = "io.github.ljyloi.lanparty.ACTION_STOP"
        const val EXTRA_CONFIG_JSON = "config_json"

        fun start(context: Context, config: ConnectionConfig) {
            val intent = Intent(context, LanPartyVpnService::class.java).apply {
                action = ACTION_START
                putExtra(EXTRA_CONFIG_JSON, config.toGoJson())
            }
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
                context.startForegroundService(intent)
            } else {
                context.startService(intent)
            }
        }

        fun stop(context: Context) {
            val intent = Intent(context, LanPartyVpnService::class.java).apply {
                action = ACTION_STOP
            }
            context.startService(intent)
        }
    }
}
