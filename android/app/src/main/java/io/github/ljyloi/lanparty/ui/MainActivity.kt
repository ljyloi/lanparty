package io.github.ljyloi.lanparty.ui

import android.Manifest
import android.app.Activity
import android.content.ClipData
import android.content.ClipboardManager
import android.content.Context
import android.content.ContextWrapper
import android.content.pm.ActivityInfo
import android.content.pm.PackageManager
import android.graphics.SurfaceTexture
import android.net.VpnService
import android.os.Build
import android.os.Bundle
import android.view.TextureView
import android.view.WindowManager
import android.widget.Toast
import androidx.activity.ComponentActivity
import androidx.activity.compose.BackHandler
import androidx.activity.compose.rememberLauncherForActivityResult
import androidx.activity.compose.setContent
import androidx.activity.enableEdgeToEdge
import androidx.activity.result.contract.ActivityResultContracts
import androidx.compose.foundation.BorderStroke
import androidx.compose.foundation.background
import androidx.compose.foundation.clickable
import androidx.compose.foundation.interaction.MutableInteractionSource
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.BoxWithConstraints
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.PaddingValues
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.aspectRatio
import androidx.compose.foundation.layout.displayCutoutPadding
import androidx.compose.foundation.layout.fillMaxHeight
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.safeDrawingPadding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.width
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.shape.CircleShape
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.verticalScroll
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.automirrored.rounded.Send
import androidx.compose.material.icons.rounded.Add
import androidx.compose.material.icons.rounded.Check
import androidx.compose.material.icons.rounded.Close
import androidx.compose.material.icons.rounded.Info
import androidx.compose.material.icons.rounded.PlayArrow
import androidx.compose.material.icons.rounded.Refresh
import androidx.compose.material.icons.rounded.Share
import androidx.compose.material3.Button
import androidx.compose.material3.ButtonDefaults
import androidx.compose.material3.Card
import androidx.compose.material3.CardDefaults
import androidx.compose.material3.CircularProgressIndicator
import androidx.compose.material3.HorizontalDivider
import androidx.compose.material3.Icon
import androidx.compose.material3.OutlinedButton
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.OutlinedTextFieldDefaults
import androidx.compose.material3.Surface
import androidx.compose.material3.Switch
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.DisposableEffect
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.collectAsState
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.rememberCoroutineScope
import androidx.compose.runtime.saveable.rememberSaveable
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.platform.LocalView
import androidx.compose.ui.text.font.FontFamily
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.input.PasswordVisualTransformation
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import androidx.compose.ui.viewinterop.AndroidView
import androidx.core.content.ContextCompat
import androidx.core.view.WindowCompat
import androidx.core.view.WindowInsetsCompat
import androidx.core.view.WindowInsetsControllerCompat
import io.github.ljyloi.lanparty.core.mobile.Mobile
import io.github.ljyloi.lanparty.model.ConnectionConfig
import io.github.ljyloi.lanparty.model.JsonParsers
import io.github.ljyloi.lanparty.model.MemberUi
import io.github.ljyloi.lanparty.model.PingResultUi
import io.github.ljyloi.lanparty.model.RoomSummaryUi
import io.github.ljyloi.lanparty.model.StreamStateUi
import io.github.ljyloi.lanparty.model.VpnUiState
import io.github.ljyloi.lanparty.stream.SyntheticFrameUi
import io.github.ljyloi.lanparty.ui.theme.AccentAmber
import io.github.ljyloi.lanparty.ui.theme.AccentCyan
import io.github.ljyloi.lanparty.ui.theme.AccentEmerald
import io.github.ljyloi.lanparty.ui.theme.AccentRose
import io.github.ljyloi.lanparty.ui.theme.BgCanvas
import io.github.ljyloi.lanparty.ui.theme.BgSurface
import io.github.ljyloi.lanparty.ui.theme.BgSurfaceElevated
import io.github.ljyloi.lanparty.ui.theme.BorderSubtle
import io.github.ljyloi.lanparty.ui.theme.LanPartyTheme
import io.github.ljyloi.lanparty.ui.theme.TextMuted
import io.github.ljyloi.lanparty.ui.theme.TextPrimary
import io.github.ljyloi.lanparty.ui.theme.TextSecondary
import io.github.ljyloi.lanparty.vpn.LanPartyVpnService
import io.github.ljyloi.lanparty.vpn.VpnStateStore
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import org.json.JSONObject
import java.util.Locale

class MainActivity : ComponentActivity() {
    override fun onCreate(savedInstanceState: Bundle?) {
        enableEdgeToEdge()
        super.onCreate(savedInstanceState)
        setContent {
            LanPartyTheme {
                Surface(
                    modifier = Modifier.fillMaxSize(),
                    color = BgCanvas,
                ) {
                    LanPartyScreen()
                }
            }
        }
    }

    override fun onStart() {
        super.onStart()
        VpnStateStore.setStreamVisible(true)
    }

    override fun onStop() {
        VpnStateStore.setStreamVisible(false)
        super.onStop()
    }
}

private tailrec fun Context.findActivity(): Activity? = when (this) {
    is Activity -> this
    is ContextWrapper -> baseContext.findActivity()
    else -> null
}

private const val PREFS_NAME = "lanparty_android_prefs"

private fun loadSavedConfig(context: Context): ConnectionConfig {
    val sp = context.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)
    return ConnectionConfig(
        serverUrl = sp.getString("server_url", "").orEmpty(),
        groupSecret = sp.getString("group_secret", "").orEmpty(),
        relayAddr = sp.getString("relay_addr", "").orEmpty(),
        roomCode = sp.getString("room_code", "").orEmpty(),
        roomPass = sp.getString("room_pass", "").orEmpty(),
        playerName = sp.getString("player_name", Build.MODEL ?: "AndroidPad").orEmpty()
            .ifBlank { "AndroidPad" },
        disableDirect = sp.getBoolean("disable_direct", false),
    )
}

private fun saveConfig(context: Context, cfg: ConnectionConfig) {
    context.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE).edit()
        .putString("server_url", cfg.serverUrl)
        .putString("group_secret", cfg.groupSecret)
        .putString("relay_addr", cfg.relayAddr)
        .putString("room_code", cfg.roomCode)
        .putString("room_pass", cfg.roomPass)
        .putString("player_name", cfg.playerName)
        .putBoolean("disable_direct", cfg.disableDirect)
        .apply()
}

private fun copyToClipboard(context: Context, label: String, text: String) {
    val cm = context.getSystemService(Context.CLIPBOARD_SERVICE) as ClipboardManager
    cm.setPrimaryClip(ClipData.newPlainText(label, text))
    Toast.makeText(context, "已复制：$text", Toast.LENGTH_SHORT).show()
}

private fun readClipboardText(context: Context): String {
    val cm = context.getSystemService(Context.CLIPBOARD_SERVICE) as ClipboardManager
    val clip = cm.primaryClip ?: return ""
    if (clip.itemCount <= 0) return ""
    return clip.getItemAt(0).coerceToText(context)?.toString().orEmpty().trim()
}

private fun launchMoonlightOrCopy(context: Context, hostIp: String) {
    val pm = context.packageManager
    val candidates = listOf("com.limelight", "com.limelight.noir", "com.limelight.root")
    for (pkg in candidates) {
        val intent = pm.getLaunchIntentForPackage(pkg)
        if (intent != null) {
            if (hostIp.isNotBlank()) {
                val cm = context.getSystemService(Context.CLIPBOARD_SERVICE) as ClipboardManager
                cm.setPrimaryClip(ClipData.newPlainText("LANParty Host IP", hostIp))
                Toast.makeText(context, "已复制主机 IP ($hostIp)，正在打开 Moonlight", Toast.LENGTH_SHORT).show()
            }
            context.startActivity(intent)
            return
        }
    }
    if (hostIp.isNotBlank()) {
        copyToClipboard(context, "LANParty Host IP", hostIp)
        Toast.makeText(context, "未检测到 Moonlight，已复制主机 IP：$hostIp", Toast.LENGTH_LONG).show()
    } else {
        Toast.makeText(context, "未检测到 Moonlight 应用", Toast.LENGTH_SHORT).show()
    }
}

@Composable
private fun LanPartyScreen() {
    val context = LocalContext.current
    val scope = rememberCoroutineScope()
    val vpnState by VpnStateStore.state.collectAsState()
    val streamState by VpnStateStore.streamState.collectAsState()
    val syntheticFrame by VpnStateStore.streamPlayer.syntheticFrame.collectAsState()
    val decodeStatus by VpnStateStore.streamPlayer.decodeStatus.collectAsState()
    val streamMuted by VpnStateStore.streamPlayer.muted.collectAsState()
    val streamAspectRatio by VpnStateStore.streamPlayer.videoAspectRatio.collectAsState()
    val decoderSummary = remember { VpnStateStore.decoderCaps.summary }

    var config by remember { mutableStateOf(loadSavedConfig(context)) }
    var rooms by remember { mutableStateOf<List<RoomSummaryUi>>(emptyList()) }
    var loadingRooms by remember { mutableStateOf(false) }
    var roomsError by remember { mutableStateOf("") }
    var pingLoading by remember { mutableStateOf(false) }
    var pingResult by remember { mutableStateOf<PingResultUi?>(null) }
    var pingError by remember { mutableStateOf("") }
    var streamBusy by remember { mutableStateOf(false) }
    var streamFullscreen by rememberSaveable { mutableStateOf(false) }
    var showLogs by remember { mutableStateOf(false) }
    var pendingStart by rememberSaveable { mutableStateOf(false) }

    val isWatchingStream = vpnState.running &&
        vpnState.virtualIp.isNotBlank() &&
        (streamState.mode == "watching" || streamState.mode == "relaying")
    val canRetainFullscreen = vpnState.running &&
        vpnState.virtualIp.isNotBlank() &&
        streamState.roomActive &&
        (isWatchingStream || streamState.pausedByBackground)

    LaunchedEffect(canRetainFullscreen) {
        if (!canRetainFullscreen && streamFullscreen) {
            streamFullscreen = false
        }
    }

    val coreVersion = remember {
        runCatching { Mobile.version() }.getOrDefault("dev")
    }

    val vpnPermissionLauncher = rememberLauncherForActivityResult(
        ActivityResultContracts.StartActivityForResult()
    ) { result ->
        if (result.resultCode == android.app.Activity.RESULT_OK && pendingStart) {
            pendingStart = false
            saveConfig(context, config)
            LanPartyVpnService.start(context, config)
        } else {
            pendingStart = false
            Toast.makeText(context, "未授予 VPN 权限，无法建立虚拟局域网", Toast.LENGTH_SHORT).show()
        }
    }

    val notifPermissionLauncher = rememberLauncherForActivityResult(
        ActivityResultContracts.RequestPermission()
    ) { _ -> }

    LaunchedEffect(Unit) {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            val granted = ContextCompat.checkSelfPermission(
                context,
                Manifest.permission.POST_NOTIFICATIONS
            ) == PackageManager.PERMISSION_GRANTED
            if (!granted) {
                notifPermissionLauncher.launch(Manifest.permission.POST_NOTIFICATIONS)
            }
        }
    }

    fun startConnection() {
        val trimmed = config.copy(
            serverUrl = config.serverUrl.trim(),
            groupSecret = config.groupSecret.trim(),
            roomCode = config.roomCode.trim(),
            roomPass = config.roomPass.trim(),
            playerName = config.playerName.trim().ifEmpty { "AndroidPad" },
        )
        config = trimmed
        if (trimmed.serverUrl.isBlank()) {
            Toast.makeText(context, "请填写信令节点地址（如 wss://...）", Toast.LENGTH_SHORT).show()
            return
        }
        if (trimmed.roomCode.isBlank()) {
            Toast.makeText(context, "请填写房间码或从大厅选择房间", Toast.LENGTH_SHORT).show()
            return
        }
        saveConfig(context, trimmed)
        pingResult = null
        pingError = ""

        val prepareIntent = VpnService.prepare(context)
        if (prepareIntent != null) {
            pendingStart = true
            vpnPermissionLauncher.launch(prepareIntent)
        } else {
            LanPartyVpnService.start(context, trimmed)
        }
    }

    fun fetchLobbyRooms() {
        val url = config.serverUrl.trim()
        if (url.isBlank()) {
            Toast.makeText(context, "请先填写信令节点地址", Toast.LENGTH_SHORT).show()
            return
        }
        saveConfig(context, config)
        loadingRooms = true
        roomsError = ""
        scope.launch {
            val res = withContext(Dispatchers.IO) {
                runCatching {
                    val raw = Mobile.listRoomsJSON(url, config.groupSecret.trim())
                    JsonParsers.parseRoomList(raw)
                }
            }
            loadingRooms = false
            res.onSuccess { list ->
                rooms = list
                if (list.isEmpty()) {
                    roomsError = "当前节点暂无在线房间"
                }
            }.onFailure { err ->
                roomsError = err.message ?: "获取房间列表失败"
            }
        }
    }

    fun pasteInviteFromClipboard() {
        val raw = readClipboardText(context)
        if (raw.isBlank()) {
            Toast.makeText(context, "剪贴板为空", Toast.LENGTH_SHORT).show()
            return
        }
        runCatching {
            val parsed = JSONObject(Mobile.parseInviteJSON(raw))
            val parsedServer = parsed.optString("s", "").ifBlank { parsed.optString("server_url", "") }
            val parsedRoom = parsed.optString("r", "").ifBlank { parsed.optString("room_code", "") }
            val hasServer = parsedServer.isNotBlank()
            val parsedSecret = when {
                parsed.has("k") -> parsed.optString("k", "")
                parsed.has("group_secret") -> parsed.optString("group_secret", "")
                hasServer -> ""
                else -> config.groupSecret
            }
            val parsedPass = when {
                parsed.has("p") -> parsed.optString("p", "")
                parsed.has("room_pass") -> parsed.optString("room_pass", "")
                else -> ""
            }
            val parsedRelay = when {
                parsed.has("l") -> parsed.optString("l", "")
                parsed.has("relay_addr") -> parsed.optString("relay_addr", "")
                hasServer -> ""
                else -> config.relayAddr
            }
            config = config.copy(
                serverUrl = if (hasServer) parsedServer else config.serverUrl,
                groupSecret = parsedSecret,
                relayAddr = parsedRelay,
                roomCode = parsedRoom.ifBlank { config.roomCode },
                roomPass = parsedPass,
            )
            saveConfig(context, config)
            Toast.makeText(context, "已解析邀请口令：${config.roomCode}", Toast.LENGTH_SHORT).show()
        }.onFailure {
            Toast.makeText(context, "剪贴板不是有效的 LANParty 邀请口令", Toast.LENGTH_SHORT).show()
        }
    }

    fun runHostPing(targetIp: String) {
        if (targetIp.isBlank() || pingLoading) return
        pingLoading = true
        pingError = ""
        scope.launch {
            val res = withContext(Dispatchers.IO) {
                runCatching { VpnStateStore.pingVirtualIp(targetIp, 4) }
            }
            pingLoading = false
            res.onSuccess { pingResult = it }
                .onFailure { pingError = it.message ?: "测速失败" }
        }
    }

    fun watchRoomStream() {
        if (streamBusy) return
        streamBusy = true
        scope.launch {
            val res = withContext(Dispatchers.IO) {
                runCatching { VpnStateStore.watchStream() }
            }
            streamBusy = false
            res.onFailure { err ->
                Toast.makeText(context, err.message ?: "进入观看失败", Toast.LENGTH_SHORT).show()
            }
        }
    }

    fun leaveRoomStream() {
        if (streamBusy) return
        streamFullscreen = false
        streamBusy = true
        scope.launch {
            withContext(Dispatchers.IO) {
                runCatching { VpnStateStore.leaveStream() }
            }
            streamBusy = false
        }
    }

    if (streamFullscreen && canRetainFullscreen) {
        FullscreenStreamOverlay(
            stream = streamState,
            syntheticFrame = syntheticFrame,
            decodeStatus = decodeStatus,
            aspectRatio = streamAspectRatio,
            muted = streamMuted,
            busy = streamBusy,
            onToggleMute = {
                VpnStateStore.streamPlayer.setMuted(!streamMuted)
            },
            onExitFullscreen = {
                streamFullscreen = false
            },
            onLeave = {
                leaveRoomStream()
            },
        )
        return
    }

    Column(
        modifier = Modifier
            .fillMaxSize()
            .background(BgCanvas)
            .safeDrawingPadding()
            .padding(horizontal = 16.dp, vertical = 14.dp),
    ) {
        HeaderBar(state = vpnState, version = coreVersion)
        Spacer(modifier = Modifier.height(14.dp))

        BoxWithConstraints(modifier = Modifier.weight(1f)) {
            val isWideTablet = maxWidth >= 720.dp
            if (isWideTablet) {
                Row(
                    modifier = Modifier.fillMaxSize(),
                    horizontalArrangement = Arrangement.spacedBy(16.dp),
                ) {
                    Column(
                        modifier = Modifier
                            .weight(1f)
                            .verticalScroll(rememberScrollState()),
                        verticalArrangement = Arrangement.spacedBy(14.dp),
                    ) {
                        ConnectionFormCard(
                            config = config,
                            running = vpnState.running,
                            onConfigChange = { config = it },
                            onPasteInvite = { pasteInviteFromClipboard() },
                            onConnectClick = {
                                if (vpnState.running) LanPartyVpnService.stop(context)
                                else startConnection()
                            },
                        )
                        LobbyRoomsCard(
                            rooms = rooms,
                            loading = loadingRooms,
                            error = roomsError,
                            running = vpnState.running,
                            onRefresh = { fetchLobbyRooms() },
                            onSelectRoom = { room ->
                                config = config.copy(roomCode = room.roomCode)
                                saveConfig(context, config)
                                Toast.makeText(context, "已选择房间：${room.roomCode}", Toast.LENGTH_SHORT).show()
                            },
                        )
                    }
                    Column(
                        modifier = Modifier
                            .weight(1f)
                            .verticalScroll(rememberScrollState()),
                        verticalArrangement = Arrangement.spacedBy(14.dp),
                    ) {
                        TunnelStatusAndStreamingCard(
                            state = vpnState,
                            pingLoading = pingLoading,
                            pingResult = pingResult,
                            pingError = pingError,
                            onCopyHostIp = { copyToClipboard(context, "Host IP", it) },
                            onOpenMoonlight = { launchMoonlightOrCopy(context, it) },
                            onPingHost = { runHostPing(it) },
                        )
                        if (vpnState.running && vpnState.virtualIp.isNotBlank()) {
                            LiveStreamViewerCard(
                                stream = streamState,
                                syntheticFrame = syntheticFrame,
                                decodeStatus = decodeStatus,
                                decoderSummary = decoderSummary,
                                aspectRatio = streamAspectRatio,
                                muted = streamMuted,
                                busy = streamBusy,
                                onWatch = { watchRoomStream() },
                                onLeave = { leaveRoomStream() },
                                onFullscreen = { streamFullscreen = true },
                                onToggleMute = {
                                    VpnStateStore.streamPlayer.setMuted(!streamMuted)
                                },
                                onToggleRelay = { allow ->
                                    scope.launch(Dispatchers.IO) {
                                        runCatching { VpnStateStore.setStreamRelayAllowed(allow) }
                                    }
                                },
                            )
                        }
                        MembersCard(members = vpnState.members)
                        LogsCard(
                            state = vpnState,
                            expanded = showLogs,
                            onToggle = { showLogs = !showLogs },
                        )
                    }
                }
            } else {
                Column(
                    modifier = Modifier
                        .fillMaxSize()
                        .verticalScroll(rememberScrollState()),
                    verticalArrangement = Arrangement.spacedBy(14.dp),
                ) {
                    TunnelStatusAndStreamingCard(
                        state = vpnState,
                        pingLoading = pingLoading,
                        pingResult = pingResult,
                        pingError = pingError,
                        onCopyHostIp = { copyToClipboard(context, "Host IP", it) },
                        onOpenMoonlight = { launchMoonlightOrCopy(context, it) },
                        onPingHost = { runHostPing(it) },
                    )
                    if (vpnState.running && vpnState.virtualIp.isNotBlank()) {
                        LiveStreamViewerCard(
                            stream = streamState,
                            syntheticFrame = syntheticFrame,
                            decodeStatus = decodeStatus,
                            decoderSummary = decoderSummary,
                            aspectRatio = streamAspectRatio,
                            muted = streamMuted,
                            busy = streamBusy,
                            onWatch = { watchRoomStream() },
                            onLeave = { leaveRoomStream() },
                            onFullscreen = { streamFullscreen = true },
                            onToggleMute = {
                                VpnStateStore.streamPlayer.setMuted(!streamMuted)
                            },
                            onToggleRelay = { allow ->
                                scope.launch(Dispatchers.IO) {
                                    runCatching { VpnStateStore.setStreamRelayAllowed(allow) }
                                }
                            },
                        )
                    }
                    ConnectionFormCard(
                        config = config,
                        running = vpnState.running,
                        onConfigChange = { config = it },
                        onPasteInvite = { pasteInviteFromClipboard() },
                        onConnectClick = {
                            if (vpnState.running) LanPartyVpnService.stop(context)
                            else startConnection()
                        },
                    )
                    LobbyRoomsCard(
                        rooms = rooms,
                        loading = loadingRooms,
                        error = roomsError,
                        running = vpnState.running,
                        onRefresh = { fetchLobbyRooms() },
                        onSelectRoom = { room ->
                            config = config.copy(roomCode = room.roomCode)
                            saveConfig(context, config)
                            Toast.makeText(context, "已选择房间：${room.roomCode}", Toast.LENGTH_SHORT).show()
                        },
                    )
                    MembersCard(members = vpnState.members)
                    LogsCard(
                        state = vpnState,
                        expanded = showLogs,
                        onToggle = { showLogs = !showLogs },
                    )
                }
            }
        }
    }
}

@Composable
private fun HeaderBar(state: VpnUiState, version: String) {
    Row(
        modifier = Modifier.fillMaxWidth(),
        verticalAlignment = Alignment.CenterVertically,
        horizontalArrangement = Arrangement.SpaceBetween,
    ) {
        Row(verticalAlignment = Alignment.CenterVertically) {
            Box(
                modifier = Modifier
                    .size(38.dp)
                    .clip(RoundedCornerShape(10.dp))
                    .background(BgSurfaceElevated),
                contentAlignment = Alignment.Center,
            ) {
                Icon(
                    imageVector = Icons.Rounded.Share,
                    contentDescription = null,
                    tint = AccentCyan,
                    modifier = Modifier.size(22.dp),
                )
            }
            Spacer(modifier = Modifier.width(10.dp))
            Column {
                Text(
                    text = "LANParty",
                    color = TextPrimary,
                    fontSize = 20.sp,
                    fontWeight = FontWeight.Bold,
                    fontFamily = FontFamily.Monospace,
                )
                Text(
                    text = "P2P 虚拟局域网 · 串流伴侣 · $version",
                    color = TextSecondary,
                    fontSize = 11.sp,
                )
            }
        }

        val (dotColor, badgeText) = when {
            state.running && state.virtualIp.isNotBlank() -> AccentEmerald to "已连接"
            state.running -> AccentAmber to "连接中"
            else -> TextMuted to "未连接"
        }
        Surface(
            shape = RoundedCornerShape(999.dp),
            color = BgSurfaceElevated,
            border = BorderStroke(1.dp, dotColor.copy(alpha = 0.45f)),
        ) {
            Row(
                modifier = Modifier.padding(horizontal = 12.dp, vertical = 6.dp),
                verticalAlignment = Alignment.CenterVertically,
            ) {
                Box(
                    modifier = Modifier
                        .size(8.dp)
                        .clip(CircleShape)
                        .background(dotColor),
                )
                Spacer(modifier = Modifier.width(6.dp))
                Text(
                    text = badgeText,
                    color = TextPrimary,
                    fontSize = 12.sp,
                    fontWeight = FontWeight.SemiBold,
                )
            }
        }
    }
}

@Composable
private fun TunnelStatusAndStreamingCard(
    state: VpnUiState,
    pingLoading: Boolean,
    pingResult: PingResultUi?,
    pingError: String,
    onCopyHostIp: (String) -> Unit,
    onOpenMoonlight: (String) -> Unit,
    onPingHost: (String) -> Unit,
) {
    Card(
        modifier = Modifier.fillMaxWidth(),
        shape = RoundedCornerShape(14.dp),
        colors = CardDefaults.cardColors(containerColor = BgSurface),
        border = BorderStroke(1.dp, if (state.running && state.virtualIp.isNotBlank()) AccentCyan.copy(alpha = 0.4f) else BorderSubtle),
    ) {
        Column(modifier = Modifier.padding(16.dp), verticalArrangement = Arrangement.spacedBy(10.dp)) {
            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.SpaceBetween,
                verticalAlignment = Alignment.CenterVertically,
            ) {
                Text(
                    text = "隧道与串流状态",
                    color = TextPrimary,
                    fontSize = 15.sp,
                    fontWeight = FontWeight.SemiBold,
                )
                if (state.hostPathKind.isNotBlank()) {
                    val badgeColor = if (state.hostPathTier == "direct") AccentEmerald else AccentAmber
                    val text = if (state.hostHasRtt) {
                        "${state.hostPathKind} · ${String.format(Locale.US, "%.0f", state.hostRttMs)}ms"
                    } else {
                        state.hostPathKind
                    }
                    Surface(
                        shape = RoundedCornerShape(6.dp),
                        color = badgeColor.copy(alpha = 0.16f),
                    ) {
                        Text(
                            text = text,
                            color = badgeColor,
                            fontSize = 11.sp,
                            fontWeight = FontWeight.SemiBold,
                            modifier = Modifier.padding(horizontal = 8.dp, vertical = 4.dp),
                        )
                    }
                }
            }

            Text(
                text = state.message.ifBlank { "等待连接..." },
                color = if (state.lastError.isNotBlank()) AccentRose else TextSecondary,
                fontSize = 13.sp,
            )
            if (state.lastError.isNotBlank()) {
                Text(
                    text = state.lastError,
                    color = AccentRose,
                    fontSize = 12.sp,
                    fontFamily = FontFamily.Monospace,
                )
            }

            if (state.virtualIp.isNotBlank()) {
                val otherOnline = state.members.firstOrNull { !it.isSelf && it.online && it.virtualIp.isNotBlank() }
                val remoteHostIp = when {
                    state.hostIp.isNotBlank() && state.hostIp != state.virtualIp -> state.hostIp
                    otherOnline != null -> otherOnline.virtualIp
                    else -> ""
                }
                val hostBoxLabel = when {
                    state.isOwner && state.hostIp == state.virtualIp -> "房主 (本机)"
                    state.topologyMode == "mesh" -> "全互联 Mesh · 房主 IP"
                    state.hubIp.isNotBlank() && state.hostIp.isNotBlank() && state.hubIp != state.hostIp -> "房主 IP (中心 ${state.hubIp})"
                    else -> "房主 / 主机 IP"
                }
                Row(
                    modifier = Modifier.fillMaxWidth(),
                    horizontalArrangement = Arrangement.spacedBy(10.dp),
                ) {
                    MetricBox(
                        modifier = Modifier.weight(1f),
                        label = "本机虚拟 IP",
                        value = state.virtualIp,
                        accent = AccentCyan,
                    )
                    MetricBox(
                        modifier = Modifier.weight(1f),
                        label = hostBoxLabel,
                        value = remoteHostIp.ifBlank { state.hostIp.ifBlank { "-" } },
                        accent = AccentEmerald,
                    )
                }

                val targetHostIp = remoteHostIp
                Row(
                    modifier = Modifier.fillMaxWidth(),
                    horizontalArrangement = Arrangement.spacedBy(8.dp),
                ) {
                    Button(
                        onClick = { if (targetHostIp.isNotBlank()) onOpenMoonlight(targetHostIp) },
                        enabled = targetHostIp.isNotBlank(),
                        modifier = Modifier.weight(1f),
                        colors = ButtonDefaults.buttonColors(
                            containerColor = AccentEmerald,
                            contentColor = Color(0xFF041C14),
                        ),
                        contentPadding = PaddingValues(horizontal = 10.dp, vertical = 10.dp),
                    ) {
                        Icon(Icons.Rounded.PlayArrow, contentDescription = null, modifier = Modifier.size(18.dp))
                        Spacer(modifier = Modifier.width(6.dp))
                        Text("启动 Moonlight", fontSize = 13.sp, fontWeight = FontWeight.Bold)
                    }
                    OutlinedButton(
                        onClick = { if (targetHostIp.isNotBlank()) onCopyHostIp(targetHostIp) },
                        enabled = targetHostIp.isNotBlank(),
                        border = BorderStroke(1.dp, BorderSubtle),
                        contentPadding = PaddingValues(horizontal = 10.dp, vertical = 10.dp),
                    ) {
                        Icon(Icons.Rounded.Check, contentDescription = null, tint = AccentCyan, modifier = Modifier.size(16.dp))
                        Spacer(modifier = Modifier.width(4.dp))
                        Text("复制 IP", color = TextPrimary, fontSize = 12.sp)
                    }
                    OutlinedButton(
                        onClick = { if (targetHostIp.isNotBlank()) onPingHost(targetHostIp) },
                        enabled = !pingLoading && targetHostIp.isNotBlank(),
                        border = BorderStroke(1.dp, BorderSubtle),
                        contentPadding = PaddingValues(horizontal = 10.dp, vertical = 10.dp),
                    ) {
                        if (pingLoading) {
                            CircularProgressIndicator(modifier = Modifier.size(14.dp), strokeWidth = 2.dp, color = AccentCyan)
                        } else {
                            Icon(Icons.AutoMirrored.Rounded.Send, contentDescription = null, tint = AccentCyan, modifier = Modifier.size(16.dp))
                        }
                        Spacer(modifier = Modifier.width(4.dp))
                        Text("Ping", color = TextPrimary, fontSize = 12.sp)
                    }
                }

                if (pingResult != null) {
                    Text(
                        text = String.format(
                            Locale.US,
                            "隧道 Ping %s：均值 %.1fms · 抖动 %.1fms · 丢包 %.0f%% (%d/%d)",
                            pingResult.targetIp,
                            pingResult.avgMs,
                            pingResult.jitterMs,
                            pingResult.lossPct,
                            pingResult.received,
                            pingResult.sent,
                        ),
                        color = AccentEmerald,
                        fontSize = 12.sp,
                        fontFamily = FontFamily.Monospace,
                    )
                } else if (pingError.isNotBlank()) {
                    Text(text = pingError, color = AccentRose, fontSize = 12.sp)
                }
            }
        }
    }
}

@Composable
private fun MetricBox(modifier: Modifier, label: String, value: String, accent: Color) {
    Column(
        modifier = modifier
            .clip(RoundedCornerShape(10.dp))
            .background(BgSurfaceElevated)
            .padding(horizontal = 12.dp, vertical = 10.dp),
    ) {
        Text(text = label, color = TextMuted, fontSize = 11.sp)
        Spacer(modifier = Modifier.height(2.dp))
        Text(
            text = value,
            color = accent,
            fontSize = 16.sp,
            fontWeight = FontWeight.Bold,
            fontFamily = FontFamily.Monospace,
        )
    }
}

@Composable
private fun ConnectionFormCard(
    config: ConnectionConfig,
    running: Boolean,
    onConfigChange: (ConnectionConfig) -> Unit,
    onPasteInvite: () -> Unit,
    onConnectClick: () -> Unit,
) {
    val fieldColors = OutlinedTextFieldDefaults.colors(
        focusedBorderColor = AccentCyan,
        unfocusedBorderColor = BorderSubtle,
        focusedTextColor = TextPrimary,
        unfocusedTextColor = TextPrimary,
        focusedLabelColor = AccentCyan,
        unfocusedLabelColor = TextSecondary,
    )

    Card(
        modifier = Modifier.fillMaxWidth(),
        shape = RoundedCornerShape(14.dp),
        colors = CardDefaults.cardColors(containerColor = BgSurface),
        border = BorderStroke(1.dp, BorderSubtle),
    ) {
        Column(modifier = Modifier.padding(16.dp), verticalArrangement = Arrangement.spacedBy(10.dp)) {
            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.SpaceBetween,
                verticalAlignment = Alignment.CenterVertically,
            ) {
                Text(
                    text = "加入房间 / 连接主机",
                    color = TextPrimary,
                    fontSize = 15.sp,
                    fontWeight = FontWeight.SemiBold,
                )
                OutlinedButton(
                    onClick = onPasteInvite,
                    enabled = !running,
                    border = BorderStroke(1.dp, AccentCyan.copy(alpha = 0.45f)),
                    contentPadding = PaddingValues(horizontal = 10.dp, vertical = 4.dp),
                ) {
                    Icon(Icons.Rounded.Add, contentDescription = null, tint = AccentCyan, modifier = Modifier.size(15.dp))
                    Spacer(modifier = Modifier.width(5.dp))
                    Text("粘贴邀请口令", color = AccentCyan, fontSize = 12.sp)
                }
            }

            OutlinedTextField(
                value = config.serverUrl,
                onValueChange = { onConfigChange(config.copy(serverUrl = it, relayAddr = "")) },
                enabled = !running,
                singleLine = true,
                label = { Text("信令服务器地址") },
                placeholder = { Text("wss://your-server.example.com/ws", color = TextMuted) },
                colors = fieldColors,
                modifier = Modifier.fillMaxWidth(),
            )

            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.spacedBy(10.dp),
            ) {
                OutlinedTextField(
                    value = config.roomCode,
                    onValueChange = { onConfigChange(config.copy(roomCode = it)) },
                    enabled = !running,
                    singleLine = true,
                    label = { Text("房间码") },
                    placeholder = { Text("HOME-PC", color = TextMuted) },
                    colors = fieldColors,
                    modifier = Modifier.weight(1f),
                )
                OutlinedTextField(
                    value = config.playerName,
                    onValueChange = { onConfigChange(config.copy(playerName = it)) },
                    enabled = !running,
                    singleLine = true,
                    label = { Text("设备昵称") },
                    colors = fieldColors,
                    modifier = Modifier.weight(1f),
                )
            }

            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.spacedBy(10.dp),
            ) {
                OutlinedTextField(
                    value = config.groupSecret,
                    onValueChange = { onConfigChange(config.copy(groupSecret = it)) },
                    enabled = !running,
                    singleLine = true,
                    visualTransformation = PasswordVisualTransformation(),
                    label = { Text("节点密钥（可选）") },
                    colors = fieldColors,
                    modifier = Modifier.weight(1f),
                )
                OutlinedTextField(
                    value = config.roomPass,
                    onValueChange = { onConfigChange(config.copy(roomPass = it)) },
                    enabled = !running,
                    singleLine = true,
                    visualTransformation = PasswordVisualTransformation(),
                    label = { Text("房间密码（可选）") },
                    colors = fieldColors,
                    modifier = Modifier.weight(1f),
                )
            }

            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.SpaceBetween,
                verticalAlignment = Alignment.CenterVertically,
            ) {
                Column(modifier = Modifier.weight(1f)) {
                    Text("强制仅走中继（调试用）", color = TextPrimary, fontSize = 13.sp)
                    Text("默认关闭：优先 LAN / IPv6 / UPnP / P2P 打洞直连", color = TextMuted, fontSize = 11.sp)
                }
                Switch(
                    checked = config.disableDirect,
                    enabled = !running,
                    onCheckedChange = { onConfigChange(config.copy(disableDirect = it)) },
                )
            }

            Button(
                onClick = onConnectClick,
                modifier = Modifier
                    .fillMaxWidth()
                    .height(48.dp),
                shape = RoundedCornerShape(10.dp),
                colors = ButtonDefaults.buttonColors(
                    containerColor = if (running) AccentRose else AccentCyan,
                    contentColor = Color(0xFF04131E),
                ),
            ) {
                Icon(
                    imageVector = if (running) Icons.Rounded.Close else Icons.Rounded.PlayArrow,
                    contentDescription = null,
                    modifier = Modifier.size(20.dp),
                )
                Spacer(modifier = Modifier.width(6.dp))
                Text(
                    text = if (running) "断开虚拟局域网" else "一键连接虚拟局域网",
                    fontSize = 15.sp,
                    fontWeight = FontWeight.Bold,
                )
            }
        }
    }
}

@Composable
private fun LobbyRoomsCard(
    rooms: List<RoomSummaryUi>,
    loading: Boolean,
    error: String,
    running: Boolean,
    onRefresh: () -> Unit,
    onSelectRoom: (RoomSummaryUi) -> Unit,
) {
    Card(
        modifier = Modifier.fillMaxWidth(),
        shape = RoundedCornerShape(14.dp),
        colors = CardDefaults.cardColors(containerColor = BgSurface),
        border = BorderStroke(1.dp, BorderSubtle),
    ) {
        Column(modifier = Modifier.padding(16.dp), verticalArrangement = Arrangement.spacedBy(10.dp)) {
            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.SpaceBetween,
                verticalAlignment = Alignment.CenterVertically,
            ) {
                Text("服务器大厅房间", color = TextPrimary, fontSize = 15.sp, fontWeight = FontWeight.SemiBold)
                OutlinedButton(
                    onClick = onRefresh,
                    enabled = !loading,
                    border = BorderStroke(1.dp, BorderSubtle),
                    contentPadding = PaddingValues(horizontal = 10.dp, vertical = 4.dp),
                ) {
                    if (loading) {
                        CircularProgressIndicator(modifier = Modifier.size(14.dp), strokeWidth = 2.dp, color = AccentCyan)
                    } else {
                        Icon(Icons.Rounded.Refresh, contentDescription = null, tint = AccentCyan, modifier = Modifier.size(15.dp))
                    }
                    Spacer(modifier = Modifier.width(5.dp))
                    Text("刷新大厅", color = TextPrimary, fontSize = 12.sp)
                }
            }

            if (error.isNotBlank()) {
                Text(text = error, color = TextSecondary, fontSize = 12.sp)
            } else if (rooms.isEmpty()) {
                Text(text = "填写节点地址后点「刷新大厅」，可一键选择家里 PC 创建的房间。", color = TextMuted, fontSize = 12.sp)
            } else {
                rooms.forEach { room ->
                    Row(
                        modifier = Modifier
                            .fillMaxWidth()
                            .clip(RoundedCornerShape(10.dp))
                            .background(BgSurfaceElevated)
                            .clickable(enabled = !running) { onSelectRoom(room) }
                            .padding(horizontal = 12.dp, vertical = 10.dp),
                        horizontalArrangement = Arrangement.SpaceBetween,
                        verticalAlignment = Alignment.CenterVertically,
                    ) {
                        Column(modifier = Modifier.weight(1f)) {
                            Text(
                                text = room.title.ifBlank { room.roomCode },
                                color = TextPrimary,
                                fontSize = 14.sp,
                                fontWeight = FontWeight.SemiBold,
                                maxLines = 1,
                                overflow = TextOverflow.Ellipsis,
                            )
                            Text(
                                text = "房主 ${room.hostName.ifBlank { "Host" }} · 房间码 ${room.roomCode}" +
                                    if (room.game.isNotBlank()) " · ${room.game}" else "",
                                color = TextSecondary,
                                fontSize = 11.sp,
                                maxLines = 1,
                                overflow = TextOverflow.Ellipsis,
                            )
                        }
                        Text(
                            text = "${room.playerCount}/${room.maxPlayers}" + if (room.hasPassword) " 🔒" else "",
                            color = AccentCyan,
                            fontSize = 12.sp,
                            fontFamily = FontFamily.Monospace,
                        )
                    }
                }
            }
        }
    }
}

@Composable
private fun MembersCard(members: List<MemberUi>) {
    Card(
        modifier = Modifier.fillMaxWidth(),
        shape = RoundedCornerShape(14.dp),
        colors = CardDefaults.cardColors(containerColor = BgSurface),
        border = BorderStroke(1.dp, BorderSubtle),
    ) {
        Column(modifier = Modifier.padding(16.dp), verticalArrangement = Arrangement.spacedBy(8.dp)) {
            Text(
                text = "在线成员 (${members.size})",
                color = TextPrimary,
                fontSize = 15.sp,
                fontWeight = FontWeight.SemiBold,
            )
            if (members.isEmpty()) {
                Text("加入房间后将显示所有成员的虚拟 IP、网络类型与直连/中继状态。", color = TextMuted, fontSize = 12.sp)
            } else {
                members.forEachIndexed { idx, m ->
                    if (idx > 0) HorizontalDivider(color = BorderSubtle.copy(alpha = 0.6f))
                    Row(
                        modifier = Modifier
                            .fillMaxWidth()
                            .padding(vertical = 4.dp),
                        horizontalArrangement = Arrangement.SpaceBetween,
                        verticalAlignment = Alignment.CenterVertically,
                    ) {
                        Column(modifier = Modifier.weight(1f)) {
                            Row(verticalAlignment = Alignment.CenterVertically) {
                                Text(
                                    text = m.playerName + if (m.isSelf) " (本机)" else "",
                                    color = TextPrimary,
                                    fontSize = 13.sp,
                                    fontWeight = FontWeight.SemiBold,
                                )
                                Spacer(modifier = Modifier.width(6.dp))
                                Text(
                                    text = m.virtualIp,
                                    color = AccentCyan,
                                    fontSize = 12.sp,
                                    fontFamily = FontFamily.Monospace,
                                )
                            }
                            val roleLabel = when {
                                m.isOwner && m.isHub -> "房主·转发中心"
                                m.isOwner -> "房主"
                                m.isHub -> "转发中心"
                                else -> "成员"
                            }
                            Text(
                                text = listOfNotNull(
                                    roleLabel,
                                    m.networkLabel.takeIf { it.isNotBlank() },
                                    formatThroughput(m.rxBps, m.txBps),
                                ).joinToString(" · "),
                                color = TextSecondary,
                                fontSize = 11.sp,
                            )
                        }
                        val badgeColor = when (m.pathTier) {
                            "direct" -> AccentEmerald
                            "self" -> AccentCyan
                            else -> AccentAmber
                        }
                        val label = if (m.hasRtt) {
                            "${m.pathKind} ${String.format(Locale.US, "%.0f", m.rttMs)}ms"
                        } else {
                            m.pathKind
                        }
                        Text(
                            text = label,
                            color = badgeColor,
                            fontSize = 11.sp,
                            fontWeight = FontWeight.SemiBold,
                            fontFamily = FontFamily.Monospace,
                        )
                    }
                }
            }
        }
    }
}

@Composable
private fun LogsCard(state: VpnUiState, expanded: Boolean, onToggle: () -> Unit) {
    Card(
        modifier = Modifier.fillMaxWidth(),
        shape = RoundedCornerShape(14.dp),
        colors = CardDefaults.cardColors(containerColor = BgSurface),
        border = BorderStroke(1.dp, BorderSubtle),
    ) {
        Column(modifier = Modifier.padding(16.dp), verticalArrangement = Arrangement.spacedBy(8.dp)) {
            Row(
                modifier = Modifier
                    .fillMaxWidth()
                    .clickable { onToggle() },
                horizontalArrangement = Arrangement.SpaceBetween,
                verticalAlignment = Alignment.CenterVertically,
            ) {
                Row(verticalAlignment = Alignment.CenterVertically) {
                    Icon(Icons.Rounded.Info, contentDescription = null, tint = AccentCyan, modifier = Modifier.size(16.dp))
                    Spacer(modifier = Modifier.width(6.dp))
                    Text(
                        text = "运行日志 (${state.logs.size})",
                        color = TextPrimary,
                        fontSize = 14.sp,
                        fontWeight = FontWeight.SemiBold,
                    )
                }
                Text(
                    text = if (expanded) "收起" else "展开",
                    color = AccentCyan,
                    fontSize = 12.sp,
                )
            }
            if (expanded) {
                if (state.logs.isEmpty()) {
                    Text("暂无日志", color = TextMuted, fontSize = 12.sp)
                } else {
                    Column(
                        modifier = Modifier
                            .fillMaxWidth()
                            .clip(RoundedCornerShape(8.dp))
                            .background(BgCanvas)
                            .padding(10.dp),
                        verticalArrangement = Arrangement.spacedBy(4.dp),
                    ) {
                        state.logs.takeLast(25).forEach { log ->
                            Text(
                                text = "${log.timestamp} [${log.tag}] ${log.message}",
                                color = TextSecondary,
                                fontSize = 11.sp,
                                fontFamily = FontFamily.Monospace,
                            )
                        }
                    }
                }
            }
        }
    }
}

@Composable
private fun StreamTextureSurface(modifier: Modifier = Modifier) {
    var currentSurface by remember { mutableStateOf<android.view.Surface?>(null) }
    DisposableEffect(Unit) {
        onDispose {
            // Detach decoder from this Surface without releasing it; onSurfaceTextureDestroyed
            // owns releasing both Surface and SurfaceTexture once TextureView detaches.
            currentSurface?.let {
                VpnStateStore.streamPlayer.detachSurfaceAsync(it, null, releaseSurface = false)
            }
            currentSurface = null
        }
    }
    AndroidView(
        modifier = modifier,
        factory = { ctx ->
            TextureView(ctx).apply {
                isOpaque = true
                surfaceTextureListener = object : TextureView.SurfaceTextureListener {
                    private var ownedSurface: android.view.Surface? = null
                    private var ownedTexture: SurfaceTexture? = null

                    override fun onSurfaceTextureAvailable(
                        st: SurfaceTexture,
                        width: Int,
                        height: Int,
                    ) {
                        val s = android.view.Surface(st)
                        ownedSurface = s
                        ownedTexture = st
                        currentSurface = s
                        VpnStateStore.streamPlayer.attachSurface(s)
                    }

                    override fun onSurfaceTextureSizeChanged(
                        st: SurfaceTexture,
                        width: Int,
                        height: Int,
                    ) {
                        // TextureView resizes seamlessly without recreating MediaCodec.
                    }

                    override fun onSurfaceTextureDestroyed(st: SurfaceTexture): Boolean {
                        val s = if (ownedTexture === st) ownedSurface else null
                        if (ownedTexture === st) {
                            if (currentSurface === ownedSurface) {
                                currentSurface = null
                            }
                            ownedSurface = null
                            ownedTexture = null
                        }
                        // Return false so videoExecutor releases MediaCodec, Surface,
                        // and SurfaceTexture asynchronously off the Android UI thread.
                        VpnStateStore.streamPlayer.detachSurfaceAsync(s, st, releaseSurface = true)
                        return false
                    }

                    override fun onSurfaceTextureUpdated(st: SurfaceTexture) {}
                }
            }
        },
    )
}

@Composable
private fun FullscreenStreamOverlay(
    stream: StreamStateUi,
    syntheticFrame: SyntheticFrameUi?,
    decodeStatus: String,
    aspectRatio: Float,
    muted: Boolean,
    busy: Boolean,
    onToggleMute: () -> Unit,
    onExitFullscreen: () -> Unit,
    onLeave: () -> Unit,
) {
    val context = LocalContext.current
    val view = LocalView.current
    var showControls by remember { mutableStateOf(true) }
    var controlsTouchSeq by remember { mutableStateOf(0) }

    BackHandler(onBack = onExitFullscreen)

    LaunchedEffect(showControls, controlsTouchSeq) {
        if (showControls) {
            delay(4000L)
            showControls = false
        }
    }

    DisposableEffect(Unit) {
        val activity = context.findActivity()
        val window = activity?.window
        val prevOrientation = activity?.requestedOrientation ?: ActivityInfo.SCREEN_ORIENTATION_UNSPECIFIED
        val prevCutoutMode = if (window != null && Build.VERSION.SDK_INT >= Build.VERSION_CODES.P) {
            window.attributes.layoutInDisplayCutoutMode
        } else {
            0
        }
        activity?.requestedOrientation = ActivityInfo.SCREEN_ORIENTATION_SENSOR_LANDSCAPE
        if (window != null) {
            window.addFlags(WindowManager.LayoutParams.FLAG_KEEP_SCREEN_ON)
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.P) {
                val attrs = window.attributes
                attrs.layoutInDisplayCutoutMode = WindowManager.LayoutParams.LAYOUT_IN_DISPLAY_CUTOUT_MODE_SHORT_EDGES
                window.attributes = attrs
            }
            val controller = WindowCompat.getInsetsController(window, view)
            controller.systemBarsBehavior = WindowInsetsControllerCompat.BEHAVIOR_SHOW_TRANSIENT_BARS_BY_SWIPE
            controller.hide(WindowInsetsCompat.Type.systemBars())
        }
        onDispose {
            if (window != null) {
                window.clearFlags(WindowManager.LayoutParams.FLAG_KEEP_SCREEN_ON)
                if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.P) {
                    val attrs = window.attributes
                    attrs.layoutInDisplayCutoutMode = prevCutoutMode
                    window.attributes = attrs
                }
                WindowCompat.getInsetsController(window, view).show(WindowInsetsCompat.Type.systemBars())
            }
            activity?.requestedOrientation = prevOrientation
        }
    }

    val aspect = aspectRatio.coerceIn(0.5f, 3.0f)
    val isSynthetic = stream.codec.equals("synthetic", ignoreCase = true) || syntheticFrame != null
    val codecText = stream.codec.ifBlank { "h264" }.uppercase(Locale.US)
    val recvMbps = String.format(Locale.US, "%.1f", stream.recvKbps / 1000.0)
    val lossStr = String.format(Locale.US, "%.1f", stream.lossPercent)
    val tapInteraction = remember { MutableInteractionSource() }

    BoxWithConstraints(
        modifier = Modifier
            .fillMaxSize()
            .background(Color.Black)
            .clickable(
                interactionSource = tapInteraction,
                indication = null,
            ) { showControls = !showControls },
        contentAlignment = Alignment.Center,
    ) {
        val screenRatio = if (maxHeight.value > 0f) maxWidth.value / maxHeight.value else 16f / 9f
        val videoModifier = if (screenRatio > aspect) {
            Modifier
                .fillMaxHeight()
                .aspectRatio(aspect)
        } else {
            Modifier
                .fillMaxWidth()
                .aspectRatio(aspect)
        }

        Box(
            modifier = videoModifier.background(Color(0xFF060A13)),
            contentAlignment = Alignment.Center,
        ) {
            if (!isSynthetic) {
                StreamTextureSurface(modifier = Modifier.fillMaxSize())
            } else {
                val sf = syntheticFrame
                Column(
                    modifier = Modifier.padding(18.dp),
                    horizontalAlignment = Alignment.CenterHorizontally,
                    verticalArrangement = Arrangement.spacedBy(6.dp),
                ) {
                    Text(
                        text = sf?.label ?: "Stage-1 联调测试流",
                        color = TextPrimary,
                        fontSize = 16.sp,
                        fontWeight = FontWeight.Bold,
                    )
                    Text(
                        text = if (sf != null) {
                            "FRAME #${sf.frameId} · ${sf.width}x${sf.height} @ ${sf.fps}fps · ${String.format(Locale.US, "%.1f", sf.bitrateKbps / 1000.0)} Mbps"
                        } else {
                            "等待 P2P 关键帧..."
                        },
                        color = AccentCyan,
                        fontSize = 12.sp,
                        fontFamily = FontFamily.Monospace,
                    )
                }
            }
        }

        if (stream.relayBlocked && stream.relayBlockedReason.isNotBlank()) {
            Surface(
                modifier = Modifier
                    .align(Alignment.Center)
                    .padding(horizontal = 24.dp),
                shape = RoundedCornerShape(10.dp),
                color = Color.Black.copy(alpha = 0.85f),
                border = BorderStroke(1.dp, AccentRose.copy(alpha = 0.7f)),
            ) {
                Text(
                    text = stream.relayBlockedReason,
                    color = AccentRose,
                    fontSize = 13.sp,
                    fontWeight = FontWeight.Medium,
                    modifier = Modifier.padding(horizontal = 16.dp, vertical = 12.dp),
                )
            }
        }

        if (showControls) {
            Row(
                modifier = Modifier
                    .align(Alignment.TopCenter)
                    .fillMaxWidth()
                    .background(Color.Black.copy(alpha = 0.62f))
                    .displayCutoutPadding()
                    .padding(horizontal = 16.dp, vertical = 10.dp),
                horizontalArrangement = Arrangement.SpaceBetween,
                verticalAlignment = Alignment.CenterVertically,
            ) {
                Column(modifier = Modifier.weight(1f)) {
                    Text(
                        text = "${stream.streamerName.ifBlank { "队友" }} · ${stream.title.ifBlank { "房间直播画面" }}",
                        color = Color.White,
                        fontSize = 14.sp,
                        fontWeight = FontWeight.SemiBold,
                        maxLines = 1,
                        overflow = TextOverflow.Ellipsis,
                    )
                    Text(
                        text = listOfNotNull(
                            decodeStatus.takeIf { it.isNotBlank() } ?: codecText,
                            "$recvMbps Mbps",
                            "${stream.rttMs}ms",
                            "丢包 $lossStr%",
                        ).joinToString(" · "),
                        color = AccentCyan,
                        fontSize = 11.sp,
                        fontFamily = FontFamily.Monospace,
                    )
                }
                Spacer(modifier = Modifier.width(12.dp))
                OutlinedButton(
                    onClick = onExitFullscreen,
                    border = BorderStroke(1.dp, Color.White.copy(alpha = 0.45f)),
                    contentPadding = PaddingValues(horizontal = 12.dp, vertical = 6.dp),
                ) {
                    Text("退出全屏", color = Color.White, fontSize = 12.sp, fontWeight = FontWeight.SemiBold)
                }
            }

            Row(
                modifier = Modifier
                    .align(Alignment.BottomCenter)
                    .fillMaxWidth()
                    .background(Color.Black.copy(alpha = 0.62f))
                    .displayCutoutPadding()
                    .padding(horizontal = 16.dp, vertical = 10.dp),
                horizontalArrangement = Arrangement.spacedBy(10.dp, Alignment.End),
                verticalAlignment = Alignment.CenterVertically,
            ) {
                OutlinedButton(
                    onClick = {
                        controlsTouchSeq++
                        onToggleMute()
                    },
                    border = BorderStroke(1.dp, Color.White.copy(alpha = 0.4f)),
                    contentPadding = PaddingValues(horizontal = 12.dp, vertical = 6.dp),
                ) {
                    Text(
                        text = if (muted) "取消静音" else "静音游戏音",
                        color = if (muted) AccentAmber else Color.White,
                        fontSize = 12.sp,
                    )
                }
                Button(
                    onClick = onLeave,
                    enabled = !busy,
                    colors = ButtonDefaults.buttonColors(
                        containerColor = AccentRose,
                        contentColor = Color.White,
                    ),
                    contentPadding = PaddingValues(horizontal = 12.dp, vertical = 6.dp),
                ) {
                    Icon(Icons.Rounded.Close, contentDescription = null, modifier = Modifier.size(16.dp))
                    Spacer(modifier = Modifier.width(4.dp))
                    Text("退出观看", fontSize = 12.sp, fontWeight = FontWeight.Bold)
                }
            }
        }
    }
}

@Composable
private fun LiveStreamViewerCard(
    stream: StreamStateUi,
    syntheticFrame: SyntheticFrameUi?,
    decodeStatus: String,
    decoderSummary: String,
    aspectRatio: Float,
    muted: Boolean,
    busy: Boolean,
    onWatch: () -> Unit,
    onLeave: () -> Unit,
    onFullscreen: () -> Unit,
    onToggleMute: () -> Unit,
    onToggleRelay: (Boolean) -> Unit,
) {
    val isWatching = stream.mode == "watching" || stream.mode == "relaying"
    val borderColor = when {
        stream.relayBlocked -> AccentRose.copy(alpha = 0.65f)
        isWatching -> AccentEmerald.copy(alpha = 0.55f)
        stream.roomActive -> AccentCyan.copy(alpha = 0.5f)
        else -> BorderSubtle
    }

    Card(
        modifier = Modifier.fillMaxWidth(),
        shape = RoundedCornerShape(14.dp),
        colors = CardDefaults.cardColors(containerColor = BgSurface),
        border = BorderStroke(1.dp, borderColor),
    ) {
        Column(modifier = Modifier.padding(16.dp), verticalArrangement = Arrangement.spacedBy(10.dp)) {
            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.SpaceBetween,
                verticalAlignment = Alignment.CenterVertically,
            ) {
                Row(verticalAlignment = Alignment.CenterVertically) {
                    Box(
                        modifier = Modifier
                            .size(8.dp)
                            .clip(CircleShape)
                            .background(
                                when {
                                    stream.relayBlocked -> AccentRose
                                    isWatching -> AccentEmerald
                                    stream.roomActive -> AccentCyan
                                    else -> TextMuted
                                }
                            ),
                    )
                    Spacer(modifier = Modifier.width(8.dp))
                    Text(
                        text = "房间游戏直播",
                        color = TextPrimary,
                        fontSize = 15.sp,
                        fontWeight = FontWeight.SemiBold,
                    )
                }
                val badgeText = when {
                    stream.relayBlocked -> "VPS 中继已拦截"
                    stream.mode == "relaying" -> "观看+接力 · Depth-${stream.depth}"
                    stream.mode == "watching" -> "P2P 观看中 · Depth-${stream.depth}"
                    stream.roomActive -> "直播中 · ${stream.viewerCount} 人观看"
                    else -> "空闲"
                }
                val badgeColor = when {
                    stream.relayBlocked -> AccentRose
                    isWatching -> AccentEmerald
                    stream.roomActive -> AccentCyan
                    else -> TextMuted
                }
                Surface(
                    shape = RoundedCornerShape(6.dp),
                    color = badgeColor.copy(alpha = 0.16f),
                ) {
                    Text(
                        text = badgeText,
                        color = badgeColor,
                        fontSize = 11.sp,
                        fontWeight = FontWeight.SemiBold,
                        modifier = Modifier.padding(horizontal = 8.dp, vertical = 4.dp),
                    )
                }
            }

            if (!stream.roomActive) {
                Text(
                    text = "当前房间暂未开播。桌面端（Windows / macOS / Linux）开播后，可在此直接硬解观看，全程 P2P 零 VPS 流量。",
                    color = TextSecondary,
                    fontSize = 12.sp,
                )
                Text(
                    text = decoderSummary,
                    color = TextMuted,
                    fontSize = 11.sp,
                    fontFamily = FontFamily.Monospace,
                )
            } else {
                val resText = if (stream.width > 0 && stream.height > 0) {
                    "${stream.width}x${stream.height}@${if (stream.fps > 0) stream.fps else 30}fps"
                } else {
                    "自适应画质"
                }
                val codecText = stream.codec.ifBlank { "h264" }.uppercase(Locale.US)
                Text(
                    text = "${stream.streamerName.ifBlank { "队友" }} 正在直播：${stream.title.ifBlank { "游戏画面" }}",
                    color = TextPrimary,
                    fontSize = 13.sp,
                    fontWeight = FontWeight.Medium,
                    maxLines = 1,
                    overflow = TextOverflow.Ellipsis,
                )
                Text(
                    text = "$codecText · $resText · ${if (stream.audioEnabled) "含 48kHz 游戏声音" else "仅画面"}",
                    color = AccentCyan,
                    fontSize = 11.sp,
                    fontFamily = FontFamily.Monospace,
                )

                if (stream.relayBlocked && stream.relayBlockedReason.isNotBlank()) {
                    Surface(
                        shape = RoundedCornerShape(8.dp),
                        color = AccentRose.copy(alpha = 0.14f),
                        border = BorderStroke(1.dp, AccentRose.copy(alpha = 0.4f)),
                    ) {
                        Text(
                            text = stream.relayBlockedReason,
                            color = AccentRose,
                            fontSize = 12.sp,
                            modifier = Modifier.padding(horizontal = 10.dp, vertical = 8.dp),
                        )
                    }
                }

                if (isWatching) {
                    Box(
                        modifier = Modifier
                            .fillMaxWidth()
                            .aspectRatio(aspectRatio.coerceIn(1.0f, 2.4f))
                            .clip(RoundedCornerShape(10.dp))
                            .background(Color(0xFF060A13)),
                        contentAlignment = Alignment.Center,
                    ) {
                        val isSynthetic = stream.codec.equals("synthetic", ignoreCase = true) || syntheticFrame != null
                        if (!isSynthetic) {
                            StreamTextureSurface(modifier = Modifier.fillMaxSize())
                        } else {
                            val sf = syntheticFrame
                            Column(
                                modifier = Modifier.padding(14.dp),
                                horizontalAlignment = Alignment.CenterHorizontally,
                                verticalArrangement = Arrangement.spacedBy(4.dp),
                            ) {
                                Text(
                                    text = sf?.label ?: "Stage-1 联调测试流",
                                    color = TextPrimary,
                                    fontSize = 14.sp,
                                    fontWeight = FontWeight.Bold,
                                )
                                Text(
                                    text = if (sf != null) {
                                        "FRAME #${sf.frameId} · ${sf.width}x${sf.height} @ ${sf.fps}fps · ${String.format(Locale.US, "%.1f", sf.bitrateKbps / 1000.0)} Mbps"
                                    } else {
                                        "等待 P2P 关键帧..."
                                    },
                                    color = AccentCyan,
                                    fontSize = 11.sp,
                                    fontFamily = FontFamily.Monospace,
                                )
                                Text(
                                    text = "P2 QoS (UDP 48200) · VirtualUDP/InterceptTUN · 零 VPS 视频流量",
                                    color = AccentEmerald,
                                    fontSize = 10.sp,
                                    fontFamily = FontFamily.Monospace,
                                )
                            }
                        }

                        Surface(
                            modifier = Modifier
                                .align(Alignment.TopEnd)
                                .padding(8.dp)
                                .clickable { onFullscreen() },
                            shape = RoundedCornerShape(8.dp),
                            color = Color.Black.copy(alpha = 0.62f),
                            border = BorderStroke(1.dp, Color.White.copy(alpha = 0.35f)),
                        ) {
                            Text(
                                text = "全屏",
                                color = Color.White,
                                fontSize = 11.sp,
                                fontWeight = FontWeight.SemiBold,
                                modifier = Modifier.padding(horizontal = 10.dp, vertical = 5.dp),
                            )
                        }
                    }

                    val recvMbps = String.format(Locale.US, "%.1f", stream.recvKbps / 1000.0)
                    val lossStr = String.format(Locale.US, "%.1f", stream.lossPercent)
                    val parentInfo = if (stream.parentName.isNotBlank()) "上级：${stream.parentName}" else "直连源端"
                    Text(
                        text = listOfNotNull(
                            decodeStatus.takeIf { it.isNotBlank() } ?: codecText,
                            "$recvMbps Mbps",
                            "${stream.rttMs}ms",
                            "丢包 $lossStr%",
                            parentInfo,
                        ).joinToString(" · "),
                        color = TextSecondary,
                        fontSize = 11.sp,
                        fontFamily = FontFamily.Monospace,
                    )

                    Row(
                        modifier = Modifier.fillMaxWidth(),
                        horizontalArrangement = Arrangement.spacedBy(8.dp),
                    ) {
                        OutlinedButton(
                            onClick = onFullscreen,
                            border = BorderStroke(1.dp, AccentCyan.copy(alpha = 0.55f)),
                            modifier = Modifier.weight(1f),
                            contentPadding = PaddingValues(horizontal = 8.dp, vertical = 8.dp),
                        ) {
                            Text(
                                text = "横屏全屏",
                                color = AccentCyan,
                                fontSize = 12.sp,
                                fontWeight = FontWeight.SemiBold,
                            )
                        }
                        OutlinedButton(
                            onClick = onToggleMute,
                            border = BorderStroke(1.dp, BorderSubtle),
                            modifier = Modifier.weight(1f),
                            contentPadding = PaddingValues(horizontal = 8.dp, vertical = 8.dp),
                        ) {
                            Text(
                                text = if (muted) "取消静音" else "静音",
                                color = if (muted) AccentAmber else TextPrimary,
                                fontSize = 12.sp,
                            )
                        }
                        Button(
                            onClick = onLeave,
                            enabled = !busy,
                            modifier = Modifier.weight(1f),
                            colors = ButtonDefaults.buttonColors(
                                containerColor = AccentRose,
                                contentColor = Color.White,
                            ),
                            contentPadding = PaddingValues(horizontal = 8.dp, vertical = 8.dp),
                        ) {
                            Icon(Icons.Rounded.Close, contentDescription = null, modifier = Modifier.size(16.dp))
                            Spacer(modifier = Modifier.width(4.dp))
                            Text("退出", fontSize = 12.sp, fontWeight = FontWeight.Bold)
                        }
                    }

                    Row(
                        modifier = Modifier.fillMaxWidth(),
                        horizontalArrangement = Arrangement.SpaceBetween,
                        verticalAlignment = Alignment.CenterVertically,
                    ) {
                        Column(modifier = Modifier.weight(1f)) {
                            Text("允许协助队友接力转发", color = TextPrimary, fontSize = 12.sp)
                            Text("移动端默认关闭以省电，Wi-Fi 充裕时可开启", color = TextMuted, fontSize = 10.sp)
                        }
                        Switch(
                            checked = stream.allowRelay,
                            onCheckedChange = onToggleRelay,
                        )
                    }
                } else {
                    Button(
                        onClick = onWatch,
                        enabled = !busy,
                        modifier = Modifier.fillMaxWidth(),
                        colors = ButtonDefaults.buttonColors(
                            containerColor = AccentCyan,
                            contentColor = Color(0xFF04141D),
                        ),
                        contentPadding = PaddingValues(vertical = 10.dp),
                    ) {
                        Icon(Icons.Rounded.PlayArrow, contentDescription = null, modifier = Modifier.size(18.dp))
                        Spacer(modifier = Modifier.width(6.dp))
                        Text("进入观看（MediaCodec 硬件解码）", fontSize = 13.sp, fontWeight = FontWeight.Bold)
                    }
                }
            }
        }
    }
}

private fun formatThroughput(rxBps: Double, txBps: Double): String? {
    if (rxBps < 512 && txBps < 512) return null
    fun fmt(v: Double): String = when {
        v >= 1024 * 1024 -> String.format(Locale.US, "%.1fMB/s", v / (1024 * 1024))
        v >= 1024 -> String.format(Locale.US, "%.0fKB/s", v / 1024)
        else -> String.format(Locale.US, "%.0fB/s", v)
    }
    return "↓${fmt(rxBps)} ↑${fmt(txBps)}"
}
