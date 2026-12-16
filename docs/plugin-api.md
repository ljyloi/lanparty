# LANParty 游戏插件与外部集成 API

LANParty 桌面端提供两套零依赖的本地集成能力，供游戏 Mod（如 Minecraft / 泰拉瑞亚 / 星露谷 / BepInEx 插件）、第三方启动器或自动化脚本一键拉起 LANParty 并创建/加入局域网房间：

1. **`lanparty://` 自定义协议深度链接**：适合在客户端尚未运行时静默拉起 LANParty、分享可点击链接或直接预填建房/入房参数。
2. **本机回环 HTTP / SSE 控制 API**：适合游戏进程内直接建房、拿回 `LP1-...` 邀请口令与 `10.10.0.1` 虚拟 IP、订阅实时成员列表，并绑定 `owner_pid` 在游戏退出时自动关房。

> 插件**无需且无法读取**用户的 VPS 群密钥（`GroupSecret`）。用户只需在 LANParty 桌面端完成一次节点配置（保存在本机 `0600` 权限的 `config.json` 中），游戏插件即可直接调用建房与入房接口。

---

## 1. `lanparty://` 自定义协议与网页中转链接

LANParty 在安装或启动时会自动注册 `lanparty://` 系统协议（Windows 注册表 + 安装包卸载自动清理、macOS `Info.plist` `CFBundleURLTypes`、Linux 用户级 `.desktop` + `xdg-mime`），并启用了 **Wails 单实例锁（`SingleInstanceLock`）**：若程序已在托盘后台运行，重复打开链接或图标会直接唤醒已有实例，不会多开冲突窗口。

### 支持的 URI 列表

| URI 形式 | 行为说明 |
| --- | --- |
| `lanparty://launch` | 启动或唤醒 LANParty 主窗口 |
| `lanparty://launch?minimized=1` | 静默启动至后台（不抢占游戏全屏焦点，配合本地 API 使用） |
| `lanparty://setup/<LPN1-...>` | 打开「好友一键配置节点」安全确认弹窗（展示节点名称与地址，用户确认后导入） |
| `lanparty://join/<LP1-...>` | 打开入房确认弹窗并自动带入服务器、密钥、房间号与密码 |
| `lanparty://join?room=8848&pass=xxx` | 使用已保存的默认信令节点加入指定房号 |
| `lanparty://host?game=Minecraft&port=25565&title=周末开黑&room=8848&pass=xxx` | 唤醒窗口并预填建房表单（可选 `&auto=1` 直接进入建房流程） |

### 微信 / QQ 友好的静态中转链接（`go.html`）

聊天软件通常不会把 `lanparty://` 渲染为可点击超链接，因此 LANParty 同时提供纯静态中转页 `https://ljyloi.github.io/lanparty/go.html`：

- **节点配置分享**：`https://ljyloi.github.io/lanparty/go.html#setup=LPN1-...`
- **房间邀请分享**：`https://ljyloi.github.io/lanparty/go.html#join=LP1-...`

> 隐私安全：口令完整放在 URL 的 `#` 锚点（hash fragment）之后，**浏览器不会把 `#` 后的内容发送给 GitHub Pages 或任何服务器**，全部在本地浏览器中解析并引导唤起桌面客户端（未安装或浏览器拦截时可一键复制口令）。

---

## 2. 本机控制 API（HTTP + SSE）

### 2.1 服务发现文件 `ipc.json`

LANParty GUI 启动后会在 `127.0.0.1` 绑定一个随机空闲端口，并以 `0600`（仅当前用户可读）权限原子写入发现文件 `ipc.json`；退出时自动清理属于本进程的 `ipc.json`。

各平台默认路径（也可在客户端「节点设置 → 好友一键配置与插件接口」中一键复制）：

| 平台 | `ipc.json` 路径 |
| --- | --- |
| **Windows** | `%AppData%\LANParty\ipc.json` |
| **macOS** | `~/Library/Application Support/LANParty/ipc.json` |
| **Linux** | `$XDG_RUNTIME_DIR/lanparty/ipc.json`（若未设置 `XDG_RUNTIME_DIR` 则回落至 `~/.config/LANParty/ipc.json`） |

`ipc.json` 示例内容：

```json
{
  "version": "v0.4.1",
  "protocol": 1,
  "pid": 18432,
  "base_url": "http://127.0.0.1:54321",
  "port": 54321,
  "token": "64位随机十六进制Bearer令牌",
  "started_at": "2026-12-16T10:00:00Z"
}
```

### 2.2 鉴权与安全约束

所有接口强制执行以下校验，确保网页脚本无法通过浏览器 CSRF 或 DNS Rebinding 操控本地客户端：

1. **禁止 `Origin` 头**：携带任意非空 `Origin` 请求头直接返回 `403 Forbidden`。
2. **严格 `Host` 校验**：仅接受 `127.0.0.1:<port>` 或 `localhost:<port>`，其余返回 `403 Forbidden`。
3. **恒定时间 Bearer 鉴权**：必须携带 `Authorization: Bearer <token>`（取自 `ipc.json`），缺失或错误返回 `401 Unauthorized`。
4. **请求体上限**：JSON 请求体最大 `64 KiB`。
5. **绝不泄露密钥**：状态响应与事件流永远不包含 `group_secret`。

---

## 3. 接口明细

### `GET /v1/status`

获取当前客户端状态、房间信息、邀请口令与成员列表。

**响应示例（`200 OK`）**：

```json
{
  "version": "v0.4.1",
  "protocol": 1,
  "configured": true,
  "server_url": "wss://party.example.com/ws",
  "player_name": "Alice",
  "running": true,
  "role": "host",
  "room_code": "8848",
  "invite_code": "LP1-...",
  "deep_link": "lanparty://join/LP1-...",
  "share_url": "https://ljyloi.github.io/lanparty/go.html#join=LP1-...",
  "assigned_ip": "10.10.0.1",
  "host_ip": "10.10.0.1",
  "peer_id": "101",
  "game": "Minecraft",
  "title": "机械动力开荒服",
  "game_port": 25565,
  "signaling_state": "connected",
  "message": "房主 HUB 运行中",
  "members": [
    {
      "peer_id": "101",
      "player_name": "Alice",
      "role": "host",
      "virtual_ip": "10.10.0.1",
      "online": true,
      "is_self": true,
      "path_kind": "本机 HUB"
    }
  ]
}
```

### `POST /v1/room/host`

使用客户端已保存的默认信令节点创建房间并进入（房主固定获得 `10.10.0.1`）。

**请求 JSON 字段**：

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `game` | `string` | 否 | 游戏名称（如 `"Minecraft"`） |
| `title` | `string` | 否 | 房间标题 |
| `game_port` | `int` | 否 | 游戏局域网端口（`0`–`65535`） |
| `room_code` | `string` | 否 | 自定义房号；留空自动生成 4 位房号 |
| `room_pass` | `string` | 否 | 可选房间密码 |
| `player_name` | `string` | 否 | 覆盖昵称；留空使用客户端默认昵称 |
| `disable_direct` | `bool` | 否 | 设为 `true` 时禁用 P2P 打洞（排障用） |
| `owner_pid` | `int` | 否 | 绑定游戏进程 PID：客户端每 3 秒检测一次，该进程退出后自动关房清理虚拟网卡 |
| `wait_ready_ms` | `int` | 否 | 同步等待虚拟 IP 就绪的毫秒数（默认 `4000`，最大 `10000`，`0` 为立即返回） |

**常见状态码**：

- `200 OK`：返回最新的 `LocalAPIStatus` 快照（通常已包含 `assigned_ip`、`invite_code` 与 `share_url`）。
- `409 Conflict`：当前已有联机房间正在运行。
- `412 Precondition Failed`：用户尚未在 LANParty 客户端配置信令节点。

### `POST /v1/room/join`

加入已有房间。支持传入完整 `invite_code`（`LP1-...`，即使未配置默认节点也可加入），或仅传 `room_code`（复用已配置的默认信令节点）。

**请求 JSON 字段**：

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `invite_code` | `string` | 二选一 | `LP1-...` 房间邀请口令 |
| `room_code` | `string` | 二选一 | 房间号（使用已保存默认信令节点） |
| `room_pass` | `string` | 否 | 房间密码（若 `invite_code` 内已含密码则优先用口令内密码） |
| `player_name` | `string` | 否 | 覆盖玩家昵称 |
| `disable_direct` | `bool` | 否 | 是否强制纯中继 |
| `owner_pid` | `int` | 否 | 绑定游戏进程 PID，游戏退出时自动离房 |
| `wait_ready_ms` | `int` | 否 | 等待隧道就绪毫秒数（默认 `4000`，最大 `10000`） |

### `POST /v1/room/leave`

退出当前联机房间（若当前未在房内则幂等返回最新状态）。返回 `200 OK` 及最新 `LocalAPIStatus`。

### `GET /v1/events`（Server-Sent Events）

订阅实时状态推送（最多同时 `32` 个订阅者）：

- 连接建立后立即推送一条 `event: status`（`data:` 为完整的 `LocalAPIStatus` JSON）。
- 房间状态、成员上下线、路径变化时实时推送新的 `event: status`。
- 每 15 秒发送一条 `: ping` 心跳注释保持长连接。

---

## 4. 典型集成流程示例（Python）

当玩家在游戏内点击「对局域网开放 / 邀请好友」时，插件推荐按以下步骤调用：

1. 检查 `ipc.json` 是否存在且对应服务可连；若不存在，通过系统打开 `lanparty://launch?minimized=1` 静默拉起客户端，并轮询等待 `ipc.json` 出现（最多几秒）。
2. 调用 `POST /v1/room/host`，带上游戏名、当前局域网端口与自身 `owner_pid = os.getpid()`。
3. 从返回值取出 `share_url` / `invite_code` 与 `assigned_ip`（`10.10.0.1`），直接展示在游戏内复制给好友。
4. 游戏关闭或停止局域网开放时调用 `POST /v1/room/leave`（即便游戏崩溃，`owner_pid` 看门狗也会在 3 秒内自动关房）。

```python
import json, os, pathlib, sys, time, urllib.request, webbrowser

def ipc_path() -> pathlib.Path:
    if sys.platform == "win32":
        return pathlib.Path(os.environ["APPDATA"]) / "LANParty" / "ipc.json"
    if sys.platform == "darwin":
        return pathlib.Path.home() / "Library" / "Application Support" / "LANParty" / "ipc.json"
    xdg = os.environ.get("XDG_RUNTIME_DIR")
    if xdg:
        return pathlib.Path(xdg) / "lanparty" / "ipc.json"
    return pathlib.Path.home() / ".config" / "LANParty" / "ipc.json"

def ensure_running(timeout_s: float = 8.0) -> dict:
    p = ipc_path()
    if not p.exists():
        webbrowser.open("lanparty://launch?minimized=1")
        deadline = time.time() + timeout_s
        while time.time() < deadline and not p.exists():
            time.sleep(0.25)
    return json.loads(p.read_text(encoding="utf-8"))

ipc = ensure_running()
req = urllib.request.Request(
    f"{ipc['base_url']}/v1/room/host",
    data=json.dumps({
        "game": "Minecraft",
        "title": "周末机械动力服",
        "game_port": 25565,
        "owner_pid": os.getpid(),
        "wait_ready_ms": 5000,
    }).encode("utf-8"),
    headers={
        "Authorization": f"Bearer {ipc['token']}",
        "Content-Type": "application/json",
    },
    method="POST",
)
with urllib.request.urlopen(req, timeout=10) as resp:
    status = json.loads(resp.read().decode("utf-8"))
    print("房间已就绪:", status["room_code"], status["assigned_ip"])
    print("发送给好友:", status["share_url"])
```
