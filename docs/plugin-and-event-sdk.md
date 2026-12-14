# LANParty 扩展底座与事件总线开发者指南

LANParty 在保持核心网络栈单二进制、零 CGO、跨平台一致的前提下，开放了三个标准化扩展底座：

1. **音频 DSP Wasm 插件（`lp.audio.v1`）**：运行在 `AudioWorklet` 实时音频线程，零文件/网络权限，支持内置变调器与第三方 `.wasm` 导入；
2. **本地工具 WASI 能力沙箱（`lp.wasi.v1`）**：基于纯 Go `wazero`，仅只读挂载本次选定的单个 `/workspace` 目录，零网络/环境变量权限，适合整合包校验器、存档分析器等本地工具；
3. **通用大厅/房间事件总线 & 本地游戏 SDK 网关（`lp.event.v1`）**：供游戏、Mod、启动器与外部机器人通过简洁的 HTTP + WebSocket JSON API 双向收发事件（如游戏开服自动广播、房内询问自动加入）。

---

## 1. 音频 DSP Wasm 插件规范（`lp.audio.v1`）

### 1.1 目录与打包格式
打包为 `.zip`（通过 GUI「扩展与事件 → 音频 Wasm 插件 → 导入 .zip」安装），包内包含：
- `manifest.json`
- `<entry>.wasm`（**必须零外部 Wasm imports**，导入时宿主会使用 `wazero` 预检并执行冒烟测试）

`manifest.json` 示例（与内置变调试验插件一致）：
```json
{
  "id": "lanparty.builtin.pitch-shift",
  "name": "变调器 (Wasm 试验插件)",
  "version": "1.0.0",
  "kind": "audio_dsp",
  "abi": "lp.audio.v1",
  "entry": "pitch_shift.wasm",
  "description": "实时双抽头 Hann 窗颗粒变调器",
  "params": [
    { "id": 0, "key": "pitch_semitones", "label": "音高偏移", "type": "float", "min": -8, "max": 8, "step": 0.5, "default": 4, "unit": "半音" },
    { "id": 1, "key": "mix", "label": "干湿比", "type": "float", "min": 0, "max": 1, "step": 0.05, "default": 1, "unit": "" }
  ]
}
```

### 1.2 Wasm 导出符号（纯数值、零 GC）
| 导出符号 | 签名 | 说明 |
| :--- | :--- | :--- |
| `memory` | `WebAssembly.Memory` | 线性内存 |
| `lp_audio_abi_version` | `() -> i32` | 必须返回 `1` |
| `lp_audio_init` | `(sample_rate: f32, max_frames: i32) -> i32` | 初始化状态，返回 `0` 表示成功 |
| `lp_audio_reset` | `() -> void` | 清空延迟线/滤波器状态 |
| `lp_audio_set_param` | `(param_id: i32, value: f32) -> void` | 实时更新参数 |
| `lp_audio_in_ptr` | `() -> i32` | 输入缓冲 `f32[max_frames]` 偏移 |
| `lp_audio_out_ptr` | `() -> i32` | 输出缓冲 `f32[max_frames]` 偏移 |
| `lp_audio_process` | `(frames: i32) -> i32` | 处理输入并写入输出，返回 `0` 成功 |

参考实现见 [`internal/agent/plugin/audio/builtin/pitch_shift.c`](../internal/agent/plugin/audio/builtin/pitch_shift.c)。

---

## 2. 本地工具 WASI 沙箱规范（`lp.wasi.v1`）

### 2.1 沙箱安全边界
- **文件系统**：仅当 `permissions.fs == "readonly_workspace"` 且用户显式选择了目录时，才以**严格只读**方式挂载该单目录到 `/workspace`；
- **零网络 / 零宿主机环境变量**：仅暴露 `LP_ABI=lp.wasi.v1` 与 `LP_TRIGGER`；
- **资源硬限**：内存默认 `64 MiB`（封顶 `256 MiB`），超时默认 `10s`（封顶 `60s`），`stdout`/`stderr` 各自封顶 `2 MiB`。

### 2.2 编译与 I/O 契约
任何支持 `wasm32-wasi` 的语言均可编写（例如 Go：`GOOS=wasip1 GOARCH=wasm go build -o plugin.wasm .`）：
- 从 `stdin` 读取 JSON（`ToolInput`：包含 `abi`、`trigger`、`workspace`、`room`、`params`）；
- 向 `stdout` 输出 JSON（`ToolOutput`：包含 `status`、`summary`、`diagnostics[]`、`suggested_actions[]`）。

---

## 3. 通用事件总线 & 本地游戏 SDK API（`lp.event.v1`）

### 3.1 本地游戏 / Mod 接入（零服务器配置 · 高安全鉴权）

LANParty 启动后会在 `127.0.0.1` 随机端口开启本地网关，并将连接信息写入仅当前用户可读（`0600`）的发现文件：
- Linux: `~/.config/lanparty/sdk-discovery.json`
- macOS: `~/Library/Application Support/LANParty/sdk-discovery.json`
- Windows: `%LOCALAPPDATA%\LANParty\sdk-discovery.json`

安全约束：
- 必须通过 `Authorization: Bearer <token>` 传递会话 Token（禁止写在 URL Query 中）；
- 必须携带 `X-LP-App-ID`（`[a-z0-9._-]`）与 `X-LP-App-Name`；
- 严格拒绝携带 `Origin` 头的浏览器跨站请求，严格校验 `Host` 匹配 `127.0.0.1:<port>`（防 DNS 重绑定）；
- 默认开启「新应用弹窗授权」：首次未知 `app_id` 接入时需用户在 GUI 确认，可随时一键撤销并立即踢断连接。

#### 极简 3 个端点
1. **`GET /sdk/v1/status`**：获取当前房间状态、本机虚拟 IP、成员列表与共享架子摘要（不含任何密钥或中继 Token）。
2. **`POST /sdk/v1/events`**：发布事件。支持在 JSON payload 中使用 `"$self.virtual_ip"` 占位符，由本地网关自动展开为真实虚拟 IP（如 `10.10.0.1`），并由服务端权威盖章发送者身份。
3. **`WS /sdk/v1/events?topics=game.server.*&scope=room&include_retained=true`**：订阅匹配通配符的实时事件与粘性（Retained）状态快照，并可在同一连接上双向发送 `event_publish` / `event_ack`。

#### 示例：游戏开服发布 + 房内订阅询问加入（Python）
```python
import json, pathlib, urllib.request

disc = json.loads(pathlib.Path("~/.config/lanparty/sdk-discovery.json").expanduser().read_text())
headers = {
    "Authorization": f"Bearer {disc['token']}",
    "X-LP-App-ID": "mc-lanparty-bridge",
    "X-LP-App-Name": "Minecraft 联机助手",
    "Content-Type": "application/json",
}

# 房主开服时发布粘性事件（后进房的玩家也能立刻收到）
body = json.dumps({
    "topic": "game.server.started",
    "scope": "room",
    "retain_key": "world-1",
    "ttl_sec": 300,
    "payload": {
        "game_id": "minecraft",
        "title": "生存服已开服",
        "connect_host": "$self.virtual_ip",
        "connect_port": 25565,
        "join_prompt": "房主已开启服务器，是否自动加入？"
    }
}).encode()

req = urllib.request.Request(f"{disc['http_base']}/events", data=body, headers=headers)
urllib.request.urlopen(req)
```

### 3.2 远程服务端机器人 / 独立服接入
服务端支持通过 `-event-tokens-file tokens.json` 配置带作用域（`scopes` 与 `rooms` 白名单）的远程 App/Bot Token：
- `POST /api/v1/events`（单次推送，适合独立服启动脚本 `curl`）
- `WS /ws/events`（长连接双向事件流，适合 QQ / Discord / KOOK 机器人）
- 系统自动发出的只读事件（客户端不可伪造 `system.*`）：`system.room.created`、`system.room.closed`、`system.room.member_joined`、`system.room.member_left`、`system.shelf.updated`。
