# LANParty

[![CI](https://github.com/ljyloi/lanparty/actions/workflows/ci.yml/badge.svg)](https://github.com/ljyloi/lanparty/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/ljyloi/lanparty)](https://github.com/ljyloi/lanparty/releases/latest)
[![Pages](https://img.shields.io/badge/docs-GitHub%20Pages-0284c7)](https://ljyloi.github.io/lanparty/)

面向游戏玩家的轻量级、可自托管虚拟局域网 P2P 联机工具（基于用户态 WireGuard），把散落各地的朋友连进同一张 `10.10.0.0/24` 局域网，支持《文明 6》《Minecraft》《幻兽帕鲁》《星露谷物语》《泰拉瑞亚》《饥荒联机版》等局域网派对游戏。

**[项目主页](https://ljyloi.github.io/lanparty/)** · **[桌面界面预览](https://ljyloi.github.io/lanparty/gui-preview.html)** · **[在线使用手册](https://ljyloi.github.io/lanparty/guide.html)** · **[穿透原理 Lab](https://ljyloi.github.io/lanparty/how-it-works.html)** · **[下载最新版本](https://github.com/ljyloi/lanparty/releases/latest)**

---

## 核心特性

- **动态网络拓扑（星形 Star ↔ 网状 Mesh 热切换）与房主转让**：默认**星形拓扑（Hub-and-Spoke）**将建连复杂度降为 O(N)，房主可随时**零断线热切至网状 Mesh（全员直连）**或将星形转发中心指定给网络更好的队友（👑 房主与 ⭐ 转发中心解耦）；支持随时转让房主，房主离线后自动移交且房间保活直至全员退出自动回收。
- **4-over-6 优先 + 三端代理 TUN 绕过 + UPnP & 对称 NAT 穿透**：内网统一 IPv4 `10.10.0.0/24`，外层 Happy Eyeballs 自动择优：`LAN 直连 > IPv6 直连 > 公网 IPv4 / UPnP & NAT-PMP / 对称打洞（端口预测 / 生日悖论 / 双端反对角预打洞） > VPS 加密中继`。Windows / macOS / Linux 均支持 Clash / Mihomo / sing-box 代理 TUN 与 Fake-IP DNS 自动绕过，严格优选物理网卡非废弃公网 IPv6，并支持并行 RFC 5389 STUN 兜底 NAT 分类。
- **局域网游戏原生适配**：自动捕获并加密单播透传广播/组播发现包（如文明 6 `255.255.255.255`、Minecraft `224.0.2.60`），内置 9 款热门游戏一键预设（含《僵尸毁灭工程》《CS2》《求生之路 2》）；Windows 启动自动配置虚拟网卡与防火墙放行规则，全程零黑窗弹窗。
- **一体化联机大厅、一键分享链接与单实例锁**：启动连接信令自动完成双栈网络体检与大厅加载（进房才建立虚拟网卡连接），内置 Wails 单实例锁防多开；支持 `LPN1-...` 节点一键配置、`LP1-...` 房间邀请口令、原生 `lanparty://` 协议链接及微信/QQ 可点击的纯前端静态中转链接（`go.html#...`，口令不经过服务器）；内置可折叠拓扑图、事件流与隧道内加密测速。
- **开黑语音频道（DeepFilterNet3 48kHz AI 降噪 + 64 kbps 48kHz Opus + 防吞尾音）**：未进游戏即可在大厅语音频道免 TUN / 免提权直接开麦；房内默认走房主/转发中心网络（Host SFU，零 VPS 流量），离线或弱网时 `< 1.5s` 自动容灾切至 VPS 语音中转不断麦；全程 `roomcrypto` 端到端加密。离线内嵌 **DeepFilterNet3 48 kHz 满血双阶段 AI 降噪**（独立 Dedicated Web Worker + 防吞尾音 `PauseGate`，高 CPU 负载下自动无感回退 `RNNoise` / 纯 Go 48 kHz STFT 护帧）、**双阈值滞回 VAD + 500 ms 尾音保持 + 100 ms 余弦平滑淡出**根治吞尾音，以及零 CGo 纯 Go **`wazero` 48 kHz Fullband Opus（锁定 64 kbps + In-Band FEC / PLC，自动兼容旧版客户端 24 kHz ADPCM）**；同时保留 44.1 kHz 抗蜂鸣重采样、自适应 50/60 Hz 电流麦陷波、每人独立调音（0%~200%）、全局 PTT、本地试麦与麦克风/耳机热切换。
- **房间游戏直播（四端硬件编解码 · 2 层 P2P 接力树 · 零 VPS 流量）**：支持 **Windows**（纯 Go DXGI/PrintWindow + Media Foundation `AV1/HEVC/H.264` 硬编 + WASAPI 单进程防回声游戏抓音）、**macOS**（ScreenCaptureKit + VideoToolbox `HEVC/H.264` + 13.0+ 防回声抓音）、**Linux**（X11/XWayland + `NVENC/VA-API/QSV` 硬编兜底 `libx264` + PipeWire/PulseAudio 抓音）原生开播，以及 **Android 原生客户端 `MediaCodec` 硬件解码观看**；内置 2 层 Cut-Through 接力树、2ms 交错平滑发包、3 层 ABR、`P0 语音 > P1 游戏 > P2 直播` 三级 QoS 与 VPS 中继 1s 硬阻断护栏。
- **房间游戏/文件互传（点对点 + 拖拽共享架 + 按需直连）**：同时支持 1v1 点对点发送与房间共享架（支持系统文件/文件夹原生拖拽上架，文件零上传至 VPS）；内置 `LPB1` 小文件流式打包、大文件分块断点续传与 Mod 增量同步；非房主大文件互传自动协商按需临时 `/32` 直连（严格禁止回落 VPS 中继），叠加「游戏保护」路径感知限速与 `InterceptTUN` P0 语音绝对优先调度，传游戏不卡麦不卡顿。
- **应用内 SHA-256 一键更新 + VPS 加速镜像**：支持在客户端内直接检查更新、查看进度条、强制校验 `SHA256SUMS.txt` 并完成自动替换/安装；服务端零配置内置受 `GroupSecret` 保护的白名单 Release 代理（`/api/release/latest` 与 `/api/release/download/`），国内玩家直连 GitHub 缓慢时自动或一键切至自建 VPS 加速更新。
- **三端原生系统托盘、游戏插件本地 API & 端到端加密零残留**：Windows / macOS / Linux 零依赖原生系统托盘（关闭收进托盘后台挂机、托盘快捷闭麦/复制口令与活动会话防误关确认）及全局快捷键；内置带 Bearer Token 鉴权的本机 HTTP/SSE 游戏插件控制接口（`ipc.json` + `owner_pid` 自动关房）；WireGuard 端到端加密（中继无法解密流量），退出自动清理网卡与临时路由。

---

## 快速开始

### 1. 玩家使用（下载客户端）

从 [GitHub Releases](https://github.com/ljyloi/lanparty/releases/latest) 下载对应系统的客户端（后续支持应用内 SHA-256 校验一键更新与 VPS 镜像加速）：

- **Windows (amd64)**：下载 **`LANParty-Setup-windows-amd64.exe`** 双击安装（已内置官方签名 `wintun.dll`、UAC 提权清单与 `lanparty://` 协议注册，自动创建桌面/开始菜单快捷方式，可在「设置 → 应用」干净卸载）；也提供同样内置 `wintun.dll` 的免安装绿色版 `lanparty-gui-windows-amd64.zip`。
- **macOS (Apple Silicon / Intel)**：解压 `LANParty.app`（无需额外驱动），终端执行：
  ```bash
  xattr -dr com.apple.quarantine ./LANParty.app
  sudo ./LANParty.app/Contents/MacOS/lanparty-gui
  ```
- **Linux (amd64)**：授予 `CAP_NET_ADMIN` 后普通用户启动（安装 `ffmpeg` 与 `pipewire-pulse`/`pulseaudio-utils` 即可开启原生硬编推流与游戏抓音）：
  ```bash
  sudo setcap cap_net_admin=ep ./lanparty-gui && ./lanparty-gui
  ```
- **Android (arm64 / amd64)**：安装 `LANParty-android-*.apk`，支持 VpnService 虚拟局域网接入、Moonlight 一键串流伴侣以及原生 `MediaCodec` 硬件解码观看房间游戏直播。

> 详细建房与星形/网状拓扑热切、好友一键节点配置、9 款热门游戏进房方法、DeepFilterNet3 48kHz AI 降噪与 Opus 语音、四端房间直播、应用内更新与排障 FAQ 请见 **[在线使用手册](https://ljyloi.github.io/lanparty/guide.html)**（或 [docs/user-guide.md](docs/user-guide.md)）。

### 2. 自托管 VPS 服务端（一键部署）

准备一台带公网 IP 的轻量 VPS（推荐双栈 IPv4 + IPv6），开放 **`80/tcp`、`443/tcp`、`3478/udp`、`3479/udp`**，将域名解析到该 VPS（若用 Cloudflare 请关闭橙色云朵代理、选「仅 DNS / DNS Only」）后运行：

```bash
git clone https://github.com/ljyloi/lanparty.git && cd lanparty
LANPARTY_DOMAIN=party.example.com LANPARTY_SECRET=your_secret docker compose up -d --build
```

> 升级新版 `lanparty-server` 后无需额外配置，即自动为同群客户端提供受 `LANPARTY_SECRET` 保护的 Release 更新镜像加速；纯 IP 免域名部署、`/api/stats` 监控接口、限流参数及 CLI 完整参数速查见 [使用手册 · VPS 部署](docs/user-guide.md#9-自托管-vps-部署指南)。

### 3. 从源码构建与测试

```bash
# 全量竞态测试（含端到端 WireGuard 互通与隧道内测速）
go test -race ./...

# 构建服务端、CLI 与便携 GUI（前端资产已内嵌，无需 npm）
go build -o bin/lanparty-server ./cmd/server
go build -o bin/lanparty-agent ./cmd/agent
go build -tags production -o bin/lanparty-gui ./cmd/gui   # Linux 需加 webkit2_41 tag
```

Linux 单机多命名空间游戏流量烟雾测试：`sudo python3 internal/agent/linux_game_smoke.py bin/lanparty-server bin/lanparty-agent`。

---

## 文档导航

| 文档 | 说明 |
| --- | --- |
| [项目主页](https://ljyloi.github.io/lanparty/) | 交互式拓扑展示、四端快速上手与游戏速查 |
| [桌面界面预览](https://ljyloi.github.io/lanparty/gui-preview.html) | 在线体验真实桌面端 GUI（动态 Star/Mesh 拓扑、DeepFilterNet3 + Opus 48kHz 语音、游戏直播、共享架与主题切换） |
| [使用手册（网页版）](https://ljyloi.github.io/lanparty/guide.html) / [Markdown](docs/user-guide.md) | 安装与一键更新、动态拓扑与房主转让、9 款游戏实操、DeepFilterNet3 降噪与 48kHz Opus 语音、房间直播、文件互传、托盘快捷键、VPS 部署与排障 FAQ |
| [游戏插件与本地控制 API](docs/plugin-api.md) | `lanparty://` 深度链接、静态中转页 `go.html`、`ipc.json` 发现与本机 HTTP/SSE 建房接口 |
| [穿透原理 Lab](https://ljyloi.github.io/lanparty/how-it-works.html) | 交互式演示：4-over-6 封装、单端口字节分流、双端对称反对角与生日悖论模拟器 |
| [NAT 穿透技术白皮书](docs/nat-traversal.md) | 双端口 NAT 分类算法、对称型穿透数学推导与学术论文参考 |
| [架构与协议设计](docs/design.md) | 整体架构、信令与 UDP 帧格式、TUN 拦截、语音/文件互传与三级 QoS 概览 |
| [语音与文件互传详细设计](docs/voice-and-transfer-design.md) | 双模 SFU 开黑语音容灾、端到端加密、点对点/共享架互传与按需 `/32` 直连协议 |
| [房间游戏直播详细设计](docs/live-stream-design.md) | 四端原生硬件编解码、`AV1 > HEVC > H.264` 协商、2 层 Cut-Through 接力树、2ms 交错 Pacer、三级 QoS 与 VPS 零流量护栏 |

---

## 目录结构

```text
lanparty/
├── cmd/
│   ├── server/          # 公网服务端（大厅 + WSS 信令 + 双端口探测 + 加密 UDP/语音中继 + Release 加速镜像）
│   ├── agent/           # 跨平台 CLI 客户端（-invite / -list / -net-check / -version）
│   └── gui/             # Wails 便携 GUI（单实例锁、lanparty:// 协议、本地插件 API、应用内 SHA-256 更新、DeepFilterNet3 语音桥、房间直播面板）
├── mobile/              # gomobile 核心桥接（Android VpnService TUN + VirtualUDP 直播帧/音频回调）
├── android/             # 原生 Kotlin Jetpack Compose 客户端（VpnService + MediaCodec 硬解直播观看 + AudioTrack）
├── pkg/
│   ├── protocol/        # 信令协议、UDP 包分流、Relay/Punch/Voice/Stream 帧编解码与 LP1/LPN1 口令
│   └── roomcrypto/      # X25519 + ChaCha20-Poly1305 端到端语音加密与安全路径校验
├── internal/
│   ├── server/          # 内存大厅、动态拓扑与房主转让、NAT 策略协商、共享架、2 层直播树调度、双模语音频道与 Release 代理
│   ├── version/         # 构建版本与提交号注入
│   └── agent/
│       ├── netstack/    # 双栈复用、代理 TUN 绕过、对称打洞与路径择优
│       ├── tunnel/      # 用户态 WireGuard、广播拦截、动态 Star/Mesh 路由、VirtualUDP 与三级 QoS（P0/P1/P2）
│       ├── stream/      # P2P 直播引擎、2ms 交错 Pacer、Cut-Through 接力、3 层 ABR 与 Win/macOS/Linux 原生采集编码
│       ├── voice/       # 双模 SFU 语音引擎、纯 Go wazero 48kHz Opus（FEC/PLC）、防吞尾音滞回 VAD、STFT 兜底与工频陷波
│       ├── transfer/    # 点对点与房间共享架传输引擎、LPB1 小文件流与增量同步
│       └── shortcut/    # 非房主按需 /32 临时直连状态机（严格禁止回落 VPS 中继）
├── deploy/              # Caddyfile、systemd 单元、Windows Inno Setup、macOS .app 与 Android APK 构建脚本
└── docs/                # GitHub Pages 站点（含 go.html 中转页）、使用手册、插件 API 与设计文档
```
