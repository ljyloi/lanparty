# LANParty

面向游戏玩家的轻量级、可自托管虚拟局域网 P2P 联机工具（基于用户态 WireGuard），专为《文明 6》《Minecraft》《幻兽帕鲁》《星露谷物语》《泰拉瑞亚》《饥荒联机版》等局域网派对游戏打造。

> **项目主页**：[https://ljyloi.github.io/lanparty/](https://ljyloi.github.io/lanparty/) · **在线使用手册**：[guide.html](https://ljyloi.github.io/lanparty/guide.html)（[Markdown 版](docs/user-guide.md)）· **穿透原理 Lab**：[how-it-works.html](https://ljyloi.github.io/lanparty/how-it-works.html) · **下载**：[Releases](https://github.com/ljyloi/lanparty/releases/latest)

## 核心特点

- **房主中心星型拓扑（Hub-and-Spoke）**：替代复杂全互联 Mesh，建连复杂度从 O(N²) 降为 O(N)，玩家端仅需配置 1 个 Peer（房主）。
- **4-over-6 优先 + 对称型 NAT 穿透 + Happy Eyeballs 择优**：虚拟内网统一 `10.10.0.0/24`（兼容只认 IPv4 的老游戏），外层自动择优：`LAN 直连 > IPv6 公网直连 (4-over-6) > 公网 IPv4 / NAT 打洞（支持端口预测、生日悖论、双端对称反对角预打洞） > VPS 加密中继兜底`。
- **一键邀请口令 + 实时链路遥测**：房主一键复制 `LP1-...` 房间邀请口令，朋友粘贴即可免填服务器、群密钥与房间密码一键入房；工作台实时展示各玩家网络类型（公网 IPv4 / IPv6 / Cone / 对称步长）、延迟与抖动、实时收发速率、直连包占比及隧道内一键加密测速。
- **深度局域网游戏适配**：
  - 广播/组播捕获与单播透传（支持《文明 6》`255.255.255.255` 与《Minecraft》`224.0.2.60`）。
  - 房主用户态三层转发（`10.10.0.x -> 10.10.0.y`），兼容玩家间状态互访，不污染系统路由表。
  - Windows / macOS / Linux 三端虚拟网卡自动调优（MTU `1280`、路由冲突检测、退出零残留）。
- **极轻自托管 VPS**：服务端单二进制，内存维护游戏大厅、WebSocket 信令、双端口公网地址探测与端到端加密 UDP 中继（服务器无法解密游戏流量）。

## 项目结构

```text
lanparty/
├── cmd/
│   ├── server/                 # 公网轻量 VPS 服务端（大厅 + 信令 + 双端口探测 + UDP 加密中继）
│   ├── agent/                  # 客户端 Agent CLI（支持 -invite 口令加入、-list、-net-check、-version）
│   └── gui/                    # Wails 便携 GUI（内嵌前端资产，复用 Agent）
├── pkg/
│   └── protocol/               # 信令 JSON 协议、UDP 包分类器、Relay/Punch 编解码、LP1 邀请口令
├── internal/
│   ├── server/                 # 服务端核心：内存大厅、NAT 策略协商、房间/IP 管理、UDP 中继限流
│   ├── version/                # 构建版本与提交号注入元数据
│   └── agent/
│       ├── netstack/           # 双栈独立 Socket 复用、双端口 NAT 分类、对称打洞、Happy Eyeballs 择优与流量统计
│       └── tunnel/             # WireGuard 引擎抽象、InterceptTUN 拦截规则、隧道内 ICMP 测速、三端网卡配置
└── docs/
    ├── index.html              # GitHub Pages 项目主页（快速上手 / 交互拓扑 / 游戏速查）
    ├── guide.html              # 在线完整使用手册（侧边目录 / 关键字搜索 / 排障 FAQ）
    ├── user-guide.md           # Markdown 版完整使用手册
    ├── how-it-works.html       # 单文件交互式原理演示页（反对角模拟器 / 生日悖论 / 拓扑动画）
    ├── nat-traversal.md        # 穿透原理、对称型 NAT 算法数学推导与论文参考
    └── design.md               # 详细架构与协议设计文档
```

## 快速开始

```bash
# 运行全部单元测试与端到端 WireGuard 互通 / 隧道内测速测试
go test -race ./...

# 构建服务端与客户端 CLI
go build -o bin/lanparty-server ./cmd/server
go build -o bin/lanparty-agent ./cmd/agent

# 构建 GUI（前端已嵌入二进制，无需 npm）
go build -tags production -o bin/lanparty-gui ./cmd/gui
```

### Wails 便携 GUI

GUI 集成了深色/白天/自动主题、6 款热门游戏快速预设、一键复制/解析 `LP1-...` 邀请口令、游戏大厅搜索、房主双栈网络体检、运行环境预检（管理员权限 / `wintun.dll` / `CAP_NET_ADMIN`）、星型拓扑可视化、房间实时成员监控（各玩家网络类型徽章、传输路径与打洞策略、延迟 ± 抖动、实时速率与直连包占比）、隧道内一键加密测速，以及信令断线自动重连保护。Windows 交叉构建不显示控制台窗口的单文件版本：

```bash
GOOS=windows GOARCH=amd64 go build -tags production -ldflags "-H=windowsgui" -o bin/lanparty-gui.exe ./cmd/gui
```

Windows 运行房间连接时仍需把官方签名的 amd64 `wintun.dll` 放到 `lanparty-gui.exe` 同级目录，并以**管理员权限**运行；系统还需安装 WebView2 Runtime（多数 Windows 10/11 已预装）。`wintun.dll` 只由系统动态加载，GUI 的界面和前端资源已经嵌入可执行文件。在 Linux 上编译 GUI 需要 GTK/WebKitGTK 开发包，例如 `pkg-config libgtk-3-dev libwebkit2gtk-4.1-dev`（构建时加上 `-tags production,webkit2_41`）。

### 在 Linux 上联机

Linux 客户端需要可用的 `/dev/net/tun`。使用 GUI 建房或加房前，可给本地构建的客户端可执行文件授予 `CAP_NET_ADMIN`，再以普通桌面用户启动。重新构建后需重新设置权限。

```bash
go build -tags production,webkit2_41 -o bin/lanparty-gui ./cmd/gui
sudo setcap cap_net_admin=ep bin/lanparty-gui
./bin/lanparty-gui
```

CLI 与 GUI 共用同一套网卡配置。建房或加房时，客户端会配置虚拟 IPv4 地址和游戏发现路由（`255.255.255.255/32` 广播、`224.0.2.60/32` 组播），退出时由内核随 TUN 网卡一同清理。如果检测到与虚拟子网 `10.10.0.0/24` 冲突的 IPv4 路由，客户端会拒绝启动隧道并显示冲突路由。默认网关与主路由表中的拆分默认路由（如 OpenVPN `redirect-gateway def1` 添加的两条 `/1`）可与虚拟子网共存。

可用下面的命令在一台 Linux 机器上复现模拟游戏流量测试。测试需要 root、Python 3、iproute2、util-linux 和 OpenSSL。房主和玩家分别运行在独立的网络命名空间，通过 UDP 中继传输模拟的文明 VI 广播、Minecraft 组播和游戏单播，再验证单播回复与退出清理。

```bash
go build -o bin/lanparty-server ./cmd/server
go build -o bin/lanparty-agent ./cmd/agent
sudo python3 internal/agent/linux_game_smoke.py bin/lanparty-server bin/lanparty-agent
```

### 在 macOS 上联机（Apple Silicon & Intel）

macOS 客户端直接复用系统内置 `utun` 虚拟网卡驱动，**无需安装额外驱动**（自动分配可用 `utunN`、配置 `10.10.0.x/24` 地址、MTU `1280` 与局域网游戏发现路由，退出时自动清理，并自动检测与 `10.10.0.0/24` 冲突的现有路由）。

从 Release 下载对应架构的 `lanparty-gui-darwin-arm64.zip`（M 系列芯片）或 `lanparty-gui-darwin-amd64.zip`（Intel 芯片）解压出 `LANParty.app` 后，由于未经过 Apple 公证且创建 `utun` 与写路由表需要 root 权限，在终端执行：

```bash
# 首次运行移除下载隔离属性（Quarantine）
xattr -dr com.apple.quarantine ./LANParty.app

# 以管理员权限启动 GUI（也可使用 CLI：sudo ./lanparty-agent -invite "LP1-..." -name Bob）
sudo ./LANParty.app/Contents/MacOS/lanparty-gui
```

在 macOS 本机从源码编译并打包 `.app`：

```bash
go build -tags production -o bin/lanparty-gui ./cmd/gui
./deploy/package-macos-app.sh bin/lanparty-gui bin/LANParty.app
sudo ./bin/LANParty.app/Contents/MacOS/lanparty-gui
```

### 实机运行（Windows / CLI）

在 Windows 上启用真实虚拟网卡需要将官方签名的 `wintun.dll`（amd64，可从 [wintun.net](https://www.wintun.net/) 下载）放到 `lanparty-agent.exe` 同级目录，并以**管理员权限**运行：

公网信令和大厅接口要求 TLS。下例假设 `party.example.com` 指向 VPS，证书与域名匹配且受客户端信任。

```powershell
# 1. 启动公网信令（HTTPS 和 WSS）与 UDP 加密中继
.\bin\lanparty-server.exe -http :8443 -tls-cert fullchain.pem -tls-key privkey.pem -udp :3478 -public-relay party.example.com:3478 -secret myparty

# 2. 房主建房（获得虚拟 IP 10.10.0.1，启动后日志会输出一键邀请口令 LP1-...）
.\bin\lanparty-agent.exe -server wss://party.example.com:8443/ws -secret myparty -room 8848 -role host -name Alice -game "Civilization VI" -title "Friday Night" -game-port 62900 -password civ6

# 3. 玩家入房（直接粘贴房主的邀请口令，或手动指定 -server / -room / -password）
.\bin\lanparty-agent.exe -invite "LP1-..." -name Bob
```

也可以由同机反向代理提供 HTTPS 和 WSS，把 HTTP 请求和 WebSocket 升级转发到默认的 `127.0.0.1:8080`。UDP 中继需要开放 `3478/udp`；若同时开放 `3479/udp`（服务端默认自动在主端口 `+1` 监听第二 Echo 端口，可通过 `-udp-echo2` 自定义或设为 `off` 关闭），客户端将自动执行双端口 NAT 类型检测（公网 IPv4 / Cone / 对称线性步长 / 对称随机），并由服务端协商对称型 NAT 进阶打洞策略（端口预测、Birthday Paradox 生日悖论、双端对称反对角多洞 + 低 TTL 预打洞）。单机调试可以用 `ws://127.0.0.1:8080/ws`。服务端默认提供 `25s` 的断线重连宽限期（可通过 `-reconnect-grace` 调整，如 `-reconnect-grace 30s`），房主或玩家网络抖动时客户端会自动保活隧道并重连恢复原虚拟 IP，主动断开时则立即释放。

### 游戏大厅列表

玩家入房前可以先查看服务端大厅中的在线房间（服务端配置了 `-secret` 时需提供相同的群密钥）：

```powershell
.\bin\lanparty-agent.exe -server wss://party.example.com:8443/ws -secret myparty -list
# ROOM  GAME             TITLE         HOST   PLAYERS  PORT   PASSWORD
# 8848  Civilization VI  Friday Night  Alice  1/16     62900  yes
```

同一份列表也可以通过 HTTPS 获取，群密钥放在 `X-LANParty-Secret` 请求头中，密钥错误时返回 `401`：

```bash
curl -H "X-LANParty-Secret: myparty" https://party.example.com:8443/api/rooms
```

### 房主网络体检

每位玩家连接同一个中继测一次 IPv4 / IPv6 UDP 往返延迟及 IPv4 NAT 类型（需服务端开放第二 Echo 端口）。体检无需建房，也无需启动 Wintun。

```powershell
.\bin\lanparty-agent.exe -server wss://party.example.com:8443/ws -net-check
```

已知中继地址时，可以用 `-relay party.example.com:3478 -net-check` 直接测量。输出显示本地端点、中继观察到的端点以及检测到的 IPv4 NAT 类型（公网 IPv4 / Cone / 对称型端口递增及步长 / 对称型随机端口）。选房主时可优先考虑原生 IPv6 UDP 可达或公网 IPv4 的玩家，其次是 IPv4 Cone NAT 玩家；若存在对称型 NAT 玩家，服务端会自动按双方 NAT 组合协商端口预测、生日悖论或反对角打洞策略。

## VPS 一键部署与自动发版

### Docker Compose + Caddy 自动 HTTPS/WSS

仓库内置 [Dockerfile](Dockerfile)、[docker-compose.yml](docker-compose.yml) 与 [deploy/Caddyfile](deploy/Caddyfile)，使用 `host` 网络模式保留原生 IPv4/IPv6 UDP 源地址（完整支持 4-over-6 探测与直连），由 Caddy 自动申请并续签 TLS 证书：

```bash
# 需提前开放 80/tcp、443/tcp、3478/udp，建议同时开放 3479/udp 以启用双端口 NAT 分类
LANPARTY_DOMAIN=party.example.com LANPARTY_SECRET=myparty docker compose up -d --build
```

裸机 Linux 部署可直接参考 [deploy/lanparty-server.service](deploy/lanparty-server.service)。服务端默认启用单会话 UDP 中继令牌桶限流（`-relay-max-pps 2000`、`-relay-max-bytes-per-sec 4194304`），并提供鉴权运行指标接口：

```bash
curl -H "X-LANParty-Secret: myparty" https://party.example.com/api/stats
```

### GitHub 自动发布二进制（Release）

推送 `v*` 格式标签（如 `git tag v0.2.0 && git push origin v0.2.0`）将自动触发 [.github/workflows/release.yml](.github/workflows/release.yml)，在全量 `-race` 测试通过后注入构建版本号并编译发布 Linux / Windows / macOS（Apple Silicon `arm64` & Intel `amd64`，含 `LANParty.app`）服务端、客户端 CLI、便携 GUI 及 `SHA256SUMS.txt`。

## 迭代路线图

- [x] **Phase 0（骨架）**：初始化仓库、共享协议与分流器、服务端内存大厅/UDP 中继骨架、客户端网络栈与 TUN 拦截规则。
- [x] **Phase 1（通网）**：接入 WebSocket 信令与 `wireguard-go` + `wintun`，实现自定义 `RelayBind`（逻辑 Peer Endpoint），跑通 `10.10.0.1 ↔ 10.10.0.2` 端到端加密中继互通。
- [x] **Phase 2（直连与对称穿透）**：实现同 Socket 公网双栈 Echo 探测（公网 IPv4 / IPv4 NAT 分类 + IPv6 RFC 4941 隐私地址）、`punch_start` 同时打洞、对称 NAT 进阶策略（端口预测 / 生日悖论 / 双端对称反对角低 TTL 预打洞）、`MagicBind` Happy Eyeballs 无缝升级 P2P 裸直连与断线自动回落中继。
- [x] **Phase 3（游戏适配）**：落地 `InterceptTUN` 广播/组播加密透传（《文明 6》`255.255.255.255` + 《Minecraft》`224.0.2.60`）、房主用户态三层转发（`10.10.0.x -> 10.10.0.y`）、Windows `Private` 专用网络与广播路由自动配置及退出清理。
- [x] **Phase 4（体验打磨与可观测性）**：Wails 便携单文件 GUI（深色/白天双主题 + 实时星型拓扑 + 成员网络类型徽章 + 延迟/抖动/实时速率/直连包占比 + 隧道内一键加密测速 + 运行环境预检）、`LP1-...` 一键邀请口令、游戏大厅列表、「谁最适合当房主」网络体检、信令断线保活重连与房主闪断宽限期、双栈中继择优、中继防滥用限流与 Docker/Caddy 一键部署及自动 Release 流水线。
