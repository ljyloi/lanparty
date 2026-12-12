# LANParty

[![CI](https://github.com/ljyloi/lanparty/actions/workflows/ci.yml/badge.svg)](https://github.com/ljyloi/lanparty/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/ljyloi/lanparty)](https://github.com/ljyloi/lanparty/releases/latest)
[![Pages](https://img.shields.io/badge/docs-GitHub%20Pages-0284c7)](https://ljyloi.github.io/lanparty/)

面向游戏玩家的轻量级、可自托管虚拟局域网 P2P 联机工具（基于用户态 WireGuard），把散落各地的朋友连进同一张 `10.10.0.0/24` 局域网，支持《文明 6》《Minecraft》《幻兽帕鲁》《星露谷物语》《泰拉瑞亚》《饥荒联机版》等局域网派对游戏。

**[项目主页](https://ljyloi.github.io/lanparty/)** · **[在线使用手册](https://ljyloi.github.io/lanparty/guide.html)** · **[穿透原理 Lab](https://ljyloi.github.io/lanparty/how-it-works.html)** · **[下载最新版本](https://github.com/ljyloi/lanparty/releases/latest)**

---

## 核心特性

- **房主星型拓扑（Hub-and-Spoke）**：建连复杂度从 O(N²) 降为 O(N)，房主固定 `10.10.0.1`，玩家只需配置 1 个 Peer；房主用户态自动完成玩家间三层转发。
- **4-over-6 优先 + 代理 TUN 绕过 + 对称 NAT 穿透**：内网统一 IPv4 `10.10.0.0/24`，外层 Happy Eyeballs 自动择优：`LAN 直连 > IPv6 直连 > 公网 IPv4 / 对称打洞（端口预测 / 生日悖论 / 双端反对角预打洞） > VPS 加密中继`。内置 Windows 代理 TUN（如 Clash / Mihomo）与 Fake-IP DNS 自动绕过，严格优选物理网卡非废弃公网 IPv6，并支持 RFC 5389 STUN 兜底 NAT 分类。
- **局域网游戏原生适配**：自动捕获并加密单播透传广播/组播发现包（如文明 6 `255.255.255.255`、Minecraft `224.0.2.60`），内置 6 款游戏一键预设；Windows 静默配置虚拟网卡零黑窗弹窗。
- **一体化联机大厅与一键口令**：启动连接信令自动完成双栈网络体检与大厅加载（进房才建立虚拟网卡连接），支持随时断开/切换信令节点；房主复制 `LP1-...` 房间口令，朋友粘贴即可免填服务器与密码一键入房；内置可折叠事件流（含代理绕过、候选端点与打洞策略）与隧道内加密测速。
- **端到端加密 & 三端零残留**：WireGuard 端到端加密（中继无法解密流量）；支持 Windows（Wintun）、macOS（内置 `utun`）与 Linux（`/dev/net/tun`），退出自动清理网卡与临时路由。

---

## 快速开始

### 1. 玩家使用（下载客户端）

从 [GitHub Releases](https://github.com/ljyloi/lanparty/releases/latest) 下载对应系统的便携版 GUI（约 4 MB）：

- **Windows (amd64)**：下载 **`LANParty-Setup-windows-amd64.exe`** 双击安装（已内置官方签名 `wintun.dll` 与 UAC 提权清单，自动创建桌面/开始菜单快捷方式，可在「设置 → 应用」干净卸载）；也提供同样内置 `wintun.dll` 的免安装绿色版 `lanparty-gui-windows-amd64.zip`。
- **macOS (Apple Silicon / Intel)**：解压 `LANParty.app`（无需额外驱动），终端执行：
  ```bash
  xattr -dr com.apple.quarantine ./LANParty.app
  sudo ./LANParty.app/Contents/MacOS/lanparty-gui
  ```
- **Linux (amd64)**：授予 `CAP_NET_ADMIN` 后普通用户启动：
  ```bash
  sudo setcap cap_net_admin=ep ./lanparty-gui && ./lanparty-gui
  ```

> 详细建房流程、6 款热门游戏进房方法、遥测指标解读与排障 FAQ 请见 **[在线使用手册](https://ljyloi.github.io/lanparty/guide.html)**（或 [docs/user-guide.md](docs/user-guide.md)）。

### 2. 自托管 VPS 服务端（一键部署）

准备一台带公网 IP 的轻量 VPS（推荐双栈 IPv4 + IPv6），开放 **`80/tcp`、`443/tcp`、`3478/udp`、`3479/udp`**，将域名解析到该 VPS（若用 Cloudflare 请关闭橙色云朵代理、选「仅 DNS / DNS Only」）后运行：

```bash
git clone https://github.com/ljyloi/lanparty.git && cd lanparty
LANPARTY_DOMAIN=party.example.com LANPARTY_SECRET=your_secret docker compose up -d --build
```

> 暂没有域名也可直接用纯 IP + Caddy 短期 IP 证书快速起步，裸机 Linux 部署、`/api/stats` 监控接口、限流参数及 CLI 完整参数速查见 [使用手册 · VPS 部署](docs/user-guide.md#5-自托管-vps-部署指南)。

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
| [项目主页](https://ljyloi.github.io/lanparty/) | 交互式星型拓扑展示、四端快速上手与游戏速查 |
| [使用手册（网页版）](https://ljyloi.github.io/lanparty/guide.html) / [Markdown](docs/user-guide.md) | 安装配置、游戏联机实操、网络体检解读、VPS 部署、CLI 参数与排障 FAQ |
| [穿透原理 Lab](https://ljyloi.github.io/lanparty/how-it-works.html) | 交互式演示：4-over-6 封装、单端口字节分流、双端对称反对角与生日悖论模拟器 |
| [NAT 穿透技术白皮书](docs/nat-traversal.md) | 双端口 NAT 分类算法、对称型穿透数学推导与学术论文参考 |
| [架构与协议设计](docs/design.md) | 整体架构、信令与 UDP 帧格式、TUN 拦截与三端网卡调优设计 |

---

## 目录结构

```text
lanparty/
├── cmd/
│   ├── server/          # 公网服务端（大厅 + WSS 信令 + 双端口探测 + 加密 UDP 中继）
│   ├── agent/           # 跨平台 CLI 客户端（-invite / -list / -net-check / -version）
│   └── gui/             # Wails 便携 GUI（内嵌前端资源，复用 Agent）
├── pkg/protocol/        # 信令协议、UDP 包分流、Relay/Punch 编解码与 LP1 邀请口令
├── internal/
│   ├── server/          # 内存大厅、NAT 策略协商、房间管理与中继令牌桶限流
│   ├── version/         # 构建版本与提交号注入
│   └── agent/           # netstack（双栈复用/对称打洞/路径择优）与 tunnel（WG/拦截/三端网卡）
├── deploy/              # Caddyfile、systemd 单元、macOS .app 打包脚本
└── docs/                # GitHub Pages 站点（主页 / 在线手册 / 交互原理 Lab）与设计文档
```
