# LANParty 使用手册

> 在线网页版手册：[https://ljyloi.github.io/lanparty/guide.html](https://ljyloi.github.io/lanparty/guide.html)  
> 交互式 NAT 穿透原理演示：[how-it-works.html](how-it-works.html) · 数学推导：[nat-traversal.md](nat-traversal.md)

## 目录

1. [下载与安装（Windows / macOS / Linux）](#1-下载与安装)
2. [建房与一键口令加入](#2-建房与一键口令加入)
3. [热门游戏联机实操](#3-热门游戏联机实操)
4. [读懂网络体检与链路遥测](#4-读懂网络体检与链路遥测)
5. [自托管 VPS 部署指南](#5-自托管-vps-部署指南)
6. [命令行（CLI）参数速查](#6-命令行cli参数速查)
7. [常见问题排障 FAQ](#7-常见问题排障-faq)

---

## 1. 下载与安装

前往 [GitHub Releases](https://github.com/ljyloi/lanparty/releases/latest) 下载对应系统的预编译压缩包（GUI 前端资产已全部内嵌在单个二进制中，无需安装额外运行库）。

### Windows（amd64）

- **推荐（安装版）**：下载 **`LANParty-Setup-windows-amd64.exe`** 双击安装到 `C:\Program Files\LANParty`。安装包已内置经 SHA-256 校验的官方签名 `wintun.dll`、应用图标与 UAC 自动提权清单，并自动创建桌面/开始菜单快捷方式；后续可直接覆盖升级，或在 Windows「设置 → 应用」中一键卸载。
- **便携（免安装版）**：下载 `lanparty-gui-windows-amd64.zip`（同样已内置 `wintun.dll`），解压后直接双击 `lanparty-gui.exe` 即可弹出 UAC 提权启动。

> 退出或断开连接时，LANParty 会静默清理临时广播路由并销毁 Wintun 虚拟网卡，不弹出命令行黑窗且不留系统残留。首次运行未商业签名的开源安装包若触发 SmartScreen 提示，点击「更多信息 → 仍要运行」即可。

### macOS（Apple Silicon & Intel）

macOS 直接使用内核内置 `utun` 驱动，**无需安装任何额外驱动**：

- **M1–M4（Apple Silicon）**：下载 `lanparty-gui-darwin-arm64.zip`
- **Intel 芯片**：下载 `lanparty-gui-darwin-amd64.zip`

解压得到 `LANParty.app` 后，在终端执行：

```bash
# 首次运行移除下载隔离属性（因未做 Apple 商业公证）
xattr -dr com.apple.quarantine ./LANParty.app

# 以 root 权限启动 GUI（创建 utunN 并配置 10.10.0.0/24 路由）
sudo ./LANParty.app/Contents/MacOS/lanparty-gui
```

### Linux（amd64）

确保内核启用了 `/dev/net/tun`。推荐授予二进制 `CAP_NET_ADMIN` 能力，之后直接以普通桌面用户启动：

```bash
tar -xzf lanparty-gui-linux-amd64.tar.gz
sudo setcap cap_net_admin=ep ./lanparty-gui
./lanparty-gui
```

---

## 2. 建房与一键口令加入

### 第一步：连接信令服务器（自动网络体检 + 显示大厅）

1. 首次启动若未配置信令服务器，主界面「**联机大厅**」顶部会直接弹出引导卡片：填入信令服务器地址（如 `wss://party.example.com/ws`）与群密钥（若服务端启用 `-secret`），点击「**连接信令并检测网络**」。
2. 连接成功后**尚未创建虚拟网卡**，大厅顶部会自动展示信令延迟、本机网络状态（IPv6、IPv4 NAT 类型、代理 TUN 绕过状态）与当前在线房间列表；随时可以点击右上角「**断开信令**」或左下角「**节点与玩家设置**」管理常用节点预设、玩家昵称与仅中继模式。
3. 朋友如果收到了房主发来的 `LP1-...` 邀请口令，甚至不用预先配置信令服务器，直接粘贴到大厅底部输入框即可一键加入。

### 房主（Host Hub）建房

1. 不确定谁网络更好时，大家连接信令后直接看大厅顶部状态条（或切到左侧「**网络体检**」双栈卡片），优先选择**原生 IPv6 可达**或**公网 IPv4 / Cone NAT** 的玩家当房主。
2. 在「联机大厅」点击右上角「**+ 创建房间**」弹出建房窗口，点选游戏快速预设（自动填入游戏名与默认端口），确认房间号与可选密码后点击「**创建并进入房间**」——此时才会建立虚拟局域网连接并切换至房间工作台。
3. 房主固定获得虚拟 IP `10.10.0.1`。点击顶部房间指标卡上的「**复制口令**」，把 `LP1-...` 发到群里。

### 朋友（Guest Spoke）进房

1. **大厅直接加入**：在「联机大厅」找到房主房间，直接点击「**进入房间**」（加密房间会弹出密码输入框），进房后自动建立虚拟局域网连接。
2. **口令 / 房号快速加入**：在大厅底部的「口令 / 房号加入」栏粘贴房主发来的 `LP1-...` 邀请口令（或直接输入房间号 + 密码），点击「**加入房间**」。

### 命令行一键加入（CLI）

```bash
# Windows（管理员 PowerShell）
.\lanparty-agent.exe -invite "LP1-..." -name Bob

# macOS / Linux
sudo ./lanparty-agent -invite "LP1-..." -name Bob
```

---

## 3. 热门游戏联机实操

建连成功后，建议先点成员行或房主卡片上的「**测速**」确认 4/4 回包正常，再打开游戏：

| 游戏 | 默认端口 | 房主操作 | 朋友进房方式 |
| --- | --- | --- | --- |
| **文明 6** | `62900` | 多人游戏 → 局域网 → 创建游戏 | 多人游戏 → 局域网大厅等待 2–3 秒自动刷出（广播透传） |
| **Minecraft (Java)** | `25565` | 单人世界 ESC → 对局域网开放（记下端口），或开独立服 | 多人游戏自动发现局域网世界，或直接连接 `10.10.0.1:端口` |
| **幻兽帕鲁** | `8211` | 启动 Dedicated Server（UDP 8211） | 加入多人游戏（专用服务器）输入 `10.10.0.1:8211` |
| **星露谷物语** | `24642` | 合作 → 主持（确保有联机小屋） | 合作 → 加入局域网游戏 → 输入 `10.10.0.1` |
| **泰拉瑞亚** | `7777` | 多人模式 → 主持并开始游戏 | 多人模式 → 通过 IP 加入 → `10.10.0.1` 端口 `7777` |
| **饥荒联机版** | `10999` | 创建世界选「仅限局域网 (LAN)」 | 局域网列表加入，或控制台 `c_connect("10.10.0.1", 10999)` |

---

## 4. 读懂网络体检与链路遥测

### 网络类型徽章

- **`IPv6 · 公网 IPv4`**：最佳房主，原生双栈公网可达。
- **`IPv6 · Cone` / `IPv4 · Cone`**：直连友好，推荐做房主。
- **`IPv4 · 对称 +N`**：端口按步长 `+N` 线性分配，LANParty 会自动协商「端口预测」或「双端反对角低 TTL 预打洞」。
- **`IPv4 · 随机对称`**：端口完全随机（常见于手机热点/严格企业网），不建议做房主；打不通时自动由 VPS 加密中继兜底。

### 路径升级优先级

`LAN 直连` > `IPv6 直连 (4-over-6)` > `IPv4 打洞（标准 / 端口预测 / 生日悖论 / 反对角）` > `VPS 中继`

### 遥测、代理 TUN 绕过与事件流

- **双栈网络体检卡片**：左侧「网络体检」以 IPv4 / IPv6 双栈卡片展示打洞可行性评级、RTT、NAT 类型与代理 TUN 绕过状态，同时汇总本机运行环境预检与版本更新检查。
- **自动绕过代理 TUN（Clash / Mihomo / sing-box）**：在 Windows 上检测到代理 TUN（如 `Meta`）接管默认路由或 Fake-IP DNS 劫持时，LANParty 会自动将直连探测、DNS 查询与 4-over-6 打洞绑定到真实物理网卡，并过滤已废弃（`Deprecated`）的 IPv6 地址；无需手动关闭系统代理即可实现高直连率。
- **延迟 / 抖动**：如 `16.4 ms ±1.1`，展示 RTT 与 RFC 3550 平滑抖动。
- **实时流量**：悬停在节点速率上可查看累计发送/接收字节数及**直连包占比 %**。
- **测速按钮**：通过内置加密 ICMP 探测（ID `0x4C50`）穿透系统防火墙直接测隧道端到端 RTT、抖动与丢包率。
- **可折叠事件流**：大厅默认折叠为单行预览、进房自动展开，实时打印 `[NET]`（代理绕过）、`[PROBE]`（本机发现端点）、`[PEER]`（对端候选端点）、`[PUNCH]`（打洞策略）与 `[PATH]`（路径切换），点击「复制诊断」可一键导出脱敏报告。

---

## 5. 自托管 VPS 部署指南

> 即使 VPS 只有公网 IPv4（无 IPv6，包括海外 VPS），客户端也会自动发现本机公网 IPv6 地址并通过信令交换，双栈玩家之间仍可直接建立 4-over-6 直连。

### 防火墙端口清单

| 端口 | 协议 | 用途 |
| --- | --- | --- |
| `80` / `443` | TCP | Caddy 自动 HTTPS / WSS 证书与信令转发 |
| `3478` | UDP | 主 UDP 加密中继与公网地址探测（Echo 1） |
| `3479` | UDP | 第二 Echo 端口（默认主端口 +1），用于双端口对称 NAT 精确分类 |

### Docker Compose + Caddy 一键部署（推荐）

将域名 `A` / `AAAA` 记录指向 VPS 后执行（**如使用 Cloudflare 解析，请关闭右侧橙色云朵代理，选灰色「仅 DNS / DNS Only」**，因为 Cloudflare 代理不转发 UDP 中继流量）：

```bash
git clone https://github.com/ljyloi/lanparty.git && cd lanparty
LANPARTY_DOMAIN=party.example.com LANPARTY_SECRET=your_secret docker compose up -d --build
```

查看运行指标：

```bash
curl -H "X-LANParty-Secret: your_secret" https://party.example.com/api/stats
```

### 裸机 Linux / 免域名纯 IP 快速部署

- 裸机 Linux 部署可参考 [deploy/lanparty-server.service](../deploy/lanparty-server.service) 与 [deploy/Caddyfile](../deploy/Caddyfile)。
- 若暂没有域名，也可配合 **Caddy 2.10+** 直接使用 Let's Encrypt 短期 IP 证书（`issuer acme { profile shortlived }`）；若 `443` 端口已被其他服务占用，可在 Caddy 全局配置 `https_port 9443` + `auto_https disable_redirects`（保持 `80/tcp` 开放供 HTTP-01 自动续签），客户端连接 `wss://你的VPS_IP:9443/ws` 即可。后续绑定双栈域名（`A` + `AAAA`）后即可自动解锁 IPv4/IPv6 双栈中继择优。

---

## 6. 命令行（CLI）参数速查

### `lanparty-server`

- `-http`（默认 `127.0.0.1:8080`）：HTTP/WSS 监听地址（非回环监听需配置 `-tls-cert` 与 `-tls-key`）
- `-udp`（默认 `:3478`）：主 UDP 中继与 Echo 监听地址
- `-udp-echo2`（默认主端口 +1）：第二 Echo 端口，设为 `off` 关闭
- `-public-relay` / `-public-echo2`：向客户端通告的公网地址
- `-secret`（或环境变量 `LANPARTY_SECRET`）：群密钥
- `-max-players`（默认 `16`）：单房间最大人数
- `-reconnect-grace`（默认 `25s`）：断线重连宽限期
- `-relay-max-pps`（默认 `2000`） / `-relay-max-bytes-per-sec`（默认 `4194304`）：单节点中继限流
- `-version`：打印构建版本并退出

### `lanparty-agent`

- `-invite`：一键房间邀请口令（`LP1-...`）
- `-server` / `-secret` / `-room` / `-password` / `-role`（`host|guest`）/ `-name`
- `-game` / `-title` / `-game-port`：房主大厅展示信息
- `-relay` / `-relay-only`：覆盖中继地址或强制纯中继排障
- `-list`：打印大厅在线房间并退出
- `-net-check`：执行双栈 UDP Echo 与 NAT 类型检测并退出（无需管理员权限）
- `-version`：打印构建版本并退出

---

## 7. 常见问题排障 FAQ

1. **「测速」通了但游戏里连不上？**  
   检查房主电脑的 Windows 防火墙是否拦截了游戏入站流量；或临时关闭冲突 VPN，直接用游戏内「按 IP 直连 `10.10.0.1:端口`」。
2. **Windows 提示缺少 `wintun.dll` 或管理员权限？**  
   确认下载的是 `amd64` 版本的 `wintun.dll` 并放在 `lanparty-gui.exe` 同目录，右键以管理员身份运行。
3. **macOS 提示「已损坏 / 无法验证开发者」？**  
   执行 `xattr -dr com.apple.quarantine ./LANParty.app`，再用 `sudo ./LANParty.app/Contents/MacOS/lanparty-gui` 启动。
4. **一直走「VPS 中继」未升级直连？**  
   展开底部事件流查看 `[NET]` / `[PROBE]` / `[PEER]` / `[PUNCH]` 日志：确认双方是否具备公网 IPv6 或至少一方为公网 IPv4 / Cone NAT（若双方均为随机对称 NAT 且无 IPv6，中继为正常兜底）。如开着代理软件（Clash/Mihomo 等），Windows 版 `v0.3.0+` 已自动绕过代理 TUN 与 Fake-IP DNS；若中继 VPS 未开放 `3479/udp`，客户端也会自动回退公网 STUN 识别 NAT 类型（仍建议 VPS 放行 `3479/udp` 以最快探测）。
5. **提示 `10.10.0.0/24` 路由冲突？**  
   本机已有其他 VPN 或虚拟网卡占用 `10.10.0.0/24`，先断开冲突 VPN 后重试。
