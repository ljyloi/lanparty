# LANParty 穿透与隧道原理详解

> 本文系统梳理 LANParty 从 **单 Socket 多路分流**、**4-over-6 / Happy Eyeballs 路径择优**、**双端口 NAT 分类**，到 **单端/双端对称型 NAT 穿透算法** 与 **局域网游戏广播透传** 的完整技术原理与数学推导。
>
> 如果你想通过动画与滑块直观体验反对角扫描交点、生日悖论概率曲线和封装路径，可直接在浏览器打开交互式原理页：[how-it-works.html](how-it-works.html)。

---

## 1. 整体拓扑与核心设计思想

LANParty 采用 **房主中心星型拓扑（Hub-and-Spoke）** + **用户态 WireGuard（`wireguard-go`）**：

```mermaid
flowchart LR
    subgraph VPS["公网轻量 VPS (控制面 + 兜底中继)"]
        SIG["WSS 信令 / 内存大厅<br/>:443 / :8080"]
        ECHO1["UDP 主中继 & Echo1<br/>:3478/udp"]
        ECHO2["UDP 第二探测端口 Echo2<br/>:3479/udp"]
    end

    subgraph HOST["房主 Hub (10.10.0.1)"]
        H_GAME["游戏服务端"]
        H_TUN["InterceptTUN<br/>广播捕获 + L3 转发"]
        H_WG["wireguard-go"]
        H_BIND["MagicBind (udp4 / udp6)"]
        H_GAME <--> H_TUN <--> H_WG <--> H_BIND
    end

    subgraph GUEST["玩家 Spoke (10.10.0.2+)"]
        G_GAME["游戏客户端"]
        G_TUN["InterceptTUN<br/>广播注入"]
        G_WG["wireguard-go"]
        G_BIND["MagicBind (udp4 / udp6)"]
        G_GAME <--> G_TUN <--> G_WG <--> G_BIND
    end

    H_BIND -. "① 双端口 Echo 反射 + NAT 分类" .- ECHO1
    H_BIND -. "①" .- ECHO2
    G_BIND -. "①" .- ECHO1
    G_BIND -. "①" .- ECHO2
    HOST -. "② WSS 交换公钥/候选/打洞策略" .- SIG
    GUEST -. "②" .- SIG
    H_BIND <== "③ 优先 P2P 直连 (LAN / IPv6 / IPv4)" ==> G_BIND
    H_BIND -. "④ 兜底端到端加密中继 (VPS 不可解密)" .- ECHO1
    G_BIND -. "④" .- ECHO1
```

### 为什么把 `MagicBind` 从 `wireguard-go` 物理地址解耦？

标准 WireGuard 具备原生 Roaming（漫游）特性：只要收到任意新源地址的合法加密包，就会把 Peer 的目标地址切过去。在混合直连 + 中继架构中，这会导致「晚到的 VPS 中继包把刚升级成功的 P2P 直连路径意外降级」。

LANParty 在 `internal/agent/netstack/bind.go` 中为 `wireguard-go` 暴露**逻辑端点** `LogicalEndpoint("peer:<PeerID>")`：
- WireGuard 只负责加密/解密与心跳，不再感知底层物理 IP/Port；
- `MagicBind` 内部的 `PeerPathState` 独占物理选路权，严格按 Happy Eyeballs 优先级切换；
- 无论底层在 `LAN`、`IPv6`、`IPv4`、`Birthday directConn` 或 `VPS Relay` 之间如何切换，上层 WireGuard 会话和 `10.10.0.x` 游戏连接均**零断流、零重握手**。

---

## 2. 分协议栈单 Socket 复用与字节级包分流

为保证 NAT / 状态防火墙端口一致性，同时规避 Windows `IPV6_V6ONLY` 差异，每个客户端仅维护两个长生命周期 Socket（`DualStackMux`）：
- `udp4` Socket：承载 IPv4 Echo 探测、NAT 打洞、IPv4 裸直连 WireGuard、IPv4 VPS 中继；
- `udp6` Socket：承载 IPv6 隐私地址（RFC 4941）探测、IPv6 状态防火墙打洞、4-over-6 裸直连 WireGuard、IPv6 VPS 中继。

收到任意 UDP 报文后，`pkg/protocol/udp.go` 按首字节精确分流：

| 帧类型 | 匹配特征（字节级） | 用途 |
| --- | --- | --- |
| `EchoReq` / `EchoResp` | `b[0] == 0xFE`, `b[1] == 0x01 / 0x02` | 公网 IP:Port 反射、双端口 NAT 分类、双栈中继 RTT 择优 |
| `PunchPing` / `PunchPong` | `b[0] == 0xFE`, `b[1] == 0x03 / 0x04`（26B 固定载荷） | 同时打洞、RTT 测量、直连保活（4s 周期） |
| `RelayData` | `b[0] == 0xFE`, `b[1] == 0x10`（18B 头 + WG 密文） | 鉴权加密中继转发（含 `SessionToken` 与 `TargetPeerID`） |
| RFC 5389 STUN | `(b[0] & 0xC0) == 0x00`, `len >= 20`, `b[4:8] == 0x2112A442` | 兼容标准 STUN，避免与 WG Handshake 冲突 |
| WireGuard | `b[0] ∈ {1,2,3,4}` 且 `b[1..3] == 0x000000` | 原生 WireGuard 握手、Cookie 与传输密文 |

---

## 3. Happy Eyeballs 4 级路径状态机

```mermaid
stateDiagram-v2
    [*] --> VPSRelay : 加入房间立即建立中继兜底
    VPSRelay --> IPv4Direct : IPv4 打洞成功 (Standard / Predict / Birthday / AntiDiag)
    VPSRelay --> IPv6Direct : 4-over-6 状态防火墙打洞成功
    VPSRelay --> LAN : 同局域网直连成功 (< 2ms)
    IPv4Direct --> IPv6Direct : 探测到更优 IPv6 直连
    IPv6Direct --> LAN : 探测到同网段 LAN 直连
    IPv4Direct --> VPSRelay : 12s 无 Pong/WG 回包自动降级 + 触发端点刷新
    IPv6Direct --> VPSRelay : 12s 超时降级 + 触发 endpoints_update 重新打洞
    LAN --> VPSRelay : 网络切换超时降级
```

- **默认 MTU 1280**：外层 4-over-6 封装开销为 `IPv6(40B) + UDP(8B) + WireGuard(32B) = 80B`（经中继再加 `18B`），统一将虚拟网卡 MTU 设为 `1280` 可彻底规避 IPv6 路径 MTU 黑洞。
- **动态自愈**：当直连路径因 NAT 老化或端口重映射回落到 `VPS Relay` 时，客户端自动重新执行双端口探测并通过 `endpoints_update` 通知服务端重新下发 `punch_start` 尝试恢复直连（带 10s 冷却防抖）。

---

## 4. 双端口 NAT 分类与策略协商流程

服务端默认在主 UDP 端口 `+1`（如 `3479/udp`，可通过 `-udp-echo2` 自定义）启动第二 Echo 监听。客户端在加入房间前，使用**同一个 `udp4` Socket** 顺序探测 `Echo1` 与 `Echo2`：

```mermaid
sequenceDiagram
    participant C as 客户端 (udp4)
    participant S1 as VPS Echo1 (:3478)
    participant S2 as VPS Echo2 (:3479)
    participant WS as VPS 信令服务端

    C->>S1: EchoReq (0xFE 0x01)
    S1-->>C: EchoResp -> 观测到公网 IP:p1
    C->>S2: EchoReq (同 Socket 顺序发出)
    S2-->>C: EchoResp -> 观测到公网 IP:p2

    Note over C: ClassifyNAT(p1, p2)<br/>p1 == p2 -> NATCone<br/>0 < |Δ| <= 16 -> NATSymmetricSeq (步长 Δ)<br/>其他 -> NATSymmetricRand<br/>并将 Endpoints.V4 更新为最新的 IP:p2

    C->>WS: join_room (携带 LAN/V6/V4 + NATType + PortStride)
    WS->>WS: negotiatePunchStrategy(Host, Guest)
    WS-->>C: punch_start (start_at_ms + Strategy + 双方步长)
```

### 服务端策略协商矩阵（`internal/server/signaling.go`）

| 房主 IPv4 NAT | 玩家 IPv4 NAT | 房主策略 | 玩家策略 | 核心原理 |
| --- | --- | --- | --- | --- |
| Cone | Cone | `standard` | `standard` | 双向同时打洞（5 轮 × 200ms） |
| Cone | Symmetric-Seq ($\Delta$) | `port_predict` | `standard` | Cone 扫预测窗口 $[p-4\Delta, p+24\Delta]$，对称端打 Cone 固定口 |
| Symmetric-Seq ($\Delta$) | Cone | `standard` | `port_predict` | 同上（角色互换） |
| Cone | Symmetric-Rand | `birthday_scanner` | `birthday_opener` | Tailscale 生日悖论（$M$ Socket × $N$ 随机端口） |
| Symmetric-Rand | Cone | `birthday_opener` | `birthday_scanner` | 同上（角色互换） |
| Symmetric-Seq ($\Delta_A$) | Symmetric-Seq ($\Delta_B$) | `anti_diag_up` | `anti_diag_down` | Wei (2008) / Tobe (2010) 反对角多洞 + 低 TTL 预打洞 |
| Symmetric-Rand | Symmetric-Seq / Rand | `standard` | `standard` | 碰撞概率 $\approx 0$，跳过无效扫端口，走 IPv6/LAN 或 Relay |

> 注：所有 IPv4 对称策略执行期间，`LAN` 与 `IPv6` 候选始终在独立协程并行打洞；一旦任意直连路径率先升级成功，IPv4 扫描协程立即中止，零多余发包。

---

## 5. 对称型 NAT 穿透算法与数学推导

### 5.1 Cone ↔ Symmetric-Seq：端口步长预测（`PunchPortPredict`）

当对称型 NAT 按步长 $\Delta$ 线性分配端口时，其在完成 `Echo2`（观测到端口 $p_2$）后，向 Cone 端固定地址发送的第一个 `PunchPing` 会被映射为：

$$p_{\text{new}} = \text{ShiftPort}\big(p_2,\; (1 + \varepsilon)\Delta\big)$$

其中 $\varepsilon \ge 0$ 是 `Echo2` 到 `PunchStart` 之间，同一局域网其他设备/连接消耗掉的 NAT 端口数（背景抖动）。

- **Symmetric-Seq 端** 执行标准打洞，直接向 Cone 端固定公网地址发包，建立己方 4 元组放行规则；
- **Cone 端** 以步长 $\Delta$ 扫描 $[p_2,\; p_2 + 24\Delta]$（并附带 $[-4\Delta, -\Delta]$ 防逆序），只需最多 29 个 UDP 包即可覆盖多达 23 条并发背景流干扰。

---

### 5.2 Cone ↔ Symmetric-Rand：Birthday Paradox 生日悖论

当对称型 NAT 使用随机端口分配（如部分企业级防火墙 / 严格 CGNAT）时，端口步长无法预测。此时利用 **生日悖论**（参考 Tailscale 工程实践）：

1. **Opener（对称随机端）** 开 $M$ 个临时 `udp4` Socket（默认 `128`），各自向 Cone 端已知公网 IP:Port 发送 `PunchPing`。对称 NAT 会在有效临时端口空间 $S = 65535 - 1024 + 1 = 64512$ 内打开 $M$ 个独立映射口。
2. **Scanner（Cone 端）** 延迟 60ms 待 Opener 开洞完成，从自己固定公网端口出发，向对称端公网 IP 分 4 轮发射 $N = 256$ 个**不重复随机端口**（总计最多 $N_{\text{total}} = 1024$ 包，约 18 KB，均速限流发包）。
3. 只要任意 1 个探测包落入 $M$ 个开放端口之一，即触发双方双向通信，成功概率为：

$$P(\text{hit}) = 1 - \left(1 - \frac{M}{64512}\right)^{N_{\text{total}}} \approx 1 - e^{-\frac{M \cdot N_{\text{total}}}{64512}}$$

代入默认值 $M = 128,\; N_{\text{total}} = 1024$，理论单次命中率约为 $1 - e^{-2.03} \approx 86.9\%$。
4. **获胜 Socket 提升（`promoteDirectConn`）**：Opener 任一临时 Socket 收到合法的 `PunchPing`/`PunchPong` 后，立即将其绑定为该 Peer 的专属 `directConn`（仅对该远端地址生效，不干扰 LAN/IPv6），其余 $M - 1$ 个临时 Socket 立即关闭释放 FD。

---

### 5.3 Symmetric-Seq ↔ Symmetric-Seq：反对角多洞 + 低 TTL 预打洞

> 理论基础：Wei et al. (2008) *“A New Method for Symmetric NAT Traversal in UDP and TCP”* 与 Tobe et al. (2010) *“Extended UDP Multiple Hole Punching Method to Traverse Large Scale NATs”*。

双端都是对称型 NAT 时，难点在于**每向一个新的目的端口发包，己方 NAT 也会同步分配一个新的外网源端口**。如果双端都「同向向上扫」，两人的轨迹在端口平面上平行，只要存在背景抖动 $\varepsilon_A \ne \varepsilon_B$ 就永远不会相交！

#### 核心解法：相反方向扫描（Anti-Diagonal）

设双端完成 `Echo2` 后最新端口为 $p_A, p_B$，步长为 $\Delta_A, \Delta_B$，打洞前各自发生未知的独立背景抖动 $\varepsilon_A, \varepsilon_B \ge 0$：

- **A 端（`PunchAntiDiagUp`）** 依次向 $W$ 个递增目的端口发包（$k = 0, 1, \dots, W-1$）：
  - 目的端口：$d_A(k) = p_B + (1 + k)\Delta_B$
  - A 端 NAT 分配源端口：$a_k = p_A + (1 + \varepsilon_A + k)\Delta_A$
- **B 端（`PunchAntiDiagDown`）** 依次向 $W$ 个递减目的端口发包（$m = 0, 1, \dots, W-1$）：
  - 目的端口：$d_B(m) = p_A + (W - m)\Delta_A$
  - B 端 NAT 分配源端口：$b_m = p_B + (1 + \varepsilon_B + m)\Delta_B$

#### 交点证明

当且仅当 A 的第 $k$ 个包发往 B 的第 $m$ 个外网口、且 B 的第 $m$ 个包发往 A 的第 $k$ 个外网口时，双方 NAT 4 元组完全匹配：

$$
\begin{cases}
1 + k = 1 + \varepsilon_B + m & \Longrightarrow\; k - m = \varepsilon_B \\
W - m = 1 + \varepsilon_A + k & \Longrightarrow\; k + m = W - 1 - \varepsilon_A
\end{cases}
$$

两式相加/相减得唯一解：

$$
k = \frac{W - 1 - \varepsilon_A + \varepsilon_B}{2}, \qquad m = \frac{W - 1 - \varepsilon_A - \varepsilon_B}{2}
$$

#### 奇偶互补两轮机制（保证 100% 整数交点）

观察分子可知，$k, m$ 为合法整数当且仅当 $\varepsilon_A + \varepsilon_B < W$ 且 $(W - 1) \equiv (\varepsilon_A - \varepsilon_B) \pmod 2$：
- **Round 1（奇数窗口 $W_1 = 49$）**：$W_1 - 1 = 48$ 为偶数，涵盖最常见的零抖动（$\varepsilon_A = \varepsilon_B = 0 \Rightarrow k = m = 24$）及所有偶差抖动，**< 100ms 一次命中**；
- **Round 2（平移偶数窗口 $W_2 = 48$）**：若 220ms 后未直连，双方 NAT 计数器均已在 Round 1 恰好前进了 $W_1$ 步，因此次轮基址整体平移 $+W_1 \Delta$，采用偶数窗口 $W_2 = 48$（$W_2 - 1 = 47$ 为奇数），必然命中所有奇差抖动！

#### 低 TTL 预打洞（`IP_TTL = 4`）的作用

每轮扫描分两遍发送**完全相同的目的端口列表**：
1. **Pass 1（`IP_TTL = 4`）**：包离开己方 NAT 建立 `(local -> dstPort_k) => extPort_k` 4 元组映射，随后在公网路由中途 TTL 归零丢弃，不会过早撞到尚未开洞的对端防火墙（避免触发 ICMP Port Unreachable 或状态表误封）；
2. **Pass 2（正常 TTL）**：等待 35ms 后重发同一组目的端口。因为对称 NAT 对相同 4 元组复用同一个 `extPort_k`，正常包不会改变端口序列，直接穿过双方均已打开的洞完成握手。

> 并发安全实现见 [`DualStackMux.SendToWithV4TTL`](../internal/agent/netstack/socket.go)：修改 `IP_TTL` 期间持有写锁并在 `defer` 中恢复系统原 TTL，普通发包使用读锁，保证绝不污染中继或 WireGuard 正常数据包的 TTL。

---

## 6. 局域网游戏适配与断线自愈

- **广播/组播捕获与单播透传**（`internal/agent/tunnel/intercept.go`）：
  - 房主 `InterceptTUN` 捕获发往 `255.255.255.255`（《文明 6》等）和 `224.0.2.60`（《Minecraft》）的局域网发现帧，改写源 IP 为 `10.10.0.1` 并重算 IPv4/UDP 校验和后单播推送至每位玩家，注入玩家本地虚拟网卡。
- **房主用户态 L3 转发**：收到源/目的均为不同玩家虚拟 IP（如 `10.10.0.2 -> 10.10.0.3`）的包时，房主直接在用户态回注 `wireguard-go`，免去修改宿主机 IP 转发与路由表的权限风险。
- **信令断线保活与 25s 宽限期**：WebSocket 控制面闪断时，数据面 WireGuard 隧道持续存活；服务端保留原虚拟 IP 与房间会话 25 秒，客户端携带 `resume_token` 指数退避重连即可无缝恢复。

---

## 7. 参考文献与核心代码索引

### 学术论文与工程资料
1. Y. Wei, D. Yamada, S. Yoshida, S. Goto, *"A New Method for Symmetric NAT Traversal in UDP and TCP"*, APAN Network Research Workshop, 2008.
2. Y. Tobe, T. Shimoda, S. Goto, *"Extended UDP Multiple Hole Punching Method to Traverse Large Scale NATs"*, APAN Network Research Workshop, 2010.
3. Y. Takeda, *"Symmetric NAT Traversal using STUN"*, IETF Internet-Draft `draft-takeda-symmetric-nat-traversal-00`.
4. F. Audet, C. Jennings, *"Network Address Translation (NAT) Behavioral Requirements for Unicast UDP"*, RFC 4787.
5. Tailscale Engineering Blog, *"How NAT traversal works"* (Birthday Paradox for Hard NAT ↔ Easy NAT).

### 核心源码映射
| 模块 | 文件路径 | 职责 |
| --- | --- | --- |
| 协议定义 & UDP 分流 | `pkg/protocol/signaling.go`, `pkg/protocol/udp.go` | 信令结构、`NATType`/`PunchStrategy`、首字节分流 |
| 服务端双端口 Echo & 策略 | `internal/server/server.go`, `internal/server/signaling.go` | 第二 Echo 监听、`negotiatePunchStrategy`、`sendPunchPair` |
| NAT 分类与端口环绕 | `internal/agent/netstack/nat.go` | `ClassifyNAT`、`ShiftPort`、`MeasureIPv4NAT` |
| 对称打洞引擎 | `internal/agent/netstack/punch_symmetric.go` | `PortPredict`、`BirthdayOpener/Scanner`、`AntiDiag` |
| 跨平台低 TTL | `internal/agent/netstack/ttl_unix.go`, `ttl_windows.go`, `socket.go` | 线程安全 `IP_TTL` 设置与恢复 |
| 模拟 RFC 4787 测试 | `internal/agent/netstack/symmetric_test.go` | 严格 4 元组模拟 NAT + 抖动 + 低 TTL 端到端验证 |
