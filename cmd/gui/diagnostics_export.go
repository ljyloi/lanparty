package main

import (
	"fmt"
	"net/url"
	"regexp"
	"runtime"
	"strings"
	"time"

	"github.com/ljyloi/lanparty/internal/version"
)

var (
	diagInviteTokenRe = regexp.MustCompile(`LP1-[A-Za-z0-9_-]+`)
	diagURLTokenRe    = regexp.MustCompile(`(?:https?|wss?)://[^\s\)\]]+`)
)

// ExportDiagnostics builds a secret-redacted troubleshooting snapshot containing
// version/environment info, current session state, latest network check, live peer
// paths, and recent event logs so players can paste it directly to the host.
func (a *App) ExportDiagnostics(serverURL string, clientLogs []string) string {
	preflight := a.Preflight()
	status := a.Status()
	members := a.Members()

	a.mu.Lock()
	var netCheck *NetworkResult
	var netCheckAt time.Time
	if a.lastNetCheck != nil {
		cp := *a.lastNetCheck
		netCheck = &cp
		netCheckAt = a.lastNetCheckAt
	}
	a.mu.Unlock()

	var b strings.Builder
	b.WriteString("=== LANParty 诊断报告（已脱敏） ===\n")
	fmt.Fprintf(&b, "生成时间: %s\n", time.Now().Format("2006-01-02 15:04:05 MST"))
	fmt.Fprintf(&b, "客户端版本: %s (%s/%s)\n", version.String(), runtime.GOOS, runtime.GOARCH)
	fmt.Fprintf(&b, "环境预检: ready=%t elevated=%t driver=%t\n", preflight.Ready, preflight.IsElevated, preflight.WintunFound)
	if len(preflight.Warnings) > 0 {
		fmt.Fprintf(&b, "预检警告: %s\n", strings.Join(preflight.Warnings, " | "))
	}

	b.WriteString("\n[会话状态]\n")
	fmt.Fprintf(&b, "信令地址: %s\n", sanitizeServerURL(serverURL))
	if status.Running {
		fmt.Fprintf(&b, "状态: 运行中 | 角色: %s | 房间: #%s | 虚拟IP: %s | 房主IP: %s | 信令: %s\n",
			emptyDash(status.Role), emptyDash(status.RoomCode), emptyDash(status.AssignedIP),
			emptyDash(status.HostIP), emptyDash(status.SignalingState))
		if status.Message != "" {
			fmt.Fprintf(&b, "提示: %s\n", redactDiagnosticText(status.Message))
		}
	} else {
		b.WriteString("状态: 未连接\n")
	}
	if status.LastError != "" {
		fmt.Fprintf(&b, "最近错误: %s\n", redactDiagnosticText(status.LastError))
	}

	b.WriteString("\n[最近网络体检]\n")
	if netCheck == nil {
		b.WriteString("尚未运行网络体检\n")
	} else {
		fmt.Fprintf(&b, "体检时间: %s | 中继: %s\n", netCheckAt.Format("15:04:05"), emptyDash(netCheck.Relay))
		if netCheck.ProxyTUNDetected {
			fmt.Fprintf(&b, "代理 TUN: %s (bypassed=%t v4_if=%s v6_if=%s)\n",
				emptyDash(netCheck.ProxyTUNName), netCheck.ProxyTUNBypassed,
				emptyDash(netCheck.PhysicalV4If), emptyDash(netCheck.PhysicalV6If))
		}
		if netCheck.NATLabel != "" {
			fmt.Fprintf(&b, "IPv4 NAT: %s (type=%s stride=%d)\n", netCheck.NATLabel, netCheck.NATType, netCheck.PortStride)
		}
		fmt.Fprintf(&b, "IPv4: reachable=%t rtt=%.1fms local=%s observed=%s result=%s",
			netCheck.IPv4.Reachable, netCheck.IPv4.RTTms, emptyDash(netCheck.IPv4.Local),
			emptyDash(netCheck.IPv4.Observed), emptyDash(netCheck.IPv4.Result))
		if netCheck.IPv4.Error != "" {
			fmt.Fprintf(&b, " (%s)", redactDiagnosticText(netCheck.IPv4.Error))
		}
		b.WriteByte('\n')

		fmt.Fprintf(&b, "IPv6: reachable=%t rtt=%.1fms local=%s observed=%s result=%s",
			netCheck.IPv6.Reachable, netCheck.IPv6.RTTms, emptyDash(netCheck.IPv6.Local),
			emptyDash(netCheck.IPv6.Observed), emptyDash(netCheck.IPv6.Result))
		if netCheck.IPv6.Error != "" {
			fmt.Fprintf(&b, " (%s)", redactDiagnosticText(netCheck.IPv6.Error))
		}
		b.WriteByte('\n')
		fmt.Fprintf(&b, "判定建议: %s\n", emptyDash(netCheck.Preference))
	}

	b.WriteString("\n[房间成员与链路]\n")
	if len(members) == 0 {
		b.WriteString("无在线成员\n")
	} else {
		for _, m := range members {
			rtt := "-"
			if m.HasRTT {
				rtt = fmt.Sprintf("%.1fms", m.RTTms)
				if m.HasJitter {
					rtt += fmt.Sprintf(" (±%.1fms)", m.JitterMs)
				}
			}
			selfMark := ""
			if m.IsSelf {
				selfMark = " (本机)"
			}
			strat := ""
			if m.PunchStrategy != "" {
				strat = " [" + m.PunchStrategy + "]"
			}
			fmt.Fprintf(&b, "- %s%s | %s | %s | 网络:%s | 路径:%s%s | 延迟:%s | 直连:%d%%\n",
				emptyDash(m.PlayerName), selfMark, emptyDash(m.Role), emptyDash(m.VirtualIP),
				emptyDash(m.NetworkLabel), emptyDash(m.PathKind), strat, rtt, m.DirectPct)
		}
	}

	if len(clientLogs) > 0 {
		b.WriteString("\n[最近事件流]\n")
		limit := len(clientLogs)
		if limit > 40 {
			limit = 40
		}
		for _, line := range clientLogs[:limit] {
			line = strings.TrimSpace(line)
			if line == "" {
				continue
			}
			b.WriteString(redactDiagnosticText(line))
			b.WriteByte('\n')
		}
	}

	return strings.TrimRight(b.String(), "\n") + "\n"
}

func redactDiagnosticText(s string) string {
	s = diagInviteTokenRe.ReplaceAllString(s, "LP1-[REDACTED]")
	s = diagURLTokenRe.ReplaceAllStringFunc(s, sanitizeServerURL)
	return s
}

func sanitizeServerURL(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "-"
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return raw
	}
	u.User = nil
	u.RawQuery = ""
	u.Fragment = ""
	return u.String()
}

func emptyDash(s string) string {
	if strings.TrimSpace(s) == "" {
		return "-"
	}
	return s
}
