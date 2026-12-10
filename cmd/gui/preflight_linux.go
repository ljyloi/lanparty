//go:build linux

package main

import (
	"bufio"
	"os"
	"runtime"
	"strconv"
	"strings"
)

const linuxCapNetAdminBit = 12

func checkPreflight() PreflightStatus {
	status := PreflightStatus{
		Platform:    runtime.GOOS,
		WintunFound: true,
		IsElevated:  os.Geteuid() == 0 || hasCapNetAdmin(),
	}
	if _, err := os.Stat("/dev/net/tun"); err != nil {
		status.Warnings = append(status.Warnings, "未检测到 /dev/net/tun 设备，可能无法创建虚拟网卡。")
	}
	if !status.IsElevated {
		status.Warnings = append(status.Warnings, "当前进程缺少 CAP_NET_ADMIN 权限：请先执行 sudo setcap cap_net_admin=ep <程序路径> 或以 root 运行。")
	}
	status.Ready = len(status.Warnings) == 0
	return status
}

func hasCapNetAdmin() bool {
	f, err := os.Open("/proc/self/status")
	if err != nil {
		return false
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "CapEff:") {
			continue
		}
		hexVal := strings.TrimSpace(strings.TrimPrefix(line, "CapEff:"))
		mask, err := strconv.ParseUint(hexVal, 16, 64)
		if err != nil {
			return false
		}
		return (mask & (1 << linuxCapNetAdminBit)) != 0
	}
	return false
}
