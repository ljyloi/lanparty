//go:build darwin

package main

import (
	"os"
	"runtime"
)

func checkPreflight() PreflightStatus {
	status := PreflightStatus{
		Platform:    runtime.GOOS,
		WintunFound: true,
		IsElevated:  os.Geteuid() == 0,
	}
	if !status.IsElevated {
		status.Warnings = append(status.Warnings, "当前进程缺少 root 权限：macOS 创建 utun 虚拟网卡并配置路由需要管理员权限，请在终端使用 sudo LANParty.app/Contents/MacOS/lanparty-gui（或 sudo ./lanparty-gui）启动。")
	}
	status.Ready = len(status.Warnings) == 0
	return status
}
