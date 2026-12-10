//go:build windows

package main

import (
	"os"
	"path/filepath"
	"runtime"

	"golang.org/x/sys/windows"
)

func checkPreflight() PreflightStatus {
	status := PreflightStatus{
		Platform:   runtime.GOOS,
		IsElevated: windows.GetCurrentProcessToken().IsElevated(),
	}
	status.WintunFound = hasWintunDLL()
	if !status.IsElevated {
		status.Warnings = append(status.Warnings, "未检测到管理员权限：建房或加入房间前，请右键以管理员身份运行本程序。")
	}
	if !status.WintunFound {
		status.Warnings = append(status.Warnings, "未找到 wintun.dll：请从 wintun.net 下载 amd64 版本并放到程序同级目录。")
	}
	status.Ready = len(status.Warnings) == 0
	return status
}

func hasWintunDLL() bool {
	candidates := []string{"wintun.dll"}
	if exe, err := os.Executable(); err == nil {
		candidates = append([]string{filepath.Join(filepath.Dir(exe), "wintun.dll")}, candidates...)
	}
	if sysRoot := os.Getenv("SystemRoot"); sysRoot != "" {
		candidates = append(candidates, filepath.Join(sysRoot, "System32", "wintun.dll"))
	}
	for _, p := range candidates {
		if info, err := os.Stat(p); err == nil && !info.IsDir() {
			return true
		}
	}
	return false
}
