//go:build !windows && !linux && !darwin

package main

import "runtime"

func checkPreflight() PreflightStatus {
	return PreflightStatus{
		Platform:    runtime.GOOS,
		Ready:       false,
		WintunFound: true,
		Warnings: []string{
			"当前系统暂未内置自动虚拟网卡配置，建房或加入房间后可能需要手动配置 TUN 网卡。",
		},
	}
}
