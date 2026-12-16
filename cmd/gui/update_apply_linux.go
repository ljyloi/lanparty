//go:build linux

package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
)

func detectWindowsInstalled() bool {
	return false
}

func (a *App) applyVerifiedUpdate(tag, assetName, downloadedPath, stageDir string) (UpdateApplyResult, error) {
	exePath, err := os.Executable()
	if err != nil {
		return UpdateApplyResult{}, err
	}
	if resolved, err := filepath.EvalSymlinks(exePath); err == nil && resolved != "" {
		exePath = resolved
	}
	exeDir := filepath.Dir(exePath)
	stagedBin := filepath.Join(exeDir, ".lanparty-gui.update.tmp")
	if err := extractSingleFileFromTarGz(downloadedPath, "lanparty-gui", stagedBin, 0o755); err != nil {
		return UpdateApplyResult{}, err
	}
	if err := os.Rename(stagedBin, exePath); err != nil {
		_ = os.Remove(stagedBin)
		return UpdateApplyResult{}, fmt.Errorf("替换当前程序失败（请检查目录写权限，或手动替换 %s）: %w", downloadedPath, err)
	}
	_ = os.RemoveAll(stageDir)

	// Wait for the current process to release Wails SingleInstanceLock before exec'ing
	// the new binary, passing PID and exePath via positional args to avoid shell quoting issues.
	pidStr := strconv.Itoa(os.Getpid())
	cmd := exec.Command(
		"/bin/sh",
		"-c",
		`i=0; while kill -0 "$1" 2>/dev/null && [ "$i" -lt 150 ]; do sleep 0.2; i=$((i+1)); done; exec "$2"`,
		"_",
		pidStr,
		exePath,
	)
	if err := cmd.Start(); err != nil {
		return UpdateApplyResult{
			FilePath: exePath,
			WillQuit: false,
			Message:  "已更新至 " + tag + "，请手动重启 LANParty 生效。",
		}, nil
	}
	return UpdateApplyResult{
		FilePath: exePath,
		WillQuit: true,
		Message:  "SHA-256 校验通过，已完成二进制替换并正在重启至 " + tag + "...",
	}, nil
}
