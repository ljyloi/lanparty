//go:build windows

package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

func detectWindowsInstalled() bool {
	exe, err := os.Executable()
	if err != nil || exe == "" {
		return true
	}
	dir := filepath.Dir(exe)
	// Inno Setup installs unins000.exe alongside lanparty-gui.exe.
	if _, err := os.Stat(filepath.Join(dir, "unins000.exe")); err == nil {
		return true
	}
	return false
}

func (a *App) applyVerifiedUpdate(tag, assetName, downloadedPath, stageDir string) (UpdateApplyResult, error) {
	if strings.HasSuffix(strings.ToLower(assetName), ".exe") {
		// Inno Setup installer: launch detached with /CLOSEAPPLICATIONS /RESTARTAPPLICATIONS and quit.
		cmd := exec.Command("cmd.exe", "/C", "start", "", downloadedPath, "/CLOSEAPPLICATIONS", "/RESTARTAPPLICATIONS")
		if err := cmd.Start(); err != nil {
			return UpdateApplyResult{}, fmt.Errorf("启动安装程序失败: %w", err)
		}
		return UpdateApplyResult{
			FilePath: downloadedPath,
			WillQuit: true,
			Message:  "SHA-256 校验通过，已启动 " + tag + " 安装程序，即将自动关闭当前窗口完成更新...",
		}, nil
	}

	// Portable ZIP build: extract new lanparty-gui.exe and hand off swap to a detached batch helper.
	exePath, err := os.Executable()
	if err != nil {
		return UpdateApplyResult{}, err
	}
	exeDir := filepath.Dir(exePath)
	stagedExe := filepath.Join(stageDir, "lanparty-gui.exe")
	if err := extractSingleFileFromZip(downloadedPath, "lanparty-gui.exe", stagedExe, 0o755); err != nil {
		return UpdateApplyResult{}, err
	}

	scriptPath := filepath.Join(stageDir, "apply-update.cmd")
	pid := os.Getpid()
	script := fmt.Sprintf(`@echo off
setlocal
:waitloop
tasklist /FI "PID eq %d" 2>NUL | find /I "%d" >NUL
if "%%ERRORLEVEL%%"=="0" (
  timeout /t 1 /nobreak >NUL
  goto waitloop
)
move /Y "%s" "%s" >NUL
if errorlevel 1 copy /Y "%s" "%s" >NUL
start "" /D "%s" "%s"
del /Q "%s" >NUL 2>&1
`, pid, pid, stagedExe, exePath, stagedExe, exePath, exeDir, exePath, downloadedPath)

	if err := os.WriteFile(scriptPath, []byte(script), 0o600); err != nil {
		return UpdateApplyResult{}, err
	}
	cmd := exec.Command("cmd.exe", "/C", "start", "/MIN", "", "cmd.exe", "/C", scriptPath)
	if err := cmd.Start(); err != nil {
		return UpdateApplyResult{}, fmt.Errorf("启动便携版替换脚本失败: %w", err)
	}
	return UpdateApplyResult{
		FilePath: exePath,
		WillQuit: true,
		Message:  "SHA-256 校验通过，正在自动替换便携版并重启到 " + tag + "...",
	}, nil
}
