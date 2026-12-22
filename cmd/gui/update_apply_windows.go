//go:build windows

package main

import (
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"unicode/utf16"
	"unsafe"

	"golang.org/x/sys/windows"
)

var procShellExecuteW = windows.NewLazySystemDLL("shell32.dll").NewProc("ShellExecuteW")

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

func shellExecuteOpen(filePath, params, workDir string) error {
	verbPtr, err := windows.UTF16PtrFromString("open")
	if err != nil {
		return err
	}
	filePtr, err := windows.UTF16PtrFromString(filePath)
	if err != nil {
		return err
	}
	var paramsPtr *uint16
	if params != "" {
		paramsPtr, err = windows.UTF16PtrFromString(params)
		if err != nil {
			return err
		}
	}
	var dirPtr *uint16
	if workDir != "" {
		dirPtr, err = windows.UTF16PtrFromString(workDir)
		if err != nil {
			return err
		}
	}
	const swShowNormal = 1
	r, _, callErr := procShellExecuteW.Call(
		0,
		uintptr(unsafe.Pointer(verbPtr)),
		uintptr(unsafe.Pointer(filePtr)),
		uintptr(unsafe.Pointer(paramsPtr)),
		uintptr(unsafe.Pointer(dirPtr)),
		swShowNormal,
	)
	// ShellExecuteW returns > 32 on success.
	if r <= 32 {
		if callErr != nil && callErr != syscall.Errno(0) {
			return fmt.Errorf("ShellExecuteW failed (code %d): %w", r, callErr)
		}
		return fmt.Errorf("ShellExecuteW failed with code %d", r)
	}
	return nil
}

func psQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

func encodePowerShellUTF16LE(script string) string {
	u16 := utf16.Encode([]rune(script))
	buf := make([]byte, len(u16)*2)
	for i, v := range u16 {
		binary.LittleEndian.PutUint16(buf[i*2:], v)
	}
	return base64.StdEncoding.EncodeToString(buf)
}

func (a *App) applyVerifiedUpdate(tag, assetName, downloadedPath, stageDir string) (UpdateApplyResult, error) {
	if strings.HasSuffix(strings.ToLower(assetName), ".exe") {
		// Launch Inno Setup installer via native ShellExecuteW so paths with spaces/special chars
		// and UAC elevation prompts are handled cleanly without cmd.exe quoting hazards.
		if err := shellExecuteOpen(downloadedPath, "/CLOSEAPPLICATIONS /RESTARTAPPLICATIONS", stageDir); err != nil {
			return UpdateApplyResult{}, fmt.Errorf("启动安装程序失败: %w", err)
		}
		return UpdateApplyResult{
			FilePath: downloadedPath,
			WillQuit: true,
			Message:  "SHA-256 校验通过，已启动 " + tag + " 安装程序，即将自动关闭当前窗口完成更新...",
		}, nil
	}

	// Portable ZIP build: extract new lanparty-gui.exe and hand off swap to a detached PowerShell
	// helper encoded in UTF-16LE base64 (immune to cmd.exe %/&/^ escaping and PID substring issues).
	exePath, err := os.Executable()
	if err != nil {
		return UpdateApplyResult{}, err
	}
	exeDir := filepath.Dir(exePath)
	stagedExe := filepath.Join(stageDir, "lanparty-gui.exe")
	if err := extractSingleFileFromZip(downloadedPath, "lanparty-gui.exe", stagedExe, 0o755); err != nil {
		return UpdateApplyResult{}, err
	}

	psScript := fmt.Sprintf(
		`$ErrorActionPreference = 'SilentlyContinue'
$targetPid = %d
$stagedExe = %s
$exePath = %s
$exeDir = %s
$stageDir = %s
$backupExe = $exePath + '.old'
Wait-Process -Id $targetPid -Timeout 30
Start-Sleep -Milliseconds 300
$replaced = $false
for ($i = 0; $i -lt 20; $i++) {
  if (Test-Path -LiteralPath $backupExe) { Remove-Item -LiteralPath $backupExe -Force }
  if (Test-Path -LiteralPath $exePath) {
    Move-Item -LiteralPath $exePath -Destination $backupExe -Force
  }
  Copy-Item -LiteralPath $stagedExe -Destination $exePath -Force
  if ((Test-Path -LiteralPath $exePath) -and ((Get-Item -LiteralPath $exePath).Length -eq (Get-Item -LiteralPath $stagedExe).Length)) {
    $replaced = $true
    Remove-Item -LiteralPath $backupExe -Force
    break
  }
  if ((-not (Test-Path -LiteralPath $exePath)) -and (Test-Path -LiteralPath $backupExe)) {
    Move-Item -LiteralPath $backupExe -Destination $exePath -Force
  }
  Start-Sleep -Milliseconds 500
}
Start-Process -FilePath $exePath -WorkingDirectory $exeDir
if ($replaced) {
  Remove-Item -LiteralPath $stageDir -Recurse -Force
}
`,
		os.Getpid(),
		psQuote(stagedExe),
		psQuote(exePath),
		psQuote(exeDir),
		psQuote(stageDir),
	)

	cmd := exec.Command(
		"powershell.exe",
		"-NoProfile",
		"-NonInteractive",
		"-WindowStyle", "Hidden",
		"-EncodedCommand", encodePowerShellUTF16LE(psScript),
	)
	cmd.SysProcAttr = &syscall.SysProcAttr{HideWindow: true}
	if err := cmd.Start(); err != nil {
		return UpdateApplyResult{}, fmt.Errorf("启动便携版替换脚本失败: %w", err)
	}
	return UpdateApplyResult{
		FilePath: exePath,
		WillQuit: true,
		Message:  "SHA-256 校验通过，正在自动替换便携版并重启到 " + tag + "...",
	}, nil
}
