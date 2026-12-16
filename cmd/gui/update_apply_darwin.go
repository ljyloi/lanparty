//go:build darwin

package main

import (
	"archive/zip"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

func detectWindowsInstalled() bool {
	return false
}

func (a *App) applyVerifiedUpdate(tag, assetName, downloadedPath, stageDir string) (UpdateApplyResult, error) {
	// Extract the verified LANParty.app into ~/Downloads/LANParty-<tag> (or stageDir fallback)
	// and reveal it in Finder so macOS code signing and Gatekeeper stay clean.
	outDir := stageDir
	cleanupStage := false
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		dlDir := filepath.Join(home, "Downloads", "LANParty-"+tag)
		if err := os.MkdirAll(dlDir, 0o755); err == nil {
			outDir = dlDir
			cleanupStage = true
		}
	}

	// Clean any stale LANParty.app from a previous download attempt before extracting.
	_ = os.RemoveAll(filepath.Join(outDir, "LANParty.app"))

	if err := extractZipSafe(downloadedPath, outDir); err != nil {
		return UpdateApplyResult{}, fmt.Errorf("解压 macOS 更新包失败: %w", err)
	}
	if cleanupStage {
		_ = os.RemoveAll(stageDir)
	}

	revealTarget := filepath.Join(outDir, "LANParty.app")
	if _, err := os.Stat(revealTarget); err != nil {
		revealTarget = outDir
	}
	_ = exec.Command("open", "-R", revealTarget).Start()

	return UpdateApplyResult{
		FilePath: revealTarget,
		WillQuit: false,
		Message:  "SHA-256 校验通过！已解压至 " + revealTarget + " 并在访达中打开，请拖入「应用程序」覆盖即可。",
	}, nil
}

func extractZipSafe(zipPath, destDir string) error {
	zr, err := zip.OpenReader(zipPath)
	if err != nil {
		return err
	}
	defer zr.Close()

	cleanDest := filepath.Clean(destDir) + string(os.PathSeparator)
	var totalBytes int64
	for _, f := range zr.File {
		target := filepath.Join(destDir, f.Name)
		if !strings.HasPrefix(filepath.Clean(target)+string(os.PathSeparator), cleanDest) && filepath.Clean(target) != filepath.Clean(destDir) {
			return fmt.Errorf("zip path traversal blocked: %s", f.Name)
		}
		// Never materialize symlinks from untrusted archives outside destDir; LANParty.app
		// bundles contain regular files only.
		if f.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("unexpected symlink in update archive: %s", f.Name)
		}
		if f.FileInfo().IsDir() {
			if err := os.MkdirAll(target, 0o755); err != nil {
				return err
			}
			continue
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return err
		}
		rc, err := f.Open()
		if err != nil {
			return err
		}
		perm := f.Mode().Perm()
		if perm == 0 {
			perm = 0o644
		}
		out, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, perm)
		if err != nil {
			rc.Close()
			return err
		}
		n, copyErr := io.Copy(out, io.LimitReader(rc, maxUpdateAssetBytes+1))
		_ = out.Close()
		rc.Close()
		if copyErr != nil {
			return copyErr
		}
		totalBytes += n
		if totalBytes > maxUpdateAssetBytes*2 {
			return fmt.Errorf("extracted archive exceeded safety limit")
		}
	}
	return nil
}
