//go:build !windows && !linux && !darwin

package main

import "errors"

func detectWindowsInstalled() bool {
	return false
}

func (a *App) applyVerifiedUpdate(tag, assetName, downloadedPath, stageDir string) (UpdateApplyResult, error) {
	return UpdateApplyResult{}, errors.New("当前平台暂不支持自动应用更新")
}
