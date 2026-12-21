package main

import (
	"archive/tar"
	"archive/zip"
	"bufio"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/ljyloi/lanparty/internal/version"
	"github.com/ljyloi/lanparty/pkg/protocol"
	wailsruntime "github.com/wailsapp/wails/v2/pkg/runtime"
)

const (
	defaultReleasePageURL      = "https://github.com/ljyloi/lanparty/releases/latest"
	defaultReleaseDownloadBase = "https://github.com/ljyloi/lanparty/releases/download"
	maxReleaseBodyBytes        = 1 << 20  // 1 MiB
	maxUpdateAssetBytes        = 64 << 20 // 64 MiB
)

var (
	latestReleaseAPIURL      = "https://api.github.com/repos/ljyloi/lanparty/releases/latest"
	releaseDownloadBaseURL   = defaultReleaseDownloadBase
	updateHTTPClient         = &http.Client{Timeout: 4 * time.Second}
	updateDownloadHTTPClient = &http.Client{
		Timeout: 180 * time.Second,
		Transport: &http.Transport{
			Proxy:                 http.ProxyFromEnvironment,
			DialContext:           (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
			TLSHandshakeTimeout:   10 * time.Second,
			ResponseHeaderTimeout: 15 * time.Second,
		},
	}
)

type UpdateInfo struct {
	CurrentVersion string `json:"current_version"`
	LatestVersion  string `json:"latest_version"`
	HasUpdate      bool   `json:"has_update"`
	ReleaseURL     string `json:"release_url"`
	PublishedAt    string `json:"published_at,omitempty"`
	Summary        string `json:"summary,omitempty"`
	Body           string `json:"body,omitempty"`
	AssetName      string `json:"asset_name,omitempty"`
	AssetSize      int64  `json:"asset_size,omitempty"`
	Source         string `json:"source,omitempty"` // "github" or "vps_mirror"
	MirrorReady    bool   `json:"mirror_ready,omitempty"`
	CanAutoApply   bool   `json:"can_auto_apply"`
}

// UpdateProgressEvent is emitted as "app:update-progress" while downloading/verifying an update.
type UpdateProgressEvent struct {
	Phase           string `json:"phase"` // "checking", "downloading", "verifying", "applying", "done", "error"
	Percent         int    `json:"percent"`
	DownloadedBytes int64  `json:"downloaded_bytes"`
	TotalBytes      int64  `json:"total_bytes"`
	Source          string `json:"source,omitempty"`
	AssetName       string `json:"asset_name,omitempty"`
	Message         string `json:"message,omitempty"`
	Error           string `json:"error,omitempty"`
}

// UpdateApplyResult reports the outcome of DownloadAndApplyUpdate.
type UpdateApplyResult struct {
	Version   string `json:"version"`
	AssetName string `json:"asset_name"`
	SHA256    string `json:"sha256"`
	Source    string `json:"source"`
	FilePath  string `json:"file_path,omitempty"`
	WillQuit  bool   `json:"will_quit"`
	Message   string `json:"message"`
}

type githubReleaseAsset struct {
	Name string `json:"name"`
	Size int64  `json:"size"`
}

type githubReleasePayload struct {
	TagName     string               `json:"tag_name"`
	HTMLURL     string               `json:"html_url"`
	PublishedAt string               `json:"published_at"`
	Body        string               `json:"body"`
	Draft       bool                 `json:"draft"`
	Prerelease  bool                 `json:"prerelease"`
	Assets      []githubReleaseAsset `json:"assets"`
}

// CheckUpdate queries GitHub Releases for the latest stable LANParty release,
// automatically falling back to the user's configured lanparty-server VPS mirror
// when GitHub is unreachable.
func (a *App) CheckUpdate() (UpdateInfo, error) {
	return a.checkUpdate(false)
}

func (a *App) checkUpdate(preferMirror bool) (UpdateInfo, error) {
	cfg := a.GetLocalConfig()
	mirrorBase := deriveServerHTTPBase(cfg.ServerURL)

	tryGitHub := func() (UpdateInfo, error) {
		info, err := checkUpdateWith(context.Background(), latestReleaseAPIURL, version.Version)
		if err == nil {
			info.Source = "github"
			info.MirrorReady = mirrorBase != ""
		}
		return info, err
	}
	tryMirror := func() (UpdateInfo, error) {
		if mirrorBase == "" {
			return UpdateInfo{}, errors.New("未配置信令节点镜像")
		}
		mirrorURL := mirrorBase + "/api/release/latest"
		info, err := checkUpdateWithHeaders(context.Background(), mirrorURL, version.Version, cfg.GroupSecret)
		if err == nil {
			info.Source = "vps_mirror"
			info.MirrorReady = true
		}
		return info, err
	}

	if preferMirror && mirrorBase != "" {
		if info, err := tryMirror(); err == nil {
			return info, nil
		}
		return tryGitHub()
	}

	info, err := tryGitHub()
	if err == nil {
		return info, nil
	}
	if mirrorBase != "" {
		mInfo, mErr := tryMirror()
		if mErr == nil {
			return mInfo, nil
		}
		return UpdateInfo{}, fmt.Errorf("GitHub 与 VPS 镜像检查更新均失败（GitHub: %v；VPS: %v）", err, mErr)
	}
	return UpdateInfo{}, err
}

func checkUpdateWith(ctx context.Context, apiURL, current string) (UpdateInfo, error) {
	return checkUpdateWithHeaders(ctx, apiURL, current, "")
}

func checkUpdateWithHeaders(ctx context.Context, apiURL, current, groupSecret string) (UpdateInfo, error) {
	reqCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, apiURL, nil)
	if err != nil {
		return UpdateInfo{}, err
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("User-Agent", "LANParty/"+version.String())
	if strings.TrimSpace(groupSecret) != "" {
		req.Header.Set(protocol.GroupSecretHeader, strings.TrimSpace(groupSecret))
	}

	resp, err := updateHTTPClient.Do(req)
	if err != nil {
		return UpdateInfo{}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return UpdateInfo{}, fmt.Errorf("release check returned HTTP %d", resp.StatusCode)
	}

	var payload githubReleasePayload
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxReleaseBodyBytes)).Decode(&payload); err != nil {
		return UpdateInfo{}, err
	}
	if payload.TagName == "" {
		return UpdateInfo{}, errors.New("empty release tag")
	}

	releaseURL := strings.TrimSpace(payload.HTMLURL)
	if !isAllowedExternalURL(releaseURL) {
		releaseURL = defaultReleasePageURL
	}

	assetName, canAuto := preferredUpdateAsset(runtime.GOOS, runtime.GOARCH, detectWindowsInstalled())
	var assetSize int64
	for _, a := range payload.Assets {
		if a.Name == assetName {
			assetSize = a.Size
			break
		}
	}

	return UpdateInfo{
		CurrentVersion: current,
		LatestVersion:  payload.TagName,
		HasUpdate:      !payload.Draft && !payload.Prerelease && isNewerVersion(current, payload.TagName),
		ReleaseURL:     releaseURL,
		PublishedAt:    payload.PublishedAt,
		Summary:        summarizeReleaseBody(payload.Body),
		Body:           trimReleaseBody(payload.Body),
		AssetName:      assetName,
		AssetSize:      assetSize,
		CanAutoApply:   canAuto && assetName != "",
	}, nil
}

// DownloadAndApplyUpdate downloads the platform-appropriate release package,
// cryptographically verifies its SHA-256 against SHA256SUMS.txt, and applies or launches it.
func (a *App) DownloadAndApplyUpdate(preferMirror bool) (UpdateApplyResult, error) {
	a.mu.Lock()
	if a.updating {
		a.mu.Unlock()
		return UpdateApplyResult{}, errors.New("已有更新任务正在进行中")
	}
	a.updating = true
	a.mu.Unlock()
	defer func() {
		a.mu.Lock()
		a.updating = false
		a.mu.Unlock()
	}()

	emitProg := func(ev UpdateProgressEvent) {
		a.emit("app:update-progress", ev)
	}

	emitProg(UpdateProgressEvent{Phase: "checking", Percent: 2, Message: "正在获取最新版本信息..."})
	info, err := a.checkUpdate(preferMirror)
	if err != nil {
		emitProg(UpdateProgressEvent{Phase: "error", Error: err.Error(), Message: "检查更新失败"})
		return UpdateApplyResult{}, err
	}
	if info.LatestVersion == "" {
		err = errors.New("未获取到有效版本号")
		emitProg(UpdateProgressEvent{Phase: "error", Error: err.Error()})
		return UpdateApplyResult{}, err
	}
	if !info.CanAutoApply || info.AssetName == "" {
		err = fmt.Errorf("当前平台 (%s/%s) 暂不支持应用内自动更新，请前往发布页手动下载", runtime.GOOS, runtime.GOARCH)
		emitProg(UpdateProgressEvent{Phase: "error", Error: err.Error()})
		return UpdateApplyResult{}, err
	}

	cfg := a.GetLocalConfig()
	mirrorBase := deriveServerHTTPBase(cfg.ServerURL)
	sources := buildUpdateDownloadSources(info.LatestVersion, mirrorBase, cfg.GroupSecret, preferMirror || info.Source == "vps_mirror")

	// 1. Download SHA256SUMS.txt first (mandatory cryptographic verification).
	emitProg(UpdateProgressEvent{
		Phase:     "checking",
		Percent:   6,
		AssetName: info.AssetName,
		Message:   "正在获取 SHA256SUMS.txt 校验清单...",
	})
	sumsBytes, sumSource, err := downloadSmallFromSources(context.Background(), sources, "SHA256SUMS.txt", maxReleaseBodyBytes)
	if err != nil {
		emitProg(UpdateProgressEvent{Phase: "error", Error: err.Error(), Message: "获取校验清单失败"})
		return UpdateApplyResult{}, fmt.Errorf("获取 SHA256SUMS.txt 失败: %w", err)
	}
	wantSHA, ok := parseSHA256Sums(string(sumsBytes), info.AssetName)
	if !ok {
		err = fmt.Errorf("SHA256SUMS.txt 中未找到 %s 的校验值，已中止更新", info.AssetName)
		emitProg(UpdateProgressEvent{Phase: "error", Error: err.Error()})
		return UpdateApplyResult{}, err
	}

	// 2. Stream target asset to a private temp directory and compute SHA-256 on the fly.
	stageDir, err := os.MkdirTemp("", "lanparty-update-*")
	if err != nil {
		emitProg(UpdateProgressEvent{Phase: "error", Error: err.Error()})
		return UpdateApplyResult{}, err
	}
	targetFile := filepath.Join(stageDir, info.AssetName)

	// Promote the source that succeeded for SHA256SUMS.txt so asset download doesn't stall on a dead upstream first.
	if sumSource != "" && len(sources) > 1 && sources[0].name != sumSource {
		promoted := make([]updateSource, 0, len(sources))
		for _, s := range sources {
			if s.name == sumSource {
				promoted = append(promoted, s)
			}
		}
		for _, s := range sources {
			if s.name != sumSource {
				promoted = append(promoted, s)
			}
		}
		sources = promoted
	}

	gotSHA, dlSource, err := downloadAssetWithProgress(context.Background(), sources, info.AssetName, targetFile, func(done, total int64, srcName string) {
		pct := 10
		if total > 0 {
			pct = 10 + int((done*80)/total)
			if pct > 90 {
				pct = 90
			}
		}
		emitProg(UpdateProgressEvent{
			Phase:           "downloading",
			Percent:         pct,
			DownloadedBytes: done,
			TotalBytes:      total,
			Source:          srcName,
			AssetName:       info.AssetName,
			Message:         fmt.Sprintf("正在下载 %s...", info.AssetName),
		})
	})
	if err != nil {
		_ = os.RemoveAll(stageDir)
		emitProg(UpdateProgressEvent{Phase: "error", Error: err.Error(), Message: "下载更新包失败"})
		return UpdateApplyResult{}, fmt.Errorf("下载更新包失败: %w", err)
	}

	// 3. Constant-time SHA-256 integrity verification.
	emitProg(UpdateProgressEvent{
		Phase:     "verifying",
		Percent:   93,
		Source:    dlSource,
		AssetName: info.AssetName,
		Message:   "正在校验安装包 SHA-256 完整性...",
	})
	if subtle.ConstantTimeCompare([]byte(strings.ToLower(gotSHA)), []byte(strings.ToLower(wantSHA))) != 1 {
		_ = os.RemoveAll(stageDir)
		err = fmt.Errorf("SHA-256 校验不匹配（下载可能被损坏或篡改），已自动删除文件")
		emitProg(UpdateProgressEvent{Phase: "error", Error: err.Error(), Message: "校验失败"})
		return UpdateApplyResult{}, err
	}

	// 4. Apply verified update for the current platform.
	emitProg(UpdateProgressEvent{
		Phase:     "applying",
		Percent:   97,
		Source:    dlSource,
		AssetName: info.AssetName,
		Message:   "SHA-256 校验通过，正在应用更新...",
	})
	res, err := a.applyVerifiedUpdate(info.LatestVersion, info.AssetName, targetFile, stageDir)
	if err != nil {
		_ = os.RemoveAll(stageDir)
		emitProg(UpdateProgressEvent{Phase: "error", Error: err.Error(), Message: "应用更新失败"})
		return UpdateApplyResult{}, err
	}
	res.Version = info.LatestVersion
	res.AssetName = info.AssetName
	res.SHA256 = gotSHA
	if dlSource != "" {
		res.Source = dlSource
	} else {
		res.Source = sumSource
	}

	emitProg(UpdateProgressEvent{
		Phase:     "done",
		Percent:   100,
		Source:    res.Source,
		AssetName: info.AssetName,
		Message:   res.Message,
	})

	if res.WillQuit {
		go func() {
			time.Sleep(450 * time.Millisecond)
			a.ForceQuit()
		}()
	}
	return res, nil
}

type updateSource struct {
	name        string // "github" or "vps_mirror"
	baseURL     string
	groupSecret string
}

func buildUpdateDownloadSources(tag, mirrorBase, groupSecret string, preferMirror bool) []updateSource {
	gh := updateSource{
		name:    "github",
		baseURL: strings.TrimRight(releaseDownloadBaseURL, "/") + "/" + tag,
	}
	if mirrorBase == "" {
		return []updateSource{gh}
	}
	vps := updateSource{
		name:        "vps_mirror",
		baseURL:     strings.TrimRight(mirrorBase, "/") + "/api/release/download/" + tag,
		groupSecret: strings.TrimSpace(groupSecret),
	}
	if preferMirror {
		return []updateSource{vps, gh}
	}
	return []updateSource{gh, vps}
}

func downloadSmallFromSources(ctx context.Context, sources []updateSource, asset string, maxBytes int64) ([]byte, string, error) {
	var lastErr error
	for _, src := range sources {
		reqCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, src.baseURL+"/"+asset, nil)
		if err != nil {
			cancel()
			lastErr = err
			continue
		}
		req.Header.Set("User-Agent", "LANParty/"+version.String())
		if src.groupSecret != "" {
			req.Header.Set(protocol.GroupSecretHeader, src.groupSecret)
		}
		resp, err := updateDownloadHTTPClient.Do(req)
		if err != nil {
			cancel()
			lastErr = err
			continue
		}
		if resp.StatusCode != http.StatusOK {
			resp.Body.Close()
			cancel()
			lastErr = fmt.Errorf("%s returned HTTP %d", src.name, resp.StatusCode)
			continue
		}
		data, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
		resp.Body.Close()
		cancel()
		if err != nil || int64(len(data)) > maxBytes {
			lastErr = errors.New("read failed or response exceeded cap")
			continue
		}
		return data, src.name, nil
	}
	if lastErr == nil {
		lastErr = errors.New("no download sources available")
	}
	return nil, "", lastErr
}

func downloadAssetWithProgress(
	ctx context.Context,
	sources []updateSource,
	asset string,
	dstPath string,
	onProgress func(done, total int64, source string),
) (shaHex string, usedSource string, err error) {
	var lastErr error
	for _, src := range sources {
		req, rErr := http.NewRequestWithContext(ctx, http.MethodGet, src.baseURL+"/"+asset, nil)
		if rErr != nil {
			lastErr = rErr
			continue
		}
		req.Header.Set("User-Agent", "LANParty/"+version.String())
		if src.groupSecret != "" {
			req.Header.Set(protocol.GroupSecretHeader, src.groupSecret)
		}
		resp, dErr := updateDownloadHTTPClient.Do(req)
		if dErr != nil {
			lastErr = dErr
			continue
		}
		if resp.StatusCode != http.StatusOK {
			resp.Body.Close()
			lastErr = fmt.Errorf("%s returned HTTP %d", src.name, resp.StatusCode)
			continue
		}
		if resp.ContentLength > maxUpdateAssetBytes {
			resp.Body.Close()
			lastErr = errors.New("asset exceeds 64 MiB safety cap")
			continue
		}

		f, fErr := os.OpenFile(dstPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
		if fErr != nil {
			resp.Body.Close()
			return "", "", fErr
		}
		hasher := sha256.New()
		mw := io.MultiWriter(f, hasher)
		buf := make([]byte, 32*1024)
		var written int64
		lastEmit := time.Time{}
		limited := io.LimitReader(resp.Body, maxUpdateAssetBytes+1)
		copyErr := error(nil)
		for {
			n, rerr := limited.Read(buf)
			if n > 0 {
				if _, werr := mw.Write(buf[:n]); werr != nil {
					copyErr = werr
					break
				}
				written += int64(n)
				if written > maxUpdateAssetBytes {
					copyErr = errors.New("download exceeded 64 MiB safety cap")
					break
				}
				if onProgress != nil && (time.Since(lastEmit) >= 120*time.Millisecond || written == resp.ContentLength) {
					onProgress(written, resp.ContentLength, src.name)
					lastEmit = time.Now()
				}
			}
			if rerr == io.EOF {
				break
			}
			if rerr != nil {
				copyErr = rerr
				break
			}
		}
		_ = f.Close()
		resp.Body.Close()

		if copyErr != nil {
			_ = os.Remove(dstPath)
			lastErr = copyErr
			continue
		}
		if onProgress != nil {
			onProgress(written, written, src.name)
		}
		return hex.EncodeToString(hasher.Sum(nil)), src.name, nil
	}
	if lastErr == nil {
		lastErr = errors.New("no download sources available")
	}
	return "", "", lastErr
}

// parseSHA256Sums parses standard "sha256sum" output ("<hex>  <filename>") for targetName.
func parseSHA256Sums(content, targetName string) (string, bool) {
	sc := bufio.NewScanner(strings.NewReader(content))
	for sc.Scan() {
		fields := strings.Fields(strings.TrimSpace(sc.Text()))
		if len(fields) < 2 {
			continue
		}
		sum := strings.ToLower(strings.TrimSpace(fields[0]))
		name := strings.TrimPrefix(strings.TrimSpace(fields[1]), "*")
		name = filepath.Base(name)
		if name == targetName && len(sum) == 64 {
			if _, err := hex.DecodeString(sum); err == nil {
				return sum, true
			}
		}
	}
	return "", false
}

func preferredUpdateAsset(goos, goarch string, windowsInstalled bool) (asset string, canAuto bool) {
	switch goos {
	case "windows":
		if goarch != "amd64" {
			return "", false
		}
		if windowsInstalled {
			return "LANParty-Setup-windows-amd64.exe", true
		}
		return "lanparty-gui-windows-amd64.zip", true
	case "linux":
		if goarch != "amd64" {
			return "", false
		}
		return "lanparty-gui-linux-amd64.tar.gz", true
	case "darwin":
		if goarch == "arm64" {
			return "lanparty-gui-darwin-arm64.zip", true
		}
		if goarch == "amd64" {
			return "lanparty-gui-darwin-amd64.zip", true
		}
		return "", false
	default:
		return "", false
	}
}

func deriveServerHTTPBase(wsURL string) string {
	raw := strings.TrimSpace(wsURL)
	if raw == "" {
		return ""
	}
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return ""
	}
	switch strings.ToLower(u.Scheme) {
	case "wss":
		u.Scheme = "https"
	case "ws":
		u.Scheme = "http"
	case "https", "http":
	default:
		return ""
	}
	u.Path = ""
	u.RawQuery = ""
	u.Fragment = ""
	return strings.TrimRight(u.String(), "/")
}

func extractSingleFileFromZip(zipPath, wantBaseName, dstPath string, mode os.FileMode) error {
	zr, err := zip.OpenReader(zipPath)
	if err != nil {
		return err
	}
	defer zr.Close()
	for _, f := range zr.File {
		if f.FileInfo().IsDir() {
			continue
		}
		if filepath.Base(f.Name) != wantBaseName {
			continue
		}
		rc, err := f.Open()
		if err != nil {
			return err
		}
		out, err := os.OpenFile(dstPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode)
		if err != nil {
			rc.Close()
			return err
		}
		n, copyErr := io.Copy(out, io.LimitReader(rc, maxUpdateAssetBytes+1))
		_ = out.Close()
		rc.Close()
		if copyErr != nil {
			_ = os.Remove(dstPath)
			return copyErr
		}
		if n > maxUpdateAssetBytes {
			_ = os.Remove(dstPath)
			return errors.New("extracted binary exceeds size cap")
		}
		return nil
	}
	return fmt.Errorf("未在压缩包中找到 %s", wantBaseName)
}

func extractSingleFileFromTarGz(tgzPath, wantBaseName, dstPath string, mode os.FileMode) error {
	f, err := os.Open(tgzPath)
	if err != nil {
		return err
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		return err
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		if hdr.Typeflag != tar.TypeReg {
			continue
		}
		if filepath.Base(hdr.Name) != wantBaseName {
			continue
		}
		out, err := os.OpenFile(dstPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode)
		if err != nil {
			return err
		}
		n, copyErr := io.Copy(out, io.LimitReader(tr, maxUpdateAssetBytes+1))
		_ = out.Close()
		if copyErr != nil {
			_ = os.Remove(dstPath)
			return copyErr
		}
		if n > maxUpdateAssetBytes {
			_ = os.Remove(dstPath)
			return errors.New("extracted binary exceeds size cap")
		}
		return nil
	}
	return fmt.Errorf("未在压缩包中找到 %s", wantBaseName)
}

// OpenReleaseURL opens an official LANParty GitHub/Docs link in the user's default browser.
func (a *App) OpenReleaseURL(rawURL string) error {
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" {
		rawURL = defaultReleasePageURL
	}
	if !isAllowedExternalURL(rawURL) {
		return errors.New("仅允许打开 LANParty 官方发布页或文档链接")
	}
	a.mu.Lock()
	ctx := a.ctx
	a.mu.Unlock()
	if ctx == nil {
		return errors.New("应用上下文尚未就绪")
	}
	wailsruntime.BrowserOpenURL(ctx, rawURL)
	return nil
}

func isAllowedExternalURL(raw string) bool {
	if raw == "" || strings.ContainsAny(raw, " \t\r\n\\") {
		return false
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.User != nil || u.Opaque != "" || u.Port() != "" {
		return false
	}
	cleaned := path.Clean(u.Path)
	switch strings.ToLower(u.Hostname()) {
	case "github.com":
		return cleaned == "/ljyloi/lanparty" || strings.HasPrefix(cleaned, "/ljyloi/lanparty/")
	case "ljyloi.github.io":
		return cleaned == "/lanparty" || strings.HasPrefix(cleaned, "/lanparty/")
	default:
		return false
	}
}

func summarizeReleaseBody(body string) string {
	for _, line := range strings.Split(body, "\n") {
		line = strings.TrimSpace(strings.TrimLeft(line, "#-* "))
		if line == "" || strings.HasPrefix(line, "**Full Changelog**") {
			continue
		}
		runes := []rune(line)
		if len(runes) > 96 {
			return string(runes[:96]) + "..."
		}
		return line
	}
	return ""
}

func trimReleaseBody(body string) string {
	body = strings.TrimSpace(body)
	runes := []rune(body)
	if len(runes) > 1200 {
		return string(runes[:1200]) + "\n..."
	}
	return body
}

// isNewerVersion returns true when both current and latest parse as vMAJOR.MINOR.PATCH
// and latest is strictly greater than current (including prerelease -> stable upgrades).
// Non-release builds like "dev" return false.
func isNewerVersion(current, latest string) bool {
	cMaj, cMin, cPat, cPre, okC := parseSemver(current)
	lMaj, lMin, lPat, lPre, okL := parseSemver(latest)
	if !okC || !okL {
		return false
	}
	if lMaj != cMaj {
		return lMaj > cMaj
	}
	if lMin != cMin {
		return lMin > cMin
	}
	if lPat != cPat {
		return lPat > cPat
	}
	return cPre && !lPre
}

func parseSemver(v string) (major, minor, patch int, hasPrerelease bool, ok bool) {
	v = strings.TrimSpace(strings.TrimPrefix(strings.ToLower(v), "v"))
	if v == "" || v == "dev" {
		return 0, 0, 0, false, false
	}
	if idx := strings.IndexByte(v, '+'); idx >= 0 {
		v = v[:idx]
	}
	if idx := strings.IndexByte(v, '-'); idx >= 0 {
		hasPrerelease = true
		v = v[:idx]
	}
	parts := strings.Split(v, ".")
	if len(parts) < 2 || len(parts) > 3 {
		return 0, 0, 0, false, false
	}
	var err error
	major, err = strconv.Atoi(parts[0])
	if err != nil || major < 0 {
		return 0, 0, 0, false, false
	}
	minor, err = strconv.Atoi(parts[1])
	if err != nil || minor < 0 {
		return 0, 0, 0, false, false
	}
	if len(parts) == 3 {
		patch, err = strconv.Atoi(parts[2])
		if err != nil || patch < 0 {
			return 0, 0, 0, false, false
		}
	}
	return major, minor, patch, hasPrerelease, true
}
