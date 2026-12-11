package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/ljyloi/lanparty/internal/version"
	wailsruntime "github.com/wailsapp/wails/v2/pkg/runtime"
)

const (
	defaultReleasePageURL = "https://github.com/ljyloi/lanparty/releases/latest"
	maxReleaseBodyBytes   = 1 << 20 // 1 MiB
)

var (
	latestReleaseAPIURL = "https://api.github.com/repos/ljyloi/lanparty/releases/latest"
	updateHTTPClient    = &http.Client{Timeout: 4 * time.Second}
)

type UpdateInfo struct {
	CurrentVersion string `json:"current_version"`
	LatestVersion  string `json:"latest_version"`
	HasUpdate      bool   `json:"has_update"`
	ReleaseURL     string `json:"release_url"`
	PublishedAt    string `json:"published_at,omitempty"`
	Summary        string `json:"summary,omitempty"`
}

type githubReleasePayload struct {
	TagName     string `json:"tag_name"`
	HTMLURL     string `json:"html_url"`
	PublishedAt string `json:"published_at"`
	Body        string `json:"body"`
	Draft       bool   `json:"draft"`
	Prerelease  bool   `json:"prerelease"`
}

// CheckUpdate queries GitHub Releases for the latest stable LANParty release.
func (a *App) CheckUpdate() (UpdateInfo, error) {
	return checkUpdateWith(context.Background(), latestReleaseAPIURL, version.Version)
}

func checkUpdateWith(ctx context.Context, apiURL, current string) (UpdateInfo, error) {
	reqCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, apiURL, nil)
	if err != nil {
		return UpdateInfo{}, err
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("User-Agent", "LANParty/"+version.String())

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

	return UpdateInfo{
		CurrentVersion: current,
		LatestVersion:  payload.TagName,
		HasUpdate:      !payload.Draft && !payload.Prerelease && isNewerVersion(current, payload.TagName),
		ReleaseURL:     releaseURL,
		PublishedAt:    payload.PublishedAt,
		Summary:        summarizeReleaseBody(payload.Body),
	}, nil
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

// isNewerVersion returns true when both current and latest parse as vMAJOR.MINOR.PATCH
// and latest is strictly greater than current. Non-release builds like "dev" return false.
func isNewerVersion(current, latest string) bool {
	cMaj, cMin, cPat, okC := parseSemver(current)
	lMaj, lMin, lPat, okL := parseSemver(latest)
	if !okC || !okL {
		return false
	}
	if lMaj != cMaj {
		return lMaj > cMaj
	}
	if lMin != cMin {
		return lMin > cMin
	}
	return lPat > cPat
}

func parseSemver(v string) (major, minor, patch int, ok bool) {
	v = strings.TrimSpace(strings.TrimPrefix(strings.ToLower(v), "v"))
	if v == "" || v == "dev" {
		return 0, 0, 0, false
	}
	if idx := strings.IndexAny(v, "-+"); idx >= 0 {
		v = v[:idx]
	}
	parts := strings.Split(v, ".")
	if len(parts) < 2 || len(parts) > 3 {
		return 0, 0, 0, false
	}
	var err error
	major, err = strconv.Atoi(parts[0])
	if err != nil || major < 0 {
		return 0, 0, 0, false
	}
	minor, err = strconv.Atoi(parts[1])
	if err != nil || minor < 0 {
		return 0, 0, 0, false
	}
	if len(parts) == 3 {
		patch, err = strconv.Atoi(parts[2])
		if err != nil || patch < 0 {
			return 0, 0, 0, false
		}
	}
	return major, minor, patch, true
}
