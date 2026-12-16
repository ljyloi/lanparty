package server

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

const (
	defaultGitHubReleaseAPIURL      = "https://api.github.com/repos/ljyloi/lanparty/releases/latest"
	defaultGitHubReleaseDownloadURL = "https://github.com/ljyloi/lanparty/releases/download"
	releaseMetaCacheTTL             = 5 * time.Minute
	releaseMaxMetaBytes             = 1 << 20  // 1 MiB
	releaseMaxAssetBytes            = 64 << 20 // 64 MiB
	releaseMaxConcurrentDownloads   = 4
)

var (
	releaseTagRe = regexp.MustCompile(`^v[0-9]+\.[0-9]+\.[0-9]+$`)

	// Strict allowlist of official LANParty release assets so this endpoint can never
	// be abused as an open HTTP proxy or SSRF pivot.
	allowedReleaseAssets = map[string]struct{}{
		"SHA256SUMS.txt":                   {},
		"LANParty-Setup-windows-amd64.exe": {},
		"lanparty-gui-windows-amd64.zip":   {},
		"lanparty-gui-darwin-arm64.zip":    {},
		"lanparty-gui-darwin-amd64.zip":    {},
		"lanparty-gui-linux-amd64.tar.gz":  {},
		"LANParty-android.apk":             {},
	}
)

type releaseProxy struct {
	mu              sync.Mutex
	latestAPIURL    string
	downloadBaseURL string
	metaClient      *http.Client
	downloadClient  *http.Client
	cachedMeta      []byte
	cachedAt        time.Time
	dlSem           chan struct{}
}

func newReleaseProxy() *releaseProxy {
	p := &releaseProxy{
		latestAPIURL:    defaultGitHubReleaseAPIURL,
		downloadBaseURL: defaultGitHubReleaseDownloadURL,
		metaClient:      &http.Client{Timeout: 8 * time.Second},
		dlSem:           make(chan struct{}, releaseMaxConcurrentDownloads),
	}
	p.downloadClient = &http.Client{
		Timeout: 120 * time.Second,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 6 {
				return http.ErrUseLastResponse
			}
			req.Header.Del(protocol.GroupSecretHeader)
			req.Header.Del("Authorization")
			p.mu.Lock()
			isDefaultUpstream := p.downloadBaseURL == defaultGitHubReleaseDownloadURL
			p.mu.Unlock()
			if !isDefaultUpstream {
				return nil
			}
			if !strings.EqualFold(req.URL.Scheme, "https") {
				return http.ErrUseLastResponse
			}
			host := strings.ToLower(req.URL.Hostname())
			if host == "github.com" || host == "objects.githubusercontent.com" || strings.HasSuffix(host, ".githubusercontent.com") {
				return nil
			}
			return http.ErrUseLastResponse
		},
	}
	return p
}

func (s *Server) handleReleaseLatest(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if err := s.lobby.Authorize(r.Header.Get(protocol.GroupSecretHeader)); err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_ = json.NewEncoder(w).Encode(protocol.ErrorPayload{
			Code:    errorCodeFor(err),
			Message: err.Error(),
		})
		return
	}

	p := s.releaseProxy
	p.mu.Lock()
	if len(p.cachedMeta) > 0 && time.Since(p.cachedAt) < releaseMetaCacheTTL {
		body := append([]byte(nil), p.cachedMeta...)
		p.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "public, max-age=120")
		_, _ = w.Write(body)
		return
	}
	apiURL := p.latestAPIURL
	client := p.metaClient
	p.mu.Unlock()

	ctx, cancel := context.WithTimeout(r.Context(), 8*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, apiURL, nil)
	if err != nil {
		http.Error(w, "invalid release endpoint", http.StatusInternalServerError)
		return
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("User-Agent", "LANParty-Server-ReleaseProxy")

	resp, err := client.Do(req)
	if err != nil {
		http.Error(w, "upstream release check failed", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		http.Error(w, "upstream release check returned non-200", http.StatusBadGateway)
		return
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, releaseMaxMetaBytes+1))
	if err != nil || len(body) > releaseMaxMetaBytes || !json.Valid(body) {
		http.Error(w, "invalid upstream release payload", http.StatusBadGateway)
		return
	}

	p.mu.Lock()
	p.cachedMeta = append([]byte(nil), body...)
	p.cachedAt = time.Now()
	p.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "public, max-age=120")
	_, _ = w.Write(body)
}

func (s *Server) handleReleaseDownload(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if err := s.lobby.Authorize(r.Header.Get(protocol.GroupSecretHeader)); err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_ = json.NewEncoder(w).Encode(protocol.ErrorPayload{
			Code:    errorCodeFor(err),
			Message: err.Error(),
		})
		return
	}

	rel := strings.TrimPrefix(r.URL.Path, "/api/release/download/")
	parts := strings.Split(rel, "/")
	if len(parts) != 2 {
		http.Error(w, "invalid download path", http.StatusBadRequest)
		return
	}
	tag, asset := parts[0], parts[1]
	if !releaseTagRe.MatchString(tag) {
		http.Error(w, "invalid release tag", http.StatusBadRequest)
		return
	}
	if _, ok := allowedReleaseAssets[asset]; !ok {
		http.Error(w, "release asset not allowlisted", http.StatusForbidden)
		return
	}

	p := s.releaseProxy
	select {
	case p.dlSem <- struct{}{}:
		defer func() { <-p.dlSem }()
	default:
		http.Error(w, "too many concurrent release downloads", http.StatusTooManyRequests)
		return
	}

	p.mu.Lock()
	baseURL := strings.TrimRight(p.downloadBaseURL, "/")
	client := p.downloadClient
	p.mu.Unlock()

	targetURL := baseURL + "/" + tag + "/" + asset
	req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, targetURL, nil)
	if err != nil {
		http.Error(w, "invalid upstream URL", http.StatusInternalServerError)
		return
	}
	req.Header.Set("User-Agent", "LANParty-Server-ReleaseProxy")

	resp, err := client.Do(req)
	if err != nil {
		http.Error(w, "upstream asset download failed", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		http.Error(w, "release asset not found", http.StatusNotFound)
		return
	}
	if resp.StatusCode != http.StatusOK {
		http.Error(w, "upstream asset download returned error", http.StatusBadGateway)
		return
	}
	if resp.ContentLength > releaseMaxAssetBytes {
		http.Error(w, "release asset exceeds size cap", http.StatusBadGateway)
		return
	}

	if ct := resp.Header.Get("Content-Type"); ct != "" {
		w.Header().Set("Content-Type", ct)
	} else {
		w.Header().Set("Content-Type", "application/octet-stream")
	}
	if cl := resp.Header.Get("Content-Length"); cl != "" && resp.ContentLength > 0 {
		w.Header().Set("Content-Length", cl)
	}
	w.Header().Set("Content-Disposition", `attachment; filename="`+asset+`"`)
	w.Header().Set("Cache-Control", "public, max-age=3600")
	_, _ = io.Copy(w, io.LimitReader(resp.Body, releaseMaxAssetBytes))
}
