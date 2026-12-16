package server

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestReleaseProxyAuthAllowlistAndCaching(t *testing.T) {
	var metaHits atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/latest":
			metaHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"tag_name":"v0.5.0","html_url":"https://github.com/ljyloi/lanparty/releases/tag/v0.5.0","body":"release notes"}`))
		case "/download/v0.5.0/SHA256SUMS.txt":
			w.Header().Set("Content-Type", "text/plain")
			_, _ = w.Write([]byte("deadbeef  LANParty-Setup-windows-amd64.exe\n"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer upstream.Close()

	srv := New(Config{
		HTTPAddr:    "127.0.0.1:0",
		UDPAddr:     "127.0.0.1:0",
		GroupSecret: "top-secret",
	})
	srv.releaseProxy.latestAPIURL = upstream.URL + "/latest"
	srv.releaseProxy.downloadBaseURL = upstream.URL + "/download"

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 1. Missing GroupSecret -> 401.
	resp, err := http.Get(ts.URL + "/api/release/latest")
	if err != nil {
		t.Fatalf("GET /api/release/latest: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without GroupSecret, got %d", resp.StatusCode)
	}

	// 2. Valid GroupSecret -> 200 and second request hits cache.
	for i := 0; i < 2; i++ {
		req, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/release/latest", nil)
		req.Header.Set(protocol.GroupSecretHeader, "top-secret")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("GET /api/release/latest #%d: %v", i, err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || !strings.Contains(string(b), `"v0.5.0"`) {
			t.Fatalf("unexpected release meta #%d: status=%d body=%s", i, resp.StatusCode, string(b))
		}
	}
	if got := metaHits.Load(); got != 1 {
		t.Fatalf("expected cached metadata (1 upstream hit), got %d", got)
	}

	// 3. Reject non-allowlisted asset and malformed tag.
	for _, tc := range []struct {
		path string
		want int
	}{
		{"/api/release/download/v0.5.0/evil.exe", http.StatusForbidden},
		{"/api/release/download/latest/SHA256SUMS.txt", http.StatusBadRequest},
		{"/api/release/download/v0.5.0/sub/SHA256SUMS.txt", http.StatusBadRequest},
	} {
		req, _ := http.NewRequest(http.MethodGet, ts.URL+tc.path, nil)
		req.Header.Set(protocol.GroupSecretHeader, "top-secret")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("GET %s: %v", tc.path, err)
		}
		resp.Body.Close()
		if resp.StatusCode != tc.want {
			t.Fatalf("GET %s: status=%d, want %d", tc.path, resp.StatusCode, tc.want)
		}
	}

	// 4. Allowlisted asset streams cleanly.
	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/release/download/v0.5.0/SHA256SUMS.txt", nil)
	req.Header.Set(protocol.GroupSecretHeader, "top-secret")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET allowlisted asset: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "deadbeef") {
		t.Fatalf("unexpected allowlisted asset response: status=%d body=%q", resp.StatusCode, string(body))
	}
}
