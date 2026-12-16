package main

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestParseSHA256SumsAndAssetSelection(t *testing.T) {
	validHex := strings.Repeat("a1", 32)
	validHex2 := strings.Repeat("b2", 32)
	content := validHex + "  LANParty-Setup-windows-amd64.exe\n" +
		validHex2 + " *dist/lanparty-gui-linux-amd64.tar.gz\n" +
		"not-valid-hex  broken.bin\n"

	got, ok := parseSHA256Sums(content, "LANParty-Setup-windows-amd64.exe")
	if !ok || got != validHex {
		t.Fatalf("parseSHA256Sums windows exe: ok=%v got=%q want=%q", ok, got, validHex)
	}
	got2, ok2 := parseSHA256Sums(content, "lanparty-gui-linux-amd64.tar.gz")
	if !ok2 || got2 != validHex2 {
		t.Fatalf("parseSHA256Sums linux tgz: ok=%v got=%q want=%q", ok2, got2, validHex2)
	}
	if _, ok := parseSHA256Sums(content, "broken.bin"); ok {
		t.Fatal("expected malformed hex entry to be rejected")
	}
	if _, ok := parseSHA256Sums(content, "missing.zip"); ok {
		t.Fatal("expected missing asset to return ok=false")
	}

	if a, ok := preferredUpdateAsset("windows", "amd64", true); !ok || a != "LANParty-Setup-windows-amd64.exe" {
		t.Fatalf("windows installed asset mismatch: %q %v", a, ok)
	}
	if a, ok := preferredUpdateAsset("windows", "amd64", false); !ok || a != "lanparty-gui-windows-amd64.zip" {
		t.Fatalf("windows portable asset mismatch: %q %v", a, ok)
	}
	if a, ok := preferredUpdateAsset("linux", "amd64", false); !ok || a != "lanparty-gui-linux-amd64.tar.gz" {
		t.Fatalf("linux asset mismatch: %q %v", a, ok)
	}
	if a, ok := preferredUpdateAsset("darwin", "arm64", false); !ok || a != "lanparty-gui-darwin-arm64.zip" {
		t.Fatalf("darwin arm64 asset mismatch: %q %v", a, ok)
	}
	if a, ok := preferredUpdateAsset("darwin", "amd64", false); !ok || a != "lanparty-gui-darwin-amd64.zip" {
		t.Fatalf("darwin amd64 asset mismatch: %q %v", a, ok)
	}

	if got := deriveServerHTTPBase("wss://party.example.com:8443/ws"); got != "https://party.example.com:8443" {
		t.Fatalf("deriveServerHTTPBase wss mismatch: %q", got)
	}
	if got := deriveServerHTTPBase("ws://127.0.0.1:8080/ws?foo=1"); got != "http://127.0.0.1:8080" {
		t.Fatalf("deriveServerHTTPBase ws mismatch: %q", got)
	}
}

func TestCheckUpdateFallsBackToVPSMirror(t *testing.T) {
	brokenGH := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "blocked", http.StatusBadGateway)
	}))
	defer brokenGH.Close()

	var sawSecret string
	vpsMirror := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/release/latest" {
			http.NotFound(w, r)
			return
		}
		sawSecret = r.Header.Get(protocol.GroupSecretHeader)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"tag_name": "v9.9.9",
			"html_url": "https://github.com/ljyloi/lanparty/releases/tag/v9.9.9",
			"body": "## Updates\n- Mirror works",
			"assets": [{"name":"lanparty-gui-linux-amd64.tar.gz","size":123456}]
		}`))
	}))
	defer vpsMirror.Close()

	origAPI := latestReleaseAPIURL
	latestReleaseAPIURL = brokenGH.URL
	defer func() { latestReleaseAPIURL = origAPI }()

	app := NewApp()
	app.configDirOverride = t.TempDir()
	wsURL := "ws" + strings.TrimPrefix(vpsMirror.URL, "http") + "/ws"
	if err := app.SaveLocalConfig(LocalConfig{
		ServerURL:   wsURL,
		GroupSecret: "mirror-secret-42",
	}); err != nil {
		t.Fatalf("SaveLocalConfig: %v", err)
	}

	info, err := app.CheckUpdate()
	if err != nil {
		t.Fatalf("CheckUpdate fallback failed: %v", err)
	}
	if info.Source != "vps_mirror" || !info.MirrorReady || info.LatestVersion != "v9.9.9" {
		t.Fatalf("unexpected fallback UpdateInfo: %+v", info)
	}
	if sawSecret != "mirror-secret-42" {
		t.Fatalf("expected VPS mirror to receive GroupSecret header, got %q", sawSecret)
	}

	// Verify preferMirror=true hits VPS mirror immediately without stalling on GitHub.
	infoPrefer, err := app.checkUpdate(true)
	if err != nil || infoPrefer.Source != "vps_mirror" || infoPrefer.LatestVersion != "v9.9.9" {
		t.Fatalf("checkUpdate(true) failed: info=%+v err=%v", infoPrefer, err)
	}
}

func TestDownloadAssetProgressAndArchiveExtraction(t *testing.T) {
	// Build a valid tar.gz containing "lanparty-gui" and a valid zip containing "lanparty-gui.exe".
	wantBin := []byte("#!/bin/sh\necho updated-lanparty\n")

	var tgzBuf bytes.Buffer
	gzw := gzip.NewWriter(&tgzBuf)
	tw := tar.NewWriter(gzw)
	if err := tw.WriteHeader(&tar.Header{Name: "lanparty-gui", Mode: 0o755, Size: int64(len(wantBin))}); err != nil {
		t.Fatalf("tar header: %v", err)
	}
	if _, err := tw.Write(wantBin); err != nil {
		t.Fatalf("tar write: %v", err)
	}
	_ = tw.Close()
	_ = gzw.Close()
	tgzBytes := tgzBuf.Bytes()
	tgzSum := sha256.Sum256(tgzBytes)
	wantHex := hex.EncodeToString(tgzSum[:])

	var zipBuf bytes.Buffer
	zw := zip.NewWriter(&zipBuf)
	zf, err := zw.Create("lanparty-gui.exe")
	if err != nil {
		t.Fatalf("zip create: %v", err)
	}
	if _, err := zf.Write(wantBin); err != nil {
		t.Fatalf("zip write: %v", err)
	}
	_ = zw.Close()

	// Serve failing primary + working secondary mirror to test automatic failover.
	failSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "timeout", http.StatusServiceUnavailable)
	}))
	defer failSrv.Close()

	okSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v0.5.0/lanparty-gui-linux-amd64.tar.gz":
			_, _ = w.Write(tgzBytes)
		case "/v0.5.0/SHA256SUMS.txt":
			_, _ = w.Write([]byte(wantHex + "  lanparty-gui-linux-amd64.tar.gz\n"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer okSrv.Close()

	sources := []updateSource{
		{name: "github", baseURL: failSrv.URL + "/v0.5.0"},
		{name: "vps_mirror", baseURL: okSrv.URL + "/v0.5.0"},
	}

	tmp := t.TempDir()
	dstTgz := filepath.Join(tmp, "lanparty-gui-linux-amd64.tar.gz")
	var progressCalled bool
	gotHex, usedSrc, err := downloadAssetWithProgress(context.Background(), sources, "lanparty-gui-linux-amd64.tar.gz", dstTgz, func(done, total int64, src string) {
		progressCalled = true
	})
	if err != nil {
		t.Fatalf("downloadAssetWithProgress: %v", err)
	}
	if usedSrc != "vps_mirror" || gotHex != wantHex || !progressCalled {
		t.Fatalf("unexpected download result: src=%q sha=%q want=%q progress=%v", usedSrc, gotHex, wantHex, progressCalled)
	}

	// Verify tar.gz single-file extraction.
	extractedBin := filepath.Join(tmp, "lanparty-gui")
	if err := extractSingleFileFromTarGz(dstTgz, "lanparty-gui", extractedBin, 0o755); err != nil {
		t.Fatalf("extractSingleFileFromTarGz: %v", err)
	}
	gotBin, err := os.ReadFile(extractedBin)
	if err != nil || !bytes.Equal(gotBin, wantBin) {
		t.Fatalf("extracted tar.gz binary mismatch: err=%v got=%q", err, string(gotBin))
	}

	// Verify zip single-file extraction.
	zipPath := filepath.Join(tmp, "lanparty-gui-windows-amd64.zip")
	if err := os.WriteFile(zipPath, zipBuf.Bytes(), 0o600); err != nil {
		t.Fatalf("write zip: %v", err)
	}
	extractedExe := filepath.Join(tmp, "lanparty-gui.exe")
	if err := extractSingleFileFromZip(zipPath, "lanparty-gui.exe", extractedExe, 0o755); err != nil {
		t.Fatalf("extractSingleFileFromZip: %v", err)
	}
	gotExe, err := os.ReadFile(extractedExe)
	if err != nil || !bytes.Equal(gotExe, wantBin) {
		t.Fatalf("extracted zip binary mismatch: err=%v got=%q", err, string(gotExe))
	}
}
