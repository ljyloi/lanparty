package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestIsNewerVersion(t *testing.T) {
	cases := []struct {
		current string
		latest  string
		want    bool
	}{
		{"v0.2.1", "v0.2.2", true},
		{"v0.2.1", "v0.2.10", true},
		{"v0.2.1", "v0.3.0", true},
		{"v0.2.1", "v1.0.0", true},
		{"v0.2.1", "v0.2.1", false},
		{"v0.2.10", "v0.2.2", false},
		{"v0.3.0", "v0.2.9", false},
		{"dev", "v0.2.1", false},
		{"", "v0.2.1", false},
		{"v0.2.1-dirty", "v0.2.2", true},
		{"v0.2.1", "invalid", false},
	}

	for _, tc := range cases {
		if got := isNewerVersion(tc.current, tc.latest); got != tc.want {
			t.Errorf("isNewerVersion(%q, %q) = %v, want %v", tc.current, tc.latest, got, tc.want)
		}
	}
}

func TestCheckUpdateWithMockServer(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(githubReleasePayload{
			TagName:     "v0.3.0",
			HTMLURL:     "https://github.com/ljyloi/lanparty/releases/tag/v0.3.0",
			PublishedAt: "2026-12-11T12:00:00Z",
			Body:        "## Highlights\n- Improved GUI party experience\n",
		})
	}))
	defer srv.Close()

	info, err := checkUpdateWith(context.Background(), srv.URL, "v0.2.1")
	if err != nil {
		t.Fatalf("checkUpdateWith failed: %v", err)
	}
	if !info.HasUpdate || info.LatestVersion != "v0.3.0" {
		t.Fatalf("unexpected update info: %+v", info)
	}
	if info.ReleaseURL != "https://github.com/ljyloi/lanparty/releases/tag/v0.3.0" {
		t.Fatalf("unexpected release url: %q", info.ReleaseURL)
	}
	if info.Summary != "Highlights" {
		t.Fatalf("unexpected summary: %q", info.Summary)
	}

	// Dev build should not trigger HasUpdate banner, but still returns LatestVersion.
	devInfo, err := checkUpdateWith(context.Background(), srv.URL, "dev")
	if err != nil {
		t.Fatalf("checkUpdateWith(dev) failed: %v", err)
	}
	if devInfo.HasUpdate || devInfo.LatestVersion != "v0.3.0" {
		t.Fatalf("unexpected dev update info: %+v", devInfo)
	}
}

func TestCheckUpdateRejectsUntrustedURLAndPrerelease(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(githubReleasePayload{
			TagName:    "v0.4.0-rc1",
			HTMLURL:    "https://evil.example.com/download",
			Prerelease: true,
		})
	}))
	defer srv.Close()

	info, err := checkUpdateWith(context.Background(), srv.URL, "v0.2.1")
	if err != nil {
		t.Fatalf("checkUpdateWith failed: %v", err)
	}
	if info.HasUpdate {
		t.Fatalf("prerelease should not report HasUpdate: %+v", info)
	}
	if info.ReleaseURL != defaultReleasePageURL {
		t.Fatalf("untrusted URL should fall back to %q, got %q", defaultReleasePageURL, info.ReleaseURL)
	}
	if isAllowedExternalURL("https://evil.example.com/x") || isAllowedExternalURL("javascript:alert(1)") {
		t.Fatal("isAllowedExternalURL accepted untrusted URL")
	}
	if !isAllowedExternalURL("https://github.com/ljyloi/lanparty/releases/tag/v0.2.1") {
		t.Fatal("isAllowedExternalURL rejected official release URL")
	}
}

func TestExportDiagnosticsRedactsSecrets(t *testing.T) {
	app := NewApp()
	app.mu.Lock()
	app.status = SessionStatus{
		Running:        true,
		Role:           "host",
		RoomCode:       "8848",
		InviteCode:     "LP1-SUPERSECRETINVITE",
		AssignedIP:     "10.10.0.1",
		HostIP:         "10.10.0.1",
		SignalingState: "connected",
	}
	app.localPeerID = 1
	app.localRole = protocol.RoleHost
	app.roster = []protocol.RoomMember{
		{PeerID: 1, PlayerName: "Alice", Role: protocol.RoleHost, VirtualIP: "10.10.0.1", Online: true, HasIPv6: true, HasIPv4: true, NATType: protocol.NATCone},
	}
	app.lastNetCheck = &NetworkResult{
		Relay:      "45.32.10.20:3478",
		NATType:    string(protocol.NATCone),
		NATLabel:   "Cone NAT",
		IPv4:       MeasurementResult{Reachable: true, RTTms: 152.3, Local: "192.168.1.5:50000", Observed: "112.1.2.3:50000", Result: "可达"},
		IPv6:       MeasurementResult{Reachable: false, Local: "240e:3b0::1", Result: "中继无 IPv6，本机已检测到公网 IPv6"},
		Preference: "IPv4 Cone NAT 可达",
	}
	app.lastNetCheckAt = time.Now()
	app.mu.Unlock()

	report := app.ExportDiagnostics(
		"wss://user:mysecretpass@party.example.com:8443/ws?token=leakme",
		[]string{"12:00:01 [SYS] 房间已启动"},
	)

	for _, want := range []string{
		"LANParty 诊断报告",
		"wss://party.example.com:8443/ws",
		"#8848",
		"45.32.10.20:3478",
		"240e:3b0::1",
		"Alice",
		"12:00:01 [SYS] 房间已启动",
	} {
		if !strings.Contains(report, want) {
			t.Errorf("diagnostics report missing %q:\n%s", want, report)
		}
	}
	for _, secret := range []string{"mysecretpass", "leakme", "LP1-SUPERSECRETINVITE"} {
		if strings.Contains(report, secret) {
			t.Errorf("diagnostics report leaked secret %q:\n%s", secret, report)
		}
	}
}

func TestBeforeCloseGuard(t *testing.T) {
	app := NewApp()
	if app.beforeClose(nil) {
		t.Fatal("idle app should allow immediate close")
	}

	app.mu.Lock()
	app.status.Running = true
	app.status.RoomCode = "8848"
	app.status.Role = "host"
	app.mu.Unlock()

	if !app.beforeClose(nil) {
		t.Fatal("active session should prevent accidental close")
	}

	app.ForceQuit()
	if app.beforeClose(nil) {
		t.Fatal("ForceQuit should allow closing immediately")
	}
}
