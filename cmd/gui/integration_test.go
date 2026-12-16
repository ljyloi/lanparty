package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestLocalConfigRoundTripAndShareLinks(t *testing.T) {
	tmp := t.TempDir()
	app := NewApp()
	app.configDirOverride = tmp

	want := LocalConfig{
		ServerURL:   "wss://party.example.com:8443/ws",
		RelayAddr:   "party.example.com:3478",
		GroupSecret: "super-secret-group-key",
		PlayerName:  "Alice",
	}
	if err := app.SaveLocalConfig(want); err != nil {
		t.Fatalf("SaveLocalConfig: %v", err)
	}

	// Reload into a fresh App pointing to the same config directory.
	app2 := NewApp()
	app2.configDirOverride = tmp
	app2.loadLocalConfigFromDisk()
	if got := app2.GetLocalConfig(); got != want {
		t.Fatalf("reloaded LocalConfig mismatch:\ngot:  %+v\nwant: %+v", got, want)
	}

	// Verify shareable node config links round-trip.
	links, err := app.BuildNodeShareCode("日本节点", want.ServerURL, want.GroupSecret, want.RelayAddr)
	if err != nil {
		t.Fatalf("BuildNodeShareCode: %v", err)
	}
	if !strings.HasPrefix(links.Code, protocol.NodeConfigPrefix) {
		t.Fatalf("expected LPN1 prefix, got %q", links.Code)
	}
	if !strings.HasPrefix(links.DeepLink, "lanparty://setup/") {
		t.Fatalf("unexpected deep link: %q", links.DeepLink)
	}
	if !strings.Contains(links.WebLink, "#setup=") {
		t.Fatalf("unexpected web link: %q", links.WebLink)
	}
	parsed, err := app.ParseNodeShareCode(links.WebLink)
	if err != nil {
		t.Fatalf("ParseNodeShareCode(web_link): %v", err)
	}
	if parsed.ServerURL != want.ServerURL || parsed.GroupSecret != want.GroupSecret || parsed.Name != "日本节点" {
		t.Fatalf("parsed node config mismatch: %+v", parsed)
	}

	// Ensure diagnostics export redacts LPN1 share codes so GroupSecret never leaks.
	diag := app.ExportDiagnostics(want.ServerURL, []string{"imported " + links.Code})
	if strings.Contains(diag, links.Code) || strings.Contains(diag, want.GroupSecret) {
		t.Fatalf("ExportDiagnostics leaked LPN1 node token:\n%s", diag)
	}
	if !strings.Contains(diag, "LPN1-[REDACTED]") {
		t.Fatalf("expected LPN1-[REDACTED] in diagnostics:\n%s", diag)
	}
}

func TestParseDeepLinkAndInitialLaunchArgs(t *testing.T) {
	invCode, err := protocol.EncodeInvite(protocol.InvitePayload{
		ServerURL:   "wss://party.example.com/ws",
		GroupSecret: "k1",
		RoomCode:    "8848",
		RoomPass:    "pass123",
		Game:        "Minecraft",
		GamePort:    25565,
	})
	if err != nil {
		t.Fatalf("EncodeInvite: %v", err)
	}
	nodeCode, err := protocol.EncodeNodeConfig(protocol.NodeConfigPayload{
		Name:        "HomeVPS",
		ServerURL:   "wss://party.example.com/ws",
		GroupSecret: "k2",
	})
	if err != nil {
		t.Fatalf("EncodeNodeConfig: %v", err)
	}

	actJoin, err := ParseDeepLink("lanparty://join/" + invCode)
	if err != nil || actJoin.Action != "join" || actJoin.RoomCode != "8848" || actJoin.GamePort != 25565 || actJoin.Invite == nil {
		t.Fatalf("unexpected join deep link parse: %+v err=%v", actJoin, err)
	}

	actJoinRoom, err := ParseDeepLink("lanparty://join?room=1234&pass=xyz")
	if err != nil || actJoinRoom.Action != "join" || actJoinRoom.RoomCode != "1234" || actJoinRoom.RoomPass != "xyz" {
		t.Fatalf("unexpected room join deep link parse: %+v err=%v", actJoinRoom, err)
	}

	actSetup, err := ParseDeepLink("https://ljyloi.github.io/lanparty/go.html#setup=" + nodeCode)
	if err != nil || actSetup.Action != "setup" || actSetup.NodeConfig == nil || actSetup.NodeConfig.Name != "HomeVPS" {
		t.Fatalf("unexpected setup deep link parse: %+v err=%v", actSetup, err)
	}

	actHost, err := ParseDeepLink("lanparty://host?game=Minecraft&port=25565&title=Survival&room=9999&auto=1")
	if err != nil || actHost.Action != "host" || actHost.Game != "Minecraft" || actHost.GamePort != 25565 || actHost.RoomCode != "9999" || !actHost.AutoStart {
		t.Fatalf("unexpected host deep link parse: %+v err=%v", actHost, err)
	}

	app := NewApp()
	if !app.setInitialLaunchArgs([]string{"lanparty://launch?minimized=1"}) {
		t.Fatalf("expected minimized=1 launch URI to return startMinimized=true")
	}
	if pending := app.GetPendingDeepLink(); pending == nil || pending.Action != "launch" || !pending.Minimized {
		t.Fatalf("expected pending launch deep link, got %+v", pending)
	}
	if pending2 := app.GetPendingDeepLink(); pending2 != nil {
		t.Fatalf("expected GetPendingDeepLink to clear once consumed, got %+v", pending2)
	}

	// Regression check: deep link arriving after startup sets ctx but BEFORE frontend calls GetPendingDeepLink
	// must be queued in pendingDeepLink instead of emitted into an unsubscribed WebView.
	coldApp := NewApp()
	coldApp.mu.Lock()
	coldApp.ctx = context.Background()
	coldApp.mu.Unlock()
	if emitNow := coldApp.queueDeepLinkIfNotReady(DeepLinkAction{Action: "join", RoomCode: "5555"}); emitNow {
		t.Fatal("expected emitNow=false before frontend calls GetPendingDeepLink")
	}
	if got := coldApp.GetPendingDeepLink(); got == nil || got.Action != "join" || got.RoomCode != "5555" {
		t.Fatalf("expected pre-ready deep link to be queued, got %+v", got)
	}
	if emitNow := coldApp.queueDeepLinkIfNotReady(DeepLinkAction{Action: "join", RoomCode: "6666"}); !emitNow {
		t.Fatal("expected emitNow=true after frontend marked ready via GetPendingDeepLink")
	}

	for _, bad := range []string{
		"",
		"http://evil.example/join",
		"lanparty://unknown",
		"lanparty://join",
		"lanparty://host?port=99999",
	} {
		if _, err := ParseDeepLink(bad); err == nil {
			t.Fatalf("expected ParseDeepLink(%q) to fail", bad)
		}
	}
}

func TestLocalAPISecurityAndEndpoints(t *testing.T) {
	tmp := t.TempDir()
	app := NewApp()
	app.configDirOverride = tmp
	app.ipcDirOverride = tmp

	srv, err := app.startLocalAPI()
	if err != nil {
		t.Fatalf("startLocalAPI: %v", err)
	}

	ipcPath := filepath.Join(tmp, "ipc.json")
	rawIPC, err := os.ReadFile(ipcPath)
	if err != nil {
		t.Fatalf("expected ipc.json to exist: %v", err)
	}
	var ipc LocalIPCInfo
	if err := json.Unmarshal(rawIPC, &ipc); err != nil {
		t.Fatalf("parse ipc.json: %v", err)
	}
	if ipc.Port <= 0 || ipc.Token == "" || ipc.Protocol != localAPIProtocolVersion {
		t.Fatalf("unexpected ipc.json contents: %+v", ipc)
	}

	client := &http.Client{Timeout: 3 * time.Second}
	doReq := func(method, path string, body any, headers map[string]string, customHost string) *http.Response {
		t.Helper()
		var rdr io.Reader
		if body != nil {
			b, _ := json.Marshal(body)
			rdr = bytes.NewReader(b)
		}
		req, err := http.NewRequest(method, ipc.BaseURL+path, rdr)
		if err != nil {
			t.Fatalf("NewRequest: %v", err)
		}
		if customHost != "" {
			req.Host = customHost
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("client.Do(%s %s): %v", method, path, err)
		}
		return resp
	}

	authHdr := map[string]string{"Authorization": "Bearer " + ipc.Token}

	// 1. Missing or invalid Bearer token -> 401.
	resp := doReq(http.MethodGet, "/v1/status", nil, nil, "")
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", resp.StatusCode)
	}
	resp = doReq(http.MethodGet, "/v1/status", nil, map[string]string{"Authorization": "Bearer wrong"}, "")
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 with wrong token, got %d", resp.StatusCode)
	}

	// 2. Browser Origin header -> 403 CSRF block.
	resp = doReq(http.MethodGet, "/v1/status", nil, map[string]string{
		"Authorization": "Bearer " + ipc.Token,
		"Origin":        "https://evil.example",
	}, "")
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 when Origin header present, got %d", resp.StatusCode)
	}

	// 3. DNS rebinding Host header -> 403.
	resp = doReq(http.MethodGet, "/v1/status", nil, authHdr, "evil.example:12345")
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 on non-loopback Host header, got %d", resp.StatusCode)
	}

	// 4. Host room before ServerURL configured -> 412 Precondition Failed.
	resp = doReq(http.MethodPost, "/v1/room/host", map[string]any{"game": "Minecraft", "game_port": 25565}, authHdr, "")
	resp.Body.Close()
	if resp.StatusCode != http.StatusPreconditionFailed {
		t.Fatalf("expected 412 when unconfigured, got %d", resp.StatusCode)
	}

	// 5. Save config with secret; GET /v1/status must report configured=true and NEVER leak group_secret.
	if err := app.SaveLocalConfig(LocalConfig{
		ServerURL:   "wss://party.example.com:8443/ws",
		GroupSecret: "do-not-expose-me",
		PlayerName:  "Steve",
	}); err != nil {
		t.Fatalf("SaveLocalConfig: %v", err)
	}
	resp = doReq(http.MethodGet, "/v1/status", nil, authHdr, "")
	bodyBytes, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /v1/status, got %d (%s)", resp.StatusCode, string(bodyBytes))
	}
	if strings.Contains(string(bodyBytes), "do-not-expose-me") {
		t.Fatalf("/v1/status leaked group_secret: %s", string(bodyBytes))
	}
	var st LocalAPIStatus
	if err := json.Unmarshal(bodyBytes, &st); err != nil {
		t.Fatalf("unmarshal status: %v", err)
	}
	if !st.Configured || st.PlayerName != "Steve" || st.Running {
		t.Fatalf("unexpected /v1/status payload: %+v", st)
	}

	// 6. Conflict (409) when a room is already marked running; idempotent leave (200) when idle.
	app.mu.Lock()
	app.status.Running = true
	app.status.RoomCode = "7777"
	app.mu.Unlock()
	resp = doReq(http.MethodPost, "/v1/room/host", map[string]any{"game": "Minecraft"}, authHdr, "")
	resp.Body.Close()
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 when room already running, got %d", resp.StatusCode)
	}
	app.mu.Lock()
	app.status.Running = false
	app.status.RoomCode = ""
	app.mu.Unlock()

	resp = doReq(http.MethodPost, "/v1/room/leave", nil, authHdr, "")
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on idempotent /v1/room/leave, got %d", resp.StatusCode)
	}

	// 7. SSE /v1/events streams initial status and pushes live updates.
	sseCtx, cancelSSE := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancelSSE()
	sseReq, _ := http.NewRequestWithContext(sseCtx, http.MethodGet, ipc.BaseURL+"/v1/events", nil)
	sseReq.Header.Set("Authorization", "Bearer "+ipc.Token)
	sseResp, err := client.Do(sseReq)
	if err != nil {
		t.Fatalf("GET /v1/events: %v", err)
	}
	if sseResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /v1/events, got %d", sseResp.StatusCode)
	}
	sc := bufio.NewScanner(sseResp.Body)
	var firstData string
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, "data: ") {
			firstData = strings.TrimPrefix(line, "data: ")
			break
		}
	}
	if !strings.Contains(firstData, `"player_name":"Steve"`) {
		t.Fatalf("expected initial SSE snapshot with Steve, got %q", firstData)
	}

	// Trigger a live update and verify SSE receives it.
	go func() {
		time.Sleep(50 * time.Millisecond)
		_ = app.SaveLocalConfig(LocalConfig{
			ServerURL:  "wss://party.example.com:8443/ws",
			PlayerName: "Alex",
		})
	}()
	var secondData string
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, "data: ") {
			secondData = strings.TrimPrefix(line, "data: ")
			break
		}
	}
	sseResp.Body.Close()
	if !strings.Contains(secondData, `"player_name":"Alex"`) {
		t.Fatalf("expected live SSE update with Alex, got %q", secondData)
	}

	// 8. Closing local API removes ipc.json cleanly.
	srv.close()
	if _, err := os.Stat(ipcPath); !os.IsNotExist(err) {
		t.Fatalf("expected ipc.json to be removed after close, stat err=%v", err)
	}
}
