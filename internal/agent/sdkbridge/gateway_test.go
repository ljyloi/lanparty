package sdkbridge

import (
	"bytes"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestGatewaySecurityGuardsAndDiscoveryFile(t *testing.T) {
	cfgDir := t.TempDir()
	gw, err := NewGateway(Config{
		ConfigDir:         cfgDir,
		RequireAppConsent: false,
		StatusProvider: func() RoomStatusSnapshot {
			return RoomStatusSnapshot{
				Connected:  true,
				RoomCode:   "party-42",
				Role:       protocol.RoleHost,
				PeerID:     101,
				PlayerName: "Alice",
				VirtualIP:  "10.10.0.1",
				Game:       "Minecraft",
			}
		},
	})
	if err != nil {
		t.Fatalf("NewGateway: %v", err)
	}
	defer gw.Close()

	info, err := gw.Start()
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	if !strings.HasPrefix(info.HTTPBase, "http://127.0.0.1:") {
		t.Fatalf("expected loopback HTTPBase, got %q", info.HTTPBase)
	}

	discPath := filepath.Join(cfgDir, DiscoveryFileName)
	st, err := os.Stat(discPath)
	if err != nil {
		t.Fatalf("discovery file missing: %v", err)
	}
	if runtime.GOOS != "windows" && st.Mode().Perm() != 0o600 {
		t.Fatalf("discovery file mode = %o, want 0600", st.Mode().Perm())
	}

	client := &http.Client{Timeout: 3 * time.Second}

	// 1. Missing Bearer token -> 401
	req, _ := http.NewRequest(http.MethodGet, info.HTTPBase+"/status", nil)
	req.Header.Set("X-LP-App-ID", "mc-bridge")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("req missing auth: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("missing auth status = %d, want 401", resp.StatusCode)
	}

	// 2. Token in URL query -> 400
	req, _ = http.NewRequest(http.MethodGet, info.HTTPBase+"/status?token="+info.Token, nil)
	req.Header.Set("Authorization", "Bearer "+info.Token)
	req.Header.Set("X-LP-App-ID", "mc-bridge")
	resp, err = client.Do(req)
	if err != nil {
		t.Fatalf("req query token: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("query token status = %d, want 400", resp.StatusCode)
	}

	// 3. Browser Origin header (CSRF) -> 403
	req, _ = http.NewRequest(http.MethodGet, info.HTTPBase+"/status", nil)
	req.Header.Set("Origin", "https://evil.example")
	req.Header.Set("Authorization", "Bearer "+info.Token)
	req.Header.Set("X-LP-App-ID", "mc-bridge")
	resp, err = client.Do(req)
	if err != nil {
		t.Fatalf("req origin: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("Origin header status = %d, want 403", resp.StatusCode)
	}

	// 4. DNS Rebinding Host header mismatch -> 403
	req, _ = http.NewRequest(http.MethodGet, info.HTTPBase+"/status", nil)
	req.Host = "rebind.attacker.example:1234"
	req.Header.Set("Authorization", "Bearer "+info.Token)
	req.Header.Set("X-LP-App-ID", "mc-bridge")
	resp, err = client.Do(req)
	if err != nil {
		t.Fatalf("req host mismatch: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("Host mismatch status = %d, want 403", resp.StatusCode)
	}

	// 5. Valid authenticated GET /sdk/v1/status -> 200
	req, _ = http.NewRequest(http.MethodGet, info.HTTPBase+"/status", nil)
	req.Header.Set("Authorization", "Bearer "+info.Token)
	req.Header.Set("X-LP-App-ID", "mc-bridge")
	req.Header.Set("X-LP-App-Name", "Minecraft Bridge")
	resp, err = client.Do(req)
	if err != nil {
		t.Fatalf("valid status req: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("valid status = %d, want 200", resp.StatusCode)
	}
	var snap RoomStatusSnapshot
	if err := json.NewDecoder(resp.Body).Decode(&snap); err != nil {
		t.Fatalf("decode status: %v", err)
	}
	if snap.VirtualIP != "10.10.0.1" || snap.RoomCode != "party-42" {
		t.Fatalf("unexpected snapshot: %+v", snap)
	}

	// Close removes sdk-discovery.json cleanly.
	_ = gw.Close()
	if _, err := os.Stat(discPath); !os.IsNotExist(err) {
		t.Fatalf("expected discovery file removed on Close, stat err=%v", err)
	}
}

func TestGatewayInteractiveConsentAndRevocation(t *testing.T) {
	cfgDir := t.TempDir()
	consentCh := make(chan AppConsentRequest, 2)

	gw, err := NewGateway(Config{
		ConfigDir:         cfgDir,
		RequireAppConsent: true,
		ConsentTimeout:    3 * time.Second,
		StatusProvider: func() RoomStatusSnapshot {
			return RoomStatusSnapshot{Connected: true, RoomCode: "room-1", VirtualIP: "10.10.0.1"}
		},
		OnConsentRequest: func(req AppConsentRequest) {
			consentCh <- req
		},
	})
	if err != nil {
		t.Fatalf("NewGateway: %v", err)
	}
	defer gw.Close()

	info, err := gw.Start()
	if err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Approve the pending consent asynchronously once requested.
	go func() {
		req := <-consentCh
		if req.AppID != "factorio-mod" {
			return
		}
		_ = gw.ResolveAppConsent(req.AppID, AppStatusAllowed)
	}()

	// Dial local WS as "factorio-mod".
	hdr := http.Header{}
	hdr.Set("Authorization", "Bearer "+info.Token)
	hdr.Set("X-LP-App-ID", "factorio-mod")
	hdr.Set("X-LP-App-Name", "Factorio AutoJoin")
	wsConn, resp, err := websocket.DefaultDialer.Dial(info.WSURL+"?topics=game.server.*", hdr)
	if err != nil {
		status := 0
		if resp != nil {
			status = resp.StatusCode
		}
		t.Fatalf("WS dial after consent failed (status=%d): %v", status, err)
	}
	defer wsConn.Close()

	// Deliver a matching event -> WS client receives it.
	gw.DeliverEvent(protocol.EventMessage{
		EventID:   "evt_1",
		Topic:     "game.server.started",
		Scope:     protocol.EventScopeRoom,
		RoomCode:  "room-1",
		RetainKey: "factorio-1",
		Payload:   json.RawMessage(`{"port":34197}`),
	})

	_ = wsConn.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, raw, err := wsConn.ReadMessage()
	if err != nil {
		t.Fatalf("read delivered event: %v", err)
	}
	var env protocol.Envelope
	if err := json.Unmarshal(raw, &env); err != nil || env.Type != protocol.MsgEventDeliver {
		t.Fatalf("expected event_deliver envelope, got %s (err=%v)", string(raw), err)
	}

	// Revoking app immediately drops the active WS connection.
	gw.RevokeApp("factorio-mod")
	_ = wsConn.SetReadDeadline(time.Now().Add(1 * time.Second))
	if _, _, err := wsConn.ReadMessage(); err == nil {
		t.Fatalf("expected WS closed after RevokeApp")
	}
}

func TestGatewayPublishVirtualIPExpansionAndSystemBlock(t *testing.T) {
	var (
		mu       sync.Mutex
		sentType protocol.MessageType
		sentReq  protocol.EventPublishRequest
	)

	gw, err := NewGateway(Config{
		ConfigDir:         t.TempDir(),
		RequireAppConsent: false,
		StatusProvider: func() RoomStatusSnapshot {
			return RoomStatusSnapshot{Connected: true, RoomCode: "mc-room", VirtualIP: "10.10.0.1"}
		},
	})
	if err != nil {
		t.Fatalf("NewGateway: %v", err)
	}
	defer gw.Close()
	gw.SetSignalingSender(func(msgType protocol.MessageType, payload any) error {
		mu.Lock()
		defer mu.Unlock()
		if msgType == protocol.MsgEventPublish {
			sentType = msgType
			sentReq = payload.(protocol.EventPublishRequest)
		}
		return nil
	})
	info, err := gw.Start()
	if err != nil {
		t.Fatalf("Start: %v", err)
	}

	client := &http.Client{Timeout: 3 * time.Second}

	// 1. Publishing system.* must be rejected (400).
	sysBody := `{"topic":"system.room.closed","payload":{"fake":true}}`
	req, _ := http.NewRequest(http.MethodPost, info.HTTPBase+"/events", bytes.NewBufferString(sysBody))
	req.Header.Set("Authorization", "Bearer "+info.Token)
	req.Header.Set("X-LP-App-ID", "mc-mod")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("system publish req: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("system.* publish status = %d, want 400", resp.StatusCode)
	}

	// 2. Publishing game.server.started expands "$self.virtual_ip" -> "10.10.0.1".
	body := `{"topic":"game.server.started","retain_key":"main","payload":{"connect_host":"$self.virtual_ip","join_uri":"minecraft://$self.virtual_ip:25565","port":25565}}`
	req, _ = http.NewRequest(http.MethodPost, info.HTTPBase+"/events", bytes.NewBufferString(body))
	req.Header.Set("Authorization", "Bearer "+info.Token)
	req.Header.Set("X-LP-App-ID", "mc-mod")
	req.Header.Set("X-LP-App-Name", "Minecraft Mod")
	resp, err = client.Do(req)
	if err != nil {
		t.Fatalf("game publish req: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("game publish status = %d, want 200", resp.StatusCode)
	}

	mu.Lock()
	defer mu.Unlock()
	if sentType != protocol.MsgEventPublish || sentReq.AppID != "mc-mod" {
		t.Fatalf("unexpected forwarded publish: type=%s req=%+v", sentType, sentReq)
	}
	if !strings.Contains(string(sentReq.Payload), `"connect_host":"10.10.0.1"`) ||
		!strings.Contains(string(sentReq.Payload), `"join_uri":"minecraft://10.10.0.1:25565"`) {
		t.Fatalf("expected $self.virtual_ip expanded, got %s", string(sentReq.Payload))
	}
}
