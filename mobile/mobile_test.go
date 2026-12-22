package mobile

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ljyloi/lanparty/internal/agent/tunnel"
	"github.com/ljyloi/lanparty/internal/server"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

type testCallback struct {
	mu      sync.Mutex
	readyCh chan sessionSnapshot
	stopCh  chan mobileEvent
	events  []mobileEvent
	opened  bool
	closed  bool
}

func newTestCallback() *testCallback {
	return &testCallback{
		readyCh: make(chan sessionSnapshot, 2),
		stopCh:  make(chan mobileEvent, 2),
	}
}

func (c *testCallback) OpenTunnel(_, _ string, _ int32) (int32, error) {
	c.mu.Lock()
	c.opened = true
	c.mu.Unlock()
	return -1, nil
}

func (c *testCallback) CloseTunnel() {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
}

func (c *testCallback) OnEvent(eventJSON string) {
	var evt mobileEvent
	if err := json.Unmarshal([]byte(eventJSON), &evt); err != nil {
		return
	}
	c.mu.Lock()
	c.events = append(c.events, evt)
	c.mu.Unlock()

	if evt.Type == "ready" && evt.Snapshot != nil {
		select {
		case c.readyCh <- *evt.Snapshot:
		default:
		}
	}
	if evt.Type == "stopped" {
		select {
		case c.stopCh <- evt:
		default:
		}
	}
}

func TestParseInviteJSON(t *testing.T) {
	code, err := protocol.EncodeInvite(protocol.InvitePayload{
		ServerURL:   "wss://party.example.com/ws",
		GroupSecret: "secret-1",
		RoomCode:    "HOME-STREAM",
		RoomPass:    "1234",
	})
	if err != nil {
		t.Fatalf("EncodeInvite failed: %v", err)
	}
	raw, err := ParseInviteJSON("lanparty://join/" + code)
	if err != nil {
		t.Fatalf("ParseInviteJSON failed: %v", err)
	}
	var got protocol.InvitePayload
	if err := json.Unmarshal([]byte(raw), &got); err != nil {
		t.Fatalf("unmarshal parsed invite failed: %v", err)
	}
	if got.ServerURL != "wss://party.example.com/ws" || got.RoomCode != "HOME-STREAM" || got.RoomPass != "1234" {
		t.Fatalf("unexpected parsed invite: %+v", got)
	}
}

func TestMobileSessionHostAndGuestWithListRoomsAndPing(t *testing.T) {
	srvCfg := server.DefaultConfig()
	srvCfg.HTTPAddr = "127.0.0.1:0"
	srvCfg.UDPAddr = "127.0.0.1:0"
	srvCfg.UDPAddr2 = "off"
	srvCfg.GroupSecret = "android-test-secret"
	srvCfg.ReconnectGrace = time.Second

	srv := server.New(srvCfg)
	srvCtx, srvCancel := context.WithCancel(context.Background())
	httpAddr, _, srvDone, err := srv.Start(srvCtx)
	if err != nil {
		srvCancel()
		t.Fatalf("srv.Start failed: %v", err)
	}
	defer func() {
		srvCancel()
		<-srvDone
	}()

	wsURL := "ws://" + httpAddr + "/ws"

	hostCB := newTestCallback()
	hostCfg, _ := json.Marshal(sessionConfig{
		ServerURL:   wsURL,
		GroupSecret: "android-test-secret",
		RoomCode:    "MOONLIGHT",
		Role:        "host",
		PlayerName:  "HomePC",
		Game:        "Sunshine",
	})
	hostSess, err := startSessionWithOptions(string(hostCfg), hostCB, tunnel.NewMemoryTUN("host-mem", 1280))
	if err != nil {
		t.Fatalf("start host session failed: %v", err)
	}
	defer func() {
		hostSess.Stop()
		hostSess.WaitStopped()
	}()

	select {
	case snap := <-hostCB.readyCh:
		if snap.VirtualIP != "10.10.0.1" {
			t.Fatalf("host VirtualIP = %q, want 10.10.0.1", snap.VirtualIP)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for host ready")
	}

	roomsJSON, err := ListRoomsJSON(wsURL, "android-test-secret")
	if err != nil {
		t.Fatalf("ListRoomsJSON failed: %v", err)
	}
	if !strings.Contains(roomsJSON, "MOONLIGHT") {
		t.Fatalf("expected MOONLIGHT in rooms JSON, got %s", roomsJSON)
	}

	guestCB := newTestCallback()
	guestCfg, _ := json.Marshal(sessionConfig{
		ServerURL:   wsURL,
		GroupSecret: "android-test-secret",
		RoomCode:    "MOONLIGHT",
		Role:        "guest",
		PlayerName:  "AndroidPad",
	})
	guestSess, err := startSessionWithOptions(string(guestCfg), guestCB, tunnel.NewMemoryTUN("guest-mem", 1280))
	if err != nil {
		t.Fatalf("start guest session failed: %v", err)
	}

	select {
	case snap := <-guestCB.readyCh:
		if snap.VirtualIP != "10.10.0.2" || snap.HostIP != "10.10.0.1" {
			t.Fatalf("unexpected guest ready snapshot: %+v", snap)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for guest ready")
	}

	// Verify in-tunnel ICMP ping works through the mobile session API.
	pingJSON, err := guestSess.PingVirtualIP("10.10.0.1", 2)
	if err != nil {
		t.Fatalf("PingVirtualIP failed: %v", err)
	}
	var pingRes struct {
		Received int `json:"received"`
	}
	if err := json.Unmarshal([]byte(pingJSON), &pingRes); err != nil {
		t.Fatalf("unmarshal ping JSON failed: %v", err)
	}
	if pingRes.Received == 0 {
		t.Fatalf("expected at least 1 ping reply, got %s", pingJSON)
	}

	// Verify end-to-end live stream over WireGuard + InterceptTUN VirtualUDPConn.
	guestStreamCB := newTestStreamCallback()
	guestSess.SetStreamDecoders("av1,hevc,h264", "h264")
	guestSess.SetStreamCallback(guestStreamCB)

	// Wait briefly until both sessions have their stream.Engine attached.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		hostSess.mu.Lock()
		hReady := hostSess.streamEng != nil
		hostSess.mu.Unlock()
		guestSess.mu.Lock()
		gReady := guestSess.streamEng != nil
		guestSess.mu.Unlock()
		if hReady && gReady {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	hostSess.mu.Lock()
	hostStreamEng := hostSess.streamEng
	hostSess.mu.Unlock()
	if hostStreamEng == nil {
		t.Fatal("host stream engine did not initialize")
	}
	if err := hostStreamEng.StartBroadcast(protocol.StreamStartRequest{
		Title:        "Android Stage4 E2E",
		Codec:        protocol.StreamCodecSynthetic,
		SourceID:     "synthetic",
		Width:        1280,
		Height:       720,
		FPS:          30,
		BitrateKbps:  2500,
		AudioEnabled: false,
	}); err != nil {
		t.Fatalf("host StartBroadcast failed: %v", err)
	}

	// Wait for guest to see room_active=true via signaling before calling WatchStream.
	select {
	case <-guestStreamCB.activeCh:
	case <-time.After(4 * time.Second):
		t.Fatalf("timed out waiting for room_active stream announcement; state=%s", guestSess.StreamStateJSON())
	}
	if err := guestSess.WatchStream(); err != nil {
		t.Fatalf("guest WatchStream failed: %v", err)
	}
	select {
	case codec := <-guestStreamCB.frameCh:
		if codec != string(protocol.StreamCodecSynthetic) {
			t.Fatalf("unexpected received frame codec %q", codec)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for live stream video frame over VirtualUDPConn; state=%s", guestSess.StreamStateJSON())
	}
	if err := guestSess.LeaveStream(); err != nil {
		t.Fatalf("guest LeaveStream failed: %v", err)
	}
	_ = hostStreamEng.StopBroadcast("test_done")

	guestSess.Stop()
	guestSess.WaitStopped()

	select {
	case evt := <-guestCB.stopCh:
		if evt.Error != "" {
			t.Fatalf("unexpected stop error: %s", evt.Error)
		}
		if evt.Snapshot == nil || evt.Snapshot.VirtualIP != "" || evt.Snapshot.HostIP != "" || len(evt.Snapshot.Members) != 0 {
			t.Fatalf("expected stopped snapshot to clear stale IP/members, got %+v", evt.Snapshot)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for guest stopped event")
	}
}

type testStreamCallback struct {
	activeCh chan struct{}
	frameCh  chan string
}

func newTestStreamCallback() *testStreamCallback {
	return &testStreamCallback{
		activeCh: make(chan struct{}, 1),
		frameCh:  make(chan string, 8),
	}
}

func (c *testStreamCallback) OnStreamState(stateJSON string) {
	if strings.Contains(stateJSON, `"room_active":true`) {
		select {
		case c.activeCh <- struct{}{}:
		default:
		}
	}
}

func (c *testStreamCallback) OnVideoFrame(codec string, _ bool, _ int64, _ int64, _ []byte) {
	select {
	case c.frameCh <- codec:
	default:
	}
}

func (c *testStreamCallback) OnAudioPCM(_ int32, _ int32, _ int64, _ []byte) {}
