package main

import (
	"encoding/binary"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/ljyloi/lanparty/internal/agent/stream"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestStreamMediaBridgeAuthAndBinaryFrameDelivery(t *testing.T) {
	b := newStreamMediaBridge()
	defer b.close()

	info, err := b.ensureStarted()
	if err != nil {
		t.Fatalf("ensureStarted: %v", err)
	}
	if !strings.HasPrefix(info.URL, "ws://127.0.0.1:") {
		t.Fatalf("expected loopback ws URL, got %q", info.URL)
	}

	// Unauthenticated connection must be rejected with 401.
	badURL := strings.Split(info.URL, "?")[0] + "?token=wrong-token"
	_, resp, err := websocket.DefaultDialer.Dial(badURL, nil)
	if err == nil {
		t.Fatalf("expected unauthorized dial to fail")
	}
	if resp == nil || resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 Unauthorized, got resp=%v err=%v", resp, err)
	}

	// Authenticated client receives pushed binary frame with exact 10B header + payload.
	conn, _, err := websocket.DefaultDialer.Dial(info.URL, nil)
	if err != nil {
		t.Fatalf("authorized dial failed: %v", err)
	}
	defer conn.Close()

	// Wait briefly for server handler registration before pushing frame.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		b.mu.Lock()
		n := len(b.clients)
		b.mu.Unlock()
		if n == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	payload := []byte("synthetic-frame-bytes")
	b.pushFrame(stream.DecodedFrame{
		StreamID:    "s1",
		FrameID:     99,
		Codec:       protocol.StreamCodecH264,
		IsKeyframe:  true,
		TimestampUs: 54321,
		Payload:     payload,
	})

	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	msgType, raw, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("ReadMessage: %v", err)
	}
	if msgType != websocket.BinaryMessage {
		t.Fatalf("expected BinaryMessage, got %d", msgType)
	}
	if len(raw) != 10+len(payload) {
		t.Fatalf("expected %d bytes, got %d", 10+len(payload), len(raw))
	}
	if raw[0] != protocol.StreamCodecID(protocol.StreamCodecH264) || raw[1] != 1 {
		t.Fatalf("unexpected codec/flags bytes: %d/%d", raw[0], raw[1])
	}
	if gotID := binary.BigEndian.Uint32(raw[2:6]); gotID != 99 {
		t.Fatalf("expected frameID 99, got %d", gotID)
	}
	if gotTS := binary.BigEndian.Uint32(raw[6:10]); gotTS != 54321 {
		t.Fatalf("expected ts 54321, got %d", gotTS)
	}
	if string(raw[10:]) != string(payload) {
		t.Fatalf("payload mismatch: %q", string(raw[10:]))
	}
}

func TestStreamBridgeOriginValidationClientCapAndDecoderCache(t *testing.T) {
	// Strict origin checks: reject spoofing prefixes like http://localhost.evil.com.
	if isAllowedStreamBridgeOrigin("http://localhost.evil.com") {
		t.Fatalf("expected http://localhost.evil.com to be rejected")
	}
	if isAllowedStreamBridgeOrigin("https://127.0.0.1.attacker.test") {
		t.Fatalf("expected https://127.0.0.1.attacker.test to be rejected")
	}
	if !isAllowedStreamBridgeOrigin("http://localhost:34115") || !isAllowedStreamBridgeOrigin("wails://wails") {
		t.Fatalf("expected valid local/wails origins to be allowed")
	}

	// Pre-room SetStreamDecoders must be cached on App before streamEng exists.
	app := NewApp()
	app.SetStreamDecoders([]string{"av1", "hevc"}, []string{"h264"})
	app.mu.Lock()
	gotHW := append([]protocol.StreamCodec(nil), app.streamHWDecoders...)
	gotSW := append([]protocol.StreamCodec(nil), app.streamSWDecoders...)
	app.mu.Unlock()
	if len(gotHW) != 2 || gotHW[0] != protocol.StreamCodecAV1 || len(gotSW) != 1 || gotSW[0] != protocol.StreamCodecH264 {
		t.Fatalf("expected pre-room decoders to be cached on App, got hw=%v sw=%v", gotHW, gotSW)
	}

	// Enforce maxStreamBridgeClients cap.
	b := newStreamMediaBridge()
	defer b.close()
	info, err := b.ensureStarted()
	if err != nil {
		t.Fatalf("ensureStarted: %v", err)
	}
	var conns []*websocket.Conn
	for i := 0; i < maxStreamBridgeClients; i++ {
		c, _, err := websocket.DefaultDialer.Dial(info.URL, nil)
		if err != nil {
			t.Fatalf("dial %d failed: %v", i, err)
		}
		conns = append(conns, c)
	}
	defer func() {
		for _, c := range conns {
			_ = c.Close()
		}
	}()

	// Wait until all maxStreamBridgeClients are registered.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		b.mu.Lock()
		n := len(b.clients)
		b.mu.Unlock()
		if n == maxStreamBridgeClients {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	_, resp, err := websocket.DefaultDialer.Dial(info.URL, nil)
	if err == nil || resp == nil || resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("expected 429 Too Many Requests beyond cap, got resp=%v err=%v", resp, err)
	}
}

func TestStreamMediaBridgePushAudio(t *testing.T) {
	b := newStreamMediaBridge()
	defer b.close()

	info, err := b.ensureStarted()
	if err != nil {
		t.Fatalf("ensureStarted: %v", err)
	}
	conn, _, err := websocket.DefaultDialer.Dial(info.URL, nil)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer conn.Close()

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		b.mu.Lock()
		n := len(b.clients)
		b.mu.Unlock()
		if n == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	pcm := []int16{1000, -1000, 12345, -12345}
	b.pushAudio(stream.DecodedAudio{
		StreamID:    "s1",
		TimestampUs: 88888,
		SampleRate:  48000,
		Channels:    2,
		PCM:         pcm,
	})

	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	msgType, raw, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("ReadMessage: %v", err)
	}
	if msgType != websocket.BinaryMessage {
		t.Fatalf("expected BinaryMessage, got %d", msgType)
	}
	if len(raw) != 8+len(pcm)*2 {
		t.Fatalf("expected %d bytes, got %d", 8+len(pcm)*2, len(raw))
	}
	if raw[0] != 0x80 || raw[1] != 2 {
		t.Fatalf("unexpected audio magic/channels: 0x%x / %d", raw[0], raw[1])
	}
	if gotRate := binary.BigEndian.Uint16(raw[2:4]); gotRate != 48000 {
		t.Fatalf("expected 48000 Hz, got %d", gotRate)
	}
	if gotTS := binary.BigEndian.Uint32(raw[4:8]); gotTS != 88888 {
		t.Fatalf("expected ts 88888, got %d", gotTS)
	}
	for i, want := range pcm {
		got := int16(binary.LittleEndian.Uint16(raw[8+i*2 : 10+i*2]))
		if got != want {
			t.Fatalf("pcm[%d] = %d, want %d", i, got, want)
		}
	}
}

func TestLiveStreamNotReadyErrorDistinguishesRoomState(t *testing.T) {
	app := NewApp()

	if err := app.StartLiveStream(StreamStartRequestGUI{}); err == nil || !strings.Contains(err.Error(), "请先加入房间") {
		t.Fatalf("expected not-in-room error for StartLiveStream, got %v", err)
	}
	if err := app.WatchLiveStream(); err == nil || !strings.Contains(err.Error(), "当前未在房间内") {
		t.Fatalf("expected not-in-room error for WatchLiveStream, got %v", err)
	}

	app.mu.Lock()
	app.status.Running = true
	app.mu.Unlock()

	if err := app.StartLiveStream(StreamStartRequestGUI{}); err == nil || !strings.Contains(err.Error(), "直播引擎尚未就绪") {
		t.Fatalf("expected engine-not-ready error for StartLiveStream when running, got %v", err)
	}
	if err := app.WatchLiveStream(); err == nil || !strings.Contains(err.Error(), "直播引擎尚未就绪") {
		t.Fatalf("expected engine-not-ready error for WatchLiveStream when running, got %v", err)
	}
}
