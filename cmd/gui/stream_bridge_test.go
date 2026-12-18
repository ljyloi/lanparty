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
