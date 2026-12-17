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
