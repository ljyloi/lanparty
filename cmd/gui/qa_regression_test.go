package main

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/ljyloi/lanparty/internal/agent/stream"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestShelfAndOfferViewsPreserve64BitPeerIDs(t *testing.T) {
	const largeID uint64 = 18446744073709551611

	shelf := toShelfItemView(protocol.ShelfItem{
		ShareID:     "sh-1",
		OwnerPeerID: largeID,
		Name:        "ModPack",
	})
	rawShelf, err := json.Marshal(shelf)
	if err != nil {
		t.Fatalf("marshal ShelfItemView: %v", err)
	}
	if !strings.Contains(string(rawShelf), `"owner_peer_id":"18446744073709551611"`) {
		t.Fatalf("expected exact string owner_peer_id in JSON, got %s", string(rawShelf))
	}

	offer := toTransferOfferView(protocol.TransferOffer{
		TransferID: "tr-1",
		FromPeerID: largeID,
		TargetID:   largeID - 1,
	})
	rawOffer, err := json.Marshal(offer)
	if err != nil {
		t.Fatalf("marshal TransferOfferView: %v", err)
	}
	if !strings.Contains(string(rawOffer), `"from_peer_id":"18446744073709551611"`) {
		t.Fatalf("expected exact string from_peer_id in JSON, got %s", string(rawOffer))
	}
}

func TestIsNewerVersionHandlesPrereleaseUpgrades(t *testing.T) {
	if !isNewerVersion("v0.5.0-rc1", "v0.5.0") {
		t.Fatalf("expected v0.5.0 to be newer than v0.5.0-rc1")
	}
	if isNewerVersion("v0.5.0", "v0.5.0-rc1") {
		t.Fatalf("expected v0.5.0-rc1 NOT to be newer than stable v0.5.0")
	}
	if isNewerVersion("v0.5.0", "v0.5.0") {
		t.Fatalf("expected identical versions not to be newer")
	}
}

func TestRedactDiagnosticTextCoversQuotedJSONBearerAndLanpartyLinks(t *testing.T) {
	samples := []string{
		`{"group_secret":"superSecret123","room_pass":"myPass99"}`,
		`lanparty://join/LP1-abcDEF123?pass=secretRoomPass&token=tok999`,
		`Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.payload.sig`,
		`password="quotedPassValue" pass=plainPass`,
	}
	for _, in := range samples {
		out := redactDiagnosticText(in)
		for _, leaked := range []string{"superSecret123", "myPass99", "abcDEF123", "secretRoomPass", "tok999", "eyJhbGciOiJIUzI1NiJ9", "quotedPassValue", "plainPass"} {
			if strings.Contains(out, leaked) {
				t.Fatalf("secret %q leaked in redacted text: %q -> %q", leaked, in, out)
			}
		}
	}

	app := NewApp()
	report := app.ExportDiagnostics("bad-url group_secret=myTopSecret", nil)
	if strings.Contains(report, "myTopSecret") {
		t.Fatalf("ExportDiagnostics leaked unparsed serverURL secret: %s", report)
	}
}

func TestStreamTelemetryViewPreserves64BitPeerIDs(t *testing.T) {
	const largeA uint64 = 18446744073709551609
	const largeB uint64 = 18446744073709551611
	view := toStreamTelemetryView(stream.TelemetrySnapshot{
		RoomActive:   true,
		Mode:         "watching",
		LocalPeerID:  largeA,
		ParentPeerID: largeB,
		Stream: &protocol.StreamInfo{
			StreamID:       "st-1",
			StreamerPeerID: largeB,
			StreamerName:   "Alice",
		},
		Topology: &protocol.StreamTopologyEvent{
			RoomCode: "R1",
			Active:   true,
			Nodes: []protocol.StreamTreeEdge{
				{
					PeerID:       largeA,
					ParentPeerID: largeB,
					Children:     []protocol.StreamChildEndpoint{{PeerID: largeB}},
				},
			},
		},
	})
	raw, err := json.Marshal(view)
	if err != nil {
		t.Fatalf("marshal StreamTelemetryView: %v", err)
	}
	s := string(raw)
	for _, want := range []string{
		`"local_peer_id":"18446744073709551609"`,
		`"parent_peer_id":"18446744073709551611"`,
		`"streamer_peer_id":"18446744073709551611"`,
		`"peer_id":"18446744073709551609"`,
	} {
		if !strings.Contains(s, want) {
			t.Fatalf("expected stringified 64-bit PeerID %s in JSON, got %s", want, s)
		}
	}
}

func TestHandleRoomSignalingErrorDoesNotHijackVoiceJoinOnTopologyErrors(t *testing.T) {
	app := NewApp()
	errCh := make(chan error, 1)
	app.voice.mu.Lock()
	app.voice.joinErrCh = errCh
	app.voice.mu.Unlock()

	app.handleRoomSignalingError(protocol.ErrorPayload{
		Code:    "unsupported_type",
		Message: "unsupported signaling message type",
	})
	select {
	case err := <-errCh:
		t.Fatalf("topology/unsupported_type error must not hijack concurrent voice joinErrCh, got: %v", err)
	default:
	}

	app.voice.mu.Lock()
	stillWaiting := app.voice.joinErrCh == errCh
	app.voice.mu.Unlock()
	if !stillWaiting {
		t.Fatalf("joinErrCh should remain intact after unrelated unsupported_type error")
	}
}
