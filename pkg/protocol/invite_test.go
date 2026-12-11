package protocol

import (
	"strings"
	"testing"
)

func TestEncodeDecodeInviteRoundTrip(t *testing.T) {
	want := InvitePayload{
		ServerURL:   "wss://party.example.com/ws",
		GroupSecret: "secret-123",
		RoomCode:    "8848",
		RoomPass:    "civ6",
		RelayAddr:   "party.example.com:3478",
		Game:        "Civilization VI",
		Title:       "Friday Night",
		GamePort:    62900,
	}

	code, err := EncodeInvite(want)
	if err != nil {
		t.Fatalf("EncodeInvite failed: %v", err)
	}
	if !strings.HasPrefix(code, InvitePrefix) {
		t.Fatalf("expected prefix %q, got %q", InvitePrefix, code)
	}

	got, err := DecodeInvite("  lanparty://join/" + code + "\n")
	if err != nil {
		t.Fatalf("DecodeInvite failed: %v", err)
	}
	if got != want {
		t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", got, want)
	}
}

func TestDecodeInviteValidation(t *testing.T) {
	if _, err := EncodeInvite(InvitePayload{ServerURL: "wss://x/ws"}); err == nil {
		t.Fatal("expected error when room code is missing")
	}
	if _, err := EncodeInvite(InvitePayload{RoomCode: "8848"}); err == nil {
		t.Fatal("expected error when server URL is missing")
	}
	for _, bad := range []string{"", "invalid", "LP1-!!!", "LP1-e30", "LP1-" + strings.Repeat("a", 2100)} {
		if _, err := DecodeInvite(bad); err == nil {
			t.Fatalf("expected DecodeInvite(%q) to fail", bad)
		}
	}
}
