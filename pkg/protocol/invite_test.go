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

	for _, wrapped := range []string{
		"  lanparty://join/" + code + "\n",
		"lanparty://join?invite=" + code,
		"https://ljyloi.github.io/lanparty/go.html#join=" + code,
	} {
		got, err := DecodeInvite(wrapped)
		if err != nil {
			t.Fatalf("DecodeInvite(%q) failed: %v", wrapped, err)
		}
		if got != want {
			t.Fatalf("round-trip mismatch for %q:\ngot:  %+v\nwant: %+v", wrapped, got, want)
		}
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

func TestEncodeDecodeNodeConfigRoundTrip(t *testing.T) {
	want := NodeConfigPayload{
		Name:        "日本 VPS",
		ServerURL:   "wss://party.example.com:8443/ws",
		GroupSecret: "group-secret-xyz",
		RelayAddr:   "party.example.com:3478",
	}
	code, err := EncodeNodeConfig(want)
	if err != nil {
		t.Fatalf("EncodeNodeConfig failed: %v", err)
	}
	if !strings.HasPrefix(code, NodeConfigPrefix) {
		t.Fatalf("expected prefix %q, got %q", NodeConfigPrefix, code)
	}
	for _, wrapped := range []string{
		code,
		"lanparty://setup/" + code,
		"lanparty://setup?code=" + code,
		"https://ljyloi.github.io/lanparty/go.html#setup=" + code,
	} {
		got, err := DecodeNodeConfig(wrapped)
		if err != nil {
			t.Fatalf("DecodeNodeConfig(%q) failed: %v", wrapped, err)
		}
		if got != want {
			t.Fatalf("node config mismatch for %q:\ngot:  %+v\nwant: %+v", wrapped, got, want)
		}
	}
	if _, err := EncodeNodeConfig(NodeConfigPayload{Name: "Empty"}); err == nil {
		t.Fatal("expected error when ServerURL is empty")
	}
	if _, err := DecodeNodeConfig("LP1-abc"); err == nil {
		t.Fatal("expected DecodeNodeConfig to reject LP1 invite prefix")
	}
}
