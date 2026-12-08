package main

import (
	"slices"
	"strings"
	"testing"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestWriteRoomListSanitizesMetadata(t *testing.T) {
	var out strings.Builder
	err := writeRoomList(&out, []protocol.RoomSummary{{
		RoomCode:    "room\tcode",
		Game:        "我的\x1b世界",
		Title:       "Room\nTitle",
		HostName:    "Alice\rHost",
		PlayerCount: 1,
		MaxPlayers:  16,
	}, {
		RoomCode:    "Friday\u00a0Night",
		Title:       "Survival",
		PlayerCount: 1,
		MaxPlayers:  16,
	}})
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
	if len(lines) != 3 {
		t.Fatalf("expected a header and two room rows, got %q", out.String())
	}
	if strings.ContainsAny(lines[1], "\t\x1b\r") {
		t.Fatalf("room row contains control characters: %q", lines[1])
	}
	want := []string{"room", "code", "我的", "世界", "Room", "Title", "Alice", "Host", "1/16", "-", "no"}
	if got := strings.Fields(lines[1]); !slices.Equal(got, want) {
		t.Fatalf("room fields = %q, want %q", got, want)
	}
	if !strings.HasPrefix(lines[2], "Friday\u00a0Night  ") {
		t.Fatalf("room code with a non-breaking space was changed: %q", lines[2])
	}
}
