package transfer

import (
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
)

func TestTransferViewMarshalsLargePeerIDAsExactString(t *testing.T) {
	const largeID uint64 = 18446744073709551611
	raw, err := json.Marshal(TransferView{TransferID: "tr-1", PeerID: largeID})
	if err != nil {
		t.Fatalf("marshal TransferView: %v", err)
	}
	want := `"peer_id":"18446744073709551611"`
	if !strings.Contains(string(raw), want) {
		t.Fatalf("expected TransferView JSON to contain %s, got %s", want, string(raw))
	}
}

func TestReceiveTargetConflictBlocksPausedTransfers(t *testing.T) {
	m := &Manager{
		transfers: map[string]*managedTransfer{
			"tr-paused": {
				destDir: filepath.Join("tmp", "Downloads"),
				view: TransferView{
					TransferID: "tr-paused",
					Direction:  DirectionReceive,
					Kind:       "file",
					Name:       "ModPack.zip",
					State:      StatePaused,
				},
			},
		},
	}

	if err := m.checkActiveReceiveTargetConflictLocked(filepath.Join("tmp", "Downloads"), "file", "ModPack.zip"); err == nil {
		t.Fatalf("expected conflict error when another paused download targets the same file")
	}
	if err := m.checkReceiveTargetConflictLocked(filepath.Join("tmp", "Downloads"), "file", "ModPack.zip", "tr-paused"); err != nil {
		t.Fatalf("expected resuming tr-paused itself not to conflict with itself: %v", err)
	}
}
