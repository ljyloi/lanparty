package voice

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestPeerAudioStateMarshalsLargePeerIDAsExactString(t *testing.T) {
	const largeID uint64 = 18446744073709551611 // > 2^53 (JS Number.MAX_SAFE_INTEGER)
	raw, err := json.Marshal(PeerAudioState{PeerID: largeID, PlayerName: "Alice", Gain: 1.0})
	if err != nil {
		t.Fatalf("marshal PeerAudioState: %v", err)
	}
	want := `"peer_id":"18446744073709551611"`
	if !strings.Contains(string(raw), want) {
		t.Fatalf("expected JSON to encode PeerID as exact string %s, got %s", want, string(raw))
	}
}

func TestVoiceEngineSuppressHostRecoveryAndGhostPeerGuard(t *testing.T) {
	eng, err := NewEngine(Config{LocalPeerID: 2})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	defer eng.Close()

	eng.ApplyJoined(protocol.VoiceJoinedResponse{
		ChannelID: "room-1",
		PeerID:    2,
		Members: []protocol.VoiceMember{
			{PeerID: 1, PlayerName: "Host", IsHost: true},
			{PeerID: 2, PlayerName: "Guest", VoicePubKey: eng.PublicKeyBase64()},
		},
		Route: protocol.VoiceRouteUpdate{
			ChannelID:      "room-1",
			ActiveHub:      protocol.VoiceHubVPS,
			Reason:         protocol.VoiceReasonHostDegraded,
			HostVoiceIP:    "10.10.0.1",
			HostVoicePort:  48100,
			HostOnline:     true,
			KeyCoordinator: 1,
		},
	})

	eng.SetSuppressHostRecovery(true)
	eng.mu.Lock()
	canRecover := eng.canRecoverToHostLocked()
	eng.mu.Unlock()
	if canRecover {
		t.Fatalf("expected canRecoverToHostLocked() == false when suppressHostRecovery is enabled")
	}

	// SetPeerVolume for a rounded/unknown PeerID must not fabricate a ghost peer entry.
	eng.SetPeerVolume(999999999999, 0.5, true)
	snap := eng.Snapshot()
	for _, p := range snap.Peers {
		if p.PeerID == 999999999999 {
			t.Fatalf("unexpected ghost peer created by SetPeerVolume for unknown peer ID")
		}
	}
}
