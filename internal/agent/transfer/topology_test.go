package transfer

import (
	"testing"

	"github.com/ljyloi/lanparty/internal/agent/netstack"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestManager_SetTopologyDynamicSpokeRouting(t *testing.T) {
	// Node 1 is Owner (RoleHost) initially, Node 2 and Node 3 are Guests.
	m := NewManager(ManagerConfig{
		LocalPeerID:  1,
		LocalName:    "Alice",
		LocalRole:    protocol.RoleHost,
		TopologyMode: protocol.TopologyStar,
		HubPeerID:    1,
		BindIP:       "10.10.0.1",
		PeerLookup: func(peerID uint64) (protocol.Role, netstack.PathKind, bool) {
			return protocol.RoleGuest, netstack.PathIPv4Direct, true
		},
	})
	defer m.Close()

	// 1. Star(Hub=1): Alice IS Hub -> talking to Carol (3) is direct P2P, not spoke-to-spoke.
	if m.isSpokeToSpoke(3, protocol.RoleGuest, true) {
		t.Fatalf("Star(Hub=1): Hub Alice -> Carol should NOT be spoke-to-spoke")
	}

	// 2. Switch to Star(Hub=2) (decoupled Owner=Alice(1), Hub=Bob(2)):
	// Alice -> Bob (2) is NOT spoke-to-spoke, but Alice -> Carol (3) IS spoke-to-spoke!
	m.SetTopology(protocol.TopologyStar, 1, 2)
	if m.isSpokeToSpoke(2, protocol.RoleGuest, true) {
		t.Fatalf("Star(Hub=2): Alice -> Hub Bob should NOT be spoke-to-spoke")
	}
	if !m.isSpokeToSpoke(3, protocol.RoleGuest, true) {
		t.Fatalf("Star(Hub=2): non-hub Alice -> non-hub Carol MUST be spoke-to-spoke")
	}

	// 3. Switch to Full Mesh: no pair is spoke-to-spoke!
	m.SetTopology(protocol.TopologyMesh, 1, 0)
	if m.isSpokeToSpoke(3, protocol.RoleGuest, true) {
		t.Fatalf("Mesh: Alice -> Carol must NOT be spoke-to-spoke")
	}
	if m.isSpokeToSpoke(2, protocol.RoleGuest, true) {
		t.Fatalf("Mesh: Alice -> Bob must NOT be spoke-to-spoke")
	}
}
