package stream

import (
	"testing"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestEngine_SetTopologyDynamicShortcutDecision(t *testing.T) {
	e := &Engine{
		cfg: EngineConfig{
			LocalPeerID: 1,
			LocalRole:   protocol.RoleHost,
			HostPeerID:  1,
		},
		topologyMode: protocol.TopologyStar,
		hubPeerID:    1,
	}

	// 1. Star(Hub=1): local node 1 IS Hub -> no shortcuts needed.
	if e.needsShortcut(2) || e.needsShortcut(3) {
		t.Fatalf("Star(Hub=1): Hub should not need shortcuts")
	}

	// 2. Switch to Star(Hub=2): Owner 1 is now a non-Hub spoke!
	// Edge 1 <-> 2 (Hub) needs no shortcut; edge 1 <-> 3 (non-Hub) NEEDS shortcut!
	e.SetTopology(protocol.TopologyStar, 1, 2)
	if e.needsShortcut(2) {
		t.Fatalf("Star(Hub=2): edge to Hub 2 must not need shortcut")
	}
	if !e.needsShortcut(3) {
		t.Fatalf("Star(Hub=2): edge between non-Hub 1 and non-Hub 3 must need shortcut")
	}

	// 3. Switch to Full Mesh: all edges already have WireGuard direct tunnels -> no shortcuts!
	e.SetTopology(protocol.TopologyMesh, 1, 0)
	if e.needsShortcut(2) || e.needsShortcut(3) {
		t.Fatalf("Mesh: no edges should need /32 shortcuts")
	}
}
