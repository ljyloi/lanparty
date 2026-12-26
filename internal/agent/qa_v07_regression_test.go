package agent

import (
	"context"
	"testing"
	"time"

	"github.com/ljyloi/lanparty/internal/agent/tunnel"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

type capturePeerEngine struct {
	peers map[uint64]tunnel.PeerConfig
}

func (e *capturePeerEngine) Start(context.Context, tunnel.EngineConfig) error { return nil }
func (e *capturePeerEngine) AddOrUpdatePeer(cfg tunnel.PeerConfig) error {
	if e.peers == nil {
		e.peers = make(map[uint64]tunnel.PeerConfig)
	}
	e.peers[cfg.PeerID] = cfg
	return nil
}
func (e *capturePeerEngine) RemovePeer(string) error { return nil }
func (e *capturePeerEngine) Close() error            { return nil }
func (e *capturePeerEngine) PingVirtualIP(context.Context, string, int, time.Duration) (tunnel.PingResult, error) {
	return tunnel.PingResult{}, nil
}

func TestApplyPeerDerivesAllowedIPsFromLocalTopology(t *testing.T) {
	eng := &capturePeerEngine{}

	// Case 1: In Star mode (local spoke=2, Hub=3), a stale PeerSync carrying /32 for Hub=3
	// must NOT clobber the Hub's /24 subnet route.
	err := applyPeer(eng, protocol.TopologyStar, 3, 2, protocol.RoleGuest, "10.10.0.0/24", protocol.PeerInfo{
		PeerID:     3,
		Role:       protocol.RoleGuest,
		VirtualIP:  "10.10.0.3",
		WGPubKey:   "hub-pub",
		AllowedIPs: []string{"10.10.0.3/32"}, // stale from Mesh
	})
	if err != nil {
		t.Fatalf("applyPeer Star: %v", err)
	}
	got := eng.peers[3]
	if len(got.AllowedIPs) != 1 || got.AllowedIPs[0] != "10.10.0.0/24" {
		t.Fatalf("expected Star Hub AllowedIPs=[10.10.0.0/24], got %v", got.AllowedIPs)
	}

	// Case 2: In Mesh mode, a stale PeerSync carrying /24 from old Star Hub must NOT clobber /32.
	err = applyPeer(eng, protocol.TopologyMesh, 0, 2, protocol.RoleGuest, "10.10.0.0/24", protocol.PeerInfo{
		PeerID:     3,
		Role:       protocol.RoleHost,
		VirtualIP:  "10.10.0.3",
		WGPubKey:   "hub-pub",
		AllowedIPs: []string{"10.10.0.0/24"}, // stale from Star
	})
	if err != nil {
		t.Fatalf("applyPeer Mesh: %v", err)
	}
	got = eng.peers[3]
	if len(got.AllowedIPs) != 1 || got.AllowedIPs[0] != "10.10.0.3/32" {
		t.Fatalf("expected Mesh peer AllowedIPs=[10.10.0.3/32], got %v", got.AllowedIPs)
	}
}
