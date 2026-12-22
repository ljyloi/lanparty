package shortcut

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ljyloi/lanparty/internal/agent/netstack"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestManager_MainPeerGuardProtectsBindAndEngine(t *testing.T) {
	bind := newMockBind()
	engine := newMockEngine()

	var isMain atomic.Bool
	var canShortcut atomic.Bool
	canShortcut.Store(true)

	mgr := NewManager(Config{
		Bind:         bind,
		Engine:       engine,
		ProbeTimeout: 120 * time.Millisecond,
		PollInterval: 10 * time.Millisecond,
		CanShortcut: func(peerID uint64) bool {
			return canShortcut.Load()
		},
		IsMainPeer: func(peerID uint64) bool {
			return peerID == 3 && isMain.Load()
		},
		Send: func(msgType protocol.MessageType, payload any) error {
			return nil
		},
	})
	defer mgr.Close()

	// 1. Start probing peer 3 while still a Star spoke-to-spoke candidate.
	done := make(chan bool, 1)
	go func() {
		ok, _ := mgr.EnsureDirect(context.Background(), 3, "transfer")
		done <- ok
	}()

	time.Sleep(25 * time.Millisecond)

	// 2. Simulate Star -> Mesh hot-switch promoting peer 3 to a live main topology peer
	// while EnsureDirect is still waiting for probe timeout.
	canShortcut.Store(false)
	isMain.Store(true)
	bind.RegisterPeer(3, "peer3-main-key", []string{"127.0.0.1:41003"})

	if ok := <-done; ok {
		t.Fatalf("expected EnsureDirect to fail once peer became main peer")
	}

	// 3. Verify cleanup removed the probing entry from mgr.entries without deleting peer 3 from MagicBind.
	mgr.mu.Lock()
	leakedEntries := len(mgr.entries)
	mgr.mu.Unlock()
	if leakedEntries != 0 {
		t.Fatalf("expected 0 remaining shortcut entries after main-peer abort, got %d", leakedEntries)
	}
	bind.mu.Lock()
	_, stillRegistered := bind.registered[3]
	removedCount := bind.removed[3]
	bind.mu.Unlock()
	if !stillRegistered || removedCount != 0 {
		t.Fatalf("main topology peer 3 was deleted from MagicBind by failed shortcut probe (registered=%v removed=%d)", stillRegistered, removedCount)
	}

	// 4. Subsequent EnsureDirect / HandleShortcutSync while main peer must be rejected immediately.
	if ok, kind := mgr.EnsureDirect(context.Background(), 3, "stream"); ok || kind != netstack.PathUnknown {
		t.Fatalf("expected EnsureDirect to reject main peer, got ok=%v kind=%v", ok, kind)
	}
	mgr.HandleShortcutSync(protocol.ShortcutSyncEvent{
		Peer: protocol.PeerInfo{PeerID: 3, WGPubKey: "peer3-main-key", VirtualIP: "10.10.0.3"},
	})
	bind.mu.Lock()
	noRelay := bind.noRelay[3]
	bind.mu.Unlock()
	if noRelay {
		t.Fatalf("late HandleShortcutSync unexpectedly enabled noRelay on main topology peer 3")
	}
}
