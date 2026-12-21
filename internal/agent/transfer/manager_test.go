package transfer

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ljyloi/lanparty/internal/agent/netstack"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestSenderLiveProgressTransferDoneAndImmediateGrantRevocation(t *testing.T) {
	srcFile := filepath.Join(t.TempDir(), "patch_bundle.bin")
	srcData := writeDeterministicFile(t, srcFile, 1<<20, 1234, false)

	var (
		senderMgr   *Manager
		receiverMgr *Manager
		tokMu       sync.Mutex
		capturedTok string
		doneCount   atomic.Int32
	)

	var (
		progMu        sync.Mutex
		senderViews   []TransferView
		sawLiveUpload bool
	)

	route := func(from uint64, mt protocol.MessageType, payload any) error {
		switch mt {
		case protocol.MsgTransferOffer:
			o := payload.(protocol.TransferOffer)
			o.FromPeerID = from
			go receiverMgr.HandleOffer(o)
		case protocol.MsgTransferAccept:
			a := payload.(protocol.TransferAccept)
			a.FromPeerID = from
			go senderMgr.HandleAccept(a)
		case protocol.MsgTransferReady:
			r := payload.(protocol.TransferReady)
			r.FromPeerID = from
			tokMu.Lock()
			capturedTok = r.TransferToken
			tokMu.Unlock()
			go receiverMgr.HandleReady(r)
		case protocol.MsgTransferDone:
			d := payload.(protocol.TransferDone)
			d.FromPeerID = from
			doneCount.Add(1)
			go senderMgr.HandleTransferDone(d)
		case protocol.MsgTransferCancel:
			c := payload.(protocol.TransferCancel)
			c.FromPeerID = from
			if from == 1 {
				go receiverMgr.HandleCancel(c)
			} else {
				go senderMgr.HandleCancel(c)
			}
		}
		return nil
	}

	offerCh := make(chan protocol.TransferOffer, 1)
	senderMgr = NewManager(ManagerConfig{
		LocalPeerID: 1,
		LocalName:   "HostSender",
		LocalRole:   protocol.RoleHost,
		BindIP:      "127.0.0.1",
		ChunkSize:   256 << 10,
		PeerName: func(peerID uint64) string {
			if peerID == 2 {
				return "GuestReceiver"
			}
			return ""
		},
		Send: func(mt protocol.MessageType, p any) error { return route(1, mt, p) },
		OnProgress: func(v TransferView) {
			progMu.Lock()
			senderViews = append(senderViews, v)
			if v.Direction == DirectionSend && v.State == StateTransferring && v.TransferredBytes > 0 {
				sawLiveUpload = true
			}
			progMu.Unlock()
		},
	})
	defer senderMgr.Close()

	receiverMgr = NewManager(ManagerConfig{
		LocalPeerID: 2,
		LocalName:   "GuestReceiver",
		LocalRole:   protocol.RoleGuest,
		BindIP:      "127.0.0.1",
		ChunkSize:   256 << 10,
		Send:        func(mt protocol.MessageType, p any) error { return route(2, mt, p) },
		OnOffer: func(o protocol.TransferOffer) {
			offerCh <- o
		},
	})
	defer receiverMgr.Close()

	trID, err := senderMgr.SendToPeer(context.Background(), 2, srcFile)
	if err != nil {
		t.Fatalf("SendToPeer: %v", err)
	}

	// Verify PeerName was populated on sender TransferView immediately.
	sView, ok := senderMgr.GetTransfer(trID)
	if !ok {
		t.Fatalf("sender transfer %q not found", trID)
	}
	if sView.PeerName != "GuestReceiver" {
		t.Fatalf("sender PeerName = %q, want %q", sView.PeerName, "GuestReceiver")
	}

	saveDir := t.TempDir()
	select {
	case o := <-offerCh:
		if err := receiverMgr.AcceptOffer(o.TransferID, saveDir); err != nil {
			t.Fatalf("AcceptOffer: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for offer")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	recvFinal, err := receiverMgr.WaitTransfer(ctx, trID)
	if err != nil || recvFinal.State != StateCompleted {
		t.Fatalf("receiver WaitTransfer: view=%+v err=%v", recvFinal, err)
	}
	if recvFinal.DestDir != saveDir {
		t.Fatalf("receiver DestDir = %q, want %q", recvFinal.DestDir, saveDir)
	}

	sendFinal, err := senderMgr.WaitTransfer(ctx, trID)
	if err != nil {
		t.Fatalf("sender WaitTransfer: %v", err)
	}
	if sendFinal.State != StateCompleted {
		t.Fatalf("sender final state = %s (err=%q), want completed", sendFinal.State, sendFinal.Error)
	}
	if sendFinal.TransferredBytes != int64(len(srcData)) {
		t.Fatalf("sender TransferredBytes = %d, want %d", sendFinal.TransferredBytes, len(srcData))
	}
	if doneCount.Load() != 1 {
		t.Fatalf("expected 1 MsgTransferDone, got %d", doneCount.Load())
	}

	progMu.Lock()
	gotLive := sawLiveUpload
	progMu.Unlock()
	if !gotLive {
		t.Fatalf("expected live upload progress events on sender during StateTransferring")
	}

	// Verify grant token was revoked immediately on HandleTransferDone.
	tokMu.Lock()
	tok := capturedTok
	tokMu.Unlock()
	if tok == "" {
		t.Fatalf("expected captured transfer token")
	}
	req, _ := http.NewRequest(http.MethodGet, senderMgr.ServerBaseURL()+"/v1/manifest", nil)
	req.Header.Set(TransferTokenHeader, tok)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("manifest request after completion: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected revoked grant to return 401 Unauthorized, got %d", resp.StatusCode)
	}

	// Verify ClearCompleted prunes finished rows.
	if removed := senderMgr.ClearCompleted(); removed != 1 {
		t.Fatalf("ClearCompleted removed %d, want 1", removed)
	}
	if len(senderMgr.ActiveTransfers()) != 0 {
		t.Fatalf("expected 0 active transfers after ClearCompleted")
	}
}

func TestPauseAndResumeTransferIncludingIncrementalLargeFile(t *testing.T) {
	// Scenario 1: Paused incremental large-file update MUST preserve downloaded chunks in .lp-part
	// instead of truncating .lp-part by re-seeding from old targetPath.
	t.Run("incremental_large_file_pause_resume_preserves_chunks", func(t *testing.T) {
		const chunkSize = 256 << 10
		srcDir := t.TempDir()
		dstDir := t.TempDir()

		// Build v1 (8 chunks = 2 MiB) and write it into dstDir as the existing old Mod file.
		v1Data := writeDeterministicFile(t, filepath.Join(dstDir, "mod_assets.pak"), 8*chunkSize, 1001, false)

		// Build v2 in srcDir: chunks 0..2 identical to v1, chunks 3..7 modified.
		v2Data := make([]byte, len(v1Data))
		copy(v2Data, v1Data)
		modPatch := make([]byte, 5*chunkSize)
		for i := range modPatch {
			modPatch[i] = byte((i*73 + 19) % 251)
		}
		copy(v2Data[3*chunkSize:], modPatch)
		v2Path := filepath.Join(srcDir, "mod_assets.pak")
		if err := os.WriteFile(v2Path, v2Data, 0o644); err != nil {
			t.Fatalf("write v2: %v", err)
		}

		manifest, err := BuildManifest(context.Background(), "tr_inc_resume", v2Path, chunkSize)
		if err != nil {
			t.Fatalf("BuildManifest: %v", err)
		}

		srv := NewServer(3)
		defer srv.Close()
		if _, err := srv.Serve("127.0.0.1"); err != nil {
			t.Fatalf("Serve: %v", err)
		}
		var servedChunks atomic.Int32
		tok, err := srv.RegisterGrant(Grant{
			TransferID: "tr_inc_resume",
			BasePath:   v2Path,
			Manifest:   manifest,
			OnActivity: func(_ string, _ uint64, bytesServed int64) {
				if bytesServed > 0 {
					servedChunks.Add(1)
				}
			},
		})
		if err != nil {
			t.Fatalf("RegisterGrant: %v", err)
		}

		// Set up receiver manager to test Manager.PauseTransfer -> Manager.ResumeTransfer end-to-end.
		var pausedOnce atomic.Bool
		var recvMgr *Manager
		recvMgr = NewManager(ManagerConfig{
			LocalPeerID: 2,
			LocalName:   "Guest",
			LocalRole:   protocol.RoleGuest,
			BindIP:      "127.0.0.1",
			ChunkSize:   chunkSize,
			Send:        func(protocol.MessageType, any) error { return nil },
			OnProgress: func(v TransferView) {
				// Pause after 2 modified chunks have been downloaded (3 seeded + 2 downloaded = 5 chunks).
				if v.State == StateTransferring && v.TransferredBytes >= 2*chunkSize && pausedOnce.CompareAndSwap(false, true) {
					go func() {
						_ = recvMgr.PauseTransfer(v.TransferID)
					}()
				}
			},
		})
		defer recvMgr.Close()
		// Pace rate gently so PauseTransfer reliably triggers mid-transfer before all 5 modified chunks finish.
		recvMgr.SetRateLimit(512<<10, false)

		recvMgr.HandleOffer(protocol.TransferOffer{
			TransferID: "tr_inc_resume",
			FromPeerID: 1,
			FromName:   "Host",
			TargetID:   2,
			Name:       "mod_assets.pak",
			Kind:       "file",
			TotalBytes: int64(len(v2Data)),
			FileCount:  1,
		})
		if err := recvMgr.AcceptOffer("tr_inc_resume", dstDir); err != nil {
			t.Fatalf("AcceptOffer: %v", err)
		}
		recvMgr.HandleReady(protocol.TransferReady{
			TransferID:    "tr_inc_resume",
			FromPeerID:    1,
			TargetID:      2,
			VirtualIP:     "127.0.0.1",
			Port:          srv.Port(),
			TransferToken: tok,
		})

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		pausedView, err := recvMgr.WaitTransfer(ctx, "tr_inc_resume")
		if err != nil {
			t.Fatalf("WaitTransfer pause: %v", err)
		}
		if pausedView.State != StatePaused {
			t.Fatalf("state = %s, want paused", pausedView.State)
		}

		// Speed up for resume and ensure downloaded chunks are preserved!
		recvMgr.SetRateLimit(0, false)
		if err := recvMgr.ResumeTransfer("tr_inc_resume"); err != nil {
			t.Fatalf("ResumeTransfer: %v", err)
		}

		resumedView, err := recvMgr.WaitTransfer(ctx, "tr_inc_resume")
		if err != nil {
			t.Fatalf("WaitTransfer resume: %v", err)
		}
		if resumedView.State != StateCompleted {
			t.Fatalf("resumed state = %s (err=%q), want completed", resumedView.State, resumedView.Error)
		}
		// Must have skipped at least 5 chunks (3 from v1 + >=2 downloaded before pause)!
		if resumedView.SkippedChunks < 5 {
			t.Fatalf("expected SkippedChunks >= 5 (3 seeded + >=2 resumed), got %d (possible .lp-part truncation regression!)", resumedView.SkippedChunks)
		}

		gotBytes, err := os.ReadFile(filepath.Join(dstDir, "mod_assets.pak"))
		if err != nil {
			t.Fatalf("read final file: %v", err)
		}
		if !bytes.Equal(gotBytes, v2Data) {
			t.Fatalf("final file bytes do not match v2")
		}
	})

	// Scenario 2: PauseTransfer during StateProbing must NOT transition to StateTransferring.
	t.Run("pause_during_probing_does_not_start_pull", func(t *testing.T) {
		probingStarted := make(chan struct{}, 1)
		blockingSC := &blockingMockShortcut{
			onEnsure: func(ctx context.Context) {
				select {
				case probingStarted <- struct{}{}:
				default:
				}
				<-ctx.Done()
			},
		}

		var httpHits atomic.Int32
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			httpHits.Add(1)
			http.Error(w, "should not be called", http.StatusInternalServerError)
		}))
		defer ts.Close()

		var (
			statesMu sync.Mutex
			states   []TransferState
		)
		mgr := NewManager(ManagerConfig{
			LocalPeerID:       3,
			LocalName:         "GuestB",
			LocalRole:         protocol.RoleGuest,
			BindIP:            "127.0.0.1",
			ShortcutThreshold: 1,
			Shortcut:          blockingSC,
			PeerLookup: func(peerID uint64) (protocol.Role, netstack.PathKind, bool) {
				return protocol.RoleGuest, netstack.PathUnknown, true
			},
			Send: func(protocol.MessageType, any) error { return nil },
			OnProgress: func(v TransferView) {
				statesMu.Lock()
				states = append(states, v.State)
				statesMu.Unlock()
			},
		})
		defer mgr.Close()

		mgr.HandleOffer(protocol.TransferOffer{
			TransferID: "tr_probe_pause",
			FromPeerID: 2,
			FromName:   "GuestA",
			TargetID:   3,
			Name:       "big.bin",
			Kind:       "file",
			TotalBytes: 1 << 20,
			FileCount:  1,
		})
		if err := mgr.AcceptOffer("tr_probe_pause", t.TempDir()); err != nil {
			t.Fatalf("AcceptOffer: %v", err)
		}

		// Parse port from ts.URL ("http://127.0.0.1:PORT").
		var port uint16
		_, _ = fmt.Sscanf(ts.URL, "http://127.0.0.1:%d", &port)
		mgr.HandleReady(protocol.TransferReady{
			TransferID:    "tr_probe_pause",
			FromPeerID:    2,
			TargetID:      3,
			VirtualIP:     "127.0.0.1",
			Port:          port,
			TransferToken: "tok",
		})

		select {
		case <-probingStarted:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for StateProbing")
		}

		if err := mgr.PauseTransfer("tr_probe_pause"); err != nil {
			t.Fatalf("PauseTransfer: %v", err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		v, err := mgr.WaitTransfer(ctx, "tr_probe_pause")
		if err != nil {
			t.Fatalf("WaitTransfer: %v", err)
		}
		if v.State != StatePaused {
			t.Fatalf("state = %s, want paused", v.State)
		}
		if httpHits.Load() != 0 {
			t.Fatalf("expected 0 HTTP requests after pausing during StateProbing, got %d", httpHits.Load())
		}
		statesMu.Lock()
		for _, st := range states {
			if st == StateTransferring {
				statesMu.Unlock()
				t.Fatalf("transfer erroneously transitioned to StateTransferring after PauseTransfer during StateProbing: %v", states)
			}
		}
		statesMu.Unlock()
	})

	// Scenario 3: Shelf ResumeTransfer seamlessly re-requests grant when previous grant expired/revoked.
	t.Run("shelf_resume_re_requests_expired_grant", func(t *testing.T) {
		const chunkSize = 256 << 10
		srcFile := filepath.Join(t.TempDir(), "coop_pack.bin")
		srcData := writeDeterministicFile(t, srcFile, 6*chunkSize, 5555, false)

		var ownerMgr, guestMgr *Manager
		var pullReqCount atomic.Int32
		var shelfMu sync.Mutex
		var items []protocol.ShelfItem

		route := func(from uint64, mt protocol.MessageType, payload any) error {
			switch mt {
			case protocol.MsgShelfPublish:
				req := payload.(protocol.ShelfPublishRequest)
				shelfMu.Lock()
				items = append(items, req.Item)
				evt := protocol.ShelfSyncEvent{RoomCode: "R1", Items: append([]protocol.ShelfItem(nil), items...)}
				shelfMu.Unlock()
				ownerMgr.HandleShelfSync(evt)
				guestMgr.HandleShelfSync(evt)
			case protocol.MsgShelfPullRequest:
				req := payload.(protocol.ShelfPullRequest)
				req.FromPeerID = from
				pullReqCount.Add(1)
				go ownerMgr.HandleShelfPullRequest(req)
			case protocol.MsgShelfPullGrant:
				g := payload.(protocol.ShelfPullGrant)
				go guestMgr.HandleShelfPullGrant(g)
			case protocol.MsgTransferDone:
				d := payload.(protocol.TransferDone)
				d.FromPeerID = from
				go ownerMgr.HandleTransferDone(d)
			}
			return nil
		}

		var pausedOnce atomic.Bool
		ownerMgr = NewManager(ManagerConfig{
			LocalPeerID: 1,
			LocalName:   "Host",
			LocalRole:   protocol.RoleHost,
			BindIP:      "127.0.0.1",
			ChunkSize:   chunkSize,
			Send:        func(mt protocol.MessageType, p any) error { return route(1, mt, p) },
		})
		defer ownerMgr.Close()

		guestMgr = NewManager(ManagerConfig{
			LocalPeerID: 2,
			LocalName:   "Guest",
			LocalRole:   protocol.RoleGuest,
			BindIP:      "127.0.0.1",
			ChunkSize:   chunkSize,
			Send:        func(mt protocol.MessageType, p any) error { return route(2, mt, p) },
			OnProgress: func(v TransferView) {
				if v.State == StateTransferring && v.TransferredBytes >= 2*chunkSize && pausedOnce.CompareAndSwap(false, true) {
					go func() {
						_ = guestMgr.PauseTransfer(v.TransferID)
					}()
				}
			},
		})
		defer guestMgr.Close()
		guestMgr.SetRateLimit(512<<10, false)

		item, err := ownerMgr.PublishToShelf(context.Background(), srcFile, "game", "", false)
		if err != nil {
			t.Fatalf("PublishToShelf: %v", err)
		}
		dstDir := t.TempDir()
		pullID, err := guestMgr.DownloadFromShelf(item.ShareID, dstDir, false)
		if err != nil {
			t.Fatalf("DownloadFromShelf: %v", err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		pv, err := guestMgr.WaitTransfer(ctx, pullID)
		if err != nil || pv.State != StatePaused {
			t.Fatalf("expected paused state, got view=%+v err=%v", pv, err)
		}

		// Simulate shelf grant expiring/revoking while paused!
		ownerMgr.server.RevokeByTransferID(pullID)
		guestMgr.SetRateLimit(0, false)

		if err := guestMgr.ResumeTransfer(pullID); err != nil {
			t.Fatalf("ResumeTransfer: %v", err)
		}

		finalView, err := guestMgr.WaitTransfer(ctx, pullID)
		if err != nil || finalView.State != StateCompleted {
			t.Fatalf("expected completed after auto grant re-request, got view=%+v err=%v", finalView, err)
		}
		if pullReqCount.Load() < 2 {
			t.Fatalf("expected >= 2 MsgShelfPullRequest calls (initial + auto re-request), got %d", pullReqCount.Load())
		}
		got, err := os.ReadFile(filepath.Join(dstDir, "coop_pack.bin"))
		if err != nil || !bytes.Equal(got, srcData) {
			t.Fatalf("shelf resumed file mismatch: err=%v", err)
		}
	})
}

type blockingMockShortcut struct {
	onEnsure func(ctx context.Context)
}

func (b *blockingMockShortcut) EnsureDirect(ctx context.Context, _ uint64, _ string) (bool, netstack.PathKind) {
	if b.onEnsure != nil {
		b.onEnsure(ctx)
	}
	return false, netstack.PathUnknown
}

func (b *blockingMockShortcut) Touch(uint64) {}
func (b *blockingMockShortcut) IsDirectActive(uint64) (bool, netstack.PathKind) {
	return false, netstack.PathUnknown
}

func TestCancelTransferCleansUpTempFiles(t *testing.T) {
	const chunkSize = 256 << 10
	srcFile := filepath.Join(t.TempDir(), "huge_download.bin")
	writeDeterministicFile(t, srcFile, 6*chunkSize, 31415, false)

	manifest, err := BuildManifest(context.Background(), "tr_cancel_clean", srcFile, chunkSize)
	if err != nil {
		t.Fatalf("BuildManifest: %v", err)
	}
	srv := NewServer(3)
	defer srv.Close()
	if _, err := srv.Serve("127.0.0.1"); err != nil {
		t.Fatalf("Serve: %v", err)
	}
	tok, err := srv.RegisterGrant(Grant{
		TransferID: "tr_cancel_clean",
		BasePath:   srcFile,
		Manifest:   manifest,
	})
	if err != nil {
		t.Fatalf("RegisterGrant: %v", err)
	}

	dstDir := t.TempDir()
	// Create an unrelated paused transfer's state file in the same dir to ensure CancelTransfer doesn't touch it.
	otherStatePath := filepath.Join(dstDir, "other_file.bin.lp-state")
	if err := os.WriteFile(otherStatePath, []byte(`{"transfer_id":"tr_other","path":"other_file.bin"}`), 0o644); err != nil {
		t.Fatalf("write other state: %v", err)
	}

	var pausedOnce atomic.Bool
	var mgr *Manager
	mgr = NewManager(ManagerConfig{
		LocalPeerID: 2,
		LocalName:   "Guest",
		LocalRole:   protocol.RoleGuest,
		BindIP:      "127.0.0.1",
		ChunkSize:   chunkSize,
		Send:        func(protocol.MessageType, any) error { return nil },
		OnProgress: func(v TransferView) {
			if v.State == StateTransferring && v.TransferredBytes >= chunkSize && pausedOnce.CompareAndSwap(false, true) {
				go func() {
					_ = mgr.PauseTransfer(v.TransferID)
				}()
			}
		},
	})
	defer mgr.Close()
	mgr.SetRateLimit(512<<10, false)

	mgr.HandleOffer(protocol.TransferOffer{
		TransferID: "tr_cancel_clean",
		FromPeerID: 1,
		FromName:   "Host",
		TargetID:   2,
		Name:       "huge_download.bin",
		Kind:       "file",
		TotalBytes: 6 * chunkSize,
		FileCount:  1,
	})
	if err := mgr.AcceptOffer("tr_cancel_clean", dstDir); err != nil {
		t.Fatalf("AcceptOffer: %v", err)
	}
	mgr.HandleReady(protocol.TransferReady{
		TransferID:    "tr_cancel_clean",
		FromPeerID:    1,
		TargetID:      2,
		VirtualIP:     "127.0.0.1",
		Port:          srv.Port(),
		TransferToken: tok,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pv, err := mgr.WaitTransfer(ctx, "tr_cancel_clean")
	if err != nil || pv.State != StatePaused {
		t.Fatalf("expected paused state, got view=%+v err=%v", pv, err)
	}

	targetPath := filepath.Join(dstDir, "huge_download.bin")
	partPath := targetPath + ".lp-part"
	statePath := targetPath + ".lp-state"
	stateTmpPath := statePath + ".tmp"
	if _, err := os.Stat(partPath); err != nil {
		t.Fatalf("expected .lp-part to exist while paused: %v", err)
	}
	if _, err := os.Stat(statePath); err != nil {
		t.Fatalf("expected .lp-state to exist while paused: %v", err)
	}
	// Also place a stray .lp-state.tmp to verify it gets cleaned too.
	_ = os.WriteFile(stateTmpPath, []byte(`{"transfer_id":"tr_cancel_clean"}`), 0o644)

	if err := mgr.CancelTransfer("tr_cancel_clean"); err != nil {
		t.Fatalf("CancelTransfer: %v", err)
	}

	for _, p := range []string{partPath, statePath, stateTmpPath} {
		if _, err := os.Stat(p); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected %s to be cleaned up on CancelTransfer, stat err = %v", p, err)
		}
	}
	// Unrelated transfer state file must remain untouched.
	if _, err := os.Stat(otherStatePath); err != nil {
		t.Fatalf("unrelated state file was unexpectedly removed: %v", err)
	}
}

func TestResponderShortcutTouchSlidingTTLandActiveShelfDownloads(t *testing.T) {
	const chunkSize = 256 << 10
	srcDir := t.TempDir()
	writeDeterministicFile(t, filepath.Join(srcDir, "small.txt"), 4096, 10, true)
	writeDeterministicFile(t, filepath.Join(srcDir, "large.bin"), 3*chunkSize, 20, false)

	responderSC := &mockShortcut{allowDirect: true, pathKind: netstack.PathIPv4Direct}
	var (
		ownerMgr, guestMgr *Manager
		shelfMu            sync.Mutex
		items              []protocol.ShelfItem
		sawActiveShare     atomic.Bool
	)

	route := func(from uint64, mt protocol.MessageType, payload any) error {
		switch mt {
		case protocol.MsgShelfPublish:
			req := payload.(protocol.ShelfPublishRequest)
			shelfMu.Lock()
			items = append(items, req.Item)
			evt := protocol.ShelfSyncEvent{RoomCode: "R1", Items: append([]protocol.ShelfItem(nil), items...)}
			shelfMu.Unlock()
			ownerMgr.HandleShelfSync(evt)
			guestMgr.HandleShelfSync(evt)
		case protocol.MsgShelfPullRequest:
			req := payload.(protocol.ShelfPullRequest)
			req.FromPeerID = from
			go ownerMgr.HandleShelfPullRequest(req)
		case protocol.MsgShelfPullGrant:
			g := payload.(protocol.ShelfPullGrant)
			go guestMgr.HandleShelfPullGrant(g)
		case protocol.MsgTransferDone:
			d := payload.(protocol.TransferDone)
			d.FromPeerID = from
			go ownerMgr.HandleTransferDone(d)
		}
		return nil
	}

	ownerMgr = NewManager(ManagerConfig{
		LocalPeerID: 2,
		LocalName:   "GuestResponder",
		LocalRole:   protocol.RoleGuest,
		BindIP:      "127.0.0.1",
		ChunkSize:   chunkSize,
		Shortcut:    responderSC,
		Send:        func(mt protocol.MessageType, p any) error { return route(2, mt, p) },
	})
	defer ownerMgr.Close()
	ownerMgr.SetRateLimit(512<<10, false) // slow enough to sample ActiveShelfDownloads() mid-flight

	guestMgr = NewManager(ManagerConfig{
		LocalPeerID: 3,
		LocalName:   "GuestPuller",
		LocalRole:   protocol.RoleGuest,
		BindIP:      "127.0.0.1",
		ChunkSize:   chunkSize,
		Send:        func(mt protocol.MessageType, p any) error { return route(3, mt, p) },
	})
	defer guestMgr.Close()

	item, err := ownerMgr.PublishToShelf(context.Background(), srcDir, "modpack", "", false)
	if err != nil {
		t.Fatalf("PublishToShelf: %v", err)
	}

	pullID, err := guestMgr.DownloadFromShelf(item.ShareID, t.TempDir(), false)
	if err != nil {
		t.Fatalf("DownloadFromShelf: %v", err)
	}

	// Poll ActiveShelfDownloads while transfer is active.
	donePoll := make(chan struct{})
	go func() {
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-donePoll:
				return
			case <-ticker.C:
				if counts := ownerMgr.ActiveShelfDownloads(); counts[item.ShareID] >= 1 {
					sawActiveShare.Store(true)
				}
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	v, err := guestMgr.WaitTransfer(ctx, pullID)
	close(donePoll)
	if err != nil || v.State != StateCompleted {
		t.Fatalf("shelf pull failed: view=%+v err=%v", v, err)
	}

	if responderSC.touchCalls.Load() == 0 {
		t.Fatalf("expected responder Shortcut.Touch to be called while serving chunks/bundles")
	}
	if !sawActiveShare.Load() {
		t.Fatalf("expected ActiveShelfDownloads()[%q] >= 1 during active shelf download", item.ShareID)
	}
	if counts := ownerMgr.ActiveShelfDownloads(); len(counts) != 0 {
		t.Fatalf("expected ActiveShelfDownloads() empty after completion, got %v", counts)
	}

	// Verify sliding Grant TTL keeps a short-TTL grant alive across active requests and expires when idle.
	srv := NewServer(2)
	defer srv.Close()
	if _, err := srv.Serve("127.0.0.1"); err != nil {
		t.Fatalf("Serve: %v", err)
	}
	m, err := BuildManifest(context.Background(), "tr_ttl", srcDir, chunkSize)
	if err != nil {
		t.Fatalf("BuildManifest: %v", err)
	}
	tok, err := srv.RegisterGrant(Grant{
		TransferID: "tr_ttl",
		BasePath:   srcDir,
		Manifest:   m,
		TTL:        140 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("RegisterGrant: %v", err)
	}
	doManifest := func() int {
		req, _ := http.NewRequest(http.MethodGet, srv.BaseURL()+"/v1/manifest", nil)
		req.Header.Set(TransferTokenHeader, tok)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("manifest req: %v", err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	// Make 3 requests spaced 75ms apart (225ms > 140ms initial TTL): sliding TTL must keep all 3 valid!
	for i := 0; i < 3; i++ {
		time.Sleep(75 * time.Millisecond)
		if code := doManifest(); code != http.StatusOK {
			t.Fatalf("sliding TTL request %d got HTTP %d, want 200", i, code)
		}
	}
	// Now go idle past 140ms TTL -> must expire and return 401!
	time.Sleep(180 * time.Millisecond)
	if code := doManifest(); code != http.StatusUnauthorized {
		t.Fatalf("expired sliding TTL request got HTTP %d, want 401", code)
	}
}

func TestSSRFNonVirtualIPRejected(t *testing.T) {
	var httpHits atomic.Int32
	victim := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		httpHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer victim.Close()

	var victimPort uint16
	_, _ = fmt.Sscanf(victim.URL, "http://127.0.0.1:%d", &victimPort)

	// Production agent bound to virtual subnet 10.10.0.2 MUST reject loopback, LAN, public, metadata, and hostnames.
	badIPs := []string{
		"127.0.0.1",
		"::1",
		"169.254.169.254",
		"192.168.1.1",
		"8.8.8.8",
		"10.10.1.2",
		"localhost",
	}

	mgr := NewManager(ManagerConfig{
		LocalPeerID: 2,
		LocalName:   "Guest",
		LocalRole:   protocol.RoleGuest,
		BindIP:      "10.10.0.2",
		Send:        func(protocol.MessageType, any) error { return nil },
	})
	defer mgr.Close()

	for i, badIP := range badIPs {
		trID := fmt.Sprintf("tr_ssrf_ready_%d", i)
		mgr.HandleOffer(protocol.TransferOffer{
			TransferID: trID,
			FromPeerID: 9,
			FromName:   "EvilPeer",
			TargetID:   2,
			Name:       "x.txt",
			Kind:       "file",
			TotalBytes: 10,
			FileCount:  1,
		})
		if err := mgr.AcceptOffer(trID, t.TempDir()); err != nil {
			t.Fatalf("AcceptOffer: %v", err)
		}
		mgr.HandleReady(protocol.TransferReady{
			TransferID:    trID,
			FromPeerID:    9,
			TargetID:      2,
			VirtualIP:     badIP,
			Port:          victimPort,
			TransferToken: "tok",
		})

		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		v, err := mgr.WaitTransfer(ctx, trID)
		cancel()
		if err != nil {
			t.Fatalf("WaitTransfer(%s): %v", badIP, err)
		}
		if v.State != StateFailed || !strings.Contains(v.Error, "rejected non-virtual") {
			t.Fatalf("HandleReady(%q) got state=%s err=%q, want failed SSRF rejection", badIP, v.State, v.Error)
		}

		// Also verify HandleShelfPullGrant rejects the same non-virtual IP.
		shareID := fmt.Sprintf("sh_ssrf_%d", i)
		mgr.HandleShelfSync(protocol.ShelfSyncEvent{
			RoomCode: "R1",
			Items: []protocol.ShelfItem{{
				ShareID:     shareID,
				OwnerPeerID: 9,
				Name:        "x.txt",
				Kind:        "file",
				TotalBytes:  10,
				FileCount:   1,
			}},
		})
		pullID, err := mgr.DownloadFromShelf(shareID, t.TempDir(), false)
		if err != nil {
			t.Fatalf("DownloadFromShelf: %v", err)
		}
		mgr.HandleShelfPullGrant(protocol.ShelfPullGrant{
			PullID:        pullID,
			ShareID:       shareID,
			OwnerPeerID:   9,
			TargetPeerID:  2,
			VirtualIP:     badIP,
			Port:          victimPort,
			TransferToken: "tok",
		})
		ctx2, cancel2 := context.WithTimeout(context.Background(), time.Second)
		v2, err := mgr.WaitTransfer(ctx2, pullID)
		cancel2()
		if err != nil {
			t.Fatalf("WaitTransfer shelf(%s): %v", badIP, err)
		}
		if v2.State != StateFailed || !strings.Contains(v2.Error, "rejected non-virtual") {
			t.Fatalf("HandleShelfPullGrant(%q) got state=%s err=%q, want failed SSRF rejection", badIP, v2.State, v2.Error)
		}
	}

	if httpHits.Load() != 0 {
		t.Fatalf("CRITICAL: SSRF guard failed — victim HTTP server received %d requests", httpHits.Load())
	}

	// Positive checks on parseAllowedTransferIP helper.
	if _, ok := parseAllowedTransferIP("10.10.0.5", "10.10.0.2"); !ok {
		t.Fatalf("expected 10.10.0.5 to be allowed inside 10.10.0.0/24")
	}
	if _, ok := parseAllowedTransferIP("127.0.0.1", "127.0.0.1"); !ok {
		t.Fatalf("expected 127.0.0.1 to be allowed when BindIP is loopback")
	}
	if _, ok := parseAllowedTransferIP("127.0.0.1", "10.10.0.2"); ok {
		t.Fatalf("expected 127.0.0.1 to be rejected when BindIP is non-loopback")
	}
}

func TestTransientChunkAndBundleRetrySucceeds(t *testing.T) {
	const chunkSize = 256 << 10
	srcDir := t.TempDir()
	dstDir := t.TempDir()

	// 4 small files (bundle) + 1 multi-chunk file (3 chunks).
	for i := 0; i < 4; i++ {
		writeDeterministicFile(t, filepath.Join(srcDir, fmt.Sprintf("cfg_%d.toml", i)), 2048+i*100, int64(300+i), true)
	}
	writeDeterministicFile(t, filepath.Join(srcDir, "world.pak"), 3*chunkSize, 9090, false)

	manifest, err := BuildManifest(context.Background(), "tr_retry", srcDir, chunkSize)
	if err != nil {
		t.Fatalf("BuildManifest: %v", err)
	}

	realSrv := NewServer(4)
	defer realSrv.Close()
	if _, err := realSrv.Serve("127.0.0.1"); err != nil {
		t.Fatalf("Serve: %v", err)
	}
	tok, err := realSrv.RegisterGrant(Grant{
		TransferID: "tr_retry",
		BasePath:   srcDir,
		Manifest:   manifest,
	})
	if err != nil {
		t.Fatalf("RegisterGrant: %v", err)
	}

	// Flaky proxy injecting mid-stream TCP close/EOF on chunks & bundle + 503 on a chunk.
	var (
		chunk1Hits atomic.Int32
		chunk2Hits atomic.Int32
		bundleHits atomic.Int32
	)
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/chunk":
			if r.URL.Query().Get("chunk") == "1" && chunk1Hits.Add(1) <= 2 {
				// Abruptly close TCP connection (simulating /32 WG shortcut unmount mid-chunk).
				if hj, ok := w.(http.Hijacker); ok {
					conn, buf, err := hj.Hijack()
					if err == nil {
						_, _ = buf.WriteString("HTTP/1.1 200 OK\r\nContent-Length: 262144\r\n\r\npartial")
						_ = buf.Flush()
						_ = conn.Close()
						return
					}
				}
			}
			if r.URL.Query().Get("chunk") == "2" && chunk2Hits.Add(1) == 1 {
				http.Error(w, "busy", http.StatusServiceUnavailable)
				return
			}
		case "/v1/bundle":
			if bundleHits.Add(1) == 1 {
				// Forward to real server, stream only the first file entry, then abruptly kill TCP!
				req, _ := http.NewRequestWithContext(r.Context(), r.Method, realSrv.BaseURL()+r.URL.RequestURI(), r.Body)
				req.Header = r.Header.Clone()
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					http.Error(w, err.Error(), http.StatusBadGateway)
					return
				}
				defer resp.Body.Close()

				// Read just the first LPB1 entry from real server, write it, then hijack-close!
				fileIdx, data, rerr := ReadBundleEntry(resp.Body)
				if rerr == nil {
					var oneEntry bytes.Buffer
					_, _ = WriteBundleEntry(&oneEntry, fileIdx, data, false)
					if hj, ok := w.(http.Hijacker); ok {
						conn, buf, err := hj.Hijack()
						if err == nil {
							_, _ = buf.WriteString("HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\n\r\n")
							_, _ = buf.Write(oneEntry.Bytes())
							_, _ = buf.Write([]byte("LPB1")) // partial truncated next header!
							_ = buf.Flush()
							_ = conn.Close()
							return
						}
					}
				}
			}
		}

		// Proxy cleanly to realSrv.
		req, _ := http.NewRequestWithContext(r.Context(), r.Method, realSrv.BaseURL()+r.URL.RequestURI(), r.Body)
		req.Header = r.Header.Clone()
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		for k, vals := range resp.Header {
			for _, v := range vals {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	}))
	defer proxy.Close()

	client := NewClient()
	res, err := client.Pull(context.Background(), PullOptions{
		TransferID:  "tr_retry",
		BaseURL:     proxy.URL,
		Token:       tok,
		DestDir:     dstDir,
		Concurrency: 2,
	})
	if err != nil {
		t.Fatalf("Pull failed despite retries: %v", err)
	}
	if res.TransferredBytes != manifest.TotalBytes {
		t.Fatalf("TransferredBytes = %d, want %d (no duplicate counting on bundle retry)", res.TransferredBytes, manifest.TotalBytes)
	}
	if chunk1Hits.Load() < 3 || chunk2Hits.Load() < 2 || bundleHits.Load() < 2 {
		t.Fatalf("expected retries to be exercised: chunk1=%d chunk2=%d bundle=%d",
			chunk1Hits.Load(), chunk2Hits.Load(), bundleHits.Load())
	}
	assertDirMatches(t, srcDir, dstDir)
}

func TestManifestGzipBombAndInsufficientDiskSpaceRejected(t *testing.T) {
	t.Run("gzip_bomb_capped_at_32MiB", func(t *testing.T) {
		// Create a tiny gzip stream that expands to > 33 MiB of zeros/spaces.
		var compressed bytes.Buffer
		gz, _ := gzip.NewWriterLevel(&compressed, gzip.BestSpeed)
		chunk := bytes.Repeat([]byte(" "), 1<<20)
		for i := 0; i < 34; i++ {
			_, _ = gz.Write(chunk)
		}
		_ = gz.Close()
		bombPayload := compressed.Bytes()

		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Content-Encoding", "gzip")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(bombPayload)
		}))
		defer ts.Close()

		client := NewClient()
		_, err := client.FetchManifest(context.Background(), nil, ts.URL, "tok")
		if err == nil {
			t.Fatalf("expected gzip-bomb manifest (>32 MiB) to be rejected")
		}
	})

	t.Run("insufficient_disk_space_rejected_before_writes", func(t *testing.T) {
		srcFile := filepath.Join(t.TempDir(), "data.bin")
		writeDeterministicFile(t, srcFile, 64<<10, 77, false)
		manifest, err := BuildManifest(context.Background(), "tr_disk", srcFile, DefaultChunkSize)
		if err != nil {
			t.Fatalf("BuildManifest: %v", err)
		}

		srv := NewServer(2)
		defer srv.Close()
		if _, err := srv.Serve("127.0.0.1"); err != nil {
			t.Fatalf("Serve: %v", err)
		}
		tok, err := srv.RegisterGrant(Grant{
			TransferID: "tr_disk",
			BasePath:   srcFile,
			Manifest:   manifest,
		})
		if err != nil {
			t.Fatalf("RegisterGrant: %v", err)
		}

		origFn := diskSpaceFunc
		diskSpaceFunc = func(string) (uint64, error) {
			return 10 << 20, nil // 10 MiB < remaining + 64 MiB margin
		}
		t.Cleanup(func() { diskSpaceFunc = origFn })

		dstDir := t.TempDir()
		_, err = NewClient().Pull(context.Background(), PullOptions{
			TransferID: "tr_disk",
			BaseURL:    srv.BaseURL(),
			Token:      tok,
			DestDir:    dstDir,
		})
		if !errors.Is(err, ErrInsufficientDiskSpace) {
			t.Fatalf("Pull err = %v, want ErrInsufficientDiskSpace", err)
		}
		entries, _ := os.ReadDir(dstDir)
		if len(entries) != 0 {
			t.Fatalf("expected no files written when disk space check fails, found %d", len(entries))
		}
	})
}

func TestVPSRelayHardCapAndDynamicFallbackTightening(t *testing.T) {
	// 1. Unit assertions on effectiveLimit hard ceiling for RouteVPSRelay.
	const relayCap = 1 << 20
	if got := effectiveLimit(RouteVPSRelay, 50<<20, false); got != relayCap {
		t.Fatalf("effectiveLimit(VPSRelay, 50MB/s) = %d, want hard cap %d", got, relayCap)
	}
	if got := effectiveLimit(RouteVPSRelay, 0, false); got != relayCap {
		t.Fatalf("effectiveLimit(VPSRelay, unlimited) = %d, want hard cap %d", got, relayCap)
	}
	if got := effectiveLimit(RouteVPSRelay, 256<<10, false); got != 256<<10 {
		t.Fatalf("effectiveLimit(VPSRelay, 256KB/s) = %d, want %d", got, 256<<10)
	}
	if got := effectiveLimit(RouteDirectP2P, 50<<20, true); got != 50<<20 {
		t.Fatalf("effectiveLimit(DirectP2P, 50MB/s) = %d, want 50MB/s", got)
	}

	// 2. End-to-end Host<->Guest fallback from PathIPv4Direct to PathRelay mid-transfer:
	//    onTouch must re-check PeerLookup, switch badge to VPS Relay, and tighten limiter to 1 MB/s
	//    even when user set a 50 MB/s rate limit!
	const chunkSize = 256 << 10
	srcFile := filepath.Join(t.TempDir(), "fallback_test.bin")
	writeDeterministicFile(t, srcFile, 8*chunkSize, 8888, false)
	manifest, err := BuildManifest(context.Background(), "tr_relay_fb", srcFile, chunkSize)
	if err != nil {
		t.Fatalf("BuildManifest: %v", err)
	}

	srv := NewServer(2)
	defer srv.Close()
	if _, err := srv.Serve("127.0.0.1"); err != nil {
		t.Fatalf("Serve: %v", err)
	}
	// Pace sender slightly so transfer runs > 300ms and onTouch fires across chunks.
	srv.SetUploadRateLimit(1500 << 10)
	tok, err := srv.RegisterGrant(Grant{
		TransferID: "tr_relay_fb",
		BasePath:   srcFile,
		Manifest:   manifest,
	})
	if err != nil {
		t.Fatalf("RegisterGrant: %v", err)
	}

	var pathKind atomic.Int32
	pathKind.Store(int32(netstack.PathIPv4Direct))

	var (
		progMu      sync.Mutex
		sawRelay    bool
		sawRelayBdg bool
		flipped     atomic.Bool
	)
	var mgr *Manager
	mgr = NewManager(ManagerConfig{
		LocalPeerID: 2,
		LocalName:   "Guest",
		LocalRole:   protocol.RoleGuest,
		BindIP:      "127.0.0.1",
		ChunkSize:   chunkSize,
		PeerLookup: func(peerID uint64) (protocol.Role, netstack.PathKind, bool) {
			if peerID == 1 {
				return protocol.RoleHost, netstack.PathKind(pathKind.Load()), true
			}
			return "", netstack.PathUnknown, false
		},
		Send: func(protocol.MessageType, any) error { return nil },
		OnProgress: func(v TransferView) {
			if v.State == StateTransferring && v.TransferredBytes >= chunkSize && flipped.CompareAndSwap(false, true) {
				// Simulate Host<->Guest losing direct path and falling back to VPS relay mid-transfer.
				pathKind.Store(int32(netstack.PathRelay))
			}
			progMu.Lock()
			if v.Route == RouteVPSRelay {
				sawRelay = true
			}
			if strings.Contains(v.PathBadge, "VPS 中继") {
				sawRelayBdg = true
			}
			progMu.Unlock()
		},
	})
	defer mgr.Close()

	// User sets high rate limit (50 MB/s); VPS relay hard cap must still tighten to 1 MB/s upon fallback!
	mgr.SetRateLimit(50<<20, false)

	mgr.HandleOffer(protocol.TransferOffer{
		TransferID: "tr_relay_fb",
		FromPeerID: 1,
		FromName:   "Host",
		TargetID:   2,
		Name:       "fallback_test.bin",
		Kind:       "file",
		TotalBytes: 8 * chunkSize,
		FileCount:  1,
	})
	if err := mgr.AcceptOffer("tr_relay_fb", t.TempDir()); err != nil {
		t.Fatalf("AcceptOffer: %v", err)
	}
	mgr.HandleReady(protocol.TransferReady{
		TransferID:    "tr_relay_fb",
		FromPeerID:    1,
		TargetID:      2,
		VirtualIP:     "127.0.0.1",
		Port:          srv.Port(),
		TransferToken: tok,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	finalView, err := mgr.WaitTransfer(ctx, "tr_relay_fb")
	if err != nil || finalView.State != StateCompleted {
		t.Fatalf("WaitTransfer: view=%+v err=%v", finalView, err)
	}

	progMu.Lock()
	gotRelay := sawRelay
	gotBadge := sawRelayBdg
	progMu.Unlock()
	if !gotRelay || !gotBadge {
		t.Fatalf("expected live Host<->Guest fallback to RouteVPSRelay (sawRelay=%v, sawBadge=%v, finalRoute=%s, finalBadge=%q)",
			gotRelay, gotBadge, finalView.Route, finalView.PathBadge)
	}
}

func TestRouteFromPathKindEnforcesRelayAheadOfHostForwardAndTargetConflictGuard(t *testing.T) {
	// Guest<->Guest over a relayed Host MUST map to RouteVPSRelay (1 MB/s hard cap), never RouteHostForward (4 MB/s).
	if got := RouteFromPathKind(netstack.PathRelay, false, true); got != RouteVPSRelay {
		t.Fatalf("RouteFromPathKind(PathRelay, false, viaHost=true) = %s, want %s", got, RouteVPSRelay)
	}
	if got := RouteFromPathKind(netstack.PathIPv4Direct, false, true); got != RouteHostForward {
		t.Fatalf("RouteFromPathKind(PathIPv4Direct, false, viaHost=true) = %s, want %s", got, RouteHostForward)
	}

	// Concurrent downloads targeting the exact same destination directory must be rejected.
	mgr := NewManager(ManagerConfig{
		LocalPeerID: 2,
		LocalRole:   protocol.RoleGuest,
		BindIP:      "127.0.0.1",
		Send:        func(mt protocol.MessageType, p any) error { return nil },
	})
	defer mgr.Close()

	mgr.HandleShelfSync(protocol.ShelfSyncEvent{
		RoomCode: "room1",
		Items: []protocol.ShelfItem{
			{ShareID: "sh1", OwnerPeerID: 1, OwnerName: "Host", Name: "modpack", Kind: "directory", TotalBytes: 1024, FileCount: 2, RootHash: "abc"},
		},
	})
	dest := t.TempDir()
	if _, err := mgr.DownloadFromShelf("sh1", dest, true); err != nil {
		t.Fatalf("first DownloadFromShelf failed: %v", err)
	}
	if _, err := mgr.DownloadFromShelf("sh1", dest, true); err == nil {
		t.Fatalf("expected second concurrent DownloadFromShelf to same destDir to be rejected")
	}
}

func TestDirectRouteBadgeRefreshForSenderAndActiveShortcut(t *testing.T) {
	// 1. Host<->Guest with temporary PathUnknown must NOT be mislabeled as RouteHostForward ("经房主转发").
	if got := RouteFromPathKind(netstack.PathUnknown, false, false); got != RouteDirectP2P {
		t.Fatalf("RouteFromPathKind(PathUnknown, false, viaHost=false) = %s, want %s", got, RouteDirectP2P)
	}

	// 2. Guest<->Guest with an already-active /32 shortcut must report RouteShortcutDirect even for
	//    small (<50MB) files in both initialRoutePolicy and negotiateRoute.
	sc := &mockShortcut{
		allowDirect: true,
		pathKind:    netstack.PathIPv4Direct,
		active:      map[uint64]bool{3: true},
	}
	guestMgr := NewManager(ManagerConfig{
		LocalPeerID:       2,
		LocalRole:         protocol.RoleGuest,
		BindIP:            "127.0.0.1",
		Shortcut:          sc,
		ShortcutThreshold: 50 << 20,
		Send:              func(mt protocol.MessageType, p any) error { return nil },
		PeerLookup: func(peerID uint64) (protocol.Role, netstack.PathKind, bool) {
			return protocol.RoleGuest, netstack.PathRelay, true
		},
	})
	defer guestMgr.Close()

	initRoute, initPolicy := guestMgr.initialRoutePolicy(3, false)
	if initRoute != RouteShortcutDirect || !strings.Contains(initPolicy.FullBadge, "临时直连") {
		t.Fatalf("expected initialRoutePolicy to detect active shortcut, got route=%s badge=%q", initRoute, initPolicy.FullBadge)
	}
	negRoute, negPolicy := guestMgr.negotiateRoute(context.Background(), "tr_small", 3, 1024)
	if negRoute != RouteShortcutDirect || !strings.Contains(negPolicy.FullBadge, "临时直连") {
		t.Fatalf("expected negotiateRoute to reuse active shortcut for small file, got route=%s badge=%q", negRoute, negPolicy.FullBadge)
	}
	if len(sc.ensureCalls) != 0 {
		t.Fatalf("expected zero EnsureDirect punch calls when shortcut is already active, got %d", len(sc.ensureCalls))
	}

	// 3. Sender DirectionSend badge must upgrade live during upload when a direct shortcut or P2P path
	//    becomes active after SendToPeer initially saw HostForward/VPSRelay.
	var (
		pathState atomic.Int32
		scActive  atomic.Bool
		lastView  TransferView
		viewMu    sync.Mutex
	)
	pathState.Store(int32(netstack.PathRelay))
	senderSC := &mockShortcut{
		allowDirect: true,
		pathKind:    netstack.PathIPv4Direct,
		active:      map[uint64]bool{},
	}
	senderMgr := NewManager(ManagerConfig{
		LocalPeerID: 2,
		LocalRole:   protocol.RoleGuest,
		BindIP:      "127.0.0.1",
		Shortcut:    senderSC,
		Send:        func(mt protocol.MessageType, p any) error { return nil },
		PeerLookup: func(peerID uint64) (protocol.Role, netstack.PathKind, bool) {
			return protocol.RoleGuest, netstack.PathKind(pathState.Load()), true
		},
		OnProgress: func(v TransferView) {
			viewMu.Lock()
			lastView = v
			viewMu.Unlock()
		},
	})
	defer senderMgr.Close()

	srcFile := filepath.Join(t.TempDir(), "save.dat")
	writeDeterministicFile(t, srcFile, 64<<10, 77, false)
	trID, err := senderMgr.SendToPeer(context.Background(), 3, srcFile)
	if err != nil {
		t.Fatalf("SendToPeer: %v", err)
	}
	viewMu.Lock()
	initialBadge := lastView.PathBadge
	initialRoute := lastView.Route
	viewMu.Unlock()
	if initialRoute != RouteVPSRelay {
		t.Fatalf("expected initial sender route RouteVPSRelay before shortcut, got %s (%q)", initialRoute, initialBadge)
	}

	// Simulate receiver accepting and bringing up a direct /32 shortcut mid-upload.
	senderMgr.HandleAccept(protocol.TransferAccept{TransferID: trID, FromPeerID: 3, TargetID: 2})
	senderSC.mu.Lock()
	senderSC.active[3] = true
	senderSC.mu.Unlock()
	scActive.Store(true)
	_ = scActive.Load()

	senderMgr.handleServerActivity(Grant{TransferID: trID, PeerID: 3}, 32<<10)

	viewMu.Lock()
	upgradedRoute := lastView.Route
	upgradedBadge := lastView.PathBadge
	upgradedWarn := lastView.Warning
	viewMu.Unlock()
	if upgradedRoute != RouteShortcutDirect || !strings.Contains(upgradedBadge, "临时直连") || upgradedWarn != "" {
		t.Fatalf("expected sender DirectionSend route to upgrade live to RouteShortcutDirect with empty warning, got route=%s badge=%q warn=%q",
			upgradedRoute, upgradedBadge, upgradedWarn)
	}
}
