package core

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peersync"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

func TestNodeSyncProgressSubscriptionAndTaskCenterLifecycle(t *testing.T) {
	ctx := context.Background()
	clkNow := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	var clkMu sync.Mutex
	clock := func() time.Time {
		clkMu.Lock()
		defer clkMu.Unlock()
		return clkNow
	}

	a, err := Open(ctx, t.TempDir(), clock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close() })
	b, err := Open(ctx, t.TempDir(), clock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })

	if err := a.SetRemoteAccess(ctx, true, "127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	if err := b.SetRemoteAccess(ctx, true, "127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	inv, err := b.CreatePairingInvite(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.PairWithPeer(ctx, inv.URI, "", ""); err != nil {
		t.Fatal(err)
	}
	_ = b.Store().TouchPeerSeen(ctx, a.Config().NodeID, a.PeerListenAddr())

	rootA := t.TempDir()
	rootB := t.TempDir()
	libA, err := a.CreateLibrary(ctx, CreateLibraryInput{Name: "Cinema", Roots: []string{rootA}})
	if err != nil {
		t.Fatal(err)
	}
	libB, err := b.CreateLibrary(ctx, CreateLibraryInput{Name: "Cinema", Roots: []string{rootB}})
	if err != nil {
		t.Fatal(err)
	}

	payload := make([]byte, 64<<10)
	for i := range payload {
		payload[i] = byte(i * 13)
	}
	if err := os.WriteFile(filepath.Join(rootA, "SYNC-100.mp4"), payload, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := a.ScanLibrary(ctx, libA.LibraryID); err != nil {
		t.Fatal(err)
	}

	_, err = a.SetPeerLibrarySyncMode(ctx, libA.LibraryID, b.Config().NodeID, storage.SyncModeSync, libB.LibraryID, false)
	if err != nil {
		t.Fatal(err)
	}
	_, err = b.SetPeerLibrarySyncMode(ctx, libB.LibraryID, a.Config().NodeID, storage.SyncModeSync, libA.LibraryID, false)
	if err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	sawReceive := false
	sawSend := false
	unsubB := b.SubscribeSyncProgress(func(list []peersync.TransferProgress) {
		mu.Lock()
		for _, tr := range list {
			if tr.Direction == peersync.TransferDirectionReceive && tr.TotalFiles == 1 {
				sawReceive = true
			}
		}
		mu.Unlock()
	})
	defer unsubB()
	unsubA := a.SubscribeSyncProgress(func(list []peersync.TransferProgress) {
		mu.Lock()
		for _, tr := range list {
			if tr.Direction == peersync.TransferDirectionSend && tr.TotalFiles == 1 {
				sawSend = true
			}
		}
		mu.Unlock()
	})
	defer unsubA()

	if err := b.SyncPeerLibraryNow(ctx, libB.LibraryID, a.Config().NodeID); err != nil {
		t.Fatalf("SyncPeerLibraryNow: %v", err)
	}

	mu.Lock()
	gotRecv, gotSend := sawReceive, sawSend
	mu.Unlock()
	if !gotRecv {
		t.Fatal("expected SubscribeSyncProgress on receiver to observe active download")
	}
	if !gotSend {
		t.Fatal("expected SubscribeSyncProgress on sender to observe active upload")
	}

	tasks, err := b.ListTasks(ctx, 20)
	if err != nil {
		t.Fatal(err)
	}
	foundSyncTask := false
	for _, tk := range tasks {
		if tk.Kind == "sync" && tk.LibraryID == string(libB.LibraryID) && tk.Status == "completed" && tk.ProgressPct == 100 {
			foundSyncTask = true
			break
		}
	}
	if !foundSyncTask {
		t.Fatalf("expected completed sync task in receiver Task Center, got %+v", tasks)
	}

	// CancelPeerLibrarySync on idle pair is a safe no-op.
	b.CancelPeerLibrarySync(libB.LibraryID, a.Config().NodeID)
	_ = identity.ValidID(string(libB.LibraryID))
	_ = http.StatusOK
}
