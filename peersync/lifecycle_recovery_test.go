package peersync

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

func TestBilateralUnlinkOfflineReconciliationAndRemoteGuardCatchUp(t *testing.T) {
	ctx := context.Background()
	clk := newTestClock()
	a := newTestNode(t, "NodeA", clk, storage.DeviceKindDesktop, 1<<20, "linux")
	b := newTestNode(t, "NodeB", clk, storage.DeviceKindDesktop, 1<<20, "linux")
	pairNodes(t, a, b, storage.DeviceKindDesktop, storage.DeviceKindDesktop)

	libA := createLib(t, a, "Shared")
	libB := createLib(t, b, "Shared")
	seedFile(t, a, libA.LibraryID, seedFileOpts{Code: "REC-001", RelPath: "REC-001.mkv", Content: makePayload(1024, 3)})

	if _, err := a.eng.SetPeerLibraryMode(ctx, libA.LibraryID, b.id.NodeID, storage.SyncModeSync, libB.LibraryID, true); err != nil {
		t.Fatal(err)
	}
	if _, err := b.eng.SetPeerLibraryMode(ctx, libB.LibraryID, a.id.NodeID, storage.SyncModeSync, libA.LibraryID, true); err != nil {
		t.Fatal(err)
	}
	if err := b.eng.SyncPeerLibrary(ctx, libB.LibraryID, a.id.NodeID); err != nil {
		t.Fatalf("initial sync B<-A: %v", err)
	}
	if err := a.eng.SyncPeerLibrary(ctx, libA.LibraryID, b.id.NodeID); err != nil {
		t.Fatalf("initial sync A<-B: %v", err)
	}

	// 1. Remote paused_warning offline catch-up:
	// A trips local guard -> pushes paused_warning (PauseOriginNodeID = A) to B.
	if _, err := a.eng.TripLibraryGuard(ctx, libA.LibraryID, storage.GuardReasonRootMissing, "", "unmounted", "", 1, 1); err != nil {
		t.Fatal(err)
	}
	stB, _, _ := b.store.GetSyncPeerLibraryState(ctx, a.id.NodeID, libB.LibraryID)
	if stB.State != storage.SyncStatePausedWarning || stB.PauseOriginNodeID != a.id.NodeID {
		t.Fatalf("expected remote paused_warning on B owned by A, got %+v", stB)
	}
	// Take B offline so it misses A's ResumeLibrarySync push!
	stopNodeServer(t, b)
	// Confirm A's local guard NEVER auto-resumes on SyncCycle.
	_ = a.eng.SyncCycle(ctx)
	if gA, _, _ := a.store.GetSyncLibraryGuard(ctx, libA.LibraryID); !gA.Paused {
		t.Fatal("local guard on A must never auto-resume on SyncCycle")
	}
	// User manually resumes A while B is offline.
	if err := a.eng.ResumeLibrarySync(ctx, libA.LibraryID, ResumeOptions{}); err != nil {
		t.Fatalf("ResumeLibrarySync on A: %v", err)
	}
	// Bring B back online and run SyncCycle -> B reconciles remote-originated paused_warning!
	restartNodeServer(t, b)
	if err := a.store.UpsertPairedPeer(ctx, b.pairedRecord(storage.DeviceKindDesktop)); err != nil {
		t.Fatal(err)
	}
	if err := b.eng.SyncCycle(ctx); err != nil {
		t.Fatalf("B SyncCycle reconcile: %v", err)
	}
	stB, _, _ = b.store.GetSyncPeerLibraryState(ctx, a.id.NodeID, libB.LibraryID)
	if stB.State != storage.SyncStateIdle || stB.PauseReason != "" || stB.LastError != "" {
		t.Fatalf("expected B to clear stale remote paused_warning after A resumed, got %+v", stB)
	}

	// 2. Offline bilateral Sync -> Stream convergence:
	// Take A offline while B switches Sync -> Stream (push to A drops).
	stopNodeServer(t, a)
	if _, err := b.eng.SetPeerLibraryMode(ctx, libB.LibraryID, a.id.NodeID, storage.SyncModeStream, "", true); err != nil {
		t.Fatalf("B downgrade to Stream: %v", err)
	}
	// Bring A back online and run SyncPeerLibrary -> A detects B unlinked and auto-downgrades to Stream!
	restartNodeServer(t, a)
	if err := b.store.UpsertPairedPeer(ctx, a.pairedRecord(storage.DeviceKindDesktop)); err != nil {
		t.Fatal(err)
	}
	if err := a.eng.SyncPeerLibrary(ctx, libA.LibraryID, b.id.NodeID); err != nil {
		t.Fatalf("A SyncPeerLibrary offline unlink converge: %v", err)
	}
	permA, _ := a.store.GetPeerLibraryPermission(ctx, b.id.NodeID, libA.LibraryID)
	stA, _, _ := a.store.GetSyncPeerLibraryState(ctx, b.id.NodeID, libA.LibraryID)
	if permA.SyncMode != storage.SyncModeStream || stA.State != storage.SyncStateStreamOnly || stA.LastError != "" {
		t.Fatalf("expected A auto-converged to clean Stream, got perm=%+v state=%+v", permA, stA)
	}
	// Synced file on both disks remains untouched.
	if _, err := os.Stat(filepath.Join(a.rootDir, "REC-001.mkv")); err != nil {
		t.Fatalf("expected local file on A intact: %v", err)
	}
	if _, err := os.Stat(filepath.Join(b.rootDir, "REC-001.mkv")); err != nil {
		t.Fatalf("expected local file on B intact: %v", err)
	}

	// 3. ClearPeerLibraryError clears stuck SyncStateError cleanly.
	if _, err := a.eng.SetPeerLibraryMode(ctx, libA.LibraryID, b.id.NodeID, storage.SyncModeSync, libB.LibraryID, true); err != nil {
		t.Fatal(err)
	}
	if _, err := b.eng.SetPeerLibraryMode(ctx, libB.LibraryID, a.id.NodeID, storage.SyncModeSync, libA.LibraryID, true); err != nil {
		t.Fatal(err)
	}
	stErr := storage.SyncPeerLibraryState{
		NodeID:           b.id.NodeID,
		LibraryID:        libA.LibraryID,
		RemoteLibraryID:  libB.LibraryID,
		State:            storage.SyncStateError,
		InitialDedupDone: true,
		LastError:        "transient network reset",
	}
	if err := a.store.UpsertSyncPeerLibraryState(ctx, stErr); err != nil {
		t.Fatal(err)
	}
	if err := a.eng.ClearPeerLibraryError(ctx, libA.LibraryID, b.id.NodeID); err != nil {
		t.Fatalf("ClearPeerLibraryError: %v", err)
	}
	cleared, _, _ := a.store.GetSyncPeerLibraryState(ctx, b.id.NodeID, libA.LibraryID)
	if cleared.State != storage.SyncStateIdle || cleared.LastError != "" {
		t.Fatalf("expected cleared error -> Idle, got %+v", cleared)
	}
}
