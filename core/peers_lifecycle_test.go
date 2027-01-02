package core

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/peersync"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// TestPairCommitWindow holds the initiator's storage gate after the receiver has
// saved its peer. An independent reverse probe must not revoke the new pairing.
func TestPairCommitWindow(t *testing.T) {
	// Instrumented SQLite migrations for both nodes can outlast the pairing window.
	setup, stop := context.WithTimeout(t.Context(), time.Minute)
	defer stop()
	open := func() *Node {
		n, err := Open(setup, t.TempDir(), nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = n.Close() })
		if err := n.SetRemoteAccess(setup, true, "127.0.0.1:0"); err != nil {
			t.Fatal(err)
		}
		return n
	}
	a, b := open(), open()
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	inv, err := a.CreatePairingInvite(ctx)
	if err != nil {
		t.Fatal(err)
	}
	aID, bID := a.Config().NodeID, b.Config().NodeID
	paired := make(chan error, 1)
	err = b.Store().RetryUnpairedCleanup(ctx, aID, func() error {
		go func() { _, err := b.PairWithPeer(ctx, inv.PeerAddr, inv.Code, inv.CertSHA256); paired <- err }()
		for {
			if _, err := a.Store().GetPairedPeer(ctx, bID); err == nil {
				break
			}
			select {
			case err := <-paired:
				t.Fatalf("pair returned before commit: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(5 * time.Millisecond):
			}
		}
		if _, err := a.ProbePeer(ctx, bID); err == nil {
			t.Error("uncommitted peer was allowed access")
		}
		if _, err := a.Store().GetPairedPeer(ctx, bID); err != nil {
			t.Errorf("reverse probe removed a pending pairing: %v", err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err = <-paired; err != nil {
		t.Fatal(err)
	}
	if _, err := a.ProbePeer(ctx, bID); err != nil {
		t.Fatalf("receiver did not retain trust: %v", err)
	}
	if _, err := b.ProbePeer(ctx, aID); err != nil {
		t.Fatalf("initiator did not retain trust: %v", err)
	}
}

func pairTwoCoreNodes(t *testing.T, ctx context.Context, a, b *Node) {
	t.Helper()
	inv, err := a.CreatePairingInvite(ctx)
	if err != nil {
		t.Fatalf("CreatePairingInvite: %v", err)
	}
	if _, err := b.PairWithPeer(ctx, inv.URI, inv.Code, inv.CertSHA256); err != nil {
		t.Fatalf("PairWithPeer: %v", err)
	}
}

func seedCoreVideoFile(t *testing.T, ctx context.Context, n *Node, libID identity.LibraryID, root, name string, payload []byte) identity.MediaFile {
	t.Helper()
	abs := filepath.Join(root, name)
	if err := os.WriteFile(abs, payload, 0o600); err != nil {
		t.Fatal(err)
	}
	wk, _, mf, err := n.RegisterWork(ctx, RegisterWorkInput{
		LibraryID:    libID,
		RawCode:      "SYN-100",
		Title:        "Lifecycle Test",
		EditionLabel: "Standard",
		CutKind:      identity.CutStandard,
		DurationMs:   60000,
		RootPath:     root,
		RelPath:      name,
		VideoCodec:   "h264",
		AudioCodec:   "aac",
		Container:    "mkv",
		SizeBytes:    int64(len(payload)),
		Source:       storage.SourceUser,
	})
	if err != nil {
		t.Fatalf("RegisterWork: %v", err)
	}
	_ = wk
	return mf
}

func TestSymmetricUnpairRePairSessionResetAndErrorRecovery(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 24, 21, 30, 0, 0, time.UTC)
	clk := func() time.Time { return now }

	dirA := t.TempDir()
	nodeA, err := Open(ctx, dirA, clk)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = nodeA.Close() })
	dirB := t.TempDir()
	nodeB, err := Open(ctx, dirB, clk)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if nodeB != nil {
			_ = nodeB.Close()
		}
	})

	if err := nodeA.SetDisplayName(ctx, "PC-Alpha"); err != nil {
		t.Fatal(err)
	}
	if err := nodeB.SetDisplayName(ctx, "PC-Beta"); err != nil {
		t.Fatal(err)
	}
	if err := nodeA.SetRemoteAccess(ctx, true, "127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	if err := nodeB.SetRemoteAccess(ctx, true, "127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}

	rootA := t.TempDir()
	rootB := t.TempDir()
	libA, err := nodeA.CreateLibrary(ctx, CreateLibraryInput{Name: "Main", Roots: []string{rootA}})
	if err != nil {
		t.Fatal(err)
	}
	libB, err := nodeB.CreateLibrary(ctx, CreateLibraryInput{Name: "Main", Roots: []string{rootB}})
	if err != nil {
		t.Fatal(err)
	}
	payload := make([]byte, 4096)
	for i := range payload {
		payload[i] = byte((i*31 + 7) & 0xff)
	}
	seedCoreVideoFile(t, ctx, nodeA, libA.LibraryID, rootA, "SYN-100.mkv", payload)

	idA := nodeA.Config().NodeID
	idB := nodeB.Config().NodeID

	var (
		revokedMu   sync.Mutex
		revokedBy   []string
		revokedDone = make(chan struct{}, 4)
	)
	attachRevokedNotifier := func(n *Node) {
		n.SetPeerRevokedNotifier(func(_ identity.NodeID, displayName string) {
			revokedMu.Lock()
			revokedBy = append(revokedBy, displayName)
			revokedMu.Unlock()
			select {
			case revokedDone <- struct{}{}:
			default:
			}
		})
	}
	attachRevokedNotifier(nodeB)

	// 1. Pair and establish two-way sync via Request -> Accept; sync file A -> B.
	pairTwoCoreNodes(t, ctx, nodeA, nodeB)
	req, err := nodeA.RequestPeerLibrarySync(ctx, libA.LibraryID, idB)
	if err != nil {
		t.Fatalf("RequestPeerLibrarySync: %v", err)
	}
	if _, err := nodeB.AcceptSyncLibraryRequest(ctx, req.RequestID, libB.LibraryID); err != nil {
		t.Fatalf("AcceptSyncLibraryRequest: %v", err)
	}
	if err := nodeB.SyncPeerLibraryNow(ctx, libB.LibraryID, idA); err != nil {
		t.Fatalf("initial B->A sync: %v", err)
	}
	if _, err := os.Stat(filepath.Join(rootB, "SYN-100.mkv")); err != nil {
		t.Fatalf("expected synced file on B: %v", err)
	}

	// 2. DowngradePeerAllSyncToStream switches BOTH sides to Stream cleanly while staying paired.
	cnt, err := nodeA.DowngradePeerAllSyncToStream(ctx, idB)
	if err != nil || cnt != 1 {
		t.Fatalf("DowngradePeerAllSyncToStream: cnt=%d err=%v", cnt, err)
	}
	permB, err := nodeB.Store().GetPeerLibraryPermission(ctx, idA, libB.LibraryID)
	if err != nil || permB.SyncMode != storage.SyncModeStream {
		t.Fatalf("expected B bilaterally downgraded to stream, got perm=%+v err=%v", permB, err)
	}
	// Re-bind sync cleanly from B -> A without error.
	req2, err := nodeB.RequestPeerLibrarySync(ctx, libB.LibraryID, idA)
	if err != nil {
		t.Fatalf("re-request from B after bilateral downgrade: %v", err)
	}
	if _, err := nodeA.AcceptSyncLibraryRequest(ctx, req2.RequestID, libA.LibraryID); err != nil {
		t.Fatalf("re-accept on A: %v", err)
	}
	plan, err := nodeA.PlanInitialSync(ctx, libA.LibraryID, idB, peersync.PlanModeMerge, storage.EncodeDiffRetainLocal, libB.LibraryID)
	if err != nil {
		t.Fatalf("PlanInitialSync after re-bind: %v", err)
	}
	if plan.IdenticalCount != 1 || plan.SendCount != 0 || plan.RecvCount != 0 {
		t.Fatalf("expected 0-byte identical match on re-bind, got %+v", plan)
	}
	if err := nodeA.StartInitialSync(ctx, libA.LibraryID, idB, plan.PlanID); err != nil {
		t.Fatalf("StartInitialSync: %v", err)
	}

	// 3. Online symmetric unpair: A revokes B -> B immediately removes A and preserves synced file on disk.
	if err := nodeA.RevokePeer(ctx, idB); err != nil {
		t.Fatalf("RevokePeer online: %v", err)
	}
	select {
	case <-revokedDone:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for symmetric unpair notification on B")
	}
	if peersB, _ := nodeB.Store().ListPairedPeers(ctx); len(peersB) != 0 {
		t.Fatalf("expected B to have 0 paired peers after online symmetric unpair, got %+v", peersB)
	}
	if _, err := os.Stat(filepath.Join(rootB, "SYN-100.mkv")); err != nil {
		t.Fatalf("synced file must stay on B disk after unpair: %v", err)
	}

	// 4. Offline unilateral unpair -> B retains stale Sync mode -> Re-pair resets BOTH sides cleanly!
	pairTwoCoreNodes(t, ctx, nodeA, nodeB)
	req3, err := nodeA.RequestPeerLibrarySync(ctx, libA.LibraryID, idB)
	if err != nil {
		t.Fatalf("req3: %v", err)
	}
	if _, err := nodeB.AcceptSyncLibraryRequest(ctx, req3.RequestID, libB.LibraryID); err != nil {
		t.Fatalf("accept3: %v", err)
	}
	plan3, err := nodeA.PlanInitialSync(ctx, libA.LibraryID, idB, peersync.PlanModeMerge, storage.EncodeDiffRetainLocal, libB.LibraryID)
	if err != nil {
		t.Fatalf("plan3: %v", err)
	}
	if err := nodeA.StartInitialSync(ctx, libA.LibraryID, idB, plan3.PlanID); err != nil {
		t.Fatalf("start3: %v", err)
	}
	// Shut B down completely so no background sync goroutines remain active while A revokes B.
	if err := nodeB.SetRemoteAccess(ctx, false, ""); err != nil {
		t.Fatal(err)
	}
	if err := nodeB.Close(); err != nil {
		t.Fatalf("close B for offline unpair step 4: %v", err)
	}
	nodeB = nil
	if err := nodeA.RevokePeer(ctx, idB); err != nil {
		t.Fatalf("A offline RevokePeer: %v", err)
	}
	nodeB, err = Open(ctx, dirB, clk)
	if err != nil {
		t.Fatalf("reopen B for step 4: %v", err)
	}
	attachRevokedNotifier(nodeB)
	// Confirm B still has stale Sync permission persisted on disk before re-pairing.
	if pStale, _ := nodeB.Store().GetPeerLibraryPermission(ctx, idA, libB.LibraryID); pStale.SyncMode != storage.SyncModeSync {
		t.Fatalf("precondition failed: expected B to still hold stale sync permission while offline, got %+v", pStale)
	}
	// Bring B back online and immediately re-pair (without manually removing sync on B!).
	if err := nodeB.SetRemoteAccess(ctx, true, "127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	pairTwoCoreNodes(t, ctx, nodeA, nodeB)

	// Both sides MUST be symmetrically reset to clean Stream with zero stale sync state!
	pA, _ := nodeA.Store().GetPeerLibraryPermission(ctx, idB, libA.LibraryID)
	pB, _ := nodeB.Store().GetPeerLibraryPermission(ctx, idA, libB.LibraryID)
	if pA.SyncMode != storage.SyncModeStream || pA.RemoteLibraryID != "" {
		t.Fatalf("expected A cleanly reset to stream on re-pair, got %+v", pA)
	}
	if pB.SyncMode != storage.SyncModeStream || pB.RemoteLibraryID != "" {
		t.Fatalf("expected B cleanly reset to stream on re-pair (no stale sync!), got %+v", pB)
	}
	if _, hasStateB, _ := nodeB.Store().GetSyncPeerLibraryState(ctx, idA, libB.LibraryID); hasStateB {
		t.Fatalf("expected B's stale sync_peer_library_state cleared on re-pair")
	}
	// Either side can now immediately initiate Sync without having to manually remove sync on B first!
	req4, err := nodeB.RequestPeerLibrarySync(ctx, libB.LibraryID, idA)
	if err != nil {
		t.Fatalf("RequestPeerLibrarySync from B right after re-pair: %v", err)
	}
	if _, err := nodeA.AcceptSyncLibraryRequest(ctx, req4.RequestID, libA.LibraryID); err != nil {
		t.Fatalf("AcceptSyncLibraryRequest on A right after re-pair: %v", err)
	}
	plan4, err := nodeB.PlanInitialSync(ctx, libB.LibraryID, idA, peersync.PlanModeMerge, storage.EncodeDiffRetainLocal, libA.LibraryID)
	if err != nil {
		t.Fatalf("PlanInitialSync right after re-pair: %v", err)
	}
	if plan4.IdenticalCount != 1 || plan4.SendCount != 0 || plan4.RecvCount != 0 {
		t.Fatalf("expected 0-byte dedup match after re-pair, got %+v", plan4)
	}

	// 5. Offline unilateral unpair -> B is powered off while A revokes B -> B wakes up and probes A -> pinned 403 peer_revoked auto-cleans B.
	if err := nodeB.SetRemoteAccess(ctx, false, ""); err != nil {
		t.Fatal(err)
	}
	if err := nodeB.Close(); err != nil {
		t.Fatalf("close B for offline unpair step 5: %v", err)
	}
	nodeB = nil
	if err := nodeA.RevokePeer(ctx, idB); err != nil {
		t.Fatal(err)
	}
	nodeB, err = Open(ctx, dirB, clk)
	if err != nil {
		t.Fatalf("reopen B for step 5: %v", err)
	}
	attachRevokedNotifier(nodeB)
	for len(revokedDone) > 0 {
		<-revokedDone
	}
	if _, err := nodeB.ProbePeer(ctx, idA); !errors.Is(err, peer.ErrPeerRevoked) {
		t.Fatalf("expected ErrPeerRevoked on ProbePeer after remote revoke, got %v", err)
	}
	select {
	case <-revokedDone:
	case <-time.After(2 * time.Second):
		t.Fatal("expected PeerRevokedNotifier callback on B after pinned 403 peer_revoked")
	}
	if peersB, _ := nodeB.Store().ListPairedPeers(ctx); len(peersB) != 0 {
		t.Fatalf("expected B to auto-remove revoked peer A on pinned 403, got %+v", peersB)
	}
}

func TestTaskDismissalReviewConflictClearAndOrphanedGuardPruning(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 24, 21, 45, 0, 0, time.UTC)
	clk := func() time.Time { return now }

	n, err := Open(ctx, t.TempDir(), clk)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })

	root := t.TempDir()
	lib, err := n.CreateLibrary(ctx, CreateLibraryInput{Name: "Vault", Roots: []string{root}})
	if err != nil {
		t.Fatal(err)
	}
	mf := seedCoreVideoFile(t, ctx, n, lib.LibraryID, root, "SYN-100.mkv", []byte("conflict-payload"))
	smf, err := n.Store().GetSyncMediaFile(ctx, mf.FileID)
	if err != nil {
		t.Fatal(err)
	}

	peerID := identity.NewNodeID()
	if err := n.Store().UpsertPairedPeer(ctx, storage.PairedPeer{
		NodeID:      peerID,
		DisplayName: "Remote-Mac",
		Address:     "127.0.0.1:42891",
		CertSHA256:  "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
		DeviceKind:  storage.DeviceKindDesktop,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := n.Store().SetPeerLibrarySyncMode(ctx, peerID, lib.LibraryID, storage.SyncModeSync, lib.LibraryID, "grp-1", true); err != nil {
		t.Fatal(err)
	}

	// 1. Sync path conflict review item + deferred op -> DismissReviewItem clears SyncStateConflict!
	ck := "path_conflict:" + string(lib.LibraryID) + ":" + smf.SyncFileID + ":abcd"
	if err := n.Store().UpsertSyncDeferredOp(ctx, storage.SyncDeferredOp{
		LibraryID:  lib.LibraryID,
		SyncFileID: smf.SyncFileID,
		PeerNodeID: peerID,
		OpKind:     "move",
		Reason:     peersync.DeferredReasonPathConflict,
	}); err != nil {
		t.Fatal(err)
	}
	if err := n.Store().UpsertSyncPeerLibraryState(ctx, storage.SyncPeerLibraryState{
		NodeID:           peerID,
		LibraryID:        lib.LibraryID,
		RemoteLibraryID:  lib.LibraryID,
		State:            storage.SyncStateConflict,
		InitialDedupDone: true,
		ConflictCount:    1,
	}); err != nil {
		t.Fatal(err)
	}
	rv, err := n.Store().UpsertReviewItemByConflictKey(ctx, storage.ReviewItem{
		MediaID:     mf.MediaID,
		LibraryID:   lib.LibraryID,
		Kind:        peersync.ReviewKindPathConflict,
		Summary:     "Sync path_conflict",
		Status:      "pending",
		ConflictKey: ck,
		NodeID:      n.Config().NodeID,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := n.DismissReviewItem(ctx, rv.ReviewID); err != nil {
		t.Fatalf("DismissReviewItem: %v", err)
	}
	stAfter, _, err := n.Store().GetSyncPeerLibraryState(ctx, peerID, lib.LibraryID)
	if err != nil {
		t.Fatal(err)
	}
	if stAfter.State != storage.SyncStateIdle || stAfter.ConflictCount != 0 {
		t.Fatalf("expected SyncStateIdle & 0 conflicts after dismissing conflict review, got %+v", stAfter)
	}

	// 2. Task Center: DismissTask & ClearAttentionTasks remove failed/needs_attention while protecting running tasks.
	tFail, err := n.Store().CreateTask(ctx, storage.TaskRecord{Kind: "sync", Title: "Sync · Vault", Detail: "timeout", Status: "failed", LibraryID: string(lib.LibraryID)})
	if err != nil {
		t.Fatal(err)
	}
	tAtt, err := n.Store().CreateTask(ctx, storage.TaskRecord{Kind: "sync", Title: "Sync paused · Vault", Detail: "root_missing", Status: "needs_attention", LibraryID: string(lib.LibraryID)})
	if err != nil {
		t.Fatal(err)
	}
	tRun, err := n.Store().CreateTask(ctx, storage.TaskRecord{Kind: "scan", Title: "Scanning", Status: "running", LibraryID: string(lib.LibraryID)})
	if err != nil {
		t.Fatal(err)
	}
	if err := n.DismissTask(ctx, tRun.TaskID); err == nil {
		t.Fatal("expected dismissing a running task to fail")
	}
	if err := n.DismissTask(ctx, tFail.TaskID); err != nil {
		t.Fatalf("DismissTask(failed): %v", err)
	}
	if err := n.ClearAttentionTasks(ctx); err != nil {
		t.Fatalf("ClearAttentionTasks: %v", err)
	}
	tasks, err := n.ListTasks(ctx, 20)
	if err != nil {
		t.Fatal(err)
	}
	for _, tk := range tasks {
		if tk.TaskID == tFail.TaskID || tk.TaskID == tAtt.TaskID {
			t.Fatalf("expected failed/attention task cleared, still found %+v", tk)
		}
	}

	// 3. DeleteLibraryWithGuard creates library_removed guard referencing peerID -> RevokePeer prunes orphaned guard!
	if _, err := n.DeleteLibrary(ctx, lib.LibraryID, "user removed"); err != nil {
		t.Fatalf("DeleteLibrary: %v", err)
	}
	if guards, _ := n.ListSyncLibraryGuards(ctx, true); len(guards) != 1 {
		t.Fatalf("expected 1 paused library_removed guard before revoking peer, got %+v", guards)
	}
	if err := n.RevokePeer(ctx, peerID); err != nil {
		t.Fatalf("RevokePeer: %v", err)
	}
	if guards, _ := n.ListSyncLibraryGuards(ctx, true); len(guards) != 0 {
		t.Fatalf("expected orphaned library_removed guard pruned after revoking sole peer, got %+v", guards)
	}
}
