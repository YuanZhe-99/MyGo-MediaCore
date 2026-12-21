package peersync

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

func parseRangeStartForTest(t *testing.T, hdr string) int64 {
	t.Helper()
	if !strings.HasPrefix(hdr, "bytes=") {
		t.Fatalf("unexpected Range header %q", hdr)
	}
	part := strings.TrimPrefix(hdr, "bytes=")
	dash := strings.IndexByte(part, '-')
	if dash <= 0 {
		t.Fatalf("unexpected Range header %q", hdr)
	}
	v, err := strconv.ParseInt(part[:dash], 10, 64)
	if err != nil {
		t.Fatalf("parse Range start %q: %v", hdr, err)
	}
	return v
}

func TestResumeEmptyInitialContentHashPreservesPart(t *testing.T) {
	ctx := context.Background()
	clk := newTestClock()
	a := newTestNode(t, "Sender", clk, storage.DeviceKindDesktop, 16<<10, "")
	b := newTestNode(t, "Receiver", clk, storage.DeviceKindDesktop, 16<<10, "")
	pairNodes(t, a, b, "", "")
	ctrB := b.attachCounter()

	libA := createLib(t, a, "Main")
	libB := createLib(t, b, "Main")
	_, _ = a.eng.SetPeerLibraryMode(ctx, libA.LibraryID, b.id.NodeID, storage.SyncModeSync, libB.LibraryID, false)
	_, _ = b.eng.SetPeerLibraryMode(ctx, libB.LibraryID, a.id.NodeID, storage.SyncModeSync, libA.LibraryID, false)

	payload := makePayload(48<<10, 0x3A)
	// Fast-hash-first scanner leaves ContentHash empty until first transfer.
	fA := seedFile(t, a, libA.LibraryID, seedFileOpts{
		Code:    "RES-001",
		RelPath: "RES-001.mp4",
		Content: payload,
		OmitSHA: true,
	})
	if fA.ContentHash != "" {
		t.Fatalf("expected empty initial ContentHash, got %q", fA.ContentHash)
	}

	// Interrupt after chunk 1 by triggering playback pause.
	ctrB.mu.Lock()
	ctrB.afterChunkHook = func(reqNum int) {
		if reqNum == 1 {
			b.playing.Store(true)
		}
	}
	ctrB.mu.Unlock()

	if err := b.eng.SyncPeerLibrary(ctx, libB.LibraryID, a.id.NodeID); err != nil {
		t.Fatalf("first SyncPeerLibrary: %v", err)
	}
	if st, _, _ := b.store.GetSyncPeerLibraryState(ctx, a.id.NodeID, libB.LibraryID); st.State != storage.SyncStatePaused {
		t.Fatalf("expected paused state after chunk 1, got %q", st.State)
	}
	// Sender should now have persisted full SHA-256 into media_files.content_hash.
	refetchedA, err := a.store.GetSyncMediaFile(ctx, fA.FileID)
	if err != nil || refetchedA.ContentHash == "" {
		t.Fatalf("expected sender to backfill ContentHash on chunk 0, got %+v err=%v", refetchedA, err)
	}

	// Resume playback off and continue sync.
	ctrB.mu.Lock()
	ctrB.afterChunkHook = nil
	ctrB.mu.Unlock()
	b.playing.Store(false)

	if err := b.eng.SyncPeerLibrary(ctx, libB.LibraryID, a.id.NodeID); err != nil {
		t.Fatalf("second SyncPeerLibrary: %v", err)
	}

	got, err := os.ReadFile(filepath.Join(b.rootDir, "RES-001.mp4"))
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("expected intact resumed file, err=%v len=%d", err, len(got))
	}

	ctrB.mu.Lock()
	ranges := append([]string(nil), ctrB.downloadRanges...)
	ctrB.mu.Unlock()
	if len(ranges) != 3 {
		t.Fatalf("expected exactly 3 Range chunks across pause+resume (no restart from 0), got %d: %v", len(ranges), ranges)
	}
	if !strings.HasPrefix(ranges[1], "bytes=16384-") {
		t.Fatalf("expected chunk 2 to resume at byte 16384, got %v", ranges)
	}
}

func TestStartInitialSyncInterruptedResumesWithoutStaleDeadlock(t *testing.T) {
	ctx := context.Background()
	clk := newTestClock()
	a := newTestNode(t, "PC-A", clk, storage.DeviceKindDesktop, 16<<10, "")
	b := newTestNode(t, "PC-B", clk, storage.DeviceKindDesktop, 16<<10, "")
	pairNodes(t, a, b, "", "")
	ctrB := b.attachCounter()

	libA := createLib(t, a, "Shared")
	libB := createLib(t, b, "Shared")
	_, _ = a.eng.SetPeerLibraryMode(ctx, libA.LibraryID, b.id.NodeID, storage.SyncModeSync, libB.LibraryID, false)
	_, _ = b.eng.SetPeerLibraryMode(ctx, libB.LibraryID, a.id.NodeID, storage.SyncModeSync, libA.LibraryID, false)

	payloadA := makePayload(48<<10, 0x5C)
	seedFile(t, a, libA.LibraryID, seedFileOpts{Code: "INI-001", RelPath: "INI-001.mp4", Content: payloadA, OmitSHA: true})
	seedFile(t, b, libB.LibraryID, seedFileOpts{Code: "INI-002", RelPath: "INI-002.mp4", Content: makePayload(16<<10, 0x6D)})

	plan, err := b.eng.PlanInitialSync(ctx, libB.LibraryID, a.id.NodeID, PlanModeMerge, storage.EncodeDiffRetainLocal, libA.LibraryID)
	if err != nil {
		t.Fatalf("PlanInitialSync: %v", err)
	}

	// Interrupt StartInitialSync on chunk 2 via context cancellation (so chunk 1 is
	// guaranteed written to .part before cancellation fires).
	runCtx, cancel := context.WithCancel(ctx)
	ctrB.mu.Lock()
	ctrB.afterChunkHook = func(reqNum int) {
		if reqNum == 2 {
			cancel()
		}
	}
	ctrB.mu.Unlock()

	if err := b.eng.StartInitialSync(runCtx, libB.LibraryID, a.id.NodeID, plan.PlanID); err == nil {
		t.Fatal("expected StartInitialSync to return cancellation error on chunk 2")
	}

	// Local initial alignment already finished; InitialDedupDone must already be true
	// and state must not stay stuck at initial_sync.
	stAfterCancel, _, _ := b.store.GetSyncPeerLibraryState(ctx, a.id.NodeID, libB.LibraryID)
	if !stAfterCancel.InitialDedupDone {
		t.Fatalf("expected InitialDedupDone=true before file transfers so interrupted initial sync resumes, got %+v", stAfterCancel)
	}
	if stAfterCancel.State == storage.SyncStateInitialSync || stAfterCancel.State == storage.SyncStateSyncing {
		t.Fatalf("expected cancelled initial sync to leave active syncing state, got %q", stAfterCancel.State)
	}

	ctrB.mu.Lock()
	ctrB.afterChunkHook = nil
	resumedIdx := len(ctrB.downloadRanges)
	ctrB.mu.Unlock()

	if err := b.eng.SyncPeerLibrary(ctx, libB.LibraryID, a.id.NodeID); err != nil {
		t.Fatalf("resume SyncPeerLibrary after interrupted StartInitialSync: %v", err)
	}
	if st, _, _ := b.store.GetSyncPeerLibraryState(ctx, a.id.NodeID, libB.LibraryID); st.State != storage.SyncStateIdle {
		t.Fatalf("expected idle after resume, got %+v", st)
	}
	got, err := os.ReadFile(filepath.Join(b.rootDir, "INI-001.mp4"))
	if err != nil || !bytes.Equal(got, payloadA) {
		t.Fatalf("expected intact INI-001.mp4 after resume, err=%v len=%d", err, len(got))
	}
	ctrB.mu.Lock()
	ranges := append([]string(nil), ctrB.downloadRanges...)
	ctrB.mu.Unlock()
	if len(ranges) <= resumedIdx {
		t.Fatalf("expected resumed Range request after cancellation, got %v", ranges)
	}
	if start := parseRangeStartForTest(t, ranges[resumedIdx]); start < 16384 {
		t.Fatalf("expected resumed Range to start >= 16384 (not 0), got %q in %v", ranges[resumedIdx], ranges)
	}
}

func TestSyncLiveProgressReceiveAndSend(t *testing.T) {
	ctx := context.Background()
	clk := newTestClock()
	a := newTestNode(t, "Sender", clk, storage.DeviceKindDesktop, 16<<10, "")
	b := newTestNode(t, "Receiver", clk, storage.DeviceKindDesktop, 16<<10, "")
	defer a.eng.Close()
	defer b.eng.Close()
	pairNodes(t, a, b, "", "")

	var recvMu, sendMu sync.Mutex
	var recvEvents, sendEvents [][]TransferProgress
	b.eng.opts.OnProgress = func(list []TransferProgress) {
		recvMu.Lock()
		recvEvents = append(recvEvents, append([]TransferProgress(nil), list...))
		recvMu.Unlock()
	}
	a.eng.opts.OnProgress = func(list []TransferProgress) {
		sendMu.Lock()
		sendEvents = append(sendEvents, append([]TransferProgress(nil), list...))
		sendMu.Unlock()
	}

	libA := createLib(t, a, "Main")
	libB := createLib(t, b, "Main")
	_, _ = a.eng.SetPeerLibraryMode(ctx, libA.LibraryID, b.id.NodeID, storage.SyncModeSync, libB.LibraryID, false)
	_, _ = b.eng.SetPeerLibraryMode(ctx, libB.LibraryID, a.id.NodeID, storage.SyncModeSync, libA.LibraryID, false)

	seedFile(t, a, libA.LibraryID, seedFileOpts{Code: "PRG-001", RelPath: "sub/PRG-001.mp4", Content: makePayload(48<<10, 0x11)})
	seedFile(t, a, libA.LibraryID, seedFileOpts{Code: "PRG-002", RelPath: "sub/PRG-002.mp4", Content: makePayload(32<<10, 0x22)})

	ctrB := b.attachCounter()
	ctrB.mu.Lock()
	ctrB.afterChunkHook = func(int) { clk.Advance(300 * time.Millisecond) }
	ctrB.mu.Unlock()

	if err := b.eng.SyncPeerLibrary(ctx, libB.LibraryID, a.id.NodeID); err != nil {
		t.Fatalf("SyncPeerLibrary: %v", err)
	}

	// Receiver should have reported batch totals, basename-only file names, and cleared at end.
	recvMu.Lock()
	rCopy := append([][]TransferProgress(nil), recvEvents...)
	recvMu.Unlock()
	sawBatch := false
	sawVerifying := false
	for _, snap := range rCopy {
		for _, tr := range snap {
			if tr.Direction != TransferDirectionReceive {
				t.Fatalf("unexpected receiver direction %q", tr.Direction)
			}
			if strings.Contains(tr.CurrentFile, "/") || strings.Contains(tr.CurrentFile, `\`) {
				t.Fatalf("CurrentFile leaked path separator: %q", tr.CurrentFile)
			}
			if tr.TotalFiles == 2 && tr.TotalBytes == 80<<10 && tr.Percent >= 0 {
				sawBatch = true
			}
			if tr.Phase == TransferPhaseVerifying {
				sawVerifying = true
			}
		}
	}
	if !sawBatch {
		t.Fatalf("receiver never emitted batch progress (2 files, 80 KiB): %+v", rCopy)
	}
	if !sawVerifying {
		t.Fatalf("receiver never emitted verifying phase: %+v", rCopy)
	}
	if rem := b.eng.ActiveTransfers(); len(rem) != 0 {
		t.Fatalf("expected receiver ActiveTransfers empty after finish, got %+v", rem)
	}

	// Sender should have observed outbound sending progress carrying batch hint totals.
	sendMu.Lock()
	sCopy := append([][]TransferProgress(nil), sendEvents...)
	sendMu.Unlock()
	sawSend := false
	for _, snap := range sCopy {
		for _, tr := range snap {
			if tr.Direction == TransferDirectionSend && tr.TotalFiles == 2 && tr.TotalBytes == 80<<10 && tr.CurrentFile != "" {
				sawSend = true
			}
			if strings.Contains(tr.CurrentFile, "/") || strings.Contains(tr.CurrentFile, `\`) {
				t.Fatalf("sender CurrentFile leaked path separator: %q", tr.CurrentFile)
			}
		}
	}
	if !sawSend {
		t.Fatalf("sender never emitted outbound progress with batch totals: %+v", sCopy)
	}

	// After sendProgressIdleTTL elapses on controllable clock, sender clears cleanly.
	clk.Advance(sendProgressIdleTTL + time.Second)
	if rem := a.eng.ActiveTransfers(); len(rem) != 0 {
		t.Fatalf("expected sender ActiveTransfers expired after idle TTL, got %+v", rem)
	}
}
