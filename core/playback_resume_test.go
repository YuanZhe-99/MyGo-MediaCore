package core

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/backup"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/resolver"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

func TestCrossDeviceSameTimelineProgressResolutionAndLiveArgs(t *testing.T) {
	// 1. Verify FFmpeg live-stream args place -ss strictly before -i when startMs > 0.
	args := peer.BuildFFmpegLiveArgsAt("movie.mkv", resolver.ModeLiveTranscode, 720, 0, 45250)
	ssIdx, inIdx := -1, -1
	for i := 0; i+1 < len(args); i++ {
		if args[i] == "-ss" && args[i+1] == "45.250" {
			ssIdx = i
		}
		if args[i] == "-i" && args[i+1] == "movie.mkv" {
			inIdx = i
		}
	}
	if ssIdx < 0 || inIdx < 0 || ssIdx > inIdx {
		t.Fatalf("expected -ss 45.250 before -i movie.mkv, got %v", args)
	}
	argsZero := peer.BuildFFmpegLiveArgsAt("movie.mkv", resolver.ModeDirectStream, 0, 0, 0)
	for _, a := range argsZero {
		if a == "-ss" {
			t.Fatalf("expected no -ss when startMs == 0, got %v", argsZero)
		}
	}

	// 2. Verify two paired Stream-mode nodes with independently registered random
	// EditionIDs resolve synced same-timeline progress without leaking across
	// distinct cuts.
	ctx := context.Background()
	now := time.Date(2026, 12, 24, 22, 30, 0, 0, time.UTC)
	clk := func() time.Time { return now }

	nodeA, err := Open(ctx, t.TempDir(), clk)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = nodeA.Close() })
	nodeB, err := Open(ctx, t.TempDir(), clk)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = nodeB.Close() })

	if err := nodeA.SetRemoteAccess(ctx, true, "127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	if err := nodeB.SetRemoteAccess(ctx, true, "127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}

	rootA := t.TempDir()
	rootB := t.TempDir()
	libA, err := nodeA.CreateLibrary(ctx, CreateLibraryInput{Name: "LibA", Roots: []string{rootA}})
	if err != nil {
		t.Fatal(err)
	}
	libB, err := nodeB.CreateLibrary(ctx, CreateLibraryInput{Name: "LibB", Roots: []string{rootB}})
	if err != nil {
		t.Fatal(err)
	}

	if err := os.WriteFile(filepath.Join(rootA, "RES-200.mp4"), []byte("a"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(rootB, "RES-200.mkv"), []byte("b"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(rootB, "RES-200-DC.mkv"), []byte("dc"), 0o600); err != nil {
		t.Fatal(err)
	}

	sharedMid, err := identity.MediaIDForCode(identity.NamespaceStandard, "RES-200")
	if err != nil {
		t.Fatal(err)
	}
	seedSharedEdition := func(n *Node, libID identity.LibraryID, root, rel, label, cut string, durMs int64, vcodec, container string) identity.Edition {
		t.Helper()
		w, uerr := n.Store().UpsertWork(ctx, storage.WorkMetadataUpdate{
			MediaID:   sharedMid,
			Namespace: identity.NamespaceStandard,
			Code:      "RES-200",
			RawCodes:  []string{"RES-200"},
			Title:     "Resume Test",
			Source:    storage.SourceUser,
		})
		if uerr != nil {
			t.Fatal(uerr)
		}
		ed, eerr := n.Store().AddEdition(ctx, identity.Edition{
			MediaID:    w.MediaID,
			Label:      label,
			CutKind:    cut,
			DurationMs: durMs,
		})
		if eerr != nil {
			t.Fatal(eerr)
		}
		if _, ferr := n.Store().AddMediaFile(ctx, identity.MediaFile{
			MediaID:    w.MediaID,
			EditionID:  ed.EditionID,
			LibraryID:  libID,
			RootPath:   root,
			RelPath:    rel,
			SizeBytes:  1,
			DurationMs: durMs,
			VideoCodec: vcodec,
			AudioCodec: "aac",
			Container:  container,
			Available:  true,
		}); ferr != nil {
			t.Fatal(ferr)
		}
		if _, cerr := n.Store().UpsertLocalCatalogEntry(ctx, w.MediaID, libID, w.Namespace, w.Code, storage.AvailabilityAvailable, w.MetadataRevision); cerr != nil {
			t.Fatal(cerr)
		}
		return ed
	}

	edA := seedSharedEdition(nodeA, libA.LibraryID, rootA, "RES-200.mp4", "Standard", identity.CutStandard, 120_000, "h264", "mp4")
	edBStd := seedSharedEdition(nodeB, libB.LibraryID, rootB, "RES-200.mkv", "Standard", identity.CutStandard, 120_500, "av1", "mkv")
	edBDir := seedSharedEdition(nodeB, libB.LibraryID, rootB, "RES-200-DC.mkv", "Director's Cut", identity.CutDirectorsCut, 180_000, "h264", "mkv")
	wkA := identity.Work{MediaID: sharedMid}
	if edA.EditionID == edBStd.EditionID {
		t.Fatal("precondition failed: expected distinct random EditionIDs across Stream-mode nodes")
	}

	pairTwoCoreNodes(t, ctx, nodeA, nodeB)
	if _, err := nodeB.SyncPeer(ctx, nodeA.Config().NodeID); err != nil {
		t.Fatalf("SyncPeer: %v", err)
	}

	// Watch to 45s on Node A and sync userdata to Node B.
	if _, err := nodeA.UpdateEditionProgress(ctx, wkA.MediaID, edA.EditionID, 45_000, 120_000, false); err != nil {
		t.Fatal(err)
	}
	peerAOnB, err := nodeB.Store().GetPairedPeer(ctx, nodeA.Config().NodeID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := backup.SyncUserdataFromPeer(ctx, nodeB.Store(), nodeB.PeerIdentity(), peerAOnB); err != nil {
		t.Fatalf("SyncUserdataFromPeer: %v", err)
	}

	// Node B's WorkDetail must display 45s on edBStd while keeping edBDir at 0s!
	detailB, err := nodeB.GetWorkDetail(ctx, wkA.MediaID)
	if err != nil {
		t.Fatalf("GetWorkDetail on B: %v", err)
	}
	var gotStdPos, gotDirPos int64
	for _, ed := range detailB.Editions {
		switch ed.Edition.EditionID {
		case edBStd.EditionID:
			gotStdPos = ed.Progress.PositionMs
		case edBDir.EditionID:
			gotDirPos = ed.Progress.PositionMs
		}
	}
	if gotStdPos != 45_000 {
		t.Fatalf("edBStd Progress.PositionMs = %d, want 45000", gotStdPos)
	}
	if gotDirPos != 0 {
		t.Fatalf("edBDir (Director's Cut) Progress.PositionMs = %d, want 0 (must not inherit across cuts)", gotDirPos)
	}
	// A preferred history row is still a different edition when the source changes.
	for _, tc := range []struct {
		target identity.Edition
		want   int64
	}{{edBStd, 45000}, {edBDir, 0}} {
		p, err := nodeB.ResolveEditionProgress(ctx, wkA.MediaID, tc.target, edA.EditionID)
		if err != nil || p.PositionMs != tc.want {
			t.Errorf("preferred history on %s returned %d, want %d: %v", tc.target.CutKind, p.PositionMs, tc.want, err)
		}
	}

	// Resuming from Watch History using remote edA.EditionID must resolve both local edBStd and remote edA sources!
	sources, err := nodeB.ResolvePlaybackSources(ctx, wkA.MediaID, edA.EditionID, resolver.PolicyBestOverall)
	if err != nil {
		t.Fatalf("ResolvePlaybackSources with remote EditionID: %v", err)
	}
	var sawLocalStd, sawRemoteA, sawDirCut bool
	for _, c := range sources {
		if c.IsLocal && c.EditionID == edBStd.EditionID {
			sawLocalStd = true
		}
		if !c.IsLocal && c.EditionID == edA.EditionID {
			sawRemoteA = true
		}
		if c.EditionID == edBDir.EditionID {
			sawDirCut = true
		}
	}
	if !sawLocalStd || !sawRemoteA {
		t.Fatalf("expected both local same-timeline and remote sources when resuming edA, got local=%v remote=%v (%+v)", sawLocalStd, sawRemoteA, sources)
	}
	if sawDirCut {
		t.Fatalf("Director's Cut must not be included when resolving Standard edition sources")
	}
}

func TestStreamModeZeroLocalLibraryProgressForceFlushFailoverAndHeadProbe(t *testing.T) {
	ctx := context.Background()
	var clkMu sync.Mutex
	now := time.Date(2026, 12, 25, 0, 15, 0, 0, time.UTC)
	clk := func() time.Time {
		clkMu.Lock()
		defer clkMu.Unlock()
		return now
	}
	advanceNow := func(d time.Duration) {
		clkMu.Lock()
		now = now.Add(d)
		clkMu.Unlock()
	}

	// Host node owns the library; client node has 0 local libraries (pure Stream mode).
	hostNode, err := Open(ctx, t.TempDir(), clk)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = hostNode.Close() })
	clientNode, err := Open(ctx, t.TempDir(), clk)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = clientNode.Close() })

	if err := hostNode.SetRemoteAccess(ctx, true, "127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	if err := clientNode.SetRemoteAccess(ctx, true, "127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}

	rootHost := t.TempDir()
	libHost, err := hostNode.CreateLibrary(ctx, CreateLibraryInput{Name: "HostMedia", Roots: []string{rootHost}})
	if err != nil {
		t.Fatal(err)
	}
	videoBytes := []byte("0123456789abcdef-synthetic-matroska-payload")
	if err := os.WriteFile(filepath.Join(rootHost, "STR-301.mkv"), videoBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	mid, err := identity.MediaIDForCode(identity.NamespaceStandard, "STR-301")
	if err != nil {
		t.Fatal(err)
	}
	wk, err := hostNode.Store().UpsertWork(ctx, storage.WorkMetadataUpdate{
		MediaID:   mid,
		Namespace: identity.NamespaceStandard,
		Code:      "STR-301",
		RawCodes:  []string{"STR-301"},
		Title:     "Stream Resume Verification",
		Source:    storage.SourceUser,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Seed edition with DurationMs == 0 while single-part file has DurationMs == 180_000
	// to verify automatic duration backfill on GetWorkDetail / handleRemoteWorkDetail.
	edHost, err := hostNode.Store().AddEdition(ctx, identity.Edition{
		MediaID: wk.MediaID,
		Label:   "Standard",
		CutKind: identity.CutStandard,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := hostNode.Store().AddMediaFile(ctx, identity.MediaFile{
		MediaID:    wk.MediaID,
		EditionID:  edHost.EditionID,
		LibraryID:  libHost.LibraryID,
		RootPath:   rootHost,
		RelPath:    "STR-301.mkv",
		SizeBytes:  int64(len(videoBytes)),
		DurationMs: 180_000,
		VideoCodec: "h264",
		AudioCodec: "aac",
		Container:  "mkv",
		Available:  true,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := hostNode.Store().UpsertLocalCatalogEntry(ctx, wk.MediaID, libHost.LibraryID, wk.Namespace, wk.Code, storage.AvailabilityAvailable, wk.MetadataRevision); err != nil {
		t.Fatal(err)
	}

	hostPairSyncBefore := hostNode.pairSyncDone.Load()
	clientPairSyncBefore := clientNode.pairSyncDone.Load()
	pairTwoCoreNodes(t, ctx, hostNode, clientNode)
	// Wait for both nodes' initial async post-pair sync goroutines to finish so
	// they cannot push/pull the subsequent 47s update ahead of the explicit
	// failover PushUserdataAllPeers assertion below.
	pairDeadline := time.Now().Add(10 * time.Second)
	for hostNode.pairSyncDone.Load() <= hostPairSyncBefore || clientNode.pairSyncDone.Load() <= clientPairSyncBefore {
		if time.Now().After(pairDeadline) {
			t.Fatalf("timed out waiting for initial post-pair sync (host=%d client=%d)", hostNode.pairSyncDone.Load(), clientNode.pairSyncDone.Load())
		}
		time.Sleep(5 * time.Millisecond)
	}
	if _, err := clientNode.SyncPeer(ctx, hostNode.Config().NodeID); err != nil {
		t.Fatalf("client SyncPeer host: %v", err)
	}

	var hostNotifyCount atomic.Int32
	unsubHost := hostNode.Subscribe(func() { hostNotifyCount.Add(1) })
	defer unsubHost()

	// 1. Client saves initial progress (40s) and then pauses 7s later (47s, <15s delta & <30s dt).
	// UpdateEditionProgress must ForceFlush userdata_oplog so 47s is never dropped!
	if _, err := clientNode.UpdateEditionProgressWithOpts(ctx, wk.MediaID, edHost.EditionID, 40_000, 180_000, false, storage.EditionProgressOptions{ForceFlush: false}); err != nil {
		t.Fatal(err)
	}
	if _, err := clientNode.UpdateEditionProgress(ctx, wk.MediaID, edHost.EditionID, 47_000, 180_000, false); err != nil {
		t.Fatal(err)
	}

	// Poison primary Address on client's record of host while keeping live address in ManualAddresses
	// to verify multi-address failover in PushUserdataToPeer + inbound notify on hostNode.
	deadLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	deadAddr := deadLn.Addr().String()
	_ = deadLn.Close()
	liveHostAddr := hostNode.PeerServer().Addr()
	if _, err := clientNode.Store().SetPeerManualAddresses(ctx, hostNode.Config().NodeID, []string{liveHostAddr}); err != nil {
		t.Fatal(err)
	}
	_ = clientNode.Store().TouchPeerSeen(ctx, hostNode.Config().NodeID, deadAddr)

	beforeNotify := hostNotifyCount.Load()
	if pushed, err := clientNode.PushUserdataAllPeers(ctx); err != nil || pushed == 0 {
		t.Fatalf("PushUserdataAllPeers over failover address: pushed=%d err=%v", pushed, err)
	}
	if hostNotifyCount.Load() <= beforeNotify {
		t.Fatal("expected inbound userdata push on hostNode to invoke Node.notify()")
	}
	progOnHost, err := hostNode.ResolveEditionProgress(ctx, wk.MediaID, edHost, edHost.EditionID)
	if err != nil || progOnHost.PositionMs != 47_000 {
		t.Fatalf("hostNode progress after <15s ForceFlush push = %+v (err=%v), want 47000", progOnHost, err)
	}

	// 2. Host advances playback to 93s (without pushing). Opening WorkDetail / PlaybackSession
	// on clientNode must automatically pull incremental userdata from hostNode!
	advanceNow(5 * time.Second)
	if _, err := hostNode.UpdateEditionProgress(ctx, wk.MediaID, edHost.EditionID, 93_000, 180_000, false); err != nil {
		t.Fatal(err)
	}
	remDetail, err := clientNode.GetWorkDetail(ctx, wk.MediaID)
	if err != nil || len(remDetail.Editions) != 1 {
		t.Fatalf("clientNode GetWorkDetail: detail=%+v err=%v", remDetail, err)
	}
	if remDetail.Editions[0].Edition.DurationMs != 180_000 {
		t.Fatalf("expected Edition.DurationMs backfilled to 180000, got %d", remDetail.Editions[0].Edition.DurationMs)
	}
	if remDetail.Editions[0].Progress.PositionMs != 93_000 {
		t.Fatalf("expected clientNode GetWorkDetail to pull 93000ms from host, got %d", remDetail.Editions[0].Progress.PositionMs)
	}

	// 3. Advertise native MKV support so this tests the original file's HEAD
	// response even on a host with FFmpeg, where remuxing would produce MP4.
	cands, err := clientNode.ResolvePlaybackSourcesWithCaps(ctx, wk.MediaID, edHost.EditionID, resolver.PolicyBestOverall, resolver.NativeMKVClientCaps())
	if err != nil || len(cands) == 0 {
		t.Fatalf("ResolvePlaybackSources on clientNode: cands=%+v err=%v", cands, err)
	}
	if cands[0].Mode != resolver.ModeDirectPlay {
		t.Fatalf("expected native MKV direct play, got %s", cands[0].Mode)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /stream/{ticketID}", clientNode.StreamManager().ServeHTTP)
	ts := httptest.NewServer(mux)
	defer ts.Close()

	advanceNow(3 * time.Second)
	if _, err := hostNode.UpdateEditionProgress(ctx, wk.MediaID, edHost.EditionID, 108_000, 180_000, false); err != nil {
		t.Fatal(err)
	}
	sess, err := clientNode.OpenPlaybackSession(ctx, cands[0], ts.Listener.Addr().String())
	if err != nil {
		t.Fatalf("OpenPlaybackSession: %v", err)
	}
	resumed, err := clientNode.ResolveEditionProgress(ctx, wk.MediaID, identity.Edition{EditionID: cands[0].EditionID, MediaID: wk.MediaID, DurationMs: cands[0].DurationMs})
	if err != nil || resumed.PositionMs != 108_000 {
		t.Fatalf("expected OpenPlaybackSession to refresh remote progress to 108000, got %+v err=%v", resumed, err)
	}

	headReq, _ := http.NewRequestWithContext(ctx, http.MethodHead, sess.StreamURL, nil)
	headResp, err := http.DefaultClient.Do(headReq)
	if err != nil {
		t.Fatalf("HEAD stream ticket: %v", err)
	}
	headResp.Body.Close()
	if headResp.StatusCode != http.StatusOK {
		t.Fatalf("HEAD status = %d, want 200", headResp.StatusCode)
	}
	if ct := headResp.Header.Get("Content-Type"); ct != "video/x-matroska" {
		t.Fatalf("Content-Type = %q, want video/x-matroska", ct)
	}
	if ar := headResp.Header.Get("Accept-Ranges"); ar != "bytes" {
		t.Fatalf("Accept-Ranges = %q, want bytes", ar)
	}
	if headResp.ContentLength != int64(len(videoBytes)) {
		t.Fatalf("HEAD ContentLength = %d, want %d", headResp.ContentLength, len(videoBytes))
	}

	// 4. Watch-history tombstone replicates over userdata sync.
	histOnClient, err := clientNode.Store().ListWatchHistory(ctx, 10, 0)
	if err != nil || len(histOnClient) == 0 {
		t.Fatalf("expected watch history entry on clientNode, got %+v err=%v", histOnClient, err)
	}
	evID := histOnClient[0].EventID
	if err := clientNode.Store().DeleteWatchHistoryEntry(ctx, evID); err != nil {
		t.Fatalf("DeleteWatchHistoryEntry: %v", err)
	}
	if _, err := clientNode.PushUserdataAllPeers(ctx); err != nil {
		t.Fatalf("PushUserdataAllPeers tombstone: %v", err)
	}
	histOnHost, err := hostNode.Store().ListWatchHistory(ctx, 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range histOnHost {
		if h.EventID == evID {
			t.Fatalf("deleted watch_history event %s survived on hostNode: %+v", evID, h)
		}
	}
}
