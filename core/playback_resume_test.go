package core

import (
	"context"
	"os"
	"path/filepath"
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
