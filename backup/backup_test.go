package backup

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/probe"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

func TestSelectiveBackupNonMirrorDeleteRestoreDrillAndUserdataSync(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	// Set up Node A (source) and Node B (backup target).
	idA, _ := peer.LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	idB, _ := peer.LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	stA, err := storage.Open(ctx, t.TempDir(), idA.NodeID, clock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stA.Close() })
	stB, err := storage.Open(ctx, t.TempDir(), idB.NodeID, clock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stB.Close() })

	rootA := t.TempDir()
	rootB := t.TempDir()
	libA, _ := stA.CreateLibrary(ctx, storage.Library{Name: "A-Main", Roots: []string{rootA}})
	libB, _ := stB.CreateLibrary(ctx, storage.Library{Name: "B-Backup", Roots: []string{rootB}})

	// Seed 2 files on Node A: MEDIA-104 (favored) and HARU-309 (not favored).
	p104 := filepath.Join(rootA, "MEDIA-104.mp4")
	p309 := filepath.Join(rootA, "HARU-309.mp4")
	_ = os.WriteFile(p104, []byte("MEDIA-104-BACKUP-VERIFIED-PAYLOAD"), 0o600)
	_ = os.WriteFile(p309, []byte("HARU-309-NOT-FAVORED"), 0o600)
	h104, _ := probe.HashFile(ctx, p104)

	m104, _ := identity.MediaIDForCode("standard", "MEDIA-104")
	m309, _ := identity.MediaIDForCode("standard", "HARU-309")
	_, _ = stA.UpsertWork(ctx, storage.WorkMetadataUpdate{MediaID: m104, Namespace: "standard", Code: "MEDIA-104", Title: "Harbor Walk", Source: storage.SourceUser})
	_, _ = stA.UpsertWork(ctx, storage.WorkMetadataUpdate{MediaID: m309, Namespace: "standard", Code: "HARU-309", Title: "Kyoto Rain", Source: storage.SourceUser})
	ed104, _ := stA.AddEdition(ctx, identity.Edition{MediaID: m104, Label: "Original", CutKind: identity.CutStandard, DurationMs: 7080_000})
	ed309, _ := stA.AddEdition(ctx, identity.Edition{MediaID: m309, Label: "Original", CutKind: identity.CutStandard, DurationMs: 5400_000})
	mf104, _ := stA.AddMediaFile(ctx, identity.MediaFile{MediaID: m104, EditionID: ed104.EditionID, LibraryID: libA.LibraryID, RootPath: rootA, RelPath: "MEDIA-104.mp4", ContentHash: h104, SizeBytes: 32, Available: true})
	_, _ = stA.AddMediaFile(ctx, identity.MediaFile{MediaID: m309, EditionID: ed309.EditionID, LibraryID: libA.LibraryID, RootPath: rootA, RelPath: "HARU-309.mp4", SizeBytes: 20, Available: true})
	_, _ = stA.SetFavorite(ctx, m104, true, 5, "Great")
	_, _ = stA.RecordEditionProgress(ctx, m104, ed104.EditionID, 1200_000, 7080_000, false)

	resolveB := func(ctx context.Context, fid identity.FileID) (string, string, error) {
		mf, err := stB.GetMediaFile(ctx, fid)
		if err != nil {
			return "", "", err
		}
		return filepath.Join(mf.RootPath, filepath.FromSlash(mf.RelPath)), "video/mp4", nil
	}
	resolveA := func(ctx context.Context, fid identity.FileID) (string, string, error) {
		mf, err := stA.GetMediaFile(ctx, fid)
		if err != nil {
			return "", "", err
		}
		return filepath.Join(mf.RootPath, filepath.FromSlash(mf.RelPath)), "video/mp4", nil
	}

	srvB := peer.NewServer(idB, "Node-B", stB, nil)
	RegisterPeerRoutes(srvB, stB, resolveB)
	if err := srvB.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srvB.Stop(context.Background()) })

	// Pair Node A -> Node B and grant CanBackup on B-Backup.
	inv, _ := srvB.IssuePairingInvite(5 * time.Minute)
	peerBOnA, err := peer.PairWithPeer(ctx, idA, "Node-A", "", srvB.Addr(), inv.Code, idB.CertSHA256)
	if err != nil {
		t.Fatal(err)
	}
	_ = stA.UpsertPairedPeer(ctx, peerBOnA)
	_ = stB.SetPeerLibraryPermission(ctx, storage.PeerLibraryPermission{
		NodeID: idA.NodeID, LibraryID: libB.LibraryID, CanBrowse: true, CanPlay: true, CanBackup: true,
	})

	// 1. Run Favorites Backup rule -> only MEDIA-104 transfers, hash-verified, and joins Node B's catalog!
	rule, err := stA.UpsertBackupRule(ctx, storage.BackupRule{
		LibraryID: libA.LibraryID, TargetNodeID: idB.NodeID, Mode: storage.BackupFavorites, Enabled: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	backed, err := RunRule(ctx, stA, idA, rule, resolveA)
	if err != nil || backed != 1 {
		t.Fatalf("RunRule backed=%d err=%v, want 1", backed, err)
	}
	filesOnB, _ := stB.ListMediaFiles(ctx, m104)
	if len(filesOnB) != 1 || filesOnB[0].OriginFileID != mf104.FileID {
		t.Fatalf("expected verified backup copy on Node B with OriginFileID=%s, got %+v", mf104.FileID, filesOnB)
	}

	// 2. Non-mirror deletion safety: removing source file on Node A does NOT delete Node B's backup!
	_ = os.Remove(p104)
	if _, err := os.Stat(filepath.Join(filesOnB[0].RootPath, filepath.FromSlash(filesOnB[0].RelPath))); err != nil {
		t.Fatalf("backup copy on Node B disappeared after source delete: %v", err)
	}

	// 3. Restore Drill verifies consistent SQLite snapshot + live remote SHA-256 of backed-up copy!
	drill, err := RunRestoreDrill(ctx, stA, idA)
	if err != nil || drill.Status != "passed" || !drill.SnapshotOK || drill.CheckedFiles != 1 || drill.PassedFiles != 1 {
		t.Fatalf("RunRestoreDrill = %+v err=%v", drill, err)
	}

	// 4. User data op-log sync: denied before grant, then Node B pulls favorite + edition progress + unfavorite tombstone!
	srvA := peer.NewServer(idA, "Node-A", stA, nil)
	RegisterPeerRoutes(srvA, stA, resolveA)
	if err := srvA.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srvA.Stop(context.Background()) })
	_ = stB.TouchPeerSeen(ctx, idA.NodeID, srvA.Addr())
	peerAOnB, _ := stB.GetPairedPeer(ctx, idA.NodeID)

	if _, err := SyncUserdataFromPeer(ctx, stB, idB, peerAOnB); err == nil {
		t.Fatal("expected SyncUserdataFromPeer to fail without CanSyncUserdata grant")
	}
	_ = stA.SetPeerUserdataPermission(ctx, idB.NodeID, true)
	_ = stB.SetPeerUserdataPermission(ctx, idA.NodeID, true)
	_ = stA.SetPeerLibraryPermission(ctx, storage.PeerLibraryPermission{
		NodeID: idB.NodeID, LibraryID: libA.LibraryID, CanBrowse: true,
	})
	peerAOnB, _ = stB.GetPairedPeer(ctx, idA.NodeID)

	applied, err := SyncUserdataFromPeer(ctx, stB, idB, peerAOnB)
	if err != nil || applied < 2 {
		t.Fatalf("SyncUserdataFromPeer applied=%d err=%v, want >=2", applied, err)
	}
	favOnB, _ := stB.GetFavorite(ctx, m104)
	progOnB, _ := stB.GetEditionProgress(ctx, ed104.EditionID)
	if !favOnB.Favored || favOnB.Rating != 5 || progOnB.PositionMs != 1200_000 {
		t.Fatalf("synced userdata on Node B unexpected: fav=%+v prog=%+v", favOnB, progOnB)
	}

	// Explicit unfavorite tombstone on Node A propagates cleanly to Node B!
	_, _ = stA.SetFavorite(ctx, m104, false, 5, "Unfavored")
	if _, err := SyncUserdataFromPeer(ctx, stB, idB, peerAOnB); err != nil {
		t.Fatal(err)
	}
	favOnB2, _ := stB.GetFavorite(ctx, m104)
	if favOnB2.Favored {
		t.Fatal("unfavorite tombstone did not propagate to Node B!")
	}
}
