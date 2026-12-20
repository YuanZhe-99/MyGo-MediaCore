package backup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/probe"
	"github.com/YuanZhe-99/MyGo-MediaCore/scanner"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

func setupTwoBackupNodes(t *testing.T) (
	idA, idB peer.Identity,
	stA, stB *storage.Store,
	rootA, rootB string,
	libA, libB storage.Library,
	srvA, srvB *peer.Server,
	resolveA, resolveB func(context.Context, identity.FileID) (string, string, error),
) {
	t.Helper()
	ctx := context.Background()
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	idA, _ = peer.LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	idB, _ = peer.LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	var err error
	stA, err = storage.Open(ctx, t.TempDir(), idA.NodeID, clock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stA.Close() })
	stB, err = storage.Open(ctx, t.TempDir(), idB.NodeID, clock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stB.Close() })

	rootA = t.TempDir()
	rootB = t.TempDir()
	libA, _ = stA.CreateLibrary(ctx, storage.Library{Name: "A-Main", Roots: []string{rootA}})
	libB, _ = stB.CreateLibrary(ctx, storage.Library{Name: "B-Backup", Roots: []string{rootB}})

	resolveA = func(ctx context.Context, fid identity.FileID) (string, string, error) {
		mf, err := stA.GetMediaFile(ctx, fid)
		if err != nil {
			return "", "", err
		}
		return filepath.Join(mf.RootPath, filepath.FromSlash(mf.RelPath)), "video/mp4", nil
	}
	resolveB = func(ctx context.Context, fid identity.FileID) (string, string, error) {
		mf, err := stB.GetMediaFile(ctx, fid)
		if err != nil {
			return "", "", err
		}
		return filepath.Join(mf.RootPath, filepath.FromSlash(mf.RelPath)), "video/mp4", nil
	}

	srvA = peer.NewServer(idA, "Node-A", stA, nil)
	RegisterPeerRoutes(srvA, stA, resolveA)
	if err := srvA.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srvA.Stop(context.Background()) })

	srvB = peer.NewServer(idB, "Node-B", stB, nil)
	RegisterPeerRoutes(srvB, stB, resolveB)
	if err := srvB.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srvB.Stop(context.Background()) })

	inv, _ := srvB.IssuePairingInvite(5 * time.Minute)
	peerBOnA, err := peer.PairWithPeer(ctx, idA, "Node-A", srvA.Addr(), srvB.Addr(), inv.Code, idB.CertSHA256)
	if err != nil {
		t.Fatal(err)
	}
	_ = stA.UpsertPairedPeer(ctx, peerBOnA)
	_ = stB.TouchPeerSeen(ctx, idA.NodeID, srvA.Addr())
	return
}

func TestBackupRuleFilteringDedupLoopPreventionAndModes(t *testing.T) {
	ctx := context.Background()
	idA, idB, stA, stB, rootA, _, libA, libB, _, _, resolveA, resolveB := setupTwoBackupNodes(t)

	_ = stB.SetPeerLibraryPermission(ctx, storage.PeerLibraryPermission{
		NodeID: idA.NodeID, LibraryID: libB.LibraryID, CanBrowse: true, CanPlay: true, CanBackup: true,
	})
	_ = stA.SetPeerLibraryPermission(ctx, storage.PeerLibraryPermission{
		NodeID: idB.NodeID, LibraryID: libA.LibraryID, CanBrowse: true, CanPlay: true, CanBackup: true,
	})

	p1 := filepath.Join(rootA, "MEDIA-104.mp4")
	p2 := filepath.Join(rootA, "HARU-309.mp4")
	_ = os.WriteFile(p1, []byte("MEDIA-104-PAYLOAD"), 0o600)
	_ = os.WriteFile(p2, []byte("HARU-309-PAYLOAD"), 0o600)
	h1, _ := probe.HashFile(ctx, p1)
	h2, _ := probe.HashFile(ctx, p2)

	m1, _ := identity.MediaIDForCode("std", "MEDIA-104")
	m2, _ := identity.MediaIDForCode("std", "HARU-309")
	_, _ = stA.UpsertWork(ctx, storage.WorkMetadataUpdate{MediaID: m1, Namespace: "std", Code: "MEDIA-104", Title: "Harbor", StudioName: "Kaze", Tags: []string{"Summer", "Drama"}, Source: storage.SourceUser})
	_, _ = stA.UpsertWork(ctx, storage.WorkMetadataUpdate{MediaID: m2, Namespace: "std", Code: "HARU-309", Title: "Rain", StudioName: "Other", Tags: []string{"Winter"}, Source: storage.SourceUser})
	ed1, _ := stA.AddEdition(ctx, identity.Edition{MediaID: m1, Label: "Original", CutKind: identity.CutStandard, DurationMs: 60000})
	ed2, _ := stA.AddEdition(ctx, identity.Edition{MediaID: m2, Label: "Original", CutKind: identity.CutStandard, DurationMs: 60000})
	mf1, _ := stA.AddMediaFile(ctx, identity.MediaFile{MediaID: m1, EditionID: ed1.EditionID, LibraryID: libA.LibraryID, RootPath: rootA, RelPath: "MEDIA-104.mp4", ContentHash: h1, SizeBytes: 16, Available: true})
	_, _ = stA.AddMediaFile(ctx, identity.MediaFile{MediaID: m2, EditionID: ed2.EditionID, LibraryID: libA.LibraryID, RootPath: rootA, RelPath: "HARU-309.mp4", ContentHash: h2, SizeBytes: 16, Available: true})
	_, _ = stA.UpsertLocalCatalogEntry(ctx, m1, libA.LibraryID, "std", "MEDIA-104", storage.AvailabilityAvailable, 1)

	// 1. Empty rule filters must be rejected.
	rEmpty, _ := stA.UpsertBackupRule(ctx, storage.BackupRule{LibraryID: libA.LibraryID, TargetNodeID: idB.NodeID, Mode: storage.BackupRuleBased, Enabled: true})
	if _, err := RunRule(ctx, stA, idA, rEmpty, resolveA); err == nil {
		t.Fatal("expected error for empty rule-mode filters")
	}

	// 2. Non-matching studio & tag sends 0 files!
	rMiss, _ := stA.UpsertBackupRule(ctx, storage.BackupRule{
		LibraryID: libA.LibraryID, TargetNodeID: idB.NodeID, Mode: storage.BackupRuleBased,
		FilterStudio: "NoSuchStudio", FilterTag: "NoSuchTag", Enabled: true,
	})
	if n, err := RunRule(ctx, stA, idA, rMiss, resolveA); err != nil || n != 0 {
		t.Fatalf("non-matching rule sent %d files (err=%v), want 0", n, err)
	}

	// 3. Matching studio + tag sends ONLY MEDIA-104.
	rMatch, _ := stA.UpsertBackupRule(ctx, storage.BackupRule{
		LibraryID: libA.LibraryID, TargetNodeID: idB.NodeID, Mode: storage.BackupRuleBased,
		FilterStudio: "Kaze", FilterTag: "Summer", Enabled: true,
	})
	if n, err := RunRule(ctx, stA, idA, rMatch, resolveA); err != nil || n != 1 {
		t.Fatalf("matching rule sent %d files (err=%v), want 1", n, err)
	}
	filesB1, _ := stB.ListMediaFiles(ctx, m1)
	if len(filesB1) != 1 || filesB1[0].OriginFileID != mf1.FileID {
		t.Fatalf("expected 1 backup file with OriginFileID=%s, got %+v", mf1.FileID, filesB1)
	}
	firstRemoteID := filesB1[0].FileID

	// 4. Running the same rule again sends 0 (incremental skip) and does not duplicate FileID.
	if n, err := RunRule(ctx, stA, idA, rMatch, resolveA); err != nil || n != 0 {
		t.Fatalf("repeat rule run sent %d files (err=%v), want 0", n, err)
	}
	filesB2, _ := stB.ListMediaFiles(ctx, m1)
	if len(filesB2) != 1 || filesB2[0].FileID != firstRemoteID {
		t.Fatalf("repeat backup created duplicate FileID: %+v", filesB2)
	}

	// 5. Rescanning Node B preserves OriginFileID & FileRoleBackupCopy -> reverse rule B->A sends 0!
	if _, err := scanner.ScanLibrary(ctx, stB, libB); err != nil {
		t.Fatalf("rescan B: %v", err)
	}
	filesB3, _ := stB.ListMediaFiles(ctx, m1)
	if len(filesB3) != 1 || filesB3[0].OriginFileID != mf1.FileID || filesB3[0].FileRole != identity.FileRoleBackupCopy {
		t.Fatalf("rescan lost backup lineage: %+v", filesB3)
	}
	rRev, _ := stB.UpsertBackupRule(ctx, storage.BackupRule{LibraryID: libB.LibraryID, TargetNodeID: idA.NodeID, Mode: storage.BackupFull, Enabled: true})
	if n, err := RunRule(ctx, stB, idB, rRev, resolveB); err != nil || n != 0 {
		t.Fatalf("reverse backup loop transferred %d files (err=%v), want 0", n, err)
	}

	// 6. index_only and metadata_only actually execute and verify!
	rIdx, _ := stA.UpsertBackupRule(ctx, storage.BackupRule{LibraryID: libA.LibraryID, TargetNodeID: idB.NodeID, Mode: storage.BackupIndexOnly, Enabled: true})
	if n, err := RunRule(ctx, stA, idA, rIdx, resolveA); err != nil || n != 1 {
		t.Fatalf("index_only backup got %d err=%v, want 1", n, err)
	}
	rMeta, _ := stA.UpsertBackupRule(ctx, storage.BackupRule{LibraryID: libA.LibraryID, TargetNodeID: idB.NodeID, Mode: storage.BackupMetadataOnly, IncludeUserdata: true, Enabled: true})
	if n, err := RunRule(ctx, stA, idA, rMeta, resolveA); err != nil || n != 1 {
		t.Fatalf("metadata_only backup got %d err=%v, want 1", n, err)
	}
}

func TestBackupRateLimitPathTraversalAndVerifyAuth(t *testing.T) {
	ctx := context.Background()
	idA, idB, stA, stB, rootA, rootB, libA, libB, _, srvB, resolveA, _ := setupTwoBackupNodes(t)

	// Upload without CanBackup must fail for index_only too.
	rIdx, _ := stA.UpsertBackupRule(ctx, storage.BackupRule{LibraryID: libA.LibraryID, TargetNodeID: idB.NodeID, Mode: storage.BackupIndexOnly, Enabled: true})
	if _, err := RunRule(ctx, stA, idA, rIdx, resolveA); !errors.Is(err, ErrBackupForbidden) {
		t.Fatalf("expected ErrBackupForbidden without CanBackup, got %v", err)
	}

	_ = stB.SetPeerLibraryPermission(ctx, storage.PeerLibraryPermission{
		NodeID: idA.NodeID, LibraryID: libB.LibraryID, CanBackup: true,
	})

	// Rate limit check: 8 KiB at 32 KiB/s -> should take >= 150ms.
	payload := bytes.Repeat([]byte("R"), 8192)
	p := filepath.Join(rootA, "RATE-001.mp4")
	_ = os.WriteFile(p, payload, 0o600)
	m, _ := identity.MediaIDForCode("std", "RATE-001")
	_, _ = stA.UpsertWork(ctx, storage.WorkMetadataUpdate{MediaID: m, Namespace: "std", Code: "RATE-001", Source: storage.SourceUser})
	ed, _ := stA.AddEdition(ctx, identity.Edition{MediaID: m, Label: "Original", DurationMs: 1000})
	_, _ = stA.AddMediaFile(ctx, identity.MediaFile{MediaID: m, EditionID: ed.EditionID, LibraryID: libA.LibraryID, RootPath: rootA, RelPath: "RATE-001.mp4", SizeBytes: int64(len(payload)), Available: true})
	rRate, _ := stA.UpsertBackupRule(ctx, storage.BackupRule{LibraryID: libA.LibraryID, TargetNodeID: idB.NodeID, Mode: storage.BackupFull, RateLimitBps: 32768, Enabled: true})
	start := time.Now()
	if n, err := RunRule(ctx, stA, idA, rRate, resolveA); err != nil || n != 1 {
		t.Fatalf("rate-limited backup: n=%d err=%v", n, err)
	}
	if elapsed := time.Since(start); elapsed < 150*time.Millisecond {
		t.Fatalf("rate limit did not throttle upload: elapsed=%v", elapsed)
	}

	// Path traversal in commit Code/FileName must stay strictly inside rootB/Backups.
	cli := peer.NewPinnedHTTPClient(idA, idB.CertSHA256, 10*time.Second)
	tid := string(identity.NewFileID())
	data := []byte("safe-bytes")
	sum := sha256.Sum256(data)
	sumHex := hex.EncodeToString(sum[:])
	putReq, _ := http.NewRequestWithContext(ctx, http.MethodPut, "https://"+srvB.Addr()+"/peer/v1/backup/upload/"+tid, bytes.NewReader(data))
	putResp, err := cli.Do(putReq)
	if err != nil || putResp.StatusCode != http.StatusOK {
		t.Fatalf("put staging failed: %v %+v", err, putResp)
	}
	putResp.Body.Close()

	body, _ := json.Marshal(commitRequest{
		MediaID: m, EditionID: ed.EditionID, OriginFileID: identity.NewFileID(),
		Namespace: "std", Code: "../../escape", FileName: `..\..\evil.mp4`,
		ExpectedSize: int64(len(data)), ExpectedHash: sumHex,
	})
	cReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+srvB.Addr()+"/peer/v1/backup/commit/"+tid, bytes.NewReader(body))
	cResp, err := cli.Do(cReq)
	if err != nil {
		t.Fatal(err)
	}
	var cOut struct {
		RemoteFileID identity.FileID `json:"remoteFileId"`
	}
	_ = json.NewDecoder(cResp.Body).Decode(&cOut)
	cResp.Body.Close()
	if cResp.StatusCode == http.StatusOK {
		mfB, err := stB.GetMediaFile(ctx, cOut.RemoteFileID)
		if err != nil || !strings.HasPrefix(mfB.RelPath, "Backups/") || strings.Contains(mfB.RelPath, "..") {
			t.Fatalf("path traversal escaped Backups/: %+v err=%v", mfB, err)
		}
		if _, err := os.Stat(filepath.Join(rootB, "evil.mp4")); err == nil {
			t.Fatal("evil.mp4 escaped outside Backups/")
		}
	}

	// Revoke CanBackup -> verify and download must return 403!
	_ = stB.SetPeerLibraryPermission(ctx, storage.PeerLibraryPermission{
		NodeID: idA.NodeID, LibraryID: libB.LibraryID, CanBrowse: true, CanBackup: false,
	})
	filesB, _ := stB.ListMediaFiles(ctx, m)
	if len(filesB) == 0 {
		t.Fatal("expected file on B")
	}
	for _, ep := range []string{"verify", "download"} {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+srvB.Addr()+"/peer/v1/backup/"+ep+"/"+string(filesB[0].FileID), nil)
		resp, err := cli.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("expected 403 on %s without CanBackup, got %d", ep, resp.StatusCode)
		}
	}
}

func TestRestoreDrillEmptyOfflineAndRealRestore(t *testing.T) {
	ctx := context.Background()
	idA, idB, stA, stB, rootA, _, libA, libB, _, _, resolveA, _ := setupTwoBackupNodes(t)

	// 1. Empty DB (0 verified copies) -> "incomplete", NOT "passed"!
	dEmpty, err := RunRestoreDrill(ctx, stA, idA)
	if err != nil || dEmpty.Status == "passed" || dEmpty.Status != "incomplete" {
		t.Fatalf("empty drill expected incomplete, got %+v err=%v", dEmpty, err)
	}

	_ = stB.SetPeerLibraryPermission(ctx, storage.PeerLibraryPermission{
		NodeID: idA.NodeID, LibraryID: libB.LibraryID, CanBackup: true,
	})
	payload := []byte("REAL-RESTORE-VERIFY-BYTES-999")
	p := filepath.Join(rootA, "RST-001.mp4")
	_ = os.WriteFile(p, payload, 0o600)
	m, _ := identity.MediaIDForCode("std", "RST-001")
	_, _ = stA.UpsertWork(ctx, storage.WorkMetadataUpdate{MediaID: m, Namespace: "std", Code: "RST-001", Source: storage.SourceUser})
	ed, _ := stA.AddEdition(ctx, identity.Edition{MediaID: m, Label: "Original", DurationMs: 1000})
	_, _ = stA.AddMediaFile(ctx, identity.MediaFile{MediaID: m, EditionID: ed.EditionID, LibraryID: libA.LibraryID, RootPath: rootA, RelPath: "RST-001.mp4", SizeBytes: int64(len(payload)), Available: true})
	rule, _ := stA.UpsertBackupRule(ctx, storage.BackupRule{LibraryID: libA.LibraryID, TargetNodeID: idB.NodeID, Mode: storage.BackupFull, Enabled: true})
	if n, err := RunRule(ctx, stA, idA, rule, resolveA); err != nil || n != 1 {
		t.Fatalf("RunRule: n=%d err=%v", n, err)
	}

	// 2. Offline target peer -> drill MUST fail (NOT passed)!
	_ = stA.SetPeerOnline(ctx, idB.NodeID, false)
	dOff, err := RunRestoreDrill(ctx, stA, idA)
	if err != nil || dOff.Status != "failed" || dOff.CheckedFiles != 1 || dOff.PassedFiles != 0 {
		t.Fatalf("offline drill expected failed (1/0), got %+v err=%v", dOff, err)
	}

	// 3. Online target peer -> drill passes with real remote restore verified!
	_ = stA.SetPeerOnline(ctx, idB.NodeID, true)
	dOn, err := RunRestoreDrill(ctx, stA, idA)
	if err != nil || dOn.Status != "passed" || dOn.CheckedFiles != 1 || dOn.PassedFiles != 1 {
		t.Fatalf("online drill expected passed, got %+v err=%v", dOn, err)
	}

	// 4. Explicit RestoreBackupCopy restores byte-for-byte and refuses overwrite.
	copies, _ := stA.ListVerifiedBackupCopies(ctx, rule.RuleID)
	restored := filepath.Join(t.TempDir(), "restored.mp4")
	if err := RestoreBackupCopy(ctx, stA, idA, copies[0].CopyID, restored); err != nil {
		t.Fatalf("RestoreBackupCopy: %v", err)
	}
	if got, _ := os.ReadFile(restored); string(got) != string(payload) {
		t.Fatalf("restored bytes mismatch: %q", got)
	}
	if err := RestoreBackupCopy(ctx, stA, idA, copies[0].CopyID, restored); !errors.Is(err, os.ErrExist) {
		t.Fatalf("expected os.ErrExist when destination exists, got %v", err)
	}
}

func TestUserdataSyncAuthScopeAndPaginationOver500(t *testing.T) {
	ctx := context.Background()
	idA, idB, stA, stB, _, _, libA, _, _, _, _, _ := setupTwoBackupNodes(t)
	libHidden, _ := stA.CreateLibrary(ctx, storage.Library{Name: "A-Hidden", Roots: []string{t.TempDir()}})

	mShared, _ := identity.MediaIDForCode("std", "SHR-001")
	mHidden, _ := identity.MediaIDForCode("std", "HID-001")
	_, _ = stA.UpsertWork(ctx, storage.WorkMetadataUpdate{MediaID: mShared, Namespace: "std", Code: "SHR-001", Source: storage.SourceUser})
	_, _ = stA.UpsertWork(ctx, storage.WorkMetadataUpdate{MediaID: mHidden, Namespace: "std", Code: "HID-001", Source: storage.SourceUser})
	edS, _ := stA.AddEdition(ctx, identity.Edition{MediaID: mShared, Label: "Original", DurationMs: 60000})
	edH, _ := stA.AddEdition(ctx, identity.Edition{MediaID: mHidden, Label: "Original", DurationMs: 60000})
	_, _ = stA.AddMediaFile(ctx, identity.MediaFile{MediaID: mShared, EditionID: edS.EditionID, LibraryID: libA.LibraryID, RootPath: libA.Roots[0], RelPath: "s.mp4", Available: true})
	_, _ = stA.AddMediaFile(ctx, identity.MediaFile{MediaID: mHidden, EditionID: edH.EditionID, LibraryID: libHidden.LibraryID, RootPath: libHidden.Roots[0], RelPath: "h.mp4", Available: true})

	// 1. Without CanSyncUserdata -> both push and pull return ErrUserdataForbidden.
	peerBOnA, _ := stA.GetPairedPeer(ctx, idB.NodeID)
	peerAOnB, _ := stB.GetPairedPeer(ctx, idA.NodeID)
	if _, err := PushUserdataToPeer(ctx, stA, idA, peerBOnA); !errors.Is(err, ErrUserdataForbidden) {
		t.Fatalf("expected ErrUserdataForbidden on push, got %v", err)
	}
	if _, err := SyncUserdataFromPeer(ctx, stB, idB, peerAOnB); !errors.Is(err, ErrUserdataForbidden) {
		t.Fatalf("expected ErrUserdataForbidden on pull, got %v", err)
	}

	// Grant CanSyncUserdata on both sides, and CanBrowse ONLY on libA (NOT libHidden).
	_ = stA.SetPeerUserdataPermission(ctx, idB.NodeID, true)
	_ = stB.SetPeerUserdataPermission(ctx, idA.NodeID, true)
	_ = stA.SetPeerLibraryPermission(ctx, storage.PeerLibraryPermission{NodeID: idB.NodeID, LibraryID: libA.LibraryID, CanBrowse: true})
	_, _ = stA.UpsertLocalCatalogEntry(ctx, mShared, libA.LibraryID, "std", "SHR-001", storage.AvailabilityAvailable, 1)
	_, _ = stA.UpsertLocalCatalogEntry(ctx, mHidden, libHidden.LibraryID, "std", "HID-001", storage.AvailabilityAvailable, 1)
	syncAuthorizedCatalog(t, stA, stB, idA.NodeID, idB.NodeID)

	// 2. Library scope: hidden work's favorite must NOT be pulled by B; shared work's progress (with playCount=2) MUST be pulled!
	_, _ = stA.SetFavorite(ctx, mHidden, true, 5, "Secret")
	_, _ = stA.RecordEditionProgress(ctx, mShared, edS.EditionID, 60000, 60000, true) // playCount=1
	peerAOnB, _ = stB.GetPairedPeer(ctx, idA.NodeID)
	if _, err := SyncUserdataFromPeer(ctx, stB, idB, peerAOnB); err != nil {
		t.Fatalf("SyncUserdataFromPeer: %v", err)
	}
	if favH, _ := stB.GetFavorite(ctx, mHidden); favH.Favored {
		t.Fatal("hidden library favorite leaked to peer B!")
	}
	if progS, _ := stB.GetEditionProgress(ctx, edS.EditionID); progS.PlayCount != 1 || !progS.Completed {
		t.Fatalf("expected playCount=1 completed=true on B, got %+v", progS)
	}

	// 3. Generate 500 progress ops + 501st op setting favorite on B, then push B -> A!
	for i := 0; i < 500; i++ {
		_, _ = stB.RecordEditionProgressWithOpts(ctx, mShared, edS.EditionID, int64(i*10), 60000, false, storage.EditionProgressOptions{ForceFlush: true})
	}
	_, _ = stB.SetFavorite(ctx, mShared, true, 4, "Op501")
	peerAOnB, _ = stB.GetPairedPeer(ctx, idA.NodeID)
	applied, err := PushUserdataToPeer(ctx, stB, idB, peerAOnB)
	if err != nil || applied < 501 {
		t.Fatalf("PushUserdataToPeer applied=%d err=%v, want >=501", applied, err)
	}
	favA, _ := stA.GetFavorite(ctx, mShared)
	if !favA.Favored || favA.Rating != 4 || favA.Note != "Op501" {
		t.Fatalf("op 501 favorite not delivered to A: %+v", favA)
	}
	// Second push must send 0 ops (cursor persisted).
	if applied2, err := PushUserdataToPeer(ctx, stB, idB, peerAOnB); err != nil || applied2 != 0 {
		t.Fatalf("second push expected 0, got %d err=%v", applied2, err)
	}
}
