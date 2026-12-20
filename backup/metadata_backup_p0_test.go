package backup

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"database/sql"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

func extractTarGzForTest(t *testing.T, archivePath, destDir string) map[string]string {
	t.Helper()
	f, err := os.Open(archivePath)
	if err != nil {
		t.Fatalf("open archive %s: %v", archivePath, err)
	}
	defer f.Close()
	gr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatalf("gzip reader: %v", err)
	}
	defer gr.Close()
	tr := tar.NewReader(gr)
	files := map[string]string{}
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("tar next: %v", err)
		}
		clean := filepath.ToSlash(filepath.Clean(hdr.Name))
		if strings.HasPrefix(clean, "../") || strings.HasPrefix(clean, "/") {
			t.Fatalf("unsafe tar path: %s", hdr.Name)
		}
		dst := filepath.Join(destDir, filepath.FromSlash(clean))
		if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
			t.Fatal(err)
		}
		out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := io.Copy(out, tr); err != nil {
			_ = out.Close()
			t.Fatal(err)
		}
		_ = out.Close()
		files[clean] = dst
	}
	return files
}

func checkSQLiteIntegrityAndFK(t *testing.T, dbPath string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open sqlite %s: %v", dbPath, err)
	}
	t.Cleanup(func() { _ = db.Close() })
	var ic string
	if err := db.QueryRow(`PRAGMA integrity_check`).Scan(&ic); err != nil || ic != "ok" {
		t.Fatalf("%s integrity_check failed: err=%v res=%q", filepath.Base(dbPath), err, ic)
	}
	rows, err := db.Query(`PRAGMA foreign_key_check`)
	if err != nil {
		t.Fatalf("%s foreign_key_check err: %v", filepath.Base(dbPath), err)
	}
	defer rows.Close()
	if rows.Next() {
		var tbl, parent string
		var rowid, fkid sql.NullInt64
		_ = rows.Scan(&tbl, &rowid, &parent, &fkid)
		t.Fatalf("%s foreign_key_check failed: table=%s rowid=%d parent=%s", filepath.Base(dbPath), tbl, rowid.Int64, parent)
	}
	return db
}

func TestMetadataOnlyBackupStrictLibraryScopeAssetsAndRestore(t *testing.T) {
	ctx := context.Background()
	idA, idB, stA, stB, rootA, rootB, libA, libB, _, _, resolveA, _ := setupTwoBackupNodes(t)
	rootHidden := t.TempDir()
	libHidden, err := stA.CreateLibrary(ctx, storage.Library{Name: "A-Hidden", Roots: []string{rootHidden}})
	if err != nil {
		t.Fatal(err)
	}
	_ = stB.SetPeerLibraryPermission(ctx, storage.PeerLibraryPermission{
		NodeID: idA.NodeID, LibraryID: libB.LibraryID, CanBrowse: true, CanBackup: true,
	})

	// Seed assets: shared cover, hidden cover, peer cached cover, orphan asset.
	_ = os.WriteFile(filepath.Join(stA.AssetsDir(), "cover-shr.jpg"), []byte("SHARED-COVER-JPG"), 0o600)
	_ = os.WriteFile(filepath.Join(stA.AssetsDir(), "cover-hid.jpg"), []byte("HIDDEN-COVER-JPG"), 0o600)
	_ = os.WriteFile(filepath.Join(stA.AssetsDir(), "peer-"+string(idB.NodeID)+"-abc.img"), []byte("PEER-CACHE"), 0o600)
	_ = os.WriteFile(filepath.Join(stA.AssetsDir(), "orphan.jpg"), []byte("ORPHAN-ASSET"), 0o600)

	// Seed works:
	// 1) SHR-001 exclusively in A-Main
	// 2) HID-001 exclusively in A-Hidden
	// 3) SPAN-001 spanning BOTH A-Main (edSpanMain) and A-Hidden (edSpanHidden), sharing performer/tag with HID-001
	mShr, _ := identity.MediaIDForCode("std", "SHR-001")
	mHid, _ := identity.MediaIDForCode("std", "HID-001")
	mSpan, _ := identity.MediaIDForCode("std", "SPAN-001")

	_, _ = stA.UpsertWork(ctx, storage.WorkMetadataUpdate{
		MediaID: mShr, Namespace: "std", Code: "SHR-001", Title: "Shared Harbor",
		StudioName: "SharedStudio", SeriesName: "SharedSeries", CoverAsset: "cover-shr.jpg",
		Performers: []string{"SharedActor"}, Tags: []string{"SharedTag"},
		ReviewState: "reviewed", Source: storage.SourceUser,
	})
	_, _ = stA.UpsertWork(ctx, storage.WorkMetadataUpdate{
		MediaID: mHid, Namespace: "std", Code: "HID-001", Title: "Hidden Secret Title",
		StudioName: "HiddenStudio", SeriesName: "HiddenSeries", CoverAsset: "cover-hid.jpg",
		Performers: []string{"HiddenActor", "CommonActor"}, Tags: []string{"HiddenTag", "CommonTag"},
		Source: storage.SourceUser,
	})
	_, _ = stA.UpsertWork(ctx, storage.WorkMetadataUpdate{
		MediaID: mSpan, Namespace: "std", Code: "SPAN-001", Title: "Spanning Work",
		StudioName: "SharedStudio", Performers: []string{"CommonActor"}, Tags: []string{"CommonTag"},
		Source: storage.SourceUser,
	})

	_ = stA.SetFieldLock(ctx, mShr, "title", true)
	_ = stA.SetFieldLock(ctx, mShr, "studio", true)
	_ = stA.SetFieldLock(ctx, mHid, "title", true)
	_, _ = stA.UpsertReviewItem(ctx, storage.ReviewItem{MediaID: mShr, Kind: "metadata_conflict", Summary: "Shared Review"})
	_, _ = stA.UpsertReviewItem(ctx, storage.ReviewItem{MediaID: mHid, Kind: "metadata_conflict", Summary: "Hidden Review"})

	edShr, _ := stA.AddEdition(ctx, identity.Edition{MediaID: mShr, Label: "Original", CutKind: identity.CutStandard, DurationMs: 60000})
	edHid, _ := stA.AddEdition(ctx, identity.Edition{MediaID: mHid, Label: "HiddenCut", CutKind: identity.CutStandard, DurationMs: 60000})
	edSpanMain, _ := stA.AddEdition(ctx, identity.Edition{MediaID: mSpan, Label: "MainCut", CutKind: identity.CutStandard, DurationMs: 60000})
	edSpanHidden, _ := stA.AddEdition(ctx, identity.Edition{MediaID: mSpan, Label: "HiddenCut", CutKind: identity.CutDirectorsCut, DurationMs: 90000})

	_, _ = stA.AddMediaFile(ctx, identity.MediaFile{MediaID: mShr, EditionID: edShr.EditionID, LibraryID: libA.LibraryID, RootPath: rootA, RelPath: "SHR-001.mp4", SizeBytes: 100, Available: true})
	_, _ = stA.AddMediaFile(ctx, identity.MediaFile{MediaID: mHid, EditionID: edHid.EditionID, LibraryID: libHidden.LibraryID, RootPath: rootHidden, RelPath: "HID-001.mp4", SizeBytes: 200, Available: true})
	_, _ = stA.AddMediaFile(ctx, identity.MediaFile{MediaID: mSpan, EditionID: edSpanMain.EditionID, LibraryID: libA.LibraryID, RootPath: rootA, RelPath: "SPAN-001-main.mp4", SizeBytes: 150, Available: true})
	_, _ = stA.AddMediaFile(ctx, identity.MediaFile{MediaID: mSpan, EditionID: edSpanHidden.EditionID, LibraryID: libHidden.LibraryID, RootPath: rootHidden, RelPath: "SPAN-001-hidden.mp4", SizeBytes: 250, Available: true})

	_, _ = stA.UpsertLocalCatalogEntry(ctx, mShr, libA.LibraryID, "std", "SHR-001", storage.AvailabilityAvailable, 2)
	_, _ = stA.UpsertLocalCatalogEntry(ctx, mHid, libHidden.LibraryID, "std", "HID-001", storage.AvailabilityAvailable, 2)
	_, _ = stA.UpsertLocalCatalogEntry(ctx, mSpan, libA.LibraryID, "std", "SPAN-001", storage.AvailabilityAvailable, 2)
	_, _ = stA.UpsertLocalCatalogEntry(ctx, mSpan, libHidden.LibraryID, "std", "SPAN-001", storage.AvailabilityAvailable, 2)

	// Seed peer metadata cache to confirm it never enters backups.
	_ = stA.CachePeerMetadata(ctx, idB.NodeID, mHid, 1, `{"title":"PeerCached"}`, time.Hour)

	// Seed userdata for shared, hidden, and spanning editions.
	_, _ = stA.SetFavorite(ctx, mShr, true, 5, "SharedNote")
	_, _ = stA.SetFavorite(ctx, mHid, true, 5, "HiddenSecretNote")
	_, _ = stA.SetFavorite(ctx, mSpan, true, 4, "SpanNote")
	_, _ = stA.RecordEditionProgress(ctx, mShr, edShr.EditionID, 12000, 60000, false)
	_, _ = stA.RecordEditionProgress(ctx, mHid, edHid.EditionID, 33000, 60000, false)
	_, _ = stA.RecordEditionProgress(ctx, mSpan, edSpanMain.EditionID, 15000, 60000, false)
	_, _ = stA.RecordEditionProgress(ctx, mSpan, edSpanHidden.EditionID, 45000, 90000, false)
	shrList, _ := stA.CreateCustomList(ctx, "SharedList")
	hidList, _ := stA.CreateCustomList(ctx, "HiddenList")
	_ = stA.SetCustomListItem(ctx, shrList.ListID, mShr, true)
	_ = stA.SetCustomListItem(ctx, hidList.ListID, mHid, true)

	// Exercise concurrent database writes while the metadata_only backup executes.
	var stopWriters atomic.Bool
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		for i := 0; !stopWriters.Load() && i < 20; i++ {
			_, _ = stA.RecordEditionProgress(ctx, mHid, edHid.EditionID, int64(34000+i), 60000, false)
			time.Sleep(2 * time.Millisecond)
		}
	}()

	rule, err := stA.UpsertBackupRule(ctx, storage.BackupRule{
		LibraryID: libA.LibraryID, TargetNodeID: idB.NodeID,
		Mode: storage.BackupMetadataOnly, IncludeUserdata: true, Enabled: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	n, err := RunRule(ctx, stA, idA, rule, resolveA)
	stopWriters.Store(true)
	<-writerDone
	if err != nil || n != 1 {
		t.Fatalf("RunRule metadata_only: n=%d err=%v, want 1", n, err)
	}

	// Find actual received .tar.gz on Node B.
	metaDir := filepath.Join(rootB, ".media-metadata-backups", string(idA.NodeID), string(libA.LibraryID))
	matches, err := filepath.Glob(filepath.Join(metaDir, "*.tar.gz"))
	if err != nil || len(matches) != 1 {
		t.Fatalf("expected 1 metadata bundle under %s, got %v err=%v", metaDir, matches, err)
	}
	bundlePath := matches[0]
	extractedDir := t.TempDir()
	files := extractTarGzForTest(t, bundlePath, extractedDir)

	// 1. Check Assets scope: ONLY cover-shr.jpg; ZERO hidden/peer/orphan assets.
	if _, ok := files["assets/cover-shr.jpg"]; !ok {
		t.Fatalf("expected assets/cover-shr.jpg in bundle, got keys=%v", files)
	}
	for k := range files {
		if strings.Contains(k, "cover-hid") || strings.Contains(k, "peer-") || strings.Contains(k, "orphan") {
			t.Fatalf("unrelated asset leaked into single-library metadata bundle: %s", k)
		}
	}

	// 2. Check db/catalog.db: ONLY A-Main entries, ZERO A-Hidden/HID-001/peer_cursors.
	catDB := checkSQLiteIntegrityAndFK(t, files["db/catalog.db"])
	var cnt int
	_ = catDB.QueryRow(`SELECT COUNT(*) FROM catalog_entries WHERE library_id != ? OR code = 'HID-001'`, string(libA.LibraryID)).Scan(&cnt)
	if cnt != 0 {
		t.Fatalf("catalog.db leaked %d unselected rows", cnt)
	}
	_ = catDB.QueryRow(`SELECT COUNT(*) FROM catalog_entries WHERE library_id = ? AND deleted = 0`, string(libA.LibraryID)).Scan(&cnt)
	if cnt != 2 {
		t.Fatalf("catalog.db expected 2 entries (SHR-001, SPAN-001), got %d", cnt)
	}
	_ = catDB.QueryRow(`SELECT COUNT(*) FROM peer_cursors`).Scan(&cnt)
	if cnt != 0 {
		t.Fatalf("catalog.db leaked %d peer_cursors rows", cnt)
	}

	// 3. Check db/media.db: strict single-library scope, zero hidden data, zero host paths, zero peer/secret tables.
	medDB := checkSQLiteIntegrityAndFK(t, files["db/media.db"])
	_ = medDB.QueryRow(`SELECT COUNT(*) FROM libraries WHERE library_id != ? OR name = 'A-Hidden'`, string(libA.LibraryID)).Scan(&cnt)
	if cnt != 0 {
		t.Fatalf("media.db leaked %d unselected libraries (A-Hidden present!)", cnt)
	}
	_ = medDB.QueryRow(`SELECT COUNT(*) FROM works WHERE code = 'HID-001'`).Scan(&cnt)
	if cnt != 0 {
		t.Fatalf("media.db leaked hidden work HID-001 (count=%d)", cnt)
	}
	_ = medDB.QueryRow(`SELECT COUNT(*) FROM works`).Scan(&cnt)
	if cnt != 2 {
		t.Fatalf("media.db expected 2 works (SHR-001, SPAN-001), got %d", cnt)
	}
	_ = medDB.QueryRow(`SELECT COUNT(*) FROM editions WHERE edition_id IN (?, ?)`, string(edHid.EditionID), string(edSpanHidden.EditionID)).Scan(&cnt)
	if cnt != 0 {
		t.Fatalf("media.db leaked %d hidden-library editions", cnt)
	}
	_ = medDB.QueryRow(`SELECT COUNT(*) FROM media_files WHERE library_id != ?`, string(libA.LibraryID)).Scan(&cnt)
	if cnt != 0 {
		t.Fatalf("media.db leaked %d media_files from unselected libraries", cnt)
	}
	// Host absolute paths MUST NOT leak into library_roots or media_files.
	_ = medDB.QueryRow(`SELECT COUNT(*) FROM library_roots WHERE root_path = ? OR root_path = ?`, rootA, rootHidden).Scan(&cnt)
	if cnt != 0 {
		t.Fatalf("media.db library_roots leaked host absolute path (count=%d)", cnt)
	}
	_ = medDB.QueryRow(`SELECT COUNT(*) FROM media_files WHERE root_path = ? OR root_path = ?`, rootA, rootHidden).Scan(&cnt)
	if cnt != 0 {
		t.Fatalf("media.db media_files leaked host absolute path (count=%d)", cnt)
	}
	// Shared entities kept; hidden-only entities excluded.
	_ = medDB.QueryRow(`SELECT COUNT(*) FROM studios WHERE name = 'HiddenStudio'`).Scan(&cnt)
	if cnt != 0 {
		t.Fatalf("media.db leaked HiddenStudio")
	}
	_ = medDB.QueryRow(`SELECT COUNT(*) FROM performers WHERE name = 'HiddenActor'`).Scan(&cnt)
	if cnt != 0 {
		t.Fatalf("media.db leaked HiddenActor")
	}
	_ = medDB.QueryRow(`SELECT COUNT(*) FROM performers WHERE name = 'CommonActor'`).Scan(&cnt)
	if cnt != 1 {
		t.Fatalf("media.db missing shared CommonActor (count=%d)", cnt)
	}
	_ = medDB.QueryRow(`SELECT COUNT(*) FROM tags WHERE name = 'HiddenTag'`).Scan(&cnt)
	if cnt != 0 {
		t.Fatalf("media.db leaked HiddenTag")
	}
	_ = medDB.QueryRow(`SELECT COUNT(*) FROM tags WHERE name = 'CommonTag'`).Scan(&cnt)
	if cnt != 1 {
		t.Fatalf("media.db missing shared CommonTag (count=%d)", cnt)
	}
	_ = medDB.QueryRow(`SELECT COUNT(*) FROM series WHERE name = 'HiddenSeries'`).Scan(&cnt)
	if cnt != 0 {
		t.Fatalf("media.db leaked HiddenSeries")
	}
	// Peer/credentials/machine-state tables MUST be empty.
	for _, tbl := range []string{"paired_peers", "peer_library_permissions", "peer_metadata_cache", "fetch_providers", "fetch_cache", "tasks", "backup_rules", "backup_copies", "optimizer_jobs", "optimizer_recovery"} {
		_ = medDB.QueryRow("SELECT COUNT(*) FROM " + tbl).Scan(&cnt)
		if cnt != 0 {
			t.Fatalf("media.db leaked %d rows in %s", cnt, tbl)
		}
	}
	// FTS5 in media.db must match Shared and NOT match Hidden.
	_ = medDB.QueryRow(`SELECT COUNT(*) FROM works_fts WHERE works_fts MATCH '"Hidden"'`).Scan(&cnt)
	if cnt != 0 {
		t.Fatalf("media.db works_fts leaked Hidden terms (count=%d)", cnt)
	}
	_ = medDB.QueryRow(`SELECT COUNT(*) FROM works_fts WHERE works_fts MATCH '"Shared"'`).Scan(&cnt)
	if cnt < 1 {
		t.Fatalf("media.db works_fts missing Shared terms")
	}

	// 4. Check db/userdata.db: ONLY scoped works/editions/lists; ZERO hidden notes/progress/cursors.
	udDB := checkSQLiteIntegrityAndFK(t, files["db/userdata.db"])
	_ = udDB.QueryRow(`SELECT COUNT(*) FROM favorites WHERE media_id = ? OR note = 'HiddenSecretNote'`, string(mHid)).Scan(&cnt)
	if cnt != 0 {
		t.Fatalf("userdata.db leaked hidden favorite/note (count=%d)", cnt)
	}
	_ = udDB.QueryRow(`SELECT COUNT(*) FROM favorites WHERE media_id = ? AND note = 'SharedNote'`, string(mShr)).Scan(&cnt)
	if cnt != 1 {
		t.Fatalf("userdata.db missing shared favorite")
	}
	_ = udDB.QueryRow(`SELECT COUNT(*) FROM edition_progress WHERE edition_id IN (?, ?)`, string(edHid.EditionID), string(edSpanHidden.EditionID)).Scan(&cnt)
	if cnt != 0 {
		t.Fatalf("userdata.db leaked hidden edition progress (count=%d)", cnt)
	}
	_ = udDB.QueryRow(`SELECT COUNT(*) FROM watch_history WHERE edition_id IN (?, ?)`, string(edHid.EditionID), string(edSpanHidden.EditionID)).Scan(&cnt)
	if cnt != 0 {
		t.Fatalf("userdata.db leaked hidden watch_history (count=%d)", cnt)
	}
	_ = udDB.QueryRow(`SELECT COUNT(*) FROM custom_lists WHERE name = 'HiddenList'`).Scan(&cnt)
	if cnt != 0 {
		t.Fatalf("userdata.db leaked HiddenList")
	}
	_ = udDB.QueryRow(`SELECT COUNT(*) FROM custom_lists WHERE name = 'SharedList'`).Scan(&cnt)
	if cnt != 1 {
		t.Fatalf("userdata.db missing SharedList")
	}
	_ = udDB.QueryRow(`SELECT COUNT(*) FROM userdata_peer_cursors`).Scan(&cnt)
	if cnt != 0 {
		t.Fatalf("userdata.db leaked userdata_peer_cursors")
	}
	_ = udDB.QueryRow(`SELECT COUNT(*) FROM userdata_oplog WHERE entity_id = ? OR op_json LIKE '%HiddenSecretNote%' OR op_json LIKE '%HiddenList%'`, string(mHid)).Scan(&cnt)
	if cnt != 0 {
		t.Fatalf("userdata.db userdata_oplog leaked hidden ops (count=%d)", cnt)
	}

	// 5. Verify IncludeUserdata=false omits db/userdata.db completely.
	ruleNoUD, _ := stA.UpsertBackupRule(ctx, storage.BackupRule{
		LibraryID: libA.LibraryID, TargetNodeID: idB.NodeID,
		Mode: storage.BackupMetadataOnly, IncludeUserdata: false, Enabled: true,
	})
	if n2, err := RunRule(ctx, stA, idA, ruleNoUD, resolveA); err != nil || n2 != 1 {
		t.Fatalf("RunRule metadata_only without userdata: n=%d err=%v", n2, err)
	}
	matches2, _ := filepath.Glob(filepath.Join(metaDir, "*.tar.gz"))
	var noUDBundle string
	for _, m := range matches2 {
		if m != bundlePath {
			noUDBundle = m
		}
	}
	if noUDBundle == "" {
		t.Fatalf("expected second metadata bundle without userdata under %s", metaDir)
	}
	filesNoUD := extractTarGzForTest(t, noUDBundle, t.TempDir())
	if _, hasUD := filesNoUD["db/userdata.db"]; hasUD {
		t.Fatal("IncludeUserdata=false bundle unexpectedly contained db/userdata.db")
	}

	// 6. Verify SnapshotAll still preserves ALL libraries (full local snapshot untouched!).
	fullSnap := t.TempDir()
	if err := stA.SnapshotAll(ctx, fullSnap); err != nil {
		t.Fatalf("SnapshotAll broken: %v", err)
	}
	fullMed := checkSQLiteIntegrityAndFK(t, filepath.Join(fullSnap, "media.db"))
	_ = fullMed.QueryRow(`SELECT COUNT(*) FROM libraries`).Scan(&cnt)
	if cnt != 2 {
		t.Fatalf("SnapshotAll expected 2 libraries, got %d", cnt)
	}

	// 7. Real RestoreMetadataBundle into a fresh Node C and verify full DB/FTS/entity/lock/asset/userdata consistency.
	nodeCID := identity.NewNodeID()
	stC, err := storage.Open(ctx, t.TempDir(), nodeCID, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer stC.Close()
	restoredRoot := t.TempDir()
	rep, err := RestoreMetadataBundle(ctx, bundlePath, stC, restoredRoot, true)
	if err != nil {
		t.Fatalf("RestoreMetadataBundle: %v", err)
	}
	if rep.WorksRestored != 2 || rep.EditionsRestored != 2 || rep.AssetsRestored != 1 {
		t.Fatalf("unexpected restore report: %+v", rep)
	}
	if _, err := stC.GetWork(ctx, mHid); err == nil {
		t.Fatal("hidden work restored into Node C!")
	}
	wkShr, err := stC.GetWork(ctx, mShr)
	if err != nil || wkShr.Title != "Shared Harbor" || wkShr.ReviewState != "pending" {
		t.Fatalf("restored SHR-001 mismatch: %+v err=%v", wkShr, err)
	}
	reviewsC, err := stC.ListReviewItems(ctx, "pending", 20)
	if err != nil || len(reviewsC) != 1 || reviewsC[0].Summary != "Shared Review" {
		t.Fatalf("restored review_items mismatch: %+v err=%v", reviewsC, err)
	}
	relShr, err := stC.GetWorkRelations(ctx, mShr)
	if err != nil || relShr.StudioName != "SharedStudio" || relShr.SeriesName != "SharedSeries" || len(relShr.Performers) != 1 || len(relShr.Tags) != 1 {
		t.Fatalf("restored SHR-001 relations mismatch: %+v err=%v", relShr, err)
	}
	locksC, _ := stC.ListFieldLocks(ctx, mShr)
	if len(locksC) != 2 {
		t.Fatalf("restored field locks expected 2, got %v", locksC)
	}
	if gotCov, err := os.ReadFile(filepath.Join(stC.AssetsDir(), "cover-shr.jpg")); err != nil || string(gotCov) != "SHARED-COVER-JPG" {
		t.Fatalf("restored cover asset missing/mismatch: %q err=%v", gotCov, err)
	}
	if favC, _ := stC.GetFavorite(ctx, mShr); !favC.Favored || favC.Note != "SharedNote" {
		t.Fatalf("restored favorite mismatch: %+v", favC)
	}
	if progC, _ := stC.GetEditionProgress(ctx, edSpanMain.EditionID); progC.PositionMs != 15000 {
		t.Fatalf("restored spanning main edition progress mismatch: %+v", progC)
	}
	if progHidC, _ := stC.GetEditionProgress(ctx, edSpanHidden.EditionID); progHidC.PositionMs != 0 {
		t.Fatalf("hidden edition progress leaked on restore: %+v", progHidC)
	}
	idsC, totalC, err := stC.QueryWorksFiltered(ctx, storage.WorkFilter{Query: "Shared Harbor", Page: 1, PageSize: 10})
	if err != nil || totalC != 1 || len(idsC) != 1 {
		t.Fatalf("restored FTS5 search failed: ids=%v total=%d err=%v", idsC, totalC, err)
	}
	catPath, medPath, udPath := stC.DBPaths()
	checkSQLiteIntegrityAndFK(t, catPath)
	checkSQLiteIntegrityAndFK(t, medPath)
	checkSQLiteIntegrityAndFK(t, udPath)

	// 8. Verify legacy v1 archive (no manifest.json) remains readable & restorable,
	// while a v2 archive declaring a mismatched SourceLibraryID is rejected!
	if err := verifyMetadataBundleArchive(ctx, bundlePath, libHidden.LibraryID); err == nil {
		t.Fatal("expected verifyMetadataBundleArchive to reject bundle when expectedSourceLib mismatches")
	}
	legacyPath := filepath.Join(t.TempDir(), "legacy-v1.tar.gz")
	func() {
		out, err := os.Create(legacyPath)
		if err != nil {
			t.Fatal(err)
		}
		gw := gzip.NewWriter(out)
		tw := tar.NewWriter(gw)
		for _, rel := range []string{"db/catalog.db", "db/media.db"} {
			src := files[rel]
			st, _ := os.Stat(src)
			hdr, _ := tar.FileInfoHeader(st, "")
			hdr.Name = rel
			_ = tw.WriteHeader(hdr)
			f, _ := os.Open(src)
			_, _ = io.Copy(tw, f)
			_ = f.Close()
		}
		_ = tw.Close()
		_ = gw.Close()
		_ = out.Close()
	}()
	if err := verifyMetadataBundleArchive(ctx, legacyPath, libA.LibraryID); err != nil {
		t.Fatalf("legacy v1 bundle should remain compatible: %v", err)
	}
	stD, err := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer stD.Close()
	if repD, err := RestoreMetadataBundle(ctx, legacyPath, stD, t.TempDir(), false); err != nil || repD.WorksRestored != 2 {
		t.Fatalf("RestoreMetadataBundle on legacy v1 bundle failed: rep=%+v err=%v", repD, err)
	}
}
