package storage

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
)

func TestSQLitePoolPragmasEveryConnection(t *testing.T) {
	ctx := context.Background()
	// Include spaces in the data directory path to verify sqliteDSN URI encoding on Windows/Unix.
	dir := filepath.Join(t.TempDir(), "Media Space Dir")
	s, err := Open(ctx, dir, identity.NewNodeID(), func() time.Time { return time.Unix(1700000000, 0).UTC() })
	if err != nil {
		t.Fatalf("Open with spaces: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })

	const nConns = 4
	conns := make([]*sql.Conn, 0, nConns)
	defer func() {
		for _, c := range conns {
			_ = c.Close()
		}
	}()
	// Acquire 4 distinct connections simultaneously so every pooled connection is checked.
	for i := range nConns {
		c, err := s.mediaDB.Conn(ctx)
		if err != nil {
			t.Fatalf("Conn %d: %v", i, err)
		}
		conns = append(conns, c)
	}
	var wg sync.WaitGroup
	errs := make(chan error, nConns)
	for i, c := range conns {
		wg.Add(1)
		go func(idx int, conn *sql.Conn) {
			defer wg.Done()
			var fk, busy int
			if err := conn.QueryRowContext(ctx, "PRAGMA foreign_keys;").Scan(&fk); err != nil {
				errs <- err
				return
			}
			if err := conn.QueryRowContext(ctx, "PRAGMA busy_timeout;").Scan(&busy); err != nil {
				errs <- err
				return
			}
			if fk != 1 || busy < 5000 {
				t.Errorf("conn %d pragmas: foreign_keys=%d busy_timeout=%d, want 1 and >=5000", idx, fk, busy)
			}
		}(i, c)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

func TestCrossWorkEditionFKAndDuplicatePathRejected(t *testing.T) {
	s, _ := newTestStore(t)
	ctx := context.Background()

	lib, err := s.CreateLibrary(ctx, Library{Name: "Main", Roots: []string{t.TempDir()}})
	if err != nil {
		t.Fatal(err)
	}
	m1, _ := identity.MediaIDForCode(identity.NamespaceStandard, "INT-001")
	m2, _ := identity.MediaIDForCode(identity.NamespaceStandard, "INT-002")
	for _, pair := range []struct {
		id   identity.MediaID
		code string
	}{{m1, "INT-001"}, {m2, "INT-002"}} {
		if _, err := s.UpsertWork(ctx, WorkMetadataUpdate{
			MediaID: pair.id, Namespace: identity.NamespaceStandard, Code: pair.code, Title: pair.code, Source: SourceUser,
		}); err != nil {
			t.Fatal(err)
		}
	}
	ed1, err := s.AddEdition(ctx, identity.Edition{MediaID: m1, Label: "Std", DurationMs: 3600_000})
	if err != nil {
		t.Fatal(err)
	}

	// Rebinding existing edition_id to a different media_id must fail.
	if _, err := s.AddEdition(ctx, identity.Edition{EditionID: ed1.EditionID, MediaID: m2, Label: "Hijack", DurationMs: 3600_000}); err == nil {
		t.Fatal("expected AddEdition to reject rebinding edition_id across works")
	}

	// Inserting a media_file linking m2 with m1's edition must fail at the SQLite FK layer.
	if _, err := s.AddMediaFile(ctx, identity.MediaFile{
		MediaID: m2, EditionID: ed1.EditionID, LibraryID: lib.LibraryID,
		RootPath: lib.Roots[0], RelPath: "cross.mp4", Available: true,
	}); err == nil {
		t.Fatal("expected media_files composite FK to reject cross-work (edition_id, media_id)")
	}

	// Inserting an external_identity linking m2 with m1's edition must fail via trigger.
	if err := s.UpsertExternalIdentity(ctx, "source", "default", "p-cross", m2, ed1.EditionID, 0.9, "{}"); err == nil {
		t.Fatal("expected external_identities trigger to reject cross-work edition_id")
	}

	// Updating an existing valid external_identity to a mismatched edition must also fail.
	if err := s.UpsertExternalIdentity(ctx, "source", "default", "p-ok", m1, ed1.EditionID, 0.9, "{}"); err != nil {
		t.Fatalf("valid UpsertExternalIdentity: %v", err)
	}
	ed2, err := s.AddEdition(ctx, identity.Edition{MediaID: m2, Label: "Other", DurationMs: 3600_000})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.mediaDB.ExecContext(ctx, `UPDATE external_identities SET edition_id = ? WHERE external_id = 'p-ok'`, string(ed2.EditionID)); err == nil {
		t.Fatal("expected external_identities update trigger to reject cross-work edition_id")
	}

	// Duplicate (library_id, root_path, rel_path) with two distinct explicit FileIDs must be rejected by UNIQUE constraint.
	f1, err := s.AddMediaFile(ctx, identity.MediaFile{
		MediaID: m1, EditionID: ed1.EditionID, LibraryID: lib.LibraryID,
		RootPath: lib.Roots[0], RelPath: "same.mp4", ContentHash: "aaa", Available: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.mediaDB.ExecContext(ctx, `
		INSERT INTO media_files (file_id, media_id, edition_id, library_id, root_path, rel_path, available, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, 1, 1)`,
		string(identity.NewFileID()), string(m1), string(ed1.EditionID), string(lib.LibraryID), lib.Roots[0], "same.mp4"); err == nil {
		t.Fatal("expected UNIQUE (library_id, root_path, rel_path) constraint to reject duplicate path")
	} else if !containsCI(err.Error(), "unique") {
		t.Fatalf("expected UNIQUE constraint error, got: %v", err)
	}
	// Calling AddMediaFile with omitted FileID on the same path reuses f1.FileID instead of duplicating.
	f1Again, err := s.AddMediaFile(ctx, identity.MediaFile{
		MediaID: m1, EditionID: ed1.EditionID, LibraryID: lib.LibraryID,
		RootPath: lib.Roots[0], RelPath: "same.mp4", ContentHash: "aaa", Available: true,
	})
	if err != nil || f1Again.FileID != f1.FileID {
		t.Fatalf("expected AddMediaFile to reuse %s, got %+v err=%v", f1.FileID, f1Again, err)
	}
}

func TestReconcileCatalogRepairsDrift(t *testing.T) {
	s, _ := newTestStore(t)
	ctx := context.Background()

	lib, err := s.CreateLibrary(ctx, Library{Name: "Main", Roots: []string{t.TempDir()}})
	if err != nil {
		t.Fatal(err)
	}
	mid, _ := identity.MediaIDForCode(identity.NamespaceStandard, "REC-001")
	if _, err := s.UpsertWork(ctx, WorkMetadataUpdate{
		MediaID: mid, Namespace: identity.NamespaceStandard, Code: "REC-001", Title: "Reconcile Me", Source: SourceUser,
	}); err != nil {
		t.Fatal(err)
	}
	ed, _ := s.AddEdition(ctx, identity.Edition{MediaID: mid, Label: "Std", DurationMs: 1200_000})
	if _, err := s.AddMediaFile(ctx, identity.MediaFile{
		MediaID: mid, EditionID: ed.EditionID, LibraryID: lib.LibraryID,
		RootPath: lib.Roots[0], RelPath: "REC-001.mp4", Available: true,
	}); err != nil {
		t.Fatal(err)
	}
	// Simulate drift: media.db has REC-001 but catalog.db is missing it, plus an orphan entry exists.
	orphan, _ := identity.MediaIDForCode(identity.NamespaceStandard, "ORP-999")
	if _, err := s.UpsertLocalCatalogEntry(ctx, orphan, lib.LibraryID, identity.NamespaceStandard, "ORP-999", AvailabilityAvailable, 1); err != nil {
		t.Fatal(err)
	}

	repaired, err := s.ReconcileCatalog(ctx)
	if err != nil {
		t.Fatalf("ReconcileCatalog: %v", err)
	}
	if repaired < 2 {
		t.Fatalf("expected >=2 repairs (missing + orphan), got %d", repaired)
	}
	page, err := s.QueryGlobalCatalog(ctx, CatalogQuery{Scope: "local"})
	if err != nil || page.Total != 1 || page.Items[0].MediaID != mid {
		t.Fatalf("after reconcile want only %s, got %+v err=%v", mid, page, err)
	}
}

func TestFieldLockCanonicalNormalizationAndMediaV7ToV8Migration(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbDir := filepath.Join(dir, "db")
	if err := os.MkdirAll(dbDir, 0o700); err != nil {
		t.Fatal(err)
	}
	mediaPath := filepath.Join(dbDir, "media.db")
	var v7Migs []migration
	for _, m := range mediaMigrations {
		if m.version <= 7 {
			v7Migs = append(v7Migs, m)
		}
	}
	if len(v7Migs) == 0 {
		t.Fatal("expected v1..v7 mediaMigrations")
	}
	db, err := openSQLite(ctx, mediaPath, v7Migs, func() int64 { return 1700000000 })
	if err != nil {
		t.Fatalf("open v7 media.db: %v", err)
	}
	libID := string(identity.NewLibraryID())
	mid, _ := identity.MediaIDForCode(identity.NamespaceStandard, "MIG-708")
	edID := string(identity.NewEditionID())
	fKeep := string(identity.NewFileID())
	fDup := string(identity.NewFileID())
	for _, stmt := range []struct {
		q    string
		args []any
	}{
		{`INSERT INTO libraries (library_id, name, mode, path_template, created_at, updated_at) VALUES (?, 'Legacy', 'index_only', '', 1, 1)`, []any{libID}},
		{`INSERT INTO library_roots (library_id, root_path, available) VALUES (?, '/data', 1)`, []any{libID}},
		{`INSERT INTO works (media_id, namespace, code, title, translated_title, studio_id, series_id, release_date, synopsis, cover_asset, metadata_revision, updated_at) VALUES (?, 'std', 'MIG-708', 'Legacy Work', '', '', '', '', '', '', 2, 1)`, []any{string(mid)}},
		{`INSERT INTO editions (edition_id, media_id, label, cut_kind, duration_ms, created_at) VALUES (?, ?, 'Original', 'standard', 3600000, 1)`, []any{edID, string(mid)}},
		{`INSERT INTO media_files (file_id, media_id, edition_id, library_id, root_path, rel_path, size_bytes, content_hash, origin_file_id, available, updated_at) VALUES (?, ?, ?, ?, '/data', 'dup.mkv', 100, 'hash1', '', 1, 1)`, []any{fDup, string(mid), edID, libID}},
		{`INSERT INTO media_files (file_id, media_id, edition_id, library_id, root_path, rel_path, size_bytes, content_hash, origin_file_id, available, updated_at) VALUES (?, ?, ?, ?, '/data', 'dup.mkv', 100, 'hash1', 'orig-file-123', 1, 2)`, []any{fKeep, string(mid), edID, libID}},
		{`INSERT INTO field_locks (media_id, field_name, locked_by, locked_at) VALUES (?, 'studio_id', 'user', 1), (?, 'series_id', 'user', 1)`, []any{string(mid), string(mid)}},
	} {
		if _, err = db.ExecContext(ctx, stmt.q, stmt.args...); err != nil {
			_ = db.Close()
			t.Fatalf("seed v7 (%s): %v", stmt.q, err)
		}
	}
	_ = db.Close()

	// Open with full migrations -> triggers v7 -> v8.
	s, err := Open(ctx, dir, identity.NewNodeID(), func() time.Time { return time.Unix(1700000100, 0).UTC() })
	if err != nil {
		t.Fatalf("Open (v7->v8): %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })

	files, err := s.ListMediaFiles(ctx, mid)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 1 || files[0].FileID != identity.FileID(fKeep) || files[0].OriginFileID != "orig-file-123" {
		t.Fatalf("v8 dedup should keep row with origin_file_id=%s, got %+v", fKeep, files)
	}
	locks, err := s.ListFieldLocks(ctx, mid)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(locks, "studio") || !slices.Contains(locks, "series") {
		t.Fatalf("expected studio_id/series_id normalized to studio/series, got %v", locks)
	}
	if slices.Contains(locks, "studio_id") || slices.Contains(locks, "series_id") {
		t.Fatalf("legacy lock alias survived v8 migration: %v", locks)
	}
	// Verify SetFieldLock also canonicalizes aliases at runtime.
	if err := s.SetFieldLock(ctx, mid, "cover_asset", true); err != nil {
		t.Fatal(err)
	}
	locks, _ = s.ListFieldLocks(ctx, mid)
	if !slices.Contains(locks, "cover") {
		t.Fatalf("expected cover_asset canonicalized to cover, got %v", locks)
	}
}

func containsCI(s, sub string) bool {
	return strings.Contains(strings.ToLower(s), strings.ToLower(sub))
}
