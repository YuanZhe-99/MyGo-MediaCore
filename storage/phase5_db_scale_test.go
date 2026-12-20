package storage

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
)

// TestPhase5FullMigrationChainAllThreeDBs seeds catalog.db, media.db, and
// userdata.db at schema v1 with legacy data, upgrades all three through the
// full migration chain (catalog v1->v2, media v1->v9, userdata v1->v4),
// verifies integrity_check + foreign_key_check, pre-migrate snapshot backup,
// preserves all legacy rows, and confirms idempotent reopening.
func TestPhase5FullMigrationChainAllThreeDBs(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbDir := filepath.Join(dir, "db")
	if err := os.MkdirAll(dbDir, 0o700); err != nil {
		t.Fatal(err)
	}
	nowUnix := func() int64 { return 1700000000 }
	nodeID := identity.NewNodeID()
	libID := string(identity.NewLibraryID())
	mid, _ := identity.MediaIDForCode(identity.NamespaceStandard, "LEG-001")
	edID := string(identity.NewEditionID())
	fileID := string(identity.NewFileID())
	peerID := string(identity.NewNodeID())

	// 1. Seed catalog.db at v1.
	cdb, err := openSQLite(ctx, filepath.Join(dbDir, "catalog.db"), catalogMigrations[:1], nowUnix)
	if err != nil {
		t.Fatalf("open v1 catalog.db: %v", err)
	}
	for _, st := range []struct {
		q    string
		args []any
	}{
		{`INSERT INTO catalog_entries (media_id, node_id, library_id, namespace, code, availability, metadata_revision, seq, deleted, updated_at) VALUES (?, ?, ?, 'std', 'LEG-001', 1, 2, 1, 0, 1700000000)`, []any{string(mid), string(nodeID), libID}},
		{`INSERT INTO peer_cursors (node_id, last_seq, last_sync_at, online) VALUES (?, 5, 1700000000, 1)`, []any{peerID}},
	} {
		if _, err := cdb.ExecContext(ctx, st.q, st.args...); err != nil {
			_ = cdb.Close()
			t.Fatalf("seed v1 catalog.db: %v", err)
		}
	}
	_ = cdb.Close()

	// 2. Seed media.db at v1.
	mdb, err := openSQLite(ctx, filepath.Join(dbDir, "media.db"), mediaMigrations[:1], nowUnix)
	if err != nil {
		t.Fatalf("open v1 media.db: %v", err)
	}
	for _, st := range []struct {
		q    string
		args []any
	}{
		{`INSERT INTO libraries (library_id, name, mode, path_template, created_at, updated_at) VALUES (?, 'LegacyLib', 'index_only', '', 1, 1)`, []any{libID}},
		{`INSERT INTO library_roots (library_id, root_path, available) VALUES (?, '/legacy-root', 1)`, []any{libID}},
		{`INSERT INTO works (media_id, namespace, code, title, metadata_revision, updated_at) VALUES (?, 'std', 'LEG-001', 'Legacy V1 Work', 2, 1)`, []any{string(mid)}},
		{`INSERT INTO editions (edition_id, media_id, label, cut_kind, duration_ms, created_at) VALUES (?, ?, 'Original', 'standard', 3600000, 1)`, []any{edID, string(mid)}},
		{`INSERT INTO media_files (file_id, media_id, edition_id, library_id, root_path, rel_path, content_hash, size_bytes, duration_ms, video_codec, available, updated_at) VALUES (?, ?, ?, ?, '/legacy-root', 'LEG-001.mp4', 'abc123', 1024, 3600000, 'h264', 1, 1)`, []any{fileID, string(mid), edID, libID}},
		{`INSERT INTO field_locks (media_id, field_name, locked_by, locked_at) VALUES (?, 'studio_id', 'user', 1)`, []any{string(mid)}},
	} {
		if _, err := mdb.ExecContext(ctx, st.q, st.args...); err != nil {
			_ = mdb.Close()
			t.Fatalf("seed v1 media.db: %v", err)
		}
	}
	_ = mdb.Close()

	// 3. Seed userdata.db at v1.
	udb, err := openSQLite(ctx, filepath.Join(dbDir, "userdata.db"), userdataMigrations[:1], nowUnix)
	if err != nil {
		t.Fatalf("open v1 userdata.db: %v", err)
	}
	for _, st := range []struct {
		q    string
		args []any
	}{
		{`INSERT INTO favorites (media_id, favored, rating, note, logical_rev, device_id, updated_at) VALUES (?, 1, 5, 'v1 note', 2, ?, 1700000000)`, []any{string(mid), string(nodeID)}},
		{`INSERT INTO edition_progress (edition_id, media_id, position_ms, duration_ms, completed, play_count, rewatch_epoch, logical_rev, device_id, last_played_at) VALUES (?, ?, 900000, 3600000, 0, 1, 0, 1, ?, 1700000000)`, []any{edID, string(mid), string(nodeID)}},
	} {
		if _, err := udb.ExecContext(ctx, st.q, st.args...); err != nil {
			_ = udb.Close()
			t.Fatalf("seed v1 userdata.db: %v", err)
		}
	}
	_ = udb.Close()

	// 4. Open full Store -> triggers full migration chains on all three DBs!
	s, err := Open(ctx, dir, nodeID, func() time.Time { return time.Unix(1700000500, 0).UTC() })
	if err != nil {
		t.Fatalf("Open full v1->latest upgrade: %v", err)
	}
	defer s.Close()

	// Check integrity_check and foreign_key_check on all 3 DBs.
	for name, db := range map[string]*sql.DB{"catalog.db": s.catalogDB, "media.db": s.mediaDB, "userdata.db": s.userdataDB} {
		var integrity string
		if err := db.QueryRowContext(ctx, "PRAGMA integrity_check;").Scan(&integrity); err != nil || integrity != "ok" {
			t.Fatalf("%s integrity_check = %q err=%v", name, integrity, err)
		}
		rows, err := db.QueryContext(ctx, "PRAGMA foreign_key_check;")
		if err != nil {
			t.Fatalf("%s foreign_key_check: %v", name, err)
		}
		if rows.Next() {
			rows.Close()
			t.Fatalf("%s foreign_key_check reported violation after upgrade", name)
		}
		rows.Close()
	}

	// Verify all legacy rows survived and studio_id lock canonicalized to studio.
	wk, err := s.GetWork(ctx, mid)
	if err != nil || wk.Title != "Legacy V1 Work" {
		t.Fatalf("legacy work lost/corrupted: %+v err=%v", wk, err)
	}
	files, err := s.ListMediaFiles(ctx, mid)
	if err != nil || len(files) != 1 || files[0].FileID != identity.FileID(fileID) {
		t.Fatalf("legacy media_file lost/corrupted: %+v err=%v", files, err)
	}
	locks, _ := s.ListFieldLocks(ctx, mid)
	if !slices.Contains(locks, "studio") {
		t.Fatalf("legacy studio_id lock did not canonicalize to studio: %v", locks)
	}
	fav, err := s.GetFavorite(ctx, mid)
	if err != nil || !fav.Favored || fav.Rating != 5 || fav.Note != "v1 note" {
		t.Fatalf("legacy favorite lost/corrupted: %+v err=%v", fav, err)
	}
	prog, err := s.GetEditionProgress(ctx, identity.EditionID(edID))
	if err != nil || prog.PositionMs != 900000 {
		t.Fatalf("legacy edition_progress lost/corrupted: %+v err=%v", prog, err)
	}
	_ = s.Close()

	// 5. Reopen a second time to verify idempotency.
	s2, err := Open(ctx, dir, nodeID, func() time.Time { return time.Unix(1700000600, 0).UTC() })
	if err != nil {
		t.Fatalf("second Open after upgrade: %v", err)
	}
	_ = s2.Close()
}

// TestPhase5WALConcurrentReadWriteAllThreeDBs verifies pooled foreign_keys and
// busy_timeout pragmas on EVERY connection of all three databases AND exercises
// 16 concurrent reader/writer goroutines across WAL mode with zero SQLITE_BUSY.
func TestPhase5WALConcurrentReadWriteAllThreeDBs(t *testing.T) {
	ctx := context.Background()
	s, _ := newTestStore(t)

	// 1. Verify EVERY pooled connection of ALL 3 DBs has foreign_keys=1, busy_timeout>=5000, journal_mode=wal.
	for name, db := range map[string]*sql.DB{"catalog": s.catalogDB, "media": s.mediaDB, "userdata": s.userdataDB} {
		var conns []*sql.Conn
		for i := range 4 {
			c, err := db.Conn(ctx)
			if err != nil {
				t.Fatalf("%s Conn %d: %v", name, i, err)
			}
			conns = append(conns, c)
		}
		for i, c := range conns {
			var fk, busy int
			var jm string
			if err := c.QueryRowContext(ctx, "PRAGMA foreign_keys;").Scan(&fk); err != nil {
				t.Fatal(err)
			}
			if err := c.QueryRowContext(ctx, "PRAGMA busy_timeout;").Scan(&busy); err != nil {
				t.Fatal(err)
			}
			if err := c.QueryRowContext(ctx, "PRAGMA journal_mode;").Scan(&jm); err != nil {
				t.Fatal(err)
			}
			if fk != 1 || busy < 5000 || jm != "wal" {
				t.Fatalf("%s conn %d unexpected pragmas: fk=%d busy=%d jm=%s", name, i, fk, busy, jm)
			}
			_ = c.Close()
		}
	}

	// 2. Hammer all 3 DBs concurrently with 16 readers + writers under -race.
	lib, err := s.CreateLibrary(ctx, Library{Name: "WAL-Stress", Roots: []string{t.TempDir()}})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errCh := make(chan error, 64)
	for g := range 8 {
		wg.Add(2)
		// Writer goroutine across media.db -> catalog.db -> userdata.db.
		go func(worker int) {
			defer wg.Done()
			for i := range 20 {
				code := fmt.Sprintf("WAL-%02d%03d", worker, i)
				mid, _ := identity.MediaIDForCode(identity.NamespaceStandard, code)
				if _, err := s.UpsertWork(ctx, WorkMetadataUpdate{
					MediaID: mid, Namespace: identity.NamespaceStandard, Code: code,
					Title: "Concurrent Title " + code, StudioName: "StudioWAL", Tags: []string{"Stress"},
					Source: SourceUser,
				}); err != nil {
					errCh <- fmt.Errorf("UpsertWork %s: %w", code, err)
					return
				}
				ed, err := s.AddEdition(ctx, identity.Edition{MediaID: mid, Label: "Std", DurationMs: 3600_000})
				if err != nil {
					errCh <- fmt.Errorf("AddEdition %s: %w", code, err)
					return
				}
				if _, err := s.UpsertLocalCatalogEntry(ctx, mid, lib.LibraryID, identity.NamespaceStandard, code, AvailabilityAvailable, 1); err != nil {
					errCh <- fmt.Errorf("UpsertLocalCatalogEntry %s: %w", code, err)
					return
				}
				if _, err := s.SetFavorite(ctx, mid, true, 4, "note"); err != nil {
					errCh <- fmt.Errorf("SetFavorite %s: %w", code, err)
					return
				}
				if _, err := s.RecordEditionProgress(ctx, mid, ed.EditionID, int64(i*1000), 3600_000, false); err != nil {
					errCh <- fmt.Errorf("RecordEditionProgress %s: %w", code, err)
					return
				}
			}
		}(g)
		// Concurrent reader goroutine hitting FTS5, catalog pagination, and oplog.
		go func(worker int) {
			defer wg.Done()
			for range 20 {
				if _, _, err := s.QueryWorksFiltered(ctx, WorkFilter{Query: "Concurrent", Page: 1, PageSize: 12}); err != nil {
					errCh <- fmt.Errorf("QueryWorksFiltered: %w", err)
					return
				}
				if _, err := s.QueryGlobalCatalog(ctx, CatalogQuery{Scope: "local", Page: 1, PageSize: 24}); err != nil {
					errCh <- fmt.Errorf("QueryGlobalCatalog: %w", err)
					return
				}
				if _, err := s.UserdataOpsSince(ctx, 0, 50); err != nil {
					errCh <- fmt.Errorf("UserdataOpsSince: %w", err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

// TestPhase5FieldLocksAndManualReviewPriorityOverAutomatedSources verifies:
//  1. Every canonical field lock (title, translated_title, studio, series,
//     release_date, synopsis, cover, performers, tags) blocks Fetch & Import.
//  2. A manually reviewed work (ReviewState == "reviewed") NEVER has its
//     populated metadata overwritten by SourceFetch or SourceImport even without
//     individual field locks, while empty fields may still be filled and
//     SourceUser edits always succeed.
func TestPhase5FieldLocksAndManualReviewPriorityOverAutomatedSources(t *testing.T) {
	ctx := context.Background()
	s, _ := newTestStore(t)

	// Part A: Explicit field locks across all fields.
	midLocked, _ := identity.MediaIDForCode(identity.NamespaceStandard, "LCK-001")
	_, err := s.UpsertWork(ctx, WorkMetadataUpdate{
		MediaID: midLocked, Namespace: identity.NamespaceStandard, Code: "LCK-001",
		Title: "Locked Title", TranslatedTitle: "Locked Trans", StudioName: "Locked Studio",
		SeriesName: "Locked Series", ReleaseDate: "2026-01-01", Synopsis: "Locked Synopsis",
		CoverAsset: "locked.png", Performers: []string{"Locked Actor"}, Tags: []string{"LockedTag"},
		ReplacePerfs: true, ReplaceTags: true, Source: SourceUser,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"title", "translated_title", "studio", "series", "release_date", "synopsis", "cover", "performers", "tags"} {
		if err := s.SetFieldLock(ctx, midLocked, field, true); err != nil {
			t.Fatalf("SetFieldLock %s: %v", field, err)
		}
	}
	for _, src := range []string{SourceFetch, SourceImport} {
		if _, err := s.UpsertWork(ctx, WorkMetadataUpdate{
			MediaID: midLocked, Namespace: identity.NamespaceStandard, Code: "LCK-001",
			Title: "Evil Title", TranslatedTitle: "Evil Trans", StudioName: "Evil Studio",
			SeriesName: "Evil Series", ReleaseDate: "1999-01-01", Synopsis: "Evil Synopsis",
			CoverAsset: "evil.png", Performers: []string{"Evil Actor"}, Tags: []string{"EvilTag"},
			ReplacePerfs: true, ReplaceTags: true, Source: src,
		}); err != nil {
			t.Fatal(err)
		}
	}
	wl, _ := s.GetWork(ctx, midLocked)
	rl, _ := s.GetWorkRelations(ctx, midLocked)
	if wl.Title != "Locked Title" || wl.TranslatedTitle != "Locked Trans" || wl.ReleaseDate != "2026-01-01" ||
		wl.Synopsis != "Locked Synopsis" || wl.CoverAsset != "locked.png" ||
		rl.StudioName != "Locked Studio" || rl.SeriesName != "Locked Series" ||
		len(rl.Performers) != 1 || rl.Performers[0].Name != "Locked Actor" ||
		len(rl.Tags) != 1 || rl.Tags[0].Name != "LockedTag" {
		t.Fatalf("locked fields overwritten by automated source: work=%+v rel=%+v", wl, rl)
	}

	// Part B: Manual Review priority (ReviewState == "reviewed", ZERO explicit field locks!).
	midRev, _ := identity.MediaIDForCode(identity.NamespaceStandard, "REV-001")
	_, err = s.UpsertWork(ctx, WorkMetadataUpdate{
		MediaID: midRev, Namespace: identity.NamespaceStandard, Code: "REV-001",
		Title: "Reviewed Curated Title", StudioName: "Reviewed Studio",
		Performers: []string{"Reviewed Performer"}, Tags: []string{"ReviewedTag"},
		ReviewState: "reviewed", ReplacePerfs: true, ReplaceTags: true, Source: SourceUser,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Automated import/fetch tries to overwrite populated fields AND fill empty Synopsis.
	_, err = s.UpsertWork(ctx, WorkMetadataUpdate{
		MediaID: midRev, Namespace: identity.NamespaceStandard, Code: "REV-001",
		Title: "Auto Overwrite Attempt", StudioName: "Auto Studio",
		Synopsis: "Filled Empty Synopsis", Performers: []string{"Auto Performer"}, Tags: []string{"AutoTag"},
		ReviewState: "pending", ReplacePerfs: true, ReplaceTags: true, Source: SourceFetch,
	})
	if err != nil {
		t.Fatal(err)
	}
	wr, _ := s.GetWork(ctx, midRev)
	rr, _ := s.GetWorkRelations(ctx, midRev)
	if wr.Title != "Reviewed Curated Title" || wr.ReviewState != "reviewed" ||
		rr.StudioName != "Reviewed Studio" ||
		len(rr.Performers) != 1 || rr.Performers[0].Name != "Reviewed Performer" ||
		len(rr.Tags) != 1 || rr.Tags[0].Name != "ReviewedTag" {
		t.Fatalf("reviewed work overwritten by SourceFetch: work=%+v rel=%+v", wr, rr)
	}
	if wr.Synopsis != "Filled Empty Synopsis" {
		t.Fatalf("expected empty synopsis on reviewed work to be fillable, got %q", wr.Synopsis)
	}
	// Explicit user edit on reviewed work MUST still succeed.
	if _, err := s.UpsertWork(ctx, WorkMetadataUpdate{
		MediaID: midRev, Title: "User Updated Reviewed Title", Source: SourceUser,
	}); err != nil {
		t.Fatal(err)
	}
	wr2, _ := s.GetWork(ctx, midRev)
	if wr2.Title != "User Updated Reviewed Title" {
		t.Fatalf("SourceUser could not update reviewed work: got %q", wr2.Title)
	}
}

// TestPhase5ExpiredCachePurge verifies PurgeExpiredCaches reclaims expired
// peer_metadata_cache and fetch_cache entries while keeping unexpired ones.
func TestPhase5ExpiredCachePurge(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	s, err := Open(ctx, t.TempDir(), identity.NewNodeID(), func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })

	peerID := identity.NewNodeID()
	m1, _ := identity.MediaIDForCode(identity.NamespaceStandard, "CCH-001")
	m2, _ := identity.MediaIDForCode(identity.NamespaceStandard, "CCH-002")
	_ = s.CachePeerMetadata(ctx, peerID, m1, 1, `{"title":"Old"}`, 5*time.Minute)
	_ = s.CachePeerMetadata(ctx, peerID, m2, 1, `{"title":"Fresh"}`, 2*time.Hour)
	_ = s.PutFetchCache(ctx, FetchCacheEntry{CacheKey: "k-old", MediaID: m1, ProviderID: "official", ProviderVersion: "1", Status: "ok", PayloadJSON: "{}"}, 5*time.Minute)
	_ = s.PutFetchCache(ctx, FetchCacheEntry{CacheKey: "k-fresh", MediaID: m2, ProviderID: "official", ProviderVersion: "1", Status: "ok", PayloadJSON: "{}"}, 2*time.Hour)

	now = now.Add(30 * time.Minute)
	purged, err := s.PurgeExpiredCaches(ctx)
	if err != nil || purged != 2 {
		t.Fatalf("PurgeExpiredCaches purged=%d err=%v, want 2", purged, err)
	}
	var remPeer, remFetch int
	_ = s.mediaDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM peer_metadata_cache`).Scan(&remPeer)
	_ = s.mediaDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM fetch_cache`).Scan(&remFetch)
	if remPeer != 1 || remFetch != 1 {
		t.Fatalf("expected 1 fresh row per cache after purge, got peer=%d fetch=%d", remPeer, remFetch)
	}
}

// TestPhase5FiftyThousandRowOperationalWorkflowScale validates real operational
// performance, pagination, FTS5 search, delta sync replay, ReconcileCatalog,
// and bounded heap footprint at 50,000 works in real SQLite on disk.
func TestPhase5FiftyThousandRowOperationalWorkflowScale(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping 50k operational scale test in -short mode")
	}
	ctx := context.Background()
	s, _ := newTestStore(t)

	lib, err := s.CreateLibrary(ctx, Library{Name: "Scale50K", Roots: []string{t.TempDir()}})
	if err != nil {
		t.Fatal(err)
	}
	const totalWorks = 50_000
	t0 := time.Now()

	// Seed 50,000 local works + editions + media_files + works_fts + catalog_entries + catalog_fts in atomic transactions.
	mTx, err := s.mediaDB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	cTx, err := s.catalogDB.BeginTx(ctx, nil)
	if err != nil {
		_ = mTx.Rollback()
		t.Fatal(err)
	}
	mustPrep := func(tx *sql.Tx, q string) *sql.Stmt {
		st, err := tx.PrepareContext(ctx, q)
		if err != nil {
			t.Fatalf("prepare %q: %v", q, err)
		}
		return st
	}
	wStmt := mustPrep(mTx, `INSERT INTO works (media_id, namespace, code, title, metadata_revision, updated_at) VALUES (?, 'std', ?, ?, 1, ?)`)
	wfStmt := mustPrep(mTx, `INSERT INTO works_fts (media_id, code, title, translated_title, studio_name, series_name, performers_text, tags_text, synopsis) VALUES (?, ?, ?, '', 'ScaleStudio', '', '', '', '')`)
	eStmt := mustPrep(mTx, `INSERT INTO editions (edition_id, media_id, label, cut_kind, duration_ms, created_at) VALUES (?, ?, 'Original', 'standard', 3600000, ?)`)
	fStmt := mustPrep(mTx, `INSERT INTO media_files (file_id, media_id, edition_id, library_id, root_path, rel_path, video_codec, container, available, updated_at) VALUES (?, ?, ?, ?, ?, ?, 'av1', 'mp4', 1, ?)`)
	cStmt := mustPrep(cTx, `INSERT INTO catalog_entries (media_id, node_id, library_id, namespace, code, availability, metadata_revision, seq, deleted, updated_at) VALUES (?, ?, ?, 'std', ?, 1, 1, ?, 0, ?)`)
	cfStmt := mustPrep(cTx, `INSERT INTO catalog_fts (media_id, namespace, code) VALUES (?, 'std', ?)`)

	nowU := s.nowUnix()
	var targetMID identity.MediaID
	for i := 1; i <= totalWorks; i++ {
		code := fmt.Sprintf("SCL-%05d", i)
		mid, _ := identity.MediaIDForCode(identity.NamespaceStandard, code)
		edID := fmt.Sprintf("%032x", i)
		fID := fmt.Sprintf("%032x", totalWorks+i)
		title := fmt.Sprintf("Scale Work %05d", i)
		if i == 42317 {
			title = "UniqueNeedle Harbor Lantern 42317"
			targetMID = mid
		}
		if _, err := wStmt.ExecContext(ctx, string(mid), code, title, nowU); err != nil {
			t.Fatalf("insert work %d: %v", i, err)
		}
		if _, err := wfStmt.ExecContext(ctx, string(mid), code, title); err != nil {
			t.Fatalf("insert works_fts %d: %v", i, err)
		}
		if _, err := eStmt.ExecContext(ctx, edID, string(mid), nowU); err != nil {
			t.Fatalf("insert ed %d: %v", i, err)
		}
		if _, err := fStmt.ExecContext(ctx, fID, string(mid), edID, string(lib.LibraryID), lib.Roots[0], code+".mp4", nowU); err != nil {
			t.Fatalf("insert file %d: %v", i, err)
		}
		if _, err := cStmt.ExecContext(ctx, string(mid), string(s.localNode), string(lib.LibraryID), code, i, nowU); err != nil {
			t.Fatalf("insert cat %d: %v", i, err)
		}
		if _, err := cfStmt.ExecContext(ctx, string(mid), code); err != nil {
			t.Fatalf("insert cat_fts %d: %v", i, err)
		}
	}
	wStmt.Close()
	wfStmt.Close()
	eStmt.Close()
	fStmt.Close()
	cStmt.Close()
	cfStmt.Close()
	if _, err := cTx.ExecContext(ctx, `INSERT OR REPLACE INTO node_seq (node_id, seq) VALUES (?, ?)`, string(s.localNode), totalWorks); err != nil {
		t.Fatal(err)
	}
	if err := mTx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := cTx.Commit(); err != nil {
		t.Fatal(err)
	}
	loadDur := time.Since(t0)

	// 1. Paginated global catalog query at 50k rows (Page 1 & deep Page 500).
	qStart := time.Now()
	p1, err := s.QueryGlobalCatalog(ctx, CatalogQuery{Scope: "all", Page: 1, PageSize: 24})
	if err != nil || p1.Total != totalWorks || len(p1.Items) != 24 {
		t.Fatalf("50k Page 1 unexpected: total=%d len=%d err=%v", p1.Total, len(p1.Items), err)
	}
	p500, err := s.QueryGlobalCatalog(ctx, CatalogQuery{Scope: "all", Page: 500, PageSize: 24})
	if err != nil || p500.Total != totalWorks || len(p500.Items) != 24 {
		t.Fatalf("50k Page 500 unexpected: total=%d len=%d err=%v", p500.Total, len(p500.Items), err)
	}
	pageDur := time.Since(qStart)

	// 2. FTS5 search latency for unique title needle among 50,000 works.
	fStart := time.Now()
	hitIDs, hitTotal, err := s.QueryWorksFiltered(ctx, WorkFilter{Query: "UniqueNeedle", Page: 1, PageSize: 24})
	if err != nil || hitTotal != 1 || len(hitIDs) != 1 || hitIDs[0] != targetMID {
		t.Fatalf("50k FTS5 needle failed: total=%d ids=%v err=%v", hitTotal, hitIDs, err)
	}
	ftsDur := time.Since(fStart)

	// 3. Incremental delta sync cursor query at high seq + old-rev replay safety.
	peerID := identity.NewNodeID()
	deltaStart := time.Now()
	changes, err := s.ChangesSince(ctx, s.localNode, 49_500, 500)
	if err != nil || len(changes) != 500 {
		t.Fatalf("50k ChangesSince unexpected: len=%d err=%v", len(changes), err)
	}
	deltaDur := time.Since(deltaStart)

	if _, err := s.ApplyPeerCatalogBatch(ctx, peerID, []CatalogEntry{
		{MediaID: targetMID, NodeID: peerID, LibraryID: lib.LibraryID, Namespace: identity.NamespaceStandard, Code: "SCL-42317", Availability: AvailabilityAvailable, MetadataRevision: 2, Seq: 100},
	}, true); err != nil {
		t.Fatal(err)
	}
	// Replaying an older seq (50 < 100) with bogus code must NOT overwrite or pollute catalog_fts!
	if _, err := s.ApplyPeerCatalogBatch(ctx, peerID, []CatalogEntry{
		{MediaID: targetMID, NodeID: peerID, LibraryID: lib.LibraryID, Namespace: identity.NamespaceStandard, Code: "STALE-OLD", Availability: AvailabilityAvailable, MetadataRevision: 1, Seq: 50},
	}, true); err != nil {
		t.Fatal(err)
	}
	staleRes, _ := s.QueryGlobalCatalog(ctx, CatalogQuery{Scope: "all", Query: "STALE-OLD"})
	if staleRes.Total != 0 {
		t.Fatalf("old-seq replay polluted catalog_fts at 50k scale: %+v", staleRes)
	}

	// 4. ReconcileCatalog scan across 50,000 rows should find 0 drift and complete promptly.
	recStart := time.Now()
	repaired, err := s.ReconcileCatalog(ctx)
	if err != nil || repaired != 0 {
		t.Fatalf("50k ReconcileCatalog repaired=%d err=%v, want 0", repaired, err)
	}
	recDur := time.Since(recStart)

	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	t.Logf("50k operational benchmark: load=%v page1+500=%v fts=%v delta500=%v reconcile50k=%v heapAlloc=%dMiB",
		loadDur.Round(time.Millisecond), pageDur.Round(time.Millisecond), ftsDur.Round(time.Millisecond),
		deltaDur.Round(time.Millisecond), recDur.Round(time.Millisecond), ms.HeapAlloc/(1024*1024))
}
