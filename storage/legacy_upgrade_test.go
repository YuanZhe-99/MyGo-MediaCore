package storage

import (
	"database/sql"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
)

// These literals are independent of the current ID generators and parser.
const (
	legacyWork    identity.MediaID   = "33ba297ef0c30382f91054a6ae1dc273"
	legacyLocal   identity.MediaID   = "af043eb138f04c5e901fce90d7b142f2"
	legacyEdition identity.EditionID = "79fc0de674be41169a95da744319364c"
	legacyFile    identity.FileID    = "1a257169a14d4b89a7fb54ba234d3a4e"
	legacySync                       = "e69db95ce01d4a148dcc4cf5e6e95d45"
	legacyLibrary identity.LibraryID = "704f8f64779d40f7a82376d095a26665"
	legacyNode    identity.NodeID    = "213c8da7fc854567a2f5428fcf65aeb4"
)

// seedLegacySet creates fixed pre-extraction rows using the last three historical schema versions.
func seedLegacySet(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	ctx := t.Context()
	if err := os.Mkdir(filepath.Join(dir, "db"), 0700); err != nil {
		t.Fatal(err)
	}
	open := func(name string, ms []migration, version int) *sql.DB {
		db, err := openSQLite(ctx, filepath.Join(dir, "db", name), filterMigrations(ms, version), func() int64 { return 100 })
		if err != nil {
			t.Fatal(err)
		}
		return db
	}
	exec := func(db *sql.DB, stmt string, args ...any) {
		if _, err := db.ExecContext(ctx, stmt, args...); err != nil {
			t.Fatal(err)
		}
	}
	c := open("catalog.db", catalogMigrations, 3)
	exec(c, `INSERT INTO catalog_entries(media_id,node_id,library_id,sync_group_id,namespace,code,availability,metadata_revision,seq,deleted,updated_at) VALUES(?,?,?,'group-1','std','DEMO-001',1,9,40,0,100)`, legacyWork, legacyNode, legacyLibrary)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	m := open("media.db", mediaMigrations, 16)
	exec(m, `INSERT INTO libraries(library_id,name,sync_group_id,created_at,updated_at) VALUES(?,'Synthetic','group-1',100,100)`, legacyLibrary)
	exec(m, `INSERT INTO library_roots(library_id,root_path) VALUES(?,'legacy/root')`, legacyLibrary)
	exec(m, `INSERT INTO works(media_id,namespace,code,title,metadata_revision,updated_at) VALUES(?,'std','DEMO-001','Manual',9,100),(?,'local','','Local',2,100)`, legacyWork, legacyLocal)
	exec(m, `INSERT INTO field_locks(media_id,field_name,locked_at) VALUES(?,'title',100)`, legacyWork)
	exec(m, `INSERT INTO editions(edition_id,media_id,label,duration_ms,created_at) VALUES(?,?,'Edition',200000,100)`, legacyEdition, legacyWork)
	exec(m, `INSERT INTO media_files(file_id,media_id,edition_id,library_id,root_path,rel_path,sync_file_id,part_number,available,updated_at) VALUES(?,?,?,?,'legacy/root','part.mp4',?,2,1,100)`, legacyFile, legacyWork, legacyEdition, legacyLibrary, legacySync)
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	u := open("userdata.db", userdataMigrations, 5)
	exec(u, `INSERT INTO favorites(media_id,favored,rating,note,logical_rev,device_id,updated_at) VALUES(?,1,4,'',7,?,100)`, legacyWork, legacyNode)
	exec(u, `INSERT INTO edition_progress(edition_id,media_id,position_ms,duration_ms,completed,play_count,rewatch_epoch,logical_rev,device_id,last_played_at) VALUES(?,?,12345,200000,0,2,1,8,?,100)`, legacyEdition, legacyWork, legacyNode)
	if err := u.Close(); err != nil {
		t.Fatal(err)
	}
	return dir
}

// TestLegacyThreeDatabaseUpgrade verifies the association graph and default work filters twice.
func TestLegacyThreeDatabaseUpgrade(t *testing.T) {
	dir := seedLegacySet(t)
	ctx := t.Context()
	for range 2 {
		s, err := Open(ctx, dir, legacyNode, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		var n int
		if err = s.catalogDB.QueryRow(`SELECT count(*) FROM catalog_entries WHERE media_id=? AND node_id=? AND library_id=? AND sync_group_id='group-1' AND metadata_revision=9 AND seq=40`, legacyWork, legacyNode, legacyLibrary).Scan(&n); err != nil || n != 1 {
			t.Fatalf("catalog entry %d: %v", n, err)
		}
		w, err := s.GetWork(ctx, legacyWork)
		if err != nil || w.MetadataRevision != 9 || w.Code != "DEMO-001" || w.Title != "Manual" {
			t.Fatalf("work %+v: %v", w, err)
		}
		locked, err := s.ListFieldLocks(ctx, legacyWork)
		if err != nil || !slices.Equal(locked, []string{"title"}) {
			t.Fatalf("locks %v: %v", locked, err)
		}
		f, err := s.GetSyncMediaFile(ctx, legacyFile)
		if err != nil || f.SyncFileID != legacySync || f.EditionID != legacyEdition || f.LibraryID != legacyLibrary || f.MediaID != legacyWork || f.PartNumber != 2 {
			t.Fatalf("file %+v: %v", f, err)
		}
		p, err := s.GetEditionProgress(ctx, legacyEdition)
		if err != nil || p.PositionMs != 12345 || p.MediaID != legacyWork || p.RewatchEpoch != 1 || p.LogicalRev != 8 || p.DeviceID != legacyNode {
			t.Fatalf("progress %+v: %v", p, err)
		}
		fav, err := s.GetFavorite(ctx, legacyWork)
		if err != nil || !fav.Favored || fav.Rating != 4 || fav.LogicalRev != 7 {
			t.Fatalf("favorite %+v: %v", fav, err)
		}
		ids, total, err := s.QueryWorksFiltered(ctx, WorkFilter{})
		if err != nil || total != 2 || !slices.Contains(ids, legacyLocal) {
			t.Fatalf("unfiltered %v: %v", ids, err)
		}
		ids, total, err = s.QueryWorksFiltered(ctx, WorkFilter{HasFilesOnly: true})
		if err != nil || total != 1 || !slices.Equal(ids, []identity.MediaID{legacyWork}) {
			t.Fatalf("files only %v: %v", ids, err)
		}
		if err = s.Close(); err != nil {
			t.Fatal(err)
		}
		backup := filepath.Join(dir, "upgrade-backup-pre-migrate")
		if err = ValidateSnapshotDir(ctx, backup); err != nil {
			t.Fatal(err)
		}
		for i, name := range databaseNames {
			dsn, err := ReadOnlySQLiteDSN(filepath.Join(backup, name))
			if err != nil {
				t.Fatal(err)
			}
			db, err := sql.Open("sqlite", dsn)
			if err != nil {
				t.Fatal(err)
			}
			var version int
			err = db.QueryRow(`SELECT max(version) FROM schema_migrations`).Scan(&version)
			_ = db.Close()
			if err != nil || version != []int{3, 16, 5}[i] {
				t.Fatalf("%s backup version %d: %v", name, version, err)
			}
		}
	}
}

// TestInterruptedUpgradeReentry simulates interruption after one live file was replaced.
func TestInterruptedUpgradeReentry(t *testing.T) {
	dir := seedLegacySet(t)
	db := filepath.Join(dir, "db")
	if err := os.CopyFS(filepath.Join(dir, "upgrade-backup-pre-migrate"), os.DirFS(db)); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(db, ".schema-upgrading"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(db, "media.db"), []byte("partial"), 0600); err != nil {
		t.Fatal(err)
	}
	s, err := Open(t.Context(), dir, legacyNode, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.GetWork(t.Context(), legacyWork); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(db, ".schema-upgrading")); !os.IsNotExist(err) {
		t.Fatal("marker survived successful recovery")
	}
}

// TestSnapshotPublicationReversesPartialRename blocks the second file after the first has moved.
func TestSnapshotPublicationReversesPartialRename(t *testing.T) {
	stage, dst := t.TempDir(), t.TempDir()
	for _, name := range databaseNames {
		if err := os.WriteFile(filepath.Join(stage, name), []byte("new"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"catalog.db", "catalog.db-wal", "catalog.db-shm", "media.db"} {
		if err := os.WriteFile(filepath.Join(dst, name), []byte("old"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Mkdir(filepath.Join(dst, "media.db-journal"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := publishDatabases(stage, dst); err == nil {
		t.Fatal("unexpected success")
	}
	for _, name := range []string{"catalog.db", "catalog.db-wal", "catalog.db-shm", "media.db"} {
		if b, err := os.ReadFile(filepath.Join(dst, name)); err != nil || string(b) != "old" {
			t.Fatalf("lost %s: %v", name, err)
		}
	}
}

// TestScopedSnapshotHonorsProtectedMetadata verifies restoration over existing user edits.
func TestScopedSnapshotHonorsProtectedMetadata(t *testing.T) {
	ctx := t.Context()
	src, err := Open(ctx, seedLegacySet(t), legacyNode, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	if _, err = src.UpsertWork(ctx, WorkMetadataUpdate{MediaID: legacyWork, Performers: []string{"Guest"}, Tags: []string{"Action"}, Source: SourceUser}); err != nil {
		t.Fatal(err)
	}
	path := t.TempDir()
	if _, err = src.ExportLibraryMetadataSnapshot(ctx, path, legacyLibrary, false); err != nil {
		t.Fatal(err)
	}
	for _, reviewed := range []bool{false, true} {
		dst, _ := newTestStore(t)
		u := WorkMetadataUpdate{MediaID: legacyWork, Namespace: "std", Code: "DEMO-001", Title: "Local title", Performers: []string{"Lead"}, Tags: []string{"Drama"}, Source: SourceUser}
		if reviewed {
			u.ReviewState = "reviewed"
		}
		if _, err = dst.UpsertWork(ctx, u); err != nil {
			t.Fatal(err)
		}
		if !reviewed {
			for _, key := range []string{"title", "performers", "tags"} {
				if err = dst.SetFieldLock(ctx, legacyWork, key, true); err != nil {
					t.Fatal(err)
				}
			}
		}
		if _, err = dst.ImportLibraryMetadataSnapshot(ctx, path, "", t.TempDir(), false); err != nil {
			t.Fatal(err)
		}
		w, err := dst.GetWork(ctx, legacyWork)
		if err != nil || w.Title != u.Title || reviewed && w.ReviewState != "reviewed" {
			t.Errorf("reviewed=%t, restored over local metadata %+v: %v", reviewed, w, err)
		}
		for _, table := range []string{"work_performers", "work_tags"} {
			var count int
			if err = dst.mediaDB.QueryRow("SELECT COUNT(*) FROM "+table+" WHERE media_id=?", legacyWork).Scan(&count); err != nil || count != 1 {
				t.Errorf("reviewed=%t, changed %s count=%d: %v", reviewed, table, count, err)
			}
		}
	}
}

// TestScopedSnapshotFailurePreservesSet requests a missing library over an existing export.
func TestScopedSnapshotFailurePreservesSet(t *testing.T) {
	ctx := t.Context()
	src, err := Open(ctx, seedLegacySet(t), legacyNode, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	path := t.TempDir()
	if _, err = src.ExportLibraryMetadataSnapshot(ctx, path, legacyLibrary, true); err != nil {
		t.Fatal(err)
	}
	if _, err = src.ExportLibraryMetadataSnapshot(ctx, path, identity.NewLibraryID(), false); err == nil {
		t.Fatal("missing library accepted")
	}
	if err = ValidateSnapshotDir(ctx, path); err != nil {
		t.Fatalf("previous scoped export damaged: %v", err)
	}
	if _, err = src.ExportLibraryMetadataSnapshot(ctx, path, legacyLibrary, false); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(filepath.Join(path, "userdata.db")); !os.IsNotExist(err) {
		t.Fatal("stale private data in export")
	}
}
