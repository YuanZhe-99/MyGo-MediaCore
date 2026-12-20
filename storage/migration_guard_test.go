package storage

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
)

// oldDatabaseSet builds an isolated three-database set with two pending upgrades.
func oldDatabaseSet(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "db"), 0700); err != nil {
		t.Fatal(err)
	}
	for name, migs := range map[string][]migration{"catalog.db": filterMigrations(catalogMigrations, 2), "media.db": filterMigrations(mediaMigrations, 15), "userdata.db": filterMigrations(userdataMigrations, 5)} {
		db, err := openSQLite(t.Context(), filepath.Join(dir, "db", name), migs, func() int64 { return 1200 })
		if err != nil {
			t.Fatal(err)
		}
		if err = db.Close(); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

// verifyOldCatalog checks the persisted version after an aborted upgrade.
func verifyOldCatalog(t *testing.T, dir string) {
	t.Helper()
	dsn, err := ReadOnlySQLiteDSN(filepath.Join(dir, "db", "catalog.db"))
	if err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var v int
	if err = db.QueryRow(`SELECT max(version) FROM schema_migrations`).Scan(&v); err != nil || v != 2 {
		t.Errorf("failed upgrade changed catalog version to %d, err=%v", v, err)
	}
}

// TestPreMigrationPublishFailureStopsUpgrade protects unrelated files at the destination.
func TestPreMigrationPublishFailureStopsUpgrade(t *testing.T) {
	dir := oldDatabaseSet(t)
	blocked := filepath.Join(dir, "upgrade-backup-pre-migrate")
	if err := os.WriteFile(blocked, []byte("preserve"), 0600); err != nil {
		t.Fatal(err)
	}
	if s, err := Open(t.Context(), dir, identity.NewNodeID(), nil); err == nil {
		_ = s.Close()
		t.Error("upgrade succeeded with a blocked snapshot destination")
	}
	if b, err := os.ReadFile(blocked); err != nil || string(b) != "preserve" {
		t.Errorf("existing destination lost: %v", err)
	}
	verifyOldCatalog(t, dir)
}

// TestPreMigrationBadSourceKeepsBackup fails the last snapshot after two healthy inputs.
func TestPreMigrationBadSourceKeepsBackup(t *testing.T) {
	dir := oldDatabaseSet(t)
	prior := filepath.Join(dir, "upgrade-backup-pre-migrate")
	if err := os.CopyFS(prior, os.DirFS(filepath.Join(dir, "db"))); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "db", "userdata.db"), []byte("damaged"), 0600); err != nil {
		t.Fatal(err)
	}
	if s, err := Open(t.Context(), dir, identity.NewNodeID(), nil); err == nil {
		_ = s.Close()
		t.Fatal("corrupt source accepted")
	}
	if err := ValidateSnapshotDir(t.Context(), prior); err != nil {
		t.Fatal(err)
	}
	verifyOldCatalog(t, dir)
}

// TestPreMigrationRollbackAndRetry injects a real duplicate-column failure in the second database.
func TestPreMigrationRollbackAndRetry(t *testing.T) {
	dir := oldDatabaseSet(t)
	change := func(query string) {
		dsn, err := sqliteDSN(filepath.Join(dir, "db", "media.db"), false)
		if err != nil {
			t.Fatal(err)
		}
		db, err := sql.Open("sqlite", dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		if _, err = db.Exec(query); err != nil {
			t.Fatal(err)
		}
	}
	change(`ALTER TABLE libraries ADD COLUMN organize_confirm_changes INTEGER`)
	id := identity.NewNodeID()
	if s, err := Open(t.Context(), dir, id, nil); err == nil {
		_ = s.Close()
		t.Fatal("duplicate column accepted")
	}
	verifyOldCatalog(t, dir)
	if err := ValidateSnapshotDir(t.Context(), filepath.Join(dir, "upgrade-backup-pre-migrate")); err != nil {
		t.Fatal(err)
	}
	change(`ALTER TABLE libraries DROP COLUMN organize_confirm_changes`)
	for range 2 {
		s, err := Open(t.Context(), dir, id, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err = s.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

// TestSnapshotFailureKeepsLastVerifiedSet cancels a repeat export after a successful one.
func TestSnapshotFailureKeepsLastVerifiedSet(t *testing.T) {
	s, err := Open(t.Context(), t.TempDir(), identity.NewNodeID(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	dst := t.TempDir()
	if err = s.SnapshotAll(t.Context(), dst); err != nil {
		t.Fatal(err)
	}
	if err = s.mediaDB.Close(); err != nil {
		t.Fatal(err)
	}
	if err = s.SnapshotAll(t.Context(), dst); err == nil {
		t.Fatal("snapshot of closed source succeeded")
	}
	if err = ValidateSnapshotDir(t.Context(), dst); err != nil {
		t.Fatal(err)
	}
}
