package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

var databaseNames = [...]string{"catalog.db", "media.db", "userdata.db"}

// SnapshotAll creates consistent SQLite snapshots of catalog.db, media.db, and
// userdata.db inside destDir using VACUUM INTO and verifies PRAGMA integrity_check
// on every output file.
// Inputs: ctx and destination directory destDir.
// Returns: nil only when all three snapshots succeed and pass integrity_check.
// Notes: never copies live SQLite files directly, ensuring safe backup during
// concurrent writes.
func (s *Store) SnapshotAll(ctx context.Context, destDir string) error {
	if err := os.MkdirAll(destDir, 0o700); err != nil {
		return fmt.Errorf("storage: create snapshot dir: %w", err)
	}
	if st, err := os.Lstat(destDir); err != nil || !st.IsDir() {
		return fmt.Errorf("storage: invalid snapshot directory")
	}
	stage, err := os.MkdirTemp(destDir, ".snapshot-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	for i, db := range []*sql.DB{s.catalogDB, s.mediaDB, s.userdataDB} {
		name := databaseNames[i]
		if err := vacuumSnapshot(ctx, db, filepath.Join(stage, name)); err != nil {
			return fmt.Errorf("storage: snapshot %s: %w", name, err)
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return publishDatabases(stage, destDir)
}

// RestoreSnapshot stages and validates three closed snapshot files before replacing live files.
// Inputs: callers must hold the host data directory lock and close all SQLite handles.
// Side effects: rotates the old database files with their WAL and shared-memory sidecars.
func RestoreSnapshot(backup, dir string) error {
	dest := filepath.Join(dir, "db")
	if err := os.MkdirAll(dest, 0700); err != nil {
		return err
	}
	stage, err := os.MkdirTemp(dest, ".restore-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	root, err := os.OpenRoot(backup)
	if err != nil {
		return err
	}
	defer root.Close()
	for _, name := range databaseNames {
		if st, err := root.Lstat(name); err != nil || !st.Mode().IsRegular() {
			return fmt.Errorf("storage: invalid snapshot %s", name)
		}
		in, err := root.Open(name)
		if err != nil {
			return err
		}
		out, err := os.OpenFile(filepath.Join(stage, name), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			_ = in.Close()
			return err
		}
		n, err := io.Copy(out, in)
		if err = errors.Join(err, in.Close(), out.Sync(), out.Close()); err != nil {
			return err
		}
		if n == 0 {
			return fmt.Errorf("storage: empty snapshot %s", name)
		}
	}
	if err := ValidateSnapshotDir(context.Background(), stage); err != nil {
		return err
	}
	return publishDatabases(stage, dest)
}

// publishDatabases installs a verified set and reverses every completed rename on failure.
// Notes: a separate preservation directory survives even if the filesystem rejects rollback.
func publishDatabases(stage, dest string) (err error) {
	return publishSnapshotSet(stage, dest, true)
}

// publishSnapshotSet also retires stale private files when publishing a metadata-only export.
func publishSnapshotSet(stage, dest string, includeUserdata bool) (err error) {
	previous, err := os.MkdirTemp(dest, ".previous-")
	if err != nil {
		return err
	}
	type move struct{ from, to string }
	var moved []move
	rename := func(from, to string) error {
		if err := os.Rename(from, to); err != nil {
			return err
		}
		moved = append(moved, move{from, to})
		return nil
	}
	defer func() {
		if err != nil {
			for i := len(moved) - 1; i >= 0; i-- {
				m := moved[i]
				if revert := os.Rename(m.to, m.from); revert != nil {
					err = errors.Join(err, fmt.Errorf("storage: rollback failed, preserved %s: %w", previous, revert))
					return
				}
			}
		}
		_ = os.RemoveAll(previous)
	}()
	for _, name := range databaseNames {
		for _, suffix := range []string{"", "-wal", "-shm", "-journal"} {
			p := filepath.Join(dest, name+suffix)
			st, statErr := os.Lstat(p)
			if errors.Is(statErr, os.ErrNotExist) {
				continue
			}
			if statErr != nil {
				return statErr
			}
			if !st.Mode().IsRegular() {
				return fmt.Errorf("storage: non-regular file %s", name+suffix)
			}
			if err = rename(p, filepath.Join(previous, name+suffix)); err != nil {
				return err
			}
		}
		if name == "userdata.db" && !includeUserdata {
			continue
		}
		if err = rename(filepath.Join(stage, name), filepath.Join(dest, name)); err != nil {
			return err
		}
	}
	return nil
}

// vacuumSnapshot creates and integrity-checks one isolated SQLite image.
func vacuumSnapshot(ctx context.Context, db *sql.DB, dest string) error {
	abs, err := filepath.Abs(dest)
	if err != nil {
		return err
	}
	tmp := abs + ".snap.tmp"
	_ = os.Remove(tmp)
	defer os.Remove(tmp)
	escaped := strings.ReplaceAll(tmp, "'", "''")
	if _, err := db.ExecContext(ctx, fmt.Sprintf("VACUUM INTO '%s';", escaped)); err != nil {
		return err
	}
	dsn, err := sqliteDSN(tmp, true)
	if err != nil {
		return err
	}
	verifyDB, err := sql.Open("sqlite", dsn)
	if err != nil {
		return err
	}
	var result string
	err = verifyDB.QueryRowContext(ctx, "PRAGMA integrity_check;").Scan(&result)
	_ = verifyDB.Close()
	if err != nil {
		return err
	}
	if result != "ok" {
		return fmt.Errorf("integrity_check failed: %s", result)
	}
	return os.Rename(tmp, abs)
}
