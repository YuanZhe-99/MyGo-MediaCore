// Package storage owns Media Core's three physically isolated SQLite databases
// (catalog.db, media.db, userdata.db) and the local assets directory.
//
// Separation contract:
//   - catalog.db holds only lightweight identity and availability records for
//     peer exchange; it never stores titles, covers, synopses, or file paths.
//   - media.db holds full local metadata, libraries, editions, media files,
//     field locks, external identities, and short-lived peer metadata caches.
//   - userdata.db holds private user state (favorites, ratings, per-edition
//     playback progress, watch history, custom lists, and the sync oplog).
package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/nfo"
	"github.com/YuanZhe-99/MyGo-MediaCore/safefs"
)

// ErrInvalidAssetName indicates an asset filename containing path separators,
// traversal segments, or a symlink escaping its root directory.
var ErrInvalidAssetName = errors.New("storage: invalid asset name")

// Store manages the node's three SQLite databases and assets directory.
type Store struct {
	addressLocks [64]sync.Mutex
	playbacks    sync.Map // *peerPlayback -> context.CancelFunc
	dir          string
	assetsDir    string
	localNode    identity.NodeID
	clock        func() time.Time

	catalogDB  *sql.DB
	mediaDB    *sql.DB
	userdataDB *sql.DB
}

// migration is a single forward SQLite schema step.
type migration struct {
	version int
	noFK    bool
	sql     string
	post    func(context.Context, *sql.Tx) error
}

// Open initializes the node's db/ and assets/ directories, opens catalog.db,
// media.db, and userdata.db in WAL mode with foreign keys enabled, and applies
// pending schema migrations.
// Inputs: ctx, data directory dir, localNode ID, and optional clock (nil uses
// time.Now UTC).
// Returns: an initialized Store or an error.
// Side effects: creates <dir>/db and <dir>/assets and runs SQLite migrations.
func Open(ctx context.Context, dir string, localNode identity.NodeID, clock func() time.Time) (*Store, error) {
	if !identity.ValidID(string(localNode)) {
		return nil, fmt.Errorf("storage: invalid local node ID %q", localNode)
	}
	if clock == nil {
		clock = func() time.Time { return time.Now().UTC() }
	}
	dbDir := filepath.Join(dir, "db")
	assetsDir := filepath.Join(dir, "assets")
	if err := os.MkdirAll(dbDir, 0o700); err != nil {
		return nil, fmt.Errorf("storage: create db dir: %w", err)
	}
	if err := os.MkdirAll(assetsDir, 0o700); err != nil {
		return nil, fmt.Errorf("storage: create assets dir: %w", err)
	}

	// Snapshot existing non-empty databases before applying any pending schema
	// migration so an interrupted upgrade never leaves the three DBs half-migrated.
	backup := filepath.Join(dir, "upgrade-backup-pre-migrate")
	marker := filepath.Join(dbDir, ".schema-upgrading")
	rollback := func() error {
		if err := RestoreSnapshot(backup, dir); err != nil {
			return fmt.Errorf("storage: restore before migration: %w", err)
		}
		return os.Remove(marker)
	}
	if st, err := os.Lstat(marker); err == nil {
		if !st.Mode().IsRegular() {
			return nil, errors.New("storage: invalid upgrade marker")
		}
		if err := rollback(); err != nil {
			return nil, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	pending, err := backupExistingBeforeMigrate(ctx, backup, dbDir)
	if err != nil {
		return nil, fmt.Errorf("storage: pre-migration snapshot: %w", err)
	}
	if pending {
		file, err := os.OpenFile(marker, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			return nil, err
		}
		if err = file.Close(); err != nil {
			return nil, err
		}
	}

	s := &Store{
		dir:       dir,
		assetsDir: assetsDir,
		localNode: localNode,
		clock:     clock,
	}

	fail := func(cause error) (*Store, error) {
		if closeErr := s.Close(); closeErr != nil {
			return nil, errors.Join(cause, closeErr)
		}
		if pending {
			cause = errors.Join(cause, rollback())
		}
		return nil, cause
	}
	if s.catalogDB, err = openSQLite(ctx, filepath.Join(dbDir, "catalog.db"), catalogMigrations, s.nowUnix); err != nil {
		return fail(fmt.Errorf("storage: open catalog.db: %w", err))
	}
	if s.mediaDB, err = openSQLite(ctx, filepath.Join(dbDir, "media.db"), mediaMigrations, s.nowUnix); err != nil {
		return fail(fmt.Errorf("storage: open media.db: %w", err))
	}
	if s.userdataDB, err = openSQLite(ctx, filepath.Join(dbDir, "userdata.db"), userdataMigrations, s.nowUnix); err != nil {
		return fail(fmt.Errorf("storage: open userdata.db: %w", err))
	}
	// Cached catalogs survive restarts, live reachability does not.
	if _, err = s.catalogDB.ExecContext(ctx, `UPDATE peer_cursors SET online=0 WHERE online<>0`); err != nil {
		return fail(err)
	}
	if pending {
		if err := os.Remove(marker); err != nil {
			return fail(err)
		}
	}
	return s, nil
}

// Close closes all three SQLite database handles.
func (s *Store) Close() error {
	s.stopPlaybacks("", "")
	var errs []error
	for _, db := range []*sql.DB{s.catalogDB, s.mediaDB, s.userdataDB} {
		if db != nil {
			if err := db.Close(); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

// Dir returns the root data directory of the store.
func (s *Store) Dir() string { return s.dir }

// AssetsDir returns the local filesystem directory for cached covers and assets.
func (s *Store) AssetsDir() string { return s.assetsDir }

// ResolveAssetPath resolves a single-segment asset filename first inside
// <dataDir>/assets/ and, if absent (e.g. a cover moved into a formally-organized
// library directory), falls back to the root-bounded companion cover of any work
// referencing name as cover_asset. Peer-scoped cache filenames ("peer-*") never
// fall back to library roots.
// Inputs: ctx and bare asset filename name.
// Returns: verified absolute file path or ErrInvalidAssetName / os.ErrNotExist.
func (s *Store) ResolveAssetPath(ctx context.Context, name string) (string, error) {
	clean := strings.TrimSpace(name)
	if clean == "" || clean == "." || clean == ".." || strings.ContainsAny(clean, `/\`) || filepath.Base(clean) != clean {
		return "", ErrInvalidAssetName
	}
	assetsDir, err := filepath.EvalSymlinks(s.assetsDir)
	if err != nil {
		assetsDir = filepath.Clean(s.assetsDir)
	}
	candidate := filepath.Join(assetsDir, clean)
	if realFile, rerr := filepath.EvalSymlinks(candidate); rerr == nil {
		rel, relErr := filepath.Rel(assetsDir, realFile)
		if relErr != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
			return "", ErrInvalidAssetName
		}
		if info, serr := os.Stat(realFile); serr == nil && !info.IsDir() {
			return realFile, nil
		}
		return "", os.ErrNotExist
	} else if !errors.Is(rerr, os.ErrNotExist) {
		return "", rerr
	}

	if strings.HasPrefix(strings.ToLower(clean), "peer-") || s.mediaDB == nil {
		return "", os.ErrNotExist
	}
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT mf.root_path, mf.rel_path
		FROM works w
		JOIN media_files mf ON mf.media_id = w.media_id AND mf.available = 1 AND mf.file_role != 'offline_cache'
		JOIN libraries l ON l.library_id = mf.library_id
		WHERE w.cover_asset = ?
		ORDER BY CASE WHEN l.mode = 'organize' AND l.organize_confirmed = 1 THEN 0 ELSE 1 END ASC,
		         CASE WHEN mf.part_number > 0 THEN 0 ELSE 1 END ASC,
		         mf.part_number ASC, mf.file_id ASC
		LIMIT 32`, clean)
	if err != nil {
		return "", os.ErrNotExist
	}
	defer rows.Close()
	for rows.Next() {
		var rootPath, relPath string
		if rows.Scan(&rootPath, &relPath) != nil || rootPath == "" || relPath == "" {
			continue
		}
		videoAbs, perr := safefs.PathWithinRoot(rootPath, filepath.Join(rootPath, filepath.FromSlash(relPath)))
		if perr != nil {
			continue
		}
		if coverPath := nfo.FindCompanionCover(videoAbs, rootPath); coverPath != "" {
			return coverPath, nil
		}
	}
	return "", os.ErrNotExist
}

// LocalNode returns the NodeID that owns local records in this store.
func (s *Store) LocalNode() identity.NodeID { return s.localNode }

// DBPaths returns the absolute paths of catalog.db, media.db, and userdata.db
// for diagnostics display.
func (s *Store) DBPaths() (catalog, media, userdata string) {
	dbDir := filepath.Join(s.dir, "db")
	return filepath.Join(dbDir, "catalog.db"),
		filepath.Join(dbDir, "media.db"),
		filepath.Join(dbDir, "userdata.db")
}

func (s *Store) nowUnix() int64 { return s.clock().UTC().Unix() }

// ReadOnlySQLiteDSN constructs an RFC 3986 file:/// SQLite URI that opens path
// strictly read-only (mode=ro, query_only=1, busy_timeout=5000) while safely
// percent-encoding characters such as '#', '%', and spaces on Windows and Unix.
func ReadOnlySQLiteDSN(path string) (string, error) {
	return sqliteDSN(path, true)
}

func sqliteDSN(path string, readOnly bool) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	slashed := filepath.ToSlash(filepath.Clean(abs))
	if !strings.HasPrefix(slashed, "/") {
		slashed = "/" + slashed
	}
	u := &url.URL{
		Scheme: "file",
		Path:   slashed,
	}
	q := url.Values{}
	if readOnly {
		q.Set("mode", "ro")
		q.Add("_pragma", "query_only(1)")
		q.Add("_pragma", "busy_timeout(5000)")
	} else {
		q.Add("_pragma", "foreign_keys(1)")
		q.Add("_pragma", "busy_timeout(5000)")
		q.Add("_pragma", "journal_mode(WAL)")
		q.Add("_pragma", "synchronous(NORMAL)")
		q.Set("_txlock", "immediate")
	}
	u.RawQuery = q.Encode()
	// Ensure triple-slash authority form (file:///C:/... on Windows, file:///... on Unix)
	// so ':' in Windows drive letters is never percent-encoded.
	raw := u.String()
	if strings.HasPrefix(raw, "file:/") && !strings.HasPrefix(raw, "file:///") {
		raw = "file://" + strings.TrimPrefix(raw, "file:")
	}
	return raw, nil
}

func openSQLite(ctx context.Context, path string, migs []migration, nowUnix func() int64) (*sql.DB, error) {
	dsn, err := sqliteDSN(path, false)
	if err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	// Every pooled connection receives foreign_keys=1, busy_timeout=5000,
	// journal_mode=WAL, synchronous=NORMAL, and IMMEDIATE write locking via DSN.
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(2)

	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	if _, err := db.ExecContext(ctx, "PRAGMA journal_mode = WAL;"); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("pragma journal_mode: %w", err)
	}
	if err := applyMigrations(ctx, db, migs, nowUnix); err != nil {
		_ = db.Close()
		return nil, err
	}
	return db, nil
}

func applyMigrations(ctx context.Context, db *sql.DB, migs []migration, nowUnix func() int64) error {
	if _, err := db.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS schema_migrations (
			version    INTEGER PRIMARY KEY,
			applied_at INTEGER NOT NULL
		);`); err != nil {
		return fmt.Errorf("create schema_migrations: %w", err)
	}
	for _, m := range migs {
		var exists int
		err := db.QueryRowContext(ctx, `SELECT 1 FROM schema_migrations WHERE version = ?`, m.version).Scan(&exists)
		if err == nil {
			continue
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("check migration %d: %w", m.version, err)
		}
		if err := runSingleMigration(ctx, db, m, nowUnix); err != nil {
			return err
		}
	}
	return nil
}

func runSingleMigration(ctx context.Context, db *sql.DB, m migration, nowUnix func() int64) error {
	if m.noFK {
		conn, err := db.Conn(ctx)
		if err != nil {
			return fmt.Errorf("conn migration %d: %w", m.version, err)
		}
		defer func() {
			_, _ = conn.ExecContext(context.Background(), "PRAGMA foreign_keys = ON;")
			_ = conn.Close()
		}()
		if _, err := conn.ExecContext(ctx, "PRAGMA foreign_keys = OFF;"); err != nil {
			return fmt.Errorf("disable fk migration %d: %w", m.version, err)
		}
		tx, err := conn.BeginTx(ctx, nil)
		if err != nil {
			return fmt.Errorf("begin migration %d: %w", m.version, err)
		}
		if _, err := tx.ExecContext(ctx, m.sql); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("apply migration %d: %w", m.version, err)
		}
		if m.post != nil {
			if err := m.post(ctx, tx); err != nil {
				_ = tx.Rollback()
				return fmt.Errorf("post-migrate %d: %w", m.version, err)
			}
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)`, m.version, nowUnix()); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("record migration %d: %w", m.version, err)
		}
		rows, err := tx.QueryContext(ctx, "PRAGMA foreign_key_check;")
		if err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("fk check migration %d: %w", m.version, err)
		}
		var fkErr string
		if rows.Next() {
			var tbl, parent string
			var rowid, fkid sql.NullInt64
			_ = rows.Scan(&tbl, &rowid, &parent, &fkid)
			fkErr = fmt.Sprintf("table=%s rowid=%d parent=%s", tbl, rowid.Int64, parent)
		}
		_ = rows.Close()
		if fkErr != "" {
			_ = tx.Rollback()
			return fmt.Errorf("foreign_key_check failed in migration %d: %s", m.version, fkErr)
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit migration %d: %w", m.version, err)
		}
		return nil
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin migration %d: %w", m.version, err)
	}
	if _, err := tx.ExecContext(ctx, m.sql); err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("apply migration %d: %w", m.version, err)
	}
	if m.post != nil {
		if err := m.post(ctx, tx); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("post-migrate %d: %w", m.version, err)
		}
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)`, m.version, nowUnix()); err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("record migration %d: %w", m.version, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit migration %d: %w", m.version, err)
	}
	return nil
}

// backupExistingBeforeMigrate publishes a checked backup before changing a legacy schema.
// Returns: true when a snapshot was required and is ready for rollback.
// Notes: incomplete legacy sets use an empty SQLite image for each absent database.
func backupExistingBeforeMigrate(ctx context.Context, backup, dbDir string) (bool, error) {
	migrations := [][]migration{catalogMigrations, mediaMigrations, userdataMigrations}
	var present [3]bool
	pending := false
	for i, name := range databaseNames {
		path := filepath.Join(dbDir, name)
		st, err := os.Lstat(path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return false, err
		}
		if !st.Mode().IsRegular() {
			return false, fmt.Errorf("invalid database %s", name)
		}
		if st.Size() == 0 {
			continue
		}
		present[i] = true
		dsn, err := ReadOnlySQLiteDSN(path)
		if err != nil {
			return false, err
		}
		db, err := sql.Open("sqlite", dsn)
		if err != nil {
			return false, err
		}
		var table, count, latest int
		err = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='schema_migrations'`).Scan(&table)
		if err == nil && table != 0 {
			err = db.QueryRowContext(ctx, `SELECT COUNT(*),COALESCE(MAX(version),0) FROM schema_migrations`).Scan(&count, &latest)
		}
		if err = errors.Join(err, db.Close()); err != nil {
			return false, fmt.Errorf("inspect %s: %w", name, err)
		}
		want := migrations[i][len(migrations[i])-1].version
		if latest > want || latest != count {
			return false, fmt.Errorf("unsupported migration history in %s", name)
		}
		pending = pending || latest < want
	}
	if !pending {
		return false, nil
	}
	var sources Store
	defer sources.Close()
	for i, ptr := range []**sql.DB{&sources.catalogDB, &sources.mediaDB, &sources.userdataDB} {
		dsn := ":memory:"
		var err error
		if present[i] {
			// VACUUM INTO requires a writable destination, so omit query_only.
			dsn, err = sqliteDSN(filepath.Join(dbDir, databaseNames[i]), false)
			if err != nil {
				return false, err
			}
		}
		*ptr, err = sql.Open("sqlite", dsn)
		if err != nil {
			return false, err
		}
		(*ptr).SetMaxOpenConns(1)
	}
	if err := sources.SnapshotAll(ctx, backup); err != nil {
		return false, err
	}
	return true, nil
}

// ValidateSnapshotDir checks that dir contains non-empty catalog.db, media.db,
// and userdata.db files that each pass PRAGMA integrity_check.
func ValidateSnapshotDir(ctx context.Context, dir string) error {
	for _, name := range databaseNames {
		p := filepath.Join(dir, name)
		st, err := os.Lstat(p)
		if err != nil || !st.Mode().IsRegular() || st.Size() == 0 {
			return fmt.Errorf("storage: snapshot missing or empty %s", name)
		}
		dsn, err := sqliteDSN(p, true)
		if err != nil {
			return err
		}
		db, err := sql.Open("sqlite", dsn)
		if err != nil {
			return err
		}
		var res string
		err = db.QueryRowContext(ctx, "PRAGMA integrity_check;").Scan(&res)
		_ = db.Close()
		if err != nil || res != "ok" {
			return fmt.Errorf("storage: snapshot %s failed integrity_check (%s)", name, res)
		}
	}
	return nil
}
