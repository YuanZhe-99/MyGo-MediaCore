package storage

import (
	"context"
	"database/sql"
	"path/filepath"

	"github.com/YuanZhe-99/MyGo-MediaCore/download"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/safefs"
)

// downloadMigration isolates download grants, device-local queue records and publication references.
// Notes: sync modes never imply permission to start a download. Revocation also covers direct SQL removal.
const downloadMigration = `
ALTER TABLE peer_library_permissions ADD COLUMN can_download INTEGER NOT NULL DEFAULT 0;
` + download.Schema + `
CREATE TABLE download_files(
 task TEXT NOT NULL REFERENCES download_tasks(id) ON DELETE CASCADE,
 file_id TEXT NOT NULL REFERENCES media_files(file_id) ON DELETE CASCADE,
 PRIMARY KEY(task,file_id));
CREATE TRIGGER download_pair_removed AFTER DELETE ON paired_peers BEGIN
 DELETE FROM download_targets WHERE peer=old.node_id;
 DELETE FROM download_outbox WHERE peer=old.node_id;
 DELETE FROM download_tasks WHERE owner=old.node_id;
END;
CREATE TRIGGER download_grant_removed AFTER DELETE ON peer_library_permissions BEGIN
 DELETE FROM download_tasks WHERE owner=old.node_id AND library=old.library_id;
END;
CREATE TRIGGER download_grant_revoked AFTER UPDATE OF can_download ON peer_library_permissions
WHEN old.can_download=1 AND new.can_download=0 BEGIN
 DELETE FROM download_tasks WHERE owner=old.node_id AND library=old.library_id;
END;
CREATE TRIGGER download_library_removed AFTER DELETE ON libraries BEGIN
 DELETE FROM download_tasks WHERE library=old.library_id;
END;
CREATE TRIGGER download_record_cleared AFTER UPDATE OF state ON download_tasks WHEN new.state='cleared' BEGIN
 DELETE FROM download_files WHERE task=new.id;
END;
`

// NewDownloadQueue binds a scheduler to this store's media database without exposing its handle.
func (s *Store) NewDownloadQueue(host download.Host) *download.Queue {
	return download.NewQueue(s.mediaDB, host)
}

// SetDownloadGrant ensures the paired peer's download grant stays enabled and
// increments granted_perm_version. Paired peers are automatically permitted to
// download into regular local libraries; revoking a peer removes access.
func (s *Store) SetDownloadGrant(ctx context.Context, peer identity.NodeID, lib identity.LibraryID, _ bool) error {
	tx, e := s.mediaDB.BeginTx(ctx, nil)
	if e != nil {
		return e
	}
	defer tx.Rollback()
	_, e = tx.ExecContext(ctx, `INSERT INTO peer_library_permissions(node_id,library_id,can_browse,can_play,can_av1,can_download,sync_mode,updated_at) VALUES(?,?,1,1,1,1,'stream',?)
 ON CONFLICT(node_id,library_id) DO UPDATE SET can_browse=1,can_play=1,can_av1=1,can_download=1,sync_mode=CASE WHEN peer_library_permissions.sync_mode='sync' THEN 'sync' ELSE 'stream' END,updated_at=excluded.updated_at`, peer, lib, s.nowUnix())
	if e != nil {
		return e
	}
	if _, e = tx.ExecContext(ctx, `UPDATE paired_peers SET can_sync_userdata=1, granted_perm_version=granted_perm_version+1 WHERE node_id=?`, peer); e != nil {
		return e
	}
	return tx.Commit()
}

// DownloadLibraries lists permitted libraries and resolves their first registered root locally.
// Notes: paired callers are authorized for all regular local libraries (excluding internal offline cache).
// A disconnected root stays guarded. Falling through to a different drive could split a resumed job.
func (s *Store) DownloadLibraries(ctx context.Context, caller string) ([]download.Library, error) {
	if caller != "" && !identity.ValidID(caller) {
		return nil, download.ErrForbidden
	}
	offlineLibs, err := s.offlineCacheLibraryIDs(ctx)
	if err != nil {
		return nil, err
	}
	rows, e := s.mediaDB.QueryContext(ctx, `SELECT l.library_id,l.name,COALESCE(g.paused,0),COALESCE(r.root_path,''),COALESCE(r.available,0),COALESCE(r.root_token,''),
 EXISTS(SELECT 1 FROM media_files f WHERE f.library_id=l.library_id AND f.root_path=r.root_path AND f.available=1)
 FROM libraries l LEFT JOIN sync_library_guards g ON g.library_id=l.library_id
 LEFT JOIN library_roots r ON r.library_id=l.library_id AND r.root_path=(SELECT MIN(root_path) FROM library_roots WHERE library_id=l.library_id)
 WHERE ?='' OR EXISTS(SELECT 1 FROM paired_peers paired WHERE paired.node_id=?) ORDER BY l.created_at,l.library_id`, caller, caller)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	type candidate struct {
		lib   download.Library
		token string
		prior int
	}
	var all []candidate
	for rows.Next() {
		var c candidate
		var online bool
		if e = rows.Scan(&c.lib.LibraryID, &c.lib.Name, &c.lib.Guarded, &c.lib.Root, &online, &c.token, &c.prior); e != nil {
			return nil, e
		}
		if caller != "" && offlineLibs[identity.LibraryID(c.lib.LibraryID)] {
			continue
		}
		c.lib.Guarded = c.lib.Guarded || !online || !filepath.IsAbs(c.lib.Root)
		all = append(all, c)
	}
	if e = rows.Err(); e != nil {
		return nil, e
	}
	out := make([]download.Library, 0, len(all))
	for _, c := range all {
		if e = ctx.Err(); e != nil {
			return nil, e
		}
		if !c.lib.Guarded {
			c.lib.Guarded = !safefs.CheckRootHealth(c.lib.Root, c.token, c.prior).Healthy
		}
		out = append(out, c.lib)
	}
	return out, nil
}

// RecordDownloadFiles links a published task to indexed local file IDs for explicit device exports.
func (s *Store) RecordDownloadFiles(ctx context.Context, task string, lib identity.LibraryID, paths []string) error {
	tx, e := s.mediaDB.BeginTx(ctx, nil)
	if e != nil {
		return e
	}
	defer tx.Rollback()
	var matched int64
	for _, name := range paths {
		r, e := tx.ExecContext(ctx, `INSERT OR IGNORE INTO download_files(task,file_id) SELECT t.id,f.file_id FROM download_tasks t
 JOIN media_files f ON t.library=f.library_id WHERE t.id=? AND t.state='publishing' AND t.library=? AND f.root_path=? AND f.rel_path=? AND f.available=1`, task, lib, filepath.Dir(name), filepath.Base(name))
		if e != nil {
			return e
		}
		n, _ := r.RowsAffected()
		matched += n
	}
	if matched == 0 {
		if e = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM download_files WHERE task=?`, task).Scan(&matched); e != nil {
			return e
		}
		if matched == 0 {
			return sql.ErrNoRows
		}
	}
	return tx.Commit()
}

// DownloadFileIDs resolves a finished task locally. Remote requests cannot select arbitrary files.
func (s *Store) DownloadFileIDs(ctx context.Context, task string) ([]identity.FileID, error) {
	rows, e := s.mediaDB.QueryContext(ctx, `SELECT f.file_id FROM download_files d JOIN download_tasks t ON t.id=d.task JOIN media_files f ON f.file_id=d.file_id AND f.library_id=t.library WHERE t.id=? AND t.state IN ('completed','seeding') AND f.available=1 ORDER BY f.rel_path`, task)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	var ids []identity.FileID
	for rows.Next() {
		var id identity.FileID
		if e = rows.Scan(&id); e != nil {
			return nil, e
		}
		ids = append(ids, id)
	}
	if e = rows.Err(); e != nil {
		return nil, e
	}
	if len(ids) == 0 {
		return nil, download.ErrStorage
	}
	return ids, nil
}
