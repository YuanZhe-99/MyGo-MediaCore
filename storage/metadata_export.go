package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/safefs"
)

// LibraryMetadataExportSummary describes the contents written by
// ExportLibraryMetadataSnapshot for one selected library.
type LibraryMetadataExportSummary struct {
	LibraryID        identity.LibraryID
	LibraryName      string
	WorkCount        int
	EditionCount     int
	FileCount        int
	AssetFiles       []string
	IncludedUserdata bool
}

// LibraryMetadataImportReport summarizes entities restored from a scoped
// library metadata backup into a target Store.
type LibraryMetadataImportReport struct {
	LibraryID        identity.LibraryID
	WorksRestored    int
	EditionsRestored int
	FilesRestored    int
	AssetsRestored   int
	UserdataRestored bool
}

// ExportLibraryMetadataSnapshot writes a strictly library-scoped, internally
// consistent, and host-path-sanitized set of SQLite databases (catalog.db,
// media.db, and optionally userdata.db) into destDir for libraryID.
// Inputs: ctx, destDir, libraryID, and includeUserdata.
// Returns: a summary including the exact local cover/asset filenames referenced
// by works in libraryID, or an error.
// Side effects: takes point-in-time VACUUM INTO staging snapshots so concurrent
// live database writes never cause torn reads, builds fresh allow-listed SQLite
// files verified with foreign_key_check and integrity_check, and removes all
// staging files before returning.
// Notes: SnapshotAll remains unchanged for full local upgrade/rollback backups.
func (s *Store) ExportLibraryMetadataSnapshot(ctx context.Context, destDir string, libraryID identity.LibraryID, includeUserdata bool) (LibraryMetadataExportSummary, error) {
	if !identity.ValidID(string(libraryID)) {
		return LibraryMetadataExportSummary{}, fmt.Errorf("storage: invalid libraryID %q", libraryID)
	}
	if err := os.MkdirAll(destDir, 0o700); err != nil {
		return LibraryMetadataExportSummary{}, fmt.Errorf("storage: create metadata export dir: %w", err)
	}

	rawSnapDir, err := os.MkdirTemp("", domain.Current().Scheme+"-scoped-raw-*")
	if err != nil {
		return LibraryMetadataExportSummary{}, err
	}
	defer os.RemoveAll(rawSnapDir)

	rawCatalog := filepath.Join(rawSnapDir, "catalog.db")
	rawMedia := filepath.Join(rawSnapDir, "media.db")
	rawUserdata := filepath.Join(rawSnapDir, "userdata.db")
	if err := vacuumSnapshot(ctx, s.catalogDB, rawCatalog); err != nil {
		return LibraryMetadataExportSummary{}, fmt.Errorf("storage: stage catalog snapshot: %w", err)
	}
	if err := vacuumSnapshot(ctx, s.mediaDB, rawMedia); err != nil {
		return LibraryMetadataExportSummary{}, fmt.Errorf("storage: stage media snapshot: %w", err)
	}
	if includeUserdata {
		if err := vacuumSnapshot(ctx, s.userdataDB, rawUserdata); err != nil {
			return LibraryMetadataExportSummary{}, fmt.Errorf("storage: stage userdata snapshot: %w", err)
		}
	}

	stage, err := os.MkdirTemp(destDir, ".scoped-")
	if err != nil {
		return LibraryMetadataExportSummary{}, err
	}
	defer os.RemoveAll(stage)
	outMedia := filepath.Join(stage, "media.db")
	outCatalog := filepath.Join(stage, "catalog.db")
	outUserdata := filepath.Join(stage, "userdata.db")

	sum, err := s.exportScopedMediaDB(ctx, rawMedia, rawCatalog, outMedia, libraryID)
	if err != nil {
		return LibraryMetadataExportSummary{}, err
	}
	sum.IncludedUserdata = includeUserdata

	if err := s.exportScopedCatalogDB(ctx, rawCatalog, outCatalog, libraryID); err != nil {
		return LibraryMetadataExportSummary{}, err
	}
	if includeUserdata {
		if err := s.exportScopedUserdataDB(ctx, rawUserdata, outMedia, outUserdata); err != nil {
			return LibraryMetadataExportSummary{}, err
		}
	}
	if err := ctx.Err(); err != nil {
		return LibraryMetadataExportSummary{}, err
	}
	if err := publishSnapshotSet(stage, destDir, includeUserdata); err != nil {
		return LibraryMetadataExportSummary{}, err
	}
	return sum, nil
}

func sqlQuotePath(p string) string {
	return "'" + strings.ReplaceAll(p, "'", "''") + "'"
}

func openFreshScopedDB(ctx context.Context, path string, migs []migration, nowUnix func() int64) (*sql.DB, error) {
	db, err := openSQLite(ctx, path, migs, nowUnix)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	return db, nil
}

func finalizeScopedDB(ctx context.Context, db *sql.DB, path string) error {
	if _, err := db.ExecContext(ctx, `PRAGMA foreign_keys = ON;`); err != nil {
		return err
	}
	rows, err := db.QueryContext(ctx, `PRAGMA foreign_key_check;`)
	if err != nil {
		return fmt.Errorf("foreign_key_check %s: %w", filepath.Base(path), err)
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
		return fmt.Errorf("storage: scoped export %s failed foreign_key_check: %s", filepath.Base(path), fkErr)
	}
	var ic string
	if err := db.QueryRowContext(ctx, `PRAGMA integrity_check;`).Scan(&ic); err != nil || ic != "ok" {
		return fmt.Errorf("storage: scoped export %s failed integrity_check: %v (%s)", filepath.Base(path), err, ic)
	}
	if _, err := db.ExecContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE);`); err != nil {
		return err
	}
	if _, err := db.ExecContext(ctx, `PRAGMA journal_mode = DELETE;`); err != nil {
		return err
	}
	if _, err := db.ExecContext(ctx, `VACUUM;`); err != nil {
		return err
	}
	return nil
}

func (s *Store) exportScopedMediaDB(ctx context.Context, rawMedia, rawCatalog, outMedia string, libraryID identity.LibraryID) (LibraryMetadataExportSummary, error) {
	db, err := openFreshScopedDB(ctx, outMedia, mediaMigrations, s.nowUnix)
	if err != nil {
		return LibraryMetadataExportSummary{}, fmt.Errorf("storage: init scoped media.db: %w", err)
	}
	defer db.Close()

	conn, err := db.Conn(ctx)
	if err != nil {
		return LibraryMetadataExportSummary{}, err
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, `ATTACH DATABASE `+sqlQuotePath(rawMedia)+` AS src;`); err != nil {
		return LibraryMetadataExportSummary{}, fmt.Errorf("storage: attach src media.db: %w", err)
	}
	defer func() { _, _ = conn.ExecContext(context.Background(), `DETACH DATABASE src;`) }()

	if _, err := conn.ExecContext(ctx, `ATTACH DATABASE `+sqlQuotePath(rawCatalog)+` AS srccat;`); err != nil {
		return LibraryMetadataExportSummary{}, fmt.Errorf("storage: attach src catalog.db: %w", err)
	}
	defer func() { _, _ = conn.ExecContext(context.Background(), `DETACH DATABASE srccat;`) }()

	var libName string
	if err := conn.QueryRowContext(ctx, `SELECT name FROM src.libraries WHERE library_id = ?`, string(libraryID)).Scan(&libName); err != nil {
		return LibraryMetadataExportSummary{}, fmt.Errorf("storage: library %s not found: %w", libraryID, err)
	}

	// Collect distinct host root paths for libraryID and replace them with
	// portable logical slots (root://0, root://1, ...) so host absolute paths
	// never leak into backups.
	rootRows, err := conn.QueryContext(ctx, `
		SELECT root_path FROM src.library_roots WHERE library_id = ?
		UNION
		SELECT DISTINCT root_path FROM src.media_files WHERE library_id = ?`,
		string(libraryID), string(libraryID))
	if err != nil {
		return LibraryMetadataExportSummary{}, err
	}
	var hostRoots []string
	for rootRows.Next() {
		var r string
		if rootRows.Scan(&r) == nil {
			hostRoots = append(hostRoots, r)
		}
	}
	_ = rootRows.Close()
	sort.Strings(hostRoots)

	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return LibraryMetadataExportSummary{}, err
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx, `CREATE TEMP TABLE scope_works (media_id TEXT PRIMARY KEY);`); err != nil {
		return LibraryMetadataExportSummary{}, err
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT OR IGNORE INTO scope_works (media_id)
		SELECT DISTINCT media_id FROM src.media_files WHERE library_id = ?;`, string(libraryID)); err != nil {
		return LibraryMetadataExportSummary{}, err
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT OR IGNORE INTO scope_works (media_id)
		SELECT DISTINCT media_id FROM srccat.catalog_entries
		WHERE node_id = ? AND library_id = ? AND deleted = 0;`, string(s.localNode), string(libraryID)); err != nil {
		return LibraryMetadataExportSummary{}, err
	}

	// Scope editions strictly to editions present in libraryID (plus editions of
	// genuinely fileless works in libraryID), excluding editions that belong
	// exclusively to other unselected libraries.
	if _, err := tx.ExecContext(ctx, `CREATE TEMP TABLE scope_editions (edition_id TEXT PRIMARY KEY);`); err != nil {
		return LibraryMetadataExportSummary{}, err
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT OR IGNORE INTO scope_editions (edition_id)
		SELECT DISTINCT edition_id FROM src.media_files WHERE library_id = ?;`, string(libraryID)); err != nil {
		return LibraryMetadataExportSummary{}, err
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT OR IGNORE INTO scope_editions (edition_id)
		SELECT e.edition_id FROM src.editions e
		WHERE e.media_id IN (SELECT media_id FROM scope_works)
		  AND NOT EXISTS (SELECT 1 FROM src.media_files mf WHERE mf.media_id = e.media_id);`); err != nil {
		return LibraryMetadataExportSummary{}, err
	}

	if _, err := tx.ExecContext(ctx, `CREATE TEMP TABLE root_map (orig_root TEXT PRIMARY KEY, logical_root TEXT NOT NULL);`); err != nil {
		return LibraryMetadataExportSummary{}, err
	}
	for i, r := range hostRoots {
		if _, err := tx.ExecContext(ctx, `INSERT INTO root_map (orig_root, logical_root) VALUES (?, ?)`, r, fmt.Sprintf("root://%d", i)); err != nil {
			return LibraryMetadataExportSummary{}, err
		}
	}

	stmts := []struct {
		sql  string
		args []any
	}{
		{
			`INSERT INTO main.libraries (
				library_id, name, mode, path_template, auto_fetch, backup_mode, av1_enabled,
				sync_group_id, organize_template_rev, organize_template_node,
				move_sidecars, sanitize_filenames, fetch_source_scope, fetch_mode,
				policy_rev, policy_node, created_at, updated_at
			 )
			 SELECT
				library_id, name, mode, path_template, auto_fetch, backup_mode, av1_enabled,
				sync_group_id, organize_template_rev, organize_template_node,
				move_sidecars, sanitize_filenames, fetch_source_scope, fetch_mode,
				policy_rev, policy_node, created_at, updated_at
			 FROM src.libraries WHERE library_id = ?`,
			[]any{string(libraryID)},
		},
		{
			`INSERT INTO main.library_roots (library_id, root_path, available)
			 SELECT lr.library_id, COALESCE(rm.logical_root, 'root://0'), lr.available
			 FROM src.library_roots lr
			 LEFT JOIN root_map rm ON rm.orig_root = lr.root_path
			 WHERE lr.library_id = ?`,
			[]any{string(libraryID)},
		},
		{
			`INSERT INTO main.works (
				media_id, namespace, code, raw_codes_json, title, translated_title,
				studio_id, publisher_id, series_id, release_date, synopsis, cover_asset,
				review_state, metadata_revision, metadata_node, sync_seq, updated_at,domain_meta_json
			 )
			 SELECT
				w.media_id, w.namespace, w.code, w.raw_codes_json, w.title, w.translated_title,
				w.studio_id, w.publisher_id, w.series_id, w.release_date, w.synopsis, w.cover_asset,
				w.review_state, w.metadata_revision, w.metadata_node, 0, w.updated_at,w.domain_meta_json
			 FROM src.works w
			 WHERE w.media_id IN (SELECT media_id FROM scope_works)`,
			nil,
		},
		{
			`INSERT INTO main.work_field_revs (media_id, field_name, logical_rev, node_id, source, updated_at)
			 SELECT wfr.media_id, wfr.field_name, wfr.logical_rev, wfr.node_id, wfr.source, wfr.updated_at
			 FROM src.work_field_revs wfr
			 WHERE wfr.media_id IN (SELECT media_id FROM main.works)`,
			nil,
		},
		{
			`INSERT INTO main.field_locks (media_id, field_name, locked_by, locked_at, logical_rev, node_id, deleted)
			 SELECT fl.media_id, fl.field_name, fl.locked_by, fl.locked_at, fl.logical_rev, fl.node_id, fl.deleted
			 FROM src.field_locks fl
			 WHERE fl.media_id IN (SELECT media_id FROM main.works)`,
			nil,
		},
		{
			`INSERT INTO main.editions (edition_id, media_id, label, cut_kind, duration_ms, part_count, created_at, logical_rev, node_id, deleted, updated_at, unit_kind, unit_index)
			 SELECT e.edition_id, e.media_id, e.label, e.cut_kind, e.duration_ms, e.part_count, e.created_at, e.logical_rev, e.node_id, e.deleted, e.updated_at,e.unit_kind,e.unit_index
			 FROM src.editions e
			 WHERE e.edition_id IN (SELECT edition_id FROM scope_editions)
			   AND e.media_id IN (SELECT media_id FROM main.works)`,
			nil,
		},
		{
			`INSERT INTO main.media_files (
				file_id, media_id, edition_id, library_id, root_path, rel_path,
				content_hash, size_bytes, mtime_ns, duration_ms, video_codec, audio_codec,
				container, width, height, origin_file_id, origin_node_id, derived_from_file_id,
				file_role, part_number, available, updated_at,
				sync_file_id, fast_hash, path_rev, path_node, content_rev, content_node,
				derived_from_sha256, derived_from_sync_file_id,unit_kind,unit_index
			 )
			 SELECT
				mf.file_id, mf.media_id, mf.edition_id, mf.library_id, COALESCE(rm.logical_root, 'root://0'), mf.rel_path,
				mf.content_hash, mf.size_bytes, mf.mtime_ns, mf.duration_ms, mf.video_codec, mf.audio_codec,
				mf.container, mf.width, mf.height, mf.origin_file_id, mf.origin_node_id, mf.derived_from_file_id,
				mf.file_role, mf.part_number, mf.available, mf.updated_at,
				mf.sync_file_id, mf.fast_hash, mf.path_rev, mf.path_node, mf.content_rev, mf.content_node,
				mf.derived_from_sha256, mf.derived_from_sync_file_id,mf.unit_kind,mf.unit_index
			 FROM src.media_files mf
			 LEFT JOIN root_map rm ON rm.orig_root = mf.root_path
			 WHERE mf.library_id = ?
			   AND mf.media_id IN (SELECT media_id FROM main.works)
			   AND mf.edition_id IN (SELECT edition_id FROM main.editions)`,
			[]any{string(libraryID)},
		},
		{
			`INSERT INTO main.studios (studio_id, name, logo_asset)
			 SELECT st.studio_id, st.name, COALESCE(st.logo_asset, '') FROM src.studios st
			 WHERE st.studio_id IN (
				SELECT studio_id FROM main.works WHERE studio_id != ''
				UNION
				SELECT publisher_id FROM main.works WHERE publisher_id != ''
			 )`,
			nil,
		},
		{
			`INSERT INTO main.series (series_id, name)
			 SELECT sr.series_id, sr.name FROM src.series sr
			 WHERE sr.series_id IN (SELECT series_id FROM main.works WHERE series_id != '')`,
			nil,
		},
		{
			`INSERT INTO main.performers (performer_id, name, avatar_asset, avatar_rev, avatar_node)
			 SELECT p.performer_id, p.name, COALESCE(p.avatar_asset, ''), p.avatar_rev, p.avatar_node FROM src.performers p
			 WHERE p.performer_id IN (
				SELECT DISTINCT wp.performer_id FROM src.work_performers wp
				WHERE wp.media_id IN (SELECT media_id FROM main.works)
			 )`,
			nil,
		},
		{
			`INSERT INTO main.work_performers (media_id, performer_id)
			 SELECT wp.media_id, wp.performer_id FROM src.work_performers wp
			 WHERE wp.media_id IN (SELECT media_id FROM main.works)
			   AND wp.performer_id IN (SELECT performer_id FROM main.performers)`,
			nil,
		},
		{
			`INSERT INTO main.tags (tag_id, name)
			 SELECT t.tag_id, t.name FROM src.tags t
			 WHERE t.tag_id IN (
				SELECT DISTINCT wt.tag_id FROM src.work_tags wt
				WHERE wt.media_id IN (SELECT media_id FROM main.works)
			 )`,
			nil,
		},
		{
			`INSERT INTO main.work_tags (media_id, tag_id)
			 SELECT wt.media_id, wt.tag_id FROM src.work_tags wt
			 WHERE wt.media_id IN (SELECT media_id FROM main.works)
			   AND wt.tag_id IN (SELECT tag_id FROM main.tags)`,
			nil,
		},
		{
			`INSERT INTO main.entity_aliases (entity_kind, entity_id, alias)
			 SELECT ea.entity_kind, ea.entity_id, ea.alias FROM src.entity_aliases ea
			 WHERE (ea.entity_kind = 'studio' AND ea.entity_id IN (SELECT studio_id FROM main.studios))
			    OR (ea.entity_kind = 'series' AND ea.entity_id IN (SELECT series_id FROM main.series))
			    OR (ea.entity_kind = 'performer' AND ea.entity_id IN (SELECT performer_id FROM main.performers))
			    OR (ea.entity_kind = 'tag' AND ea.entity_id IN (SELECT tag_id FROM main.tags))`,
			nil,
		},
		{
			`INSERT INTO main.external_identities (source_type, source_instance, external_id, media_id, edition_id, confidence, evidence_json, import_revision, updated_at)
			 SELECT ei.source_type, ei.source_instance, ei.external_id, ei.media_id, ei.edition_id, ei.confidence, ei.evidence_json, ei.import_revision, ei.updated_at
			 FROM src.external_identities ei
			 WHERE ei.media_id IN (SELECT media_id FROM main.works)
			   AND (ei.edition_id = '' OR ei.edition_id IN (SELECT edition_id FROM main.editions))`,
			nil,
		},
		{
			`INSERT INTO main.review_items (review_id, media_id, library_id, kind, summary, candidates_json, status, logical_rev, node_id, conflict_key, created_at, resolved_at)
			 SELECT ri.review_id, ri.media_id, ri.library_id, ri.kind, ri.summary, ri.candidates_json, ri.status, ri.logical_rev, ri.node_id, ri.conflict_key, ri.created_at, ri.resolved_at
			 FROM src.review_items ri
			 WHERE ri.media_id IN (SELECT media_id FROM main.works)
			   AND ri.kind != 'sync_path_conflict'`,
			nil,
		},
		{
			`INSERT INTO main.fetch_provenance (batch_id, media_id, provider_id, prev_snapshot_json, applied_fields_json, created_at, undone_at)
			 SELECT fp.batch_id, fp.media_id, fp.provider_id, fp.prev_snapshot_json, fp.applied_fields_json, fp.created_at, fp.undone_at
			 FROM src.fetch_provenance fp
			 WHERE fp.media_id IN (SELECT media_id FROM main.works)`,
			nil,
		},
		{
			`INSERT INTO main.library_fetch_field_priorities (library_id, field_name, providers_json, updated_at)
			 SELECT lffp.library_id, lffp.field_name, lffp.providers_json, lffp.updated_at
			 FROM src.library_fetch_field_priorities lffp
			 WHERE lffp.library_id = ?`,
			[]any{string(libraryID)},
		},
		{
			`INSERT INTO main.optimizer_policies (library_id, enabled, profile, replace_mode, min_savings_pct, retention_days, allow_remote_workers, encode_locally, worker_node_ids_json, policy_rev, policy_node, max_threads, only_on_ac, only_when_idle, min_free_gb, updated_at)
			 SELECT op.library_id, op.enabled, op.profile, op.replace_mode, op.min_savings_pct, op.retention_days, op.allow_remote_workers, op.encode_locally, op.worker_node_ids_json, op.policy_rev, op.policy_node, op.max_threads, op.only_on_ac, op.only_when_idle, op.min_free_gb, op.updated_at
			 FROM src.optimizer_policies op
			 WHERE op.library_id = ?`,
			[]any{string(libraryID)},
		},
		{
			`DELETE FROM main.works_fts`,
			nil,
		},
		{
			`INSERT INTO main.works_fts (media_id, code, title, translated_title, studio_name, series_name, performers_text, tags_text, synopsis)
			 SELECT
				w.media_id,
				w.code,
				w.title,
				w.translated_title,
				COALESCE((SELECT st.name FROM main.studios st WHERE st.studio_id = w.studio_id), ''),
				COALESCE((SELECT sr.name FROM main.series sr WHERE sr.series_id = w.series_id), ''),
				COALESCE((SELECT group_concat(p.name, ' ') FROM main.work_performers wp JOIN main.performers p ON p.performer_id = wp.performer_id WHERE wp.media_id = w.media_id), ''),
				COALESCE((SELECT group_concat(t.name, ' ') FROM main.work_tags wt JOIN main.tags t ON t.tag_id = wt.tag_id WHERE wt.media_id = w.media_id), ''),
				w.synopsis
			 FROM main.works w`,
			nil,
		},
	}

	for _, st := range stmts {
		if _, err := tx.ExecContext(ctx, st.sql, st.args...); err != nil {
			return LibraryMetadataExportSummary{}, fmt.Errorf("storage: scoped media export query failed: %w", err)
		}
	}

	sum := LibraryMetadataExportSummary{
		LibraryID:   libraryID,
		LibraryName: libName,
	}
	_ = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM main.works`).Scan(&sum.WorkCount)
	_ = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM main.editions`).Scan(&sum.EditionCount)
	_ = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM main.media_files`).Scan(&sum.FileCount)

	assetRows, err := tx.QueryContext(ctx, `
		SELECT DISTINCT cover_asset AS asset FROM main.works WHERE cover_asset != ''
		UNION
		SELECT DISTINCT avatar_asset AS asset FROM main.performers WHERE avatar_asset != ''
		UNION
		SELECT DISTINCT logo_asset AS asset FROM main.studios WHERE logo_asset != ''
		ORDER BY asset ASC`)
	if err != nil {
		return LibraryMetadataExportSummary{}, err
	}
	for assetRows.Next() {
		var name string
		if assetRows.Scan(&name) == nil {
			clean := filepath.ToSlash(filepath.Clean(strings.TrimSpace(name)))
			if clean == "" || clean == "." || strings.HasPrefix(clean, "../") || strings.HasPrefix(clean, "/") || strings.HasPrefix(filepath.Base(clean), "peer-") {
				continue
			}
			if abs, rerr := s.ResolveAssetPath(ctx, clean); rerr == nil && abs != "" {
				sum.AssetFiles = append(sum.AssetFiles, clean)
			}
		}
	}
	_ = assetRows.Close()

	if err := tx.Commit(); err != nil {
		return LibraryMetadataExportSummary{}, err
	}
	if _, err := conn.ExecContext(ctx, `DETACH DATABASE srccat;`); err != nil {
		return LibraryMetadataExportSummary{}, err
	}
	if _, err := conn.ExecContext(ctx, `DETACH DATABASE src;`); err != nil {
		return LibraryMetadataExportSummary{}, err
	}
	_ = conn.Close()
	if err := finalizeScopedDB(ctx, db, outMedia); err != nil {
		return LibraryMetadataExportSummary{}, err
	}
	return sum, nil
}

func (s *Store) exportScopedCatalogDB(ctx context.Context, rawCatalog, outCatalog string, libraryID identity.LibraryID) error {
	db, err := openFreshScopedDB(ctx, outCatalog, catalogMigrations, s.nowUnix)
	if err != nil {
		return fmt.Errorf("storage: init scoped catalog.db: %w", err)
	}
	defer db.Close()

	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, `ATTACH DATABASE `+sqlQuotePath(rawCatalog)+` AS src;`); err != nil {
		return fmt.Errorf("storage: attach src catalog.db: %w", err)
	}
	defer func() { _, _ = conn.ExecContext(context.Background(), `DETACH DATABASE src;`) }()

	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO main.catalog_entries (media_id, node_id, library_id, sync_group_id, namespace, code, availability, metadata_revision, seq, deleted, updated_at)
		SELECT media_id, node_id, library_id, sync_group_id, namespace, code, availability, metadata_revision, seq, deleted, updated_at
		FROM src.catalog_entries
		WHERE node_id = ? AND library_id = ? AND deleted = 0`,
		string(s.localNode), string(libraryID)); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO main.node_seq (node_id, seq)
		SELECT ?, COALESCE(MAX(seq), 0) FROM main.catalog_entries`, string(s.localNode)); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO main.catalog_fts (media_id, namespace, code)
		SELECT DISTINCT media_id, namespace, code FROM main.catalog_entries WHERE code != ''`); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	if _, err := conn.ExecContext(ctx, `DETACH DATABASE src;`); err != nil {
		return err
	}
	_ = conn.Close()
	return finalizeScopedDB(ctx, db, outCatalog)
}

func (s *Store) exportScopedUserdataDB(ctx context.Context, rawUserdata, scopedMedia, outUserdata string) error {
	db, err := openFreshScopedDB(ctx, outUserdata, userdataMigrations, s.nowUnix)
	if err != nil {
		return fmt.Errorf("storage: init scoped userdata.db: %w", err)
	}
	defer db.Close()

	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, `ATTACH DATABASE `+sqlQuotePath(rawUserdata)+` AS src;`); err != nil {
		return fmt.Errorf("storage: attach src userdata.db: %w", err)
	}
	defer func() { _, _ = conn.ExecContext(context.Background(), `DETACH DATABASE src;`) }()

	if _, err := conn.ExecContext(ctx, `ATTACH DATABASE `+sqlQuotePath(scopedMedia)+` AS med;`); err != nil {
		return fmt.Errorf("storage: attach scoped media.db: %w", err)
	}
	defer func() { _, _ = conn.ExecContext(context.Background(), `DETACH DATABASE med;`) }()

	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	stmts := []string{
		`INSERT INTO main.favorites (media_id, favored, rating, note, logical_rev, device_id, updated_at)
		 SELECT f.media_id, f.favored, f.rating, f.note, f.logical_rev, f.device_id, f.updated_at
		 FROM src.favorites f
		 WHERE f.media_id IN (SELECT media_id FROM med.works)`,

		`INSERT INTO main.edition_progress (edition_id, media_id, position_ms, duration_ms, completed, play_count, rewatch_epoch, logical_rev, device_id, last_played_at)
		 SELECT ep.edition_id, ep.media_id, ep.position_ms, ep.duration_ms, ep.completed, ep.play_count, ep.rewatch_epoch, ep.logical_rev, ep.device_id, ep.last_played_at
		 FROM src.edition_progress ep
		 WHERE ep.edition_id IN (SELECT edition_id FROM med.editions)
		   AND ep.media_id IN (SELECT media_id FROM med.works)`,

		`INSERT INTO main.watch_history (event_id, media_id, edition_id, position_ms, played_at, device_id, deleted, logical_rev, updated_at)
		 SELECT wh.event_id, wh.media_id, wh.edition_id, wh.position_ms, wh.played_at, wh.device_id, wh.deleted, wh.logical_rev, wh.updated_at
		 FROM src.watch_history wh
		 WHERE wh.edition_id IN (SELECT edition_id FROM med.editions)
		   AND wh.media_id IN (SELECT media_id FROM med.works)`,

		`INSERT INTO main.custom_lists (list_id, name, created_at, updated_at, logical_rev, device_id, deleted)
		 SELECT cl.list_id, cl.name, cl.created_at, cl.updated_at, cl.logical_rev, cl.device_id, cl.deleted
		 FROM src.custom_lists cl
		 WHERE cl.list_id IN (
			SELECT DISTINCT cli.list_id FROM src.custom_list_items cli
			WHERE cli.media_id IN (SELECT media_id FROM med.works)
		 )`,

		`INSERT INTO main.custom_list_items (list_id, media_id, added_at, logical_rev, device_id, deleted)
		 SELECT cli.list_id, cli.media_id, cli.added_at, cli.logical_rev, cli.device_id, cli.deleted
		 FROM src.custom_list_items cli
		 WHERE cli.media_id IN (SELECT media_id FROM med.works)
		   AND cli.list_id IN (SELECT list_id FROM main.custom_lists)`,

		`INSERT INTO main.imported_progress_state (source_type, source_instance, external_id, edition_id, position_ms, duration_ms, completed, play_count, imported_at)
		 SELECT ips.source_type, ips.source_instance, ips.external_id, ips.edition_id, ips.position_ms, ips.duration_ms, ips.completed, ips.play_count, ips.imported_at
		 FROM src.imported_progress_state ips
		 WHERE ips.edition_id IN (SELECT edition_id FROM med.editions)`,

		`INSERT INTO main.userdata_oplog (seq, entity_kind, entity_id, op_json, device_id, logical_rev, created_at)
		 SELECT op.seq, op.entity_kind, op.entity_id, op.op_json, op.device_id, op.logical_rev, op.created_at
		 FROM src.userdata_oplog op
		 WHERE (op.entity_kind = 'favorite' AND op.entity_id IN (SELECT media_id FROM med.works))
		    OR (op.entity_kind = 'edition_progress' AND op.entity_id IN (SELECT edition_id FROM med.editions))
		    OR (op.entity_kind = 'watch_history' AND op.entity_id IN (SELECT event_id FROM main.watch_history))
		    OR (op.entity_kind = 'custom_list' AND op.entity_id IN (SELECT list_id FROM main.custom_lists))
		    OR (op.entity_kind = 'custom_list_item'
		        AND instr(op.entity_id, ':') > 1
		        AND substr(op.entity_id, 1, instr(op.entity_id, ':') - 1) IN (SELECT list_id FROM main.custom_lists)
		        AND substr(op.entity_id, instr(op.entity_id, ':') + 1) IN (SELECT media_id FROM med.works))`,
	}
	for _, q := range stmts {
		if _, err := tx.ExecContext(ctx, q); err != nil {
			return fmt.Errorf("storage: scoped userdata export query failed: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	if _, err := conn.ExecContext(ctx, `DETACH DATABASE med;`); err != nil {
		return err
	}
	if _, err := conn.ExecContext(ctx, `DETACH DATABASE src;`); err != nil {
		return err
	}
	_ = conn.Close()
	return finalizeScopedDB(ctx, db, outUserdata)
}

// ImportLibraryMetadataSnapshot restores a verified scoped library metadata
// backup directory (db/media.db, db/catalog.db, optional db/userdata.db, and
// assets/) into s idempotently while rebinding logical root slots (root://0)
// to targetRoot, rebuilding FTS5 indexes, and preserving foreign-key integrity.
func (s *Store) ImportLibraryMetadataSnapshot(ctx context.Context, dbDir, assetsDir, targetRoot string, restoreUserdata bool) (LibraryMetadataImportReport, error) {
	srcMedia := filepath.Join(dbDir, "media.db")
	srcCatalog := filepath.Join(dbDir, "catalog.db")
	srcUserdata := filepath.Join(dbDir, "userdata.db")
	if _, err := os.Stat(srcMedia); err != nil {
		return LibraryMetadataImportReport{}, fmt.Errorf("storage: missing backup media.db: %w", err)
	}
	if _, err := os.Stat(srcCatalog); err != nil {
		return LibraryMetadataImportReport{}, fmt.Errorf("storage: missing backup catalog.db: %w", err)
	}
	if targetRoot != "" {
		targetRoot = filepath.Clean(targetRoot)
	}

	var rep LibraryMetadataImportReport

	// 1. Restore media.db entities, works, editions, files, locks, review, and FTS5.
	conn, err := s.mediaDB.Conn(ctx)
	if err != nil {
		return LibraryMetadataImportReport{}, err
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, `ATTACH DATABASE `+sqlQuotePath(srcMedia)+` AS src;`); err != nil {
		return LibraryMetadataImportReport{}, fmt.Errorf("storage: attach backup media.db: %w", err)
	}
	defer func() { _, _ = conn.ExecContext(context.Background(), `DETACH DATABASE src;`) }()

	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return LibraryMetadataImportReport{}, err
	}
	defer tx.Rollback()

	var libID string
	_ = tx.QueryRowContext(ctx, `SELECT library_id FROM src.libraries LIMIT 1`).Scan(&libID)
	rep.LibraryID = identity.LibraryID(libID)

	rootExpr := `root_path`
	var rootArgs []any
	if targetRoot != "" {
		rootExpr = `CASE WHEN root_path LIKE 'root://%' THEN ? ELSE root_path END`
		rootArgs = []any{targetRoot}
	}

	colOr := func(table, col, fallback string) string {
		if tableHasColumnTx(ctx, tx, "src", table, col) {
			return col
		}
		return fallback
	}

	libSQL := `INSERT OR IGNORE INTO main.libraries (
			library_id, name, mode, path_template, auto_fetch, backup_mode, av1_enabled,
			sync_group_id, organize_template_rev, organize_template_node,
			move_sidecars, sanitize_filenames, fetch_source_scope, fetch_mode,
			policy_rev, policy_node, created_at, updated_at
		 )
		 SELECT
			library_id, name, mode, path_template, auto_fetch, backup_mode, av1_enabled, ` +
		colOr("libraries", "sync_group_id", "''") + `, ` +
		colOr("libraries", "organize_template_rev", "0") + `, ` +
		colOr("libraries", "organize_template_node", "''") + `, ` +
		colOr("libraries", "move_sidecars", "1") + `, ` +
		colOr("libraries", "sanitize_filenames", "1") + `, ` +
		colOr("libraries", "fetch_source_scope", "'default'") + `, ` +
		colOr("libraries", "fetch_mode", "'missing'") + `, ` +
		colOr("libraries", "policy_rev", "0") + `, ` +
		colOr("libraries", "policy_node", "''") + `, created_at, updated_at FROM src.libraries`

	perfSQL := `INSERT OR IGNORE INTO main.performers (performer_id, name) SELECT performer_id, name FROM src.performers`
	if tableHasColumnTx(ctx, tx, "src", "performers", "avatar_asset") {
		perfSQL = `INSERT INTO main.performers (performer_id, name, avatar_asset, avatar_rev, avatar_node)
			 SELECT performer_id, name, COALESCE(avatar_asset, ''), ` +
			colOr("performers", "avatar_rev", "0") + `, ` +
			colOr("performers", "avatar_node", "''") + ` FROM src.performers WHERE 1=1
			 ON CONFLICT (performer_id) DO UPDATE SET
				avatar_asset = CASE WHEN main.performers.avatar_asset = '' AND excluded.avatar_asset != '' THEN excluded.avatar_asset ELSE main.performers.avatar_asset END,
				avatar_rev   = CASE WHEN excluded.avatar_rev > main.performers.avatar_rev THEN excluded.avatar_rev ELSE main.performers.avatar_rev END,
				avatar_node  = CASE WHEN excluded.avatar_rev > main.performers.avatar_rev THEN excluded.avatar_node ELSE main.performers.avatar_node END`
	}

	optPolSQL := `INSERT OR IGNORE INTO main.optimizer_policies (
			library_id, enabled, profile, replace_mode, min_savings_pct, retention_days, allow_remote_workers,
			encode_locally, worker_node_ids_json, policy_rev, policy_node,
			max_threads, only_on_ac, only_when_idle, min_free_gb, updated_at
		 )
		 SELECT
			library_id, enabled, profile, replace_mode, min_savings_pct, retention_days, allow_remote_workers, ` +
		colOr("optimizer_policies", "encode_locally", "1") + `, ` +
		colOr("optimizer_policies", "worker_node_ids_json", "'[]'") + `, ` +
		colOr("optimizer_policies", "policy_rev", "0") + `, ` +
		colOr("optimizer_policies", "policy_node", "''") + `, ` +
		colOr("optimizer_policies", "max_threads", "0") + `, ` +
		colOr("optimizer_policies", "only_on_ac", "0") + `, ` +
		colOr("optimizer_policies", "only_when_idle", "0") + `, ` +
		colOr("optimizer_policies", "min_free_gb", "2") + `, updated_at FROM src.optimizer_policies`

	// Only trusted column names from this declaration are used in these SQL fragments.
	// A scoped import is a merge. A reviewed nonempty value or active local lock wins.
	mergeField := func(col, aliases string) string {
		return `CASE WHEN excluded.metadata_revision >= main.works.metadata_revision
    AND (main.works.review_state != 'reviewed' OR main.works.` + col + ` = '')
    AND NOT EXISTS (SELECT 1 FROM main.field_locks l WHERE l.media_id=main.works.media_id AND l.deleted=0 AND lower(trim(l.field_name)) IN (` + aliases + `))
    THEN excluded.` + col + ` ELSE main.works.` + col + ` END`
	}
	metaUpdate := "main.works.domain_meta_json"
	if tableHasColumnTx(ctx, tx, "src", "works", "domain_meta_json") {
		metaUpdate = mergeField("domain_meta_json", "'domain_meta_json'")
	}
	worksSQL := `INSERT INTO main.works (
			media_id, namespace, code, raw_codes_json, title, translated_title,
			studio_id, publisher_id, series_id, release_date, synopsis, cover_asset,
			review_state, metadata_revision, metadata_node, sync_seq, updated_at,domain_meta_json
		 )
		 SELECT
			media_id, namespace, code, raw_codes_json, title, translated_title,
			studio_id, publisher_id, series_id, release_date, synopsis, cover_asset,
			review_state, metadata_revision, ` + colOr("works", "metadata_node", "''") + `, 0, updated_at, ` + colOr("works", "domain_meta_json", "'{}'") + ` FROM src.works WHERE 1=1
		 ON CONFLICT (media_id) DO UPDATE SET
			title             = ` + mergeField("title", "'title'") + `,
			translated_title  = ` + mergeField("translated_title", "'translated_title'") + `,
			studio_id         = ` + mergeField("studio_id", "'studio_id','studio'") + `,
			publisher_id      = ` + mergeField("publisher_id", "'publisher_id','publisher'") + `,
			series_id         = ` + mergeField("series_id", "'series_id','series'") + `,
			release_date      = ` + mergeField("release_date", "'release_date'") + `,
			synopsis          = ` + mergeField("synopsis", "'synopsis'") + `,
			cover_asset       = CASE WHEN excluded.cover_asset='' THEN main.works.cover_asset ELSE ` + mergeField("cover_asset", "'cover_asset','cover'") + ` END,
			review_state      = ` + mergeField("review_state", "'review_state'") + `,
			domain_meta_json = ` + metaUpdate + `,
 metadata_revision = MAX(main.works.metadata_revision, excluded.metadata_revision),
			metadata_node     = CASE WHEN excluded.metadata_revision >= main.works.metadata_revision AND excluded.metadata_node != '' THEN excluded.metadata_node ELSE main.works.metadata_node END,
			updated_at        = MAX(main.works.updated_at, excluded.updated_at)`

	locksSQL := `INSERT OR IGNORE INTO main.field_locks (media_id, field_name, locked_by, locked_at, logical_rev, node_id, deleted)
		 SELECT media_id, field_name, locked_by, locked_at, ` +
		colOr("field_locks", "logical_rev", "1") + `, ` +
		colOr("field_locks", "node_id", "''") + `, ` +
		colOr("field_locks", "deleted", "0") + ` FROM src.field_locks`

	editionsSQL := `INSERT OR IGNORE INTO main.editions (edition_id, media_id, label, cut_kind, duration_ms, part_count, created_at, logical_rev, node_id, deleted, updated_at, unit_kind, unit_index)
		 SELECT edition_id, media_id, label, cut_kind, duration_ms, part_count, created_at, ` +
		colOr("editions", "logical_rev", "1") + `, ` +
		colOr("editions", "node_id", "''") + `, ` +
		colOr("editions", "deleted", "0") + `, ` +
		colOr("editions", "updated_at", "created_at") + `, ` + colOr("editions", "unit_kind", "'feature'") + `, ` + colOr("editions", "unit_index", "0") + ` FROM src.editions`

	syncFileExpr := `CASE WHEN file_role != 'offline_cache' THEN file_id ELSE '' END`
	if tableHasColumnTx(ctx, tx, "src", "media_files", "sync_file_id") {
		syncFileExpr = `CASE WHEN sync_file_id != '' THEN sync_file_id WHEN file_role != 'offline_cache' THEN file_id ELSE '' END`
	}
	contentRevExpr := `CASE WHEN available = 1 THEN 1 ELSE 0 END`
	if tableHasColumnTx(ctx, tx, "src", "media_files", "content_rev") {
		contentRevExpr = `content_rev`
	}
	filesSQL := `INSERT OR IGNORE INTO main.media_files (
			file_id, media_id, edition_id, library_id, root_path, rel_path,
			content_hash, size_bytes, mtime_ns, duration_ms, video_codec, audio_codec,
			container, width, height, origin_file_id, origin_node_id, derived_from_file_id,
			file_role, part_number, available, updated_at,
			sync_file_id, fast_hash, path_rev, path_node, content_rev, content_node,
			derived_from_sha256, derived_from_sync_file_id,unit_kind,unit_index
		 )
		 SELECT
			file_id, media_id, edition_id, library_id, ` + rootExpr + `, rel_path,
			content_hash, size_bytes, mtime_ns, duration_ms, video_codec, audio_codec,
			container, width, height, origin_file_id, origin_node_id, derived_from_file_id,
			file_role, part_number, available, updated_at, ` +
		syncFileExpr + `, ` +
		colOr("media_files", "fast_hash", "''") + `, ` +
		colOr("media_files", "path_rev", "0") + `, ` +
		colOr("media_files", "path_node", "''") + `, ` +
		contentRevExpr + `, ` +
		colOr("media_files", "content_node", "''") + `, ` +
		colOr("media_files", "derived_from_sha256", "''") + `, ` +
		colOr("media_files", "derived_from_sync_file_id", "''") + `, ` + colOr("media_files", "unit_kind", "'feature'") + `, ` + colOr("media_files", "unit_index", "0") + ` FROM src.media_files`

	reviewSQL := `INSERT OR IGNORE INTO main.review_items (review_id, media_id, library_id, kind, summary, candidates_json, status, logical_rev, node_id, conflict_key, created_at, resolved_at)
		 SELECT review_id, media_id, ` +
		colOr("review_items", "library_id", "''") + `, kind, summary, candidates_json, status, ` +
		colOr("review_items", "logical_rev", "1") + `, ` +
		colOr("review_items", "node_id", "''") + `, ` +
		colOr("review_items", "conflict_key", "''") + `, created_at, resolved_at FROM src.review_items`

	restoreStmts := []struct {
		sql  string
		args []any
	}{
		{libSQL, nil},
		{
			`INSERT OR IGNORE INTO main.library_roots (library_id, root_path, available)
			 SELECT library_id, ` + rootExpr + `, available FROM src.library_roots`,
			rootArgs,
		},
		{
			`INSERT INTO main.studios (studio_id, name, logo_asset)
			 SELECT studio_id, name, ` + func() string {
				if tableHasColumnTx(ctx, tx, "src", "studios", "logo_asset") {
					return `COALESCE(logo_asset, '')`
				}
				return `''`
			}() + ` FROM src.studios WHERE true
			 ON CONFLICT(studio_id) DO UPDATE SET
			   logo_asset = CASE WHEN main.studios.logo_asset = '' AND excluded.logo_asset != '' THEN excluded.logo_asset ELSE main.studios.logo_asset END`,
			nil,
		},
		{
			`INSERT OR IGNORE INTO main.series (series_id, name) SELECT series_id, name FROM src.series`,
			nil,
		},
		{perfSQL, nil},
		{
			`INSERT OR IGNORE INTO main.tags (tag_id, name) SELECT tag_id, name FROM src.tags`,
			nil,
		},
		{
			`INSERT OR IGNORE INTO main.entity_aliases (entity_kind, entity_id, alias) SELECT entity_kind, entity_id, alias FROM src.entity_aliases`,
			nil,
		},
		{worksSQL, nil},

		{editionsSQL, nil},
		{filesSQL, rootArgs},
		{
			`INSERT OR IGNORE INTO main.work_performers (media_id, performer_id) SELECT m.media_id,m.performer_id FROM src.work_performers m JOIN main.works w ON w.media_id=m.media_id
 WHERE (w.review_state!='reviewed' OR NOT EXISTS(SELECT 1 FROM main.work_performers old WHERE old.media_id=m.media_id))
 AND NOT EXISTS(SELECT 1 FROM main.field_locks l WHERE l.media_id=m.media_id AND l.deleted=0 AND lower(trim(l.field_name)) IN ('performer','performers'))`,
			nil,
		},
		{
			`INSERT OR IGNORE INTO main.work_tags (media_id, tag_id) SELECT m.media_id,m.tag_id FROM src.work_tags m JOIN main.works w ON w.media_id=m.media_id
 WHERE (w.review_state!='reviewed' OR NOT EXISTS(SELECT 1 FROM main.work_tags old WHERE old.media_id=m.media_id))
 AND NOT EXISTS(SELECT 1 FROM main.field_locks l WHERE l.media_id=m.media_id AND l.deleted=0 AND lower(trim(l.field_name)) IN ('tag','tags'))`,
			nil,
		},
		{
			`INSERT OR IGNORE INTO main.external_identities (source_type, source_instance, external_id, media_id, edition_id, confidence, evidence_json, import_revision, updated_at)
			 SELECT source_type, source_instance, external_id, media_id, edition_id, confidence, evidence_json, import_revision, updated_at FROM src.external_identities`,
			nil,
		},
		{locksSQL, nil},
		{reviewSQL, nil},
		{
			`INSERT OR IGNORE INTO main.fetch_provenance (batch_id, media_id, provider_id, prev_snapshot_json, applied_fields_json, created_at, undone_at)
			 SELECT batch_id, media_id, provider_id, prev_snapshot_json, applied_fields_json, created_at, undone_at FROM src.fetch_provenance`,
			nil,
		},
		{optPolSQL, nil},
	}
	if tableHasColumnTx(ctx, tx, "src", "work_field_revs", "field_name") {
		restoreStmts = append(restoreStmts, struct {
			sql  string
			args []any
		}{
			`INSERT OR IGNORE INTO main.work_field_revs (media_id, field_name, logical_rev, node_id, source, updated_at)
			 SELECT media_id, field_name, logical_rev, node_id, source, updated_at FROM src.work_field_revs`,
			nil,
		})
	}
	if tableHasColumnTx(ctx, tx, "src", "library_fetch_field_priorities", "field_name") {
		restoreStmts = append(restoreStmts, struct {
			sql  string
			args []any
		}{
			`INSERT OR IGNORE INTO main.library_fetch_field_priorities (library_id, field_name, providers_json, updated_at)
			 SELECT library_id, field_name, providers_json, updated_at FROM src.library_fetch_field_priorities`,
			nil,
		})
	}
	restoreStmts = append(restoreStmts,
		struct {
			sql  string
			args []any
		}{
			`DELETE FROM main.works_fts WHERE media_id IN (SELECT media_id FROM src.works)`,
			nil,
		},
		struct {
			sql  string
			args []any
		}{
			`INSERT INTO main.works_fts (media_id, code, title, translated_title, studio_name, series_name, performers_text, tags_text, synopsis)
			 SELECT
				w.media_id,
				w.code,
				w.title,
				w.translated_title,
				COALESCE((SELECT st.name FROM main.studios st WHERE st.studio_id = w.studio_id), ''),
				COALESCE((SELECT sr.name FROM main.series sr WHERE sr.series_id = w.series_id), ''),
				COALESCE((SELECT group_concat(p.name, ' ') FROM main.work_performers wp JOIN main.performers p ON p.performer_id = wp.performer_id WHERE wp.media_id = w.media_id), ''),
				COALESCE((SELECT group_concat(t.name, ' ') FROM main.work_tags wt JOIN main.tags t ON t.tag_id = wt.tag_id WHERE wt.media_id = w.media_id), ''),
				w.synopsis
			 FROM main.works w
			 WHERE w.media_id IN (SELECT media_id FROM src.works)`,
			nil,
		},
	)
	for _, st := range restoreStmts {
		if _, err := tx.ExecContext(ctx, st.sql, st.args...); err != nil {
			return LibraryMetadataImportReport{}, fmt.Errorf("storage: restore media query failed: %w", err)
		}
	}
	_ = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM src.works`).Scan(&rep.WorksRestored)
	_ = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM src.editions`).Scan(&rep.EditionsRestored)
	_ = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM src.media_files`).Scan(&rep.FilesRestored)

	if err := tx.Commit(); err != nil {
		return LibraryMetadataImportReport{}, err
	}
	if _, err := conn.ExecContext(ctx, `DETACH DATABASE src;`); err != nil {
		return LibraryMetadataImportReport{}, err
	}
	_ = conn.Close()

	// 2. Restore catalog.db entries under this node's LocalNode so restored works
	// appear in local global catalog & FTS5 search cleanly.
	catConn, err := s.catalogDB.Conn(ctx)
	if err != nil {
		return LibraryMetadataImportReport{}, err
	}
	defer catConn.Close()
	if _, err := catConn.ExecContext(ctx, `ATTACH DATABASE `+sqlQuotePath(srcCatalog)+` AS srccat;`); err != nil {
		return LibraryMetadataImportReport{}, fmt.Errorf("storage: attach backup catalog.db: %w", err)
	}
	defer func() { _, _ = catConn.ExecContext(context.Background(), `DETACH DATABASE srccat;`) }()

	catTx, err := catConn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return LibraryMetadataImportReport{}, err
	}
	catSGExpr := `''`
	if tableHasColumnTx(ctx, catTx, "srccat", "catalog_entries", "sync_group_id") {
		catSGExpr = `sync_group_id`
	}
	catRows, err := catTx.QueryContext(ctx, `
		SELECT media_id, library_id, `+catSGExpr+`, namespace, code, availability, metadata_revision
		FROM srccat.catalog_entries WHERE deleted = 0`)
	if err != nil {
		_ = catTx.Rollback()
		return LibraryMetadataImportReport{}, err
	}
	type catRec struct {
		mid   identity.MediaID
		lid   identity.LibraryID
		sg    string
		ns    string
		code  string
		avail int
		rev   int64
	}
	var cats []catRec
	for catRows.Next() {
		var r catRec
		var mid, lid string
		if catRows.Scan(&mid, &lid, &r.sg, &r.ns, &r.code, &r.avail, &r.rev) == nil {
			r.mid = identity.MediaID(mid)
			r.lid = identity.LibraryID(lid)
			cats = append(cats, r)
		}
	}
	_ = catRows.Close()
	_ = catTx.Rollback()
	_, _ = catConn.ExecContext(ctx, `DETACH DATABASE srccat;`)
	_ = catConn.Close()
	for _, r := range cats {
		if _, err := s.UpsertLocalCatalogEntryWithGroup(ctx, r.mid, r.lid, r.sg, r.ns, r.code, r.avail, r.rev); err != nil {
			return LibraryMetadataImportReport{}, err
		}
	}

	// 3. Copy cover/asset files without overwriting existing distinct files.
	if assetsDir != "" {
		if entries, err := os.ReadDir(assetsDir); err == nil {
			for _, e := range entries {
				if e.IsDir() || strings.HasPrefix(e.Name(), "peer-") {
					continue
				}
				srcFile := filepath.Join(assetsDir, e.Name())
				dstFile := filepath.Join(s.assetsDir, e.Name())
				if _, perr := safefs.PathWithinRoot(s.assetsDir, dstFile); perr != nil {
					continue
				}
				if _, err := safefs.StageCopyNoOverwrite(ctx, srcFile, dstFile, ""); err == nil {
					rep.AssetsRestored++
				} else if errors.Is(err, os.ErrExist) {
					rep.AssetsRestored++
				}
			}
		}
	}

	// 4. Optionally restore scoped userdata.db rows.
	if restoreUserdata {
		if _, err := os.Stat(srcUserdata); err == nil {
			udConn, err := s.userdataDB.Conn(ctx)
			if err != nil {
				return LibraryMetadataImportReport{}, err
			}
			defer udConn.Close()
			if _, err := udConn.ExecContext(ctx, `ATTACH DATABASE `+sqlQuotePath(srcUserdata)+` AS srcud;`); err != nil {
				return LibraryMetadataImportReport{}, fmt.Errorf("storage: attach backup userdata.db: %w", err)
			}
			defer func() { _, _ = udConn.ExecContext(context.Background(), `DETACH DATABASE srcud;`) }()

			udTx, err := udConn.BeginTx(ctx, nil)
			if err != nil {
				return LibraryMetadataImportReport{}, err
			}
			defer udTx.Rollback()
			whDelExpr := `0`
			if tableHasColumnTx(ctx, udTx, "srcud", "watch_history", "deleted") {
				whDelExpr = `deleted`
			}
			whRevExpr := `1`
			if tableHasColumnTx(ctx, udTx, "srcud", "watch_history", "logical_rev") {
				whRevExpr = `logical_rev`
			}
			whUpdExpr := `played_at`
			if tableHasColumnTx(ctx, udTx, "srcud", "watch_history", "updated_at") {
				whUpdExpr = `updated_at`
			}
			udStmts := []string{
				`INSERT INTO main.favorites (media_id, favored, rating, note, logical_rev, device_id, updated_at)
				 SELECT media_id, favored, rating, note, logical_rev, device_id, updated_at FROM srcud.favorites WHERE 1=1
				 ON CONFLICT (media_id) DO UPDATE SET
					favored     = excluded.favored,
					rating      = excluded.rating,
					note        = excluded.note,
					logical_rev = excluded.logical_rev,
					device_id   = excluded.device_id,
					updated_at  = excluded.updated_at
				 WHERE excluded.logical_rev > main.favorites.logical_rev
				    OR (excluded.logical_rev = main.favorites.logical_rev AND excluded.device_id > main.favorites.device_id)`,

				`INSERT INTO main.edition_progress (edition_id, media_id, position_ms, duration_ms, completed, play_count, rewatch_epoch, logical_rev, device_id, last_played_at)
				 SELECT edition_id, media_id, position_ms, duration_ms, completed, play_count, rewatch_epoch, logical_rev, device_id, last_played_at FROM srcud.edition_progress WHERE 1=1
				 ON CONFLICT (edition_id) DO UPDATE SET
					position_ms    = excluded.position_ms,
					duration_ms    = excluded.duration_ms,
					completed      = excluded.completed,
					play_count     = MAX(main.edition_progress.play_count, excluded.play_count),
					rewatch_epoch  = excluded.rewatch_epoch,
					logical_rev    = excluded.logical_rev,
					device_id      = excluded.device_id,
					last_played_at = excluded.last_played_at
				 WHERE excluded.rewatch_epoch > main.edition_progress.rewatch_epoch
				    OR (excluded.rewatch_epoch = main.edition_progress.rewatch_epoch
				        AND (excluded.logical_rev > main.edition_progress.logical_rev
				             OR (excluded.logical_rev = main.edition_progress.logical_rev AND excluded.device_id > main.edition_progress.device_id)))`,

				`INSERT INTO main.watch_history (event_id, media_id, edition_id, position_ms, played_at, device_id, deleted, logical_rev, updated_at)
				 SELECT event_id, media_id, edition_id, position_ms, played_at, device_id, ` + whDelExpr + `, ` + whRevExpr + `, ` + whUpdExpr + ` FROM srcud.watch_history WHERE 1=1
				 ON CONFLICT (event_id) DO UPDATE SET
					position_ms = excluded.position_ms,
					played_at   = MAX(main.watch_history.played_at, excluded.played_at),
					device_id   = excluded.device_id,
					deleted     = excluded.deleted,
					logical_rev = excluded.logical_rev,
					updated_at  = excluded.updated_at
				 WHERE excluded.logical_rev > main.watch_history.logical_rev
				    OR (excluded.logical_rev = main.watch_history.logical_rev AND excluded.device_id > main.watch_history.device_id)`,

				`INSERT OR IGNORE INTO main.custom_lists (list_id, name, created_at, updated_at, logical_rev, device_id, deleted)
				 SELECT list_id, name, created_at, updated_at, logical_rev, device_id, deleted FROM srcud.custom_lists`,

				`INSERT OR IGNORE INTO main.custom_list_items (list_id, media_id, added_at, logical_rev, device_id, deleted)
				 SELECT list_id, media_id, added_at, logical_rev, device_id, deleted FROM srcud.custom_list_items`,
			}
			for _, q := range udStmts {
				if _, err := udTx.ExecContext(ctx, q); err != nil {
					return LibraryMetadataImportReport{}, fmt.Errorf("storage: restore userdata query failed: %w", err)
				}
			}
			if err := udTx.Commit(); err != nil {
				return LibraryMetadataImportReport{}, err
			}
			if _, err := udConn.ExecContext(ctx, `DETACH DATABASE srcud;`); err != nil {
				return LibraryMetadataImportReport{}, err
			}
			_ = udConn.Close()
			rep.UserdataRestored = true
		}
	}
	return rep, nil
}

func tableHasColumnTx(ctx context.Context, tx *sql.Tx, schema, table, col string) bool {
	rows, err := tx.QueryContext(ctx, fmt.Sprintf("PRAGMA %s.table_info(%s);", schema, table))
	if err != nil {
		return false
	}
	defer rows.Close()
	for rows.Next() {
		var cid int
		var name, ctype string
		var notnull, pk int
		var dflt sql.NullString
		if rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk) == nil && strings.EqualFold(name, col) {
			return true
		}
	}
	return false
}
