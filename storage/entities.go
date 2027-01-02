package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
)

// Entity kinds managed in media.db.
const (
	EntityPerformer = "performer"
	EntityStudio    = "studio"
	EntitySeries    = "series"
	EntityTag       = "tag"
)

// EntitySummary is a compact (ID, Name) pair attached to a Work.
type EntitySummary struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	AvatarAsset string `json:"avatarAsset,omitempty"`
}

// EntityItem is one browsable entity row for the Explore page.
type EntityItem struct {
	Kind        string   `json:"kind"`
	ID          string   `json:"id"`
	Name        string   `json:"name"`
	AvatarAsset string   `json:"avatarAsset,omitempty"`
	Aliases     []string `json:"aliases"`
	WorkCount   int      `json:"workCount"`
}

// WorkRelations holds resolved entity names, optional studio logo asset, and
// tags linked to a Work.
type WorkRelations struct {
	StudioName      string          `json:"studioName"`
	StudioLogoAsset string          `json:"studioLogoAsset,omitempty"`
	SeriesName      string          `json:"seriesName"`
	Performers      []EntitySummary `json:"performers"`
	Tags            []EntitySummary `json:"tags"`
}

// WorkFilter configures full-text search and entity facet filtering across
// local works in media.db.
type WorkFilter struct {
	Query         string
	LibraryIDs    []identity.LibraryID
	StudioID      string
	PerformerID   string
	SeriesID      string
	TagID         string
	TagIDs        []string
	VideoCodec    string
	AvailableOnly bool
	HasFilesOnly  bool
	Page          int
	PageSize      int
}

// GetWorkRelations returns the resolved studio, series, performers, and tags
// attached to mediaID.
func (s *Store) GetWorkRelations(ctx context.Context, mediaID identity.MediaID) (WorkRelations, error) {
	var rel WorkRelations
	var studioID, seriesID string
	if err := s.mediaDB.QueryRowContext(ctx, `SELECT studio_id, series_id FROM works WHERE media_id = ?`, string(mediaID)).Scan(&studioID, &seriesID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return rel, nil
		}
		return rel, err
	}
	if studioID != "" {
		_ = s.mediaDB.QueryRowContext(ctx, `SELECT name, COALESCE(logo_asset, '') FROM studios WHERE studio_id = ?`, studioID).Scan(&rel.StudioName, &rel.StudioLogoAsset)
	}
	if seriesID != "" {
		_ = s.mediaDB.QueryRowContext(ctx, `SELECT name FROM series WHERE series_id = ?`, seriesID).Scan(&rel.SeriesName)
	}
	prows, err := s.mediaDB.QueryContext(ctx, `
		SELECT p.performer_id, p.name, COALESCE(p.avatar_asset, '')
		FROM work_performers wp
		JOIN performers p ON p.performer_id = wp.performer_id
		WHERE wp.media_id = ?
		ORDER BY p.name ASC`, string(mediaID))
	if err != nil {
		return rel, err
	}
	for prows.Next() {
		var es EntitySummary
		if err := prows.Scan(&es.ID, &es.Name, &es.AvatarAsset); err != nil {
			_ = prows.Close()
			return rel, err
		}
		rel.Performers = append(rel.Performers, es)
	}
	_ = prows.Close()

	trows, err := s.mediaDB.QueryContext(ctx, `
		SELECT t.tag_id, t.name
		FROM work_tags wt
		JOIN tags t ON t.tag_id = wt.tag_id
		WHERE wt.media_id = ?
		ORDER BY t.name ASC`, string(mediaID))
	if err != nil {
		return rel, err
	}
	for trows.Next() {
		var es EntitySummary
		if err := trows.Scan(&es.ID, &es.Name); err != nil {
			_ = trows.Close()
			return rel, err
		}
		rel.Tags = append(rel.Tags, es)
	}
	_ = trows.Close()
	return rel, nil
}

// SetPerformerAvatarByName attaches a local asset filename (inside assets/) to
// an existing performer matched case-insensitively by name or alias.
// Inputs: ctx, performer display name, basename assetName (no separators), and overwrite flag.
// Returns: true if a performer row was updated, or an error.
func (s *Store) SetPerformerAvatarByName(ctx context.Context, name, assetName string, overwrite bool) (bool, error) {
	name = strings.TrimSpace(name)
	assetName = strings.TrimSpace(assetName)
	if name == "" || assetName == "" || strings.ContainsAny(assetName, `/\`) || filepath.Base(assetName) != assetName {
		return false, nil
	}
	res, err := s.mediaDB.ExecContext(ctx, `
		UPDATE performers
		SET avatar_asset = ?, avatar_rev = avatar_rev + 1, avatar_node = ?
		WHERE (avatar_asset = '' OR ? = 1)
		  AND (LOWER(TRIM(name)) = LOWER(?)
		       OR performer_id IN (SELECT entity_id FROM entity_aliases WHERE entity_kind = 'performer' AND LOWER(TRIM(alias)) = LOWER(?)))`,
		assetName, string(s.localNode), boolInt(overwrite), name, name)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// GetStudioLogoAsset returns the existing logo_asset basename and existence flag
// for a studio matched case-insensitively by name or recorded alias.
func (s *Store) GetStudioLogoAsset(ctx context.Context, name string) (string, bool, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return "", false, nil
	}
	var asset string
	err := s.mediaDB.QueryRowContext(ctx, `
		SELECT COALESCE(logo_asset, '')
		FROM studios
		WHERE LOWER(TRIM(name)) = LOWER(?)
		   OR studio_id IN (SELECT entity_id FROM entity_aliases WHERE entity_kind = 'studio' AND LOWER(TRIM(alias)) = LOWER(?))
		LIMIT 1`, name, name).Scan(&asset)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return asset, true, nil
}

// SetStudioLogoByName attaches a local asset filename (inside assets/) to an
// existing studio matched case-insensitively by name or alias.
// Inputs: ctx, studio display name, basename assetName (no separators), and overwrite flag.
// Returns: true if a studio row was updated, or an error.
func (s *Store) SetStudioLogoByName(ctx context.Context, name, assetName string, overwrite bool) (bool, error) {
	name = strings.TrimSpace(name)
	assetName = strings.TrimSpace(assetName)
	if name == "" || assetName == "" || strings.ContainsAny(assetName, `/\`) || filepath.Base(assetName) != assetName {
		return false, nil
	}
	res, err := s.mediaDB.ExecContext(ctx, `
		UPDATE studios
		SET logo_asset = ?
		WHERE (logo_asset = '' OR ? = 1)
		  AND (LOWER(TRIM(name)) = LOWER(?)
		       OR studio_id IN (SELECT entity_id FROM entity_aliases WHERE entity_kind = 'studio' AND LOWER(TRIM(alias)) = LOWER(?)))`,
		assetName, boolInt(overwrite), name, name)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// ListEntities returns paginated entities of kind (performer, studio, series,
// tag) with work counts and recorded aliases.
func (s *Store) ListEntities(ctx context.Context, kind, query string, limit, offset int) ([]EntityItem, int, error) {
	if limit <= 0 || limit > 100 {
		limit = 48
	}
	if offset < 0 {
		offset = 0
	}
	var countSQL, listSQL string
	switch kind {
	case EntityPerformer:
		countSQL = `SELECT COUNT(DISTINCT p.performer_id) FROM performers p LEFT JOIN entity_aliases a ON a.entity_kind='performer' AND a.entity_id=p.performer_id WHERE (? = '' OR LOWER(p.name) LIKE ? OR LOWER(COALESCE(a.alias,'')) LIKE ?)`
		listSQL = `SELECT p.performer_id, p.name, COALESCE(p.avatar_asset, ''), COUNT(DISTINCT wp.media_id) AS cnt
			FROM performers p
			LEFT JOIN work_performers wp ON wp.performer_id = p.performer_id
			LEFT JOIN entity_aliases a ON a.entity_kind='performer' AND a.entity_id=p.performer_id
			WHERE (? = '' OR LOWER(p.name) LIKE ? OR LOWER(COALESCE(a.alias,'')) LIKE ?)
			GROUP BY p.performer_id, p.name, p.avatar_asset
			ORDER BY cnt DESC, p.name ASC
			LIMIT ? OFFSET ?`
	case EntityStudio:
		countSQL = `SELECT COUNT(DISTINCT st.studio_id) FROM studios st LEFT JOIN entity_aliases a ON a.entity_kind='studio' AND a.entity_id=st.studio_id WHERE (? = '' OR LOWER(st.name) LIKE ? OR LOWER(COALESCE(a.alias,'')) LIKE ?)`
		listSQL = `SELECT st.studio_id, st.name, COALESCE(st.logo_asset, ''), COUNT(DISTINCT w.media_id) AS cnt
			FROM studios st
			LEFT JOIN works w ON w.studio_id = st.studio_id
			LEFT JOIN entity_aliases a ON a.entity_kind='studio' AND a.entity_id=st.studio_id
			WHERE (? = '' OR LOWER(st.name) LIKE ? OR LOWER(COALESCE(a.alias,'')) LIKE ?)
			GROUP BY st.studio_id, st.name, st.logo_asset
			ORDER BY cnt DESC, st.name ASC
			LIMIT ? OFFSET ?`
	case EntitySeries:
		countSQL = `SELECT COUNT(DISTINCT se.series_id) FROM series se LEFT JOIN entity_aliases a ON a.entity_kind='series' AND a.entity_id=se.series_id WHERE (? = '' OR LOWER(se.name) LIKE ? OR LOWER(COALESCE(a.alias,'')) LIKE ?)`
		listSQL = `SELECT se.series_id, se.name, '', COUNT(DISTINCT w.media_id) AS cnt
			FROM series se
			LEFT JOIN works w ON w.series_id = se.series_id
			LEFT JOIN entity_aliases a ON a.entity_kind='series' AND a.entity_id=se.series_id
			WHERE (? = '' OR LOWER(se.name) LIKE ? OR LOWER(COALESCE(a.alias,'')) LIKE ?)
			GROUP BY se.series_id, se.name
			ORDER BY cnt DESC, se.name ASC
			LIMIT ? OFFSET ?`
	case EntityTag:
		countSQL = `SELECT COUNT(DISTINCT t.tag_id) FROM tags t LEFT JOIN entity_aliases a ON a.entity_kind='tag' AND a.entity_id=t.tag_id WHERE (? = '' OR LOWER(t.name) LIKE ? OR LOWER(COALESCE(a.alias,'')) LIKE ?)`
		listSQL = `SELECT t.tag_id, t.name, '', COUNT(DISTINCT wt.media_id) AS cnt
			FROM tags t
			LEFT JOIN work_tags wt ON wt.tag_id = t.tag_id
			LEFT JOIN entity_aliases a ON a.entity_kind='tag' AND a.entity_id=t.tag_id
			WHERE (? = '' OR LOWER(t.name) LIKE ? OR LOWER(COALESCE(a.alias,'')) LIKE ?)
			GROUP BY t.tag_id, t.name
			ORDER BY cnt DESC, t.name ASC
			LIMIT ? OFFSET ?`
	default:
		return nil, 0, fmt.Errorf("storage: unknown entity kind %q", kind)
	}

	q := strings.ToLower(strings.TrimSpace(query))
	like := "%" + q + "%"
	var total int
	if err := s.mediaDB.QueryRowContext(ctx, countSQL, q, like, like).Scan(&total); err != nil {
		return nil, 0, err
	}
	rows, err := s.mediaDB.QueryContext(ctx, listSQL, q, like, like, limit, offset)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	var items []EntityItem
	for rows.Next() {
		var it EntityItem
		it.Kind = kind
		if err := rows.Scan(&it.ID, &it.Name, &it.AvatarAsset, &it.WorkCount); err != nil {
			return nil, 0, err
		}
		items = append(items, it)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	for i := range items {
		arows, err := s.mediaDB.QueryContext(ctx, `SELECT alias FROM entity_aliases WHERE entity_kind = ? AND entity_id = ? ORDER BY alias ASC`, kind, items[i].ID)
		if err != nil {
			return nil, 0, err
		}
		for arows.Next() {
			var al string
			if err := arows.Scan(&al); err != nil {
				_ = arows.Close()
				return nil, 0, err
			}
			items[i].Aliases = append(items[i].Aliases, al)
		}
		_ = arows.Close()
	}
	return items, total, nil
}

// AddEntityAlias records an alternate name for an entity so future imports and
// NFO scans map the alias to the canonical entity automatically.
func (s *Store) AddEntityAlias(ctx context.Context, kind, entityID, alias string) error {
	alias = strings.TrimSpace(alias)
	if alias == "" {
		return nil
	}
	_, err := s.mediaDB.ExecContext(ctx, `INSERT OR IGNORE INTO entity_aliases (entity_kind, entity_id, alias) VALUES (?, ?, ?)`, kind, entityID, alias)
	return err
}

// AddEntityAliasByName resolves an existing entity of kind case-insensitively
// by name (falling back to existing aliases) and inserts alias idempotently.
// Returns: sql.ErrNoRows if no matching entity exists, or an error on invalid
// kind or database failure.
func (s *Store) AddEntityAliasByName(ctx context.Context, kind, name, alias string) error {
	name = strings.TrimSpace(name)
	alias = strings.TrimSpace(alias)
	if name == "" || alias == "" || strings.EqualFold(name, alias) {
		return nil
	}
	var table, col string
	switch kind {
	case EntityStudio:
		table, col = "studios", "studio_id"
	case EntitySeries:
		table, col = "series", "series_id"
	case EntityPerformer:
		table, col = "performers", "performer_id"
	case EntityTag:
		table, col = "tags", "tag_id"
	default:
		return fmt.Errorf("storage: unknown entity kind %q", kind)
	}
	var entityID string
	err := s.mediaDB.QueryRowContext(ctx, fmt.Sprintf(`SELECT %s FROM %s WHERE LOWER(TRIM(name)) = LOWER(?) LIMIT 1`, col, table), name).Scan(&entityID)
	if errors.Is(err, sql.ErrNoRows) {
		err = s.mediaDB.QueryRowContext(ctx, `SELECT entity_id FROM entity_aliases WHERE entity_kind = ? AND LOWER(TRIM(alias)) = LOWER(?) LIMIT 1`, kind, name).Scan(&entityID)
	}
	if err != nil {
		return err
	}
	return s.AddEntityAlias(ctx, kind, entityID, alias)
}

// MergeEntities safely merges sourceID into targetID for kind, re-pointing all
// work links, preserving source's name and aliases under targetID, and
// refreshing FTS entries for affected works.
func (s *Store) MergeEntities(ctx context.Context, kind, targetID, sourceID string) error {
	if targetID == "" || sourceID == "" || targetID == sourceID {
		return errors.New("storage: distinct targetID and sourceID are required")
	}
	tx, err := s.mediaDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var srcName string
	var affected []string
	switch kind {
	case EntityStudio:
		if err := tx.QueryRowContext(ctx, `SELECT name FROM studios WHERE studio_id = ?`, sourceID).Scan(&srcName); err != nil {
			return err
		}
		affected = queryIDsTx(ctx, tx, `SELECT media_id FROM works WHERE studio_id = ?`, sourceID)
		if _, err := tx.ExecContext(ctx, `UPDATE works SET studio_id = ? WHERE studio_id = ?`, targetID, sourceID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM studios WHERE studio_id = ?`, sourceID); err != nil {
			return err
		}
	case EntitySeries:
		if err := tx.QueryRowContext(ctx, `SELECT name FROM series WHERE series_id = ?`, sourceID).Scan(&srcName); err != nil {
			return err
		}
		affected = queryIDsTx(ctx, tx, `SELECT media_id FROM works WHERE series_id = ?`, sourceID)
		if _, err := tx.ExecContext(ctx, `UPDATE works SET series_id = ? WHERE series_id = ?`, targetID, sourceID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM series WHERE series_id = ?`, sourceID); err != nil {
			return err
		}
	case EntityPerformer:
		if err := tx.QueryRowContext(ctx, `SELECT name FROM performers WHERE performer_id = ?`, sourceID).Scan(&srcName); err != nil {
			return err
		}
		affected = queryIDsTx(ctx, tx, `SELECT media_id FROM work_performers WHERE performer_id = ?`, sourceID)
		if _, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO work_performers (media_id, performer_id) SELECT media_id, ? FROM work_performers WHERE performer_id = ?`, targetID, sourceID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM work_performers WHERE performer_id = ?`, sourceID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM performers WHERE performer_id = ?`, sourceID); err != nil {
			return err
		}
	case EntityTag:
		if err := tx.QueryRowContext(ctx, `SELECT name FROM tags WHERE tag_id = ?`, sourceID).Scan(&srcName); err != nil {
			return err
		}
		affected = queryIDsTx(ctx, tx, `SELECT media_id FROM work_tags WHERE tag_id = ?`, sourceID)
		if _, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO work_tags (media_id, tag_id) SELECT media_id, ? FROM work_tags WHERE tag_id = ?`, targetID, sourceID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM work_tags WHERE tag_id = ?`, sourceID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM tags WHERE tag_id = ?`, sourceID); err != nil {
			return err
		}
	default:
		return fmt.Errorf("storage: unknown entity kind %q", kind)
	}

	if srcName != "" {
		_, _ = tx.ExecContext(ctx, `INSERT OR IGNORE INTO entity_aliases (entity_kind, entity_id, alias) VALUES (?, ?, ?)`, kind, targetID, srcName)
	}
	_, _ = tx.ExecContext(ctx, `INSERT OR IGNORE INTO entity_aliases (entity_kind, entity_id, alias) SELECT entity_kind, ?, alias FROM entity_aliases WHERE entity_kind = ? AND entity_id = ?`, targetID, kind, sourceID)
	_, _ = tx.ExecContext(ctx, `DELETE FROM entity_aliases WHERE entity_kind = ? AND entity_id = ?`, kind, sourceID)

	for _, mid := range affected {
		if err := refreshWorkFTSTx(ctx, tx, mid); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// buildWorkFilterWhere constructs SQL WHERE clauses and bind arguments against
// `works w` in media.db for f, shared by QueryWorksFiltered and FilterMediaIDs.
func buildWorkFilterWhere(f WorkFilter) (where []string, args []any) {
	where = []string{"1=1"}
	var mfConds []string
	var mfArgs []any
	if len(f.LibraryIDs) > 0 {
		placeholders := make([]string, len(f.LibraryIDs))
		for i, lid := range f.LibraryIDs {
			placeholders[i] = "?"
			mfArgs = append(mfArgs, string(lid))
		}
		mfConds = append(mfConds, `mf.library_id IN (`+strings.Join(placeholders, ",")+`)`)
	}
	if vc := strings.ToLower(strings.TrimSpace(f.VideoCodec)); vc != "" {
		if vc == "av1" || vc == "av01" {
			mfConds = append(mfConds, `LOWER(mf.video_codec) IN ('av1', 'av01')`)
		} else {
			mfConds = append(mfConds, `LOWER(mf.video_codec) = ?`)
			mfArgs = append(mfArgs, vc)
		}
	}
	if f.AvailableOnly {
		mfConds = append(mfConds, `mf.available = 1`)
	}
	if f.HasFilesOnly {
		mfConds = append(mfConds, `mf.file_role != ?`)
		mfArgs = append(mfArgs, identity.FileRoleOfflineCache)
	}
	if len(mfConds) > 0 {
		where = append(where, `EXISTS (SELECT 1 FROM media_files mf WHERE mf.media_id = w.media_id AND `+strings.Join(mfConds, " AND ")+`)`)
		args = append(args, mfArgs...)
	}
	if f.StudioID != "" {
		where = append(where, `w.studio_id = ?`)
		args = append(args, f.StudioID)
	}
	if f.SeriesID != "" {
		where = append(where, `w.series_id = ?`)
		args = append(args, f.SeriesID)
	}
	if f.PerformerID != "" {
		where = append(where, `EXISTS (SELECT 1 FROM work_performers wp WHERE wp.media_id = w.media_id AND wp.performer_id = ?)`)
		args = append(args, f.PerformerID)
	}
	tagSeen := map[string]bool{}
	addTag := func(tid string) {
		tid = strings.TrimSpace(tid)
		if tid == "" || tagSeen[tid] {
			return
		}
		tagSeen[tid] = true
		where = append(where, `EXISTS (SELECT 1 FROM work_tags wt WHERE wt.media_id = w.media_id AND wt.tag_id = ?)`)
		args = append(args, tid)
	}
	addTag(f.TagID)
	for _, tid := range f.TagIDs {
		addTag(tid)
	}
	if q := strings.TrimSpace(f.Query); q != "" {
		like := "%" + strings.ToLower(q) + "%"
		where = append(where, `(LOWER(w.code) LIKE ? OR LOWER(w.title) LIKE ? OR LOWER(w.translated_title) LIKE ? OR w.media_id IN (SELECT media_id FROM works_fts WHERE works_fts MATCH ?))`)
		args = append(args, like, like, like, ftsQuote(q))
	}
	return where, args
}

// QueryWorksFiltered runs full-text and entity facet filtering against media.db
// and returns matching MediaIDs for the requested page plus total count.
func (s *Store) QueryWorksFiltered(ctx context.Context, f WorkFilter) ([]identity.MediaID, int, error) {
	page := f.Page
	if page < 1 {
		page = 1
	}
	size := f.PageSize
	if size <= 0 {
		size = 48
	}
	if size > 100 {
		size = 100
	}
	offset := (page - 1) * size

	where, args := buildWorkFilterWhere(f)
	whereClause := strings.Join(where, " AND ")
	var total int
	if err := s.mediaDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM works w WHERE `+whereClause, args...).Scan(&total); err != nil {
		return nil, 0, err
	}
	pageArgs := append(append([]any{}, args...), size, offset)
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT w.media_id FROM works w
		WHERE `+whereClause+`
		ORDER BY w.updated_at DESC, w.code ASC, w.media_id ASC
		LIMIT ? OFFSET ?`, pageArgs...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	var ids []identity.MediaID
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, 0, err
		}
		ids = append(ids, identity.MediaID(id))
	}
	return ids, total, rows.Err()
}

// FilterMediaIDs restricts ids to those existing in media.db and matching f's
// full-text, library, codec, availability, and entity facet filters.
// Inputs: ctx, candidate ids, and f (Page/PageSize are ignored).
// Returns: set of matching MediaIDs and any database error.
func (s *Store) FilterMediaIDs(ctx context.Context, ids []identity.MediaID, f WorkFilter) (map[identity.MediaID]bool, error) {
	out := map[identity.MediaID]bool{}
	if len(ids) == 0 {
		return out, nil
	}
	seen := make(map[identity.MediaID]bool, len(ids))
	uniq := make([]identity.MediaID, 0, len(ids))
	for _, id := range ids {
		if id == "" || seen[id] {
			continue
		}
		seen[id] = true
		uniq = append(uniq, id)
	}
	if len(uniq) == 0 {
		return out, nil
	}

	baseWhere, baseArgs := buildWorkFilterWhere(f)
	baseClause := strings.Join(baseWhere, " AND ")
	const chunkSize = 400
	for start := 0; start < len(uniq); start += chunkSize {
		end := min(start+chunkSize, len(uniq))
		chunk := uniq[start:end]
		placeholders := make([]string, len(chunk))
		qArgs := make([]any, 0, len(chunk)+len(baseArgs))
		for i, id := range chunk {
			placeholders[i] = "?"
			qArgs = append(qArgs, string(id))
		}
		qArgs = append(qArgs, baseArgs...)
		rows, err := s.mediaDB.QueryContext(ctx,
			`SELECT w.media_id FROM works w WHERE w.media_id IN (`+strings.Join(placeholders, ",")+`) AND `+baseClause,
			qArgs...,
		)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				_ = rows.Close()
				return nil, err
			}
			out[identity.MediaID(id)] = true
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		_ = rows.Close()
	}
	return out, nil
}

// FindFileByPath looks up an existing local MediaFile by its library, root, and
// normalized relative path for incremental scan checks.
func (s *Store) FindFileByPath(ctx context.Context, libraryID identity.LibraryID, rootPath, relPath string) (identity.MediaFile, bool, error) {
	f, err := s.scanMediaFile(s.mediaDB.QueryRowContext(ctx, `
		SELECT `+mediaFileCols+`
		FROM media_files
		WHERE library_id = ? AND root_path = ? AND rel_path = ?`,
		string(libraryID), filepath.Clean(rootPath), filepath.ToSlash(filepath.Clean(relPath)),
	).Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return identity.MediaFile{}, false, nil
	}
	if err != nil {
		return identity.MediaFile{}, false, err
	}
	return f, true, nil
}

// FindRelinkCandidate finds a previously indexed file in libraryID with the
// same content hash and size whose old path is no longer present on disk.
func (s *Store) FindRelinkCandidate(ctx context.Context, libraryID identity.LibraryID, contentHash string, sizeBytes int64) (identity.MediaFile, bool, error) {
	if contentHash == "" {
		return identity.MediaFile{}, false, nil
	}
	f, err := s.scanMediaFile(s.mediaDB.QueryRowContext(ctx, `
		SELECT `+mediaFileCols+`
		FROM media_files
		WHERE library_id = ? AND content_hash = ? AND size_bytes = ?
		ORDER BY available ASC, updated_at DESC
		LIMIT 1`,
		string(libraryID), contentHash, sizeBytes,
	).Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return identity.MediaFile{}, false, nil
	}
	if err != nil {
		return identity.MediaFile{}, false, err
	}
	return f, true, nil
}

// FindRelinkCandidates returns all previously indexed files in libraryID matching
// contentHash and sizeBytes (ordered unavailable first) so callers can check
// which old path actually disappeared on disk.
func (s *Store) FindRelinkCandidates(ctx context.Context, libraryID identity.LibraryID, contentHash string, sizeBytes int64) ([]identity.MediaFile, error) {
	if contentHash == "" {
		return nil, nil
	}
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT `+mediaFileCols+`
		FROM media_files
		WHERE library_id = ? AND content_hash = ? AND size_bytes = ?
		ORDER BY available ASC, updated_at DESC`,
		string(libraryID), contentHash, sizeBytes,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []identity.MediaFile
	for rows.Next() {
		f, err := s.scanMediaFile(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	return out, rows.Err()
}

// ListLibraryRootFiles returns all MediaFile records currently registered under
// (libraryID, rootPath).
func (s *Store) ListLibraryRootFiles(ctx context.Context, libraryID identity.LibraryID, rootPath string) ([]identity.MediaFile, error) {
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT `+mediaFileCols+`
		FROM media_files
		WHERE library_id = ? AND root_path = ?
		ORDER BY rel_path ASC`,
		string(libraryID), filepath.Clean(rootPath),
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []identity.MediaFile
	for rows.Next() {
		f, err := s.scanMediaFile(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	return out, rows.Err()
}

// ListLibraryMediaIDs returns all distinct MediaIDs that have at least one
// MediaFile in libraryID (or all works when libraryID is empty), ordered
// deterministically for complete pagination without a 100-item ceiling.
func (s *Store) ListLibraryMediaIDs(ctx context.Context, libraryID identity.LibraryID) ([]identity.MediaID, error) {
	var rows *sql.Rows
	var err error
	if libraryID == "" {
		rows, err = s.mediaDB.QueryContext(ctx, `SELECT media_id FROM works ORDER BY updated_at DESC, media_id ASC`)
	} else {
		rows, err = s.mediaDB.QueryContext(ctx, `SELECT DISTINCT media_id FROM media_files WHERE library_id = ? ORDER BY media_id ASC`, string(libraryID))
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []identity.MediaID
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, identity.MediaID(id))
	}
	return out, rows.Err()
}

// ListLibraryMissingMetadataMediaIDs returns up to limit distinct MediaIDs that
// have an available local MediaFile in libraryID (or any library when empty),
// carry a recognized non-local catalog code, are neither pending nor reviewed, and still
// lack at least one core metadata field (title, cover, release date, studio, or
// performers).
// Inputs: ctx, optional libraryID, and limit (defaults to 100, capped at 500).
// Returns: ordered slice of MediaIDs (oldest updated first) or a query error.
func (s *Store) ListLibraryMissingMetadataMediaIDs(ctx context.Context, libraryID identity.LibraryID, limit int) ([]identity.MediaID, error) {
	if limit <= 0 {
		limit = 100
	}
	if limit > 500 {
		limit = 500
	}
	const baseQuery = `
		SELECT DISTINCT w.media_id
		FROM works w
		JOIN media_files mf ON mf.media_id = w.media_id
		WHERE mf.available = 1
		  AND w.namespace != 'local'
		  AND TRIM(w.code) != ''
		  AND w.review_state NOT IN ('pending', 'reviewed')
		  AND (
			TRIM(w.title) = ''
			OR TRIM(w.cover_asset) = ''
			OR TRIM(w.release_date) = ''
			OR TRIM(w.studio_id) = ''
			OR NOT EXISTS (SELECT 1 FROM work_performers wp WHERE wp.media_id = w.media_id)
		  )`
	var (
		rows *sql.Rows
		err  error
	)
	if libraryID == "" {
		rows, err = s.mediaDB.QueryContext(ctx, baseQuery+` ORDER BY w.updated_at ASC, w.media_id ASC LIMIT ?`, limit)
	} else {
		rows, err = s.mediaDB.QueryContext(ctx, baseQuery+` AND mf.library_id = ? ORDER BY w.updated_at ASC, w.media_id ASC LIMIT ?`, string(libraryID), limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []identity.MediaID
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, identity.MediaID(id))
	}
	return out, rows.Err()
}

// SetMediaFileAvailable updates one file's availability and recalculates the
// work's local catalog availability without deleting the work.
func (s *Store) SetMediaFileAvailable(ctx context.Context, fileID identity.FileID, available bool) error {
	var mediaID, libID string
	if err := s.mediaDB.QueryRowContext(ctx, `SELECT media_id, library_id FROM media_files WHERE file_id = ?`, string(fileID)).Scan(&mediaID, &libID); err != nil {
		return err
	}
	if _, err := s.mediaDB.ExecContext(ctx, `UPDATE media_files SET available = ?, updated_at = ? WHERE file_id = ?`, boolInt(available), s.nowUnix(), string(fileID)); err != nil {
		return err
	}
	return s.SyncLocalCatalogAvailability(ctx, identity.MediaID(mediaID), identity.LibraryID(libID))
}

// SetLibraryRootOnlineFlag marks only library_roots.available = 1 when a
// previously offline root is mounted again, leaving individual file
// availability to be verified during the incremental walk.
func (s *Store) SetLibraryRootOnlineFlag(ctx context.Context, libraryID identity.LibraryID, rootPath string) error {
	_, err := s.mediaDB.ExecContext(ctx, `UPDATE library_roots SET available = 1 WHERE library_id = ? AND root_path = ?`, string(libraryID), filepath.Clean(rootPath))
	return err
}

// SetLibraryRootAvailable marks a root folder and all its files available or
// offline (for disconnected USB drives or NAS shares) while retaining all works
// and metadata in media.db and updating catalog.db availability.
func (s *Store) SetLibraryRootAvailable(ctx context.Context, libraryID identity.LibraryID, rootPath string, available bool) error {
	clean := filepath.Clean(rootPath)
	if _, err := s.mediaDB.ExecContext(ctx, `UPDATE library_roots SET available = ? WHERE library_id = ? AND root_path = ?`, boolInt(available), string(libraryID), clean); err != nil {
		return err
	}
	rows, err := s.mediaDB.QueryContext(ctx, `SELECT DISTINCT media_id FROM media_files WHERE library_id = ? AND root_path = ?`, string(libraryID), clean)
	if err != nil {
		return err
	}
	var affected []identity.MediaID
	for rows.Next() {
		var mid string
		if err := rows.Scan(&mid); err != nil {
			_ = rows.Close()
			return err
		}
		affected = append(affected, identity.MediaID(mid))
	}
	_ = rows.Close()

	if _, err := s.mediaDB.ExecContext(ctx, `UPDATE media_files SET available = ?, updated_at = ? WHERE library_id = ? AND root_path = ?`, boolInt(available), s.nowUnix(), string(libraryID), clean); err != nil {
		return err
	}
	for _, mid := range affected {
		if err := s.SyncLocalCatalogAvailability(ctx, mid, libraryID); err != nil {
			return err
		}
	}
	return nil
}

// SyncLocalCatalogAvailability recomputes catalog.db local availability for
// (mediaID, libraryID) based on whether any available local file exists.
func (s *Store) SyncLocalCatalogAvailability(ctx context.Context, mediaID identity.MediaID, libraryID identity.LibraryID) error {
	var availCount int
	if err := s.mediaDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM media_files WHERE media_id = ? AND library_id = ? AND available = 1`, string(mediaID), string(libraryID)).Scan(&availCount); err != nil {
		return err
	}
	w, err := s.GetWork(ctx, mediaID)
	if err != nil {
		return err
	}
	avail := AvailabilityUnavailable
	if availCount > 0 {
		avail = AvailabilityAvailable
	}
	_, err = s.UpsertLocalCatalogEntry(ctx, mediaID, libraryID, w.Namespace, w.Code, avail, w.MetadataRevision)
	return err
}

func resolveEntityTx(ctx context.Context, tx *sql.Tx, kind, name string) (string, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return "", nil
	}
	var table, col string
	switch kind {
	case EntityStudio:
		table, col = "studios", "studio_id"
	case EntitySeries:
		table, col = "series", "series_id"
	case EntityPerformer:
		table, col = "performers", "performer_id"
	case EntityTag:
		table, col = "tags", "tag_id"
	default:
		return "", fmt.Errorf("storage: unknown entity kind %q", kind)
	}

	var id string
	err := tx.QueryRowContext(ctx, fmt.Sprintf(`SELECT %s FROM %s WHERE LOWER(name) = LOWER(?) LIMIT 1`, col, table), name).Scan(&id)
	if err == nil {
		return id, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}
	err = tx.QueryRowContext(ctx, `SELECT entity_id FROM entity_aliases WHERE entity_kind = ? AND LOWER(alias) = LOWER(?) LIMIT 1`, kind, name).Scan(&id)
	if err == nil {
		return id, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}

	id = string(identity.NewFileID())
	if _, err := tx.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (%s, name) VALUES (?, ?)`, table, col), id, name); err != nil {
		return "", err
	}
	return id, nil
}

func refreshWorkFTSTx(ctx context.Context, tx *sql.Tx, mediaID string) error {
	var code, title, trans, studioID, seriesID, synopsis string
	if err := tx.QueryRowContext(ctx, `SELECT code, title, translated_title, studio_id, series_id, synopsis FROM works WHERE media_id = ?`, mediaID).Scan(
		&code, &title, &trans, &studioID, &seriesID, &synopsis,
	); err != nil {
		return err
	}
	var studioName, seriesName string
	if studioID != "" {
		_ = tx.QueryRowContext(ctx, `SELECT name FROM studios WHERE studio_id = ?`, studioID).Scan(&studioName)
	}
	if seriesID != "" {
		_ = tx.QueryRowContext(ctx, `SELECT name FROM series WHERE series_id = ?`, seriesID).Scan(&seriesName)
	}
	perfs := queryStringsTx(ctx, tx, `SELECT p.name FROM work_performers wp JOIN performers p ON p.performer_id = wp.performer_id WHERE wp.media_id = ?`, mediaID)
	tags := queryStringsTx(ctx, tx, `SELECT t.name FROM work_tags wt JOIN tags t ON t.tag_id = wt.tag_id WHERE wt.media_id = ?`, mediaID)

	if _, err := tx.ExecContext(ctx, `DELETE FROM works_fts WHERE media_id = ?`, mediaID); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `
		INSERT INTO works_fts (media_id, code, title, translated_title, studio_name, series_name, performers_text, tags_text, synopsis)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		mediaID, code, title, trans, studioName, seriesName, strings.Join(perfs, " "), strings.Join(tags, " "), synopsis,
	)
	return err
}

func queryIDsTx(ctx context.Context, tx *sql.Tx, q string, arg any) []string {
	return queryStringsTx(ctx, tx, q, arg)
}

func queryStringsTx(ctx context.Context, tx *sql.Tx, q string, arg any) []string {
	rows, err := tx.QueryContext(ctx, q, arg)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		if rows.Scan(&s) == nil {
			out = append(out, s)
		}
	}
	return out
}
