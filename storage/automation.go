package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"maps"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
)

// FetchProviderRecord persists configuration and health status for one
// host-configured metadata source category or adapter in media.db.
// Notes: credentials (API keys, cookies) are never stored here.
type FetchProviderRecord struct {
	ProviderID    string    `json:"providerId"`
	Category      string    `json:"category"`
	Name          string    `json:"name"`
	SourcesDesc   string    `json:"sourcesDesc"`
	Capabilities  []string  `json:"capabilities"`
	AccessMode    string    `json:"accessMode"`
	EndpointURL   string    `json:"endpointUrl,omitempty"`
	Enabled       bool      `json:"enabled"`
	Priority      int       `json:"priority"`
	HealthStatus  string    `json:"healthStatus"`
	LastLatencyMs int       `json:"lastLatencyMs"`
	LastError     string    `json:"lastError"`
	UpdatedAt     time.Time `json:"updatedAt"`
}

// FetchCacheEntry stores one TTL-bounded metadata lookup result in media.db.
type FetchCacheEntry struct {
	CacheKey        string
	MediaID         identity.MediaID
	ProviderID      string
	ProviderVersion string
	Status          string
	PayloadJSON     string
	FetchedAt       time.Time
	ExpiresAt       time.Time
}

// FetchProvenance records the pre-fetch snapshot and applied field names so
// automatic Fetch updates can be audited and undone.
type FetchProvenance struct {
	BatchID          string           `json:"batchId"`
	MediaID          identity.MediaID `json:"mediaId"`
	ProviderID       string           `json:"providerId"`
	PrevSnapshotJSON string           `json:"prevSnapshotJson"`
	AppliedFields    []string         `json:"appliedFields"`
	CreatedAt        time.Time        `json:"createdAt"`
	UndoneAt         time.Time        `json:"undoneAt,omitempty"`
}

// ReviewCandidate represents one source's proposed field values for a work in
// the Review queue.
type ReviewCandidate struct {
	Source     string            `json:"source"`
	Confidence float64           `json:"confidence"`
	Fields     map[string]string `json:"fields"`
}

// ReviewItem represents one conflict, ambiguous code, or edition mismatch
// waiting for explicit user confirmation.
type ReviewItem struct {
	ReviewID    string             `json:"reviewId"`
	MediaID     identity.MediaID   `json:"mediaId"`
	LibraryID   identity.LibraryID `json:"libraryId,omitempty"`
	WorkCode    string             `json:"workCode"`
	WorkTitle   string             `json:"workTitle"`
	Kind        string             `json:"kind"`
	Summary     string             `json:"summary"`
	Candidates  []ReviewCandidate  `json:"candidates"`
	Status      string             `json:"status"`
	LogicalRev  int64              `json:"logicalRev,omitempty"`
	NodeID      identity.NodeID    `json:"nodeId,omitempty"`
	ConflictKey string             `json:"conflictKey,omitempty"`
	CreatedAt   time.Time          `json:"createdAt"`
	ResolvedAt  time.Time          `json:"resolvedAt,omitempty"`
}

// CompanionMove records one sidecar file (NFO, poster, subtitle) moved alongside
// its parent media file so UndoBatch restores it cleanly.
type CompanionMove struct {
	SrcRel string `json:"srcRel"`
	DstRel string `json:"dstRel"`
	Kind   string `json:"kind"`
}

// OrganizeBatch is a recovery journal header for one batch of file moves.
type OrganizeBatch struct {
	BatchID       string    `json:"batchId"`
	LibraryID     string    `json:"libraryId"`
	LibraryName   string    `json:"libraryName"`
	Template      string    `json:"template"`
	Status        string    `json:"status"` // "planned", "running", "committed", "partial_failure", "failed", "undone", "undo_partial"
	MovedCount    int       `json:"movedCount"`
	ConflictCount int       `json:"conflictCount"`
	FailedCount   int       `json:"failedCount"`
	CreatedAt     time.Time `json:"createdAt"`
	UndoneAt      time.Time `json:"undoneAt,omitempty"`
}

// OrganizeOp is one file-level journal record inside an OrganizeBatch.
type OrganizeOp struct {
	OpID            string          `json:"opId"`
	BatchID         string          `json:"batchId"`
	FileID          identity.FileID `json:"fileId"`
	SrcRoot         string          `json:"srcRoot"`
	SrcRel          string          `json:"srcRel"`
	DstRoot         string          `json:"dstRoot"`
	DstRel          string          `json:"dstRel"`
	CrossVolume     bool            `json:"crossVolume"`
	Companions      []CompanionMove `json:"companions"`
	CompanionsMoved []CompanionMove `json:"companionsMoved,omitempty"`
	ContentHash     string          `json:"contentHash"`
	Status          string          `json:"status"`
	Stage           string          `json:"stage"` // "pending", "copied", "moved", "db_committed", "done", "failed", "undone", "skipped_conflict"
	Reason          string          `json:"reason"`
}

// TaskRecord tracks a Scan, Fetch, or Organize job in Task Center.
type TaskRecord struct {
	TaskID      string    `json:"taskId"`
	Kind        string    `json:"kind"`
	Title       string    `json:"title"`
	Detail      string    `json:"detail"`
	Status      string    `json:"status"`
	LibraryID   string    `json:"libraryId"`
	ProgressPct int       `json:"progressPct"`
	RedactedLog string    `json:"redactedLog"`
	CreatedAt   time.Time `json:"createdAt"`
	UpdatedAt   time.Time `json:"updatedAt"`
}

var (
	// Authorization values may contain a scheme, spaces and several comma-separated fields.
	reSensitiveHdr = regexp.MustCompile(`(?i)\b(set-cookie|cookie|proxy-authorization|authorization)[ \t]*[:=][^\r\n]+`)
	reSecretKV     = regexp.MustCompile(`(?i)(x-[a-z0-9_-]+-token|token|apikey|api_key|password|secret)\s*[:=]\s*[^\s,;]+`)
	reBearer       = regexp.MustCompile(`(?i)\bBearer\s+[^\s,;"']+`)
	reWinPath      = regexp.MustCompile(`[A-Za-z]:\\[^\s"']+`)
	reUNCPath      = regexp.MustCompile(`\\\\[^\s"']+`)
	reUnixSecret   = regexp.MustCompile(`/(Users|home|Volumes|mnt|media)/[^\s"']+`)
)

// RedactLog strips bearer tokens, cookies, API keys, and machine-specific user
// or mount paths from diagnostic log lines before persisting or displaying them.
func RedactLog(raw string) string {
	out := reSensitiveHdr.ReplaceAllString(raw, "$1=[redacted]")
	out = reSecretKV.ReplaceAllString(out, "$1=[redacted]")
	out = reBearer.ReplaceAllString(out, "Bearer [redacted]")
	out = reWinPath.ReplaceAllString(out, "[redacted-path]")
	out = reUNCPath.ReplaceAllString(out, "[redacted-path]")
	out = reUnixSecret.ReplaceAllString(out, "[redacted-path]")
	return out
}

// UpdateLibraryPolicy updates a library's organization mode, path template, and
// automatic Fetch toggle in media.db.
func (s *Store) UpdateLibraryPolicy(ctx context.Context, libraryID identity.LibraryID, mode, pathTemplate string, autoFetch bool) (Library, error) {
	if mode != ModeOrganize {
		mode = ModeIndexOnly
	}
	tpl := strings.TrimSpace(pathTemplate)
	if tpl == "" {
		tpl = "{Year}/{Studio}/{Code} - {Title}/{Code}.{Ext}"
	}
	now := s.nowUnix()
	res, err := s.mediaDB.ExecContext(ctx, `
		UPDATE libraries
		SET mode = ?,
		    organize_confirmed = CASE WHEN ? = 'organize' THEN organize_confirmed ELSE 0 END,
		    path_template = ?, auto_fetch = ?, updated_at = ?
		WHERE library_id = ?`,
		mode, mode, tpl, boolInt(autoFetch), now, string(libraryID),
	)
	if err != nil {
		return Library{}, err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return Library{}, sql.ErrNoRows
	}
	libs, err := s.ListLibraries(ctx)
	if err != nil {
		return Library{}, err
	}
	for _, l := range libs {
		if l.LibraryID == libraryID {
			return l, nil
		}
	}
	return Library{}, sql.ErrNoRows
}

// UpdateMediaFileLocation updates a MediaFile's root_path and normalized
// rel_path after an organized move or undo without changing its FileID or
// EditionID. Returns sql.ErrNoRows if fileID does not exist.
func (s *Store) UpdateMediaFileLocation(ctx context.Context, fileID identity.FileID, rootPath, relPath string) error {
	now := s.nowUnix()
	res, err := s.mediaDB.ExecContext(ctx, `
		UPDATE media_files SET root_path = ?, rel_path = ?, updated_at = ?
		WHERE file_id = ?`,
		filepath.Clean(rootPath), filepath.ToSlash(filepath.Clean(relPath)), now, string(fileID),
	)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return sql.ErrNoRows
	}
	return nil
}

// SeedFetchProviders inserts default host-configured provider rows if absent,
// leaving existing user toggles and priorities untouched.
func (s *Store) SeedFetchProviders(ctx context.Context, defaults []FetchProviderRecord) error {
	now := s.nowUnix()
	for _, p := range defaults {
		capsJSON, _ := json.Marshal(p.Capabilities)
		_, err := s.mediaDB.ExecContext(ctx, `
			INSERT OR IGNORE INTO fetch_providers
				(provider_id, category, name, sources_desc, capabilities_json, access_mode, endpoint_url, enabled, priority, health_status, last_latency_ms, last_error, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			p.ProviderID, p.Category, p.Name, p.SourcesDesc, string(capsJSON), p.AccessMode, p.EndpointURL,
			boolInt(p.Enabled), p.Priority, p.HealthStatus, p.LastLatencyMs, p.LastError, now,
		)
		if err != nil {
			return err
		}
	}
	return nil
}

// ListFetchProviders returns all configured metadata sources ordered by
// priority ascending.
func (s *Store) ListFetchProviders(ctx context.Context) ([]FetchProviderRecord, error) {
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT provider_id, category, name, sources_desc, capabilities_json, access_mode, COALESCE(endpoint_url, ''), enabled, priority, health_status, last_latency_ms, last_error, updated_at
		FROM fetch_providers
		ORDER BY priority ASC, provider_id ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []FetchProviderRecord
	for rows.Next() {
		var p FetchProviderRecord
		var capsJSON string
		var enabled int
		var upd int64
		if err := rows.Scan(&p.ProviderID, &p.Category, &p.Name, &p.SourcesDesc, &capsJSON,
			&p.AccessMode, &p.EndpointURL, &enabled, &p.Priority, &p.HealthStatus, &p.LastLatencyMs, &p.LastError, &upd); err != nil {
			return nil, err
		}
		_ = json.Unmarshal([]byte(capsJSON), &p.Capabilities)
		p.Enabled = enabled != 0
		p.UpdatedAt = time.Unix(upd, 0).UTC()
		out = append(out, p)
	}
	return out, rows.Err()
}

// UpdateFetchProvider updates a provider's enabled flag, priority, and health
// status in media.db.
func (s *Store) UpdateFetchProvider(ctx context.Context, providerID string, enabled bool, priority int, healthStatus string, latencyMs int, lastErr string) error {
	now := s.nowUnix()
	_, err := s.mediaDB.ExecContext(ctx, `
		UPDATE fetch_providers
		SET enabled = ?, priority = ?, health_status = ?, last_latency_ms = ?, last_error = ?, updated_at = ?
		WHERE provider_id = ?`,
		boolInt(enabled), priority, healthStatus, latencyMs, RedactLog(lastErr), now, providerID,
	)
	return err
}

// RecordFetchHealth publishes a probe or lookup outcome without restoring obsolete source settings.
// Ignore replies for endpoints or enablement states that changed while the request was running.
func (s *Store) RecordFetchHealth(ctx context.Context, observed FetchProviderRecord, status string, latencyMs int, lastErr string) error {
	_, err := s.mediaDB.ExecContext(ctx, `
		UPDATE fetch_providers SET health_status = ?, last_latency_ms = ?, last_error = ?, updated_at = ?
		WHERE provider_id = ? AND enabled = ? AND endpoint_url = ?`,
		status, latencyMs, RedactLog(lastErr), s.nowUnix(), observed.ProviderID, boolInt(observed.Enabled), observed.EndpointURL)
	return err
}

// UpsertFetchProvider inserts or updates a custom or built-in provider record.
func (s *Store) UpsertFetchProvider(ctx context.Context, p FetchProviderRecord) error {
	capsJSON, _ := json.Marshal(p.Capabilities)
	_, err := s.mediaDB.ExecContext(ctx, `
		INSERT INTO fetch_providers
			(provider_id, category, name, sources_desc, capabilities_json, access_mode, endpoint_url, enabled, priority, health_status, last_latency_ms, last_error, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (provider_id) DO UPDATE SET
			category          = excluded.category,
			name              = excluded.name,
			sources_desc      = excluded.sources_desc,
			capabilities_json = excluded.capabilities_json,
			access_mode       = excluded.access_mode,
			endpoint_url      = excluded.endpoint_url,
			enabled           = excluded.enabled,
			priority          = excluded.priority,
			health_status     = excluded.health_status,
			updated_at        = excluded.updated_at`,
		p.ProviderID, p.Category, p.Name, p.SourcesDesc, string(capsJSON), p.AccessMode,
		strings.TrimSpace(p.EndpointURL), boolInt(p.Enabled), p.Priority, p.HealthStatus,
		p.LastLatencyMs, RedactLog(p.LastError), s.nowUnix(),
	)
	return err
}

// DeleteFetchProvider removes a user-added custom provider row by ID.
func (s *Store) DeleteFetchProvider(ctx context.Context, providerID string) error {
	_, err := s.mediaDB.ExecContext(ctx, `DELETE FROM fetch_providers WHERE provider_id = ?`, providerID)
	return err
}

// SetFetchProviderEndpoint updates the base URL for a provider (such as custom JSON APIs).
func (s *Store) SetFetchProviderEndpoint(ctx context.Context, providerID, endpointURL string) error {
	_, err := s.mediaDB.ExecContext(ctx, `UPDATE fetch_providers SET endpoint_url = ?, updated_at = ? WHERE provider_id = ?`,
		strings.TrimSpace(endpointURL), s.nowUnix(), providerID)
	return err
}

// ListFetchFieldPriorities returns configured per-field provider preference order.
func (s *Store) ListFetchFieldPriorities(ctx context.Context) (map[string][]string, error) {
	rows, err := s.mediaDB.QueryContext(ctx, `SELECT field_name, providers_json FROM fetch_field_priorities`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string][]string{}
	for rows.Next() {
		var field, raw string
		if err := rows.Scan(&field, &raw); err != nil {
			return nil, err
		}
		var list []string
		if json.Unmarshal([]byte(raw), &list) == nil && len(list) > 0 {
			out[field] = list
		}
	}
	return out, rows.Err()
}

// SetFetchFieldPriority persists an ordered list of preferred provider IDs for fieldName.
func (s *Store) SetFetchFieldPriority(ctx context.Context, fieldName string, providers []string) error {
	fieldName = strings.TrimSpace(fieldName)
	if fieldName == "" {
		return errors.New("storage: empty field name")
	}
	if len(providers) == 0 {
		_, err := s.mediaDB.ExecContext(ctx, `DELETE FROM fetch_field_priorities WHERE field_name = ?`, fieldName)
		return err
	}
	raw, _ := json.Marshal(providers)
	_, err := s.mediaDB.ExecContext(ctx, `
		INSERT INTO fetch_field_priorities (field_name, providers_json, updated_at)
		VALUES (?, ?, ?)
		ON CONFLICT (field_name) DO UPDATE SET providers_json = excluded.providers_json, updated_at = excluded.updated_at`,
		fieldName, string(raw), s.nowUnix())
	return err
}

// PutFetchCache stores a TTL-bounded lookup result for one (mediaID, provider).
func (s *Store) PutFetchCache(ctx context.Context, e FetchCacheEntry, ttl time.Duration) error {
	now := s.nowUnix()
	exp := now + int64(ttl.Seconds())
	_, err := s.mediaDB.ExecContext(ctx, `
		INSERT INTO fetch_cache (cache_key, media_id, provider_id, provider_version, status, payload_json, fetched_at, expires_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (cache_key) DO UPDATE SET
			status       = excluded.status,
			payload_json = excluded.payload_json,
			fetched_at   = excluded.fetched_at,
			expires_at   = excluded.expires_at`,
		e.CacheKey, string(e.MediaID), e.ProviderID, e.ProviderVersion, e.Status, e.PayloadJSON, now, exp,
	)
	return err
}

// GetFetchCache returns an unexpired cache entry for cacheKey, if present.
func (s *Store) GetFetchCache(ctx context.Context, cacheKey string) (FetchCacheEntry, bool, error) {
	var e FetchCacheEntry
	var fetched, exp int64
	err := s.mediaDB.QueryRowContext(ctx, `
		SELECT cache_key, media_id, provider_id, provider_version, status, payload_json, fetched_at, expires_at
		FROM fetch_cache WHERE cache_key = ? AND expires_at > ?`, cacheKey, s.nowUnix()).Scan(
		&e.CacheKey, &e.MediaID, &e.ProviderID, &e.ProviderVersion, &e.Status, &e.PayloadJSON, &fetched, &exp,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return FetchCacheEntry{}, false, nil
	}
	if err != nil {
		return FetchCacheEntry{}, false, err
	}
	e.FetchedAt = time.Unix(fetched, 0).UTC()
	e.ExpiresAt = time.Unix(exp, 0).UTC()
	return e, true, nil
}

// RecordFetchProvenance stores a pre-update snapshot so automated Fetch changes
// can be undone.
func (s *Store) RecordFetchProvenance(ctx context.Context, p FetchProvenance) error {
	appliedJSON, _ := json.Marshal(p.AppliedFields)
	_, err := s.mediaDB.ExecContext(ctx, `
		INSERT OR REPLACE INTO fetch_provenance (batch_id, media_id, provider_id, prev_snapshot_json, applied_fields_json, created_at, undone_at)
		VALUES (?, ?, ?, ?, ?, ?, 0)`,
		p.BatchID, string(p.MediaID), p.ProviderID, p.PrevSnapshotJSON, string(appliedJSON), s.nowUnix(),
	)
	return err
}

// ListFetchProvenanceByBatch returns all provenance rows recorded for batchID.
func (s *Store) ListFetchProvenanceByBatch(ctx context.Context, batchID string) ([]FetchProvenance, error) {
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT batch_id, media_id, provider_id, prev_snapshot_json, applied_fields_json, created_at, undone_at
		FROM fetch_provenance WHERE batch_id = ?`, batchID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []FetchProvenance
	for rows.Next() {
		var p FetchProvenance
		var fieldsJSON string
		var created, undone int64
		if err := rows.Scan(&p.BatchID, &p.MediaID, &p.ProviderID, &p.PrevSnapshotJSON, &fieldsJSON, &created, &undone); err != nil {
			return nil, err
		}
		_ = json.Unmarshal([]byte(fieldsJSON), &p.AppliedFields)
		p.CreatedAt = time.Unix(created, 0).UTC()
		if undone > 0 {
			p.UndoneAt = time.Unix(undone, 0).UTC()
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// MarkFetchProvenanceUndone marks all provenance rows for batchID as undone.
func (s *Store) MarkFetchProvenanceUndone(ctx context.Context, batchID string) error {
	_, err := s.mediaDB.ExecContext(ctx, `UPDATE fetch_provenance SET undone_at = ? WHERE batch_id = ?`, s.nowUnix(), batchID)
	return err
}

// fetchProposals compares the alternatives independently of source order,
// confidence and the current value, which can change when other fields merge.
func fetchProposals(candidates []ReviewCandidate, field string) []string {
	var values []string
	for _, candidate := range candidates {
		v := strings.ToLower(strings.TrimSpace(candidate.Fields[field]))
		if candidate.Source == "Current" || v == "" {
			continue
		}
		if field == "performers" {
			names := strings.Split(v, ",")
			for i := range names {
				names[i] = strings.TrimSpace(names[i])
			}
			slices.Sort(names)
			v = strings.Join(names, ",")
		}
		values = append(values, v)
	}
	slices.Sort(values)
	return slices.Compact(values)
}

// QueueFetchReview inserts only new disagreements for a work, including when
// older records contain a full snapshot. The immediate transaction serializes
// concurrent fetches and review decisions. Returns true only for a new item.
func (s *Store) QueueFetchReview(ctx context.Context, mid identity.MediaID, lib identity.LibraryID, fields []string, candidates []ReviewCandidate) (bool, error) {
	tx, err := s.mediaDB.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, `SELECT candidates_json FROM review_items WHERE media_id = ? AND kind = 'fetch_conflict'`, mid)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	remaining := slices.Clone(fields)
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return false, err
		}
		var old []ReviewCandidate
		if json.Unmarshal([]byte(raw), &old) != nil {
			continue
		}
		remaining = slices.DeleteFunc(remaining, func(field string) bool {
			return slices.Equal(fetchProposals(old, field), fetchProposals(candidates, field))
		})
		if len(remaining) == 0 {
			return false, nil
		}
	}
	if err := rows.Err(); err != nil {
		return false, err
	}
	var proposals []ReviewCandidate
	for _, c := range candidates {
		c.Fields = maps.Clone(c.Fields)
		maps.DeleteFunc(c.Fields, func(k, _ string) bool { return !slices.Contains(remaining, k) })
		if c.Source == "Current" || len(c.Fields) > 0 {
			proposals = append(proposals, c)
		}
	}
	raw, err := json.Marshal(proposals)
	if err != nil {
		return false, err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO review_items (review_id, media_id, library_id, kind, summary, candidates_json, status, node_id, created_at)
		VALUES (?, ?, ?, 'fetch_conflict', ?, ?, 'pending', ?, ?)`, identity.NewFileID(), mid, lib, "Providers disagree on "+strings.Join(remaining, ", "), string(raw), s.localNode, s.nowUnix())
	if err != nil {
		return false, err
	}
	// Keep review protection for populated fields even if an empty field needs attention.
	if _, err := tx.ExecContext(ctx, `UPDATE works SET review_state = 'pending' WHERE media_id = ? AND review_state != 'reviewed'`, mid); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

// UpsertReviewItem creates or updates a pending review item for mediaID and
// flags the work's review_state as pending.
func (s *Store) UpsertReviewItem(ctx context.Context, item ReviewItem) (ReviewItem, error) {
	if item.ReviewID == "" {
		item.ReviewID = string(identity.NewFileID())
	}
	if item.Status == "" {
		item.Status = "pending"
	}
	if item.LogicalRev <= 0 {
		item.LogicalRev = 1
	}
	if item.NodeID == "" {
		item.NodeID = s.localNode
	}
	candJSON, _ := json.Marshal(item.Candidates)
	now := s.nowUnix()
	var resolvedAt int64
	if !item.ResolvedAt.IsZero() {
		resolvedAt = item.ResolvedAt.UTC().Unix()
	}
	_, err := s.mediaDB.ExecContext(ctx, `
		INSERT INTO review_items (review_id, media_id, library_id, kind, summary, candidates_json, status, logical_rev, node_id, conflict_key, created_at, resolved_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (review_id) DO UPDATE SET
			library_id      = CASE WHEN excluded.library_id != '' THEN excluded.library_id ELSE review_items.library_id END,
			kind            = excluded.kind,
			summary         = excluded.summary,
			candidates_json = excluded.candidates_json,
			status          = excluded.status,
			logical_rev     = excluded.logical_rev,
			node_id         = excluded.node_id,
			conflict_key    = CASE WHEN excluded.conflict_key != '' THEN excluded.conflict_key ELSE review_items.conflict_key END,
			resolved_at     = CASE WHEN excluded.resolved_at > 0 THEN excluded.resolved_at ELSE review_items.resolved_at END`,
		item.ReviewID, string(item.MediaID), string(item.LibraryID), item.Kind, item.Summary, string(candJSON),
		item.Status, item.LogicalRev, string(item.NodeID), item.ConflictKey, now, resolvedAt,
	)
	if err != nil {
		return ReviewItem{}, err
	}
	if item.Status == "pending" {
		_, _ = s.mediaDB.ExecContext(ctx, `UPDATE works SET review_state = 'pending' WHERE media_id = ?`, string(item.MediaID))
	}
	item.CreatedAt = time.Unix(now, 0).UTC()
	return item, nil
}

// UpsertReviewItemByConflictKey creates or updates a review item deduplicated
// by (library_id, conflict_key) so repeated sync path or collision detections
// do not spam duplicate queue rows.
func (s *Store) UpsertReviewItemByConflictKey(ctx context.Context, item ReviewItem) (ReviewItem, error) {
	if item.ConflictKey != "" && item.ReviewID == "" {
		var existingID string
		var curRev int64
		err := s.mediaDB.QueryRowContext(ctx, `
			SELECT review_id, logical_rev FROM review_items
			WHERE library_id = ? AND conflict_key = ?
			ORDER BY created_at DESC LIMIT 1`,
			string(item.LibraryID), item.ConflictKey).Scan(&existingID, &curRev)
		if err == nil && existingID != "" {
			item.ReviewID = existingID
			if item.LogicalRev <= curRev {
				item.LogicalRev = curRev + 1
			}
		} else if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return ReviewItem{}, err
		}
	}
	return s.UpsertReviewItem(ctx, item)
}

// ListReviewItems returns review items filtered by status ("pending",
// "resolved", "dismissed", or "" for all), joined with work code and title.
func (s *Store) ListReviewItems(ctx context.Context, status string, limit int) ([]ReviewItem, error) {
	return s.ListReviewItemsByLibrary(ctx, "", status, limit)
}

// ListReviewItemsByLibrary returns review items filtered by optional libraryID
// and status ("pending", "resolved", "dismissed", or "" for all), joined with
// work code and title.
// Notes: Legacy rows with empty library_id match when their media_id has at
// least one media_file in libraryID.
func (s *Store) ListReviewItemsByLibrary(ctx context.Context, libraryID identity.LibraryID, status string, limit int) ([]ReviewItem, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	where := []string{"1=1"}
	var args []any
	if status != "" {
		where = append(where, `r.status = ?`)
		args = append(args, status)
	}
	if libraryID != "" {
		where = append(where, `(r.library_id = ? OR (r.library_id = '' AND EXISTS (SELECT 1 FROM media_files mf WHERE mf.media_id = r.media_id AND mf.library_id = ?)))`)
		args = append(args, string(libraryID), string(libraryID))
	}
	args = append(args, limit)
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT r.review_id, r.media_id, r.library_id, COALESCE(w.code,''), COALESCE(w.title,''), r.kind, r.summary, r.candidates_json, r.status, r.logical_rev, r.node_id, r.conflict_key, r.created_at, r.resolved_at
		FROM review_items r LEFT JOIN works w ON w.media_id = r.media_id
		WHERE `+strings.Join(where, " AND ")+`
		ORDER BY r.created_at DESC LIMIT ?`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ReviewItem
	for rows.Next() {
		var it ReviewItem
		var candJSON string
		var created, resolved int64
		if err := rows.Scan(&it.ReviewID, &it.MediaID, &it.LibraryID, &it.WorkCode, &it.WorkTitle, &it.Kind, &it.Summary, &candJSON, &it.Status, &it.LogicalRev, &it.NodeID, &it.ConflictKey, &created, &resolved); err != nil {
			return nil, err
		}
		_ = json.Unmarshal([]byte(candJSON), &it.Candidates)
		it.CreatedAt = time.Unix(created, 0).UTC()
		if resolved > 0 {
			it.ResolvedAt = time.Unix(resolved, 0).UTC()
		}
		out = append(out, it)
	}
	return out, rows.Err()
}

// GetReviewItem loads a single review item by reviewID (joined with work code/title).
func (s *Store) GetReviewItem(ctx context.Context, reviewID string) (ReviewItem, error) {
	var it ReviewItem
	var candJSON string
	var created, resolved int64
	err := s.mediaDB.QueryRowContext(ctx, `
		SELECT r.review_id, r.media_id, r.library_id, COALESCE(w.code,''), COALESCE(w.title,''), r.kind, r.summary, r.candidates_json, r.status, r.logical_rev, r.node_id, r.conflict_key, r.created_at, r.resolved_at
		FROM review_items r LEFT JOIN works w ON w.media_id = r.media_id
		WHERE r.review_id = ?`, strings.TrimSpace(reviewID)).Scan(
		&it.ReviewID, &it.MediaID, &it.LibraryID, &it.WorkCode, &it.WorkTitle, &it.Kind, &it.Summary, &candJSON, &it.Status, &it.LogicalRev, &it.NodeID, &it.ConflictKey, &created, &resolved,
	)
	if err != nil {
		return ReviewItem{}, err
	}
	_ = json.Unmarshal([]byte(candJSON), &it.Candidates)
	it.CreatedAt = time.Unix(created, 0).UTC()
	if resolved > 0 {
		it.ResolvedAt = time.Unix(resolved, 0).UTC()
	}
	return it, nil
}

// ResolveReviewItem applies one decision to identical pending Fetch copies from
// older runs and marks the work reviewed when no other pending items remain.
func (s *Store) ResolveReviewItem(ctx context.Context, reviewID, status string) (identity.MediaID, error) {
	if status != "dismissed" {
		status = "resolved"
	}
	tx, err := s.mediaDB.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	var mid, kind, raw string
	if err := tx.QueryRowContext(ctx, `SELECT media_id, kind, candidates_json FROM review_items WHERE review_id = ?`, reviewID).Scan(&mid, &kind, &raw); err != nil {
		return "", err
	}
	now := s.nowUnix()
	if _, err := tx.ExecContext(ctx, `
		UPDATE review_items
		SET status = ?, resolved_at = ?, logical_rev = logical_rev + 1, node_id = ?
		WHERE review_id = ? OR (kind = 'fetch_conflict' AND kind = ? AND media_id = ? AND status = 'pending' AND candidates_json = ? AND json_array_length(CASE WHEN json_valid(candidates_json) THEN candidates_json END) > 1)`, status, now, string(s.localNode), reviewID, kind, mid, raw); err != nil {
		return "", err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE works SET review_state = 'reviewed' WHERE media_id = ?
		AND NOT EXISTS (SELECT 1 FROM review_items WHERE media_id = ? AND status = 'pending')`, mid, mid); err != nil {
		return "", err
	}
	return identity.MediaID(mid), tx.Commit()
}

// CreateOrganizeBatch writes the organize recovery journal header and all
// planned operations before any file bytes are moved.
func (s *Store) CreateOrganizeBatch(ctx context.Context, b OrganizeBatch, ops []OrganizeOp) (OrganizeBatch, error) {
	if b.BatchID == "" {
		b.BatchID = string(identity.NewFileID())
	}
	now := s.nowUnix()
	tx, err := s.mediaDB.BeginTx(ctx, nil)
	if err != nil {
		return OrganizeBatch{}, err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO organize_batches (batch_id, library_id, library_name, template, status, moved_count, conflict_count, failed_count, created_at, undone_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0)`,
		b.BatchID, b.LibraryID, b.LibraryName, b.Template, b.Status, b.MovedCount, b.ConflictCount, b.FailedCount, now,
	); err != nil {
		return OrganizeBatch{}, err
	}
	for _, op := range ops {
		if op.OpID == "" {
			op.OpID = string(identity.NewFileID())
		}
		if op.Stage == "" {
			op.Stage = op.Status
			if op.Stage == "" {
				op.Stage = "pending"
			}
		}
		compJSON, _ := json.Marshal(op.Companions)
		movedJSON, _ := json.Marshal(op.CompanionsMoved)
		if len(op.CompanionsMoved) == 0 {
			movedJSON = []byte("[]")
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO organize_ops (op_id, batch_id, file_id, src_root, src_rel, dst_root, dst_rel, cross_volume, companions_json, companions_moved_json, content_hash, status, stage, reason)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			op.OpID, b.BatchID, string(op.FileID), filepath.Clean(op.SrcRoot), filepath.ToSlash(op.SrcRel),
			filepath.Clean(op.DstRoot), filepath.ToSlash(op.DstRel), boolInt(op.CrossVolume),
			string(compJSON), string(movedJSON), op.ContentHash, op.Status, op.Stage, op.Reason,
		); err != nil {
			return OrganizeBatch{}, err
		}
	}
	if err := tx.Commit(); err != nil {
		return OrganizeBatch{}, err
	}
	b.CreatedAt = time.Unix(now, 0).UTC()
	return b, nil
}

// UpdateOrganizeOpStatus updates one journal operation's status ("done",
// "undone", "skipped_conflict", "failed").
func (s *Store) UpdateOrganizeOpStatus(ctx context.Context, opID, status, reason string) error {
	_, err := s.mediaDB.ExecContext(ctx, `UPDATE organize_ops SET status = ?, reason = ? WHERE op_id = ?`, status, reason, opID)
	return err
}

// UpdateOrganizeOpProgress updates one journal operation's status, durable
// stage, reason, and the exact list of companion files already moved.
func (s *Store) UpdateOrganizeOpProgress(ctx context.Context, opID, status, stage, reason string, companionsMoved []CompanionMove) error {
	movedJSON, _ := json.Marshal(companionsMoved)
	if len(companionsMoved) == 0 {
		movedJSON = []byte("[]")
	}
	_, err := s.mediaDB.ExecContext(ctx, `
		UPDATE organize_ops SET status = ?, stage = ?, reason = ?, companions_moved_json = ?
		WHERE op_id = ?`,
		status, stage, reason, string(movedJSON), opID,
	)
	return err
}

// UpdateOrganizeBatchStatus updates batch status, counts, and optional undone_at.
func (s *Store) UpdateOrganizeBatchStatus(ctx context.Context, batchID, status string, movedCount, conflictCount int) error {
	return s.UpdateOrganizeBatchCounts(ctx, batchID, status, movedCount, conflictCount, 0)
}

// UpdateOrganizeBatchCounts updates batch status, moved/conflict/failed counts,
// and undone_at when status is "undone".
func (s *Store) UpdateOrganizeBatchCounts(ctx context.Context, batchID, status string, movedCount, conflictCount, failedCount int) error {
	undone := int64(0)
	if status == "undone" {
		undone = s.nowUnix()
	}
	_, err := s.mediaDB.ExecContext(ctx, `
		UPDATE organize_batches SET status = ?, moved_count = ?, conflict_count = ?, failed_count = ?, undone_at = CASE WHEN ? > 0 THEN ? ELSE undone_at END
		WHERE batch_id = ?`,
		status, movedCount, conflictCount, failedCount, undone, undone, batchID,
	)
	return err
}

// ListOrganizeBatches returns recent organize batches ordered newest first.
func (s *Store) ListOrganizeBatches(ctx context.Context, libraryID string, limit int) ([]OrganizeBatch, error) {
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	var rows *sql.Rows
	var err error
	if libraryID == "" {
		rows, err = s.mediaDB.QueryContext(ctx, `
			SELECT batch_id, library_id, library_name, template, status, moved_count, conflict_count, failed_count, created_at, undone_at
			FROM organize_batches ORDER BY created_at DESC LIMIT ?`, limit)
	} else {
		rows, err = s.mediaDB.QueryContext(ctx, `
			SELECT batch_id, library_id, library_name, template, status, moved_count, conflict_count, failed_count, created_at, undone_at
			FROM organize_batches WHERE library_id = ? ORDER BY created_at DESC LIMIT ?`, libraryID, limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []OrganizeBatch
	for rows.Next() {
		var b OrganizeBatch
		var created, undone int64
		if err := rows.Scan(&b.BatchID, &b.LibraryID, &b.LibraryName, &b.Template, &b.Status, &b.MovedCount, &b.ConflictCount, &b.FailedCount, &created, &undone); err != nil {
			return nil, err
		}
		b.CreatedAt = time.Unix(created, 0).UTC()
		if undone > 0 {
			b.UndoneAt = time.Unix(undone, 0).UTC()
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

// ListOrganizeOps returns all journal operations belonging to batchID.
func (s *Store) ListOrganizeOps(ctx context.Context, batchID string) ([]OrganizeOp, error) {
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT op_id, batch_id, file_id, src_root, src_rel, dst_root, dst_rel, cross_volume, companions_json, companions_moved_json, content_hash, status, stage, reason
		FROM organize_ops WHERE batch_id = ? ORDER BY rowid ASC`, batchID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []OrganizeOp
	for rows.Next() {
		var op OrganizeOp
		var cross int
		var compJSON, movedJSON string
		if err := rows.Scan(&op.OpID, &op.BatchID, &op.FileID, &op.SrcRoot, &op.SrcRel, &op.DstRoot, &op.DstRel,
			&cross, &compJSON, &movedJSON, &op.ContentHash, &op.Status, &op.Stage, &op.Reason); err != nil {
			return nil, err
		}
		op.CrossVolume = cross != 0
		_ = json.Unmarshal([]byte(compJSON), &op.Companions)
		_ = json.Unmarshal([]byte(movedJSON), &op.CompanionsMoved)
		out = append(out, op)
	}
	return out, rows.Err()
}

// ListIncompleteOrganizeOps returns operations left in an intermediate journal
// stage ("copied", "moved", "db_committed") after an unexpected interruption.
func (s *Store) ListIncompleteOrganizeOps(ctx context.Context) ([]OrganizeOp, error) {
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT op_id, batch_id, file_id, src_root, src_rel, dst_root, dst_rel, cross_volume, companions_json, companions_moved_json, content_hash, status, stage, reason
		FROM organize_ops WHERE stage IN ('copied', 'moved', 'db_committed') AND status != 'undone' ORDER BY rowid ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []OrganizeOp
	for rows.Next() {
		var op OrganizeOp
		var cross int
		var compJSON, movedJSON string
		if err := rows.Scan(&op.OpID, &op.BatchID, &op.FileID, &op.SrcRoot, &op.SrcRel, &op.DstRoot, &op.DstRel,
			&cross, &compJSON, &movedJSON, &op.ContentHash, &op.Status, &op.Stage, &op.Reason); err != nil {
			return nil, err
		}
		op.CrossVolume = cross != 0
		_ = json.Unmarshal([]byte(compJSON), &op.Companions)
		_ = json.Unmarshal([]byte(movedJSON), &op.CompanionsMoved)
		out = append(out, op)
	}
	return out, rows.Err()
}

// CreateTask inserts a new Task Center record with redacted log lines.
func (s *Store) CreateTask(ctx context.Context, t TaskRecord) (TaskRecord, error) {
	if t.TaskID == "" {
		t.TaskID = string(identity.NewFileID())
	}
	if t.Status == "" {
		t.Status = "running"
	}
	now := s.nowUnix()
	t.RedactedLog = RedactLog(t.RedactedLog)
	_, err := s.mediaDB.ExecContext(ctx, `
		INSERT INTO tasks (task_id, kind, title, detail, status, library_id, progress_pct, redacted_log, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		t.TaskID, t.Kind, t.Title, t.Detail, t.Status, t.LibraryID, t.ProgressPct, t.RedactedLog, now, now,
	)
	if err != nil {
		return TaskRecord{}, err
	}
	t.CreatedAt = time.Unix(now, 0).UTC()
	t.UpdatedAt = t.CreatedAt
	return t, nil
}

// UpdateTask updates a task's status, progress percentage, detail, and redacted log.
// Notes: Passing a negative progressPct preserves the task's existing progress_pct.
func (s *Store) UpdateTask(ctx context.Context, taskID, status, detail string, progressPct int, logAppend string) error {
	now := s.nowUnix()
	if logAppend != "" {
		redacted := RedactLog(logAppend)
		_, err := s.mediaDB.ExecContext(ctx, `
			UPDATE tasks
			SET status = ?, detail = ?,
			    progress_pct = CASE WHEN ? >= 0 THEN ? ELSE progress_pct END,
			    redacted_log = CASE WHEN redacted_log = '' THEN ? ELSE redacted_log || char(10) || ? END,
			    updated_at = ?
			WHERE task_id = ?`,
			status, detail, progressPct, progressPct, redacted, redacted, now, taskID,
		)
		return err
	}
	_, err := s.mediaDB.ExecContext(ctx, `
		UPDATE tasks
		SET status = ?, detail = ?,
		    progress_pct = CASE WHEN ? >= 0 THEN ? ELSE progress_pct END,
		    updated_at = ?
		WHERE task_id = ?`,
		status, detail, progressPct, progressPct, now, taskID,
	)
	return err
}

// CleanupStaleRunningTasks transitions any tasks left in 'running' or 'paused'
// state (typically after an unexpected crash or restart) to 'failed' while
// preserving their last recorded progress percentage. Interactive fetches need a new request.
// Returns: the number of tasks updated, or an error.
func (s *Store) CleanupStaleRunningTasks(ctx context.Context, detail string) (int64, error) {
	if strings.TrimSpace(detail) == "" {
		detail = "interrupted"
	}
	res, err := s.mediaDB.ExecContext(ctx, `
		UPDATE tasks
		SET status = 'failed', detail = CASE WHEN kind = 'fetch' AND detail = 'verification_required'
		    THEN 'verification_interrupted' ELSE ? END, updated_at = ?
		WHERE status IN ('running', 'paused')`,
		RedactLog(detail), s.nowUnix(),
	)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// ListTasks returns recent Task Center entries ordered by updated_at descending.
func (s *Store) ListTasks(ctx context.Context, limit int) ([]TaskRecord, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT task_id, kind, title, detail, status, library_id, progress_pct, redacted_log, created_at, updated_at
		FROM tasks ORDER BY updated_at DESC, created_at DESC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []TaskRecord
	for rows.Next() {
		var t TaskRecord
		var created, updated int64
		if err := rows.Scan(&t.TaskID, &t.Kind, &t.Title, &t.Detail, &t.Status, &t.LibraryID, &t.ProgressPct, &t.RedactedLog, &created, &updated); err != nil {
			return nil, err
		}
		t.CreatedAt = time.Unix(created, 0).UTC()
		t.UpdatedAt = time.Unix(updated, 0).UTC()
		out = append(out, t)
	}
	return out, rows.Err()
}

// ClearFinishedTasks deletes completed and cancelled tasks from Task Center.
func (s *Store) ClearFinishedTasks(ctx context.Context) error {
	_, err := s.mediaDB.ExecContext(ctx, `DELETE FROM tasks WHERE status IN ('completed', 'cancelled')`)
	return err
}

// DeleteTask removes a single non-active task record (completed, cancelled,
// failed, needs_attention, error, or warning) from Task Center.
// Returns: sql.ErrNoRows if absent, or an error if the task is currently running or paused.
func (s *Store) DeleteTask(ctx context.Context, taskID string) error {
	tid := strings.TrimSpace(taskID)
	if tid == "" {
		return errors.New("storage: taskId is required")
	}
	var status string
	if err := s.mediaDB.QueryRowContext(ctx, `SELECT status FROM tasks WHERE task_id = ?`, tid).Scan(&status); err != nil {
		return err
	}
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "running", "paused":
		return errors.New("storage: cannot dismiss an active task; cancel it first")
	}
	_, err := s.mediaDB.ExecContext(ctx, `DELETE FROM tasks WHERE task_id = ?`, tid)
	return err
}

// ClearAttentionTasks deletes all non-active failed, warning, error, and
// needs_attention task records from Task Center.
func (s *Store) ClearAttentionTasks(ctx context.Context) error {
	_, err := s.mediaDB.ExecContext(ctx, `DELETE FROM tasks WHERE status IN ('failed', 'needs_attention', 'error', 'warning')`)
	return err
}

// ResolveSyncTasksForLibrary removes stale failed/needs_attention sync task
// records associated with libraryID (or matching titleSubstr when non-empty)
// after sync recovers, a guard is resolved, or a peer is removed.
func (s *Store) ResolveSyncTasksForLibrary(ctx context.Context, libraryID identity.LibraryID, titleSubstr string) error {
	titleSubstr = strings.TrimSpace(titleSubstr)
	if libraryID != "" {
		_, err := s.mediaDB.ExecContext(ctx, `
			DELETE FROM tasks
			WHERE kind = 'sync'
			  AND status IN ('failed', 'needs_attention', 'error', 'warning')
			  AND library_id = ?`, string(libraryID))
		return err
	}
	if titleSubstr != "" {
		_, err := s.mediaDB.ExecContext(ctx, `
			DELETE FROM tasks
			WHERE kind = 'sync'
			  AND status IN ('failed', 'needs_attention', 'error', 'warning')
			  AND instr(title, ?) > 0`, titleSubstr)
		return err
	}
	return nil
}
