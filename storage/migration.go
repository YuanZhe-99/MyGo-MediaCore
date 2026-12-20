package storage

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
)

// ImportBatch records one completed external or local migration run.
type ImportBatch struct {
	BatchID        string    `json:"batchId"`
	SourcesSummary string    `json:"sourcesSummary"`
	MatchedCount   int       `json:"matchedCount"`
	ConflictCount  int       `json:"conflictCount"`
	UnmatchedCount int       `json:"unmatchedCount"`
	CreatedAt      time.Time `json:"createdAt"`
}

// UpsertExternalIdentity records or updates an external system ID (provider item
// ID or catalog item ID) mapped to a canonical Media MediaID and optional
// EditionID so repeat imports are strictly idempotent.
func (s *Store) UpsertExternalIdentity(ctx context.Context, sourceType, sourceInstance, externalID string, mediaID identity.MediaID, editionID identity.EditionID, confidence float64, evidenceJSON string) error {
	if evidenceJSON == "" {
		evidenceJSON = "{}"
	}
	now := s.nowUnix()
	_, err := s.mediaDB.ExecContext(ctx, `
		INSERT INTO external_identities
			(source_type, source_instance, external_id, media_id, edition_id, confidence, evidence_json, import_revision, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?)
		ON CONFLICT (source_type, source_instance, external_id) DO UPDATE SET
			media_id        = excluded.media_id,
			edition_id      = excluded.edition_id,
			confidence      = excluded.confidence,
			evidence_json   = excluded.evidence_json,
			import_revision = external_identities.import_revision + 1,
			updated_at      = excluded.updated_at`,
		sourceType, sourceInstance, externalID, string(mediaID), string(editionID), confidence, evidenceJSON, now,
	)
	return err
}

// LookupExternalIdentity resolves a previously imported external ID to its
// canonical MediaID and EditionID.
func (s *Store) LookupExternalIdentity(ctx context.Context, sourceType, sourceInstance, externalID string) (identity.MediaID, identity.EditionID, bool, error) {
	var mid, edID string
	err := s.mediaDB.QueryRowContext(ctx, `
		SELECT media_id, edition_id FROM external_identities
		WHERE source_type = ? AND source_instance = ? AND external_id = ?`,
		sourceType, sourceInstance, externalID,
	).Scan(&mid, &edID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", "", false, nil
	}
	if err != nil {
		return "", "", false, err
	}
	return identity.MediaID(mid), identity.EditionID(edID), true, nil
}

// RecordImportBatch saves an audit summary of a completed migration run.
func (s *Store) RecordImportBatch(ctx context.Context, b ImportBatch) (ImportBatch, error) {
	if b.BatchID == "" {
		b.BatchID = string(identity.NewFileID())
	}
	now := s.nowUnix()
	_, err := s.mediaDB.ExecContext(ctx, `
		INSERT INTO import_batches (batch_id, sources_summary, matched_count, conflict_count, unmatched_count, created_at)
		VALUES (?, ?, ?, ?, ?, ?)`,
		b.BatchID, b.SourcesSummary, b.MatchedCount, b.ConflictCount, b.UnmatchedCount, now,
	)
	if err != nil {
		return ImportBatch{}, err
	}
	b.CreatedAt = time.Unix(now, 0).UTC()
	return b, nil
}

// ListImportBatches returns recent migration batches ordered newest first.
func (s *Store) ListImportBatches(ctx context.Context, limit int) ([]ImportBatch, error) {
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT batch_id, sources_summary, matched_count, conflict_count, unmatched_count, created_at
		FROM import_batches ORDER BY created_at DESC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ImportBatch
	for rows.Next() {
		var b ImportBatch
		var created int64
		if err := rows.Scan(&b.BatchID, &b.SourcesSummary, &b.MatchedCount, &b.ConflictCount, &b.UnmatchedCount, &created); err != nil {
			return nil, err
		}
		b.CreatedAt = time.Unix(created, 0).UTC()
		out = append(out, b)
	}
	return out, rows.Err()
}
