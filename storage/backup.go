package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
)

// Backup modes matching PLAN.md §9 & design/Backup.html.
const (
	BackupIndexOnly    = "index_only"
	BackupMetadataOnly = "metadata_only"
	BackupFull         = "full"
	BackupFavorites    = "favorites"
	BackupRuleBased    = "rule"
)

// BackupRule configures selective multi-node backup for one local library.
type BackupRule struct {
	RuleID          string             `json:"ruleId"`
	LibraryID       identity.LibraryID `json:"libraryId"`
	TargetNodeID    identity.NodeID    `json:"targetNodeId"`
	TargetLibraryID identity.LibraryID `json:"targetLibraryId,omitempty"`
	Mode            string             `json:"mode"`
	FilterStudio    string             `json:"filterStudio"`
	FilterTag       string             `json:"filterTag"`
	FilterCategory  string             `json:"filterCategory,omitempty"`
	FilterEdition   string             `json:"filterEdition,omitempty"`
	IncludeUserdata bool               `json:"includeUserdata,omitempty"`
	QuotaBytes      int64              `json:"quotaBytes"`
	RateLimitBps    int64              `json:"rateLimitBps"`
	ScheduleHours   int                `json:"scheduleHours,omitempty"`
	MirrorDelete    bool               `json:"mirrorDelete,omitempty"`
	ManualMediaIDs  []identity.MediaID `json:"manualMediaIds,omitempty"`
	Enabled         bool               `json:"enabled"`
	LastRunAt       time.Time          `json:"lastRunAt,omitempty"`
	VerifiedFiles   int                `json:"verifiedFiles"`
	VerifiedBytes   int64              `json:"verifiedBytes"`
	UpdatedAt       time.Time          `json:"updatedAt"`
}

// BackupMetadataSnapshot records a verified metadata_only .tar.gz archive
// stored on this node (received from a peer or imported/exported locally).
type BackupMetadataSnapshot struct {
	SnapshotID      string             `json:"snapshotId"`
	SourceNodeID    identity.NodeID    `json:"sourceNodeId"`
	SourceLibraryID identity.LibraryID `json:"sourceLibraryId"`
	TargetLibraryID identity.LibraryID `json:"targetLibraryId"`
	PayloadSHA256   string             `json:"payloadSha256"`
	SizeBytes       int64              `json:"sizeBytes"`
	FilePath        string             `json:"filePath"`
	CreatedAt       time.Time          `json:"createdAt"`
}

// BackupCopy records one verified backup file stored on a target node.
// Notes: an unverified copy (Verified == false) never counts as a completed backup.
type BackupCopy struct {
	CopyID          string             `json:"copyId"`
	RuleID          string             `json:"ruleId"`
	MediaID         identity.MediaID   `json:"mediaId"`
	EditionID       identity.EditionID `json:"editionId"`
	SrcFileID       identity.FileID    `json:"srcFileId"`
	TargetNodeID    identity.NodeID    `json:"targetNodeId"`
	TargetLibraryID identity.LibraryID `json:"targetLibraryId,omitempty"`
	RemoteFileID    identity.FileID    `json:"remoteFileId"`
	SizeBytes       int64              `json:"sizeBytes"`
	ContentHash     string             `json:"contentHash"`
	Verified        bool               `json:"verified"`
	VerifiedAt      time.Time          `json:"verifiedAt,omitempty"`
}

// RestoreDrillRecord stores the outcome of a non-destructive recovery verification.
type RestoreDrillRecord struct {
	DrillID      string    `json:"drillId"`
	CheckedFiles int       `json:"checkedFiles"`
	PassedFiles  int       `json:"passedFiles"`
	SnapshotOK   bool      `json:"snapshotOk"`
	Status       string    `json:"status"` // "passed", "failed"
	Summary      string    `json:"summary"`
	CreatedAt    time.Time `json:"createdAt"`
}

// UserdataOp is one replicated operation from userdata_oplog.
type UserdataOp struct {
	Seq        int64           `json:"seq"`
	EntityKind string          `json:"entityKind"` // "favorite", "edition_progress"
	EntityID   string          `json:"entityId"`
	OpJSON     string          `json:"opJson"`
	DeviceID   identity.NodeID `json:"deviceId"`
	LogicalRev int64           `json:"logicalRev"`
	CreatedAt  int64           `json:"createdAt"`
}

// UpsertBackupRule creates or updates a selective library backup rule.
func (s *Store) UpsertBackupRule(ctx context.Context, r BackupRule) (BackupRule, error) {
	if r.RuleID == "" {
		r.RuleID = string(identity.NewFileID())
	}
	if r.Mode == "" {
		r.Mode = BackupFavorites
	}
	if r.ScheduleHours < 0 {
		r.ScheduleHours = 0
	}
	manualJSON := "[]"
	if len(r.ManualMediaIDs) > 0 {
		if b, err := json.Marshal(r.ManualMediaIDs); err == nil {
			manualJSON = string(b)
		}
	}
	now := s.nowUnix()
	_, err := s.mediaDB.ExecContext(ctx, `
		INSERT INTO backup_rules (rule_id, library_id, target_node_id, target_library_id, mode, filter_studio, filter_tag, filter_category, filter_edition, include_userdata, quota_bytes, rate_limit_bps, schedule_hours, mirror_delete, manual_media_ids_json, enabled, last_run_at, verified_files, verified_bytes, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (rule_id) DO UPDATE SET
			library_id            = excluded.library_id,
			target_node_id        = excluded.target_node_id,
			target_library_id     = excluded.target_library_id,
			mode                  = excluded.mode,
			filter_studio         = excluded.filter_studio,
			filter_tag            = excluded.filter_tag,
			filter_category       = excluded.filter_category,
			filter_edition        = excluded.filter_edition,
			include_userdata      = excluded.include_userdata,
			quota_bytes           = excluded.quota_bytes,
			rate_limit_bps        = excluded.rate_limit_bps,
			schedule_hours        = excluded.schedule_hours,
			mirror_delete         = excluded.mirror_delete,
			manual_media_ids_json = excluded.manual_media_ids_json,
			enabled               = excluded.enabled,
			updated_at            = excluded.updated_at`,
		r.RuleID, string(r.LibraryID), string(r.TargetNodeID), string(r.TargetLibraryID), r.Mode,
		r.FilterStudio, r.FilterTag, r.FilterCategory, r.FilterEdition, boolInt(r.IncludeUserdata),
		r.QuotaBytes, r.RateLimitBps, r.ScheduleHours, boolInt(r.MirrorDelete), manualJSON,
		boolInt(r.Enabled), 0, r.VerifiedFiles, r.VerifiedBytes, now,
	)
	if err != nil {
		return BackupRule{}, err
	}
	r.UpdatedAt = time.Unix(now, 0).UTC()
	return r, nil
}

// ListBackupRules returns all configured backup rules with live verified copy counts.
func (s *Store) ListBackupRules(ctx context.Context) ([]BackupRule, error) {
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT rule_id, library_id, target_node_id, target_library_id, mode, filter_studio, filter_tag, filter_category, filter_edition, include_userdata, quota_bytes, rate_limit_bps, schedule_hours, mirror_delete, manual_media_ids_json, enabled, last_run_at, verified_files, verified_bytes, updated_at
		FROM backup_rules ORDER BY updated_at DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []BackupRule
	for rows.Next() {
		var r BackupRule
		var incUD, mirrorDel, en int
		var manualJSON string
		var lastRun, upd int64
		if err := rows.Scan(&r.RuleID, &r.LibraryID, &r.TargetNodeID, &r.TargetLibraryID, &r.Mode,
			&r.FilterStudio, &r.FilterTag, &r.FilterCategory, &r.FilterEdition, &incUD,
			&r.QuotaBytes, &r.RateLimitBps, &r.ScheduleHours, &mirrorDel, &manualJSON,
			&en, &lastRun, &r.VerifiedFiles, &r.VerifiedBytes, &upd); err != nil {
			return nil, err
		}
		r.IncludeUserdata = incUD != 0
		r.MirrorDelete = mirrorDel != 0
		if manualJSON != "" && manualJSON != "[]" {
			_ = json.Unmarshal([]byte(manualJSON), &r.ManualMediaIDs)
		}
		r.Enabled = en != 0
		if lastRun > 0 {
			r.LastRunAt = time.Unix(lastRun, 0).UTC()
		}
		r.UpdatedAt = time.Unix(upd, 0).UTC()
		out = append(out, r)
	}
	return out, rows.Err()
}

// DeleteBackupRule removes a backup rule configuration without deleting any
// remote backup files on peer nodes (non-mirror safety).
func (s *Store) DeleteBackupRule(ctx context.Context, ruleID string) error {
	if ruleID == "" {
		return errors.New("storage: empty ruleID")
	}
	res, err := s.mediaDB.ExecContext(ctx, `DELETE FROM backup_rules WHERE rule_id = ?`, ruleID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return sql.ErrNoRows
	}
	return nil
}

// DeleteBackupCopy removes a single tracked backup_copies record after a
// confirmed user-approved mirror deletion.
func (s *Store) DeleteBackupCopy(ctx context.Context, copyID string) error {
	_, err := s.mediaDB.ExecContext(ctx, `DELETE FROM backup_copies WHERE copy_id = ?`, copyID)
	return err
}

// TouchBackupRuleRun updates last_run_at and updated_at for a rule after execution.
func (s *Store) TouchBackupRuleRun(ctx context.Context, ruleID string) error {
	now := s.nowUnix()
	_, err := s.mediaDB.ExecContext(ctx, `UPDATE backup_rules SET last_run_at = ?, updated_at = ? WHERE rule_id = ?`, now, now, ruleID)
	return err
}

// GetBackupCopy looks up an existing backup copy record by copyID.
func (s *Store) GetBackupCopy(ctx context.Context, copyID string) (BackupCopy, bool, error) {
	var c BackupCopy
	var ver int
	var verAt int64
	err := s.mediaDB.QueryRowContext(ctx, `
		SELECT copy_id, rule_id, media_id, edition_id, src_file_id, target_node_id, target_library_id, remote_file_id, size_bytes, content_hash, verified, verified_at
		FROM backup_copies WHERE copy_id = ?`, copyID).Scan(
		&c.CopyID, &c.RuleID, &c.MediaID, &c.EditionID, &c.SrcFileID,
		&c.TargetNodeID, &c.TargetLibraryID, &c.RemoteFileID, &c.SizeBytes, &c.ContentHash, &ver, &verAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return BackupCopy{}, false, nil
	}
	if err != nil {
		return BackupCopy{}, false, err
	}
	c.Verified = ver != 0
	if verAt > 0 {
		c.VerifiedAt = time.Unix(verAt, 0).UTC()
	}
	return c, true, nil
}

// RecordBackupCopy saves a hash-verified backup copy and refreshes rule totals.
// Notes: unverified copies are never counted in verified_files / verified_bytes.
func (s *Store) RecordBackupCopy(ctx context.Context, c BackupCopy) error {
	if c.CopyID == "" {
		c.CopyID = string(identity.NewFileID())
	}
	now := s.nowUnix()
	verAt := int64(0)
	if c.Verified {
		verAt = now
	}
	_, err := s.mediaDB.ExecContext(ctx, `
		INSERT INTO backup_copies (copy_id, rule_id, media_id, edition_id, src_file_id, target_node_id, target_library_id, remote_file_id, size_bytes, content_hash, verified, verified_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (copy_id) DO UPDATE SET
			target_library_id = excluded.target_library_id,
			remote_file_id    = excluded.remote_file_id,
			size_bytes        = excluded.size_bytes,
			content_hash      = excluded.content_hash,
			verified          = excluded.verified,
			verified_at       = excluded.verified_at`,
		c.CopyID, c.RuleID, string(c.MediaID), string(c.EditionID), string(c.SrcFileID),
		string(c.TargetNodeID), string(c.TargetLibraryID), string(c.RemoteFileID), c.SizeBytes, c.ContentHash, boolInt(c.Verified), verAt,
	)
	if err != nil {
		return err
	}
	_, err = s.mediaDB.ExecContext(ctx, `
		UPDATE backup_rules
		SET last_run_at    = ?,
		    verified_files = (SELECT COUNT(*) FROM backup_copies WHERE rule_id = ? AND verified = 1),
		    verified_bytes = (SELECT COALESCE(SUM(size_bytes), 0) FROM backup_copies WHERE rule_id = ? AND verified = 1),
		    updated_at     = ?
		WHERE rule_id = ?`, now, c.RuleID, c.RuleID, now, c.RuleID)
	return err
}

// ListVerifiedBackupCopies returns verified backup copies (filtered by ruleID if non-empty).
func (s *Store) ListVerifiedBackupCopies(ctx context.Context, ruleID string) ([]BackupCopy, error) {
	var rows *sql.Rows
	var err error
	if ruleID == "" {
		rows, err = s.mediaDB.QueryContext(ctx, `
			SELECT copy_id, rule_id, media_id, edition_id, src_file_id, target_node_id, target_library_id, remote_file_id, size_bytes, content_hash, verified, verified_at
			FROM backup_copies WHERE verified = 1 ORDER BY verified_at DESC`)
	} else {
		rows, err = s.mediaDB.QueryContext(ctx, `
			SELECT copy_id, rule_id, media_id, edition_id, src_file_id, target_node_id, target_library_id, remote_file_id, size_bytes, content_hash, verified, verified_at
			FROM backup_copies WHERE rule_id = ? AND verified = 1 ORDER BY verified_at DESC`, ruleID)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []BackupCopy
	for rows.Next() {
		var c BackupCopy
		var ver int
		var verAt int64
		if err := rows.Scan(&c.CopyID, &c.RuleID, &c.MediaID, &c.EditionID, &c.SrcFileID,
			&c.TargetNodeID, &c.TargetLibraryID, &c.RemoteFileID, &c.SizeBytes, &c.ContentHash, &ver, &verAt); err != nil {
			return nil, err
		}
		c.Verified = ver != 0
		if verAt > 0 {
			c.VerifiedAt = time.Unix(verAt, 0).UTC()
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// RecordRestoreDrill persists the result of a non-destructive restore drill.
func (s *Store) RecordRestoreDrill(ctx context.Context, d RestoreDrillRecord) (RestoreDrillRecord, error) {
	if d.DrillID == "" {
		d.DrillID = string(identity.NewFileID())
	}
	now := s.nowUnix()
	_, err := s.mediaDB.ExecContext(ctx, `
		INSERT INTO restore_drills (drill_id, checked_files, passed_files, snapshot_ok, status, summary, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)`,
		d.DrillID, d.CheckedFiles, d.PassedFiles, boolInt(d.SnapshotOK), d.Status, d.Summary, now,
	)
	if err != nil {
		return RestoreDrillRecord{}, err
	}
	d.CreatedAt = time.Unix(now, 0).UTC()
	return d, nil
}

// LatestRestoreDrill returns the most recent restore drill record, if any.
func (s *Store) LatestRestoreDrill(ctx context.Context) (*RestoreDrillRecord, error) {
	var d RestoreDrillRecord
	var snap int
	var created int64
	err := s.mediaDB.QueryRowContext(ctx, `
		SELECT drill_id, checked_files, passed_files, snapshot_ok, status, summary, created_at
		FROM restore_drills ORDER BY created_at DESC LIMIT 1`).Scan(
		&d.DrillID, &d.CheckedFiles, &d.PassedFiles, &snap, &d.Status, &d.Summary, &created,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	d.SnapshotOK = snap != 0
	d.CreatedAt = time.Unix(created, 0).UTC()
	return &d, nil
}

// UserdataOpsSince returns incremental userdata_oplog entries with seq > afterSeq.
func (s *Store) UserdataOpsSince(ctx context.Context, afterSeq int64, limit int) ([]UserdataOp, error) {
	if limit <= 0 || limit > 1000 {
		limit = 200
	}
	rows, err := s.userdataDB.QueryContext(ctx, `
		SELECT seq, entity_kind, entity_id, op_json, device_id, logical_rev, created_at
		FROM userdata_oplog WHERE seq > ? ORDER BY seq ASC LIMIT ?`, afterSeq, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []UserdataOp
	for rows.Next() {
		var op UserdataOp
		if err := rows.Scan(&op.Seq, &op.EntityKind, &op.EntityID, &op.OpJSON, &op.DeviceID, &op.LogicalRev, &op.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, op)
	}
	return out, rows.Err()
}

// UserdataOpsSinceExcluding returns incremental userdata_oplog entries with
// seq > afterSeq excluding ops originated by excludeNode (when non-empty) so
// transitive 3-PC sync never echoes a peer's own re-appended ops back to it.
// Returns: matching ops, nextSeq (the highest seq scanned or overall head seq
// when hasMore is false), hasMore, and any error.
func (s *Store) UserdataOpsSinceExcluding(ctx context.Context, excludeNode identity.NodeID, afterSeq int64, limit int) ([]UserdataOp, int64, bool, error) {
	if limit <= 0 || limit > 1000 {
		limit = 200
	}
	var headSeq int64
	_ = s.userdataDB.QueryRowContext(ctx, `SELECT COALESCE(MAX(seq), 0) FROM userdata_oplog`).Scan(&headSeq)
	rows, err := s.userdataDB.QueryContext(ctx, `
		SELECT seq, entity_kind, entity_id, op_json, device_id, logical_rev, created_at
		FROM userdata_oplog
		WHERE seq > ? AND (? = '' OR device_id != ?)
		ORDER BY seq ASC LIMIT ?`,
		afterSeq, string(excludeNode), string(excludeNode), limit+1)
	if err != nil {
		return nil, afterSeq, false, err
	}
	defer rows.Close()
	var out []UserdataOp
	for rows.Next() {
		var op UserdataOp
		if err := rows.Scan(&op.Seq, &op.EntityKind, &op.EntityID, &op.OpJSON, &op.DeviceID, &op.LogicalRev, &op.CreatedAt); err != nil {
			return nil, afterSeq, false, err
		}
		out = append(out, op)
	}
	if err := rows.Err(); err != nil {
		return nil, afterSeq, false, err
	}
	hasMore := false
	if len(out) > limit {
		hasMore = true
		out = out[:limit]
	}
	nextSeq := afterSeq
	if len(out) > 0 && out[len(out)-1].Seq > nextSeq {
		nextSeq = out[len(out)-1].Seq
	}
	if !hasMore && headSeq > nextSeq {
		nextSeq = headSeq
	}
	return out, nextSeq, hasMore, nil
}

// GetWorkCustomListNames returns active custom list names containing mediaID.
func (s *Store) GetWorkCustomListNames(ctx context.Context, mediaID identity.MediaID) ([]string, error) {
	rows, err := s.userdataDB.QueryContext(ctx, `
		SELECT cl.name FROM custom_list_items cli
		JOIN custom_lists cl ON cl.list_id = cli.list_id
		WHERE cli.media_id = ? AND cli.deleted = 0 AND cl.deleted = 0`, string(mediaID))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		out = append(out, name)
	}
	return out, rows.Err()
}

// UserdataPeerCursor returns the last synced userdata_oplog seq for peerNode.
func (s *Store) UserdataPeerCursor(ctx context.Context, peerNode identity.NodeID) (int64, error) {
	var seq int64
	err := s.userdataDB.QueryRowContext(ctx, `SELECT last_seq FROM userdata_peer_cursors WHERE node_id = ?`, string(peerNode)).Scan(&seq)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return seq, err
}

// RecordBackupMetadataSnapshot stores metadata for an incoming verified
// metadata_only backup bundle received from a peer node.
func (s *Store) RecordBackupMetadataSnapshot(ctx context.Context, snapshotID string, sourceNode identity.NodeID, sourceLib, targetLib identity.LibraryID, sha256Hex string, sizeBytes int64, filePath string) error {
	if snapshotID == "" {
		snapshotID = string(identity.NewFileID())
	}
	_, err := s.mediaDB.ExecContext(ctx, `
		INSERT INTO backup_metadata_snapshots (snapshot_id, source_node_id, source_library_id, target_library_id, payload_sha256, size_bytes, file_path, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (snapshot_id) DO UPDATE SET
			payload_sha256 = excluded.payload_sha256,
			size_bytes     = excluded.size_bytes,
			file_path      = excluded.file_path,
			created_at     = excluded.created_at`,
		snapshotID, string(sourceNode), string(sourceLib), string(targetLib), sha256Hex, sizeBytes, filePath, s.nowUnix())
	return err
}

// ListBackupMetadataSnapshots returns recorded metadata_only backup archives
// ordered newest first.
func (s *Store) ListBackupMetadataSnapshots(ctx context.Context, limit int) ([]BackupMetadataSnapshot, error) {
	if limit <= 0 || limit > 100 {
		limit = 50
	}
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT snapshot_id, source_node_id, source_library_id, target_library_id, payload_sha256, size_bytes, file_path, created_at
		FROM backup_metadata_snapshots ORDER BY created_at DESC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []BackupMetadataSnapshot
	for rows.Next() {
		var m BackupMetadataSnapshot
		var created int64
		if err := rows.Scan(&m.SnapshotID, &m.SourceNodeID, &m.SourceLibraryID, &m.TargetLibraryID, &m.PayloadSHA256, &m.SizeBytes, &m.FilePath, &created); err != nil {
			return nil, err
		}
		m.CreatedAt = time.Unix(created, 0).UTC()
		out = append(out, m)
	}
	return out, rows.Err()
}

// GetBackupMetadataSnapshot returns one metadata_only backup snapshot by ID.
func (s *Store) GetBackupMetadataSnapshot(ctx context.Context, snapshotID string) (BackupMetadataSnapshot, error) {
	var m BackupMetadataSnapshot
	var created int64
	err := s.mediaDB.QueryRowContext(ctx, `
		SELECT snapshot_id, source_node_id, source_library_id, target_library_id, payload_sha256, size_bytes, file_path, created_at
		FROM backup_metadata_snapshots WHERE snapshot_id = ?`, snapshotID).Scan(
		&m.SnapshotID, &m.SourceNodeID, &m.SourceLibraryID, &m.TargetLibraryID, &m.PayloadSHA256, &m.SizeBytes, &m.FilePath, &created,
	)
	if err != nil {
		return BackupMetadataSnapshot{}, err
	}
	m.CreatedAt = time.Unix(created, 0).UTC()
	return m, nil
}

// UserdataPushCursor returns the highest local userdata_oplog seq successfully
// pushed to peerNode.
func (s *Store) UserdataPushCursor(ctx context.Context, peerNode identity.NodeID) (int64, error) {
	var seq int64
	err := s.userdataDB.QueryRowContext(ctx, `SELECT last_push_seq FROM userdata_peer_cursors WHERE node_id = ?`, string(peerNode)).Scan(&seq)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return seq, err
}

// UserdataCursorState tracks bidirectional userdata_oplog sync cursors and the
// authorization scope fingerprints last synchronized with a peer so permission
// expansions trigger safe idempotent backfill without stalling normal paging.
type UserdataCursorState struct {
	LastSeq         int64
	LastPushSeq     int64
	PullPermVersion int64
	PullScopeHash   string
	PushScopeHash   string
}

// UserdataPeerCursorState loads the saved pull/push cursor and scope metadata
// for peerNode from userdata.db.
func (s *Store) UserdataPeerCursorState(ctx context.Context, peerNode identity.NodeID) (UserdataCursorState, error) {
	var st UserdataCursorState
	err := s.userdataDB.QueryRowContext(ctx, `
		SELECT last_seq, last_push_seq, pull_perm_version, pull_scope_hash, push_scope_hash
		FROM userdata_peer_cursors WHERE node_id = ?`, string(peerNode),
	).Scan(&st.LastSeq, &st.LastPushSeq, &st.PullPermVersion, &st.PullScopeHash, &st.PushScopeHash)
	if errors.Is(err, sql.ErrNoRows) {
		return UserdataCursorState{}, nil
	}
	return st, err
}

// SetUserdataPushCursorState persists the highest local userdata_oplog seq
// scanned/pushed to peerNode together with the authorization scope fingerprint.
func (s *Store) SetUserdataPushCursorState(ctx context.Context, peerNode identity.NodeID, seq int64, scopeHash string) error {
	_, err := s.userdataDB.ExecContext(ctx, `
		INSERT INTO userdata_peer_cursors (node_id, last_seq, last_push_seq, last_sync_at, push_scope_hash)
		VALUES (?, 0, ?, ?, ?)
		ON CONFLICT (node_id) DO UPDATE SET
			last_push_seq   = excluded.last_push_seq,
			push_scope_hash = excluded.push_scope_hash,
			last_sync_at    = excluded.last_sync_at`,
		string(peerNode), seq, s.nowUnix(), scopeHash)
	return err
}

// SetUserdataPullCursorState persists the highest remote userdata_oplog seq
// pulled from peerNode together with the peer's permission version and local
// authorization scope fingerprint.
func (s *Store) SetUserdataPullCursorState(ctx context.Context, peerNode identity.NodeID, seq, permVersion int64, scopeHash string) error {
	_, err := s.userdataDB.ExecContext(ctx, `
		INSERT INTO userdata_peer_cursors (node_id, last_seq, last_push_seq, last_sync_at, pull_perm_version, pull_scope_hash)
		VALUES (?, ?, 0, ?, ?, ?)
		ON CONFLICT (node_id) DO UPDATE SET
			last_seq          = excluded.last_seq,
			pull_perm_version = excluded.pull_perm_version,
			pull_scope_hash   = excluded.pull_scope_hash,
			last_sync_at      = excluded.last_sync_at`,
		string(peerNode), seq, s.nowUnix(), permVersion, scopeHash)
	return err
}

// SetUserdataPushCursor advances the highest local userdata_oplog seq pushed to peerNode.
func (s *Store) SetUserdataPushCursor(ctx context.Context, peerNode identity.NodeID, seq int64) error {
	_, err := s.userdataDB.ExecContext(ctx, `
		INSERT INTO userdata_peer_cursors (node_id, last_seq, last_push_seq, last_sync_at)
		VALUES (?, 0, ?, ?)
		ON CONFLICT (node_id) DO UPDATE SET
			last_push_seq = MAX(userdata_peer_cursors.last_push_seq, excluded.last_push_seq),
			last_sync_at  = excluded.last_sync_at`,
		string(peerNode), seq, s.nowUnix())
	return err
}

// SetUserdataPeerCursor advances the last pulled seq from peerNode (even when a
// page contained only filtered-out ops).
func (s *Store) SetUserdataPeerCursor(ctx context.Context, peerNode identity.NodeID, seq int64) error {
	_, err := s.userdataDB.ExecContext(ctx, `
		INSERT INTO userdata_peer_cursors (node_id, last_seq, last_push_seq, last_sync_at)
		VALUES (?, ?, 0, ?)
		ON CONFLICT (node_id) DO UPDATE SET
			last_seq     = MAX(userdata_peer_cursors.last_seq, excluded.last_seq),
			last_sync_at = excluded.last_sync_at`,
		string(peerNode), seq, s.nowUnix())
	return err
}

func appendReplayedUserdataOpTx(ctx context.Context, tx *sql.Tx, op UserdataOp) error {
	_, err := tx.ExecContext(ctx, `
		INSERT INTO userdata_oplog (entity_kind, entity_id, op_json, device_id, logical_rev, created_at)
		VALUES (?, ?, ?, ?, ?, ?)`,
		op.EntityKind, op.EntityID, op.OpJSON, string(op.DeviceID), op.LogicalRev, op.CreatedAt)
	return err
}

// ApplyPeerUserdataOps deterministically merges remote userdata_oplog entries
// using logical versions + device tie-breakers, preserving explicit unfavorite
// tombstones, watch history events and tombstones, custom lists, and rewatch
// epochs (never blindly taking max(position_ms)).
// Notes:
//   - Winning remote operations are re-appended to userdata_oplog preserving
//     their original device_id and logical_rev so 3-PC transitive sync (A<->B<->C)
//     propagates changes without losing origin attribution. Callers sending ops
//     to a peer should skip op.DeviceID == peerNode (e.g. via
//     UserdataOpsSinceExcluding) to avoid echo loops.
//   - Callers manage pull/push cursors explicitly via SetUserdataPullCursorState
//     and SetUserdataPushCursorState so inbound pushes never clobber pull cursors.
func (s *Store) ApplyPeerUserdataOps(ctx context.Context, peerNode identity.NodeID, ops []UserdataOp) (int, error) {
	if len(ops) == 0 {
		return 0, nil
	}
	tx, err := s.userdataDB.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	applied := 0
	for _, op := range ops {
		switch op.EntityKind {
		case "favorite":
			if !identity.ValidID(op.EntityID) {
				continue
			}
			var p struct {
				Favored bool   `json:"favored"`
				Rating  int    `json:"rating"`
				Note    string `json:"note"`
			}
			if json.Unmarshal([]byte(op.OpJSON), &p) != nil {
				continue
			}
			if p.Rating < 0 {
				p.Rating = 0
			}
			if p.Rating > 5 {
				p.Rating = 5
			}
			var curRev int64
			var curDev string
			err := tx.QueryRowContext(ctx, `SELECT logical_rev, device_id FROM favorites WHERE media_id = ?`, op.EntityID).Scan(&curRev, &curDev)
			if err == nil && (op.LogicalRev < curRev || (op.LogicalRev == curRev && string(op.DeviceID) <= curDev)) {
				continue
			}
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO favorites (media_id, favored, rating, note, logical_rev, device_id, updated_at)
				VALUES (?, ?, ?, ?, ?, ?, ?)
				ON CONFLICT (media_id) DO UPDATE SET
					favored     = excluded.favored,
					rating      = excluded.rating,
					note        = excluded.note,
					logical_rev = excluded.logical_rev,
					device_id   = excluded.device_id,
					updated_at  = excluded.updated_at`,
				op.EntityID, boolInt(p.Favored), p.Rating, p.Note, op.LogicalRev, string(op.DeviceID), op.CreatedAt,
			); err != nil {
				return applied, err
			}
			if err := appendReplayedUserdataOpTx(ctx, tx, op); err != nil {
				return applied, err
			}
			applied++

		case "edition_progress":
			if !identity.ValidID(op.EntityID) {
				continue
			}
			var p struct {
				MediaID      string `json:"mediaId"`
				EventID      string `json:"eventId"`
				EventRev     int64  `json:"eventRev"`
				PositionMs   int64  `json:"positionMs"`
				DurationMs   int64  `json:"durationMs"`
				Completed    bool   `json:"completed"`
				PlayCount    int    `json:"playCount"`
				RewatchEpoch int    `json:"rewatchEpoch"`
			}
			if json.Unmarshal([]byte(op.OpJSON), &p) != nil || !identity.ValidID(p.MediaID) {
				continue
			}
			if p.PositionMs < 0 {
				p.PositionMs = 0
			}
			if p.PlayCount < 0 {
				p.PlayCount = 0
			}
			var curEpoch int
			var curRev int64
			var curDev string
			err := tx.QueryRowContext(ctx, `SELECT rewatch_epoch, logical_rev, device_id FROM edition_progress WHERE edition_id = ?`, op.EntityID).Scan(&curEpoch, &curRev, &curDev)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return applied, err
			}
			// A later session can arrive first. Its resume point and the history
			// event from an earlier session have independent revision orders.
			positionChanged := errors.Is(err, sql.ErrNoRows) || p.RewatchEpoch > curEpoch ||
				(p.RewatchEpoch == curEpoch && (op.LogicalRev > curRev || op.LogicalRev == curRev && string(op.DeviceID) > curDev))
			if positionChanged {
				if _, err := tx.ExecContext(ctx, `
				INSERT INTO edition_progress (edition_id, media_id, position_ms, duration_ms, completed, play_count, rewatch_epoch, logical_rev, device_id, last_played_at)
				VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
				ON CONFLICT (edition_id) DO UPDATE SET
					position_ms    = excluded.position_ms,
					duration_ms    = excluded.duration_ms,
					completed      = excluded.completed,
					play_count     = MAX(edition_progress.play_count, excluded.play_count),
					rewatch_epoch  = excluded.rewatch_epoch,
					logical_rev    = excluded.logical_rev,
					device_id      = excluded.device_id,
					last_played_at = excluded.last_played_at`,
					op.EntityID, p.MediaID, p.PositionMs, p.DurationMs, boolInt(p.Completed),
					p.PlayCount, p.RewatchEpoch, op.LogicalRev, string(op.DeviceID), op.CreatedAt,
				); err != nil {
					return applied, err
				}
			}
			eventChanged := false
			evID := p.EventID
			// Sequence numbers are local to each relay. Synthesize a legacy
			// event only on a winning position to avoid transitive duplicates.
			if evID == "" && op.Seq > 0 && positionChanged {
				evID = fmt.Sprintf("sync:%s:%d", op.DeviceID, op.Seq)
			}
			if evID != "" {
				evRev := p.EventRev
				if evRev <= 0 {
					evRev = op.LogicalRev
				}
				res, err := tx.ExecContext(ctx, `
					INSERT INTO watch_history (event_id, media_id, edition_id, position_ms, played_at, device_id, deleted, logical_rev, updated_at)
					VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?)
					ON CONFLICT (event_id) DO UPDATE SET
						position_ms = excluded.position_ms,
						played_at   = MAX(watch_history.played_at, excluded.played_at),
						device_id   = excluded.device_id,
						logical_rev = excluded.logical_rev,
						updated_at  = MAX(watch_history.updated_at, excluded.updated_at)
					WHERE watch_history.deleted = 0
					  AND (excluded.logical_rev > watch_history.logical_rev
					       OR (excluded.logical_rev = watch_history.logical_rev AND excluded.device_id > watch_history.device_id))`,
					evID, p.MediaID, op.EntityID, p.PositionMs, op.CreatedAt, string(op.DeviceID), evRev, op.CreatedAt,
				)
				if err != nil {
					return applied, err
				}
				n, err := res.RowsAffected()
				if err != nil {
					return applied, err
				}
				eventChanged = n > 0
			}
			if !positionChanged && !eventChanged {
				continue
			}
			if err := appendReplayedUserdataOpTx(ctx, tx, op); err != nil {
				return applied, err
			}
			applied++

		case "watch_history":
			if op.EntityID == "" {
				continue
			}
			var p struct {
				MediaID    string `json:"mediaId"`
				EditionID  string `json:"editionId"`
				PositionMs int64  `json:"positionMs"`
				PlayedAt   int64  `json:"playedAt"`
				Deleted    bool   `json:"deleted"`
			}
			if json.Unmarshal([]byte(op.OpJSON), &p) != nil || !identity.ValidID(p.MediaID) {
				continue
			}
			playedAt := p.PlayedAt
			if playedAt <= 0 {
				playedAt = op.CreatedAt
			}
			if p.PositionMs < 0 {
				p.PositionMs = 0
			}
			var curRev int64
			var curDev string
			err := tx.QueryRowContext(ctx, `SELECT logical_rev, device_id FROM watch_history WHERE event_id = ?`, op.EntityID).Scan(&curRev, &curDev)
			if err == nil && (op.LogicalRev < curRev || (op.LogicalRev == curRev && string(op.DeviceID) <= curDev)) {
				continue
			}
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO watch_history (event_id, media_id, edition_id, position_ms, played_at, device_id, deleted, logical_rev, updated_at)
				VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
				ON CONFLICT (event_id) DO UPDATE SET
					position_ms = excluded.position_ms,
					played_at   = MAX(watch_history.played_at, excluded.played_at),
					device_id   = excluded.device_id,
					deleted     = excluded.deleted,
					logical_rev = excluded.logical_rev,
					updated_at  = excluded.updated_at
				WHERE excluded.logical_rev > watch_history.logical_rev
				   OR (excluded.logical_rev = watch_history.logical_rev AND excluded.device_id > watch_history.device_id)`,
				op.EntityID, p.MediaID, p.EditionID, p.PositionMs, playedAt, string(op.DeviceID), boolInt(p.Deleted), op.LogicalRev, op.CreatedAt,
			); err != nil {
				return applied, err
			}
			if err := appendReplayedUserdataOpTx(ctx, tx, op); err != nil {
				return applied, err
			}
			applied++

		case "custom_list":
			if op.EntityID == "" {
				continue
			}
			var p struct {
				Name    string `json:"name"`
				Deleted bool   `json:"deleted"`
			}
			if json.Unmarshal([]byte(op.OpJSON), &p) != nil {
				continue
			}
			var curRev int64
			var curDev string
			err := tx.QueryRowContext(ctx, `SELECT logical_rev, device_id FROM custom_lists WHERE list_id = ?`, op.EntityID).Scan(&curRev, &curDev)
			if err == nil && (op.LogicalRev < curRev || (op.LogicalRev == curRev && string(op.DeviceID) <= curDev)) {
				continue
			}
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO custom_lists (list_id, name, created_at, updated_at, logical_rev, device_id, deleted)
				VALUES (?, ?, ?, ?, ?, ?, ?)
				ON CONFLICT (list_id) DO UPDATE SET
					name        = excluded.name,
					updated_at  = excluded.updated_at,
					logical_rev = excluded.logical_rev,
					device_id   = excluded.device_id,
					deleted     = excluded.deleted`,
				op.EntityID, p.Name, op.CreatedAt, op.CreatedAt, op.LogicalRev, string(op.DeviceID), boolInt(p.Deleted),
			); err != nil {
				return applied, err
			}
			if err := appendReplayedUserdataOpTx(ctx, tx, op); err != nil {
				return applied, err
			}
			applied++

		case "custom_list_item":
			var p struct {
				ListID   string `json:"listId"`
				ListName string `json:"listName"`
				MediaID  string `json:"mediaId"`
				Deleted  bool   `json:"deleted"`
			}
			if json.Unmarshal([]byte(op.OpJSON), &p) != nil || p.ListID == "" || !identity.ValidID(p.MediaID) {
				continue
			}
			// Ensure parent list exists when a previously hidden-only list gains its first shared item.
			listName := p.ListName
			if listName == "" {
				listName = "List"
			}
			if _, err := tx.ExecContext(ctx, `
				INSERT OR IGNORE INTO custom_lists (list_id, name, created_at, updated_at, logical_rev, device_id, deleted)
				VALUES (?, ?, ?, ?, 0, ?, 0)`,
				p.ListID, listName, op.CreatedAt, op.CreatedAt, string(op.DeviceID),
			); err != nil {
				return applied, err
			}
			var curRev int64
			var curDev string
			err := tx.QueryRowContext(ctx, `SELECT logical_rev, device_id FROM custom_list_items WHERE list_id = ? AND media_id = ?`, p.ListID, p.MediaID).Scan(&curRev, &curDev)
			if err == nil && (op.LogicalRev < curRev || (op.LogicalRev == curRev && string(op.DeviceID) <= curDev)) {
				continue
			}
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO custom_list_items (list_id, media_id, added_at, logical_rev, device_id, deleted)
				VALUES (?, ?, ?, ?, ?, ?)
				ON CONFLICT (list_id, media_id) DO UPDATE SET
					added_at    = excluded.added_at,
					logical_rev = excluded.logical_rev,
					device_id   = excluded.device_id,
					deleted     = excluded.deleted`,
				p.ListID, p.MediaID, op.CreatedAt, op.LogicalRev, string(op.DeviceID), boolInt(p.Deleted),
			); err != nil {
				return applied, err
			}
			if err := appendReplayedUserdataOpTx(ctx, tx, op); err != nil {
				return applied, err
			}
			applied++
		}
	}

	return applied, tx.Commit()
}
