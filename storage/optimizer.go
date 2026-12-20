package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
)

// Optimizer quality profiles and replacement modes matching PLAN.md §10 and design/Optimizer.html.
const (
	OptProfileVisualFirst = "visual_first"
	OptProfileBalanced    = "balanced"
	OptProfileArchival    = "archival"

	OptModeReplace  = "replace"
	OptModeKeepBoth = "keep_both"
	OptModeArchive  = "archive"
)

// ErrFileOptimizationLocked reports that a media file already has an active
// AV1 optimization job in progress.
var ErrFileOptimizationLocked = errors.New("storage: media file already locked by an active optimizer job")

// OptimizerPolicy defines per-library permanent AV1 optimization settings.
// Notes: Disabled by default for every library; never triggers live playback transcoding.
type OptimizerPolicy struct {
	LibraryID          identity.LibraryID `json:"libraryId"`
	Enabled            bool               `json:"enabled"`
	Profile            string             `json:"profile"`
	ReplaceMode        string             `json:"replaceMode"`
	MinSavingsPct      int                `json:"minSavingsPct"`
	RetentionDays      int                `json:"retentionDays"`
	AllowRemoteWorkers bool               `json:"allowRemoteWorkers"`
	EncodeLocally      bool               `json:"encodeLocally"`
	WorkerNodeIDs      []identity.NodeID  `json:"workerNodeIds,omitempty"`
	PolicyRev          int64              `json:"policyRev,omitempty"`
	PolicyNode         identity.NodeID    `json:"policyNode,omitempty"`
	ArchiveNodeID      identity.NodeID    `json:"archiveNodeId,omitempty"`
	MaxThreads         int                `json:"maxThreads,omitempty"`
	OnlyOnAC           bool               `json:"onlyOnAc,omitempty"`
	OnlyWhenIdle       bool               `json:"onlyWhenIdle,omitempty"`
	MinFreeGB          int                `json:"minFreeGb,omitempty"`
	UpdatedAt          time.Time          `json:"updatedAt"`
}

// OptimizerJob tracks one permanent AV1 encoding task across its five verified stages.
type OptimizerJob struct {
	JobID            string             `json:"jobId"`
	LibraryID        identity.LibraryID `json:"libraryId"`
	MediaID          identity.MediaID   `json:"mediaId"`
	SrcEditionID     identity.EditionID `json:"srcEditionId"`
	SrcFileID        identity.FileID    `json:"srcFileId"`
	WorkerNodeID     identity.NodeID    `json:"workerNodeId,omitempty"`
	Encoder          string             `json:"encoder,omitempty"`
	Stage            string             `json:"stage"`
	QualityMetric    string             `json:"qualityMetric,omitempty"`
	QualityScore     float64            `json:"qualityScore,omitempty"`
	EstSavingsPct    float64            `json:"estSavingsPct,omitempty"`
	ActualSavingsPct float64            `json:"actualSavingsPct,omitempty"`
	OutQualityMetric string             `json:"outQualityMetric,omitempty"`
	OutQualityScore  float64            `json:"outQualityScore,omitempty"`
	OrigBytes        int64              `json:"origBytes"`
	OutBytes         int64              `json:"outBytes,omitempty"`
	OutFileID        identity.FileID    `json:"outFileId,omitempty"`
	RecoveryID       string             `json:"recoveryId,omitempty"`
	TmpPath          string             `json:"tmpPath,omitempty"`
	FinalPath        string             `json:"finalPath,omitempty"`
	RecoveryPath     string             `json:"recoveryPath,omitempty"`
	Detail           string             `json:"detail,omitempty"`
	CreatedAt        time.Time          `json:"createdAt"`
	UpdatedAt        time.Time          `json:"updatedAt"`
}

// OptimizerRecovery records an original file moved into the recovery area
// before committing a verified AV1 replacement.
type OptimizerRecovery struct {
	RecoveryID       string             `json:"recoveryId"`
	JobID            string             `json:"jobId"`
	LibraryID        identity.LibraryID `json:"libraryId"`
	MediaID          identity.MediaID   `json:"mediaId"`
	OrigFileID       identity.FileID    `json:"origFileId"`
	ReplacedByFileID identity.FileID    `json:"replacedByFileId,omitempty"`
	OrigRootPath     string             `json:"origRootPath"`
	OrigRelPath      string             `json:"origRelPath"`
	RecoveryPath     string             `json:"recoveryPath"`
	OrigSHA256       string             `json:"origSha256"`
	OrigBytes        int64              `json:"origBytes"`
	OrigCodec        string             `json:"origCodec"`
	OrigContainer    string             `json:"origContainer"`
	OrigMtimeNs      int64              `json:"origMtimeNs"`
	ReplacedRelPath  string             `json:"replacedRelPath,omitempty"`
	ReplacedSHA256   string             `json:"replacedSha256,omitempty"`
	ReplacedBytes    int64              `json:"replacedBytes,omitempty"`
	State            string             `json:"state"` // "staging", "orig_moved", "committed", "restored", "rolled_back"
	ExpiresAt        time.Time          `json:"expiresAt"`
	RestoredAt       time.Time          `json:"restoredAt,omitempty"`
	CreatedAt        time.Time          `json:"createdAt"`
}

// DefaultOptimizerPolicy returns the safe default policy (disabled, visual_first,
// replace with 14-day recovery retention, 20% minimum savings gate).
func DefaultOptimizerPolicy(libID identity.LibraryID) OptimizerPolicy {
	return OptimizerPolicy{
		LibraryID:     libID,
		Enabled:       false,
		Profile:       OptProfileVisualFirst,
		ReplaceMode:   OptModeReplace,
		MinSavingsPct: 20,
		RetentionDays: 14,
		EncodeLocally: true,
		MinFreeGB:     2,
	}
}

// GetOptimizerPolicy returns the configured policy for libID, or defaults if unset.
func (s *Store) GetOptimizerPolicy(ctx context.Context, libID identity.LibraryID) (OptimizerPolicy, error) {
	p := DefaultOptimizerPolicy(libID)
	var enabled, allowRemote, encodeLocally, onlyAC, onlyIdle int
	var archiveNode, workersJSON, policyNode string
	var updated int64
	err := s.mediaDB.QueryRowContext(ctx, `
		SELECT enabled, profile, replace_mode, min_savings_pct, retention_days, allow_remote_workers,
		       encode_locally, worker_node_ids_json, policy_rev, policy_node,
		       archive_node_id, max_threads, only_on_ac, only_when_idle, min_free_gb, updated_at
		FROM optimizer_policies WHERE library_id = ?`, string(libID),
	).Scan(&enabled, &p.Profile, &p.ReplaceMode, &p.MinSavingsPct, &p.RetentionDays, &allowRemote,
		&encodeLocally, &workersJSON, &p.PolicyRev, &policyNode,
		&archiveNode, &p.MaxThreads, &onlyAC, &onlyIdle, &p.MinFreeGB, &updated)
	if errors.Is(err, sql.ErrNoRows) {
		return p, nil
	}
	if err != nil {
		return OptimizerPolicy{}, err
	}
	p.Enabled = enabled != 0
	p.AllowRemoteWorkers = allowRemote != 0
	p.EncodeLocally = encodeLocally != 0
	p.PolicyNode = identity.NodeID(policyNode)
	if workersJSON != "" && workersJSON != "[]" {
		_ = json.Unmarshal([]byte(workersJSON), &p.WorkerNodeIDs)
	}
	p.ArchiveNodeID = identity.NodeID(archiveNode)
	p.OnlyOnAC = onlyAC != 0
	p.OnlyWhenIdle = onlyIdle != 0
	if updated > 0 {
		p.UpdatedAt = time.Unix(updated, 0).UTC()
	}
	return p, nil
}

// UpsertOptimizerPolicy saves per-library AV1 optimization settings.
// Notes: When EncodeLocally is false and neither WorkerNodeIDs nor
// AllowRemoteWorkers is set (e.g. legacy callers constructing a zero-value
// struct), EncodeLocally defaults to true so local encoding stays enabled.
func (s *Store) UpsertOptimizerPolicy(ctx context.Context, p OptimizerPolicy) (OptimizerPolicy, error) {
	if p.Profile == "" {
		p.Profile = OptProfileVisualFirst
	}
	if p.ReplaceMode == "" {
		p.ReplaceMode = OptModeReplace
	}
	if p.MinSavingsPct <= 0 {
		p.MinSavingsPct = 20
	}
	if p.RetentionDays <= 0 {
		p.RetentionDays = 14
	}
	if !p.EncodeLocally && len(p.WorkerNodeIDs) == 0 && !p.AllowRemoteWorkers {
		p.EncodeLocally = true
	}
	if p.MinFreeGB < 0 {
		p.MinFreeGB = 0
	}
	if p.MaxThreads < 0 {
		p.MaxThreads = 0
	}
	workersJSON := "[]"
	if len(p.WorkerNodeIDs) > 0 {
		if b, err := json.Marshal(p.WorkerNodeIDs); err == nil {
			workersJSON = string(b)
		}
	}
	now := s.nowUnix()
	p.UpdatedAt = time.Unix(now, 0).UTC()
	_, err := s.mediaDB.ExecContext(ctx, `
		INSERT INTO optimizer_policies
			(library_id, enabled, profile, replace_mode, min_savings_pct, retention_days, allow_remote_workers,
			 encode_locally, worker_node_ids_json, policy_rev, policy_node,
			 archive_node_id, max_threads, only_on_ac, only_when_idle, min_free_gb, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(library_id) DO UPDATE SET
			enabled = excluded.enabled,
			profile = excluded.profile,
			replace_mode = excluded.replace_mode,
			min_savings_pct = excluded.min_savings_pct,
			retention_days = excluded.retention_days,
			allow_remote_workers = excluded.allow_remote_workers,
			encode_locally = excluded.encode_locally,
			worker_node_ids_json = excluded.worker_node_ids_json,
			policy_rev = excluded.policy_rev,
			policy_node = excluded.policy_node,
			archive_node_id = excluded.archive_node_id,
			max_threads = excluded.max_threads,
			only_on_ac = excluded.only_on_ac,
			only_when_idle = excluded.only_when_idle,
			min_free_gb = excluded.min_free_gb,
			updated_at = excluded.updated_at`,
		string(p.LibraryID), boolInt(p.Enabled), p.Profile, p.ReplaceMode,
		p.MinSavingsPct, p.RetentionDays, boolInt(p.AllowRemoteWorkers),
		boolInt(p.EncodeLocally), workersJSON, p.PolicyRev, string(p.PolicyNode),
		string(p.ArchiveNodeID), p.MaxThreads, boolInt(p.OnlyOnAC), boolInt(p.OnlyWhenIdle), p.MinFreeGB, now,
	)
	if err != nil {
		return OptimizerPolicy{}, err
	}
	_, _ = s.mediaDB.ExecContext(ctx, `UPDATE libraries SET av1_enabled = ?, updated_at = ? WHERE library_id = ?`,
		boolInt(p.Enabled), now, string(p.LibraryID))
	return p, nil
}

// CreateOptimizerJob inserts a new AV1 optimization job if srcFileID does not
// already have an active (non-terminal) job.
func (s *Store) CreateOptimizerJob(ctx context.Context, j OptimizerJob) (OptimizerJob, error) {
	if j.JobID == "" {
		j.JobID = string(identity.NewFileID())
	}
	if j.Stage == "" {
		j.Stage = "queued"
	}
	now := s.nowUnix()
	j.CreatedAt = time.Unix(now, 0).UTC()
	j.UpdatedAt = j.CreatedAt

	tx, err := s.mediaDB.BeginTx(ctx, nil)
	if err != nil {
		return OptimizerJob{}, err
	}
	defer tx.Rollback()

	var active int
	if err := tx.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM optimizer_jobs
		WHERE src_file_id = ? AND stage NOT IN ('completed', 'skipped', 'failed', 'restored')`,
		string(j.SrcFileID),
	).Scan(&active); err != nil {
		return OptimizerJob{}, err
	}
	if active > 0 {
		return OptimizerJob{}, ErrFileOptimizationLocked
	}

	_, err = tx.ExecContext(ctx, `
		INSERT INTO optimizer_jobs
			(job_id, library_id, media_id, src_edition_id, src_file_id, worker_node_id, encoder, stage,
			 quality_metric, quality_score, est_savings_pct, actual_savings_pct, out_quality_metric, out_quality_score,
			 orig_bytes, out_bytes, out_file_id, recovery_id, tmp_path, final_path, recovery_path, detail, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		j.JobID, string(j.LibraryID), string(j.MediaID), string(j.SrcEditionID), string(j.SrcFileID),
		string(j.WorkerNodeID), j.Encoder, j.Stage, j.QualityMetric, j.QualityScore, j.EstSavingsPct,
		j.ActualSavingsPct, j.OutQualityMetric, j.OutQualityScore,
		j.OrigBytes, j.OutBytes, string(j.OutFileID), j.RecoveryID, j.TmpPath, j.FinalPath, j.RecoveryPath,
		RedactLog(j.Detail), now, now,
	)
	if err != nil {
		if strings.Contains(err.Error(), "UNIQUE") {
			return OptimizerJob{}, ErrFileOptimizationLocked
		}
		return OptimizerJob{}, err
	}
	if err := tx.Commit(); err != nil {
		return OptimizerJob{}, err
	}
	return j, nil
}

// UpdateOptimizerJob updates stage, quality metrics, savings, and outputs for a job.
func (s *Store) UpdateOptimizerJob(ctx context.Context, j OptimizerJob) error {
	now := s.nowUnix()
	_, err := s.mediaDB.ExecContext(ctx, `
		UPDATE optimizer_jobs SET
			worker_node_id = ?, encoder = ?, stage = ?, quality_metric = ?, quality_score = ?,
			est_savings_pct = ?, actual_savings_pct = ?, out_quality_metric = ?, out_quality_score = ?,
			orig_bytes = ?, out_bytes = ?, out_file_id = ?, recovery_id = ?,
			tmp_path = ?, final_path = ?, recovery_path = ?, detail = ?, updated_at = ?
		WHERE job_id = ?`,
		string(j.WorkerNodeID), j.Encoder, j.Stage, j.QualityMetric, j.QualityScore,
		j.EstSavingsPct, j.ActualSavingsPct, j.OutQualityMetric, j.OutQualityScore,
		j.OrigBytes, j.OutBytes, string(j.OutFileID), j.RecoveryID,
		j.TmpPath, j.FinalPath, j.RecoveryPath, RedactLog(j.Detail), now, j.JobID,
	)
	return err
}

// ListOptimizerJobs returns recent AV1 optimization jobs ordered by updated_at desc.
func (s *Store) ListOptimizerJobs(ctx context.Context, limit int) ([]OptimizerJob, error) {
	return s.ListOptimizerJobsByLibrary(ctx, "", limit)
}

// ListOptimizerJobsByLibrary returns recent AV1 optimization jobs optionally
// filtered to libraryID, ordered by updated_at descending.
func (s *Store) ListOptimizerJobsByLibrary(ctx context.Context, libraryID identity.LibraryID, limit int) ([]OptimizerJob, error) {
	if limit <= 0 {
		limit = 50
	}
	var rows *sql.Rows
	var err error
	if libraryID == "" {
		rows, err = s.mediaDB.QueryContext(ctx, `
			SELECT job_id, library_id, media_id, src_edition_id, src_file_id, worker_node_id, encoder, stage,
			       quality_metric, quality_score, est_savings_pct, actual_savings_pct, out_quality_metric, out_quality_score,
			       orig_bytes, out_bytes, out_file_id, recovery_id, tmp_path, final_path, recovery_path, detail, created_at, updated_at
			FROM optimizer_jobs ORDER BY updated_at DESC LIMIT ?`, limit)
	} else {
		rows, err = s.mediaDB.QueryContext(ctx, `
			SELECT job_id, library_id, media_id, src_edition_id, src_file_id, worker_node_id, encoder, stage,
			       quality_metric, quality_score, est_savings_pct, actual_savings_pct, out_quality_metric, out_quality_score,
			       orig_bytes, out_bytes, out_file_id, recovery_id, tmp_path, final_path, recovery_path, detail, created_at, updated_at
			FROM optimizer_jobs WHERE library_id = ? ORDER BY updated_at DESC LIMIT ?`, string(libraryID), limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []OptimizerJob
	for rows.Next() {
		var j OptimizerJob
		var libID, medID, edID, srcID, workerID, outID string
		var created, updated int64
		if err := rows.Scan(&j.JobID, &libID, &medID, &edID, &srcID, &workerID, &j.Encoder, &j.Stage,
			&j.QualityMetric, &j.QualityScore, &j.EstSavingsPct, &j.ActualSavingsPct, &j.OutQualityMetric, &j.OutQualityScore,
			&j.OrigBytes, &j.OutBytes, &outID, &j.RecoveryID, &j.TmpPath, &j.FinalPath, &j.RecoveryPath, &j.Detail, &created, &updated); err != nil {
			return nil, err
		}
		j.LibraryID = identity.LibraryID(libID)
		j.MediaID = identity.MediaID(medID)
		j.SrcEditionID = identity.EditionID(edID)
		j.SrcFileID = identity.FileID(srcID)
		j.WorkerNodeID = identity.NodeID(workerID)
		j.OutFileID = identity.FileID(outID)
		j.CreatedAt = time.Unix(created, 0).UTC()
		j.UpdatedAt = time.Unix(updated, 0).UTC()
		out = append(out, j)
	}
	return out, rows.Err()
}

const optimizerRecoveryCols = `recovery_id, job_id, library_id, media_id, orig_file_id, replaced_by_file_id, orig_root_path, orig_rel_path, recovery_path, orig_sha256, orig_bytes, orig_codec, orig_container, orig_mtime_ns, replaced_rel_path, replaced_sha256, replaced_bytes, state, expires_at, restored_at, created_at`

func scanOptimizerRecovery(scan func(dest ...any) error) (OptimizerRecovery, error) {
	var r OptimizerRecovery
	var libID, medID, origID, repID string
	var exp, rest, created int64
	if err := scan(&r.RecoveryID, &r.JobID, &libID, &medID, &origID, &repID, &r.OrigRootPath, &r.OrigRelPath,
		&r.RecoveryPath, &r.OrigSHA256, &r.OrigBytes, &r.OrigCodec, &r.OrigContainer, &r.OrigMtimeNs,
		&r.ReplacedRelPath, &r.ReplacedSHA256, &r.ReplacedBytes, &r.State, &exp, &rest, &created); err != nil {
		return OptimizerRecovery{}, err
	}
	r.LibraryID = identity.LibraryID(libID)
	r.MediaID = identity.MediaID(medID)
	r.OrigFileID = identity.FileID(origID)
	r.ReplacedByFileID = identity.FileID(repID)
	if exp > 0 {
		r.ExpiresAt = time.Unix(exp, 0).UTC()
	}
	if rest > 0 {
		r.RestoredAt = time.Unix(rest, 0).UTC()
	}
	r.CreatedAt = time.Unix(created, 0).UTC()
	return r, nil
}

// RecordOptimizerRecovery persists a recovery-area entry for a replaced original file.
func (s *Store) RecordOptimizerRecovery(ctx context.Context, r OptimizerRecovery) (OptimizerRecovery, error) {
	if r.RecoveryID == "" {
		r.RecoveryID = string(identity.NewFileID())
	}
	if r.State == "" {
		r.State = "committed"
	}
	now := s.nowUnix()
	r.CreatedAt = time.Unix(now, 0).UTC()
	var exp int64
	if !r.ExpiresAt.IsZero() {
		exp = r.ExpiresAt.Unix()
	}
	_, err := s.mediaDB.ExecContext(ctx, `
		INSERT INTO optimizer_recovery
			(`+optimizerRecoveryCols+`)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?)
		ON CONFLICT (recovery_id) DO UPDATE SET
			replaced_by_file_id = excluded.replaced_by_file_id,
			recovery_path       = excluded.recovery_path,
			replaced_rel_path   = excluded.replaced_rel_path,
			replaced_sha256     = excluded.replaced_sha256,
			replaced_bytes      = excluded.replaced_bytes,
			state               = excluded.state`,
		r.RecoveryID, r.JobID, string(r.LibraryID), string(r.MediaID), string(r.OrigFileID), string(r.ReplacedByFileID),
		r.OrigRootPath, r.OrigRelPath, r.RecoveryPath, r.OrigSHA256, r.OrigBytes, r.OrigCodec, r.OrigContainer, r.OrigMtimeNs,
		r.ReplacedRelPath, r.ReplacedSHA256, r.ReplacedBytes, r.State, exp, now,
	)
	if err != nil {
		return OptimizerRecovery{}, err
	}
	return r, nil
}

// GetOptimizerRecovery returns one recovery record by ID.
func (s *Store) GetOptimizerRecovery(ctx context.Context, recoveryID string) (OptimizerRecovery, error) {
	return scanOptimizerRecovery(s.mediaDB.QueryRowContext(ctx, `SELECT `+optimizerRecoveryCols+` FROM optimizer_recovery WHERE recovery_id = ?`, recoveryID).Scan)
}

// ListActiveOptimizerRecoveries returns all committed or conflict
// (needs_attention), un-restored recovery entries so both normal backups and
// crash-recovery conflicts remain visible for user action.
func (s *Store) ListActiveOptimizerRecoveries(ctx context.Context) ([]OptimizerRecovery, error) {
	return s.ListActiveOptimizerRecoveriesByLibrary(ctx, "")
}

// ListActiveOptimizerRecoveriesByLibrary returns active (committed or
// needs_attention), un-restored recovery entries optionally scoped to libraryID.
func (s *Store) ListActiveOptimizerRecoveriesByLibrary(ctx context.Context, libraryID identity.LibraryID) ([]OptimizerRecovery, error) {
	var rows *sql.Rows
	var err error
	if libraryID == "" {
		rows, err = s.mediaDB.QueryContext(ctx, `
			SELECT `+optimizerRecoveryCols+`
			FROM optimizer_recovery WHERE restored_at = 0 AND state IN ('committed', 'needs_attention') ORDER BY created_at DESC`)
	} else {
		rows, err = s.mediaDB.QueryContext(ctx, `
			SELECT `+optimizerRecoveryCols+`
			FROM optimizer_recovery WHERE library_id = ? AND restored_at = 0 AND state IN ('committed', 'needs_attention') ORDER BY created_at DESC`, string(libraryID))
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []OptimizerRecovery
	for rows.Next() {
		r, err := scanOptimizerRecovery(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// MarkOptimizerJobStage updates a job's terminal stage and redacted detail by
// jobID (used by crash recovery to release stuck active-file locks).
func (s *Store) MarkOptimizerJobStage(ctx context.Context, jobID, stage, detail string) error {
	if jobID == "" {
		return nil
	}
	_, err := s.mediaDB.ExecContext(ctx, `
		UPDATE optimizer_jobs
		SET stage = ?, detail = ?, updated_at = ?
		WHERE job_id = ? AND stage NOT IN ('completed', 'skipped', 'failed', 'restored', 'rolled_back', 'cancelled')`,
		stage, RedactLog(detail), s.nowUnix(), jobID)
	return err
}

// ListPendingOptimizerRecoveries returns journaled recovery records left in an
// intermediate state (staging or orig_moved) after an unexpected crash.
func (s *Store) ListPendingOptimizerRecoveries(ctx context.Context) ([]OptimizerRecovery, error) {
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT `+optimizerRecoveryCols+`
		FROM optimizer_recovery WHERE restored_at = 0 AND state IN ('staging', 'orig_moved') ORDER BY created_at ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []OptimizerRecovery
	for rows.Next() {
		r, err := scanOptimizerRecovery(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// UpdateOptimizerRecoveryState transitions a recovery journal entry's state.
func (s *Store) UpdateOptimizerRecoveryState(ctx context.Context, recoveryID, state string) error {
	_, err := s.mediaDB.ExecContext(ctx, `UPDATE optimizer_recovery SET state = ? WHERE recovery_id = ?`, state, recoveryID)
	return err
}

// ListExpiredOptimizerRecoveries returns committed, un-restored recovery
// entries whose retention deadline has passed as of the store's clock.
// Notes: needs_attention conflict entries are never expired automatically.
func (s *Store) ListExpiredOptimizerRecoveries(ctx context.Context) ([]OptimizerRecovery, error) {
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT `+optimizerRecoveryCols+`
		FROM optimizer_recovery
		WHERE restored_at = 0 AND state = 'committed' AND expires_at > 0 AND expires_at <= ?
		ORDER BY expires_at ASC`, s.nowUnix())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []OptimizerRecovery
	for rows.Next() {
		r, err := scanOptimizerRecovery(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// MarkOptimizerRecoveryRestored marks a recovery entry and its job as restored.
func (s *Store) MarkOptimizerRecoveryRestored(ctx context.Context, recoveryID string) error {
	now := s.nowUnix()
	res, err := s.mediaDB.ExecContext(ctx, `UPDATE optimizer_recovery SET restored_at = ?, state = 'restored' WHERE recovery_id = ?`, now, recoveryID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return fmt.Errorf("storage: recovery %q not found", recoveryID)
	}
	_, _ = s.mediaDB.ExecContext(ctx, `UPDATE optimizer_jobs SET stage = 'restored', updated_at = ? WHERE recovery_id = ?`, now, recoveryID)
	return nil
}

// UpdateMediaFileAfterAV1 updates the media_file row's rel_path, codec, size,
// and SHA-256 content hash after a verified AV1 replacement or restore.
func (s *Store) UpdateMediaFileAfterAV1(ctx context.Context, fileID identity.FileID, relPath, codec string, sizeBytes int64, sha256Hex string) error {
	container := ""
	if strings.HasSuffix(strings.ToLower(relPath), ".mkv") {
		container = "mkv"
	} else if strings.HasSuffix(strings.ToLower(relPath), ".mp4") {
		container = "mp4"
	}
	return s.UpdateMediaFileAfterAV1Full(ctx, fileID, relPath, container, codec, sizeBytes, s.nowUnix()*int64(time.Second), sha256Hex, "", "")
}

// UpdateMediaFileAfterAV1Full updates the media_file row including container,
// mtime, file role, and optional derived-from lineage inside one statement.
func (s *Store) UpdateMediaFileAfterAV1Full(ctx context.Context, fileID identity.FileID, relPath, container, codec string, sizeBytes, mtimeNs int64, sha256Hex, fileRole string, derivedFrom identity.FileID) error {
	now := s.nowUnix()
	if mtimeNs <= 0 {
		mtimeNs = now * int64(time.Second)
	}
	res, err := s.mediaDB.ExecContext(ctx, `
		UPDATE media_files
		SET rel_path = ?,
		    container = CASE WHEN ? != '' THEN ? ELSE container END,
		    video_codec = ?,
		    size_bytes = ?,
		    content_hash = ?,
		    mtime_ns = ?,
		    file_role = CASE WHEN ? != '' THEN ? ELSE file_role END,
		    derived_from_file_id = CASE WHEN ? != '' THEN ? ELSE derived_from_file_id END,
		    updated_at = ?
		WHERE file_id = ?`,
		relPath, container, container, codec, sizeBytes, sha256Hex, mtimeNs,
		fileRole, fileRole, string(derivedFrom), string(derivedFrom), now, string(fileID),
	)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return sql.ErrNoRows
	}
	return nil
}
