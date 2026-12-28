package storage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
)

// Monotonic sync_seq_counters scopes in media.db.
const (
	SyncScopeLamport = "lamport"
	SyncScopeMeta    = "meta"
)

// SyncFileScope returns the per-library sync_seq_counters scope key for libID.
func SyncFileScope(libID identity.LibraryID) string {
	return "file:" + string(libID)
}

// Sync peer-library state machine values (matching #13 §3 and #14 §B.2).
const (
	SyncStateOff                 = "off"
	SyncStateAwaitingPeer        = "awaiting_peer"
	SyncStateAwaitingInitialPlan = "awaiting_initial_plan"
	SyncStateStreamOnly          = "stream_only"
	SyncStateOffline             = "offline"
	SyncStateInitialDedup        = "initial_dedup"
	SyncStateInitialSync         = "initial_sync"
	SyncStateSyncing             = "syncing"
	SyncStatePaused              = "paused"
	SyncStatePausedWarning       = "paused_warning"
	SyncStateConflict            = "conflict"
	SyncStateError               = "error"
	SyncStateIdle                = "idle"
)

// Sync library guard reason codes (matching #14 §A.1).
const (
	GuardReasonLibraryRemoved  = "library_removed"
	GuardReasonRootMissing     = "root_missing"
	GuardReasonRootIOError     = "root_io_error"
	GuardReasonRootPermission  = "root_permission"
	GuardReasonRootEmptyMount  = "root_empty_mount"
	GuardReasonMassDeleteGuard = "mass_delete_guard"
)

// Initial sync mode and alternate-encode diff policy constants.
const (
	InitialSyncModeMerge    = "merge"
	InitialSyncModeBaseline = "baseline"

	EncodeDiffRetainLocal  = "keep_each_local"
	EncodeDiffPreferAV1    = "prefer_av1"
	EncodeDiffPreferLocal  = "prefer_local"
	EncodeDiffPreferRemote = "prefer_remote"
	EncodeDiffKeepBoth     = "keep_both"

	DeferredReasonEncodeDiffKeepLocal = "encode_diff_keep_local"
)

// ErrMobileSyncUnsupported reports that a caller attempted to enable full
// bidirectional file sync on a paired mobile peer.
var ErrMobileSyncUnsupported = errors.New("storage: mobile peers cannot use full sync mode")

// LibraryRoot captures one registered root folder row from library_roots
// including its device-local mount marker and health metadata.
type LibraryRoot struct {
	LibraryID     identity.LibraryID `json:"libraryId"`
	RootPath      string             `json:"rootPath"`
	Available     bool               `json:"available"`
	RootToken     string             `json:"rootToken,omitempty"`
	MarkerPresent bool               `json:"markerPresent"`
	LastHealthyAt time.Time          `json:"lastHealthyAt,omitempty"`
}

// SyncMediaFile pairs an identity.MediaFile with its v10 sync tracking and
// AV1 derivation lineage columns.
type SyncMediaFile struct {
	identity.MediaFile
	SyncFileID            string          `json:"syncFileId"`
	FastHash              string          `json:"fastHash,omitempty"`
	PathRev               int64           `json:"pathRev"`
	PathNode              identity.NodeID `json:"pathNode,omitempty"`
	ContentRev            int64           `json:"contentRev"`
	ContentNode           identity.NodeID `json:"contentNode,omitempty"`
	MissingStreak         int             `json:"missingStreak"`
	MissingReason         string          `json:"missingReason,omitempty"`
	SyncSeq               int64           `json:"syncSeq"`
	DerivedFromSHA256     string          `json:"derivedFromSha256,omitempty"`
	DerivedFromSyncFileID string          `json:"derivedFromSyncFileId,omitempty"`
}

// SyncFileTombstone records a deletion tombstone for a synced media file
// without retaining a soft-deleted row in media_files.
type SyncFileTombstone struct {
	LibraryID       identity.LibraryID `json:"libraryId"`
	SyncFileID      string             `json:"syncFileId"`
	MediaID         identity.MediaID   `json:"mediaId,omitempty"`
	EditionID       identity.EditionID `json:"editionId,omitempty"`
	LastRelPath     string             `json:"lastRelPath,omitempty"`
	LastContentHash string             `json:"lastContentHash,omitempty"`
	DeletedRev      int64              `json:"deletedRev"`
	DeletedNode     identity.NodeID    `json:"deletedNode,omitempty"`
	DeletedAt       time.Time          `json:"deletedAt"`
	SyncSeq         int64              `json:"syncSeq"`
}

// MediaSidecar tracks one companion file (nfo, subtitle, or cover) linked to a
// synced media file.
type MediaSidecar struct {
	LibraryID   identity.LibraryID `json:"libraryId"`
	SyncFileID  string             `json:"syncFileId"`
	Kind        string             `json:"kind"` // "nfo", "subtitle", "cover"
	RelPath     string             `json:"relPath"`
	ContentHash string             `json:"contentHash,omitempty"`
	SizeBytes   int64              `json:"sizeBytes"`
	MtimeNs     int64              `json:"mtimeNs"`
	Rev         int64              `json:"rev"`
	NodeID      identity.NodeID    `json:"nodeId,omitempty"`
	Deleted     bool               `json:"deleted"`
	SyncSeq     int64              `json:"syncSeq"`
}

// WorkSyncMeta holds the sync-tracking columns stored on works.
type WorkSyncMeta struct {
	MediaID      identity.MediaID `json:"mediaId"`
	MetadataNode identity.NodeID  `json:"metadataNode,omitempty"`
	SyncSeq      int64            `json:"syncSeq"`
}

// WorkFieldRev stores the per-field LWW revision metadata for one work field.
type WorkFieldRev struct {
	MediaID    identity.MediaID `json:"mediaId"`
	FieldName  string           `json:"fieldName"`
	LogicalRev int64            `json:"logicalRev"`
	NodeID     identity.NodeID  `json:"nodeId,omitempty"`
	Source     string           `json:"source"` // "user", "fetch", "import"
	UpdatedAt  time.Time        `json:"updatedAt"`
}

// FieldLockRecord is a full field_locks row including sync revision and
// unlock tombstone state.
type FieldLockRecord struct {
	MediaID    identity.MediaID `json:"mediaId"`
	FieldName  string           `json:"fieldName"`
	LockedBy   string           `json:"lockedBy"`
	LockedAt   time.Time        `json:"lockedAt"`
	LogicalRev int64            `json:"logicalRev"`
	NodeID     identity.NodeID  `json:"nodeId,omitempty"`
	Deleted    bool             `json:"deleted"`
}

// EditionSyncRecord pairs an identity.Edition with its sync revision and
// soft-delete tombstone metadata.
type EditionSyncRecord struct {
	identity.Edition
	LogicalRev int64           `json:"logicalRev"`
	NodeID     identity.NodeID `json:"nodeId,omitempty"`
	Deleted    bool            `json:"deleted"`
	UpdatedAt  time.Time       `json:"updatedAt"`
}

// PerformerAvatarMeta holds a performer's synced avatar asset and LWW revision.
type PerformerAvatarMeta struct {
	PerformerID string          `json:"performerId"`
	Name        string          `json:"name"`
	AvatarAsset string          `json:"avatarAsset"`
	AvatarRev   int64           `json:"avatarRev"`
	AvatarNode  identity.NodeID `json:"avatarNode,omitempty"`
}

// SyncPeerLibraryState persists the device-local per-(peer, library) sync
// state machine, cursors, pause warning metadata, and initial-sync plan.
type SyncPeerLibraryState struct {
	NodeID                identity.NodeID    `json:"nodeId"`
	LibraryID             identity.LibraryID `json:"libraryId"`
	RemoteLibraryID       identity.LibraryID `json:"remoteLibraryId,omitempty"`
	State                 string             `json:"state"`
	LastFileSeq           int64              `json:"lastFileSeq"`
	LastMetaSeq           int64              `json:"lastMetaSeq"`
	LastRemotePermVer     int64              `json:"lastRemotePermVer"`
	LastPolicyRevSeen     int64              `json:"lastPolicyRevSeen"`
	InitialDedupDone      bool               `json:"initialDedupDone"`
	PendingFiles          int                `json:"pendingFiles"`
	PendingBytes          int64              `json:"pendingBytes"`
	TransferredBytes      int64              `json:"transferredBytes"`
	DedupLinkedFiles      int                `json:"dedupLinkedFiles"`
	ConflictCount         int                `json:"conflictCount"`
	LastError             string             `json:"lastError,omitempty"`
	LastSyncAt            time.Time          `json:"lastSyncAt,omitempty"`
	UpdatedAt             time.Time          `json:"updatedAt,omitempty"`
	PauseReason           string             `json:"pauseReason,omitempty"`
	PauseOriginNodeID     identity.NodeID    `json:"pauseOriginNodeId,omitempty"`
	PauseGuardRev         int64              `json:"pauseGuardRev,omitempty"`
	InitialMode           string             `json:"initialMode"`
	InitialBaselineNodeID identity.NodeID    `json:"initialBaselineNodeId,omitempty"`
	InitialPlanID         string             `json:"initialPlanId,omitempty"`
	InitialPlanHash       string             `json:"initialPlanHash,omitempty"`
	InitialPlanJSON       string             `json:"initialPlanJson,omitempty"`
	InitialPlanExpiresAt  time.Time          `json:"initialPlanExpiresAt,omitempty"`
	EncodeDiffPolicy      string             `json:"encodeDiffPolicy"`
}

// SyncDeferredOp records a deferred sync file operation (download, move,
// delete, sidecar) awaiting retry or manual conflict resolution.
type SyncDeferredOp struct {
	LibraryID   identity.LibraryID `json:"libraryId"`
	SyncFileID  string             `json:"syncFileId"`
	PeerNodeID  identity.NodeID    `json:"peerNodeId,omitempty"`
	OpKind      string             `json:"opKind"` // "download", "move", "delete", "sidecar"
	PayloadJSON string             `json:"payloadJson"`
	Reason      string             `json:"reason"`
	Attempts    int                `json:"attempts"`
	NextRetryAt time.Time          `json:"nextRetryAt,omitempty"`
	CreatedAt   time.Time          `json:"createdAt"`
	UpdatedAt   time.Time          `json:"updatedAt"`
}

// SyncRecoveryRecord tracks a local file moved into .media-recovery/sync/ due
// to remote delete, replacement, baseline prune, or conflict resolution.
type SyncRecoveryRecord struct {
	RecoveryID   string             `json:"recoveryId"`
	LibraryID    identity.LibraryID `json:"libraryId"`
	SyncFileID   string             `json:"syncFileId,omitempty"`
	MediaID      identity.MediaID   `json:"mediaId,omitempty"`
	EditionID    identity.EditionID `json:"editionId,omitempty"`
	Reason       string             `json:"reason"`
	SourceNodeID identity.NodeID    `json:"sourceNodeId,omitempty"`
	OrigRootPath string             `json:"origRootPath"`
	OrigRelPath  string             `json:"origRelPath"`
	RecoveryPath string             `json:"recoveryPath"`
	OrigSHA256   string             `json:"origSha256,omitempty"`
	OrigBytes    int64              `json:"origBytes"`
	OrigMetaJSON string             `json:"origMetaJson,omitempty"`
	State        string             `json:"state"` // "committed", "restored", "expired", "needs_attention"
	ExpiresAt    time.Time          `json:"expiresAt,omitempty"`
	RestoredAt   time.Time          `json:"restoredAt,omitempty"`
	CreatedAt    time.Time          `json:"createdAt"`
}

// SyncMoveJournalEntry persists one two-phase local file move (used for swap
// cycles and crash-safe rename recovery).
type SyncMoveJournalEntry struct {
	OpID        string             `json:"opId"`
	LibraryID   identity.LibraryID `json:"libraryId"`
	SyncFileID  string             `json:"syncFileId,omitempty"`
	RootPath    string             `json:"rootPath"`
	SrcRel      string             `json:"srcRel"`
	TmpRel      string             `json:"tmpRel,omitempty"`
	DstRel      string             `json:"dstRel"`
	ContentHash string             `json:"contentHash,omitempty"`
	Stage       string             `json:"stage"` // "to_tmp", "to_dst", "done", "rolled_back"
	CreatedAt   time.Time          `json:"createdAt"`
}

// SyncPeerBinding snapshots one peer's sync binding inside sync_library_guards
// before DELETE FROM libraries cascades away peer_library_permissions.
type SyncPeerBinding struct {
	NodeID          identity.NodeID    `json:"nodeId"`
	RemoteLibraryID identity.LibraryID `json:"remoteLibraryId,omitempty"`
	SyncGroupID     string             `json:"syncGroupId,omitempty"`
}

// SyncLibraryGuard persists a library-level pause warning (root error, mass
// delete, or removed library). It deliberately has no FK to libraries so it
// survives DELETE FROM libraries.
type SyncLibraryGuard struct {
	LibraryID        identity.LibraryID `json:"libraryId"`
	SyncGroupID      string             `json:"syncGroupId,omitempty"`
	LibraryName      string             `json:"libraryName"`
	Paused           bool               `json:"paused"`
	Reason           string             `json:"reason"`
	DetailCode       string             `json:"detailCode,omitempty"`
	OriginNodeID     identity.NodeID    `json:"originNodeId,omitempty"`
	Detail           string             `json:"detail,omitempty"`
	AffectedRootHash string             `json:"affectedRootHash,omitempty"`
	ExpectedFiles    int                `json:"expectedFiles"`
	ObservedMissing  int                `json:"observedMissing"`
	TrippedAt        time.Time          `json:"trippedAt,omitempty"`
	ResumedAt        time.Time          `json:"resumedAt,omitempty"`
	GuardRev         int64              `json:"guardRev"`
	PeerBindings     []SyncPeerBinding  `json:"peerBindings"`
}

// LibraryFetchProvider records a per-library override for one fetch provider.
type LibraryFetchProvider struct {
	LibraryID  identity.LibraryID `json:"libraryId"`
	ProviderID string             `json:"providerId"`
	Enabled    bool               `json:"enabled"`
	Priority   int                `json:"priority"`
	UpdatedAt  time.Time          `json:"updatedAt,omitempty"`
}

// SidecarPathHash returns the canonical 32-char lowercase hex SHA-256 prefix
// of a normalized forward-slash relative sidecar path used on peer API routes.
func SidecarPathHash(relPath string) string {
	clean := filepath.ToSlash(filepath.Clean(relPath))
	sum := sha256.Sum256([]byte(clean))
	return hex.EncodeToString(sum[:16])
}

func lwwWins(inRev int64, inNode string, curRev int64, curNode string) bool {
	return inRev > curRev || (inRev == curRev && inNode > curNode)
}

func nextSyncSeqTx(ctx context.Context, tx *sql.Tx, scope string) (int64, error) {
	var seq int64
	err := tx.QueryRowContext(ctx, `
		INSERT INTO sync_seq_counters (scope, seq) VALUES (?, 1)
		ON CONFLICT (scope) DO UPDATE SET seq = sync_seq_counters.seq + 1
		RETURNING seq`, scope).Scan(&seq)
	return seq, err
}

// NextSyncSeq atomically increments and returns the monotonic counter for scope.
func (s *Store) NextSyncSeq(ctx context.Context, scope string) (int64, error) {
	tx, err := s.mediaDB.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	seq, err := nextSyncSeqTx(ctx, tx, scope)
	if err != nil {
		return 0, err
	}
	return seq, tx.Commit()
}

// CurrentSyncSeq returns the current counter value for scope (0 if unseen).
func (s *Store) CurrentSyncSeq(ctx context.Context, scope string) (int64, error) {
	var seq int64
	err := s.mediaDB.QueryRowContext(ctx, `SELECT seq FROM sync_seq_counters WHERE scope = ?`, scope).Scan(&seq)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return seq, err
}

// ObserveSyncSeq raises scope's counter to at least observedSeq without
// advancing it when already greater or equal, and returns the resulting value.
func (s *Store) ObserveSyncSeq(ctx context.Context, scope string, observedSeq int64) (int64, error) {
	if observedSeq < 0 {
		observedSeq = 0
	}
	var seq int64
	err := s.mediaDB.QueryRowContext(ctx, `
		INSERT INTO sync_seq_counters (scope, seq) VALUES (?, ?)
		ON CONFLICT (scope) DO UPDATE SET seq = MAX(sync_seq_counters.seq, excluded.seq)
		RETURNING seq`, scope, observedSeq).Scan(&seq)
	return seq, err
}

// NextLamport advances the global Lamport clock to MAX(current, minRev) + 1
// and returns the new monotonic revision.
func (s *Store) NextLamport(ctx context.Context, minRev int64) (int64, error) {
	if minRev < 0 {
		minRev = 0
	}
	var seq int64
	err := s.mediaDB.QueryRowContext(ctx, `
		INSERT INTO sync_seq_counters (scope, seq) VALUES (?, ? + 1)
		ON CONFLICT (scope) DO UPDATE SET seq = MAX(sync_seq_counters.seq, ?) + 1
		RETURNING seq`, SyncScopeLamport, minRev, minRev).Scan(&seq)
	return seq, err
}

// ListLibraryRoots returns all root rows (including device-local marker and
// health metadata) registered for libraryID.
func (s *Store) ListLibraryRoots(ctx context.Context, libraryID identity.LibraryID) ([]LibraryRoot, error) {
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT library_id, root_path, available, root_token, marker_present, last_healthy_at
		FROM library_roots WHERE library_id = ? ORDER BY root_path ASC`, string(libraryID))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []LibraryRoot
	for rows.Next() {
		var r LibraryRoot
		var avail, marker int
		var healthy int64
		if err := rows.Scan(&r.LibraryID, &r.RootPath, &avail, &r.RootToken, &marker, &healthy); err != nil {
			return nil, err
		}
		r.Available = avail != 0
		r.MarkerPresent = marker != 0
		if healthy > 0 {
			r.LastHealthyAt = time.Unix(healthy, 0).UTC()
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// UpdateLibraryRootMarker updates the stored .media-root-id token, presence
// flag, and last healthy timestamp for one (libraryID, rootPath) row.
func (s *Store) UpdateLibraryRootMarker(ctx context.Context, libraryID identity.LibraryID, rootPath, token string, present bool, lastHealthyAt time.Time) error {
	clean := filepath.Clean(rootPath)
	var healthy int64
	if !lastHealthyAt.IsZero() {
		healthy = lastHealthyAt.UTC().Unix()
	}
	res, err := s.mediaDB.ExecContext(ctx, `
		UPDATE library_roots
		SET root_token = ?, marker_present = ?,
		    last_healthy_at = CASE WHEN ? > 0 THEN ? ELSE last_healthy_at END
		WHERE library_id = ? AND root_path = ?`,
		token, boolInt(present), healthy, healthy, string(libraryID), clean)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return sql.ErrNoRows
	}
	return nil
}

// UpdateLibrarySettings updates a library's sync-scoped configuration and
// revision fields (name, organize options, fetch scope/mode, AV1 toggle,
// sync_group_id, and organize/policy revisions) explicitly.
func (s *Store) UpdateLibrarySettings(ctx context.Context, lib Library) (Library, error) {
	if !identity.ValidID(string(lib.LibraryID)) {
		return Library{}, fmt.Errorf("storage: invalid libraryID %q", lib.LibraryID)
	}
	if lib.Mode == "" {
		lib.Mode = ModeIndexOnly
	}
	if lib.FetchSourceScope == "" {
		lib.FetchSourceScope = "default"
	}
	if lib.FetchMode == "" {
		lib.FetchMode = "missing"
	}
	res, err := s.mediaDB.ExecContext(ctx, `
		UPDATE libraries
		SET name = ?, mode = ?,
		    organize_confirmed = CASE WHEN ? = 'organize' THEN organize_confirmed ELSE 0 END,
		    organize_confirm_changes = ?,
		    path_template = ?, unknown_year_label = ?, missing_code_folder = ?, part_format = ?, auto_fetch = ?, backup_mode = ?, av1_enabled = ?,
		    sync_group_id = ?, organize_template_rev = ?, organize_template_node = ?,
		    move_sidecars = ?, sanitize_filenames = ?, fetch_source_scope = ?, fetch_mode = ?,
		    policy_rev = ?, policy_node = ?, updated_at = ?
		WHERE library_id = ?`,
		lib.Name, lib.Mode, lib.Mode, boolInt(lib.OrganizeConfirmChanges), lib.PathTemplate, strings.TrimSpace(lib.UnknownYearLabel), strings.TrimSpace(lib.MissingCodeFolder), strings.TrimSpace(lib.PartFormat), boolInt(lib.AutoFetch), lib.BackupMode, boolInt(lib.AV1Enabled),
		lib.SyncGroupID, lib.OrganizeTemplateRev, string(lib.OrganizeTemplateNode),
		boolInt(lib.MoveSidecars), boolInt(lib.SanitizeFilenames), lib.FetchSourceScope, lib.FetchMode,
		lib.PolicyRev, string(lib.PolicyNode), s.nowUnix(), string(lib.LibraryID))
	if err != nil {
		return Library{}, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return Library{}, sql.ErrNoRows
	}
	return s.GetLibrary(ctx, lib.LibraryID)
}

// SetLibraryOrganizeConfirmed marks whether libraryID has formally entered
// Organize mode on this device via an explicit successful Apply.
// Notes: Switching a library back to ModeIndexOnly clears this flag so preview
// toggles never write sidecars without an explicit Apply.
func (s *Store) SetLibraryOrganizeConfirmed(ctx context.Context, libraryID identity.LibraryID, confirmed bool) error {
	if !identity.ValidID(string(libraryID)) {
		return fmt.Errorf("storage: invalid libraryID %q", libraryID)
	}
	res, err := s.mediaDB.ExecContext(ctx, `
		UPDATE libraries SET organize_confirmed = ?, updated_at = ? WHERE library_id = ?`,
		boolInt(confirmed), s.nowUnix(), string(libraryID),
	)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return sql.ErrNoRows
	}
	return nil
}

// AssetNeedsLocalCache reports whether assetName must remain inside
// <dataDir>/assets/ because a performer/studio references it, or at least one
// work referencing it as cover_asset has an available file outside a formally
// organized library (or lacks an available file inside one).
func (s *Store) AssetNeedsLocalCache(ctx context.Context, assetName string) (bool, error) {
	var cnt int
	if err := s.mediaDB.QueryRowContext(ctx, `
		SELECT
			(SELECT COUNT(*) FROM performers WHERE avatar_asset = ?) +
			(SELECT COUNT(*) FROM studios WHERE logo_asset = ?) +
			(SELECT COUNT(*) FROM works w
			 WHERE w.cover_asset = ?
			   AND (
				   NOT EXISTS (
					   SELECT 1 FROM media_files mf
					   JOIN libraries l ON l.library_id = mf.library_id
					   WHERE mf.media_id = w.media_id
						 AND mf.available = 1
						 AND mf.file_role != 'offline_cache'
						 AND l.mode = 'organize'
						 AND l.organize_confirmed = 1
				   )
				   OR EXISTS (
					   SELECT 1 FROM media_files mf
					   JOIN libraries l ON l.library_id = mf.library_id
					   WHERE mf.media_id = w.media_id
						 AND mf.available = 1
						 AND mf.file_role != 'offline_cache'
						 AND NOT (l.mode = 'organize' AND l.organize_confirmed = 1)
				   )
			   ))`,
		assetName, assetName, assetName,
	).Scan(&cnt); err != nil {
		return true, err
	}
	return cnt > 0, nil
}

// ListWorkIDsByCoverAsset returns all work MediaIDs referencing assetName.
func (s *Store) ListWorkIDsByCoverAsset(ctx context.Context, assetName string) ([]identity.MediaID, error) {
	rows, err := s.mediaDB.QueryContext(ctx, `SELECT media_id FROM works WHERE cover_asset = ? ORDER BY media_id ASC`, assetName)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []identity.MediaID
	for rows.Next() {
		var id string
		if rows.Scan(&id) == nil && id != "" {
			out = append(out, identity.MediaID(id))
		}
	}
	return out, rows.Err()
}

// SetLibrarySyncGroup sets libraries.sync_group_id and propagates it to active
// local catalog_entries for libraryID in catalog.db.
func (s *Store) SetLibrarySyncGroup(ctx context.Context, libraryID identity.LibraryID, syncGroupID string) error {
	res, err := s.mediaDB.ExecContext(ctx, `UPDATE libraries SET sync_group_id = ?, updated_at = ? WHERE library_id = ?`,
		syncGroupID, s.nowUnix(), string(libraryID))
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return sql.ErrNoRows
	}
	tx, err := s.catalogDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `
		UPDATE catalog_entries SET sync_group_id = ?, updated_at = ?
		WHERE node_id = ? AND library_id = ?`,
		syncGroupID, s.nowUnix(), string(s.localNode), string(libraryID)); err != nil {
		return err
	}
	return tx.Commit()
}

const syncMediaFileCols = mediaFileCols + `, sync_file_id, fast_hash, path_rev, path_node, content_rev, content_node, missing_streak, missing_reason, sync_seq, derived_from_sha256, derived_from_sync_file_id`

func (s *Store) scanSyncMediaFile(scan func(dest ...any) error) (SyncMediaFile, error) {
	var f SyncMediaFile
	var avail int
	var upd int64
	var pathNode, contentNode string
	if err := scan(
		&f.FileID, &f.MediaID, &f.EditionID, &f.LibraryID, &f.RootPath, &f.RelPath,
		&f.ContentHash, &f.SizeBytes, &f.MtimeNs, &f.DurationMs, &f.VideoCodec, &f.AudioCodec,
		&f.Container, &f.Width, &f.Height, &f.OriginFileID, &f.OriginNodeID,
		&f.DerivedFromFileID, &f.FileRole, &f.PartNumber, &avail, &upd, &f.UnitKind, &f.UnitIndex,
		&f.SyncFileID, &f.FastHash, &f.PathRev, &pathNode, &f.ContentRev, &contentNode,
		&f.MissingStreak, &f.MissingReason, &f.SyncSeq, &f.DerivedFromSHA256, &f.DerivedFromSyncFileID,
	); err != nil {
		return SyncMediaFile{}, err
	}
	if f.FileRole == "" {
		f.FileRole = identity.FileRoleOriginal
	}
	f.NodeID = s.localNode
	f.Available = avail != 0
	if upd > 0 {
		f.UpdatedAt = time.Unix(upd, 0).UTC()
	}
	f.PathNode = identity.NodeID(pathNode)
	f.ContentNode = identity.NodeID(contentNode)
	return f, nil
}

// GetSyncMediaFile loads one media_files row including its sync columns by FileID.
func (s *Store) GetSyncMediaFile(ctx context.Context, fileID identity.FileID) (SyncMediaFile, error) {
	if !identity.ValidID(string(fileID)) {
		return SyncMediaFile{}, fmt.Errorf("storage: invalid fileID %q", fileID)
	}
	return s.scanSyncMediaFile(s.mediaDB.QueryRowContext(ctx, `SELECT `+syncMediaFileCols+` FROM media_files WHERE file_id = ?`, string(fileID)).Scan)
}

// GetSyncMediaFileBySyncID looks up one media_files row by (libraryID, syncFileID).
func (s *Store) GetSyncMediaFileBySyncID(ctx context.Context, libraryID identity.LibraryID, syncFileID string) (SyncMediaFile, bool, error) {
	if syncFileID == "" {
		return SyncMediaFile{}, false, nil
	}
	f, err := s.scanSyncMediaFile(s.mediaDB.QueryRowContext(ctx, `
		SELECT `+syncMediaFileCols+` FROM media_files WHERE library_id = ? AND sync_file_id = ?`,
		string(libraryID), syncFileID).Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return SyncMediaFile{}, false, nil
	}
	if err != nil {
		return SyncMediaFile{}, false, err
	}
	return f, true, nil
}

// ListUnavailableMediaFiles returns all non-offline-cache media_files rows
// with available = 0 (optionally scoped to libraryID), ordered deterministically
// by library, media, and file ID.
func (s *Store) ListUnavailableMediaFiles(ctx context.Context, libraryID identity.LibraryID) ([]SyncMediaFile, error) {
	query := `SELECT ` + syncMediaFileCols + ` FROM media_files WHERE available = 0 AND file_role != ?`
	args := []any{identity.FileRoleOfflineCache}
	if libraryID != "" {
		query += ` AND library_id = ?`
		args = append(args, string(libraryID))
	}
	query += ` ORDER BY library_id ASC, media_id ASC, file_id ASC`
	rows, err := s.mediaDB.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []SyncMediaFile
	for rows.Next() {
		f, err := s.scanSyncMediaFile(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	return out, rows.Err()
}

// ListLibrarySyncFiles returns all non-offline-cache media_files rows in
// libraryID with sync columns, ordered by sync_file_id.
func (s *Store) ListLibrarySyncFiles(ctx context.Context, libraryID identity.LibraryID) ([]SyncMediaFile, error) {
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT `+syncMediaFileCols+` FROM media_files
		WHERE library_id = ? AND file_role != ?
		ORDER BY sync_file_id ASC, file_id ASC`,
		string(libraryID), identity.FileRoleOfflineCache)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []SyncMediaFile
	for rows.Next() {
		f, err := s.scanSyncMediaFile(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	return out, rows.Err()
}

// ListSyncFilesPage returns a keyset-paginated slice of media_files in
// libraryID ordered by sync_file_id ascending (for #20 fingerprint-index RPCs).
func (s *Store) ListSyncFilesPage(ctx context.Context, libraryID identity.LibraryID, afterSyncFileID string, limit int) ([]SyncMediaFile, bool, error) {
	if limit <= 0 || limit > 1000 {
		limit = 1000
	}
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT `+syncMediaFileCols+` FROM media_files
		WHERE library_id = ? AND file_role != ? AND sync_file_id != '' AND sync_file_id > ?
		ORDER BY sync_file_id ASC
		LIMIT ?`,
		string(libraryID), identity.FileRoleOfflineCache, afterSyncFileID, limit+1)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	var out []SyncMediaFile
	for rows.Next() {
		f, err := s.scanSyncMediaFile(rows.Scan)
		if err != nil {
			return nil, false, err
		}
		out = append(out, f)
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	hasMore := false
	if len(out) > limit {
		hasMore = true
		out = out[:limit]
	}
	return out, hasMore, nil
}

// AddMediaFileWithSyncMeta upserts a media_files row and its sync metadata
// (sync_file_id, fast_hash, path/content revisions and nodes, and optional
// per-library sync_seq) atomically in one transaction so concurrent readers
// never observe a transient file_id-derived sync_file_id or zero sync_seq.
// Inputs: ctx, media file fields, sync metadata fields, and bumpSeq.
// Returns: the persisted MediaFile, assigned sync_seq, or an error.
func (s *Store) AddMediaFileWithSyncMeta(ctx context.Context, f identity.MediaFile, syncFileID, fastHash string, pathRev int64, pathNode identity.NodeID, contentRev int64, contentNode identity.NodeID, bumpSeq bool) (identity.MediaFile, int64, error) {
	tx, err := s.mediaDB.BeginTx(ctx, nil)
	if err != nil {
		return identity.MediaFile{}, 0, err
	}
	defer tx.Rollback()
	fileID, err := s.upsertMediaFileTx(ctx, tx, f, syncFileID)
	if err != nil {
		return identity.MediaFile{}, 0, err
	}
	seq, err := s.updateMediaFileSyncMetaTx(ctx, tx, fileID, syncFileID, fastHash, pathRev, pathNode, contentRev, contentNode, bumpSeq)
	if err != nil {
		return identity.MediaFile{}, 0, err
	}
	if err := tx.Commit(); err != nil {
		return identity.MediaFile{}, 0, err
	}
	saved, err := s.GetMediaFile(ctx, fileID)
	if err != nil {
		return identity.MediaFile{}, 0, err
	}
	return saved, seq, nil
}

// UpdateMediaFileSyncMeta updates a file's sync_file_id, fast_hash, path/content
// revisions and nodes, and optionally assigns a fresh per-library sync_seq.
func (s *Store) UpdateMediaFileSyncMeta(ctx context.Context, fileID identity.FileID, syncFileID, fastHash string, pathRev int64, pathNode identity.NodeID, contentRev int64, contentNode identity.NodeID, bumpSeq bool) (int64, error) {
	tx, err := s.mediaDB.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	seq, err := s.updateMediaFileSyncMetaTx(ctx, tx, fileID, syncFileID, fastHash, pathRev, pathNode, contentRev, contentNode, bumpSeq)
	if err != nil {
		return 0, err
	}
	return seq, tx.Commit()
}

func (s *Store) updateMediaFileSyncMetaTx(ctx context.Context, tx *sql.Tx, fileID identity.FileID, syncFileID, fastHash string, pathRev int64, pathNode identity.NodeID, contentRev int64, contentNode identity.NodeID, bumpSeq bool) (int64, error) {
	var libID string
	var seq int64
	if err := tx.QueryRowContext(ctx, `SELECT library_id, sync_seq FROM media_files WHERE file_id = ?`, string(fileID)).Scan(&libID, &seq); err != nil {
		return 0, err
	}
	if bumpSeq {
		var err error
		seq, err = nextSyncSeqTx(ctx, tx, SyncFileScope(identity.LibraryID(libID)))
		if err != nil {
			return 0, err
		}
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE media_files
		SET sync_file_id = CASE WHEN ? != '' THEN ? ELSE sync_file_id END,
		    fast_hash    = CASE WHEN ? != '' THEN ? ELSE fast_hash END,
		    path_rev     = ?,
		    path_node    = ?,
		    content_rev  = ?,
		    content_node = ?,
		    sync_seq     = ?,
		    updated_at   = ?
		WHERE file_id = ?`,
		syncFileID, syncFileID, fastHash, fastHash,
		pathRev, string(pathNode), contentRev, string(contentNode),
		seq, s.nowUnix(), string(fileID)); err != nil {
		return 0, err
	}
	return seq, nil
}

// UpdateMediaFileFastHash persists a computed fast head/tail fingerprint on fileID.
func (s *Store) UpdateMediaFileFastHash(ctx context.Context, fileID identity.FileID, fastHash string) error {
	_, err := s.mediaDB.ExecContext(ctx, `UPDATE media_files SET fast_hash = ? WHERE file_id = ?`, fastHash, string(fileID))
	return err
}

// UpdateMediaFileContentHash persists a computed full SHA-256 hash on fileID.
func (s *Store) UpdateMediaFileContentHash(ctx context.Context, fileID identity.FileID, contentHash string) error {
	_, err := s.mediaDB.ExecContext(ctx, `UPDATE media_files SET content_hash = ? WHERE file_id = ?`, contentHash, string(fileID))
	return err
}

// UpdateMediaFileMissingState updates missing_streak and missing_reason on fileID.
func (s *Store) UpdateMediaFileMissingState(ctx context.Context, fileID identity.FileID, streak int, reason string) error {
	_, err := s.mediaDB.ExecContext(ctx, `UPDATE media_files SET missing_streak = ?, missing_reason = ? WHERE file_id = ?`,
		streak, reason, string(fileID))
	return err
}

// SetMediaFileDerivedLineage persists or clears the #23 derivation lineage
// (derived_from_sha256 and derived_from_sync_file_id) on fileID so AV1
// replacements are recognized across synced peers without duplicating the
// superseded original. Pass empty strings to clear lineage on restore.
func (s *Store) SetMediaFileDerivedLineage(ctx context.Context, fileID identity.FileID, origSHA256, origSyncFileID string) error {
	res, err := s.mediaDB.ExecContext(ctx, `
		UPDATE media_files
		SET derived_from_sha256 = ?, derived_from_sync_file_id = ?, updated_at = ?
		WHERE file_id = ?`,
		strings.ToLower(strings.TrimSpace(origSHA256)), strings.TrimSpace(origSyncFileID), s.nowUnix(), string(fileID))
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return sql.ErrNoRows
	}
	return nil
}

// GetMediaFileDerivedLineage returns (derived_from_sha256, derived_from_sync_file_id) for fileID.
func (s *Store) GetMediaFileDerivedLineage(ctx context.Context, fileID identity.FileID) (string, string, error) {
	var sha, syncID string
	err := s.mediaDB.QueryRowContext(ctx, `SELECT derived_from_sha256, derived_from_sync_file_id FROM media_files WHERE file_id = ?`, string(fileID)).Scan(&sha, &syncID)
	return sha, syncID, err
}

// FindFilesByDerivedSHA256 returns files in libraryID derived from origSHA256
// using the partial index idx_media_files_derived_sha.
func (s *Store) FindFilesByDerivedSHA256(ctx context.Context, libraryID identity.LibraryID, origSHA256 string) ([]SyncMediaFile, error) {
	want := strings.ToLower(strings.TrimSpace(origSHA256))
	if want == "" {
		return nil, nil
	}
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT `+syncMediaFileCols+` FROM media_files
		WHERE library_id = ? AND derived_from_sha256 = ? AND file_role != ?
		ORDER BY updated_at DESC, file_id ASC`,
		string(libraryID), want, identity.FileRoleOfflineCache)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []SyncMediaFile
	for rows.Next() {
		f, err := s.scanSyncMediaFile(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	return out, rows.Err()
}

// ApplySyncFileMove updates a file's root_path, normalized rel_path, and
// (path_rev, path_node), optionally advancing the library's file sync_seq.
// Notes: Remote-applied moves pass bumpSeq=false (and exact remote path_rev,
// path_node) to avoid echo ping-pong; local organize passes bumpSeq=true.
func (s *Store) ApplySyncFileMove(ctx context.Context, fileID identity.FileID, rootPath, relPath string, pathRev int64, pathNode identity.NodeID, bumpSeq bool) (int64, error) {
	tx, err := s.mediaDB.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	var libID string
	var seq int64
	if err := tx.QueryRowContext(ctx, `SELECT library_id, sync_seq FROM media_files WHERE file_id = ?`, string(fileID)).Scan(&libID, &seq); err != nil {
		return 0, err
	}
	if bumpSeq {
		seq, err = nextSyncSeqTx(ctx, tx, SyncFileScope(identity.LibraryID(libID)))
		if err != nil {
			return 0, err
		}
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE media_files
		SET root_path = ?, rel_path = ?, path_rev = ?, path_node = ?, sync_seq = ?, updated_at = ?
		WHERE file_id = ?`,
		filepath.Clean(rootPath), filepath.ToSlash(filepath.Clean(relPath)),
		pathRev, string(pathNode), seq, s.nowUnix(), string(fileID)); err != nil {
		return 0, err
	}
	return seq, tx.Commit()
}

// RelinkMediaFileIdentity updates a file's canonical sync_file_id and optional
// (media_id, edition_id) during #20 initial deduplication, verifying that the
// target edition belongs to target media (satisfying the composite FK).
func (s *Store) RelinkMediaFileIdentity(ctx context.Context, fileID identity.FileID, newSyncFileID string, newMediaID identity.MediaID, newEditionID identity.EditionID) error {
	tx, err := s.mediaDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var curSync, curMedia, curEd string
	if err := tx.QueryRowContext(ctx, `SELECT sync_file_id, media_id, edition_id FROM media_files WHERE file_id = ?`, string(fileID)).Scan(&curSync, &curMedia, &curEd); err != nil {
		return err
	}
	if newSyncFileID == "" {
		newSyncFileID = curSync
	}
	if newMediaID == "" {
		newMediaID = identity.MediaID(curMedia)
	}
	if newEditionID == "" {
		newEditionID = identity.EditionID(curEd)
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE media_files
		SET sync_file_id = ?, media_id = ?, edition_id = ?, updated_at = ?
		WHERE file_id = ?`,
		newSyncFileID, string(newMediaID), string(newEditionID), s.nowUnix(), string(fileID)); err != nil {
		return err
	}
	return tx.Commit()
}

// FindFilesBySizeAndFastHash returns all files in libraryID matching
// (sizeBytes, fastHash) using idx_media_files_size_fast for #20 dedup candidate lookup.
func (s *Store) FindFilesBySizeAndFastHash(ctx context.Context, libraryID identity.LibraryID, sizeBytes int64, fastHash string) ([]SyncMediaFile, error) {
	if fastHash == "" {
		return nil, nil
	}
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT `+syncMediaFileCols+` FROM media_files
		WHERE library_id = ? AND size_bytes = ? AND fast_hash = ? AND file_role != ?
		ORDER BY available DESC, rel_path ASC, file_id ASC`,
		string(libraryID), sizeBytes, fastHash, identity.FileRoleOfflineCache)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []SyncMediaFile
	for rows.Next() {
		f, err := s.scanSyncMediaFile(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	return out, rows.Err()
}

// FindFilesBySizeAndContentHash returns all files in libraryID matching
// (sizeBytes, contentHash) for exact SHA-256 deduplication.
func (s *Store) FindFilesBySizeAndContentHash(ctx context.Context, libraryID identity.LibraryID, sizeBytes int64, contentHash string) ([]SyncMediaFile, error) {
	if contentHash == "" {
		return nil, nil
	}
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT `+syncMediaFileCols+` FROM media_files
		WHERE library_id = ? AND content_hash = ? AND size_bytes = ? AND file_role != ?
		ORDER BY available DESC, rel_path ASC, file_id ASC`,
		string(libraryID), contentHash, sizeBytes, identity.FileRoleOfflineCache)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []SyncMediaFile
	for rows.Next() {
		f, err := s.scanSyncMediaFile(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	return out, rows.Err()
}

// ListMediaFileSyncChanges returns live media_files in libraryID with
// sync_seq > afterSeq ordered by sync_seq ascending.
func (s *Store) ListMediaFileSyncChanges(ctx context.Context, libraryID identity.LibraryID, afterSeq int64, limit int) ([]SyncMediaFile, error) {
	if limit <= 0 || limit > 1000 {
		limit = 500
	}
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT `+syncMediaFileCols+` FROM media_files
		WHERE library_id = ? AND file_role != ? AND sync_seq > ?
		ORDER BY sync_seq ASC, file_id ASC
		LIMIT ?`,
		string(libraryID), identity.FileRoleOfflineCache, afterSeq, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []SyncMediaFile
	for rows.Next() {
		f, err := s.scanSyncMediaFile(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	return out, rows.Err()
}

// UpsertSyncFileTombstone writes or updates a file deletion tombstone for
// (libraryID, syncFileID), keeping the higher (deleted_rev, deleted_node) when
// an older tombstone is replayed.
func (s *Store) UpsertSyncFileTombstone(ctx context.Context, t SyncFileTombstone, bumpSeq bool) (SyncFileTombstone, error) {
	if !identity.ValidID(string(t.LibraryID)) || t.SyncFileID == "" {
		return SyncFileTombstone{}, errors.New("storage: invalid libraryID or syncFileID for tombstone")
	}
	tx, err := s.mediaDB.BeginTx(ctx, nil)
	if err != nil {
		return SyncFileTombstone{}, err
	}
	defer tx.Rollback()

	out, _, err := s.upsertSyncFileTombstoneTx(ctx, tx, t, bumpSeq)
	if err != nil {
		return SyncFileTombstone{}, err
	}
	return out, tx.Commit()
}

func (s *Store) upsertSyncFileTombstoneTx(ctx context.Context, tx *sql.Tx, t SyncFileTombstone, bumpSeq bool) (SyncFileTombstone, bool, error) {
	var curRev, curSeq int64
	var curNode string
	err := tx.QueryRowContext(ctx, `
		SELECT deleted_rev, deleted_node, sync_seq FROM sync_file_tombstones
		WHERE library_id = ? AND sync_file_id = ?`, string(t.LibraryID), t.SyncFileID).Scan(&curRev, &curNode, &curSeq)
	if err == nil && !lwwWins(t.DeletedRev, string(t.DeletedNode), curRev, curNode) {
		return t, false, nil
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return SyncFileTombstone{}, false, err
	}
	seq := t.SyncSeq
	if bumpSeq {
		seq, err = nextSyncSeqTx(ctx, tx, SyncFileScope(t.LibraryID))
		if err != nil {
			return SyncFileTombstone{}, false, err
		}
	}
	delAt := s.nowUnix()
	if !t.DeletedAt.IsZero() {
		delAt = t.DeletedAt.UTC().Unix()
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO sync_file_tombstones (library_id, sync_file_id, media_id, edition_id, last_rel_path, last_content_hash, deleted_rev, deleted_node, deleted_at, sync_seq)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (library_id, sync_file_id) DO UPDATE SET
			media_id          = excluded.media_id,
			edition_id        = excluded.edition_id,
			last_rel_path     = excluded.last_rel_path,
			last_content_hash = excluded.last_content_hash,
			deleted_rev       = excluded.deleted_rev,
			deleted_node      = excluded.deleted_node,
			deleted_at        = excluded.deleted_at,
			sync_seq          = excluded.sync_seq`,
		string(t.LibraryID), t.SyncFileID, string(t.MediaID), string(t.EditionID),
		t.LastRelPath, t.LastContentHash, t.DeletedRev, string(t.DeletedNode), delAt, seq); err != nil {
		return SyncFileTombstone{}, false, err
	}
	t.DeletedAt = time.Unix(delAt, 0).UTC()
	t.SyncSeq = seq
	return t, true, nil
}

// MoveMediaFileToLibrary atomically transfers one media_files row in media.db
// from its current library to dstLibID under a fresh FileID and sync_file_id,
// emitting a sync_file_tombstone for the old library when the file carried a
// sync_file_id, then reconciles catalog.db for both libraries.
// Inputs: ctx, source fileID, destination library/root/relPath, newSyncFileID,
// optional refreshed fastHash and contentHash, contentRev, deletedRev, and now.
// Returns: the newly inserted MediaFile, true if a source tombstone was recorded,
// or an error (including os.ErrExist when dstLibID already indexes that path).
func (s *Store) MoveMediaFileToLibrary(
	ctx context.Context,
	fileID identity.FileID,
	dstLibID identity.LibraryID,
	dstRoot, dstRel, newSyncFileID, fastHash, contentHash string,
	contentRev, deletedRev int64,
	now time.Time,
) (identity.MediaFile, bool, error) {
	if !identity.ValidID(string(fileID)) || !identity.ValidID(string(dstLibID)) {
		return identity.MediaFile{}, false, errors.New("storage: invalid fileID or dstLibID")
	}
	cleanRoot := filepath.Clean(dstRoot)
	cleanRel := filepath.ToSlash(filepath.Clean(dstRel))
	if cleanRoot == "" || cleanRoot == "." || cleanRel == "" || cleanRel == "." || strings.HasPrefix(cleanRel, "/") || strings.HasPrefix(cleanRel, "..") {
		return identity.MediaFile{}, false, errors.New("storage: invalid destination path")
	}
	if strings.TrimSpace(newSyncFileID) == "" {
		newSyncFileID = string(identity.NewFileID())
	}
	if contentRev <= 0 {
		contentRev = 1
	}

	tx, err := s.mediaDB.BeginTx(ctx, nil)
	if err != nil {
		return identity.MediaFile{}, false, err
	}
	defer tx.Rollback()

	old, err := s.scanSyncMediaFile(tx.QueryRowContext(ctx, `SELECT `+syncMediaFileCols+` FROM media_files WHERE file_id = ?`, string(fileID)).Scan)
	if err != nil {
		return identity.MediaFile{}, false, err
	}
	if old.LibraryID == dstLibID {
		return identity.MediaFile{}, false, errors.New("storage: source and destination libraries are identical")
	}
	var existingID string
	if err := tx.QueryRowContext(ctx, `SELECT file_id FROM media_files WHERE library_id = ? AND root_path = ? AND rel_path = ?`,
		string(dstLibID), cleanRoot, cleanRel).Scan(&existingID); err == nil {
		return identity.MediaFile{}, false, os.ErrExist
	} else if !errors.Is(err, sql.ErrNoRows) {
		return identity.MediaFile{}, false, err
	}

	if _, err := tx.ExecContext(ctx, `DELETE FROM media_files WHERE file_id = ?`, string(fileID)); err != nil {
		return identity.MediaFile{}, false, err
	}

	tombstoned := false
	if old.SyncFileID != "" && old.FileRole != identity.FileRoleOfflineCache {
		dRev := deletedRev
		if dRev <= old.ContentRev {
			dRev = old.ContentRev + 1
		}
		if dRev <= old.PathRev {
			dRev = old.PathRev + 1
		}
		_, wrote, terr := s.upsertSyncFileTombstoneTx(ctx, tx, SyncFileTombstone{
			LibraryID:       old.LibraryID,
			SyncFileID:      old.SyncFileID,
			MediaID:         old.MediaID,
			EditionID:       old.EditionID,
			LastRelPath:     filepath.ToSlash(filepath.Clean(old.RelPath)),
			LastContentHash: old.ContentHash,
			DeletedRev:      dRev,
			DeletedNode:     s.localNode,
			DeletedAt:       now,
		}, true)
		if terr != nil {
			return identity.MediaFile{}, false, terr
		}
		tombstoned = wrote
	}

	newFile := old.MediaFile
	newFile.FileID = identity.NewFileID()
	newFile.LibraryID = dstLibID
	newFile.RootPath = cleanRoot
	newFile.RelPath = cleanRel
	newFile.Available = true
	if strings.TrimSpace(contentHash) != "" {
		newFile.ContentHash = strings.ToLower(strings.TrimSpace(contentHash))
	}
	fh := strings.TrimSpace(fastHash)
	if fh == "" {
		fh = old.FastHash
	}
	insertedID, err := s.upsertMediaFileTx(ctx, tx, newFile, newSyncFileID)
	if err != nil {
		return identity.MediaFile{}, false, err
	}
	if _, err := s.updateMediaFileSyncMetaTx(ctx, tx, insertedID, newSyncFileID, fh, 0, s.localNode, contentRev, s.localNode, true); err != nil {
		return identity.MediaFile{}, false, err
	}
	if old.DerivedFromSHA256 != "" {
		if _, err := tx.ExecContext(ctx, `UPDATE media_files SET derived_from_sha256 = ?, derived_from_sync_file_id = '' WHERE file_id = ?`,
			old.DerivedFromSHA256, string(insertedID)); err != nil {
			return identity.MediaFile{}, false, err
		}
	}
	if err := tx.Commit(); err != nil {
		return identity.MediaFile{}, false, err
	}

	var remainSrc int
	if err := s.mediaDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM media_files WHERE media_id = ? AND library_id = ?`,
		string(old.MediaID), string(old.LibraryID)).Scan(&remainSrc); err == nil {
		if remainSrc == 0 {
			_, _ = s.MarkLocalCatalogDeleted(ctx, old.MediaID, old.LibraryID)
		} else {
			_ = s.SyncLocalCatalogAvailability(ctx, old.MediaID, old.LibraryID)
		}
	}
	if w, werr := s.GetWork(ctx, old.MediaID); werr == nil {
		groupID := ""
		if dstLib, lerr := s.GetLibrary(ctx, dstLibID); lerr == nil {
			groupID = dstLib.SyncGroupID
		}
		_, _ = s.UpsertLocalCatalogEntryWithGroup(ctx, old.MediaID, dstLibID, groupID, w.Namespace, w.Code, AvailabilityAvailable, w.MetadataRevision)
	}
	saved, err := s.GetMediaFile(ctx, insertedID)
	if err != nil {
		return identity.MediaFile{}, tombstoned, err
	}
	return saved, tombstoned, nil
}

// GetSyncFileTombstone returns the tombstone for (libraryID, syncFileID), if any.
func (s *Store) GetSyncFileTombstone(ctx context.Context, libraryID identity.LibraryID, syncFileID string) (SyncFileTombstone, bool, error) {
	var t SyncFileTombstone
	var delAt int64
	err := s.mediaDB.QueryRowContext(ctx, `
		SELECT library_id, sync_file_id, media_id, edition_id, last_rel_path, last_content_hash, deleted_rev, deleted_node, deleted_at, sync_seq
		FROM sync_file_tombstones WHERE library_id = ? AND sync_file_id = ?`,
		string(libraryID), syncFileID).Scan(
		&t.LibraryID, &t.SyncFileID, &t.MediaID, &t.EditionID, &t.LastRelPath, &t.LastContentHash,
		&t.DeletedRev, &t.DeletedNode, &delAt, &t.SyncSeq)
	if errors.Is(err, sql.ErrNoRows) {
		return SyncFileTombstone{}, false, nil
	}
	if err != nil {
		return SyncFileTombstone{}, false, err
	}
	t.DeletedAt = time.Unix(delAt, 0).UTC()
	return t, true, nil
}

// DeleteSyncFileTombstone removes a tombstone (e.g. upon restoring a file).
func (s *Store) DeleteSyncFileTombstone(ctx context.Context, libraryID identity.LibraryID, syncFileID string) error {
	_, err := s.mediaDB.ExecContext(ctx, `DELETE FROM sync_file_tombstones WHERE library_id = ? AND sync_file_id = ?`,
		string(libraryID), syncFileID)
	return err
}

// ListSyncFileTombstoneChanges returns tombstones in libraryID with sync_seq > afterSeq.
func (s *Store) ListSyncFileTombstoneChanges(ctx context.Context, libraryID identity.LibraryID, afterSeq int64, limit int) ([]SyncFileTombstone, error) {
	if limit <= 0 || limit > 1000 {
		limit = 500
	}
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT library_id, sync_file_id, media_id, edition_id, last_rel_path, last_content_hash, deleted_rev, deleted_node, deleted_at, sync_seq
		FROM sync_file_tombstones
		WHERE library_id = ? AND sync_seq > ?
		ORDER BY sync_seq ASC, sync_file_id ASC
		LIMIT ?`, string(libraryID), afterSeq, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []SyncFileTombstone
	for rows.Next() {
		var t SyncFileTombstone
		var delAt int64
		if err := rows.Scan(&t.LibraryID, &t.SyncFileID, &t.MediaID, &t.EditionID, &t.LastRelPath, &t.LastContentHash,
			&t.DeletedRev, &t.DeletedNode, &delAt, &t.SyncSeq); err != nil {
			return nil, err
		}
		t.DeletedAt = time.Unix(delAt, 0).UTC()
		out = append(out, t)
	}
	return out, rows.Err()
}

// UpsertMediaSidecar inserts or updates a sidecar record for
// (libraryID, syncFileID, relPath), optionally bumping the library's file sync_seq.
func (s *Store) UpsertMediaSidecar(ctx context.Context, sc MediaSidecar, bumpSeq bool) (MediaSidecar, error) {
	if !identity.ValidID(string(sc.LibraryID)) || sc.SyncFileID == "" || strings.TrimSpace(sc.RelPath) == "" {
		return MediaSidecar{}, errors.New("storage: invalid libraryID, syncFileID, or relPath for sidecar")
	}
	sc.RelPath = filepath.ToSlash(filepath.Clean(sc.RelPath))
	tx, err := s.mediaDB.BeginTx(ctx, nil)
	if err != nil {
		return MediaSidecar{}, err
	}
	defer tx.Rollback()
	seq := sc.SyncSeq
	if bumpSeq {
		seq, err = nextSyncSeqTx(ctx, tx, SyncFileScope(sc.LibraryID))
		if err != nil {
			return MediaSidecar{}, err
		}
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO media_sidecars (library_id, sync_file_id, kind, rel_path, content_hash, size_bytes, mtime_ns, rev, node_id, deleted, sync_seq)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (library_id, sync_file_id, rel_path) DO UPDATE SET
			kind         = excluded.kind,
			content_hash = excluded.content_hash,
			size_bytes   = excluded.size_bytes,
			mtime_ns     = excluded.mtime_ns,
			rev          = excluded.rev,
			node_id      = excluded.node_id,
			deleted      = excluded.deleted,
			sync_seq     = excluded.sync_seq`,
		string(sc.LibraryID), sc.SyncFileID, sc.Kind, sc.RelPath, sc.ContentHash,
		sc.SizeBytes, sc.MtimeNs, sc.Rev, string(sc.NodeID), boolInt(sc.Deleted), seq); err != nil {
		return MediaSidecar{}, err
	}
	sc.SyncSeq = seq
	return sc, tx.Commit()
}

// ListMediaSidecars returns all sidecar rows for (libraryID, syncFileID).
func (s *Store) ListMediaSidecars(ctx context.Context, libraryID identity.LibraryID, syncFileID string) ([]MediaSidecar, error) {
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT library_id, sync_file_id, kind, rel_path, content_hash, size_bytes, mtime_ns, rev, node_id, deleted, sync_seq
		FROM media_sidecars
		WHERE library_id = ? AND sync_file_id = ?
		ORDER BY rel_path ASC`, string(libraryID), syncFileID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanMediaSidecars(rows)
}

// GetMediaSidecarByPathHash resolves a non-deleted sidecar in libraryID whose
// SidecarPathHash(rel_path) equals pathHashHex (no raw path parameter over peer RPCs).
func (s *Store) GetMediaSidecarByPathHash(ctx context.Context, libraryID identity.LibraryID, pathHashHex string) (MediaSidecar, bool, error) {
	want := strings.ToLower(strings.TrimSpace(pathHashHex))
	if want == "" {
		return MediaSidecar{}, false, nil
	}
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT library_id, sync_file_id, kind, rel_path, content_hash, size_bytes, mtime_ns, rev, node_id, deleted, sync_seq
		FROM media_sidecars WHERE library_id = ? AND deleted = 0`, string(libraryID))
	if err != nil {
		return MediaSidecar{}, false, err
	}
	defer rows.Close()
	for rows.Next() {
		var sc MediaSidecar
		var del int
		if err := rows.Scan(&sc.LibraryID, &sc.SyncFileID, &sc.Kind, &sc.RelPath, &sc.ContentHash,
			&sc.SizeBytes, &sc.MtimeNs, &sc.Rev, &sc.NodeID, &del, &sc.SyncSeq); err != nil {
			return MediaSidecar{}, false, err
		}
		sc.Deleted = del != 0
		if SidecarPathHash(sc.RelPath) == want {
			return sc, true, nil
		}
	}
	return MediaSidecar{}, false, rows.Err()
}

// ListMediaSidecarChanges returns sidecars in libraryID with sync_seq > afterSeq.
func (s *Store) ListMediaSidecarChanges(ctx context.Context, libraryID identity.LibraryID, afterSeq int64, limit int) ([]MediaSidecar, error) {
	if limit <= 0 || limit > 1000 {
		limit = 500
	}
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT library_id, sync_file_id, kind, rel_path, content_hash, size_bytes, mtime_ns, rev, node_id, deleted, sync_seq
		FROM media_sidecars
		WHERE library_id = ? AND sync_seq > ?
		ORDER BY sync_seq ASC, rel_path ASC
		LIMIT ?`, string(libraryID), afterSeq, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanMediaSidecars(rows)
}

func scanMediaSidecars(rows *sql.Rows) ([]MediaSidecar, error) {
	var out []MediaSidecar
	for rows.Next() {
		var sc MediaSidecar
		var del int
		if err := rows.Scan(&sc.LibraryID, &sc.SyncFileID, &sc.Kind, &sc.RelPath, &sc.ContentHash,
			&sc.SizeBytes, &sc.MtimeNs, &sc.Rev, &sc.NodeID, &del, &sc.SyncSeq); err != nil {
			return nil, err
		}
		sc.Deleted = del != 0
		out = append(out, sc)
	}
	return out, rows.Err()
}

// GetWorkSyncMeta returns the metadata_node and sync_seq columns for mediaID.
func (s *Store) GetWorkSyncMeta(ctx context.Context, mediaID identity.MediaID) (WorkSyncMeta, error) {
	var m WorkSyncMeta
	err := s.mediaDB.QueryRowContext(ctx, `SELECT media_id, metadata_node, sync_seq FROM works WHERE media_id = ?`, string(mediaID)).Scan(&m.MediaID, &m.MetadataNode, &m.SyncSeq)
	return m, err
}

// BumpWorkSyncSeq assigns the next monotonic SyncScopeMeta sequence to mediaID
// (and records metadataNode when non-empty).
func (s *Store) BumpWorkSyncSeq(ctx context.Context, mediaID identity.MediaID, metadataNode identity.NodeID) (int64, error) {
	tx, err := s.mediaDB.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	seq, err := nextSyncSeqTx(ctx, tx, SyncScopeMeta)
	if err != nil {
		return 0, err
	}
	res, err := tx.ExecContext(ctx, `
		UPDATE works
		SET sync_seq = ?,
		    metadata_node = CASE WHEN ? != '' THEN ? ELSE metadata_node END,
		    updated_at = ?
		WHERE media_id = ?`,
		seq, string(metadataNode), string(metadataNode), s.nowUnix(), string(mediaID))
	if err != nil {
		return 0, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return 0, sql.ErrNoRows
	}
	return seq, tx.Commit()
}

// ListLibraryWorkSyncChanges returns works referenced by libraryID whose
// sync_seq > afterSeq ordered by sync_seq ascending, plus nextSeq and hasMore.
func (s *Store) ListLibraryWorkSyncChanges(ctx context.Context, libraryID identity.LibraryID, afterSeq int64, limit int) ([]identity.Work, int64, bool, error) {
	if limit <= 0 || limit > 500 {
		limit = 200
	}
	var headSeq int64
	_ = s.mediaDB.QueryRowContext(ctx, `SELECT COALESCE(MAX(sync_seq), 0) FROM works`).Scan(&headSeq)
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT w.media_id, w.namespace, w.code, w.raw_codes_json, w.title, w.translated_title,
		       w.studio_id, w.publisher_id, w.series_id, w.release_date, w.synopsis, w.cover_asset,
		       w.review_state, w.metadata_revision, w.updated_at, w.sync_seq
		FROM works w
		WHERE w.sync_seq > ?
		  AND EXISTS (SELECT 1 FROM media_files mf WHERE mf.media_id = w.media_id AND mf.library_id = ?)
		ORDER BY w.sync_seq ASC, w.media_id ASC
		LIMIT ?`, afterSeq, string(libraryID), limit+1)
	if err != nil {
		return nil, afterSeq, false, err
	}
	defer rows.Close()
	type item struct {
		w   identity.Work
		seq int64
	}
	var items []item
	for rows.Next() {
		var w identity.Work
		var rawJSON string
		var upd, seq int64
		if err := rows.Scan(&w.MediaID, &w.Namespace, &w.Code, &rawJSON, &w.Title, &w.TranslatedTitle,
			&w.StudioID, &w.PublisherID, &w.SeriesID, &w.ReleaseDate, &w.Synopsis, &w.CoverAsset,
			&w.ReviewState, &w.MetadataRevision, &upd, &seq); err != nil {
			return nil, afterSeq, false, err
		}
		_ = json.Unmarshal([]byte(rawJSON), &w.RawCodes)
		w.UpdatedAt = time.Unix(upd, 0).UTC()
		items = append(items, item{w: w, seq: seq})
	}
	if err := rows.Err(); err != nil {
		return nil, afterSeq, false, err
	}
	hasMore := false
	if len(items) > limit {
		hasMore = true
		items = items[:limit]
	}
	out := make([]identity.Work, len(items))
	nextSeq := afterSeq
	for i, it := range items {
		out[i] = it.w
		if it.seq > nextSeq {
			nextSeq = it.seq
		}
	}
	if !hasMore && headSeq > nextSeq {
		nextSeq = headSeq
	}
	return out, nextSeq, hasMore, nil
}

// UpsertWorkFieldRev writes or updates one per-field LWW revision row in work_field_revs.
func (s *Store) UpsertWorkFieldRev(ctx context.Context, r WorkFieldRev) error {
	canon := CanonicalFieldLockName(r.FieldName)
	if !identity.ValidID(string(r.MediaID)) || canon == "" {
		return errors.New("storage: invalid mediaID or fieldName for work_field_revs")
	}
	if r.Source == "" {
		r.Source = SourceUser
	}
	upd := s.nowUnix()
	if !r.UpdatedAt.IsZero() {
		upd = r.UpdatedAt.UTC().Unix()
	}
	_, err := s.mediaDB.ExecContext(ctx, `
		INSERT INTO work_field_revs (media_id, field_name, logical_rev, node_id, source, updated_at)
		VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT (media_id, field_name) DO UPDATE SET
			logical_rev = excluded.logical_rev,
			node_id     = excluded.node_id,
			source      = excluded.source,
			updated_at  = excluded.updated_at`,
		string(r.MediaID), canon, r.LogicalRev, string(r.NodeID), r.Source, upd)
	return err
}

// ListWorkFieldRevs returns all per-field revision records for mediaID.
func (s *Store) ListWorkFieldRevs(ctx context.Context, mediaID identity.MediaID) ([]WorkFieldRev, error) {
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT media_id, field_name, logical_rev, node_id, source, updated_at
		FROM work_field_revs WHERE media_id = ? ORDER BY field_name ASC`, string(mediaID))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []WorkFieldRev
	for rows.Next() {
		var r WorkFieldRev
		var upd int64
		if err := rows.Scan(&r.MediaID, &r.FieldName, &r.LogicalRev, &r.NodeID, &r.Source, &upd); err != nil {
			return nil, err
		}
		if upd > 0 {
			r.UpdatedAt = time.Unix(upd, 0).UTC()
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// ListFieldLockRecords returns full field_locks rows for mediaID, optionally
// including unlock tombstones (deleted = 1) for peer metadata sync.
func (s *Store) ListFieldLockRecords(ctx context.Context, mediaID identity.MediaID, includeDeleted bool) ([]FieldLockRecord, error) {
	q := `SELECT media_id, field_name, locked_by, locked_at, logical_rev, node_id, deleted FROM field_locks WHERE media_id = ?`
	if !includeDeleted {
		q += ` AND deleted = 0`
	}
	q += ` ORDER BY field_name ASC`
	rows, err := s.mediaDB.QueryContext(ctx, q, string(mediaID))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []FieldLockRecord
	for rows.Next() {
		var r FieldLockRecord
		var lockedAt int64
		var del int
		if err := rows.Scan(&r.MediaID, &r.FieldName, &r.LockedBy, &lockedAt, &r.LogicalRev, &r.NodeID, &del); err != nil {
			return nil, err
		}
		r.LockedAt = time.Unix(lockedAt, 0).UTC()
		r.Deleted = del != 0
		out = append(out, r)
	}
	return out, rows.Err()
}

// ApplyRemoteFieldLock merges a remote field lock or unlock tombstone using
// (logical_rev, node_id) LWW comparison. Returns true when r won and was written.
func (s *Store) ApplyRemoteFieldLock(ctx context.Context, r FieldLockRecord) (bool, error) {
	canon := CanonicalFieldLockName(r.FieldName)
	if !identity.ValidID(string(r.MediaID)) || canon == "" {
		return false, errors.New("storage: invalid field lock record")
	}
	if r.LockedBy == "" {
		r.LockedBy = "user"
	}
	lockedAt := s.nowUnix()
	if !r.LockedAt.IsZero() {
		lockedAt = r.LockedAt.UTC().Unix()
	}
	res, err := s.mediaDB.ExecContext(ctx, `
		INSERT INTO field_locks (media_id, field_name, locked_by, locked_at, logical_rev, node_id, deleted)
		VALUES (?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (media_id, field_name) DO UPDATE SET
			locked_by   = excluded.locked_by,
			locked_at   = excluded.locked_at,
			logical_rev = excluded.logical_rev,
			node_id     = excluded.node_id,
			deleted     = excluded.deleted
		WHERE excluded.logical_rev > field_locks.logical_rev
		   OR (excluded.logical_rev = field_locks.logical_rev AND excluded.node_id > field_locks.node_id)`,
		string(r.MediaID), canon, r.LockedBy, lockedAt, r.LogicalRev, string(r.NodeID), boolInt(r.Deleted))
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// ListEditionSyncRecords returns edition rows for mediaID with sync revision
// columns, optionally including soft-deleted tombstones.
func (s *Store) ListEditionSyncRecords(ctx context.Context, mediaID identity.MediaID, includeDeleted bool) ([]EditionSyncRecord, error) {
	q := `SELECT edition_id, media_id, label, cut_kind, duration_ms, part_count, created_at, logical_rev, node_id, deleted, updated_at,unit_kind,unit_index FROM editions WHERE media_id = ?`
	if !includeDeleted {
		q += ` AND deleted = 0`
	}
	q += ` ORDER BY created_at ASC, edition_id ASC`
	rows, err := s.mediaDB.QueryContext(ctx, q, string(mediaID))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []EditionSyncRecord
	for rows.Next() {
		var r EditionSyncRecord
		var created, upd int64
		var del int
		if err := rows.Scan(&r.EditionID, &r.MediaID, &r.Label, &r.CutKind, &r.DurationMs, &r.PartCount, &created, &r.LogicalRev, &r.NodeID, &del, &upd, &r.UnitKind, &r.UnitIndex); err != nil {
			return nil, err
		}
		r.CreatedAt = time.Unix(created, 0).UTC()
		r.Deleted = del != 0
		if upd > 0 {
			r.UpdatedAt = time.Unix(upd, 0).UTC()
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// ApplyRemoteEdition merges a remote edition or tombstone via (logical_rev,
// node_id) LWW comparison without rebinding an existing edition across works.
func (s *Store) ApplyRemoteEdition(ctx context.Context, r EditionSyncRecord) (bool, error) {
	if !identity.ValidID(string(r.EditionID)) || !identity.ValidID(string(r.MediaID)) {
		return false, errors.New("storage: invalid edition or media ID")
	}
	if r.CutKind == "" {
		r.CutKind = identity.CutStandard
	}
	if r.PartCount <= 0 {
		r.PartCount = 1
	}
	now := s.nowUnix()
	created := now
	if !r.CreatedAt.IsZero() {
		created = r.CreatedAt.UTC().Unix()
	}
	upd := now
	if !r.UpdatedAt.IsZero() {
		upd = r.UpdatedAt.UTC().Unix()
	}
	res, err := s.mediaDB.ExecContext(ctx, `
		INSERT INTO editions (edition_id, media_id, label, cut_kind, duration_ms, part_count, created_at, logical_rev, node_id, deleted, updated_at, unit_kind,unit_index)
 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,COALESCE(NULLIF(?,''),'feature'),?)
		ON CONFLICT (edition_id) DO UPDATE SET
			label       = CASE WHEN excluded.label != '' THEN excluded.label ELSE editions.label END,
			cut_kind    = excluded.cut_kind,
			duration_ms = CASE WHEN excluded.duration_ms > 0 THEN excluded.duration_ms ELSE editions.duration_ms END,
			part_count  = excluded.part_count,
 unit_kind=CASE WHEN ? THEN excluded.unit_kind ELSE editions.unit_kind END,
 unit_index=CASE WHEN ? THEN excluded.unit_index ELSE editions.unit_index END,
			logical_rev = excluded.logical_rev,
			node_id     = excluded.node_id,
			deleted     = excluded.deleted,
			updated_at  = excluded.updated_at
		WHERE editions.media_id = excluded.media_id
		  AND (excluded.logical_rev > editions.logical_rev
		       OR (excluded.logical_rev = editions.logical_rev AND excluded.node_id > editions.node_id))`,
		string(r.EditionID), string(r.MediaID), r.Label, r.CutKind, r.DurationMs, r.PartCount,
		created, r.LogicalRev, string(r.NodeID), boolInt(r.Deleted), upd, r.UnitKind, r.UnitIndex, r.UnitKind != "", r.UnitKind != "")
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// GetPerformerAvatarMeta resolves a performer by name or alias (case-insensitive)
// and returns its avatar asset and LWW revision metadata.
func (s *Store) GetPerformerAvatarMeta(ctx context.Context, name string) (PerformerAvatarMeta, bool, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return PerformerAvatarMeta{}, false, nil
	}
	var m PerformerAvatarMeta
	err := s.mediaDB.QueryRowContext(ctx, `
		SELECT performer_id, name, COALESCE(avatar_asset, ''), avatar_rev, avatar_node
		FROM performers
		WHERE LOWER(TRIM(name)) = LOWER(?)
		   OR performer_id IN (SELECT entity_id FROM entity_aliases WHERE entity_kind = 'performer' AND LOWER(TRIM(alias)) = LOWER(?))
		LIMIT 1`, name, name).Scan(&m.PerformerID, &m.Name, &m.AvatarAsset, &m.AvatarRev, &m.AvatarNode)
	if errors.Is(err, sql.ErrNoRows) {
		return PerformerAvatarMeta{}, false, nil
	}
	if err != nil {
		return PerformerAvatarMeta{}, false, err
	}
	return m, true, nil
}

// ApplyRemotePerformerAvatar updates a performer's avatar when (rev, nodeID)
// strictly beats the stored (avatar_rev, avatar_node).
func (s *Store) ApplyRemotePerformerAvatar(ctx context.Context, name, assetName string, rev int64, nodeID identity.NodeID) (bool, error) {
	name = strings.TrimSpace(name)
	assetName = strings.TrimSpace(assetName)
	if name == "" || assetName == "" || strings.ContainsAny(assetName, `/\`) || filepath.Base(assetName) != assetName {
		return false, nil
	}
	res, err := s.mediaDB.ExecContext(ctx, `
		UPDATE performers
		SET avatar_asset = ?, avatar_rev = ?, avatar_node = ?
		WHERE (LOWER(TRIM(name)) = LOWER(?)
		       OR performer_id IN (SELECT entity_id FROM entity_aliases WHERE entity_kind = 'performer' AND LOWER(TRIM(alias)) = LOWER(?)))
		  AND (? > avatar_rev OR (? = avatar_rev AND ? > avatar_node))`,
		assetName, rev, string(nodeID), name, name, rev, rev, string(nodeID))
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// ApplyRemoteReviewItem merges a remote review item (or resolution) via
// (logical_rev, node_id) LWW comparison.
func (s *Store) ApplyRemoteReviewItem(ctx context.Context, item ReviewItem) (bool, error) {
	if item.ReviewID == "" || !identity.ValidID(string(item.MediaID)) {
		return false, errors.New("storage: invalid review item")
	}
	candJSON, _ := json.Marshal(item.Candidates)
	now := s.nowUnix()
	created := now
	if !item.CreatedAt.IsZero() {
		created = item.CreatedAt.UTC().Unix()
	}
	var resolved int64
	if !item.ResolvedAt.IsZero() {
		resolved = item.ResolvedAt.UTC().Unix()
	}
	res, err := s.mediaDB.ExecContext(ctx, `
		INSERT INTO review_items (review_id, media_id, library_id, kind, summary, candidates_json, status, logical_rev, node_id, conflict_key, created_at, resolved_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (review_id) DO UPDATE SET
			library_id      = excluded.library_id,
			kind            = excluded.kind,
			summary         = excluded.summary,
			candidates_json = excluded.candidates_json,
			status          = excluded.status,
			logical_rev     = excluded.logical_rev,
			node_id         = excluded.node_id,
			conflict_key    = excluded.conflict_key,
			resolved_at     = excluded.resolved_at
		WHERE excluded.logical_rev > review_items.logical_rev
		   OR (excluded.logical_rev = review_items.logical_rev AND excluded.node_id > review_items.node_id)`,
		item.ReviewID, string(item.MediaID), string(item.LibraryID), item.Kind, item.Summary,
		string(candJSON), item.Status, item.LogicalRev, string(item.NodeID), item.ConflictKey, created, resolved)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

const syncPeerLibStateCols = `node_id, library_id, remote_library_id, state, last_file_seq, last_meta_seq, last_remote_perm_ver, last_policy_rev_seen, initial_dedup_done, pending_files, pending_bytes, transferred_bytes, dedup_linked_files, conflict_count, last_error, last_sync_at, updated_at, pause_reason, pause_origin_node_id, pause_guard_rev, initial_mode, initial_baseline_node_id, initial_plan_id, initial_plan_hash, initial_plan_json, initial_plan_expires_at, encode_diff_policy`

func scanSyncPeerLibraryState(scan func(dest ...any) error) (SyncPeerLibraryState, error) {
	var st SyncPeerLibraryState
	var dedupDone int
	var lastSync, upd, planExp int64
	if err := scan(
		&st.NodeID, &st.LibraryID, &st.RemoteLibraryID, &st.State,
		&st.LastFileSeq, &st.LastMetaSeq, &st.LastRemotePermVer, &st.LastPolicyRevSeen,
		&dedupDone, &st.PendingFiles, &st.PendingBytes, &st.TransferredBytes,
		&st.DedupLinkedFiles, &st.ConflictCount, &st.LastError, &lastSync, &upd,
		&st.PauseReason, &st.PauseOriginNodeID, &st.PauseGuardRev,
		&st.InitialMode, &st.InitialBaselineNodeID, &st.InitialPlanID,
		&st.InitialPlanHash, &st.InitialPlanJSON, &planExp, &st.EncodeDiffPolicy,
	); err != nil {
		return SyncPeerLibraryState{}, err
	}
	st.InitialDedupDone = dedupDone != 0
	if st.State == "" {
		st.State = SyncStateOff
	}
	if st.InitialMode == "" {
		st.InitialMode = InitialSyncModeMerge
	}
	if st.EncodeDiffPolicy == "" {
		st.EncodeDiffPolicy = EncodeDiffRetainLocal
	}
	if lastSync > 0 {
		st.LastSyncAt = time.Unix(lastSync, 0).UTC()
	}
	if upd > 0 {
		st.UpdatedAt = time.Unix(upd, 0).UTC()
	}
	if planExp > 0 {
		st.InitialPlanExpiresAt = time.Unix(planExp, 0).UTC()
	}
	return st, nil
}

// UpsertSyncPeerLibraryState inserts or replaces one per-(node, library) sync state row.
func (s *Store) UpsertSyncPeerLibraryState(ctx context.Context, st SyncPeerLibraryState) error {
	if st.State == "" {
		st.State = SyncStateOff
	}
	if st.InitialMode == "" {
		st.InitialMode = InitialSyncModeMerge
	}
	if st.EncodeDiffPolicy == "" {
		st.EncodeDiffPolicy = EncodeDiffRetainLocal
	}
	now := s.nowUnix()
	var lastSync, planExp int64
	if !st.LastSyncAt.IsZero() {
		lastSync = st.LastSyncAt.UTC().Unix()
	}
	if !st.InitialPlanExpiresAt.IsZero() {
		planExp = st.InitialPlanExpiresAt.UTC().Unix()
	}
	_, err := s.mediaDB.ExecContext(ctx, `
		INSERT INTO sync_peer_library_state (`+syncPeerLibStateCols+`)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (node_id, library_id) DO UPDATE SET
			remote_library_id        = excluded.remote_library_id,
			state                    = excluded.state,
			last_file_seq            = excluded.last_file_seq,
			last_meta_seq            = excluded.last_meta_seq,
			last_remote_perm_ver     = excluded.last_remote_perm_ver,
			last_policy_rev_seen     = excluded.last_policy_rev_seen,
			initial_dedup_done       = excluded.initial_dedup_done,
			pending_files            = excluded.pending_files,
			pending_bytes            = excluded.pending_bytes,
			transferred_bytes        = excluded.transferred_bytes,
			dedup_linked_files       = excluded.dedup_linked_files,
			conflict_count           = excluded.conflict_count,
			last_error               = excluded.last_error,
			last_sync_at             = excluded.last_sync_at,
			updated_at               = excluded.updated_at,
			pause_reason             = excluded.pause_reason,
			pause_origin_node_id     = excluded.pause_origin_node_id,
			pause_guard_rev          = excluded.pause_guard_rev,
			initial_mode             = excluded.initial_mode,
			initial_baseline_node_id = excluded.initial_baseline_node_id,
			initial_plan_id          = excluded.initial_plan_id,
			initial_plan_hash        = excluded.initial_plan_hash,
			initial_plan_json        = excluded.initial_plan_json,
			initial_plan_expires_at  = excluded.initial_plan_expires_at,
			encode_diff_policy       = excluded.encode_diff_policy`,
		string(st.NodeID), string(st.LibraryID), string(st.RemoteLibraryID), st.State,
		st.LastFileSeq, st.LastMetaSeq, st.LastRemotePermVer, st.LastPolicyRevSeen,
		boolInt(st.InitialDedupDone), st.PendingFiles, st.PendingBytes, st.TransferredBytes,
		st.DedupLinkedFiles, st.ConflictCount, RedactLog(st.LastError), lastSync, now,
		st.PauseReason, string(st.PauseOriginNodeID), st.PauseGuardRev,
		st.InitialMode, string(st.InitialBaselineNodeID), st.InitialPlanID,
		st.InitialPlanHash, st.InitialPlanJSON, planExp, st.EncodeDiffPolicy)
	return err
}

// GetSyncPeerLibraryState loads one per-(node, library) sync state row, if present.
func (s *Store) GetSyncPeerLibraryState(ctx context.Context, nodeID identity.NodeID, libraryID identity.LibraryID) (SyncPeerLibraryState, bool, error) {
	st, err := scanSyncPeerLibraryState(s.mediaDB.QueryRowContext(ctx, `
		SELECT `+syncPeerLibStateCols+` FROM sync_peer_library_state
		WHERE node_id = ? AND library_id = ?`, string(nodeID), string(libraryID)).Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return SyncPeerLibraryState{NodeID: nodeID, LibraryID: libraryID, State: SyncStateOff, InitialMode: InitialSyncModeMerge, EncodeDiffPolicy: EncodeDiffRetainLocal}, false, nil
	}
	if err != nil {
		return SyncPeerLibraryState{}, false, err
	}
	return st, true, nil
}

// ListSyncPeerLibraryStates returns all saved per-(node, library) sync state rows.
func (s *Store) ListSyncPeerLibraryStates(ctx context.Context) ([]SyncPeerLibraryState, error) {
	rows, err := s.mediaDB.QueryContext(ctx, `SELECT `+syncPeerLibStateCols+` FROM sync_peer_library_state ORDER BY library_id ASC, node_id ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []SyncPeerLibraryState
	for rows.Next() {
		st, err := scanSyncPeerLibraryState(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, st)
	}
	return out, rows.Err()
}

// ListSyncPeerLibraryStatesByLibrary returns all sync state rows for libraryID.
func (s *Store) ListSyncPeerLibraryStatesByLibrary(ctx context.Context, libraryID identity.LibraryID) ([]SyncPeerLibraryState, error) {
	rows, err := s.mediaDB.QueryContext(ctx, `SELECT `+syncPeerLibStateCols+` FROM sync_peer_library_state WHERE library_id = ? ORDER BY node_id ASC`, string(libraryID))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []SyncPeerLibraryState
	for rows.Next() {
		st, err := scanSyncPeerLibraryState(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, st)
	}
	return out, rows.Err()
}

// DeleteSyncPeerLibraryState deletes one saved sync state row.
func (s *Store) DeleteSyncPeerLibraryState(ctx context.Context, nodeID identity.NodeID, libraryID identity.LibraryID) error {
	_, err := s.mediaDB.ExecContext(ctx, `DELETE FROM sync_peer_library_state WHERE node_id = ? AND library_id = ?`, string(nodeID), string(libraryID))
	return err
}

// UpsertSyncDeferredOp inserts or updates one deferred sync operation.
func (s *Store) UpsertSyncDeferredOp(ctx context.Context, op SyncDeferredOp) error {
	if op.PayloadJSON == "" {
		op.PayloadJSON = "{}"
	}
	now := s.nowUnix()
	var nextRetry int64
	if !op.NextRetryAt.IsZero() {
		nextRetry = op.NextRetryAt.UTC().Unix()
	}
	_, err := s.mediaDB.ExecContext(ctx, `
		INSERT INTO sync_deferred_ops (library_id, sync_file_id, peer_node_id, op_kind, payload_json, reason, attempts, next_retry_at, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (library_id, sync_file_id, op_kind) DO UPDATE SET
			peer_node_id  = excluded.peer_node_id,
			payload_json  = excluded.payload_json,
			reason        = excluded.reason,
			attempts      = excluded.attempts,
			next_retry_at = excluded.next_retry_at,
			updated_at    = excluded.updated_at`,
		string(op.LibraryID), op.SyncFileID, string(op.PeerNodeID), op.OpKind,
		op.PayloadJSON, op.Reason, op.Attempts, nextRetry, now, now)
	return err
}

// ListSyncDeferredOps returns all deferred sync operations for libraryID.
func (s *Store) ListSyncDeferredOps(ctx context.Context, libraryID identity.LibraryID) ([]SyncDeferredOp, error) {
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT library_id, sync_file_id, peer_node_id, op_kind, payload_json, reason, attempts, next_retry_at, created_at, updated_at
		FROM sync_deferred_ops WHERE library_id = ? ORDER BY created_at ASC`, string(libraryID))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanSyncDeferredOps(rows)
}

// ListDueSyncDeferredOps returns deferred sync operations for libraryID whose
// next_retry_at is 0 or <= the store's current clock, excluding intentional
// encode_diff_keep_local skips.
func (s *Store) ListDueSyncDeferredOps(ctx context.Context, libraryID identity.LibraryID, limit int) ([]SyncDeferredOp, error) {
	if limit <= 0 || limit > 500 {
		limit = 200
	}
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT library_id, sync_file_id, peer_node_id, op_kind, payload_json, reason, attempts, next_retry_at, created_at, updated_at
		FROM sync_deferred_ops
		WHERE library_id = ? AND next_retry_at <= ? AND reason != ?
		ORDER BY next_retry_at ASC, created_at ASC
		LIMIT ?`, string(libraryID), s.nowUnix(), DeferredReasonEncodeDiffKeepLocal, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanSyncDeferredOps(rows)
}

func scanSyncDeferredOps(rows *sql.Rows) ([]SyncDeferredOp, error) {
	var out []SyncDeferredOp
	for rows.Next() {
		var op SyncDeferredOp
		var nextRetry, created, upd int64
		if err := rows.Scan(&op.LibraryID, &op.SyncFileID, &op.PeerNodeID, &op.OpKind,
			&op.PayloadJSON, &op.Reason, &op.Attempts, &nextRetry, &created, &upd); err != nil {
			return nil, err
		}
		if nextRetry > 0 {
			op.NextRetryAt = time.Unix(nextRetry, 0).UTC()
		}
		op.CreatedAt = time.Unix(created, 0).UTC()
		op.UpdatedAt = time.Unix(upd, 0).UTC()
		out = append(out, op)
	}
	return out, rows.Err()
}

// DeleteSyncDeferredOp removes one deferred sync operation.
func (s *Store) DeleteSyncDeferredOp(ctx context.Context, libraryID identity.LibraryID, syncFileID, opKind string) error {
	_, err := s.mediaDB.ExecContext(ctx, `
		DELETE FROM sync_deferred_ops WHERE library_id = ? AND sync_file_id = ? AND op_kind = ?`,
		string(libraryID), syncFileID, opKind)
	return err
}

// DeleteSyncDeferredOpsForPeer removes all deferred sync operations originating from peerNode.
func (s *Store) DeleteSyncDeferredOpsForPeer(ctx context.Context, peerNode identity.NodeID) error {
	_, err := s.mediaDB.ExecContext(ctx, `DELETE FROM sync_deferred_ops WHERE peer_node_id = ?`, string(peerNode))
	return err
}

// DeleteSyncDeferredOpsByReason removes all deferred sync operations matching
// (libraryID, reason) — e.g. clearing encode_diff_keep_local when changing policy.
func (s *Store) DeleteSyncDeferredOpsByReason(ctx context.Context, libraryID identity.LibraryID, reason string) error {
	_, err := s.mediaDB.ExecContext(ctx, `DELETE FROM sync_deferred_ops WHERE library_id = ? AND reason = ?`, string(libraryID), reason)
	return err
}

// CountSyncDeferredConflicts returns the number of deferred sync operations in
// libraryID that represent real conflicts/errors, excluding intentional
// encode_diff_keep_local skips (#23).
func (s *Store) CountSyncDeferredConflicts(ctx context.Context, libraryID identity.LibraryID) (int, error) {
	var cnt int
	err := s.mediaDB.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM sync_deferred_ops
		WHERE library_id = ? AND reason != ?`,
		string(libraryID), DeferredReasonEncodeDiffKeepLocal).Scan(&cnt)
	return cnt, err
}

const syncRecoveryCols = `recovery_id, library_id, sync_file_id, media_id, edition_id, reason, source_node_id, orig_root_path, orig_rel_path, recovery_path, orig_sha256, orig_bytes, orig_meta_json, state, expires_at, restored_at, created_at`

func scanSyncRecovery(scan func(dest ...any) error) (SyncRecoveryRecord, error) {
	var r SyncRecoveryRecord
	var exp, rest, created int64
	if err := scan(
		&r.RecoveryID, &r.LibraryID, &r.SyncFileID, &r.MediaID, &r.EditionID,
		&r.Reason, &r.SourceNodeID, &r.OrigRootPath, &r.OrigRelPath, &r.RecoveryPath,
		&r.OrigSHA256, &r.OrigBytes, &r.OrigMetaJSON, &r.State, &exp, &rest, &created,
	); err != nil {
		return SyncRecoveryRecord{}, err
	}
	if exp > 0 {
		r.ExpiresAt = time.Unix(exp, 0).UTC()
	}
	if rest > 0 {
		r.RestoredAt = time.Unix(rest, 0).UTC()
	}
	r.CreatedAt = time.Unix(created, 0).UTC()
	return r, nil
}

// RecordSyncRecovery persists a sync recovery-area entry.
func (s *Store) RecordSyncRecovery(ctx context.Context, r SyncRecoveryRecord) (SyncRecoveryRecord, error) {
	if r.RecoveryID == "" {
		r.RecoveryID = string(identity.NewFileID())
	}
	if r.State == "" {
		r.State = "committed"
	}
	if r.OrigMetaJSON == "" {
		r.OrigMetaJSON = "{}"
	}
	now := s.nowUnix()
	var exp int64
	if !r.ExpiresAt.IsZero() {
		exp = r.ExpiresAt.UTC().Unix()
	}
	_, err := s.mediaDB.ExecContext(ctx, `
		INSERT INTO sync_recovery (`+syncRecoveryCols+`)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?)
		ON CONFLICT (recovery_id) DO UPDATE SET
			recovery_path  = excluded.recovery_path,
			orig_sha256    = excluded.orig_sha256,
			orig_bytes     = excluded.orig_bytes,
			orig_meta_json = excluded.orig_meta_json,
			state          = excluded.state,
			expires_at     = excluded.expires_at`,
		r.RecoveryID, string(r.LibraryID), r.SyncFileID, string(r.MediaID), string(r.EditionID),
		r.Reason, string(r.SourceNodeID), r.OrigRootPath, r.OrigRelPath, r.RecoveryPath,
		r.OrigSHA256, r.OrigBytes, r.OrigMetaJSON, r.State, exp, now)
	if err != nil {
		return SyncRecoveryRecord{}, err
	}
	r.CreatedAt = time.Unix(now, 0).UTC()
	return r, nil
}

// GetSyncRecovery loads one sync_recovery entry by recoveryID.
func (s *Store) GetSyncRecovery(ctx context.Context, recoveryID string) (SyncRecoveryRecord, error) {
	return scanSyncRecovery(s.mediaDB.QueryRowContext(ctx, `SELECT `+syncRecoveryCols+` FROM sync_recovery WHERE recovery_id = ?`, recoveryID).Scan)
}

// ListSyncRecoveries returns sync_recovery records filtered by optional
// libraryID and state, ordered newest first. Passing state == "active" matches
// both "committed" and "needs_attention" rows.
func (s *Store) ListSyncRecoveries(ctx context.Context, libraryID identity.LibraryID, state string, limit int) ([]SyncRecoveryRecord, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	where := []string{"1=1"}
	var args []any
	if libraryID != "" {
		where = append(where, `library_id = ?`)
		args = append(args, string(libraryID))
	}
	if state == "active" {
		where = append(where, `state IN ('committed', 'needs_attention')`)
	} else if state != "" {
		where = append(where, `state = ?`)
		args = append(args, state)
	}
	args = append(args, limit)
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT `+syncRecoveryCols+` FROM sync_recovery
		WHERE `+strings.Join(where, " AND ")+`
		ORDER BY created_at DESC LIMIT ?`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []SyncRecoveryRecord
	for rows.Next() {
		r, err := scanSyncRecovery(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// ListExpiredSyncRecoveries returns committed, un-restored sync_recovery entries
// whose expires_at has passed according to the store's clock.
// Notes: needs_attention entries are never expired automatically.
func (s *Store) ListExpiredSyncRecoveries(ctx context.Context, limit int) ([]SyncRecoveryRecord, error) {
	if limit <= 0 || limit > 500 {
		limit = 200
	}
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT `+syncRecoveryCols+` FROM sync_recovery
		WHERE state = 'committed' AND restored_at = 0 AND expires_at > 0 AND expires_at <= ?
		ORDER BY expires_at ASC LIMIT ?`, s.nowUnix(), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []SyncRecoveryRecord
	for rows.Next() {
		r, err := scanSyncRecovery(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// UpdateSyncRecoveryState updates the state column of a sync_recovery row.
func (s *Store) UpdateSyncRecoveryState(ctx context.Context, recoveryID, state string) error {
	res, err := s.mediaDB.ExecContext(ctx, `UPDATE sync_recovery SET state = ? WHERE recovery_id = ?`, state, recoveryID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return sql.ErrNoRows
	}
	return nil
}

// MarkSyncRecoveryRestored marks a sync_recovery row as restored at the current clock time.
func (s *Store) MarkSyncRecoveryRestored(ctx context.Context, recoveryID string) error {
	res, err := s.mediaDB.ExecContext(ctx, `UPDATE sync_recovery SET state = 'restored', restored_at = ? WHERE recovery_id = ?`, s.nowUnix(), recoveryID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return sql.ErrNoRows
	}
	return nil
}

// UpsertSyncMoveJournal inserts or updates a two-phase sync move journal entry.
func (s *Store) UpsertSyncMoveJournal(ctx context.Context, e SyncMoveJournalEntry) (SyncMoveJournalEntry, error) {
	if e.OpID == "" {
		e.OpID = string(identity.NewFileID())
	}
	if e.Stage == "" {
		e.Stage = "to_tmp"
	}
	now := s.nowUnix()
	_, err := s.mediaDB.ExecContext(ctx, `
		INSERT INTO sync_move_journal (op_id, library_id, sync_file_id, root_path, src_rel, tmp_rel, dst_rel, content_hash, stage, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (op_id) DO UPDATE SET
			tmp_rel = excluded.tmp_rel,
			stage   = excluded.stage`,
		e.OpID, string(e.LibraryID), e.SyncFileID, filepath.Clean(e.RootPath),
		filepath.ToSlash(e.SrcRel), filepath.ToSlash(e.TmpRel), filepath.ToSlash(e.DstRel),
		e.ContentHash, e.Stage, now)
	if err != nil {
		return SyncMoveJournalEntry{}, err
	}
	e.CreatedAt = time.Unix(now, 0).UTC()
	return e, nil
}

// UpdateSyncMoveJournalStage advances the stage of one sync_move_journal entry.
func (s *Store) UpdateSyncMoveJournalStage(ctx context.Context, opID, stage string) error {
	_, err := s.mediaDB.ExecContext(ctx, `UPDATE sync_move_journal SET stage = ? WHERE op_id = ?`, stage, opID)
	return err
}

// ListPendingSyncMoveJournal returns sync_move_journal entries not yet marked
// 'done' or 'rolled_back', optionally filtered by libraryID.
func (s *Store) ListPendingSyncMoveJournal(ctx context.Context, libraryID identity.LibraryID) ([]SyncMoveJournalEntry, error) {
	var rows *sql.Rows
	var err error
	if libraryID == "" {
		rows, err = s.mediaDB.QueryContext(ctx, `
			SELECT op_id, library_id, sync_file_id, root_path, src_rel, tmp_rel, dst_rel, content_hash, stage, created_at
			FROM sync_move_journal WHERE stage NOT IN ('done', 'rolled_back') ORDER BY created_at ASC`)
	} else {
		rows, err = s.mediaDB.QueryContext(ctx, `
			SELECT op_id, library_id, sync_file_id, root_path, src_rel, tmp_rel, dst_rel, content_hash, stage, created_at
			FROM sync_move_journal WHERE library_id = ? AND stage NOT IN ('done', 'rolled_back') ORDER BY created_at ASC`, string(libraryID))
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []SyncMoveJournalEntry
	for rows.Next() {
		var e SyncMoveJournalEntry
		var created int64
		if err := rows.Scan(&e.OpID, &e.LibraryID, &e.SyncFileID, &e.RootPath, &e.SrcRel, &e.TmpRel, &e.DstRel, &e.ContentHash, &e.Stage, &created); err != nil {
			return nil, err
		}
		e.CreatedAt = time.Unix(created, 0).UTC()
		out = append(out, e)
	}
	return out, rows.Err()
}

// DeleteSyncMoveJournal deletes one sync_move_journal entry by opID.
func (s *Store) DeleteSyncMoveJournal(ctx context.Context, opID string) error {
	_, err := s.mediaDB.ExecContext(ctx, `DELETE FROM sync_move_journal WHERE op_id = ?`, opID)
	return err
}

const syncLibraryGuardCols = `library_id, sync_group_id, library_name, paused, reason, detail_code, origin_node_id, detail, affected_root_hash, expected_files, observed_missing, tripped_at, resumed_at, guard_rev, peer_bindings_json`

func scanSyncLibraryGuard(scan func(dest ...any) error) (SyncLibraryGuard, error) {
	var g SyncLibraryGuard
	var paused int
	var tripped, resumed int64
	var bindingsJSON string
	if err := scan(
		&g.LibraryID, &g.SyncGroupID, &g.LibraryName, &paused, &g.Reason, &g.DetailCode,
		&g.OriginNodeID, &g.Detail, &g.AffectedRootHash, &g.ExpectedFiles, &g.ObservedMissing,
		&tripped, &resumed, &g.GuardRev, &bindingsJSON,
	); err != nil {
		return SyncLibraryGuard{}, err
	}
	g.Paused = paused != 0
	if tripped > 0 {
		g.TrippedAt = time.Unix(tripped, 0).UTC()
	}
	if resumed > 0 {
		g.ResumedAt = time.Unix(resumed, 0).UTC()
	}
	if bindingsJSON != "" && bindingsJSON != "[]" {
		_ = json.Unmarshal([]byte(bindingsJSON), &g.PeerBindings)
	}
	if g.PeerBindings == nil {
		g.PeerBindings = []SyncPeerBinding{}
	}
	return g, nil
}

// UpsertSyncLibraryGuard inserts or updates a persistent library sync guard.
// Notes: sync_library_guards has no FK to libraries so the row remains intact
// even after DELETE FROM libraries.
func (s *Store) UpsertSyncLibraryGuard(ctx context.Context, g SyncLibraryGuard) error {
	if g.LibraryID == "" {
		return errors.New("storage: empty libraryID for sync guard")
	}
	bindingsJSON := "[]"
	if len(g.PeerBindings) > 0 {
		if b, err := json.Marshal(g.PeerBindings); err == nil {
			bindingsJSON = string(b)
		}
	}
	var tripped, resumed int64
	if !g.TrippedAt.IsZero() {
		tripped = g.TrippedAt.UTC().Unix()
	}
	if !g.ResumedAt.IsZero() {
		resumed = g.ResumedAt.UTC().Unix()
	}
	_, err := s.mediaDB.ExecContext(ctx, `
		INSERT INTO sync_library_guards (`+syncLibraryGuardCols+`)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (library_id) DO UPDATE SET
			sync_group_id      = excluded.sync_group_id,
			library_name       = excluded.library_name,
			paused             = excluded.paused,
			reason             = excluded.reason,
			detail_code        = excluded.detail_code,
			origin_node_id     = excluded.origin_node_id,
			detail             = excluded.detail,
			affected_root_hash = excluded.affected_root_hash,
			expected_files     = excluded.expected_files,
			observed_missing   = excluded.observed_missing,
			tripped_at         = excluded.tripped_at,
			resumed_at         = excluded.resumed_at,
			guard_rev          = excluded.guard_rev,
			peer_bindings_json = excluded.peer_bindings_json`,
		string(g.LibraryID), g.SyncGroupID, g.LibraryName, boolInt(g.Paused),
		g.Reason, g.DetailCode, string(g.OriginNodeID), RedactLog(g.Detail),
		g.AffectedRootHash, g.ExpectedFiles, g.ObservedMissing,
		tripped, resumed, g.GuardRev, bindingsJSON)
	return err
}

// GetSyncLibraryGuard loads the guard row for libraryID, if present.
func (s *Store) GetSyncLibraryGuard(ctx context.Context, libraryID identity.LibraryID) (SyncLibraryGuard, bool, error) {
	g, err := scanSyncLibraryGuard(s.mediaDB.QueryRowContext(ctx, `
		SELECT `+syncLibraryGuardCols+` FROM sync_library_guards WHERE library_id = ?`, string(libraryID)).Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return SyncLibraryGuard{}, false, nil
	}
	if err != nil {
		return SyncLibraryGuard{}, false, err
	}
	return g, true, nil
}

// ListSyncLibraryGuards returns all guard rows (or only paused=1 rows when pausedOnly is true).
func (s *Store) ListSyncLibraryGuards(ctx context.Context, pausedOnly bool) ([]SyncLibraryGuard, error) {
	q := `SELECT ` + syncLibraryGuardCols + ` FROM sync_library_guards`
	if pausedOnly {
		q += ` WHERE paused = 1`
	}
	q += ` ORDER BY tripped_at DESC, library_id ASC`
	rows, err := s.mediaDB.QueryContext(ctx, q)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []SyncLibraryGuard
	for rows.Next() {
		g, err := scanSyncLibraryGuard(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, g)
	}
	return out, rows.Err()
}

// DeleteSyncLibraryGuard removes a guard row for libraryID (e.g. after unlink or rebind).
func (s *Store) DeleteSyncLibraryGuard(ctx context.Context, libraryID identity.LibraryID) error {
	_, err := s.mediaDB.ExecContext(ctx, `DELETE FROM sync_library_guards WHERE library_id = ?`, string(libraryID))
	return err
}

// SnapshotLibraryPeerBindings returns all peers currently configured with
// sync_mode = 'sync' for libraryID.
func (s *Store) SnapshotLibraryPeerBindings(ctx context.Context, libraryID identity.LibraryID) ([]SyncPeerBinding, error) {
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT node_id, remote_library_id, sync_group_id
		FROM peer_library_permissions
		WHERE library_id = ? AND sync_mode = ?
		ORDER BY node_id ASC`, string(libraryID), SyncModeSync)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []SyncPeerBinding
	for rows.Next() {
		var b SyncPeerBinding
		if err := rows.Scan(&b.NodeID, &b.RemoteLibraryID, &b.SyncGroupID); err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

// DeleteLibraryWithGuard atomically snapshots active sync peer bindings for
// libraryID into sync_library_guards (when at least one peer has sync_mode ==
// 'sync'), deletes the library row without emitting sync_file_tombstones or
// touching files on disk, and marks local catalog entries for libraryID deleted.
// Returns: the persisted SyncLibraryGuard if at least one sync peer existed
// (nil otherwise), or an error (sql.ErrNoRows if libraryID does not exist).
func (s *Store) DeleteLibraryWithGuard(ctx context.Context, libraryID identity.LibraryID, reason, detail string) (*SyncLibraryGuard, error) {
	if reason == "" {
		reason = GuardReasonLibraryRemoved
	}
	tx, err := s.mediaDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	var libName, syncGroupID string
	if err := tx.QueryRowContext(ctx, `SELECT name, sync_group_id FROM libraries WHERE library_id = ?`, string(libraryID)).Scan(&libName, &syncGroupID); err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT node_id, remote_library_id, sync_group_id
		FROM peer_library_permissions
		WHERE library_id = ? AND sync_mode = ?
		ORDER BY node_id ASC`, string(libraryID), SyncModeSync)
	if err != nil {
		return nil, err
	}
	var bindings []SyncPeerBinding
	for rows.Next() {
		var b SyncPeerBinding
		if err := rows.Scan(&b.NodeID, &b.RemoteLibraryID, &b.SyncGroupID); err != nil {
			_ = rows.Close()
			return nil, err
		}
		bindings = append(bindings, b)
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}

	var guard *SyncLibraryGuard
	if len(bindings) > 0 {
		var prevRev int64
		_ = tx.QueryRowContext(ctx, `SELECT guard_rev FROM sync_library_guards WHERE library_id = ?`, string(libraryID)).Scan(&prevRev)
		nextRev := prevRev + 1
		now := s.nowUnix()
		bindingsJSON, _ := json.Marshal(bindings)
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO sync_library_guards (`+syncLibraryGuardCols+`)
			VALUES (?, ?, ?, 1, ?, '', ?, ?, '', 0, 0, ?, 0, ?, ?)
			ON CONFLICT (library_id) DO UPDATE SET
				sync_group_id      = excluded.sync_group_id,
				library_name       = excluded.library_name,
				paused             = 1,
				reason             = excluded.reason,
				detail_code        = '',
				origin_node_id     = excluded.origin_node_id,
				detail             = excluded.detail,
				tripped_at         = excluded.tripped_at,
				resumed_at         = 0,
				guard_rev          = excluded.guard_rev,
				peer_bindings_json = excluded.peer_bindings_json`,
			string(libraryID), syncGroupID, libName, reason, string(s.localNode), RedactLog(detail),
			now, nextRev, string(bindingsJSON)); err != nil {
			return nil, err
		}
		guard = &SyncLibraryGuard{
			LibraryID:    libraryID,
			SyncGroupID:  syncGroupID,
			LibraryName:  libName,
			Paused:       true,
			Reason:       reason,
			OriginNodeID: s.localNode,
			Detail:       RedactLog(detail),
			TrippedAt:    time.Unix(now, 0).UTC(),
			GuardRev:     nextRev,
			PeerBindings: bindings,
		}
	}

	if _, err := tx.ExecContext(ctx, `DELETE FROM libraries WHERE library_id = ?`, string(libraryID)); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	s.stopPlaybacks("", libraryID)
	if _, err := s.MarkLocalCatalogLibraryDeleted(ctx, libraryID); err != nil {
		return guard, err
	}
	return guard, nil
}

// ListLibraryFetchProviders returns per-library provider overrides ordered by priority.
func (s *Store) ListLibraryFetchProviders(ctx context.Context, libraryID identity.LibraryID) ([]LibraryFetchProvider, error) {
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT library_id, provider_id, enabled, priority, updated_at
		FROM library_fetch_providers WHERE library_id = ?
		ORDER BY priority ASC, provider_id ASC`, string(libraryID))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []LibraryFetchProvider
	for rows.Next() {
		var p LibraryFetchProvider
		var en int
		var upd int64
		if err := rows.Scan(&p.LibraryID, &p.ProviderID, &en, &p.Priority, &upd); err != nil {
			return nil, err
		}
		p.Enabled = en != 0
		if upd > 0 {
			p.UpdatedAt = time.Unix(upd, 0).UTC()
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// UpsertLibraryFetchProvider inserts or updates one per-library provider override.
func (s *Store) UpsertLibraryFetchProvider(ctx context.Context, p LibraryFetchProvider) error {
	_, err := s.mediaDB.ExecContext(ctx, `
		INSERT INTO library_fetch_providers (library_id, provider_id, enabled, priority, updated_at)
		VALUES (?, ?, ?, ?, ?)
		ON CONFLICT (library_id, provider_id) DO UPDATE SET
			enabled    = excluded.enabled,
			priority   = excluded.priority,
			updated_at = excluded.updated_at`,
		string(p.LibraryID), p.ProviderID, boolInt(p.Enabled), p.Priority, s.nowUnix())
	return err
}

// ReplaceLibraryFetchProviders atomically replaces all provider overrides for libraryID.
func (s *Store) ReplaceLibraryFetchProviders(ctx context.Context, libraryID identity.LibraryID, providers []LibraryFetchProvider) error {
	tx, err := s.mediaDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `DELETE FROM library_fetch_providers WHERE library_id = ?`, string(libraryID)); err != nil {
		return err
	}
	now := s.nowUnix()
	for _, p := range providers {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO library_fetch_providers (library_id, provider_id, enabled, priority, updated_at)
			VALUES (?, ?, ?, ?, ?)`,
			string(libraryID), p.ProviderID, boolInt(p.Enabled), p.Priority, now); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// ListLibraryFetchFieldPriorities returns per-library per-field provider order overrides.
func (s *Store) ListLibraryFetchFieldPriorities(ctx context.Context, libraryID identity.LibraryID) (map[string][]string, error) {
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT field_name, providers_json FROM library_fetch_field_priorities WHERE library_id = ?`, string(libraryID))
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

// SetLibraryFetchFieldPriority persists or deletes a per-library preferred
// provider list for fieldName.
func (s *Store) SetLibraryFetchFieldPriority(ctx context.Context, libraryID identity.LibraryID, fieldName string, providers []string) error {
	fieldName = strings.TrimSpace(fieldName)
	if fieldName == "" {
		return errors.New("storage: empty field name")
	}
	if len(providers) == 0 {
		_, err := s.mediaDB.ExecContext(ctx, `DELETE FROM library_fetch_field_priorities WHERE library_id = ? AND field_name = ?`, string(libraryID), fieldName)
		return err
	}
	raw, _ := json.Marshal(providers)
	_, err := s.mediaDB.ExecContext(ctx, `
		INSERT INTO library_fetch_field_priorities (library_id, field_name, providers_json, updated_at)
		VALUES (?, ?, ?, ?)
		ON CONFLICT (library_id, field_name) DO UPDATE SET
			providers_json = excluded.providers_json,
			updated_at     = excluded.updated_at`,
		string(libraryID), fieldName, string(raw), s.nowUnix())
	return err
}

// SetPeerLibrarySyncMode sets the sharing/sync mode (stream|sync) for
// (nodeID, libraryID), applies the canonical flag mapping (rejecting sync for
// mobile peers with ErrMobileSyncUnsupported), keeps stream/AV1/download and
// paired_peers.can_sync_userdata enabled, and bumps granted_perm_version.
func (s *Store) SetPeerLibrarySyncMode(ctx context.Context, nodeID identity.NodeID, libraryID identity.LibraryID, mode string, remoteLibraryID identity.LibraryID, syncGroupID string, _ bool) (PeerLibraryPermission, error) {
	mode = strings.ToLower(strings.TrimSpace(mode))
	if mode == "on" {
		mode = SyncModeStream
	}
	if mode != SyncModeStream && mode != SyncModeSync {
		return PeerLibraryPermission{}, fmt.Errorf("storage: invalid sync mode %q", mode)
	}
	tx, err := s.mediaDB.BeginTx(ctx, nil)
	if err != nil {
		return PeerLibraryPermission{}, err
	}
	defer tx.Rollback()

	var deviceKind string
	if err := tx.QueryRowContext(ctx, `SELECT device_kind FROM paired_peers WHERE node_id = ?`, string(nodeID)).Scan(&deviceKind); err != nil {
		return PeerLibraryPermission{}, err
	}
	if mode == SyncModeSync && deviceKind == DeviceKindMobile {
		return PeerLibraryPermission{}, ErrMobileSyncUnsupported
	}

	perm := PeerLibraryPermission{
		NodeID:          nodeID,
		LibraryID:       libraryID,
		SyncMode:        mode,
		RemoteLibraryID: remoteLibraryID,
		SyncGroupID:     syncGroupID,
		CanBrowse:       true,
		CanPlay:         true,
		CanAV1:          true,
		CanDownload:     true,
	}
	switch mode {
	case SyncModeStream:
		perm.RemoteLibraryID = ""
		perm.SyncGroupID = ""
	case SyncModeSync:
		perm.CanEdit = true
		perm.CanSync = true
		perm.CanFiles = true
		perm.CanBackup = true
	}

	now := s.nowUnix()
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO peer_library_permissions (node_id, library_id, can_browse, can_play, can_edit, can_backup, can_av1, can_files, can_download, sync_mode, remote_library_id, sync_group_id, can_sync, updated_at)
		VALUES (?, ?, 1, 1, ?, ?, 1, ?, 1, ?, ?, ?, ?, ?)
		ON CONFLICT (node_id, library_id) DO UPDATE SET
			can_browse        = 1,
			can_play          = 1,
			can_edit          = excluded.can_edit,
			can_backup        = excluded.can_backup,
			can_av1           = 1,
			can_files         = excluded.can_files,
			can_download      = 1,
			sync_mode         = excluded.sync_mode,
			remote_library_id = excluded.remote_library_id,
			sync_group_id     = excluded.sync_group_id,
			can_sync          = excluded.can_sync,
			updated_at        = excluded.updated_at`,
		string(perm.NodeID), string(perm.LibraryID),
		boolInt(perm.CanEdit),
		boolInt(perm.CanBackup), boolInt(perm.CanFiles),
		perm.SyncMode, string(perm.RemoteLibraryID), perm.SyncGroupID, boolInt(perm.CanSync), now); err != nil {
		return PeerLibraryPermission{}, err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE paired_peers
		SET granted_perm_version = granted_perm_version + 1,
		    can_sync_userdata = 1
		WHERE node_id = ?`, string(nodeID)); err != nil {
		return PeerLibraryPermission{}, err
	}
	if err := tx.Commit(); err != nil {
		return PeerLibraryPermission{}, err
	}
	return s.GetPeerLibraryPermission(ctx, nodeID, libraryID)
}

// ListLibraryPeerPermissions returns all peer_library_permissions rows for libraryID.
func (s *Store) ListLibraryPeerPermissions(ctx context.Context, libraryID identity.LibraryID) ([]PeerLibraryPermission, error) {
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT node_id, library_id, can_browse, can_play, can_edit, can_backup, can_av1, can_files, can_download, sync_mode, remote_library_id, sync_group_id, can_sync, updated_at
		FROM peer_library_permissions WHERE library_id = ? ORDER BY node_id ASC`, string(libraryID))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanPeerLibraryPermissions(rows)
}

// ListPeerPermissionsBySyncGroup returns all peer_library_permissions rows sharing syncGroupID.
func (s *Store) ListPeerPermissionsBySyncGroup(ctx context.Context, syncGroupID string) ([]PeerLibraryPermission, error) {
	if syncGroupID == "" {
		return nil, nil
	}
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT node_id, library_id, can_browse, can_play, can_edit, can_backup, can_av1, can_files, can_download, sync_mode, remote_library_id, sync_group_id, can_sync, updated_at
		FROM peer_library_permissions WHERE sync_group_id = ? ORDER BY library_id ASC, node_id ASC`, syncGroupID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanPeerLibraryPermissions(rows)
}

func scanPeerLibraryPermissions(rows *sql.Rows) ([]PeerLibraryPermission, error) {
	var out []PeerLibraryPermission
	for rows.Next() {
		var p PeerLibraryPermission
		var b, pl, ed, bk, av, fl, sy int
		var upd int64
		if err := rows.Scan(&p.NodeID, &p.LibraryID, &b, &pl, &ed, &bk, &av, &fl, &p.CanDownload, &p.SyncMode, &p.RemoteLibraryID, &p.SyncGroupID, &sy, &upd); err != nil {
			return nil, err
		}
		p.CanBrowse = true
		p.CanPlay = true
		p.CanEdit = ed != 0
		p.CanBackup = bk != 0
		p.CanAV1 = true
		p.CanFiles = fl != 0
		p.CanDownload = true
		p.CanSync = sy != 0
		if strings.EqualFold(strings.TrimSpace(p.SyncMode), SyncModeSync) || p.CanSync {
			p.SyncMode = SyncModeSync
		} else {
			p.SyncMode = SyncModeStream
		}
		if upd > 0 {
			p.UpdatedAt = time.Unix(upd, 0).UTC()
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// PrunePeerFromSyncGuards removes peerNode from every sync_library_guards
// PeerBindings snapshot and deletes any orphaned library_removed guard that no
// longer references any remaining paired peer.
func (s *Store) PrunePeerFromSyncGuards(ctx context.Context, peerNode identity.NodeID) error {
	if peerNode == "" {
		return nil
	}
	guards, err := s.ListSyncLibraryGuards(ctx, false)
	if err != nil {
		return err
	}
	for _, g := range guards {
		kept := make([]SyncPeerBinding, 0, len(g.PeerBindings))
		changed := false
		for _, b := range g.PeerBindings {
			if b.NodeID == peerNode {
				changed = true
				continue
			}
			kept = append(kept, b)
		}
		if !changed {
			continue
		}
		if g.Reason == GuardReasonLibraryRemoved && len(kept) == 0 {
			if err := s.DeleteSyncLibraryGuard(ctx, g.LibraryID); err != nil {
				return err
			}
			continue
		}
		g.PeerBindings = kept
		if err := s.UpsertSyncLibraryGuard(ctx, g); err != nil {
			return err
		}
	}
	return nil
}

// DismissOrphanedLocalGuard deletes a paused sync_library_guards row for
// libraryID when zero active sync peers remain bound to that library (for
// example after the user removed all previously synced peer devices).
// Returns: nil if dismissed, or an error if active sync peers still depend on it.
func (s *Store) DismissOrphanedLocalGuard(ctx context.Context, libraryID identity.LibraryID) error {
	g, found, err := s.GetSyncLibraryGuard(ctx, libraryID)
	if err != nil {
		return err
	}
	if !found {
		return nil
	}
	bindings, _ := s.SnapshotLibraryPeerBindings(ctx, libraryID)
	if len(bindings) > 0 {
		return errors.New("storage: library still has active sync peers")
	}
	for _, b := range g.PeerBindings {
		if paired, _ := s.isPairedPeer(ctx, b.NodeID); paired {
			return errors.New("storage: guard still references paired peers")
		}
	}
	return s.DeleteSyncLibraryGuard(ctx, libraryID)
}

// ClearSyncPeerLibraryError clears last_error on (nodeID, libraryID) and
// transitions stale error/offline (or zero-conflict) states back to their
// clean baseline state without altering paused_warning safety guards.
func (s *Store) ClearSyncPeerLibraryError(ctx context.Context, nodeID identity.NodeID, libraryID identity.LibraryID) error {
	st, found, err := s.GetSyncPeerLibraryState(ctx, nodeID, libraryID)
	if err != nil || !found {
		return err
	}
	if st.State == SyncStatePausedWarning {
		return nil
	}
	conflicts, _ := s.CountSyncDeferredConflicts(ctx, libraryID)
	st.ConflictCount = conflicts
	st.LastError = ""
	perm, _ := s.GetPeerLibraryPermission(ctx, nodeID, libraryID)
	switch st.State {
	case SyncStateError, SyncStateOffline:
		switch {
		case perm.SyncMode != SyncModeSync:
			st.State = SyncStateStreamOnly
		case conflicts > 0:
			st.State = SyncStateConflict
		case st.InitialDedupDone:
			st.State = SyncStateIdle
		case perm.RemoteLibraryID != "" || st.RemoteLibraryID != "":
			st.State = SyncStateAwaitingInitialPlan
		default:
			st.State = SyncStateAwaitingPeer
		}
	case SyncStateConflict:
		if conflicts == 0 {
			if perm.SyncMode != SyncModeSync {
				st.State = SyncStateStreamOnly
			} else if st.InitialDedupDone {
				st.State = SyncStateIdle
			} else {
				st.State = SyncStateAwaitingInitialPlan
			}
		}
	}
	return s.UpsertSyncPeerLibraryState(ctx, st)
}

// DeleteSyncDeferredConflictByKey removes conflict-type sync_deferred_ops rows
// associated with a resolved or dismissed sync_path_conflict review item and
// reconciles conflict_count/state on all sync_peer_library_state rows for libraryID.
func (s *Store) DeleteSyncDeferredConflictByKey(ctx context.Context, libraryID identity.LibraryID, mediaID identity.MediaID, conflictKey string) error {
	var syncFileID string
	if parts := strings.Split(strings.TrimSpace(conflictKey), ":"); len(parts) >= 4 {
		if libraryID == "" {
			libraryID = identity.LibraryID(parts[1])
		}
		syncFileID = strings.TrimSpace(parts[2])
	}
	if libraryID == "" {
		return nil
	}
	if syncFileID != "" {
		if _, err := s.mediaDB.ExecContext(ctx, `
			DELETE FROM sync_deferred_ops
			WHERE library_id = ? AND sync_file_id = ? AND reason != ?`,
			string(libraryID), syncFileID, DeferredReasonEncodeDiffKeepLocal); err != nil {
			return err
		}
	} else if mediaID != "" {
		if _, err := s.mediaDB.ExecContext(ctx, `
			DELETE FROM sync_deferred_ops
			WHERE library_id = ? AND reason != ?
			  AND sync_file_id IN (SELECT sync_file_id FROM media_files WHERE library_id = ? AND media_id = ? AND sync_file_id != '')`,
			string(libraryID), DeferredReasonEncodeDiffKeepLocal, string(libraryID), string(mediaID)); err != nil {
			return err
		}
	}
	conflicts, _ := s.CountSyncDeferredConflicts(ctx, libraryID)
	states, err := s.ListSyncPeerLibraryStatesByLibrary(ctx, libraryID)
	if err != nil {
		return err
	}
	for _, st := range states {
		if st.ConflictCount == conflicts && !(conflicts == 0 && st.State == SyncStateConflict) {
			continue
		}
		st.ConflictCount = conflicts
		if conflicts == 0 && st.State == SyncStateConflict {
			st.LastError = ""
			if st.InitialDedupDone {
				st.State = SyncStateIdle
			} else {
				st.State = SyncStateAwaitingInitialPlan
			}
		}
		_ = s.UpsertSyncPeerLibraryState(ctx, st)
	}
	return nil
}
