// Package peersync implements Media Core's symmetric, pull-based peer library
// synchronization engine over pinned mTLS 1.3 (/peer/v1/sync/*).
//
// Invariants:
//   - Each node is the sole writer to its own local disk and SQLite stores.
//   - Peer root_path values are NEVER transmitted over /peer/v1/sync/*.
//   - Remote files are requested strictly by FileID, and sidecars strictly by
//     SidecarPathHash(rel_path); raw paths are never accepted to open files.
//   - Conflict and revision tie-breaks strictly follow (rev, nodeID) descending.
//   - Synced media files carry FileRoleOriginal (or FileRoleAV1Derivative),
//     never FileRoleBackupCopy.
//   - Paused library guards (#21) return HTTP 423 Locked and never auto-resume.
package peersync

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"golang.org/x/text/unicode/norm"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/probe"
	"github.com/YuanZhe-99/MyGo-MediaCore/safefs"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// Core transfer, paging, retention, and hidden-directory constants.
const (
	SyncChunkSize               int64 = 8 << 20 // 8 MiB
	InitialPlanTTL                    = 30 * time.Minute
	InitialPlanSampleLimit            = 50
	DefaultChangesLimit               = 500
	DefaultMetaChangesLimit           = 200
	DefaultFingerprintPageLimit       = 1000
	MaxHashBatchSize                  = 50
	MaxSidecarBytes             int64 = 64 << 20
	MaxAssetBytes               int64 = 32 << 20
)

// sync_recovery reason values persisted when relocating displaced or deleted files.
const (
	RecoveryReasonRemoteDelete       = "remote_delete"
	RecoveryReasonRemoteReplace      = "remote_replace"
	RecoveryReasonLocalDelete        = "local_delete"
	RecoveryReasonConflictLoser      = "conflict_loser"
	RecoveryReasonBaselinePrune      = "baseline_prune"
	RecoveryReasonSupersededByEncode = "superseded_by_encode"
	RecoveryReasonEncodeDiffPrune    = "encode_diff_prune"
	RecoveryReasonDuplicateCleanup   = "duplicate_cleanup"
)

// sync_deferred_ops reason values (encode_diff_keep_local is excluded from conflicts).
const (
	DeferredReasonRootOffline         = "root_offline"
	DeferredReasonPathConflict        = "path_conflict"
	DeferredReasonInvalidPlatformPath = "invalid_platform_path"
	DeferredReasonCaseCollision       = "case_collision"
	DeferredReasonIOError             = "io_error"
	DeferredReasonEncodeDiffKeepLocal = storage.DeferredReasonEncodeDiffKeepLocal
)

// review_items kind values created by peersync.
const (
	ReviewKindPathConflict = "sync_path_conflict"
	ReviewKindEncodeDiff   = "encode_diff"
)

// Local initial-sync plan mode strings accepted by PlanInitialSync.
// Over /peer/v1, baseline_local/baseline_remote are canonicalized to
// {initialMode: "baseline", baselineNodeId: "<nodeID>"}.
const (
	PlanModeMerge          = "merge"
	PlanModeBaselineLocal  = "baseline_local"
	PlanModeBaselineRemote = "baseline_remote"

	// WireEncodeDiffPreferNode is the canonical wire value used alongside
	// encodeWinnerNodeId in place of perspective-dependent prefer_local/prefer_remote.
	WireEncodeDiffPreferNode = "prefer_node"
)

// Guard push action strings for POST /peer/v1/sync/guard.
const (
	GuardActionPaused   = "paused"
	GuardActionResumed  = "resumed"
	GuardActionUnlinked = "unlinked"
)

// Sentinel errors returned by Engine methods so local HTTP handlers can map
// them cleanly to 400/403/404/409/423 status codes.
var (
	ErrMobileSyncUnsupported  = storage.ErrMobileSyncUnsupported
	ErrInvalidMode            = errors.New("peersync: invalid sync mode")
	ErrInvalidPolicy          = errors.New("peersync: invalid encode diff policy")
	ErrSyncForbidden          = errors.New("peersync: sync permission denied")
	ErrSyncRequestNotFound    = errors.New("peersync: sync request not found")
	ErrSyncRequestConflict    = errors.New("peersync: sync request is no longer pending")
	ErrSyncRequestInvalid     = errors.New("peersync: invalid sync request")
	ErrLibraryPaused          = errors.New("peersync: library sync paused by safety guard")
	ErrRootOffline            = errors.New("peersync: library root is offline or unhealthy")
	ErrRootStillUnhealthy     = errors.New("peersync: library root is still unhealthy")
	ErrMassDeleteUnconfirmed  = errors.New("peersync: mass deletion persists without explicit confirmation")
	ErrPlanNotFound           = errors.New("peersync: initial sync plan not found")
	ErrPlanExpired            = errors.New("peersync: initial sync plan expired")
	ErrPlanStale              = errors.New("peersync: plan_stale")
	ErrPlaybackPaused         = errors.New("peersync: transfer paused while playback is active")
	ErrFileModifiedSinceCheck = errors.New("peersync: file changed since deletion was recorded")
	ErrGuardRequiresResolve   = errors.New("peersync: removed library must be resolved via unlink or rebind")
	ErrInvalidResolveAction   = errors.New("peersync: resolve action must be unlink or rebind")
)

// GuardLockedError wraps ErrLibraryPaused with the structured 423 Locked
// payload returned by a paused local or remote library.
type GuardLockedError struct {
	Guard GuardPayload
}

// Error returns a concise description of the guard pause without raw paths.
func (e *GuardLockedError) Error() string {
	return fmt.Sprintf("peersync: library paused (%s)", e.Guard.Reason)
}

// Unwrap reports ErrLibraryPaused for errors.Is checks.
func (e *GuardLockedError) Unwrap() error { return ErrLibraryPaused }

// GuardPayload is the wire representation for HTTP 423 Locked responses,
// POST /peer/v1/sync/guard pushes, and guard entries inside GET /sync/libraries.
// Notes: contains no raw filesystem paths.
type GuardPayload struct {
	State           string             `json:"state"`
	LibraryID       identity.LibraryID `json:"libraryId"`
	SyncGroupID     string             `json:"syncGroupId,omitempty"`
	LibraryName     string             `json:"libraryName,omitempty"`
	Paused          bool               `json:"paused"`
	Action          string             `json:"action,omitempty"` // "paused", "resumed", "unlinked"
	Reason          string             `json:"reason"`
	DetailCode      string             `json:"detailCode,omitempty"`
	OriginNodeID    identity.NodeID    `json:"originNodeId,omitempty"`
	GuardRev        int64              `json:"guardRev"`
	ExpectedFiles   int                `json:"expectedFiles,omitempty"`
	ObservedMissing int                `json:"observedMissing,omitempty"`
}

func guardPayloadFromRecord(g storage.SyncLibraryGuard, action string) GuardPayload {
	state := storage.SyncStatePausedWarning
	if !g.Paused {
		state = storage.SyncStateIdle
	}
	return GuardPayload{
		State:           state,
		LibraryID:       g.LibraryID,
		SyncGroupID:     g.SyncGroupID,
		LibraryName:     g.LibraryName,
		Paused:          g.Paused,
		Action:          action,
		Reason:          g.Reason,
		DetailCode:      g.DetailCode,
		OriginNodeID:    g.OriginNodeID,
		GuardRev:        g.GuardRev,
		ExpectedFiles:   g.ExpectedFiles,
		ObservedMissing: g.ObservedMissing,
	}
}

// SyncLibraryOffer describes one library shared as "stream" or "sync" (or a
// recently removed synced library whose guard survives for offline peers).
// Notes: root_path is strictly excluded; only root counts are exposed.
type SyncLibraryOffer struct {
	LibraryID           identity.LibraryID `json:"libraryId"`
	SyncGroupID         string             `json:"syncGroupId,omitempty"`
	Name                string             `json:"name"`
	SyncMode            string             `json:"syncMode"`
	RemoteLibraryID     identity.LibraryID `json:"remoteLibraryId,omitempty"`
	FileCount           int                `json:"fileCount"`
	TotalBytes          int64              `json:"totalBytes"`
	RootsOnline         int                `json:"rootsOnline"`
	RootsTotal          int                `json:"rootsTotal"`
	HeadFileSeq         int64              `json:"headFileSeq"`
	HeadMetaSeq         int64              `json:"headMetaSeq"`
	PolicyRev           int64              `json:"policyRev"`
	OrganizeTemplateRev int64              `json:"organizeTemplateRev"`
	CanAV1              bool               `json:"canAv1"`
	Guard               *GuardPayload      `json:"guard,omitempty"`
}

// SyncLibrariesResponse is returned by GET /peer/v1/sync/libraries.
type SyncLibrariesResponse struct {
	NodeID             identity.NodeID    `json:"nodeId"`
	ProtocolVersion    int                `json:"protocolVersion"`
	DeleteRecoveryDays int                `json:"deleteRecoveryDays"`
	Libraries          []SyncLibraryOffer `json:"libraries"`
}

// BindLibraryRequest requests a mutual sync-group bind between two libraries.
// CallerEmpty indicates the caller holds 0 live files and is auto-starting
// non-destructive "merge" mode so the receiver also clears initial_dedup_done.
type BindLibraryRequest struct {
	RemoteLibraryID identity.LibraryID `json:"remoteLibraryId"`
	SyncGroupID     string             `json:"syncGroupId,omitempty"`
	CallerEmpty     bool               `json:"callerEmpty,omitempty"`
}

// BindLibraryResponse reports the agreed canonical syncGroupId after bind.
type BindLibraryResponse struct {
	LibraryID       identity.LibraryID `json:"libraryId"`
	RemoteLibraryID identity.LibraryID `json:"remoteLibraryId"`
	SyncGroupID     string             `json:"syncGroupId"`
}

// SyncFetchProviderOverride is the credential-free provider override synced
// with a library's policy.
type SyncFetchProviderOverride struct {
	ProviderID string `json:"providerId"`
	Enabled    bool   `json:"enabled"`
	Priority   int    `json:"priority"`
}

// SyncOptimizerPolicy carries strictly library-scoped AV1 optimizer settings.
// Notes: device-local hardware knobs (MaxThreads, OnlyOnAC, OnlyWhenIdle,
// MinFreeGB) are strictly omitted and never synced.
type SyncOptimizerPolicy struct {
	Enabled       bool              `json:"enabled"`
	Profile       string            `json:"profile"`
	ReplaceMode   string            `json:"replaceMode"`
	MinSavingsPct int               `json:"minSavingsPct"`
	RetentionDays int               `json:"retentionDays"`
	EncodeLocally bool              `json:"encodeLocally"`
	WorkerNodeIDs []identity.NodeID `json:"workerNodeIds,omitempty"`
	ArchiveNodeID identity.NodeID   `json:"archiveNodeId,omitempty"`
	PolicyRev     int64             `json:"policyRev"`
	PolicyNode    identity.NodeID   `json:"policyNode,omitempty"`
}

// LibraryPolicyPayload is returned by GET /peer/v1/sync/libraries/{id}/policy.
type LibraryPolicyPayload struct {
	LibraryID            identity.LibraryID          `json:"libraryId"`
	Name                 string                      `json:"name"`
	Mode                 string                      `json:"mode"`
	PathTemplate         string                      `json:"pathTemplate"`
	UnknownYearLabel     string                      `json:"unknownYearLabel,omitempty"`
	MissingCodeFolder    string                      `json:"missingCodeFolder,omitempty"`
	PartFormat           string                      `json:"partFormat,omitempty"`
	MoveSidecars         bool                        `json:"moveSidecars"`
	SanitizeFilenames    bool                        `json:"sanitizeFilenames"`
	OrganizeTemplateRev  int64                       `json:"organizeTemplateRev"`
	OrganizeTemplateNode identity.NodeID             `json:"organizeTemplateNode,omitempty"`
	AutoFetch            bool                        `json:"autoFetch"`
	FetchSourceScope     string                      `json:"fetchSourceScope"`
	FetchMode            string                      `json:"fetchMode"`
	AV1Enabled           bool                        `json:"av1Enabled"`
	PolicyRev            int64                       `json:"policyRev"`
	PolicyNode           identity.NodeID             `json:"policyNode,omitempty"`
	FetchProviders       []SyncFetchProviderOverride `json:"fetchProviders,omitempty"`
	FetchFieldPriorities map[string][]string         `json:"fetchFieldPriorities,omitempty"`
	Optimizer            *SyncOptimizerPolicy        `json:"optimizer,omitempty"`
}

// FingerprintIndexRequest pages through live files for #20/#22/#23 planning.
type FingerprintIndexRequest struct {
	AfterSyncFileID string `json:"afterSyncFileId,omitempty"`
	Limit           int    `json:"limit,omitempty"`
}

// FingerprintEntry describes one live file in the #20 phase-1 fingerprint index.
// Notes: omits root_path and full SHA-256 (resolved lazily via /hashes).
type FingerprintEntry struct {
	SyncFileID            string             `json:"syncFileId"`
	MediaID               identity.MediaID   `json:"mediaId"`
	EditionID             identity.EditionID `json:"editionId"`
	Namespace             string             `json:"namespace"`
	Code                  string             `json:"code"`
	SizeBytes             int64              `json:"sizeBytes"`
	FastHash              string             `json:"fastHash"`
	HasContentHash        bool               `json:"hasContentHash"`
	RelPath               string             `json:"relPath"`
	PathRev               int64              `json:"pathRev"`
	PathNode              identity.NodeID    `json:"pathNode,omitempty"`
	ContentRev            int64              `json:"contentRev"`
	ContentNode           identity.NodeID    `json:"contentNode,omitempty"`
	DurationMs            int64              `json:"durationMs"`
	VideoCodec            string             `json:"videoCodec,omitempty"`
	CutKind               string             `json:"cutKind,omitempty"`
	PartNumber            int                `json:"partNumber,omitempty"`
	PartCount             int                `json:"partCount,omitempty"`
	FileRole              string             `json:"fileRole,omitempty"`
	DerivedFromSHA256     string             `json:"derivedFromSha256,omitempty"`
	DerivedFromSyncFileID string             `json:"derivedFromSyncFileId,omitempty"`
}

// FingerprintIndexResponse is returned by POST /peer/v1/sync/libraries/{id}/fingerprint-index.
type FingerprintIndexResponse struct {
	Entries           []FingerprintEntry `json:"entries"`
	NextAfterSyncFile string             `json:"nextAfterSyncFileId,omitempty"`
	HasMore           bool               `json:"hasMore"`
	ManifestHash      string             `json:"manifestHash,omitempty"`
}

// HashesRequest requests full SHA-256 digests for up to MaxHashBatchSize files.
type HashesRequest struct {
	SyncFileIDs []string `json:"syncFileIds"`
}

// HashesResponse maps syncFileId -> lowercase hex SHA-256 digest.
type HashesResponse struct {
	Hashes map[string]string `json:"hashes"`
}

// SyncFileRecord is the wire-safe representation of one media_files row inside
// incremental file change streams. Notes: RootPath is strictly omitted.
type SyncFileRecord struct {
	FileID                identity.FileID    `json:"fileId"`
	SyncFileID            string             `json:"syncFileId"`
	MediaID               identity.MediaID   `json:"mediaId"`
	EditionID             identity.EditionID `json:"editionId"`
	RelPath               string             `json:"relPath"`
	ContentHash           string             `json:"contentHash,omitempty"`
	FastHash              string             `json:"fastHash,omitempty"`
	SizeBytes             int64              `json:"sizeBytes"`
	MtimeNs               int64              `json:"mtimeNs"`
	DurationMs            int64              `json:"durationMs"`
	VideoCodec            string             `json:"videoCodec,omitempty"`
	AudioCodec            string             `json:"audioCodec,omitempty"`
	Container             string             `json:"container,omitempty"`
	Width                 int                `json:"width,omitempty"`
	Height                int                `json:"height,omitempty"`
	FileRole              string             `json:"fileRole"`
	PartNumber            int                `json:"partNumber,omitempty"`
	Available             bool               `json:"available"`
	PathRev               int64              `json:"pathRev"`
	PathNode              identity.NodeID    `json:"pathNode,omitempty"`
	ContentRev            int64              `json:"contentRev"`
	ContentNode           identity.NodeID    `json:"contentNode,omitempty"`
	SyncSeq               int64              `json:"syncSeq"`
	DerivedFromSHA256     string             `json:"derivedFromSha256,omitempty"`
	DerivedFromSyncFileID string             `json:"derivedFromSyncFileId,omitempty"`
}

// SyncFileChange is one entry in the merged incremental /files/changes feed.
type SyncFileChange struct {
	Kind      string                     `json:"kind"` // "file", "tombstone", "sidecar"
	SyncSeq   int64                      `json:"syncSeq"`
	File      *SyncFileRecord            `json:"file,omitempty"`
	Tombstone *storage.SyncFileTombstone `json:"tombstone,omitempty"`
	Sidecar   *storage.MediaSidecar      `json:"sidecar,omitempty"`
}

// FileChangesResponse is returned by GET /peer/v1/sync/libraries/{id}/files/changes.
type FileChangesResponse struct {
	Changes      []SyncFileChange `json:"changes"`
	NextSeq      int64            `json:"nextSeq"`
	HasMore      bool             `json:"hasMore"`
	RootsHealthy bool             `json:"rootsHealthy"`
}

// SyncedEntity conveys a canonical entity name and its known aliases (never
// random local integer/UUID primary keys).
type SyncedEntity struct {
	Name    string   `json:"name"`
	Aliases []string `json:"aliases,omitempty"`
}

// SyncedPerformer extends SyncedEntity with LWW-tracked avatar metadata.
type SyncedPerformer struct {
	Name        string          `json:"name"`
	Aliases     []string        `json:"aliases,omitempty"`
	AvatarAsset string          `json:"avatarAsset,omitempty"`
	AvatarRev   int64           `json:"avatarRev,omitempty"`
	AvatarNode  identity.NodeID `json:"avatarNode,omitempty"`
}

// MetadataChangeWork bundles one changed work's fields, entities, per-field
// revisions, locks (including unlock tombstones), editions (including
// tombstones), and review items (excluding local sync_path_conflict).
type MetadataChangeWork struct {
	Work         identity.Work               `json:"work"`
	SyncSeq      int64                       `json:"syncSeq"`
	MetadataNode identity.NodeID             `json:"metadataNode,omitempty"`
	Studio       *SyncedEntity               `json:"studio,omitempty"`
	Series       *SyncedEntity               `json:"series,omitempty"`
	Performers   []SyncedPerformer           `json:"performers,omitempty"`
	Tags         []SyncedEntity              `json:"tags,omitempty"`
	FieldRevs    []storage.WorkFieldRev      `json:"fieldRevs,omitempty"`
	FieldLocks   []storage.FieldLockRecord   `json:"fieldLocks,omitempty"`
	Editions     []storage.EditionSyncRecord `json:"editions,omitempty"`
	ReviewItems  []storage.ReviewItem        `json:"reviewItems,omitempty"`
}

// MetadataChangesResponse is returned by GET /peer/v1/sync/libraries/{id}/metadata/changes.
type MetadataChangesResponse struct {
	Works   []MetadataChangeWork `json:"works"`
	NextSeq int64                `json:"nextSeq"`
	HasMore bool                 `json:"hasMore"`
}

// SyncNotifyRequest is a best-effort wake-up sent to POST /peer/v1/sync/notify.
type SyncNotifyRequest struct {
	LibraryID identity.LibraryID `json:"libraryId"`
	Kind      string             `json:"kind"` // "file", "metadata", "policy", "mode", "initial"
}

// SyncNotifyResponse acknowledges POST /peer/v1/sync/notify.
type SyncNotifyResponse struct {
	Accepted bool `json:"accepted"`
}

// InitialSyncLink relinks one local file's canonical sync_file_id / media_id /
// edition_id during #20/#22/#23 initial sync unification.
type InitialSyncLink struct {
	OldSyncFileID string             `json:"oldSyncFileId"`
	NewSyncFileID string             `json:"newSyncFileId"`
	NewMediaID    identity.MediaID   `json:"newMediaId"`
	NewEditionID  identity.EditionID `json:"newEditionId"`
	Namespace     string             `json:"namespace,omitempty"`
	Code          string             `json:"code,omitempty"`
	TargetRelPath string             `json:"targetRelPath,omitempty"`
	PathRev       int64              `json:"pathRev,omitempty"`
	PathNode      identity.NodeID    `json:"pathNode,omitempty"`
	ContentRev    int64              `json:"contentRev,omitempty"`
	ContentNode   identity.NodeID    `json:"contentNode,omitempty"`
	// KeepSyncFileID leaves sync_file_id unchanged (used for Tier 3 alternate
	// encodes sharing Work + Edition while staying distinct files).
	KeepSyncFileID bool `json:"keepSyncFileId,omitempty"`
}

// InitialSyncRename schedules one 0-byte local rename/move during initial sync.
type InitialSyncRename struct {
	SyncFileID    string          `json:"syncFileId"`
	TargetRelPath string          `json:"targetRelPath"`
	PathRev       int64           `json:"pathRev"`
	PathNode      identity.NodeID `json:"pathNode,omitempty"`
}

// InitialSyncPrune moves one displaced file to .media-recovery/sync/ and writes
// a tombstone during baseline, Tier 2 lineage, or Tier 3 convergence.
type InitialSyncPrune struct {
	SyncFileID      string          `json:"syncFileId"`
	ExpectedSHA256  string          `json:"expectedSha256,omitempty"`
	Reason          string          `json:"reason"` // baseline_prune, superseded_by_encode, encode_diff_prune
	DeletedRev      int64           `json:"deletedRev"`
	DeletedNode     identity.NodeID `json:"deletedNode,omitempty"`
	WriteTombstone  bool            `json:"writeTombstone"`
	SupersedingNote string          `json:"supersedingNote,omitempty"`
}

// InitialSyncSkip records a remote sync_file_id intentionally skipped from
// download (e.g. encode_diff_keep_local).
type InitialSyncSkip struct {
	SyncFileID string `json:"syncFileId"`
	Reason     string `json:"reason"`
}

// InitialSyncApplyRequest is posted to POST /peer/v1/sync/libraries/{id}/initial-sync/apply.
// Uses canonical wire fields: {initialMode: "merge"|"baseline", baselineNodeId,
// encodeDiffPolicy, encodeWinnerNodeId}.
type InitialSyncApplyRequest struct {
	PlanID               string                `json:"planId"`
	PlanHash             string                `json:"planHash"`
	ExpectedManifestHash string                `json:"expectedManifestHash,omitempty"`
	InitialMode          string                `json:"initialMode"` // "merge" or "baseline"
	BaselineNodeID       string                `json:"baselineNodeId,omitempty"`
	EncodeDiffPolicy     string                `json:"encodeDiffPolicy"`
	EncodeWinnerNodeID   string                `json:"encodeWinnerNodeId,omitempty"`
	RemoteLibraryID      identity.LibraryID    `json:"remoteLibraryId,omitempty"`
	Links                []InitialSyncLink     `json:"links,omitempty"`
	Renames              []InitialSyncRename   `json:"renames,omitempty"`
	Prunes               []InitialSyncPrune    `json:"prunes,omitempty"`
	Skips                []InitialSyncSkip     `json:"skips,omitempty"`
	Policy               *LibraryPolicyPayload `json:"policy,omitempty"`
}

// InitialSyncApplyResponse summarizes an applied initial-sync plan on the peer.
type InitialSyncApplyResponse struct {
	Applied bool   `json:"applied"`
	Linked  int    `json:"linked"`
	Pruned  int    `json:"pruned"`
	Renamed int    `json:"renamed"`
	Skipped int    `json:"skipped"`
	Error   string `json:"error,omitempty"`
}

// RegisterPeerRoutes mounts all 13 mTLS-authenticated /peer/v1/sync/* routes
// onto srv using srv.HandleAuthenticated.
// Side effects: registers HTTP handlers on srv's mux.
func (e *Engine) RegisterPeerRoutes(srv *peer.Server) {
	srv.HandleAuthenticated("GET /peer/v1/sync/libraries", e.handleSyncLibraries)
	srv.HandleAuthenticated("POST /peer/v1/sync/requests", e.handleCreateSyncRequest)
	srv.HandleAuthenticated("POST /peer/v1/sync/requests/{requestID}/accept", e.handleAcceptSyncRequest)
	srv.HandleAuthenticated("POST /peer/v1/sync/requests/{requestID}/decline", e.handleDeclineSyncRequest)
	srv.HandleAuthenticated("POST /peer/v1/sync/requests/{requestID}/cancel", e.handleCancelSyncRequest)
	srv.HandleAuthenticated("POST /peer/v1/sync/libraries/{libraryID}/bind", e.handleBindLibrary)
	srv.HandleAuthenticated("GET /peer/v1/sync/libraries/{libraryID}/policy", e.handleGetPolicy)
	srv.HandleAuthenticated("POST /peer/v1/sync/libraries/{libraryID}/fingerprint-index", e.handleFingerprintIndex)
	srv.HandleAuthenticated("POST /peer/v1/sync/libraries/{libraryID}/hashes", e.handleHashes)
	srv.HandleAuthenticated("GET /peer/v1/sync/libraries/{libraryID}/files/changes", e.handleFileChanges)
	srv.HandleAuthenticated("GET /peer/v1/sync/files/{fileID}/download", e.handleDownloadFile)
	srv.HandleAuthenticated("GET /peer/v1/sync/libraries/{libraryID}/sidecars/{sidecarHash}", e.handleDownloadSidecar)
	srv.HandleAuthenticated("GET /peer/v1/sync/libraries/{libraryID}/metadata/changes", e.handleMetadataChanges)
	srv.HandleAuthenticated("GET /peer/v1/sync/assets/{assetName}", e.handleDownloadAsset)
	srv.HandleAuthenticated("POST /peer/v1/sync/notify", e.handleNotify)
	srv.HandleAuthenticated("POST /peer/v1/sync/guard", e.handleGuard)
	srv.HandleAuthenticated("POST /peer/v1/sync/libraries/{libraryID}/initial-sync/apply", e.handleInitialApplyHTTP)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeGuardLocked(w http.ResponseWriter, g storage.SyncLibraryGuard) {
	writeJSON(w, http.StatusLocked, guardPayloadFromRecord(g, GuardActionPaused))
}

func callerInGuardBindings(g storage.SyncLibraryGuard, nodeID identity.NodeID) (storage.SyncPeerBinding, bool) {
	for _, b := range g.PeerBindings {
		if b.NodeID == nodeID {
			return b, true
		}
	}
	return storage.SyncPeerBinding{}, false
}

// requireSyncLibrary validates the authenticated caller, checks per-library
// sync authorization, and (when checkGuard is true) rejects paused libraries
// with HTTP 423 Locked while returning 403 for unauthorized callers so unshared
// libraries are never disclosed.
func (e *Engine) requireSyncLibrary(w http.ResponseWriter, r *http.Request, libID identity.LibraryID, checkGuard bool) (storage.PairedPeer, storage.PeerLibraryPermission, bool) {
	caller, ok := peer.CallerFromContext(r.Context())
	if !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return storage.PairedPeer{}, storage.PeerLibraryPermission{}, false
	}
	if !identity.ValidID(string(libID)) {
		http.Error(w, "invalid libraryId", http.StatusBadRequest)
		return storage.PairedPeer{}, storage.PeerLibraryPermission{}, false
	}
	perm, permErr := e.store.GetPeerLibraryPermission(r.Context(), caller.NodeID, libID)
	hasSync := permErr == nil && perm.SyncMode == storage.SyncModeSync && perm.CanSync

	if checkGuard {
		if g, found, gerr := e.store.GetSyncLibraryGuard(r.Context(), libID); gerr == nil && found && g.Paused {
			_, inBindings := callerInGuardBindings(g, caller.NodeID)
			if hasSync || inBindings {
				writeGuardLocked(w, g)
				return storage.PairedPeer{}, storage.PeerLibraryPermission{}, false
			}
			http.Error(w, "forbidden", http.StatusForbidden)
			return storage.PairedPeer{}, storage.PeerLibraryPermission{}, false
		}
	}
	if !hasSync {
		http.Error(w, "sync permission denied", http.StatusForbidden)
		return storage.PairedPeer{}, storage.PeerLibraryPermission{}, false
	}
	return caller, perm, true
}

func (e *Engine) handleSyncLibraries(w http.ResponseWriter, r *http.Request) {
	caller, ok := peer.CallerFromContext(r.Context())
	if !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	ctx := r.Context()
	perms, err := e.store.ListPeerLibraryPermissions(ctx, caller.NodeID)
	if err != nil {
		http.Error(w, "permission lookup failed", http.StatusInternalServerError)
		return
	}
	headMetaSeq, _ := e.store.CurrentSyncSeq(ctx, storage.SyncScopeMeta)
	offers := make([]SyncLibraryOffer, 0, len(perms))
	seen := make(map[identity.LibraryID]bool, len(perms))

	for _, p := range perms {
		if p.SyncMode != storage.SyncModeStream && p.SyncMode != storage.SyncModeSync {
			continue
		}
		lib, lerr := e.store.GetLibrary(ctx, p.LibraryID)
		if lerr != nil {
			continue
		}
		seen[lib.LibraryID] = true
		files, _ := e.store.ListLibrarySyncFiles(ctx, lib.LibraryID)
		var count int
		var totalBytes int64
		for _, f := range files {
			if f.Available {
				count++
				totalBytes += f.SizeBytes
			}
		}
		rootsOnline, rootsTotal, _, _ := e.checkAllRootsHealth(ctx, lib.LibraryID, files)
		headFileSeq, _ := e.store.CurrentSyncSeq(ctx, storage.SyncFileScope(lib.LibraryID))
		offer := SyncLibraryOffer{
			LibraryID:           lib.LibraryID,
			SyncGroupID:         firstNonEmpty(lib.SyncGroupID, p.SyncGroupID),
			Name:                lib.Name,
			SyncMode:            p.SyncMode,
			RemoteLibraryID:     p.RemoteLibraryID,
			FileCount:           count,
			TotalBytes:          totalBytes,
			RootsOnline:         rootsOnline,
			RootsTotal:          rootsTotal,
			HeadFileSeq:         headFileSeq,
			HeadMetaSeq:         headMetaSeq,
			PolicyRev:           lib.PolicyRev,
			OrganizeTemplateRev: lib.OrganizeTemplateRev,
			CanAV1:              p.CanAV1,
		}
		if g, found, gerr := e.store.GetSyncLibraryGuard(ctx, lib.LibraryID); gerr == nil && found && g.Paused {
			gp := guardPayloadFromRecord(g, GuardActionPaused)
			offer.Guard = &gp
		}
		offers = append(offers, offer)
	}

	// Include persistent paused guards (notably library_removed) for callers
	// snapshotted in peer_bindings_json so offline peers catch up on reconnect.
	if guards, gerr := e.store.ListSyncLibraryGuards(ctx, true); gerr == nil {
		for _, g := range guards {
			if seen[g.LibraryID] {
				continue
			}
			b, in := callerInGuardBindings(g, caller.NodeID)
			if !in {
				continue
			}
			gp := guardPayloadFromRecord(g, GuardActionPaused)
			offers = append(offers, SyncLibraryOffer{
				LibraryID:       g.LibraryID,
				SyncGroupID:     firstNonEmpty(g.SyncGroupID, b.SyncGroupID),
				Name:            g.LibraryName,
				SyncMode:        storage.SyncModeSync,
				RemoteLibraryID: b.RemoteLibraryID,
				Guard:           &gp,
			})
		}
	}

	writeJSON(w, http.StatusOK, SyncLibrariesResponse{
		NodeID:             e.localNode,
		ProtocolVersion:    peer.PeerProtocolVersion,
		DeleteRecoveryDays: e.effectiveRecoveryDays(),
		Libraries:          offers,
	})
}

func (e *Engine) handleBindLibrary(w http.ResponseWriter, r *http.Request) {
	libID := identity.LibraryID(r.PathValue("libraryID"))
	caller, perm, ok := e.requireSyncLibrary(w, r, libID, true)
	if !ok {
		return
	}
	var req BindLibraryRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&req); err != nil {
		http.Error(w, "invalid bind request", http.StatusBadRequest)
		return
	}
	if !identity.ValidID(string(req.RemoteLibraryID)) {
		http.Error(w, "invalid remoteLibraryId", http.StatusBadRequest)
		return
	}
	if perm.RemoteLibraryID != "" && perm.RemoteLibraryID != req.RemoteLibraryID {
		http.Error(w, "library already bound to a different remote library", http.StatusConflict)
		return
	}
	ctx := r.Context()
	lib, err := e.store.GetLibrary(ctx, libID)
	if err != nil {
		http.Error(w, "library not found", http.StatusNotFound)
		return
	}
	groupID := canonicalSyncGroupID(lib.SyncGroupID, perm.SyncGroupID, req.SyncGroupID, libID, req.RemoteLibraryID)
	if lib.SyncGroupID != groupID {
		if err := e.store.SetLibrarySyncGroup(ctx, libID, groupID); err != nil {
			http.Error(w, "failed to save sync group", http.StatusInternalServerError)
			return
		}
	}
	if perm.RemoteLibraryID != req.RemoteLibraryID || perm.SyncGroupID != groupID {
		if _, err := e.store.SetPeerLibrarySyncMode(ctx, caller.NodeID, libID, storage.SyncModeSync, req.RemoteLibraryID, groupID, perm.CanAV1); err != nil {
			http.Error(w, "failed to save peer binding", http.StatusInternalServerError)
			return
		}
	}
	st, _, _ := e.store.GetSyncPeerLibraryState(ctx, caller.NodeID, libID)
	stChanged := false
	if st.RemoteLibraryID != req.RemoteLibraryID {
		st.RemoteLibraryID = req.RemoteLibraryID
		if st.State == storage.SyncStateOff {
			st.State = storage.SyncStateAwaitingPeer
		}
		stChanged = true
	}
	if !st.InitialDedupDone && req.CallerEmpty {
		st.InitialMode = storage.InitialSyncModeMerge
		st.InitialDedupDone = true
		if st.State == storage.SyncStateAwaitingInitialPlan || st.State == storage.SyncStateAwaitingPeer {
			st.State = storage.SyncStateIdle
		}
		stChanged = true
	}
	if stChanged {
		_ = e.store.UpsertSyncPeerLibraryState(ctx, st)
	}
	writeJSON(w, http.StatusOK, BindLibraryResponse{
		LibraryID:       libID,
		RemoteLibraryID: req.RemoteLibraryID,
		SyncGroupID:     groupID,
	})
}

func (e *Engine) buildPolicyPayload(ctx context.Context, lib storage.Library) (LibraryPolicyPayload, error) {
	provs, err := e.store.ListLibraryFetchProviders(ctx, lib.LibraryID)
	if err != nil {
		return LibraryPolicyPayload{}, err
	}
	wireProvs := make([]SyncFetchProviderOverride, 0, len(provs))
	for _, p := range provs {
		wireProvs = append(wireProvs, SyncFetchProviderOverride{
			ProviderID: p.ProviderID,
			Enabled:    p.Enabled,
			Priority:   p.Priority,
		})
	}
	prios, err := e.store.ListLibraryFetchFieldPriorities(ctx, lib.LibraryID)
	if err != nil {
		return LibraryPolicyPayload{}, err
	}
	var optWire *SyncOptimizerPolicy
	if op, oerr := e.store.GetOptimizerPolicy(ctx, lib.LibraryID); oerr == nil {
		optWire = &SyncOptimizerPolicy{
			Enabled:       op.Enabled,
			Profile:       op.Profile,
			ReplaceMode:   op.ReplaceMode,
			MinSavingsPct: op.MinSavingsPct,
			RetentionDays: op.RetentionDays,
			EncodeLocally: op.EncodeLocally,
			WorkerNodeIDs: append([]identity.NodeID(nil), op.WorkerNodeIDs...),
			ArchiveNodeID: op.ArchiveNodeID,
			PolicyRev:     op.PolicyRev,
			PolicyNode:    op.PolicyNode,
		}
	}
	return LibraryPolicyPayload{
		LibraryID:            lib.LibraryID,
		Name:                 lib.Name,
		Mode:                 lib.Mode,
		PathTemplate:         lib.PathTemplate,
		UnknownYearLabel:     lib.UnknownYearLabel,
		MissingCodeFolder:    lib.MissingCodeFolder,
		PartFormat:           lib.PartFormat,
		MoveSidecars:         lib.MoveSidecars,
		SanitizeFilenames:    lib.SanitizeFilenames,
		OrganizeTemplateRev:  lib.OrganizeTemplateRev,
		OrganizeTemplateNode: lib.OrganizeTemplateNode,
		AutoFetch:            lib.AutoFetch,
		FetchSourceScope:     lib.FetchSourceScope,
		FetchMode:            lib.FetchMode,
		AV1Enabled:           lib.AV1Enabled,
		PolicyRev:            lib.PolicyRev,
		PolicyNode:           lib.PolicyNode,
		FetchProviders:       wireProvs,
		FetchFieldPriorities: prios,
		Optimizer:            optWire,
	}, nil
}

func (e *Engine) handleGetPolicy(w http.ResponseWriter, r *http.Request) {
	libID := identity.LibraryID(r.PathValue("libraryID"))
	if _, _, ok := e.requireSyncLibrary(w, r, libID, true); !ok {
		return
	}
	lib, err := e.store.GetLibrary(r.Context(), libID)
	if err != nil {
		http.Error(w, "library not found", http.StatusNotFound)
		return
	}
	payload, err := e.buildPolicyPayload(r.Context(), lib)
	if err != nil {
		http.Error(w, "policy lookup failed", http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, payload)
}

func (e *Engine) handleFingerprintIndex(w http.ResponseWriter, r *http.Request) {
	libID := identity.LibraryID(r.PathValue("libraryID"))
	if _, _, ok := e.requireSyncLibrary(w, r, libID, true); !ok {
		return
	}
	var req FingerprintIndexRequest
	if r.Body != nil {
		_ = json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&req)
	}
	limit := req.Limit
	if limit <= 0 || limit > DefaultFingerprintPageLimit {
		limit = DefaultFingerprintPageLimit
	}
	ctx := r.Context()
	// Build full live manifest lazily computing any missing fast_hash values so
	// manifestHash stays exact and deterministic across pages.
	all, err := e.buildLocalManifest(ctx, libID)
	if err != nil {
		http.Error(w, "manifest failed", http.StatusInternalServerError)
		return
	}
	manifestHash := ComputeManifestHash(all)

	entries := make([]FingerprintEntry, 0, minInt(limit, len(all)))
	var hasMore bool
	var nextAfter string
	for _, it := range all {
		if req.AfterSyncFileID != "" && it.SyncFileID <= req.AfterSyncFileID {
			continue
		}
		if len(entries) >= limit {
			hasMore = true
			break
		}
		entries = append(entries, it.toFingerprintEntry())
		nextAfter = it.SyncFileID
	}
	if !hasMore {
		nextAfter = ""
	}
	writeJSON(w, http.StatusOK, FingerprintIndexResponse{
		Entries:           entries,
		NextAfterSyncFile: nextAfter,
		HasMore:           hasMore,
		ManifestHash:      manifestHash,
	})
}

func (e *Engine) handleHashes(w http.ResponseWriter, r *http.Request) {
	libID := identity.LibraryID(r.PathValue("libraryID"))
	if _, _, ok := e.requireSyncLibrary(w, r, libID, true); !ok {
		return
	}
	var req HashesRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&req); err != nil {
		http.Error(w, "invalid hashes request", http.StatusBadRequest)
		return
	}
	if len(req.SyncFileIDs) > MaxHashBatchSize {
		http.Error(w, fmt.Sprintf("batch exceeds %d items", MaxHashBatchSize), http.StatusBadRequest)
		return
	}
	hashes, err := e.resolveLocalHashes(r.Context(), libID, req.SyncFileIDs)
	if err != nil {
		http.Error(w, "hash resolution failed", http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, HashesResponse{Hashes: hashes})
}

// ensureFileSyncSeqs assigns monotonic sync_seq numbers to any media_files row
// in libID still holding sync_seq == 0 (e.g. inserted directly via AddMediaFile).
// Notes: O(1) index peek when all files already have sync_seq > 0.
func (e *Engine) ensureFileSyncSeqs(ctx context.Context, libID identity.LibraryID) error {
	for {
		batch, err := e.store.ListMediaFileSyncChanges(ctx, libID, -1, 500)
		if err != nil {
			return err
		}
		if len(batch) == 0 || batch[0].SyncSeq > 0 {
			return nil
		}
		bumped := 0
		for _, f := range batch {
			if f.SyncSeq > 0 {
				break
			}
			cNode := f.ContentNode
			if cNode == "" && f.ContentRev > 0 {
				cNode = e.localNode
			}
			pNode := f.PathNode
			if pNode == "" && f.PathRev > 0 {
				pNode = e.localNode
			}
			if _, err := e.store.UpdateMediaFileSyncMeta(ctx, f.FileID, f.SyncFileID, f.FastHash, f.PathRev, pNode, f.ContentRev, cNode, true); err != nil {
				return err
			}
			bumped++
		}
		if bumped == 0 {
			return nil
		}
	}
}

func (e *Engine) ensureWorkSyncSeqs(ctx context.Context, libID identity.LibraryID) error {
	for {
		batch, _, _, err := e.store.ListLibraryWorkSyncChanges(ctx, libID, -1, 200)
		if err != nil {
			return err
		}
		if len(batch) == 0 {
			return nil
		}
		meta, err := e.store.GetWorkSyncMeta(ctx, batch[0].MediaID)
		if err != nil || meta.SyncSeq > 0 {
			return nil
		}
		bumped := 0
		for _, wk := range batch {
			wm, err := e.store.GetWorkSyncMeta(ctx, wk.MediaID)
			if err != nil {
				return err
			}
			if wm.SyncSeq > 0 {
				break
			}
			if _, err := e.store.BumpWorkSyncSeq(ctx, wk.MediaID, e.localNode); err != nil {
				return err
			}
			bumped++
		}
		if bumped == 0 {
			return nil
		}
	}
}

func (e *Engine) handleFileChanges(w http.ResponseWriter, r *http.Request) {
	libID := identity.LibraryID(r.PathValue("libraryID"))
	if _, _, ok := e.requireSyncLibrary(w, r, libID, true); !ok {
		return
	}
	afterSeq, _ := strconv.ParseInt(r.URL.Query().Get("afterSeq"), 10, 64)
	if afterSeq < 0 {
		afterSeq = 0
	}
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit <= 0 || limit > DefaultChangesLimit {
		limit = DefaultChangesLimit
	}
	ctx := r.Context()
	if err := e.ensureFileSyncSeqs(ctx, libID); err != nil {
		http.Error(w, "sync sequence error", http.StatusInternalServerError)
		return
	}
	files, err := e.store.ListMediaFileSyncChanges(ctx, libID, afterSeq, limit+1)
	if err != nil {
		http.Error(w, "file changes failed", http.StatusInternalServerError)
		return
	}
	tombs, err := e.store.ListSyncFileTombstoneChanges(ctx, libID, afterSeq, limit+1)
	if err != nil {
		http.Error(w, "tombstone changes failed", http.StatusInternalServerError)
		return
	}
	sidecars, err := e.store.ListMediaSidecarChanges(ctx, libID, afterSeq, limit+1)
	if err != nil {
		http.Error(w, "sidecar changes failed", http.StatusInternalServerError)
		return
	}

	merged := make([]SyncFileChange, 0, len(files)+len(tombs)+len(sidecars))
	for _, f := range files {
		rec := toSyncFileRecord(f)
		merged = append(merged, SyncFileChange{Kind: "file", SyncSeq: f.SyncSeq, File: &rec})
	}
	for _, t := range tombs {
		tc := t
		tc.LastRelPath = normalizeWireRelPath(tc.LastRelPath)
		merged = append(merged, SyncFileChange{Kind: "tombstone", SyncSeq: tc.SyncSeq, Tombstone: &tc})
	}
	for _, sc := range sidecars {
		scc := sc
		scc.RelPath = normalizeWireRelPath(scc.RelPath)
		merged = append(merged, SyncFileChange{Kind: "sidecar", SyncSeq: scc.SyncSeq, Sidecar: &scc})
	}
	sort.Slice(merged, func(i, j int) bool {
		if merged[i].SyncSeq != merged[j].SyncSeq {
			return merged[i].SyncSeq < merged[j].SyncSeq
		}
		return merged[i].Kind < merged[j].Kind
	})
	hasMore := false
	if len(merged) > limit {
		hasMore = true
		merged = merged[:limit]
	}
	nextSeq := afterSeq
	if len(merged) > 0 {
		nextSeq = merged[len(merged)-1].SyncSeq
	}
	if !hasMore {
		if head, herr := e.store.CurrentSyncSeq(ctx, storage.SyncFileScope(libID)); herr == nil && head > nextSeq {
			nextSeq = head
		}
	}
	online, total, _, _ := e.checkAllRootsHealth(ctx, libID, nil)
	writeJSON(w, http.StatusOK, FileChangesResponse{
		Changes:      merged,
		NextSeq:      nextSeq,
		HasMore:      hasMore,
		RootsHealthy: total > 0 && online == total,
	})
}

func (e *Engine) handleDownloadFile(w http.ResponseWriter, r *http.Request) {
	caller, ok := peer.CallerFromContext(r.Context())
	if !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	fid := identity.FileID(r.PathValue("fileID"))
	if !identity.ValidID(string(fid)) {
		http.Error(w, "invalid fileId", http.StatusBadRequest)
		return
	}
	ctx := r.Context()
	mf, err := e.store.GetSyncMediaFile(ctx, fid)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		http.Error(w, "file lookup failed", http.StatusInternalServerError)
		return
	}
	if mf.FileRole == identity.FileRoleOfflineCache {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	perm, permErr := e.store.GetPeerLibraryPermission(ctx, caller.NodeID, mf.LibraryID)
	hasSync := permErr == nil && perm.SyncMode == storage.SyncModeSync && perm.CanSync
	if g, found, gerr := e.store.GetSyncLibraryGuard(ctx, mf.LibraryID); gerr == nil && found && g.Paused {
		_, inBindings := callerInGuardBindings(g, caller.NodeID)
		if hasSync || inBindings {
			writeGuardLocked(w, g)
			return
		}
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	if !hasSync {
		http.Error(w, "sync permission denied", http.StatusForbidden)
		return
	}
	absPath, err := safefs.PathWithinRoot(mf.RootPath, filepath.Join(mf.RootPath, filepath.FromSlash(mf.RelPath)))
	if err != nil {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	f, err := os.Open(absPath)
	if err != nil {
		http.Error(w, "file unavailable", http.StatusNotFound)
		return
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil || st.IsDir() {
		http.Error(w, "file unavailable", http.StatusNotFound)
		return
	}
	r, cw, finish, ok := e.beginSend(w, r)
	if !ok {
		return
	}
	defer finish()
	ctx = r.Context()
	sha := strings.ToLower(strings.TrimSpace(mf.ContentHash))
	if sha == "" {
		if computed, herr := safefs.HashFile(ctx, absPath); herr == nil && computed != "" {
			sha = computed
			_ = e.store.UpdateMediaFileContentHash(ctx, mf.FileID, sha)
		}
	}
	if sha != "" {
		w.Header().Set(domain.Header("SHA256"), sha)
	}
	w.Header().Set(domain.Header("Size"), strconv.FormatInt(st.Size(), 10))
	if mf.SyncFileID != "" {
		w.Header().Set(domain.Header("Sync-File-ID"), mf.SyncFileID)
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	rangeStart := parseSingleRangeStart(r.Header.Get("Range"))
	hint, hasHint := parseSyncProgressHint(r.Header.Get(domain.Header("Sync-Progress")))
	e.beginSendChunk(caller.NodeID, mf.LibraryID, mf.SyncFileID, filepath.Base(absPath), st.Size(), rangeStart, hint, hasHint)
	defer e.endSendChunk(caller.NodeID, mf.LibraryID)
	cw.onWrite = func(n int64) {
		e.addSendBytes(caller.NodeID, mf.LibraryID, n)
	}
	http.ServeContent(cw, r, filepath.Base(absPath), st.ModTime(), f)
}

// beginSend tracks an authorized response and interrupts blocked writes on shutdown.
func (e *Engine) beginSend(w http.ResponseWriter, r *http.Request) (*http.Request, *syncCountingWriter, func(), bool) {
	ctx, finish, err := e.beginTransfer(r.Context(), "sync-send")
	if err != nil {
		http.Error(w, "transfer unavailable", http.StatusServiceUnavailable)
		return nil, nil, nil, false
	}
	controller := http.NewResponseController(w)
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(done)
		_ = controller.SetWriteDeadline(time.Now())
	})
	return r.WithContext(ctx), &syncCountingWriter{ResponseWriter: w, ctx: ctx, controller: controller}, func() {
		if !stop() {
			<-done
		}
		_ = controller.SetWriteDeadline(time.Time{})
		finish()
	}, true
}

// syncCountingWriter bounds each write and reports successful bytes when requested.
type syncCountingWriter struct {
	http.ResponseWriter
	ctx        context.Context
	controller *http.ResponseController
	onWrite    func(int64)
}

// Write stops sending once the request or its owning task has been canceled.
func (w *syncCountingWriter) Write(p []byte) (int, error) {
	_ = w.controller.SetWriteDeadline(time.Now().Add(30 * time.Second))
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := w.ResponseWriter.Write(p)
	if n > 0 && w.onWrite != nil {
		w.onWrite(int64(n))
	}
	return n, err
}

func (w *syncCountingWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func (e *Engine) handleDownloadSidecar(w http.ResponseWriter, r *http.Request) {
	libID := identity.LibraryID(r.PathValue("libraryID"))
	if _, _, ok := e.requireSyncLibrary(w, r, libID, true); !ok {
		return
	}
	hashHex := strings.ToLower(strings.TrimSpace(r.PathValue("sidecarHash")))
	if !identity.ValidID(hashHex) {
		http.Error(w, "invalid sidecarHash", http.StatusBadRequest)
		return
	}
	ctx := r.Context()
	sc, found, err := e.store.GetMediaSidecarByPathHash(ctx, libID, hashHex)
	if err != nil {
		http.Error(w, "sidecar lookup failed", http.StatusInternalServerError)
		return
	}
	if !found || sc.Deleted {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	var rootPath string
	if parent, pfound, perr := e.store.GetSyncMediaFileBySyncID(ctx, libID, sc.SyncFileID); perr == nil && pfound {
		rootPath = parent.RootPath
	} else if lib, lerr := e.store.GetLibrary(ctx, libID); lerr == nil {
		for _, cand := range lib.Roots {
			if p, perr := safefs.PathWithinRoot(cand, filepath.Join(cand, filepath.FromSlash(sc.RelPath))); perr == nil {
				if _, serr := os.Stat(p); serr == nil {
					rootPath = cand
					break
				}
			}
		}
	}
	if rootPath == "" {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	absPath, err := safefs.PathWithinRoot(rootPath, filepath.Join(rootPath, filepath.FromSlash(sc.RelPath)))
	if err != nil {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	f, err := os.Open(absPath)
	if err != nil {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil || st.IsDir() {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	if sc.ContentHash != "" {
		w.Header().Set(domain.Header("SHA256"), sc.ContentHash)
	}
	r, cw, finish, ok := e.beginSend(w, r)
	if !ok {
		return
	}
	defer finish()
	http.ServeContent(cw, r, filepath.Base(absPath), st.ModTime(), f)
}

func (e *Engine) handleMetadataChanges(w http.ResponseWriter, r *http.Request) {
	libID := identity.LibraryID(r.PathValue("libraryID"))
	if _, _, ok := e.requireSyncLibrary(w, r, libID, true); !ok {
		return
	}
	afterSeq, _ := strconv.ParseInt(r.URL.Query().Get("afterSeq"), 10, 64)
	if afterSeq < 0 {
		afterSeq = 0
	}
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit <= 0 || limit > DefaultMetaChangesLimit {
		limit = DefaultMetaChangesLimit
	}
	ctx := r.Context()
	if err := e.ensureWorkSyncSeqs(ctx, libID); err != nil {
		http.Error(w, "metadata sequence error", http.StatusInternalServerError)
		return
	}
	works, nextSeq, hasMore, err := e.store.ListLibraryWorkSyncChanges(ctx, libID, afterSeq, limit)
	if err != nil {
		http.Error(w, "metadata changes failed", http.StatusInternalServerError)
		return
	}
	if len(works) == 0 {
		writeJSON(w, http.StatusOK, MetadataChangesResponse{Works: []MetadataChangeWork{}, NextSeq: nextSeq, HasMore: hasMore})
		return
	}
	aliasByKind := map[string]map[string][]string{}
	for _, kind := range []string{storage.EntityStudio, storage.EntitySeries, storage.EntityPerformer, storage.EntityTag} {
		items, _, _ := e.store.ListEntities(ctx, kind, "", 10000, 0)
		m := make(map[string][]string, len(items))
		for _, it := range items {
			if len(it.Aliases) > 0 {
				m[strings.ToLower(strings.TrimSpace(it.Name))] = append([]string(nil), it.Aliases...)
			}
		}
		aliasByKind[kind] = m
	}
	allReviews, _ := e.store.ListReviewItemsByLibrary(ctx, libID, "", 10000)
	reviewsByMedia := map[identity.MediaID][]storage.ReviewItem{}
	for _, rv := range allReviews {
		if rv.Kind == ReviewKindPathConflict {
			continue
		}
		reviewsByMedia[rv.MediaID] = append(reviewsByMedia[rv.MediaID], rv)
	}

	out := make([]MetadataChangeWork, 0, len(works))
	for _, wk := range works {
		wm, _ := e.store.GetWorkSyncMeta(ctx, wk.MediaID)
		rel, _ := e.store.GetWorkRelations(ctx, wk.MediaID)
		revs, _ := e.store.ListWorkFieldRevs(ctx, wk.MediaID)
		locks, _ := e.store.ListFieldLockRecords(ctx, wk.MediaID, true)
		eds, _ := e.store.ListEditionSyncRecords(ctx, wk.MediaID, true)

		item := MetadataChangeWork{
			Work:         wk,
			SyncSeq:      wm.SyncSeq,
			MetadataNode: wm.MetadataNode,
			FieldRevs:    revs,
			FieldLocks:   locks,
			Editions:     eds,
			ReviewItems:  reviewsByMedia[wk.MediaID],
		}
		// Never ship random local foreign-key entity IDs across nodes; match by name/alias.
		item.Work.StudioID = ""
		item.Work.SeriesID = ""
		if rel.StudioName != "" {
			item.Studio = &SyncedEntity{Name: rel.StudioName, Aliases: aliasByKind[storage.EntityStudio][strings.ToLower(strings.TrimSpace(rel.StudioName))]}
		}
		if rel.SeriesName != "" {
			item.Series = &SyncedEntity{Name: rel.SeriesName, Aliases: aliasByKind[storage.EntitySeries][strings.ToLower(strings.TrimSpace(rel.SeriesName))]}
		}
		for _, p := range rel.Performers {
			sp := SyncedPerformer{
				Name:    p.Name,
				Aliases: aliasByKind[storage.EntityPerformer][strings.ToLower(strings.TrimSpace(p.Name))],
			}
			if pm, found, _ := e.store.GetPerformerAvatarMeta(ctx, p.Name); found && pm.AvatarAsset != "" && !strings.HasPrefix(pm.AvatarAsset, "peer-") {
				sp.AvatarAsset = pm.AvatarAsset
				sp.AvatarRev = pm.AvatarRev
				sp.AvatarNode = pm.AvatarNode
			}
			item.Performers = append(item.Performers, sp)
		}
		for _, tg := range rel.Tags {
			item.Tags = append(item.Tags, SyncedEntity{Name: tg.Name, Aliases: aliasByKind[storage.EntityTag][strings.ToLower(strings.TrimSpace(tg.Name))]})
		}
		if strings.HasPrefix(item.Work.CoverAsset, "peer-") {
			item.Work.CoverAsset = ""
		}
		out = append(out, item)
	}
	writeJSON(w, http.StatusOK, MetadataChangesResponse{Works: out, NextSeq: nextSeq, HasMore: hasMore})
}

func (e *Engine) handleDownloadAsset(w http.ResponseWriter, r *http.Request) {
	caller, ok := peer.CallerFromContext(r.Context())
	if !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	assetName := strings.TrimSpace(r.PathValue("assetName"))
	if !isSafeLocalAssetName(assetName) {
		http.Error(w, "invalid asset name", http.StatusBadRequest)
		return
	}
	libID := identity.LibraryID(strings.TrimSpace(r.URL.Query().Get("libraryId")))
	if !identity.ValidID(string(libID)) {
		http.Error(w, "libraryId is required", http.StatusBadRequest)
		return
	}
	ctx := r.Context()
	perm, err := e.store.GetPeerLibraryPermission(ctx, caller.NodeID, libID)
	if err != nil || (perm.SyncMode != storage.SyncModeStream && perm.SyncMode != storage.SyncModeSync) {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	if !e.assetReferencedInLibrary(ctx, libID, assetName) {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	absPath, err := e.resolveAssetPath(assetName)
	if err != nil {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	r, cw, finish, ok := e.beginSend(w, r)
	if !ok {
		return
	}
	defer finish()
	http.ServeFile(cw, r, absPath)
}

func (e *Engine) handleNotify(w http.ResponseWriter, r *http.Request) {
	if _, ok := peer.CallerFromContext(r.Context()); !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	var req SyncNotifyRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8<<10)).Decode(&req); err != nil {
		http.Error(w, "invalid notify request", http.StatusBadRequest)
		return
	}
	if req.LibraryID != "" && !identity.ValidID(string(req.LibraryID)) {
		http.Error(w, "invalid libraryId", http.StatusBadRequest)
		return
	}
	if e.opts.OnNotify != nil {
		e.opts.OnNotify(req.LibraryID, strings.TrimSpace(req.Kind))
	}
	writeJSON(w, http.StatusOK, SyncNotifyResponse{Accepted: true})
}

func (e *Engine) handleGuard(w http.ResponseWriter, r *http.Request) {
	caller, ok := peer.CallerFromContext(r.Context())
	if !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	var payload GuardPayload
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&payload); err != nil {
		http.Error(w, "invalid guard payload", http.StatusBadRequest)
		return
	}
	if err := e.HandleGuardPush(r.Context(), caller, payload); err != nil {
		http.Error(w, "guard update failed", http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (e *Engine) handleInitialApplyHTTP(w http.ResponseWriter, r *http.Request) {
	libID := identity.LibraryID(r.PathValue("libraryID"))
	caller, _, ok := e.requireSyncLibrary(w, r, libID, true)
	if !ok {
		return
	}
	var req InitialSyncApplyRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<20)).Decode(&req); err != nil {
		http.Error(w, "invalid initial sync apply request", http.StatusBadRequest)
		return
	}
	resp, status, err := e.HandleInitialApply(r.Context(), caller, libID, req)
	if err != nil {
		if status == 0 {
			status = http.StatusInternalServerError
		}
		var ge *GuardLockedError
		if errors.As(err, &ge) {
			writeJSON(w, http.StatusLocked, ge.Guard)
			return
		}
		if resp.Error == "" {
			if errors.Is(err, ErrPlanStale) {
				resp.Error = "plan_stale"
			} else {
				resp.Error = storage.RedactLog(err.Error())
			}
		}
		writeJSON(w, status, resp)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (e *Engine) assetReferencedInLibrary(ctx context.Context, libID identity.LibraryID, assetName string) bool {
	mids, err := e.store.ListLibraryMediaIDs(ctx, libID)
	if err != nil {
		return false
	}
	works, err := e.store.ListWorksByIDs(ctx, mids)
	if err != nil {
		return false
	}
	for _, wk := range works {
		if wk.CoverAsset == assetName {
			return true
		}
		if rel, rerr := e.store.GetWorkRelations(ctx, wk.MediaID); rerr == nil {
			for _, p := range rel.Performers {
				if p.AvatarAsset == assetName {
					return true
				}
			}
		}
	}
	return false
}

func (e *Engine) resolveLocalHashes(ctx context.Context, libID identity.LibraryID, syncFileIDs []string) (map[string]string, error) {
	out := make(map[string]string, len(syncFileIDs))
	for _, sid := range syncFileIDs {
		sid = strings.TrimSpace(sid)
		if sid == "" {
			continue
		}
		mf, found, err := e.store.GetSyncMediaFileBySyncID(ctx, libID, sid)
		if err != nil {
			return nil, err
		}
		if !found || !mf.Available {
			continue
		}
		sha := strings.ToLower(strings.TrimSpace(mf.ContentHash))
		if sha == "" {
			absPath, perr := safefs.PathWithinRoot(mf.RootPath, filepath.Join(mf.RootPath, filepath.FromSlash(mf.RelPath)))
			if perr != nil {
				continue
			}
			computed, herr := safefs.HashFile(ctx, absPath)
			if herr != nil {
				continue
			}
			sha = strings.ToLower(computed)
			_ = e.store.UpdateMediaFileContentHash(ctx, mf.FileID, sha)
		}
		out[sid] = sha
	}
	return out, nil
}

func (e *Engine) buildLocalManifest(ctx context.Context, libID identity.LibraryID) ([]ManifestItem, error) {
	files, err := e.store.ListLibrarySyncFiles(ctx, libID)
	if err != nil {
		return nil, err
	}
	midSet := make([]identity.MediaID, 0, len(files))
	seenMid := map[identity.MediaID]bool{}
	for _, f := range files {
		if !f.Available {
			continue
		}
		if !seenMid[f.MediaID] {
			seenMid[f.MediaID] = true
			midSet = append(midSet, f.MediaID)
		}
	}
	works, _ := e.store.ListWorksByIDs(ctx, midSet)
	editions := map[identity.EditionID]identity.Edition{}
	for _, mid := range midSet {
		if eds, eerr := e.store.ListEditions(ctx, mid); eerr == nil {
			for _, ed := range eds {
				editions[ed.EditionID] = ed
			}
		}
	}
	items := make([]ManifestItem, 0, len(files))
	for _, f := range files {
		if !f.Available || f.SyncFileID == "" {
			continue
		}
		fh := f.FastHash
		if fh == "" && f.RootPath != "" && f.RelPath != "" {
			if absPath, perr := safefs.PathWithinRoot(f.RootPath, filepath.Join(f.RootPath, filepath.FromSlash(f.RelPath))); perr == nil {
				if computed, _, ferr := probe.FastHash(ctx, absPath); ferr == nil && computed != "" {
					fh = computed
					_ = e.store.UpdateMediaFileFastHash(ctx, f.FileID, fh)
				}
			}
		}
		wk := works[f.MediaID]
		ed := editions[f.EditionID]
		partCount := ed.PartCount
		if partCount <= 0 {
			partCount = 1
		}
		items = append(items, ManifestItem{
			FileID:                f.FileID,
			RootPath:              f.RootPath,
			SyncFileID:            f.SyncFileID,
			MediaID:               f.MediaID,
			EditionID:             f.EditionID,
			Namespace:             wk.Namespace,
			Code:                  wk.Code,
			SizeBytes:             f.SizeBytes,
			FastHash:              fh,
			ContentHash:           strings.ToLower(strings.TrimSpace(f.ContentHash)),
			RelPath:               normalizeWireRelPath(f.RelPath),
			PathRev:               f.PathRev,
			PathNode:              f.PathNode,
			ContentRev:            f.ContentRev,
			ContentNode:           f.ContentNode,
			DurationMs:            f.DurationMs,
			VideoCodec:            f.VideoCodec,
			CutKind:               ed.CutKind,
			PartNumber:            f.PartNumber,
			PartCount:             partCount,
			FileRole:              f.FileRole,
			DerivedFromSHA256:     strings.ToLower(strings.TrimSpace(f.DerivedFromSHA256)),
			DerivedFromSyncFileID: strings.TrimSpace(f.DerivedFromSyncFileID),
		})
	}
	sort.Slice(items, func(i, j int) bool { return items[i].SyncFileID < items[j].SyncFileID })
	return items, nil
}

func toSyncFileRecord(f storage.SyncMediaFile) SyncFileRecord {
	role := f.FileRole
	if role != identity.FileRoleAV1Derivative {
		role = identity.FileRoleOriginal
	}
	return SyncFileRecord{
		FileID:                f.FileID,
		SyncFileID:            f.SyncFileID,
		MediaID:               f.MediaID,
		EditionID:             f.EditionID,
		RelPath:               normalizeWireRelPath(f.RelPath),
		ContentHash:           strings.ToLower(strings.TrimSpace(f.ContentHash)),
		FastHash:              f.FastHash,
		SizeBytes:             f.SizeBytes,
		MtimeNs:               f.MtimeNs,
		DurationMs:            f.DurationMs,
		VideoCodec:            f.VideoCodec,
		AudioCodec:            f.AudioCodec,
		Container:             f.Container,
		Width:                 f.Width,
		Height:                f.Height,
		FileRole:              role,
		PartNumber:            f.PartNumber,
		Available:             f.Available,
		PathRev:               f.PathRev,
		PathNode:              f.PathNode,
		ContentRev:            f.ContentRev,
		ContentNode:           f.ContentNode,
		SyncSeq:               f.SyncSeq,
		DerivedFromSHA256:     strings.ToLower(strings.TrimSpace(f.DerivedFromSHA256)),
		DerivedFromSyncFileID: strings.TrimSpace(f.DerivedFromSyncFileID),
	}
}

func normalizeWireRelPath(rel string) string {
	if rel == "" {
		return ""
	}
	return norm.NFC.String(filepath.ToSlash(filepath.Clean(rel)))
}

func isSafeLocalAssetName(name string) bool {
	if name == "" || name == "." || name == ".." {
		return false
	}
	if strings.HasPrefix(name, "peer-") {
		return false
	}
	if strings.ContainsAny(name, `/\`) || filepath.Base(name) != name {
		return false
	}
	return true
}

func (e *Engine) resolveAssetPath(name string) (string, error) {
	if e.opts.CoverAssetPath != nil {
		return e.opts.CoverAssetPath(name)
	}
	if !isSafeLocalAssetName(name) {
		return "", ErrSyncForbidden
	}
	abs, err := safefs.PathWithinRoot(e.store.AssetsDir(), filepath.Join(e.store.AssetsDir(), name))
	if err != nil {
		return "", err
	}
	st, err := os.Stat(abs)
	if err != nil || st.IsDir() {
		return "", os.ErrNotExist
	}
	return abs, nil
}

func canonicalSyncGroupID(existingA, existingB, existingC string, libA, libB identity.LibraryID) string {
	var cands []string
	for _, s := range []string{existingA, existingB, existingC} {
		if t := strings.TrimSpace(s); t != "" {
			cands = append(cands, t)
		}
	}
	if len(cands) > 0 {
		sort.Strings(cands)
		return cands[0]
	}
	a, b := string(libA), string(libB)
	if a <= b {
		return a
	}
	return b
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
