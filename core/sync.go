package core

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
	"reflect"
	"strings"
	"sync/atomic"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/backup"
	"github.com/YuanZhe-99/MyGo-MediaCore/config"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/organize"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/peersync"
	"github.com/YuanZhe-99/MyGo-MediaCore/safefs"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// DeviceSyncSettings carries partial updates to device-local peer sync options
// persisted in node.json (never synced to peers).
type DeviceSyncSettings struct {
	DeleteRecoveryDays *int   `json:"deleteRecoveryDays,omitempty"`
	PauseWhilePlaying  *bool  `json:"pauseWhilePlaying,omitempty"`
	RateLimitBps       *int64 `json:"rateLimitBps,omitempty"`
}

// SyncProgress returns a sorted snapshot of all active inbound (receiving) and
// outbound (sending) peer sync transfers.
// Returns: slice of TransferProgress (empty when no transfers are active).
func (n *Node) SyncProgress() []peersync.TransferProgress {
	if n.peersync == nil {
		return nil
	}
	return n.peersync.ActiveTransfers()
}

// SubscribeSyncProgress registers fn to receive throttled live peer-sync
// transfer snapshots without triggering full node refreshes.
// Inputs: fn receiving a copy of active TransferProgress snapshots.
// Returns: an unsubscribe function.
func (n *Node) SubscribeSyncProgress(fn func([]peersync.TransferProgress)) func() {
	if fn == nil {
		return func() {}
	}
	n.syncProgMu.Lock()
	if n.syncProgSubs == nil {
		n.syncProgSubs = map[uint64]func([]peersync.TransferProgress){}
	}
	n.syncProgSubSeq++
	id := n.syncProgSubSeq
	n.syncProgSubs[id] = fn
	n.syncProgMu.Unlock()
	return func() {
		n.syncProgMu.Lock()
		delete(n.syncProgSubs, id)
		n.syncProgMu.Unlock()
	}
}

// CancelPeerLibrarySync cancels any in-flight sync pass for (libraryID, peerID),
// leaving partially downloaded staging files intact for automatic resume.
// Inputs: local libraryID and paired peerID (empty peerID cancels all peers for libraryID).
func (n *Node) CancelPeerLibrarySync(libraryID identity.LibraryID, peerID identity.NodeID) {
	if n.peersync == nil {
		return
	}
	if peerID != "" && libraryID != "" {
		n.peersync.CancelPeerLibrary(peerID, libraryID)
		return
	}
	if libraryID != "" {
		n.peersync.CancelLibrary(libraryID)
		return
	}
	if peerID != "" {
		n.peersync.CancelPeer(peerID)
	}
}

// PeerSync returns the node's symmetric peer synchronization engine.
func (n *Node) PeerSync() *peersync.Engine { return n.peersync }

// SetPeerLibrarySyncMode sets the per-(library, peer) sharing/sync mode
// ("off", "stream", or "sync"; "on" maps to "stream" for mobile peers).
// Inputs: ctx, local libraryID, paired peerID, mode, optional remoteLibraryID, and canAV1.
// Returns: the persisted PeerLibraryPermission or a peersync/storage error.
func (n *Node) SetPeerLibrarySyncMode(ctx context.Context, libraryID identity.LibraryID, peerID identity.NodeID, mode string, remoteLibraryID identity.LibraryID, canAV1 bool) (storage.PeerLibraryPermission, error) {
	return n.peersync.SetPeerLibraryMode(ctx, libraryID, peerID, mode, remoteLibraryID, canAV1)
}

// RequestPeerLibrarySync creates a pending request for a paired desktop peer.
// The peer must explicitly choose a local library and accept before either
// node receives sync permission.
// Inputs: the local source libraryID and paired peerID.
// Returns: the durable outgoing request and any delivery error.
func (n *Node) RequestPeerLibrarySync(ctx context.Context, libraryID identity.LibraryID, peerID identity.NodeID) (storage.SyncLibraryRequest, error) {
	return n.peersync.RequestLibrarySync(ctx, libraryID, peerID)
}

// ListSyncLibraryRequests returns pending and completed user-visible library
// link requests, optionally filtered by status.
// Inputs: ctx and an optional status such as "pending".
// Returns: request records ordered newest first.
func (n *Node) ListSyncLibraryRequests(ctx context.Context, status string) ([]storage.SyncLibraryRequest, error) {
	return n.store.ListSyncLibraryRequests(ctx, status)
}

// AcceptSyncLibraryRequest accepts an incoming request after choosing a local
// recipient library, then enables the mutually bound sync permissions.
// Inputs: ctx, requestID, and the chosen local libraryID.
// Returns: the accepted request or an error.
func (n *Node) AcceptSyncLibraryRequest(ctx context.Context, requestID string, localLibraryID identity.LibraryID) (storage.SyncLibraryRequest, error) {
	return n.peersync.AcceptSyncRequest(ctx, requestID, localLibraryID)
}

// DeclineSyncLibraryRequest declines an incoming library-link request and
// informs the requester when the peer is reachable.
// Inputs: ctx and requestID.
// Returns: the declined request or an error.
func (n *Node) DeclineSyncLibraryRequest(ctx context.Context, requestID string) (storage.SyncLibraryRequest, error) {
	return n.peersync.DeclineSyncRequest(ctx, requestID)
}

// RetrySyncLibraryRequest re-attempts delivery of a pending outgoing sync
// request (for example after an initial offline or network error).
// Inputs: ctx and requestID.
// Returns: the updated outgoing request and any delivery error.
func (n *Node) RetrySyncLibraryRequest(ctx context.Context, requestID string) (storage.SyncLibraryRequest, error) {
	return n.peersync.RetrySyncRequest(ctx, requestID)
}

// CancelSyncLibraryRequest withdraws a pending outgoing sync request locally
// and best-effort notifies the paired recipient.
// Inputs: ctx and requestID.
// Returns: the cancelled request record or an error.
func (n *Node) CancelSyncLibraryRequest(ctx context.Context, requestID string) (storage.SyncLibraryRequest, error) {
	return n.peersync.CancelSyncRequest(ctx, requestID)
}

// SetPeerLibraryEncodeDiffPolicy configures how independent alternate encodes
// are handled for (libraryID, peerID) and clears prior keep-local skips.
// Inputs: ctx, local libraryID, paired peerID, and policy name.
// Returns: an error if the policy is invalid or persistence fails.
func (n *Node) SetPeerLibraryEncodeDiffPolicy(ctx context.Context, libraryID identity.LibraryID, peerID identity.NodeID, policy string) error {
	return n.peersync.SetEncodeDiffPolicy(ctx, libraryID, peerID, policy)
}

// ListSyncPeerLibraryStates returns persisted per-(peer, library) sync state
// rows, scoped to libraryID when non-empty.
// Inputs: ctx and optional libraryID filter.
// Returns: slice of SyncPeerLibraryState or an error.
func (n *Node) ListSyncPeerLibraryStates(ctx context.Context, libraryID identity.LibraryID) ([]storage.SyncPeerLibraryState, error) {
	if libraryID != "" {
		return n.store.ListSyncPeerLibraryStatesByLibrary(ctx, libraryID)
	}
	return n.store.ListSyncPeerLibraryStates(ctx)
}

// ListSyncLibraryGuards returns persisted library safety guards (#21).
// Inputs: ctx and pausedOnly (true to return only currently paused guards).
// Returns: slice of SyncLibraryGuard or an error.
func (n *Node) ListSyncLibraryGuards(ctx context.Context, pausedOnly bool) ([]storage.SyncLibraryGuard, error) {
	return n.store.ListSyncLibraryGuards(ctx, pausedOnly)
}

// PlanInitialSync computes a read-only initial sync preview between libraryID
// and remoteLibraryID on peerID without modifying files on disk (#22/#23).
// Inputs: ctx, local libraryID, peerID, mode ("merge"|"baseline_local"|"baseline_remote"),
// encodeDiffPolicy, and optional remoteLibraryID.
// Returns: InitialSyncPlan or an error (including ErrLibraryPaused, ErrSyncForbidden).
func (n *Node) PlanInitialSync(ctx context.Context, libraryID identity.LibraryID, peerID identity.NodeID, mode, encodeDiffPolicy string, remoteLibraryID identity.LibraryID) (peersync.InitialSyncPlan, error) {
	return n.peersync.PlanInitialSync(ctx, libraryID, peerID, mode, encodeDiffPolicy, remoteLibraryID)
}

// StartInitialSync executes a previously generated, unexpired initial sync plan
// identified by planID after re-verifying manifest hashes on both nodes.
// Inputs: ctx, local libraryID, peerID, and planID.
// Returns: nil on success, ErrPlanStale/ErrPlanExpired/ErrPlanNotFound, or an error.
func (n *Node) StartInitialSync(ctx context.Context, libraryID identity.LibraryID, peerID identity.NodeID, planID string) error {
	return n.peersync.StartInitialSync(ctx, libraryID, peerID, planID)
}

// ResumeLibrarySync re-checks root health and explicit user confirmations
// before clearing a paused library safety guard (#21).
// Inputs: ctx, libraryID, and ResumeOptions.
// Returns: nil on resume, ErrRootStillUnhealthy/ErrMassDeleteUnconfirmed/ErrGuardRequiresResolve, or an error.
func (n *Node) ResumeLibrarySync(ctx context.Context, libraryID identity.LibraryID, opts peersync.ResumeOptions) error {
	if err := n.peersync.ResumeLibrarySync(ctx, libraryID, opts); err != nil {
		return err
	}
	_ = n.store.ResolveSyncTasksForLibrary(ctx, libraryID, "")
	n.notify()
	return nil
}

// ResolveRemovedLibrary resolves a persisted library_removed guard by either
// unlinking snapshotted peers ("unlink") or recreating the library at a healthy
// root ("rebind") with initial_dedup_done reset (#21).
// Inputs: ctx, libraryID, and ResolveRemovedOptions.
// Returns: nil on success or an error.
func (n *Node) ResolveRemovedLibrary(ctx context.Context, libraryID identity.LibraryID, opts peersync.ResolveRemovedOptions) error {
	if err := n.peersync.ResolveRemovedLibrary(ctx, libraryID, opts); err != nil {
		return err
	}
	_ = n.store.ResolveSyncTasksForLibrary(ctx, libraryID, "")
	n.notify()
	return nil
}

// UnlinkPeerLibrary unilaterally unlinks (libraryID, peerID) sync (pushing
// bilateral unlink to the peer) and clears any paused_warning banner without
// deleting local video files.
// Inputs: ctx, libraryID, and peerID.
// Returns: nil on success or an error.
func (n *Node) UnlinkPeerLibrary(ctx context.Context, libraryID identity.LibraryID, peerID identity.NodeID) error {
	if err := n.peersync.UnlinkPeerLibrary(ctx, libraryID, peerID); err != nil {
		return err
	}
	_ = n.store.ResolveSyncTasksForLibrary(ctx, libraryID, "")
	n.notify()
	return nil
}

// ClearSyncPeerLibraryError clears a persisted sync error on (libraryID, peerID),
// reconciles resolved path conflicts, and removes stale sync error tasks for
// libraryID.
func (n *Node) ClearSyncPeerLibraryError(ctx context.Context, libraryID identity.LibraryID, peerID identity.NodeID) error {
	if n.peersync != nil {
		return n.peersync.ClearPeerLibraryError(ctx, libraryID, peerID)
	}
	if err := n.store.ClearSyncPeerLibraryError(ctx, peerID, libraryID); err != nil {
		return err
	}
	_ = n.store.ResolveSyncTasksForLibrary(ctx, libraryID, "")
	n.notify()
	return nil
}

// DismissOrphanedLibraryGuard dismisses a paused local sync_library_guards row
// when zero paired sync peers remain attached to libraryID.
func (n *Node) DismissOrphanedLibraryGuard(ctx context.Context, libraryID identity.LibraryID) error {
	if err := n.store.DismissOrphanedLocalGuard(ctx, libraryID); err != nil {
		return err
	}
	_ = n.store.ResolveSyncTasksForLibrary(ctx, libraryID, "")
	n.notify()
	return nil
}

// SyncPeerLibraryNow triggers an immediate symmetric sync pass. When both
// libraryID and peerID are provided it syncs that single pair; when only
// libraryID is set it syncs all active sync peers for that library; when both
// are empty it runs a full engine SyncCycle.
// Inputs: ctx, optional libraryID, and optional peerID.
// Returns: the first non-paused sync error encountered, if any.
func (n *Node) SyncPeerLibraryNow(ctx context.Context, libraryID identity.LibraryID, peerID identity.NodeID) error {
	return n.syncPeerLibraryNow(ctx, libraryID, peerID)
}

// syncPeerLibraryNow lets the engine admit each transfer after local checks and pair serialization.
func (n *Node) syncPeerLibraryNow(ctx context.Context, libraryID identity.LibraryID, peerID identity.NodeID) error {
	if libraryID != "" && peerID != "" {
		return n.peersync.SyncPeerLibrary(ctx, libraryID, peerID)
	}
	if libraryID != "" {
		if g, found, err := n.store.GetSyncLibraryGuard(ctx, libraryID); err == nil && found && g.Paused {
			return peersync.ErrLibraryPaused
		}
		perms, err := n.store.ListLibraryPeerPermissions(ctx, libraryID)
		if err != nil {
			return err
		}
		var firstErr error
		for _, perm := range perms {
			if perm.SyncMode != storage.SyncModeSync {
				continue
			}
			st, _, _ := n.store.GetSyncPeerLibraryState(ctx, perm.NodeID, libraryID)
			if st.State == storage.SyncStatePausedWarning {
				continue
			}
			if serr := n.peersync.SyncPeerLibrary(ctx, libraryID, perm.NodeID); serr != nil &&
				!errors.Is(serr, peersync.ErrLibraryPaused) && !errors.Is(serr, peersync.ErrPlaybackPaused) && firstErr == nil {
				firstErr = serr
			}
		}
		return firstErr
	}
	return n.peersync.SyncCycle(ctx)
}

// ListRemotePeerLibraries fetches the libraries (and any surviving
// library_removed guards) offered by paired peerID over pinned mTLS 1.3.
// Inputs: ctx and paired peerID.
// Returns: SyncLibrariesResponse (containing zero remote root paths) or an error.
func (n *Node) ListRemotePeerLibraries(ctx context.Context, peerID identity.NodeID) (peersync.SyncLibrariesResponse, error) {
	rec, err := n.store.GetPairedPeer(ctx, peerID)
	if err != nil {
		return peersync.SyncLibrariesResponse{}, err
	}
	if len(peer.PeerCandidates(rec)) == 0 {
		return peersync.SyncLibrariesResponse{}, errors.New("core: peer has no address")
	}
	cli := peer.NewSyncClientWithManager(n.PeerIdentity(), rec, n.networkManager())
	defer cli.CloseIdleConnections()
	var resp peersync.SyncLibrariesResponse
	if err := cli.GetSyncLibraries(ctx, &resp); err != nil {
		var he *peer.HTTPError
		if errors.As(err, &he) && he.StatusCode == 403 {
			return peersync.SyncLibrariesResponse{}, peersync.ErrSyncForbidden
		}
		return peersync.SyncLibrariesResponse{}, err
	}
	return resp, nil
}

// ListSyncRecoveries returns sync recovery-area records filtered by optional
// libraryID and state.
// Inputs: ctx, optional libraryID, optional state, and limit.
// Returns: slice of SyncRecoveryRecord or an error.
func (n *Node) ListSyncRecoveries(ctx context.Context, libraryID identity.LibraryID, state string, limit int) ([]storage.SyncRecoveryRecord, error) {
	return n.store.ListSyncRecoveries(ctx, libraryID, state, limit)
}

// RestoreSyncRecovery restores a file previously moved to .media-recovery/sync/,
// bumping content_rev past deleted_rev so synced peers resurrect it cleanly.
// Inputs: ctx and recoveryID.
// Returns: the restored MediaFile or an error.
func (n *Node) RestoreSyncRecovery(ctx context.Context, recoveryID string) (identity.MediaFile, error) {
	return n.peersync.RestoreSyncRecovery(ctx, recoveryID)
}

// PurgeExpiredSyncRecoveries removes expired committed sync_recovery files on
// healthy roots while skipping unmounted roots and needs_attention entries.
// Returns: purged count, skipped count, and any error.
func (n *Node) PurgeExpiredSyncRecoveries(ctx context.Context) (int, int, error) {
	purged, skipped, err := n.peersync.PurgeExpiredRecoveries(ctx)
	if purged > 0 {
		n.notify()
	}
	return purged, skipped, err
}

// DeleteSyncRecovery permanently removes one active sync_recovery file inside
// .media-recovery/ without waiting for its retention deadline, keeping the
// sync_file_tombstone so peers do not re-download it.
// Inputs: ctx and recoveryID.
// Returns: freed bytes and any error.
func (n *Node) DeleteSyncRecovery(ctx context.Context, recoveryID string) (int64, error) {
	freed, err := n.peersync.DeleteSyncRecovery(ctx, recoveryID)
	if err == nil {
		n.notify()
	}
	return freed, err
}

// DeleteAllSyncRecoveries permanently removes all active sync_recovery files
// matching optional libraryID and reason, skipping offline/unhealthy roots.
// Inputs: ctx, optional libraryID, and optional reason filter.
// Returns: deleted count, skipped count, freed bytes, and any error.
func (n *Node) DeleteAllSyncRecoveries(ctx context.Context, libraryID identity.LibraryID, reason string) (int, int, int64, error) {
	deleted, skipped, freed, err := n.peersync.DeleteAllSyncRecoveries(ctx, libraryID, reason)
	if deleted > 0 {
		n.notify()
	}
	return deleted, skipped, freed, err
}

// UpdateDeviceSyncSettings updates device-local sync options in node.json
// (delete recovery retention days, pause-while-playing, and transfer rate limit).
// Inputs: in, partial DeviceSyncSettings where non-nil fields are applied.
// Returns: the normalized saved NodeConfig or an error.
// Side effects: atomically rewrites node.json and notifies subscribers.
func (n *Node) UpdateDeviceSyncSettings(in DeviceSyncSettings) (config.NodeConfig, error) {
	n.mu.Lock()
	cfg := n.cfg
	if in.DeleteRecoveryDays != nil {
		d := config.NormalizeSyncDeleteRecoveryDays(*in.DeleteRecoveryDays)
		cfg.SyncDeleteRecoveryDays = &d
	}
	if in.PauseWhilePlaying != nil {
		p := *in.PauseWhilePlaying
		cfg.SyncPauseWhilePlaying = &p
	}
	if in.RateLimitBps != nil {
		r := *in.RateLimitBps
		if r < 0 {
			r = 0
		}
		cfg.SyncRateLimitBps = r
	}
	if err := config.Save(n.dir, cfg); err != nil {
		n.mu.Unlock()
		return config.NodeConfig{}, err
	}
	n.cfg = cfg
	n.mu.Unlock()
	n.notify()
	return cfg, nil
}

// DeleteLocalFile explicitly removes one local media file, relocating it to the
// sync recovery area when retention is enabled and emitting an immediate
// sync_file_tombstone for synced peers.
// Inputs: ctx and fileID.
// Returns: the SyncRecoveryRecord if relocated to recovery (nil if deleted directly), or an error.
func (n *Node) DeleteLocalFile(ctx context.Context, fileID identity.FileID) (*storage.SyncRecoveryRecord, error) {
	rec, err := n.peersync.DeleteLocalFile(ctx, fileID)
	if err != nil {
		return rec, err
	}
	n.notify()
	return rec, nil
}

// DeleteLibrary removes a local library registration without deleting video
// files on disk or emitting sync_file_tombstones (#21). Any in-flight scan or
// sync tasks for libraryID are cancelled first; when the sync engine is active,
// active sync peer bindings are snapshotted into sync_library_guards and online
// peers are pushed a library_removed guard (HTTP 423 / paused_warning).
// Inputs: ctx, libraryID, and optional redacted detail note.
// Returns: the persisted SyncLibraryGuard if sync peers were bound (nil otherwise), or an error.
func (n *Node) DeleteLibrary(ctx context.Context, libraryID identity.LibraryID, detail string) (*storage.SyncLibraryGuard, error) {
	if !identity.ValidID(string(libraryID)) {
		return nil, fmt.Errorf("core: invalid libraryId %q", libraryID)
	}
	n.cancelLibraryTasks(libraryID)
	if n.peersync != nil {
		n.peersync.CancelLibrary(libraryID)
	}
	lk := n.libraryScanLock(libraryID)
	lk.Lock()
	defer lk.Unlock()

	var (
		guard *storage.SyncLibraryGuard
		err   error
	)
	if n.peersync != nil {
		guard, err = n.peersync.DeleteLibraryWithGuard(ctx, libraryID, detail)
	} else {
		err = n.store.DeleteLibrary(ctx, libraryID)
	}
	if err != nil {
		return guard, err
	}
	n.watcher.RootsChanged()
	n.notify()
	return guard, nil
}

// RenameLibrary updates a library's display name, advances policy_rev so synced
// peers converge on the new name, and notifies subscribers.
// Inputs: ctx, libraryID, and new non-empty name.
// Returns: the updated Library or an error.
func (n *Node) RenameLibrary(ctx context.Context, libraryID identity.LibraryID, name string) (storage.Library, error) {
	if !identity.ValidID(string(libraryID)) {
		return storage.Library{}, fmt.Errorf("core: invalid libraryId %q", libraryID)
	}
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return storage.Library{}, errors.New("core: library name is required")
	}
	lib, err := n.store.RenameLibrary(ctx, libraryID, trimmed)
	if err != nil {
		return storage.Library{}, err
	}
	if rev, rerr := n.store.NextLamport(ctx, lib.PolicyRev); rerr == nil {
		lib.PolicyRev = rev
		lib.PolicyNode = n.Config().NodeID
		if updated, uerr := n.store.UpdateLibrarySettings(ctx, lib); uerr == nil {
			lib = updated
		}
	}
	n.notifyPeersIfReady(ctx, libraryID, "policy")
	n.notify()
	return lib, nil
}

// AddLibraryRoot validates rootPath is an accessible directory, attaches it to
// libraryID, initializes its device-local .media-root-id marker when writable,
// and notifies subscribers.
// Inputs: ctx, libraryID, and rootPath.
// Returns: the updated Library or an error.
func (n *Node) AddLibraryRoot(ctx context.Context, libraryID identity.LibraryID, rootPath string) (storage.Library, error) {
	if !identity.ValidID(string(libraryID)) {
		return storage.Library{}, fmt.Errorf("core: invalid libraryId %q", libraryID)
	}
	trimmed := strings.TrimSpace(rootPath)
	if trimmed == "" {
		return storage.Library{}, errors.New("core: root path is required")
	}
	abs, err := filepath.Abs(trimmed)
	if err != nil {
		return storage.Library{}, err
	}
	clean := filepath.Clean(abs)
	info, err := os.Stat(clean)
	if err != nil || !info.IsDir() {
		return storage.Library{}, fmt.Errorf("core: library root %q is not an accessible directory", rootPath)
	}
	lib, err := n.store.AddLibraryRoot(ctx, libraryID, clean)
	if err != nil {
		return storage.Library{}, err
	}
	if tok, present, merr := safefs.EnsureRootMarker(clean); merr == nil {
		_ = n.store.UpdateLibraryRootMarker(ctx, libraryID, clean, tok, present, n.clock().UTC())
	}
	n.watcher.RootsChanged()
	n.notify()
	return lib, nil
}

// RemoveLibraryRoot detaches rootPath from libraryID and removes its indexed
// rows without deleting files on disk or emitting sync tombstones.
// Inputs: ctx, libraryID, and rootPath.
// Returns: nil on success or sql.ErrNoRows / error.
func (n *Node) RemoveLibraryRoot(ctx context.Context, libraryID identity.LibraryID, rootPath string) error {
	if !identity.ValidID(string(libraryID)) {
		return fmt.Errorf("core: invalid libraryId %q", libraryID)
	}
	if strings.TrimSpace(rootPath) == "" {
		return errors.New("core: root path is required")
	}
	if err := n.store.RemoveLibraryRoot(ctx, libraryID, rootPath); err != nil {
		return err
	}
	n.watcher.RootsChanged()
	n.notify()
	return nil
}

// UpdateLibrarySettings updates sync-scoped settings for lib.LibraryID, bumping
// organize_template_rev and/or policy_rev via Lamport clocks when fields change,
// and wakes sync peers with a "policy" notification.
// Inputs: ctx and updated Library struct (LibraryID required).
// Returns: the persisted Library or an error.
func (n *Node) UpdateLibrarySettings(ctx context.Context, lib storage.Library) (storage.Library, error) {
	if !identity.ValidID(string(lib.LibraryID)) {
		return storage.Library{}, fmt.Errorf("core: invalid libraryId %q", lib.LibraryID)
	}
	cur, err := n.store.GetLibrary(ctx, lib.LibraryID)
	if err != nil {
		return storage.Library{}, err
	}
	merged := lib
	if strings.TrimSpace(merged.Name) == "" {
		merged.Name = cur.Name
	} else {
		merged.Name = strings.TrimSpace(merged.Name)
	}
	if merged.Mode == "" {
		merged.Mode = cur.Mode
	}
	if strings.TrimSpace(merged.PathTemplate) == "" {
		merged.PathTemplate = cur.PathTemplate
	}
	merged.UnknownYearLabel = organize.NormalizeStoredUnknownYearLabel(merged.UnknownYearLabel)
	merged.MissingCodeFolder = organize.NormalizeMissingCodeFolder(merged.MissingCodeFolder)
	merged.PartFormat = storage.NormalizePartFormat(merged.PartFormat)
	if merged.BackupMode == "" {
		merged.BackupMode = cur.BackupMode
	}
	if merged.SyncGroupID == "" {
		merged.SyncGroupID = cur.SyncGroupID
	}
	if merged.FetchSourceScope == "" {
		merged.FetchSourceScope = cur.FetchSourceScope
	}
	if merged.FetchMode == "" {
		merged.FetchMode = cur.FetchMode
	}
	if merged.OrganizeTemplateRev == 0 {
		merged.OrganizeTemplateRev = cur.OrganizeTemplateRev
		merged.OrganizeTemplateNode = cur.OrganizeTemplateNode
	}
	if merged.PolicyRev == 0 {
		merged.PolicyRev = cur.PolicyRev
		merged.PolicyNode = cur.PolicyNode
	}

	localNode := n.Config().NodeID
	orgChanged := merged.Mode != cur.Mode ||
		merged.PathTemplate != cur.PathTemplate ||
		merged.UnknownYearLabel != cur.UnknownYearLabel ||
		merged.MissingCodeFolder != cur.MissingCodeFolder ||
		merged.PartFormat != cur.PartFormat ||
		merged.MoveSidecars != cur.MoveSidecars ||
		merged.SanitizeFilenames != cur.SanitizeFilenames
	if orgChanged && merged.OrganizeTemplateRev <= cur.OrganizeTemplateRev {
		if rev, rerr := n.store.NextLamport(ctx, cur.OrganizeTemplateRev); rerr == nil {
			merged.OrganizeTemplateRev = rev
			merged.OrganizeTemplateNode = localNode
		}
	}
	polChanged := merged.Name != cur.Name ||
		merged.AutoFetch != cur.AutoFetch ||
		merged.FetchSourceScope != cur.FetchSourceScope ||
		merged.FetchMode != cur.FetchMode ||
		merged.AV1Enabled != cur.AV1Enabled
	if polChanged && merged.PolicyRev <= cur.PolicyRev {
		if rev, rerr := n.store.NextLamport(ctx, cur.PolicyRev); rerr == nil {
			merged.PolicyRev = rev
			merged.PolicyNode = localNode
		}
	}

	out, err := n.store.UpdateLibrarySettings(ctx, merged)
	if err != nil {
		return storage.Library{}, err
	}
	if orgChanged || polChanged {
		n.notifyPeersIfReady(ctx, out.LibraryID, "policy")
	}
	if !cur.AutoFetch && out.AutoFetch {
		n.triggerAutoFetch(out.LibraryID, true)
	}
	if out.SidecarsInLibrary() && !out.OrganizeConfirmChanges && (orgChanged || cur.OrganizeConfirmChanges) {
		n.triggerAutoOrganize(out.LibraryID, true)
	}
	n.notify()
	return out, nil
}

// SaveLibraryTemplate validates and saves a library's organize path template
// via organize.SaveTemplate (bumping organize_template_rev) and notifies sync
// peers with a "policy" wake-up.
// Inputs: ctx, libraryID, and path template string.
// Returns: the updated Library or an error.
func (n *Node) SaveLibraryTemplate(ctx context.Context, libraryID identity.LibraryID, tpl string) (storage.Library, error) {
	lib, err := organize.SaveTemplate(ctx, n.store, libraryID, tpl)
	if err != nil {
		return storage.Library{}, err
	}
	n.notifyPeersIfReady(ctx, libraryID, "policy")
	if lib.SidecarsInLibrary() && !lib.OrganizeConfirmChanges {
		n.triggerAutoOrganize(libraryID, true)
	}
	n.notify()
	return lib, nil
}

// DeleteCustomList tombstones a user-defined custom list in userdata.db via the
// replicated userdata op-log so peer sync propagates the deletion.
// Inputs: ctx and listID.
// Returns: sql.ErrNoRows if no active list matches listID, or an error.
func (n *Node) DeleteCustomList(ctx context.Context, listID string) error {
	lid := strings.TrimSpace(listID)
	if lid == "" {
		return errors.New("core: listId is required")
	}
	lists, err := n.store.ListCustomLists(ctx)
	if err != nil {
		return err
	}
	var target *storage.CustomList
	for i := range lists {
		if lists[i].ListID == lid {
			target = &lists[i]
			break
		}
	}
	if target == nil {
		return sql.ErrNoRows
	}
	payload, _ := json.Marshal(map[string]any{"name": target.Name, "deleted": true})
	now := n.clock().UTC().Unix()
	localNode := n.Config().NodeID
	rev, err := n.store.NextLamport(ctx, 2)
	if err != nil {
		rev = 2
	}
	applied, err := n.store.ApplyPeerUserdataOps(ctx, localNode, []storage.UserdataOp{{
		EntityKind: "custom_list",
		EntityID:   lid,
		OpJSON:     string(payload),
		DeviceID:   localNode,
		LogicalRev: rev,
		CreatedAt:  now,
	}})
	if err != nil {
		return err
	}
	if applied == 0 {
		// Retry with a strictly higher wall-clock revision if a remote peer
		// previously recorded a larger logical_rev on this list.
		fallbackRev := now
		if fallbackRev <= rev {
			fallbackRev = rev + 1
		}
		if _, err := n.store.ApplyPeerUserdataOps(ctx, localNode, []storage.UserdataOp{{
			EntityKind: "custom_list",
			EntityID:   lid,
			OpJSON:     string(payload),
			DeviceID:   localNode,
			LogicalRev: fallbackRev,
			CreatedAt:  now,
		}}); err != nil {
			return err
		}
	}
	n.notify()
	return nil
}

// AddEntityAlias attaches an alias to an existing entity (by entityID or name)
// and notifies subscribers.
// Inputs: ctx, entity kind, entityID (preferred when non-empty), name fallback, and alias.
// Returns: nil on success or an error.
func (n *Node) AddEntityAlias(ctx context.Context, kind, entityID, name, alias string) error {
	var err error
	if strings.TrimSpace(entityID) != "" {
		err = n.store.AddEntityAlias(ctx, kind, strings.TrimSpace(entityID), alias)
	} else {
		err = n.store.AddEntityAliasByName(ctx, kind, strings.TrimSpace(name), alias)
	}
	if err != nil {
		return err
	}
	n.notify()
	return nil
}

func (n *Node) bumpLibraryPolicyRev(ctx context.Context, libraryID identity.LibraryID) {
	lib, err := n.store.GetLibrary(ctx, libraryID)
	if err != nil {
		return
	}
	rev, err := n.store.NextLamport(ctx, lib.PolicyRev)
	if err != nil {
		return
	}
	lib.PolicyRev = rev
	lib.PolicyNode = n.Config().NodeID
	_, _ = n.store.UpdateLibrarySettings(ctx, lib)
}

func (n *Node) runPeerSyncCycle(ctx context.Context) error {
	if n.peersync == nil {
		return nil
	}
	ctx, cancel, ok := n.BackgroundWorkContext(ctx)
	defer cancel()
	if !ok {
		return ctx.Err()
	}
	return n.peersync.SyncCycle(ctx)
}

type activeSyncTask struct {
	taskID     string
	libID      identity.LibraryID
	peerID     identity.NodeID
	direction  string
	lastPct    int
	lastDetail string
	lastWrite  time.Time
	cancelled  atomic.Bool
}

// onPeerSyncProgress serializes delivery and persistence, resampling the engine
// so a late callback can never restore a stale display snapshot or wake a lease.
func (n *Node) onPeerSyncProgress(_ []peersync.TransferProgress) {
	n.syncTaskMu.Lock()
	if n.syncTaskRunning {
		n.syncTaskPending = true
		n.syncTaskMu.Unlock()
		return
	}
	n.syncTaskRunning = true
	for {
		n.syncTaskPending = false
		n.syncTaskMu.Unlock()
		transfers := n.SyncProgress()
		n.publishSyncProgress(transfers)
		if !n.reconcileSyncTasks(transfers) {
			n.scheduleSyncTaskRetry()
		}
		n.syncTaskMu.Lock()
		if !n.syncTaskPending {
			n.syncTaskRunning = false
			n.syncTaskMu.Unlock()
			return
		}
	}
}

// publishSyncProgress sends each distinct snapshot once to current subscribers.
func (n *Node) publishSyncProgress(transfers []peersync.TransferProgress) {
	n.syncProgMu.Lock()
	if reflect.DeepEqual(n.lastSyncProgress, transfers) {
		n.syncProgMu.Unlock()
		return
	}
	n.lastSyncProgress = transfers
	subs := make([]func([]peersync.TransferProgress), 0, len(n.syncProgSubs))
	for _, fn := range n.syncProgSubs {
		subs = append(subs, fn)
	}
	n.syncProgMu.Unlock()

	for _, fn := range subs {
		cp := append([]peersync.TransferProgress(nil), transfers...)
		fn(cp)
	}
}

// scheduleSyncTaskRetry allows one delayed retry per failed write burst.
func (n *Node) scheduleSyncTaskRetry() {
	n.syncTaskMu.Lock()
	defer n.syncTaskMu.Unlock()
	if n.syncTaskRetry {
		return
	}
	n.syncTaskRetry = n.RunNodeTask(func(ctx context.Context) {
		select {
		case <-ctx.Done():
		case <-time.After(time.Second):
			n.onPeerSyncProgress(nil)
		}
		n.syncTaskMu.Lock()
		n.syncTaskRetry = false
		n.syncTaskMu.Unlock()
	})
}

// reconcileSyncTasks runs on the single progress owner, without holding locks over SQL.
func (n *Node) reconcileSyncTasks(transfers []peersync.TransferProgress) bool {
	if n.store == nil || n.bgCtx == nil || n.bgCtx.Err() != nil {
		return true
	}
	ctx, cancel := context.WithTimeout(n.bgCtx, 3*time.Second)
	defer cancel()
	written := true
	now := n.clock().UTC()
	active := make(map[string]peersync.TransferProgress, len(transfers))
	for _, tr := range transfers {
		if tr.TotalFiles <= 0 && tr.TotalBytes <= 0 && tr.CurrentFileTotalBytes <= 0 {
			continue
		}
		key := string(tr.LibraryID) + "|" + string(tr.PeerNodeID) + "|" + tr.Direction
		active[key] = tr
	}

	var notifyTasks bool
	if n.syncTasks == nil {
		n.syncTasks = map[string]*activeSyncTask{}
	}

	// Create or update tasks for active transfers.
	for key, tr := range active {
		pct := tr.Percent
		if pct < 0 {
			pct = 0
		}
		if pct > 99 {
			pct = 99
		}
		detail := formatSyncTaskDetail(tr)
		rec, exists := n.syncTasks[key]
		if !exists {
			title := n.syncTaskTitle(ctx, tr)
			created, err := n.store.CreateTask(ctx, storage.TaskRecord{
				Kind:        "sync",
				Title:       storage.RedactLog(title),
				Detail:      storage.RedactLog(detail),
				Status:      "running",
				ProgressPct: pct,
				LibraryID:   string(tr.LibraryID),
			})
			if err != nil || created.TaskID == "" {
				written = false
				continue
			}
			rec = &activeSyncTask{
				taskID:     created.TaskID,
				libID:      tr.LibraryID,
				peerID:     tr.PeerNodeID,
				direction:  tr.Direction,
				lastPct:    pct,
				lastDetail: detail,
				lastWrite:  now,
			}
			n.syncTasks[key] = rec
			if tr.Direction == peersync.TransferDirectionReceive {
				libID, peerID := tr.LibraryID, tr.PeerNodeID
				tid := created.TaskID
				n.taskMu.Lock()
				if n.taskCancels == nil {
					n.taskCancels = map[string]context.CancelFunc{}
				}
				if n.taskLibs == nil {
					n.taskLibs = map[string]identity.LibraryID{}
				}
				n.taskCancels[tid] = func() {
					rec.cancelled.Store(true)
					if n.peersync != nil {
						n.peersync.CancelPeerLibrary(peerID, libID)
					}
				}
				n.taskLibs[tid] = libID
				n.taskMu.Unlock()
			}
			notifyTasks = true
			continue
		}
		if rec.cancelled.Load() {
			continue
		}
		if pct != rec.lastPct && (pct-rec.lastPct >= 2 || rec.lastPct-pct >= 2 || now.Sub(rec.lastWrite) >= time.Second) ||
			(detail != rec.lastDetail && now.Sub(rec.lastWrite) >= time.Second) {
			if err := n.store.UpdateTask(ctx, rec.taskID, "running", storage.RedactLog(detail), pct, ""); err != nil {
				written = false
				continue
			}
			if rec.cancelled.Load() {
				_ = n.store.UpdateTask(ctx, rec.taskID, "cancelled", "Cancelled", -1, "")
				continue
			}
			rec.lastPct = pct
			rec.lastDetail = detail
			rec.lastWrite = now
		}
	}

	// Finalize tasks whose transfers have finished.
	for key, rec := range n.syncTasks {
		if _, stillActive := active[key]; stillActive {
			continue
		}
		n.taskMu.Lock()
		delete(n.taskCancels, rec.taskID)
		delete(n.taskPaused, rec.taskID)
		delete(n.taskVerifyPaused, rec.taskID)
		delete(n.taskLibs, rec.taskID)
		n.taskMu.Unlock()

		if rec.cancelled.Load() {
			delete(n.syncTasks, key)
			notifyTasks = true
			continue
		}
		status := "completed"
		pct := 100
		detail := "Completed"
		if rec.direction == peersync.TransferDirectionReceive {
			if st, found, err := n.store.GetSyncPeerLibraryState(ctx, rec.peerID, rec.libID); err != nil {
				written = false
				continue
			} else if found {
				switch st.State {
				case storage.SyncStatePaused, storage.SyncStatePausedWarning:
					status = "paused"
					pct = -1
					detail = "Paused"
				case storage.SyncStateError:
					status = "failed"
					pct = -1
					detail = storage.RedactLog(st.LastError)
				case storage.SyncStateConflict:
					status = "needs_attention"
					pct = 100
					detail = "Completed with conflicts"
				}
			}
		}
		if err := n.store.UpdateTask(ctx, rec.taskID, status, detail, pct, ""); err != nil {
			written = false
			continue
		}
		delete(n.syncTasks, key)
		if status == "completed" {
			_ = n.store.ResolveSyncTasksForLibrary(ctx, rec.libID, "")
		}
		notifyTasks = true
	}
	if notifyTasks {
		n.notify()
	}
	return written
}

// syncTaskTitle resolves display names within the current write budget.
func (n *Node) syncTaskTitle(ctx context.Context, tr peersync.TransferProgress) string {
	libName := ""
	if lib, err := n.store.GetLibrary(ctx, tr.LibraryID); err == nil {
		libName = strings.TrimSpace(lib.Name)
	}
	peerName := ""
	if pr, err := n.store.GetPairedPeer(ctx, tr.PeerNodeID); err == nil {
		peerName = strings.TrimSpace(pr.DisplayName)
	}
	arrow := "←"
	if tr.Direction == peersync.TransferDirectionSend {
		arrow = "→"
	}
	switch {
	case libName != "" && peerName != "":
		return fmt.Sprintf("Sync · %s %s %s", libName, arrow, peerName)
	case libName != "":
		return "Sync · " + libName
	default:
		return "Sync"
	}
}

func formatSyncTaskDetail(tr peersync.TransferProgress) string {
	var parts []string
	if tr.Direction == peersync.TransferDirectionSend {
		parts = append(parts, "Sending")
	} else if tr.Phase == peersync.TransferPhaseVerifying {
		parts = append(parts, "Verifying")
	} else {
		parts = append(parts, "Downloading")
	}
	if tr.TotalFiles > 0 {
		done := tr.CompletedFiles
		if done > tr.TotalFiles {
			done = tr.TotalFiles
		}
		parts = append(parts, fmt.Sprintf("%d/%d files", done, tr.TotalFiles))
	}
	if tr.TotalBytes > 0 {
		parts = append(parts, fmt.Sprintf("%s / %s", formatSyncBytes(tr.CompletedBytes), formatSyncBytes(tr.TotalBytes)))
	} else if tr.CurrentFileTotalBytes > 0 {
		parts = append(parts, fmt.Sprintf("%s / %s", formatSyncBytes(tr.CurrentFileBytes), formatSyncBytes(tr.CurrentFileTotalBytes)))
	}
	if tr.SpeedBps > 0 {
		parts = append(parts, formatSyncBytes(tr.SpeedBps)+"/s")
	}
	return strings.Join(parts, " · ")
}

func formatSyncBytes(n int64) string {
	const (
		kb = 1 << 10
		mb = 1 << 20
		gb = 1 << 30
	)
	switch {
	case n >= gb:
		return fmt.Sprintf("%.1f GB", float64(n)/float64(gb))
	case n >= mb:
		return fmt.Sprintf("%.1f MB", float64(n)/float64(mb))
	case n >= kb:
		return fmt.Sprintf("%.0f KB", float64(n)/float64(kb))
	default:
		return fmt.Sprintf("%d B", max(int64(0), n))
	}
}

func (n *Node) notifyPeersIfReady(ctx context.Context, libraryID identity.LibraryID, kind string) {
	ctx, cancel, ok := n.BackgroundWorkContext(ctx)
	defer cancel()
	if n.peersync == nil || libraryID == "" || !ok {
		return
	}
	n.peersync.NotifyPeers(ctx, libraryID, kind)
}

func (n *Node) notifyPeersForMedia(ctx context.Context, mediaID identity.MediaID, kind string) {
	ctx, cancel, ok := n.BackgroundWorkContext(ctx)
	defer cancel()
	if n.peersync == nil || mediaID == "" || !ok {
		return
	}
	files, err := n.store.ListMediaFiles(ctx, mediaID)
	if err != nil {
		return
	}
	seen := map[identity.LibraryID]bool{}
	for _, f := range files {
		if f.LibraryID == "" || seen[f.LibraryID] {
			continue
		}
		seen[f.LibraryID] = true
		n.peersync.NotifyPeers(ctx, f.LibraryID, kind)
	}
}

func (n *Node) syncUserdataForPeer(ctx context.Context, peerID identity.NodeID) error {
	peerRec, err := n.store.GetPairedPeer(ctx, peerID)
	if err != nil || len(peer.PeerCandidates(peerRec)) == 0 {
		return err
	}
	sctx, cancel := context.WithTimeout(n.peerRequestContext(ctx, peerRec), 15*time.Second)
	defer cancel()
	applied, pullErr := backup.SyncUserdataFromPeer(sctx, n.store, n.PeerIdentity(), peerRec)
	_, pushErr := backup.PushUserdataToPeer(sctx, n.store, n.PeerIdentity(), peerRec)
	if applied > 0 {
		n.notify()
	}
	if pullErr != nil {
		return pullErr
	}
	return pushErr
}

func (n *Node) onPeerSyncNotify(libraryID identity.LibraryID, _ string) {
	bg, _ := n.workGeneration()
	if bg == nil {
		return
	}
	n.syncWakeMu.Lock()
	if n.syncWakeClosed || n.bgCtx == nil || n.bgCtx.Err() != nil {
		n.syncWakeMu.Unlock()
		return
	}
	if n.syncWakePending == nil {
		n.syncWakePending = map[identity.LibraryID]bool{}
	}
	if n.syncWakePending[libraryID] {
		n.syncWakeMu.Unlock()
		return
	}
	n.syncWakePending[libraryID] = true
	n.syncWakeWg.Add(1)
	n.syncWakeMu.Unlock()

	go func() {
		defer n.syncWakeWg.Done()
		defer func() {
			n.syncWakeMu.Lock()
			delete(n.syncWakePending, libraryID)
			n.syncWakeMu.Unlock()
		}()
		if libraryID != "" {
			if _, err := n.store.GetLibrary(bg, libraryID); err == nil {
				_ = n.syncPeerLibraryNow(bg, libraryID, "")
				return
			}
		}
		_ = n.runPeerSyncCycle(bg)
	}()
}

func (n *Node) onPeerSyncWarning(guard storage.SyncLibraryGuard) {
	detail := strings.TrimSpace(guard.Reason)
	if guard.DetailCode != "" {
		detail += " (" + guard.DetailCode + ")"
	}
	if guard.ExpectedFiles > 0 || guard.ObservedMissing > 0 {
		detail += fmt.Sprintf(" · %d/%d", guard.ObservedMissing, guard.ExpectedFiles)
	}
	title := "Sync paused"
	if strings.TrimSpace(guard.LibraryName) != "" {
		title = "Sync paused · " + strings.TrimSpace(guard.LibraryName)
	}
	_, _ = n.store.CreateTask(context.Background(), storage.TaskRecord{
		Kind:      "sync",
		Title:     storage.RedactLog(title),
		Detail:    storage.RedactLog(detail),
		Status:    "needs_attention",
		LibraryID: string(guard.LibraryID),
	})
	n.emitTaskNotification("sync_warning", title, "needs_attention", guard.ObservedMissing)
	n.notify()
}

func (n *Node) onPeerSyncFileMutated(_ identity.LibraryID, absPath string, removed bool) {
	n.mu.RLock()
	w := n.watcher
	n.mu.RUnlock()
	if w == nil || strings.TrimSpace(absPath) == "" {
		return
	}
	if removed {
		w.Forget(absPath)
	} else {
		w.RecordKnown(absPath)
	}
}

func (n *Node) countSyncWarnings(ctx context.Context) int {
	pausedLibs := map[identity.LibraryID]bool{}
	count := 0
	if guards, err := n.store.ListSyncLibraryGuards(ctx, true); err == nil {
		for _, g := range guards {
			if g.Paused {
				pausedLibs[g.LibraryID] = true
				count++
			}
		}
	}
	if states, err := n.store.ListSyncPeerLibraryStates(ctx); err == nil {
		for _, st := range states {
			if st.State == storage.SyncStatePausedWarning && !pausedLibs[st.LibraryID] {
				count++
			}
		}
	}
	return count
}

func hashRootPath(root string) string {
	sum := sha256.Sum256([]byte(filepath.Clean(root)))
	return hex.EncodeToString(sum[:16])
}
