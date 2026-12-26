package peersync

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/config"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/safefs"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// Options configures a symmetric peer sync Engine.
// Notes: Only Store and LocalID are required; all callbacks default to safe
// no-ops or standard storage/peer helpers so unit tests stay self-contained.
type Options struct {
	Store            *storage.Store
	LocalID          peer.Identity
	Config           func() config.NodeConfig
	Clock            func() time.Time
	IsPlaybackActive func() bool
	CoverAssetPath   func(name string) (string, error)
	SyncUserdata     func(ctx context.Context, peerID identity.NodeID) error
	OnNotify         func(libraryID identity.LibraryID, kind string)
	OnWarning        func(guard storage.SyncLibraryGuard)
	OnFileMutated    func(libraryID identity.LibraryID, absPath string, removed bool)
	OnStateChanged   func()
	OnProgress       func([]TransferProgress)
	// BeginTransfer returns the task context, its completion callback and admission.
	// The engine calls completion once even on refusal, outside engine locks.
	BeginTransfer       func(context.Context, string) (context.Context, context.CancelFunc, bool)
	OnPeerRevokedRemote func(peerID identity.NodeID)
	ChunkSize           int64
	ClientFactory       func(localID peer.Identity, remote storage.PairedPeer) *peer.SyncClient
	TargetOS            string
}

type syncPairKey struct {
	peerID identity.NodeID
	libID  identity.LibraryID
}

type activePair struct {
	cancel context.CancelFunc
	done   chan struct{}
}

// Engine coordinates symmetric, pull-based library synchronization, safety
// guards (#21), initial sync planning (#22), and alternate-encode matching (#23)
// for a single Media Core node.
type Engine struct {
	store     *storage.Store
	localID   peer.Identity
	localNode identity.NodeID
	opts      Options

	mu     sync.Mutex
	active map[syncPairKey]activePair

	progressMu       sync.Mutex
	transfers        map[transferKey]*liveTransfer
	lastProgressEmit time.Time
	sendExpireTimer  *time.Timer
	closed           bool
}

// NewEngine constructs a peer sync Engine backed by opts.Store and opts.LocalID.
func NewEngine(opts Options) *Engine {
	return &Engine{
		store:     opts.Store,
		localID:   opts.LocalID,
		localNode: opts.LocalID.NodeID,
		opts:      opts,
		active:    map[syncPairKey]activePair{},
		transfers: map[transferKey]*liveTransfer{},
	}
}

// Store returns the underlying storage.Store.
func (e *Engine) Store() *storage.Store { return e.store }

// beginTransfer admits one network operation independently of progress snapshots.
func (e *Engine) beginTransfer(ctx context.Context, reason string) (context.Context, context.CancelFunc, error) {
	if ctx.Err() != nil || e.opts.BeginTransfer == nil {
		return ctx, func() {}, ctx.Err()
	}
	task, finish, ok := e.opts.BeginTransfer(ctx, reason)
	if err := task.Err(); err != nil || !ok {
		finish()
		if err == nil {
			err = context.Canceled
		}
		return ctx, func() {}, err
	}
	return task, finish, nil
}

func (e *Engine) now() time.Time {
	if e.opts.Clock != nil {
		return e.opts.Clock().UTC()
	}
	return time.Now().UTC()
}

func (e *Engine) config() config.NodeConfig {
	if e.opts.Config != nil {
		return e.opts.Config()
	}
	return config.NodeConfig{}
}

func (e *Engine) effectiveRecoveryDays() int {
	return e.config().EffectiveSyncDeleteRecoveryDays()
}

func (e *Engine) shouldPauseForPlayback() bool {
	if !e.config().EffectiveSyncPauseWhilePlaying() {
		return false
	}
	if e.opts.IsPlaybackActive == nil {
		return false
	}
	return e.opts.IsPlaybackActive()
}

func (e *Engine) chunkSize() int64 {
	if e.opts.ChunkSize > 0 {
		return e.opts.ChunkSize
	}
	return SyncChunkSize
}

func (e *Engine) targetOS() string {
	if strings.TrimSpace(e.opts.TargetOS) != "" {
		return strings.TrimSpace(e.opts.TargetOS)
	}
	return runtime.GOOS
}

func (e *Engine) clientFor(remote storage.PairedPeer) *peer.SyncClient {
	if e.opts.ClientFactory != nil {
		return e.opts.ClientFactory(e.localID, remote)
	}
	cli := peer.NewSyncClient(e.localID, remote)
	if e.store != nil && remote.NodeID != "" {
		nodeID := remote.NodeID
		cli.SetOnAddressWorked(func(addr string) {
			_ = e.store.TouchPeerSeen(context.Background(), nodeID, addr)
		})
	}
	return cli
}

func (e *Engine) emitFileMutated(libID identity.LibraryID, absPath string, removed bool) {
	if e.opts.OnFileMutated != nil {
		e.opts.OnFileMutated(libID, absPath, removed)
	}
}

func (e *Engine) emitStateChanged() {
	if e.opts.OnStateChanged != nil {
		e.opts.OnStateChanged()
	}
}

func (e *Engine) emitWarning(g storage.SyncLibraryGuard) {
	if e.opts.OnWarning != nil {
		e.opts.OnWarning(g)
	}
}

// notifyRemotePeerRevoked treats an ID-only file RPC result as a hint. Check
// the current pin independently before dispatching any destructive callback.
func (e *Engine) notifyRemotePeerRevoked(ctx context.Context, peerID identity.NodeID) {
	if peerID == "" {
		return
	}
	rec, session, err := e.store.BeginPeerSession(ctx, peerID)
	if err != nil {
		return
	}
	defer session.Close()
	// The original RPC carried no generation, so it cannot count as either
	// observation. Require two fresh misses in this session, as ProbePeer does.
	for range 2 {
		if peer.ConfirmPeerRevocation(ctx, e.localID, rec) != nil {
			return
		}
	}
	_ = session.Apply(ctx, func() error {
		if e.opts.OnPeerRevokedRemote != nil {
			e.opts.OnPeerRevokedRemote(peerID)
			return nil
		}
		if err := e.store.RemovePairedPeer(ctx, peerID); err != nil {
			return err
		}
		e.OnPeerRevoked(ctx, peerID)
		return nil
	})
}

// Startup recovers any interrupted sync_move_journal entries and purges expired
// sync_recovery records on healthy roots.
// Notes: Strictly NEVER auto-resumes any paused_warning guard or peer state.
func (e *Engine) Startup(ctx context.Context) error {
	if _, err := e.RecoverMoveJournal(ctx); err != nil {
		return err
	}
	_, _, err := e.PurgeExpiredRecoveries(ctx)
	return err
}

func modeRank(mode string) int {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case storage.SyncModeSync:
		return 2
	case storage.SyncModeStream:
		return 1
	default:
		return 0
	}
}

// EffectiveSyncMode returns min(localMode, remoteMode) under the mutual-consent
// ordering off < stream < sync.
func EffectiveSyncMode(localMode, remoteMode string) string {
	if modeRank(localMode) <= modeRank(remoteMode) {
		switch modeRank(localMode) {
		case 2:
			return storage.SyncModeSync
		case 1:
			return storage.SyncModeStream
		default:
			return storage.SyncModeOff
		}
	}
	switch modeRank(remoteMode) {
	case 2:
		return storage.SyncModeSync
	case 1:
		return storage.SyncModeStream
	default:
		return storage.SyncModeOff
	}
}

// SetPeerLibraryMode configures the per-(library, peer) sync mode
// ("stream" or "sync"; "on" is mapped to "stream"). Paired peers always retain
// streaming access — to revoke all access, remove the peer instead.
// Mobile peers requesting "sync" are rejected with ErrMobileSyncUnsupported.
// Downgrading from "sync" to "stream" cancels in-flight transfers, clears
// sync bindings/warnings, and cleans .media-staging/ without ever deleting
// already-synced video files.
func (e *Engine) SetPeerLibraryMode(ctx context.Context, libraryID identity.LibraryID, peerID identity.NodeID, mode string, remoteLibraryID identity.LibraryID, _ bool) (storage.PeerLibraryPermission, error) {
	peerRec, err := e.store.GetPairedPeer(ctx, peerID)
	if err != nil {
		return storage.PeerLibraryPermission{}, err
	}
	normMode := strings.ToLower(strings.TrimSpace(mode))
	if normMode == "on" {
		normMode = storage.SyncModeStream
	}
	if normMode != storage.SyncModeStream && normMode != storage.SyncModeSync {
		return storage.PeerLibraryPermission{}, fmt.Errorf("%w: %q", ErrInvalidMode, mode)
	}
	if peerRec.DeviceKind == storage.DeviceKindMobile && normMode == storage.SyncModeSync {
		return storage.PeerLibraryPermission{}, ErrMobileSyncUnsupported
	}

	prevPerm, _ := e.store.GetPeerLibraryPermission(ctx, peerID, libraryID)
	prevRemoteLibID := prevPerm.RemoteLibraryID
	prevSyncGroupID := prevPerm.SyncGroupID
	if prevSyncGroupID == "" {
		if lib, lerr := e.store.GetLibrary(ctx, libraryID); lerr == nil {
			prevSyncGroupID = lib.SyncGroupID
		}
	}
	var syncGroupID string
	if normMode == storage.SyncModeSync {
		if lib, lerr := e.store.GetLibrary(ctx, libraryID); lerr == nil && lib.SyncGroupID != "" {
			syncGroupID = lib.SyncGroupID
		} else if prevPerm.SyncGroupID != "" {
			syncGroupID = prevPerm.SyncGroupID
		}
		if remoteLibraryID == "" {
			remoteLibraryID = prevPerm.RemoteLibraryID
		}
	}

	if normMode == storage.SyncModeSync && prevPerm.SyncMode != storage.SyncModeSync {
		// Initialize awaiting_peer before exposing sync_mode='sync' so a concurrent
		// notify-triggered sync cycle cannot complete and then get its progress or
		// initial_dedup_done overwritten by a stale upsert below.
		st, _, _ := e.store.GetSyncPeerLibraryState(ctx, peerID, libraryID)
		st.RemoteLibraryID = remoteLibraryID
		st.LastError = ""
		if st.State != storage.SyncStatePausedWarning {
			st.State = storage.SyncStateAwaitingPeer
		}
		_ = e.store.UpsertSyncPeerLibraryState(ctx, st)
	}

	perm, err := e.store.SetPeerLibrarySyncMode(ctx, peerID, libraryID, normMode, remoteLibraryID, syncGroupID, true)
	if err != nil {
		return storage.PeerLibraryPermission{}, err
	}

	if prevPerm.SyncMode == storage.SyncModeSync && normMode != storage.SyncModeSync {
		e.CancelPeerLibrary(peerID, libraryID)
		e.cleanLibraryStaging(ctx, libraryID)
		if ops, oerr := e.store.ListSyncDeferredOps(ctx, libraryID); oerr == nil {
			for _, op := range ops {
				if op.PeerNodeID == peerID {
					_ = e.store.DeleteSyncDeferredOp(ctx, libraryID, op.SyncFileID, op.OpKind)
				}
			}
		}
	}

	st, _, _ := e.store.GetSyncPeerLibraryState(ctx, peerID, libraryID)
	switch normMode {
	case storage.SyncModeStream:
		st.State = storage.SyncStateStreamOnly
		st.RemoteLibraryID = ""
		st.LastError = ""
		st.ConflictCount = 0
		st.PendingFiles = 0
		st.PendingBytes = 0
		st.InitialDedupDone = false
		st.LastFileSeq = 0
		st.LastMetaSeq = 0
		st.PauseReason = ""
		st.PauseOriginNodeID = ""
		st.InitialPlanID = ""
		st.InitialPlanHash = ""
		st.InitialPlanJSON = ""
		_ = e.store.UpsertSyncPeerLibraryState(ctx, st)
		_ = e.store.ResolvePendingSyncRequestsForPair(ctx, peerID, libraryID, prevRemoteLibID, storage.SyncRequestStatusCancelled)
		_ = e.store.ResolveSyncTasksForLibrary(ctx, libraryID, "")
		if prevPerm.SyncMode == storage.SyncModeSync {
			// Push bilateral unlink so the peer downgrades to Stream symmetrically
			// instead of getting stranded in half-open Sync (awaiting_peer).
			e.pushGuardToBindings(ctx, []storage.SyncPeerBinding{{
				NodeID:          peerID,
				RemoteLibraryID: prevRemoteLibID,
				SyncGroupID:     prevSyncGroupID,
			}}, GuardPayload{
				State:        storage.SyncStateStreamOnly,
				LibraryID:    libraryID,
				SyncGroupID:  prevSyncGroupID,
				Paused:       false,
				Action:       GuardActionUnlinked,
				OriginNodeID: e.localNode,
			})
		}
	case storage.SyncModeSync:
		if prevPerm.SyncMode == storage.SyncModeSync && (st.RemoteLibraryID != remoteLibraryID || st.State == storage.SyncStateOff || st.State == storage.SyncStateStreamOnly || st.State == storage.SyncStateError) {
			st.RemoteLibraryID = remoteLibraryID
			st.LastError = ""
			if st.State == storage.SyncStateOff || st.State == storage.SyncStateStreamOnly || st.State == storage.SyncStateError {
				st.State = storage.SyncStateAwaitingPeer
			}
			_ = e.store.UpsertSyncPeerLibraryState(ctx, st)
		}
		if remoteLibraryID != "" {
			_ = e.store.ResolvePendingSyncRequestsForPair(ctx, peerID, libraryID, remoteLibraryID, storage.SyncRequestStatusAccepted)
		}
	}

	e.notifySinglePeer(ctx, peerRec, libraryID, "mode")
	e.emitStateChanged()
	return perm, nil
}

// OnPeerRevoked cancels all in-flight syncs for peerID, cleans deferred ops,
// and purges peer-<nodeID>-* cached covers without touching local synced videos.
func (e *Engine) OnPeerRevoked(ctx context.Context, peerID identity.NodeID) {
	e.CancelPeer(peerID)
	_ = e.store.DeleteSyncDeferredOpsForPeer(ctx, peerID)
	e.removePeerCachedCovers(peerID)
	e.emitStateChanged()
}

func (e *Engine) removePeerCachedCovers(peerID identity.NodeID) {
	prefix := "peer-" + string(peerID) + "-"
	entries, err := os.ReadDir(e.store.AssetsDir())
	if err != nil {
		return
	}
	for _, ent := range entries {
		if !ent.IsDir() && strings.HasPrefix(ent.Name(), prefix) {
			_ = os.Remove(filepath.Join(e.store.AssetsDir(), ent.Name()))
		}
	}
}

// SetEncodeDiffPolicy updates the Tier 3 alternate-encode policy for
// (libraryID, peerID) and clears prior encode_diff_keep_local skips so the next
// sync cycle re-evaluates pairs under the new policy.
func (e *Engine) SetEncodeDiffPolicy(ctx context.Context, libraryID identity.LibraryID, peerID identity.NodeID, policy string) error {
	policy = strings.ToLower(strings.TrimSpace(policy))
	if err := ValidateEncodeDiffPolicy(policy); err != nil {
		return err
	}
	st, _, err := e.store.GetSyncPeerLibraryState(ctx, peerID, libraryID)
	if err != nil {
		return err
	}
	if err := e.store.DeleteSyncDeferredOpsByReason(ctx, libraryID, DeferredReasonEncodeDiffKeepLocal); err != nil {
		return err
	}
	st.EncodeDiffPolicy = policy
	st.LastFileSeq = 0 // allow re-evaluating skipped remote alternate encodes
	if err := e.store.UpsertSyncPeerLibraryState(ctx, st); err != nil {
		return err
	}
	e.emitStateChanged()
	return nil
}

// beginPair acquires exclusive execution for (peerID, libraryID), waiting for
// any in-flight pass on the same pair to finish (or ctx cancellation) while
// allowing unrelated (peer, library) pairs to run concurrently.
func (e *Engine) beginPair(ctx context.Context, peerID identity.NodeID, libID identity.LibraryID) (context.Context, func(), error) {
	key := syncPairKey{peerID: peerID, libID: libID}
	for {
		e.mu.Lock()
		if cur, busy := e.active[key]; busy {
			done := cur.done
			e.mu.Unlock()
			select {
			case <-done:
				continue
			case <-ctx.Done():
				return nil, nil, ctx.Err()
			}
		}
		if err := ctx.Err(); err != nil {
			e.mu.Unlock()
			return nil, nil, err
		}
		cctx, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		e.active[key] = activePair{cancel: cancel, done: done}
		e.mu.Unlock()
		return cctx, func() {
			cancel()
			e.mu.Lock()
			delete(e.active, key)
			close(done)
			e.mu.Unlock()
		}, nil
	}
}

// CancelPeerLibrary cancels any in-flight sync pass for (peerID, libraryID).
func (e *Engine) CancelPeerLibrary(peerID identity.NodeID, libraryID identity.LibraryID) {
	key := syncPairKey{peerID: peerID, libID: libraryID}
	e.mu.Lock()
	cur, ok := e.active[key]
	e.mu.Unlock()
	if ok && cur.cancel != nil {
		cur.cancel()
	}
}

// CancelLibrary cancels all in-flight sync passes involving libraryID.
func (e *Engine) CancelLibrary(libraryID identity.LibraryID) {
	e.mu.Lock()
	var cancels []context.CancelFunc
	for k, cur := range e.active {
		if k.libID == libraryID && cur.cancel != nil {
			cancels = append(cancels, cur.cancel)
		}
	}
	e.mu.Unlock()
	for _, c := range cancels {
		c()
	}
}

// CancelPeer cancels all in-flight sync passes involving peerID.
func (e *Engine) CancelPeer(peerID identity.NodeID) {
	e.mu.Lock()
	var cancels []context.CancelFunc
	for k, cur := range e.active {
		if k.peerID == peerID && cur.cancel != nil {
			cancels = append(cancels, cur.cancel)
		}
	}
	e.mu.Unlock()
	for _, c := range cancels {
		c()
	}
}

func (e *Engine) checkLocalGuardNotPaused(ctx context.Context, libraryID identity.LibraryID) error {
	if g, found, err := e.store.GetSyncLibraryGuard(ctx, libraryID); err == nil && found && g.Paused {
		return &GuardLockedError{Guard: guardPayloadFromRecord(g, GuardActionPaused)}
	}
	return nil
}

// TripLibraryGuard pauses inbound and outbound sync for libraryID across all
// peers (HTTP 423 Locked), persists sync_library_guards and paused_warning peer
// states, emits OnWarning, and sends best-effort POST /peer/v1/sync/guard pushes.
func (e *Engine) TripLibraryGuard(ctx context.Context, libraryID identity.LibraryID, reason, detailCode, detail, affectedRootHash string, expectedFiles, observedMissing int) (storage.SyncLibraryGuard, error) {
	e.CancelLibrary(libraryID)

	prev, _, err := e.store.GetSyncLibraryGuard(ctx, libraryID)
	if err != nil {
		return storage.SyncLibraryGuard{}, err
	}
	lib, libErr := e.store.GetLibrary(ctx, libraryID)
	bindings, _ := e.store.SnapshotLibraryPeerBindings(ctx, libraryID)
	if len(bindings) == 0 && len(prev.PeerBindings) > 0 {
		bindings = prev.PeerBindings
	}

	guard := storage.SyncLibraryGuard{
		LibraryID:        libraryID,
		SyncGroupID:      firstNonEmpty(lib.SyncGroupID, prev.SyncGroupID),
		LibraryName:      firstNonEmpty(lib.Name, prev.LibraryName),
		Paused:           true,
		Reason:           reason,
		DetailCode:       detailCode,
		OriginNodeID:     e.localNode,
		Detail:           storage.RedactLog(detail),
		AffectedRootHash: affectedRootHash,
		ExpectedFiles:    expectedFiles,
		ObservedMissing:  observedMissing,
		TrippedAt:        e.now(),
		GuardRev:         prev.GuardRev + 1,
		PeerBindings:     bindings,
	}
	if libErr != nil && guard.LibraryName == "" {
		guard.LibraryName = string(libraryID)
	}
	if err := e.store.UpsertSyncLibraryGuard(ctx, guard); err != nil {
		return storage.SyncLibraryGuard{}, err
	}

	for _, b := range bindings {
		st, _, _ := e.store.GetSyncPeerLibraryState(ctx, b.NodeID, libraryID)
		st.RemoteLibraryID = firstLibraryID(st.RemoteLibraryID, b.RemoteLibraryID)
		st.State = storage.SyncStatePausedWarning
		st.PauseReason = reason
		st.PauseOriginNodeID = e.localNode
		st.PauseGuardRev = guard.GuardRev
		_ = e.store.UpsertSyncPeerLibraryState(ctx, st)
	}
	if states, serr := e.store.ListSyncPeerLibraryStatesByLibrary(ctx, libraryID); serr == nil {
		for _, st := range states {
			if st.State == storage.SyncStateOff || st.State == storage.SyncStateStreamOnly {
				continue
			}
			if st.State != storage.SyncStatePausedWarning || st.PauseGuardRev < guard.GuardRev {
				st.State = storage.SyncStatePausedWarning
				st.PauseReason = reason
				st.PauseOriginNodeID = e.localNode
				st.PauseGuardRev = guard.GuardRev
				_ = e.store.UpsertSyncPeerLibraryState(ctx, st)
			}
		}
	}

	e.emitWarning(guard)
	e.pushGuardToBindings(ctx, bindings, guardPayloadFromRecord(guard, GuardActionPaused))
	e.emitStateChanged()
	return guard, nil
}

// DeleteLibraryWithGuard cancels active syncs for libraryID, delegates atomic
// guard snapshotting + deletion to storage.Store.DeleteLibraryWithGuard (zero
// tombstones emitted, zero video files touched on disk), and pushes the
// library_removed guard to online sync peers.
func (e *Engine) DeleteLibraryWithGuard(ctx context.Context, libraryID identity.LibraryID, detail string) (*storage.SyncLibraryGuard, error) {
	e.CancelLibrary(libraryID)
	guard, err := e.store.DeleteLibraryWithGuard(ctx, libraryID, storage.GuardReasonLibraryRemoved, detail)
	if err != nil {
		return guard, err
	}
	if guard != nil {
		e.emitWarning(*guard)
		e.pushGuardToBindings(ctx, guard.PeerBindings, guardPayloadFromRecord(*guard, GuardActionPaused))
	}
	e.emitStateChanged()
	return guard, nil
}

// ResumeOptions configures manual resume of a paused library sync guard (#21).
type ResumeOptions struct {
	NewRootPath      string `json:"newRootPath,omitempty"`
	AcceptEmptyRoot  bool   `json:"acceptEmptyRoot,omitempty"`
	AcceptMassDelete bool   `json:"acceptMassDelete,omitempty"`
}

// ResumeLibrarySync re-validates root health (and mass-delete confirmation when
// applicable) before clearing a paused library guard. Returns
// ErrRootStillUnhealthy or ErrMassDeleteUnconfirmed (mapped to HTTP 409) if the
// underlying condition persists.
func (e *Engine) ResumeLibrarySync(ctx context.Context, libraryID identity.LibraryID, opts ResumeOptions) error {
	guard, found, err := e.store.GetSyncLibraryGuard(ctx, libraryID)
	if err != nil {
		return err
	}
	if !found || !guard.Paused {
		return nil
	}
	if guard.Reason == storage.GuardReasonLibraryRemoved {
		return ErrGuardRequiresResolve
	}
	if strings.TrimSpace(opts.NewRootPath) != "" {
		cleanNew := filepath.Clean(strings.TrimSpace(opts.NewRootPath))
		if h := safefs.CheckRootHealth(cleanNew, "", 0); !h.Healthy {
			return fmt.Errorf("%w: %s", ErrRootStillUnhealthy, h.Reason)
		}
		if _, err := e.store.AddLibraryRoot(ctx, libraryID, cleanNew); err != nil {
			return err
		}
		if tok, present, merr := safefs.EnsureRootMarker(cleanNew); merr == nil {
			_ = e.store.UpdateLibraryRootMarker(ctx, libraryID, cleanNew, tok, present, e.now())
		}
	}

	roots, err := e.store.ListLibraryRoots(ctx, libraryID)
	if err != nil {
		return err
	}
	if len(roots) == 0 {
		return fmt.Errorf("%w: %s", ErrRootStillUnhealthy, safefs.DetailNoRoots)
	}
	files, _ := e.store.ListLibrarySyncFiles(ctx, libraryID)
	priorByRoot := map[string]int{}
	for _, f := range files {
		if f.Available {
			priorByRoot[filepath.Clean(f.RootPath)]++
		}
	}
	for _, rt := range roots {
		h := safefs.CheckRootHealth(rt.RootPath, rt.RootToken, priorByRoot[filepath.Clean(rt.RootPath)])
		if !h.Healthy {
			if h.Reason == safefs.ReasonRootEmptyMount && opts.AcceptEmptyRoot {
				if tok, present, merr := safefs.EnsureRootMarker(rt.RootPath); merr == nil {
					_ = e.store.UpdateLibraryRootMarker(ctx, libraryID, rt.RootPath, tok, present, e.now())
				}
				continue
			}
			return fmt.Errorf("%w: %s", ErrRootStillUnhealthy, h.Reason)
		}
		if rt.RootToken == "" {
			if tok, present, merr := safefs.EnsureRootMarker(rt.RootPath); merr == nil && present {
				_ = e.store.UpdateLibraryRootMarker(ctx, libraryID, rt.RootPath, tok, present, e.now())
			}
		}
	}

	if guard.Reason == storage.GuardReasonMassDeleteGuard && !opts.AcceptMassDelete {
		prior := 0
		missing := 0
		for _, f := range files {
			if !f.Available {
				continue
			}
			prior++
			if abs, perr := safefs.PathWithinRoot(f.RootPath, filepath.Join(f.RootPath, filepath.FromSlash(f.RelPath))); perr != nil {
				missing++
			} else if _, serr := os.Stat(abs); serr != nil {
				missing++
			}
		}
		if safefs.ShouldTripMassDeleteGuard(prior, missing) {
			return ErrMassDeleteUnconfirmed
		}
	}

	guard.Paused = false
	guard.ResumedAt = e.now()
	guard.GuardRev++
	if err := e.store.UpsertSyncLibraryGuard(ctx, guard); err != nil {
		return err
	}

	if states, serr := e.store.ListSyncPeerLibraryStatesByLibrary(ctx, libraryID); serr == nil {
		for _, st := range states {
			if st.State == storage.SyncStatePausedWarning && (st.PauseOriginNodeID == e.localNode || st.PauseOriginNodeID == "") {
				st.PauseReason = ""
				st.PauseOriginNodeID = ""
				st.PauseGuardRev = guard.GuardRev
				if st.InitialDedupDone {
					st.State = storage.SyncStateIdle
				} else {
					st.State = storage.SyncStateAwaitingInitialPlan
				}
				_ = e.store.UpsertSyncPeerLibraryState(ctx, st)
			}
		}
	}

	bindings, _ := e.store.SnapshotLibraryPeerBindings(ctx, libraryID)
	e.pushGuardToBindings(ctx, bindings, guardPayloadFromRecord(guard, GuardActionResumed))
	e.emitStateChanged()
	return nil
}

// ResolveRemovedOptions configures handling of a library_removed guard (#21).
type ResolveRemovedOptions struct {
	Action      string `json:"action"` // "unlink" or "rebind"
	RootPath    string `json:"rootPath,omitempty"`
	Name        string `json:"name,omitempty"`
	InitialMode string `json:"initialMode,omitempty"`
}

// ResolveRemovedLibrary resolves a persisted library_removed guard by either
// unlinking all snapshotted peers (action="unlink", leaving all peer files
// intact) or recreating the library at RootPath with initial_dedup_done=0
// (action="rebind").
func (e *Engine) ResolveRemovedLibrary(ctx context.Context, libraryID identity.LibraryID, opts ResolveRemovedOptions) error {
	guard, found, err := e.store.GetSyncLibraryGuard(ctx, libraryID)
	if err != nil {
		return err
	}
	if !found {
		return sql.ErrNoRows
	}
	switch strings.ToLower(strings.TrimSpace(opts.Action)) {
	case "unlink":
		payload := guardPayloadFromRecord(guard, GuardActionUnlinked)
		payload.Paused = false
		payload.GuardRev = guard.GuardRev + 1
		e.pushGuardToBindings(ctx, guard.PeerBindings, payload)
		if err := e.store.DeleteSyncLibraryGuard(ctx, libraryID); err != nil {
			return err
		}
		e.emitStateChanged()
		return nil

	case "rebind":
		rootPath := filepath.Clean(strings.TrimSpace(opts.RootPath))
		if rootPath == "" || rootPath == "." {
			return fmt.Errorf("%w: empty rootPath", ErrRootStillUnhealthy)
		}
		if h := safefs.CheckRootHealth(rootPath, "", 0); !h.Healthy {
			return fmt.Errorf("%w: %s", ErrRootStillUnhealthy, h.Reason)
		}
		name := firstNonEmpty(opts.Name, guard.LibraryName, "Library")
		if _, err := e.store.CreateLibrary(ctx, storage.Library{
			LibraryID:   libraryID,
			Name:        name,
			SyncGroupID: guard.SyncGroupID,
			Roots:       []string{rootPath},
		}); err != nil {
			return err
		}
		if tok, present, merr := safefs.EnsureRootMarker(rootPath); merr == nil {
			_ = e.store.UpdateLibraryRootMarker(ctx, libraryID, rootPath, tok, present, e.now())
		}
		initMode := storage.InitialSyncModeMerge
		if strings.EqualFold(strings.TrimSpace(opts.InitialMode), storage.InitialSyncModeBaseline) {
			initMode = storage.InitialSyncModeBaseline
		}
		for _, b := range guard.PeerBindings {
			if _, perr := e.store.GetPairedPeer(ctx, b.NodeID); perr != nil {
				continue // peer was revoked while removed
			}
			if _, serr := e.store.SetPeerLibrarySyncMode(ctx, b.NodeID, libraryID, storage.SyncModeSync, b.RemoteLibraryID, firstNonEmpty(guard.SyncGroupID, b.SyncGroupID), false); serr != nil {
				continue
			}
			_ = e.store.UpsertSyncPeerLibraryState(ctx, storage.SyncPeerLibraryState{
				NodeID:           b.NodeID,
				LibraryID:        libraryID,
				RemoteLibraryID:  b.RemoteLibraryID,
				State:            storage.SyncStateAwaitingInitialPlan,
				InitialDedupDone: false,
				InitialMode:      initMode,
				EncodeDiffPolicy: storage.EncodeDiffRetainLocal,
			})
		}
		resumed := guardPayloadFromRecord(guard, GuardActionResumed)
		resumed.Paused = false
		resumed.GuardRev = guard.GuardRev + 1
		e.pushGuardToBindings(ctx, guard.PeerBindings, resumed)
		if err := e.store.DeleteSyncLibraryGuard(ctx, libraryID); err != nil {
			return err
		}
		e.emitStateChanged()
		return nil

	default:
		return fmt.Errorf("%w: %q", ErrInvalidResolveAction, opts.Action)
	}
}

// UnlinkPeerLibrary unilaterally unlinks peerID from libraryID (downgrading
// from symmetric sync back to default "stream" mode and clearing any
// paused_warning banner without deleting files).
func (e *Engine) UnlinkPeerLibrary(ctx context.Context, libraryID identity.LibraryID, peerID identity.NodeID) error {
	_, err := e.SetPeerLibraryMode(ctx, libraryID, peerID, storage.SyncModeStream, "", true)
	return err
}

// HandleGuardPush processes an inbound POST /peer/v1/sync/guard (or a guard
// embedded inside GET /peer/v1/sync/libraries) from caller. Only the
// (caller, matchedLocalLibrary) pair is affected; healthy B<->C syncs remain
// completely isolated.
func (e *Engine) HandleGuardPush(ctx context.Context, caller storage.PairedPeer, payload GuardPayload) error {
	localLibIDs := map[identity.LibraryID]bool{}
	if perms, err := e.store.ListPeerLibraryPermissions(ctx, caller.NodeID); err == nil {
		for _, p := range perms {
			if payload.LibraryID != "" && p.RemoteLibraryID == payload.LibraryID {
				localLibIDs[p.LibraryID] = true
			} else if payload.SyncGroupID != "" && p.SyncGroupID == payload.SyncGroupID {
				localLibIDs[p.LibraryID] = true
			}
		}
	}
	if payload.SyncGroupID != "" {
		if libs, err := e.store.ListLibraries(ctx); err == nil {
			for _, lib := range libs {
				if lib.SyncGroupID == payload.SyncGroupID {
					localLibIDs[lib.LibraryID] = true
				}
			}
		}
	}
	if states, err := e.store.ListSyncPeerLibraryStates(ctx); err == nil {
		for _, st := range states {
			if st.NodeID == caller.NodeID && payload.LibraryID != "" && st.RemoteLibraryID == payload.LibraryID {
				localLibIDs[st.LibraryID] = true
			}
		}
	}
	if len(localLibIDs) == 0 {
		return nil
	}

	action := strings.ToLower(strings.TrimSpace(payload.Action))
	if action == "" {
		if payload.Paused {
			action = GuardActionPaused
		} else {
			action = GuardActionResumed
		}
	}

	for localLibID := range localLibIDs {
		st, _, err := e.store.GetSyncPeerLibraryState(ctx, caller.NodeID, localLibID)
		if err != nil {
			return err
		}
		if payload.GuardRev > 0 && st.PauseOriginNodeID == caller.NodeID && payload.GuardRev < st.PauseGuardRev {
			continue // ignore stale out-of-order guard push
		}
		switch action {
		case GuardActionPaused:
			e.CancelPeerLibrary(caller.NodeID, localLibID)
			st.State = storage.SyncStatePausedWarning
			st.PauseReason = payload.Reason
			st.PauseOriginNodeID = caller.NodeID
			st.PauseGuardRev = payload.GuardRev
			if payload.LibraryID != "" {
				st.RemoteLibraryID = payload.LibraryID
			}
			if err := e.store.UpsertSyncPeerLibraryState(ctx, st); err != nil {
				return err
			}
			e.emitWarning(storage.SyncLibraryGuard{
				LibraryID:       localLibID,
				SyncGroupID:     payload.SyncGroupID,
				LibraryName:     payload.LibraryName,
				Paused:          true,
				Reason:          payload.Reason,
				DetailCode:      payload.DetailCode,
				OriginNodeID:    firstNode(payload.OriginNodeID, caller.NodeID),
				ExpectedFiles:   payload.ExpectedFiles,
				ObservedMissing: payload.ObservedMissing,
				GuardRev:        payload.GuardRev,
				TrippedAt:       e.now(),
			})

		case GuardActionResumed:
			if st.PauseOriginNodeID != "" && st.PauseOriginNodeID != caller.NodeID {
				continue // do not let peer A clear a guard owned by local node
			}
			if g, found, _ := e.store.GetSyncLibraryGuard(ctx, localLibID); found && g.Paused {
				continue // local guard still active
			}
			st.PauseReason = ""
			st.PauseOriginNodeID = ""
			st.PauseGuardRev = payload.GuardRev
			st.LastError = ""
			if payload.Reason == storage.GuardReasonLibraryRemoved {
				// Rebound remote library requires fresh initial dedup/plan.
				st.InitialDedupDone = false
			}
			if st.InitialDedupDone {
				st.State = storage.SyncStateIdle
			} else {
				st.State = storage.SyncStateAwaitingInitialPlan
			}
			if err := e.store.UpsertSyncPeerLibraryState(ctx, st); err != nil {
				return err
			}
			_ = e.store.ResolveSyncTasksForLibrary(ctx, localLibID, "")

		case GuardActionUnlinked:
			if err := e.applyLocalUnlink(ctx, caller.NodeID, localLibID, payload.GuardRev, true); err != nil {
				return err
			}
		}
	}
	e.emitStateChanged()
	return nil
}

// applyLocalUnlink cleanly downgrades (peerID, libraryID) to Stream mode on
// this node without pushing back to peerID (used when processing an inbound
// GuardActionUnlinked push or reconciling an offline peer unlink).
// Inputs: cancelActive cancels any in-flight sync pass for (peerID, libraryID)
// when called externally; pass false when already executing inside that pass.
func (e *Engine) applyLocalUnlink(ctx context.Context, peerID identity.NodeID, libraryID identity.LibraryID, guardRev int64, cancelActive bool) error {
	if cancelActive {
		e.CancelPeerLibrary(peerID, libraryID)
	}
	dbCtx := context.WithoutCancel(ctx)
	e.cleanLibraryStaging(dbCtx, libraryID)
	if ops, oerr := e.store.ListSyncDeferredOps(dbCtx, libraryID); oerr == nil {
		for _, op := range ops {
			if op.PeerNodeID == peerID {
				_ = e.store.DeleteSyncDeferredOp(dbCtx, libraryID, op.SyncFileID, op.OpKind)
			}
		}
	}
	prevPerm, _ := e.store.GetPeerLibraryPermission(dbCtx, peerID, libraryID)
	if _, err := e.store.SetPeerLibrarySyncMode(dbCtx, peerID, libraryID, storage.SyncModeStream, "", "", true); err != nil {
		return err
	}
	st, _, _ := e.store.GetSyncPeerLibraryState(dbCtx, peerID, libraryID)
	st.State = storage.SyncStateStreamOnly
	st.RemoteLibraryID = ""
	st.LastError = ""
	st.ConflictCount = 0
	st.PendingFiles = 0
	st.PendingBytes = 0
	st.InitialDedupDone = false
	st.LastFileSeq = 0
	st.LastMetaSeq = 0
	st.PauseReason = ""
	st.PauseOriginNodeID = ""
	st.InitialPlanID = ""
	st.InitialPlanHash = ""
	st.InitialPlanJSON = ""
	if guardRev > 0 {
		st.PauseGuardRev = guardRev
	}
	if err := e.store.UpsertSyncPeerLibraryState(dbCtx, st); err != nil {
		return err
	}
	_ = e.store.ResolvePendingSyncRequestsForPair(dbCtx, peerID, libraryID, prevPerm.RemoteLibraryID, storage.SyncRequestStatusCancelled)
	_ = e.store.ResolveSyncTasksForLibrary(dbCtx, libraryID, "")
	return nil
}

// reconcileRemotePausedState queries a remote peer's GET /peer/v1/sync/libraries
// ONLY for a remote-originated paused_warning mirror (st.PauseOriginNodeID ==
// peerID, never a local guard) so peers that were offline when the remote user
// clicked Resume or Unlink clear their stale warning automatically on reconnect.
// Returns: (canProceedSync, wasUnlinked).
func (e *Engine) reconcileRemotePausedState(ctx context.Context, lib storage.Library, perm storage.PeerLibraryPermission, st storage.SyncPeerLibraryState) (bool, bool) {
	if st.State != storage.SyncStatePausedWarning {
		return true, false
	}
	// Never auto-resume a local guard; only reconcile remote-originated mirrors.
	if st.PauseOriginNodeID == "" || st.PauseOriginNodeID == e.localNode || st.PauseOriginNodeID != perm.NodeID {
		return false, false
	}
	peerRec, err := e.store.GetPairedPeer(ctx, perm.NodeID)
	if err != nil || len(peerRec.EffectiveAddresses()) == 0 {
		return false, false
	}
	ctx, end, err := e.beginTransfer(ctx, "sync-guard")
	if err != nil {
		return false, false
	}
	defer end()
	cli := e.clientFor(peerRec)
	defer cli.CloseIdleConnections()
	var offers SyncLibrariesResponse
	if err := cli.GetSyncLibraries(ctx, &offers); err != nil {
		if errors.Is(wrapPeerHTTPError(err), peer.ErrPeerRevoked) {
			e.notifyRemotePeerRevoked(ctx, perm.NodeID)
			return false, true
		}
		return false, false
	}
	syncGroupID := firstNonEmpty(lib.SyncGroupID, perm.SyncGroupID)
	offer, found := matchRemoteOffer(offers.Libraries, firstLibraryID(perm.RemoteLibraryID, st.RemoteLibraryID), syncGroupID, lib.LibraryID)
	if found && offer.Guard != nil && offer.Guard.Paused {
		return false, false // remote library is still paused
	}
	if !found || offer.SyncMode != storage.SyncModeSync {
		// Remote peer unlinked or deleted+unlinked the library while we were offline.
		_ = e.applyLocalUnlink(ctx, perm.NodeID, lib.LibraryID, 0, false)
		e.emitStateChanged()
		return false, true
	}
	// Remote guard was manually resumed on the origin node while we were offline.
	_ = e.HandleGuardPush(ctx, peerRec, GuardPayload{
		LibraryID:    offer.LibraryID,
		SyncGroupID:  firstNonEmpty(offer.SyncGroupID, syncGroupID),
		Paused:       false,
		Action:       GuardActionResumed,
		Reason:       st.PauseReason,
		OriginNodeID: peerRec.NodeID,
		GuardRev:     st.PauseGuardRev + 1,
	})
	return true, false
}

// ClearPeerLibraryError clears a persisted sync error on (libraryID, peerID),
// reconciles resolved path conflicts, clears stale sync error tasks for
// libraryID, and notifies UI subscribers.
func (e *Engine) ClearPeerLibraryError(ctx context.Context, libraryID identity.LibraryID, peerID identity.NodeID) error {
	e.reconcileConflictDeferredOps(ctx, libraryID, peerID)
	if err := e.store.ClearSyncPeerLibraryError(ctx, peerID, libraryID); err != nil {
		return err
	}
	_ = e.store.ResolveSyncTasksForLibrary(ctx, libraryID, "")
	e.emitStateChanged()
	return nil
}

// SyncCycle runs one full periodic sync sweep across all local libraries and
// peers granted sync_mode == 'sync', and retries any undelivered outgoing
// sync library requests whose initial delivery failed.
// Notes: Strictly skips libraries with paused local guards AND peer-library
// pairs currently in paused_warning (never auto-resumes on restart, reconnect,
// or remount). Healthy peer pairs (e.g. B<->C) continue syncing unaffected.
func (e *Engine) SyncCycle(ctx context.Context) error {
	_, _, _ = e.PurgeExpiredRecoveries(ctx)
	e.RetryPendingOutgoingRequests(ctx, "")
	libs, err := e.store.ListLibraries(ctx)
	if err != nil {
		return err
	}
	var firstErr error
	for _, lib := range libs {
		if err := ctx.Err(); err != nil {
			return err
		}
		if g, found, _ := e.store.GetSyncLibraryGuard(ctx, lib.LibraryID); found && g.Paused {
			continue
		}
		perms, err := e.store.ListLibraryPeerPermissions(ctx, lib.LibraryID)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		for _, perm := range perms {
			if perm.SyncMode != storage.SyncModeSync {
				continue
			}
			st, _, _ := e.store.GetSyncPeerLibraryState(ctx, perm.NodeID, lib.LibraryID)
			if st.State == storage.SyncStatePausedWarning {
				// #21: never auto-resume local guards, but reconcile remote-originated
				// mirrors so peers that missed a remote Resume/Unlink while offline catch up.
				canProceed, _ := e.reconcileRemotePausedState(ctx, lib, perm, st)
				if !canProceed {
					continue
				}
			}
			if serr := e.SyncPeerLibrary(ctx, lib.LibraryID, perm.NodeID); serr != nil &&
				!errors.Is(serr, ErrLibraryPaused) && !errors.Is(serr, ErrPlaybackPaused) && !errors.Is(serr, peer.ErrPeerRevoked) && firstErr == nil {
				firstErr = serr
			}
		}
	}
	return firstErr
}

// SyncPeerLibrary executes one symmetric sync pass for (libraryID, peerID)
// following the #13/#14/#22 order:
// Preflight -> Bind -> Initial Sync Gate -> Policy -> Metadata + Assets ->
// File Changes (Deletes -> 0-byte Moves -> Downloads -> Sidecars) -> Userdata.
func (e *Engine) SyncPeerLibrary(ctx context.Context, libraryID identity.LibraryID, peerID identity.NodeID) error {
	if err := e.checkLocalGuardNotPaused(ctx, libraryID); err != nil {
		return err
	}

	pctx, finish, err := e.beginPair(ctx, peerID, libraryID)
	if err != nil {
		return err
	}
	defer finish()

	if err := e.checkLocalGuardNotPaused(pctx, libraryID); err != nil {
		return err
	}
	st, _, err := e.store.GetSyncPeerLibraryState(pctx, peerID, libraryID)
	if err != nil {
		return err
	}
	lib, err := e.store.GetLibrary(pctx, libraryID)
	if err != nil {
		return err
	}
	perm, err := e.store.GetPeerLibraryPermission(pctx, peerID, libraryID)
	if err != nil || perm.SyncMode != storage.SyncModeSync {
		return nil
	}
	if st.State == storage.SyncStatePausedWarning {
		canProceed, unlinked := e.reconcileRemotePausedState(pctx, lib, perm, st)
		if unlinked {
			return nil
		}
		if !canProceed {
			return ErrLibraryPaused
		}
		st, _, err = e.store.GetSyncPeerLibraryState(pctx, peerID, libraryID)
		if err != nil {
			return err
		}
	}
	peerRec, err := e.store.GetPairedPeer(pctx, peerID)
	if err != nil {
		return err
	}
	if peerRec.DeviceKind == storage.DeviceKindMobile {
		st.State = storage.SyncStateStreamOnly
		_ = e.store.UpsertSyncPeerLibraryState(pctx, st)
		return ErrMobileSyncUnsupported
	}

	// Preflight local root health; trip guard instead of emitting tombstones.
	files, _ := e.store.ListLibrarySyncFiles(pctx, libraryID)
	_, _, unhealthy, err := e.checkAllRootsHealth(pctx, libraryID, files)
	if err != nil {
		return err
	}
	if len(unhealthy) > 0 {
		h := unhealthy[0]
		_, _ = e.TripLibraryGuard(pctx, libraryID, h.Reason, h.DetailCode, "", h.RootHash, 0, 0)
		return ErrLibraryPaused
	}

	pctx, end, err := e.beginTransfer(pctx, "library-sync")
	if err != nil {
		return err
	}
	defer end()
	cli := e.clientFor(peerRec)
	defer cli.CloseIdleConnections()

	// Preflight remote offers (includes protocolVersion, guards, deleteRecoveryDays).
	var offers SyncLibrariesResponse
	if err := cli.GetSyncLibraries(pctx, &offers); err != nil {
		werr := wrapPeerHTTPError(err)
		if errors.Is(werr, peer.ErrPeerRevoked) {
			e.notifyRemotePeerRevoked(pctx, peerID)
			return peer.ErrPeerRevoked
		}
		st.State = storage.SyncStateOffline
		st.LastError = storage.RedactLog(err.Error())
		_ = e.store.UpsertSyncPeerLibraryState(pctx, st)
		e.emitStateChanged()
		return err
	}
	if offers.ProtocolVersion < 2 {
		st.State = storage.SyncStateStreamOnly
		st.LastError = ""
		_ = e.store.UpsertSyncPeerLibraryState(pctx, st)
		return nil
	}

	syncGroupID := firstNonEmpty(lib.SyncGroupID, perm.SyncGroupID)
	offer, found := matchRemoteOffer(offers.Libraries, firstLibraryID(perm.RemoteLibraryID, st.RemoteLibraryID), syncGroupID, libraryID)
	if found && offer.Guard != nil && offer.Guard.Paused {
		st.RemoteLibraryID = offer.LibraryID
		st.LastError = ""
		_ = e.store.UpsertSyncPeerLibraryState(pctx, st)
		_ = e.HandleGuardPush(pctx, peerRec, *offer.Guard)
		return &GuardLockedError{Guard: *offer.Guard}
	}
	if !found || EffectiveSyncMode(perm.SyncMode, offer.SyncMode) != storage.SyncModeSync {
		// If this library was previously mutually synced and the peer has now
		// switched back to Stream (without a paused guard), converge cleanly to
		// Stream so offline peers do not stay stranded in half-open Sync.
		if st.InitialDedupDone || !st.LastSyncAt.IsZero() {
			if err := e.applyLocalUnlink(pctx, peerID, libraryID, 0, false); err != nil {
				return err
			}
			e.emitStateChanged()
			return nil
		}
		st.State = storage.SyncStateAwaitingPeer
		st.LastError = ""
		_ = e.store.UpsertSyncPeerLibraryState(pctx, st)
		e.emitStateChanged()
		return nil
	}

	remoteLibID := offer.LibraryID
	st.RemoteLibraryID = remoteLibID

	localLive := 0
	for _, f := range files {
		if f.Available {
			localLive++
		}
	}

	// Bind canonical sync_group_id mutually (also informing remote when this
	// side starts empty so auto-merge symmetry holds without a spurious plan gate).
	callerEmptyAuto := !st.InitialDedupDone && localLive == 0
	if syncGroupID == "" || offer.SyncGroupID != syncGroupID || perm.RemoteLibraryID != remoteLibID || callerEmptyAuto {
		var bindResp BindLibraryResponse
		if err := cli.BindSyncLibrary(pctx, remoteLibID, BindLibraryRequest{
			RemoteLibraryID: libraryID,
			SyncGroupID:     syncGroupID,
			CallerEmpty:     callerEmptyAuto,
		}, &bindResp); err != nil {
			return e.handleSyncRPCFailure(pctx, peerRec, &st, err)
		}
		syncGroupID = bindResp.SyncGroupID
		_ = e.store.SetLibrarySyncGroup(pctx, libraryID, syncGroupID)
		_, _ = e.store.SetPeerLibrarySyncMode(pctx, peerID, libraryID, storage.SyncModeSync, remoteLibID, syncGroupID, perm.CanAV1)
	}

	// #22 Initial sync gate: if both sides have >= 1 live file and
	// initial_dedup_done == 0, pause in awaiting_initial_plan until user confirms.
	wasInitialDedupDone := st.InitialDedupDone
	if !st.InitialDedupDone {
		if localLive >= 1 && offer.FileCount >= 1 {
			st.State = storage.SyncStateAwaitingInitialPlan
			st.LastError = ""
			_ = e.store.UpsertSyncPeerLibraryState(pctx, st)
			e.emitStateChanged()
			return nil
		}
		// Either side is empty: auto-start merge immediately.
		st.InitialMode = storage.InitialSyncModeMerge
		st.InitialDedupDone = true
	}

	hasDueDeferred := false
	if due, derr := e.store.ListDueSyncDeferredOps(pctx, libraryID, 1); derr == nil && len(due) > 0 {
		hasDueDeferred = true
	}
	expectWork := !wasInitialDedupDone ||
		st.State != storage.SyncStateIdle ||
		st.PendingFiles > 0 ||
		offer.HeadFileSeq > st.LastFileSeq ||
		(offer.FileCount > 0 && st.LastFileSeq == 0) ||
		offer.HeadMetaSeq > st.LastMetaSeq ||
		offer.PolicyRev > st.LastPolicyRevSeen ||
		hasDueDeferred

	if expectWork {
		st.State = storage.SyncStateSyncing
		st.LastError = ""
		_ = e.store.UpsertSyncPeerLibraryState(pctx, st)
		e.startReceiveProgress(libraryID, remoteLibID, peerID, TransferPhasePreparing)
		e.emitStateChanged()
	}
	defer e.finishReceiveProgress(libraryID, peerID)

	// Policy sync.
	if err := e.syncLibraryPolicy(pctx, cli, libraryID, remoteLibID, false, peerID); err != nil {
		return e.handleSyncRPCFailure(pctx, peerRec, &st, err)
	}
	st.LastPolicyRevSeen = offer.PolicyRev

	// Metadata + Assets sync.
	if expectWork {
		e.setReceivePhase(libraryID, peerID, TransferPhaseMetadata)
	}
	forceBaselineMeta := st.InitialMode == storage.InitialSyncModeBaseline && st.InitialBaselineNodeID == peerID && st.LastMetaSeq == 0
	if err := e.pullMetadataChanges(pctx, cli, libraryID, remoteLibID, peerRec, &st, forceBaselineMeta); err != nil {
		return e.handleSyncRPCFailure(pctx, peerRec, &st, err)
	}

	// File changes sync (Deletes -> 0-byte Moves -> Downloads -> Sidecars).
	_, playbackPaused, err := e.pullFileChanges(pctx, cli, libraryID, remoteLibID, peerRec, syncGroupID, &st)
	if err != nil {
		return e.handleSyncRPCFailure(pctx, peerRec, &st, err)
	}

	// Userdata sync hook (provided by core/backup).
	if e.opts.SyncUserdata != nil && !playbackPaused {
		_ = e.opts.SyncUserdata(pctx, peerID)
	}

	conflicts, _ := e.store.CountSyncDeferredConflicts(pctx, libraryID)
	st.ConflictCount = conflicts
	st.LastError = ""
	st.LastSyncAt = e.now()
	switch {
	case playbackPaused:
		st.State = storage.SyncStatePaused
	case conflicts > 0:
		st.PendingFiles = 0
		st.PendingBytes = 0
		st.State = storage.SyncStateConflict
	default:
		st.PendingFiles = 0
		st.PendingBytes = 0
		st.State = storage.SyncStateIdle
	}
	if err := e.store.UpsertSyncPeerLibraryState(pctx, st); err != nil {
		return err
	}
	_ = e.store.ResolvePendingSyncRequestsForPair(pctx, peerID, libraryID, remoteLibID, storage.SyncRequestStatusAccepted)
	if st.State == storage.SyncStateIdle {
		_ = e.store.ResolveSyncTasksForLibrary(pctx, libraryID, "")
	}
	e.emitStateChanged()
	return nil
}

func (e *Engine) syncLibraryPolicy(ctx context.Context, cli *peer.SyncClient, libraryID, remoteLibID identity.LibraryID, forceBaseline bool, peerNode identity.NodeID) error {
	var rp LibraryPolicyPayload
	if err := cli.GetSyncPolicy(ctx, remoteLibID, &rp); err != nil {
		return err
	}
	return e.applyRemotePolicyPayload(ctx, libraryID, rp, forceBaseline, peerNode)
}

func (e *Engine) applyRemotePolicyPayload(ctx context.Context, libraryID identity.LibraryID, rp LibraryPolicyPayload, forceBaseline bool, peerNode identity.NodeID) error {
	lib, err := e.store.GetLibrary(ctx, libraryID)
	if err != nil {
		return err
	}
	changed := false
	rpOrgNode := firstNode(rp.OrganizeTemplateNode, peerNode)
	if forceBaseline || lwwWins(rp.OrganizeTemplateRev, rpOrgNode, lib.OrganizeTemplateRev, lib.OrganizeTemplateNode) {
		lib.Mode = rp.Mode
		lib.PathTemplate = rp.PathTemplate
		lib.UnknownYearLabel = strings.TrimSpace(rp.UnknownYearLabel)
		lib.MissingCodeFolder = strings.TrimSpace(rp.MissingCodeFolder)
		lib.PartFormat = storage.NormalizePartFormat(rp.PartFormat)
		lib.MoveSidecars = rp.MoveSidecars
		lib.SanitizeFilenames = rp.SanitizeFilenames
		if forceBaseline {
			lib.OrganizeTemplateRev = maxInt64(lib.OrganizeTemplateRev, rp.OrganizeTemplateRev) + 1
			lib.OrganizeTemplateNode = peerNode
		} else {
			lib.OrganizeTemplateRev = rp.OrganizeTemplateRev
			lib.OrganizeTemplateNode = rpOrgNode
		}
		changed = true
	}
	rpPolNode := firstNode(rp.PolicyNode, peerNode)
	if forceBaseline || lwwWins(rp.PolicyRev, rpPolNode, lib.PolicyRev, lib.PolicyNode) {
		if strings.TrimSpace(rp.Name) != "" {
			lib.Name = rp.Name
		}
		lib.AutoFetch = rp.AutoFetch
		lib.FetchSourceScope = firstNonEmpty(rp.FetchSourceScope, "default")
		lib.FetchMode = firstNonEmpty(rp.FetchMode, "missing")
		lib.AV1Enabled = rp.AV1Enabled
		if forceBaseline {
			lib.PolicyRev = maxInt64(lib.PolicyRev, rp.PolicyRev) + 1
			lib.PolicyNode = peerNode
		} else {
			lib.PolicyRev = rp.PolicyRev
			lib.PolicyNode = rpPolNode
		}
		changed = true

		provs := make([]storage.LibraryFetchProvider, 0, len(rp.FetchProviders))
		for _, fp := range rp.FetchProviders {
			provs = append(provs, storage.LibraryFetchProvider{
				LibraryID:  libraryID,
				ProviderID: fp.ProviderID,
				Enabled:    fp.Enabled,
				Priority:   fp.Priority,
			})
		}
		_ = e.store.ReplaceLibraryFetchProviders(ctx, libraryID, provs)
		existingPrios, _ := e.store.ListLibraryFetchFieldPriorities(ctx, libraryID)
		for field := range existingPrios {
			if _, keep := rp.FetchFieldPriorities[field]; !keep {
				_ = e.store.SetLibraryFetchFieldPriority(ctx, libraryID, field, nil)
			}
		}
		for field, list := range rp.FetchFieldPriorities {
			_ = e.store.SetLibraryFetchFieldPriority(ctx, libraryID, field, list)
		}
	}
	if changed {
		if _, err := e.store.UpdateLibrarySettings(ctx, lib); err != nil {
			return err
		}
	}
	if rp.Optimizer != nil {
		curOpt, oerr := e.store.GetOptimizerPolicy(ctx, libraryID)
		roNode := firstNode(rp.Optimizer.PolicyNode, peerNode)
		if oerr != nil || forceBaseline || lwwWins(rp.Optimizer.PolicyRev, roNode, curOpt.PolicyRev, curOpt.PolicyNode) {
			next := curOpt
			next.LibraryID = libraryID
			next.Enabled = rp.Optimizer.Enabled
			next.Profile = rp.Optimizer.Profile
			next.ReplaceMode = rp.Optimizer.ReplaceMode
			next.MinSavingsPct = rp.Optimizer.MinSavingsPct
			next.RetentionDays = rp.Optimizer.RetentionDays
			next.EncodeLocally = rp.Optimizer.EncodeLocally
			next.WorkerNodeIDs = append([]identity.NodeID(nil), rp.Optimizer.WorkerNodeIDs...)
			next.ArchiveNodeID = rp.Optimizer.ArchiveNodeID
			if forceBaseline {
				next.PolicyRev = maxInt64(curOpt.PolicyRev, rp.Optimizer.PolicyRev) + 1
				next.PolicyNode = peerNode
			} else {
				next.PolicyRev = rp.Optimizer.PolicyRev
				next.PolicyNode = roNode
			}
			// Preserve any legacy device-local hardware columns on curOpt untouched.
			_, _ = e.store.UpsertOptimizerPolicy(ctx, next)
		}
	}
	return nil
}

// NotifyPeers sends a best-effort POST /peer/v1/sync/notify wake-up to every
// peer currently granted sync_mode == 'sync' for libraryID.
func (e *Engine) NotifyPeers(ctx context.Context, libraryID identity.LibraryID, kind string) {
	perms, err := e.store.ListLibraryPeerPermissions(ctx, libraryID)
	if err != nil {
		return
	}
	for _, p := range perms {
		if p.SyncMode != storage.SyncModeSync {
			continue
		}
		peerRec, perr := e.store.GetPairedPeer(ctx, p.NodeID)
		if perr != nil || len(peerRec.EffectiveAddresses()) == 0 {
			continue
		}
		targetLib := firstLibraryID(p.RemoteLibraryID, libraryID)
		e.notifySinglePeer(ctx, peerRec, targetLib, kind)
	}
}

func (e *Engine) notifySinglePeer(ctx context.Context, peerRec storage.PairedPeer, remoteLibID identity.LibraryID, kind string) {
	if len(peerRec.EffectiveAddresses()) == 0 {
		return
	}
	nctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	cli := e.clientFor(peerRec)
	defer cli.CloseIdleConnections()
	_ = cli.PostSyncNotify(nctx, SyncNotifyRequest{LibraryID: remoteLibID, Kind: kind})
}

func (e *Engine) pushGuardToBindings(ctx context.Context, bindings []storage.SyncPeerBinding, payload GuardPayload) {
	for _, b := range bindings {
		peerRec, err := e.store.GetPairedPeer(ctx, b.NodeID)
		if err != nil || len(peerRec.EffectiveAddresses()) == 0 {
			continue
		}
		pctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		cli := e.clientFor(peerRec)
		_ = cli.PushSyncGuard(pctx, payload)
		cli.CloseIdleConnections()
		cancel()
	}
}

func (e *Engine) handleSyncRPCFailure(ctx context.Context, peerRec storage.PairedPeer, st *storage.SyncPeerLibraryState, err error) error {
	werr := wrapPeerHTTPError(err)
	if errors.Is(werr, peer.ErrPeerRevoked) {
		e.notifyRemotePeerRevoked(ctx, peerRec.NodeID)
		return peer.ErrPeerRevoked
	}
	var ge *GuardLockedError
	if errors.As(werr, &ge) {
		_ = e.HandleGuardPush(ctx, peerRec, ge.Guard)
		return werr
	}
	if errors.Is(werr, ErrSyncForbidden) {
		st.State = storage.SyncStateAwaitingPeer
		st.LastError = ""
		_ = e.store.UpsertSyncPeerLibraryState(ctx, *st)
		e.emitStateChanged()
		return nil
	}
	return e.recordSyncError(ctx, st, werr)
}

func (e *Engine) recordSyncError(ctx context.Context, st *storage.SyncPeerLibraryState, err error) error {
	if errors.Is(err, context.Canceled) {
		if st.State == storage.SyncStateSyncing || st.State == storage.SyncStateInitialSync || st.State == storage.SyncStateInitialDedup {
			if st.PendingFiles > 0 {
				st.State = storage.SyncStatePaused
			} else {
				st.State = storage.SyncStateIdle
			}
			_ = e.store.UpsertSyncPeerLibraryState(context.Background(), *st)
			e.emitStateChanged()
		}
		return err
	}
	st.State = storage.SyncStateError
	st.LastError = storage.RedactLog(err.Error())
	_ = e.store.UpsertSyncPeerLibraryState(context.Background(), *st)
	e.emitStateChanged()
	return err
}

func matchRemoteOffer(offers []SyncLibraryOffer, wantRemoteLib identity.LibraryID, wantSyncGroup string, localLibID identity.LibraryID) (SyncLibraryOffer, bool) {
	if wantRemoteLib != "" {
		for _, o := range offers {
			if o.LibraryID == wantRemoteLib {
				return o, true
			}
		}
	}
	if wantSyncGroup != "" {
		for _, o := range offers {
			if o.SyncGroupID == wantSyncGroup {
				return o, true
			}
		}
	}
	if localLibID != "" {
		for _, o := range offers {
			if o.RemoteLibraryID == localLibID {
				return o, true
			}
		}
	}
	return SyncLibraryOffer{}, false
}

func wrapPeerHTTPError(err error) error {
	var he *peer.HTTPError
	if !errors.As(err, &he) {
		return err
	}
	switch he.StatusCode {
	case http.StatusForbidden:
		if peer.IsPeerRevokedBody(he.Body) {
			return peer.ErrPeerRevoked
		}
		return ErrSyncForbidden
	case http.StatusLocked:
		var gp GuardPayload
		if json.Unmarshal(he.Body, &gp) == nil {
			gp.Paused = true
			return &GuardLockedError{Guard: gp}
		}
		return ErrLibraryPaused
	case http.StatusConflict:
		if strings.Contains(strings.ToLower(string(he.Body)), "plan_stale") {
			return ErrPlanStale
		}
	}
	return err
}

func firstLibraryID(a, b identity.LibraryID) identity.LibraryID {
	if a != "" {
		return a
	}
	return b
}
