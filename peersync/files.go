package peersync

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"io"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/probe"
	"github.com/YuanZhe-99/MyGo-MediaCore/safefs"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// tokenBucket implements a lightweight, context-cancellable byte rate limiter.
type tokenBucket struct {
	mu     sync.Mutex
	bps    int64
	burst  int64
	tokens float64
	last   time.Time
}

func newTokenBucket(bps int64) *tokenBucket {
	if bps <= 0 {
		return nil
	}
	burst := bps / 4
	if burst < 32<<10 {
		burst = 32 << 10
	}
	if burst > 1<<20 {
		burst = 1 << 20
	}
	return &tokenBucket{
		bps:    bps,
		burst:  burst,
		tokens: float64(burst),
		last:   time.Now(),
	}
}

func (tb *tokenBucket) wait(ctx context.Context, n int) error {
	if tb == nil || n <= 0 {
		return nil
	}
	rem := float64(n)
	for rem > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		tb.mu.Lock()
		now := time.Now()
		elapsed := now.Sub(tb.last).Seconds()
		if elapsed > 0 {
			tb.tokens += elapsed * float64(tb.bps)
			if tb.tokens > float64(tb.burst) {
				tb.tokens = float64(tb.burst)
			}
			tb.last = now
		}
		if tb.tokens >= 1 {
			take := rem
			if take > tb.tokens {
				take = tb.tokens
			}
			tb.tokens -= take
			rem -= take
			tb.mu.Unlock()
			continue
		}
		need := rem
		if need > float64(tb.burst) {
			need = float64(tb.burst)
		}
		waitSec := (need - tb.tokens) / float64(tb.bps)
		tb.mu.Unlock()
		if waitSec < 0.002 {
			waitSec = 0.002
		}
		timer := time.NewTimer(time.Duration(waitSec * float64(time.Second)))
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return nil
}

type rateLimitedReader struct {
	ctx context.Context
	r   io.Reader
	tb  *tokenBucket
}

func (r *rateLimitedReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	if r.tb != nil && int64(len(p)) > r.tb.burst {
		p = p[:r.tb.burst]
	}
	n, err := r.r.Read(p)
	if n > 0 && r.tb != nil {
		if werr := r.tb.wait(r.ctx, n); werr != nil {
			return n, werr
		}
	}
	return n, err
}

type progressReader struct {
	r       io.Reader
	onBytes func(int64)
}

func (r *progressReader) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	if n > 0 && r.onBytes != nil {
		r.onBytes(int64(n))
	}
	return n, err
}

func stagingMeta(expectedHash string, sizeBytes, contentRev int64) string {
	return fmt.Sprintf("%s\n%d\n%d", strings.ToLower(strings.TrimSpace(expectedHash)), sizeBytes, contentRev)
}

func parseStagingMeta(raw string) (hash string, sizeBytes, contentRev int64, ok bool) {
	raw = strings.ReplaceAll(raw, "\r\n", "\n")
	raw = strings.TrimRight(raw, "\n")
	lines := strings.Split(raw, "\n")
	if len(lines) != 3 {
		return "", 0, 0, false
	}
	sz, err1 := strconv.ParseInt(strings.TrimSpace(lines[1]), 10, 64)
	rev, err2 := strconv.ParseInt(strings.TrimSpace(lines[2]), 10, 64)
	if err1 != nil || err2 != nil || sz < 0 {
		return "", 0, 0, false
	}
	return strings.ToLower(strings.TrimSpace(lines[0])), sz, rev, true
}

func stagingMetaMatches(metaHash string, metaSize, metaRev int64, expectedHash string, wantSize, wantRev int64) bool {
	if metaSize != wantSize || metaRev != wantRev {
		return false
	}
	if metaHash == expectedHash {
		return true
	}
	// Fast-hash-first scans may start the first transfer before ContentHash is
	// backfilled on the sender; allow resuming that staged part because full
	// SHA-256 verification still gates final commit.
	return metaHash == "" && expectedHash != ""
}

func (e *Engine) inspectStagedOffset(ctx context.Context, libraryID identity.LibraryID, rf SyncFileRecord) int64 {
	if !isSafeStagingID(rf.SyncFileID) || rf.SizeBytes <= 0 {
		return 0
	}
	preferredRoot := ""
	if existing, hasExisting, err := e.store.GetSyncMediaFileBySyncID(ctx, libraryID, rf.SyncFileID); err == nil && hasExisting {
		preferredRoot = existing.RootPath
	}
	root, ok, err := e.pickHealthyRoot(ctx, libraryID, preferredRoot)
	if err != nil || !ok {
		return 0
	}
	stagingDir := filepath.Join(root.RootPath, domain.Hidden("staging"))
	rawMeta, err := os.ReadFile(filepath.Join(stagingDir, rf.SyncFileID+".meta"))
	if err != nil {
		return 0
	}
	metaHash, metaSize, metaRev, valid := parseStagingMeta(string(rawMeta))
	if !valid {
		return 0
	}
	expectedHash := strings.ToLower(strings.TrimSpace(rf.ContentHash))
	if !stagingMetaMatches(metaHash, metaSize, metaRev, expectedHash, rf.SizeBytes, rf.ContentRev) {
		return 0
	}
	st, err := os.Stat(filepath.Join(stagingDir, rf.SyncFileID+".part"))
	if err != nil || st.IsDir() || st.Size() <= 0 || st.Size() > rf.SizeBytes {
		return 0
	}
	return st.Size()
}

func (e *Engine) validateRelPath(rel string) error {
	return safefs.ValidateRelPathForTargetOS(rel, e.targetOS())
}

func (e *Engine) isCaseInsensitiveOS() bool {
	osName := strings.ToLower(e.targetOS())
	return osName == "windows" || osName == "darwin"
}

func (e *Engine) checkAllRootsHealth(ctx context.Context, libraryID identity.LibraryID, cachedFiles []storage.SyncMediaFile) (online, total int, unhealthy []safefs.RootHealth, err error) {
	roots, err := e.store.ListLibraryRoots(ctx, libraryID)
	if err != nil {
		return 0, 0, nil, err
	}
	total = len(roots)
	if total == 0 {
		return 0, 0, []safefs.RootHealth{{
			Healthy:    false,
			Status:     safefs.RootStatusUnhealthy,
			Reason:     safefs.ReasonRootMissing,
			DetailCode: safefs.DetailNoRoots,
		}}, nil
	}
	files := cachedFiles
	if files == nil {
		files, _ = e.store.ListLibrarySyncFiles(ctx, libraryID)
	}
	priorByRoot := map[string]int{}
	for _, f := range files {
		if f.Available {
			priorByRoot[filepath.Clean(f.RootPath)]++
		}
	}
	for _, rt := range roots {
		h := safefs.CheckRootHealth(rt.RootPath, rt.RootToken, priorByRoot[filepath.Clean(rt.RootPath)])
		if h.Healthy {
			online++
			if rt.RootToken != "" || h.MarkerPresent {
				tok := rt.RootToken
				if tok == "" {
					tok = h.MarkerToken
				}
				_ = e.store.UpdateLibraryRootMarker(ctx, libraryID, rt.RootPath, tok, h.MarkerPresent, e.now())
			}
		} else {
			unhealthy = append(unhealthy, h)
		}
	}
	return online, total, unhealthy, nil
}

func (e *Engine) checkSingleRootHealth(ctx context.Context, libraryID identity.LibraryID, rootPath string, priorOverride int) safefs.RootHealth {
	clean := filepath.Clean(rootPath)
	roots, _ := e.store.ListLibraryRoots(ctx, libraryID)
	var token string
	for _, rt := range roots {
		if safefs.SamePath(rt.RootPath, clean) {
			token = rt.RootToken
			break
		}
	}
	prior := priorOverride
	if prior < 0 {
		prior = 0
		if files, err := e.store.ListLibrarySyncFiles(ctx, libraryID); err == nil {
			for _, f := range files {
				if f.Available && safefs.SamePath(f.RootPath, clean) {
					prior++
				}
			}
		}
	}
	return safefs.CheckRootHealth(clean, token, prior)
}

func (e *Engine) pickHealthyRoot(ctx context.Context, libraryID identity.LibraryID, preferred string) (storage.LibraryRoot, bool, error) {
	roots, err := e.store.ListLibraryRoots(ctx, libraryID)
	if err != nil {
		return storage.LibraryRoot{}, false, err
	}
	files, _ := e.store.ListLibrarySyncFiles(ctx, libraryID)
	priorByRoot := map[string]int{}
	for _, f := range files {
		if f.Available {
			priorByRoot[filepath.Clean(f.RootPath)]++
		}
	}
	var firstHealthy *storage.LibraryRoot
	for i := range roots {
		rt := roots[i]
		h := safefs.CheckRootHealth(rt.RootPath, rt.RootToken, priorByRoot[filepath.Clean(rt.RootPath)])
		if !h.Healthy {
			continue
		}
		if preferred != "" && safefs.SamePath(rt.RootPath, preferred) {
			return rt, true, nil
		}
		if firstHealthy == nil {
			cp := rt
			firstHealthy = &cp
		}
	}
	if firstHealthy != nil {
		return *firstHealthy, true, nil
	}
	return storage.LibraryRoot{}, false, nil
}

// PlannedMove describes one zero-byte local rename/move for a synced file.
type PlannedMove struct {
	File     storage.SyncMediaFile
	DstRel   string
	PathRev  int64
	PathNode identity.NodeID
	PeerNode identity.NodeID
}

type deferredConflictPayload struct {
	DstRel    string `json:"dstRel,omitempty"`
	PathRev   int64  `json:"pathRev,omitempty"`
	LocalHash string `json:"localHash,omitempty"`
}

func (e *Engine) recordPathConflictOnce(ctx context.Context, libraryID identity.LibraryID, mediaID identity.MediaID, peerNode identity.NodeID, syncFileID, opKind, reason, dstRel string, rev int64, localHash string) error {
	payloadBytes, _ := json.Marshal(deferredConflictPayload{
		DstRel:    dstRel,
		PathRev:   rev,
		LocalHash: localHash,
	})
	payloadStr := string(payloadBytes)

	// Suppress duplicate review/retry spam for the exact same unresolved conflict.
	if existing, err := e.store.ListSyncDeferredOps(ctx, libraryID); err == nil {
		for _, op := range existing {
			if op.SyncFileID == syncFileID && op.OpKind == opKind && op.Reason == reason && op.PayloadJSON == payloadStr {
				return nil
			}
		}
	}
	if err := e.store.UpsertSyncDeferredOp(ctx, storage.SyncDeferredOp{
		LibraryID:   libraryID,
		SyncFileID:  syncFileID,
		PeerNodeID:  peerNode,
		OpKind:      opKind,
		PayloadJSON: payloadStr,
		Reason:      reason,
		Attempts:    1,
		NextRetryAt: e.now().Add(24 * time.Hour),
	}); err != nil {
		return err
	}
	if mediaID != "" && identity.ValidID(string(mediaID)) {
		if _, err := e.store.GetWork(ctx, mediaID); err == nil {
			key := fmt.Sprintf("%s:%s:%s:%s", reason, libraryID, syncFileID, storage.SidecarPathHash(dstRel))
			summary := fmt.Sprintf("Sync %s for %s", reason, path.Base(dstRel))
			_, _ = e.store.UpsertReviewItemByConflictKey(ctx, storage.ReviewItem{
				MediaID:     mediaID,
				LibraryID:   libraryID,
				Kind:        ReviewKindPathConflict,
				Summary:     storage.RedactLog(summary),
				Status:      "pending",
				ConflictKey: key,
				NodeID:      e.localNode,
			})
		}
	}
	return nil
}

// executeMoveBatch executes zero-byte local atomic renames/moves grouped by
// root, supporting case-only renames, swap cycles/chains (via sync_move_journal
// and .media-move-* staging names), OS filename validation, and zero-overwrite
// conflict isolation so an illegal or colliding file never blocks siblings.
func (e *Engine) executeMoveBatch(ctx context.Context, libraryID identity.LibraryID, moves []PlannedMove) (moved, conflicts int, err error) {
	if len(moves) == 0 {
		return 0, 0, nil
	}
	byRoot := map[string][]PlannedMove{}
	var rootOrder []string
	for _, m := range moves {
		cleanRoot := filepath.Clean(m.File.RootPath)
		if _, ok := byRoot[cleanRoot]; !ok {
			rootOrder = append(rootOrder, cleanRoot)
		}
		byRoot[cleanRoot] = append(byRoot[cleanRoot], m)
	}
	sort.Strings(rootOrder)

	for _, root := range rootOrder {
		if err := ctx.Err(); err != nil {
			return moved, conflicts, err
		}
		if h := e.checkSingleRootHealth(ctx, libraryID, root, -1); !h.Healthy {
			for _, m := range byRoot[root] {
				pb, _ := json.Marshal(deferredConflictPayload{DstRel: m.DstRel, PathRev: m.PathRev})
				_ = e.store.UpsertSyncDeferredOp(ctx, storage.SyncDeferredOp{
					LibraryID:   libraryID,
					SyncFileID:  m.File.SyncFileID,
					PeerNodeID:  m.PeerNode,
					OpKind:      "move",
					PayloadJSON: string(pb),
					Reason:      DeferredReasonRootOffline,
					Attempts:    1,
					NextRetryAt: e.now().Add(time.Minute),
				})
			}
			continue
		}
		rm, rc, rerr := e.executeRootMoveBatch(ctx, libraryID, root, byRoot[root])
		moved += rm
		conflicts += rc
		if rerr != nil {
			return moved, conflicts, rerr
		}
	}
	return moved, conflicts, nil
}

func (e *Engine) executeRootMoveBatch(ctx context.Context, libraryID identity.LibraryID, root string, moves []PlannedMove) (moved, conflicts int, err error) {
	pathKey := func(rel string) string {
		if e.isCaseInsensitiveOS() {
			return strings.ToLower(rel)
		}
		return rel
	}

	// Filter invalid/no-op moves and check target-vs-target collisions.
	var valid []PlannedMove
	srcByKey := map[string]PlannedMove{}
	dstCount := map[string]int{}
	for _, m := range moves {
		m.DstRel = normalizeWireRelPath(m.DstRel)
		if err := e.validateRelPath(m.DstRel); err != nil {
			_ = e.recordPathConflictOnce(ctx, libraryID, m.File.MediaID, m.PeerNode, m.File.SyncFileID, "move", DeferredReasonInvalidPlatformPath, m.DstRel, m.PathRev, m.File.ContentHash)
			conflicts++
			continue
		}
		srcRel := normalizeWireRelPath(m.File.RelPath)
		if srcRel == m.DstRel {
			if lwwWins(m.PathRev, m.PathNode, m.File.PathRev, m.File.PathNode) {
				_, _ = e.store.ApplySyncFileMove(ctx, m.File.FileID, root, m.DstRel, m.PathRev, m.PathNode, true)
			}
			_ = e.store.DeleteSyncDeferredOp(ctx, libraryID, m.File.SyncFileID, "move")
			continue
		}
		m.File.RelPath = srcRel
		if _, err := safefs.PathWithinRoot(root, filepath.Join(root, filepath.FromSlash(srcRel))); err != nil {
			conflicts++
			continue
		}
		if _, err := safefs.PathWithinRoot(root, filepath.Join(root, filepath.FromSlash(m.DstRel))); err != nil {
			_ = e.recordPathConflictOnce(ctx, libraryID, m.File.MediaID, m.PeerNode, m.File.SyncFileID, "move", DeferredReasonInvalidPlatformPath, m.DstRel, m.PathRev, m.File.ContentHash)
			conflicts++
			continue
		}
		valid = append(valid, m)
		srcByKey[pathKey(srcRel)] = m
		dstCount[pathKey(m.DstRel)]++
	}
	if len(valid) == 0 {
		return 0, conflicts, nil
	}

	// Partition into two-phase (any move whose destination is occupied by
	// another move's source in this batch, i.e. swap cycles or chains) vs direct.
	var staged []PlannedMove
	var direct []PlannedMove
	for _, m := range valid {
		dk := pathKey(m.DstRel)
		sk := pathKey(m.File.RelPath)
		if dstCount[dk] > 1 {
			_ = e.recordPathConflictOnce(ctx, libraryID, m.File.MediaID, m.PeerNode, m.File.SyncFileID, "move", DeferredReasonPathConflict, m.DstRel, m.PathRev, m.File.ContentHash)
			conflicts++
			continue
		}
		if owner, occupied := srcByKey[dk]; occupied && owner.File.FileID != m.File.FileID {
			staged = append(staged, m)
			continue
		}
		// If this is a case-only rename of the same file (dk == sk && src != dst),
		// run it directly via safefs.LinkOrMoveNoOverwrite's two-hop helper.
		_ = sk
		direct = append(direct, m)
	}
	// If any staged move depends on a direct move freeing its slot, promote the
	// direct move into staged or run direct moves first. Wait: a direct move's
	// dst is NOT in srcByKey, so running direct moves first frees their src!
	for _, m := range direct {
		ok, isConflict := e.executeSingleMove(ctx, libraryID, root, m)
		if ok {
			moved++
		} else if isConflict {
			conflicts++
		}
	}

	// Execute remaining swap-cycle/chain moves via two-phase sync_move_journal.
	if len(staged) > 0 {
		sm, sc := e.executeTwoPhaseMoves(ctx, libraryID, root, staged)
		moved += sm
		conflicts += sc
	}
	return moved, conflicts, nil
}

func (e *Engine) executeSingleMove(ctx context.Context, libraryID identity.LibraryID, root string, m PlannedMove) (ok bool, isConflict bool) {
	srcAbs, err := safefs.PathWithinRoot(root, filepath.Join(root, filepath.FromSlash(m.File.RelPath)))
	if err != nil {
		return false, true
	}
	dstAbs, err := safefs.PathWithinRoot(root, filepath.Join(root, filepath.FromSlash(m.DstRel)))
	if err != nil {
		return false, true
	}
	srcInfo, err := os.Lstat(srcAbs)
	if err != nil {
		return false, false
	}
	if dstInfo, derr := os.Lstat(dstAbs); derr == nil {
		if !os.SameFile(srcInfo, dstInfo) {
			localHash, _ := safefs.HashFile(ctx, dstAbs)
			reason := DeferredReasonPathConflict
			if strings.EqualFold(m.File.RelPath, m.DstRel) && m.File.RelPath != m.DstRel {
				reason = DeferredReasonCaseCollision
			}
			_ = e.recordPathConflictOnce(ctx, libraryID, m.File.MediaID, m.PeerNode, m.File.SyncFileID, "move", reason, m.DstRel, m.PathRev, localHash)
			return false, true
		}
		// SameFile: case-only rename on Windows/macOS proceeds through LinkOrMoveNoOverwrite.
	}
	if err := os.MkdirAll(filepath.Dir(dstAbs), 0o755); err != nil {
		return false, false
	}
	if err := safefs.LinkOrMoveNoOverwrite(srcAbs, dstAbs); err != nil {
		if errors.Is(err, os.ErrExist) {
			localHash, _ := safefs.HashFile(ctx, dstAbs)
			_ = e.recordPathConflictOnce(ctx, libraryID, m.File.MediaID, m.PeerNode, m.File.SyncFileID, "move", DeferredReasonPathConflict, m.DstRel, m.PathRev, localHash)
			return false, true
		}
		return false, false
	}
	if _, err := e.store.ApplySyncFileMove(ctx, m.File.FileID, root, m.DstRel, m.PathRev, m.PathNode, true); err != nil {
		// Best-effort rollback on DB failure.
		_ = safefs.LinkOrMoveNoOverwrite(dstAbs, srcAbs)
		return false, false
	}
	e.moveCompanionSidecars(ctx, libraryID, root, m.File.SyncFileID, m.File.RelPath, m.DstRel, m.PathRev, m.PathNode)
	_ = e.store.DeleteSyncDeferredOp(ctx, libraryID, m.File.SyncFileID, "move")
	e.emitFileMutated(libraryID, srcAbs, true)
	e.emitFileMutated(libraryID, dstAbs, false)
	return true, false
}

func (e *Engine) executeTwoPhaseMoves(ctx context.Context, libraryID identity.LibraryID, root string, moves []PlannedMove) (moved, conflicts int) {
	type stagedEntry struct {
		move  PlannedMove
		entry storage.SyncMoveJournalEntry
	}
	var phase1 []stagedEntry

	rollbackAll := func() {
		for i := len(phase1) - 1; i >= 0; i-- {
			se := phase1[i]
			tmpAbs := filepath.Join(root, filepath.FromSlash(se.entry.TmpRel))
			srcAbs := filepath.Join(root, filepath.FromSlash(se.entry.SrcRel))
			_ = safefs.LinkOrMoveNoOverwrite(tmpAbs, srcAbs)
			_, _ = e.store.ApplySyncFileMove(ctx, se.move.File.FileID, root, se.entry.SrcRel, se.move.File.PathRev, se.move.File.PathNode, false)
			_ = e.store.UpdateSyncMoveJournalStage(ctx, se.entry.OpID, "rolled_back")
			_ = e.store.DeleteSyncMoveJournal(ctx, se.entry.OpID)
		}
	}

	// Phase 1: move each participant src -> .media-move-<opID> with journal entry.
	for _, m := range moves {
		opID := randomHex(12)
		tmpRel := domain.Hidden("move-") + opID
		if dir := path.Dir(m.File.RelPath); dir != "." && dir != "" {
			tmpRel = dir + "/" + tmpRel
		}
		entry, err := e.store.UpsertSyncMoveJournal(ctx, storage.SyncMoveJournalEntry{
			OpID:        opID,
			LibraryID:   libraryID,
			SyncFileID:  m.File.SyncFileID,
			RootPath:    root,
			SrcRel:      m.File.RelPath,
			TmpRel:      tmpRel,
			DstRel:      m.DstRel,
			ContentHash: m.File.ContentHash,
			Stage:       "to_tmp",
		})
		if err != nil {
			rollbackAll()
			return 0, len(moves)
		}
		srcAbs := filepath.Join(root, filepath.FromSlash(m.File.RelPath))
		tmpAbs := filepath.Join(root, filepath.FromSlash(tmpRel))
		if err := safefs.LinkOrMoveNoOverwrite(srcAbs, tmpAbs); err != nil {
			_ = e.store.UpdateSyncMoveJournalStage(ctx, entry.OpID, "rolled_back")
			_ = e.store.DeleteSyncMoveJournal(ctx, entry.OpID)
			rollbackAll()
			return 0, len(moves)
		}
		// Temporarily update rel_path in SQLite so UNIQUE(library_id, root_path, rel_path)
		// never collides when the partner file takes srcRel in phase 2.
		if _, err := e.store.ApplySyncFileMove(ctx, m.File.FileID, root, tmpRel, m.File.PathRev, m.File.PathNode, false); err != nil {
			_ = safefs.LinkOrMoveNoOverwrite(tmpAbs, srcAbs)
			_ = e.store.UpdateSyncMoveJournalStage(ctx, entry.OpID, "rolled_back")
			_ = e.store.DeleteSyncMoveJournal(ctx, entry.OpID)
			rollbackAll()
			return 0, len(moves)
		}
		phase1 = append(phase1, stagedEntry{move: m, entry: entry})
	}

	// Phase 2: commit each tmp -> dst.
	for _, se := range phase1 {
		_ = e.store.UpdateSyncMoveJournalStage(ctx, se.entry.OpID, "to_dst")
		tmpAbs := filepath.Join(root, filepath.FromSlash(se.entry.TmpRel))
		dstAbs := filepath.Join(root, filepath.FromSlash(se.entry.DstRel))
		srcAbs := filepath.Join(root, filepath.FromSlash(se.entry.SrcRel))
		if err := os.MkdirAll(filepath.Dir(dstAbs), 0o755); err != nil {
			conflicts++
			continue
		}
		if err := safefs.LinkOrMoveNoOverwrite(tmpAbs, dstAbs); err != nil {
			// Roll this single file back to srcRel if free.
			_ = safefs.LinkOrMoveNoOverwrite(tmpAbs, srcAbs)
			_, _ = e.store.ApplySyncFileMove(ctx, se.move.File.FileID, root, se.entry.SrcRel, se.move.File.PathRev, se.move.File.PathNode, false)
			_ = e.store.UpdateSyncMoveJournalStage(ctx, se.entry.OpID, "rolled_back")
			_ = e.store.DeleteSyncMoveJournal(ctx, se.entry.OpID)
			localHash, _ := safefs.HashFile(ctx, dstAbs)
			_ = e.recordPathConflictOnce(ctx, libraryID, se.move.File.MediaID, se.move.PeerNode, se.move.File.SyncFileID, "move", DeferredReasonPathConflict, se.entry.DstRel, se.move.PathRev, localHash)
			conflicts++
			continue
		}
		if _, err := e.store.ApplySyncFileMove(ctx, se.move.File.FileID, root, se.entry.DstRel, se.move.PathRev, se.move.PathNode, true); err != nil {
			conflicts++
			continue
		}
		_ = e.store.UpdateSyncMoveJournalStage(ctx, se.entry.OpID, "done")
		_ = e.store.DeleteSyncMoveJournal(ctx, se.entry.OpID)
		e.moveCompanionSidecars(ctx, libraryID, root, se.move.File.SyncFileID, se.entry.SrcRel, se.entry.DstRel, se.move.PathRev, se.move.PathNode)
		_ = e.store.DeleteSyncDeferredOp(ctx, libraryID, se.move.File.SyncFileID, "move")
		e.emitFileMutated(libraryID, srcAbs, true)
		e.emitFileMutated(libraryID, dstAbs, false)
		moved++
	}
	return moved, conflicts
}

func (e *Engine) moveCompanionSidecars(ctx context.Context, libraryID identity.LibraryID, root, syncFileID, oldRel, newRel string, rev int64, node identity.NodeID) {
	sidecars, err := e.store.ListMediaSidecars(ctx, libraryID, syncFileID)
	if err != nil || len(sidecars) == 0 {
		return
	}
	oldDir := path.Dir(oldRel)
	newDir := path.Dir(newRel)
	oldBase := path.Base(oldRel)
	oldStem := strings.TrimSuffix(oldBase, path.Ext(oldBase))
	newBase := path.Base(newRel)
	newStem := strings.TrimSuffix(newBase, path.Ext(newBase))
	if oldStem == "" || newStem == "" {
		return
	}
	for _, sc := range sidecars {
		if sc.Deleted {
			continue
		}
		scRel := normalizeWireRelPath(sc.RelPath)
		scDir := path.Dir(scRel)
		scBase := path.Base(scRel)
		if scDir != oldDir || !strings.HasPrefix(scBase, oldStem) {
			continue
		}
		suffix := strings.TrimPrefix(scBase, oldStem)
		targetBase := newStem + suffix
		targetRel := targetBase
		if newDir != "." && newDir != "" {
			targetRel = newDir + "/" + targetBase
		}
		if targetRel == scRel {
			continue
		}
		if err := e.validateRelPath(targetRel); err != nil {
			continue
		}
		srcAbs, err1 := safefs.PathWithinRoot(root, filepath.Join(root, filepath.FromSlash(scRel)))
		dstAbs, err2 := safefs.PathWithinRoot(root, filepath.Join(root, filepath.FromSlash(targetRel)))
		if err1 != nil || err2 != nil {
			continue
		}
		if err := os.MkdirAll(filepath.Dir(dstAbs), 0o755); err != nil {
			continue
		}
		if err := safefs.LinkOrMoveNoOverwrite(srcAbs, dstAbs); err != nil {
			continue
		}
		oldSc := sc
		oldSc.Deleted = true
		oldSc.Rev = rev
		oldSc.NodeID = node
		_, _ = e.store.UpsertMediaSidecar(ctx, oldSc, false)
		newSc := sc
		newSc.RelPath = targetRel
		newSc.Rev = rev
		newSc.NodeID = node
		_, _ = e.store.UpsertMediaSidecar(ctx, newSc, false)
	}
}

// RecoverMoveJournal reconciles any pending sync_move_journal entries left
// behind by an interrupted two-phase swap or rename.
// Returns: number of entries finalized or rolled back, or an error.
func (e *Engine) RecoverMoveJournal(ctx context.Context) (int, error) {
	entries, err := e.store.ListPendingSyncMoveJournal(ctx, "")
	if err != nil {
		return 0, err
	}
	recovered := 0
	for _, je := range entries {
		root := filepath.Clean(je.RootPath)
		srcAbs, errS := safefs.PathWithinRoot(root, filepath.Join(root, filepath.FromSlash(je.SrcRel)))
		tmpAbs, errT := safefs.PathWithinRoot(root, filepath.Join(root, filepath.FromSlash(je.TmpRel)))
		dstAbs, errD := safefs.PathWithinRoot(root, filepath.Join(root, filepath.FromSlash(je.DstRel)))
		if errS != nil || errT != nil || errD != nil || je.TmpRel == "" {
			_ = e.store.UpdateSyncMoveJournalStage(ctx, je.OpID, "rolled_back")
			_ = e.store.DeleteSyncMoveJournal(ctx, je.OpID)
			recovered++
			continue
		}
		_, tmpErr := os.Lstat(tmpAbs)
		_, dstErr := os.Lstat(dstAbs)
		_, srcErr := os.Lstat(srcAbs)
		tmpExists := tmpErr == nil
		dstExists := dstErr == nil
		srcExists := srcErr == nil

		mf, hasMF, _ := e.store.GetSyncMediaFileBySyncID(ctx, je.LibraryID, je.SyncFileID)
		if tmpExists {
			if je.Stage == "to_dst" && !dstExists {
				_ = os.MkdirAll(filepath.Dir(dstAbs), 0o755)
				if err := safefs.LinkOrMoveNoOverwrite(tmpAbs, dstAbs); err == nil {
					if hasMF {
						_, _ = e.store.ApplySyncFileMove(ctx, mf.FileID, root, je.DstRel, mf.PathRev, mf.PathNode, false)
					}
					_ = e.store.UpdateSyncMoveJournalStage(ctx, je.OpID, "done")
					_ = e.store.DeleteSyncMoveJournal(ctx, je.OpID)
					recovered++
					continue
				}
			}
			if !srcExists {
				_ = os.MkdirAll(filepath.Dir(srcAbs), 0o755)
				if err := safefs.LinkOrMoveNoOverwrite(tmpAbs, srcAbs); err == nil {
					if hasMF {
						_, _ = e.store.ApplySyncFileMove(ctx, mf.FileID, root, je.SrcRel, mf.PathRev, mf.PathNode, false)
					}
					_ = e.store.UpdateSyncMoveJournalStage(ctx, je.OpID, "rolled_back")
					_ = e.store.DeleteSyncMoveJournal(ctx, je.OpID)
					recovered++
					continue
				}
			}
			// Neither destination nor source is free; leave journal entry intact for inspection.
			continue
		}

		// tmp is gone; finalize DB record based on whether dst or src holds the file.
		if dstExists && !srcExists {
			if hasMF && normalizeWireRelPath(mf.RelPath) != normalizeWireRelPath(je.DstRel) {
				_, _ = e.store.ApplySyncFileMove(ctx, mf.FileID, root, je.DstRel, mf.PathRev, mf.PathNode, false)
			}
			_ = e.store.UpdateSyncMoveJournalStage(ctx, je.OpID, "done")
		} else {
			if hasMF && srcExists && normalizeWireRelPath(mf.RelPath) == normalizeWireRelPath(je.TmpRel) {
				_, _ = e.store.ApplySyncFileMove(ctx, mf.FileID, root, je.SrcRel, mf.PathRev, mf.PathNode, false)
			}
			_ = e.store.UpdateSyncMoveJournalStage(ctx, je.OpID, "rolled_back")
		}
		_ = e.store.DeleteSyncMoveJournal(ctx, je.OpID)
		recovered++
	}
	return recovered, nil
}

// downloadSyncFile pulls one remote file in 8 MiB Range chunks into
// <root>/.media-staging/ with resume, per-chunk playback-pause checks,
// rate limiting, full SHA-256 verification, zero-overwrite commit, and
// FileRoleOriginal (or FileRoleAV1Derivative — never FileRoleBackupCopy).
func (e *Engine) downloadSyncFile(ctx context.Context, cli *peer.SyncClient, libraryID identity.LibraryID, peerRec storage.PairedPeer, rf SyncFileRecord, syncGroupID string) (int64, bool, error) {
	rf.RelPath = normalizeWireRelPath(rf.RelPath)
	if !isSafeStagingID(rf.SyncFileID) {
		return 0, true, fmt.Errorf("peersync: invalid syncFileId")
	}
	if err := e.validateRelPath(rf.RelPath); err != nil {
		_ = e.recordPathConflictOnce(ctx, libraryID, rf.MediaID, peerRec.NodeID, rf.SyncFileID, "download", DeferredReasonInvalidPlatformPath, rf.RelPath, rf.ContentRev, "")
		return 0, true, nil
	}

	existing, hasExisting, err := e.store.GetSyncMediaFileBySyncID(ctx, libraryID, rf.SyncFileID)
	if err != nil {
		return 0, false, err
	}
	preferredRoot := ""
	if hasExisting {
		preferredRoot = existing.RootPath
	}
	root, ok, err := e.pickHealthyRoot(ctx, libraryID, preferredRoot)
	if err != nil {
		return 0, false, err
	}
	if !ok {
		pb, _ := json.Marshal(rf)
		_ = e.store.UpsertSyncDeferredOp(ctx, storage.SyncDeferredOp{
			LibraryID:   libraryID,
			SyncFileID:  rf.SyncFileID,
			PeerNodeID:  peerRec.NodeID,
			OpKind:      "download",
			PayloadJSON: string(pb),
			Reason:      DeferredReasonRootOffline,
			Attempts:    1,
			NextRetryAt: e.now().Add(time.Minute),
		})
		return 0, false, nil
	}

	dstAbs, err := safefs.PathWithinRoot(root.RootPath, filepath.Join(root.RootPath, filepath.FromSlash(rf.RelPath)))
	if err != nil {
		_ = e.recordPathConflictOnce(ctx, libraryID, rf.MediaID, peerRec.NodeID, rf.SyncFileID, "download", DeferredReasonInvalidPlatformPath, rf.RelPath, rf.ContentRev, "")
		return 0, true, nil
	}

	replacingExisting := hasExisting && existing.Available && lwwWins(rf.ContentRev, rf.ContentNode, existing.ContentRev, existing.ContentNode)
	if dstInfo, derr := os.Lstat(dstAbs); derr == nil && !dstInfo.IsDir() {
		sameAsExisting := false
		if hasExisting {
			if exAbs, perr := safefs.PathWithinRoot(existing.RootPath, filepath.Join(existing.RootPath, filepath.FromSlash(existing.RelPath))); perr == nil {
				if exInfo, eerr := os.Lstat(exAbs); eerr == nil && os.SameFile(exInfo, dstInfo) {
					sameAsExisting = true
				}
			}
		}
		if !sameAsExisting {
			localHash, _ := safefs.HashFile(ctx, dstAbs)
			if rf.ContentHash == "" || !strings.EqualFold(localHash, rf.ContentHash) {
				_ = e.recordPathConflictOnce(ctx, libraryID, rf.MediaID, peerRec.NodeID, rf.SyncFileID, "download", DeferredReasonPathConflict, rf.RelPath, rf.ContentRev, localHash)
				return 0, true, nil
			}
			// Identical bytes already on disk; commit metadata without overwriting.
			// If a different sync_file_id is already registered at this path, apply
			// the same commutative min() lattice as initial dedup so concurrent peers
			// converge instead of swapping sync_file_id values.
			if atPath, hasAtPath, perr := e.store.FindFileByPath(ctx, libraryID, root.RootPath, rf.RelPath); perr == nil && hasAtPath {
				if smf, serr := e.store.GetSyncMediaFile(ctx, atPath.FileID); serr == nil && smf.SyncFileID != "" && smf.SyncFileID != rf.SyncFileID {
					if canon, _ := orderedPair(smf.SyncFileID, rf.SyncFileID); canon == smf.SyncFileID {
						if !strings.EqualFold(smf.ContentHash, localHash) {
							_ = e.store.UpdateMediaFileContentHash(ctx, smf.FileID, strings.ToLower(localHash))
							_, _ = e.store.UpdateMediaFileSyncMeta(ctx, smf.FileID, smf.SyncFileID, smf.FastHash, smf.PathRev, smf.PathNode, smf.ContentRev, smf.ContentNode, true)
						}
						_ = e.store.DeleteSyncDeferredOp(ctx, libraryID, rf.SyncFileID, "download")
						return 0, false, nil
					}
				}
			}
			if err := e.commitSyncedFileRecord(ctx, libraryID, root.RootPath, dstAbs, rf, localHash, syncGroupID, nil); err != nil {
				return 0, false, err
			}
			_ = e.store.DeleteSyncDeferredOp(ctx, libraryID, rf.SyncFileID, "download")
			return 0, false, nil
		}
	}

	stagingDir := filepath.Join(root.RootPath, domain.Hidden("staging"))
	if err := os.MkdirAll(stagingDir, 0o755); err != nil {
		return 0, false, err
	}
	partPath := filepath.Join(stagingDir, rf.SyncFileID+".part")
	metaPath := filepath.Join(stagingDir, rf.SyncFileID+".meta")
	expectedHash := strings.ToLower(strings.TrimSpace(rf.ContentHash))
	wantMeta := stagingMeta(expectedHash, rf.SizeBytes, rf.ContentRev)

	var offset int64
	if rawMeta, merr := os.ReadFile(metaPath); merr == nil {
		if metaHash, metaSize, metaRev, ok := parseStagingMeta(string(rawMeta)); ok &&
			stagingMetaMatches(metaHash, metaSize, metaRev, expectedHash, rf.SizeBytes, rf.ContentRev) {
			if st, serr := os.Stat(partPath); serr == nil && !st.IsDir() && st.Size() >= 0 && st.Size() <= rf.SizeBytes {
				offset = st.Size()
				if metaHash == "" && expectedHash != "" {
					_ = os.WriteFile(metaPath, []byte(wantMeta), 0o600)
				}
			} else {
				_ = os.Remove(partPath)
				_ = os.WriteFile(metaPath, []byte(wantMeta), 0o600)
			}
		} else {
			_ = os.Remove(partPath)
			_ = os.WriteFile(metaPath, []byte(wantMeta), 0o600)
		}
	} else {
		_ = os.Remove(partPath)
		_ = os.WriteFile(metaPath, []byte(wantMeta), 0o600)
	}

	flags := os.O_CREATE | os.O_WRONLY
	if offset == 0 {
		flags |= os.O_TRUNC
	}
	partFile, err := os.OpenFile(partPath, flags, 0o600)
	if err != nil {
		return 0, false, err
	}
	partClosed := false
	defer func() {
		if !partClosed {
			_ = partFile.Close()
		}
	}()
	if offset > 0 {
		if _, err := partFile.Seek(offset, io.SeekStart); err != nil {
			return 0, false, err
		}
	}

	chunkSz := e.chunkSize()
	var downloaded int64
	tb := newTokenBucket(e.config().EffectiveSyncRateLimitBps())
	totalSize := rf.SizeBytes
	baseName := path.Base(rf.RelPath)
	e.updateReceiveFile(libraryID, peerRec.NodeID, baseName, offset, totalSize, TransferPhaseTransferring)
	restartedRange := false

	for offset < totalSize {
		if err := ctx.Err(); err != nil {
			return downloaded, false, err
		}
		if e.shouldPauseForPlayback() {
			return downloaded, false, ErrPlaybackPaused
		}
		// Refresh rate limit dynamically between chunks if config changed.
		if curBps := e.config().EffectiveSyncRateLimitBps(); (tb == nil && curBps > 0) || (tb != nil && tb.bps != curBps) {
			tb = newTokenBucket(curBps)
		}
		end := offset + chunkSz - 1
		if end >= totalSize {
			end = totalSize - 1
		}
		hint := e.currentReceiveHint(libraryID, peerRec.NodeID)
		chunkResp, derr := cli.DownloadSyncFileRangeWithHint(ctx, rf.FileID, offset, end, hint)
		if derr != nil {
			var he *peer.HTTPError
			if errors.As(derr, &he) && he.StatusCode == http.StatusRequestedRangeNotSatisfiable && offset > 0 && !restartedRange {
				restartedRange = true
				prev := offset
				if _, serr := partFile.Seek(0, io.SeekStart); serr != nil {
					return downloaded, false, serr
				}
				_ = partFile.Truncate(0)
				offset = 0
				e.resetReceiveFileOffset(libraryID, peerRec.NodeID, prev)
				continue
			}
			return downloaded, false, derr
		}
		if totalSize == 0 && chunkResp.TotalSize > 0 {
			totalSize = chunkResp.TotalSize
		}
		if srvHash := strings.ToLower(strings.TrimSpace(chunkResp.SHA256)); srvHash != "" {
			if expectedHash == "" {
				expectedHash = srvHash
				_ = os.WriteFile(metaPath, []byte(stagingMeta(expectedHash, totalSize, rf.ContentRev)), 0o600)
			} else if !strings.EqualFold(expectedHash, srvHash) {
				_ = chunkResp.Body.Close()
				_ = partFile.Close()
				partClosed = true
				_ = os.Remove(partPath)
				_ = os.Remove(metaPath)
				return downloaded, false, fmt.Errorf("peersync: remote file changed during transfer")
			}
		}
		if chunkResp.StatusCode == http.StatusOK && offset > 0 {
			_ = chunkResp.Body.Close()
			// Server returned 200 instead of 206; reset staging to 0 and retry once.
			prev := offset
			if _, serr := partFile.Seek(0, io.SeekStart); serr != nil {
				return downloaded, false, serr
			}
			_ = partFile.Truncate(0)
			offset = 0
			e.resetReceiveFileOffset(libraryID, peerRec.NodeID, prev)
			continue
		}
		wantBytes := end - offset + 1
		var reader io.Reader = io.LimitReader(chunkResp.Body, wantBytes)
		if tb != nil {
			reader = &rateLimitedReader{ctx: ctx, r: reader, tb: tb}
		}
		reader = &progressReader{
			r: reader,
			onBytes: func(n int64) {
				e.addReceiveBytes(libraryID, peerRec.NodeID, n)
			},
		}
		n, cerr := io.Copy(partFile, reader)
		_ = chunkResp.Body.Close()
		offset += n
		downloaded += n
		if cerr != nil {
			return downloaded, false, cerr
		}
		if n == 0 && offset < totalSize {
			return downloaded, false, io.ErrUnexpectedEOF
		}
	}

	if err := partFile.Sync(); err != nil {
		return downloaded, false, err
	}
	if err := partFile.Close(); err != nil {
		partClosed = true
		return downloaded, false, err
	}
	partClosed = true

	e.updateReceiveFile(libraryID, peerRec.NodeID, baseName, totalSize, totalSize, TransferPhaseVerifying)
	gotHash, err := safefs.HashFile(ctx, partPath)
	if err != nil {
		return downloaded, false, err
	}
	if expectedHash != "" && !strings.EqualFold(gotHash, expectedHash) {
		_ = os.Remove(partPath)
		_ = os.Remove(metaPath)
		return downloaded, false, fmt.Errorf("peersync: sha256 mismatch after download")
	}

	var reuseFileID *identity.FileID
	if replacingExisting {
		reason := RecoveryReasonRemoteReplace
		if rf.DerivedFromSHA256 != "" && strings.EqualFold(rf.DerivedFromSHA256, existing.ContentHash) {
			reason = RecoveryReasonSupersededByEncode
		}
		// Move old local file to recovery (leaving existing.FileID reusable only if
		// MoveFileToRecovery deleted the DB row).
		if _, rerr := e.MoveFileToRecovery(ctx, libraryID, existing, reason, peerRec.NodeID); rerr != nil {
			return downloaded, false, rerr
		}
		fid := existing.FileID
		reuseFileID = &fid
	}

	if err := os.MkdirAll(filepath.Dir(dstAbs), 0o755); err != nil {
		return downloaded, false, err
	}
	if err := safefs.LinkOrMoveNoOverwrite(partPath, dstAbs); err != nil {
		if errors.Is(err, os.ErrExist) {
			localHash, _ := safefs.HashFile(ctx, dstAbs)
			_ = os.Remove(partPath)
			_ = os.Remove(metaPath)
			_ = e.recordPathConflictOnce(ctx, libraryID, rf.MediaID, peerRec.NodeID, rf.SyncFileID, "download", DeferredReasonPathConflict, rf.RelPath, rf.ContentRev, localHash)
			return downloaded, true, nil
		}
		return downloaded, false, err
	}
	_ = os.Remove(metaPath)

	if err := e.commitSyncedFileRecord(ctx, libraryID, root.RootPath, dstAbs, rf, gotHash, syncGroupID, reuseFileID); err != nil {
		return downloaded, false, err
	}
	_ = e.store.DeleteSyncDeferredOp(ctx, libraryID, rf.SyncFileID, "download")
	if tomb, found, _ := e.store.GetSyncFileTombstone(ctx, libraryID, rf.SyncFileID); found {
		if lwwWins(rf.ContentRev, rf.ContentNode, tomb.DeletedRev, tomb.DeletedNode) {
			_ = e.store.DeleteSyncFileTombstone(ctx, libraryID, rf.SyncFileID)
		}
	}
	e.emitFileMutated(libraryID, dstAbs, false)
	return downloaded, false, nil
}

func (e *Engine) commitSyncedFileRecord(ctx context.Context, libraryID identity.LibraryID, rootPath, absPath string, rf SyncFileRecord, verifiedSHA, syncGroupID string, reuseFileID *identity.FileID) error {
	// Ensure parent Work and Edition exist locally so media_files FK succeeds
	// even if a file change arrives before its metadata page.
	if _, err := e.store.GetWork(ctx, rf.MediaID); err != nil {
		ns := identity.NamespaceLocal
		if _, uerr := e.store.UpsertWork(ctx, storage.WorkMetadataUpdate{
			MediaID:   rf.MediaID,
			Namespace: ns,
			Source:    storage.SourceUser,
		}); uerr != nil {
			return uerr
		}
	}
	if _, err := e.store.AddEdition(ctx, identity.Edition{
		EditionID:  rf.EditionID,
		MediaID:    rf.MediaID,
		Label:      "Standard",
		CutKind:    identity.CutStandard,
		DurationMs: rf.DurationMs,
		PartCount:  1,
	}); err != nil {
		return err
	}
	role := identity.FileRoleOriginal
	if rf.FileRole == identity.FileRoleAV1Derivative {
		role = identity.FileRoleAV1Derivative
	}
	mf := identity.MediaFile{
		MediaID:     rf.MediaID,
		EditionID:   rf.EditionID,
		LibraryID:   libraryID,
		RootPath:    filepath.Clean(rootPath),
		RelPath:     rf.RelPath,
		ContentHash: strings.ToLower(verifiedSHA),
		SizeBytes:   rf.SizeBytes,
		MtimeNs:     rf.MtimeNs,
		DurationMs:  rf.DurationMs,
		VideoCodec:  rf.VideoCodec,
		AudioCodec:  rf.AudioCodec,
		Container:   rf.Container,
		Width:       rf.Width,
		Height:      rf.Height,
		FileRole:    role,
		PartNumber:  rf.PartNumber,
		Available:   true,
	}
	if reuseFileID != nil {
		mf.FileID = *reuseFileID
	}
	fastHash := rf.FastHash
	if fastHash == "" {
		if fh, _, ferr := probe.FastHash(ctx, absPath); ferr == nil {
			fastHash = fh
		}
	}
	saved, _, err := e.store.AddMediaFileWithSyncMeta(ctx, mf, rf.SyncFileID, fastHash, rf.PathRev, rf.PathNode, rf.ContentRev, rf.ContentNode, true)
	if err != nil {
		return err
	}
	if rf.DerivedFromSHA256 != "" || rf.DerivedFromSyncFileID != "" {
		_ = e.store.SetMediaFileDerivedLineage(ctx, saved.FileID, rf.DerivedFromSHA256, rf.DerivedFromSyncFileID)
	}
	if wk, werr := e.store.GetWork(ctx, rf.MediaID); werr == nil {
		_, _ = e.store.UpsertLocalCatalogEntryWithGroup(ctx, wk.MediaID, libraryID, syncGroupID, wk.Namespace, wk.Code, storage.AvailabilityAvailable, wk.MetadataRevision)
	}
	return nil
}

type recoveryOrigMeta struct {
	DurationMs            int64  `json:"durationMs,omitempty"`
	VideoCodec            string `json:"videoCodec,omitempty"`
	AudioCodec            string `json:"audioCodec,omitempty"`
	Container             string `json:"container,omitempty"`
	Width                 int    `json:"width,omitempty"`
	Height                int    `json:"height,omitempty"`
	PartNumber            int    `json:"partNumber,omitempty"`
	FileRole              string `json:"fileRole,omitempty"`
	FastHash              string `json:"fastHash,omitempty"`
	DerivedFromSHA256     string `json:"derivedFromSha256,omitempty"`
	DerivedFromSyncFileID string `json:"derivedFromSyncFileId,omitempty"`
}

// MoveFileToRecovery relocates mf into <root>/.media-recovery/sync/ when
// SyncDeleteRecoveryDays > 0, or removes it directly when 0 ONLY after
// verifying (size, fast_hash) are unchanged, then deletes the media_files row.
// Returns: the persisted SyncRecoveryRecord (nil when retention is 0), or error.
func (e *Engine) MoveFileToRecovery(ctx context.Context, libraryID identity.LibraryID, mf storage.SyncMediaFile, reason string, sourceNode identity.NodeID) (*storage.SyncRecoveryRecord, error) {
	if h := e.checkSingleRootHealth(ctx, libraryID, mf.RootPath, -1); !h.Healthy {
		return nil, ErrRootOffline
	}
	absPath, err := safefs.PathWithinRoot(mf.RootPath, filepath.Join(mf.RootPath, filepath.FromSlash(mf.RelPath)))
	if err != nil {
		return nil, err
	}
	days := e.effectiveRecoveryDays()
	st, statErr := os.Stat(absPath)
	fileExists := statErr == nil && !st.IsDir()

	if days == 0 {
		if fileExists {
			if mf.SizeBytes > 0 && st.Size() != mf.SizeBytes {
				return nil, ErrFileModifiedSinceCheck
			}
			if mf.FastHash != "" {
				fh, _, ferr := probe.FastHash(ctx, absPath)
				if ferr != nil {
					return nil, ferr
				}
				if fh != mf.FastHash {
					return nil, ErrFileModifiedSinceCheck
				}
			}
			if err := os.Remove(absPath); err != nil && !errors.Is(err, os.ErrNotExist) {
				return nil, err
			}
			e.emitFileMutated(libraryID, absPath, true)
		}
		if err := e.store.DeleteMediaFile(ctx, mf.FileID); err != nil {
			return nil, err
		}
		return nil, nil
	}

	var recPath string
	if fileExists {
		recoveryDir := filepath.Join(mf.RootPath, domain.Hidden("recovery"), "sync")
		suffix := string(mf.FileID)
		if len(suffix) > 8 {
			suffix = suffix[:8]
		}
		recPath, err = safefs.MoveToUniqueNoOverwrite(ctx, absPath, recoveryDir, filepath.Base(absPath), suffix)
		if err != nil {
			return nil, err
		}
		e.emitFileMutated(libraryID, absPath, true)
	}
	metaJSON, _ := json.Marshal(recoveryOrigMeta{
		DurationMs:            mf.DurationMs,
		VideoCodec:            mf.VideoCodec,
		AudioCodec:            mf.AudioCodec,
		Container:             mf.Container,
		Width:                 mf.Width,
		Height:                mf.Height,
		PartNumber:            mf.PartNumber,
		FileRole:              mf.FileRole,
		FastHash:              mf.FastHash,
		DerivedFromSHA256:     mf.DerivedFromSHA256,
		DerivedFromSyncFileID: mf.DerivedFromSyncFileID,
	})
	rec, err := e.store.RecordSyncRecovery(ctx, storage.SyncRecoveryRecord{
		LibraryID:    libraryID,
		SyncFileID:   mf.SyncFileID,
		MediaID:      mf.MediaID,
		EditionID:    mf.EditionID,
		Reason:       reason,
		SourceNodeID: sourceNode,
		OrigRootPath: filepath.Clean(mf.RootPath),
		OrigRelPath:  normalizeWireRelPath(mf.RelPath),
		RecoveryPath: recPath,
		OrigSHA256:   mf.ContentHash,
		OrigBytes:    mf.SizeBytes,
		OrigMetaJSON: string(metaJSON),
		State:        "committed",
		ExpiresAt:    e.now().Add(time.Duration(days) * 24 * time.Hour),
	})
	if err != nil {
		// Roll back file move if DB insert failed.
		if recPath != "" {
			_ = safefs.LinkOrMoveNoOverwrite(recPath, absPath)
		}
		return nil, err
	}
	if err := e.store.DeleteMediaFile(ctx, mf.FileID); err != nil {
		return nil, err
	}
	return &rec, nil
}

// DeleteLocalFile performs an explicit user-initiated delete of fileID
// (DELETE /api/v1/files/{fileID}): relocates to .media-recovery/sync/ (or
// deletes if retention is 0), writes a sync_file_tombstone immediately, and
// wakes sync peers.
func (e *Engine) DeleteLocalFile(ctx context.Context, fileID identity.FileID) (*storage.SyncRecoveryRecord, error) {
	return e.DeleteLocalFileWithReason(ctx, fileID, RecoveryReasonLocalDelete)
}

// DeleteLocalFileWithReason deletes fileID using the same recovery-area,
// tombstone, and peer-notification guarantees as DeleteLocalFile while
// recording an explicit recovery reason (for example duplicate cleanup).
func (e *Engine) DeleteLocalFileWithReason(ctx context.Context, fileID identity.FileID, reason string) (*storage.SyncRecoveryRecord, error) {
	if reason == "" {
		reason = RecoveryReasonLocalDelete
	}
	mf, err := e.store.GetSyncMediaFile(ctx, fileID)
	if err != nil {
		return nil, err
	}
	minRev := mf.ContentRev
	if mf.PathRev > minRev {
		minRev = mf.PathRev
	}
	delRev, err := e.store.NextLamport(ctx, minRev)
	if err != nil {
		return nil, err
	}
	rec, err := e.MoveFileToRecovery(ctx, mf.LibraryID, mf, reason, e.localNode)
	if err != nil {
		return nil, err
	}
	if mf.SyncFileID != "" {
		if _, err := e.store.UpsertSyncFileTombstone(ctx, storage.SyncFileTombstone{
			LibraryID:       mf.LibraryID,
			SyncFileID:      mf.SyncFileID,
			MediaID:         mf.MediaID,
			EditionID:       mf.EditionID,
			LastRelPath:     normalizeWireRelPath(mf.RelPath),
			LastContentHash: mf.ContentHash,
			DeletedRev:      delRev,
			DeletedNode:     e.localNode,
			DeletedAt:       e.now(),
		}, true); err != nil {
			return rec, err
		}
	}
	e.NotifyPeers(ctx, mf.LibraryID, "file")
	return rec, nil
}

// RestoreSyncRecovery restores a committed sync_recovery file back into its
// library root without overwriting any existing file, sets
// content_rev = deleted_rev + 1 to resurrect cleanly across peers, clears the
// tombstone, and notifies sync peers.
func (e *Engine) RestoreSyncRecovery(ctx context.Context, recoveryID string) (identity.MediaFile, error) {
	rec, err := e.store.GetSyncRecovery(ctx, recoveryID)
	if err != nil {
		return identity.MediaFile{}, err
	}
	if rec.State != "committed" {
		return identity.MediaFile{}, fmt.Errorf("peersync: recovery %s is not restorable (state=%s)", recoveryID, rec.State)
	}
	if h := e.checkSingleRootHealth(ctx, rec.LibraryID, rec.OrigRootPath, 0); !h.Healthy {
		return identity.MediaFile{}, ErrRootOffline
	}
	if rec.RecoveryPath == "" {
		return identity.MediaFile{}, os.ErrNotExist
	}
	if _, err := safefs.PathWithinRoot(rec.OrigRootPath, rec.RecoveryPath); err != nil {
		return identity.MediaFile{}, err
	}
	dstDir := filepath.Dir(filepath.Join(rec.OrigRootPath, filepath.FromSlash(rec.OrigRelPath)))
	if _, err := safefs.PathWithinRoot(rec.OrigRootPath, dstDir); err != nil {
		return identity.MediaFile{}, err
	}
	restoredAbs, err := safefs.MoveToUniqueNoOverwrite(ctx, rec.RecoveryPath, dstDir, filepath.Base(rec.OrigRelPath), "restored")
	if err != nil {
		return identity.MediaFile{}, err
	}
	relFromRoot, err := filepath.Rel(rec.OrigRootPath, restoredAbs)
	if err != nil {
		return identity.MediaFile{}, err
	}
	relPath := normalizeWireRelPath(relFromRoot)

	var baseDeletedRev int64
	if tomb, found, _ := e.store.GetSyncFileTombstone(ctx, rec.LibraryID, rec.SyncFileID); found {
		baseDeletedRev = tomb.DeletedRev
		_ = e.store.DeleteSyncFileTombstone(ctx, rec.LibraryID, rec.SyncFileID)
	}
	contentRev := baseDeletedRev + 1
	if contentRev < 1 {
		contentRev = 1
	}
	_, _ = e.store.ObserveSyncSeq(ctx, storage.SyncScopeLamport, contentRev)

	var om recoveryOrigMeta
	_ = json.Unmarshal([]byte(rec.OrigMetaJSON), &om)
	role := identity.FileRoleOriginal
	if om.FileRole == identity.FileRoleAV1Derivative {
		role = identity.FileRoleAV1Derivative
	}
	st, _ := os.Stat(restoredAbs)
	size := rec.OrigBytes
	var mtimeNs int64
	if st != nil {
		size = st.Size()
		mtimeNs = st.ModTime().UnixNano()
	}
	if _, err := e.store.GetWork(ctx, rec.MediaID); err != nil {
		_, _ = e.store.UpsertWork(ctx, storage.WorkMetadataUpdate{
			MediaID:   rec.MediaID,
			Namespace: identity.NamespaceLocal,
			Source:    storage.SourceUser,
		})
	}
	_, _ = e.store.AddEdition(ctx, identity.Edition{
		EditionID:  rec.EditionID,
		MediaID:    rec.MediaID,
		Label:      "Standard",
		CutKind:    identity.CutStandard,
		DurationMs: om.DurationMs,
		PartCount:  1,
	})
	fh := om.FastHash
	if fh == "" {
		if computed, _, ferr := probe.FastHash(ctx, restoredAbs); ferr == nil {
			fh = computed
		}
	}
	saved, _, err := e.store.AddMediaFileWithSyncMeta(ctx, identity.MediaFile{
		MediaID:     rec.MediaID,
		EditionID:   rec.EditionID,
		LibraryID:   rec.LibraryID,
		RootPath:    filepath.Clean(rec.OrigRootPath),
		RelPath:     relPath,
		ContentHash: rec.OrigSHA256,
		SizeBytes:   size,
		MtimeNs:     mtimeNs,
		DurationMs:  om.DurationMs,
		VideoCodec:  om.VideoCodec,
		AudioCodec:  om.AudioCodec,
		Container:   om.Container,
		Width:       om.Width,
		Height:      om.Height,
		FileRole:    role,
		PartNumber:  om.PartNumber,
		Available:   true,
	}, rec.SyncFileID, fh, contentRev, e.localNode, contentRev, e.localNode, true)
	if err != nil {
		return identity.MediaFile{}, err
	}
	if om.DerivedFromSHA256 != "" || om.DerivedFromSyncFileID != "" {
		_ = e.store.SetMediaFileDerivedLineage(ctx, saved.FileID, om.DerivedFromSHA256, om.DerivedFromSyncFileID)
	}
	if err := e.store.MarkSyncRecoveryRestored(ctx, recoveryID); err != nil {
		return identity.MediaFile{}, err
	}
	if lib, lerr := e.store.GetLibrary(ctx, rec.LibraryID); lerr == nil {
		if wk, werr := e.store.GetWork(ctx, rec.MediaID); werr == nil {
			_, _ = e.store.UpsertLocalCatalogEntryWithGroup(ctx, wk.MediaID, rec.LibraryID, lib.SyncGroupID, wk.Namespace, wk.Code, storage.AvailabilityAvailable, wk.MetadataRevision)
		}
	}
	e.emitFileMutated(rec.LibraryID, restoredAbs, false)
	e.NotifyPeers(ctx, rec.LibraryID, "file")
	return saved, nil
}

// PurgeExpiredRecoveries deletes expired committed sync_recovery files whose
// expires_at has passed, strictly skipping unmounted/unhealthy roots and
// needs_attention rows.
// Returns: (purged, skipped, error).
func (e *Engine) PurgeExpiredRecoveries(ctx context.Context) (purged, skipped int, err error) {
	expired, err := e.store.ListExpiredSyncRecoveries(ctx, 500)
	if err != nil {
		return 0, 0, err
	}
	for _, rec := range expired {
		if rec.State != "committed" {
			skipped++
			continue
		}
		if h := e.checkSingleRootHealth(ctx, rec.LibraryID, rec.OrigRootPath, 0); !h.Healthy {
			skipped++
			continue
		}
		if rec.RecoveryPath != "" {
			if _, perr := safefs.PathWithinRoot(rec.OrigRootPath, rec.RecoveryPath); perr == nil {
				if rerr := os.Remove(rec.RecoveryPath); rerr != nil && !errors.Is(rerr, os.ErrNotExist) {
					skipped++
					continue
				}
			}
		}
		if uerr := e.store.UpdateSyncRecoveryState(ctx, rec.RecoveryID, "expired"); uerr != nil {
			return purged, skipped, uerr
		}
		purged++
	}
	return purged, skipped, nil
}

// DeleteSyncRecovery permanently removes a single active sync_recovery file
// (committed or needs_attention) strictly inside <root>/.media-recovery/ and
// marks its database row as "deleted" while leaving any sync_file_tombstone
// intact so peers do not re-download it. Offline/unhealthy roots return
// ErrRootOffline without modifying the record.
// Inputs: ctx and recoveryID.
// Returns: freed bytes (0 if already absent on disk or already deleted) and error.
func (e *Engine) DeleteSyncRecovery(ctx context.Context, recoveryID string) (int64, error) {
	rec, err := e.store.GetSyncRecovery(ctx, recoveryID)
	if err != nil {
		return 0, err
	}
	return e.deleteSyncRecovery(ctx, rec, true)
}

// DeleteAllSyncRecoveries permanently removes all active sync_recovery files
// matching optional libraryID and reason (for example duplicate_cleanup),
// skipping offline/unhealthy roots or entries that cannot be removed.
// Inputs: ctx, optional libraryID, and optional reason filter.
// Returns: deleted count, skipped count, total freed bytes, and any query error.
func (e *Engine) DeleteAllSyncRecoveries(ctx context.Context, libraryID identity.LibraryID, reason string) (deleted, skipped int, freedBytes int64, err error) {
	reason = strings.TrimSpace(reason)
	attempted := map[string]bool{}
	for {
		recs, lerr := e.store.ListSyncRecoveries(ctx, libraryID, "active", 500)
		if lerr != nil {
			if deleted > 0 {
				e.emitStateChanged()
			}
			return deleted, skipped, freedBytes, lerr
		}
		progressed := false
		for _, rec := range recs {
			if attempted[rec.RecoveryID] {
				continue
			}
			if reason != "" && rec.Reason != reason {
				continue
			}
			attempted[rec.RecoveryID] = true
			progressed = true
			if ctx.Err() != nil {
				if deleted > 0 {
					e.emitStateChanged()
				}
				return deleted, skipped, freedBytes, ctx.Err()
			}
			freed, derr := e.deleteSyncRecovery(ctx, rec, false)
			if derr != nil {
				skipped++
				continue
			}
			deleted++
			freedBytes += freed
		}
		if !progressed || len(recs) < 500 {
			break
		}
	}
	if deleted > 0 {
		e.emitStateChanged()
	}
	return deleted, skipped, freedBytes, nil
}

func (e *Engine) deleteSyncRecovery(ctx context.Context, rec storage.SyncRecoveryRecord, notify bool) (int64, error) {
	if rec.State == "deleted" || rec.State == "expired" {
		return 0, nil
	}
	if rec.State != "committed" && rec.State != "needs_attention" {
		return 0, fmt.Errorf("peersync: recovery %s is not deletable (state=%s)", rec.RecoveryID, rec.State)
	}
	if h := e.checkSingleRootHealth(ctx, rec.LibraryID, rec.OrigRootPath, 0); !h.Healthy {
		return 0, ErrRootOffline
	}
	var freed int64
	if rec.RecoveryPath != "" {
		recoveryDir := filepath.Join(filepath.Clean(rec.OrigRootPath), domain.Hidden("recovery"))
		if _, err := safefs.PathWithinRoot(recoveryDir, rec.RecoveryPath); err != nil {
			return 0, err
		}
		if st, serr := os.Lstat(rec.RecoveryPath); serr == nil && !st.IsDir() {
			freed = st.Size()
		}
		if rerr := os.Remove(rec.RecoveryPath); rerr != nil && !errors.Is(rerr, os.ErrNotExist) {
			return 0, rerr
		}
	}
	if uerr := e.store.UpdateSyncRecoveryState(ctx, rec.RecoveryID, "deleted"); uerr != nil {
		return freed, uerr
	}
	if notify {
		e.emitStateChanged()
	}
	return freed, nil
}

func (e *Engine) cleanLibraryStaging(ctx context.Context, libraryID identity.LibraryID) {
	roots, err := e.store.ListLibraryRoots(ctx, libraryID)
	if err != nil {
		return
	}
	for _, rt := range roots {
		stagingDir := filepath.Join(rt.RootPath, domain.Hidden("staging"))
		entries, rerr := os.ReadDir(stagingDir)
		if rerr != nil {
			continue
		}
		for _, ent := range entries {
			if !ent.IsDir() {
				_ = os.Remove(filepath.Join(stagingDir, ent.Name()))
			}
		}
	}
}

func (e *Engine) pullMetadataChanges(ctx context.Context, cli *peer.SyncClient, libraryID, remoteLibID identity.LibraryID, peerRec storage.PairedPeer, state *storage.SyncPeerLibraryState, forceBaseline bool) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		var resp MetadataChangesResponse
		if err := cli.GetSyncMetadataChanges(ctx, remoteLibID, state.LastMetaSeq, DefaultMetaChangesLimit, &resp); err != nil {
			return err
		}
		for _, rw := range resp.Works {
			if _, err := e.mergeRemoteWork(ctx, cli, libraryID, remoteLibID, peerRec, rw, forceBaseline); err != nil {
				return err
			}
		}
		if resp.NextSeq > state.LastMetaSeq {
			state.LastMetaSeq = resp.NextSeq
		}
		if !resp.HasMore {
			return nil
		}
	}
}

func sourceAuthority(src string) int {
	switch strings.ToLower(strings.TrimSpace(src)) {
	case storage.SourceUser:
		return 2
	case storage.SourceImport, storage.SourceFetch:
		return 1
	default:
		return 0
	}
}

func (e *Engine) mergeRemoteWork(ctx context.Context, cli *peer.SyncClient, libraryID, remoteLibID identity.LibraryID, peerRec storage.PairedPeer, rw MetadataChangeWork, forceBaseline bool) (bool, error) {
	mid := rw.Work.MediaID
	if !identity.ValidID(string(mid)) {
		return false, nil
	}
	changed := false

	// 1. Ensure work exists locally before applying locks/editions/reviews.
	existing, workErr := e.store.GetWork(ctx, mid)
	workExists := workErr == nil
	if !workExists {
		if _, err := e.store.UpsertWork(ctx, storage.WorkMetadataUpdate{
			MediaID:   mid,
			Namespace: firstNonEmpty(rw.Work.Namespace, identity.NamespaceLocal),
			Code:      rw.Work.Code,
			RawCodes:  rw.Work.RawCodes,
			Source:    storage.SourceUser,
		}); err != nil {
			return false, err
		}
		existing, _ = e.store.GetWork(ctx, mid)
		changed = true
	}

	// 2. Merge field locks (including unlock tombstones).
	for _, lk := range rw.FieldLocks {
		lk.MediaID = mid
		if won, err := e.store.ApplyRemoteFieldLock(ctx, lk); err == nil && won {
			changed = true
		}
	}
	activeLocks, _ := e.store.ListFieldLockRecords(ctx, mid, false)
	locked := map[string]bool{}
	for _, lk := range activeLocks {
		locked[storage.CanonicalFieldLockName(lk.FieldName)] = true
	}

	// 3. Per-field LWW merge using work_field_revs.
	curRevsList, _ := e.store.ListWorkFieldRevs(ctx, mid)
	curRevs := map[string]storage.WorkFieldRev{}
	for _, r := range curRevsList {
		curRevs[storage.CanonicalFieldLockName(r.FieldName)] = r
	}
	inRevs := map[string]storage.WorkFieldRev{}
	for _, r := range rw.FieldRevs {
		inRevs[storage.CanonicalFieldLockName(r.FieldName)] = r
	}
	defaultNode := firstNonEmpty(string(rw.MetadataNode), string(peerRec.NodeID))

	fieldWins := func(field string, hasInVal, hasCurVal bool) (bool, storage.WorkFieldRev) {
		canon := storage.CanonicalFieldLockName(field)
		in, hasInRev := inRevs[canon]
		if !hasInRev {
			in = storage.WorkFieldRev{
				MediaID:    mid,
				FieldName:  canon,
				LogicalRev: maxInt64(rw.Work.MetadataRevision, 1),
				NodeID:     identity.NodeID(defaultNode),
				Source:     storage.SourceFetch,
			}
			if !hasInVal {
				return false, in
			}
		}
		in.MediaID = mid
		in.FieldName = canon
		if in.NodeID == "" {
			in.NodeID = identity.NodeID(defaultNode)
		}
		if forceBaseline && hasInVal {
			cur := curRevs[canon]
			if cur.LogicalRev >= in.LogicalRev {
				in.LogicalRev = cur.LogicalRev + 1
			}
			in.NodeID = peerRec.NodeID
			return true, in
		}
		if locked[canon] && in.Source != storage.SourceUser {
			return false, in
		}
		if workExists && existing.ReviewState == "reviewed" && hasCurVal && in.Source != storage.SourceUser {
			return false, in
		}
		cur, hasCurRev := curRevs[canon]
		if !workExists || (!hasCurRev && !hasCurVal && hasInVal) {
			return hasInVal, in
		}
		inRank := sourceAuthority(in.Source)
		curRank := sourceAuthority(cur.Source)
		if !hasCurRev && hasCurVal {
			curRank = 1
			if existing.ReviewState == "reviewed" {
				curRank = 2
			}
		}
		if inRank != curRank {
			return inRank > curRank && hasInVal, in
		}
		return lwwWins(in.LogicalRev, in.NodeID, cur.LogicalRev, cur.NodeID), in
	}

	upd := storage.WorkMetadataUpdate{
		MediaID:   mid,
		Namespace: firstNonEmpty(rw.Work.Namespace, existing.Namespace),
		Code:      firstNonEmpty(rw.Work.Code, existing.Code),
		RawCodes:  rw.Work.RawCodes,
		Source:    storage.SourceUser, // lock/authority checks enforced explicitly per field above
	}
	var winningRevs []storage.WorkFieldRev
	applyStr := func(field, inVal, curVal string, dst *string) {
		if inVal == curVal && (inVal != "" || !hasRevFor(inRevs, field)) {
			return
		}
		if ok, rev := fieldWins(field, inVal != "", curVal != ""); ok {
			if inVal == "" {
				upd.ClearFields = append(upd.ClearFields, field)
			} else {
				*dst = inVal
			}
			winningRevs = append(winningRevs, rev)
		}
	}
	applyStr("title", rw.Work.Title, existing.Title, &upd.Title)
	applyStr("translated_title", rw.Work.TranslatedTitle, existing.TranslatedTitle, &upd.TranslatedTitle)
	applyStr("release_date", rw.Work.ReleaseDate, existing.ReleaseDate, &upd.ReleaseDate)
	applyStr("synopsis", rw.Work.Synopsis, existing.Synopsis, &upd.Synopsis)
	applyStr("review_state", rw.Work.ReviewState, existing.ReviewState, &upd.ReviewState)
	if rw.Work.CoverAsset != "" && isSafeLocalAssetName(rw.Work.CoverAsset) {
		applyStr("cover", rw.Work.CoverAsset, existing.CoverAsset, &upd.CoverAsset)
	}

	curRel, _ := e.store.GetWorkRelations(ctx, mid)
	if rw.Studio != nil && rw.Studio.Name != "" {
		applyStr("studio", rw.Studio.Name, curRel.StudioName, &upd.StudioName)
	}
	if rw.Series != nil && rw.Series.Name != "" {
		applyStr("series", rw.Series.Name, curRel.SeriesName, &upd.SeriesName)
	}
	if len(rw.Performers) > 0 || hasRevFor(inRevs, "performers") {
		inNames := make([]string, 0, len(rw.Performers))
		for _, p := range rw.Performers {
			if strings.TrimSpace(p.Name) != "" {
				inNames = append(inNames, strings.TrimSpace(p.Name))
			}
		}
		if ok, rev := fieldWins("performers", len(inNames) > 0, len(curRel.Performers) > 0); ok {
			upd.Performers = inNames
			upd.ReplacePerfs = true
			winningRevs = append(winningRevs, rev)
		}
	}
	if len(rw.Tags) > 0 || hasRevFor(inRevs, "tags") {
		inTags := make([]string, 0, len(rw.Tags))
		for _, tg := range rw.Tags {
			if strings.TrimSpace(tg.Name) != "" {
				inTags = append(inTags, strings.TrimSpace(tg.Name))
			}
		}
		if ok, rev := fieldWins("tags", len(inTags) > 0, len(curRel.Tags) > 0); ok {
			upd.Tags = inTags
			upd.ReplaceTags = true
			winningRevs = append(winningRevs, rev)
		}
	}

	if len(winningRevs) > 0 {
		if _, err := e.store.UpsertWork(ctx, upd); err != nil {
			return false, err
		}
		for _, rev := range winningRevs {
			_ = e.store.UpsertWorkFieldRev(ctx, rev)
		}
		changed = true
	}

	// 4. Merge entity aliases (additive, idempotent).
	if rw.Studio != nil {
		for _, al := range rw.Studio.Aliases {
			_ = e.store.AddEntityAliasByName(ctx, storage.EntityStudio, rw.Studio.Name, al)
		}
	}
	if rw.Series != nil {
		for _, al := range rw.Series.Aliases {
			_ = e.store.AddEntityAliasByName(ctx, storage.EntitySeries, rw.Series.Name, al)
		}
	}
	for _, p := range rw.Performers {
		for _, al := range p.Aliases {
			_ = e.store.AddEntityAliasByName(ctx, storage.EntityPerformer, p.Name, al)
		}
		if p.AvatarAsset != "" && isSafeLocalAssetName(p.AvatarAsset) {
			cur, found, _ := e.store.GetPerformerAvatarMeta(ctx, p.Name)
			if !found || lwwWins(p.AvatarRev, p.AvatarNode, cur.AvatarRev, cur.AvatarNode) {
				if err := e.ensureAssetDownloaded(ctx, cli, remoteLibID, p.AvatarAsset); err == nil {
					if won, _ := e.store.ApplyRemotePerformerAvatar(ctx, p.Name, p.AvatarAsset, p.AvatarRev, p.AvatarNode); won {
						changed = true
					}
				}
			}
		}
	}
	for _, tg := range rw.Tags {
		for _, al := range tg.Aliases {
			_ = e.store.AddEntityAliasByName(ctx, storage.EntityTag, tg.Name, al)
		}
	}

	// Download winning cover asset if missing locally.
	if upd.CoverAsset != "" && isSafeLocalAssetName(upd.CoverAsset) {
		_ = e.ensureAssetDownloaded(ctx, cli, remoteLibID, upd.CoverAsset)
	}

	// 5. Merge editions (including soft-delete tombstones).
	for _, ed := range rw.Editions {
		ed.MediaID = mid
		if won, err := e.store.ApplyRemoteEdition(ctx, ed); err == nil && won {
			changed = true
		}
	}

	// 6. Merge review items (excluding local sync_path_conflict).
	for _, rv := range rw.ReviewItems {
		if rv.Kind == ReviewKindPathConflict {
			continue
		}
		rv.LibraryID = libraryID
		if won, err := e.store.ApplyRemoteReviewItem(ctx, rv); err == nil && won {
			changed = true
		}
	}

	if changed {
		_, _ = e.store.BumpWorkSyncSeq(ctx, mid, identity.NodeID(defaultNode))
		_ = e.store.SyncLocalCatalogAvailability(ctx, mid, libraryID)
	}
	return changed, nil
}

func (e *Engine) ensureAssetDownloaded(ctx context.Context, cli *peer.SyncClient, remoteLibID identity.LibraryID, assetName string) error {
	if !isSafeLocalAssetName(assetName) {
		return ErrSyncForbidden
	}
	if _, err := e.resolveAssetPath(assetName); err == nil {
		return nil // already cached locally
	}
	data, err := cli.DownloadSyncAsset(ctx, assetName, remoteLibID, MaxAssetBytes)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(e.store.AssetsDir(), 0o755); err != nil {
		return err
	}
	dst, err := safefs.PathWithinRoot(e.store.AssetsDir(), filepath.Join(e.store.AssetsDir(), assetName))
	if err != nil {
		return err
	}
	tmp, tmpPath, err := safefs.CreateTempExclusive(e.store.AssetsDir(), ".asset-sync-")
	if err != nil {
		return err
	}
	if _, werr := tmp.Write(data); werr != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return werr
	}
	_ = tmp.Sync()
	_ = tmp.Close()
	if err := safefs.LinkOrMoveNoOverwrite(tmpPath, dst); err != nil && !errors.Is(err, os.ErrExist) {
		_ = os.Remove(tmpPath)
		return err
	}
	return nil
}

func (e *Engine) pullFileChanges(ctx context.Context, cli *peer.SyncClient, libraryID, remoteLibID identity.LibraryID, peerRec storage.PairedPeer, syncGroupID string, state *storage.SyncPeerLibraryState) (bytesTransferred int64, paused bool, err error) {
	// Load intentional encode_diff_keep_local skips so we never cross-download them.
	skipDownloads := map[string]bool{}
	if deferred, derr := e.store.ListSyncDeferredOps(ctx, libraryID); derr == nil {
		for _, op := range deferred {
			if op.OpKind == "download" && op.Reason == DeferredReasonEncodeDiffKeepLocal {
				skipDownloads[op.SyncFileID] = true
			}
		}
	}

	for {
		if err := ctx.Err(); err != nil {
			return bytesTransferred, false, err
		}
		var resp FileChangesResponse
		if err := cli.GetSyncFileChanges(ctx, remoteLibID, state.LastFileSeq, DefaultChangesLimit, &resp); err != nil {
			return bytesTransferred, false, err
		}
		var deletes []storage.SyncFileTombstone
		var moves []PlannedMove
		var downloads []SyncFileRecord
		var sidecars []storage.MediaSidecar

		for _, ch := range resp.Changes {
			switch ch.Kind {
			case "tombstone":
				if ch.Tombstone != nil {
					deletes = append(deletes, *ch.Tombstone)
				}
			case "file":
				if ch.File == nil || !ch.File.Available {
					continue
				}
				rf := *ch.File
				rf.RelPath = normalizeWireRelPath(rf.RelPath)
				if skipDownloads[rf.SyncFileID] {
					continue
				}
				local, found, ferr := e.store.GetSyncMediaFileBySyncID(ctx, libraryID, rf.SyncFileID)
				if ferr != nil {
					return bytesTransferred, false, ferr
				}
				if found {
					// If content revision is strictly newer (e.g. AV1 replace), download replacement.
					if lwwWins(rf.ContentRev, rf.ContentNode, local.ContentRev, local.ContentNode) &&
						(rf.ContentHash == "" || !strings.EqualFold(rf.ContentHash, local.ContentHash)) {
						downloads = append(downloads, rf)
					} else if lwwWins(rf.PathRev, rf.PathNode, local.PathRev, local.PathNode) &&
						normalizeWireRelPath(local.RelPath) != rf.RelPath {
						moves = append(moves, PlannedMove{
							File:     local,
							DstRel:   rf.RelPath,
							PathRev:  rf.PathRev,
							PathNode: rf.PathNode,
							PeerNode: peerRec.NodeID,
						})
					} else if lwwWins(rf.PathRev, rf.PathNode, local.PathRev, local.PathNode) {
						_, _ = e.store.ApplySyncFileMove(ctx, local.FileID, local.RootPath, rf.RelPath, rf.PathRev, rf.PathNode, false)
					}
					continue
				}
				// Check local tombstone so an older replayed file never resurrects a deletion.
				if tomb, tfound, _ := e.store.GetSyncFileTombstone(ctx, libraryID, rf.SyncFileID); tfound {
					if !lwwWins(rf.ContentRev, rf.ContentNode, tomb.DeletedRev, tomb.DeletedNode) {
						continue
					}
				}
				downloads = append(downloads, rf)
			case "sidecar":
				if ch.Sidecar != nil {
					sidecars = append(sidecars, *ch.Sidecar)
				}
			}
		}

		// Execute in #13 §3 order: Deletes -> 0-byte Moves -> Downloads/Updates -> Sidecars.
		for _, tomb := range deletes {
			e.applyRemoteTombstone(ctx, libraryID, peerRec.NodeID, tomb)
		}
		if _, _, merr := e.executeMoveBatch(ctx, libraryID, moves); merr != nil {
			return bytesTransferred, false, merr
		}
		if len(downloads) > 0 {
			resumedOffsets := make([]int64, len(downloads))
			var batchBytes, batchResumed int64
			for i, rf := range downloads {
				batchBytes += rf.SizeBytes
				off := e.inspectStagedOffset(ctx, libraryID, rf)
				resumedOffsets[i] = off
				batchResumed += off
			}
			pendingFiles := len(downloads)
			pendingBytes := batchBytes - batchResumed
			if pendingBytes < 0 {
				pendingBytes = 0
			}
			state.PendingFiles = pendingFiles
			state.PendingBytes = pendingBytes
			_ = e.store.UpsertSyncPeerLibraryState(ctx, *state)
			e.beginReceiveBatch(libraryID, remoteLibID, peerRec.NodeID, len(downloads), batchBytes, batchResumed)
			e.emitStateChanged()

			for i, rf := range downloads {
				n, _, derr := e.downloadSyncFile(ctx, cli, libraryID, peerRec, rf, syncGroupID)
				bytesTransferred += n
				state.TransferredBytes += n
				if errors.Is(derr, ErrPlaybackPaused) {
					remBytes := pendingBytes - n
					if remBytes < 0 {
						remBytes = 0
					}
					state.PendingFiles = pendingFiles
					state.PendingBytes = remBytes
					_ = e.store.UpsertSyncPeerLibraryState(context.Background(), *state)
					return bytesTransferred, true, nil
				}
				if derr != nil {
					remBytes := pendingBytes - n
					if remBytes < 0 {
						remBytes = 0
					}
					state.PendingFiles = pendingFiles
					state.PendingBytes = remBytes
					_ = e.store.UpsertSyncPeerLibraryState(context.Background(), *state)
					return bytesTransferred, false, derr
				}
				pendingFiles--
				pendingBytes -= maxInt64(0, rf.SizeBytes-resumedOffsets[i])
				if pendingBytes < 0 {
					pendingBytes = 0
				}
				state.PendingFiles = pendingFiles
				state.PendingBytes = pendingBytes
				_ = e.store.UpsertSyncPeerLibraryState(ctx, *state)
				remFileBytes := rf.SizeBytes - resumedOffsets[i] - n
				if remFileBytes < 0 {
					remFileBytes = 0
				}
				e.completeReceiveFile(libraryID, peerRec.NodeID, remFileBytes)
				e.emitStateChanged()
			}
		}
		for _, sc := range sidecars {
			_ = e.applyRemoteSidecar(ctx, cli, libraryID, remoteLibID, peerRec.NodeID, sc)
		}

		if resp.NextSeq > state.LastFileSeq {
			state.LastFileSeq = resp.NextSeq
		}
		if !resp.HasMore {
			break
		}
	}

	// Retry any due deferred ops (e.g. remote deletes/moves deferred while a root was offline).
	if due, derr := e.store.ListDueSyncDeferredOps(ctx, libraryID, 200); derr == nil {
		var dueDownloads []SyncFileRecord
		for _, op := range due {
			if op.PeerNodeID != "" && op.PeerNodeID != peerRec.NodeID {
				continue
			}
			if op.Reason != DeferredReasonRootOffline && op.Reason != DeferredReasonIOError {
				continue
			}
			switch op.OpKind {
			case "delete":
				var tomb storage.SyncFileTombstone
				if json.Unmarshal([]byte(op.PayloadJSON), &tomb) == nil && tomb.SyncFileID != "" {
					if e.applyRemoteTombstone(ctx, libraryID, peerRec.NodeID, tomb) {
						_ = e.store.DeleteSyncDeferredOp(ctx, libraryID, op.SyncFileID, op.OpKind)
					}
				}
			case "download":
				var rf SyncFileRecord
				if json.Unmarshal([]byte(op.PayloadJSON), &rf) == nil && rf.SyncFileID != "" {
					dueDownloads = append(dueDownloads, rf)
				}
			}
		}
		if len(dueDownloads) > 0 {
			resumedOffsets := make([]int64, len(dueDownloads))
			var batchBytes, batchResumed int64
			for i, rf := range dueDownloads {
				batchBytes += rf.SizeBytes
				off := e.inspectStagedOffset(ctx, libraryID, rf)
				resumedOffsets[i] = off
				batchResumed += off
			}
			pendingFiles := len(dueDownloads)
			pendingBytes := batchBytes - batchResumed
			if pendingBytes < 0 {
				pendingBytes = 0
			}
			state.PendingFiles = pendingFiles
			state.PendingBytes = pendingBytes
			_ = e.store.UpsertSyncPeerLibraryState(ctx, *state)
			e.beginReceiveBatch(libraryID, remoteLibID, peerRec.NodeID, len(dueDownloads), batchBytes, batchResumed)
			e.emitStateChanged()

			for i, rf := range dueDownloads {
				n, _, derr := e.downloadSyncFile(ctx, cli, libraryID, peerRec, rf, syncGroupID)
				bytesTransferred += n
				state.TransferredBytes += n
				if errors.Is(derr, ErrPlaybackPaused) {
					remBytes := pendingBytes - n
					if remBytes < 0 {
						remBytes = 0
					}
					state.PendingFiles = pendingFiles
					state.PendingBytes = remBytes
					_ = e.store.UpsertSyncPeerLibraryState(context.Background(), *state)
					return bytesTransferred, true, nil
				}
				if derr == nil {
					pendingFiles--
					pendingBytes -= maxInt64(0, rf.SizeBytes-resumedOffsets[i])
					if pendingBytes < 0 {
						pendingBytes = 0
					}
					state.PendingFiles = pendingFiles
					state.PendingBytes = pendingBytes
					_ = e.store.UpsertSyncPeerLibraryState(ctx, *state)
					remFileBytes := rf.SizeBytes - resumedOffsets[i] - n
					if remFileBytes < 0 {
						remFileBytes = 0
					}
					e.completeReceiveFile(libraryID, peerRec.NodeID, remFileBytes)
					e.emitStateChanged()
				}
			}
		}
	}
	e.reconcileConflictDeferredOps(ctx, libraryID, peerRec.NodeID)
	return bytesTransferred, false, nil
}

// reconcileConflictDeferredOps checks conflict-type sync_deferred_ops rows for
// libraryID and automatically clears or retries any entry whose blocking
// condition no longer exists (for example after the file was tombstoned, moved
// away on disk, or already synced), preventing stale SyncStateConflict badges.
func (e *Engine) reconcileConflictDeferredOps(ctx context.Context, libraryID identity.LibraryID, peerNode identity.NodeID) {
	ops, err := e.store.ListSyncDeferredOps(ctx, libraryID)
	if err != nil || len(ops) == 0 {
		return
	}
	for _, op := range ops {
		if peerNode != "" && op.PeerNodeID != "" && op.PeerNodeID != peerNode {
			continue
		}
		if op.Reason != DeferredReasonPathConflict &&
			op.Reason != DeferredReasonInvalidPlatformPath &&
			op.Reason != DeferredReasonCaseCollision {
			continue
		}
		if _, tombFound, _ := e.store.GetSyncFileTombstone(ctx, libraryID, op.SyncFileID); tombFound {
			_ = e.store.DeleteSyncDeferredOp(ctx, libraryID, op.SyncFileID, op.OpKind)
			continue
		}
		var payload deferredConflictPayload
		_ = json.Unmarshal([]byte(op.PayloadJSON), &payload)
		switch op.OpKind {
		case "move":
			mf, found, _ := e.store.GetSyncMediaFileBySyncID(ctx, libraryID, op.SyncFileID)
			if !found || !mf.Available {
				_ = e.store.DeleteSyncDeferredOp(ctx, libraryID, op.SyncFileID, op.OpKind)
				continue
			}
			dstRel := normalizeWireRelPath(payload.DstRel)
			if dstRel == "" || normalizeWireRelPath(mf.RelPath) == dstRel {
				_ = e.store.DeleteSyncDeferredOp(ctx, libraryID, op.SyncFileID, op.OpKind)
				continue
			}
			if dstAbs, perr := safefs.PathWithinRoot(mf.RootPath, filepath.Join(mf.RootPath, filepath.FromSlash(dstRel))); perr == nil {
				if _, serr := os.Lstat(dstAbs); errors.Is(serr, os.ErrNotExist) {
					_, _ = e.executeSingleMove(ctx, libraryID, mf.RootPath, PlannedMove{
						File:     mf,
						DstRel:   dstRel,
						PathRev:  maxInt64(payload.PathRev, mf.PathRev),
						PathNode: firstNode(mf.PathNode, peerNode),
						PeerNode: peerNode,
					})
				}
			}
		case "download":
			if mf, found, _ := e.store.GetSyncMediaFileBySyncID(ctx, libraryID, op.SyncFileID); found && mf.Available {
				_ = e.store.DeleteSyncDeferredOp(ctx, libraryID, op.SyncFileID, op.OpKind)
			}
		case "delete":
			if _, found, _ := e.store.GetSyncMediaFileBySyncID(ctx, libraryID, op.SyncFileID); !found {
				_ = e.store.DeleteSyncDeferredOp(ctx, libraryID, op.SyncFileID, op.OpKind)
			}
		}
	}
}

// applyRemoteTombstone applies a remote deletion tombstone when
// (deleted_rev, deleted_node) strictly beats (content_rev, content_node).
// Returns true if handled (or already obsolete), false if deferred offline.
func (e *Engine) applyRemoteTombstone(ctx context.Context, libraryID identity.LibraryID, peerNode identity.NodeID, tomb storage.SyncFileTombstone) bool {
	local, found, err := e.store.GetSyncMediaFileBySyncID(ctx, libraryID, tomb.SyncFileID)
	if err != nil {
		return false
	}
	tomb.LibraryID = libraryID
	if !found {
		_, _ = e.store.UpsertSyncFileTombstone(ctx, tomb, true)
		return true
	}
	if !lwwWins(tomb.DeletedRev, tomb.DeletedNode, local.ContentRev, local.ContentNode) {
		return true
	}
	if _, err := e.MoveFileToRecovery(ctx, libraryID, local, RecoveryReasonRemoteDelete, firstNode(tomb.DeletedNode, peerNode)); err != nil {
		if errors.Is(err, ErrRootOffline) {
			pb, _ := json.Marshal(tomb)
			_ = e.store.UpsertSyncDeferredOp(ctx, storage.SyncDeferredOp{
				LibraryID:   libraryID,
				SyncFileID:  tomb.SyncFileID,
				PeerNodeID:  peerNode,
				OpKind:      "delete",
				PayloadJSON: string(pb),
				Reason:      DeferredReasonRootOffline,
				Attempts:    1,
				NextRetryAt: e.now().Add(time.Minute),
			})
			return false
		}
		if errors.Is(err, ErrFileModifiedSinceCheck) {
			_ = e.recordPathConflictOnce(ctx, libraryID, local.MediaID, peerNode, tomb.SyncFileID, "delete", DeferredReasonPathConflict, local.RelPath, tomb.DeletedRev, local.ContentHash)
		}
		return false
	}
	_, _ = e.store.UpsertSyncFileTombstone(ctx, tomb, true)
	return true
}

func (e *Engine) applyRemoteSidecar(ctx context.Context, cli *peer.SyncClient, libraryID, remoteLibID identity.LibraryID, peerNode identity.NodeID, sc storage.MediaSidecar) error {
	sc.RelPath = normalizeWireRelPath(sc.RelPath)
	sc.LibraryID = libraryID
	if err := e.validateRelPath(sc.RelPath); err != nil {
		return err
	}
	existing, _ := e.store.ListMediaSidecars(ctx, libraryID, sc.SyncFileID)
	for _, cur := range existing {
		if normalizeWireRelPath(cur.RelPath) == sc.RelPath {
			if !lwwWins(sc.Rev, sc.NodeID, cur.Rev, cur.NodeID) {
				return nil
			}
			break
		}
	}
	var rootPath string
	if parent, found, _ := e.store.GetSyncMediaFileBySyncID(ctx, libraryID, sc.SyncFileID); found {
		rootPath = parent.RootPath
	} else if rt, ok, _ := e.pickHealthyRoot(ctx, libraryID, ""); ok {
		rootPath = rt.RootPath
	}
	if rootPath == "" {
		return ErrRootOffline
	}
	if h := e.checkSingleRootHealth(ctx, libraryID, rootPath, -1); !h.Healthy {
		return ErrRootOffline
	}
	dstAbs, err := safefs.PathWithinRoot(rootPath, filepath.Join(rootPath, filepath.FromSlash(sc.RelPath)))
	if err != nil {
		return err
	}
	if sc.Deleted {
		_ = os.Remove(dstAbs)
		_, err = e.store.UpsertMediaSidecar(ctx, sc, true)
		return err
	}
	data, err := cli.DownloadSyncSidecar(ctx, remoteLibID, storage.SidecarPathHash(sc.RelPath), MaxSidecarBytes)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(dstAbs), 0o755); err != nil {
		return err
	}
	tmp, tmpPath, err := safefs.CreateTempExclusive(filepath.Dir(dstAbs), domain.Hidden("sc-"))
	if err != nil {
		return err
	}
	if _, werr := tmp.Write(data); werr != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return werr
	}
	_ = tmp.Sync()
	_ = tmp.Close()
	// Sidecars (e.g. .nfo) update atomically when a newer rev wins.
	if err := safefs.LinkOrMoveNoOverwrite(tmpPath, dstAbs); err != nil {
		if errors.Is(err, os.ErrExist) {
			if rerr := os.Rename(tmpPath, dstAbs); rerr != nil {
				_ = os.Remove(tmpPath)
				return rerr
			}
		} else {
			_ = os.Remove(tmpPath)
			return err
		}
	}
	_, err = e.store.UpsertMediaSidecar(ctx, sc, true)
	return err
}

func hasRevFor(m map[string]storage.WorkFieldRev, field string) bool {
	_, ok := m[storage.CanonicalFieldLockName(field)]
	return ok
}

func isSafeStagingID(s string) bool {
	if s == "" || len(s) > 128 {
		return false
	}
	for _, r := range s {
		if !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_') {
			return false
		}
	}
	return true
}

func randomHex(nBytes int) string {
	b := make([]byte, nBytes)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func maxInt64(a, b int64) int64 {
	if a >= b {
		return a
	}
	return b
}

func firstNode(a, b identity.NodeID) identity.NodeID {
	if a != "" {
		return a
	}
	return b
}

var _ = sql.ErrNoRows
