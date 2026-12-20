package core

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/organize"
	"github.com/YuanZhe-99/MyGo-MediaCore/probe"
	"github.com/YuanZhe-99/MyGo-MediaCore/safefs"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// Sentinel errors returned by MoveWorkFilesToLibrary.
var (
	ErrInvalidMoveTarget  = errors.New("core: invalid move source or target library")
	ErrMoveLibraryOffline = errors.New("core: library folder is offline or unavailable")
	ErrMoveLibraryGuarded = errors.New("core: library sync is paused with a safety warning")
	ErrMoveNothingToMove  = errors.New("core: no matching local files to move")
)

// MoveWorkFilesInput selects which local files of MediaID to move into TargetLibraryID.
// When FileIDs is non-empty, only those files are moved; otherwise when EditionID is
// non-empty, only that edition's files are moved; otherwise all available local files
// of MediaID are moved.
type MoveWorkFilesInput struct {
	MediaID         identity.MediaID   `json:"mediaId"`
	TargetLibraryID identity.LibraryID `json:"targetLibraryId"`
	EditionID       identity.EditionID `json:"editionId,omitempty"`
	FileIDs         []identity.FileID  `json:"fileIds,omitempty"`
}

// MoveWorkFilesResult summarizes the outcome of MoveWorkFilesToLibrary.
type MoveWorkFilesResult struct {
	MovedCount              int      `json:"movedCount"`
	SkippedSameLibraryCount int      `json:"skippedSameLibraryCount"`
	SkippedConflictCount    int      `json:"skippedConflictCount"`
	SkippedUnavailableCount int      `json:"skippedUnavailableCount"`
	Errors                  []string `json:"errors,omitempty"`
}

// MoveWorkFilesToLibrary moves an entire work, a single edition, or explicit local
// files to TargetLibraryID without ever overwriting an existing destination file.
// Same-volume moves use atomic no-overwrite rename/link; cross-volume moves copy,
// verify SHA-256, commit media.db/catalog.db, and only then remove the source file.
// Inputs: ctx and MoveWorkFilesInput specifying MediaID, TargetLibraryID, and scope.
// Returns: MoveWorkFilesResult counts or an error when preflight checks fail.
// Side effects: moves video files and companion sidecars, preserves the work's cover
// in assets/ when leaving an organized library for an index-only library, writes
// sidecars when entering a confirmed organized library, emits sync tombstones for
// vacated synced files, notifies peers, and triggers auto-organize on TargetLibraryID.
func (n *Node) MoveWorkFilesToLibrary(ctx context.Context, in MoveWorkFilesInput) (MoveWorkFilesResult, error) {
	if !identity.ValidID(string(in.MediaID)) || !identity.ValidID(string(in.TargetLibraryID)) {
		return MoveWorkFilesResult{}, ErrInvalidMoveTarget
	}
	if in.EditionID != "" && !identity.ValidID(string(in.EditionID)) {
		return MoveWorkFilesResult{}, ErrInvalidMoveTarget
	}
	fileFilter := map[identity.FileID]bool{}
	for _, fid := range in.FileIDs {
		if !identity.ValidID(string(fid)) {
			return MoveWorkFilesResult{}, ErrInvalidMoveTarget
		}
		fileFilter[fid] = true
	}

	dstLib, err := n.store.GetLibrary(ctx, in.TargetLibraryID)
	if errors.Is(err, sql.ErrNoRows) || err != nil || n.isOfflineCacheLibrary(dstLib) {
		return MoveWorkFilesResult{}, ErrInvalidMoveTarget
	}
	if _, guarded, err := n.store.GetSyncLibraryGuard(ctx, dstLib.LibraryID); err != nil {
		return MoveWorkFilesResult{}, err
	} else if guarded {
		return MoveWorkFilesResult{}, ErrMoveLibraryGuarded
	}

	dstRoot, err := n.pickHealthyOnlineLibraryRoot(ctx, dstLib.LibraryID)
	if err != nil {
		return MoveWorkFilesResult{}, err
	}

	work, err := n.store.GetWork(ctx, in.MediaID)
	if err != nil {
		return MoveWorkFilesResult{}, err
	}
	allFiles, err := n.store.ListMediaFiles(ctx, in.MediaID)
	if err != nil {
		return MoveWorkFilesResult{}, err
	}

	var res MoveWorkFilesResult
	var candidates []identity.MediaFile
	matchedAny := false
	for _, f := range allFiles {
		if f.FileRole == identity.FileRoleOfflineCache {
			continue
		}
		if len(fileFilter) > 0 {
			if !fileFilter[f.FileID] {
				continue
			}
		} else if in.EditionID != "" && f.EditionID != in.EditionID {
			continue
		}
		matchedAny = true
		if f.LibraryID == dstLib.LibraryID {
			res.SkippedSameLibraryCount++
			continue
		}
		if !f.Available {
			res.SkippedUnavailableCount++
			continue
		}
		candidates = append(candidates, f)
	}
	if !matchedAny {
		return MoveWorkFilesResult{}, ErrMoveNothingToMove
	}
	if len(candidates) == 0 {
		return res, nil
	}
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].LibraryID != candidates[j].LibraryID {
			return candidates[i].LibraryID < candidates[j].LibraryID
		}
		if candidates[i].PartNumber != candidates[j].PartNumber {
			return candidates[i].PartNumber < candidates[j].PartNumber
		}
		return candidates[i].FileID < candidates[j].FileID
	})

	// Collect involved libraries (sorted to guarantee deadlock-free lock order).
	libSet := map[identity.LibraryID]bool{dstLib.LibraryID: true}
	srcLibSet := map[identity.LibraryID]bool{}
	for _, c := range candidates {
		libSet[c.LibraryID] = true
		srcLibSet[c.LibraryID] = true
	}
	for lid := range srcLibSet {
		srcLib, lerr := n.store.GetLibrary(ctx, lid)
		if lerr != nil || n.isOfflineCacheLibrary(srcLib) {
			return MoveWorkFilesResult{}, ErrInvalidMoveTarget
		}
		if _, guarded, gerr := n.store.GetSyncLibraryGuard(ctx, lid); gerr != nil {
			return MoveWorkFilesResult{}, gerr
		} else if guarded {
			return MoveWorkFilesResult{}, ErrMoveLibraryGuarded
		}
	}
	lockIDs := make([]identity.LibraryID, 0, len(libSet))
	for lid := range libSet {
		lockIDs = append(lockIDs, lid)
	}
	sort.Slice(lockIDs, func(i, j int) bool { return lockIDs[i] < lockIDs[j] })

	tombstonedSrcLibs := map[identity.LibraryID]bool{}
	nowFn := func() time.Time {
		if n.clock != nil {
			return n.clock().UTC()
		}
		return time.Now().UTC()
	}

	func() {
		n.orgOpMu.Lock()
		defer n.orgOpMu.Unlock()
		locks := make([]interface{ Unlock() }, 0, len(lockIDs))
		for _, lid := range lockIDs {
			lk := n.libraryScanLock(lid)
			lk.Lock()
			locks = append(locks, lk)
		}
		defer func() {
			for i := len(locks) - 1; i >= 0; i-- {
				locks[i].Unlock()
			}
		}()

		// When leaving a confirmed organized library for an index-only library,
		// materialize the cover into <dataDir>/assets/ before relocating sidecars.
		if !dstLib.SidecarsInLibrary() {
			n.ensureWorkCoverCached(ctx, work.CoverAsset)
		}

		// Track which absolute source video paths are in this move batch so
		// shared directory-level poster.<ext> files are copied rather than moved
		// when another video remains behind in the same folder.
		movingAbs := map[string]bool{}
		for _, c := range candidates {
			abs := filepath.Clean(filepath.Join(filepath.Clean(c.RootPath), filepath.FromSlash(c.RelPath)))
			movingAbs[normAbsPathKey(abs)] = true
		}

		rootsMap, _ := n.loadLibraryRootMap(ctx)
		rootHealthOK := map[libraryRootKey]bool{}
		availByRoot := map[libraryRootKey]int{}
		for lid := range srcLibSet {
			if sfs, serr := n.store.ListLibrarySyncFiles(ctx, lid); serr == nil {
				for _, sf := range sfs {
					if sf.Available {
						availByRoot[libraryRootKey{libID: lid, rootKey: normRootKey(sf.RootPath)}]++
					}
				}
			}
		}

		claimedCompSrc := map[string]bool{}
		dirCache := map[string][]os.DirEntry{}
		type pruneTarget struct {
			dir  string
			root string
		}
		var toPrune []pruneTarget

		for _, cand := range candidates {
			if err := ctx.Err(); err != nil {
				res.Errors = append(res.Errors, storage.RedactLog(err.Error()))
				break
			}
			sf, ferr := n.store.GetSyncMediaFile(ctx, cand.FileID)
			if ferr != nil || !sf.Available || sf.FileRole == identity.FileRoleOfflineCache {
				res.SkippedUnavailableCount++
				continue
			}
			if sf.LibraryID == dstLib.LibraryID {
				res.SkippedSameLibraryCount++
				continue
			}
			rk := libraryRootKey{libID: sf.LibraryID, rootKey: normRootKey(sf.RootPath)}
			healthy, checked := rootHealthOK[rk]
			if !checked {
				r, hasRoot := rootsMap[rk]
				if hasRoot && r.Available {
					h := safefs.CheckRootHealth(filepath.Clean(r.RootPath), r.RootToken, availByRoot[rk])
					healthy = h.Healthy
				}
				rootHealthOK[rk] = healthy
			}
			if !healthy {
				res.SkippedUnavailableCount++
				continue
			}

			srcRoot := filepath.Clean(sf.RootPath)
			srcAbs, perr := safefs.PathWithinRoot(srcRoot, filepath.Join(srcRoot, filepath.FromSlash(sf.RelPath)))
			if perr != nil {
				res.Errors = append(res.Errors, storage.RedactLog(perr.Error()))
				continue
			}
			srcInfo, serr := os.Stat(srcAbs)
			if serr != nil || srcInfo.IsDir() {
				res.SkippedUnavailableCount++
				continue
			}

			dstRel, rerr := sanitizeMoveRelPath(sf.RelPath)
			if rerr != nil {
				res.Errors = append(res.Errors, storage.RedactLog(rerr.Error()))
				continue
			}
			if verr := safefs.ValidateRelPathForOS(dstRel); verr != nil {
				res.Errors = append(res.Errors, storage.RedactLog(verr.Error()))
				continue
			}
			dstAbs, dperr := safefs.PathWithinRoot(dstRoot, filepath.Join(dstRoot, filepath.FromSlash(dstRel)))
			if dperr != nil {
				res.Errors = append(res.Errors, storage.RedactLog(dperr.Error()))
				continue
			}
			if _, lerr := os.Lstat(dstAbs); lerr == nil {
				res.SkippedConflictCount++
				continue
			} else if !errors.Is(lerr, os.ErrNotExist) {
				res.Errors = append(res.Errors, storage.RedactLog(lerr.Error()))
				continue
			}
			if _, exists, fqerr := n.store.FindFileByPath(ctx, dstLib.LibraryID, dstRoot, dstRel); fqerr != nil {
				res.Errors = append(res.Errors, storage.RedactLog(fqerr.Error()))
				continue
			} else if exists {
				res.SkippedConflictCount++
				continue
			}

			companions := organize.FindCompanionMoves(srcRoot, sf.RelPath, dstRel, true, claimedCompSrc, dirCache)
			hasRemainingVideos := dirHasUnmovedVideo(filepath.Dir(srcAbs), movingAbs, dirCache)

			if mkerr := os.MkdirAll(filepath.Dir(dstAbs), 0o755); mkerr != nil {
				res.Errors = append(res.Errors, storage.RedactLog(mkerr.Error()))
				continue
			}
			if n.watcher != nil {
				n.watcher.RecordKnown(dstAbs)
			}

			staged := false
			verifiedHash := sf.ContentHash
			var moveErr error
			if strings.EqualFold(filepath.VolumeName(srcAbs), filepath.VolumeName(dstAbs)) {
				moveErr = safefs.LinkOrMoveNoOverwrite(srcAbs, dstAbs)
				if moveErr != nil && !errors.Is(moveErr, os.ErrExist) {
					// Cross-mountpoint rename/link on Unix/Linux falls back to staged copy-verify.
					staged = true
					verifiedHash, moveErr = safefs.StageCopyNoOverwrite(ctx, srcAbs, dstAbs, sf.ContentHash)
				}
			} else {
				staged = true
				verifiedHash, moveErr = safefs.StageCopyNoOverwrite(ctx, srcAbs, dstAbs, sf.ContentHash)
			}
			if moveErr != nil {
				if n.watcher != nil {
					n.watcher.Forget(dstAbs)
				}
				if errors.Is(moveErr, os.ErrExist) {
					res.SkippedConflictCount++
				} else {
					res.Errors = append(res.Errors, storage.RedactLog(moveErr.Error()))
				}
				continue
			}

			fh := sf.FastHash
			if fh == "" {
				if computed, _, fhErr := probe.FastHash(ctx, dstAbs); fhErr == nil {
					fh = computed
				}
			}
			var deletedRev int64
			if sf.SyncFileID != "" {
				minRev := max(sf.ContentRev, sf.PathRev)
				if rev, lerr := n.store.NextLamport(ctx, minRev); lerr == nil {
					deletedRev = rev
				} else {
					deletedRev = minRev + 1
				}
			}
			contentRev := max(int64(1), sf.ContentRev)
			newSyncFileID := string(identity.NewFileID())
			_, tombstoned, dbErr := n.store.MoveMediaFileToLibrary(
				ctx, sf.FileID, dstLib.LibraryID, dstRoot, dstRel,
				newSyncFileID, fh, verifiedHash, contentRev, deletedRev, nowFn(),
			)
			if dbErr != nil {
				// Roll back destination so disk and database never diverge.
				if staged {
					_ = os.Remove(dstAbs)
				} else {
					_ = safefs.LinkOrMoveNoOverwrite(dstAbs, srcAbs)
				}
				if n.watcher != nil {
					n.watcher.Forget(dstAbs)
				}
				if errors.Is(dbErr, os.ErrExist) {
					res.SkippedConflictCount++
				} else {
					res.Errors = append(res.Errors, storage.RedactLog(dbErr.Error()))
				}
				continue
			}

			if staged {
				if rmErr := os.Remove(srcAbs); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
					res.Errors = append(res.Errors, storage.RedactLog(rmErr.Error()))
				}
			}
			if n.watcher != nil {
				n.watcher.Forget(srcAbs)
			}

			n.relocateMovedCompanions(ctx, srcRoot, dstRoot, companions, hasRemainingVideos)
			toPrune = append(toPrune, pruneTarget{dir: filepath.Dir(srcAbs), root: srcRoot})
			if tombstoned {
				tombstonedSrcLibs[sf.LibraryID] = true
			}
			res.MovedCount++
		}

		for _, pt := range toPrune {
			organize.PruneEmptyParentDirs(pt.dir, pt.root)
		}
	}()

	if res.MovedCount > 0 {
		if dstLib.SidecarsInLibrary() {
			_, _ = n.SyncWorkSidecars(ctx, in.MediaID)
		}
		for lid := range tombstonedSrcLibs {
			n.notifyPeersIfReady(ctx, lid, "file")
		}
		n.notifyPeersIfReady(ctx, dstLib.LibraryID, "file")
		n.notify()
		n.triggerAutoOrganize(dstLib.LibraryID, true)
	}
	return res, nil
}

func (n *Node) pickHealthyOnlineLibraryRoot(ctx context.Context, libraryID identity.LibraryID) (string, error) {
	roots, err := n.store.ListLibraryRoots(ctx, libraryID)
	if err != nil {
		return "", err
	}
	availByRoot := map[string]int{}
	if sfs, serr := n.store.ListLibrarySyncFiles(ctx, libraryID); serr == nil {
		for _, sf := range sfs {
			if sf.Available {
				availByRoot[normRootKey(sf.RootPath)]++
			}
		}
	}
	for _, r := range roots {
		if !r.Available {
			continue
		}
		clean := filepath.Clean(r.RootPath)
		if safefs.CheckRootHealth(clean, r.RootToken, availByRoot[normRootKey(clean)]).Healthy {
			return clean, nil
		}
	}
	return "", ErrMoveLibraryOffline
}

func (n *Node) ensureWorkCoverCached(ctx context.Context, assetName string) {
	clean := strings.TrimSpace(assetName)
	if clean == "" || strings.ContainsAny(clean, `/\`) || filepath.Base(clean) != clean {
		return
	}
	dstAbs, err := safefs.PathWithinRoot(n.store.AssetsDir(), filepath.Join(n.store.AssetsDir(), clean))
	if err != nil {
		return
	}
	if _, err := os.Stat(dstAbs); err == nil {
		return
	}
	srcAbs, err := n.store.ResolveAssetPath(ctx, clean)
	if err != nil {
		return
	}
	_, _ = safefs.StageCopyNoOverwrite(ctx, srcAbs, dstAbs, "")
}

func (n *Node) relocateMovedCompanions(ctx context.Context, srcRoot, dstRoot string, companions []storage.CompanionMove, keepSharedPoster bool) {
	for _, comp := range companions {
		cSrc, err := safefs.PathWithinRoot(srcRoot, filepath.Join(srcRoot, filepath.FromSlash(comp.SrcRel)))
		if err != nil {
			continue
		}
		cDst, err := safefs.PathWithinRoot(dstRoot, filepath.Join(dstRoot, filepath.FromSlash(comp.DstRel)))
		if err != nil {
			continue
		}
		if _, err := os.Lstat(cDst); err == nil {
			continue
		}
		if err := os.MkdirAll(filepath.Dir(cDst), 0o755); err != nil {
			continue
		}
		if n.watcher != nil {
			n.watcher.RecordKnown(cDst)
		}
		base := strings.ToLower(filepath.Base(comp.SrcRel))
		if keepSharedPoster && comp.Kind == "cover" && strings.HasPrefix(base, "poster.") {
			if _, cerr := safefs.StageCopyNoOverwrite(ctx, cSrc, cDst, ""); cerr != nil && n.watcher != nil {
				n.watcher.Forget(cDst)
			}
			continue
		}
		if _, _, merr := safefs.MoveNoOverwrite(ctx, cSrc, cDst, "", false); merr != nil {
			if n.watcher != nil {
				n.watcher.Forget(cDst)
			}
			continue
		}
		if n.watcher != nil {
			n.watcher.Forget(cSrc)
		}
	}
}

func sanitizeMoveRelPath(raw string) (string, error) {
	rel := filepath.ToSlash(filepath.Clean(strings.TrimSpace(raw)))
	if rel == "" || rel == "." || strings.HasPrefix(rel, "/") || strings.HasPrefix(rel, "..") {
		return "", fmt.Errorf("core: unsafe relative path")
	}
	parts := strings.Split(rel, "/")
	for _, seg := range parts {
		if seg == "" || seg == "." || seg == ".." || strings.HasPrefix(seg, ".") {
			base := filepath.Base(filepath.FromSlash(rel))
			if base == "" || base == "." || base == ".." || strings.HasPrefix(base, ".") {
				return "", fmt.Errorf("core: unsafe relative path")
			}
			return base, nil
		}
	}
	return rel, nil
}

func dirHasUnmovedVideo(dirAbs string, movingAbs map[string]bool, dirCache map[string][]os.DirEntry) bool {
	cleanDir := filepath.Clean(dirAbs)
	entries, ok := dirCache[cleanDir]
	if !ok {
		entries, _ = os.ReadDir(cleanDir)
		dirCache[cleanDir] = entries
	}
	for _, e := range entries {
		if e.IsDir() || !organize.IsVideoExt(filepath.Ext(e.Name())) {
			continue
		}
		abs := filepath.Join(cleanDir, e.Name())
		if !movingAbs[normAbsPathKey(abs)] {
			return true
		}
	}
	return false
}

func normAbsPathKey(p string) string {
	clean := filepath.Clean(p)
	if runtime.GOOS == "windows" || runtime.GOOS == "darwin" {
		return strings.ToLower(clean)
	}
	return clean
}
