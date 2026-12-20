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
	"github.com/YuanZhe-99/MyGo-MediaCore/safefs"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// Unavailable reason constants distinguishing a file deleted from an online
// library folder from a temporarily disconnected library folder or remote peer.
const (
	UnavailableReasonNone           = ""
	UnavailableReasonMissing        = "missing"
	UnavailableReasonLibraryOffline = "library_offline"
	UnavailableReasonPeerOffline    = "peer_offline"
)

// OfflineFilesSummary reports counts of unavailable local media files grouped
// by whether their library folder is currently online (genuinely missing on
// disk) or offline/unmounted (kept untouched until reconnected or removed).
type OfflineFilesSummary struct {
	MissingFileCount     int                        `json:"missingFileCount"`
	OfflineRootFileCount int                        `json:"offlineRootFileCount"`
	MissingByLibrary     map[identity.LibraryID]int `json:"missingByLibrary,omitempty"`
	OfflineRootByLibrary map[identity.LibraryID]int `json:"offlineRootByLibrary,omitempty"`
	MissingMediaIDs      []identity.MediaID         `json:"missingMediaIds,omitempty"`
}

// PruneMissingFilesResult summarizes the outcome of PruneMissingFiles.
type PruneMissingFilesResult struct {
	RemovedCount            int      `json:"removedCount"`
	RestoredCount           int      `json:"restoredCount"`
	SkippedOfflineRootCount int      `json:"skippedOfflineRootCount"`
	SkippedOtherCount       int      `json:"skippedOtherCount"`
	Errors                  []string `json:"errors,omitempty"`
}

type libraryRootKey struct {
	libID   identity.LibraryID
	rootKey string
}

func normRootKey(p string) string {
	clean := filepath.Clean(p)
	if runtime.GOOS == "windows" || runtime.GOOS == "darwin" {
		return strings.ToLower(clean)
	}
	return clean
}

func (n *Node) loadLibraryRootMap(ctx context.Context) (map[libraryRootKey]storage.LibraryRoot, map[identity.LibraryID]bool) {
	libs, err := n.store.ListLibraries(ctx)
	if err != nil {
		return nil, nil
	}
	roots := make(map[libraryRootKey]storage.LibraryRoot, len(libs))
	userLibs := make(map[identity.LibraryID]bool, len(libs))
	for _, lib := range libs {
		if n.isOfflineCacheLibrary(lib) {
			continue
		}
		userLibs[lib.LibraryID] = true
		rs, err := n.store.ListLibraryRoots(ctx, lib.LibraryID)
		if err != nil {
			continue
		}
		for _, r := range rs {
			roots[libraryRootKey{libID: lib.LibraryID, rootKey: normRootKey(r.RootPath)}] = r
		}
	}
	return roots, userLibs
}

func classifyLocalFileUnavailable(available bool, fileRole string, libID identity.LibraryID, rootPath string, roots map[libraryRootKey]storage.LibraryRoot) string {
	if available || fileRole == identity.FileRoleOfflineCache {
		return UnavailableReasonNone
	}
	if r, ok := roots[libraryRootKey{libID: libID, rootKey: normRootKey(rootPath)}]; ok && r.Available {
		return UnavailableReasonMissing
	}
	return UnavailableReasonLibraryOffline
}

func classifyCatalogOfflineReason(localAvail bool, onlinePeers, offlinePeers int, localFiles []identity.MediaFile, roots map[libraryRootKey]storage.LibraryRoot) string {
	if localAvail || onlinePeers > 0 {
		return UnavailableReasonNone
	}
	hasOfflineRoot := false
	hasMissing := false
	for _, f := range localFiles {
		switch classifyLocalFileUnavailable(f.Available, f.FileRole, f.LibraryID, f.RootPath, roots) {
		case UnavailableReasonLibraryOffline:
			hasOfflineRoot = true
		case UnavailableReasonMissing:
			hasMissing = true
		}
	}
	if hasOfflineRoot {
		return UnavailableReasonLibraryOffline
	}
	if offlinePeers > 0 {
		return UnavailableReasonPeerOffline
	}
	if hasMissing {
		return UnavailableReasonMissing
	}
	return UnavailableReasonPeerOffline
}

// OfflineFilesSummary inspects unavailable local media_files rows across all
// non-offline-cache libraries and separates files missing from online folders
// from files living inside offline/unmounted library folders.
func (n *Node) OfflineFilesSummary(ctx context.Context) (OfflineFilesSummary, error) {
	roots, userLibs := n.loadLibraryRootMap(ctx)
	files, err := n.store.ListUnavailableMediaFiles(ctx, "")
	if err != nil {
		return OfflineFilesSummary{}, err
	}
	sum := OfflineFilesSummary{}
	missingWorks := map[identity.MediaID]bool{}
	for _, mf := range files {
		if !userLibs[mf.LibraryID] {
			continue
		}
		switch classifyLocalFileUnavailable(mf.Available, mf.FileRole, mf.LibraryID, mf.RootPath, roots) {
		case UnavailableReasonMissing:
			sum.MissingFileCount++
			if sum.MissingByLibrary == nil {
				sum.MissingByLibrary = map[identity.LibraryID]int{}
			}
			sum.MissingByLibrary[mf.LibraryID]++
			missingWorks[mf.MediaID] = true
		case UnavailableReasonLibraryOffline:
			sum.OfflineRootFileCount++
			if sum.OfflineRootByLibrary == nil {
				sum.OfflineRootByLibrary = map[identity.LibraryID]int{}
			}
			sum.OfflineRootByLibrary[mf.LibraryID]++
		}
	}
	if len(missingWorks) > 0 {
		sum.MissingMediaIDs = make([]identity.MediaID, 0, len(missingWorks))
		for mid := range missingWorks {
			sum.MissingMediaIDs = append(sum.MissingMediaIDs, mid)
		}
		sort.Slice(sum.MissingMediaIDs, func(i, j int) bool {
			return sum.MissingMediaIDs[i] < sum.MissingMediaIDs[j]
		})
	}
	return sum, nil
}

// ListMissingWorksPage returns a paginated slice of works that have at least
// one missing local file inside an online library folder.
func (n *Node) ListMissingWorksPage(ctx context.Context, page, pageSize int) (CatalogSummaryPage, error) {
	return n.ListMissingWorksPageForLibrary(ctx, "", page, pageSize)
}

// ListMissingWorksPageForLibrary returns a paginated slice of works that have
// at least one missing local file inside an online folder of libraryID (or any
// user library when libraryID is empty).
func (n *Node) ListMissingWorksPageForLibrary(ctx context.Context, libraryID identity.LibraryID, page, pageSize int) (CatalogSummaryPage, error) {
	if page < 1 {
		page = 1
	}
	if pageSize <= 0 || pageSize > 100 {
		pageSize = 24
	}
	ids, err := n.missingWorkIDs(ctx, libraryID)
	if err != nil {
		return CatalogSummaryPage{}, err
	}
	total := len(ids)
	start := (page - 1) * pageSize
	if start >= total {
		return CatalogSummaryPage{Items: []CatalogSummary{}, Total: total, Page: page, Size: pageSize}, nil
	}
	end := start + pageSize
	if end > total {
		end = total
	}
	roots, _ := n.loadLibraryRootMap(ctx)
	items, err := n.hydrateLocalWorkSummaries(ctx, ids[start:end], roots)
	if err != nil {
		return CatalogSummaryPage{}, err
	}
	return CatalogSummaryPage{
		Items: items,
		Total: total,
		Page:  page,
		Size:  pageSize,
	}, nil
}

// missingWorkIDs excludes unavailable mounts before library filtering and pagination.
func (n *Node) missingWorkIDs(ctx context.Context, libraryID identity.LibraryID) ([]identity.MediaID, error) {
	if libraryID == "" {
		sum, err := n.OfflineFilesSummary(ctx)
		return sum.MissingMediaIDs, err
	}
	roots, userLibs := n.loadLibraryRootMap(ctx)
	files, err := n.store.ListUnavailableMediaFiles(ctx, libraryID)
	if err != nil {
		return nil, err
	}
	seen := map[identity.MediaID]bool{}
	var ids []identity.MediaID
	for _, mf := range files {
		if !userLibs[mf.LibraryID] || seen[mf.MediaID] {
			continue
		}
		if classifyLocalFileUnavailable(mf.Available, mf.FileRole, mf.LibraryID, mf.RootPath, roots) == UnavailableReasonMissing {
			seen[mf.MediaID] = true
			ids = append(ids, mf.MediaID)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids, nil
}

// hydrateLocalWorkSummaries loads only the requested works from local storage.
func (n *Node) hydrateLocalWorkSummaries(ctx context.Context, ids []identity.MediaID, roots map[libraryRootKey]storage.LibraryRoot) ([]CatalogSummary, error) {
	if len(ids) == 0 {
		return []CatalogSummary{}, nil
	}
	works, err := n.store.ListWorksByIDs(ctx, ids)
	if err != nil {
		return nil, err
	}
	out := make([]CatalogSummary, 0, len(ids))
	for _, mid := range ids {
		w := works[mid]
		eds, _ := n.store.ListEditions(ctx, mid)
		fav, _ := n.store.GetFavorite(ctx, mid)
		rel, _ := n.store.GetWorkRelations(ctx, mid)
		files, _ := n.store.ListMediaFiles(ctx, mid)
		localAvail := false
		var codec string
		var hasAV1 bool
		for _, mf := range files {
			if mf.Available {
				localAvail = true
				c := strings.ToLower(strings.TrimSpace(mf.VideoCodec))
				if codec == "" && c != "" {
					codec = c
				}
				if c == "av1" || c == "av01" {
					hasAV1 = true
					codec = "av1"
				}
			}
		}
		title := w.Title
		if title == "" {
			title = w.Code
		}
		out = append(out, CatalogSummary{
			MediaID:          mid,
			Namespace:        w.Namespace,
			Code:             w.Code,
			Title:            title,
			StudioName:       rel.StudioName,
			CoverAsset:       w.CoverAsset,
			LocalAvailable:   localAvail,
			OfflineReason:    classifyCatalogOfflineReason(localAvail, 0, 0, files, roots),
			EditionCount:     len(eds),
			PartCount:        maxPartCount(eds, files),
			Favored:          fav.Favored,
			Rating:           fav.Rating,
			MetadataRevision: w.MetadataRevision,
			VideoCodec:       codec,
			HasAV1:           hasAV1,
			UpdatedAt:        w.UpdatedAt,
		})
	}
	return out, nil
}

// PruneMissingFiles removes stale media_files records (and marks emptied local
// catalog entries deleted and emptied editions soft-deleted) for unavailable
// files whose library folder is online/healthy and whose file is verified absent
// on disk via os.Stat.
// Inputs: ctx, optional libraryID (empty for all user libraries), and optional
// fileIDs (empty for all unavailable files in scope).
// Returns: PruneMissingFilesResult with removed, restored, and skipped counts.
// Side effects: never deletes files on disk; restores available = 1 if a file
// has reappeared; emits sync_file_tombstone for synced files confirmed absent
// and wakes peers; preserves works metadata, locks, and userdata.db records.
func (n *Node) PruneMissingFiles(ctx context.Context, libraryID identity.LibraryID, fileIDs []identity.FileID) (PruneMissingFilesResult, error) {
	if libraryID != "" && !identity.ValidID(string(libraryID)) {
		return PruneMissingFilesResult{}, fmt.Errorf("core: invalid libraryId %q", libraryID)
	}
	roots, userLibs := n.loadLibraryRootMap(ctx)
	if libraryID != "" && !userLibs[libraryID] {
		return PruneMissingFilesResult{}, fmt.Errorf("core: library %q is not a user library", libraryID)
	}

	var candidates []storage.SyncMediaFile
	if len(fileIDs) > 0 {
		seen := make(map[identity.FileID]bool, len(fileIDs))
		for _, fid := range fileIDs {
			if fid == "" || seen[fid] {
				continue
			}
			seen[fid] = true
			mf, err := n.store.GetSyncMediaFile(ctx, fid)
			if errors.Is(err, sql.ErrNoRows) {
				continue
			}
			if err != nil {
				return PruneMissingFilesResult{}, err
			}
			if libraryID != "" && mf.LibraryID != libraryID {
				continue
			}
			if !userLibs[mf.LibraryID] || mf.Available || mf.FileRole == identity.FileRoleOfflineCache {
				continue
			}
			candidates = append(candidates, mf)
		}
	} else {
		list, err := n.store.ListUnavailableMediaFiles(ctx, libraryID)
		if err != nil {
			return PruneMissingFilesResult{}, err
		}
		for _, mf := range list {
			if userLibs[mf.LibraryID] {
				candidates = append(candidates, mf)
			}
		}
	}

	var res PruneMissingFilesResult
	if len(candidates) == 0 {
		return res, nil
	}

	byLib := map[identity.LibraryID][]storage.SyncMediaFile{}
	for _, mf := range candidates {
		byLib[mf.LibraryID] = append(byLib[mf.LibraryID], mf)
	}
	libIDs := make([]identity.LibraryID, 0, len(byLib))
	for lid := range byLib {
		libIDs = append(libIDs, lid)
	}
	sort.Slice(libIDs, func(i, j int) bool { return libIDs[i] < libIDs[j] })

	for _, lid := range libIDs {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		if err := n.pruneMissingForLibrary(ctx, lid, byLib[lid], roots, &res); err != nil {
			return res, err
		}
	}
	if res.RemovedCount > 0 || res.RestoredCount > 0 {
		n.notify()
	}
	return res, nil
}

func (n *Node) pruneMissingForLibrary(
	ctx context.Context,
	libID identity.LibraryID,
	files []storage.SyncMediaFile,
	roots map[libraryRootKey]storage.LibraryRoot,
	res *PruneMissingFilesResult,
) error {
	lk := n.libraryScanLock(libID)
	lk.Lock()
	defer lk.Unlock()

	byRoot := map[string][]storage.SyncMediaFile{}
	for _, mf := range files {
		rk := normRootKey(mf.RootPath)
		byRoot[rk] = append(byRoot[rk], mf)
	}
	rootKeys := make([]string, 0, len(byRoot))
	for rk := range byRoot {
		rootKeys = append(rootKeys, rk)
	}
	sort.Strings(rootKeys)

	availByRoot := map[string]int{}
	if allLibFiles, err := n.store.ListLibrarySyncFiles(ctx, libID); err == nil {
		for _, sf := range allLibFiles {
			if sf.Available {
				availByRoot[normRootKey(sf.RootPath)]++
			}
		}
	}

	type edKey struct {
		mid identity.MediaID
		eid identity.EditionID
	}
	touchedEditions := map[edKey]bool{}
	tombstoned := false
	nowFn := func() time.Time {
		if n.clock != nil {
			return n.clock().UTC()
		}
		return time.Now().UTC()
	}

	for _, rk := range rootKeys {
		group := byRoot[rk]
		root, hasRoot := roots[libraryRootKey{libID: libID, rootKey: rk}]
		if !hasRoot || !root.Available {
			res.SkippedOfflineRootCount += len(group)
			continue
		}
		cleanRoot := filepath.Clean(root.RootPath)
		health := safefs.CheckRootHealth(cleanRoot, root.RootToken, availByRoot[rk])
		if !health.Healthy {
			res.SkippedOfflineRootCount += len(group)
			continue
		}

		for _, mf := range group {
			if err := ctx.Err(); err != nil {
				return err
			}
			fresh, ferr := n.store.GetSyncMediaFile(ctx, mf.FileID)
			if ferr != nil || fresh.Available || fresh.FileRole == identity.FileRoleOfflineCache {
				continue
			}
			mf = fresh
			absPath, err := safefs.PathWithinRoot(cleanRoot, filepath.Join(cleanRoot, filepath.FromSlash(mf.RelPath)))
			if err != nil {
				res.SkippedOtherCount++
				continue
			}
			st, statErr := os.Stat(absPath)
			if statErr == nil && !st.IsDir() {
				if uerr := n.store.UpdateMediaFileMissingState(ctx, mf.FileID, 0, ""); uerr != nil {
					res.SkippedOtherCount++
					res.Errors = append(res.Errors, storage.RedactLog(uerr.Error()))
					continue
				}
				if serr := n.store.SetMediaFileAvailable(ctx, mf.FileID, true); serr != nil {
					res.SkippedOtherCount++
					res.Errors = append(res.Errors, storage.RedactLog(serr.Error()))
					continue
				}
				res.RestoredCount++
				continue
			}
			if !errors.Is(statErr, os.ErrNotExist) {
				res.SkippedOtherCount++
				if statErr != nil {
					res.Errors = append(res.Errors, storage.RedactLog(statErr.Error()))
				}
				continue
			}

			if derr := n.store.DeleteMediaFile(ctx, mf.FileID); derr != nil {
				res.SkippedOtherCount++
				res.Errors = append(res.Errors, storage.RedactLog(derr.Error()))
				continue
			}
			if mf.SyncFileID != "" {
				existingTomb, hasTomb, terr := n.store.GetSyncFileTombstone(ctx, libID, mf.SyncFileID)
				if terr == nil && (!hasTomb || mf.ContentRev >= existingTomb.DeletedRev) {
					minRev := mf.ContentRev
					if mf.PathRev > minRev {
						minRev = mf.PathRev
					}
					if hasTomb && existingTomb.DeletedRev > minRev {
						minRev = existingTomb.DeletedRev
					}
					if delRev, lerr := n.store.NextLamport(ctx, minRev); lerr == nil {
						if _, uerr := n.store.UpsertSyncFileTombstone(ctx, storage.SyncFileTombstone{
							LibraryID:       libID,
							SyncFileID:      mf.SyncFileID,
							MediaID:         mf.MediaID,
							EditionID:       mf.EditionID,
							LastRelPath:     filepath.ToSlash(filepath.Clean(mf.RelPath)),
							LastContentHash: mf.ContentHash,
							DeletedRev:      delRev,
							DeletedNode:     n.store.LocalNode(),
							DeletedAt:       nowFn(),
						}, true); uerr == nil {
							tombstoned = true
						}
					}
				}
			}
			if mf.EditionID != "" {
				touchedEditions[edKey{mid: mf.MediaID, eid: mf.EditionID}] = true
			}
			res.RemovedCount++
		}
	}

	// Soft-delete editions left with zero remaining media files.
	filesByMedia := map[identity.MediaID][]identity.MediaFile{}
	for ek := range touchedEditions {
		rem, ok := filesByMedia[ek.mid]
		if !ok {
			rem, _ = n.store.ListMediaFiles(ctx, ek.mid)
			filesByMedia[ek.mid] = rem
		}
		hasFile := false
		for _, f := range rem {
			if f.EditionID == ek.eid {
				hasFile = true
				break
			}
		}
		if !hasFile {
			_ = n.store.SoftDeleteEdition(ctx, ek.eid)
		}
	}
	if tombstoned && n.peersync != nil {
		n.peersync.NotifyPeers(ctx, libID, "file")
	}
	return nil
}
