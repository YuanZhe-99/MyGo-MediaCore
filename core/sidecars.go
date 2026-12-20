package core

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/nfo"
	"github.com/YuanZhe-99/MyGo-MediaCore/safefs"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

func buildWorkNFO(detail WorkDetail, primary identity.MediaFile) nfo.Metadata {
	perfs := make([]nfo.Performer, 0, len(detail.Relations.Performers))
	for _, p := range detail.Relations.Performers {
		perfs = append(perfs, nfo.Performer{Name: p.Name})
	}
	tags := make([]string, 0, len(detail.Relations.Tags))
	for _, t := range detail.Relations.Tags {
		tags = append(tags, t.Name)
	}
	return nfo.Metadata{
		Namespace:      detail.Work.Namespace,
		Code:           detail.Work.Code,
		Title:          detail.Work.Title,
		Studio:         detail.Relations.StudioName,
		Series:         detail.Relations.SeriesName,
		ReleaseDate:    detail.Work.ReleaseDate,
		Synopsis:       detail.Work.Synopsis,
		RuntimeMinutes: int(primary.DurationMs / 60000),
		Rating:         float64(detail.Favorite.Rating),
		Performers:     perfs,
		Tags:           tags,
	}
}

func pickPrimaryLibraryFile(files []identity.MediaFile, libraryID identity.LibraryID) (identity.MediaFile, bool) {
	var best identity.MediaFile
	found := false
	for _, f := range files {
		if f.LibraryID != libraryID || !f.Available || f.FileRole == identity.FileRoleOfflineCache {
			continue
		}
		if !found {
			best = f
			found = true
			continue
		}
		fHasPart := f.PartNumber > 0
		bHasPart := best.PartNumber > 0
		switch {
		case fHasPart && !bHasPart:
			best = f
		case fHasPart && bHasPart && f.PartNumber < best.PartNumber:
			best = f
		case f.PartNumber == best.PartNumber && f.FileID < best.FileID:
			best = f
		}
	}
	return best, found
}

// SyncWorkSidecars writes sidecar .nfo and companion cover files beside mediaID's
// primary local file in every formally-organized library (ModeOrganize with
// OrganizeConfirmed) containing it, then removes the <dataDir>/assets/ cover
// copy once verified by size and SHA-256 across all referencing works and
// unreferenced by any index-only library or entity (performer/studio).
// Inputs: ctx and mediaID.
// Returns: true if at least one library sidecar was written or verified, plus any error.
// Side effects: atomically writes <stem>.nfo and <stem>-poster.<ext>, records
// them with the watcher to suppress feedback rescans, removes stale
// <stem>-poster.<otherExt> siblings when replacing a cover extension, and
// deletes the verified <dataDir>/assets/ copy when no longer needed.
func (n *Node) SyncWorkSidecars(ctx context.Context, mediaID identity.MediaID) (bool, error) {
	detail, err := n.GetWorkDetail(ctx, mediaID)
	if err != nil {
		return false, err
	}
	libs, err := n.store.ListLibraries(ctx)
	if err != nil {
		return false, err
	}
	orgLibs := make(map[identity.LibraryID]storage.Library, len(libs))
	for _, l := range libs {
		if l.SidecarsInLibrary() && !n.isOfflineCacheLibrary(l) {
			orgLibs[l.LibraryID] = l
		}
	}
	if len(orgLibs) == 0 {
		return false, nil
	}

	seenLib := map[identity.LibraryID]bool{}
	var targetLibs []storage.Library
	for _, f := range detail.Files {
		if !f.Available || f.FileRole == identity.FileRoleOfflineCache || seenLib[f.LibraryID] {
			continue
		}
		if lib, ok := orgLibs[f.LibraryID]; ok {
			seenLib[f.LibraryID] = true
			targetLibs = append(targetLibs, lib)
		}
	}
	if len(targetLibs) == 0 {
		return false, nil
	}

	var srcCoverPath, srcCoverHash string
	var srcCoverSize int64
	assetName := strings.TrimSpace(detail.Work.CoverAsset)
	if assetName != "" {
		if p, perr := n.store.ResolveAssetPath(ctx, assetName); perr == nil {
			if h, sz, herr := hashAndSizeFile(ctx, p); herr == nil {
				srcCoverPath = p
				srcCoverHash = h
				srcCoverSize = sz
			}
		}
	}

	syncedAny := false
	var firstErr error
	for _, lib := range targetLibs {
		if err := n.syncWorkSidecarsInLibrary(ctx, detail, lib, assetName, srcCoverPath, srcCoverHash, srcCoverSize); err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		syncedAny = true
	}
	if firstErr == nil && assetName != "" && srcCoverHash != "" {
		n.pruneAssetFromCacheIfMigrated(ctx, assetName, srcCoverHash, srcCoverSize)
	}
	return syncedAny, firstErr
}

// SyncLibrarySidecars runs SyncWorkSidecars for every work in libraryID when it
// has formally entered Organize mode.
// Returns: count of works whose sidecars synced cleanly, plus any listing error.
func (n *Node) SyncLibrarySidecars(ctx context.Context, libraryID identity.LibraryID) (int, error) {
	lib, err := n.store.GetLibrary(ctx, libraryID)
	if err != nil {
		return 0, err
	}
	if !lib.SidecarsInLibrary() || n.isOfflineCacheLibrary(lib) {
		return 0, nil
	}
	ids, err := n.store.ListLibraryMediaIDs(ctx, libraryID)
	if err != nil {
		return 0, err
	}
	synced := 0
	for _, mid := range ids {
		if err := ctx.Err(); err != nil {
			return synced, err
		}
		if ok, serr := n.SyncWorkSidecars(ctx, mid); serr == nil && ok {
			synced++
		}
	}
	return synced, nil
}

func (n *Node) syncWorkSidecarsInLibrary(
	ctx context.Context,
	detail WorkDetail,
	lib storage.Library,
	assetName, srcCoverPath, srcCoverHash string,
	srcCoverSize int64,
) error {
	primary, ok := pickPrimaryLibraryFile(detail.Files, lib.LibraryID)
	if !ok {
		return nil
	}
	videoAbs, _, err := n.ResolveLocalStreamFile(ctx, primary.FileID)
	if err != nil {
		return err
	}
	rootPath := primary.RootPath
	if rootPath == "" && len(lib.Roots) > 0 {
		rootPath = lib.Roots[0]
	}
	stemPath := strings.TrimSuffix(videoAbs, filepath.Ext(videoAbs))
	nfoPath := stemPath + ".nfo"
	if rootPath != "" {
		if _, perr := safefs.PathWithinRoot(rootPath, nfoPath); perr != nil {
			return perr
		}
	}
	meta := buildWorkNFO(detail, primary)
	if err := nfo.WriteFileAtomic(nfoPath, meta, true); err != nil {
		return err
	}
	if n.watcher != nil {
		n.watcher.RecordKnown(nfoPath)
	}

	if srcCoverPath != "" && srcCoverHash != "" {
		ext := coverSidecarExt(assetName, srcCoverPath)
		dstCover := stemPath + "-poster" + ext
		if rootPath != "" {
			if _, perr := safefs.PathWithinRoot(rootPath, dstCover); perr != nil {
				return perr
			}
		}
		if err := writeAndVerifyCover(ctx, srcCoverPath, dstCover, srcCoverHash, srcCoverSize); err != nil {
			return err
		}
		// Remove stale <stem>-poster.<otherExt> siblings so FindCompanionCover
		// picks the newly written extension (e.g. .png replacing .jpg).
		for _, other := range []string{".jpg", ".jpeg", ".png", ".webp"} {
			if other == ext {
				continue
			}
			stale := stemPath + "-poster" + other
			if rootPath != "" {
				if _, perr := safefs.PathWithinRoot(rootPath, stale); perr != nil {
					continue
				}
			}
			_ = os.Remove(stale)
		}
		if n.watcher != nil {
			n.watcher.RecordKnown(dstCover)
		}
	}
	return nil
}

func coverSidecarExt(assetName, srcPath string) string {
	switch ext := strings.ToLower(filepath.Ext(assetName)); ext {
	case ".jpg", ".jpeg", ".png", ".webp":
		return ext
	}
	switch ext := strings.ToLower(filepath.Ext(srcPath)); ext {
	case ".jpg", ".jpeg", ".png", ".webp":
		return ext
	}
	f, err := os.Open(srcPath)
	if err != nil {
		return ".jpg"
	}
	defer f.Close()
	var hdr [12]byte
	n, _ := io.ReadFull(f, hdr[:])
	if n >= 8 && bytes.Equal(hdr[:8], []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'}) {
		return ".png"
	}
	if n >= 12 && string(hdr[:4]) == "RIFF" && string(hdr[8:12]) == "WEBP" {
		return ".webp"
	}
	return ".jpg"
}

func hashAndSizeFile(ctx context.Context, path string) (string, int64, error) {
	info, err := os.Stat(path)
	if err != nil {
		return "", 0, err
	}
	if info.IsDir() {
		return "", 0, os.ErrNotExist
	}
	h, err := safefs.HashFile(ctx, path)
	if err != nil {
		return "", 0, err
	}
	return strings.ToLower(h), info.Size(), nil
}

func writeAndVerifyCover(ctx context.Context, srcPath, dstPath, wantHash string, wantSize int64) error {
	srcInfo, err := os.Stat(srcPath)
	if err != nil {
		return err
	}
	if dstInfo, derr := os.Stat(dstPath); derr == nil && !dstInfo.IsDir() {
		if os.SameFile(srcInfo, dstInfo) {
			return nil
		}
		if dstInfo.Size() == wantSize {
			if gotHash, herr := safefs.HashFile(ctx, dstPath); herr == nil && strings.EqualFold(gotHash, wantHash) {
				return nil
			}
		}
	}

	in, err := os.Open(srcPath)
	if err != nil {
		return err
	}
	defer in.Close()

	dir := filepath.Dir(dstPath)
	tmp, tmpPath, err := safefs.CreateTempExclusive(dir, domain.Hidden("cover-"))
	if err != nil {
		return err
	}
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()
	h := sha256.New()
	written, err := io.Copy(io.MultiWriter(tmp, h), in)
	if err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if written != wantSize || !strings.EqualFold(hex.EncodeToString(h.Sum(nil)), wantHash) {
		return errors.New("core: cover copy digest mismatch before commit")
	}
	if err := os.Rename(tmpPath, dstPath); err != nil {
		return err
	}
	cleanupTmp = false

	// Re-read committed destination from disk to verify bytes before any caller prunes assets/.
	gotHash, gotSize, err := hashAndSizeFile(ctx, dstPath)
	if err != nil {
		return err
	}
	if gotSize != wantSize || !strings.EqualFold(gotHash, wantHash) {
		return errors.New("core: committed cover digest verification failed")
	}
	return nil
}

func (n *Node) pruneAssetFromCacheIfMigrated(ctx context.Context, assetName, wantHash string, wantSize int64) {
	assetsDir := n.store.AssetsDir()
	assetAbs, err := safefs.PathWithinRoot(assetsDir, filepath.Join(assetsDir, assetName))
	if err != nil {
		return
	}
	info, err := os.Stat(assetAbs)
	if err != nil || info.IsDir() {
		return
	}
	if info.Size() != wantSize {
		return
	}
	cacheHash, err := safefs.HashFile(ctx, assetAbs)
	if err != nil || !strings.EqualFold(cacheHash, wantHash) {
		return
	}
	needs, err := n.store.AssetNeedsLocalCache(ctx, assetName)
	if err != nil || needs {
		return
	}
	mids, err := n.store.ListWorkIDsByCoverAsset(ctx, assetName)
	if err != nil || len(mids) == 0 {
		return
	}
	libs, err := n.store.ListLibraries(ctx)
	if err != nil {
		return
	}
	orgLibs := map[identity.LibraryID]storage.Library{}
	for _, l := range libs {
		if l.SidecarsInLibrary() && !n.isOfflineCacheLibrary(l) {
			orgLibs[l.LibraryID] = l
		}
	}
	// Verify every referencing work has a matching verified companion cover in
	// every formally-organized library where it lives.
	for _, mid := range mids {
		files, ferr := n.store.ListMediaFiles(ctx, mid)
		if ferr != nil {
			return
		}
		libSeen := map[identity.LibraryID]bool{}
		for _, f := range files {
			if !f.Available || f.FileRole == identity.FileRoleOfflineCache || libSeen[f.LibraryID] {
				continue
			}
			lib, ok := orgLibs[f.LibraryID]
			if !ok {
				return
			}
			libSeen[f.LibraryID] = true
			primary, pok := pickPrimaryLibraryFile(files, lib.LibraryID)
			if !pok {
				return
			}
			videoAbs, perr := safefs.PathWithinRoot(primary.RootPath, filepath.Join(primary.RootPath, filepath.FromSlash(primary.RelPath)))
			if perr != nil {
				return
			}
			coverPath := nfo.FindCompanionCover(videoAbs, primary.RootPath)
			if coverPath == "" {
				return
			}
			gh, gs, herr := hashAndSizeFile(ctx, coverPath)
			if herr != nil || gs != wantSize || !strings.EqualFold(gh, wantHash) {
				return
			}
		}
		if len(libSeen) == 0 {
			return
		}
	}
	_ = os.Remove(assetAbs)
}
