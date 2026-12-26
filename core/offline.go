package core

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/resolver"
	"github.com/YuanZhe-99/MyGo-MediaCore/safefs"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// MobileCacheStats reports disk usage of on-demand covers and offline media.
type MobileCacheStats struct {
	CoverBytes   int64 `json:"coverBytes"`
	OfflineBytes int64 `json:"offlineBytes"`
	TotalBytes   int64 `json:"totalBytes"`
	OfflineFiles int   `json:"offlineFiles"`
}

// SaveWorkOffline downloads an authorized remote file for mediaID over pinned
// mutual TLS 1.3 into <dataDir>/cache/offline/<fileID>.<ext>, verifies SHA-256
// against the source node's digest (when provided) and size, and registers it
// locally so playback works even when all PCs are offline.
func (n *Node) SaveWorkOffline(ctx context.Context, mediaID identity.MediaID) (string, error) {
	return n.SaveEditionOffline(ctx, mediaID, "")
}

// offlineSources protects remote source probes while keeping local-only lookups passive.
func (n *Node) offlineSources(ctx context.Context, mediaID identity.MediaID, editionID identity.EditionID) ([]resolver.Candidate, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ids, err := n.store.ListPeerNodesForMedia(ctx, mediaID)
	if err != nil {
		return nil, err
	}
	for _, id := range ids {
		p, err := n.store.GetPairedPeer(ctx, id)
		if err != nil || !p.Online || len(peer.PeerCandidates(p)) == 0 {
			continue
		}
		task, finish, ok := n.BeginNetworkTask(ctx, "offline-sources")
		defer finish()
		if !ok {
			return nil, task.Err()
		}
		ctx = task
		break
	}
	cands, err := n.ResolvePlaybackSources(ctx, mediaID, editionID, "best")
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return cands, err
}

// offlineDetail allows a remote metadata fallback without retaining the file stream.
func (n *Node) offlineDetail(ctx context.Context, mediaID identity.MediaID) (WorkDetail, error) {
	ctx, finish, ok := n.BeginNetworkTask(ctx, "offline-detail")
	defer finish()
	if !ok {
		return WorkDetail{}, ctx.Err()
	}
	// Preserve the existing fallback to the media ID when metadata is unavailable.
	det, _ := n.GetWorkDetail(ctx, mediaID)
	return det, ctx.Err()
}

// SaveEditionOffline downloads an authorized remote file for (mediaID, editionID)
// (or the best ranked edition when editionID is empty), preserving its real
// container extension and verifying its SHA-256 digest against the source node.
func (n *Node) SaveEditionOffline(ctx context.Context, mediaID identity.MediaID, editionID identity.EditionID) (string, error) {
	cands, err := n.offlineSources(ctx, mediaID, editionID)
	if err != nil {
		return "", err
	}
	if len(cands) == 0 {
		return "", errors.New("core: no online playback source available for offline download")
	}
	var chosen *struct {
		peerRec   storage.PairedPeer
		fileID    identity.FileID
		edID      identity.EditionID
		edLabel   string
		cutKind   string
		codec     string
		container string
		durMs     int64
	}
	for _, c := range cands {
		if c.IsLocal {
			abs, _, err := n.ResolveLocalStreamFile(ctx, c.FileID)
			if err == nil {
				return abs, nil
			}
			continue
		}
		p, err := n.store.GetPairedPeer(ctx, c.NodeID)
		paths := peer.PeerCandidates(p)
		if err != nil || !p.Online || len(paths) == 0 {
			continue
		}
		p.Address = paths[0].Addr
		chosen = &struct {
			peerRec   storage.PairedPeer
			fileID    identity.FileID
			edID      identity.EditionID
			edLabel   string
			cutKind   string
			codec     string
			container string
			durMs     int64
		}{p, c.FileID, c.EditionID, c.EditionLabel, c.CutKind, c.VideoCodec, c.Container, c.DurationMs}
		break
	}
	if chosen == nil {
		return "", errors.New("core: no reachable remote PC for offline download")
	}

	offlineDir := filepath.Join(n.dir, "cache", "offline")
	if err := os.MkdirAll(offlineDir, 0o700); err != nil {
		return "", err
	}
	cli := peer.NewPeerStreamingHTTPClient(n.PeerIdentity(), chosen.peerRec, n.networkManager(), 30*time.Second)
	defer cli.CloseIdleConnections()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+chosen.peerRec.Address+"/peer/v1/files/"+string(chosen.fileID)+"/stream", nil)
	if err != nil {
		return "", err
	}
	resp, err := n.openOfflineStream(req, cli)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
		return "", fmt.Errorf("core: offline download HTTP %d", resp.StatusCode)
	}

	container := normalizeContainerExt(chosen.container)
	if hdrC := normalizeContainerExt(resp.Header.Get(domain.Header("Container"))); hdrC != "" {
		container = hdrC
	}
	if container == "" {
		container = containerFromContentType(resp.Header.Get("Content-Type"))
	}
	if container == "" {
		container = "mp4"
	}
	relName := string(chosen.fileID) + "." + container
	dstPath := filepath.Join(offlineDir, relName)
	tmpFile, tmpPath, err := safefs.CreateTempExclusive(offlineDir, relName+".part-")
	if err != nil {
		return "", err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	h := sha256.New()
	written, copyErr := io.Copy(io.MultiWriter(tmpFile, h), resp.Body)
	_ = resp.Body.Close()
	syncErr := tmpFile.Sync()
	closeErr := tmpFile.Close()
	if written == 0 && copyErr == nil {
		copyErr = io.ErrUnexpectedEOF
	}
	if err := errors.Join(copyErr, syncErr, closeErr); err != nil {
		return "", fmt.Errorf("core: offline write failed (bytes=%d): %w", written, err)
	}
	if resp.ContentLength > 0 && written != resp.ContentLength {
		return "", fmt.Errorf("core: offline download truncated (got %d, want %d bytes)", written, resp.ContentLength)
	}
	sumHex := hex.EncodeToString(h.Sum(nil))
	if wantSHA := strings.TrimSpace(resp.Header.Get(domain.Header("SHA256"))); wantSHA != "" && !strings.EqualFold(sumHex, wantSHA) {
		return "", fmt.Errorf("core: offline download SHA-256 mismatch (got %s, want %s)", sumHex, wantSHA)
	}
	det, err := n.offlineDetail(ctx, mediaID)
	if err != nil {
		return "", err
	}
	// Replace any prior cached copy of this exact FileID only after verification.
	_ = os.Remove(dstPath)
	if _, _, err := safefs.MoveNoOverwrite(ctx, tmpPath, dstPath, sumHex, false); err != nil {
		return "", err
	}
	cleanup = false
	st, _ := os.Stat(dstPath)
	var mtimeNs int64
	if st != nil {
		mtimeNs = st.ModTime().UnixNano()
	}

	// Ensure an "Offline Cache" library exists pointing at offlineDir.
	offLib, err := n.EnsureOfflineLibrary(ctx, offlineDir)
	if err != nil {
		return "", err
	}
	code := det.Work.Code
	if code == "" {
		code = string(mediaID)[:8]
	}
	ns := det.Work.Namespace
	if ns == "" {
		ns = identity.NamespaceStandard
	}
	wk, err := n.store.UpsertWork(ctx, storage.WorkMetadataUpdate{
		MediaID: mediaID, Namespace: ns, Code: code, Title: det.Work.Title, Source: storage.SourceImport,
	})
	if err != nil {
		return "", err
	}
	ed, err := n.store.AddEdition(ctx, identity.Edition{
		EditionID: chosen.edID, MediaID: mediaID, Label: chosen.edLabel, CutKind: chosen.cutKind, DurationMs: chosen.durMs,
	})
	if err != nil {
		return "", err
	}
	if _, err := n.store.AddMediaFile(ctx, identity.MediaFile{
		MediaID: mediaID, EditionID: ed.EditionID, LibraryID: offLib.LibraryID,
		RootPath: offlineDir, RelPath: relName, SizeBytes: written, MtimeNs: mtimeNs,
		ContentHash: sumHex, VideoCodec: chosen.codec, Container: container,
		DurationMs: chosen.durMs, OriginFileID: chosen.fileID, OriginNodeID: chosen.peerRec.NodeID,
		FileRole: identity.FileRoleOfflineCache, Available: true,
	}); err != nil {
		return "", err
	}
	_, _ = n.store.UpsertLocalCatalogEntry(ctx, mediaID, offLib.LibraryID, wk.Namespace, wk.Code, storage.AvailabilityAvailable, wk.MetadataRevision)
	n.notify()
	return dstPath, nil
}

func normalizeContainerExt(raw string) string {
	c := strings.TrimPrefix(strings.ToLower(strings.TrimSpace(raw)), ".")
	switch c {
	case "mp4", "mkv", "webm", "mov", "m4v", "ts", "m2ts", "avi", "wmv", "ogg", "ogv":
		return c
	case "matroska":
		return "mkv"
	default:
		return ""
	}
}

func containerFromContentType(ct string) string {
	ct = strings.ToLower(strings.TrimSpace(strings.Split(ct, ";")[0]))
	switch ct {
	case "video/x-matroska", "application/x-matroska":
		return "mkv"
	case "video/webm":
		return "webm"
	case "video/quicktime":
		return "mov"
	case "video/mp2t":
		return "ts"
	case "video/mp4", "video/x-m4v":
		return "mp4"
	case "video/x-msvideo":
		return "avi"
	default:
		return ""
	}
}

func (n *Node) findOfflineLibrary(ctx context.Context, offlineDir string) (storage.Library, bool, error) {
	libs, err := n.store.ListLibraries(ctx)
	if err != nil {
		return storage.Library{}, false, err
	}
	clean := filepath.Clean(offlineDir)
	for _, l := range libs {
		for _, r := range l.Roots {
			if filepath.Clean(r) == clean {
				return l, true, nil
			}
		}
	}
	return storage.Library{}, false, nil
}

func (n *Node) EnsureOfflineLibrary(ctx context.Context, offlineDir string) (storage.Library, error) {
	if lib, ok, err := n.findOfflineLibrary(ctx, offlineDir); err != nil {
		return storage.Library{}, err
	} else if ok {
		return lib, nil
	}
	return n.store.CreateLibrary(ctx, storage.Library{Name: "Offline Cache", Roots: []string{filepath.Clean(offlineDir)}})
}

// ReconcileOfflineCache removes Offline Cache database rows whose backing file
// was deleted from disk and syncs catalog.db availability accordingly.
func (n *Node) ReconcileOfflineCache(ctx context.Context) int {
	offlineDir := filepath.Join(n.dir, "cache", "offline")
	lib, ok, err := n.findOfflineLibrary(ctx, offlineDir)
	if err != nil || !ok {
		return 0
	}
	files, err := n.store.ListLibraryRootFiles(ctx, lib.LibraryID, offlineDir)
	if err != nil {
		return 0
	}
	removed := 0
	for _, f := range files {
		abs := filepath.Join(f.RootPath, filepath.FromSlash(f.RelPath))
		if _, err := os.Stat(abs); errors.Is(err, os.ErrNotExist) {
			if n.store.DeleteMediaFile(ctx, f.FileID) == nil {
				removed++
			}
		}
	}
	if removed > 0 {
		n.notify()
	}
	return removed
}

// MobileCacheUsage returns disk usage of cached remote covers and offline media.
func (n *Node) MobileCacheUsage() MobileCacheStats {
	var st MobileCacheStats
	st.CoverBytes, _ = dirBytes(filepath.Join(n.dir, "cache", "covers"))
	st.OfflineBytes, st.OfflineFiles = dirBytes(filepath.Join(n.dir, "cache", "offline"))
	st.TotalBytes = st.CoverBytes + st.OfflineBytes
	return st
}

// ClearMobileCache removes cached remote covers and optionally offline media
// files along with their registered media.db and catalog.db rows.
func (n *Node) ClearMobileCache(ctx context.Context, includeOffline bool) error {
	_ = os.RemoveAll(filepath.Join(n.dir, "cache", "covers"))
	if includeOffline {
		offlineDir := filepath.Join(n.dir, "cache", "offline")
		_ = os.RemoveAll(offlineDir)
		if lib, ok, err := n.findOfflineLibrary(ctx, offlineDir); err == nil && ok {
			if _, err := n.store.DeleteMediaFilesInLibrary(ctx, lib.LibraryID); err != nil {
				return err
			}
		}
	}
	n.notify()
	return nil
}

func dirBytes(dir string) (int64, int) {
	var total int64
	var count int
	_ = filepath.WalkDir(dir, func(_ string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if info, err := d.Info(); err == nil {
			total += info.Size()
			count++
		}
		return nil
	})
	return total, count
}
