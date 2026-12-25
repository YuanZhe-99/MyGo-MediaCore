// Package backup implements Media Core's selective multi-node backup protocol
// (all five modes: index_only, metadata_only, full, favorites, rule; resumable
// staging; rate limiting; SHA-256 verification before commit; non-mirror
// deletion safety; loop prevention; real remote media restore; and
// non-destructive restore drills) plus authorized, library-scoped, paginated
// bilateral userdata_oplog synchronization over mutual TLS 1.3.
package backup

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	_ "modernc.org/sqlite"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/probe"
	"github.com/YuanZhe-99/MyGo-MediaCore/safefs"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// ErrUserdataForbidden reports that user-data sync is not authorized for a peer.
var ErrUserdataForbidden = errors.New("backup: user-data sync permission denied")

// ErrBackupForbidden reports that the target peer denied backup permission.
var ErrBackupForbidden = errors.New("backup: backup permission denied")

// maxDrillDownloadBytes caps the size of a backup copy downloaded during an
// automated restore drill to keep drills bounded while still exercising full
// end-to-end reconstruction over mTLS.
const maxDrillDownloadBytes = 64 << 20

// RegisterPeerRoutes mounts the mTLS-authenticated backup receiver, live hash
// verification, remote backup restore download, index/metadata backup commit,
// and userdata op-log sync endpoints on srv.
func RegisterPeerRoutes(srv *peer.Server, store *storage.Store, resolveFileFn func(context.Context, identity.FileID) (string, string, error)) {
	RegisterPeerRoutesWithNotify(srv, store, resolveFileFn, nil)
}

// RegisterPeerRoutesWithNotify mounts the mTLS-authenticated backup and
// userdata op-log sync endpoints on srv, invoking onChanged whenever inbound
// userdata operations mutate local state so open UI views refresh immediately.
func RegisterPeerRoutesWithNotify(srv *peer.Server, store *storage.Store, resolveFileFn func(context.Context, identity.FileID) (string, string, error), onChanged func()) {
	r := &receiver{store: store, resolveFile: resolveFileFn, onChanged: onChanged}
	srv.HandleAuthenticated("HEAD /peer/v1/backup/upload/{transferID}", r.handleUploadHead)
	srv.HandleAuthenticated("PUT /peer/v1/backup/upload/{transferID}", r.handleUploadChunk)
	srv.HandleAuthenticated("POST /peer/v1/backup/commit/{transferID}", r.handleCommit)
	srv.HandleAuthenticated("POST /peer/v1/backup/index", r.handleIndexBackup)
	srv.HandleAuthenticated("POST /peer/v1/backup/metadata/{transferID}", r.handleMetadataCommit)
	srv.HandleAuthenticated("GET /peer/v1/backup/verify/{fileID}", r.handleVerifyFile)
	srv.HandleAuthenticated("GET /peer/v1/backup/download/{fileID}", r.handleDownloadFile)
	srv.HandleAuthenticated("POST /peer/v1/backup/trash/{fileID}", r.handleTrashBackupFile)
	srv.HandleAuthenticated("GET /peer/v1/userdata/ops", r.handleUserdataOps)
	srv.HandleAuthenticated("POST /peer/v1/userdata/push", r.handleUserdataPush)
}

type receiver struct {
	store       *storage.Store
	resolveFile func(context.Context, identity.FileID) (string, string, error)
	onChanged   func()
}

func (r *receiver) findBackupTarget(ctx context.Context, caller identity.NodeID, requestedLib identity.LibraryID) (storage.Library, string, error) {
	libs, err := r.store.ListLibraries(ctx)
	if err != nil {
		return storage.Library{}, "", err
	}
	if requestedLib != "" {
		if !identity.ValidID(string(requestedLib)) {
			return storage.Library{}, "", errors.New("invalid targetLibraryId")
		}
		perm, err := r.store.GetPeerLibraryPermission(ctx, caller, requestedLib)
		if err != nil || !perm.CanBackup {
			return storage.Library{}, "", ErrBackupForbidden
		}
		for _, lib := range libs {
			if lib.LibraryID == requestedLib && len(lib.Roots) > 0 {
				return lib, filepath.Clean(lib.Roots[0]), nil
			}
		}
		return storage.Library{}, "", errors.New("requested target library not found")
	}
	for _, lib := range libs {
		perm, err := r.store.GetPeerLibraryPermission(ctx, caller, lib.LibraryID)
		if err == nil && perm.CanBackup && len(lib.Roots) > 0 {
			return lib, filepath.Clean(lib.Roots[0]), nil
		}
	}
	return storage.Library{}, "", ErrBackupForbidden
}

func stagingPath(root string, caller identity.NodeID, transferID string) (string, error) {
	if !identity.ValidID(transferID) {
		return "", errors.New("invalid transferId")
	}
	dir := filepath.Join(root, domain.Hidden("staging"), string(caller))
	if _, err := safefs.PathWithinRoot(root, dir); err != nil {
		return "", err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", err
	}
	return filepath.Join(dir, transferID+".part"), nil
}

func (r *receiver) handleUploadHead(w http.ResponseWriter, req *http.Request) {
	caller, ok := peer.CallerFromContext(req.Context())
	if !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	reqLib := identity.LibraryID(req.URL.Query().Get("targetLibraryId"))
	_, root, err := r.findBackupTarget(req.Context(), caller.NodeID, reqLib)
	if err != nil {
		http.Error(w, err.Error(), http.StatusForbidden)
		return
	}
	partPath, err := stagingPath(root, caller.NodeID, req.PathValue("transferID"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var offset int64
	if st, err := os.Stat(partPath); err == nil {
		offset = st.Size()
	}
	w.Header().Set(domain.Header("Offset"), strconv.FormatInt(offset, 10))
	w.WriteHeader(http.StatusOK)
}

func (r *receiver) handleUploadChunk(w http.ResponseWriter, req *http.Request) {
	caller, ok := peer.CallerFromContext(req.Context())
	if !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	reqLib := identity.LibraryID(req.URL.Query().Get("targetLibraryId"))
	_, root, err := r.findBackupTarget(req.Context(), caller.NodeID, reqLib)
	if err != nil {
		http.Error(w, err.Error(), http.StatusForbidden)
		return
	}
	partPath, err := stagingPath(root, caller.NodeID, req.PathValue("transferID"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	offset, err := strconv.ParseInt(strings.TrimSpace(req.Header.Get(domain.Header("Offset"))), 10, 64)
	if req.Header.Get(domain.Header("Offset")) != "" && (err != nil || offset < 0) {
		http.Error(w, "invalid offset", http.StatusBadRequest)
		return
	}
	var curSize int64
	if st, err := os.Stat(partPath); err == nil {
		curSize = st.Size()
	}
	if offset > curSize {
		http.Error(w, "offset exceeds staged size", http.StatusConflict)
		return
	}
	f, err := os.OpenFile(partPath, os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		http.Error(w, "staging open failed", http.StatusInternalServerError)
		return
	}
	defer f.Close()
	if offset < curSize {
		if err := f.Truncate(offset); err != nil {
			http.Error(w, "truncate failed", http.StatusInternalServerError)
			return
		}
	}
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		http.Error(w, "seek failed", http.StatusBadRequest)
		return
	}
	written, err := io.Copy(f, req.Body)
	if err != nil {
		http.Error(w, "write failed", http.StatusInternalServerError)
		return
	}
	if err := f.Sync(); err != nil {
		http.Error(w, "sync failed", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"offset": offset + written})
}

type commitRequest struct {
	TargetLibraryID identity.LibraryID `json:"targetLibraryId,omitempty"`
	MediaID         identity.MediaID   `json:"mediaId"`
	EditionID       identity.EditionID `json:"editionId"`
	OriginFileID    identity.FileID    `json:"originFileId"`
	Namespace       string             `json:"namespace"`
	Code            string             `json:"code"`
	Title           string             `json:"title"`
	EditionLabel    string             `json:"editionLabel"`
	CutKind         string             `json:"cutKind"`
	DurationMs      int64              `json:"durationMs"`
	VideoCodec      string             `json:"videoCodec"`
	AudioCodec      string             `json:"audioCodec"`
	Container       string             `json:"container"`
	Width           int                `json:"width"`
	Height          int                `json:"height"`
	FileName        string             `json:"fileName"`
	ExpectedSize    int64              `json:"expectedSize"`
	ExpectedHash    string             `json:"expectedHash"`
}

func isValidSHA256Hex(s string) bool {
	if len(s) != 64 {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

func sanitizePathSegment(raw, fallback string) string {
	var b strings.Builder
	for _, r := range strings.TrimSpace(raw) {
		if r < 0x20 || strings.ContainsRune(`<>:"/\|?*`, r) {
			b.WriteByte('_')
			continue
		}
		b.WriteRune(r)
	}
	out := strings.ReplaceAll(b.String(), "..", "_")
	out = strings.Trim(out, "._ ")
	if out == "" || out == "." || out == ".." {
		return fallback
	}
	upper := strings.ToUpper(out)
	switch upper {
	case "CON", "PRN", "AUX", "NUL",
		"COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8", "COM9",
		"LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9":
		out = "_" + out
	}
	if len(out) > 80 {
		out = out[:80]
	}
	return out
}

func (r *receiver) handleCommit(w http.ResponseWriter, req *http.Request) {
	caller, ok := peer.CallerFromContext(req.Context())
	if !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	var body commitRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, req.Body, 64<<10)).Decode(&body); err != nil {
		http.Error(w, "invalid commit payload", http.StatusBadRequest)
		return
	}
	if !identity.ValidID(string(body.MediaID)) || !identity.ValidID(string(body.EditionID)) || !identity.ValidID(string(body.OriginFileID)) {
		http.Error(w, "invalid mediaId, editionId, or originFileId", http.StatusBadRequest)
		return
	}
	if body.ExpectedSize < 0 || !isValidSHA256Hex(body.ExpectedHash) {
		http.Error(w, "invalid expectedSize or expectedHash", http.StatusBadRequest)
		return
	}
	lib, root, err := r.findBackupTarget(req.Context(), caller.NodeID, body.TargetLibraryID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusForbidden)
		return
	}
	transferID := req.PathValue("transferID")
	partPath, err := stagingPath(root, caller.NodeID, transferID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	st, err := os.Stat(partPath)
	if err != nil {
		http.Error(w, "staged file missing", http.StatusBadRequest)
		return
	}
	gotHash, err := probe.HashFile(req.Context(), partPath)
	if err != nil || st.Size() != body.ExpectedSize || !strings.EqualFold(gotHash, body.ExpectedHash) {
		_ = os.Remove(partPath)
		http.Error(w, "hash or size verification failed", http.StatusUnprocessableEntity)
		return
	}

	// Sanitize peer-supplied code & filename strictly and verify containment
	// inside <root>/Backups (including symlink escape checks).
	backupsRoot := filepath.Join(root, "Backups")
	if _, err := safefs.PathWithinRoot(root, backupsRoot); err != nil {
		http.Error(w, "backup root invalid", http.StatusInternalServerError)
		return
	}
	safeDir := sanitizePathSegment(body.Code, string(body.MediaID)[:8])
	rawBase := filepath.Base(strings.ReplaceAll(body.FileName, `\`, "/"))
	ext := strings.ToLower(filepath.Ext(rawBase))
	if ext == "" || len(ext) > 10 || strings.ContainsAny(ext, `/\:*?"<>|`) {
		ext = ".mp4"
		if body.Container != "" {
			ext = "." + sanitizePathSegment(body.Container, "mp4")
		}
	}
	stem := sanitizePathSegment(strings.TrimSuffix(rawBase, filepath.Ext(rawBase)), safeDir)
	safeName := stem + ext

	targetDir := filepath.Join(backupsRoot, safeDir)
	if _, err := safefs.PathWithinRoot(backupsRoot, targetDir); err != nil {
		http.Error(w, "invalid backup destination path", http.StatusBadRequest)
		return
	}
	if err := os.MkdirAll(targetDir, 0o755); err != nil {
		http.Error(w, "mkdir failed", http.StatusInternalServerError)
		return
	}
	dstAbs := filepath.Join(targetDir, safeName)
	if _, err := safefs.PathWithinRoot(backupsRoot, dstAbs); err != nil {
		http.Error(w, "invalid backup destination path", http.StatusBadRequest)
		return
	}
	dstRel := filepath.ToSlash(filepath.Join("Backups", safeDir, safeName))

	dedupExisting := false
	if _, statErr := os.Lstat(dstAbs); statErr == nil {
		// Deduplicate if existing file has the exact same SHA-256; otherwise
		// allocate a unique destination exclusively without overwriting.
		if existHash, herr := probe.HashFile(req.Context(), dstAbs); herr == nil && strings.EqualFold(existHash, gotHash) {
			_ = os.Remove(partPath)
			dedupExisting = true
		} else {
			finalAbs, merr := safefs.MoveToUniqueNoOverwrite(req.Context(), partPath, targetDir, safeName, transferID[:8])
			if merr != nil {
				http.Error(w, "commit move failed", http.StatusInternalServerError)
				return
			}
			dstAbs = finalAbs
			rel, _ := filepath.Rel(root, dstAbs)
			dstRel = filepath.ToSlash(filepath.Clean(rel))
		}
	} else {
		_, _, merr := safefs.MoveNoOverwrite(req.Context(), partPath, dstAbs, gotHash, false)
		if errors.Is(merr, os.ErrExist) {
			// Concurrent writer raced into dstAbs: allocate unique filename exclusively.
			finalAbs, uerr := safefs.MoveToUniqueNoOverwrite(req.Context(), partPath, targetDir, safeName, transferID[:8])
			if uerr != nil {
				http.Error(w, "commit move failed", http.StatusInternalServerError)
				return
			}
			dstAbs = finalAbs
			rel, _ := filepath.Rel(root, dstAbs)
			dstRel = filepath.ToSlash(filepath.Clean(rel))
		} else if merr != nil {
			http.Error(w, "commit move failed", http.StatusInternalServerError)
			return
		}
	}

	// If deduplicating an identical file already registered in media_files,
	// reuse its existing FileID so repeat backup runs never mint duplicate rows.
	if dedupExisting {
		if existingMF, found, ferr := r.store.FindFileByPath(req.Context(), lib.LibraryID, root, dstRel); ferr == nil && found {
			if existingMF.OriginFileID == "" {
				existingMF.OriginFileID = body.OriginFileID
				existingMF.OriginNodeID = caller.NodeID
				existingMF.FileRole = identity.FileRoleBackupCopy
				_, _ = r.store.AddMediaFile(req.Context(), existingMF)
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"remoteFileId":    existingMF.FileID,
				"targetLibraryId": lib.LibraryID,
				"verifiedHash":    gotHash,
				"deduplicated":    true,
			})
			return
		}
	}

	finalInfo, _ := os.Stat(dstAbs)
	var mtimeNs int64
	if finalInfo != nil {
		mtimeNs = finalInfo.ModTime().UnixNano()
	}

	// Register verified copy in target's media.db & catalog.db so it joins global catalog & playback.
	wk, err := r.store.UpsertWork(req.Context(), storage.WorkMetadataUpdate{
		MediaID:   body.MediaID,
		Namespace: body.Namespace,
		Code:      body.Code,
		Title:     body.Title,
		Source:    storage.SourceImport,
	})
	if err != nil {
		http.Error(w, "upsert work failed", http.StatusInternalServerError)
		return
	}
	ed, err := r.store.AddEdition(req.Context(), identity.Edition{
		EditionID:  body.EditionID,
		MediaID:    wk.MediaID,
		Label:      body.EditionLabel,
		CutKind:    body.CutKind,
		DurationMs: body.DurationMs,
	})
	if err != nil {
		http.Error(w, "add edition failed", http.StatusInternalServerError)
		return
	}
	mf, err := r.store.AddMediaFile(req.Context(), identity.MediaFile{
		MediaID:      wk.MediaID,
		EditionID:    ed.EditionID,
		LibraryID:    lib.LibraryID,
		RootPath:     root,
		RelPath:      dstRel,
		ContentHash:  gotHash,
		SizeBytes:    st.Size(),
		MtimeNs:      mtimeNs,
		DurationMs:   body.DurationMs,
		VideoCodec:   body.VideoCodec,
		AudioCodec:   body.AudioCodec,
		Container:    body.Container,
		Width:        body.Width,
		Height:       body.Height,
		OriginFileID: body.OriginFileID,
		OriginNodeID: caller.NodeID,
		FileRole:     identity.FileRoleBackupCopy,
		Available:    true,
	})
	if err != nil {
		http.Error(w, "add media file failed", http.StatusInternalServerError)
		return
	}
	_, _ = r.store.UpsertLocalCatalogEntry(req.Context(), wk.MediaID, lib.LibraryID, wk.Namespace, wk.Code, storage.AvailabilityAvailable, wk.MetadataRevision)

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"remoteFileId":    mf.FileID,
		"targetLibraryId": lib.LibraryID,
		"verifiedHash":    gotHash,
	})
}

func (r *receiver) handleIndexBackup(w http.ResponseWriter, req *http.Request) {
	caller, ok := peer.CallerFromContext(req.Context())
	if !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	var body struct {
		TargetLibraryID identity.LibraryID     `json:"targetLibraryId,omitempty"`
		Entries         []storage.CatalogEntry `json:"entries"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, req.Body, 16<<20)).Decode(&body); err != nil {
		http.Error(w, "invalid index backup payload", http.StatusBadRequest)
		return
	}
	if _, _, err := r.findBackupTarget(req.Context(), caller.NodeID, body.TargetLibraryID); err != nil {
		http.Error(w, err.Error(), http.StatusForbidden)
		return
	}
	if _, err := r.store.ApplyPeerCatalogBatch(req.Context(), caller.NodeID, body.Entries, true); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"applied": len(body.Entries)})
}

func (r *receiver) handleMetadataCommit(w http.ResponseWriter, req *http.Request) {
	caller, ok := peer.CallerFromContext(req.Context())
	if !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	var body struct {
		SourceLibraryID identity.LibraryID `json:"sourceLibraryId"`
		TargetLibraryID identity.LibraryID `json:"targetLibraryId,omitempty"`
		ExpectedSize    int64              `json:"expectedSize"`
		ExpectedHash    string             `json:"expectedHash"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, req.Body, 16<<10)).Decode(&body); err != nil {
		http.Error(w, "invalid metadata commit payload", http.StatusBadRequest)
		return
	}
	if !identity.ValidID(string(body.SourceLibraryID)) || body.ExpectedSize <= 0 || !isValidSHA256Hex(body.ExpectedHash) {
		http.Error(w, "invalid metadata commit fields", http.StatusBadRequest)
		return
	}
	lib, root, err := r.findBackupTarget(req.Context(), caller.NodeID, body.TargetLibraryID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusForbidden)
		return
	}
	transferID := req.PathValue("transferID")
	partPath, err := stagingPath(root, caller.NodeID, transferID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	st, err := os.Stat(partPath)
	if err != nil {
		http.Error(w, "staged bundle missing", http.StatusBadRequest)
		return
	}
	gotHash, err := probe.HashFile(req.Context(), partPath)
	if err != nil || st.Size() != body.ExpectedSize || !strings.EqualFold(gotHash, body.ExpectedHash) {
		_ = os.Remove(partPath)
		http.Error(w, "metadata bundle hash or size mismatch", http.StatusUnprocessableEntity)
		return
	}
	if err := verifyMetadataBundleArchive(req.Context(), partPath, body.SourceLibraryID); err != nil {
		_ = os.Remove(partPath)
		http.Error(w, "metadata bundle integrity check failed: "+err.Error(), http.StatusUnprocessableEntity)
		return
	}
	metaDir := filepath.Join(root, domain.Hidden("metadata-backups"), string(caller.NodeID), string(body.SourceLibraryID))
	if _, err := safefs.PathWithinRoot(root, metaDir); err != nil {
		http.Error(w, "invalid metadata backup dir", http.StatusBadRequest)
		return
	}
	finalAbs, err := safefs.MoveToUniqueNoOverwrite(req.Context(), partPath, metaDir, "snapshot-"+gotHash[:12]+".tar.gz", transferID[:8])
	if err != nil {
		http.Error(w, "store metadata bundle failed", http.StatusInternalServerError)
		return
	}
	snapID := string(identity.NewFileID())
	if err := r.store.RecordBackupMetadataSnapshot(req.Context(), snapID, caller.NodeID, body.SourceLibraryID, lib.LibraryID, gotHash, st.Size(), finalAbs); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"snapshotId":   snapID,
		"verifiedHash": gotHash,
		"sizeBytes":    st.Size(),
	})
}

func (r *receiver) handleVerifyFile(w http.ResponseWriter, req *http.Request) {
	caller, ok := peer.CallerFromContext(req.Context())
	if !ok || r.resolveFile == nil {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	fid := identity.FileID(req.PathValue("fileID"))
	if !identity.ValidID(string(fid)) {
		http.Error(w, "invalid fileId", http.StatusBadRequest)
		return
	}
	mf, err := r.store.GetMediaFile(req.Context(), fid)
	if err != nil {
		http.Error(w, "file unavailable", http.StatusNotFound)
		return
	}
	perm, err := r.store.GetPeerLibraryPermission(req.Context(), caller.NodeID, mf.LibraryID)
	if err != nil || !perm.CanBackup {
		http.Error(w, "backup permission denied", http.StatusForbidden)
		return
	}
	absPath, _, err := r.resolveFile(req.Context(), fid)
	if err != nil {
		http.Error(w, "file unavailable", http.StatusNotFound)
		return
	}
	h, err := probe.HashFile(req.Context(), absPath)
	if err != nil {
		http.Error(w, "hash failed", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"fileId": fid, "sha256": h})
}

func (r *receiver) handleDownloadFile(w http.ResponseWriter, req *http.Request) {
	caller, ok := peer.CallerFromContext(req.Context())
	if !ok || r.resolveFile == nil {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	fid := identity.FileID(req.PathValue("fileID"))
	if !identity.ValidID(string(fid)) {
		http.Error(w, "invalid fileId", http.StatusBadRequest)
		return
	}
	mf, err := r.store.GetMediaFile(req.Context(), fid)
	if err != nil {
		http.Error(w, "file unavailable", http.StatusNotFound)
		return
	}
	perm, err := r.store.GetPeerLibraryPermission(req.Context(), caller.NodeID, mf.LibraryID)
	if err != nil || !perm.CanBackup {
		http.Error(w, "backup permission denied", http.StatusForbidden)
		return
	}
	absPath, ct, err := r.resolveFile(req.Context(), fid)
	if err != nil {
		http.Error(w, "file unavailable", http.StatusNotFound)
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
	w.Header().Set("Content-Type", ct)
	if mf.ContentHash != "" {
		w.Header().Set(domain.Header("SHA256"), mf.ContentHash)
	}
	http.ServeContent(w, req, filepath.Base(absPath), st.ModTime(), f)
}

func (r *receiver) handleTrashBackupFile(w http.ResponseWriter, req *http.Request) {
	caller, ok := peer.CallerFromContext(req.Context())
	if !ok || r.resolveFile == nil {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	fid := identity.FileID(req.PathValue("fileID"))
	if !identity.ValidID(string(fid)) {
		http.Error(w, "invalid fileId", http.StatusBadRequest)
		return
	}
	mf, err := r.store.GetMediaFile(req.Context(), fid)
	if err != nil {
		http.Error(w, "file not found", http.StatusNotFound)
		return
	}
	// Strictly restrict trash moves to backup copies owned by the calling node.
	if mf.FileRole != identity.FileRoleBackupCopy || (mf.OriginNodeID != "" && mf.OriginNodeID != caller.NodeID) {
		http.Error(w, "only backup copies owned by caller may be moved to trash", http.StatusForbidden)
		return
	}
	perm, err := r.store.GetPeerLibraryPermission(req.Context(), caller.NodeID, mf.LibraryID)
	if err != nil || !perm.CanBackup {
		http.Error(w, "backup permission denied", http.StatusForbidden)
		return
	}
	absPath, _, err := r.resolveFile(req.Context(), fid)
	if err != nil {
		http.Error(w, "file unavailable", http.StatusNotFound)
		return
	}
	trashDir := filepath.Join(mf.RootPath, domain.Hidden("trash"), string(caller.NodeID))
	if _, err := safefs.PathWithinRoot(mf.RootPath, trashDir); err != nil {
		http.Error(w, "invalid trash dir", http.StatusBadRequest)
		return
	}
	stamp := time.Now().UTC().Format("20060102T150405Z")
	if _, err := safefs.MoveToUniqueNoOverwrite(req.Context(), absPath, trashDir, stamp+"_"+filepath.Base(absPath), string(fid)[:8]); err != nil {
		http.Error(w, "move to trash failed", http.StatusInternalServerError)
		return
	}
	_ = r.store.SetMediaFileAvailable(req.Context(), fid, false)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"trashed": true})
}

func opMediaID(op storage.UserdataOp) identity.MediaID {
	switch op.EntityKind {
	case "favorite":
		return identity.MediaID(op.EntityID)
	case "edition_progress", "watch_history", "custom_list_item":
		var p struct {
			MediaID string `json:"mediaId"`
		}
		if json.Unmarshal([]byte(op.OpJSON), &p) == nil {
			return identity.MediaID(p.MediaID)
		}
	}
	return ""
}

// mediaAuthorizedForPeer reports whether user data for mediaID is within the
// mutually authorized catalog scope between this store and peerNode.
// Rules:
//   - If this node owns mediaID in a local (non-offline-cache) library granted
//     CanBrowse to peerNode -> authorized.
//   - If peerNode actively advertises mediaID to this node in catalog_entries
//     (e.g. mobile/remote client or cross-node shared work) -> authorized.
//   - Otherwise (unshared local-only work, unknown work, or work belonging to a
//     different peer) -> denied (never default-allowed).
func mediaAuthorizedForPeer(ctx context.Context, store *storage.Store, peerNode identity.NodeID, allowedLibs map[identity.LibraryID]bool, mediaID identity.MediaID) bool {
	if !identity.ValidID(string(mediaID)) {
		return false
	}
	ownedLibs, err := store.OwnedMediaLibraryIDs(ctx, mediaID)
	if err != nil {
		return false
	}
	for _, lid := range ownedLibs {
		if allowedLibs[lid] {
			return true
		}
	}
	knownFromPeer, err := store.HasActivePeerCatalogEntry(ctx, peerNode, mediaID)
	return err == nil && knownFromPeer
}

// opAuthorizedForPeer reports whether a single userdata_oplog operation is
// authorized to be sent to or received from peerNode.
// Inputs: ctx, store, peerNode, allowedLibs (local CanBrowse grants for
// peerNode), op, and isSender (true on outbound pull/push filtering).
func opAuthorizedForPeer(ctx context.Context, store *storage.Store, peerNode identity.NodeID, allowedLibs map[identity.LibraryID]bool, op storage.UserdataOp, isSender bool) bool {
	switch op.EntityKind {
	case "favorite", "edition_progress", "watch_history", "custom_list_item":
		mid := opMediaID(op)
		return mediaAuthorizedForPeer(ctx, store, peerNode, allowedLibs, mid)
	case "custom_list":
		if op.EntityID == "" {
			return false
		}
		hasScope := len(allowedLibs) > 0
		if !hasScope {
			ok, err := store.HasAnyActivePeerCatalogEntry(ctx, peerNode)
			hasScope = err == nil && ok
		}
		if !hasScope {
			return false
		}
		if !isSender {
			return true
		}
		// Never leak a custom list whose items belong exclusively to unshared works.
		mids, err := store.ListCustomListAllMediaIDs(ctx, op.EntityID)
		if err != nil {
			return false
		}
		if len(mids) == 0 {
			return true
		}
		for _, mid := range mids {
			if mediaAuthorizedForPeer(ctx, store, peerNode, allowedLibs, mid) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

// userdataScopeHash computes a deterministic fingerprint of the current
// library grants and peer catalog scope for peerNode so permission expansions
// or newly synced shared works trigger safe idempotent backfill replay.
func userdataScopeHash(ctx context.Context, store *storage.Store, peerNode identity.NodeID, permVersion int64, allowedLibs map[identity.LibraryID]bool) string {
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "pv=%d;", permVersion)
	for _, lid := range storage.AllowedLibraryIDSlice(allowedLibs) {
		_, _ = fmt.Fprintf(h, "lib=%s;", lid)
	}
	if digest, err := store.PeerCatalogScopeDigest(ctx, peerNode); err == nil {
		_, _ = fmt.Fprintf(h, "cat=%s;", digest)
	}
	return hex.EncodeToString(h.Sum(nil))[:24]
}

const maxUserdataScanPerPage = 5000

func (r *receiver) handleUserdataOps(w http.ResponseWriter, req *http.Request) {
	caller, ok := peer.CallerFromContext(req.Context())
	if !ok {
		http.Error(w, "userdata sync permission denied", http.StatusForbidden)
		return
	}
	afterSeq, _ := strconv.ParseInt(req.URL.Query().Get("afterSeq"), 10, 64)
	clientPermVer, _ := strconv.ParseInt(req.URL.Query().Get("permVersion"), 10, 64)
	limit, _ := strconv.Atoi(req.URL.Query().Get("limit"))
	if limit <= 0 || limit > 1000 {
		limit = 500
	}
	allowedLibs, err := r.store.AllowedBrowseLibraryIDs(req.Context(), caller.NodeID)
	if err != nil {
		http.Error(w, "permission lookup failed", http.StatusInternalServerError)
		return
	}

	reset := false
	cursor := afterSeq
	if clientPermVer > 0 && clientPermVer != caller.GrantedPermVersion && afterSeq > 0 {
		cursor = 0
		reset = true
	}

	var filtered []storage.UserdataOp
	hasMore := false
	scanned := 0
	for len(filtered) < limit {
		batch, nextSeq, batchHasMore, err := r.store.UserdataOpsSinceExcluding(req.Context(), caller.NodeID, cursor, 500)
		if err != nil {
			http.Error(w, "oplog query failed", http.StatusInternalServerError)
			return
		}
		if len(batch) == 0 {
			if nextSeq > cursor {
				cursor = nextSeq
			}
			hasMore = false
			break
		}
		for i, op := range batch {
			scanned++
			if op.Seq > cursor {
				cursor = op.Seq
			}
			if opAuthorizedForPeer(req.Context(), r.store, caller.NodeID, allowedLibs, op, true) {
				filtered = append(filtered, op)
				if len(filtered) >= limit {
					if i+1 < len(batch) || batchHasMore {
						hasMore = true
					} else if nextSeq > cursor {
						cursor = nextSeq
					}
					break
				}
			}
		}
		if len(filtered) >= limit {
			break
		}
		if nextSeq > cursor {
			cursor = nextSeq
		}
		if !batchHasMore {
			hasMore = false
			break
		}
		if scanned >= maxUserdataScanPerPage {
			hasMore = true
			break
		}
	}
	if filtered == nil {
		filtered = []storage.UserdataOp{}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"ops":         filtered,
		"maxSeq":      cursor,
		"hasMore":     hasMore,
		"permVersion": caller.GrantedPermVersion,
		"reset":       reset,
	})
}

func (r *receiver) handleUserdataPush(w http.ResponseWriter, req *http.Request) {
	caller, ok := peer.CallerFromContext(req.Context())
	if !ok {
		http.Error(w, "userdata sync permission denied", http.StatusForbidden)
		return
	}
	var body struct {
		Ops []storage.UserdataOp `json:"ops"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, req.Body, 4<<20)).Decode(&body); err != nil {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}
	allowedLibs, err := r.store.AllowedBrowseLibraryIDs(req.Context(), caller.NodeID)
	if err != nil {
		http.Error(w, "permission lookup failed", http.StatusInternalServerError)
		return
	}
	var permitted []storage.UserdataOp
	rejected := 0
	for _, op := range body.Ops {
		if opAuthorizedForPeer(req.Context(), r.store, caller.NodeID, allowedLibs, op, false) {
			permitted = append(permitted, op)
		} else {
			rejected++
		}
	}
	applied, err := r.store.ApplyPeerUserdataOps(req.Context(), caller.NodeID, permitted)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if applied > 0 && r.onChanged != nil {
		r.onChanged()
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"applied": applied, "rejected": rejected})
}

func userdataPeerAddresses(p storage.PairedPeer) []string {
	var out []string
	seen := map[string]bool{}
	add := func(raw string) {
		a := strings.TrimSpace(raw)
		if a == "" || storage.IsInvalidProxyOrReservedAddress(a) {
			return
		}
		key := strings.ToLower(a)
		if seen[key] {
			return
		}
		seen[key] = true
		out = append(out, a)
	}
	if p.Online {
		add(p.Address)
	}
	for _, a := range p.RankedEffectiveAddresses() {
		add(a)
	}
	add(p.Address)
	return out
}

func doUserdataRequestWithFailover(
	ctx context.Context,
	cli *http.Client,
	store *storage.Store,
	peerRec storage.PairedPeer,
	addrs []string,
	activeAddr *string,
	buildReq func(context.Context, string) (*http.Request, error),
) (*http.Response, error) {
	ordered := make([]string, 0, len(addrs)+1)
	if cur := strings.TrimSpace(*activeAddr); cur != "" {
		ordered = append(ordered, cur)
	}
	for _, a := range addrs {
		if !strings.EqualFold(a, *activeAddr) {
			ordered = append(ordered, a)
		}
	}
	if len(ordered) == 0 {
		return nil, errors.New("backup: peer has no reachable address")
	}
	var lastErr error
	for i, addr := range ordered {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		tryCtx := ctx
		var cancel context.CancelFunc
		if len(ordered) > 1 && i < len(ordered)-1 {
			tryCtx, cancel = context.WithTimeout(ctx, 4*time.Second)
		}
		req, err := buildReq(tryCtx, addr)
		if err != nil {
			if cancel != nil {
				cancel()
			}
			return nil, err
		}
		resp, err := cli.Do(req)
		if err == nil && resp != nil {
			if resp.StatusCode >= 500 && len(ordered) > 1 && i < len(ordered)-1 {
				resp.Body.Close()
				if cancel != nil {
					cancel()
				}
				lastErr = fmt.Errorf("backup: userdata peer HTTP %d", resp.StatusCode)
				continue
			}
			if *activeAddr != addr {
				*activeAddr = addr
				if addr != peerRec.Address && store != nil && peerRec.NodeID != "" {
					_ = store.TouchPeerSeen(ctx, peerRec.NodeID, addr)
				}
			}
			if cancel != nil {
				// Read body before cancelling tryCtx; wrap Body.Close so cancel runs on close.
				origBody := resp.Body
				resp.Body = readCloserWithCancel{ReadCloser: origBody, cancel: cancel}
			}
			return resp, nil
		}
		if cancel != nil {
			cancel()
		}
		lastErr = err
	}
	if lastErr == nil {
		lastErr = errors.New("backup: peer unreachable")
	}
	return nil, lastErr
}

type readCloserWithCancel struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (rc readCloserWithCancel) Close() error {
	err := rc.ReadCloser.Close()
	if rc.cancel != nil {
		rc.cancel()
	}
	return err
}

// PushUserdataToPeer pushes all pending authorized local userdata_oplog
// operations to a paired peer in paginated batches of 500 over pinned mutual
// TLS 1.3. Every operation is strictly filtered against the peer's authorized
// library and catalog scope BEFORE serialization or network transmission, and
// scope/permission changes trigger an automatic idempotent backfill pass so
// previously filtered operations are never permanently missed.
func PushUserdataToPeer(ctx context.Context, store *storage.Store, localID peer.Identity, remote storage.PairedPeer) (int, error) {
	if _, err := store.GetPairedPeer(ctx, remote.NodeID); err != nil {
		return 0, ErrUserdataForbidden
	}
	allowedLibs, err := store.AllowedBrowseLibraryIDs(ctx, remote.NodeID)
	if err != nil {
		return 0, err
	}
	scopeHash := userdataScopeHash(ctx, store, remote.NodeID, remote.GrantedPermVersion, allowedLibs)
	curState, err := store.UserdataPeerCursorState(ctx, remote.NodeID)
	if err != nil {
		return 0, err
	}
	cursor := curState.LastPushSeq
	if curState.PushScopeHash != "" && curState.PushScopeHash != scopeHash {
		cursor = 0
	}

	addrs := userdataPeerAddresses(remote)
	if len(addrs) == 0 {
		return 0, errors.New("backup: peer has no address")
	}
	activeAddr := addrs[0]
	cli := peer.NewPinnedHTTPClient(localID, remote.CertSHA256, 15*time.Second)
	defer cli.CloseIdleConnections()
	totalApplied := 0
	var pending []storage.UserdataOp
	flush := func(advanceSeq int64, final bool) error {
		if len(pending) > 0 {
			raw, err := json.Marshal(map[string]any{"ops": pending})
			if err != nil {
				return err
			}
			resp, err := doUserdataRequestWithFailover(ctx, cli, store, remote, addrs, &activeAddr, func(rctx context.Context, addr string) (*http.Request, error) {
				req, reqErr := http.NewRequestWithContext(rctx, http.MethodPost, "https://"+addr+"/peer/v1/userdata/push", bytes.NewReader(raw))
				if reqErr != nil {
					return nil, reqErr
				}
				req.Header.Set("Content-Type", "application/json")
				return req, nil
			})
			if err != nil {
				return err
			}
			if resp.StatusCode == http.StatusForbidden {
				resp.Body.Close()
				return ErrUserdataForbidden
			}
			if resp.StatusCode != http.StatusOK {
				resp.Body.Close()
				return fmt.Errorf("backup: userdata push status %d", resp.StatusCode)
			}
			var out struct {
				Applied int `json:"applied"`
			}
			_ = json.NewDecoder(resp.Body).Decode(&out)
			resp.Body.Close()
			totalApplied += out.Applied
			pending = pending[:0]
		}
		if final {
			return store.SetUserdataPushCursorState(ctx, remote.NodeID, advanceSeq, scopeHash)
		}
		return store.SetUserdataPushCursor(ctx, remote.NodeID, advanceSeq)
	}

	for {
		ops, nextSeq, batchHasMore, err := store.UserdataOpsSinceExcluding(ctx, remote.NodeID, cursor, 500)
		if err != nil {
			return totalApplied, err
		}
		if len(ops) == 0 {
			if nextSeq > cursor {
				cursor = nextSeq
			}
			if err := flush(cursor, true); err != nil {
				return totalApplied, err
			}
			break
		}
		for _, op := range ops {
			if op.Seq > cursor {
				cursor = op.Seq
			}
			if opAuthorizedForPeer(ctx, store, remote.NodeID, allowedLibs, op, true) {
				pending = append(pending, op)
				if len(pending) >= 500 {
					if err := flush(cursor, false); err != nil {
						return totalApplied, err
					}
				}
			}
		}
		if nextSeq > cursor {
			cursor = nextSeq
		}
		if !batchHasMore {
			if err := flush(cursor, true); err != nil {
				return totalApplied, err
			}
			break
		}
	}
	return totalApplied, nil
}

// RunRule executes one selective backup rule over mTLS 1.3 across all five
// modes (index_only, metadata_only, favorites, full, rule) with rule filtering,
// quota enforcement, bandwidth rate limiting, resumable staging, deduplication,
// and mandatory SHA-256 verification before recording each backup copy.
func RunRule(ctx context.Context, store *storage.Store, localID peer.Identity, rule storage.BackupRule, resolveFileFn func(context.Context, identity.FileID) (string, string, error)) (int, error) {
	targetPeer, err := store.GetPairedPeer(ctx, rule.TargetNodeID)
	if err != nil {
		return 0, err
	}
	libs, err := store.ListLibraries(ctx)
	if err != nil {
		return 0, err
	}
	var lib storage.Library
	for _, l := range libs {
		if l.LibraryID == rule.LibraryID {
			lib = l
			break
		}
	}
	if lib.LibraryID == "" {
		return 0, errors.New("backup: source library not found")
	}

	cli := peer.NewPinnedHTTPClient(localID, targetPeer.CertSHA256, 60*time.Second)

	switch rule.Mode {
	case storage.BackupIndexOnly:
		entries, _, err := store.ActiveCatalogSnapshot(ctx, store.LocalNode(), []identity.LibraryID{rule.LibraryID})
		if err != nil {
			return 0, err
		}
		payload, _ := json.Marshal(map[string]any{
			"targetLibraryId": rule.TargetLibraryID,
			"entries":         entries,
		})
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+targetPeer.Address+"/peer/v1/backup/index", bytes.NewReader(payload))
		if err != nil {
			return 0, err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := cli.Do(req)
		if err != nil {
			return 0, err
		}
		defer resp.Body.Close()
		if resp.StatusCode == http.StatusForbidden {
			return 0, ErrBackupForbidden
		}
		if resp.StatusCode != http.StatusOK {
			return 0, fmt.Errorf("backup: index backup HTTP %d", resp.StatusCode)
		}
		_ = store.TouchBackupRuleRun(ctx, rule.RuleID)
		return len(entries), nil

	case storage.BackupMetadataOnly:
		bundlePath, bundleHash, bundleSize, cleanup, err := buildMetadataBundle(ctx, store, rule.LibraryID, rule.IncludeUserdata)
		if err != nil {
			return 0, err
		}
		defer cleanup()
		tid := deterministicTransferID(string(rule.LibraryID), bundleHash)
		if err := uploadStagedFile(ctx, cli, targetPeer.Address, rule.TargetLibraryID, tid, bundlePath, bundleSize, rule.RateLimitBps); err != nil {
			return 0, err
		}
		payload, _ := json.Marshal(map[string]any{
			"sourceLibraryId": rule.LibraryID,
			"targetLibraryId": rule.TargetLibraryID,
			"expectedSize":    bundleSize,
			"expectedHash":    bundleHash,
		})
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+targetPeer.Address+"/peer/v1/backup/metadata/"+tid, bytes.NewReader(payload))
		if err != nil {
			return 0, err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := cli.Do(req)
		if err != nil {
			return 0, err
		}
		defer resp.Body.Close()
		if resp.StatusCode == http.StatusForbidden {
			return 0, ErrBackupForbidden
		}
		if resp.StatusCode != http.StatusOK {
			return 0, fmt.Errorf("backup: metadata commit HTTP %d", resp.StatusCode)
		}
		_ = store.TouchBackupRuleRun(ctx, rule.RuleID)
		return 1, nil

	case storage.BackupRuleBased:
		if strings.TrimSpace(rule.FilterStudio) == "" &&
			strings.TrimSpace(rule.FilterTag) == "" &&
			strings.TrimSpace(rule.FilterCategory) == "" &&
			strings.TrimSpace(rule.FilterEdition) == "" &&
			len(rule.ManualMediaIDs) == 0 {
			return 0, errors.New("backup: rule mode requires at least one filter (studio, tag, category, edition, or manual items)")
		}
	}

	// Recompute live verified bytes from backup_copies for accurate quota enforcement.
	existingCopies, _ := store.ListVerifiedBackupCopies(ctx, rule.RuleID)
	var usedBytes int64
	copyByID := make(map[string]storage.BackupCopy, len(existingCopies))
	for _, c := range existingCopies {
		usedBytes += c.SizeBytes
		copyByID[c.CopyID] = c
	}

	backedUp := 0
	for _, root := range lib.Roots {
		files, _ := store.ListLibraryRootFiles(ctx, lib.LibraryID, root)
		for _, mf := range files {
			if err := ctx.Err(); err != nil {
				return backedUp, err
			}
			// Skip unavailable files, backup copies, and offline cache copies (loop prevention).
			if !mf.Available || mf.OriginFileID != "" || mf.FileRole == identity.FileRoleBackupCopy || mf.FileRole == identity.FileRoleOfflineCache {
				continue
			}
			matched, edLabel, cutKind, err := fileMatchesRule(ctx, store, rule, mf)
			if err != nil || !matched {
				continue
			}
			absPath, _, err := resolveFileFn(ctx, mf.FileID)
			if err != nil {
				continue
			}
			st, err := os.Stat(absPath)
			if err != nil {
				continue
			}
			hash, err := probe.HashFile(ctx, absPath)
			if err != nil {
				continue
			}

			copyID := string(mf.FileID) + ":" + string(rule.TargetNodeID)
			prevCopy, hasPrev := copyByID[copyID]
			if !hasPrev {
				if dbCopy, ok, _ := store.GetBackupCopy(ctx, copyID); ok && dbCopy.Verified {
					prevCopy = dbCopy
					hasPrev = true
				}
			}
			if hasPrev && strings.EqualFold(prevCopy.ContentHash, hash) && prevCopy.SizeBytes == st.Size() {
				// Incremental skip: exact hash is already verified on target.
				continue
			}
			deltaBytes := st.Size()
			if hasPrev {
				deltaBytes -= prevCopy.SizeBytes
				if deltaBytes < 0 {
					deltaBytes = 0
				}
			}
			if rule.QuotaBytes > 0 && usedBytes+deltaBytes > rule.QuotaBytes {
				break
			}

			wk, _ := store.GetWork(ctx, mf.MediaID)
			transferID := deterministicTransferID(string(mf.FileID), hash)
			remoteFileID, targetLibID, err := uploadAndCommit(ctx, cli, targetPeer.Address, rule.TargetLibraryID, transferID, absPath, rule.RateLimitBps, commitRequest{
				TargetLibraryID: rule.TargetLibraryID,
				MediaID:         mf.MediaID,
				EditionID:       mf.EditionID,
				OriginFileID:    mf.FileID,
				Namespace:       wk.Namespace,
				Code:            wk.Code,
				Title:           wk.Title,
				EditionLabel:    edLabel,
				CutKind:         cutKind,
				DurationMs:      mf.DurationMs,
				VideoCodec:      mf.VideoCodec,
				AudioCodec:      mf.AudioCodec,
				Container:       mf.Container,
				Width:           mf.Width,
				Height:          mf.Height,
				FileName:        filepath.Base(mf.RelPath),
				ExpectedSize:    st.Size(),
				ExpectedHash:    hash,
			})
			if err != nil {
				return backedUp, err
			}
			if err := store.RecordBackupCopy(ctx, storage.BackupCopy{
				CopyID:          copyID,
				RuleID:          rule.RuleID,
				MediaID:         mf.MediaID,
				EditionID:       mf.EditionID,
				SrcFileID:       mf.FileID,
				TargetNodeID:    rule.TargetNodeID,
				TargetLibraryID: targetLibID,
				RemoteFileID:    remoteFileID,
				SizeBytes:       st.Size(),
				ContentHash:     hash,
				Verified:        true,
			}); err != nil {
				return backedUp, err
			}
			usedBytes += deltaBytes
			backedUp++
		}
	}
	_ = store.TouchBackupRuleRun(ctx, rule.RuleID)
	return backedUp, nil
}

func deterministicTransferID(id, contentHash string) string {
	sum := sha256.Sum256([]byte(id + ":" + strings.ToLower(contentHash)))
	return hex.EncodeToString(sum[:16])
}

func splitFilterTokens(raw string) []string {
	var out []string
	for _, part := range strings.Split(raw, ",") {
		if t := strings.TrimSpace(part); t != "" {
			out = append(out, strings.ToLower(t))
		}
	}
	return out
}

func fileMatchesRule(ctx context.Context, store *storage.Store, rule storage.BackupRule, mf identity.MediaFile) (bool, string, string, error) {
	edLabel := "Original"
	cutKind := identity.CutStandard
	if eds, _ := store.ListEditions(ctx, mf.MediaID); len(eds) > 0 {
		for _, ed := range eds {
			if ed.EditionID == mf.EditionID {
				edLabel = ed.Label
				cutKind = ed.CutKind
				break
			}
		}
	}
	if rule.Mode == storage.BackupFavorites {
		fav, _ := store.GetFavorite(ctx, mf.MediaID)
		if !fav.Favored {
			return false, edLabel, cutKind, nil
		}
	}
	if edTokens := splitFilterTokens(rule.FilterEdition); len(edTokens) > 0 {
		ok := false
		for _, tok := range edTokens {
			if strings.EqualFold(edLabel, tok) || strings.EqualFold(cutKind, tok) {
				ok = true
				break
			}
		}
		if !ok {
			return false, edLabel, cutKind, nil
		}
	}
	if rule.Mode != storage.BackupRuleBased {
		return true, edLabel, cutKind, nil
	}
	if len(rule.ManualMediaIDs) > 0 {
		ok := false
		for _, mid := range rule.ManualMediaIDs {
			if mid == mf.MediaID {
				ok = true
				break
			}
		}
		if !ok {
			return false, edLabel, cutKind, nil
		}
	}
	rel, err := store.GetWorkRelations(ctx, mf.MediaID)
	if err != nil {
		return false, edLabel, cutKind, err
	}
	if studioTokens := splitFilterTokens(rule.FilterStudio); len(studioTokens) > 0 {
		ok := false
		for _, tok := range studioTokens {
			if strings.EqualFold(strings.TrimSpace(rel.StudioName), tok) {
				ok = true
				break
			}
		}
		if !ok {
			return false, edLabel, cutKind, nil
		}
	}
	if tagTokens := splitFilterTokens(rule.FilterTag); len(tagTokens) > 0 {
		ok := false
		for _, tok := range tagTokens {
			for _, t := range rel.Tags {
				if strings.EqualFold(strings.TrimSpace(t.Name), tok) {
					ok = true
					break
				}
			}
			if ok {
				break
			}
		}
		if !ok {
			return false, edLabel, cutKind, nil
		}
	}
	if catTokens := splitFilterTokens(rule.FilterCategory); len(catTokens) > 0 {
		lists, _ := store.GetWorkCustomListNames(ctx, mf.MediaID)
		ok := false
		for _, tok := range catTokens {
			for _, ln := range lists {
				if strings.EqualFold(strings.TrimSpace(ln), tok) {
					ok = true
					break
				}
			}
			if !ok {
				for _, t := range rel.Tags {
					if strings.EqualFold(strings.TrimSpace(t.Name), tok) {
						ok = true
						break
					}
				}
			}
			if ok {
				break
			}
		}
		if !ok {
			return false, edLabel, cutKind, nil
		}
	}
	return true, edLabel, cutKind, nil
}

type rateLimitedReader struct {
	ctx       context.Context
	r         io.Reader
	bps       int64
	startedAt time.Time
	sent      int64
}

func (rl *rateLimitedReader) Read(p []byte) (int, error) {
	if rl.bps <= 0 {
		return rl.r.Read(p)
	}
	if rl.startedAt.IsZero() {
		rl.startedAt = time.Now()
	}
	maxChunk := int(rl.bps / 10)
	if maxChunk < 1024 {
		maxChunk = 1024
	}
	if len(p) > maxChunk {
		p = p[:maxChunk]
	}
	n, err := rl.r.Read(p)
	if n > 0 {
		rl.sent += int64(n)
		wantElapsed := time.Duration(float64(rl.sent) / float64(rl.bps) * float64(time.Second))
		if sleep := wantElapsed - time.Since(rl.startedAt); sleep > 0 {
			timer := time.NewTimer(sleep)
			select {
			case <-rl.ctx.Done():
				timer.Stop()
				return n, rl.ctx.Err()
			case <-timer.C:
			}
		}
	}
	return n, err
}

func uploadStagedFile(ctx context.Context, cli *http.Client, addr string, targetLibID identity.LibraryID, transferID, absPath string, expectedSize, rateLimitBps int64) error {
	base := "https://" + addr
	q := ""
	if targetLibID != "" {
		q = "?targetLibraryId=" + string(targetLibID)
	}
	// 1. HEAD to check existing resumable offset.
	hReq, _ := http.NewRequestWithContext(ctx, http.MethodHead, base+"/peer/v1/backup/upload/"+transferID+q, nil)
	hResp, err := cli.Do(hReq)
	if err != nil {
		return err
	}
	hResp.Body.Close()
	if hResp.StatusCode == http.StatusForbidden {
		return ErrBackupForbidden
	}
	if hResp.StatusCode != http.StatusOK {
		return fmt.Errorf("backup: upload HEAD HTTP %d", hResp.StatusCode)
	}
	offset, _ := strconv.ParseInt(hResp.Header.Get(domain.Header("Offset")), 10, 64)
	if offset > expectedSize {
		offset = 0
	}

	// 2. PUT remaining bytes from offset.
	if offset < expectedSize || expectedSize == 0 {
		f, err := os.Open(absPath)
		if err != nil {
			return err
		}
		if offset > 0 {
			if _, err := f.Seek(offset, io.SeekStart); err != nil {
				_ = f.Close()
				return err
			}
		}
		var body io.Reader = f
		if rateLimitBps > 0 {
			body = &rateLimitedReader{ctx: ctx, r: f, bps: rateLimitBps}
		}
		pReq, _ := http.NewRequestWithContext(ctx, http.MethodPut, base+"/peer/v1/backup/upload/"+transferID+q, body)
		pReq.Header.Set(domain.Header("Offset"), strconv.FormatInt(offset, 10))
		pResp, err := cli.Do(pReq)
		_ = f.Close()
		if err != nil {
			return err
		}
		pResp.Body.Close()
		if pResp.StatusCode == http.StatusForbidden {
			return ErrBackupForbidden
		}
		if pResp.StatusCode != http.StatusOK {
			return fmt.Errorf("backup: upload HTTP %d", pResp.StatusCode)
		}
	}
	return nil
}

func uploadAndCommit(ctx context.Context, cli *http.Client, addr string, targetLibID identity.LibraryID, transferID, absPath string, rateLimitBps int64, commit commitRequest) (identity.FileID, identity.LibraryID, error) {
	if err := uploadStagedFile(ctx, cli, addr, targetLibID, transferID, absPath, commit.ExpectedSize, rateLimitBps); err != nil {
		return "", "", err
	}
	payload, _ := json.Marshal(commit)
	cReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+addr+"/peer/v1/backup/commit/"+transferID, bytes.NewReader(payload))
	cReq.Header.Set("Content-Type", "application/json")
	cResp, err := cli.Do(cReq)
	if err != nil {
		return "", "", err
	}
	defer cResp.Body.Close()
	if cResp.StatusCode == http.StatusForbidden {
		return "", "", ErrBackupForbidden
	}
	if cResp.StatusCode != http.StatusOK {
		return "", "", fmt.Errorf("backup: commit verification failed (HTTP %d)", cResp.StatusCode)
	}
	var out struct {
		RemoteFileID    identity.FileID    `json:"remoteFileId"`
		TargetLibraryID identity.LibraryID `json:"targetLibraryId"`
	}
	if err := json.NewDecoder(cResp.Body).Decode(&out); err != nil {
		return "", "", err
	}
	return out.RemoteFileID, out.TargetLibraryID, nil
}

// MetadataRestoreReport summarizes entities restored from a scoped metadata_only bundle.
type MetadataRestoreReport struct {
	LibraryID        identity.LibraryID
	WorksRestored    int
	EditionsRestored int
	FilesRestored    int
	AssetsRestored   int
	UserdataRestored bool
}

type metadataBundleManifest struct {
	FormatVersion     int                `json:"formatVersion"`
	SourceNodeID      identity.NodeID    `json:"sourceNodeId"`
	SourceLibraryID   identity.LibraryID `json:"sourceLibraryId"`
	SourceLibraryName string             `json:"sourceLibraryName"`
	IncludeUserdata   bool               `json:"includeUserdata"`
	WorkCount         int                `json:"workCount"`
	EditionCount      int                `json:"editionCount"`
	FileCount         int                `json:"fileCount"`
	AssetCount        int                `json:"assetCount"`
	CreatedAt         string             `json:"createdAt"`
}

// buildMetadataBundle builds a strictly single-library, host-path-sanitized
// metadata_only backup archive containing scoped catalog.db, media.db, optional
// userdata.db, manifest.json, and ONLY cover/asset files referenced by works in
// libraryID.
func buildMetadataBundle(ctx context.Context, store *storage.Store, libraryID identity.LibraryID, includeUserdata bool) (string, string, int64, func(), error) {
	tmpDir, err := os.MkdirTemp("", domain.Current().Scheme+"-meta-backup-*")
	if err != nil {
		return "", "", 0, func() {}, err
	}
	cleanup := func() { _ = os.RemoveAll(tmpDir) }
	snapDir := filepath.Join(tmpDir, "snap")
	exportSum, err := store.ExportLibraryMetadataSnapshot(ctx, snapDir, libraryID, includeUserdata)
	if err != nil {
		cleanup()
		return "", "", 0, func() {}, err
	}
	bundlePath := filepath.Join(tmpDir, "metadata-backup.tar.gz")
	out, err := os.OpenFile(bundlePath, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0o600)
	if err != nil {
		cleanup()
		return "", "", 0, func() {}, err
	}
	gw := gzip.NewWriter(out)
	tw := tar.NewWriter(gw)
	closeFail := func(e error) (string, string, int64, func(), error) {
		_ = tw.Close()
		_ = gw.Close()
		_ = out.Close()
		cleanup()
		return "", "", 0, func() {}, e
	}

	manifestBytes, err := json.MarshalIndent(metadataBundleManifest{
		FormatVersion:     2,
		SourceNodeID:      store.LocalNode(),
		SourceLibraryID:   exportSum.LibraryID,
		SourceLibraryName: exportSum.LibraryName,
		IncludeUserdata:   includeUserdata,
		WorkCount:         exportSum.WorkCount,
		EditionCount:      exportSum.EditionCount,
		FileCount:         exportSum.FileCount,
		AssetCount:        len(exportSum.AssetFiles),
		CreatedAt:         time.Now().UTC().Format(time.RFC3339),
	}, "", "  ")
	if err != nil {
		return closeFail(err)
	}
	if err := tw.WriteHeader(&tar.Header{
		Name:    "manifest.json",
		Mode:    0o600,
		Size:    int64(len(manifestBytes)),
		ModTime: time.Now().UTC(),
	}); err != nil {
		return closeFail(err)
	}
	if _, err := tw.Write(manifestBytes); err != nil {
		return closeFail(err)
	}

	dbFiles := []string{"catalog.db", "media.db"}
	if includeUserdata {
		dbFiles = append(dbFiles, "userdata.db")
	}
	addFile := func(src, tarName string) error {
		st, err := os.Stat(src)
		if err != nil || st.IsDir() {
			return err
		}
		hdr, err := tar.FileInfoHeader(st, "")
		if err != nil {
			return err
		}
		hdr.Name = tarName
		if err := tw.WriteHeader(hdr); err != nil {
			return err
		}
		f, err := os.Open(src)
		if err != nil {
			return err
		}
		defer f.Close()
		_, err = io.Copy(tw, f)
		return err
	}
	for _, name := range dbFiles {
		if err := addFile(filepath.Join(snapDir, name), "db/"+name); err != nil {
			return closeFail(err)
		}
	}
	for _, relAsset := range exportSum.AssetFiles {
		srcAsset, perr := store.ResolveAssetPath(ctx, relAsset)
		if perr != nil {
			continue
		}
		if err := addFile(srcAsset, "assets/"+filepath.ToSlash(relAsset)); err != nil {
			return closeFail(err)
		}
	}
	if err := errors.Join(tw.Close(), gw.Close(), out.Sync(), out.Close()); err != nil {
		cleanup()
		return "", "", 0, func() {}, err
	}
	st, err := os.Stat(bundlePath)
	if err != nil {
		cleanup()
		return "", "", 0, func() {}, err
	}
	h, err := probe.HashFile(ctx, bundlePath)
	if err != nil {
		cleanup()
		return "", "", 0, func() {}, err
	}
	return bundlePath, h, st.Size(), cleanup, nil
}

func checkExtractedSQLite(ctx context.Context, dbPath, label string) error {
	dsn, err := storage.ReadOnlySQLiteDSN(dbPath)
	if err != nil {
		return err
	}
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return err
	}
	defer db.Close()
	var res string
	if err := db.QueryRowContext(ctx, `PRAGMA integrity_check`).Scan(&res); err != nil || res != "ok" {
		return fmt.Errorf("%s failed integrity_check: %v (%s)", label, err, res)
	}
	rows, err := db.QueryContext(ctx, `PRAGMA foreign_key_check`)
	if err != nil {
		return fmt.Errorf("%s foreign_key_check error: %w", label, err)
	}
	defer rows.Close()
	if rows.Next() {
		var tbl, parent string
		var rowid, fkid sql.NullInt64
		_ = rows.Scan(&tbl, &rowid, &parent, &fkid)
		return fmt.Errorf("%s failed foreign_key_check: table=%s rowid=%d parent=%s", label, tbl, rowid.Int64, parent)
	}
	return nil
}

func verifyMetadataBundleArchive(ctx context.Context, bundlePath string, expectedSourceLib identity.LibraryID) error {
	f, err := os.Open(bundlePath)
	if err != nil {
		return err
	}
	defer f.Close()
	gr, err := gzip.NewReader(f)
	if err != nil {
		return err
	}
	defer gr.Close()
	tr := tar.NewReader(gr)
	tmpDir, err := os.MkdirTemp("", domain.Current().Scheme+"-meta-verify-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmpDir)
	hasMedia, hasCatalog := false, false
	var manifest *metadataBundleManifest
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		if hdr.Typeflag == tar.TypeSymlink || hdr.Typeflag == tar.TypeLink {
			return errors.New("archive contains disallowed link entry")
		}
		clean := filepath.ToSlash(filepath.Clean(hdr.Name))
		if strings.HasPrefix(clean, "../") || strings.HasPrefix(clean, "/") || clean == ".." {
			return errors.New("archive entry path traversal")
		}
		if clean == "manifest.json" {
			raw, rerr := io.ReadAll(io.LimitReader(tr, 64<<10))
			if rerr != nil {
				return rerr
			}
			var m metadataBundleManifest
			if err := json.Unmarshal(raw, &m); err != nil {
				return fmt.Errorf("invalid manifest.json: %w", err)
			}
			manifest = &m
			if expectedSourceLib != "" && m.SourceLibraryID != "" && m.SourceLibraryID != expectedSourceLib {
				return fmt.Errorf("manifest library mismatch: got %s, want %s", m.SourceLibraryID, expectedSourceLib)
			}
			continue
		}
		if clean == "db/media.db" || clean == "db/catalog.db" || clean == "db/userdata.db" {
			dst := filepath.Join(tmpDir, filepath.Base(clean))
			out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0o600)
			if err != nil {
				return err
			}
			if _, err := io.Copy(out, io.LimitReader(tr, 512<<20)); err != nil {
				_ = out.Close()
				return err
			}
			_ = out.Close()
			if err := checkExtractedSQLite(ctx, dst, clean); err != nil {
				return err
			}
			if clean == "db/media.db" {
				hasMedia = true
			}
			if clean == "db/catalog.db" {
				hasCatalog = true
			}
		}
	}
	if !hasMedia || !hasCatalog {
		return errors.New("bundle missing required catalog.db or media.db")
	}
	// For v2 scoped bundles, independently enforce that media.db and catalog.db
	// contain ONLY expectedSourceLib (never unselected libraries).
	if manifest != nil && manifest.FormatVersion >= 2 && expectedSourceLib != "" {
		medDSN, err := storage.ReadOnlySQLiteDSN(filepath.Join(tmpDir, "media.db"))
		if err != nil {
			return err
		}
		medDB, err := sql.Open("sqlite", medDSN)
		if err != nil {
			return err
		}
		var extraLibs, extraFiles int
		_ = medDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM libraries WHERE library_id != ?`, string(expectedSourceLib)).Scan(&extraLibs)
		_ = medDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM media_files WHERE library_id != ?`, string(expectedSourceLib)).Scan(&extraFiles)
		_ = medDB.Close()
		if extraLibs > 0 || extraFiles > 0 {
			return fmt.Errorf("scoped bundle contains unselected library data (extraLibs=%d extraFiles=%d)", extraLibs, extraFiles)
		}
		catDSN, err := storage.ReadOnlySQLiteDSN(filepath.Join(tmpDir, "catalog.db"))
		if err != nil {
			return err
		}
		catDB, err := sql.Open("sqlite", catDSN)
		if err != nil {
			return err
		}
		var extraCat int
		_ = catDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM catalog_entries WHERE library_id != ?`, string(expectedSourceLib)).Scan(&extraCat)
		_ = catDB.Close()
		if extraCat > 0 {
			return fmt.Errorf("scoped catalog.db contains unselected library entries (%d)", extraCat)
		}
	}
	return nil
}

// RestoreMetadataBundle extracts, verifies (integrity_check + foreign_key_check
// + path traversal rejection), and restores a metadata_only .tar.gz archive
// into targetStore, rebinding logical root slots to targetRoot.
func RestoreMetadataBundle(ctx context.Context, bundlePath string, targetStore *storage.Store, targetRoot string, restoreUserdata bool) (MetadataRestoreReport, error) {
	if err := verifyMetadataBundleArchive(ctx, bundlePath, ""); err != nil {
		return MetadataRestoreReport{}, fmt.Errorf("backup: verify metadata bundle: %w", err)
	}
	f, err := os.Open(bundlePath)
	if err != nil {
		return MetadataRestoreReport{}, err
	}
	defer f.Close()
	gr, err := gzip.NewReader(f)
	if err != nil {
		return MetadataRestoreReport{}, err
	}
	defer gr.Close()
	tr := tar.NewReader(gr)

	tmpDir, err := os.MkdirTemp("", domain.Current().Scheme+"-meta-restore-*")
	if err != nil {
		return MetadataRestoreReport{}, err
	}
	defer os.RemoveAll(tmpDir)
	dbDir := filepath.Join(tmpDir, "db")
	assetsDir := filepath.Join(tmpDir, "assets")
	if err := os.MkdirAll(dbDir, 0o700); err != nil {
		return MetadataRestoreReport{}, err
	}
	if err := os.MkdirAll(assetsDir, 0o700); err != nil {
		return MetadataRestoreReport{}, err
	}

	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return MetadataRestoreReport{}, err
		}
		if hdr.Typeflag == tar.TypeDir {
			continue
		}
		if hdr.Typeflag != tar.TypeReg {
			return MetadataRestoreReport{}, errors.New("backup: unsupported archive entry type")
		}
		clean := filepath.ToSlash(filepath.Clean(hdr.Name))
		if strings.HasPrefix(clean, "../") || strings.HasPrefix(clean, "/") || clean == ".." {
			return MetadataRestoreReport{}, errors.New("backup: archive entry path traversal")
		}
		var dst string
		switch {
		case clean == "db/catalog.db" || clean == "db/media.db" || clean == "db/userdata.db":
			dst = filepath.Join(dbDir, filepath.Base(clean))
		case strings.HasPrefix(clean, "assets/"):
			rel := strings.TrimPrefix(clean, "assets/")
			if strings.Contains(rel, "/") || strings.HasPrefix(rel, "peer-") {
				continue
			}
			dst = filepath.Join(assetsDir, rel)
			if _, perr := safefs.PathWithinRoot(assetsDir, dst); perr != nil {
				return MetadataRestoreReport{}, perr
			}
		default:
			continue
		}
		out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0o600)
		if err != nil {
			return MetadataRestoreReport{}, err
		}
		if _, err := io.Copy(out, io.LimitReader(tr, 512<<20)); err != nil {
			_ = out.Close()
			return MetadataRestoreReport{}, err
		}
		if err := out.Close(); err != nil {
			return MetadataRestoreReport{}, err
		}
	}

	imp, err := targetStore.ImportLibraryMetadataSnapshot(ctx, dbDir, assetsDir, targetRoot, restoreUserdata)
	if err != nil {
		return MetadataRestoreReport{}, err
	}
	return MetadataRestoreReport{
		LibraryID:        imp.LibraryID,
		WorksRestored:    imp.WorksRestored,
		EditionsRestored: imp.EditionsRestored,
		FilesRestored:    imp.FilesRestored,
		AssetsRestored:   imp.AssetsRestored,
		UserdataRestored: imp.UserdataRestored,
	}, nil
}

// RestoreBackupCopy downloads a verified backup copy from its target peer over
// pinned mTLS 1.3, validates its size and SHA-256 digest against the stored
// BackupCopy record, and commits it to destPath without overwriting any
// existing file.
func RestoreBackupCopy(ctx context.Context, store *storage.Store, localID peer.Identity, copyID, destPath string) error {
	c, ok, err := store.GetBackupCopy(ctx, copyID)
	if err != nil {
		return err
	}
	if !ok || !c.Verified {
		return fmt.Errorf("backup: verified copy %q not found", copyID)
	}
	if _, err := os.Lstat(destPath); err == nil {
		return fmt.Errorf("backup: refusing to overwrite existing destination %s: %w", filepath.Base(destPath), os.ErrExist)
	}
	p, err := store.GetPairedPeer(ctx, c.TargetNodeID)
	if err != nil {
		return err
	}
	if p.Address == "" {
		return errors.New("backup: target peer has no address")
	}
	cli := peer.NewPinnedHTTPClient(localID, p.CertSHA256, 5*time.Minute)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+p.Address+"/peer/v1/backup/download/"+string(c.RemoteFileID), nil)
	if err != nil {
		return err
	}
	resp, err := cli.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusForbidden {
		return ErrBackupForbidden
	}
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
		return fmt.Errorf("backup: restore download HTTP %d", resp.StatusCode)
	}
	if err := os.MkdirAll(filepath.Dir(destPath), 0o755); err != nil {
		return err
	}
	tmpFile, tmpPath, err := safefs.CreateTempExclusive(filepath.Dir(destPath), filepath.Base(destPath)+".restore-")
	if err != nil {
		return err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	h := sha256.New()
	written, copyErr := io.Copy(io.MultiWriter(tmpFile, h), resp.Body)
	syncErr := tmpFile.Sync()
	closeErr := tmpFile.Close()
	if err := errors.Join(copyErr, syncErr, closeErr); err != nil {
		return err
	}
	gotHash := hex.EncodeToString(h.Sum(nil))
	if c.SizeBytes > 0 && written != c.SizeBytes {
		return fmt.Errorf("backup: restored size mismatch (got %d, want %d)", written, c.SizeBytes)
	}
	if c.ContentHash != "" && !strings.EqualFold(gotHash, c.ContentHash) {
		return fmt.Errorf("backup: restored SHA-256 mismatch (got %s, want %s)", gotHash, c.ContentHash)
	}
	if _, _, err := safefs.MoveNoOverwrite(ctx, tmpPath, destPath, gotHash, false); err != nil {
		return err
	}
	cleanup = false
	return nil
}

// RunRestoreDrill verifies a consistent VACUUM INTO snapshot of all three local
// SQLite databases (PRAGMA integrity_check), runs live remote SHA-256 checks of
// sampled verified backup copies (counting offline/unreachable peers as failed,
// never skipped), and performs a real end-to-end temporary download restore of
// the first eligible sample (<= 64 MiB).
// Notes: reports "incomplete" when zero verified backup copies exist, "failed"
// if the snapshot or any sampled remote copy/restore fails, and "passed" only
// when both snapshot and all sampled remote copies succeed.
func RunRestoreDrill(ctx context.Context, store *storage.Store, localID peer.Identity) (storage.RestoreDrillRecord, error) {
	snapDir, err := os.MkdirTemp("", domain.Current().Scheme+"-restore-drill-")
	if err != nil {
		return storage.RestoreDrillRecord{}, err
	}
	defer os.RemoveAll(snapDir)

	snapOK := store.SnapshotAll(ctx, snapDir) == nil

	copies, _ := store.ListVerifiedBackupCopies(ctx, "")
	checked, passed, unreachable := 0, 0, 0
	downloadedSample := false
	for _, c := range copies {
		if checked >= 10 {
			break
		}
		checked++
		p, err := store.GetPairedPeer(ctx, c.TargetNodeID)
		if err != nil || !p.Online || p.Address == "" {
			unreachable++
			continue
		}
		cli := peer.NewPinnedHTTPClient(localID, p.CertSHA256, 8*time.Second)
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+p.Address+"/peer/v1/backup/verify/"+string(c.RemoteFileID), nil)
		resp, err := cli.Do(req)
		if err != nil {
			unreachable++
			continue
		}
		var ver struct {
			SHA256 string `json:"sha256"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&ver)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || !strings.EqualFold(ver.SHA256, c.ContentHash) {
			continue
		}
		if !downloadedSample && c.SizeBytes <= maxDrillDownloadBytes {
			sampleDst := filepath.Join(snapDir, "restored-"+c.ContentHash[:12])
			if rerr := RestoreBackupCopy(ctx, store, localID, c.CopyID, sampleDst); rerr != nil {
				continue
			}
			_ = os.Remove(sampleDst)
			downloadedSample = true
		}
		passed++
	}

	status := "passed"
	summary := fmt.Sprintf("Snapshot ok=%v · Verified %d/%d remote backup copies", snapOK, passed, checked)
	if !snapOK {
		status = "failed"
	} else if len(copies) == 0 {
		status = "incomplete"
		summary = "Snapshot ok=true · No verified backup copies available to test"
	} else if passed < checked {
		status = "failed"
		if unreachable > 0 {
			summary = fmt.Sprintf("Snapshot ok=true · Verified %d/%d remote copies (%d peer offline/unreachable)", passed, checked, unreachable)
		}
	} else if downloadedSample {
		summary += " (full remote restore verified)"
	}
	return store.RecordRestoreDrill(ctx, storage.RestoreDrillRecord{
		CheckedFiles: checked,
		PassedFiles:  passed,
		SnapshotOK:   snapOK,
		Status:       status,
		Summary:      summary,
	})
}

// SyncUserdataFromPeer pulls all incremental authorized userdata_oplog entries
// from peerRec in paginated batches over mTLS 1.3, independently enforces
// receiver-side authorization scope, detects remote/local permission expansions
// to trigger idempotent backfill replay, and advances the peer cursor cleanly
// across filtered-out pages.
func SyncUserdataFromPeer(ctx context.Context, store *storage.Store, localID peer.Identity, peerRec storage.PairedPeer) (int, error) {
	if _, err := store.GetPairedPeer(ctx, peerRec.NodeID); err != nil {
		return 0, ErrUserdataForbidden
	}
	allowedLibs, err := store.AllowedBrowseLibraryIDs(ctx, peerRec.NodeID)
	if err != nil {
		return 0, err
	}
	localScopeHash := userdataScopeHash(ctx, store, peerRec.NodeID, peerRec.GrantedPermVersion, allowedLibs)
	curState, err := store.UserdataPeerCursorState(ctx, peerRec.NodeID)
	if err != nil {
		return 0, err
	}
	afterSeq := curState.LastSeq
	sentPermVer := curState.PullPermVersion
	if curState.PullScopeHash != "" && curState.PullScopeHash != localScopeHash {
		afterSeq = 0
	}

	addrs := userdataPeerAddresses(peerRec)
	if len(addrs) == 0 {
		return 0, errors.New("backup: peer has no address")
	}
	activeAddr := addrs[0]
	cli := peer.NewPinnedHTTPClient(localID, peerRec.CertSHA256, 15*time.Second)
	defer cli.CloseIdleConnections()
	totalApplied := 0
	restarted := false
	var lastRemotePermVer int64 = sentPermVer
	for {
		resp, err := doUserdataRequestWithFailover(ctx, cli, store, peerRec, addrs, &activeAddr, func(rctx context.Context, addr string) (*http.Request, error) {
			u := fmt.Sprintf("https://%s/peer/v1/userdata/ops?afterSeq=%d&limit=500&permVersion=%d", addr, afterSeq, sentPermVer)
			return http.NewRequestWithContext(rctx, http.MethodGet, u, nil)
		})
		if err != nil {
			return totalApplied, err
		}
		if resp.StatusCode == http.StatusForbidden {
			resp.Body.Close()
			return totalApplied, ErrUserdataForbidden
		}
		if resp.StatusCode != http.StatusOK {
			resp.Body.Close()
			return totalApplied, fmt.Errorf("backup: userdata sync HTTP %d", resp.StatusCode)
		}
		var wire struct {
			Ops         []storage.UserdataOp `json:"ops"`
			MaxSeq      int64                `json:"maxSeq"`
			HasMore     bool                 `json:"hasMore"`
			PermVersion int64                `json:"permVersion"`
			Reset       bool                 `json:"reset"`
		}
		decErr := json.NewDecoder(io.LimitReader(resp.Body, 8<<20)).Decode(&wire)
		resp.Body.Close()
		if decErr != nil {
			return totalApplied, decErr
		}
		if wire.PermVersion > 0 {
			lastRemotePermVer = wire.PermVersion
			sentPermVer = wire.PermVersion
		}
		if wire.Reset {
			afterSeq = 0
		}
		if !restarted && curState.PullPermVersion > 0 && wire.PermVersion > 0 && wire.PermVersion != curState.PullPermVersion && !wire.Reset && afterSeq > 0 {
			restarted = true
			afterSeq = 0
			continue
		}

		if len(wire.Ops) > 0 {
			permitted := make([]storage.UserdataOp, 0, len(wire.Ops))
			for _, op := range wire.Ops {
				if opAuthorizedForPeer(ctx, store, peerRec.NodeID, allowedLibs, op, false) {
					permitted = append(permitted, op)
				}
			}
			if len(permitted) > 0 {
				applied, err := store.ApplyPeerUserdataOps(ctx, peerRec.NodeID, permitted)
				if err != nil {
					return totalApplied, err
				}
				totalApplied += applied
			}
		}
		nextSeq := wire.MaxSeq
		if len(wire.Ops) > 0 && wire.Ops[len(wire.Ops)-1].Seq > nextSeq {
			nextSeq = wire.Ops[len(wire.Ops)-1].Seq
		}
		if !wire.HasMore {
			if err := store.SetUserdataPullCursorState(ctx, peerRec.NodeID, nextSeq, lastRemotePermVer, localScopeHash); err != nil {
				return totalApplied, err
			}
			break
		}
		if nextSeq <= afterSeq {
			if err := store.SetUserdataPullCursorState(ctx, peerRec.NodeID, nextSeq, lastRemotePermVer, localScopeHash); err != nil {
				return totalApplied, err
			}
			break
		}
		if err := store.SetUserdataPeerCursor(ctx, peerRec.NodeID, nextSeq); err != nil {
			return totalApplied, err
		}
		afterSeq = nextSeq
	}
	return totalApplied, nil
}
