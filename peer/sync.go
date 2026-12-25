package peer

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// RemoteSummary is one lightweight on-demand metadata summary exchanged over
// /peer/v1/metadata/summaries and /peer/v1/search (never stored in catalog.db).
type RemoteSummary struct {
	MediaID          identity.MediaID `json:"mediaId"`
	NodeID           identity.NodeID  `json:"nodeId"`
	Namespace        string           `json:"namespace"`
	Code             string           `json:"code"`
	Title            string           `json:"title"`
	ReleaseDate      string           `json:"releaseDate,omitempty"`
	StudioName       string           `json:"studioName"`
	EditionCount     int              `json:"editionCount"`
	HasCover         bool             `json:"hasCover"`
	MetadataRevision int64            `json:"metadataRevision"`
	VideoCodec       string           `json:"videoCodec,omitempty"`
	HasAV1           bool             `json:"hasAv1,omitempty"`
}

// RemoteFileSpec describes one remote media file strictly by FileID and
// technical specs — never exposing raw disk paths from another node.
type RemoteFileSpec struct {
	FileID      identity.FileID    `json:"fileId"`
	NodeID      identity.NodeID    `json:"nodeId"`
	LibraryID   identity.LibraryID `json:"libraryId,omitempty"`
	EditionID   identity.EditionID `json:"editionId"`
	PartNumber  int                `json:"partNumber,omitempty"`
	DurationMs  int64              `json:"durationMs"`
	VideoCodec  string             `json:"videoCodec"`
	AudioCodec  string             `json:"audioCodec"`
	Container   string             `json:"container"`
	Width       int                `json:"width"`
	Height      int                `json:"height"`
	SizeBytes   int64              `json:"sizeBytes"`
	ContentHash string             `json:"contentHash,omitempty"`
	Available   bool               `json:"available"`
	CanPlay     bool               `json:"canPlay"`
}

// RemoteWorkDetail carries full on-demand metadata for one remote work.
type RemoteWorkDetail struct {
	NodeID       identity.NodeID       `json:"nodeId"`
	Work         identity.Work         `json:"work"`
	Relations    storage.WorkRelations `json:"relations"`
	Editions     []identity.Edition    `json:"editions"`
	Files        []RemoteFileSpec      `json:"files"`
	CanTranscode bool                  `json:"canTranscode,omitempty"`
}

// CatalogChangesResponse is returned by GET /peer/v1/catalog/changes.
type CatalogChangesResponse struct {
	NodeID           identity.NodeID        `json:"nodeId"`
	MaxSeq           int64                  `json:"maxSeq"`
	HasMore          bool                   `json:"hasMore"`
	PermVersion      int64                  `json:"permVersion"`
	AllowedLibraries []identity.LibraryID   `json:"allowedLibraries"`
	SnapshotHash     string                 `json:"snapshotHash,omitempty"`
	Entries          []storage.CatalogEntry `json:"entries"`
}

// CatalogManifestResponse summarizes the caller's authorized catalog slice so
// peers can detect permission changes, stale cursors, or snapshot drift before
// or after incremental sync without transferring titles or paths.
type CatalogManifestResponse struct {
	NodeID              identity.NodeID      `json:"nodeId"`
	MyGoNodeID          string               `json:"mygoNodeId,omitempty"`
	DisplayName         string               `json:"displayName,omitempty"`
	ProtocolVersion     int                  `json:"protocolVersion"`
	PermVersion         int64                `json:"permVersion"`
	AllowedLibraries    []identity.LibraryID `json:"allowedLibraries"`
	Count               int                  `json:"count"`
	HeadSeq             int64                `json:"headSeq"`
	SnapshotHash        string               `json:"snapshotHash"`
	CanTranscode        bool                 `json:"canTranscode"`
	ServerAddr          string               `json:"serverAddr,omitempty"`
	AdvertisedEndpoints []AdvertisedEndpoint `json:"advertisedEndpoints,omitempty"`
	NameHeaderSeen      bool                 `json:"-"`
}

// CatalogSnapshotResponse returns one deterministic page of all active
// authorized catalog entries for full-snapshot recovery or initial backfill.
type CatalogSnapshotResponse struct {
	NodeID           identity.NodeID        `json:"nodeId"`
	PermVersion      int64                  `json:"permVersion"`
	AllowedLibraries []identity.LibraryID   `json:"allowedLibraries"`
	HeadSeq          int64                  `json:"headSeq"`
	SnapshotHash     string                 `json:"snapshotHash"`
	Total            int                    `json:"total"`
	Offset           int                    `json:"offset"`
	HasMore          bool                   `json:"hasMore"`
	Entries          []storage.CatalogEntry `json:"entries"`
}

// RemoteSearchResponse holds one paginated page of remote full-text matches.
type RemoteSearchResponse struct {
	Summaries []RemoteSummary `json:"summaries"`
	Total     int             `json:"total"`
	Page      int             `json:"page"`
	Size      int             `json:"size"`
}

// RegisterCatalogRoutes mounts the Workflow 06 mTLS-authenticated catalog sync,
// on-demand metadata, cover, and distributed search endpoints on s.
func (s *Server) RegisterCatalogRoutes(coverPathFn func(string) (string, error)) {
	s.HandleAuthenticated("GET /peer/v1/catalog/manifest", s.handleCatalogManifest)
	s.HandleAuthenticated("GET /peer/v1/catalog/snapshot", s.handleCatalogSnapshot)
	s.HandleAuthenticated("GET /peer/v1/catalog/changes", s.handleCatalogChanges)
	s.HandleAuthenticated("POST /peer/v1/metadata/summaries", s.handleMetadataSummaries)
	s.HandleAuthenticated("POST /peer/v1/metadata/browse", s.handleBrowse)
	s.HandleAuthenticated("GET /peer/v1/works/{mediaID}", s.handleRemoteWorkDetail)
	s.HandleAuthenticated("GET /peer/v1/works/{mediaID}/cover", s.handleRemoteCover(coverPathFn))
	s.HandleAuthenticated("GET /peer/v1/search", s.handleRemoteSearch)
}

func (s *Server) handleCatalogManifest(w http.ResponseWriter, r *http.Request) {
	caller, ok := CallerFromContext(r.Context())
	if !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	allowedLibs, err := s.store.AllowedBrowseLibraryIDs(r.Context(), caller.NodeID)
	if err != nil {
		http.Error(w, "permission lookup failed", http.StatusInternalServerError)
		return
	}
	allowedSlice := sortedLibraryIDs(storage.AllowedLibraryIDSlice(allowedLibs))
	hash, count, headSeq, err := s.store.CatalogManifestHash(r.Context(), s.id.NodeID, allowedSlice)
	if err != nil {
		http.Error(w, "manifest failed", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(CatalogManifestResponse{
		NodeID:              s.id.NodeID,
		MyGoNodeID:          s.MyGoNodeID(),
		DisplayName:         s.DisplayName(),
		ProtocolVersion:     PeerProtocolVersion,
		PermVersion:         caller.GrantedPermVersion,
		AllowedLibraries:    allowedSlice,
		Count:               count,
		HeadSeq:             headSeq,
		SnapshotHash:        hash,
		CanTranscode:        s.CanTranscode(),
		ServerAddr:          s.AdvertisedAddr(),
		AdvertisedEndpoints: s.AdvertisedEndpoints(),
	})
}

func (s *Server) handleCatalogSnapshot(w http.ResponseWriter, r *http.Request) {
	caller, ok := CallerFromContext(r.Context())
	if !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	offset, _ := strconv.Atoi(r.URL.Query().Get("offset"))
	if offset < 0 {
		offset = 0
	}
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit <= 0 || limit > 2000 {
		limit = 1000
	}
	allowedLibs, err := s.store.AllowedBrowseLibraryIDs(r.Context(), caller.NodeID)
	if err != nil {
		http.Error(w, "permission lookup failed", http.StatusInternalServerError)
		return
	}
	allowedSlice := sortedLibraryIDs(storage.AllowedLibraryIDSlice(allowedLibs))
	all, headSeq, err := s.store.ActiveCatalogSnapshot(r.Context(), s.id.NodeID, allowedSlice)
	if err != nil {
		http.Error(w, "snapshot failed", http.StatusInternalServerError)
		return
	}
	hash, _, _, err := s.store.CatalogManifestHash(r.Context(), s.id.NodeID, allowedSlice)
	if err != nil {
		http.Error(w, "snapshot hash failed", http.StatusInternalServerError)
		return
	}
	total := len(all)
	end := offset + limit
	if offset > total {
		offset = total
	}
	if end > total {
		end = total
	}
	page := make([]storage.CatalogEntry, end-offset)
	copy(page, all[offset:end])
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(CatalogSnapshotResponse{
		NodeID:           s.id.NodeID,
		PermVersion:      caller.GrantedPermVersion,
		AllowedLibraries: allowedSlice,
		HeadSeq:          headSeq,
		SnapshotHash:     hash,
		Total:            total,
		Offset:           offset,
		HasMore:          end < total,
		Entries:          page,
	})
}

func (s *Server) handleCatalogChanges(w http.ResponseWriter, r *http.Request) {
	caller, ok := CallerFromContext(r.Context())
	if !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	afterSeq, _ := strconv.ParseInt(r.URL.Query().Get("afterSeq"), 10, 64)
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit <= 0 || limit > 1000 {
		limit = 500
	}

	allowedLibs, err := s.store.AllowedBrowseLibraryIDs(r.Context(), caller.NodeID)
	if err != nil {
		http.Error(w, "permission lookup failed", http.StatusInternalServerError)
		return
	}
	allowedSlice := sortedLibraryIDs(storage.AllowedLibraryIDSlice(allowedLibs))

	// Filter strictly to libraries where caller has can_browse = 1 IN SQL before
	// applying LIMIT so unshared entries between shared works never stall sync.
	filtered, nextSeq, hasMore, err := s.store.ChangesSinceForLibraries(r.Context(), s.id.NodeID, afterSeq, limit, allowedSlice)
	if err != nil {
		http.Error(w, "catalog changes failed", http.StatusInternalServerError)
		return
	}
	resp := CatalogChangesResponse{
		NodeID:           s.id.NodeID,
		MaxSeq:           nextSeq,
		HasMore:          hasMore,
		PermVersion:      caller.GrantedPermVersion,
		AllowedLibraries: allowedSlice,
		Entries:          filtered,
	}
	if !hasMore && r.URL.Query().Get("includeHash") == "1" {
		if hash, _, _, herr := s.store.CatalogManifestHash(r.Context(), s.id.NodeID, allowedSlice); herr == nil {
			resp.SnapshotHash = hash
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

func (s *Server) handleMetadataSummaries(w http.ResponseWriter, r *http.Request) {
	caller, ok := CallerFromContext(r.Context())
	if !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	var body struct {
		MediaIDs []identity.MediaID `json:"mediaIds"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&body); err != nil {
		http.Error(w, "invalid summaries request", http.StatusBadRequest)
		return
	}
	if len(body.MediaIDs) > 100 {
		body.MediaIDs = body.MediaIDs[:100]
	}

	allowedLibs, err := s.store.AllowedBrowseLibraryIDs(r.Context(), caller.NodeID)
	if err != nil {
		http.Error(w, "permission lookup failed", http.StatusInternalServerError)
		return
	}

	out := make([]RemoteSummary, 0, len(body.MediaIDs))
	for _, mid := range body.MediaIDs {
		if !s.mediaAuthorized(r.Context(), mid, allowedLibs) {
			continue
		}
		wk, err := s.store.GetWork(r.Context(), mid)
		if err != nil {
			continue
		}
		rel, _ := s.store.GetWorkRelations(r.Context(), mid)
		eds, _ := s.store.ListEditions(r.Context(), mid)
		files, _ := s.store.ListMediaFiles(r.Context(), mid)
		codec, hasAV1 := summarizeAllowedCodecs(files, allowedLibs)
		out = append(out, RemoteSummary{
			MediaID:          wk.MediaID,
			NodeID:           s.id.NodeID,
			Namespace:        wk.Namespace,
			Code:             wk.Code,
			Title:            wk.Title,
			ReleaseDate:      wk.ReleaseDate,
			StudioName:       rel.StudioName,
			EditionCount:     len(eds),
			HasCover:         wk.CoverAsset != "",
			MetadataRevision: wk.MetadataRevision,
			VideoCodec:       codec,
			HasAV1:           hasAV1,
		})
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"summaries": out})
}

func (s *Server) handleRemoteWorkDetail(w http.ResponseWriter, r *http.Request) {
	caller, ok := CallerFromContext(r.Context())
	if !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	mid := identity.MediaID(r.PathValue("mediaID"))
	if !identity.ValidID(string(mid)) {
		http.Error(w, "invalid mediaId", http.StatusBadRequest)
		return
	}
	allowedLibs, err := s.store.AllowedBrowseLibraryIDs(r.Context(), caller.NodeID)
	if err != nil || !s.mediaAuthorized(r.Context(), mid, allowedLibs) {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}

	wk, err := s.store.GetWork(r.Context(), mid)
	if err != nil {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	rel, _ := s.store.GetWorkRelations(r.Context(), mid)
	eds, _ := s.store.ListEditions(r.Context(), mid)
	files, _ := s.store.ListMediaFiles(r.Context(), mid)
	playLibs, _ := s.store.AllowedPlayLibraryIDs(r.Context(), caller.NodeID)

	// Sanitize remote files: ONLY FileID and specs, NEVER RootPath or RelPath!
	specs := make([]RemoteFileSpec, 0, len(files))
	allowedEds := map[identity.EditionID]bool{}
	edSingleDur := map[identity.EditionID]int64{}
	edMulti := map[identity.EditionID]bool{}
	edPart1Count := map[identity.EditionID]int{}
	for _, f := range files {
		if !allowedLibs[f.LibraryID] {
			continue
		}
		allowedEds[f.EditionID] = true
		if f.PartNumber > 1 {
			edMulti[f.EditionID] = true
			delete(edSingleDur, f.EditionID)
		} else if f.PartNumber == 1 {
			edPart1Count[f.EditionID]++
			if edPart1Count[f.EditionID] > 1 {
				edMulti[f.EditionID] = true
				delete(edSingleDur, f.EditionID)
			} else if !edMulti[f.EditionID] && f.DurationMs > edSingleDur[f.EditionID] {
				edSingleDur[f.EditionID] = f.DurationMs
			}
		} else if !edMulti[f.EditionID] && f.DurationMs > edSingleDur[f.EditionID] {
			edSingleDur[f.EditionID] = f.DurationMs
		}
		specs = append(specs, RemoteFileSpec{
			FileID:      f.FileID,
			NodeID:      s.id.NodeID,
			LibraryID:   f.LibraryID,
			EditionID:   f.EditionID,
			PartNumber:  f.PartNumber,
			DurationMs:  f.DurationMs,
			VideoCodec:  f.VideoCodec,
			AudioCodec:  f.AudioCodec,
			Container:   f.Container,
			Width:       f.Width,
			Height:      f.Height,
			SizeBytes:   f.SizeBytes,
			ContentHash: f.ContentHash,
			Available:   f.Available,
			CanPlay:     playLibs[f.LibraryID],
		})
	}
	visibleEds := make([]identity.Edition, 0, len(allowedEds))
	for _, ed := range eds {
		if allowedEds[ed.EditionID] {
			if ed.DurationMs <= 0 && ed.PartCount <= 1 {
				if d := edSingleDur[ed.EditionID]; d > 0 {
					ed.DurationMs = d
				}
			}
			visibleEds = append(visibleEds, ed)
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(RemoteWorkDetail{
		NodeID:       s.id.NodeID,
		Work:         wk,
		Relations:    rel,
		Editions:     visibleEds,
		Files:        specs,
		CanTranscode: s.CanTranscode(),
	})
}

func (s *Server) handleRemoteCover(coverPathFn func(string) (string, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		caller, ok := CallerFromContext(r.Context())
		if !ok || coverPathFn == nil {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		mid := identity.MediaID(r.PathValue("mediaID"))
		allowedLibs, err := s.store.AllowedBrowseLibraryIDs(r.Context(), caller.NodeID)
		if err != nil || !s.mediaAuthorized(r.Context(), mid, allowedLibs) {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		wk, err := s.store.GetWork(r.Context(), mid)
		if err != nil || wk.CoverAsset == "" {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		abs, err := coverPathFn(wk.CoverAsset)
		if err != nil {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		http.ServeFile(w, r, abs)
	}
}

func (s *Server) handleRemoteSearch(w http.ResponseWriter, r *http.Request) {
	caller, ok := CallerFromContext(r.Context())
	if !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	q := strings.TrimSpace(r.URL.Query().Get("q"))
	if q == "" {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"summaries": []RemoteSummary{}})
		return
	}
	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	if page < 1 {
		page = 1
	}
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit <= 0 || limit > 48 {
		limit = 24
	}
	allowedLibs, err := s.store.AllowedBrowseLibraryIDs(r.Context(), caller.NodeID)
	if err != nil {
		http.Error(w, "permission lookup failed", http.StatusInternalServerError)
		return
	}
	allowedSlice := sortedLibraryIDs(storage.AllowedLibraryIDSlice(allowedLibs))
	if len(allowedSlice) == 0 {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(RemoteSearchResponse{Summaries: []RemoteSummary{}, Total: 0, Page: page, Size: limit})
		return
	}
	ids, total, err := s.store.QueryWorksFiltered(r.Context(), storage.WorkFilter{
		Query: q, LibraryIDs: allowedSlice, Page: page, PageSize: limit,
	})
	if err != nil {
		http.Error(w, "search failed", http.StatusInternalServerError)
		return
	}
	out := make([]RemoteSummary, 0, len(ids))
	for _, mid := range ids {
		wk, err := s.store.GetWork(r.Context(), mid)
		if err != nil {
			continue
		}
		rel, _ := s.store.GetWorkRelations(r.Context(), mid)
		eds, _ := s.store.ListEditions(r.Context(), mid)
		files, _ := s.store.ListMediaFiles(r.Context(), mid)
		codec, hasAV1 := summarizeAllowedCodecs(files, allowedLibs)
		out = append(out, RemoteSummary{
			MediaID:          wk.MediaID,
			NodeID:           s.id.NodeID,
			Namespace:        wk.Namespace,
			Code:             wk.Code,
			Title:            wk.Title,
			ReleaseDate:      wk.ReleaseDate,
			StudioName:       rel.StudioName,
			EditionCount:     len(eds),
			HasCover:         wk.CoverAsset != "",
			MetadataRevision: wk.MetadataRevision,
			VideoCodec:       codec,
			HasAV1:           hasAV1,
		})
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(RemoteSearchResponse{
		Summaries: out,
		Total:     total,
		Page:      page,
		Size:      limit,
	})
}

func (s *Server) mediaAuthorized(ctx context.Context, mid identity.MediaID, allowed map[identity.LibraryID]bool) bool {
	if len(allowed) == 0 {
		return false
	}
	files, err := s.store.ListMediaFiles(ctx, mid)
	if err != nil {
		return false
	}
	for _, f := range files {
		if allowed[f.LibraryID] {
			return true
		}
	}
	return false
}

func sortedLibraryIDs(in []identity.LibraryID) []identity.LibraryID {
	out := make([]identity.LibraryID, len(in))
	copy(out, in)
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func summarizeAllowedCodecs(files []identity.MediaFile, allowed map[identity.LibraryID]bool) (string, bool) {
	var primary string
	var hasAV1 bool
	for _, f := range files {
		if !allowed[f.LibraryID] || !f.Available {
			continue
		}
		c := strings.ToLower(strings.TrimSpace(f.VideoCodec))
		if primary == "" && c != "" {
			primary = c
		}
		if c == "av1" || c == "av01" {
			hasAV1 = true
			primary = "av1"
		}
	}
	return primary, hasAV1
}

// FetchCatalogManifest fetches the caller's authorized catalog manifest from
// peerRec over pinned mTLS 1.3.
func FetchCatalogManifest(ctx context.Context, localID Identity, peerRec storage.PairedPeer) (CatalogManifestResponse, error) {
	return FetchCatalogManifestWithName(ctx, localID, "", peerRec)
}

// FetchCatalogManifestWithName behaves like FetchCatalogManifest and attaches
// localName via HeaderDisplayName so both peers exchange display name updates
// during routine catalog sync without an extra round-trip.
func FetchCatalogManifestWithName(ctx context.Context, localID Identity, localName string, peerRec storage.PairedPeer) (CatalogManifestResponse, error) {
	cli := NewPinnedHTTPClient(localID, peerRec.CertSHA256, 10*time.Second)
	defer cli.CloseIdleConnections()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+peerRec.Address+"/peer/v1/catalog/manifest", nil)
	if err != nil {
		return CatalogManifestResponse{}, err
	}
	setDisplayNameHeader(req.Header, localName)
	setMyGoNodeIDHeader(req.Header, localID.MyGoNodeID)
	resp, err := cli.Do(req)
	if err != nil {
		return CatalogManifestResponse{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusForbidden {
		return CatalogManifestResponse{}, fmt.Errorf("%w: catalog manifest denied (403)", ErrPeerRevoked)
	}
	if resp.StatusCode != http.StatusOK {
		return CatalogManifestResponse{}, fmt.Errorf("peer: catalog manifest HTTP %d", resp.StatusCode)
	}
	var out CatalogManifestResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&out); err != nil {
		return CatalogManifestResponse{}, err
	}
	out.MyGoNodeID = identity.NormalizeMyGoNodeID(out.MyGoNodeID)
	if out.MyGoNodeID == "" {
		out.MyGoNodeID = DecodeMyGoNodeIDHeader(resp.Header.Get(HeaderMyGoNodeID()))
	}
	if rawHdr := resp.Header.Get(HeaderDisplayName()); rawHdr != "" {
		out.NameHeaderSeen = true
		if out.DisplayName == "" {
			if dn, ok := DecodeDisplayNameHeader(rawHdr); ok {
				out.DisplayName = dn
			}
		}
	}
	return out, nil
}

// FetchCatalogSnapshot fetches one deterministic page of the caller's active
// authorized catalog snapshot from peerRec.
func FetchCatalogSnapshot(ctx context.Context, localID Identity, peerRec storage.PairedPeer, offset, limit int) (CatalogSnapshotResponse, error) {
	if limit <= 0 {
		limit = 1000
	}
	cli := NewPinnedHTTPClient(localID, peerRec.CertSHA256, 20*time.Second)
	defer cli.CloseIdleConnections()
	u := fmt.Sprintf("https://%s/peer/v1/catalog/snapshot?offset=%d&limit=%d", peerRec.Address, offset, limit)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return CatalogSnapshotResponse{}, err
	}
	resp, err := cli.Do(req)
	if err != nil {
		return CatalogSnapshotResponse{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusForbidden {
		return CatalogSnapshotResponse{}, fmt.Errorf("%w: catalog snapshot denied (403)", ErrPeerRevoked)
	}
	if resp.StatusCode != http.StatusOK {
		return CatalogSnapshotResponse{}, fmt.Errorf("peer: catalog snapshot HTTP %d", resp.StatusCode)
	}
	var out CatalogSnapshotResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, 32<<20)).Decode(&out); err != nil {
		return CatalogSnapshotResponse{}, err
	}
	return out, nil
}

// FetchCatalogChanges pulls incremental lightweight catalog entries from
// peerRec with seq > afterSeq over pinned mTLS 1.3.
func FetchCatalogChanges(ctx context.Context, localID Identity, peerRec storage.PairedPeer, afterSeq int64, limit int) (CatalogChangesResponse, error) {
	if limit <= 0 {
		limit = 500
	}
	cli := NewPinnedHTTPClient(localID, peerRec.CertSHA256, 10*time.Second)
	defer cli.CloseIdleConnections()
	u := fmt.Sprintf("https://%s/peer/v1/catalog/changes?afterSeq=%d&limit=%d", peerRec.Address, afterSeq, limit)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return CatalogChangesResponse{}, err
	}
	resp, err := cli.Do(req)
	if err != nil {
		return CatalogChangesResponse{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusForbidden {
		return CatalogChangesResponse{}, fmt.Errorf("%w: catalog access denied (403)", ErrPeerRevoked)
	}
	if resp.StatusCode != http.StatusOK {
		return CatalogChangesResponse{}, fmt.Errorf("peer: catalog changes HTTP %d", resp.StatusCode)
	}
	var out CatalogChangesResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, 16<<20)).Decode(&out); err != nil {
		return CatalogChangesResponse{}, err
	}
	return out, nil
}

// FetchMetadataSummaries requests on-demand lightweight metadata summaries for
// up to 100 mediaIDs from peerRec.
func FetchMetadataSummaries(ctx context.Context, localID Identity, peerRec storage.PairedPeer, mediaIDs []identity.MediaID) ([]RemoteSummary, error) {
	if len(mediaIDs) == 0 {
		return nil, nil
	}
	cli := NewPinnedHTTPClient(localID, peerRec.CertSHA256, 6*time.Second)
	defer cli.CloseIdleConnections()
	payload, _ := json.Marshal(map[string]any{"mediaIds": mediaIDs})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+peerRec.Address+"/peer/v1/metadata/summaries", bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := cli.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("peer: summaries HTTP %d", resp.StatusCode)
	}
	var wire struct {
		Summaries []RemoteSummary `json:"summaries"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&wire); err != nil {
		return nil, err
	}
	return wire.Summaries, nil
}

// FetchRemoteWorkDetail fetches full metadata and FileID specs (zero remote
// disk paths) for mediaID from peerRec.
func FetchRemoteWorkDetail(ctx context.Context, localID Identity, peerRec storage.PairedPeer, mediaID identity.MediaID) (RemoteWorkDetail, error) {
	cli := NewPinnedHTTPClient(localID, peerRec.CertSHA256, 8*time.Second)
	defer cli.CloseIdleConnections()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+peerRec.Address+"/peer/v1/works/"+string(mediaID), nil)
	if err != nil {
		return RemoteWorkDetail{}, err
	}
	resp, err := cli.Do(req)
	if err != nil {
		return RemoteWorkDetail{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return RemoteWorkDetail{}, fmt.Errorf("peer: work detail HTTP %d", resp.StatusCode)
	}
	var out RemoteWorkDetail
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&out); err != nil {
		return RemoteWorkDetail{}, err
	}
	return out, nil
}

// SearchRemotePeer runs a paginated distributed full-text query against peerRec.
func SearchRemotePeer(ctx context.Context, localID Identity, peerRec storage.PairedPeer, query string, page, limit int) (RemoteSearchResponse, error) {
	if page < 1 {
		page = 1
	}
	if limit <= 0 {
		limit = 24
	}
	cli := NewPinnedHTTPClient(localID, peerRec.CertSHA256, 3*time.Second)
	defer cli.CloseIdleConnections()
	u := fmt.Sprintf("https://%s/peer/v1/search?q=%s&page=%d&limit=%d", peerRec.Address, url.QueryEscape(query), page, limit)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return RemoteSearchResponse{}, err
	}
	resp, err := cli.Do(req)
	if err != nil {
		return RemoteSearchResponse{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return RemoteSearchResponse{}, fmt.Errorf("peer: search HTTP %d", resp.StatusCode)
	}
	var wire RemoteSearchResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&wire); err != nil {
		return RemoteSearchResponse{}, err
	}
	return wire, nil
}

// Default timeouts for /peer/v1/sync/* RPCs and chunked Range downloads.
const (
	DefaultSyncRPCTimeout            = 30 * time.Second
	DefaultSyncChunkTimeout          = 60 * time.Second
	DefaultSyncResponseHeaderTimeout = 30 * time.Second
)

// HTTPError reports a non-2xx HTTP status returned by a remote peer RPC.
// Notes: Body holds up to 64 KiB of the raw response so callers can inspect
// structured 409/423 payloads; Error() returns a redacted summary.
type HTTPError struct {
	Method     string
	Path       string
	StatusCode int
	Body       []byte
}

// Error returns a concise, redacted description of the HTTP failure.
func (e *HTTPError) Error() string {
	msg := strings.TrimSpace(string(e.Body))
	if len(msg) > 256 {
		msg = msg[:256]
	}
	msg = storage.RedactLog(msg)
	if msg == "" {
		return fmt.Sprintf("peer: %s %s HTTP %d", e.Method, e.Path, e.StatusCode)
	}
	return fmt.Sprintf("peer: %s %s HTTP %d: %s", e.Method, e.Path, e.StatusCode, msg)
}

// SyncChunkResponse holds the open body and metadata headers for one chunked
// GET /peer/v1/sync/files/{fileID}/download Range request.
// Side effects: callers MUST call Body.Close() to release the connection and
// cancel the per-chunk timeout context.
type SyncChunkResponse struct {
	StatusCode int
	Body       io.ReadCloser
	SHA256     string
	TotalSize  int64
	SyncFileID string
}

type cancelReadCloser struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (c *cancelReadCloser) Close() error {
	err := c.ReadCloser.Close()
	c.cancel()
	return err
}

// SyncClient wraps a pinned mTLS 1.3 HTTP client configured specifically for
// /peer/v1/sync/* RPCs and chunked Range downloads (Client.Timeout == 0 with
// ResponseHeaderTimeout and per-request/per-chunk context deadlines).
// Notes: Automatically fails over across all known peer addresses on transport
// errors and promotes the working endpoint.
type SyncClient struct {
	mu           sync.Mutex
	baseURLs     []string
	onAddrWorked func(addr string)
	httpClient   *http.Client
	rpcTimeout   time.Duration
	chunkTimeout time.Duration
}

// NewSyncClient creates a pinned mTLS 1.3 SyncClient targeting peerRec's
// effective addresses in preference order.
// Notes: Uses NewPinnedStreamingHTTPClient so Client.Timeout is 0 and long
// chunked transfers are never aborted by NewPinnedHTTPClient's 10s default.
func NewSyncClient(localID Identity, peerRec storage.PairedPeer) *SyncClient {
	cli := NewPinnedStreamingHTTPClient(localID, peerRec.CertSHA256, DefaultSyncResponseHeaderTimeout)
	addrs := peerRec.EffectiveAddresses()
	urls := make([]string, 0, len(addrs))
	for _, a := range addrs {
		if a = strings.TrimSpace(a); a != "" {
			urls = append(urls, "https://"+a)
		}
	}
	return &SyncClient{
		baseURLs:     urls,
		httpClient:   cli,
		rpcTimeout:   DefaultSyncRPCTimeout,
		chunkTimeout: DefaultSyncChunkTimeout,
	}
}

// NewSyncClientWithHTTP creates a SyncClient backed by a caller-supplied base
// URL (e.g. from httptest.NewTLSServer) and HTTP client.
func NewSyncClientWithHTTP(baseURL string, cli *http.Client) *SyncClient {
	u := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	var urls []string
	if u != "" {
		urls = []string{u}
	}
	return &SyncClient{
		baseURLs:     urls,
		httpClient:   cli,
		rpcTimeout:   DefaultSyncRPCTimeout,
		chunkTimeout: DefaultSyncChunkTimeout,
	}
}

// SetOnAddressWorked registers an optional callback invoked when a fallback
// address succeeds so callers can promote it in storage.
func (c *SyncClient) SetOnAddressWorked(fn func(addr string)) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.onAddrWorked = fn
	c.mu.Unlock()
}

func (c *SyncClient) candidateBaseURLs() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.baseURLs...)
}

func (c *SyncClient) promoteBaseURL(worked string) {
	c.mu.Lock()
	if len(c.baseURLs) == 0 || c.baseURLs[0] == worked {
		c.mu.Unlock()
		return
	}
	for i, u := range c.baseURLs {
		if u == worked {
			copy(c.baseURLs[1:i+1], c.baseURLs[0:i])
			c.baseURLs[0] = worked
			break
		}
	}
	cb := c.onAddrWorked
	c.mu.Unlock()
	if cb != nil {
		addr := strings.TrimPrefix(strings.TrimPrefix(worked, "https://"), "http://")
		if addr != "" {
			cb(addr)
		}
	}
}

// HTTPClient returns the underlying *http.Client (useful for inspecting
// transport timeout settings in tests).
func (c *SyncClient) HTTPClient() *http.Client { return c.httpClient }

// CloseIdleConnections releases any idle pooled TLS connections.
func (c *SyncClient) CloseIdleConnections() {
	if c != nil && c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
}

func withMinTimeout(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	if d <= 0 {
		return context.WithCancel(ctx)
	}
	if dl, ok := ctx.Deadline(); ok && time.Until(dl) <= d {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, d)
}

// DoJSON sends a JSON request to path on the remote peer (failing over across
// fallback addresses on transport errors) and decodes the 2xx JSON response
// into out (when out != nil).
func (c *SyncClient) DoJSON(ctx context.Context, method, path string, in, out any, maxRespBytes int64) error {
	bases := c.candidateBaseURLs()
	if len(bases) == 0 {
		return fmt.Errorf("peer: empty address")
	}
	var payload []byte
	if in != nil {
		var err error
		payload, err = json.Marshal(in)
		if err != nil {
			return err
		}
	}
	var lastErr error
	for _, base := range bases {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		rctx, cancel := withMinTimeout(ctx, c.rpcTimeout)
		var bodyReader io.Reader
		if payload != nil {
			bodyReader = bytes.NewReader(payload)
		}
		req, err := http.NewRequestWithContext(rctx, method, base+path, bodyReader)
		if err != nil {
			cancel()
			return err
		}
		if payload != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := c.httpClient.Do(req)
		if err != nil {
			cancel()
			lastErr = err
			continue
		}
		c.promoteBaseURL(base)
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			b, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
			_ = resp.Body.Close()
			cancel()
			return &HTTPError{Method: method, Path: path, StatusCode: resp.StatusCode, Body: b}
		}
		if out == nil {
			_ = resp.Body.Close()
			cancel()
			return nil
		}
		if maxRespBytes <= 0 {
			maxRespBytes = 16 << 20
		}
		decErr := json.NewDecoder(io.LimitReader(resp.Body, maxRespBytes)).Decode(out)
		_ = resp.Body.Close()
		cancel()
		return decErr
	}
	return lastErr
}

// GetSyncLibraries calls GET /peer/v1/sync/libraries.
func (c *SyncClient) GetSyncLibraries(ctx context.Context, out any) error {
	return c.DoJSON(ctx, http.MethodGet, "/peer/v1/sync/libraries", nil, out, 8<<20)
}

// CreateSyncRequest sends a user-visible library sync request to a paired PC.
func (c *SyncClient) CreateSyncRequest(ctx context.Context, in, out any) error {
	return c.DoJSON(ctx, http.MethodPost, "/peer/v1/sync/requests", in, out, 1<<20)
}

// AcceptSyncRequest confirms a request and names the recipient's selected library.
func (c *SyncClient) AcceptSyncRequest(ctx context.Context, requestID string, in, out any) error {
	return c.DoJSON(ctx, http.MethodPost, "/peer/v1/sync/requests/"+url.PathEscape(strings.TrimSpace(requestID))+"/accept", in, out, 1<<20)
}

// DeclineSyncRequest rejects a user-visible library sync request.
func (c *SyncClient) DeclineSyncRequest(ctx context.Context, requestID string, out any) error {
	return c.DoJSON(ctx, http.MethodPost, "/peer/v1/sync/requests/"+url.PathEscape(strings.TrimSpace(requestID))+"/decline", nil, out, 1<<20)
}

// CancelSyncRequest withdraws a previously sent library sync request.
func (c *SyncClient) CancelSyncRequest(ctx context.Context, requestID string, out any) error {
	return c.DoJSON(ctx, http.MethodPost, "/peer/v1/sync/requests/"+url.PathEscape(strings.TrimSpace(requestID))+"/cancel", nil, out, 1<<20)
}

// BindSyncLibrary calls POST /peer/v1/sync/libraries/{libraryID}/bind.
func (c *SyncClient) BindSyncLibrary(ctx context.Context, libraryID identity.LibraryID, in, out any) error {
	return c.DoJSON(ctx, http.MethodPost, "/peer/v1/sync/libraries/"+string(libraryID)+"/bind", in, out, 1<<20)
}

// GetSyncPolicy calls GET /peer/v1/sync/libraries/{libraryID}/policy.
func (c *SyncClient) GetSyncPolicy(ctx context.Context, libraryID identity.LibraryID, out any) error {
	return c.DoJSON(ctx, http.MethodGet, "/peer/v1/sync/libraries/"+string(libraryID)+"/policy", nil, out, 4<<20)
}

// FetchSyncFingerprintIndex calls POST /peer/v1/sync/libraries/{libraryID}/fingerprint-index.
func (c *SyncClient) FetchSyncFingerprintIndex(ctx context.Context, libraryID identity.LibraryID, in, out any) error {
	return c.DoJSON(ctx, http.MethodPost, "/peer/v1/sync/libraries/"+string(libraryID)+"/fingerprint-index", in, out, 32<<20)
}

// FetchSyncHashes calls POST /peer/v1/sync/libraries/{libraryID}/hashes.
func (c *SyncClient) FetchSyncHashes(ctx context.Context, libraryID identity.LibraryID, in, out any) error {
	return c.DoJSON(ctx, http.MethodPost, "/peer/v1/sync/libraries/"+string(libraryID)+"/hashes", in, out, 4<<20)
}

// GetSyncFileChanges calls GET /peer/v1/sync/libraries/{libraryID}/files/changes.
func (c *SyncClient) GetSyncFileChanges(ctx context.Context, libraryID identity.LibraryID, afterSeq int64, limit int, out any) error {
	if limit <= 0 || limit > 500 {
		limit = 500
	}
	p := fmt.Sprintf("/peer/v1/sync/libraries/%s/files/changes?afterSeq=%d&limit=%d", libraryID, afterSeq, limit)
	return c.DoJSON(ctx, http.MethodGet, p, nil, out, 32<<20)
}

// GetSyncMetadataChanges calls GET /peer/v1/sync/libraries/{libraryID}/metadata/changes.
func (c *SyncClient) GetSyncMetadataChanges(ctx context.Context, libraryID identity.LibraryID, afterSeq int64, limit int, out any) error {
	if limit <= 0 || limit > 200 {
		limit = 200
	}
	p := fmt.Sprintf("/peer/v1/sync/libraries/%s/metadata/changes?afterSeq=%d&limit=%d", libraryID, afterSeq, limit)
	return c.DoJSON(ctx, http.MethodGet, p, nil, out, 32<<20)
}

// ApplySyncInitial calls POST /peer/v1/sync/libraries/{libraryID}/initial-sync/apply.
func (c *SyncClient) ApplySyncInitial(ctx context.Context, libraryID identity.LibraryID, in, out any) error {
	return c.DoJSON(ctx, http.MethodPost, "/peer/v1/sync/libraries/"+string(libraryID)+"/initial-sync/apply", in, out, 8<<20)
}

// PushSyncGuard calls POST /peer/v1/sync/guard.
func (c *SyncClient) PushSyncGuard(ctx context.Context, in any) error {
	return c.DoJSON(ctx, http.MethodPost, "/peer/v1/sync/guard", in, nil, 1<<20)
}

// PostSyncNotify calls POST /peer/v1/sync/notify.
func (c *SyncClient) PostSyncNotify(ctx context.Context, in any) error {
	return c.DoJSON(ctx, http.MethodPost, "/peer/v1/sync/notify", in, nil, 1<<20)
}

// SyncProgressHint optionally informs the serving peer of the pulling batch's
// aggregate file and byte progress so both sender and receiver interfaces can
// report consistent transfer progress.
// Notes: carries only non-negative counts and byte totals; never includes paths.
type SyncProgressHint struct {
	CompletedFiles int
	TotalFiles     int
	CompletedBytes int64
	TotalBytes     int64
}

// DownloadSyncFileRange requests the inclusive byte range [start, end] of
// GET /peer/v1/sync/files/{fileID}/download using a per-chunk 60s timeout
// context (never bounded by a whole-request Client.Timeout).
// Inputs: start >= 0 and end >= start.
// Returns: SyncChunkResponse whose Body must be closed by the caller.
func (c *SyncClient) DownloadSyncFileRange(ctx context.Context, fileID identity.FileID, start, end int64) (SyncChunkResponse, error) {
	return c.DownloadSyncFileRangeWithHint(ctx, fileID, start, end, SyncProgressHint{})
}

// DownloadSyncFileRangeWithHint requests the inclusive byte range [start, end]
// of GET /peer/v1/sync/files/{fileID}/download and attaches an optional
// aggregate Sync-Progress header for sender-side progress visibility.
// Inputs: fileID, inclusive byte bounds [start, end], and optional batch hint.
// Returns: SyncChunkResponse whose Body must be closed by the caller.
func (c *SyncClient) DownloadSyncFileRangeWithHint(ctx context.Context, fileID identity.FileID, start, end int64, hint SyncProgressHint) (SyncChunkResponse, error) {
	bases := c.candidateBaseURLs()
	if len(bases) == 0 {
		return SyncChunkResponse{}, fmt.Errorf("peer: empty address")
	}
	path := "/peer/v1/sync/files/" + string(fileID) + "/download"
	var lastErr error
	for _, base := range bases {
		if ctx.Err() != nil {
			return SyncChunkResponse{}, ctx.Err()
		}
		cctx, cancel := withMinTimeout(ctx, c.chunkTimeout)
		req, err := http.NewRequestWithContext(cctx, http.MethodGet, base+path, nil)
		if err != nil {
			cancel()
			return SyncChunkResponse{}, err
		}
		if start >= 0 && end >= start {
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))
		}
		if hint.TotalFiles > 0 || hint.TotalBytes > 0 {
			cf := max(0, hint.CompletedFiles)
			tf := max(cf, hint.TotalFiles)
			cb := max(int64(0), hint.CompletedBytes)
			tb := max(cb, hint.TotalBytes)
			req.Header.Set(domain.Header("Sync-Progress"), fmt.Sprintf("%d/%d,%d/%d", cf, tf, cb, tb))
		}
		resp, err := c.httpClient.Do(req)
		if err != nil {
			cancel()
			lastErr = err
			continue
		}
		c.promoteBaseURL(base)
		if resp.StatusCode != http.StatusPartialContent && resp.StatusCode != http.StatusOK {
			b, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
			_ = resp.Body.Close()
			cancel()
			return SyncChunkResponse{}, &HTTPError{Method: http.MethodGet, Path: path, StatusCode: resp.StatusCode, Body: b}
		}
		totalSize, _ := strconv.ParseInt(strings.TrimSpace(resp.Header.Get(domain.Header("Size"))), 10, 64)
		return SyncChunkResponse{
			StatusCode: resp.StatusCode,
			Body:       &cancelReadCloser{ReadCloser: resp.Body, cancel: cancel},
			SHA256:     strings.TrimSpace(resp.Header.Get(domain.Header("SHA256"))),
			TotalSize:  totalSize,
			SyncFileID: strings.TrimSpace(resp.Header.Get(domain.Header("Sync-File-ID"))),
		}, nil
	}
	return SyncChunkResponse{}, lastErr
}

// DownloadSyncSidecar fetches GET /peer/v1/sync/libraries/{libraryID}/sidecars/{sidecarHash}.
func (c *SyncClient) DownloadSyncSidecar(ctx context.Context, libraryID identity.LibraryID, sidecarHash string, maxBytes int64) ([]byte, error) {
	path := fmt.Sprintf("/peer/v1/sync/libraries/%s/sidecars/%s", libraryID, url.PathEscape(sidecarHash))
	return c.downloadBytes(ctx, path, maxBytes)
}

// DownloadSyncAsset fetches GET /peer/v1/sync/assets/{assetName}?libraryId={libraryID}.
func (c *SyncClient) DownloadSyncAsset(ctx context.Context, assetName string, libraryID identity.LibraryID, maxBytes int64) ([]byte, error) {
	path := fmt.Sprintf("/peer/v1/sync/assets/%s?libraryId=%s", url.PathEscape(assetName), url.QueryEscape(string(libraryID)))
	return c.downloadBytes(ctx, path, maxBytes)
}

func (c *SyncClient) downloadBytes(ctx context.Context, path string, maxBytes int64) ([]byte, error) {
	bases := c.candidateBaseURLs()
	if len(bases) == 0 {
		return nil, fmt.Errorf("peer: empty address")
	}
	if maxBytes <= 0 {
		maxBytes = 32 << 20
	}
	var lastErr error
	for _, base := range bases {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		rctx, cancel := withMinTimeout(ctx, c.chunkTimeout)
		req, err := http.NewRequestWithContext(rctx, http.MethodGet, base+path, nil)
		if err != nil {
			cancel()
			return nil, err
		}
		resp, err := c.httpClient.Do(req)
		if err != nil {
			cancel()
			lastErr = err
			continue
		}
		c.promoteBaseURL(base)
		if resp.StatusCode != http.StatusOK {
			b, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
			_ = resp.Body.Close()
			cancel()
			return nil, &HTTPError{Method: http.MethodGet, Path: path, StatusCode: resp.StatusCode, Body: b}
		}
		data, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
		_ = resp.Body.Close()
		cancel()
		if err != nil {
			return nil, err
		}
		if int64(len(data)) > maxBytes {
			return nil, fmt.Errorf("peer: %s response exceeds %d byte limit", path, maxBytes)
		}
		return data, nil
	}
	return nil, lastErr
}
