package peer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// BrowseRequest asks for one page of sort keys or entity choices from a browsable scope.
type BrowseRequest struct {
	LibraryID identity.LibraryID `json:"libraryId,omitempty"`
	Field     string             `json:"field,omitempty"`
	Facet     string             `json:"facet,omitempty"`
	Filter    storage.WorkFilter `json:"filter"`
	After     identity.MediaID   `json:"after,omitempty"`
}

// BrowseResult never contains file paths, images or other work metadata.
type BrowseResult struct {
	Keys    []storage.LibraryKey    `json:"keys,omitempty"`
	Choices []storage.EntitySummary `json:"choices,omitempty"`
}

// handleBrowse rechecks browse grants on every batch, replacing any client-provided library list.
func (s *Server) handleBrowse(w http.ResponseWriter, r *http.Request) {
	caller, ok := CallerFromContext(r.Context())
	if !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	var req BrowseRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&req); err != nil || len(req.Filter.TagIDs) > 100 || len(req.Filter.Query) > 2048 {
		http.Error(w, "invalid filter", http.StatusBadRequest)
		return
	}
	allowed, err := s.store.AllowedBrowseLibraryIDs(r.Context(), caller.NodeID)
	if err != nil {
		http.Error(w, "permission lookup failed", http.StatusInternalServerError)
		return
	}
	f := req.Filter
	f.LibraryIDs = storage.AllowedLibraryIDSlice(allowed)
	if len(f.LibraryIDs) == 0 || req.LibraryID != "" && !allowed[req.LibraryID] {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	if req.LibraryID != "" {
		f.LibraryIDs = []identity.LibraryID{req.LibraryID}
	}
	f.HasFilesOnly = true
	var out BrowseResult
	if req.Facet != "" {
		out.Choices, err = s.store.LibraryFacets(r.Context(), f.LibraryIDs, req.Facet, f.Query)
	} else {
		out.Keys, err = s.store.LibraryKeys(r.Context(), f, req.Field, req.After)
	}
	if err != nil {
		http.Error(w, "browse failed", http.StatusBadRequest)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

// BrowseMetadata requests bounded, on-demand keys over the same pinned channel as other metadata.
func BrowseMetadata(ctx context.Context, local Identity, p storage.PairedPeer, in BrowseRequest) (BrowseResult, error) {
	cli := NewPinnedHTTPClient(local, p.CertSHA256, 6*time.Second)
	defer cli.CloseIdleConnections()
	b, err := json.Marshal(in)
	if err != nil {
		return BrowseResult{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+p.Address+"/peer/v1/metadata/browse", bytes.NewReader(b))
	if err != nil {
		return BrowseResult{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := cli.Do(req)
	if err != nil {
		return BrowseResult{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return BrowseResult{}, fmt.Errorf("peer: browse HTTP %d", resp.StatusCode)
	}
	var result BrowseResult
	if err = json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&result); err != nil {
		return BrowseResult{}, err
	}
	if len(result.Keys) > 1000 || len(result.Choices) > 100 {
		return BrowseResult{}, errors.New("peer: oversized browse result")
	}
	prev := in.After
	for _, k := range result.Keys {
		if !identity.ValidID(string(k.ID)) || k.ID <= prev {
			return BrowseResult{}, errors.New("peer: invalid browse cursor")
		}
		prev = k.ID
	}
	return result, nil
}
