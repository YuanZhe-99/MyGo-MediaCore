package core

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// LibraryQuery describes a single library page. Entity IDs belong to the selected node, local by default.
type LibraryQuery struct {
	Scope, Query, Sort                             string
	NodeID                                         identity.NodeID
	LibraryID                                      identity.LibraryID
	Filter                                         storage.WorkFilter
	PlayableOnly, AV1Only, MissingOnly, Descending bool
	Seed                                           uint64
	Page, PageSize                                 int
}

// LibraryFacets reads searchable choices inside one node's authorized library scope.
func (n *Node) LibraryFacets(ctx context.Context, node identity.NodeID, lib identity.LibraryID, kind, search string) ([]storage.EntitySummary, error) {
	if node == "" {
		var ids []identity.LibraryID
		if lib != "" {
			ids = []identity.LibraryID{lib}
		}
		return n.store.LibraryFacets(ctx, ids, kind, search)
	}
	p, err := n.store.GetPairedPeer(ctx, node)
	if err != nil {
		return nil, err
	}
	out, err := peer.BrowseMetadata(n.peerRequestContext(ctx, p), n.PeerIdentity(), p, peer.BrowseRequest{LibraryID: lib, Facet: kind, Filter: storage.WorkFilter{Query: search}})
	return out.Choices, err
}

// QueryLibrary merges transient match and sort keys before slicing the catalog and hydrating one page.
// Notes: the usual newest-first view needs no metadata requests outside the visible page.
func (n *Node) QueryLibrary(ctx context.Context, q LibraryQuery) (CatalogSummaryPage, error) {
	return n.QueryLibraryPreview(ctx, q, nil)
}

// QueryLibraryPreview supplies the locally available page before fetching
// missing remote summaries. The callback receives an independent slice.
func (n *Node) QueryLibraryPreview(ctx context.Context, q LibraryQuery, preview func(CatalogSummaryPage)) (CatalogSummaryPage, error) {
	c := storage.CatalogQuery{Scope: q.Scope, NodeID: q.NodeID, LibraryID: q.LibraryID, Page: q.Page, PageSize: q.PageSize, PlayableOnly: q.PlayableOnly, Sort: q.Sort, Descending: q.Descending, Seed: q.Seed}
	f := q.Filter
	f.Query = strings.TrimSpace(q.Query)
	f.HasFilesOnly = true
	f.AvailableOnly = q.PlayableOnly
	f.LibraryIDs = nil
	if q.LibraryID != "" {
		f.LibraryIDs = []identity.LibraryID{q.LibraryID}
	}
	if q.AV1Only {
		f.VideoCodec = "av1"
	}
	facet := f.StudioID != "" || f.SeriesID != "" || f.PerformerID != "" || f.TagID != "" || len(f.TagIDs) > 0
	c.RequireMatch = facet || f.VideoCodec != "" || f.Query != "" || q.MissingOnly
	if !c.RequireMatch && q.Sort != "name" && q.Sort != "year" {
		return n.listCatalogPage(ctx, c, preview)
	}
	c.Keys = make(map[identity.MediaID]string)
	if q.NodeID == "" && q.Scope != "remote" {
		var after identity.MediaID
		for {
			batch, err := n.store.LibraryKeys(ctx, f, q.Sort, after)
			if err != nil {
				return CatalogSummaryPage{}, err
			}
			for _, k := range batch {
				c.Keys[k.ID] = k.Value
				after = k.ID
			}
			if len(batch) < 1000 {
				break
			}
		}
	}
	if q.MissingOnly {
		ids, err := n.missingWorkIDs(ctx, q.LibraryID)
		if err != nil {
			return CatalogSummaryPage{}, err
		}
		keys := make(map[identity.MediaID]string, len(ids))
		for _, id := range ids {
			if value, ok := c.Keys[id]; ok {
				keys[id] = value
			}
		}
		c.Keys = keys
		c.Scope = "all"
	} else if q.Scope != "local" && (q.NodeID != "" || !facet && q.LibraryID == "") {
		peers, err := n.store.ListPairedPeers(ctx)
		if err != nil {
			return CatalogSummaryPage{}, err
		}
		// Merge in a stable order after the workers finish. Local metadata wins ties.
		results := make([][]storage.LibraryKey, len(peers))
		var wg sync.WaitGroup
		slots := make(chan struct{}, 4)
		for i, p := range peers {
			if q.NodeID != "" && q.NodeID != p.NodeID || !p.Online || len(peer.PeerCandidates(p)) == 0 {
				continue
			}
			slots <- struct{}{}
			wg.Go(func() {
				defer func() { <-slots }()
				pctx, cancel := context.WithTimeout(n.peerRequestContext(ctx, p), 12*time.Second)
				defer cancel()
				req := peer.BrowseRequest{LibraryID: q.LibraryID, Filter: f, Field: q.Sort}
				for {
					out, err := peer.BrowseMetadata(pctx, n.PeerIdentity(), p, req)
					if err != nil {
						results[i] = nil
						return
					}
					results[i] = append(results[i], out.Keys...)
					if len(out.Keys) < 1000 {
						return
					}
					req.After = out.Keys[len(out.Keys)-1].ID
				}
			})
		}
		wg.Wait()
		for _, batch := range results {
			for _, k := range batch {
				if _, ok := c.Keys[k.ID]; !ok {
					c.Keys[k.ID] = k.Value
				}
			}
		}
	}
	return n.listCatalogPage(ctx, c, preview)
}
