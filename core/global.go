package core

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// PeerSyncSummary summarizes one incremental catalog sync pass across peers.
type PeerSyncSummary struct {
	PeersSynced  int `json:"peersSynced"`
	PeersOffline int `json:"peersOffline"`
	EntriesAdded int `json:"entriesAdded"`
}

// errCatalogAdvanced means an authenticated page has outpaced its manifest.
// Discard it and start from a new manifest before applying any new grants.
var errCatalogAdvanced = errors.New("core: catalog advanced during sync")

// SyncPeer reconciles lightweight catalog state against one paired peer over
// pinned mTLS 1.3. It inspects the peer's authorized manifest first so revoked
// libraries (and their cached metadata/covers) are pruned immediately, newly
// granted libraries trigger a full backfill snapshot, incremental pagination
// follows HasMore across arbitrarily many unshared rows, and any final snapshot
// hash mismatch triggers an automatic full-snapshot recovery.
// Concurrent callers for this peer share a trailing pass. A canceled waiter
// does not cancel the active pass.
func (n *Node) SyncPeer(ctx context.Context, peerNodeID identity.NodeID) (int, error) {
	return n.runCatalogRound(ctx, peerNodeID)
}

// syncPeerCatalog captures one generation for every page and confirmation.
func (n *Node) syncPeerCatalog(ctx context.Context, peerNodeID identity.NodeID) (int, error) {
	rec, session, err := n.store.BeginPeerSession(ctx, peerNodeID)
	if err != nil {
		return 0, err
	}
	defer session.Close()
	count, err := n.fetchPeerCatalog(ctx, rec, session)
	if errors.Is(err, peer.ErrPeerRevoked) {
		return count, n.confirmRemoteRevocation(ctx, rec, session)
	}
	if err == nil {
		_ = session.ObserveOutbound(ctx, true, nil)
	} else if ctx.Err() == nil && !errors.Is(err, peer.ErrPeerForbidden) && !errors.Is(err, errCatalogAdvanced) {
		_ = session.ObserveOutbound(ctx, false, nil)
	}
	n.notify()
	return count, err
}

// fetchPeerCatalog performs network reads outside the pairing commit lock.
func (n *Node) fetchPeerCatalog(ctx context.Context, rec storage.PairedPeer, session *storage.PeerSession) (int, error) {
	peerNodeID := rec.NodeID
	localName := strings.TrimSpace(n.Config().DisplayName)
	ctx = n.peerRequestContext(ctx, rec)
	manifest, err := peer.FetchCatalogManifestWithName(ctx, n.PeerIdentity(), localName, rec)
	if err != nil {
		return 0, err
	}
	if manifest.NodeID != peerNodeID || manifest.Count < 0 {
		return 0, errors.New("core: invalid catalog manifest")
	}
	if job, ok := ctx.Value(recoveryKey{}).(*catalogRecovery); ok {
		n.recoveryPhase(job, true)
	}
	matched := manifest.MatchedEndpoint
	if manifest.AdvertisedEndpoints != nil {
		if err := session.Apply(ctx, func() error {
			_, err := n.applyRemoteAdvertisedEndpoints(ctx, peerNodeID, matched.Addr, manifest.AdvertisedEndpoints)
			return err
		}); err != nil {
			return 0, err
		}
	}
	known := slices.ContainsFunc(peer.PeerCandidates(rec), func(ep storage.PeerEndpoint) bool {
		return ep.NetworkID == matched.NetworkID && strings.EqualFold(ep.Addr, matched.Addr)
	})
	// Reuse the authenticated route for subsequent pages. Only a targeted refresh
	// can introduce a path absent from the original pairing snapshot.
	if !known && matched.Addr != "" && (manifest.AdvertisedEndpoints == nil || len(manifest.AdvertisedEndpoints) > 0) {
		matched.Reachable = true
		matched.LastVerifiedAt = n.clock().UTC().Unix()
		if err := session.Apply(ctx, func() error {
			fresh, _, err := n.store.SyncPeerRemoteEndpointsChanged(ctx, peerNodeID, []storage.PeerEndpoint{matched}, false)
			if err == nil {
				rec = fresh
			}
			return err
		}); err != nil {
			return 0, err
		}
	}
	ctx = peer.WithPeerEndpoint(ctx, n.networkManager(), matched)
	if manifest.MyGoNodeID != "" && manifest.MyGoNodeID != rec.MyGoNodeID || manifest.DisplayName != "" && manifest.DisplayName != rec.DisplayName {
		var deviceChanged bool
		if err := session.Apply(ctx, func() error {
			if manifest.MyGoNodeID != "" && manifest.MyGoNodeID != rec.MyGoNodeID {
				var err error
				deviceChanged, err = n.store.UpdatePeerMyGoNodeID(ctx, peerNodeID, manifest.MyGoNodeID)
				if err != nil {
					return err
				}
			}
			if n.applyPeerDisplayName(ctx, peerNodeID, rec.DisplayName, manifest.DisplayName) {
				rec.DisplayName = strings.TrimSpace(manifest.DisplayName)
			}
			return nil
		}); err != nil {
			return 0, err
		}
		if deviceChanged {
			n.onBridgePeersUpdated(nil, nil)
		}
	}
	if localName != "" {
		if manifest.NameHeaderSeen {
			n.markDisplayNameAnnounced(peerNodeID, localName)
		} else if n.displayNameAnnounced(peerNodeID) != localName {
			pctx, cancel := context.WithTimeout(ctx, 4*time.Second)
			_ = n.syncPeerDisplayName(pctx, rec)
			cancel()
		}
	}
	saved, err := n.store.GetPeerSyncCursor(ctx, peerNodeID)
	if err != nil {
		return 0, err
	}
	if manifest.HeadSeq < saved.LastSeq || manifest.PermVersion < saved.PermVersion {
		return 0, errors.New("core: stale catalog manifest")
	}

	allowedSet := make(map[identity.LibraryID]bool, len(manifest.AllowedLibraries))
	for _, lid := range manifest.AllowedLibraries {
		allowedSet[lid] = true
	}
	savedSet := make(map[identity.LibraryID]bool, len(saved.AllowedLibraries))
	for _, lid := range saved.AllowedLibraries {
		savedSet[lid] = true
	}

	var libRemoved, libAdded bool
	for lid := range savedSet {
		if !allowedSet[lid] {
			libRemoved = true
		}
	}
	for lid := range allowedSet {
		if !savedSet[lid] {
			libAdded = true
		}
	}
	if libRemoved {
		if err := session.Apply(ctx, func() error {
			removed, err := n.store.PrunePeerCatalogLibraries(ctx, peerNodeID, allowedSet)
			if err == nil && len(removed) > 0 {
				n.purgePeerCoverCache(peerNodeID, removed)
			}
			return err
		}); err != nil {
			return 0, err
		}
	}

	// Newly shared libraries, permission-version bumps (with remaining libraries),
	// or explicit cursor resets pull a deterministic full snapshot.
	if libAdded || (saved.PermVersion != 0 && saved.PermVersion != manifest.PermVersion && len(manifest.AllowedLibraries) > 0) || (saved.LastSeq == 0 && manifest.Count > 0) {
		cnt, serr := n.syncPeerFullSnapshot(ctx, rec, manifest, session)
		if serr != nil {
			return cnt, serr
		}
		_ = n.store.TouchPeerSeen(ctx, peerNodeID, "")
		return cnt, nil
	}

	totalApplied := 0
	afterSeq := saved.LastSeq
	if afterSeq < manifest.HeadSeq {
		for {
			resp, err := peer.FetchCatalogChanges(ctx, n.PeerIdentity(), rec, afterSeq, 500)
			if err != nil {
				return totalApplied, err
			}
			if resp.NodeID == peerNodeID && (resp.PermVersion > manifest.PermVersion || resp.MaxSeq > manifest.HeadSeq) {
				return totalApplied, errCatalogAdvanced
			}
			if resp.NodeID != peerNodeID || resp.PermVersion != manifest.PermVersion ||
				!slices.Equal(resp.AllowedLibraries, manifest.AllowedLibraries) ||
				resp.MaxSeq <= afterSeq || resp.MaxSeq > manifest.HeadSeq || (!resp.HasMore && resp.MaxSeq != manifest.HeadSeq) {
				return totalApplied, errors.New("core: catalog changed during incremental sync")
			}
			// Invalidate cached covers for deleted works or works whose metadata revision bumped.
			var staleCovers []identity.MediaID
			for _, e := range resp.Entries {
				if e.NodeID != peerNodeID || !allowedSet[e.LibraryID] || e.Seq <= afterSeq || e.Seq > resp.MaxSeq {
					return totalApplied, errors.New("core: invalid catalog change")
				}
				if e.Deleted {
					staleCovers = append(staleCovers, e.MediaID)
					continue
				}
				if _, fresh, _ := n.store.GetCachedPeerMetadata(ctx, peerNodeID, e.MediaID, e.MetadataRevision); !fresh {
					staleCovers = append(staleCovers, e.MediaID)
				}
			}
			if err := session.Apply(ctx, func() error {
				_, err := n.store.ApplyPeerCatalogBatchWithCursor(
					ctx, peerNodeID, resp.Entries, resp.MaxSeq, resp.PermVersion, resp.AllowedLibraries, resp.SnapshotHash, true,
				)
				return err
			}); err != nil {
				return totalApplied, err
			}
			if len(staleCovers) > 0 {
				n.purgePeerCoverCache(peerNodeID, staleCovers)
			}
			_ = n.store.TouchPeerSeen(ctx, peerNodeID, "")
			totalApplied += len(resp.Entries)
			if resp.MaxSeq > afterSeq {
				afterSeq = resp.MaxSeq
			}
			if !resp.HasMore {
				break
			}
		}
	} else {
		// Record online state, perm_version, and allowed library list even when no new seqs arrived.
		if err := session.Apply(ctx, func() error {
			_, err := n.store.ApplyPeerCatalogBatchWithCursor(
				ctx, peerNodeID, nil, manifest.HeadSeq, manifest.PermVersion, manifest.AllowedLibraries, manifest.SnapshotHash, true,
			)
			return err
		}); err != nil {
			return 0, err
		}
		_ = n.store.TouchPeerSeen(ctx, peerNodeID, "")
	}

	// Verify final snapshot hash against the peer's manifest; recover automatically on drift.
	if localHash, _, herr := n.store.LocalCatalogHashForPeer(ctx, peerNodeID, manifest.AllowedLibraries); herr == nil && manifest.SnapshotHash != "" && localHash != manifest.SnapshotHash {
		cnt, serr := n.syncPeerFullSnapshot(ctx, rec, manifest, session)
		if serr != nil {
			return totalApplied, serr
		}
		totalApplied += cnt
	}
	return totalApplied, nil
}

// syncPeerFullSnapshot accepts only complete pages from one manifest.
func (n *Node) syncPeerFullSnapshot(ctx context.Context, rec storage.PairedPeer, manifest peer.CatalogManifestResponse, session *storage.PeerSession) (int, error) {
	all := make([]storage.CatalogEntry, 0, min(1000, manifest.Count))
	offset := 0
	headSeq := manifest.HeadSeq
	snapHash := manifest.SnapshotHash
	permVer := manifest.PermVersion
	allowed := manifest.AllowedLibraries
	allowedSet := make(map[identity.LibraryID]bool, len(allowed))
	for _, id := range allowed {
		allowedSet[id] = true
	}
	for {
		page, err := peer.FetchCatalogSnapshot(ctx, n.PeerIdentity(), rec, offset, 1000)
		if err != nil {
			return 0, err
		}
		if page.NodeID == rec.NodeID && (page.PermVersion > permVer || page.HeadSeq > headSeq) {
			return 0, errCatalogAdvanced
		}
		if page.NodeID != rec.NodeID || page.Offset != offset || page.Total != manifest.Count ||
			page.HeadSeq != headSeq || page.SnapshotHash != snapHash || page.PermVersion != permVer ||
			!slices.Equal(page.AllowedLibraries, allowed) || len(page.Entries) > manifest.Count-offset ||
			page.HasMore != (offset+len(page.Entries) < manifest.Count) || (page.HasMore && len(page.Entries) == 0) {
			return 0, errors.New("core: catalog changed during snapshot")
		}
		for _, entry := range page.Entries {
			if entry.NodeID != rec.NodeID || !allowedSet[entry.LibraryID] || !identity.ValidID(string(entry.MediaID)) || entry.Seq > headSeq || entry.Deleted {
				return 0, errors.New("core: invalid snapshot entry")
			}
		}
		all = append(all, page.Entries...)
		if !page.HasMore {
			break
		}
		offset += len(page.Entries)
	}
	if len(all) != manifest.Count || (snapHash != "" && peer.CatalogSnapshotHash(all) != snapHash) {
		return 0, errors.New("core: inconsistent catalog snapshot")
	}
	var removed []identity.MediaID
	err := session.Apply(ctx, func() error {
		current, err := n.store.GetPeerSyncCursor(ctx, rec.NodeID)
		if err != nil {
			return err
		}
		if current.LastSeq > headSeq || current.PermVersion > permVer {
			return errors.New("core: stale catalog snapshot")
		}
		removed, err = n.store.ReplacePeerCatalogFromSnapshot(ctx, rec.NodeID, all, headSeq, permVer, allowed, snapHash)
		return err
	})
	if err != nil {
		return 0, err
	}
	if len(removed) > 0 {
		n.purgePeerCoverCache(rec.NodeID, removed)
	}
	// Purge stale covers for any retained work whose metadata revision advanced past cached metadata.
	var staleCovers []identity.MediaID
	for _, e := range all {
		if _, fresh, _ := n.store.GetCachedPeerMetadata(ctx, rec.NodeID, e.MediaID, e.MetadataRevision); !fresh {
			staleCovers = append(staleCovers, e.MediaID)
		}
	}
	if len(staleCovers) > 0 {
		n.purgePeerCoverCache(rec.NodeID, staleCovers)
	}
	return len(all), nil
}

// SyncAllPeers runs incremental catalog sync against every paired peer.
func (n *Node) SyncAllPeers(ctx context.Context) (PeerSyncSummary, error) {
	ctx, cancel, ok := n.BackgroundWorkContext(ctx)
	defer cancel()
	if !ok {
		return PeerSyncSummary{}, ctx.Err()
	}
	peers, err := n.store.ListPairedPeers(ctx)
	if err != nil {
		return PeerSyncSummary{}, err
	}
	var batch peerBatch
	var mu sync.Mutex
	var sum PeerSyncSummary
	for _, p := range peers {
		if !batch.start(ctx, n, func() {
			pctx, stop := context.WithTimeout(ctx, 30*time.Second)
			defer stop()
			cnt, err := n.SyncPeer(pctx, p.NodeID)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				sum.PeersOffline++
				return
			}
			sum.PeersSynced++
			sum.EntriesAdded += cnt
		}) {
			break
		}
	}
	batch.wait()
	return sum, ctx.Err()
}

func (n *Node) lookupCachedRemoteSummary(ctx context.Context, mediaID identity.MediaID, minRev int64) (peer.RemoteSummary, bool) {
	nodeIDs, err := n.store.ListPeerNodesForMedia(ctx, mediaID)
	if err != nil {
		return peer.RemoteSummary{}, false
	}
	for _, nid := range nodeIDs {
		raw, ok, err := n.store.GetCachedPeerMetadata(ctx, nid, mediaID, minRev)
		if err != nil || !ok {
			continue
		}
		var rs peer.RemoteSummary
		if json.Unmarshal([]byte(raw), &rs) == nil && rs.Title != "" {
			return rs, true
		}
	}
	return peer.RemoteSummary{}, false
}

// fetchMissingSummaries requests each unresolved ID from its online catalog owners.
// Unknown ownership retains the authenticated fallback for unsynced history entries.
// A stale summary remains usable if no owner supplies the requested revision.
// Label-only callers pass nil for minRev and leave cover invalidation to page hydration.
func (n *Node) fetchMissingSummaries(ctx context.Context, ids []identity.MediaID, minRev map[identity.MediaID]int64) map[identity.MediaID]peer.RemoteSummary {
	if len(ids) == 0 {
		return nil
	}
	peers, err := n.store.ListPairedPeers(ctx)
	if err != nil || len(peers) == 0 {
		return nil
	}
	owners := make(map[identity.MediaID][]identity.NodeID, len(ids))
	pending := make([]identity.MediaID, 0, len(ids))
	for _, id := range ids {
		if _, seen := owners[id]; seen || id == "" {
			continue
		}
		owners[id], _ = n.store.ListPeerNodesForMedia(ctx, id)
		pending = append(pending, id)
	}
	resolved := make(map[identity.MediaID]peer.RemoteSummary, len(pending))
	for _, p := range peers {
		if len(pending) == 0 || ctx.Err() != nil {
			break
		}
		if !p.Online || len(peer.PeerCandidates(p)) == 0 {
			continue
		}
		var request []identity.MediaID
		for _, id := range pending {
			if nodes := owners[id]; len(nodes) == 0 || slices.Contains(nodes, p.NodeID) {
				request = append(request, id)
			}
		}
		// The server truncates summary requests after 100 IDs.
		for batch := range slices.Chunk(request, 100) {
			if ctx.Err() != nil {
				return resolved
			}
			fetchCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			sums, err := peer.FetchMetadataSummaries(n.peerRequestContext(fetchCtx, p), n.PeerIdentity(), p, batch)
			cancel()
			if err != nil {
				continue
			}
			var staleCovers []identity.MediaID
			for _, rs := range sums {
				if !slices.Contains(batch, rs.MediaID) || rs.NodeID != "" && rs.NodeID != p.NodeID {
					continue
				}
				if old, ok := resolved[rs.MediaID]; ok && old.Title != "" && (rs.Title == "" || old.MetadataRevision >= rs.MetadataRevision) {
					continue
				}
				resolved[rs.MediaID] = rs
				if minRev != nil {
					if _, fresh, _ := n.store.GetCachedPeerMetadata(ctx, p.NodeID, rs.MediaID, rs.MetadataRevision); !fresh {
						staleCovers = append(staleCovers, rs.MediaID)
					}
				}
				raw, _ := json.Marshal(rs)
				_ = n.store.CachePeerMetadata(ctx, p.NodeID, rs.MediaID, rs.MetadataRevision, string(raw), 24*time.Hour)
			}
			if len(staleCovers) > 0 {
				n.purgePeerCoverCache(p.NodeID, staleCovers)
			}
		}
		pending = slices.DeleteFunc(pending, func(id identity.MediaID) bool {
			rs := resolved[id]
			return rs.Title != "" && rs.MetadataRevision >= minRev[id]
		})
	}
	return resolved
}

// hydrateRemoteSummaries fills the requested rows without changing page order.
func (n *Node) hydrateRemoteSummaries(ctx context.Context, mediaIDs []identity.MediaID, out []CatalogSummary) {
	minRev := make(map[identity.MediaID]int64, len(out))
	for _, row := range out {
		minRev[row.MediaID] = row.MetadataRevision
	}
	sums := n.fetchMissingSummaries(ctx, mediaIDs, minRev)
	for idx := range out {
		if rs, ok := sums[out[idx].MediaID]; ok {
			if out[idx].ReleaseDate == "" {
				out[idx].ReleaseDate = rs.ReleaseDate
			}
			if rs.Title != "" && (!out[idx].LocalAvailable || out[idx].Title == "" || out[idx].Title == out[idx].Code) {
				out[idx].Title = rs.Title
			}
			if !out[idx].LocalAvailable || out[idx].StudioName == "" {
				out[idx].StudioName = rs.StudioName
			}
			if !out[idx].LocalAvailable || out[idx].EditionCount == 0 {
				out[idx].EditionCount = rs.EditionCount
			}
			if rs.HasAV1 {
				out[idx].HasAV1 = true
			}
			if out[idx].VideoCodec == "" {
				out[idx].VideoCodec = rs.VideoCodec
			}
		}
	}
}

// WorkLabel holds a minimal display code, title, and cover asset resolved from
// local media.db or cached peer metadata (used to label favorites/history rows).
type WorkLabel struct {
	Code       string
	Title      string
	CoverAsset string
}

// ResolveWorkLabels resolves display labels for ids from local media.db first,
// then tries cached summaries and requests missing labels from peers.
func (n *Node) ResolveWorkLabels(ctx context.Context, ids []identity.MediaID) map[identity.MediaID]WorkLabel {
	out := make(map[identity.MediaID]WorkLabel, len(ids))
	if len(ids) == 0 {
		return out
	}
	if works, err := n.store.ListWorksByIDs(ctx, ids); err == nil {
		for mid, w := range works {
			out[mid] = WorkLabel{Code: w.Code, Title: w.Title, CoverAsset: w.CoverAsset}
		}
	}
	var needRemote []identity.MediaID
	for _, mid := range ids {
		if lbl, ok := out[mid]; ok && lbl.Title != "" {
			continue
		}
		if rs, ok := n.lookupCachedRemoteSummary(ctx, mid, 0); ok {
			out[mid] = WorkLabel{Code: rs.Code, Title: rs.Title}
			continue
		}
		needRemote = append(needRemote, mid)
	}
	for id, rs := range n.fetchMissingSummaries(ctx, needRemote, nil) {
		out[id] = WorkLabel{Code: rs.Code, Title: rs.Title}
	}
	return out
}

func (n *Node) fetchRemoteWorkDetail(ctx context.Context, mediaID identity.MediaID) (WorkDetail, error) {
	nodeIDs, err := n.store.ListPeerNodesForMedia(ctx, mediaID)
	if err != nil || len(nodeIDs) == 0 {
		return WorkDetail{}, context.Canceled
	}
	for _, nid := range nodeIDs {
		p, err := n.store.GetPairedPeer(ctx, nid)
		if err != nil || !p.Online || len(p.EffectiveAddresses()) == 0 {
			continue
		}
		routeCtx := n.peerRequestContext(ctx, p)
		remote, err := peer.FetchRemoteWorkDetail(routeCtx, n.PeerIdentity(), p, mediaID)
		if err != nil {
			continue
		}
		n.pullUserdataFromPeerBounded(ctx, p, 2*time.Second)
		files := make([]identity.MediaFile, 0, len(remote.Files))
		for _, rf := range remote.Files {
			// Remote files carry FileID and technical specs ONLY — zero disk paths!
			files = append(files, identity.MediaFile{
				FileID:     rf.FileID,
				MediaID:    mediaID,
				EditionID:  rf.EditionID,
				LibraryID:  rf.LibraryID,
				NodeID:     rf.NodeID,
				PartNumber: rf.PartNumber,
				DurationMs: rf.DurationMs,
				VideoCodec: rf.VideoCodec,
				AudioCodec: rf.AudioCodec,
				Container:  rf.Container,
				Width:      rf.Width,
				Height:     rf.Height,
				SizeBytes:  rf.SizeBytes,
				Available:  rf.Available,
			})
		}
		edDurFallback := singlePartFileDurations(files)
		eds := make([]EditionDetail, 0, len(remote.Editions))
		for _, ed := range remote.Editions {
			if ed.DurationMs <= 0 && ed.PartCount <= 1 {
				if d := edDurFallback[ed.EditionID]; d > 0 {
					ed.DurationMs = d
				}
			}
			prog, _ := n.ResolveEditionProgress(ctx, mediaID, ed, ed.EditionID)
			eds = append(eds, EditionDetail{Edition: ed, Progress: prog})
		}
		fav, _ := n.store.GetFavorite(ctx, mediaID)
		return WorkDetail{
			Work:      remote.Work,
			Relations: remote.Relations,
			Editions:  eds,
			Files:     files,
			Favorite:  fav,
		}, nil
	}
	return WorkDetail{}, context.DeadlineExceeded
}

// SearchGlobalWorks runs local full-text/facet search and, when a text query is
// present without local-only facets, fans out concurrently to online paired
// peers using the requested page and page size, deduplicating by MediaID.
func (n *Node) SearchGlobalWorks(ctx context.Context, f storage.WorkFilter) (CatalogSummaryPage, error) {
	pageNum := f.Page
	if pageNum < 1 {
		pageNum = 1
	}
	pageSize := f.PageSize
	if pageSize <= 0 || pageSize > 48 {
		pageSize = 24
	}
	f.Page = pageNum
	f.PageSize = pageSize

	q := strings.TrimSpace(f.Query)
	if q == "" || len(f.LibraryIDs) > 0 || f.StudioID != "" || f.PerformerID != "" || f.SeriesID != "" || f.TagID != "" || len(f.TagIDs) > 0 {
		return n.SearchWorks(ctx, f)
	}
	peers, err := n.store.ListPairedPeers(ctx)
	if err != nil || len(peers) == 0 {
		return n.SearchWorks(ctx, f)
	}
	var onlinePeers []storage.PairedPeer
	for _, pr := range peers {
		if pr.Online && len(peer.PeerCandidates(pr)) != 0 {
			onlinePeers = append(onlinePeers, pr)
		}
	}
	if len(onlinePeers) == 0 {
		return n.SearchWorks(ctx, f)
	}

	// Fetch enough deterministic prefix items (window = pageNum * pageSize) from
	// local and every online peer so cross-node pagination never overflows pageSize,
	// drops boundary items, or duplicates items across pages.
	window := pageNum * pageSize
	const maxChunk = 48
	fetchLocalWindow := func() ([]CatalogSummary, int, error) {
		var collected []CatalogSummary
		total := 0
		chunk := pageSize
		if window > chunk {
			chunk = window
		}
		if chunk > maxChunk {
			chunk = maxChunk
		}
		for p := 1; len(collected) < window; p++ {
			lf := f
			lf.Page = p
			lf.PageSize = chunk
			lp, err := n.SearchWorks(ctx, lf)
			if err != nil {
				return nil, 0, err
			}
			total = lp.Total
			collected = append(collected, lp.Items...)
			if len(lp.Items) < chunk || len(collected) >= total {
				break
			}
		}
		return collected, total, nil
	}

	localItems, localTotal, err := fetchLocalWindow()
	if err != nil {
		return CatalogSummaryPage{}, err
	}
	merged := make([]CatalogSummary, 0, len(localItems)+pageSize)
	seen := make(map[identity.MediaID]int, len(localItems)+pageSize)
	for _, it := range localItems {
		if _, exists := seen[it.MediaID]; exists {
			continue
		}
		seen[it.MediaID] = len(merged)
		merged = append(merged, it)
	}

	var mu sync.Mutex
	var wg sync.WaitGroup
	var remoteTotalExtra int
	for _, pr := range onlinePeers {
		wg.Add(1)
		go func(p storage.PairedPeer) {
			defer wg.Done()
			chunk := window
			if chunk > maxChunk {
				chunk = maxChunk
			}
			var peerItems []peer.RemoteSummary
			peerTotal := 0
			for rp := 1; len(peerItems) < window; rp++ {
				sctx, cancel := context.WithTimeout(ctx, 2*time.Second)
				resp, err := peer.SearchRemotePeer(n.peerRequestContext(sctx, p), n.PeerIdentity(), p, q, rp, chunk)
				cancel()
				if err != nil {
					break
				}
				peerTotal = resp.Total
				peerItems = append(peerItems, resp.Summaries...)
				if len(resp.Summaries) < chunk || len(peerItems) >= peerTotal {
					break
				}
			}
			if len(peerItems) == 0 && peerTotal == 0 {
				return
			}
			mu.Lock()
			defer mu.Unlock()
			dups := 0
			for _, rs := range peerItems {
				if idx, exists := seen[rs.MediaID]; exists {
					merged[idx].OnlinePeerCount++
					if rs.HasAV1 {
						merged[idx].HasAV1 = true
					}
					dups++
					continue
				}
				seen[rs.MediaID] = len(merged)
				merged = append(merged, CatalogSummary{
					MediaID:          rs.MediaID,
					Namespace:        rs.Namespace,
					Code:             rs.Code,
					Title:            rs.Title,
					StudioName:       rs.StudioName,
					LocalAvailable:   false,
					OnlinePeerCount:  1,
					EditionCount:     rs.EditionCount,
					MetadataRevision: rs.MetadataRevision,
					VideoCodec:       rs.VideoCodec,
					HasAV1:           rs.HasAV1,
				})
			}
			addedTotal := peerTotal - dups
			if addedTotal < 0 {
				addedTotal = 0
			}
			remoteTotalExtra += addedTotal
		}(pr)
	}
	wg.Wait()
	sort.SliceStable(merged, func(i, j int) bool {
		if merged[i].LocalAvailable != merged[j].LocalAvailable {
			return merged[i].LocalAvailable
		}
		if merged[i].Code != merged[j].Code {
			return merged[i].Code < merged[j].Code
		}
		return merged[i].MediaID < merged[j].MediaID
	})
	total := localTotal + remoteTotalExtra
	if len(merged) > total {
		total = len(merged)
	}
	start := (pageNum - 1) * pageSize
	var pageItems []CatalogSummary
	if start < len(merged) {
		end := start + pageSize
		if end > len(merged) {
			end = len(merged)
		}
		pageItems = merged[start:end]
	}
	return CatalogSummaryPage{
		Items: pageItems,
		Total: total,
		Page:  pageNum,
		Size:  pageSize,
	}, nil
}

// FavoritesQuery filters and paginates active favorites across userdata.db,
// media.db, and catalog.db using the same facet vocabulary as the Library view.
type FavoritesQuery struct {
	Query        string
	MinRating    int
	ListID       string
	Scope        string // "all", "local", "remote"
	NodeID       identity.NodeID
	LibraryID    identity.LibraryID
	StudioID     string
	PerformerID  string
	SeriesID     string
	TagIDs       []string
	PlayableOnly bool
	AV1Only      bool
	Page         int
	PageSize     int
}

// FavoriteWorkItem pairs one active favorite record with its hydrated
// CatalogSummary for desktop Grid and List views.
type FavoriteWorkItem struct {
	Favorite storage.FavoriteRecord
	Summary  CatalogSummary
}

// FavoritesPage holds one paginated slice of filtered favorites plus unfiltered
// tab badge totals.
type FavoritesPage struct {
	Items         []FavoriteWorkItem
	Total         int
	TotalFavored  int
	FiveStarCount int
	Page          int
	Size          int
}

// HistoryQuery filters and paginates watch history sessions across userdata.db,
// media.db, and catalog.db using the same facet vocabulary as the Library view.
type HistoryQuery struct {
	Query        string
	Status       string // "", "in_progress", "completed"
	Scope        string // "all", "local", "remote"
	NodeID       identity.NodeID
	LibraryID    identity.LibraryID
	StudioID     string
	PerformerID  string
	SeriesID     string
	TagIDs       []string
	PlayableOnly bool
	AV1Only      bool
	Page         int
	PageSize     int
}

// HistoryWorkItem pairs one watch history session with its edition playback
// progress and hydrated CatalogSummary for desktop Grid and List views.
type HistoryWorkItem struct {
	Entry       storage.WatchHistoryEntry
	Progress    storage.EditionProgress
	HasProgress bool
	Summary     CatalogSummary
}

// HistoryPage holds one paginated slice of filtered watch history sessions plus
// unfiltered session badge totals.
type HistoryPage struct {
	Items           []HistoryWorkItem
	Total           int
	TotalSessions   int
	InProgressCount int
	Page            int
	Size            int
}

// HydrateCatalogSummaries builds full CatalogSummary records for ids by merging
// catalog.db availability, local media.db metadata/files, userdata favorites,
// and cached or online remote peer summaries.
// Inputs: ctx and candidate MediaIDs (duplicates and empty IDs are ignored).
// Returns: map keyed by MediaID and any storage error.
func (n *Node) HydrateCatalogSummaries(ctx context.Context, ids []identity.MediaID) (map[identity.MediaID]CatalogSummary, error) {
	out := map[identity.MediaID]CatalogSummary{}
	if len(ids) == 0 {
		return out, nil
	}
	seen := make(map[identity.MediaID]bool, len(ids))
	uniq := make([]identity.MediaID, 0, len(ids))
	for _, id := range ids {
		if id == "" || seen[id] {
			continue
		}
		seen[id] = true
		uniq = append(uniq, id)
	}
	if len(uniq) == 0 {
		return out, nil
	}
	catMap, err := n.store.QueryGlobalCatalogByIDs(ctx, uniq, "")
	if err != nil {
		return nil, err
	}
	works, err := n.store.ListWorksByIDs(ctx, uniq)
	if err != nil {
		return nil, err
	}
	roots, _ := n.loadLibraryRootMap(ctx)

	slice := make([]CatalogSummary, 0, len(uniq))
	var remoteNeedsHydrate []identity.MediaID
	for _, mid := range uniq {
		cat := catMap[mid]
		w, hasLocal := works[mid]
		eds, _ := n.store.ListEditions(ctx, mid)
		fav, _ := n.store.GetFavorite(ctx, mid)
		rel, _ := n.store.GetWorkRelations(ctx, mid)
		localFiles, _ := n.store.ListMediaFiles(ctx, mid)

		title := w.Title
		studio := rel.StudioName
		edCount := len(eds)
		partCount := maxPartCount(eds, localFiles)
		localAvail := cat.LocalAvailable
		var codec string
		var hasAV1 bool
		for _, lf := range localFiles {
			if !lf.Available {
				continue
			}
			localAvail = true
			c := strings.ToLower(strings.TrimSpace(lf.VideoCodec))
			if codec == "" && c != "" {
				codec = c
			}
			if c == "av1" || c == "av01" {
				hasAV1 = true
				codec = "av1"
			}
		}
		if !hasLocal || title == "" || !hasAV1 {
			if cached, ok := n.lookupCachedRemoteSummary(ctx, mid, cat.MetadataRevision); ok {
				if title == "" {
					title = cached.Title
				}
				if studio == "" {
					studio = cached.StudioName
				}
				if edCount == 0 {
					edCount = cached.EditionCount
				}
				if cached.HasAV1 {
					hasAV1 = true
				}
				if codec == "" {
					codec = cached.VideoCodec
				}
			} else if (!hasLocal || title == "") && cat.OnlinePeerCount > 0 {
				remoteNeedsHydrate = append(remoteNeedsHydrate, mid)
			}
		}
		code := cat.Code
		if code == "" && hasLocal {
			code = w.Code
		}
		if title == "" {
			title = code
		}
		ns := cat.Namespace
		if ns == "" {
			ns = w.Namespace
		}
		rev := cat.MetadataRevision
		if rev == 0 {
			rev = w.MetadataRevision
		}
		upd := cat.UpdatedAt
		if upd.IsZero() {
			upd = w.UpdatedAt
		}
		slice = append(slice, CatalogSummary{
			MediaID:          mid,
			Namespace:        ns,
			Code:             code,
			Title:            title,
			StudioName:       studio,
			CoverAsset:       w.CoverAsset,
			LocalAvailable:   localAvail,
			OfflineReason:    classifyCatalogOfflineReason(localAvail, cat.OnlinePeerCount, cat.OfflinePeerCount, localFiles, roots),
			OnlinePeerCount:  cat.OnlinePeerCount,
			OfflinePeerCount: cat.OfflinePeerCount,
			EditionCount:     edCount,
			PartCount:        partCount,
			Favored:          fav.Favored,
			Rating:           fav.Rating,
			MetadataRevision: rev,
			VideoCodec:       codec,
			HasAV1:           hasAV1,
			UpdatedAt:        upd,
		})
	}
	if len(remoteNeedsHydrate) > 0 {
		n.hydrateRemoteSummaries(ctx, remoteNeedsHydrate, slice)
	}
	for _, s := range slice {
		out[s.MediaID] = s
	}
	return out, nil
}

type workCandidateFilter struct {
	Query        string
	Scope        string
	NodeID       identity.NodeID
	LibraryID    identity.LibraryID
	StudioID     string
	PerformerID  string
	SeriesID     string
	TagIDs       []string
	PlayableOnly bool
	AV1Only      bool
}

// filterWorkCandidates narrows mediaIDs across media.db and catalog.db using
// Library-equivalent text, scope, availability, AV1, library, and entity facet
// filters.
func (n *Node) filterWorkCandidates(ctx context.Context, mediaIDs []identity.MediaID, notes map[identity.MediaID]string, f workCandidateFilter) (map[identity.MediaID]bool, error) {
	seen := make(map[identity.MediaID]bool, len(mediaIDs))
	ids := make([]identity.MediaID, 0, len(mediaIDs))
	for _, id := range mediaIDs {
		if id == "" || seen[id] {
			continue
		}
		seen[id] = true
		ids = append(ids, id)
	}
	if len(ids) == 0 {
		return map[identity.MediaID]bool{}, nil
	}

	scope := strings.TrimSpace(f.Scope)
	textQ := strings.TrimSpace(f.Query)
	hasLocalFacet := f.LibraryID != "" || f.StudioID != "" || f.PerformerID != "" || f.SeriesID != "" || len(f.TagIDs) > 0

	if hasLocalFacet {
		wf := storage.WorkFilter{
			StudioID:    f.StudioID,
			PerformerID: f.PerformerID,
			SeriesID:    f.SeriesID,
			TagIDs:      f.TagIDs,
		}
		if f.LibraryID != "" {
			wf.LibraryIDs = []identity.LibraryID{f.LibraryID}
			wf.HasFilesOnly = true
		}
		matched, err := n.store.FilterMediaIDs(ctx, ids, wf)
		if err != nil {
			return nil, err
		}
		next := make([]identity.MediaID, 0, len(matched))
		for _, id := range ids {
			if matched[id] {
				next = append(next, id)
			}
		}
		ids = next
		if len(ids) == 0 {
			return map[identity.MediaID]bool{}, nil
		}
	}

	needCatalog := scope == "local" || scope == "remote" || f.NodeID != "" || f.PlayableOnly || f.AV1Only || textQ != ""
	var catMap map[identity.MediaID]storage.GlobalCatalogItem
	var localAvailFiles map[identity.MediaID]bool
	if needCatalog {
		var err error
		catMap, err = n.store.QueryGlobalCatalogByIDs(ctx, ids, f.NodeID)
		if err != nil {
			return nil, err
		}
		if scope == "local" || scope == "remote" || f.PlayableOnly {
			localAvailFiles, err = n.store.FilterMediaIDs(ctx, ids, storage.WorkFilter{
				AvailableOnly: true,
				HasFilesOnly:  true,
			})
			if err != nil {
				return nil, err
			}
		}
	}

	var av1Local map[identity.MediaID]bool
	if f.AV1Only {
		var err error
		av1Local, err = n.store.FilterMediaIDs(ctx, ids, storage.WorkFilter{
			VideoCodec:    "av1",
			AvailableOnly: f.PlayableOnly,
			HasFilesOnly:  true,
		})
		if err != nil {
			return nil, err
		}
	}

	var textLocal map[identity.MediaID]bool
	lowerQ := strings.ToLower(textQ)
	if textQ != "" {
		var err error
		textLocal, err = n.store.FilterMediaIDs(ctx, ids, storage.WorkFilter{Query: textQ})
		if err != nil {
			return nil, err
		}
	}

	out := make(map[identity.MediaID]bool, len(ids))
	for _, id := range ids {
		cat, inCat := catMap[id]
		if f.NodeID != "" && !inCat {
			continue
		}
		localAvail := cat.LocalAvailable || localAvailFiles[id]
		switch scope {
		case "local":
			if !localAvail {
				continue
			}
		case "remote":
			if localAvail || (cat.OnlinePeerCount == 0 && cat.OfflinePeerCount == 0) {
				continue
			}
		}
		if f.PlayableOnly && !localAvail && cat.OnlinePeerCount == 0 {
			continue
		}
		if f.AV1Only && !av1Local[id] {
			cached, ok := n.lookupCachedRemoteSummary(ctx, id, cat.MetadataRevision)
			if !ok || !cached.HasAV1 {
				continue
			}
		}
		if textQ != "" && !textLocal[id] {
			matched := strings.Contains(strings.ToLower(cat.Code), lowerQ)
			if !matched && notes != nil && strings.Contains(strings.ToLower(notes[id]), lowerQ) {
				matched = true
			}
			if !matched {
				if cached, ok := n.lookupCachedRemoteSummary(ctx, id, cat.MetadataRevision); ok {
					if strings.Contains(strings.ToLower(cached.Code), lowerQ) ||
						strings.Contains(strings.ToLower(cached.Title), lowerQ) ||
						strings.Contains(strings.ToLower(cached.StudioName), lowerQ) {
						matched = true
					}
				}
			}
			if !matched {
				continue
			}
		}
		out[id] = true
	}
	return out, nil
}

// QueryFavoritesPage filters active favorites using Library-equivalent facets
// and hydrates only the requested page slice.
func (n *Node) QueryFavoritesPage(ctx context.Context, q FavoritesQuery) (FavoritesPage, error) {
	page := q.Page
	if page < 1 {
		page = 1
	}
	size := q.PageSize
	if size <= 0 || size > 100 {
		size = 24
	}
	allFavs, err := n.store.ListAllFavorites(ctx)
	if err != nil {
		return FavoritesPage{}, err
	}
	totalFavored := len(allFavs)
	fiveStarCount := 0
	for _, f := range allFavs {
		if f.Rating >= 5 {
			fiveStarCount++
		}
	}

	var listMemberSet map[identity.MediaID]bool
	if strings.TrimSpace(q.ListID) != "" {
		mids, err := n.store.ListCustomListMediaIDs(ctx, q.ListID)
		if err != nil {
			return FavoritesPage{}, err
		}
		listMemberSet = make(map[identity.MediaID]bool, len(mids))
		for _, mid := range mids {
			listMemberSet[mid] = true
		}
	}

	candidates := make([]storage.FavoriteRecord, 0, len(allFavs))
	candidateIDs := make([]identity.MediaID, 0, len(allFavs))
	notes := make(map[identity.MediaID]string, len(allFavs))
	for _, f := range allFavs {
		if q.MinRating > 0 && f.Rating < q.MinRating {
			continue
		}
		if listMemberSet != nil && !listMemberSet[f.MediaID] {
			continue
		}
		candidates = append(candidates, f)
		candidateIDs = append(candidateIDs, f.MediaID)
		if f.Note != "" {
			notes[f.MediaID] = f.Note
		}
	}

	hasWorkFilter := strings.TrimSpace(q.Query) != "" ||
		q.Scope == "local" || q.Scope == "remote" || q.NodeID != "" ||
		q.LibraryID != "" || q.StudioID != "" || q.PerformerID != "" || q.SeriesID != "" || len(q.TagIDs) > 0 ||
		q.PlayableOnly || q.AV1Only
	if hasWorkFilter && len(candidates) > 0 {
		keep, err := n.filterWorkCandidates(ctx, candidateIDs, notes, workCandidateFilter{
			Query:        q.Query,
			Scope:        q.Scope,
			NodeID:       q.NodeID,
			LibraryID:    q.LibraryID,
			StudioID:     q.StudioID,
			PerformerID:  q.PerformerID,
			SeriesID:     q.SeriesID,
			TagIDs:       q.TagIDs,
			PlayableOnly: q.PlayableOnly,
			AV1Only:      q.AV1Only,
		})
		if err != nil {
			return FavoritesPage{}, err
		}
		filtered := make([]storage.FavoriteRecord, 0, len(keep))
		for _, f := range candidates {
			if keep[f.MediaID] {
				filtered = append(filtered, f)
			}
		}
		candidates = filtered
	}

	total := len(candidates)
	start := (page - 1) * size
	var pageRecs []storage.FavoriteRecord
	if start < total {
		end := min(start+size, total)
		pageRecs = candidates[start:end]
	}

	pageIDs := make([]identity.MediaID, len(pageRecs))
	for i, f := range pageRecs {
		pageIDs[i] = f.MediaID
	}
	summaries, err := n.HydrateCatalogSummaries(ctx, pageIDs)
	if err != nil {
		return FavoritesPage{}, err
	}
	items := make([]FavoriteWorkItem, len(pageRecs))
	for i, f := range pageRecs {
		sum, ok := summaries[f.MediaID]
		if !ok {
			sum = CatalogSummary{MediaID: f.MediaID, Favored: f.Favored, Rating: f.Rating}
		}
		sum.Favored = f.Favored
		sum.Rating = f.Rating
		items[i] = FavoriteWorkItem{Favorite: f, Summary: sum}
	}
	return FavoritesPage{
		Items:         items,
		Total:         total,
		TotalFavored:  totalFavored,
		FiveStarCount: fiveStarCount,
		Page:          page,
		Size:          size,
	}, nil
}

// QueryHistoryPage filters active watch history sessions using
// Library-equivalent facets and hydrates only the requested page slice.
func (n *Node) QueryHistoryPage(ctx context.Context, q HistoryQuery) (HistoryPage, error) {
	page := q.Page
	if page < 1 {
		page = 1
	}
	size := q.PageSize
	if size <= 0 || size > 100 {
		size = 24
	}
	allHist, err := n.store.ListAllWatchHistory(ctx, 2000)
	if err != nil {
		return HistoryPage{}, err
	}
	edIDs := make([]identity.EditionID, 0, len(allHist))
	for _, h := range allHist {
		if h.EditionID != "" {
			edIDs = append(edIDs, h.EditionID)
		}
	}
	progMap, err := n.store.ListEditionProgressByIDs(ctx, edIDs)
	if err != nil {
		return HistoryPage{}, err
	}

	totalSessions := len(allHist)
	inProgressCount := 0
	candidates := make([]storage.WatchHistoryEntry, 0, len(allHist))
	candidateIDs := make([]identity.MediaID, 0, len(allHist))
	for _, h := range allHist {
		prog, hasProg := progMap[h.EditionID]
		isCompleted := hasProg && prog.Completed
		if !isCompleted {
			inProgressCount++
		}
		if q.Status == "in_progress" && isCompleted {
			continue
		}
		if q.Status == "completed" && !isCompleted {
			continue
		}
		candidates = append(candidates, h)
		candidateIDs = append(candidateIDs, h.MediaID)
	}

	hasWorkFilter := strings.TrimSpace(q.Query) != "" ||
		q.Scope == "local" || q.Scope == "remote" || q.NodeID != "" ||
		q.LibraryID != "" || q.StudioID != "" || q.PerformerID != "" || q.SeriesID != "" || len(q.TagIDs) > 0 ||
		q.PlayableOnly || q.AV1Only
	if hasWorkFilter && len(candidates) > 0 {
		keep, err := n.filterWorkCandidates(ctx, candidateIDs, nil, workCandidateFilter{
			Query:        q.Query,
			Scope:        q.Scope,
			NodeID:       q.NodeID,
			LibraryID:    q.LibraryID,
			StudioID:     q.StudioID,
			PerformerID:  q.PerformerID,
			SeriesID:     q.SeriesID,
			TagIDs:       q.TagIDs,
			PlayableOnly: q.PlayableOnly,
			AV1Only:      q.AV1Only,
		})
		if err != nil {
			return HistoryPage{}, err
		}
		filtered := make([]storage.WatchHistoryEntry, 0, len(candidates))
		for _, h := range candidates {
			if keep[h.MediaID] {
				filtered = append(filtered, h)
			}
		}
		candidates = filtered
	}

	total := len(candidates)
	start := (page - 1) * size
	var pageEntries []storage.WatchHistoryEntry
	if start < total {
		end := min(start+size, total)
		pageEntries = candidates[start:end]
	}

	pageIDs := make([]identity.MediaID, len(pageEntries))
	for i, h := range pageEntries {
		pageIDs[i] = h.MediaID
	}
	summaries, err := n.HydrateCatalogSummaries(ctx, pageIDs)
	if err != nil {
		return HistoryPage{}, err
	}
	items := make([]HistoryWorkItem, len(pageEntries))
	for i, h := range pageEntries {
		prog, hasProg := progMap[h.EditionID]
		sum, ok := summaries[h.MediaID]
		if !ok {
			sum = CatalogSummary{MediaID: h.MediaID}
		}
		items[i] = HistoryWorkItem{
			Entry:       h,
			Progress:    prog,
			HasProgress: hasProg,
			Summary:     sum,
		}
	}
	return HistoryPage{
		Items:           items,
		Total:           total,
		TotalSessions:   totalSessions,
		InProgressCount: inProgressCount,
		Page:            page,
		Size:            size,
	}, nil
}
