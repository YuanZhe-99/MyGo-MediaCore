package core

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/backup"
	"github.com/YuanZhe-99/MyGo-MediaCore/ffmpegbin"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/resolver"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/YuanZhe-99/MyGo-MediaCore/streaming"
)

// PlaybackSession describes a resolved local or remote playback target.
type PlaybackSession struct {
	Candidate resolver.Candidate `json:"candidate"`
	LocalPath string             `json:"localPath,omitempty"`
	TicketID  string             `json:"ticketId,omitempty"`
	StreamURL string             `json:"streamUrl,omitempty"`
}

const peerRTTCacheTTL = 5 * time.Minute

func (n *Node) getPeerRTTTime(peerID identity.NodeID) time.Time {
	n.peerRTTMu.Lock()
	defer n.peerRTTMu.Unlock()
	if n.peerRTTAt == nil {
		return time.Time{}
	}
	return n.peerRTTAt[peerID]
}

func (n *Node) setPeerRTTTime(peerID identity.NodeID, at time.Time) {
	n.peerRTTMu.Lock()
	if n.peerRTTAt == nil {
		n.peerRTTAt = map[identity.NodeID]time.Time{}
	}
	n.peerRTTAt[peerID] = at
	n.peerRTTMu.Unlock()
}

// StreamManager returns the node's ephemeral loopback stream ticket manager.
func (n *Node) StreamManager() *streaming.Manager { return n.streams }

// ResolvePlaybackSources aggregates all available local files and online
// paired-peer sources for mediaID, ranking them via resolver with
// default desktop capabilities.
func (n *Node) ResolvePlaybackSources(ctx context.Context, mediaID identity.MediaID, editionID identity.EditionID, policy string) ([]resolver.Candidate, error) {
	return n.ResolvePlaybackSourcesWithCaps(ctx, mediaID, editionID, policy, resolver.DefaultClientCaps())
}

// ResolveEditionProgress prefers the target's bookmark and compatible history rows.
// A preferred ID from a different edition still needs a matching timeline and work.
func (n *Node) ResolveEditionProgress(ctx context.Context, mediaID identity.MediaID, target identity.Edition, preferredEditionIDs ...identity.EditionID) (storage.EditionProgress, error) {
	hasActivity := func(p storage.EditionProgress) bool {
		return p.PositionMs > 0 || p.Completed || p.PlayCount > 0
	}
	best := storage.EditionProgress{EditionID: target.EditionID, MediaID: mediaID}
	if target.EditionID != "" {
		p, err := n.store.GetEditionProgress(ctx, target.EditionID)
		if err != nil {
			return storage.EditionProgress{}, err
		}
		if hasActivity(p) && (mediaID == "" || p.MediaID == mediaID) {
			best = p
			if !slices.ContainsFunc(preferredEditionIDs, func(id identity.EditionID) bool { return id != "" && id != target.EditionID }) {
				return best, nil
			}
		}
	}
	if target.DurationMs <= 0 && target.EditionID != "" && mediaID != "" {
		if files, ferr := n.store.ListMediaFiles(ctx, mediaID); ferr == nil {
			if d := singlePartFileDurations(files)[target.EditionID]; d > 0 {
				target.DurationMs = d
			}
		}
	}
	if mediaID == "" || target.DurationMs <= 0 || target.PartCount > 1 {
		return best, nil
	}

	allProg, err := n.store.ListMediaProgress(ctx, mediaID)
	if err != nil || len(allProg) == 0 {
		return best, err
	}
	localEds, err := n.store.ListEditions(ctx, mediaID)
	if err != nil {
		return best, err
	}
	localByID := make(map[identity.EditionID]identity.Edition, len(localEds))
	for _, le := range localEds {
		localByID[le.EditionID] = le
	}
	// Rows are newest first. Keep the newest compatible fallback while looking
	// for a preferred bookmark newer than the original target's own position.
	exact := hasActivity(best)
	for _, p := range allProg {
		if exact && !p.LastPlayedAt.After(best.LastPlayedAt) {
			break
		}
		if !hasActivity(p) || p.EditionID == target.EditionID {
			continue
		}
		dur := p.DurationMs
		if other, ok := localByID[p.EditionID]; ok {
			if target.CutKind != "" && other.CutKind != "" && !identity.SameTimeline(target, other) {
				continue
			}
			if other.PartCount > 1 {
				continue
			}
			if other.DurationMs > 0 {
				dur = other.DurationMs
			}
		}
		if dur <= 0 {
			continue
		}
		diff := target.DurationMs - dur
		if diff < 0 {
			diff = -diff
		}
		if diff > identity.TimelineToleranceMs(target.DurationMs, dur) {
			continue
		}
		preferred := slices.Contains(preferredEditionIDs, p.EditionID)
		p.EditionID = target.EditionID
		if preferred {
			return p, nil
		}
		if !hasActivity(best) {
			best = p
		}
	}
	return best, nil
}

// playbackRound limits interactive peer requests independently of routine discovery slots.
// Each caller owns one deadline and merges completed results by the original catalog index.
func (n *Node) playbackRound(ctx context.Context, ids []identity.NodeID, budget time.Duration, visit func(context.Context, int, storage.PairedPeer, *storage.PeerSession)) {
	if len(ids) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	var wg sync.WaitGroup
	slots := make(chan struct{}, 4)
	defer wg.Wait()
	for i, id := range ids {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			return
		}
		wg.Go(func() {
			defer func() { <-slots }()
			p, session, err := n.store.BeginPeerSession(ctx, id)
			if err != nil {
				return
			}
			defer session.Close()
			if p.Online && len(peer.PeerCandidates(p)) != 0 {
				visit(ctx, i, p, session)
			}
		})
	}
}

// ResolvePlaybackSourcesWithCaps aggregates available local and authorized
// remote candidates for mediaID, filtering strictly to editionID (or a
// timeline-compatible edition) when editionID is specified, honoring per-file
// CanPlay authorization, and using measured peer RTTs.
func (n *Node) ResolvePlaybackSourcesWithCaps(ctx context.Context, mediaID identity.MediaID, editionID identity.EditionID, policy string, caps resolver.ClientCaps) ([]resolver.Candidate, error) {
	var raw []resolver.Candidate
	cfg := n.Config()
	_, _, localCanTranscode := ffmpegbin.FindFFmpeg(cfg.FFmpegPath, n.dir)

	var targetEd identity.Edition
	var hasTargetEd bool

	localFiles, localFilesErr := n.store.ListMediaFiles(ctx, mediaID)
	localEds, _ := n.store.ListEditions(ctx, mediaID)
	localEdByID := make(map[identity.EditionID]identity.Edition, len(localEds))
	for _, ed := range localEds {
		localEdByID[ed.EditionID] = ed
		if editionID != "" && ed.EditionID == editionID {
			targetEd = ed
			hasTargetEd = true
		}
	}
	if editionID != "" && !hasTargetEd {
		if prog, perr := n.store.GetEditionProgress(ctx, editionID); perr == nil && prog.DurationMs > 0 {
			targetEd = identity.Edition{
				EditionID:  editionID,
				MediaID:    mediaID,
				CutKind:    identity.CutStandard,
				DurationMs: prog.DurationMs,
				PartCount:  1,
			}
			hasTargetEd = true
		}
	}

	// 2. Online remote peer candidates (fetched on demand via mTLS 1.3).
	type fetchedPeer struct {
		peer   storage.PairedPeer
		detail peer.RemoteWorkDetail
		rttMs  int
	}
	peerIDs, _ := n.store.ListPeerNodesForMedia(ctx, mediaID)
	fetched := make([]fetchedPeer, len(peerIDs))
	n.playbackRound(ctx, peerIDs, 3*time.Second, func(ctx context.Context, i int, p storage.PairedPeer, session *storage.PeerSession) {
		start := time.Now()
		remote, err := peer.FetchRemoteWorkDetail(n.peerRequestContext(ctx, p), n.PeerIdentity(), p, mediaID)
		if err != nil || remote.NodeID != "" && remote.NodeID != p.NodeID || remote.Work.MediaID != "" && remote.Work.MediaID != mediaID {
			return
		}
		elapsed := max(1, int(time.Since(start).Milliseconds()))
		_ = session.Apply(ctx, func() error {
			rtt := p.LastRTTMs
			now := n.clock().UTC()
			lastAt := n.getPeerRTTTime(p.NodeID)
			if lastAt.IsZero() && !p.LastSeenAt.IsZero() {
				lastAt = p.LastSeenAt.UTC()
			}
			stale := lastAt.IsZero() || now.Sub(lastAt) >= peerRTTCacheTTL
			if rtt <= 0 || stale {
				rtt = elapsed
				_ = n.store.SetPeerRTT(ctx, p.NodeID, rtt)
				n.setPeerRTTTime(p.NodeID, now)
			}
			fetched[i] = fetchedPeer{peer: p, detail: remote, rttMs: rtt}
			return nil
		})
	})
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if editionID != "" {
		for _, fp := range fetched {
			for _, ed := range fp.detail.Editions {
				if ed.EditionID == editionID {
					targetEd = ed
					hasTargetEd = true
					break
				}
			}
		}
	}

	// 1. Local candidates (evaluated after remote edition metadata so a
	// cross-device watch_history EditionID can match timeline-compatible local cuts).
	if localFilesErr == nil {
		for _, f := range localFiles {
			if !f.Available {
				continue
			}
			ed := localEdByID[f.EditionID]
			if editionID != "" && f.EditionID != editionID {
				candEd := ed
				if candEd.MediaID == "" {
					candEd.MediaID = mediaID
				}
				if candEd.DurationMs <= 0 {
					candEd.DurationMs = f.DurationMs
				}
				if !hasTargetEd || !identity.SameTimeline(targetEd, candEd) {
					continue
				}
			}
			raw = append(raw, resolver.Candidate{
				MediaID:            mediaID,
				EditionID:          f.EditionID,
				EditionLabel:       ed.Label,
				CutKind:            ed.CutKind,
				FileID:             f.FileID,
				FileRole:           f.FileRole,
				PartNumber:         f.PartNumber,
				NodeID:             cfg.NodeID,
				NodeName:           cfg.DisplayName,
				IsLocal:            true,
				Online:             true,
				AuthorizedPlay:     true,
				SourceCanTranscode: localCanTranscode,
				VideoCodec:         f.VideoCodec,
				AudioCodec:         f.AudioCodec,
				Container:          f.Container,
				Width:              f.Width,
				Height:             f.Height,
				DurationMs:         f.DurationMs,
				SizeBytes:          f.SizeBytes,
				RTTMs:              0,
			})
		}
	}

	for _, fp := range fetched {
		edByID := map[identity.EditionID]identity.Edition{}
		for _, ed := range fp.detail.Editions {
			edByID[ed.EditionID] = ed
		}
		for _, rf := range fp.detail.Files {
			if !rf.Available || !rf.CanPlay {
				continue
			}
			ed := edByID[rf.EditionID]
			if editionID != "" && rf.EditionID != editionID {
				if !hasTargetEd || !identity.SameTimeline(targetEd, identity.Edition{
					MediaID:    mediaID,
					EditionID:  rf.EditionID,
					CutKind:    ed.CutKind,
					DurationMs: rf.DurationMs,
				}) {
					continue
				}
			}
			raw = append(raw, resolver.Candidate{
				MediaID:            mediaID,
				EditionID:          rf.EditionID,
				EditionLabel:       ed.Label,
				CutKind:            ed.CutKind,
				FileID:             rf.FileID,
				PartNumber:         rf.PartNumber,
				NodeID:             fp.peer.NodeID,
				NodeName:           fp.peer.DisplayName,
				IsLocal:            false,
				Online:             true,
				AuthorizedPlay:     rf.CanPlay,
				SourceCanTranscode: fp.detail.CanTranscode,
				VideoCodec:         rf.VideoCodec,
				AudioCodec:         rf.AudioCodec,
				Container:          rf.Container,
				Width:              rf.Width,
				Height:             rf.Height,
				DurationMs:         rf.DurationMs,
				SizeBytes:          rf.SizeBytes,
				RTTMs:              fp.rttMs,
			})
		}
	}

	return resolver.ResolveCandidatesWithCaps(raw, policy, localCanTranscode, caps), nil
}

// ResolveFailoverWithCaps re-resolves surviving playback sources for mediaID
// after failedNodeID drops, applying explicit caller decoder capabilities caps.
// Automatic timestamp resume is permitted only when the surviving candidate
// belongs to activeEdition or passes identity.SameTimeline.
// Inputs: ctx, mediaID, failedNodeID, activeEdition, routing policy, and caps.
// Returns: resolver.FailoverDecision or an error.
func (n *Node) ResolveFailoverWithCaps(ctx context.Context, mediaID identity.MediaID, failedNodeID identity.NodeID, activeEdition identity.Edition, policy string, caps resolver.ClientCaps) (resolver.FailoverDecision, error) {
	cands, err := n.ResolvePlaybackSourcesWithCaps(ctx, mediaID, "", policy, caps)
	if err != nil {
		return resolver.FailoverDecision{}, err
	}
	_, _, localCanTranscode := ffmpegbin.FindFFmpeg(n.Config().FFmpegPath, n.dir)
	return resolver.ResolveFailoverWithCaps(cands, failedNodeID, activeEdition, policy, localCanTranscode, caps), nil
}

// OpenPlaybackSession prepares either a direct local file path or a short-lived
// loopback stream ticket for remote mTLS Direct Play / live remux / transcode,
// pulling fresh incremental userdata from online paired peers advertising the
// work so subsequent progress resolution sees recent cross-device playback.
func (n *Node) OpenPlaybackSession(ctx context.Context, cand resolver.Candidate, localAPIAddr string) (PlaybackSession, error) {
	return n.openPlaybackSession(ctx, cand, localAPIAddr, true)
}

// ReopenPlaybackSession prepares playback when the player already owns the resume position.
// Source switches and reconnects still verify the local file or current pairing before delivery.
func (n *Node) ReopenPlaybackSession(ctx context.Context, cand resolver.Candidate, localAPIAddr string) (PlaybackSession, error) {
	return n.openPlaybackSession(ctx, cand, localAPIAddr, false)
}

// openPlaybackSession checks the target and issues a ticket only while the load remains current.
func (n *Node) openPlaybackSession(ctx context.Context, cand resolver.Candidate, localAPIAddr string, refreshProgress bool) (PlaybackSession, error) {
	sess := PlaybackSession{Candidate: cand}
	if cand.IsLocal {
		absPath, _, err := n.ResolveLocalStreamFile(ctx, cand.FileID)
		if err != nil {
			return PlaybackSession{}, err
		}
		if refreshProgress {
			n.pullUserdataForMediaBounded(ctx, cand.MediaID, 2*time.Second)
		}
		if err := ctx.Err(); err != nil {
			return PlaybackSession{}, err
		}
		sess.LocalPath = absPath
		if cand.Mode == resolver.ModeDirectStream || cand.Mode == resolver.ModeLiveTranscode {
			tid := n.streams.Issue(streaming.Ticket{
				Mode:           cand.Mode,
				MaxHeight:      cand.MaxHeight,
				MaxBitrateKbps: cand.MaxBitrateKbps,
				IsLocal:        true,
				LocalPath:      absPath,
				FileID:         cand.FileID,
			}, 2*time.Hour)
			sess.TicketID = tid
			if localAPIAddr != "" {
				sess.StreamURL = fmt.Sprintf("http://%s/stream/%s", localAPIAddr, tid)
			}
		}
		return sess, nil
	}
	if !cand.AuthorizedPlay {
		return PlaybackSession{}, streaming.ErrNoPlayableSource
	}

	p, session, err := n.store.BeginPeerSession(ctx, cand.NodeID)
	if err != nil {
		return PlaybackSession{}, err
	}
	defer session.Close()
	if refreshProgress {
		n.pullUserdataForMediaBounded(ctx, cand.MediaID, 2*time.Second, p.NodeID)
	}
	if err := ctx.Err(); err != nil {
		return PlaybackSession{}, err
	}
	mode := cand.Mode
	if mode == "" {
		mode = resolver.ModeDirectPlay
	}
	err = session.Apply(ctx, func() error {
		sess.TicketID = n.streams.Issue(streaming.Ticket{
			Mode:           mode,
			MaxHeight:      cand.MaxHeight,
			MaxBitrateKbps: cand.MaxBitrateKbps,
			IsLocal:        false,
			Peer:           p,
			FileID:         cand.FileID,
		}, 2*time.Hour)
		return nil
	})
	if err != nil {
		return PlaybackSession{}, err
	}
	if localAPIAddr != "" {
		sess.StreamURL = fmt.Sprintf("http://%s/stream/%s", localAPIAddr, sess.TicketID)
	}
	return sess, nil
}

func (n *Node) shouldPullPeerUserdata(peerID identity.NodeID, minInterval time.Duration) bool {
	if peerID == "" {
		return false
	}
	now := n.clock().UTC()
	n.userdataPullMu.Lock()
	defer n.userdataPullMu.Unlock()
	if n.userdataPullAt == nil {
		n.userdataPullAt = map[identity.NodeID]time.Time{}
	}
	if last, ok := n.userdataPullAt[peerID]; ok && minInterval > 0 && now.Sub(last) < minInterval {
		return false
	}
	n.userdataPullAt[peerID] = now
	return true
}

func (n *Node) pullUserdataFromPeerBounded(ctx context.Context, p storage.PairedPeer, minInterval time.Duration) {
	if ctx.Err() != nil || !p.Online || len(p.EffectiveAddresses()) == 0 {
		return
	}
	if !n.shouldPullPeerUserdata(p.NodeID, minInterval) {
		return
	}
	uctx, cancel := context.WithTimeout(ctx, 1200*time.Millisecond)
	applied, err := backup.SyncUserdataFromPeer(n.peerRequestContext(uctx, p), n.store, n.PeerIdentity(), p)
	cancel()
	if err == nil && applied > 0 {
		n.notify()
	}
}

// pullUserdataForMediaBounded prioritizes the chosen source even without a current catalog row.
func (n *Node) pullUserdataForMediaBounded(ctx context.Context, mediaID identity.MediaID, minInterval time.Duration, selected ...identity.NodeID) {
	if ctx.Err() != nil {
		return
	}
	var peerIDs []identity.NodeID
	if mediaID != "" {
		peerIDs, _ = n.store.ListPeerNodesForMedia(ctx, mediaID)
	}
	if len(selected) > 0 {
		peerIDs = slices.DeleteFunc(peerIDs, func(id identity.NodeID) bool { return slices.Contains(selected, id) })
		peerIDs = append(selected, peerIDs...)
	}
	n.playbackRound(ctx, peerIDs, 1200*time.Millisecond, func(ctx context.Context, _ int, p storage.PairedPeer, _ *storage.PeerSession) {
		n.pullUserdataFromPeerBounded(ctx, p, minInterval)
	})
}
