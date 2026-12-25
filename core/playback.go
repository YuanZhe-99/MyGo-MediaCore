package core

import (
	"context"
	"fmt"
	"strings"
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

// ResolveEditionProgress finds the best saved playback progress for target on
// mediaID, checking exact EditionID matches (target.EditionID and any
// preferredEditionIDs) first and falling back to cross-device synced progress
// rows on mediaID only when their timeline duration matches target within
// identity.TimelineToleranceMs (never inheriting blindly across different cuts
// or multi-part splits).
func (n *Node) ResolveEditionProgress(ctx context.Context, mediaID identity.MediaID, target identity.Edition, preferredEditionIDs ...identity.EditionID) (storage.EditionProgress, error) {
	hasActivity := func(p storage.EditionProgress) bool {
		return p.PositionMs > 0 || p.Completed || p.PlayCount > 0
	}
	var bestExact storage.EditionProgress
	var foundExact bool
	checkID := func(id identity.EditionID) error {
		if id == "" {
			return nil
		}
		p, err := n.store.GetEditionProgress(ctx, id)
		if err != nil {
			return err
		}
		if hasActivity(p) && (!foundExact || p.LastPlayedAt.After(bestExact.LastPlayedAt)) {
			bestExact = p
			foundExact = true
		}
		return nil
	}
	if err := checkID(target.EditionID); err != nil {
		return storage.EditionProgress{}, err
	}
	for _, pref := range preferredEditionIDs {
		if pref == target.EditionID {
			continue
		}
		if err := checkID(pref); err != nil {
			return storage.EditionProgress{}, err
		}
	}
	if foundExact {
		bestExact.EditionID = target.EditionID
		return bestExact, nil
	}
	if target.DurationMs <= 0 && target.EditionID != "" && mediaID != "" {
		if files, ferr := n.store.ListMediaFiles(ctx, mediaID); ferr == nil {
			if d := singlePartFileDurations(files)[target.EditionID]; d > 0 {
				target.DurationMs = d
			}
		}
	}
	if mediaID == "" || target.DurationMs <= 0 || target.PartCount > 1 {
		return storage.EditionProgress{EditionID: target.EditionID, MediaID: mediaID}, nil
	}

	allProg, err := n.store.ListMediaProgress(ctx, mediaID)
	if err != nil || len(allProg) == 0 {
		return storage.EditionProgress{EditionID: target.EditionID, MediaID: mediaID}, err
	}
	localEds, _ := n.store.ListEditions(ctx, mediaID)
	localByID := make(map[identity.EditionID]identity.Edition, len(localEds))
	for _, le := range localEds {
		localByID[le.EditionID] = le
	}
	for _, p := range allProg {
		if !hasActivity(p) {
			continue
		}
		if other, ok := localByID[p.EditionID]; ok {
			if target.CutKind != "" && other.CutKind != "" && !identity.SameTimeline(target, other) {
				continue
			}
			if other.PartCount > 1 {
				continue
			}
			dur := other.DurationMs
			if dur <= 0 {
				dur = p.DurationMs
			}
			if dur <= 0 {
				continue
			}
			diff := target.DurationMs - dur
			if diff < 0 {
				diff = -diff
			}
			if diff <= identity.TimelineToleranceMs(target.DurationMs, dur) {
				p.EditionID = target.EditionID
				return p, nil
			}
			continue
		}
		if p.DurationMs <= 0 {
			continue
		}
		diff := target.DurationMs - p.DurationMs
		if diff < 0 {
			diff = -diff
		}
		if diff <= identity.TimelineToleranceMs(target.DurationMs, p.DurationMs) {
			p.EditionID = target.EditionID
			return p, nil
		}
	}
	return storage.EditionProgress{EditionID: target.EditionID, MediaID: mediaID}, nil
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
	var fetched []fetchedPeer
	if peerIDs, err := n.store.ListPeerNodesForMedia(ctx, mediaID); err == nil {
		for _, pid := range peerIDs {
			p, err := n.store.GetPairedPeer(ctx, pid)
			if err != nil || !p.Online || p.Address == "" {
				continue
			}
			start := time.Now()
			rctx, cancel := context.WithTimeout(ctx, 3*time.Second)
			remote, err := peer.FetchRemoteWorkDetail(rctx, n.peerID, p, mediaID)
			cancel()
			if err != nil && len(p.EffectiveAddresses()) > 1 {
				localName := strings.TrimSpace(n.Config().DisplayName)
				pctx, pcancel := context.WithTimeout(ctx, 3*time.Second)
				info, perr := peer.PingPeerInfoWithName(pctx, n.peerID, localName, p)
				pcancel()
				if perr == nil {
					if n.applyPeerDisplayName(ctx, p.NodeID, p.DisplayName, info.DisplayName) {
						p.DisplayName = strings.TrimSpace(info.DisplayName)
						n.notify()
					}
					if localName != "" && info.NameHeaderSeen {
						n.markDisplayNameAnnounced(p.NodeID, localName)
					}
					if info.MatchedAddr != "" && info.MatchedAddr != p.Address {
						_ = n.store.TouchPeerSeen(ctx, p.NodeID, info.MatchedAddr)
						p.Address = info.MatchedAddr
						rctx2, cancel2 := context.WithTimeout(ctx, 3*time.Second)
						remote, err = peer.FetchRemoteWorkDetail(rctx2, n.peerID, p, mediaID)
						cancel2()
					}
				}
			}
			if err != nil {
				continue
			}
			rtt := p.LastRTTMs
			now := n.clock().UTC()
			lastAt := n.getPeerRTTTime(p.NodeID)
			if lastAt.IsZero() && !p.LastSeenAt.IsZero() {
				lastAt = p.LastSeenAt.UTC()
			}
			stale := lastAt.IsZero() || now.Sub(lastAt) >= peerRTTCacheTTL
			if rtt <= 0 || stale {
				rtt = int(time.Since(start).Milliseconds())
				if rtt < 1 {
					rtt = 1
				}
				_ = n.store.SetPeerRTT(ctx, p.NodeID, rtt)
				n.setPeerRTTTime(p.NodeID, now)
			}
			if editionID != "" {
				for _, ed := range remote.Editions {
					if ed.EditionID == editionID {
						targetEd = ed
						hasTargetEd = true
						break
					}
				}
			}
			fetched = append(fetched, fetchedPeer{peer: p, detail: remote, rttMs: rtt})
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
	sess := PlaybackSession{Candidate: cand}
	if cand.IsLocal {
		absPath, _, err := n.ResolveLocalStreamFile(ctx, cand.FileID)
		if err != nil {
			return PlaybackSession{}, err
		}
		n.pullUserdataForMediaBounded(ctx, cand.MediaID, 2*time.Second)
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

	p, err := n.store.GetPairedPeer(ctx, cand.NodeID)
	if err != nil {
		return PlaybackSession{}, err
	}
	n.pullUserdataFromPeerBounded(ctx, p, 2*time.Second)
	n.pullUserdataForMediaBounded(ctx, cand.MediaID, 2*time.Second)
	mode := cand.Mode
	if mode == "" {
		mode = resolver.ModeDirectPlay
	}
	tid := n.streams.Issue(streaming.Ticket{
		Mode:           mode,
		MaxHeight:      cand.MaxHeight,
		MaxBitrateKbps: cand.MaxBitrateKbps,
		IsLocal:        false,
		Peer:           p,
		FileID:         cand.FileID,
	}, 2*time.Hour)
	sess.TicketID = tid
	if localAPIAddr != "" {
		sess.StreamURL = fmt.Sprintf("http://%s/stream/%s", localAPIAddr, tid)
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
	applied, err := backup.SyncUserdataFromPeer(uctx, n.store, n.peerID, p)
	cancel()
	if err == nil && applied > 0 {
		n.notify()
	}
}

func (n *Node) pullUserdataForMediaBounded(ctx context.Context, mediaID identity.MediaID, minInterval time.Duration) {
	if ctx.Err() != nil || mediaID == "" {
		return
	}
	peerIDs, err := n.store.ListPeerNodesForMedia(ctx, mediaID)
	if err != nil || len(peerIDs) == 0 {
		return
	}
	for _, pid := range peerIDs {
		p, err := n.store.GetPairedPeer(ctx, pid)
		if err != nil || !p.Online || len(p.EffectiveAddresses()) == 0 {
			continue
		}
		n.pullUserdataFromPeerBounded(ctx, p, minInterval)
	}
}
