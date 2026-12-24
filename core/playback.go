package core

import (
	"context"
	"fmt"
	"strings"
	"time"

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

	// 1. Local candidates.
	if files, err := n.store.ListMediaFiles(ctx, mediaID); err == nil {
		eds, _ := n.store.ListEditions(ctx, mediaID)
		edByID := map[identity.EditionID]identity.Edition{}
		for _, ed := range eds {
			edByID[ed.EditionID] = ed
			if editionID != "" && ed.EditionID == editionID {
				targetEd = ed
				hasTargetEd = true
			}
		}
		for _, f := range files {
			if !f.Available {
				continue
			}
			if editionID != "" && f.EditionID != editionID {
				continue
			}
			ed := edByID[f.EditionID]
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
			if editionID != "" && !hasTargetEd {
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
// loopback stream ticket for remote mTLS Direct Play / live remux / transcode.
func (n *Node) OpenPlaybackSession(ctx context.Context, cand resolver.Candidate, localAPIAddr string) (PlaybackSession, error) {
	sess := PlaybackSession{Candidate: cand}
	if cand.IsLocal {
		absPath, _, err := n.ResolveLocalStreamFile(ctx, cand.FileID)
		if err != nil {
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

	p, err := n.store.GetPairedPeer(ctx, cand.NodeID)
	if err != nil {
		return PlaybackSession{}, err
	}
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
