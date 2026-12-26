package peersync

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/safefs"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// AlternateEncodeSample summarizes one Tier 3 independent alternate-encode pair
// for PlanInitialSync preview (capped at 50 entries; basenames only).
type AlternateEncodeSample struct {
	MediaID          identity.MediaID   `json:"mediaId"`
	EditionID        identity.EditionID `json:"editionId"`
	Code             string             `json:"code,omitempty"`
	LocalFileName    string             `json:"localFileName"`
	RemoteFileName   string             `json:"remoteFileName"`
	LocalCodec       string             `json:"localCodec,omitempty"`
	RemoteCodec      string             `json:"remoteCodec,omitempty"`
	LocalBytes       int64              `json:"localBytes"`
	RemoteBytes      int64              `json:"remoteBytes"`
	LocalDurationMs  int64              `json:"localDurationMs"`
	RemoteDurationMs int64              `json:"remoteDurationMs"`
	LocalSyncFileID  string             `json:"localSyncFileId"`
	RemoteSyncFileID string             `json:"remoteSyncFileId"`
	Action           string             `json:"action"`
	NeedsReview      bool               `json:"needsReview,omitempty"`
}

// PlanItemSample is one preview row in InitialSyncPlan.ItemsSample (basenames only).
type PlanItemSample struct {
	Kind           string `json:"kind"`
	FileName       string `json:"fileName"`
	TargetFileName string `json:"targetFileName,omitempty"`
	Bytes          int64  `json:"bytes,omitempty"`
	Reason         string `json:"reason,omitempty"`
}

// InitialSyncPlan is the read-only preview returned by PlanInitialSync (#22/#23).
// Notes: Contains no full or root filesystem paths; sample slices are capped at 50.
type InitialSyncPlan struct {
	PlanID                      string                  `json:"planId"`
	LibraryID                   identity.LibraryID      `json:"libraryId"`
	RemoteLibraryID             identity.LibraryID      `json:"remoteLibraryId"`
	PeerNodeID                  identity.NodeID         `json:"peerNodeId"`
	Mode                        string                  `json:"mode"`        // "merge", "baseline_local", "baseline_remote"
	InitialMode                 string                  `json:"initialMode"` // canonical: "merge" or "baseline"
	BaselineNodeID              string                  `json:"baselineNodeId,omitempty"`
	EncodeDiffPolicy            string                  `json:"encodeDiffPolicy"` // local perspective
	WireEncodeDiffPolicy        string                  `json:"wireEncodeDiffPolicy"`
	EncodeWinnerNodeID          string                  `json:"encodeWinnerNodeId,omitempty"`
	IdenticalCount              int                     `json:"identicalCount"`
	LocalRenameCount            int                     `json:"localRenameCount"`
	RemoteRenameCount           int                     `json:"remoteRenameCount"`
	SendCount                   int                     `json:"sendCount"`
	SendBytes                   int64                   `json:"sendBytes"`
	RecvCount                   int                     `json:"recvCount"`
	RecvBytes                   int64                   `json:"recvBytes"`
	RecoveryLocalCount          int                     `json:"recoveryLocalCount"`
	RecoveryLocalBytes          int64                   `json:"recoveryLocalBytes"`
	RecoveryRemoteCount         int                     `json:"recoveryRemoteCount"`
	RecoveryRemoteBytes         int64                   `json:"recoveryRemoteBytes"`
	RecoveryLocalRetentionDays  int                     `json:"recoveryLocalRetentionDays"`
	RecoveryRemoteRetentionDays int                     `json:"recoveryRemoteRetentionDays"`
	AlternateEncodeCount        int                     `json:"alternateEncodeCount"`
	AlternateEncodeItems        []AlternateEncodeSample `json:"alternateEncodeItems"`
	ConflictCount               int                     `json:"conflictCount"`
	PlanHash                    string                  `json:"planHash"`
	LocalManifestHash           string                  `json:"localManifestHash"`
	RemoteManifestHash          string                  `json:"remoteManifestHash"`
	ExpiresAt                   time.Time               `json:"expiresAt"`
	ItemsSample                 []PlanItemSample        `json:"itemsSample"`
}

type storedInitialPlan struct {
	Plan InitialSyncPlan `json:"plan"`
	Exec initialPlanExec `json:"exec"`
}

type initialPlanExec struct {
	LocalLinks    []InitialSyncLink    `json:"localLinks,omitempty"`
	RemoteLinks   []InitialSyncLink    `json:"remoteLinks,omitempty"`
	LocalRenames  []InitialSyncRename  `json:"localRenames,omitempty"`
	RemoteRenames []InitialSyncRename  `json:"remoteRenames,omitempty"`
	LocalPrunes   []InitialSyncPrune   `json:"localPrunes,omitempty"`
	RemotePrunes  []InitialSyncPrune   `json:"remotePrunes,omitempty"`
	LocalSkips    []InitialSyncSkip    `json:"localSkips,omitempty"`
	RemoteSkips   []InitialSyncSkip    `json:"remoteSkips,omitempty"`
	LocalReviews  []storage.ReviewItem `json:"localReviews,omitempty"`
	RemoteOrgRev  int64                `json:"remoteOrgRev,omitempty"`
	RemotePolRev  int64                `json:"remotePolRev,omitempty"`
	LinkedFileCnt int                  `json:"linkedFileCnt,omitempty"`
}

// PlanInitialSync computes a read-only initial sync plan between local libraryID
// and remoteLibraryID on peerID using the exact 4-tier MatchManifests engine
// shared with execution (#22/#23). The plan expires after 30 minutes and is
// persisted in sync_peer_library_state without mutating any media file on disk.
func (e *Engine) PlanInitialSync(ctx context.Context, libraryID identity.LibraryID, peerID identity.NodeID, mode, encodeDiffPolicy string, remoteLibraryID identity.LibraryID) (InitialSyncPlan, error) {
	mode = strings.ToLower(strings.TrimSpace(mode))
	if mode == "" {
		mode = PlanModeMerge
	}
	var canonicalMode, baselineNodeID string
	switch mode {
	case PlanModeMerge:
		canonicalMode = storage.InitialSyncModeMerge
	case PlanModeBaselineLocal:
		canonicalMode = storage.InitialSyncModeBaseline
		baselineNodeID = string(e.localNode)
	case PlanModeBaselineRemote:
		canonicalMode = storage.InitialSyncModeBaseline
		baselineNodeID = string(peerID)
	default:
		return InitialSyncPlan{}, fmt.Errorf("%w: %q", ErrInvalidMode, mode)
	}

	encodeDiffPolicy = strings.ToLower(strings.TrimSpace(encodeDiffPolicy))
	if encodeDiffPolicy == "" {
		encodeDiffPolicy = storage.EncodeDiffRetainLocal
	}
	if err := ValidateEncodeDiffPolicy(encodeDiffPolicy); err != nil {
		return InitialSyncPlan{}, err
	}
	wirePolicy, winnerNodeID := EncodeDiffPolicyToWire(encodeDiffPolicy, e.localNode, peerID)

	if err := e.checkLocalGuardNotPaused(ctx, libraryID); err != nil {
		return InitialSyncPlan{}, err
	}
	pctx, finish, err := e.beginPair(ctx, peerID, libraryID)
	if err != nil {
		return InitialSyncPlan{}, err
	}
	defer finish()
	ctx = pctx
	if err := e.checkLocalGuardNotPaused(ctx, libraryID); err != nil {
		return InitialSyncPlan{}, err
	}
	lib, err := e.store.GetLibrary(ctx, libraryID)
	if err != nil {
		return InitialSyncPlan{}, err
	}
	peerRec, err := e.store.GetPairedPeer(ctx, peerID)
	if err != nil {
		return InitialSyncPlan{}, err
	}
	perm, _ := e.store.GetPeerLibraryPermission(ctx, peerID, libraryID)
	if remoteLibraryID == "" {
		remoteLibraryID = perm.RemoteLibraryID
	}

	ctx, end, err := e.beginTransfer(ctx, "sync-plan")
	if err != nil {
		return InitialSyncPlan{}, err
	}
	defer end()
	cli := e.clientFor(peerRec)
	defer cli.CloseIdleConnections()

	var offers SyncLibrariesResponse
	if err := cli.GetSyncLibraries(ctx, &offers); err != nil {
		return InitialSyncPlan{}, wrapPeerHTTPError(err)
	}
	offer, found := matchRemoteOffer(offers.Libraries, remoteLibraryID, firstNonEmpty(lib.SyncGroupID, perm.SyncGroupID), libraryID)
	if !found || offer.SyncMode != storage.SyncModeSync {
		return InitialSyncPlan{}, ErrSyncForbidden
	}
	if offer.Guard != nil && offer.Guard.Paused {
		_ = e.HandleGuardPush(ctx, peerRec, *offer.Guard)
		return InitialSyncPlan{}, &GuardLockedError{Guard: *offer.Guard}
	}
	remoteLibraryID = offer.LibraryID

	// Build local manifest and fetch remote paginated fingerprint index.
	localItems, err := e.buildLocalManifest(ctx, libraryID)
	if err != nil {
		return InitialSyncPlan{}, err
	}
	remoteItems, err := fetchAllRemoteFingerprints(ctx, cli, remoteLibraryID)
	if err != nil {
		return InitialSyncPlan{}, wrapPeerHTTPError(err)
	}

	localManifestHash := ComputeManifestHash(localItems)
	remoteManifestHash := ComputeManifestHash(remoteItems)

	localHashFn := func(hctx context.Context, ids []string) (map[string]string, error) {
		return e.resolveLocalHashes(hctx, libraryID, ids)
	}
	remoteHashFn := func(hctx context.Context, ids []string) (map[string]string, error) {
		var resp HashesResponse
		if err := cli.FetchSyncHashes(hctx, remoteLibraryID, HashesRequest{SyncFileIDs: ids}, &resp); err != nil {
			return nil, wrapPeerHTTPError(err)
		}
		return resp.Hashes, nil
	}

	matched, err := MatchManifests(ctx, localItems, remoteItems, localHashFn, remoteHashFn)
	if err != nil {
		return InitialSyncPlan{}, err
	}

	plan := InitialSyncPlan{
		PlanID:                      randomHex(16),
		LibraryID:                   libraryID,
		RemoteLibraryID:             remoteLibraryID,
		PeerNodeID:                  peerID,
		Mode:                        mode,
		InitialMode:                 canonicalMode,
		BaselineNodeID:              baselineNodeID,
		EncodeDiffPolicy:            encodeDiffPolicy,
		WireEncodeDiffPolicy:        wirePolicy,
		EncodeWinnerNodeID:          winnerNodeID,
		RecoveryLocalRetentionDays:  e.effectiveRecoveryDays(),
		RecoveryRemoteRetentionDays: offers.DeleteRecoveryDays,
		AlternateEncodeItems:        []AlternateEncodeSample{},
		ItemsSample:                 []PlanItemSample{},
		LocalManifestHash:           localManifestHash,
		RemoteManifestHash:          remoteManifestHash,
		ExpiresAt:                   e.now().Add(InitialPlanTTL).UTC(),
	}
	plan.PlanHash = computeCombinedPlanHash(e.localNode, localManifestHash, peerID, remoteManifestHash, canonicalMode, baselineNodeID, wirePolicy, winnerNodeID)

	exec := initialPlanExec{
		RemoteOrgRev: offer.OrganizeTemplateRev,
		RemotePolRev: offer.PolicyRev,
	}
	addSample := func(s PlanItemSample) {
		if len(plan.ItemsSample) < InitialPlanSampleLimit {
			plan.ItemsSample = append(plan.ItemsSample, s)
		}
	}

	// Tier 1: Exact SHA-256 0-byte links.
	for _, m := range matched.Tier1 {
		plan.IdenticalCount++
		exec.LinkedFileCnt++
		var targetRel string
		var targetPathRev int64
		var targetPathNode identity.NodeID
		if canonicalMode == storage.InitialSyncModeBaseline {
			targetPathRev = maxInt64(m.Local.PathRev, m.Remote.PathRev) + 1
			targetPathNode = identity.NodeID(baselineNodeID)
			if identity.NodeID(baselineNodeID) == e.localNode {
				targetRel = m.Local.RelPath
			} else {
				targetRel = m.Remote.RelPath
			}
		} else {
			lNode := firstNode(m.Local.PathNode, e.localNode)
			rNode := firstNode(m.Remote.PathNode, peerID)
			localWins := false
			if m.Local.PathRev != m.Remote.PathRev {
				localWins = m.Local.PathRev > m.Remote.PathRev
			} else if m.Local.PathRev == 0 && lib.OrganizeTemplateRev != offer.OrganizeTemplateRev {
				// Untouched index_only library yields to an organized library on #20 merge.
				localWins = lib.OrganizeTemplateRev > offer.OrganizeTemplateRev
			} else {
				localWins = lwwWins(m.Local.PathRev, lNode, m.Remote.PathRev, rNode)
			}
			if localWins {
				targetRel = m.Local.RelPath
				targetPathRev = m.Local.PathRev
				targetPathNode = lNode
			} else {
				targetRel = m.Remote.RelPath
				targetPathRev = m.Remote.PathRev
				targetPathNode = rNode
			}
		}
		targetContentRev := maxInt64(m.Local.ContentRev, m.Remote.ContentRev)
		targetContentNode := firstNode(m.Local.ContentNode, e.localNode)
		if lwwWins(m.Remote.ContentRev, firstNode(m.Remote.ContentNode, peerID), m.Local.ContentRev, targetContentNode) {
			targetContentNode = firstNode(m.Remote.ContentNode, peerID)
		}

		exec.LocalLinks = append(exec.LocalLinks, InitialSyncLink{
			OldSyncFileID: m.Local.SyncFileID,
			NewSyncFileID: m.TargetSyncFileID,
			NewMediaID:    m.TargetMediaID,
			NewEditionID:  m.TargetEditionID,
			Namespace:     firstNonEmpty(m.Remote.Namespace, m.Local.Namespace),
			Code:          firstNonEmpty(m.Remote.Code, m.Local.Code),
			ContentRev:    targetContentRev,
			ContentNode:   targetContentNode,
		})
		exec.RemoteLinks = append(exec.RemoteLinks, InitialSyncLink{
			OldSyncFileID: m.Remote.SyncFileID,
			NewSyncFileID: m.TargetSyncFileID,
			NewMediaID:    m.TargetMediaID,
			NewEditionID:  m.TargetEditionID,
			Namespace:     firstNonEmpty(m.Local.Namespace, m.Remote.Namespace),
			Code:          firstNonEmpty(m.Local.Code, m.Remote.Code),
			ContentRev:    targetContentRev,
			ContentNode:   targetContentNode,
		})
		if m.Local.RelPath != targetRel {
			plan.LocalRenameCount++
			exec.LocalRenames = append(exec.LocalRenames, InitialSyncRename{
				SyncFileID:    m.TargetSyncFileID,
				TargetRelPath: targetRel,
				PathRev:       targetPathRev,
				PathNode:      targetPathNode,
			})
			addSample(PlanItemSample{Kind: "rename_local", FileName: path.Base(m.Local.RelPath), TargetFileName: path.Base(targetRel)})
		} else if targetPathRev > m.Local.PathRev {
			// Record bumped baseline path_rev without counting as a rename.
			exec.LocalRenames = append(exec.LocalRenames, InitialSyncRename{
				SyncFileID:    m.TargetSyncFileID,
				TargetRelPath: targetRel,
				PathRev:       targetPathRev,
				PathNode:      targetPathNode,
			})
		}
		if m.Remote.RelPath != targetRel {
			plan.RemoteRenameCount++
			exec.RemoteRenames = append(exec.RemoteRenames, InitialSyncRename{
				SyncFileID:    m.TargetSyncFileID,
				TargetRelPath: targetRel,
				PathRev:       targetPathRev,
				PathNode:      targetPathNode,
			})
			addSample(PlanItemSample{Kind: "rename_remote", FileName: path.Base(m.Remote.RelPath), TargetFileName: path.Base(targetRel)})
		} else if targetPathRev > m.Remote.PathRev {
			exec.RemoteRenames = append(exec.RemoteRenames, InitialSyncRename{
				SyncFileID:    m.TargetSyncFileID,
				TargetRelPath: targetRel,
				PathRev:       targetPathRev,
				PathNode:      targetPathNode,
			})
		}
		if m.Local.RelPath == targetRel && m.Remote.RelPath == targetRel {
			addSample(PlanItemSample{Kind: "identical", FileName: path.Base(m.Local.RelPath), Bytes: m.Local.SizeBytes})
		}
	}

	// Tier 2: Known AV1 derivation lineage auto-supersede.
	for _, m := range matched.Tier2 {
		delRev := maxInt64(m.Winner.ContentRev, m.Loser.ContentRev) + 1
		if m.WinnerSide == "local" {
			// Local derivative supersedes remote original.
			exec.LocalLinks = append(exec.LocalLinks, InitialSyncLink{
				OldSyncFileID:  m.Winner.SyncFileID,
				NewSyncFileID:  m.Winner.SyncFileID,
				NewMediaID:     m.TargetMediaID,
				NewEditionID:   m.TargetEditionID,
				KeepSyncFileID: true,
			})
			exec.RemoteLinks = append(exec.RemoteLinks, InitialSyncLink{
				OldSyncFileID:  m.Loser.SyncFileID,
				NewSyncFileID:  m.Loser.SyncFileID,
				NewMediaID:     m.TargetMediaID,
				NewEditionID:   m.TargetEditionID,
				KeepSyncFileID: true,
			})
			exec.RemotePrunes = append(exec.RemotePrunes, InitialSyncPrune{
				SyncFileID:     m.Loser.SyncFileID,
				ExpectedSHA256: m.Loser.ContentHash,
				Reason:         RecoveryReasonSupersededByEncode,
				DeletedRev:     delRev,
				DeletedNode:    e.localNode,
				WriteTombstone: m.Loser.SyncFileID != m.Winner.SyncFileID,
			})
			plan.SendCount++
			plan.SendBytes += m.Winner.SizeBytes
			plan.RecoveryRemoteCount++
			plan.RecoveryRemoteBytes += m.Loser.SizeBytes
			addSample(PlanItemSample{Kind: "supersede_remote", FileName: path.Base(m.Loser.RelPath), TargetFileName: path.Base(m.Winner.RelPath), Bytes: m.Winner.SizeBytes, Reason: RecoveryReasonSupersededByEncode})
		} else {
			// Remote derivative supersedes local original.
			exec.LocalLinks = append(exec.LocalLinks, InitialSyncLink{
				OldSyncFileID:  m.Loser.SyncFileID,
				NewSyncFileID:  m.Loser.SyncFileID,
				NewMediaID:     m.TargetMediaID,
				NewEditionID:   m.TargetEditionID,
				KeepSyncFileID: true,
			})
			exec.RemoteLinks = append(exec.RemoteLinks, InitialSyncLink{
				OldSyncFileID:  m.Winner.SyncFileID,
				NewSyncFileID:  m.Winner.SyncFileID,
				NewMediaID:     m.TargetMediaID,
				NewEditionID:   m.TargetEditionID,
				KeepSyncFileID: true,
			})
			exec.LocalPrunes = append(exec.LocalPrunes, InitialSyncPrune{
				SyncFileID:     m.Loser.SyncFileID,
				ExpectedSHA256: m.Loser.ContentHash,
				Reason:         RecoveryReasonSupersededByEncode,
				DeletedRev:     delRev,
				DeletedNode:    peerID,
				WriteTombstone: m.Loser.SyncFileID != m.Winner.SyncFileID,
			})
			plan.RecvCount++
			plan.RecvBytes += m.Winner.SizeBytes
			plan.RecoveryLocalCount++
			plan.RecoveryLocalBytes += m.Loser.SizeBytes
			addSample(PlanItemSample{Kind: "supersede_local", FileName: path.Base(m.Loser.RelPath), TargetFileName: path.Base(m.Winner.RelPath), Bytes: m.Winner.SizeBytes, Reason: RecoveryReasonSupersededByEncode})
		}
	}

	// Tier 3: Independent pre-existing alternate encodes (identity.SameReencode).
	for _, m := range matched.Tier3 {
		plan.AlternateEncodeCount++
		action, pruneReason, needsReview := ResolveEncodeDiffAction(m.Local, m.Remote, e.localNode, canonicalMode, baselineNodeID, encodeDiffPolicy)
		if len(plan.AlternateEncodeItems) < InitialPlanSampleLimit {
			plan.AlternateEncodeItems = append(plan.AlternateEncodeItems, AlternateEncodeSample{
				MediaID:          m.TargetMediaID,
				EditionID:        m.TargetEditionID,
				Code:             firstNonEmpty(m.Local.Code, m.Remote.Code),
				LocalFileName:    path.Base(m.Local.RelPath),
				RemoteFileName:   path.Base(m.Remote.RelPath),
				LocalCodec:       m.Local.VideoCodec,
				RemoteCodec:      m.Remote.VideoCodec,
				LocalBytes:       m.Local.SizeBytes,
				RemoteBytes:      m.Remote.SizeBytes,
				LocalDurationMs:  m.Local.DurationMs,
				RemoteDurationMs: m.Remote.DurationMs,
				LocalSyncFileID:  m.Local.SyncFileID,
				RemoteSyncFileID: m.Remote.SyncFileID,
				Action:           action,
				NeedsReview:      needsReview,
			})
		}
		// Unify under same Work + Edition while keeping distinct sync_file_id values.
		exec.LocalLinks = append(exec.LocalLinks, InitialSyncLink{
			OldSyncFileID:  m.Local.SyncFileID,
			NewSyncFileID:  m.Local.SyncFileID,
			NewMediaID:     m.TargetMediaID,
			NewEditionID:   m.TargetEditionID,
			Namespace:      firstNonEmpty(m.Remote.Namespace, m.Local.Namespace),
			Code:           firstNonEmpty(m.Remote.Code, m.Local.Code),
			KeepSyncFileID: true,
		})
		exec.RemoteLinks = append(exec.RemoteLinks, InitialSyncLink{
			OldSyncFileID:  m.Remote.SyncFileID,
			NewSyncFileID:  m.Remote.SyncFileID,
			NewMediaID:     m.TargetMediaID,
			NewEditionID:   m.TargetEditionID,
			Namespace:      firstNonEmpty(m.Local.Namespace, m.Remote.Namespace),
			Code:           firstNonEmpty(m.Local.Code, m.Remote.Code),
			KeepSyncFileID: true,
		})

		delRev := maxInt64(maxInt64(m.Local.ContentRev, m.Local.PathRev), maxInt64(m.Remote.ContentRev, m.Remote.PathRev)) + 1
		switch action {
		case EncodeActionRetainLocal:
			exec.LocalSkips = append(exec.LocalSkips, InitialSyncSkip{
				SyncFileID: m.Remote.SyncFileID,
				Reason:     DeferredReasonEncodeDiffKeepLocal,
			})
			exec.RemoteSkips = append(exec.RemoteSkips, InitialSyncSkip{
				SyncFileID: m.Local.SyncFileID,
				Reason:     DeferredReasonEncodeDiffKeepLocal,
			})
			if needsReview {
				lo, hi := orderedPair(m.Local.SyncFileID, m.Remote.SyncFileID)
				exec.LocalReviews = append(exec.LocalReviews, storage.ReviewItem{
					MediaID:     m.TargetMediaID,
					LibraryID:   libraryID,
					Kind:        ReviewKindEncodeDiff,
					Summary:     fmt.Sprintf("Alternate encodes tied for %s (%s vs %s)", firstNonEmpty(m.Local.Code, path.Base(m.Local.RelPath)), m.Local.VideoCodec, m.Remote.VideoCodec),
					Status:      "pending",
					ConflictKey: fmt.Sprintf("encode_diff:%s:%s:%s", libraryID, lo, hi),
					NodeID:      e.localNode,
				})
			}
			addSample(PlanItemSample{Kind: "alternate_encode", FileName: path.Base(m.Local.RelPath), Reason: DeferredReasonEncodeDiffKeepLocal})
		case EncodeActionConvergeLocal:
			plan.SendCount++
			plan.SendBytes += m.Local.SizeBytes
			plan.RecoveryRemoteCount++
			plan.RecoveryRemoteBytes += m.Remote.SizeBytes
			exec.RemotePrunes = append(exec.RemotePrunes, InitialSyncPrune{
				SyncFileID:     m.Remote.SyncFileID,
				ExpectedSHA256: m.Remote.ContentHash,
				Reason:         pruneReason,
				DeletedRev:     delRev,
				DeletedNode:    e.localNode,
				WriteTombstone: true,
			})
			addSample(PlanItemSample{Kind: "recover_remote", FileName: path.Base(m.Remote.RelPath), Bytes: m.Remote.SizeBytes, Reason: pruneReason})
		case EncodeActionConvergeRemote:
			plan.RecvCount++
			plan.RecvBytes += m.Remote.SizeBytes
			plan.RecoveryLocalCount++
			plan.RecoveryLocalBytes += m.Local.SizeBytes
			exec.LocalPrunes = append(exec.LocalPrunes, InitialSyncPrune{
				SyncFileID:     m.Local.SyncFileID,
				ExpectedSHA256: m.Local.ContentHash,
				Reason:         pruneReason,
				DeletedRev:     delRev,
				DeletedNode:    peerID,
				WriteTombstone: true,
			})
			addSample(PlanItemSample{Kind: "recover_local", FileName: path.Base(m.Local.RelPath), Bytes: m.Local.SizeBytes, Reason: pruneReason})
		case EncodeActionKeepBoth:
			plan.SendCount++
			plan.SendBytes += m.Local.SizeBytes
			plan.RecvCount++
			plan.RecvBytes += m.Remote.SizeBytes
			if strings.EqualFold(m.Local.RelPath, m.Remote.RelPath) {
				plan.ConflictCount++
			}
			addSample(PlanItemSample{Kind: "alternate_encode", FileName: path.Base(m.Local.RelPath), Reason: storage.EncodeDiffKeepBoth})
		}
	}

	// Tier 4: Unique unmatched files.
	remotePaths := map[string]bool{}
	for _, r := range matched.RemoteOnly {
		remotePaths[strings.ToLower(r.RelPath)] = true
	}
	for _, l := range matched.LocalOnly {
		if mode == PlanModeBaselineRemote {
			delRev := maxInt64(l.ContentRev, l.PathRev) + 1
			plan.RecoveryLocalCount++
			plan.RecoveryLocalBytes += l.SizeBytes
			exec.LocalPrunes = append(exec.LocalPrunes, InitialSyncPrune{
				SyncFileID:     l.SyncFileID,
				ExpectedSHA256: l.ContentHash,
				Reason:         RecoveryReasonBaselinePrune,
				DeletedRev:     delRev,
				DeletedNode:    peerID,
				WriteTombstone: true,
			})
			addSample(PlanItemSample{Kind: "recover_local", FileName: path.Base(l.RelPath), Bytes: l.SizeBytes, Reason: RecoveryReasonBaselinePrune})
		} else {
			plan.SendCount++
			plan.SendBytes += l.SizeBytes
			if mode == PlanModeMerge && remotePaths[strings.ToLower(l.RelPath)] {
				plan.ConflictCount++
			}
			addSample(PlanItemSample{Kind: "send", FileName: path.Base(l.RelPath), Bytes: l.SizeBytes})
		}
	}
	for _, r := range matched.RemoteOnly {
		if mode == PlanModeBaselineLocal {
			delRev := maxInt64(r.ContentRev, r.PathRev) + 1
			plan.RecoveryRemoteCount++
			plan.RecoveryRemoteBytes += r.SizeBytes
			exec.RemotePrunes = append(exec.RemotePrunes, InitialSyncPrune{
				SyncFileID:     r.SyncFileID,
				ExpectedSHA256: r.ContentHash,
				Reason:         RecoveryReasonBaselinePrune,
				DeletedRev:     delRev,
				DeletedNode:    e.localNode,
				WriteTombstone: true,
			})
			addSample(PlanItemSample{Kind: "recover_remote", FileName: path.Base(r.RelPath), Bytes: r.SizeBytes, Reason: RecoveryReasonBaselinePrune})
		} else {
			plan.RecvCount++
			plan.RecvBytes += r.SizeBytes
			addSample(PlanItemSample{Kind: "recv", FileName: path.Base(r.RelPath), Bytes: r.SizeBytes})
		}
	}

	rawStored, err := json.Marshal(storedInitialPlan{Plan: plan, Exec: exec})
	if err != nil {
		return InitialSyncPlan{}, err
	}
	st, _, _ := e.store.GetSyncPeerLibraryState(ctx, peerID, libraryID)
	st.RemoteLibraryID = remoteLibraryID
	st.State = storage.SyncStateAwaitingInitialPlan
	st.InitialDedupDone = false
	st.InitialMode = canonicalMode
	st.InitialBaselineNodeID = identity.NodeID(baselineNodeID)
	st.InitialPlanID = plan.PlanID
	st.InitialPlanHash = plan.PlanHash
	st.InitialPlanJSON = string(rawStored)
	st.InitialPlanExpiresAt = plan.ExpiresAt
	st.EncodeDiffPolicy = encodeDiffPolicy
	if err := e.store.UpsertSyncPeerLibraryState(ctx, st); err != nil {
		return InitialSyncPlan{}, err
	}
	return plan, nil
}

// StartInitialSync validates expiry, guard state, and manifest freshness on
// both nodes (returning ErrPlanStale on any drift), applies the remote half
// via POST /peer/v1/sync/libraries/{id}/initial-sync/apply, then executes the
// local half in crash-safe order and transitions to normal symmetric sync.
func (e *Engine) StartInitialSync(ctx context.Context, libraryID identity.LibraryID, peerID identity.NodeID, planID string) error {
	if strings.TrimSpace(planID) == "" {
		return ErrPlanNotFound
	}
	if err := e.checkLocalGuardNotPaused(ctx, libraryID); err != nil {
		return err
	}
	pctx, finish, err := e.beginPair(ctx, peerID, libraryID)
	if err != nil {
		return err
	}
	defer finish()
	ctx = pctx

	st, found, err := e.store.GetSyncPeerLibraryState(ctx, peerID, libraryID)
	if err != nil {
		return err
	}
	if !found || st.InitialPlanID != planID || st.InitialPlanJSON == "" {
		return ErrPlanNotFound
	}
	if !st.InitialPlanExpiresAt.IsZero() && !e.now().Before(st.InitialPlanExpiresAt) {
		return ErrPlanExpired
	}
	var stored storedInitialPlan
	if err := json.Unmarshal([]byte(st.InitialPlanJSON), &stored); err != nil {
		return err
	}
	plan := stored.Plan
	exec := stored.Exec

	// Re-check local manifest freshness before touching remote or local disk.
	localItems, err := e.buildLocalManifest(ctx, libraryID)
	if err != nil {
		return err
	}
	if ComputeManifestHash(localItems) != plan.LocalManifestHash {
		return ErrPlanStale
	}

	peerRec, err := e.store.GetPairedPeer(ctx, peerID)
	if err != nil {
		return err
	}
	lib, err := e.store.GetLibrary(ctx, libraryID)
	if err != nil {
		return err
	}
	perm, _ := e.store.GetPeerLibraryPermission(ctx, peerID, libraryID)
	ctx, end, err := e.beginTransfer(ctx, "initial-sync")
	if err != nil {
		return err
	}
	defer end()
	cli := e.clientFor(peerRec)
	defer cli.CloseIdleConnections()

	// Ensure canonical sync_group_id is bound on both sides.
	syncGroupID := firstNonEmpty(lib.SyncGroupID, perm.SyncGroupID)
	if syncGroupID == "" || perm.RemoteLibraryID != plan.RemoteLibraryID {
		var bindResp BindLibraryResponse
		if err := cli.BindSyncLibrary(ctx, plan.RemoteLibraryID, BindLibraryRequest{
			RemoteLibraryID: libraryID,
			SyncGroupID:     syncGroupID,
		}, &bindResp); err != nil {
			return wrapPeerHTTPError(err)
		}
		syncGroupID = bindResp.SyncGroupID
		_ = e.store.SetLibrarySyncGroup(ctx, libraryID, syncGroupID)
		_, _ = e.store.SetPeerLibrarySyncMode(ctx, peerID, libraryID, storage.SyncModeSync, plan.RemoteLibraryID, syncGroupID, perm.CanAV1)
		lib, _ = e.store.GetLibrary(ctx, libraryID)
	}

	// Prepare bumped baseline policy when local is the baseline winner.
	var pushPolicy *LibraryPolicyPayload
	if plan.InitialMode == storage.InitialSyncModeBaseline && identity.NodeID(plan.BaselineNodeID) == e.localNode {
		lib.OrganizeTemplateRev = maxInt64(lib.OrganizeTemplateRev, exec.RemoteOrgRev) + 1
		lib.OrganizeTemplateNode = e.localNode
		lib.PolicyRev = maxInt64(lib.PolicyRev, exec.RemotePolRev) + 1
		lib.PolicyNode = e.localNode
		if updated, uerr := e.store.UpdateLibrarySettings(ctx, lib); uerr == nil {
			lib = updated
		}
		if pp, perr := e.buildPolicyPayload(ctx, lib); perr == nil {
			pushPolicy = &pp
		}
	}

	// Ask remote peer to verify planHash and execute its links/prunes/skips/renames.
	applyReq := InitialSyncApplyRequest{
		PlanID:               plan.PlanID,
		PlanHash:             plan.PlanHash,
		ExpectedManifestHash: plan.RemoteManifestHash,
		InitialMode:          plan.InitialMode,
		BaselineNodeID:       plan.BaselineNodeID,
		EncodeDiffPolicy:     plan.WireEncodeDiffPolicy,
		EncodeWinnerNodeID:   plan.EncodeWinnerNodeID,
		RemoteLibraryID:      libraryID,
		Links:                exec.RemoteLinks,
		Renames:              exec.RemoteRenames,
		Prunes:               exec.RemotePrunes,
		Skips:                exec.RemoteSkips,
		Policy:               pushPolicy,
	}
	var applyResp InitialSyncApplyResponse
	if err := cli.ApplySyncInitial(ctx, plan.RemoteLibraryID, applyReq, &applyResp); err != nil {
		werr := wrapPeerHTTPError(err)
		var ge *GuardLockedError
		if errors.As(werr, &ge) {
			_ = e.HandleGuardPush(ctx, peerRec, ge.Guard)
		}
		return werr
	}

	// Transition to initial_sync and execute crash-safe local order:
	// 1. Policy/Rev bump -> 2. Links + RemapUserdataIDs -> 3. Skips/Reviews ->
	// 4. Prunes -> 5. 0-byte moves -> 6. Mark InitialDedupDone ->
	// 7. Metadata + Assets -> 8. Downloads -> 9. Userdata.
	st.State = storage.SyncStateInitialSync
	st.LastError = ""
	_ = e.store.UpsertSyncPeerLibraryState(ctx, st)
	e.startReceiveProgress(libraryID, plan.RemoteLibraryID, peerID, TransferPhasePreparing)
	defer e.finishReceiveProgress(libraryID, peerID)
	e.emitStateChanged()

	forceBaselineRemote := plan.InitialMode == storage.InitialSyncModeBaseline && identity.NodeID(plan.BaselineNodeID) == peerID
	if err := e.syncLibraryPolicy(ctx, cli, libraryID, plan.RemoteLibraryID, forceBaselineRemote, peerID); err != nil {
		return e.recordSyncError(ctx, &st, wrapPeerHTTPError(err))
	}

	for _, lk := range exec.LocalLinks {
		if err := e.applyInitialLink(ctx, libraryID, lk, syncGroupID); err != nil {
			return e.recordSyncError(ctx, &st, err)
		}
	}

	for _, sk := range exec.LocalSkips {
		_ = e.store.UpsertSyncDeferredOp(ctx, storage.SyncDeferredOp{
			LibraryID:  libraryID,
			SyncFileID: sk.SyncFileID,
			PeerNodeID: peerID,
			OpKind:     "download",
			Reason:     firstNonEmpty(sk.Reason, DeferredReasonEncodeDiffKeepLocal),
		})
	}
	for _, rv := range exec.LocalReviews {
		if _, err := e.store.GetWork(ctx, rv.MediaID); err == nil {
			_, _ = e.store.UpsertReviewItemByConflictKey(ctx, rv)
		}
	}

	if err := e.applyInitialPrunes(ctx, libraryID, peerID, exec.LocalPrunes); err != nil {
		return e.recordSyncError(ctx, &st, err)
	}

	if err := e.applyInitialRenames(ctx, libraryID, peerID, exec.LocalRenames); err != nil {
		return e.recordSyncError(ctx, &st, err)
	}

	// Both peers have completed structural alignment; mark InitialDedupDone before
	// long-running transfers so an interrupted transfer resumes cleanly via
	// SyncPeerLibrary instead of reverting to awaiting_initial_plan or 409 plan_stale.
	st.InitialDedupDone = true
	st.DedupLinkedFiles += exec.LinkedFileCnt
	st.InitialPlanID = ""
	st.InitialPlanHash = ""
	st.InitialPlanJSON = ""
	st.InitialPlanExpiresAt = time.Time{}
	if err := e.store.UpsertSyncPeerLibraryState(ctx, st); err != nil {
		return e.recordSyncError(ctx, &st, err)
	}
	e.emitStateChanged()

	e.setReceivePhase(libraryID, peerID, TransferPhaseMetadata)
	if err := e.pullMetadataChanges(ctx, cli, libraryID, plan.RemoteLibraryID, peerRec, &st, forceBaselineRemote); err != nil {
		return e.recordSyncError(ctx, &st, wrapPeerHTTPError(err))
	}

	_, playbackPaused, err := e.pullFileChanges(ctx, cli, libraryID, plan.RemoteLibraryID, peerRec, syncGroupID, &st)
	if err != nil {
		return e.recordSyncError(ctx, &st, wrapPeerHTTPError(err))
	}

	if e.opts.SyncUserdata != nil && !playbackPaused {
		_ = e.opts.SyncUserdata(ctx, peerID)
	}

	st.LastSyncAt = e.now().UTC()
	conflicts, _ := e.store.CountSyncDeferredConflicts(ctx, libraryID)
	st.ConflictCount = conflicts
	switch {
	case playbackPaused:
		st.State = storage.SyncStatePaused
	case conflicts > 0:
		st.PendingFiles = 0
		st.PendingBytes = 0
		st.State = storage.SyncStateConflict
	default:
		st.PendingFiles = 0
		st.PendingBytes = 0
		st.State = storage.SyncStateIdle
	}
	if err := e.store.UpsertSyncPeerLibraryState(ctx, st); err != nil {
		return err
	}
	// Wake remote peer so it pulls any files we hold uniquely or superseded.
	_ = cli.PostSyncNotify(ctx, SyncNotifyRequest{LibraryID: plan.RemoteLibraryID, Kind: "initial"})
	e.emitStateChanged()
	return nil
}

// HandleInitialApply validates and executes the receiver half of an initial
// sync plan posted to POST /peer/v1/sync/libraries/{libraryID}/initial-sync/apply.
// Returns: (response, httpStatus, error).
func (e *Engine) HandleInitialApply(ctx context.Context, caller storage.PairedPeer, libraryID identity.LibraryID, req InitialSyncApplyRequest) (InitialSyncApplyResponse, int, error) {
	if req.PlanID == "" || req.PlanHash == "" {
		return InitialSyncApplyResponse{Error: "invalid planId or planHash"}, http.StatusBadRequest, ErrPlanNotFound
	}
	if err := e.checkLocalGuardNotPaused(ctx, libraryID); err != nil {
		return InitialSyncApplyResponse{}, http.StatusLocked, err
	}
	if req.InitialMode != storage.InitialSyncModeMerge && req.InitialMode != storage.InitialSyncModeBaseline {
		return InitialSyncApplyResponse{Error: "invalid initialMode"}, http.StatusBadRequest, ErrInvalidMode
	}

	st, _, err := e.store.GetSyncPeerLibraryState(ctx, caller.NodeID, libraryID)
	if err != nil {
		return InitialSyncApplyResponse{}, http.StatusInternalServerError, err
	}
	if st.InitialDedupDone {
		if st.InitialPlanID == req.PlanID {
			return InitialSyncApplyResponse{Applied: true}, http.StatusOK, nil
		}
		return InitialSyncApplyResponse{Error: "plan_stale"}, http.StatusConflict, ErrPlanStale
	}

	// Verify live manifest matches expected hash (preventing pruning files added after preview).
	items, err := e.buildLocalManifest(ctx, libraryID)
	if err != nil {
		return InitialSyncApplyResponse{}, http.StatusInternalServerError, err
	}
	curHash := ComputeManifestHash(items)
	wantHash := req.ExpectedManifestHash
	if wantHash == "" {
		wantHash = req.PlanHash
	}
	if curHash != wantHash {
		return InitialSyncApplyResponse{Error: "plan_stale"}, http.StatusConflict, ErrPlanStale
	}

	lib, err := e.store.GetLibrary(ctx, libraryID)
	if err != nil {
		return InitialSyncApplyResponse{}, http.StatusNotFound, err
	}

	// Apply baseline policy if caller is baseline winner.
	if req.Policy != nil && req.InitialMode == storage.InitialSyncModeBaseline && identity.NodeID(req.BaselineNodeID) == caller.NodeID {
		if err := e.applyRemotePolicyPayload(ctx, libraryID, *req.Policy, true, caller.NodeID); err != nil {
			return InitialSyncApplyResponse{}, http.StatusInternalServerError, err
		}
	}

	var resp InitialSyncApplyResponse
	for _, lk := range req.Links {
		if err := e.applyInitialLink(ctx, libraryID, lk, lib.SyncGroupID); err != nil {
			return resp, http.StatusInternalServerError, err
		}
		resp.Linked++
	}
	for _, sk := range req.Skips {
		if err := e.store.UpsertSyncDeferredOp(ctx, storage.SyncDeferredOp{
			LibraryID:  libraryID,
			SyncFileID: sk.SyncFileID,
			PeerNodeID: caller.NodeID,
			OpKind:     "download",
			Reason:     firstNonEmpty(sk.Reason, DeferredReasonEncodeDiffKeepLocal),
		}); err != nil {
			return resp, http.StatusInternalServerError, err
		}
		resp.Skipped++
	}
	if err := e.applyInitialPrunes(ctx, libraryID, caller.NodeID, req.Prunes); err != nil {
		return resp, http.StatusInternalServerError, err
	}
	resp.Pruned = len(req.Prunes)

	if err := e.applyInitialRenames(ctx, libraryID, caller.NodeID, req.Renames); err != nil {
		return resp, http.StatusInternalServerError, err
	}
	resp.Renamed = len(req.Renames)

	st.InitialDedupDone = true
	st.InitialMode = req.InitialMode
	st.InitialBaselineNodeID = identity.NodeID(req.BaselineNodeID)
	st.EncodeDiffPolicy = EncodeDiffPolicyFromWire(req.EncodeDiffPolicy, req.EncodeWinnerNodeID, e.localNode)
	st.InitialPlanID = req.PlanID
	st.InitialPlanHash = req.PlanHash
	st.InitialPlanJSON = ""
	if req.RemoteLibraryID != "" {
		st.RemoteLibraryID = req.RemoteLibraryID
	}
	conflicts, _ := e.store.CountSyncDeferredConflicts(ctx, libraryID)
	st.ConflictCount = conflicts
	if conflicts > 0 {
		st.State = storage.SyncStateConflict
	} else {
		st.State = storage.SyncStateIdle
	}
	if err := e.store.UpsertSyncPeerLibraryState(ctx, st); err != nil {
		return resp, http.StatusInternalServerError, err
	}
	resp.Applied = true
	e.emitStateChanged()
	return resp, http.StatusOK, nil
}

func (e *Engine) applyInitialLink(ctx context.Context, libraryID identity.LibraryID, lk InitialSyncLink, syncGroupID string) error {
	targetSyncID := lk.NewSyncFileID
	if lk.KeepSyncFileID || targetSyncID == "" {
		targetSyncID = lk.OldSyncFileID
	}
	mf, found, err := e.store.GetSyncMediaFileBySyncID(ctx, libraryID, lk.OldSyncFileID)
	if err != nil {
		return err
	}
	if !found {
		// Idempotent: check if already relinked to targetSyncID.
		if _, already, _ := e.store.GetSyncMediaFileBySyncID(ctx, libraryID, targetSyncID); already {
			return nil
		}
		return nil
	}
	oldMedia := mf.MediaID
	oldEdition := mf.EditionID
	newMedia := firstMediaID(lk.NewMediaID, oldMedia)
	newEdition := firstEditionID(lk.NewEditionID, oldEdition)

	if newMedia == oldMedia && newEdition == oldEdition && targetSyncID == mf.SyncFileID {
		return nil
	}

	// Ensure target Work exists (merging fields from oldMedia when NamespaceLocal IDs merge).
	if _, err := e.store.GetWork(ctx, newMedia); err != nil {
		oldWk, _ := e.store.GetWork(ctx, oldMedia)
		oldRel, _ := e.store.GetWorkRelations(ctx, oldMedia)
		upd := storage.WorkMetadataUpdate{
			MediaID:         newMedia,
			Namespace:       firstNonEmpty(lk.Namespace, oldWk.Namespace, identity.NamespaceLocal),
			Code:            firstNonEmpty(lk.Code, oldWk.Code),
			RawCodes:        oldWk.RawCodes,
			Title:           oldWk.Title,
			TranslatedTitle: oldWk.TranslatedTitle,
			StudioName:      oldRel.StudioName,
			SeriesName:      oldRel.SeriesName,
			ReleaseDate:     oldWk.ReleaseDate,
			Synopsis:        oldWk.Synopsis,
			CoverAsset:      oldWk.CoverAsset,
			ReviewState:     oldWk.ReviewState,
			Source:          storage.SourceUser,
		}
		for _, p := range oldRel.Performers {
			upd.Performers = append(upd.Performers, p.Name)
		}
		for _, tg := range oldRel.Tags {
			upd.Tags = append(upd.Tags, tg.Name)
		}
		if _, uerr := e.store.UpsertWork(ctx, upd); uerr != nil {
			return uerr
		}
	}

	// Ensure target Edition exists under newMedia.
	var oldEd identity.Edition
	if eds, eerr := e.store.ListEditions(ctx, oldMedia); eerr == nil {
		for _, ed := range eds {
			if ed.EditionID == oldEdition {
				oldEd = ed
				break
			}
		}
	}
	if _, err := e.store.AddEdition(ctx, identity.Edition{
		EditionID:  newEdition,
		MediaID:    newMedia,
		Label:      firstNonEmpty(oldEd.Label, "Standard"),
		CutKind:    firstNonEmpty(oldEd.CutKind, identity.CutStandard),
		DurationMs: maxInt64(oldEd.DurationMs, mf.DurationMs),
		PartCount:  oldEd.PartCount,
	}); err != nil {
		return err
	}

	if err := e.store.RelinkMediaFileIdentity(ctx, mf.FileID, targetSyncID, newMedia, newEdition); err != nil {
		return err
	}
	if lwwWins(lk.ContentRev, lk.ContentNode, mf.ContentRev, mf.ContentNode) {
		_, _ = e.store.UpdateMediaFileSyncMeta(ctx, mf.FileID, targetSyncID, mf.FastHash, mf.PathRev, mf.PathNode, lk.ContentRev, lk.ContentNode, true)
	}
	if oldMedia != newMedia || oldEdition != newEdition {
		if err := e.store.RemapUserdataIDs(ctx, oldMedia, newMedia, oldEdition, newEdition); err != nil {
			return err
		}
		if wk, werr := e.store.GetWork(ctx, newMedia); werr == nil {
			_, _ = e.store.UpsertLocalCatalogEntryWithGroup(ctx, wk.MediaID, libraryID, syncGroupID, wk.Namespace, wk.Code, storage.AvailabilityAvailable, wk.MetadataRevision)
		}
		if oldMedia != newMedia {
			rem, _ := e.store.ListMediaFiles(ctx, oldMedia)
			hasInLib := false
			for _, rf := range rem {
				if rf.LibraryID == libraryID {
					hasInLib = true
					break
				}
			}
			if !hasInLib {
				_, _ = e.store.MarkLocalCatalogDeleted(ctx, oldMedia, libraryID)
			}
		}
		if oldEdition != newEdition {
			rem, _ := e.store.ListMediaFiles(ctx, oldMedia)
			edUsed := false
			for _, rf := range rem {
				if rf.EditionID == oldEdition {
					edUsed = true
					break
				}
			}
			if !edUsed {
				_ = e.store.SoftDeleteEdition(ctx, oldEdition)
			}
		}
	}
	return nil
}

func (e *Engine) applyInitialPrunes(ctx context.Context, libraryID identity.LibraryID, sourceNode identity.NodeID, prunes []InitialSyncPrune) error {
	for _, p := range prunes {
		mf, found, err := e.store.GetSyncMediaFileBySyncID(ctx, libraryID, p.SyncFileID)
		if err != nil {
			return err
		}
		if !found {
			continue
		}
		if p.ExpectedSHA256 != "" {
			curSHA := strings.ToLower(strings.TrimSpace(mf.ContentHash))
			if curSHA == "" {
				if abs, perr := safefs.PathWithinRoot(mf.RootPath, filepath.Join(mf.RootPath, filepath.FromSlash(mf.RelPath))); perr == nil {
					if h, herr := safefs.HashFile(ctx, abs); herr == nil {
						curSHA = strings.ToLower(h)
					}
				}
			}
			if curSHA != "" && !strings.EqualFold(curSHA, p.ExpectedSHA256) {
				return ErrPlanStale
			}
		}
		reason := firstNonEmpty(p.Reason, RecoveryReasonBaselinePrune)
		if _, err := e.MoveFileToRecovery(ctx, libraryID, mf, reason, firstNode(p.DeletedNode, sourceNode)); err != nil {
			return err
		}
		if p.WriteTombstone {
			delRev := p.DeletedRev
			if delRev <= 0 {
				delRev = maxInt64(mf.ContentRev, mf.PathRev) + 1
			}
			_, _ = e.store.UpsertSyncFileTombstone(ctx, storage.SyncFileTombstone{
				LibraryID:       libraryID,
				SyncFileID:      p.SyncFileID,
				MediaID:         mf.MediaID,
				EditionID:       mf.EditionID,
				LastRelPath:     normalizeWireRelPath(mf.RelPath),
				LastContentHash: mf.ContentHash,
				DeletedRev:      delRev,
				DeletedNode:     firstNode(p.DeletedNode, sourceNode),
				DeletedAt:       e.now(),
			}, true)
		}
	}
	return nil
}

func (e *Engine) applyInitialRenames(ctx context.Context, libraryID identity.LibraryID, peerNode identity.NodeID, renames []InitialSyncRename) error {
	if len(renames) == 0 {
		return nil
	}
	var moves []PlannedMove
	for _, rn := range renames {
		mf, found, err := e.store.GetSyncMediaFileBySyncID(ctx, libraryID, rn.SyncFileID)
		if err != nil {
			return err
		}
		if !found {
			continue
		}
		moves = append(moves, PlannedMove{
			File:     mf,
			DstRel:   rn.TargetRelPath,
			PathRev:  rn.PathRev,
			PathNode: rn.PathNode,
			PeerNode: peerNode,
		})
	}
	_, _, err := e.executeMoveBatch(ctx, libraryID, moves)
	return err
}

func fetchAllRemoteFingerprints(ctx context.Context, cli *peer.SyncClient, remoteLibID identity.LibraryID) ([]ManifestItem, error) {
	var all []ManifestItem
	var after string
	for {
		var resp FingerprintIndexResponse
		if err := cli.FetchSyncFingerprintIndex(ctx, remoteLibID, FingerprintIndexRequest{
			AfterSyncFileID: after,
			Limit:           DefaultFingerprintPageLimit,
		}, &resp); err != nil {
			return nil, err
		}
		for _, fe := range resp.Entries {
			all = append(all, manifestItemFromFingerprint(fe))
		}
		if !resp.HasMore || resp.NextAfterSyncFile == "" || resp.NextAfterSyncFile == after {
			break
		}
		after = resp.NextAfterSyncFile
	}
	sort.Slice(all, func(i, j int) bool { return all[i].SyncFileID < all[j].SyncFileID })
	return all, nil
}

func computeCombinedPlanHash(nodeA identity.NodeID, hashA string, nodeB identity.NodeID, hashB string, initialMode, baselineNodeID, wirePolicy, winnerNodeID string) string {
	a, b := fmt.Sprintf("%s:%s", nodeA, hashA), fmt.Sprintf("%s:%s", nodeB, hashB)
	if a > b {
		a, b = b, a
	}
	h := sha256.New()
	fmt.Fprintf(h, "%s|%s|%s|%s|%s|%s", a, b, initialMode, baselineNodeID, wirePolicy, winnerNodeID)
	return hex.EncodeToString(h.Sum(nil))
}

func firstMediaID(a, b identity.MediaID) identity.MediaID {
	if a != "" {
		return a
	}
	return b
}

func firstEditionID(a, b identity.EditionID) identity.EditionID {
	if a != "" {
		return a
	}
	return b
}
