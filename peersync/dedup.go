package peersync

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"path"
	"sort"
	"strings"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// ManifestItem represents one live file on either side of a sync pair during
// 4-tier deterministic matching (#20/#22/#23) and manifest hashing.
type ManifestItem struct {
	FileID                identity.FileID
	RootPath              string
	SyncFileID            string
	MediaID               identity.MediaID
	EditionID             identity.EditionID
	Namespace             string
	Code                  string
	SizeBytes             int64
	FastHash              string
	ContentHash           string
	RelPath               string
	PathRev               int64
	PathNode              identity.NodeID
	ContentRev            int64
	ContentNode           identity.NodeID
	DurationMs            int64
	VideoCodec            string
	CutKind               string
	PartNumber            int
	PartCount             int
	FileRole              string
	DerivedFromSHA256     string
	DerivedFromSyncFileID string
}

func (m ManifestItem) toFingerprintEntry() FingerprintEntry {
	return FingerprintEntry{
		SyncFileID:            m.SyncFileID,
		MediaID:               m.MediaID,
		EditionID:             m.EditionID,
		Namespace:             m.Namespace,
		Code:                  m.Code,
		SizeBytes:             m.SizeBytes,
		FastHash:              m.FastHash,
		HasContentHash:        m.ContentHash != "",
		RelPath:               m.RelPath,
		PathRev:               m.PathRev,
		PathNode:              m.PathNode,
		ContentRev:            m.ContentRev,
		ContentNode:           m.ContentNode,
		DurationMs:            m.DurationMs,
		VideoCodec:            m.VideoCodec,
		CutKind:               m.CutKind,
		PartNumber:            m.PartNumber,
		PartCount:             m.PartCount,
		FileRole:              m.FileRole,
		DerivedFromSHA256:     m.DerivedFromSHA256,
		DerivedFromSyncFileID: m.DerivedFromSyncFileID,
	}
}

func manifestItemFromFingerprint(fe FingerprintEntry) ManifestItem {
	partCount := fe.PartCount
	if partCount <= 0 {
		partCount = 1
	}
	return ManifestItem{
		SyncFileID:            fe.SyncFileID,
		MediaID:               fe.MediaID,
		EditionID:             fe.EditionID,
		Namespace:             fe.Namespace,
		Code:                  fe.Code,
		SizeBytes:             fe.SizeBytes,
		FastHash:              fe.FastHash,
		RelPath:               normalizeWireRelPath(fe.RelPath),
		PathRev:               fe.PathRev,
		PathNode:              fe.PathNode,
		ContentRev:            fe.ContentRev,
		ContentNode:           fe.ContentNode,
		DurationMs:            fe.DurationMs,
		VideoCodec:            fe.VideoCodec,
		CutKind:               fe.CutKind,
		PartNumber:            fe.PartNumber,
		PartCount:             partCount,
		FileRole:              fe.FileRole,
		DerivedFromSHA256:     strings.ToLower(strings.TrimSpace(fe.DerivedFromSHA256)),
		DerivedFromSyncFileID: strings.TrimSpace(fe.DerivedFromSyncFileID),
	}
}

func (m ManifestItem) toFileIdentity() identity.FileIdentity {
	return identity.FileIdentity{
		MediaID:    m.MediaID,
		Namespace:  m.Namespace,
		Code:       m.Code,
		FileName:   path.Base(m.RelPath),
		CutKind:    m.CutKind,
		PartNumber: m.PartNumber,
		PartCount:  m.PartCount,
		DurationMs: m.DurationMs,
	}
}

// HashResolver lazily fetches or computes full SHA-256 digests for a batch of
// syncFileIDs (at most MaxHashBatchSize per call).
type HashResolver func(ctx context.Context, syncFileIDs []string) (map[string]string, error)

// Tier1Match records an exact byte-identical SHA-256 1-to-1 pair (#20).
type Tier1Match struct {
	Local            ManifestItem
	Remote           ManifestItem
	TargetSyncFileID string
	TargetMediaID    identity.MediaID
	TargetEditionID  identity.EditionID
}

// Tier2Match records a known AV1 derivation lineage supersession (#23).
// Winner is the newer derivative; Loser is the superseded original on the
// opposite side (only emitted when Loser's original is NOT still live on
// Winner's side, preserving OptModeKeepBoth).
type Tier2Match struct {
	WinnerSide      string // "local" or "remote"
	Winner          ManifestItem
	Loser           ManifestItem
	MatchedBy       string // "sha256" or "sync_file_id"
	TargetMediaID   identity.MediaID
	TargetEditionID identity.EditionID
}

// Tier3Match records an independent pre-existing alternate encode pair matched
// via identity.SameReencode (#23). Both files unify under the same Work and
// Edition while keeping distinct sync_file_id values.
type Tier3Match struct {
	Local           ManifestItem
	Remote          ManifestItem
	TargetMediaID   identity.MediaID
	TargetEditionID identity.EditionID
	DurationDiffMs  int64
	SizeDiffBytes   int64
}

// MatchResult is the deterministic output of the 4-tier matcher.
type MatchResult struct {
	Tier1      []Tier1Match
	Tier2      []Tier2Match
	Tier3      []Tier3Match
	LocalOnly  []ManifestItem // Tier 4
	RemoteOnly []ManifestItem // Tier 4
}

// MatchManifests executes the 4-tier deterministic, symmetric 1-to-1 matcher
// across local and remote live manifests (#24 §3):
//  1. Tier 1: Exact SHA-256 (prefiltered by size + probe.FastHash, #20).
//  2. Tier 2: Known AV1 derivation lineage (derived_from_sha256 primary,
//     derived_from_sync_file_id secondary, skipped when original is still live
//     on the derivative's side).
//  3. Tier 3: Independent alternate encodes via identity.SameReencode, greedy
//     1-to-1 sorted by (abs(durA-durB), abs(sizeA-sizeB), minID, maxID).
//  4. Tier 4: Remaining unmatched unique files.
//
// Inputs: local and remote manifest slices (not mutated), plus optional lazy
// SHA-256 resolvers invoked only for candidate buckets in batches <= 50.
// Returns: MatchResult guaranteed identical (up to side swap) on both peers.
func MatchManifests(ctx context.Context, localIn, remoteIn []ManifestItem, localHashes, remoteHashes HashResolver) (MatchResult, error) {
	local := make([]ManifestItem, len(localIn))
	copy(local, localIn)
	remote := make([]ManifestItem, len(remoteIn))
	copy(remote, remoteIn)
	for i := range local {
		local[i].ContentHash = strings.ToLower(strings.TrimSpace(local[i].ContentHash))
		local[i].DerivedFromSHA256 = strings.ToLower(strings.TrimSpace(local[i].DerivedFromSHA256))
	}
	for i := range remote {
		remote[i].ContentHash = strings.ToLower(strings.TrimSpace(remote[i].ContentHash))
		remote[i].DerivedFromSHA256 = strings.ToLower(strings.TrimSpace(remote[i].DerivedFromSHA256))
	}

	// Phase 1a: Collect (sizeBytes, fastHash) buckets with >= 1 item on each side.
	type fastKey struct {
		size int64
		fast string
	}
	localBuckets := map[fastKey][]int{}
	remoteBuckets := map[fastKey][]int{}
	for i, l := range local {
		if l.FastHash != "" {
			k := fastKey{size: l.SizeBytes, fast: l.FastHash}
			localBuckets[k] = append(localBuckets[k], i)
		}
	}
	for j, r := range remote {
		if r.FastHash != "" {
			k := fastKey{size: r.SizeBytes, fast: r.FastHash}
			remoteBuckets[k] = append(remoteBuckets[k], j)
		}
	}

	needLocal := map[string]bool{}
	needRemote := map[string]bool{}
	for k, lIdxs := range localBuckets {
		rIdxs := remoteBuckets[k]
		if len(rIdxs) == 0 {
			continue
		}
		for _, i := range lIdxs {
			if local[i].ContentHash == "" {
				needLocal[local[i].SyncFileID] = true
			}
		}
		for _, j := range rIdxs {
			if remote[j].ContentHash == "" {
				needRemote[remote[j].SyncFileID] = true
			}
		}
	}
	if err := fillMissingHashes(ctx, local, needLocal, localHashes); err != nil {
		return MatchResult{}, err
	}
	if err := fillMissingHashes(ctx, remote, needRemote, remoteHashes); err != nil {
		return MatchResult{}, err
	}

	usedLocal := make([]bool, len(local))
	usedRemote := make([]bool, len(remote))
	var res MatchResult

	// Tier 1: Exact (sizeBytes, full SHA-256) greedy 1-to-1.
	type t1Cand struct {
		li, rj   int
		sameSync bool
		sameRel  bool
		minID    string
		maxID    string
	}
	type shaKey struct {
		size int64
		sha  string
	}
	localBySHA := map[shaKey][]int{}
	for i, l := range local {
		if l.ContentHash != "" {
			k := shaKey{size: l.SizeBytes, sha: l.ContentHash}
			localBySHA[k] = append(localBySHA[k], i)
		}
	}
	var t1Cands []t1Cand
	for j, r := range remote {
		if r.ContentHash == "" {
			continue
		}
		for _, i := range localBySHA[shaKey{size: r.SizeBytes, sha: r.ContentHash}] {
			lo, hi := orderedPair(local[i].SyncFileID, r.SyncFileID)
			t1Cands = append(t1Cands, t1Cand{
				li:       i,
				rj:       j,
				sameSync: local[i].SyncFileID == r.SyncFileID,
				sameRel:  local[i].RelPath == r.RelPath,
				minID:    lo,
				maxID:    hi,
			})
		}
	}
	sort.Slice(t1Cands, func(a, b int) bool {
		if t1Cands[a].sameSync != t1Cands[b].sameSync {
			return t1Cands[a].sameSync
		}
		if t1Cands[a].sameRel != t1Cands[b].sameRel {
			return t1Cands[a].sameRel
		}
		if t1Cands[a].minID != t1Cands[b].minID {
			return t1Cands[a].minID < t1Cands[b].minID
		}
		return t1Cands[a].maxID < t1Cands[b].maxID
	})
	for _, c := range t1Cands {
		if usedLocal[c.li] || usedRemote[c.rj] {
			continue
		}
		usedLocal[c.li] = true
		usedRemote[c.rj] = true
		l, r := local[c.li], remote[c.rj]
		tSync, _ := orderedPair(l.SyncFileID, r.SyncFileID)
		tMid, tEd := minMediaEdition(l, r)
		res.Tier1 = append(res.Tier1, Tier1Match{
			Local:            l,
			Remote:           r,
			TargetSyncFileID: tSync,
			TargetMediaID:    tMid,
			TargetEditionID:  tEd,
		})
	}

	// Lazily resolve SHA-256 for unmatched items when the opposite side has
	// derived_from_sha256 targeting a potentially matching work/re-encode.
	needLocal = map[string]bool{}
	needRemote = map[string]bool{}
	for i, l := range local {
		if usedLocal[i] || l.DerivedFromSHA256 == "" {
			continue
		}
		for j, r := range remote {
			if usedRemote[j] || r.ContentHash != "" {
				continue
			}
			if lineageCandidate(l, r) {
				needRemote[r.SyncFileID] = true
			}
		}
		// Also resolve hashes of same-work items on local side so keep_both guard
		// detects an unhashed surviving original.
		for k, lk := range local {
			if k != i && lk.ContentHash == "" && lineageCandidate(l, lk) {
				needLocal[lk.SyncFileID] = true
			}
		}
	}
	for j, r := range remote {
		if usedRemote[j] || r.DerivedFromSHA256 == "" {
			continue
		}
		for i, l := range local {
			if usedLocal[i] || l.ContentHash != "" {
				continue
			}
			if lineageCandidate(r, l) {
				needLocal[l.SyncFileID] = true
			}
		}
		for k, rk := range remote {
			if k != j && rk.ContentHash == "" && lineageCandidate(r, rk) {
				needRemote[rk.SyncFileID] = true
			}
		}
	}
	if err := fillMissingHashes(ctx, local, needLocal, localHashes); err != nil {
		return MatchResult{}, err
	}
	if err := fillMissingHashes(ctx, remote, needRemote, remoteHashes); err != nil {
		return MatchResult{}, err
	}

	// Track live counts (SHA-256 and SyncFileID) across ALL live files on each
	// side (excluding the derivative itself) so OptModeKeepBoth originals are
	// never superseded or pruned.
	localSHACount := map[string]int{}
	localSyncCount := map[string]int{}
	for _, l := range local {
		if l.ContentHash != "" {
			localSHACount[l.ContentHash]++
		}
		localSyncCount[l.SyncFileID]++
	}
	remoteSHACount := map[string]int{}
	remoteSyncCount := map[string]int{}
	for _, r := range remote {
		if r.ContentHash != "" {
			remoteSHACount[r.ContentHash]++
		}
		remoteSyncCount[r.SyncFileID]++
	}

	hasOtherLiveOriginal := func(winner ManifestItem, origSHA, origSyncID string, shaCounts, syncCounts map[string]int) bool {
		if origSHA != "" {
			cnt := shaCounts[origSHA]
			if winner.ContentHash == origSHA {
				cnt--
			}
			if cnt > 0 {
				return true
			}
		}
		if origSyncID != "" {
			cnt := syncCounts[origSyncID]
			if winner.SyncFileID == origSyncID {
				cnt--
			}
			if cnt > 0 {
				return true
			}
		}
		return false
	}

	// Tier 2: Known AV1 derivation lineage.
	type t2Cand struct {
		winnerSide string
		li, rj     int
		priority   int // 0 = sha256, 1 = sync_file_id
		matchedBy  string
		minID      string
		maxID      string
		winnerID   string
	}
	var t2Cands []t2Cand
	for i, l := range local {
		if usedLocal[i] {
			continue
		}
		for j, r := range remote {
			if usedRemote[j] {
				continue
			}
			lo, hi := orderedPair(l.SyncFileID, r.SyncFileID)
			// Check local l superseding remote r.
			if l.DerivedFromSHA256 != "" && r.ContentHash != "" && l.DerivedFromSHA256 == r.ContentHash {
				if !hasOtherLiveOriginal(l, r.ContentHash, r.SyncFileID, localSHACount, localSyncCount) {
					t2Cands = append(t2Cands, t2Cand{"local", i, j, 0, "sha256", lo, hi, l.SyncFileID})
				}
			} else if l.DerivedFromSyncFileID != "" && l.DerivedFromSyncFileID == r.SyncFileID &&
				(r.ContentHash == "" || l.ContentHash == "" || l.ContentHash != r.ContentHash) {
				if !hasOtherLiveOriginal(l, r.ContentHash, r.SyncFileID, localSHACount, localSyncCount) {
					t2Cands = append(t2Cands, t2Cand{"local", i, j, 1, "sync_file_id", lo, hi, l.SyncFileID})
				}
			}
			// Check remote r superseding local l.
			if r.DerivedFromSHA256 != "" && l.ContentHash != "" && r.DerivedFromSHA256 == l.ContentHash {
				if !hasOtherLiveOriginal(r, l.ContentHash, l.SyncFileID, remoteSHACount, remoteSyncCount) {
					t2Cands = append(t2Cands, t2Cand{"remote", i, j, 0, "sha256", lo, hi, r.SyncFileID})
				}
			} else if r.DerivedFromSyncFileID != "" && r.DerivedFromSyncFileID == l.SyncFileID &&
				(l.ContentHash == "" || r.ContentHash == "" || l.ContentHash != r.ContentHash) {
				if !hasOtherLiveOriginal(r, l.ContentHash, l.SyncFileID, remoteSHACount, remoteSyncCount) {
					t2Cands = append(t2Cands, t2Cand{"remote", i, j, 1, "sync_file_id", lo, hi, r.SyncFileID})
				}
			}
		}
	}
	sort.Slice(t2Cands, func(a, b int) bool {
		if t2Cands[a].priority != t2Cands[b].priority {
			return t2Cands[a].priority < t2Cands[b].priority
		}
		if t2Cands[a].minID != t2Cands[b].minID {
			return t2Cands[a].minID < t2Cands[b].minID
		}
		if t2Cands[a].maxID != t2Cands[b].maxID {
			return t2Cands[a].maxID < t2Cands[b].maxID
		}
		return t2Cands[a].winnerID < t2Cands[b].winnerID
	})
	for _, c := range t2Cands {
		if usedLocal[c.li] || usedRemote[c.rj] {
			continue
		}
		usedLocal[c.li] = true
		usedRemote[c.rj] = true
		l, r := local[c.li], remote[c.rj]
		tMid, tEd := minMediaEdition(l, r)
		winner, loser := l, r
		if c.winnerSide == "remote" {
			winner, loser = r, l
		}
		res.Tier2 = append(res.Tier2, Tier2Match{
			WinnerSide:      c.winnerSide,
			Winner:          winner,
			Loser:           loser,
			MatchedBy:       c.matchedBy,
			TargetMediaID:   tMid,
			TargetEditionID: tEd,
		})
	}

	// Tier 3: Independent pre-existing alternate encodes via identity.SameReencode.
	type t3Cand struct {
		li, rj  int
		durDiff int64
		szDiff  int64
		minID   string
		maxID   string
	}
	var t3Cands []t3Cand
	for i, l := range local {
		if usedLocal[i] {
			continue
		}
		lID := l.toFileIdentity()
		for j, r := range remote {
			if usedRemote[j] {
				continue
			}
			if identity.SameReencode(lID, r.toFileIdentity()) {
				lo, hi := orderedPair(l.SyncFileID, r.SyncFileID)
				t3Cands = append(t3Cands, t3Cand{
					li:      i,
					rj:      j,
					durDiff: absInt64(l.DurationMs - r.DurationMs),
					szDiff:  absInt64(l.SizeBytes - r.SizeBytes),
					minID:   lo,
					maxID:   hi,
				})
			}
		}
	}
	sort.Slice(t3Cands, func(a, b int) bool {
		if t3Cands[a].durDiff != t3Cands[b].durDiff {
			return t3Cands[a].durDiff < t3Cands[b].durDiff
		}
		if t3Cands[a].szDiff != t3Cands[b].szDiff {
			return t3Cands[a].szDiff < t3Cands[b].szDiff
		}
		if t3Cands[a].minID != t3Cands[b].minID {
			return t3Cands[a].minID < t3Cands[b].minID
		}
		return t3Cands[a].maxID < t3Cands[b].maxID
	})
	for _, c := range t3Cands {
		if usedLocal[c.li] || usedRemote[c.rj] {
			continue
		}
		usedLocal[c.li] = true
		usedRemote[c.rj] = true
		l, r := local[c.li], remote[c.rj]
		tMid, tEd := minMediaEdition(l, r)
		res.Tier3 = append(res.Tier3, Tier3Match{
			Local:           l,
			Remote:          r,
			TargetMediaID:   tMid,
			TargetEditionID: tEd,
			DurationDiffMs:  c.durDiff,
			SizeDiffBytes:   c.szDiff,
		})
	}

	// Tier 4: Unique unmatched files.
	for i, l := range local {
		if !usedLocal[i] {
			res.LocalOnly = append(res.LocalOnly, l)
		}
	}
	for j, r := range remote {
		if !usedRemote[j] {
			res.RemoteOnly = append(res.RemoteOnly, r)
		}
	}
	sort.Slice(res.LocalOnly, func(i, j int) bool { return res.LocalOnly[i].SyncFileID < res.LocalOnly[j].SyncFileID })
	sort.Slice(res.RemoteOnly, func(i, j int) bool { return res.RemoteOnly[i].SyncFileID < res.RemoteOnly[j].SyncFileID })
	return res, nil
}

func lineageCandidate(deriv, orig ManifestItem) bool {
	if deriv.DerivedFromSyncFileID != "" && deriv.DerivedFromSyncFileID == orig.SyncFileID {
		return true
	}
	if deriv.Namespace != identity.NamespaceLocal && orig.Namespace != identity.NamespaceLocal {
		return deriv.MediaID != "" && deriv.MediaID == orig.MediaID
	}
	if deriv.Namespace == identity.NamespaceLocal && orig.Namespace == identity.NamespaceLocal {
		if deriv.MediaID != "" && deriv.MediaID == orig.MediaID {
			return true
		}
		s1 := identity.NormalizeLocalStem(path.Base(deriv.RelPath))
		return s1 != "" && s1 == identity.NormalizeLocalStem(path.Base(orig.RelPath))
	}
	return false
}

func fillMissingHashes(ctx context.Context, items []ManifestItem, needed map[string]bool, resolver HashResolver) error {
	if len(needed) == 0 || resolver == nil {
		return nil
	}
	ids := make([]string, 0, len(needed))
	for id := range needed {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	resolved := make(map[string]string, len(ids))
	for start := 0; start < len(ids); start += MaxHashBatchSize {
		end := start + MaxHashBatchSize
		if end > len(ids) {
			end = len(ids)
		}
		batch, err := resolver(ctx, ids[start:end])
		if err != nil {
			return err
		}
		for k, v := range batch {
			if clean := strings.ToLower(strings.TrimSpace(v)); clean != "" {
				resolved[k] = clean
			}
		}
	}
	for i := range items {
		if items[i].ContentHash == "" {
			if sha, ok := resolved[items[i].SyncFileID]; ok {
				items[i].ContentHash = sha
			}
		}
	}
	return nil
}

// minMediaEdition returns the commutative, associative lexicographic minimum of
// (media_id, edition_id) across a and b.
// Notes: When both items share a MediaID (all coded works and already-merged
// local works), this reduces to min(a.EditionID, b.EditionID). When two
// NamespaceLocal works have distinct random MediaIDs, keeping the winning
// MediaID paired with its own EditionID guarantees convergence across 2+ nodes
// without attempting to rebind an existing edition across works (which
// storage.AddEdition rejects).
func minMediaEdition(a, b ManifestItem) (identity.MediaID, identity.EditionID) {
	if a.Namespace == identity.NamespaceLocal && b.Namespace == identity.NamespaceLocal {
		if a.MediaID < b.MediaID {
			return a.MediaID, a.EditionID
		}
		if b.MediaID < a.MediaID {
			return b.MediaID, b.EditionID
		}
		if a.EditionID <= b.EditionID {
			return a.MediaID, a.EditionID
		}
		return b.MediaID, b.EditionID
	}
	if a.MediaID == b.MediaID {
		if a.EditionID <= b.EditionID {
			return a.MediaID, a.EditionID
		}
		return b.MediaID, b.EditionID
	}
	if a.MediaID < b.MediaID {
		return a.MediaID, a.EditionID
	}
	return b.MediaID, b.EditionID
}

// ComputeManifestHash returns a deterministic SHA-256 digest of a live
// manifest's structural state (syncFileId, mediaId, editionId, relPath, size,
// fastHash, revisions, and lineage).
// Notes: Deliberately excludes lazily cached ContentHash so resolving full
// SHA-256 digests during PlanInitialSync does not falsely invalidate the plan.
func ComputeManifestHash(items []ManifestItem) string {
	cp := make([]ManifestItem, len(items))
	copy(cp, items)
	sort.Slice(cp, func(i, j int) bool { return cp[i].SyncFileID < cp[j].SyncFileID })
	h := sha256.New()
	for _, it := range cp {
		fmt.Fprintf(h, "%s|%s|%s|%s|%d|%s|%d|%s|%d|%s|%s|%s\n",
			it.SyncFileID, it.MediaID, it.EditionID, normalizeWireRelPath(it.RelPath),
			it.SizeBytes, it.FastHash, it.PathRev, it.PathNode,
			it.ContentRev, it.ContentNode, it.DerivedFromSHA256, it.DerivedFromSyncFileID)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// IsAV1Codec reports whether codec denotes an AV1 video bitstream ("av1" or "av01").
func IsAV1Codec(codec string) bool {
	c := strings.ToLower(strings.TrimSpace(codec))
	return c == "av1" || c == "av01"
}

// ValidateEncodeDiffPolicy checks whether policy is one of the 5 supported
// Tier 3 alternate-encode policies.
func ValidateEncodeDiffPolicy(policy string) error {
	switch policy {
	case storage.EncodeDiffRetainLocal,
		storage.EncodeDiffPreferAV1,
		storage.EncodeDiffPreferLocal,
		storage.EncodeDiffPreferRemote,
		storage.EncodeDiffKeepBoth:
		return nil
	default:
		return fmt.Errorf("%w: %q", ErrInvalidPolicy, policy)
	}
}

// EncodeDiffPolicyToWire converts a node-local encodeDiffPolicy into the
// canonical wire pair (wirePolicy, encodeWinnerNodeId) so prefer_local and
// prefer_remote are unambiguous across peers.
func EncodeDiffPolicyToWire(localPolicy string, localNode, remoteNode identity.NodeID) (wirePolicy, winnerNodeID string) {
	switch localPolicy {
	case storage.EncodeDiffPreferLocal:
		return WireEncodeDiffPreferNode, string(localNode)
	case storage.EncodeDiffPreferRemote:
		return WireEncodeDiffPreferNode, string(remoteNode)
	case "":
		return storage.EncodeDiffRetainLocal, ""
	default:
		return localPolicy, ""
	}
}

// EncodeDiffPolicyFromWire translates a canonical wire pair back into the
// receiver node's local perspective ("prefer_local" or "prefer_remote" when
// winnerNodeID is populated).
func EncodeDiffPolicyFromWire(wirePolicy, winnerNodeID string, myNode identity.NodeID) string {
	if strings.TrimSpace(winnerNodeID) != "" {
		if identity.NodeID(strings.TrimSpace(winnerNodeID)) == myNode {
			return storage.EncodeDiffPreferLocal
		}
		return storage.EncodeDiffPreferRemote
	}
	if err := ValidateEncodeDiffPolicy(wirePolicy); err == nil {
		return wirePolicy
	}
	return storage.EncodeDiffRetainLocal
}

// EncodeDiffAction constants returned by ResolveEncodeDiffAction.
const (
	EncodeActionRetainLocal    = "keep_each_local"
	EncodeActionConvergeLocal  = "converge_local"
	EncodeActionConvergeRemote = "converge_remote"
	EncodeActionKeepBoth       = "keep_both"
)

// ResolveEncodeDiffAction decides how a Tier 3 alternate-encode pair is handled
// under initialMode ("merge"|"baseline"), baselineNodeID, and encodeDiffPolicy
// (local perspective).
// Returns: (action, pruneReason, needsReview).
func ResolveEncodeDiffAction(local, remote ManifestItem, localNode identity.NodeID, initialMode, baselineNodeID, encodeDiffPolicy string) (action, pruneReason string, needsReview bool) {
	if initialMode == storage.InitialSyncModeBaseline {
		if identity.NodeID(baselineNodeID) == localNode {
			return EncodeActionConvergeLocal, RecoveryReasonBaselinePrune, false
		}
		return EncodeActionConvergeRemote, RecoveryReasonBaselinePrune, false
	}
	switch encodeDiffPolicy {
	case storage.EncodeDiffPreferAV1:
		lAV1 := IsAV1Codec(local.VideoCodec)
		rAV1 := IsAV1Codec(remote.VideoCodec)
		if lAV1 && !rAV1 {
			return EncodeActionConvergeLocal, RecoveryReasonEncodeDiffPrune, false
		}
		if !lAV1 && rAV1 {
			return EncodeActionConvergeRemote, RecoveryReasonEncodeDiffPrune, false
		}
		return EncodeActionRetainLocal, "", true
	case storage.EncodeDiffPreferLocal:
		return EncodeActionConvergeLocal, RecoveryReasonEncodeDiffPrune, false
	case storage.EncodeDiffPreferRemote:
		return EncodeActionConvergeRemote, RecoveryReasonEncodeDiffPrune, false
	case storage.EncodeDiffKeepBoth:
		return EncodeActionKeepBoth, "", false
	default:
		return EncodeActionRetainLocal, "", false
	}
}

func orderedPair(a, b string) (string, string) {
	if a <= b {
		return a, b
	}
	return b, a
}

func absInt64(v int64) int64 {
	if v < 0 {
		return -v
	}
	return v
}

// lwwWins implements Media Core's strict (rev, nodeID) descending tie-break.
func lwwWins(inRev int64, inNode identity.NodeID, curRev int64, curNode identity.NodeID) bool {
	return inRev > curRev || (inRev == curRev && string(inNode) > string(curNode))
}
