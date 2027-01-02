// Package resolver ranks local and authorized remote playback sources by
// availability, quality, network latency, and user policy, and performs
// timeline-safe failover when a remote node disconnects mid-playback.
package resolver

import (
	"sort"
	"strings"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
)

// Routing policies matching PLAN.md §8.
const (
	PolicyBestOverall    = "best"
	PolicyFastestStart   = "fastest"
	PolicyHighestQuality = "quality"
)

// Playback delivery modes.
const (
	ModeDirectPlay    = "direct_play"
	ModeDirectStream  = "direct_stream"
	ModeLiveTranscode = "live_transcode"
)

// ClientCaps describes the playback client's native codec and container decode
// support used to decide between Direct Play, Direct Stream, and Live Transcode.
type ClientCaps struct {
	SupportsAV1  bool
	SupportsHEVC bool
	SupportsH264 bool
	SupportsVP9  bool
	SupportsMKV  bool
}

// DefaultClientCaps returns baseline desktop decoder capabilities used when
// explicit hardware/container probe data is unavailable.
// Notes: SupportsMKV defaults to false to preserve existing desktop playback
// expectations (remuxing MKV via Direct Stream when FFmpeg is available).
// Callers whose player natively demuxes Matroska/MKV (such as Media3 on Android
// or a probed desktop backend) should pass NativeMKVClientCaps or explicit
// ClientCaps to ResolveCandidatesWithCaps and ResolveFailoverWithCaps.
func DefaultClientCaps() ClientCaps {
	return ClientCaps{
		SupportsAV1:  true,
		SupportsHEVC: true,
		SupportsH264: true,
		SupportsVP9:  true,
		SupportsMKV:  false,
	}
}

// NativeMKVClientCaps returns DefaultClientCaps with SupportsMKV enabled for
// players verified to demux Matroska/MKV containers natively without remuxing.
func NativeMKVClientCaps() ClientCaps {
	c := DefaultClientCaps()
	c.SupportsMKV = true
	return c
}

// Candidate describes one playable local or remote media file option.
type Candidate struct {
	SourceID           string             `json:"sourceId"`
	MediaID            identity.MediaID   `json:"mediaId"`
	EditionID          identity.EditionID `json:"editionId"`
	EditionLabel       string             `json:"editionLabel"`
	CutKind            string             `json:"cutKind"`
	FileID             identity.FileID    `json:"fileId"`
	FileRole           string             `json:"fileRole,omitempty"`
	PartNumber         int                `json:"partNumber,omitempty"`
	NodeID             identity.NodeID    `json:"nodeId"`
	NodeName           string             `json:"nodeName"`
	IsLocal            bool               `json:"isLocal"`
	Online             bool               `json:"online"`
	AuthorizedPlay     bool               `json:"authorizedPlay"`
	SourceCanTranscode bool               `json:"sourceCanTranscode,omitempty"`
	Mode               string             `json:"mode"`
	MaxHeight          int                `json:"maxHeight,omitempty"`
	MaxBitrateKbps     int                `json:"maxBitrateKbps,omitempty"`
	VideoCodec         string             `json:"videoCodec"`
	AudioCodec         string             `json:"audioCodec"`
	Container          string             `json:"container"`
	Width              int                `json:"width"`
	Height             int                `json:"height"`
	DurationMs         int64              `json:"durationMs"`
	SizeBytes          int64              `json:"sizeBytes,omitempty"`
	RTTMs              int                `json:"rttMs"`
	Score              int                `json:"score"`
}

// FailoverDecision reports the chosen fallback candidate after an active
// source disconnects, and whether playback may auto-resume at the current
// timestamp without crossing onto an incompatible edition timeline.
type FailoverDecision struct {
	Candidate     *Candidate `json:"candidate,omitempty"`
	ResumeAllowed bool       `json:"resumeAllowed"`
	Reason        string     `json:"reason"`
}

// ResolveCandidates filters out offline or unauthorized candidates, assigns
// delivery modes (Direct Play -> Direct Stream -> Live Transcode), and sorts
// candidates from highest to lowest score according to policy using default caps.
func ResolveCandidates(raw []Candidate, policy string, canTranscode bool) []Candidate {
	return ResolveCandidatesWithCaps(raw, policy, canTranscode, DefaultClientCaps())
}

// ResolveCandidatesWithCaps ranks candidates using explicit client decoder
// capabilities and per-source transcode availability (for remote sources, live
// transcoding executes on the authorized source node).
func ResolveCandidatesWithCaps(raw []Candidate, policy string, canTranscode bool, caps ClientCaps) []Candidate {
	if policy == "" {
		policy = PolicyBestOverall
	}
	var out []Candidate
	for _, c := range raw {
		if !c.Online || (!c.IsLocal && !c.AuthorizedPlay) {
			continue
		}
		effectiveTranscode := c.SourceCanTranscode || c.IsLocal && canTranscode
		if c.Mode == "" {
			c.Mode = selectDeliveryModeWithCaps(c.Container, c.VideoCodec, effectiveTranscode, caps)
		}
		if (c.Mode == ModeLiveTranscode || c.Mode == ModeDirectStream) && !effectiveTranscode {
			continue
		}
		c.Score = scoreCandidate(c, policy)
		if c.SourceID == "" {
			sid := string(c.NodeID) + ":" + string(c.FileID) + ":" + c.Mode
			if c.MaxHeight > 0 {
				sid += ":" + itoa(c.MaxHeight) + "p"
			}
			c.SourceID = sid
		}
		out = append(out, c)
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Score != out[j].Score {
			return out[i].Score > out[j].Score
		}
		if out[i].IsLocal != out[j].IsLocal {
			return out[i].IsLocal
		}
		if out[i].RTTMs != out[j].RTTMs {
			return out[i].RTTMs < out[j].RTTMs
		}
		if out[i].Height != out[j].Height {
			return out[i].Height > out[j].Height
		}
		return fileRolePoints(out[i].FileRole) > fileRolePoints(out[j].FileRole)
	})
	return out
}

// ResolveFailover picks the best surviving candidate after failedNodeID drops
// using DefaultClientCaps, permitting automatic timestamp resume ONLY if the
// fallback belongs to the same EditionID or passes identity.SameTimeline.
// Notes: callers with probed or platform-specific decoder capabilities should
// call ResolveFailoverWithCaps instead.
func ResolveFailover(candidates []Candidate, failedNodeID identity.NodeID, activeEdition identity.Edition, policy string, canTranscode bool) FailoverDecision {
	return ResolveFailoverWithCaps(candidates, failedNodeID, activeEdition, policy, canTranscode, DefaultClientCaps())
}

// ResolveFailoverWithCaps picks the best surviving candidate after failedNodeID
// drops using explicit caller decoder capabilities caps, permitting automatic
// timestamp resume ONLY if the fallback belongs to the same EditionID or passes
// identity.SameTimeline.
// Inputs: candidates to inspect; failedNodeID to exclude; activeEdition being
// played; routing policy; canTranscode flag for local FFmpeg availability; and
// caller ClientCaps.
// Returns: a FailoverDecision with Candidate == nil when no online,
// play-authorized surviving source remains (browse-only remote sources are
// always excluded).
func ResolveFailoverWithCaps(candidates []Candidate, failedNodeID identity.NodeID, activeEdition identity.Edition, policy string, canTranscode bool, caps ClientCaps) FailoverDecision {
	var remaining []Candidate
	for _, c := range candidates {
		if c.NodeID == failedNodeID {
			continue
		}
		remaining = append(remaining, c)
	}
	ranked := ResolveCandidatesWithCaps(remaining, policy, canTranscode, caps)
	if len(ranked) == 0 {
		return FailoverDecision{Reason: "no online authorized fallback source available"}
	}

	// Prefer a timeline-compatible fallback first.
	for i := range ranked {
		c := ranked[i]
		if isTimelineCompatible(activeEdition, c) {
			cp := c
			return FailoverDecision{
				Candidate:     &cp,
				ResumeAllowed: true,
				Reason:        "switched to timeline-compatible source",
			}
		}
	}

	// Only a different cut exists: allow switching but NEVER auto-resume blindly!
	cp := ranked[0]
	return FailoverDecision{
		Candidate:     &cp,
		ResumeAllowed: false,
		Reason:        "fallback edition has a different timeline; starting from its own bookmark",
	}
}

func isTimelineCompatible(active identity.Edition, cand Candidate) bool {
	if active.EditionID != "" && cand.EditionID == active.EditionID {
		return true
	}
	candEd := identity.Edition{
		MediaID:    cand.MediaID,
		EditionID:  cand.EditionID,
		CutKind:    cand.CutKind,
		DurationMs: cand.DurationMs,
	}
	return identity.SameTimeline(active, candEd)
}

func selectDeliveryModeWithCaps(container, codec string, canTranscode bool, caps ClientCaps) string {
	c := strings.ToLower(strings.TrimSpace(container))
	v := strings.ToLower(strings.TrimSpace(codec))
	nativeContainer := c == "" || c == "mp4" || c == "m4v" || c == "mov" || c == "webm" || (caps.SupportsMKV && (c == "mkv" || c == "matroska"))
	var nativeCodec bool
	switch v {
	case "":
		nativeCodec = true
	case "h264", "avc1":
		nativeCodec = caps.SupportsH264
	case "hevc", "h265", "hvc1", "hev1":
		nativeCodec = caps.SupportsHEVC
	case "av1", "av01":
		nativeCodec = caps.SupportsAV1
	case "vp9":
		nativeCodec = caps.SupportsVP9
	default:
		nativeCodec = false
	}
	if nativeContainer && nativeCodec {
		return ModeDirectPlay
	}
	if !nativeContainer && nativeCodec && canTranscode {
		return ModeDirectStream
	}
	if canTranscode {
		return ModeLiveTranscode
	}
	return ModeDirectPlay
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	neg := n < 0
	if neg {
		n = -n
	}
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

func scoreCandidate(c Candidate, policy string) int {
	score := 0
	if c.IsLocal {
		score += 400
	} else {
		// Remote penalty scaled by RTT (clamped to [0, 200]).
		pen := c.RTTMs / 2
		if pen < 0 {
			pen = 0
		}
		if pen > 200 {
			pen = 200
		}
		score += 250 - pen
	}

	switch c.Mode {
	case ModeDirectPlay:
		score += 150
	case ModeDirectStream:
		score += 90
	case ModeLiveTranscode:
		score += 30
	}

	score += fileRolePoints(c.FileRole)

	// Score the picture the decoder receives. A high-resolution source may be
	// converted to H.264 at a lower ceiling; the original metadata stays intact.
	height, codec := c.Height, c.VideoCodec
	if c.Mode == ModeLiveTranscode {
		ceiling := c.MaxHeight
		if ceiling <= 0 {
			ceiling = 720
		}
		height, codec = min(height, max(240, min(ceiling, 2160))), "h264"
	}
	qualityPts := resolutionPoints(height) + codecPoints(codec)
	switch policy {
	case PolicyHighestQuality:
		score += qualityPts * 3
	case PolicyFastestStart:
		if c.IsLocal {
			score += 200
		}
		if c.Mode == ModeDirectPlay {
			score += 150
		}
		score += qualityPts / 2
	default:
		score += qualityPts
	}
	return score
}

func resolutionPoints(height int) int {
	switch {
	case height >= 2160:
		return 120
	case height >= 1440:
		return 95
	case height >= 1080:
		return 80
	case height >= 720:
		return 50
	default:
		return 20
	}
}

func codecPoints(codec string) int {
	switch strings.ToLower(strings.TrimSpace(codec)) {
	case "av1", "av01":
		return 30
	case "hevc", "h265", "hvc1", "hev1":
		return 24
	case "h264", "avc1":
		return 18
	default:
		return 10
	}
}

func fileRolePoints(role string) int {
	switch strings.ToLower(strings.TrimSpace(role)) {
	case identity.FileRoleOriginal:
		return 10
	case identity.FileRoleAV1Derivative:
		return 6
	case identity.FileRoleBackupCopy:
		return 2
	case identity.FileRoleOfflineCache:
		return 1
	default:
		return 0
	}
}
