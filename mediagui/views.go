package mediagui

import (
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/optimizer"
	"github.com/YuanZhe-99/MyGo-MediaCore/safefs"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"strings"
)

// SyncWarning describes an active library-sync warning rendered in Sync,
// Devices, and the tray status indicator (populated by core/Sync callers).
type SyncWarning struct {
	ID        string
	LibraryID string
	PeerID    string
	Kind      string
	Message   string
}

// ReadableRoots probes local library roots for paused root-error
// guards off the UI thread so Sync can display SyncRootReadableHint without
// auto-resuming (#21) or performing filesystem I/O during build.
func ReadableRoots(libs []storage.Library, guards []storage.SyncLibraryGuard) map[identity.LibraryID]bool {
	out := map[identity.LibraryID]bool{}
	if len(guards) == 0 {
		return out
	}
	rootsByLib := make(map[identity.LibraryID][]string, len(libs))
	for _, l := range libs {
		rootsByLib[l.LibraryID] = l.Roots
	}
	for _, g := range guards {
		if !g.Paused || g.Reason == storage.GuardReasonLibraryRemoved || g.Reason == storage.GuardReasonMassDeleteGuard {
			continue
		}
		roots := rootsByLib[g.LibraryID]
		if len(roots) == 0 {
			continue
		}
		allOK := true
		for _, r := range roots {
			if h := safefs.CheckRootHealth(r, "", 0); !h.Healthy {
				allOK = false
				break
			}
		}
		if allOK {
			out[g.LibraryID] = true
		}
	}
	return out
}

// WarningText provides localized descriptions without exposing local paths in remote notices.
type WarningText struct {
	Peer, Library string
	Local         func(reason, detail string, expected, missing int) string
	Remote        func(peer, library string) string
}

// SyncWarnings constructs concise, redacted SyncWarning entries for
// every paused local guard and every remote paused_warning peer-library state.
// Notes: Deduplicates peer states that merely mirror an active local guard;
// never includes raw filesystem paths.
func SyncWarnings(
	localNodeID identity.NodeID,
	guards []storage.SyncLibraryGuard,
	states []storage.SyncPeerLibraryState,
	libs []storage.Library,
	peers []storage.PairedPeer, text WarningText,
) []SyncWarning {
	libNames := make(map[identity.LibraryID]string, len(libs))
	for _, l := range libs {
		libNames[l.LibraryID] = l.Name
	}
	peerNames := make(map[identity.NodeID]string, len(peers))
	for _, pr := range peers {
		peerNames[pr.NodeID] = pr.DisplayName
	}

	var out []SyncWarning
	localPaused := map[identity.LibraryID]bool{}
	for _, g := range guards {
		if !g.Paused {
			continue
		}
		localPaused[g.LibraryID] = true
		peerID := ""
		if g.OriginNodeID != "" && g.OriginNodeID != localNodeID {
			peerID = string(g.OriginNodeID)
		}
		out = append(out, SyncWarning{
			ID:        "guard:" + string(g.LibraryID),
			LibraryID: string(g.LibraryID),
			PeerID:    peerID,
			Kind:      g.Reason,
			Message:   text.Local(g.Reason, g.DetailCode, g.ExpectedFiles, g.ObservedMissing),
		})
	}
	for _, ps := range states {
		if ps.State != storage.SyncStatePausedWarning {
			continue
		}
		if localPaused[ps.LibraryID] && (ps.PauseOriginNodeID == "" || ps.PauseOriginNodeID == localNodeID) {
			continue
		}
		reason := strings.TrimSpace(ps.PauseReason)
		if reason == "" {
			reason = storage.SyncStatePausedWarning
		}
		peerName := peerNames[ps.NodeID]
		if peerName == "" {
			peerName = text.Peer
		}
		libName := libNames[ps.LibraryID]
		if libName == "" {
			libName = text.Library
		}
		out = append(out, SyncWarning{
			ID:        "peer:" + string(ps.NodeID) + ":" + string(ps.LibraryID),
			LibraryID: string(ps.LibraryID),
			PeerID:    string(ps.NodeID),
			Kind:      reason,
			Message:   text.Remote(peerName, libName),
		})
	}
	return out
}

// IsMobilePeer reports whether pr represents a thin mobile device (Android/iOS),
// which only supports Off / On (Stream) and never full symmetric Sync.
func IsMobilePeer(pr storage.PairedPeer) bool {
	if strings.EqualFold(strings.TrimSpace(pr.DeviceKind), storage.DeviceKindMobile) {
		return true
	}
	lp := strings.ToLower(strings.TrimSpace(pr.Platform))
	return strings.HasPrefix(lp, "android") || strings.HasPrefix(lp, "ios")
}

// EffectiveSyncMode returns the normalized per-(peer, library) sharing mode
// ("off", "stream", or "sync"), honoring legacy CanSync/CanBrowse flags when
// SyncMode is blank.
func EffectiveSyncMode(perm storage.PeerLibraryPermission) string {
	switch strings.ToLower(strings.TrimSpace(perm.SyncMode)) {
	case storage.SyncModeSync:
		return storage.SyncModeSync
	case storage.SyncModeStream:
		return storage.SyncModeStream
	case storage.SyncModeOff:
		return storage.SyncModeOff
	}
	if perm.CanSync {
		return storage.SyncModeSync
	}
	if perm.CanBrowse || perm.CanPlay {
		return storage.SyncModeStream
	}
	return storage.SyncModeOff
}

// FindPermission looks up the permission record for (peerID, libID).
func FindPermission(perms map[identity.NodeID][]storage.PeerLibraryPermission, peerID identity.NodeID, libID identity.LibraryID) storage.PeerLibraryPermission {
	for _, pr := range perms[peerID] {
		if pr.LibraryID == libID {
			return pr
		}
	}
	return storage.PeerLibraryPermission{NodeID: peerID, LibraryID: libID, SyncMode: storage.SyncModeOff}
}

// FindSyncState looks up the persisted sync state for (peerID, libID).
func FindSyncState(states []storage.SyncPeerLibraryState, peerID identity.NodeID, libID identity.LibraryID) (storage.SyncPeerLibraryState, bool) {
	for _, ps := range states {
		if ps.NodeID == peerID && ps.LibraryID == libID {
			return ps, true
		}
	}
	return storage.SyncPeerLibraryState{}, false
}

// EncoderName converts an internal FFmpeg AV1 encoder identifier
// (e.g. "libsvtav1", "av1_nvenc") into a user-friendly display name, consulting
// probed encoder capabilities first.
func EncoderName(id string, encoders []optimizer.EncoderCapability) string {
	clean := strings.TrimSpace(id)
	if clean == "" {
		return ""
	}
	for _, e := range encoders {
		if strings.EqualFold(e.Name, clean) && strings.TrimSpace(e.DisplayName) != "" {
			if strings.EqualFold(strings.TrimSpace(e.DisplayName), "libaom-av1 (CPU)") {
				return "AOM AV1 (CPU)"
			}
			return e.DisplayName
		}
	}
	switch strings.ToLower(clean) {
	case "av1_nvenc":
		return "NVENC AV1"
	case "av1_qsv":
		return "Intel QSV AV1"
	case "av1_amf":
		return "AMD AMF AV1"
	case "libsvtav1":
		return "SVT-AV1 (CPU)"
	case "libaom-av1":
		return "AOM AV1 (CPU)"
	default:
		return "AV1"
	}
}

// EncoderDisplay returns the friendly name for an EncoderCapability.
func EncoderDisplay(e optimizer.EncoderCapability) string {
	return EncoderName(e.Name, []optimizer.EncoderCapability{e})
}

// OptimizerActive reports whether an OptimizerJob stage is currently executing.
func OptimizerActive(stage string) bool {
	switch strings.ToLower(strings.TrimSpace(stage)) {
	case "running", "analyzing", "trial", "trial_encode", "quality_eval", "encoding", "full_encode", "verifying", "committing":
		return true
	default:
		return false
	}
}
