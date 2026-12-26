package peersync

import (
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
)

// TransferDirection constants describe whether the local node is pulling files
// from a peer ("receiving") or serving file chunks to a pulling peer ("sending").
const (
	TransferDirectionReceive = "receiving"
	TransferDirectionSend    = "sending"
)

// TransferPhase constants describe the current stage of an active sync pass.
const (
	TransferPhasePreparing    = "preparing"
	TransferPhaseMetadata     = "metadata"
	TransferPhaseTransferring = "transferring"
	TransferPhaseVerifying    = "verifying"
	TransferPhasePaused       = "paused"
)

const (
	progressEmitInterval = 250 * time.Millisecond
	sendProgressIdleTTL  = 8 * time.Second
	speedWindowDuration  = 3 * time.Second
)

// TransferProgress is a privacy-safe live snapshot of one active sync transfer
// direction for a (library, peer) pair.
// Notes: CurrentFile contains only a basename (never a full or root path).
type TransferProgress struct {
	LibraryID             identity.LibraryID `json:"libraryId"`
	RemoteLibraryID       identity.LibraryID `json:"remoteLibraryId,omitempty"`
	PeerNodeID            identity.NodeID    `json:"peerNodeId"`
	Direction             string             `json:"direction"`
	Phase                 string             `json:"phase"`
	TotalFiles            int                `json:"totalFiles"`
	CompletedFiles        int                `json:"completedFiles"`
	PendingFiles          int                `json:"pendingFiles"`
	TotalBytes            int64              `json:"totalBytes"`
	CompletedBytes        int64              `json:"completedBytes"`
	PendingBytes          int64              `json:"pendingBytes"`
	ResumedBytes          int64              `json:"resumedBytes,omitempty"`
	CurrentFile           string             `json:"currentFile,omitempty"`
	CurrentFileBytes      int64              `json:"currentFileBytes,omitempty"`
	CurrentFileTotalBytes int64              `json:"currentFileTotalBytes,omitempty"`
	SpeedBps              int64              `json:"speedBps,omitempty"`
	Percent               int                `json:"percent"`
	StartedAt             time.Time          `json:"startedAt,omitempty"`
	UpdatedAt             time.Time          `json:"updatedAt,omitempty"`
	// Keep the last send completion distinct for in-process subscribers even
	// when the clock and byte counts have not advanced. Never sent on the wire.
	retained bool
}

type transferKey struct {
	peerID    identity.NodeID
	libID     identity.LibraryID
	direction string
}

type speedSample struct {
	at    time.Time
	bytes int64
}

type speedMeter struct {
	samples []speedSample
	total   int64
}

func (m *speedMeter) add(now time.Time, delta int64) {
	if delta <= 0 {
		return
	}
	if n := len(m.samples); n > 0 && now.Sub(m.samples[n-1].at) < 50*time.Millisecond {
		m.samples[n-1].bytes += delta
		m.samples[n-1].at = now
	} else {
		m.samples = append(m.samples, speedSample{at: now, bytes: delta})
	}
	m.total += delta
	m.prune(now)
}

func (m *speedMeter) prune(now time.Time) {
	cutoff := now.Add(-speedWindowDuration)
	drop := 0
	for drop < len(m.samples) && m.samples[drop].at.Before(cutoff) {
		m.total -= m.samples[drop].bytes
		drop++
	}
	if drop > 0 {
		m.samples = append(m.samples[:0], m.samples[drop:]...)
	}
	if m.total < 0 {
		m.total = 0
	}
}

func (m *speedMeter) bps(now time.Time, startedAt time.Time) int64 {
	m.prune(now)
	if m.total <= 0 || len(m.samples) == 0 {
		return 0
	}
	spanStart := m.samples[0].at
	if len(m.samples) == 1 && !startedAt.IsZero() && startedAt.Before(spanStart) {
		spanStart = startedAt
	}
	dur := now.Sub(spanStart)
	if dur < 100*time.Millisecond {
		dur = 100 * time.Millisecond
	}
	if dur > speedWindowDuration {
		dur = speedWindowDuration
	}
	return int64(float64(m.total) / dur.Seconds())
}

type liveTransfer struct {
	snap           TransferProgress
	speed          speedMeter
	inFlight       int
	lastFileID     string
	hasBatchHint   bool
	batchBaseBytes int64
	chunkSentBytes int64
}

func computeProgressPercent(p TransferProgress) int {
	if p.TotalBytes > 0 {
		done := p.CompletedBytes
		if done < 0 {
			done = 0
		}
		if done > p.TotalBytes {
			done = p.TotalBytes
		}
		pct := int((done * 100) / p.TotalBytes)
		if pct == 100 && p.PendingFiles > 0 && p.Phase != TransferPhaseVerifying {
			pct = 99
		}
		return pct
	}
	if p.TotalFiles > 0 {
		done := p.CompletedFiles
		if done < 0 {
			done = 0
		}
		if done > p.TotalFiles {
			done = p.TotalFiles
		}
		return (done * 100) / p.TotalFiles
	}
	if p.CurrentFileTotalBytes > 0 {
		done := p.CurrentFileBytes
		if done < 0 {
			done = 0
		}
		if done > p.CurrentFileTotalBytes {
			done = p.CurrentFileTotalBytes
		}
		return int((done * 100) / p.CurrentFileTotalBytes)
	}
	return -1
}

// HasActiveTransfer reports whether a receive pass or an outbound chunk is
// running. A send row retained between requests does not count as activity.
func (e *Engine) HasActiveTransfer() bool {
	e.progressMu.Lock()
	defer e.progressMu.Unlock()
	if e.closed {
		return false
	}
	for key, lt := range e.transfers {
		if lt.inFlight > 0 || (key.direction == TransferDirectionReceive && lt.snap.Phase != TransferPhasePaused) {
			return true
		}
	}
	return false
}

// ActiveTransfers returns privacy-safe display progress, including recently
// idle sends. Use HasActiveTransfer for power management.
// Returns: slice of TransferProgress sorted by library, peer, and direction.
func (e *Engine) ActiveTransfers() []TransferProgress {
	e.progressMu.Lock()
	defer e.progressMu.Unlock()
	return e.snapshotTransfersLocked(e.now())
}

// Close releases background timers owned by the sync engine.
// Side effects: cancels any pending outbound idle-expiry timer.
func (e *Engine) Close() {
	e.progressMu.Lock()
	e.closed = true
	if e.sendExpireTimer != nil {
		e.sendExpireTimer.Stop()
		e.sendExpireTimer = nil
	}
	e.transfers = nil
	e.progressMu.Unlock()
}

func (e *Engine) snapshotTransfersLocked(now time.Time) []TransferProgress {
	if len(e.transfers) == 0 {
		return nil
	}
	out := make([]TransferProgress, 0, len(e.transfers))
	for k, lt := range e.transfers {
		if k.direction == TransferDirectionSend && lt.inFlight <= 0 && !lt.snap.UpdatedAt.IsZero() && now.Sub(lt.snap.UpdatedAt) >= sendProgressIdleTTL {
			delete(e.transfers, k)
			continue
		}
		cp := lt.snap
		cp.retained = k.direction == TransferDirectionSend && lt.inFlight == 0
		if cp.TotalFiles > 0 {
			rem := cp.TotalFiles - cp.CompletedFiles
			if rem < 0 {
				rem = 0
			}
			cp.PendingFiles = rem
		}
		if cp.TotalBytes > 0 {
			if cp.CompletedBytes > cp.TotalBytes {
				cp.CompletedBytes = cp.TotalBytes
			}
			remB := cp.TotalBytes - cp.CompletedBytes
			if remB < 0 {
				remB = 0
			}
			cp.PendingBytes = remB
		} else if cp.CurrentFileTotalBytes > 0 {
			if cp.CurrentFileBytes > cp.CurrentFileTotalBytes {
				cp.CurrentFileBytes = cp.CurrentFileTotalBytes
			}
			cp.PendingBytes = cp.CurrentFileTotalBytes - cp.CurrentFileBytes
		}
		cp.SpeedBps = lt.speed.bps(now, cp.StartedAt)
		cp.Percent = computeProgressPercent(cp)
		out = append(out, cp)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].LibraryID != out[j].LibraryID {
			return out[i].LibraryID < out[j].LibraryID
		}
		if out[i].PeerNodeID != out[j].PeerNodeID {
			return out[i].PeerNodeID < out[j].PeerNodeID
		}
		return out[i].Direction < out[j].Direction
	})
	return out
}

func (e *Engine) emitProgress(force bool) {
	if e.opts.OnProgress == nil {
		return
	}
	wallNow := time.Now()
	now := e.now()
	e.progressMu.Lock()
	if e.closed {
		e.progressMu.Unlock()
		return
	}
	if !force && !e.lastProgressEmit.IsZero() && wallNow.Sub(e.lastProgressEmit) < progressEmitInterval {
		e.progressMu.Unlock()
		return
	}
	e.lastProgressEmit = wallNow
	snap := e.snapshotTransfersLocked(now)
	e.progressMu.Unlock()
	e.opts.OnProgress(snap)
}

func (e *Engine) startReceiveProgress(libID, remoteLibID identity.LibraryID, peerID identity.NodeID, phase string) {
	now := e.now()
	key := transferKey{peerID: peerID, libID: libID, direction: TransferDirectionReceive}
	e.progressMu.Lock()
	if e.transfers == nil {
		e.transfers = map[transferKey]*liveTransfer{}
	}
	lt := e.transfers[key]
	if lt == nil {
		lt = &liveTransfer{
			snap: TransferProgress{
				LibraryID:       libID,
				RemoteLibraryID: remoteLibID,
				PeerNodeID:      peerID,
				Direction:       TransferDirectionReceive,
				StartedAt:       now,
			},
		}
		e.transfers[key] = lt
	}
	if remoteLibID != "" {
		lt.snap.RemoteLibraryID = remoteLibID
	}
	lt.snap.Phase = phase
	lt.snap.UpdatedAt = now
	e.progressMu.Unlock()
	e.emitProgress(true)
}

func (e *Engine) setReceivePhase(libID identity.LibraryID, peerID identity.NodeID, phase string) {
	now := e.now()
	key := transferKey{peerID: peerID, libID: libID, direction: TransferDirectionReceive}
	e.progressMu.Lock()
	if lt := e.transfers[key]; lt != nil {
		lt.snap.Phase = phase
		lt.snap.UpdatedAt = now
	}
	e.progressMu.Unlock()
	e.emitProgress(true)
}

func (e *Engine) beginReceiveBatch(libID, remoteLibID identity.LibraryID, peerID identity.NodeID, totalFiles int, totalBytes, resumedBytes int64) {
	now := e.now()
	key := transferKey{peerID: peerID, libID: libID, direction: TransferDirectionReceive}
	e.progressMu.Lock()
	if e.transfers == nil {
		e.transfers = map[transferKey]*liveTransfer{}
	}
	lt := e.transfers[key]
	if lt == nil {
		lt = &liveTransfer{
			snap: TransferProgress{
				LibraryID:       libID,
				RemoteLibraryID: remoteLibID,
				PeerNodeID:      peerID,
				Direction:       TransferDirectionReceive,
				StartedAt:       now,
			},
		}
		e.transfers[key] = lt
	}
	if remoteLibID != "" {
		lt.snap.RemoteLibraryID = remoteLibID
	}
	lt.snap.Phase = TransferPhaseTransferring
	lt.snap.TotalFiles += totalFiles
	lt.snap.TotalBytes += totalBytes
	lt.snap.ResumedBytes += resumedBytes
	lt.snap.CompletedBytes += resumedBytes
	if lt.snap.CompletedBytes > lt.snap.TotalBytes {
		lt.snap.CompletedBytes = lt.snap.TotalBytes
	}
	lt.snap.UpdatedAt = now
	e.progressMu.Unlock()
	e.emitProgress(true)
}

func (e *Engine) updateReceiveFile(libID identity.LibraryID, peerID identity.NodeID, fileName string, fileDone, fileTotal int64, phase string) {
	now := e.now()
	key := transferKey{peerID: peerID, libID: libID, direction: TransferDirectionReceive}
	e.progressMu.Lock()
	if lt := e.transfers[key]; lt != nil {
		lt.snap.CurrentFile = fileName
		lt.snap.CurrentFileBytes = fileDone
		lt.snap.CurrentFileTotalBytes = fileTotal
		if phase != "" {
			lt.snap.Phase = phase
		}
		lt.snap.UpdatedAt = now
	}
	e.progressMu.Unlock()
	e.emitProgress(true)
}

func (e *Engine) resetReceiveFileOffset(libID identity.LibraryID, peerID identity.NodeID, prevOffset int64) {
	if prevOffset <= 0 {
		return
	}
	now := e.now()
	key := transferKey{peerID: peerID, libID: libID, direction: TransferDirectionReceive}
	e.progressMu.Lock()
	if lt := e.transfers[key]; lt != nil {
		lt.snap.CompletedBytes -= prevOffset
		if lt.snap.CompletedBytes < 0 {
			lt.snap.CompletedBytes = 0
		}
		if lt.snap.ResumedBytes >= prevOffset {
			lt.snap.ResumedBytes -= prevOffset
		} else {
			lt.snap.ResumedBytes = 0
		}
		lt.snap.CurrentFileBytes = 0
		lt.snap.UpdatedAt = now
	}
	e.progressMu.Unlock()
	e.emitProgress(true)
}

func (e *Engine) addReceiveBytes(libID identity.LibraryID, peerID identity.NodeID, delta int64) {
	if delta <= 0 {
		return
	}
	now := e.now()
	key := transferKey{peerID: peerID, libID: libID, direction: TransferDirectionReceive}
	e.progressMu.Lock()
	if lt := e.transfers[key]; lt != nil {
		lt.snap.Phase = TransferPhaseTransferring
		lt.snap.CurrentFileBytes += delta
		if lt.snap.CurrentFileTotalBytes > 0 && lt.snap.CurrentFileBytes > lt.snap.CurrentFileTotalBytes {
			lt.snap.CurrentFileBytes = lt.snap.CurrentFileTotalBytes
		}
		lt.snap.CompletedBytes += delta
		if lt.snap.TotalBytes > 0 && lt.snap.CompletedBytes > lt.snap.TotalBytes {
			lt.snap.CompletedBytes = lt.snap.TotalBytes
		}
		lt.speed.add(now, delta)
		lt.snap.UpdatedAt = now
	}
	e.progressMu.Unlock()
	e.emitProgress(false)
}

func (e *Engine) completeReceiveFile(libID identity.LibraryID, peerID identity.NodeID, remainingFileBytes int64) {
	now := e.now()
	key := transferKey{peerID: peerID, libID: libID, direction: TransferDirectionReceive}
	e.progressMu.Lock()
	if lt := e.transfers[key]; lt != nil {
		lt.snap.CompletedFiles++
		if remainingFileBytes > 0 {
			lt.snap.CompletedBytes += remainingFileBytes
			if lt.snap.TotalBytes > 0 && lt.snap.CompletedBytes > lt.snap.TotalBytes {
				lt.snap.CompletedBytes = lt.snap.TotalBytes
			}
		}
		lt.snap.CurrentFile = ""
		lt.snap.CurrentFileBytes = 0
		lt.snap.CurrentFileTotalBytes = 0
		lt.snap.Phase = TransferPhaseTransferring
		lt.snap.UpdatedAt = now
	}
	e.progressMu.Unlock()
	e.emitProgress(true)
}

func (e *Engine) currentReceiveHint(libID identity.LibraryID, peerID identity.NodeID) peer.SyncProgressHint {
	key := transferKey{peerID: peerID, libID: libID, direction: TransferDirectionReceive}
	e.progressMu.Lock()
	defer e.progressMu.Unlock()
	lt := e.transfers[key]
	if lt == nil {
		return peer.SyncProgressHint{}
	}
	return peer.SyncProgressHint{
		CompletedFiles: lt.snap.CompletedFiles,
		TotalFiles:     lt.snap.TotalFiles,
		CompletedBytes: lt.snap.CompletedBytes,
		TotalBytes:     lt.snap.TotalBytes,
	}
}

func (e *Engine) finishReceiveProgress(libID identity.LibraryID, peerID identity.NodeID) {
	key := transferKey{peerID: peerID, libID: libID, direction: TransferDirectionReceive}
	e.progressMu.Lock()
	delete(e.transfers, key)
	e.progressMu.Unlock()
	e.emitProgress(true)
}

func (e *Engine) beginSendChunk(peerID identity.NodeID, libID identity.LibraryID, syncFileID, fileName string, fileSize, rangeStart int64, hint peer.SyncProgressHint, hasHint bool) {
	now := e.now()
	key := transferKey{peerID: peerID, libID: libID, direction: TransferDirectionSend}
	e.progressMu.Lock()
	if e.closed {
		e.progressMu.Unlock()
		return
	}
	if e.transfers == nil {
		e.transfers = map[transferKey]*liveTransfer{}
	}
	lt := e.transfers[key]
	if lt == nil || (lt.inFlight <= 0 && !lt.snap.UpdatedAt.IsZero() && now.Sub(lt.snap.UpdatedAt) >= sendProgressIdleTTL) {
		lt = &liveTransfer{
			snap: TransferProgress{
				LibraryID:  libID,
				PeerNodeID: peerID,
				Direction:  TransferDirectionSend,
				Phase:      TransferPhaseTransferring,
				StartedAt:  now,
			},
		}
		e.transfers[key] = lt
	}
	lt.inFlight++
	lt.snap.Phase = TransferPhaseTransferring
	lt.snap.CurrentFile = fileName
	lt.snap.CurrentFileTotalBytes = fileSize
	if rangeStart < 0 {
		rangeStart = 0
	}
	if rangeStart > fileSize && fileSize > 0 {
		rangeStart = fileSize
	}
	lt.snap.CurrentFileBytes = rangeStart
	lt.chunkSentBytes = 0
	if hasHint && (hint.TotalFiles > 0 || hint.TotalBytes > 0) {
		lt.hasBatchHint = true
		lt.snap.CompletedFiles = hint.CompletedFiles
		lt.snap.TotalFiles = hint.TotalFiles
		lt.snap.TotalBytes = hint.TotalBytes
		lt.batchBaseBytes = hint.CompletedBytes
		lt.snap.CompletedBytes = hint.CompletedBytes
	} else if !lt.hasBatchHint {
		if lt.lastFileID != "" && lt.lastFileID != syncFileID {
			lt.snap.CompletedFiles++
		}
		if lt.snap.TotalFiles < lt.snap.CompletedFiles+1 {
			lt.snap.TotalFiles = lt.snap.CompletedFiles + 1
		}
		lt.snap.TotalBytes = fileSize
		lt.batchBaseBytes = rangeStart
		lt.snap.CompletedBytes = rangeStart
	}
	lt.lastFileID = syncFileID
	lt.snap.UpdatedAt = now
	e.progressMu.Unlock()
	e.emitProgress(true)
}

func (e *Engine) addSendBytes(peerID identity.NodeID, libID identity.LibraryID, delta int64) {
	if delta <= 0 {
		return
	}
	now := e.now()
	key := transferKey{peerID: peerID, libID: libID, direction: TransferDirectionSend}
	e.progressMu.Lock()
	if lt := e.transfers[key]; lt != nil {
		lt.chunkSentBytes += delta
		lt.snap.CurrentFileBytes += delta
		if lt.snap.CurrentFileTotalBytes > 0 && lt.snap.CurrentFileBytes > lt.snap.CurrentFileTotalBytes {
			lt.snap.CurrentFileBytes = lt.snap.CurrentFileTotalBytes
		}
		lt.snap.CompletedBytes = lt.batchBaseBytes + lt.chunkSentBytes
		if lt.snap.TotalBytes > 0 && lt.snap.CompletedBytes > lt.snap.TotalBytes {
			lt.snap.CompletedBytes = lt.snap.TotalBytes
		}
		lt.speed.add(now, delta)
		lt.snap.UpdatedAt = now
	}
	e.progressMu.Unlock()
	e.emitProgress(false)
}

func (e *Engine) endSendChunk(peerID identity.NodeID, libID identity.LibraryID) {
	now := e.now()
	key := transferKey{peerID: peerID, libID: libID, direction: TransferDirectionSend}
	e.progressMu.Lock()
	if lt := e.transfers[key]; lt != nil {
		if lt.inFlight > 0 {
			lt.inFlight--
		}
		if lt.inFlight == 0 && lt.snap.TotalBytes > 0 && lt.snap.CompletedBytes >= lt.snap.TotalBytes && lt.snap.TotalFiles > 0 && lt.snap.CompletedFiles < lt.snap.TotalFiles {
			lt.snap.CompletedFiles = lt.snap.TotalFiles
		}
		lt.snap.UpdatedAt = now
		if !e.closed {
			if e.sendExpireTimer != nil {
				e.sendExpireTimer.Stop()
			}
			e.sendExpireTimer = time.AfterFunc(sendProgressIdleTTL+100*time.Millisecond, func() {
				e.emitProgress(true)
			})
		}
	}
	e.progressMu.Unlock()
	e.emitProgress(true)
}

func parseSyncProgressHint(raw string) (peer.SyncProgressHint, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return peer.SyncProgressHint{}, false
	}
	parts := strings.Split(raw, ",")
	if len(parts) != 2 {
		return peer.SyncProgressHint{}, false
	}
	fParts := strings.Split(parts[0], "/")
	bParts := strings.Split(parts[1], "/")
	if len(fParts) != 2 || len(bParts) != 2 {
		return peer.SyncProgressHint{}, false
	}
	cf, err1 := strconv.Atoi(strings.TrimSpace(fParts[0]))
	tf, err2 := strconv.Atoi(strings.TrimSpace(fParts[1]))
	cb, err3 := strconv.ParseInt(strings.TrimSpace(bParts[0]), 10, 64)
	tb, err4 := strconv.ParseInt(strings.TrimSpace(bParts[1]), 10, 64)
	if err1 != nil || err2 != nil || err3 != nil || err4 != nil {
		return peer.SyncProgressHint{}, false
	}
	if cf < 0 || tf < 0 || cb < 0 || tb < 0 || cf > tf || cb > tb {
		return peer.SyncProgressHint{}, false
	}
	return peer.SyncProgressHint{
		CompletedFiles: cf,
		TotalFiles:     tf,
		CompletedBytes: cb,
		TotalBytes:     tb,
	}, true
}

func parseSingleRangeStart(raw string) int64 {
	raw = strings.TrimSpace(raw)
	if !strings.HasPrefix(strings.ToLower(raw), "bytes=") {
		return 0
	}
	spec := strings.TrimSpace(raw[len("bytes="):])
	if idx := strings.IndexByte(spec, ','); idx >= 0 {
		spec = spec[:idx]
	}
	dash := strings.IndexByte(spec, '-')
	if dash <= 0 {
		return 0
	}
	start, err := strconv.ParseInt(strings.TrimSpace(spec[:dash]), 10, 64)
	if err != nil || start < 0 {
		return 0
	}
	return start
}
