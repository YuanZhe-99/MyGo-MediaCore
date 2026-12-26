package core

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/backup"
	"github.com/YuanZhe-99/MyGo-MediaCore/config"
	"github.com/YuanZhe-99/MyGo-MediaCore/ffmpegbin"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/optimizer"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// ErrFFmpegInstallInProgress reports that a managed FFmpeg download/install is
// already running on this node.
var ErrFFmpegInstallInProgress = errors.New("core: managed FFmpeg installation already in progress")

// RemoteWorkerCap pairs an online peer node with its probed AV1 capabilities.
type RemoteWorkerCap struct {
	Peer   storage.PairedPeer    `json:"peer"`
	Report optimizer.ProbeReport `json:"report"`
}

// DeviceAV1Settings carries partial updates to device-local AV1 optimizer
// hardware, scheduling, and custom FFmpeg executable settings persisted in
// node.json (never synced).
type DeviceAV1Settings struct {
	MaxThreads   *int    `json:"maxThreads,omitempty"`
	OnlyOnAC     *bool   `json:"onlyOnAc,omitempty"`
	OnlyWhenIdle *bool   `json:"onlyWhenIdle,omitempty"`
	MinFreeGB    *int    `json:"minFreeGb,omitempty"`
	FFmpegPath   *string `json:"ffmpegPath,omitempty"`
}

func isHardwareAV1Encoder(enc string) bool {
	switch strings.ToLower(strings.TrimSpace(enc)) {
	case "av1_nvenc", "av1_qsv", "av1_amf":
		return true
	default:
		return false
	}
}

// ProbeAV1Encoders returns cached synthetic AV1 encoding capabilities and
// VMAF/SSIM filter support on the local machine, probing on first call.
func (n *Node) ProbeAV1Encoders(ctx context.Context) optimizer.ProbeReport {
	n.probeMu.Lock()
	if n.probeCached {
		rep := n.probeReport
		n.probeMu.Unlock()
		return rep
	}
	n.probeMu.Unlock()
	return n.ProbeAV1EncodersForce(ctx)
}

// ProbeAV1EncodersForce re-runs synthetic AV1 encoder probing regardless of
// cached state and updates the node's cached report when ctx is not cancelled.
func (n *Node) ProbeAV1EncodersForce(ctx context.Context) optimizer.ProbeReport {
	cfg := n.Config()
	rep := optimizer.ProbeEncodersInDir(ctx, cfg.FFmpegPath, n.dir)
	if ctx == nil || ctx.Err() == nil {
		n.probeMu.Lock()
		n.probeReport = rep
		n.probeCached = true
		n.probeMu.Unlock()
	}
	return rep
}

func (n *Node) invalidateProbeCache() {
	n.probeMu.Lock()
	n.probeCached = false
	n.probeReport = optimizer.ProbeReport{}
	n.probeMu.Unlock()
}

func (n *Node) preferredAV1Encoder() string {
	n.probeMu.Lock()
	if n.probeCached {
		pref := n.probeReport.Preferred
		n.probeMu.Unlock()
		return pref
	}
	n.probeMu.Unlock()
	base := n.bgCtx
	if base == nil {
		base = context.Background()
	}
	pctx, cancel := context.WithTimeout(base, 20*time.Second)
	defer cancel()
	return n.ProbeAV1Encoders(pctx).Preferred
}

// UpdateDeviceAV1Settings updates device-local AV1 optimizer knobs in node.json
// (thread cap, AC-only, idle-only, minimum free disk space, and optional custom
// FFmpeg path).
// Inputs: in, partial DeviceAV1Settings where non-nil fields are applied.
// Returns: the saved normalized NodeConfig or an error.
func (n *Node) UpdateDeviceAV1Settings(in DeviceAV1Settings) (config.NodeConfig, error) {
	var resolvedFFmpeg string
	ffmpegChanged := false
	if in.FFmpegPath != nil {
		trimmed := strings.TrimSpace(*in.FFmpegPath)
		if trimmed != "" {
			v, err := ffmpegbin.ValidateBinary(trimmed, "ffmpeg")
			if err != nil {
				return config.NodeConfig{}, err
			}
			resolvedFFmpeg = v
		}
		ffmpegChanged = true
	}
	n.mu.Lock()
	cfg := n.cfg
	if in.MaxThreads != nil {
		t := *in.MaxThreads
		if t < 0 {
			t = 0
		}
		cfg.AV1MaxThreads = t
	}
	if in.OnlyOnAC != nil {
		cfg.AV1OnlyOnAC = *in.OnlyOnAC
	}
	if in.OnlyWhenIdle != nil {
		cfg.AV1OnlyWhenIdle = *in.OnlyWhenIdle
	}
	if in.MinFreeGB != nil {
		g := *in.MinFreeGB
		if g <= 0 {
			g = config.DefaultAV1MinFreeGB
		}
		cfg.AV1MinFreeGB = g
	}
	if ffmpegChanged {
		cfg.FFmpegPath = resolvedFFmpeg
	}
	cfg.AV1DeviceMigrated = true
	if err := config.Save(n.dir, cfg); err != nil {
		n.mu.Unlock()
		return config.NodeConfig{}, err
	}
	n.cfg = cfg
	n.mu.Unlock()
	if ffmpegChanged {
		ffmpegbin.Configure(cfg.FFmpegPath, n.dir)
		n.invalidateProbeCache()
	}
	n.notify()
	return cfg, nil
}

// SetFFmpegPath updates the device-local custom FFmpeg executable path in
// node.json (empty string clears the override back to auto-detection) and
// forces an immediate AV1 encoder re-probe.
// Inputs: ctx for probing, and path (absolute file or bin folder, or "").
// Returns: updated NodeConfig, fresh ProbeReport, or a validation/storage error.
func (n *Node) SetFFmpegPath(ctx context.Context, path string) (config.NodeConfig, optimizer.ProbeReport, error) {
	p := path
	cfg, err := n.UpdateDeviceAV1Settings(DeviceAV1Settings{FFmpegPath: &p})
	if err != nil {
		return config.NodeConfig{}, optimizer.ProbeReport{}, err
	}
	rep := n.ProbeAV1EncodersForce(ctx)
	return cfg, rep, nil
}

// InstallManagedFFmpeg downloads and verifies the pinned desktop FFmpeg and
// FFprobe binaries into <dataDir>/bin, tracks progress in Task Center, clears
// any broken custom FFmpeg override, and runs a fresh encoder probe.
// Inputs: ctx for cancellation, optional onProgress callback for UI updates.
// Returns: fresh ProbeReport after installation, or an error.
func (n *Node) InstallManagedFFmpeg(ctx context.Context, onProgress func(ffmpegbin.InstallProgress)) (optimizer.ProbeReport, error) {
	if !ffmpegbin.SupportedPlatform() {
		return optimizer.ProbeReport{}, ffmpegbin.ErrUnsupportedPlatform
	}
	n.ffmpegOpMu.Lock()
	if n.ffmpegInstalling {
		n.ffmpegOpMu.Unlock()
		return optimizer.ProbeReport{}, ErrFFmpegInstallInProgress
	}
	n.ffmpegInstalling = true
	n.ffmpegOpMu.Unlock()
	defer func() {
		n.ffmpegOpMu.Lock()
		n.ffmpegInstalling = false
		n.ffmpegOpMu.Unlock()
	}()

	task, _ := n.store.CreateTask(ctx, storage.TaskRecord{
		Kind:   "ffmpeg",
		Title:  "Install FFmpeg " + ffmpegbin.DesktopVersion,
		Detail: "Downloading verified FFmpeg runtime",
		Status: "running",
	})
	n.notify()
	taskCtx, cleanup := n.registerTaskForLibrary(ctx, task.TaskID, "")
	defer cleanup()

	lastTaskPct := -1
	_, err := ffmpegbin.Install(taskCtx, n.dir, func(p ffmpegbin.InstallProgress) {
		if onProgress != nil {
			onProgress(p)
		}
		if task.TaskID != "" && (p.Percent != lastTaskPct || p.Phase != "downloading") {
			lastTaskPct = p.Percent
			detail := p.Phase
			if p.Phase == "downloading" && p.TotalBytes > 0 {
				detail = fmt.Sprintf("Downloading %.1f / %.1f MB", float64(p.DownloadedBytes)/(1<<20), float64(p.TotalBytes)/(1<<20))
			}
			_ = n.store.UpdateTask(context.Background(), task.TaskID, "running", detail, p.Percent, "")
		}
	})
	if err != nil {
		status := "failed"
		detail := storage.RedactLog(err.Error())
		if errors.Is(err, context.Canceled) || errors.Is(taskCtx.Err(), context.Canceled) {
			status = "cancelled"
			detail = "Cancelled by user"
		}
		if task.TaskID != "" {
			_ = n.store.UpdateTask(context.Background(), task.TaskID, status, detail, 0, detail)
		}
		n.notify()
		return optimizer.ProbeReport{}, err
	}

	// If the user previously had an invalid custom path set, clear it so the
	// freshly installed managed FFmpeg becomes active immediately.
	if curCustom := strings.TrimSpace(n.Config().FFmpegPath); curCustom != "" {
		if _, verr := ffmpegbin.ValidateBinary(curCustom, "ffmpeg"); verr != nil {
			empty := ""
			_, _ = n.UpdateDeviceAV1Settings(DeviceAV1Settings{FFmpegPath: &empty})
		}
	}
	ffmpegbin.Configure(n.Config().FFmpegPath, n.dir)
	n.invalidateProbeCache()
	rep := n.ProbeAV1EncodersForce(ctx)
	if task.TaskID != "" {
		detail := "FFmpeg " + ffmpegbin.DesktopVersion + " ready"
		if rep.Preferred != "" {
			detail += " · " + rep.Preferred
		}
		_ = n.store.UpdateTask(context.Background(), task.TaskID, "completed", detail, 100, "")
	}
	n.notify()
	return rep, nil
}

// RemoveManagedFFmpeg deletes only the private FFmpeg/FFprobe binaries under
// <dataDir>/bin (never modifying system installations) and re-probes encoders.
func (n *Node) RemoveManagedFFmpeg(ctx context.Context) (optimizer.ProbeReport, error) {
	n.ffmpegOpMu.Lock()
	if n.ffmpegInstalling {
		n.ffmpegOpMu.Unlock()
		return optimizer.ProbeReport{}, ErrFFmpegInstallInProgress
	}
	n.ffmpegOpMu.Unlock()
	if err := ffmpegbin.Remove(n.dir); err != nil {
		return optimizer.ProbeReport{}, err
	}
	ffmpegbin.Configure(n.Config().FFmpegPath, n.dir)
	n.invalidateProbeCache()
	rep := n.ProbeAV1EncodersForce(ctx)
	n.notify()
	return rep, nil
}

// backfillAV1DeviceConfig performs a one-time migration of legacy per-library
// device-local AV1 knobs (max_threads, only_on_ac, only_when_idle, min_free_gb)
// from optimizer_policies into node.json, setting AV1DeviceMigrated = true.
func (n *Node) backfillAV1DeviceConfig(ctx context.Context) {
	cfg := n.Config()
	if cfg.AV1DeviceMigrated {
		return
	}
	maxThreads := cfg.AV1MaxThreads
	onlyAC := cfg.AV1OnlyOnAC
	onlyIdle := cfg.AV1OnlyWhenIdle
	minFree := cfg.AV1MinFreeGB
	sawCustomMinFree := false

	if libs, err := n.store.ListLibraries(ctx); err == nil {
		for _, lib := range libs {
			pol, perr := n.store.GetOptimizerPolicy(ctx, lib.LibraryID)
			if perr != nil || pol.UpdatedAt.IsZero() {
				continue
			}
			if maxThreads == 0 && pol.MaxThreads > 0 {
				maxThreads = pol.MaxThreads
			}
			if pol.OnlyOnAC {
				onlyAC = true
			}
			if pol.OnlyWhenIdle {
				onlyIdle = true
			}
			if pol.MinFreeGB > 0 && pol.MinFreeGB != config.DefaultAV1MinFreeGB {
				if !sawCustomMinFree || pol.MinFreeGB > minFree {
					minFree = pol.MinFreeGB
					sawCustomMinFree = true
				}
			}
		}
	}

	n.mu.Lock()
	next := n.cfg
	next.AV1MaxThreads = maxThreads
	next.AV1OnlyOnAC = onlyAC
	next.AV1OnlyWhenIdle = onlyIdle
	if minFree > 0 {
		next.AV1MinFreeGB = minFree
	}
	next.AV1DeviceMigrated = true
	if err := config.Save(n.dir, next); err == nil {
		n.cfg = next
	}
	n.mu.Unlock()
}

// GetOptimizerPolicy returns the permanent AV1 optimization policy for libID.
func (n *Node) GetOptimizerPolicy(ctx context.Context, libID identity.LibraryID) (storage.OptimizerPolicy, error) {
	return n.store.GetOptimizerPolicy(ctx, libID)
}

// UpsertOptimizerPolicy updates per-library AV1 optimization policy settings,
// advances policy_rev so synced peers adopt library-scoped changes, and
// notifies subscribers.
func (n *Node) UpsertOptimizerPolicy(ctx context.Context, p storage.OptimizerPolicy) (storage.OptimizerPolicy, error) {
	if cur, err := n.store.GetOptimizerPolicy(ctx, p.LibraryID); err == nil && p.PolicyRev <= cur.PolicyRev {
		if rev, rerr := n.store.NextLamport(ctx, cur.PolicyRev); rerr == nil {
			p.PolicyRev = rev
			p.PolicyNode = n.Config().NodeID
		}
	}
	out, err := n.store.UpsertOptimizerPolicy(ctx, p)
	if err != nil {
		return storage.OptimizerPolicy{}, err
	}
	n.notifyPeersIfReady(ctx, out.LibraryID, "policy")
	n.notify()
	return out, nil
}

// ListOptimizerJobs returns recent permanent AV1 optimization jobs.
func (n *Node) ListOptimizerJobs(ctx context.Context, limit int) ([]storage.OptimizerJob, error) {
	return n.store.ListOptimizerJobs(ctx, limit)
}

// ListOptimizerRecoveries returns all un-restored original files currently held
// in library recovery areas.
func (n *Node) ListOptimizerRecoveries(ctx context.Context) ([]storage.OptimizerRecovery, error) {
	return n.store.ListActiveOptimizerRecoveries(ctx)
}

// ListRemoteAV1Workers queries online paired peers that have granted can_av1
// for their probed AV1 encoder capabilities.
func (n *Node) ListRemoteAV1Workers(ctx context.Context) ([]RemoteWorkerCap, error) {
	peers, err := n.store.ListPairedPeers(ctx)
	if err != nil {
		return nil, err
	}
	var out []RemoteWorkerCap
	for _, p := range peers {
		if !p.Online || len(peer.PeerCandidates(p)) == 0 {
			continue
		}
		pctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		rep, err := optimizer.FetchPeerCapabilities(n.peerRequestContext(pctx, p), n.PeerIdentity(), p)
		cancel()
		if err != nil || rep.Preferred == "" {
			continue
		}
		out = append(out, RemoteWorkerCap{Peer: p, Report: rep})
	}
	return out, nil
}

// PurgeExpiredOptimizerRecoveries deletes committed recovery-area originals past
// their retention deadline while preserving offline roots and conflicts.
func (n *Node) PurgeExpiredOptimizerRecoveries(ctx context.Context) (int, int64, error) {
	cnt, freed, err := optimizer.PurgeExpiredRecoveries(ctx, n.store)
	if cnt > 0 {
		n.notify()
	}
	return cnt, freed, err
}

// DeleteOptimizerRecovery permanently removes one active optimizer recovery
// original inside .media-recovery/ while preserving offline roots, in-flight
// journals, and committed entries missing their AV1 replacement.
// Inputs: ctx and recoveryID.
// Returns: freed bytes and any error.
func (n *Node) DeleteOptimizerRecovery(ctx context.Context, recoveryID string) (int64, error) {
	freed, err := optimizer.DeleteRecovery(ctx, n.store, recoveryID)
	if err == nil {
		n.notify()
	}
	return freed, err
}

func (n *Node) triggerAutoOptimize(libID identity.LibraryID) {
	n.optAutoMu.Lock()
	if n.optAutoRunning == nil {
		n.optAutoRunning = map[identity.LibraryID]bool{}
	}
	if n.optAutoRunning[libID] {
		n.optAutoMu.Unlock()
		return
	}
	n.optAutoRunning[libID] = true
	n.optAutoMu.Unlock()

	bg := n.bgCtx
	if bg == nil {
		bg = context.Background()
	}
	go func() {
		defer func() {
			n.optAutoMu.Lock()
			delete(n.optAutoRunning, libID)
			n.optAutoMu.Unlock()
		}()
		_, _ = n.OptimizeLibraryEligibleAuto(bg, libID)
	}()
}

// OptimizeLibraryEligibleAuto runs permanent AV1 optimization in background
// mode, honoring OnlyOnAC, OnlyWhenIdle (>= 5 min), and active playback deferral.
func (n *Node) OptimizeLibraryEligibleAuto(ctx context.Context, libID identity.LibraryID) ([]storage.OptimizerJob, error) {
	return n.optimizeEligible(ctx, libID, "", 0, true)
}

// OptimizeLibraryEligible scans libID for non-AV1 eligible media files and runs
// the 5-stage verified AV1 pipeline using the best local or remote worker.
// Notes: maxFiles <= 0 processes all eligible files.
func (n *Node) OptimizeLibraryEligible(ctx context.Context, libID identity.LibraryID, maxFiles int) ([]storage.OptimizerJob, error) {
	return n.optimizeEligible(ctx, libID, "", maxFiles, false)
}

// OptimizeWorkEligible runs the 5-stage verified AV1 pipeline strictly for
// non-AV1 files belonging to mediaID inside libID.
func (n *Node) OptimizeWorkEligible(ctx context.Context, libID identity.LibraryID, mediaID identity.MediaID, maxFiles int) ([]storage.OptimizerJob, error) {
	return n.optimizeEligible(ctx, libID, mediaID, maxFiles, false)
}

func (n *Node) shouldDeferBackgroundOpt(cfg config.NodeConfig) bool {
	if n.IsPlaybackActive() {
		return true
	}
	if !cfg.AV1OnlyOnAC && !cfg.AV1OnlyWhenIdle {
		return false
	}
	snap := n.resourceSnapshot()
	if cfg.AV1OnlyOnAC && snap.OnBattery {
		return true
	}
	if cfg.AV1OnlyWhenIdle && snap.IdleTime < 5*time.Minute {
		return true
	}
	return false
}

func (n *Node) optimizeEligible(ctx context.Context, libID identity.LibraryID, onlyMedia identity.MediaID, maxFiles int, background bool) ([]storage.OptimizerJob, error) {
	pol, err := n.store.GetOptimizerPolicy(ctx, libID)
	if err != nil {
		return nil, err
	}
	if !pol.Enabled {
		return nil, errors.New("core: AV1 auto-optimizer is disabled for this library")
	}
	cfg := n.Config()
	if background && n.shouldDeferBackgroundOpt(cfg) {
		return nil, nil
	}
	rep := n.ProbeAV1Encoders(ctx)
	maxThreads := cfg.EffectiveAV1MaxThreads()
	chosenEncoder := ""
	var localVerify optimizer.Runner
	if rep.FFmpegFound && rep.Preferred != "" {
		localVerify = optimizer.FFmpegRunner{
			FFmpegBin:  rep.FFmpegPath,
			HasLibVMAF: rep.HasLibVMAF,
			HasSSIM:    rep.HasSSIM,
			BitDepth10: rep.EncoderBitDepth10(rep.Preferred),
			MaxThreads: maxThreads,
		}
		if pol.EncodeLocally {
			chosenEncoder = rep.Preferred
		}
	} else if rep.FFmpegFound {
		localVerify = optimizer.FFmpegRunner{
			FFmpegBin:  rep.FFmpegPath,
			HasLibVMAF: rep.HasLibVMAF,
			HasSSIM:    rep.HasSSIM,
			MaxThreads: maxThreads,
		}
	}
	var remotePeer *storage.PairedPeer
	var workerNodeID identity.NodeID
	useRemote := pol.AllowRemoteWorkers || len(pol.WorkerNodeIDs) > 0
	if useRemote && (chosenEncoder == "" || !isHardwareAV1Encoder(chosenEncoder)) {
		allowedWorkers := map[identity.NodeID]bool{}
		for _, wid := range pol.WorkerNodeIDs {
			allowedWorkers[wid] = true
		}
		workers, _ := n.ListRemoteAV1Workers(ctx)
		for i := range workers {
			w := workers[i]
			if len(allowedWorkers) > 0 && !allowedWorkers[w.Peer.NodeID] {
				continue
			}
			if chosenEncoder == "" || (isHardwareAV1Encoder(w.Report.Preferred) && !isHardwareAV1Encoder(chosenEncoder)) {
				p := w.Peer
				remotePeer = &p
				chosenEncoder = w.Report.Preferred
				workerNodeID = p.NodeID
				if isHardwareAV1Encoder(chosenEncoder) {
					break
				}
			}
		}
	}
	if chosenEncoder == "" {
		return nil, errors.New("core: no working AV1 encoder available locally or on authorized peers")
	}
	lib, err := n.findLibrary(ctx, libID)
	if err != nil {
		return nil, err
	}
	var eligible []identity.MediaFile
	minFreeBytes := uint64(cfg.EffectiveAV1MinFreeGB()) << 30
	for _, root := range lib.Roots {
		if minFreeBytes > 0 {
			if free, ferr := optimizer.FreeDiskBytes(root); ferr == nil && free < minFreeBytes {
				continue
			}
		}
		files, _ := n.store.ListLibraryRootFiles(ctx, lib.LibraryID, root)
		for _, mf := range files {
			if !mf.Available || strings.EqualFold(mf.VideoCodec, "av1") || strings.EqualFold(mf.VideoCodec, "av01") {
				continue
			}
			if onlyMedia != "" && mf.MediaID != onlyMedia {
				continue
			}
			eligible = append(eligible, mf)
		}
	}
	if maxFiles > 0 && len(eligible) > maxFiles {
		eligible = eligible[:maxFiles]
	}
	if len(eligible) == 0 {
		return nil, nil
	}

	var archiveFn optimizer.ArchiveFunc
	if pol.ReplaceMode == storage.OptModeArchive && pol.ArchiveNodeID != "" {
		targetPeer, perr := n.store.GetPairedPeer(ctx, pol.ArchiveNodeID)
		if perr != nil {
			return nil, fmt.Errorf("core: archive target peer unavailable: %w", perr)
		}
		archiveFn = func(actx context.Context, mf identity.MediaFile, absPath string) error {
			_, _, aerr := backup.ArchiveFileToPeer(n.peerRequestContext(actx, targetPeer), n.store, n.PeerIdentity(), targetPeer, mf, absPath)
			return aerr
		}
	}

	task, _ := n.store.CreateTask(ctx, storage.TaskRecord{
		Kind:      "av1",
		Title:     "AV1 Optimize · " + lib.Name,
		Detail:    fmt.Sprintf("0 / %d files (%s)", len(eligible), chosenEncoder),
		Status:    "running",
		LibraryID: string(lib.LibraryID),
	})
	n.notify()
	taskCtx, cleanup := n.registerTaskForLibrary(ctx, task.TaskID, lib.LibraryID)
	defer cleanup()

	var jobs []storage.OptimizerJob
	completed := 0
	failed := 0
	deferred := false
	for i, mf := range eligible {
		if err := n.waitIfTaskPaused(taskCtx, task.TaskID); err != nil {
			_ = n.store.UpdateTask(context.Background(), task.TaskID, "cancelled", "Cancelled by user", (i*100)/len(eligible), "")
			n.notify()
			return jobs, err
		}
		cfg = n.Config()
		if background && n.shouldDeferBackgroundOpt(cfg) {
			deferred = true
			break
		}
		minFreeBytes = uint64(cfg.EffectiveAV1MinFreeGB()) << 30
		if minFreeBytes > 0 {
			if free, ferr := optimizer.FreeDiskBytes(mf.RootPath); ferr == nil && free < minFreeBytes {
				deferred = true
				break
			}
		}
		var runner optimizer.Runner
		if remotePeer != nil {
			runner = &optimizer.RemoteRunner{
				LocalID:        n.PeerIdentity(),
				NetworkManager: n.networkManager(),
				Remote:         *remotePeer,
				LocalVerify:    localVerify,
				MinSavingsPct:  pol.MinSavingsPct,
			}
		} else {
			runner = optimizer.FFmpegRunner{
				FFmpegBin:  rep.FFmpegPath,
				HasLibVMAF: rep.HasLibVMAF,
				HasSSIM:    rep.HasSSIM,
				BitDepth10: rep.EncoderBitDepth10(chosenEncoder),
				MaxThreads: cfg.EffectiveAV1MaxThreads(),
			}
		}
		job, jerr := optimizer.OptimizeFileWithOptions(taskCtx, n.store, runner, pol, mf, mf.MediaID, chosenEncoder, workerNodeID, archiveFn)
		if jerr != nil && errors.Is(taskCtx.Err(), context.Canceled) {
			_ = n.store.UpdateTask(context.Background(), task.TaskID, "cancelled", "Cancelled by user", (i*100)/len(eligible), "")
			n.notify()
			return jobs, taskCtx.Err()
		}
		if jerr != nil && job.JobID == "" {
			continue
		}
		if job.Stage == "completed" {
			completed++
		} else if job.Stage == "failed" {
			failed++
		}
		jobs = append(jobs, job)
		pct := ((i + 1) * 100) / len(eligible)
		_ = n.store.UpdateTask(ctx, task.TaskID, "running", fmt.Sprintf("%d / %d files · %d completed", i+1, len(eligible), completed), pct, "")
		n.notify()
	}

	finalStatus := "completed"
	if failed > 0 {
		finalStatus = "needs_attention"
	}
	detail := fmt.Sprintf("Processed %d · Completed %d · Failed %d", len(jobs), completed, failed)
	if deferred {
		detail += " · deferred (resources/playback)"
	}
	_ = n.store.UpdateTask(ctx, task.TaskID, finalStatus, detail, 100, "")
	n.notify()
	if completed > 0 {
		n.notifyPeersIfReady(ctx, libID, "files")
	}
	if completed > 0 || failed > 0 {
		n.emitTaskNotification("av1", task.Title, finalStatus, completed)
	}
	return jobs, nil
}

// RestoreOptimizedOriginal verifies the recovery-area SHA-256 checksum and
// restores the original media file byte-for-byte.
func (n *Node) RestoreOptimizedOriginal(ctx context.Context, recoveryID string) error {
	if err := optimizer.RestoreOriginal(ctx, n.store, recoveryID); err != nil {
		return err
	}
	n.notify()
	return nil
}
