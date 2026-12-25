package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"github.com/YuanZhe-99/MyGo-MediaCore/optimizer"
	"github.com/YuanZhe-99/MyGo-MediaCore/safefs"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/YuanZhe-99/MyGo-MediaCore/updater"
)

// DiagnosticsFFmpeg captures strictly path-redacted FFmpeg runtime discovery
// and AV1 encoder capability probe details for support diagnostics.
type DiagnosticsFFmpeg struct {
	Found            bool                          `json:"found"`
	FFprobeFound     bool                          `json:"ffprobeFound"`
	Source           string                        `json:"source,omitempty"`
	CustomPathSet    bool                          `json:"customPathSet"`
	ManagedInstalled bool                          `json:"managedInstalled"`
	Version          string                        `json:"version,omitempty"`
	HasLibVMAF       bool                          `json:"hasLibVmaf"`
	HasSSIM          bool                          `json:"hasSsim"`
	HasAV1HWDecode   bool                          `json:"hasAv1HwDecode,omitempty"`
	HasH264HWEncode  bool                          `json:"hasH264HwEncode,omitempty"`
	HasHEVCHWEncode  bool                          `json:"hasHevcHwEncode,omitempty"`
	PreferredEncoder string                        `json:"preferredEncoder,omitempty"`
	ProbedAtUnix     int64                         `json:"probedAtUnix,omitempty"`
	Encoders         []optimizer.EncoderCapability `json:"encoders"`
}

// DiagnosticsTask summarizes one recent task record with redacted status/detail
// and no private titles or filesystem paths.
type DiagnosticsTask struct {
	Kind        string    `json:"kind"`
	Status      string    `json:"status"`
	ProgressPct int       `json:"progressPct"`
	Detail      string    `json:"detail,omitempty"`
	UpdatedAt   time.Time `json:"updatedAt"`
}

// DiagnosticsOptimizerJob summarizes one recent AV1 optimization job without
// exposing media IDs, titles, or local paths.
type DiagnosticsOptimizerJob struct {
	Stage            string    `json:"stage"`
	Encoder          string    `json:"encoder,omitempty"`
	QualityMetric    string    `json:"qualityMetric,omitempty"`
	QualityScore     float64   `json:"qualityScore,omitempty"`
	EstSavingsPct    float64   `json:"estSavingsPct,omitempty"`
	ActualSavingsPct float64   `json:"actualSavingsPct,omitempty"`
	Detail           string    `json:"detail,omitempty"`
	UpdatedAt        time.Time `json:"updatedAt"`
}

// DiagnosticsNetwork summarizes redacted App Network Assistant and standalone
// EasyTier state without exposing network secrets, hostnames, or local paths.
type DiagnosticsNetwork struct {
	AssistantEnabled   bool   `json:"assistantEnabled"`
	AssistantConnected bool   `json:"assistantConnected"`
	Dataplane          string `json:"dataplane,omitempty"`
	SharedNetworks     int    `json:"sharedNetworks"`
	StandaloneProfiles int    `json:"standaloneProfiles"`
	DelegatedProfiles  int    `json:"delegatedProfiles"`
	EasyTierCoreReady  bool   `json:"easytierCoreReady"`
}

// DiagnosticsBundle is a strictly redacted technical health report safe to
// inspect or export. It never contains tokens, private disk paths, or media titles.
type DiagnosticsBundle struct {
	GeneratedAt         time.Time                 `json:"generatedAt"`
	ProductVersion      string                    `json:"productVersion"`
	ProtocolVersion     int                       `json:"protocolVersion"`
	Platform            string                    `json:"platform"`
	Telemetry           string                    `json:"telemetry"`
	DatabaseBytes       map[string]int64          `json:"databaseBytes"`
	LibraryCount        int                       `json:"libraryCount"`
	GlobalWorks         int                       `json:"globalWorks"`
	PairedPeers         int                       `json:"pairedPeers"`
	LocalEndpointCounts map[string]int            `json:"localEndpointCounts,omitempty"`
	Network             DiagnosticsNetwork        `json:"network"`
	FFmpeg              DiagnosticsFFmpeg         `json:"ffmpeg"`
	RecentTasks         []DiagnosticsTask         `json:"recentTasks,omitempty"`
	RecentOptimizerJobs []DiagnosticsOptimizerJob `json:"recentOptimizerJobs,omitempty"`
	RedactedLogs        []string                  `json:"redactedLogs"`
}

// ExportDiagnosticsBundle collects a redacted technical summary of the node,
// including FFmpeg/FFprobe availability, probed AV1 encoder capabilities and
// redacted per-encoder failure reasons, recent tasks, and recent optimizer jobs.
func (n *Node) ExportDiagnosticsBundle(ctx context.Context) (DiagnosticsBundle, error) {
	st, err := n.Status(ctx)
	if err != nil {
		return DiagnosticsBundle{}, err
	}
	dbSizes := map[string]int64{}
	for _, name := range []string{"catalog.db", "media.db", "userdata.db"} {
		if info, err := os.Stat(filepath.Join(n.dir, "db", name)); err == nil {
			dbSizes[name] = info.Size()
		}
	}
	pctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	rep := n.ProbeAV1Encoders(pctx).Redacted()
	cancel()

	cfg := n.Config()
	src := rep.FFmpegSource
	if !rep.FFmpegFound {
		src = "none"
	}
	ffDiag := DiagnosticsFFmpeg{
		Found:            rep.FFmpegFound,
		FFprobeFound:     rep.FFprobeFound,
		Source:           src,
		CustomPathSet:    cfg.FFmpegPath != "",
		ManagedInstalled: rep.ManagedInstalled,
		Version:          rep.FFmpegVersion,
		HasLibVMAF:       rep.HasLibVMAF,
		HasSSIM:          rep.HasSSIM,
		HasAV1HWDecode:   rep.HasAV1HWDecode,
		HasH264HWEncode:  rep.HasH264HWEncode,
		HasHEVCHWEncode:  rep.HasHEVCHWEncode,
		PreferredEncoder: rep.Preferred,
		ProbedAtUnix:     rep.ProbedAtUnix,
		Encoders:         rep.Encoders,
	}

	tasks, _ := n.store.ListTasks(ctx, 20)
	logs := make([]string, 0, len(tasks))
	recentTasks := make([]DiagnosticsTask, 0, len(tasks))
	for _, t := range tasks {
		recentTasks = append(recentTasks, DiagnosticsTask{
			Kind:        t.Kind,
			Status:      t.Status,
			ProgressPct: t.ProgressPct,
			Detail:      storage.RedactLog(t.Detail),
			UpdatedAt:   t.UpdatedAt,
		})
		if t.RedactedLog != "" {
			logs = append(logs, storage.RedactLog(t.RedactedLog))
		}
	}

	optJobs, _ := n.store.ListOptimizerJobs(ctx, 20)
	recentJobs := make([]DiagnosticsOptimizerJob, 0, len(optJobs))
	for _, j := range optJobs {
		metric := j.OutQualityMetric
		score := j.OutQualityScore
		if metric == "" {
			metric = j.QualityMetric
			score = j.QualityScore
		}
		recentJobs = append(recentJobs, DiagnosticsOptimizerJob{
			Stage:            j.Stage,
			Encoder:          j.Encoder,
			QualityMetric:    metric,
			QualityScore:     score,
			EstSavingsPct:    j.EstSavingsPct,
			ActualSavingsPct: j.ActualSavingsPct,
			Detail:           storage.RedactLog(j.Detail),
			UpdatedAt:        j.UpdatedAt,
		})
	}

	epCounts := map[string]int{}
	for _, ep := range n.LocalAdvertisedEndpoints() {
		k := ep.Kind
		if ep.Manual {
			k = storage.EndpointKindManual
		}
		if k != "" {
			epCounts[k]++
		}
	}
	if len(epCounts) == 0 {
		epCounts = nil
	}

	netSt := n.NetworkStatus()
	delegated := 0
	for _, p := range netSt.EasyTierProfiles {
		if p.DelegatedToAssistant {
			delegated++
		}
	}
	netDiag := DiagnosticsNetwork{
		AssistantEnabled:   netSt.Assistant.Enabled,
		AssistantConnected: netSt.Assistant.Connected,
		Dataplane:          netSt.Assistant.Dataplane,
		SharedNetworks:     netSt.Assistant.SharedNetworkCount,
		StandaloneProfiles: len(netSt.EasyTierProfiles),
		DelegatedProfiles:  delegated,
		EasyTierCoreReady:  netSt.EasyTierCore.Installed,
	}

	return DiagnosticsBundle{
		GeneratedAt:         n.clock().UTC(),
		ProductVersion:      domain.Current().Version,
		ProtocolVersion:     ProtocolVersion,
		Platform:            runtime.GOOS + "/" + runtime.GOARCH,
		Telemetry:           "permanently_off",
		DatabaseBytes:       dbSizes,
		LibraryCount:        st.LibraryCount,
		GlobalWorks:         st.GlobalWorks,
		PairedPeers:         st.TotalPeers,
		LocalEndpointCounts: epCounts,
		Network:             netDiag,
		FFmpeg:              ffDiag,
		RecentTasks:         recentTasks,
		RecentOptimizerJobs: recentJobs,
		RedactedLogs:        logs,
	}, nil
}

// PrepareSafeUpgrade snapshots all three SQLite databases before an in-place
// application upgrade and returns the snapshot directory for rollback.
func (n *Node) PrepareSafeUpgrade(ctx context.Context, targetVersion string) (string, error) {
	return updater.PrepareSafeUpgrade(ctx, n.store, n.dir, targetVersion)
}

// RollbackUpgrade restores the three SQLite databases from snapshotDir.
// Notes: close active Node handles before invoking RollbackUpgrade on disk.
func (n *Node) RollbackUpgrade(snapshotDir string) error {
	return updater.RollbackUpgrade(snapshotDir, n.dir)
}

// WriteDiagnosticsJSON writes a redacted DiagnosticsBundle as indented JSON to
// destPath atomically (0600 permissions) without exposing tokens or private paths.
func (n *Node) WriteDiagnosticsJSON(ctx context.Context, destPath string) (DiagnosticsBundle, error) {
	b, err := n.ExportDiagnosticsBundle(ctx)
	if err != nil {
		return DiagnosticsBundle{}, err
	}
	raw, err := json.MarshalIndent(b, "", "  ")
	if err != nil {
		return DiagnosticsBundle{}, err
	}
	raw = append(raw, '\n')
	clean := filepath.Clean(destPath)
	if err := os.MkdirAll(filepath.Dir(clean), 0o700); err != nil {
		return DiagnosticsBundle{}, err
	}
	tmp := clean + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return DiagnosticsBundle{}, err
	}
	if err := os.Rename(tmp, clean); err != nil {
		_ = os.Remove(tmp)
		return DiagnosticsBundle{}, err
	}
	return b, nil
}

// ListLocalDBSnapshots returns all valid local upgrade-backup-* 3-database
// snapshot directories under the node's data directory, newest first.
func (n *Node) ListLocalDBSnapshots() ([]updater.BackupInfo, error) {
	return updater.ListBackups(n.dir)
}

// DeleteLocalDBSnapshot removes one local upgrade-backup-* snapshot directory
// identified strictly by its single-segment basename.
func (n *Node) DeleteLocalDBSnapshot(name string) error {
	if err := updater.DeleteBackup(n.dir, name); err != nil {
		return err
	}
	n.notify()
	return nil
}

// PruneLocalDBSnapshots deletes older local upgrade-backup-* snapshot
// directories while keeping the newest keep entries.
func (n *Node) PruneLocalDBSnapshots(keep int) (int, int64, error) {
	deleted, freed, err := updater.PruneBackups(n.dir, keep)
	if deleted > 0 {
		n.notify()
	}
	return deleted, freed, err
}

// ExportLocalDBSnapshot creates a consistent VACUUM INTO copy of catalog.db,
// media.db, and userdata.db inside destDir after verifying PRAGMA integrity_check.
func (n *Node) ExportLocalDBSnapshot(ctx context.Context, destDir string) error {
	return updater.ExportSnapshotToDir(ctx, n.store, destDir)
}

const pendingRestoreDirName = ".pending-db-restore"

// StageLocalDBRestore verifies every SQLite file in snapshotDir, takes a safety
// backup of the live databases into <dataDir>/upgrade-backup-pre-restore/, and
// stages the verified snapshot into <dataDir>/.pending-db-restore/ to be applied
// automatically by ApplyPendingDBRestore on the next Node open (avoiding OS file
// lock races on active WAL databases).
func (n *Node) StageLocalDBRestore(ctx context.Context, snapshotDir string) error {
	clean := filepath.Clean(snapshotDir)
	if err := storage.ValidateSnapshotDir(ctx, clean); err != nil {
		return fmt.Errorf("core: invalid snapshot directory: %w", err)
	}
	if _, err := updater.PrepareSafeUpgrade(ctx, n.store, n.dir, "pre-restore"); err != nil {
		return fmt.Errorf("core: safety snapshot before restore failed: %w", err)
	}
	pending := filepath.Join(n.dir, pendingRestoreDirName)
	tmp := pending + ".tmp"
	_ = os.RemoveAll(tmp)
	if err := os.MkdirAll(tmp, 0o700); err != nil {
		return err
	}
	for _, name := range []string{"catalog.db", "media.db", "userdata.db"} {
		if _, err := safefs.StageCopyNoOverwrite(ctx, filepath.Join(clean, name), filepath.Join(tmp, name), ""); err != nil {
			_ = os.RemoveAll(tmp)
			return fmt.Errorf("core: stage %s for restore: %w", name, err)
		}
	}
	if err := os.WriteFile(filepath.Join(tmp, ".ready"), []byte("ok\n"), 0o600); err != nil {
		_ = os.RemoveAll(tmp)
		return err
	}
	_ = os.RemoveAll(pending)
	if err := os.Rename(tmp, pending); err != nil {
		_ = os.RemoveAll(tmp)
		return err
	}
	return nil
}

// ApplyPendingDBRestore applies a previously staged snapshot in
// <dataDir>/.pending-db-restore/ before opening SQLite handles, then removes
// the staging directory on success.
func ApplyPendingDBRestore(dataDir string) (bool, error) {
	pending := filepath.Join(dataDir, pendingRestoreDirName)
	if _, err := os.Stat(filepath.Join(pending, ".ready")); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	if err := updater.RollbackUpgrade(pending, dataDir); err != nil {
		return false, err
	}
	_ = os.RemoveAll(pending)
	return true, nil
}
