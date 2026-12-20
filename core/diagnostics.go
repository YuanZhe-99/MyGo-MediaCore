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
	"github.com/YuanZhe-99/MyGo-MediaCore/safefs"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/YuanZhe-99/MyGo-MediaCore/updater"
)

// DiagnosticsBundle is a strictly redacted technical health report safe to
// inspect or export. It never contains tokens, private disk paths, or media titles.
type DiagnosticsBundle struct {
	GeneratedAt     time.Time        `json:"generatedAt"`
	ProductVersion  string           `json:"productVersion"`
	ProtocolVersion int              `json:"protocolVersion"`
	Platform        string           `json:"platform"`
	Telemetry       string           `json:"telemetry"`
	DatabaseBytes   map[string]int64 `json:"databaseBytes"`
	LibraryCount    int              `json:"libraryCount"`
	GlobalWorks     int              `json:"globalWorks"`
	PairedPeers     int              `json:"pairedPeers"`
	RedactedLogs    []string         `json:"redactedLogs"`
}

// ExportDiagnosticsBundle collects a redacted technical summary of the node.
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
	tasks, _ := n.store.ListTasks(ctx, 20)
	logs := make([]string, 0, len(tasks))
	for _, t := range tasks {
		if t.RedactedLog != "" {
			logs = append(logs, storage.RedactLog(t.RedactedLog))
		}
	}
	return DiagnosticsBundle{
		GeneratedAt:     n.clock().UTC(),
		ProductVersion:  domain.Current().Version,
		ProtocolVersion: ProtocolVersion,
		Platform:        runtime.GOOS + "/" + runtime.GOARCH,
		Telemetry:       "permanently_off",
		DatabaseBytes:   dbSizes,
		LibraryCount:    st.LibraryCount,
		GlobalWorks:     st.GlobalWorks,
		PairedPeers:     st.TotalPeers,
		RedactedLogs:    logs,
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
