package core

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/backup"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// UpsertBackupRule creates or updates a selective per-library backup rule.
func (n *Node) UpsertBackupRule(ctx context.Context, r storage.BackupRule) (storage.BackupRule, error) {
	out, err := n.store.UpsertBackupRule(ctx, r)
	if err != nil {
		return storage.BackupRule{}, err
	}
	n.notify()
	return out, nil
}

// ListBackupRules returns all configured selective backup rules.
func (n *Node) ListBackupRules(ctx context.Context) ([]storage.BackupRule, error) {
	return n.store.ListBackupRules(ctx)
}

// DeleteBackupRule removes a backup rule without touching remote backup files.
func (n *Node) DeleteBackupRule(ctx context.Context, ruleID string) error {
	if err := n.store.DeleteBackupRule(ctx, ruleID); err != nil {
		return err
	}
	n.notify()
	return nil
}

// RunBackupRule executes a selective backup rule with SHA-256 verification,
// registers it with Task Center for cancellation/progress, and emits a task
// notification on completion or failure.
func (n *Node) RunBackupRule(ctx context.Context, ruleID string) (int, error) {
	rules, err := n.store.ListBackupRules(ctx)
	if err != nil {
		return 0, err
	}
	var target *storage.BackupRule
	for i := range rules {
		if rules[i].RuleID == ruleID {
			target = &rules[i]
			break
		}
	}
	if target == nil {
		return 0, fmt.Errorf("core: backup rule %q not found", ruleID)
	}
	task, _ := n.store.CreateTask(ctx, storage.TaskRecord{
		Kind:      "backup",
		Title:     "Backup · " + target.Mode,
		Detail:    "Transferring and verifying SHA-256 checksums",
		Status:    "running",
		LibraryID: string(target.LibraryID),
	})
	n.notify()
	taskCtx, cleanup := n.registerTaskForLibrary(ctx, task.TaskID, target.LibraryID)
	defer cleanup()
	if err := n.waitIfTaskPaused(taskCtx, task.TaskID); err != nil {
		_ = n.store.UpdateTask(context.Background(), task.TaskID, "cancelled", "Cancelled by user", 0, "")
		n.notify()
		return 0, err
	}
	taskCtx = peer.WithPeerEndpoint(taskCtx, n.networkManager(), storage.PeerEndpoint{})
	backed, err := backup.RunRule(taskCtx, n.store, n.PeerIdentity(), *target, n.ResolveLocalStreamFile)
	if err != nil {
		status := "failed"
		if errors.Is(err, context.Canceled) {
			status = "cancelled"
		}
		_ = n.store.UpdateTask(context.Background(), task.TaskID, status, err.Error(), 100, err.Error())
		n.notify()
		if status == "failed" {
			n.emitTaskNotification("backup", task.Title, status, backed)
		}
		return backed, err
	}
	_ = n.store.UpdateTask(ctx, task.TaskID, "completed", fmt.Sprintf("Verified %d backup copies", backed), 100, "")
	n.notify()
	if backed > 0 {
		n.emitTaskNotification("backup", task.Title, "completed", backed)
	}
	return backed, nil
}

// RunScheduledBackups executes every enabled backup rule whose ScheduleHours
// interval has elapsed and whose target peer is currently online.
func (n *Node) RunScheduledBackups(ctx context.Context) int {
	rules, err := n.store.ListBackupRules(ctx)
	if err != nil {
		return 0
	}
	now := n.clock().UTC()
	ran := 0
	for _, r := range rules {
		if !r.Enabled || r.ScheduleHours <= 0 {
			continue
		}
		interval := time.Duration(r.ScheduleHours) * time.Hour
		if !r.LastRunAt.IsZero() && now.Sub(r.LastRunAt) < interval {
			continue
		}
		p, err := n.store.GetPairedPeer(ctx, r.TargetNodeID)
		if err != nil || !p.Online || len(peer.PeerCandidates(p)) == 0 {
			continue
		}
		if _, err := n.RunBackupRule(ctx, r.RuleID); err == nil {
			ran++
		}
	}
	return ran
}

// ExportMetadataBundle exports one library's sanitized SQLite metadata and
// referenced assets to destPath as .tar.gz (or encrypted MCORENC1 when
// passphrase is non-empty).
func (n *Node) ExportMetadataBundle(ctx context.Context, libraryID identity.LibraryID, destPath string, includeUserdata bool, passphrase string, overwrite bool) (backup.MetadataExportReport, error) {
	return backup.ExportMetadataBundle(ctx, n.store, libraryID, destPath, includeUserdata, passphrase, overwrite)
}

// ImportMetadataBundle verifies and restores a local .tar.gz or MCORENC1
// metadata archive into this node, rebinding portable root://N paths to targetRoot.
func (n *Node) ImportMetadataBundle(ctx context.Context, bundlePath, targetRoot string, restoreUserdata bool, passphrase string) (backup.MetadataRestoreReport, error) {
	rep, err := backup.ImportMetadataBundle(ctx, n.store, bundlePath, targetRoot, restoreUserdata, passphrase)
	if err != nil {
		return backup.MetadataRestoreReport{}, err
	}
	n.notify()
	return rep, nil
}

// ListBackupMetadataSnapshots returns recorded metadata_only archives received
// from paired peers or stored locally.
func (n *Node) ListBackupMetadataSnapshots(ctx context.Context) ([]storage.BackupMetadataSnapshot, error) {
	return n.store.ListBackupMetadataSnapshots(ctx, 50)
}

// RestoreBackupMetadataSnapshot restores a recorded metadata_only backup
// snapshot identified by snapshotID into targetRoot.
func (n *Node) RestoreBackupMetadataSnapshot(ctx context.Context, snapshotID, targetRoot string, restoreUserdata bool) (backup.MetadataRestoreReport, error) {
	snap, err := n.store.GetBackupMetadataSnapshot(ctx, snapshotID)
	if err != nil {
		return backup.MetadataRestoreReport{}, err
	}
	rep, err := backup.RestoreMetadataBundle(ctx, snap.FilePath, n.store, targetRoot, restoreUserdata)
	if err != nil {
		return backup.MetadataRestoreReport{}, err
	}
	n.notify()
	return rep, nil
}

// PreviewMirrorDelete returns verified backup copies eligible for recoverable
// trash moves on the target peer when ruleID has MirrorDelete enabled.
func (n *Node) PreviewMirrorDelete(ctx context.Context, ruleID string) ([]storage.BackupCopy, error) {
	rules, err := n.store.ListBackupRules(ctx)
	if err != nil {
		return nil, err
	}
	for _, r := range rules {
		if r.RuleID == ruleID {
			return backup.PreviewMirrorDelete(ctx, n.store, r)
		}
	}
	return nil, fmt.Errorf("core: backup rule %q not found", ruleID)
}

// ApplyMirrorDelete moves user-confirmed backup copies into the target peer's
// recoverable .media-trash/ folder (never hard-deleting).
func (n *Node) ApplyMirrorDelete(ctx context.Context, ruleID string, copyIDs []string) (int, error) {
	rules, err := n.store.ListBackupRules(ctx)
	if err != nil {
		return 0, err
	}
	for _, r := range rules {
		if r.RuleID == ruleID {
			cnt, err := backup.ApplyMirrorDelete(peer.WithPeerEndpoint(ctx, n.networkManager(), storage.PeerEndpoint{}), n.store, n.PeerIdentity(), r, copyIDs)
			if err != nil {
				return cnt, err
			}
			n.notify()
			return cnt, nil
		}
	}
	return 0, fmt.Errorf("core: backup rule %q not found", ruleID)
}

// RunRestoreDrill runs a non-destructive SQLite snapshot integrity check and
// live remote SHA-256 verification of backed-up copies.
func (n *Node) RunRestoreDrill(ctx context.Context) (storage.RestoreDrillRecord, error) {
	rec, err := backup.RunRestoreDrill(peer.WithPeerEndpoint(ctx, n.networkManager(), storage.PeerEndpoint{}), n.store, n.PeerIdentity())
	if err != nil {
		return storage.RestoreDrillRecord{}, err
	}
	n.notify()
	return rec, nil
}

// RestoreBackupCopy downloads a verified remote backup copy over mTLS 1.3,
// checks its SHA-256 digest, and writes it to destPath without overwriting.
func (n *Node) RestoreBackupCopy(ctx context.Context, copyID, destPath string) error {
	if err := backup.RestoreBackupCopy(peer.WithPeerEndpoint(ctx, n.networkManager(), storage.PeerEndpoint{}), n.store, n.PeerIdentity(), copyID, destPath); err != nil {
		return err
	}
	n.notify()
	return nil
}

// ListVerifiedBackupCopies returns verified backup copies (filtered by ruleID if non-empty).
func (n *Node) ListVerifiedBackupCopies(ctx context.Context, ruleID string) ([]storage.BackupCopy, error) {
	return n.store.ListVerifiedBackupCopies(ctx, ruleID)
}

// LatestRestoreDrill returns the most recent restore drill result, if any.
func (n *Node) LatestRestoreDrill(ctx context.Context) (*storage.RestoreDrillRecord, error) {
	return n.store.LatestRestoreDrill(ctx)
}

// SyncUserdataAllPeers pulls incremental userdata_oplog changes from every
// online paired peer and merges them deterministically.
func (n *Node) SyncUserdataAllPeers(ctx context.Context) (int, error) {
	peers, err := n.store.ListPairedPeers(ctx)
	if err != nil {
		return 0, err
	}
	total := 0
	for _, p := range peers {
		if !p.Online || len(p.EffectiveAddresses()) == 0 {
			continue
		}
		applied, err := backup.SyncUserdataFromPeer(n.peerRequestContext(ctx, p), n.store, n.PeerIdentity(), p)
		if err != nil {
			continue
		}
		total += applied
	}
	if total > 0 {
		n.notify()
	}
	return total, nil
}
