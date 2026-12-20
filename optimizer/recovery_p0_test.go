package optimizer

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/probe"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

func sha256HexBytes(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

func TestRecoverInterruptedStagingVacantAndOccupiedNeverDeletesUniqueOriginal(t *testing.T) {
	ctx := context.Background()

	// Scenario 1: Crash between Step 1 (move original to recovery) and Step 2 (update DB state to orig_moved).
	// DB state is still "staging", original path is VACANT, unique original is in recovery area.
	t.Run("staging_vacant_restores_original", func(t *testing.T) {
		st, err := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()

		root := t.TempDir()
		origBytes := []byte("UNIQUE-ORIGINAL-VIDEO-BYTES-VACANT-SCENARIO")
		lib, mid, mf := seedOptimizerWork(t, st, root, "P03-001.mp4", origBytes)
		origPath := filepath.Join(root, "P03-001.mp4")

		recDir := filepath.Join(root, ".media-recovery")
		_ = os.MkdirAll(recDir, 0o755)
		recPath := filepath.Join(recDir, "r1_P03-001.mp4")
		if err := os.Rename(origPath, recPath); err != nil {
			t.Fatal(err)
		}
		origSHA, _ := probe.HashFile(ctx, recPath)
		job, err := st.CreateOptimizerJob(ctx, storage.OptimizerJob{
			LibraryID: lib.LibraryID, MediaID: mid, SrcEditionID: mf.EditionID, SrcFileID: mf.FileID,
			Encoder: "libsvtav1", Stage: "verifying", OrigBytes: int64(len(origBytes)),
		})
		if err != nil {
			t.Fatal(err)
		}
		rec, err := st.RecordOptimizerRecovery(ctx, storage.OptimizerRecovery{
			JobID: job.JobID, LibraryID: lib.LibraryID, MediaID: mid, OrigFileID: mf.FileID,
			OrigRootPath: root, OrigRelPath: "P03-001.mp4", RecoveryPath: recPath,
			OrigSHA256: origSHA, OrigBytes: int64(len(origBytes)), OrigCodec: "h264", OrigContainer: "mp4",
			ReplacedRelPath: "P03-001.mkv", ReplacedSHA256: sha256HexBytes([]byte("av1")), ReplacedBytes: 3,
			State: "staging",
		})
		if err != nil {
			t.Fatal(err)
		}

		n := RecoverInterrupted(ctx, st)
		if n != 1 {
			t.Fatalf("staging vacant recovery count=%d, want 1", n)
		}
		got, err := os.ReadFile(origPath)
		if err != nil || string(got) != string(origBytes) {
			t.Fatalf("original not restored from recovery: err=%v got=%q", err, got)
		}
		gotRec, _ := st.GetOptimizerRecovery(ctx, rec.RecoveryID)
		if gotRec.State != "rolled_back" {
			t.Fatalf("expected state=rolled_back, got %q", gotRec.State)
		}
		// Idempotent re-run must be a no-op.
		if n2 := RecoverInterrupted(ctx, st); n2 != 0 {
			t.Fatalf("idempotent re-run expected 0, got %d", n2)
		}
	})

	// Scenario 2: Crash after moving original to recovery while DB state is still "staging",
	// AND an unrelated file now occupies origPath. RecoverInterrupted MUST NEVER delete
	// the unique verified original in recovery AND MUST NEVER overwrite the unrelated file!
	t.Run("staging_occupied_by_unrelated_preserves_both_and_allows_manual_restore", func(t *testing.T) {
		st, err := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()

		root := t.TempDir()
		origBytes := []byte("UNIQUE-ORIGINAL-VIDEO-BYTES-CONFLICT-SCENARIO")
		lib, mid, mf := seedOptimizerWork(t, st, root, "P03-002.mp4", origBytes)
		origPath := filepath.Join(root, "P03-002.mp4")

		recDir := filepath.Join(root, ".media-recovery")
		_ = os.MkdirAll(recDir, 0o755)
		recPath := filepath.Join(recDir, "r2_P03-002.mp4")
		if err := os.Rename(origPath, recPath); err != nil {
			t.Fatal(err)
		}
		origSHA, _ := probe.HashFile(ctx, recPath)
		unrelated := []byte("unrelated")
		if err := os.WriteFile(origPath, unrelated, 0o600); err != nil {
			t.Fatal(err)
		}

		job, _ := st.CreateOptimizerJob(ctx, storage.OptimizerJob{
			LibraryID: lib.LibraryID, MediaID: mid, SrcEditionID: mf.EditionID, SrcFileID: mf.FileID,
			Encoder: "libsvtav1", Stage: "verifying", OrigBytes: int64(len(origBytes)),
		})
		rec, err := st.RecordOptimizerRecovery(ctx, storage.OptimizerRecovery{
			JobID: job.JobID, LibraryID: lib.LibraryID, MediaID: mid, OrigFileID: mf.FileID,
			OrigRootPath: root, OrigRelPath: "P03-002.mp4", RecoveryPath: recPath,
			OrigSHA256: origSHA, OrigBytes: int64(len(origBytes)), OrigCodec: "h264", OrigContainer: "mp4",
			ReplacedRelPath: "P03-002.mkv", ReplacedSHA256: sha256HexBytes([]byte("av1")), ReplacedBytes: 3,
			State: "staging",
		})
		if err != nil {
			t.Fatal(err)
		}

		_ = RecoverInterrupted(ctx, st)

		gotOrigSlot, errOrig := os.ReadFile(origPath)
		gotRecFile, errRec := os.ReadFile(recPath)
		if errOrig != nil || string(gotOrigSlot) != string(unrelated) {
			t.Fatalf("unrelated file at original path was altered: err=%v got=%q", errOrig, gotOrigSlot)
		}
		if errRec != nil || string(gotRecFile) != string(origBytes) {
			t.Fatalf("CRITICAL: unique original in recovery area was deleted or altered! err=%v got=%q", errRec, gotRecFile)
		}
		recAfter, _ := st.GetOptimizerRecovery(ctx, rec.RecoveryID)
		if recAfter.State != "needs_attention" {
			t.Fatalf("expected recovery state=needs_attention on conflict, got %q", recAfter.State)
		}
		// Repeated startups must never delete the preserved recovery copy.
		if n2 := RecoverInterrupted(ctx, st); n2 != 0 {
			t.Fatalf("repeat RecoverInterrupted on conflict expected 0, got %d", n2)
		}
		if _, err := os.Stat(recPath); err != nil {
			t.Fatalf("recovery file disappeared on repeat startup: %v", err)
		}
		// Active recovery list must surface needs_attention so the user can resolve manually.
		active, _ := st.ListActiveOptimizerRecoveries(ctx)
		if len(active) != 1 || active[0].RecoveryID != rec.RecoveryID {
			t.Fatalf("expected needs_attention recovery visible in active recoveries, got %+v", active)
		}
		// Once the user moves/removes the unrelated file, RestoreOriginal succeeds cleanly!
		if err := RestoreOriginal(ctx, st, rec.RecoveryID); err == nil {
			t.Fatal("RestoreOriginal must still refuse while unrelated file occupies origPath")
		}
		_ = os.Remove(origPath)
		if err := RestoreOriginal(ctx, st, rec.RecoveryID); err != nil {
			t.Fatalf("manual RestoreOriginal after clearing conflict failed: %v", err)
		}
		if got, _ := os.ReadFile(origPath); string(got) != string(origBytes) {
			t.Fatalf("manual restore content mismatch: %q", got)
		}
	})
}

func TestRecoverInterruptedCompleteStateMachineMatrix(t *testing.T) {
	ctx := context.Background()

	// 1. staging with original still in place and no recovery file -> rolled_back, original intact.
	t.Run("staging_orig_intact_no_recovery", func(t *testing.T) {
		st, _ := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), nil)
		defer st.Close()
		root := t.TempDir()
		orig := []byte("ORIG-INTACT-001")
		lib, mid, mf := seedOptimizerWork(t, st, root, "MAT-001.mp4", orig)
		sha := sha256HexBytes(orig)
		rec, _ := st.RecordOptimizerRecovery(ctx, storage.OptimizerRecovery{
			JobID: "j1", LibraryID: lib.LibraryID, MediaID: mid, OrigFileID: mf.FileID,
			OrigRootPath: root, OrigRelPath: "MAT-001.mp4", RecoveryPath: filepath.Join(root, ".media-recovery", "missing.mp4"),
			OrigSHA256: sha, OrigBytes: int64(len(orig)), OrigCodec: "h264", OrigContainer: "mp4", State: "staging",
		})
		if n := RecoverInterrupted(ctx, st); n != 1 {
			t.Fatalf("expected 1, got %d", n)
		}
		if got, _ := os.ReadFile(filepath.Join(root, "MAT-001.mp4")); string(got) != string(orig) {
			t.Fatalf("original damaged: %q", got)
		}
		if r, _ := st.GetOptimizerRecovery(ctx, rec.RecoveryID); r.State != "rolled_back" {
			t.Fatalf("expected rolled_back, got %q", r.State)
		}
	})

	// 2. Both original AND recovery contain identical verified original (e.g. crash between hard-link and unlink).
	t.Run("both_orig_and_recovery_verified_duplicate", func(t *testing.T) {
		st, _ := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), nil)
		defer st.Close()
		root := t.TempDir()
		orig := []byte("DUPLICATE-VERIFIED-ORIG")
		lib, mid, mf := seedOptimizerWork(t, st, root, "MAT-002.mp4", orig)
		recDir := filepath.Join(root, ".media-recovery")
		_ = os.MkdirAll(recDir, 0o755)
		recPath := filepath.Join(recDir, "dup_MAT-002.mp4")
		_ = os.WriteFile(recPath, orig, 0o600)
		rec, _ := st.RecordOptimizerRecovery(ctx, storage.OptimizerRecovery{
			JobID: "j2", LibraryID: lib.LibraryID, MediaID: mid, OrigFileID: mf.FileID,
			OrigRootPath: root, OrigRelPath: "MAT-002.mp4", RecoveryPath: recPath,
			OrigSHA256: sha256HexBytes(orig), OrigBytes: int64(len(orig)), OrigCodec: "h264", OrigContainer: "mp4", State: "staging",
		})
		if n := RecoverInterrupted(ctx, st); n != 1 {
			t.Fatalf("expected 1, got %d", n)
		}
		if got, _ := os.ReadFile(filepath.Join(root, "MAT-002.mp4")); string(got) != string(orig) {
			t.Fatalf("original missing/damaged: %q", got)
		}
		if _, err := os.Stat(recPath); !os.IsNotExist(err) {
			t.Fatalf("expected duplicate recovery cleaned after verifying original, err=%v", err)
		}
		if r, _ := st.GetOptimizerRecovery(ctx, rec.RecoveryID); r.State != "rolled_back" {
			t.Fatalf("expected rolled_back, got %q", r.State)
		}
	})

	// 3. orig_moved, distinct extension (.mp4 -> .mkv), AV1 published, DB NOT updated -> restores orig & cleans uncommitted AV1.
	t.Run("orig_moved_distinct_ext_av1_published_db_uncommitted", func(t *testing.T) {
		st, _ := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), nil)
		defer st.Close()
		root := t.TempDir()
		orig := []byte("DISTINCT-ORIG-MP4-BYTES")
		av1 := []byte("DISTINCT-AV1-MKV")
		lib, mid, mf := seedOptimizerWork(t, st, root, "MAT-003.mp4", orig)
		recDir := filepath.Join(root, ".media-recovery")
		_ = os.MkdirAll(recDir, 0o755)
		recPath := filepath.Join(recDir, "r3_MAT-003.mp4")
		_ = os.Rename(filepath.Join(root, "MAT-003.mp4"), recPath)
		_ = os.WriteFile(filepath.Join(root, "MAT-003.mkv"), av1, 0o600)
		rec, _ := st.RecordOptimizerRecovery(ctx, storage.OptimizerRecovery{
			JobID: "j3", LibraryID: lib.LibraryID, MediaID: mid, OrigFileID: mf.FileID,
			OrigRootPath: root, OrigRelPath: "MAT-003.mp4", RecoveryPath: recPath,
			OrigSHA256: sha256HexBytes(orig), OrigBytes: int64(len(orig)), OrigCodec: "h264", OrigContainer: "mp4",
			ReplacedRelPath: "MAT-003.mkv", ReplacedSHA256: sha256HexBytes(av1), ReplacedBytes: int64(len(av1)),
			State: "orig_moved",
		})
		if n := RecoverInterrupted(ctx, st); n != 1 {
			t.Fatalf("expected 1, got %d", n)
		}
		if got, _ := os.ReadFile(filepath.Join(root, "MAT-003.mp4")); string(got) != string(orig) {
			t.Fatalf("original not restored: %q", got)
		}
		if _, err := os.Stat(filepath.Join(root, "MAT-003.mkv")); !os.IsNotExist(err) {
			t.Fatalf("uncommitted verified AV1 copy not cleaned: err=%v", err)
		}
		if r, _ := st.GetOptimizerRecovery(ctx, rec.RecoveryID); r.State != "rolled_back" {
			t.Fatalf("expected rolled_back, got %q", r.State)
		}
	})

	// 4. orig_moved, same extension (.mkv -> .mkv), AV1 published, DB NOT updated -> safely rolls back original!
	t.Run("orig_moved_same_ext_av1_published_db_uncommitted", func(t *testing.T) {
		st, _ := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), nil)
		defer st.Close()
		root := t.TempDir()
		orig := []byte("SAME-EXT-ORIG-MKV-BYTES")
		av1 := []byte("SAME-EXT-AV1-MKV")
		lib, mid, mf := seedOptimizerWork(t, st, root, "MAT-004.mkv", orig)
		recDir := filepath.Join(root, ".media-recovery")
		_ = os.MkdirAll(recDir, 0o755)
		recPath := filepath.Join(recDir, "r4_MAT-004.mkv")
		_ = os.Rename(filepath.Join(root, "MAT-004.mkv"), recPath)
		_ = os.WriteFile(filepath.Join(root, "MAT-004.mkv"), av1, 0o600)
		rec, _ := st.RecordOptimizerRecovery(ctx, storage.OptimizerRecovery{
			JobID: "j4", LibraryID: lib.LibraryID, MediaID: mid, OrigFileID: mf.FileID,
			OrigRootPath: root, OrigRelPath: "MAT-004.mkv", RecoveryPath: recPath,
			OrigSHA256: sha256HexBytes(orig), OrigBytes: int64(len(orig)), OrigCodec: "h264", OrigContainer: "mkv",
			ReplacedRelPath: "MAT-004.mkv", ReplacedSHA256: sha256HexBytes(av1), ReplacedBytes: int64(len(av1)),
			State: "orig_moved",
		})
		if n := RecoverInterrupted(ctx, st); n != 1 {
			t.Fatalf("expected 1, got %d", n)
		}
		if got, _ := os.ReadFile(filepath.Join(root, "MAT-004.mkv")); string(got) != string(orig) {
			t.Fatalf("same-ext original not restored: %q", got)
		}
		if r, _ := st.GetOptimizerRecovery(ctx, rec.RecoveryID); r.State != "rolled_back" {
			t.Fatalf("expected rolled_back, got %q", r.State)
		}
	})

	// 5. orig_moved, DB already updated to AV1 & AV1 file matches ReplacedSHA256 -> forward-completes to committed!
	t.Run("orig_moved_db_already_committed_forward_completes", func(t *testing.T) {
		st, _ := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), nil)
		defer st.Close()
		root := t.TempDir()
		orig := []byte("COMMITTED-ORIG-MP4-BYTES")
		av1 := []byte("COMMITTED-AV1-MKV")
		lib, mid, mf := seedOptimizerWork(t, st, root, "MAT-005.mp4", orig)
		recDir := filepath.Join(root, ".media-recovery")
		_ = os.MkdirAll(recDir, 0o755)
		recPath := filepath.Join(recDir, "r5_MAT-005.mp4")
		_ = os.Rename(filepath.Join(root, "MAT-005.mp4"), recPath)
		_ = os.WriteFile(filepath.Join(root, "MAT-005.mkv"), av1, 0o600)
		av1SHA := sha256HexBytes(av1)
		_ = st.UpdateMediaFileAfterAV1Full(ctx, mf.FileID, "MAT-005.mkv", "mkv", "av1", int64(len(av1)), 12345, av1SHA, identity.FileRoleAV1Derivative, mf.FileID)
		rec, _ := st.RecordOptimizerRecovery(ctx, storage.OptimizerRecovery{
			JobID: "j5", LibraryID: lib.LibraryID, MediaID: mid, OrigFileID: mf.FileID,
			OrigRootPath: root, OrigRelPath: "MAT-005.mp4", RecoveryPath: recPath,
			OrigSHA256: sha256HexBytes(orig), OrigBytes: int64(len(orig)), OrigCodec: "h264", OrigContainer: "mp4",
			ReplacedRelPath: "MAT-005.mkv", ReplacedSHA256: av1SHA, ReplacedBytes: int64(len(av1)),
			State: "orig_moved",
		})
		if n := RecoverInterrupted(ctx, st); n != 1 {
			t.Fatalf("expected 1, got %d", n)
		}
		if r, _ := st.GetOptimizerRecovery(ctx, rec.RecoveryID); r.State != "committed" {
			t.Fatalf("expected forward-completed state=committed, got %q", r.State)
		}
		if got, _ := os.ReadFile(filepath.Join(root, "MAT-005.mkv")); string(got) != string(av1) {
			t.Fatalf("committed AV1 was altered: %q", got)
		}
		if got, _ := os.ReadFile(recPath); string(got) != string(orig) {
			t.Fatalf("recovery original was removed during forward-complete: %q", got)
		}
	})

	// 6. Recovery file corrupted / modified -> NEVER deleted, marks needs_attention.
	t.Run("recovery_modified_never_deleted", func(t *testing.T) {
		st, _ := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), nil)
		defer st.Close()
		root := t.TempDir()
		orig := []byte("INTACT-ORIG-BYTES")
		lib, mid, mf := seedOptimizerWork(t, st, root, "MAT-006.mp4", orig)
		recDir := filepath.Join(root, ".media-recovery")
		_ = os.MkdirAll(recDir, 0o755)
		recPath := filepath.Join(recDir, "r6_MAT-006.mp4")
		corrupt := []byte("MODIFIED-RECOVERY-KEEP-ME")
		_ = os.WriteFile(recPath, corrupt, 0o600)
		rec, _ := st.RecordOptimizerRecovery(ctx, storage.OptimizerRecovery{
			JobID: "j6", LibraryID: lib.LibraryID, MediaID: mid, OrigFileID: mf.FileID,
			OrigRootPath: root, OrigRelPath: "MAT-006.mp4", RecoveryPath: recPath,
			OrigSHA256: sha256HexBytes(orig), OrigBytes: int64(len(orig)), OrigCodec: "h264", OrigContainer: "mp4",
			State: "staging",
		})
		_ = RecoverInterrupted(ctx, st)
		if got, err := os.ReadFile(recPath); err != nil || string(got) != string(corrupt) {
			t.Fatalf("modified recovery file was deleted or altered: err=%v got=%q", err, got)
		}
		if r, _ := st.GetOptimizerRecovery(ctx, rec.RecoveryID); r.State != "needs_attention" {
			t.Fatalf("expected needs_attention, got %q", r.State)
		}
	})

	// 7. External drive offline -> skips cleanly without state loss; recovers when drive returns!
	t.Run("offline_volume_skips_until_remount", func(t *testing.T) {
		st, _ := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), nil)
		defer st.Close()
		offlineRoot := filepath.Join(t.TempDir(), "unmounted-drive")
		lib, _ := st.CreateLibrary(ctx, storage.Library{Name: "Ext", Roots: []string{offlineRoot}})
		mid, _ := identity.MediaIDForCode("std", "OFF-001")
		_, _ = st.UpsertWork(ctx, storage.WorkMetadataUpdate{MediaID: mid, Namespace: "std", Code: "OFF-001", Source: storage.SourceUser})
		ed, _ := st.AddEdition(ctx, identity.Edition{MediaID: mid, Label: "Original", DurationMs: 1000})
		orig := []byte("EXTERNAL-DRIVE-ORIG")
		mf, _ := st.AddMediaFile(ctx, identity.MediaFile{MediaID: mid, EditionID: ed.EditionID, LibraryID: lib.LibraryID, RootPath: offlineRoot, RelPath: "OFF-001.mp4", ContentHash: sha256HexBytes(orig), SizeBytes: int64(len(orig)), Available: true})
		recPath := filepath.Join(offlineRoot, ".media-recovery", "off_OFF-001.mp4")
		rec, _ := st.RecordOptimizerRecovery(ctx, storage.OptimizerRecovery{
			JobID: "j7", LibraryID: lib.LibraryID, MediaID: mid, OrigFileID: mf.FileID,
			OrigRootPath: offlineRoot, OrigRelPath: "OFF-001.mp4", RecoveryPath: recPath,
			OrigSHA256: sha256HexBytes(orig), OrigBytes: int64(len(orig)), OrigCodec: "h264", OrigContainer: "mp4",
			State: "staging",
		})
		if n := RecoverInterrupted(ctx, st); n != 0 {
			t.Fatalf("offline volume expected 0 recoveries, got %d", n)
		}
		if r, _ := st.GetOptimizerRecovery(ctx, rec.RecoveryID); r.State != "staging" {
			t.Fatalf("offline volume changed state prematurely to %q", r.State)
		}
		// Now "remount" the drive with original in recovery area.
		_ = os.MkdirAll(filepath.Dir(recPath), 0o755)
		_ = os.WriteFile(recPath, orig, 0o600)
		if n := RecoverInterrupted(ctx, st); n != 1 {
			t.Fatalf("after remount expected 1 recovery, got %d", n)
		}
		if got, _ := os.ReadFile(filepath.Join(offlineRoot, "OFF-001.mp4")); string(got) != string(orig) {
			t.Fatalf("original not restored after remount: %q", got)
		}
	})

	// 8. Read-only destination directory -> preserves recovery file & retries cleanly once writable!
	if runtime.GOOS != "windows" && os.Geteuid() != 0 {
		t.Run("readonly_dir_preserves_recovery_until_writable", func(t *testing.T) {
			st, _ := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), nil)
			defer st.Close()
			root := t.TempDir()
			sub := filepath.Join(root, "ro")
			_ = os.MkdirAll(sub, 0o755)
			orig := []byte("READONLY-DIR-ORIG")
			lib, mid, mf := seedOptimizerWork(t, st, root, "ro/MAT-008.mp4", orig)
			recDir := filepath.Join(root, ".media-recovery")
			_ = os.MkdirAll(recDir, 0o755)
			recPath := filepath.Join(recDir, "r8_MAT-008.mp4")
			_ = os.Rename(filepath.Join(root, "ro", "MAT-008.mp4"), recPath)
			rec, _ := st.RecordOptimizerRecovery(ctx, storage.OptimizerRecovery{
				JobID: "j8", LibraryID: lib.LibraryID, MediaID: mid, OrigFileID: mf.FileID,
				OrigRootPath: root, OrigRelPath: "ro/MAT-008.mp4", RecoveryPath: recPath,
				OrigSHA256: sha256HexBytes(orig), OrigBytes: int64(len(orig)), OrigCodec: "h264", OrigContainer: "mp4",
				State: "staging",
			})
			_ = os.Chmod(sub, 0o555)
			t.Cleanup(func() { _ = os.Chmod(sub, 0o755) })

			if n := RecoverInterrupted(ctx, st); n != 0 {
				t.Fatalf("read-only dir should not claim recovered, got %d", n)
			}
			if got, err := os.ReadFile(recPath); err != nil || string(got) != string(orig) {
				t.Fatalf("recovery file lost during read-only failure: err=%v", err)
			}
			if r, _ := st.GetOptimizerRecovery(ctx, rec.RecoveryID); r.State != "staging" {
				t.Fatalf("state should remain staging on read-only failure, got %q", r.State)
			}
			// Restore write permission -> recovery succeeds cleanly!
			_ = os.Chmod(sub, 0o755)
			if n := RecoverInterrupted(ctx, st); n != 1 {
				t.Fatalf("expected recovery after restoring write perm, got %d", n)
			}
			if got, _ := os.ReadFile(filepath.Join(root, "ro", "MAT-008.mp4")); string(got) != string(orig) {
				t.Fatalf("restored bytes mismatch: %q", got)
			}
		})
	}
}
