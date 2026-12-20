package optimizer

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/probe"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

type stubFullVerifierRunner struct {
	stubRunner
	ver        OutputVerification
	verFullErr error
	onEncode   func(srcPath string)
}

func (s stubFullVerifierRunner) FullEncode(ctx context.Context, srcPath, dstPath, encoder, profile string) error {
	if s.onEncode != nil {
		s.onEncode(srcPath)
	}
	return s.stubRunner.FullEncode(ctx, srcPath, dstPath, encoder, profile)
}

func (s stubFullVerifierRunner) VerifyFullOutput(_ context.Context, _, _, _ string) (OutputVerification, error) {
	return s.ver, s.verFullErr
}

func TestReplaceRefusesToOverwritePreExistingSiblingMKV(t *testing.T) {
	ctx := context.Background()
	st, err := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	root := t.TempDir()
	origMP4 := []byte("ORIGINAL-MP4-DATA-0123456789-0123456789-0123456789")
	lib, mid, mf := seedOptimizerWork(t, st, root, "OPT-101.mp4", origMP4)

	siblingMKV := filepath.Join(root, "OPT-101.mkv")
	keepMKV := []byte("UNRELATED-PREEXISTING-MKV-DO-NOT-TOUCH")
	if err := os.WriteFile(siblingMKV, keepMKV, 0o600); err != nil {
		t.Fatal(err)
	}

	pol := storage.DefaultOptimizerPolicy(lib.LibraryID)
	pol.Enabled = true
	_, err = OptimizeFile(ctx, st, stubRunner{
		trial:    TrialResult{Encoder: "libsvtav1", QualityMetric: "vmaf", QualityScore: 98, EstSavingsPct: 60},
		outBytes: []byte("SMALL-AV1"),
	}, pol, mf, mid, "libsvtav1")
	if err == nil {
		t.Fatal("expected Replace to refuse overwriting pre-existing sibling MKV")
	}
	gotMKV, _ := os.ReadFile(siblingMKV)
	gotMP4, _ := os.ReadFile(filepath.Join(root, "OPT-101.mp4"))
	if string(gotMKV) != string(keepMKV) {
		t.Fatalf("pre-existing sibling MKV was overwritten: got %q", gotMKV)
	}
	if string(gotMP4) != string(origMP4) {
		t.Fatalf("original MP4 was modified: got %q", gotMP4)
	}
}

func TestRestoreRefusesModifiedReplacementAndOccupiedOriginal(t *testing.T) {
	ctx := context.Background()
	st, err := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	root := t.TempDir()
	origMP4 := []byte("ORIGINAL-MP4-DATA-0123456789-0123456789-0123456789")
	lib, mid, mf := seedOptimizerWork(t, st, root, "OPT-101.mp4", origMP4)
	pol := storage.DefaultOptimizerPolicy(lib.LibraryID)
	pol.Enabled = true

	av1Bytes := []byte("SMALL-AV1-OK")
	job, err := OptimizeFile(ctx, st, stubRunner{
		trial:    TrialResult{Encoder: "libsvtav1", QualityMetric: "vmaf", QualityScore: 98, EstSavingsPct: 70},
		outBytes: av1Bytes,
	}, pol, mf, mid, "libsvtav1")
	if err != nil || job.Stage != "completed" {
		t.Fatalf("OptimizeFile: %+v err=%v", job, err)
	}

	mkvPath := filepath.Join(root, "OPT-101.mkv")
	mp4Path := filepath.Join(root, "OPT-101.mp4")

	// 1. Overwrite both paths with unrelated bytes -> RestoreOriginal MUST fail and leave both intact.
	newMKV := []byte("NEW-USER-MKV-BYTES")
	newMP4 := []byte("NEW-USER-MP4-BYTES")
	_ = os.WriteFile(mkvPath, newMKV, 0o600)
	_ = os.WriteFile(mp4Path, newMP4, 0o600)

	if err := RestoreOriginal(ctx, st, job.RecoveryID); err == nil {
		t.Fatal("expected RestoreOriginal to refuse when replacement MKV was modified")
	}
	if got, _ := os.ReadFile(mkvPath); string(got) != string(newMKV) {
		t.Fatalf("modified MKV was deleted or altered: %q", got)
	}
	if got, _ := os.ReadFile(mp4Path); string(got) != string(newMP4) {
		t.Fatalf("newly appeared MP4 was overwritten: %q", got)
	}

	// 2. Restore original AV1 MKV bytes, keep unrelated MP4 -> must still refuse.
	_ = os.WriteFile(mkvPath, av1Bytes, 0o600)
	if err := RestoreOriginal(ctx, st, job.RecoveryID); err == nil {
		t.Fatal("expected RestoreOriginal to refuse when original MP4 path is occupied")
	}
	if got, _ := os.ReadFile(mp4Path); string(got) != string(newMP4) {
		t.Fatalf("occupied MP4 was overwritten: %q", got)
	}

	// 3. Remove unrelated MP4 -> RestoreOriginal now succeeds cleanly.
	_ = os.Remove(mp4Path)
	if err := RestoreOriginal(ctx, st, job.RecoveryID); err != nil {
		t.Fatalf("RestoreOriginal after clearing conflict: %v", err)
	}
	if got, _ := os.ReadFile(mp4Path); string(got) != string(origMP4) {
		t.Fatalf("restored MP4 mismatch: %q", got)
	}
	if _, err := os.Stat(mkvPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected verified superseded AV1 MKV removed, err=%v", err)
	}
}

func TestActualFullOutputSavingsQualityAndSourceMutation(t *testing.T) {
	ctx := context.Background()
	st, err := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	root := t.TempDir()
	orig := make([]byte, 100)
	for i := range orig {
		orig[i] = byte('A' + (i % 26))
	}
	lib, mid, mf := seedOptimizerWork(t, st, root, "OPT-101.mp4", orig)
	pol := storage.DefaultOptimizerPolicy(lib.LibraryID)
	pol.Enabled = true
	pol.MinSavingsPct = 20

	// 1. Trial estimates 50%, actual output is 95 bytes (5% savings) -> skipped!
	j1, err := OptimizeFile(ctx, st, stubRunner{
		trial:    TrialResult{Encoder: "libsvtav1", QualityMetric: "vmaf", QualityScore: 98, EstSavingsPct: 50},
		outBytes: make([]byte, 95),
	}, pol, mf, mid, "libsvtav1")
	if err != nil || j1.Stage != "skipped" {
		t.Fatalf("expected skipped for low actual savings, got stage=%s err=%v", j1.Stage, err)
	}

	// 2. Full-output quality/track verifier rejects output -> skipped!
	j2, err := OptimizeFile(ctx, st, stubFullVerifierRunner{
		stubRunner: stubRunner{
			trial:    TrialResult{Encoder: "libsvtav1", QualityMetric: "vmaf", QualityScore: 98, EstSavingsPct: 60},
			outBytes: make([]byte, 40),
		},
		ver: OutputVerification{Metric: "vmaf", AvgScore: 92.0, MinScore: 88.0, Passed: false, Reason: "dropped below gate"},
	}, pol, mf, mid, "libsvtav1")
	if err != nil || j2.Stage != "skipped" {
		t.Fatalf("expected skipped for failed full-output verification, got stage=%s err=%v", j2.Stage, err)
	}

	// 3. Source mutated mid-encode -> failed safely without moving modified file.
	modified := []byte("MODIFIED-DURING-ENCODE-KEEP-ME")
	j3, err := OptimizeFile(ctx, st, stubFullVerifierRunner{
		stubRunner: stubRunner{
			trial:    TrialResult{Encoder: "libsvtav1", QualityMetric: "vmaf", QualityScore: 98, EstSavingsPct: 60},
			outBytes: make([]byte, 40),
		},
		ver: OutputVerification{Metric: "vmaf", AvgScore: 98.5, MinScore: 98.0, Passed: true},
		onEncode: func(srcPath string) {
			_ = os.WriteFile(srcPath, modified, 0o600)
		},
	}, pol, mf, mid, "libsvtav1")
	if err == nil || j3.Stage != "failed" {
		t.Fatalf("expected failure on mid-encode source mutation, got stage=%s err=%v", j3.Stage, err)
	}
	if got, _ := os.ReadFile(filepath.Join(root, "OPT-101.mp4")); string(got) != string(modified) {
		t.Fatalf("modified source was altered: %q", got)
	}
}

func TestSameExtensionReplaceAndCrashRecovery(t *testing.T) {
	ctx := context.Background()
	st, err := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	root := t.TempDir()
	orig := []byte("ORIGINAL-MKV-CONTENT-0123456789-0123456789-0123456789")
	lib, mid, mf := seedOptimizerWork(t, st, root, "OPT-101.mkv", orig)
	pol := storage.DefaultOptimizerPolicy(lib.LibraryID)
	pol.Enabled = true

	job, err := OptimizeFile(ctx, st, stubRunner{
		trial:    TrialResult{Encoder: "libsvtav1", QualityMetric: "vmaf", QualityScore: 98, EstSavingsPct: 70},
		outBytes: []byte("TINY-AV1"),
	}, pol, mf, mid, "libsvtav1")
	if err != nil || job.Stage != "completed" {
		t.Fatalf("same-ext OptimizeFile: %+v err=%v", job, err)
	}
	if err := RestoreOriginal(ctx, st, job.RecoveryID); err != nil {
		t.Fatalf("same-ext RestoreOriginal: %v", err)
	}
	if got, _ := os.ReadFile(filepath.Join(root, "OPT-101.mkv")); string(got) != string(orig) {
		t.Fatalf("same-ext restored mismatch: %q", got)
	}

	// Simulate crash in "orig_moved" state and verify RecoverInterrupted restores original.
	recDir := filepath.Join(root, ".media-recovery")
	_ = os.MkdirAll(recDir, 0o755)
	recPath := filepath.Join(recDir, "crash_OPT-101.mkv")
	_ = os.Rename(filepath.Join(root, "OPT-101.mkv"), recPath)
	sha, _ := probe.HashFile(ctx, recPath)
	_, err = st.RecordOptimizerRecovery(ctx, storage.OptimizerRecovery{
		JobID: "crashjob", LibraryID: lib.LibraryID, MediaID: mid, OrigFileID: mf.FileID,
		OrigRootPath: root, OrigRelPath: "OPT-101.mkv", RecoveryPath: recPath,
		OrigSHA256: sha, OrigBytes: int64(len(orig)), OrigCodec: "h264", State: "orig_moved",
	})
	if err != nil {
		t.Fatal(err)
	}
	if n := RecoverInterrupted(ctx, st); n != 1 {
		t.Fatalf("expected RecoverInterrupted=1, got %d", n)
	}
	if got, _ := os.ReadFile(filepath.Join(root, "OPT-101.mkv")); string(got) != string(orig) {
		t.Fatalf("crash recovery did not restore original: %q", got)
	}
}
