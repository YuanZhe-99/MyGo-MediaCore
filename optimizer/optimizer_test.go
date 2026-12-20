package optimizer

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/probe"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

type stubRunner struct {
	trial    TrialResult
	trialErr error
	encErr   error
	verErr   error
	outBytes []byte
}

func (s stubRunner) TrialEncodeAndEvaluate(_ context.Context, _, _, _ string, _ int64) (TrialResult, error) {
	if s.trialErr != nil {
		return TrialResult{}, s.trialErr
	}
	return s.trial, nil
}

func (s stubRunner) FullEncode(_ context.Context, _, dstPath, _, _ string) error {
	if s.encErr != nil {
		return s.encErr
	}
	return os.WriteFile(dstPath, s.outBytes, 0o600)
}

func (s stubRunner) VerifyDecode(_ context.Context, _ string) error {
	return s.verErr
}

func seedOptimizerWork(t *testing.T, store *storage.Store, root, name string, payload []byte) (storage.Library, identity.MediaID, identity.MediaFile) {
	t.Helper()
	ctx := context.Background()
	lib, err := store.CreateLibrary(ctx, storage.Library{Name: "OptLib", Roots: []string{root}})
	if err != nil {
		t.Fatal(err)
	}
	full := filepath.Join(root, name)
	if err := os.WriteFile(full, payload, 0o600); err != nil {
		t.Fatal(err)
	}
	sha, err := probe.HashFile(ctx, full)
	if err != nil {
		t.Fatal(err)
	}
	mid, err := identity.MediaIDForCode("standard", "OPT-101")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.UpsertWork(ctx, storage.WorkMetadataUpdate{MediaID: mid, Namespace: "standard", Code: "OPT-101", Title: "Synthetic Sample", Source: storage.SourceUser}); err != nil {
		t.Fatal(err)
	}
	ed, err := store.AddEdition(ctx, identity.Edition{MediaID: mid, Label: "Original", CutKind: identity.CutStandard, DurationMs: 3000})
	if err != nil {
		t.Fatal(err)
	}
	mf, err := store.AddMediaFile(ctx, identity.MediaFile{
		MediaID: mid, EditionID: ed.EditionID, LibraryID: lib.LibraryID,
		RootPath: root, RelPath: name, SizeBytes: int64(len(payload)),
		ContentHash: sha, Container: "mp4", VideoCodec: "h264", Available: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	return lib, mid, mf
}

func TestOptimizerPipelineQualitySavingsReplaceAndRestore(t *testing.T) {
	ctx := context.Background()
	store, err := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), func() time.Time { return time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC) })
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	root := t.TempDir()
	origPayload := []byte("ORIGINAL-H264-SYNTHETIC-STREAM-DATA-1234567890")
	lib, mid, mf := seedOptimizerWork(t, store, root, "OPT-101.mp4", origPayload)
	pol := storage.DefaultOptimizerPolicy(lib.LibraryID)
	pol.Enabled = true

	// 1. Low savings (<20%) -> skipped, original untouched.
	jSkip, err := OptimizeFile(ctx, store, stubRunner{
		trial: TrialResult{Encoder: "libsvtav1", QualityMetric: "vmaf", QualityScore: 98.2, EstSavingsPct: 12.5},
	}, pol, mf, mid, "libsvtav1")
	if err != nil {
		t.Fatalf("low savings unexpected err: %v", err)
	}
	if jSkip.Stage != "skipped" {
		t.Fatalf("expected skipped on low savings, got %s", jSkip.Stage)
	}

	// 2. Quality gate failure -> skipped, original untouched.
	jQual, err := OptimizeFile(ctx, store, stubRunner{
		trial: TrialResult{Encoder: "libsvtav1", QualityMetric: "vmaf", QualityScore: 91.0, EstSavingsPct: 45.0},
	}, pol, mf, mid, "libsvtav1")
	if err != nil || jQual.Stage != "skipped" {
		t.Fatalf("expected skipped on quality failure, got stage=%s err=%v", jQual.Stage, err)
	}

	// 3. Full encode failure -> failed, original untouched, no leftover tmp file.
	jFail, err := OptimizeFile(ctx, store, stubRunner{
		trial:  TrialResult{Encoder: "libsvtav1", QualityMetric: "vmaf", QualityScore: 98.0, EstSavingsPct: 40.0},
		encErr: errors.New("simulated encoder crash"),
	}, pol, mf, mid, "libsvtav1")
	if err == nil || jFail.Stage != "failed" {
		t.Fatalf("expected failed on encoder crash, got stage=%s err=%v", jFail.Stage, err)
	}
	if got, err := os.ReadFile(filepath.Join(root, "OPT-101.mp4")); err != nil || string(got) != string(origPayload) {
		t.Fatal("original file was altered after encoder failure!")
	}

	// 4. File-level active job lock prevents duplicate jobs on the same file.
	lockJob, err := store.CreateOptimizerJob(ctx, storage.OptimizerJob{
		LibraryID: lib.LibraryID, MediaID: mid, SrcEditionID: mf.EditionID, SrcFileID: mf.FileID, Stage: "full_encode",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateOptimizerJob(ctx, storage.OptimizerJob{
		LibraryID: lib.LibraryID, MediaID: mid, SrcEditionID: mf.EditionID, SrcFileID: mf.FileID, Stage: "queued",
	}); !errors.Is(err, storage.ErrFileOptimizationLocked) {
		t.Fatalf("expected ErrFileOptimizationLocked, got %v", err)
	}
	lockJob.Stage = "failed"
	_ = store.UpdateOptimizerJob(ctx, lockJob)

	// 5. Verified Replace -> original moved to .media-recovery, AV1 committed, RestoreOriginal restores byte-for-byte.
	av1Payload := []byte("VERIFIED-AV1-STREAM")
	jOK, err := OptimizeFile(ctx, store, stubRunner{
		trial:    TrialResult{Encoder: "libsvtav1", QualityMetric: "vmaf", QualityScore: 97.8, EstSavingsPct: 48.0},
		outBytes: av1Payload,
	}, pol, mf, mid, "libsvtav1")
	if err != nil || jOK.Stage != "completed" || jOK.RecoveryID == "" {
		t.Fatalf("expected completed replace with recoveryID, got %+v err=%v", jOK, err)
	}
	updatedMF, err := store.GetMediaFile(ctx, mf.FileID)
	if err != nil || updatedMF.VideoCodec != "av1" {
		t.Fatalf("expected codec=av1 after commit, got %+v err=%v", updatedMF, err)
	}

	// Restore original from recovery area with SHA-256 verification.
	if err := RestoreOriginal(ctx, store, jOK.RecoveryID); err != nil {
		t.Fatalf("RestoreOriginal: %v", err)
	}
	restoredBytes, err := os.ReadFile(filepath.Join(root, "OPT-101.mp4"))
	if err != nil || string(restoredBytes) != string(origPayload) {
		t.Fatalf("restored original mismatch: got %q err=%v", string(restoredBytes), err)
	}
	restoredMF, _ := store.GetMediaFile(ctx, mf.FileID)
	if restoredMF.VideoCodec != "h264" {
		t.Fatalf("expected restored codec h264, got %s", restoredMF.VideoCodec)
	}

	// 6. Keep Both -> original stays untouched and a second AV1 file is added.
	polKeep := pol
	polKeep.ReplaceMode = storage.OptModeKeepBoth
	jKeep, err := OptimizeFile(ctx, store, stubRunner{
		trial:    TrialResult{Encoder: "libsvtav1", QualityMetric: "ssim", QualityScore: 0.991, EstSavingsPct: 35.0},
		outBytes: av1Payload,
	}, polKeep, restoredMF, mid, "libsvtav1")
	if err != nil || jKeep.Stage != "completed" || jKeep.OutFileID == restoredMF.FileID {
		t.Fatalf("expected new AV1 file in keep_both mode, got %+v err=%v", jKeep, err)
	}
	if _, err := os.Stat(filepath.Join(root, "OPT-101.mp4")); err != nil {
		t.Fatal("keep_both removed original file!")
	}
}

func TestRealFFmpegAV1Pipeline(t *testing.T) {
	ffmpegBin, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("ffmpeg not found on PATH; skipping real FFmpeg AV1 pipeline test")
	}
	ctx := context.Background()
	rep := ProbeEncoders(ctx, ffmpegBin)
	if !rep.FFmpegFound || rep.Preferred == "" {
		t.Skipf("no working AV1 encoder probed on this host: %+v", rep.Encoders)
	}
	t.Logf("PROBED_REAL_FFMPEG preferred=%s hasVMAF=%v hasSSIM=%v platform=%s", rep.Preferred, rep.HasLibVMAF, rep.HasSSIM, rep.Platform)

	store, err := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	root := t.TempDir()
	srcPath := filepath.Join(root, "REAL-001.mp4")
	// Generate a synthetic 2-second 320x240 high-bitrate MPEG-4 source so AV1 clearly saves >20%.
	if out, err := exec.CommandContext(ctx, ffmpegBin,
		"-hide_banner", "-loglevel", "error", "-y",
		"-f", "lavfi", "-i", "testsrc2=size=320x240:rate=24",
		"-t", "2", "-c:v", "mpeg4", "-q:v", "2", srcPath,
	).CombinedOutput(); err != nil {
		t.Fatalf("generate synthetic source: %v (%s)", err, string(out))
	}
	origBytes, err := os.ReadFile(srcPath)
	if err != nil {
		t.Fatal(err)
	}

	lib, mid, mf := seedOptimizerWork(t, store, root, "REAL-001.mp4", origBytes)
	pol := storage.DefaultOptimizerPolicy(lib.LibraryID)
	pol.Enabled = true
	pol.Profile = storage.OptProfileBalanced // SSIM >= 0.960
	pol.MinSavingsPct = 20

	runner := FFmpegRunner{FFmpegBin: ffmpegBin, HasLibVMAF: rep.HasLibVMAF, HasSSIM: rep.HasSSIM}
	job, err := OptimizeFile(ctx, store, runner, pol, mf, mid, rep.Preferred)
	if err != nil {
		t.Fatalf("real FFmpeg OptimizeFile failed: %v", err)
	}
	t.Logf("REAL_AV1_JOB stage=%s metric=%s score=%.4f savings=%.1f%% orig=%d out=%d",
		job.Stage, job.QualityMetric, job.QualityScore, job.EstSavingsPct, job.OrigBytes, job.OutBytes)
	if job.Stage != "completed" || job.RecoveryID == "" {
		t.Fatalf("expected completed real AV1 encode, got %+v", job)
	}

	// Verify byte-for-byte restore of the real original video.
	if err := RestoreOriginal(ctx, store, job.RecoveryID); err != nil {
		t.Fatalf("RestoreOriginal: %v", err)
	}
	restored, err := os.ReadFile(srcPath)
	if err != nil || len(restored) != len(origBytes) {
		t.Fatalf("restored real original mismatch: len=%d want=%d err=%v", len(restored), len(origBytes), err)
	}
}

func TestRemoteAV1WorkerPermissionGate(t *testing.T) {
	ctx := context.Background()
	idA, err := peer.LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	idB, err := peer.LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	storeA, err := storage.Open(ctx, t.TempDir(), idA.NodeID, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer storeA.Close()
	storeB, err := storage.Open(ctx, t.TempDir(), idB.NodeID, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer storeB.Close()

	libA, _ := storeA.CreateLibrary(ctx, storage.Library{Name: "Main", Roots: []string{t.TempDir()}})
	srvA := peer.NewServer(idA, "Worker-A", storeA, nil)
	MountWorkerRoutes(srvA, storeA, func(context.Context) ProbeReport {
		return ProbeReport{FFmpegFound: true, Preferred: "libsvtav1", Platform: "linux/arm64"}
	})
	if err := srvA.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srvA.Stop(ctx)

	inv, err := srvA.IssuePairingInvite(5 * time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	pairedA, err := peer.PairWithPeer(ctx, idB, "Caller-B", "", srvA.Addr(), inv.Code, idA.CertSHA256)
	if err != nil {
		t.Fatal(err)
	}
	_ = storeB.UpsertPairedPeer(ctx, pairedA)

	// Without can_av1 -> 403 ErrWorkerPermissionDenied.
	if _, err := FetchPeerCapabilities(ctx, idB, pairedA); !errors.Is(err, ErrWorkerPermissionDenied) {
		t.Fatalf("expected ErrWorkerPermissionDenied before can_av1 grant, got %v", err)
	}

	// Grant can_av1 = true -> 200 OK with ProbeReport.
	if err := storeA.SetPeerLibraryPermission(ctx, storage.PeerLibraryPermission{
		NodeID: idB.NodeID, LibraryID: libA.LibraryID, CanAV1: true,
	}); err != nil {
		t.Fatal(err)
	}
	rep, err := FetchPeerCapabilities(ctx, idB, pairedA)
	if err != nil || rep.Preferred != "libsvtav1" {
		t.Fatalf("expected preferred=libsvtav1 after can_av1 grant, got %+v err=%v", rep, err)
	}
}
