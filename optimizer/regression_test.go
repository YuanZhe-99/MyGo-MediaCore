package optimizer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/probe"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

func TestOptimizeSkipsAV01CaseInsensitive(t *testing.T) {
	ctx := context.Background()
	st, err := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	root := t.TempDir()
	lib, mid, mf := seedOptimizerWork(t, st, root, "AV01-001.mp4", bytes.Repeat([]byte("A"), 128))
	pol := storage.DefaultOptimizerPolicy(lib.LibraryID)
	pol.Enabled = true

	for _, codec := range []string{"av1", "AV1", "av01", "AV01", " Av01 "} {
		mf.VideoCodec = codec
		if _, err := OptimizeFile(ctx, st, stubRunner{}, pol, mf, mid, "libsvtav1"); err == nil || !strings.Contains(err.Error(), "already AV1") {
			t.Fatalf("codec %q expected already AV1 error, got %v", codec, err)
		}
	}
}

func TestEncoderQualityArgsBitDepth(t *testing.T) {
	cases := []struct {
		encoder    string
		bitDepth10 bool
		wantPixFmt string
	}{
		{"av1_nvenc", false, "nv12"},
		{"av1_nvenc", true, "p010le"},
		{"av1_qsv", false, "nv12"},
		{"av1_qsv", true, "p010le"},
		{"av1_amf", false, "nv12"},
		{"av1_amf", true, "p010le"},
		{"libsvtav1", false, "yuv420p"},
		{"libsvtav1", true, "yuv420p10le"},
		{"libaom-av1", false, "yuv420p"},
		{"libaom-av1", true, "yuv420p10le"},
	}
	for _, tc := range cases {
		args := encoderQualityArgs(tc.encoder, storage.OptProfileVisualFirst, tc.bitDepth10)
		idx := slices.Index(args, "-pix_fmt")
		if idx < 0 || idx+1 >= len(args) {
			t.Fatalf("encoder=%s bitDepth10=%v missing -pix_fmt in %v", tc.encoder, tc.bitDepth10, args)
		}
		if got := args[idx+1]; got != tc.wantPixFmt {
			t.Errorf("encoder=%s bitDepth10=%v pix_fmt=%q, want %q", tc.encoder, tc.bitDepth10, got, tc.wantPixFmt)
		}
	}

	rep := ProbeReport{
		Encoders: []EncoderCapability{
			{Name: "av1_nvenc", Available: true, BitDepth10: true},
			{Name: "av1_qsv", Available: true, BitDepth10: false},
			{Name: "av1_amf", Available: false, BitDepth10: true},
		},
	}
	if !rep.EncoderBitDepth10("av1_nvenc") || rep.EncoderBitDepth10("av1_qsv") || rep.EncoderBitDepth10("av1_amf") {
		t.Fatalf("unexpected EncoderBitDepth10 results")
	}
}

type trackingRunner struct {
	trial     TrialResult
	outBytes  []byte
	fullCalls atomic.Int32
	fullDelay time.Duration
}

func (r *trackingRunner) TrialEncodeAndEvaluate(_ context.Context, _, _, _ string, _ int64) (TrialResult, error) {
	return r.trial, nil
}

func (r *trackingRunner) FullEncode(ctx context.Context, _, dstPath, _, _ string) error {
	r.fullCalls.Add(1)
	if r.fullDelay > 0 {
		select {
		case <-time.After(r.fullDelay):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return os.WriteFile(dstPath, r.outBytes, 0o600)
}

func (r *trackingRunner) VerifyDecode(_ context.Context, _ string) error { return nil }

func TestTrialGateEnforcesMinScore(t *testing.T) {
	ctx := context.Background()
	st, err := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	root := t.TempDir()
	lib, mid, mf := seedOptimizerWork(t, st, root, "MIN-001.mp4", bytes.Repeat([]byte("RAW-DATA-"), 40))
	pol := storage.DefaultOptimizerPolicy(lib.LibraryID)
	pol.Enabled = true
	pol.Profile = storage.OptProfileVisualFirst // VMAF threshold 97.0, lowMargin 2.0 -> min 95.0

	// Avg 98.0 passes, MinScore 93.0 fails -> skipped without calling FullEncode.
	rFail := &trackingRunner{
		trial:    TrialResult{Encoder: "libsvtav1", QualityMetric: "vmaf", QualityScore: 98.0, MinScore: 93.0, EstSavingsPct: 60},
		outBytes: []byte("SMALL"),
	}
	job, err := OptimizeFile(ctx, st, rFail, pol, mf, mid, "libsvtav1")
	if err != nil || job.Stage != "skipped" || rFail.fullCalls.Load() != 0 {
		t.Fatalf("expected skip on low MinScore, got stage=%s err=%v fullCalls=%d", job.Stage, err, rFail.fullCalls.Load())
	}

	// SSIM min score below 0.975-0.02=0.955 -> skipped.
	rSSIMFail := &trackingRunner{
		trial:    TrialResult{Encoder: "libsvtav1", QualityMetric: "ssim", QualityScore: 0.985, MinScore: 0.940, EstSavingsPct: 60},
		outBytes: []byte("SMALL"),
	}
	job, err = OptimizeFile(ctx, st, rSSIMFail, pol, mf, mid, "libsvtav1")
	if err != nil || job.Stage != "skipped" || rSSIMFail.fullCalls.Load() != 0 {
		t.Fatalf("expected skip on low SSIM MinScore, got stage=%s err=%v fullCalls=%d", job.Stage, err, rSSIMFail.fullCalls.Load())
	}

	// MinScore 95.5 passes -> FullEncode runs and completes.
	rPass := &trackingRunner{
		trial:    TrialResult{Encoder: "libsvtav1", QualityMetric: "vmaf", QualityScore: 98.0, MinScore: 95.5, EstSavingsPct: 60},
		outBytes: []byte("SMALL"),
	}
	pol.ReplaceMode = storage.OptModeKeepBoth
	job, err = OptimizeFile(ctx, st, rPass, pol, mf, mid, "libsvtav1")
	if err != nil || job.Stage != "completed" || rPass.fullCalls.Load() != 1 {
		t.Fatalf("expected completed on passing MinScore, got stage=%s err=%v fullCalls=%d", job.Stage, err, rPass.fullCalls.Load())
	}
}

func TestDerivedLineageSetAndClearedOnReplaceArchiveKeepBothRestore(t *testing.T) {
	ctx := context.Background()
	st, err := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	runner := stubRunner{
		trial:    TrialResult{Encoder: "libsvtav1", QualityMetric: "vmaf", QualityScore: 98.5, EstSavingsPct: 70},
		outBytes: []byte("TINY-AV1"),
	}

	// 1. Replace (distinct-ext .mp4 -> .mkv) + RestoreOriginal.
	for _, tc := range []struct {
		name string
		rel  string
	}{
		{"distinct_ext", "LIN-001.mp4"},
		{"same_ext", "LIN-002.mkv"},
	} {
		t.Run("replace_"+tc.name, func(t *testing.T) {
			root := t.TempDir()
			orig := bytes.Repeat([]byte("ORIG-BYTES-"), 30)
			lib, mid, mf := seedOptimizerWork(t, st, root, tc.rel, orig)
			origSHA, _ := probe.HashFile(ctx, filepath.Join(root, tc.rel))
			smfBefore, err := st.GetSyncMediaFile(ctx, mf.FileID)
			if err != nil || smfBefore.SyncFileID == "" {
				t.Fatalf("GetSyncMediaFile before: %+v err=%v", smfBefore, err)
			}
			pol := storage.DefaultOptimizerPolicy(lib.LibraryID)
			pol.Enabled = true
			pol.ReplaceMode = storage.OptModeReplace
			job, err := OptimizeFile(ctx, st, runner, pol, mf, mid, "libsvtav1")
			if err != nil || job.Stage != "completed" {
				t.Fatalf("OptimizeFile replace: %+v err=%v", job, err)
			}
			gotMF, _ := st.GetMediaFile(ctx, mf.FileID)
			if gotMF.DerivedFromFileID != "" {
				t.Fatalf("expected non-self-referencing DerivedFromFileID='', got %q", gotMF.DerivedFromFileID)
			}
			dSHA, dSyncID, err := st.GetMediaFileDerivedLineage(ctx, mf.FileID)
			if err != nil || !strings.EqualFold(dSHA, origSHA) || dSyncID != smfBefore.SyncFileID {
				t.Fatalf("lineage after replace = (%q, %q, %v), want (%q, %q, nil)", dSHA, dSyncID, err, origSHA, smfBefore.SyncFileID)
			}
			if err := RestoreOriginal(ctx, st, job.RecoveryID); err != nil {
				t.Fatalf("RestoreOriginal: %v", err)
			}
			dSHA, dSyncID, err = st.GetMediaFileDerivedLineage(ctx, mf.FileID)
			if err != nil || dSHA != "" || dSyncID != "" {
				t.Fatalf("lineage after restore = (%q, %q, %v), want ('', '', nil)", dSHA, dSyncID, err)
			}
		})
	}

	// 2. Archive mode.
	rootA := t.TempDir()
	libA, midA, mfA := seedOptimizerWork(t, st, rootA, "LIN-003.mp4", bytes.Repeat([]byte("ARCHIVE-"), 30))
	origSHAA, _ := probe.HashFile(ctx, filepath.Join(rootA, "LIN-003.mp4"))
	smfA, _ := st.GetSyncMediaFile(ctx, mfA.FileID)
	polA := storage.DefaultOptimizerPolicy(libA.LibraryID)
	polA.Enabled = true
	polA.ReplaceMode = storage.OptModeArchive
	if job, err := OptimizeFile(ctx, st, runner, polA, mfA, midA, "libsvtav1"); err != nil || job.Stage != "completed" {
		t.Fatalf("OptimizeFile archive: %+v err=%v", job, err)
	}
	gotMFA, _ := st.GetMediaFile(ctx, mfA.FileID)
	if gotMFA.DerivedFromFileID != "" {
		t.Fatalf("archive DerivedFromFileID = %q, want empty (no self-ref)", gotMFA.DerivedFromFileID)
	}
	dSHA, dSyncID, _ := st.GetMediaFileDerivedLineage(ctx, mfA.FileID)
	if !strings.EqualFold(dSHA, origSHAA) || dSyncID != smfA.SyncFileID {
		t.Fatalf("archive lineage = (%q, %q), want (%q, %q)", dSHA, dSyncID, origSHAA, smfA.SyncFileID)
	}

	// 3. KeepBoth mode.
	rootK := t.TempDir()
	libK, midK, mfK := seedOptimizerWork(t, st, rootK, "LIN-004.mp4", bytes.Repeat([]byte("KEEP-"), 30))
	origSHAK, _ := probe.HashFile(ctx, filepath.Join(rootK, "LIN-004.mp4"))
	smfK, _ := st.GetSyncMediaFile(ctx, mfK.FileID)
	polK := storage.DefaultOptimizerPolicy(libK.LibraryID)
	polK.Enabled = true
	polK.ReplaceMode = storage.OptModeKeepBoth
	jobK, err := OptimizeFile(ctx, st, runner, polK, mfK, midK, "libsvtav1")
	if err != nil || jobK.Stage != "completed" {
		t.Fatalf("OptimizeFile keep_both: %+v err=%v", jobK, err)
	}
	gotMFK, _ := st.GetMediaFile(ctx, jobK.OutFileID)
	if gotMFK.DerivedFromFileID != mfK.FileID {
		t.Fatalf("keep_both DerivedFromFileID = %q, want %q", gotMFK.DerivedFromFileID, mfK.FileID)
	}
	dSHA, dSyncID, _ = st.GetMediaFileDerivedLineage(ctx, jobK.OutFileID)
	if !strings.EqualFold(dSHA, origSHAK) || dSyncID != smfK.SyncFileID {
		t.Fatalf("keep_both lineage = (%q, %q), want (%q, %q)", dSHA, dSyncID, origSHAK, smfK.SyncFileID)
	}

	// 4. RecoverInterrupted rolling back a DB row pointing to replaced clears lineage.
	rootR := t.TempDir()
	origR := bytes.Repeat([]byte("RECOV-"), 30)
	libR, midR, mfR := seedOptimizerWork(t, st, rootR, "LIN-005.mp4", origR)
	origSHAR, _ := probe.HashFile(ctx, filepath.Join(rootR, "LIN-005.mp4"))
	_ = st.UpdateMediaFileAfterAV1Full(ctx, mfR.FileID, "LIN-005.mkv", "mkv", "av1", 8, 1, sha256HexBytes([]byte("av1")), identity.FileRoleAV1Derivative, "")
	_ = st.SetMediaFileDerivedLineage(ctx, mfR.FileID, origSHAR, "sync-orig")
	_, _ = st.RecordOptimizerRecovery(ctx, storage.OptimizerRecovery{
		JobID: "j-lin", LibraryID: libR.LibraryID, MediaID: midR, OrigFileID: mfR.FileID,
		OrigRootPath: rootR, OrigRelPath: "LIN-005.mp4",
		RecoveryPath: filepath.Join(rootR, ".media-recovery", "missing.mp4"),
		OrigSHA256:   origSHAR, OrigBytes: int64(len(origR)), OrigCodec: "h264", OrigContainer: "mp4",
		ReplacedRelPath: "LIN-005.mkv", ReplacedSHA256: sha256HexBytes([]byte("av1")), ReplacedBytes: 3,
		State: "staging",
	})
	if n := RecoverInterrupted(ctx, st); n != 1 {
		t.Fatalf("RecoverInterrupted = %d, want 1", n)
	}
	if s, id, _ := st.GetMediaFileDerivedLineage(ctx, mfR.FileID); s != "" || id != "" {
		t.Fatalf("RecoverInterrupted did not clear lineage: (%q, %q)", s, id)
	}
}

func TestRecoverInterruptedCleansStuckActiveJobsAndTempFiles(t *testing.T) {
	ctx := context.Background()
	st, err := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	root := t.TempDir()
	lib, mid1, mf1 := seedOptimizerWork(t, st, root, "STK-001.mp4", []byte("REAL-MEDIA-1"))
	_, mid2, mf2 := seedOptimizerWork(t, st, root, "STK-002.mp4", []byte("REAL-MEDIA-2"))
	_, mid3, mf3 := seedOptimizerWork(t, st, root, "STK-003.mp4", []byte("REAL-MEDIA-3"))
	// Ensure mf2/mf3 live in the same library for the cleanup check.
	_ = lib

	stages := []struct {
		stage string
		libID identity.LibraryID
		mid   identity.MediaID
		mf    identity.MediaFile
	}{
		{"analyzing", mf1.LibraryID, mid1, mf1},
		{"trial_encode", mf2.LibraryID, mid2, mf2},
		{"full_encode", mf3.LibraryID, mid3, mf3},
	}
	for _, s := range stages {
		if _, err := st.CreateOptimizerJob(ctx, storage.OptimizerJob{
			LibraryID: s.libID, MediaID: s.mid, SrcEditionID: s.mf.EditionID, SrcFileID: s.mf.FileID,
			Stage: s.stage, OrigBytes: 12,
		}); err != nil {
			t.Fatalf("CreateOptimizerJob(%s): %v", s.stage, err)
		}
	}

	stray1 := filepath.Join(root, "STK-001.media-av1-tmp-12345678-abc.mkv")
	stray2 := filepath.Join(root, "sub", ".media-av1-tmp-orphan")
	realMedia := filepath.Join(root, "STK-001.mp4")
	recKeep := filepath.Join(root, ".media-recovery", "keep.media-av1-tmp-001.mp4")
	_ = os.MkdirAll(filepath.Dir(stray2), 0o755)
	_ = os.MkdirAll(filepath.Dir(recKeep), 0o755)
	_ = os.WriteFile(stray1, []byte("tmp1"), 0o600)
	_ = os.WriteFile(stray2, []byte("tmp2"), 0o600)
	_ = os.WriteFile(recKeep, []byte("keep"), 0o600)

	if n := RecoverInterrupted(ctx, st); n != 3 {
		t.Fatalf("RecoverInterrupted = %d, want 3", n)
	}
	jobs, _ := st.ListOptimizerJobs(ctx, 20)
	for _, j := range jobs {
		if j.Stage != "failed" || !strings.Contains(j.Detail, "interrupted:") {
			t.Fatalf("stuck job not marked failed with interrupted detail: %+v", j)
		}
	}
	// Active-file unique index lock must now be released.
	if _, err := st.CreateOptimizerJob(ctx, storage.OptimizerJob{
		LibraryID: mf1.LibraryID, MediaID: mid1, SrcEditionID: mf1.EditionID, SrcFileID: mf1.FileID,
		Stage: "analyzing", OrigBytes: 12,
	}); err != nil {
		t.Fatalf("expected active-file lock released after RecoverInterrupted, got %v", err)
	}
	// Re-run recovers only the newly inserted analyzing job (1), then 0.
	if n := RecoverInterrupted(ctx, st); n != 1 {
		t.Fatalf("second RecoverInterrupted = %d, want 1", n)
	}
	if n := RecoverInterrupted(ctx, st); n != 0 {
		t.Fatalf("idempotent RecoverInterrupted = %d, want 0", n)
	}

	if _, err := os.Stat(stray1); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stray temp file 1 not deleted: %v", err)
	}
	if _, err := os.Stat(stray2); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stray temp file 2 not deleted: %v", err)
	}
	if _, err := os.Stat(realMedia); err != nil {
		t.Fatalf("real media file was deleted: %v", err)
	}
	if _, err := os.Stat(recKeep); err != nil {
		t.Fatalf("recovery area file was deleted: %v", err)
	}
}

func TestWorkerLeaseRenewalTrialGateStartupCleanupAndMaxThreads(t *testing.T) {
	// 1. applyWorkerMaxThreads caps/fills FFmpegRunner.
	if r := applyWorkerMaxThreads(FFmpegRunner{}, 4).(FFmpegRunner); r.MaxThreads != 4 {
		t.Fatalf("expected MaxThreads=4 when 0, got %d", r.MaxThreads)
	}
	if r := applyWorkerMaxThreads(&FFmpegRunner{MaxThreads: 16}, 4).(*FFmpegRunner); r.MaxThreads != 4 {
		t.Fatalf("expected MaxThreads capped to 4, got %d", r.MaxThreads)
	}
	if r := applyWorkerMaxThreads(FFmpegRunner{MaxThreads: 2}, 4).(FFmpegRunner); r.MaxThreads != 2 {
		t.Fatalf("expected smaller MaxThreads=2 preserved, got %d", r.MaxThreads)
	}

	ctx := context.Background()
	idWorker, _ := peer.LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	idCaller, _ := peer.LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	stW, _ := storage.Open(ctx, t.TempDir(), idWorker.NodeID, nil)
	defer stW.Close()
	stC, _ := storage.Open(ctx, t.TempDir(), idCaller.NodeID, nil)
	defer stC.Close()

	libW, _ := stW.CreateLibrary(ctx, storage.Library{Name: "WorkerLib", Roots: []string{t.TempDir()}})
	workDir := t.TempDir()
	staleDir := filepath.Join(workDir, "stale-job-from-crash")
	_ = os.MkdirAll(staleDir, 0o700)
	_ = os.WriteFile(filepath.Join(staleDir, "input.mp4"), []byte("stale"), 0o600)

	slowRunner := &trackingRunner{
		trial:     TrialResult{Encoder: "libsvtav1", QualityMetric: "ssim", QualityScore: 0.99, EstSavingsPct: 70},
		outBytes:  []byte("OK-AV1"),
		fullDelay: 420 * time.Millisecond,
	}
	badTrialRunner := &trackingRunner{
		trial:    TrialResult{Encoder: "libsvtav1", QualityMetric: "ssim", QualityScore: 0.80, EstSavingsPct: 70},
		outBytes: []byte("SHOULD-NOT-RUN"),
	}
	var useBadTrial atomic.Bool

	srvW := peer.NewServer(idWorker, "Worker", stW, nil)
	MountWorkerRoutesWithOptions(srvW, stW, workDir,
		func(context.Context) ProbeReport { return ProbeReport{FFmpegFound: true, Preferred: "libsvtav1"} },
		func(ProbeReport) Runner {
			if useBadTrial.Load() {
				return badTrialRunner
			}
			return slowRunner
		},
		WorkerOptions{MaxThreads: 3, LeaseDuration: 180 * time.Millisecond},
	)
	// Startup cleanup must have removed staleDir.
	if _, err := os.Stat(staleDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected stale worker temp dir removed on startup, err=%v", err)
	}
	if err := srvW.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srvW.Stop(ctx)

	inv, _ := srvW.IssuePairingInvite(5 * time.Minute)
	pairedW, err := peer.PairWithPeer(ctx, idCaller, "Caller", "", srvW.Addr(), inv.Code, idWorker.CertSHA256)
	if err != nil {
		t.Fatal(err)
	}
	_ = stC.UpsertPairedPeer(ctx, pairedW)
	_ = stW.SetPeerLibraryPermission(ctx, storage.PeerLibraryPermission{NodeID: idCaller.NodeID, LibraryID: libW.LibraryID, CanAV1: true})

	// 2. Lease renewal via GET poll keeps 420ms encode alive past 180ms lease.
	rootC := t.TempDir()
	origBytes := bytes.Repeat([]byte("RAW-FRAME-"), 30)
	libC, midC, mfC := seedOptimizerWork(t, stC, rootC, "LSE-001.mp4", origBytes)
	pol := storage.DefaultOptimizerPolicy(libC.LibraryID)
	pol.Enabled = true
	pol.ReplaceMode = storage.OptModeKeepBoth
	rr := &RemoteRunner{LocalID: idCaller, Remote: pairedW, PollInterval: 40 * time.Millisecond}
	job, err := OptimizeFileWithOptions(ctx, stC, rr, pol, mfC, midC, "libsvtav1", pairedW.NodeID, nil)
	if err != nil || job.Stage != "completed" {
		t.Fatalf("expected lease-renewed remote job to complete, got stage=%s err=%v detail=%s", job.Stage, err, job.Detail)
	}

	// 3. Without GET polls, lease expires and cancels the running encode.
	origSHA, _ := probe.HashFile(ctx, filepath.Join(rootC, "LSE-001.mp4"))
	cli := peer.NewPinnedHTTPClient(idCaller, pairedW.CertSHA256, 5*time.Second)
	createBody, _ := json.Marshal(workerJobRequest{
		DedupKey:   "no-poll-expire",
		Encoder:    "libsvtav1",
		Profile:    pol.Profile,
		OrigBytes:  int64(len(origBytes)),
		OrigSHA256: origSHA,
		Ext:        "mp4",
	})
	resp, err := cli.Post("https://"+pairedW.Address+"/peer/v1/av1/jobs", "application/json", bytes.NewReader(createBody))
	if err != nil {
		t.Fatal(err)
	}
	var st workerJobStatus
	_ = json.NewDecoder(resp.Body).Decode(&st)
	resp.Body.Close()
	uReq, _ := http.NewRequestWithContext(ctx, http.MethodPut, "https://"+pairedW.Address+"/peer/v1/av1/jobs/"+st.JobID+"/input", bytes.NewReader(origBytes))
	uResp, err := cli.Do(uReq)
	if err != nil || uResp.StatusCode != http.StatusOK {
		t.Fatalf("upload failed: resp=%v err=%v", uResp, err)
	}
	uResp.Body.Close()
	time.Sleep(320 * time.Millisecond) // exceeds 180ms lease without polling
	gResp, err := cli.Get("https://" + pairedW.Address + "/peer/v1/av1/jobs/" + st.JobID)
	if err != nil {
		t.Fatal(err)
	}
	_ = json.NewDecoder(gResp.Body).Decode(&st)
	gResp.Body.Close()
	if st.Status != "cancelled" {
		t.Fatalf("expected unpolled job cancelled on lease expiry, got %q (err=%s)", st.Status, st.Error)
	}

	// 4. Trial gate inside executeJob skips FullEncode on failing quality.
	useBadTrial.Store(true)
	libC2, midC2, mfSecond := seedOptimizerWork(t, stC, t.TempDir(), "LSE-002.mp4", bytes.Repeat([]byte("LOW-Q-"), 30))
	pol2 := storage.DefaultOptimizerPolicy(libC2.LibraryID)
	pol2.Enabled = true
	rr2 := &RemoteRunner{LocalID: idCaller, Remote: pairedW, PollInterval: 30 * time.Millisecond}
	job2, err := OptimizeFileWithOptions(ctx, stC, rr2, pol2, mfSecond, midC2, "libsvtav1", pairedW.NodeID, nil)
	if err != nil || job2.Stage != "skipped" {
		t.Fatalf("expected remote job skipped on trial gate, got stage=%s err=%v", job2.Stage, err)
	}
	if badTrialRunner.fullCalls.Load() != 0 {
		t.Fatalf("worker ran FullEncode despite failing trial gate (calls=%d)", badTrialRunner.fullCalls.Load())
	}
}
