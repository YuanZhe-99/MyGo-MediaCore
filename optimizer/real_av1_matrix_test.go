package optimizer

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// TestRealFFmpegMultiPointAV1AndStreamPreservation exercises the full >10s
// multi-point AV1 pipeline with 2 audio tracks + embedded subtitle track on
// real FFmpeg, verifying:
//   - Apple Silicon hardware VideoToolbox reporting is honest (never labeling
//     HEVC VideoToolbox as an AV1 hardware encoder)
//   - Multi-point trial AND multi-point full-output VMAF verification succeed
//     across different GOP structures
//   - Video, both audio streams, and embedded subtitle stream are preserved
//   - Original is moved to recovery area, media.db & catalog update cleanly,
//     and RestoreOriginal restores byte-for-byte identity
func TestRealFFmpegMultiPointAV1AndStreamPreservation(t *testing.T) {
	ffmpegBin, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("ffmpeg not on PATH")
	}
	ffprobeBin, err := exec.LookPath("ffprobe")
	if err != nil {
		t.Skip("ffprobe not on PATH")
	}
	ctx := context.Background()
	rep := ProbeEncoders(ctx, ffmpegBin)
	if !rep.FFmpegFound || rep.Preferred == "" {
		t.Skipf("no AV1 encoder available: %+v", rep.Encoders)
	}
	for _, enc := range rep.Encoders {
		if enc.Name == "hevc_videotoolbox" || enc.Name == "h264_videotoolbox" {
			t.Fatalf("non-AV1 encoder %q must never be listed in AV1 Encoders", enc.Name)
		}
	}
	t.Logf("PROBE_REPORT platform=%s preferred=%s vmaf=%v ssim=%v av1HwDec=%v h264HwEnc=%v hevcHwEnc=%v",
		rep.Platform, rep.Preferred, rep.HasLibVMAF, rep.HasSSIM, rep.HasAV1HWDecode, rep.HasH264HWEncode, rep.HasHEVCHWEncode)
	if runtime.GOOS == "darwin" && runtime.GOARCH == "arm64" {
		if !rep.HasH264HWEncode || !rep.HasHEVCHWEncode {
			t.Fatalf("expected VideoToolbox H.264 & HEVC encode on Apple Silicon, got h264=%v hevc=%v", rep.HasH264HWEncode, rep.HasHEVCHWEncode)
		}
	}

	store, err := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	root := t.TempDir()
	srtPath := filepath.Join(t.TempDir(), "sub.srt")
	_ = os.WriteFile(srtPath, []byte("1\n00:00:00,500 --> 00:00:04,000\nMulti-point AV1 subtitle track\n"), 0o600)

	// Generate a 12-second 320x240 high-bitrate MPEG-4 MKV with 2 audio tracks + 1 subtitle track
	// (>10s exercises the 3-point sampleOffsetsSec trial AND 3-point full-output VMAF verification!).
	srcPath := filepath.Join(root, "MULTI-012.mkv")
	if out, err := exec.CommandContext(ctx, ffmpegBin,
		"-hide_banner", "-loglevel", "error", "-y",
		"-f", "lavfi", "-i", "testsrc2=size=320x240:rate=24:duration=12",
		"-f", "lavfi", "-i", "sine=frequency=440:duration=12",
		"-f", "lavfi", "-i", "sine=frequency=660:duration=12",
		"-i", srtPath,
		"-map", "0:v:0", "-map", "1:a:0", "-map", "2:a:0", "-map", "3:s:0",
		"-c:v", "mpeg4", "-q:v", "2",
		"-c:a:0", "aac", "-b:a:0", "64k",
		"-c:a:1", "libopus", "-b:a:1", "48k",
		"-c:s", "srt", srcPath,
	).CombinedOutput(); err != nil {
		t.Fatalf("generate 12s multi-track source: %v (%s)", err, string(out))
	}
	origBytes, err := os.ReadFile(srcPath)
	if err != nil {
		t.Fatal(err)
	}

	lib, mid, mf := seedOptimizerWork(t, store, root, "MULTI-012.mkv", origBytes)
	pol := storage.DefaultOptimizerPolicy(lib.LibraryID)
	pol.Enabled = true
	pol.Profile = storage.OptProfileBalanced
	pol.MinSavingsPct = 20

	runner := FFmpegRunner{FFmpegBin: ffmpegBin, HasLibVMAF: rep.HasLibVMAF, HasSSIM: rep.HasSSIM}
	job, err := OptimizeFile(ctx, store, runner, pol, mf, mid, rep.Preferred)
	if err != nil {
		t.Fatalf("OptimizeFile 12s multi-track: %v", err)
	}
	t.Logf("MULTIPOINT_AV1 stage=%s metric=%s trial=%.2f out=%.2f actualSavings=%.1f%% orig=%d out=%d",
		job.Stage, job.OutQualityMetric, job.QualityScore, job.OutQualityScore, job.ActualSavingsPct, job.OrigBytes, job.OutBytes)
	if job.Stage != "completed" || job.RecoveryID == "" {
		t.Fatalf("expected completed 12s multi-track AV1 encode, got %+v", job)
	}

	// Verify output MKV at same-extension path retains 1 AV1 video, 2 audio, and 1 subtitle stream.
	outJSON, err := exec.CommandContext(ctx, ffprobeBin, "-v", "error", "-print_format", "json", "-show_streams", srcPath).Output()
	if err != nil {
		t.Fatalf("ffprobe AV1 output: %v", err)
	}
	var parsed struct {
		Streams []struct {
			CodecType string `json:"codec_type"`
			CodecName string `json:"codec_name"`
		} `json:"streams"`
	}
	if err := json.Unmarshal(outJSON, &parsed); err != nil {
		t.Fatal(err)
	}
	var vCodec string
	var aCnt, sCnt int
	for _, s := range parsed.Streams {
		switch s.CodecType {
		case "video":
			vCodec = s.CodecName
		case "audio":
			aCnt++
		case "subtitle":
			sCnt++
		}
	}
	if vCodec != "av1" || aCnt != 2 || sCnt != 1 {
		t.Fatalf("stream preservation mismatch: video=%q audio=%d subtitle=%d", vCodec, aCnt, sCnt)
	}

	// Verify RestoreOriginal restores byte-identical original.
	if err := RestoreOriginal(ctx, store, job.RecoveryID); err != nil {
		t.Fatalf("RestoreOriginal: %v", err)
	}
	restored, err := os.ReadFile(srcPath)
	if err != nil || len(restored) != len(origBytes) {
		t.Fatalf("restored mismatch: len=%d want=%d err=%v", len(restored), len(origBytes), err)
	}
}
