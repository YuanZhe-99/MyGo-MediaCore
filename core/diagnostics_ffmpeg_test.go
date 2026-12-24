package core

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/YuanZhe-99/MyGo-MediaCore/ffmpegbin"
	"github.com/YuanZhe-99/MyGo-MediaCore/optimizer"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

func TestExportDiagnosticsIncludesRedactedFFmpegProbeAndTasks(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	n, err := Open(ctx, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()

	// Seed a cached ProbeReport containing sensitive local paths and encoder reasons
	// to verify ExportDiagnosticsBundle includes all fields while redacting paths.
	n.probeMu.Lock()
	n.probeCached = true
	n.probeReport = optimizer.ProbeReport{
		FFmpegPath:       filepath.Join(dir, "bin", ffmpegbin.ExecutableName("ffmpeg")),
		FFmpegFound:      true,
		FFprobeFound:     true,
		FFmpegSource:     ffmpegbin.SourceManaged,
		FFmpegVersion:    "ffmpeg version n9.1-test",
		ManagedInstalled: true,
		CustomPath:       `C:\Users\alice\secret\ffmpeg.exe`,
		Platform:         runtime.GOOS + "/" + runtime.GOARCH,
		HasLibVMAF:       true,
		HasSSIM:          true,
		Preferred:        "libsvtav1",
		Encoders: []optimizer.EncoderCapability{
			{Name: "av1_nvenc", DisplayName: "NVENC AV1", Hardware: true, Available: false, Reason: `Cannot load nvcuda.dll from C:\Users\alice\driver`},
			{Name: "libsvtav1", DisplayName: "SVT-AV1 (CPU)", Hardware: false, BitDepth10: true, Available: true},
		},
	}
	n.probeMu.Unlock()

	_, _ = n.store.CreateTask(ctx, storage.TaskRecord{
		Kind:        "ffmpeg",
		Title:       "Install FFmpeg 9.1",
		Detail:      `Checking C:\Users\alice\private\video.mkv`,
		Status:      "failed",
		RedactedLog: `Authorization: Bearer supersecrettoken123`,
	})

	bundle, err := n.ExportDiagnosticsBundle(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !bundle.FFmpeg.Found || !bundle.FFmpeg.FFprobeFound || bundle.FFmpeg.Source != ffmpegbin.SourceManaged {
		t.Fatalf("unexpected ffmpeg diagnostics: %+v", bundle.FFmpeg)
	}
	if bundle.FFmpeg.PreferredEncoder != "libsvtav1" || len(bundle.FFmpeg.Encoders) != 2 {
		t.Fatalf("expected encoder report in diagnostics, got %+v", bundle.FFmpeg)
	}
	if !strings.Contains(bundle.FFmpeg.Encoders[0].Reason, "nvcuda.dll") {
		t.Fatalf("expected technical failure reason preserved, got %q", bundle.FFmpeg.Encoders[0].Reason)
	}
	if len(bundle.RecentTasks) == 0 {
		t.Fatal("expected recentTasks in diagnostics")
	}

	raw, err := json.Marshal(bundle)
	if err != nil {
		t.Fatal(err)
	}
	s := string(raw)
	for _, forbidden := range []string{"alice", "supersecrettoken123", dir} {
		if forbidden != "" && strings.Contains(s, forbidden) {
			t.Fatalf("diagnostics JSON leaked sensitive string %q: %s", forbidden, s)
		}
	}
}

func TestSetFFmpegPathValidationAndPersistence(t *testing.T) {
	if runtime.GOOS == "android" {
		t.Skip("desktop only")
	}
	ctx := context.Background()
	dir := t.TempDir()
	n, err := Open(ctx, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()

	// Invalid path rejected cleanly.
	if _, _, err := n.SetFFmpegPath(ctx, filepath.Join(t.TempDir(), "does-not-exist")); err == nil {
		t.Fatal("expected error for non-existent custom ffmpeg path")
	}

	// Valid stub binary accepted, saved to node.json, and clearable back to "".
	customDir := t.TempDir()
	stub := filepath.Join(customDir, ffmpegbin.ExecutableName("ffmpeg"))
	if err := os.WriteFile(stub, []byte("stub"), 0o700); err != nil {
		t.Fatal(err)
	}
	cfg, rep, err := n.SetFFmpegPath(ctx, customDir)
	if err != nil {
		t.Fatalf("SetFFmpegPath valid dir: %v", err)
	}
	if cfg.FFmpegPath != stub || !rep.FFmpegFound || rep.FFmpegSource != ffmpegbin.SourceCustom {
		t.Fatalf("unexpected custom ffmpeg result: cfg=%q rep=%+v", cfg.FFmpegPath, rep)
	}

	cfg, _, err = n.SetFFmpegPath(ctx, "")
	if err != nil {
		t.Fatalf("clear custom ffmpeg path: %v", err)
	}
	if cfg.FFmpegPath != "" {
		t.Fatalf("expected cleared ffmpegPath, got %q", cfg.FFmpegPath)
	}
}
