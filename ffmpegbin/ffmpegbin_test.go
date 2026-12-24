package ffmpegbin

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/ulikunitz/xz"
)

func buildTinyHostBinary(t *testing.T) []byte {
	t.Helper()
	dir := t.TempDir()
	src := filepath.Join(dir, "main.go")
	out := filepath.Join(dir, ExecutableName("tiny"))
	if err := os.WriteFile(src, []byte("package main\nimport \"fmt\"\nfunc main(){fmt.Println(\"ffmpeg version test-9.1\")}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("go", "build", "-o", out, src)
	if res, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build tiny host binary: %v (%s)", err, string(res))
	}
	b, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func makeZipBytes(t *testing.T, entries map[string][]byte) ([]byte, string) {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for name, data := range entries {
		hdr := &zip.FileHeader{Name: name, Method: zip.Deflate}
		hdr.SetMode(0o755)
		w, err := zw.CreateHeader(hdr)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write(data); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	raw := buf.Bytes()
	sum := sha256.Sum256(raw)
	return raw, hex.EncodeToString(sum[:])
}

func makeTarXZBytes(t *testing.T, entries map[string][]byte) ([]byte, string) {
	t.Helper()
	var buf bytes.Buffer
	xw, err := xz.NewWriter(&buf)
	if err != nil {
		t.Fatal(err)
	}
	tw := tar.NewWriter(xw)
	for name, data := range entries {
		hdr := &tar.Header{
			Name:     name,
			Mode:     0o755,
			Size:     int64(len(data)),
			Typeflag: tar.TypeReg,
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write(data); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := xw.Close(); err != nil {
		t.Fatal(err)
	}
	raw := buf.Bytes()
	sum := sha256.Sum256(raw)
	return raw, hex.EncodeToString(sum[:])
}

func TestFindFFmpegPriorityValidationAndRemove(t *testing.T) {
	if runtime.GOOS == "android" {
		t.Skip("desktop only")
	}
	state := t.TempDir()
	customRoot := t.TempDir()
	ffName := ExecutableName("ffmpeg")
	fpName := ExecutableName("ffprobe")

	managedBin := filepath.Join(state, "bin")
	if err := os.MkdirAll(managedBin, 0o700); err != nil {
		t.Fatal(err)
	}
	managedFF := filepath.Join(managedBin, ffName)
	managedFP := filepath.Join(managedBin, fpName)
	if err := os.WriteFile(managedFF, []byte("stub"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(managedFP, []byte("stub"), 0o700); err != nil {
		t.Fatal(err)
	}

	if !HasManaged(state) {
		t.Fatal("expected HasManaged=true")
	}
	got, src, ok := FindFFmpeg("", state)
	if !ok || src != SourceManaged || got != managedFF {
		t.Fatalf("expected managed=%s, got path=%q src=%q ok=%v", managedFF, got, src, ok)
	}

	// Custom directory containing bin/ffmpeg[.exe] + sibling ffprobe[.exe] wins over managed.
	customBinDir := filepath.Join(customRoot, "bin")
	if err := os.MkdirAll(customBinDir, 0o700); err != nil {
		t.Fatal(err)
	}
	customFF := filepath.Join(customBinDir, ffName)
	customFP := filepath.Join(customBinDir, fpName)
	if err := os.WriteFile(customFF, []byte("stub"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(customFP, []byte("stub"), 0o700); err != nil {
		t.Fatal(err)
	}
	got, src, ok = FindFFmpeg(customRoot, state)
	if !ok || src != SourceCustom || got != customFF {
		t.Fatalf("expected custom=%s, got path=%q src=%q ok=%v", customFF, got, src, ok)
	}
	gotProbe, okProbe := FindFFprobe(customRoot, state)
	if !okProbe || gotProbe != customFP {
		t.Fatalf("expected sibling ffprobe=%s, got path=%q ok=%v", customFP, gotProbe, okProbe)
	}

	// Relative or non-existent paths must fail ValidateBinary.
	if _, err := ValidateBinary("ffmpeg", "ffmpeg"); !errors.Is(err, ErrInvalidBinary) {
		t.Fatalf("expected ErrInvalidBinary for relative path, got %v", err)
	}
	if _, err := ValidateBinary(filepath.Join(customRoot, "missing"), "ffmpeg"); !errors.Is(err, ErrInvalidBinary) {
		t.Fatalf("expected ErrInvalidBinary for missing path, got %v", err)
	}

	// Remove deletes only managed binaries and leaves custom binaries untouched.
	if err := Remove(state); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if HasManaged(state) {
		t.Fatal("expected HasManaged=false after Remove")
	}
	if _, err := os.Stat(managedFP); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected managed ffprobe removed, err=%v", err)
	}
	if _, err := os.Stat(customFF); err != nil {
		t.Fatalf("custom binary should remain untouched: %v", err)
	}
}

func TestInstallSpecsZipTarXZChecksumAndZipSlip(t *testing.T) {
	if !SupportedPlatform() {
		t.Skip("unsupported test platform")
	}
	hostPlatform := runtime.GOOS + "/" + runtime.GOARCH
	hostBin := buildTinyHostBinary(t)
	ffName := ExecutableName("ffmpeg")
	fpName := ExecutableName("ffprobe")

	zipBytes, zipSHA := makeZipBytes(t, map[string][]byte{
		"ffmpeg-n9.1/bin/" + ffName: hostBin,
		"ffmpeg-n9.1/bin/" + fpName: hostBin,
		"ffmpeg-n9.1/doc/readme":    []byte("ignored"),
	})
	tarXZBytes, tarXZSHA := makeTarXZBytes(t, map[string][]byte{
		"ffmpeg-n9.1/bin/" + ffName: hostBin,
		"ffmpeg-n9.1/bin/" + fpName: hostBin,
	})
	badFormatZip, badFormatSHA := makeZipBytes(t, map[string][]byte{
		ffName: []byte("not-a-real-binary"),
	})
	slipZip, slipSHA := makeZipBytes(t, map[string][]byte{
		"../../escape/" + ffName: hostBin,
	})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ok.zip":
			_, _ = w.Write(zipBytes)
		case "/ok.tar.xz":
			_, _ = w.Write(tarXZBytes)
		case "/badfmt.zip":
			_, _ = w.Write(badFormatZip)
		case "/slip.zip":
			_, _ = w.Write(slipZip)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	// 1. Checksum mismatch rejected before touching bin/ffmpeg.
	dir := t.TempDir()
	_, err := installSpecs(context.Background(), dir, hostPlatform, []archiveSpec{{
		url: srv.URL + "/ok.zip", sha256: strings.Repeat("0", 64), format: "zip", targets: []string{ffName, fpName},
	}}, srv.Client(), nil)
	if !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("expected ErrChecksumMismatch, got %v", err)
	}
	if HasManaged(dir) {
		t.Fatal("checksum failure must not publish binary")
	}

	// 2. Zip-slip entry rejected.
	_, err = installSpecs(context.Background(), dir, hostPlatform, []archiveSpec{{
		url: srv.URL + "/slip.zip", sha256: slipSHA, format: "zip", targets: []string{ffName},
	}}, srv.Client(), nil)
	if !errors.Is(err, ErrInvalidBinary) {
		t.Fatalf("expected ErrInvalidBinary for zip-slip, got %v", err)
	}

	// 3. Invalid binary header rejected.
	_, err = installSpecs(context.Background(), dir, hostPlatform, []archiveSpec{{
		url: srv.URL + "/badfmt.zip", sha256: badFormatSHA, format: "zip", targets: []string{ffName},
	}}, srv.Client(), nil)
	if !errors.Is(err, ErrInvalidBinary) {
		t.Fatalf("expected ErrInvalidBinary for non-executable payload, got %v", err)
	}

	// 4. Valid zip installs ffmpeg + ffprobe, emits progress, and runs Version.
	var phases []string
	installed, err := installSpecs(context.Background(), dir, hostPlatform, []archiveSpec{{
		url: srv.URL + "/ok.zip", sha256: zipSHA, format: "zip", targets: []string{ffName, fpName},
	}}, srv.Client(), func(p InstallProgress) {
		phases = append(phases, p.Phase)
	})
	if err != nil {
		t.Fatalf("zip install failed: %v", err)
	}
	if len(phases) == 0 {
		t.Fatal("expected progress callbacks")
	}
	if ver := Version(context.Background(), installed); !strings.Contains(ver, "ffmpeg version test-9.1") {
		t.Fatalf("unexpected Version output: %q", ver)
	}
	if !HasManaged(dir) {
		t.Fatal("expected HasManaged=true after zip install")
	}
	if _, err := os.Stat(filepath.Join(dir, "bin", fpName)); err != nil {
		t.Fatalf("expected ffprobe installed alongside ffmpeg: %v", err)
	}

	// 5. Valid tar.xz also installs cleanly into a separate dir.
	dirXZ := t.TempDir()
	installedXZ, err := installSpecs(context.Background(), dirXZ, hostPlatform, []archiveSpec{{
		url: srv.URL + "/ok.tar.xz", sha256: tarXZSHA, format: "tar.xz", targets: []string{ffName, fpName},
	}}, srv.Client(), nil)
	if err != nil {
		t.Fatalf("tar.xz install failed: %v", err)
	}
	if ver := Version(context.Background(), installedXZ); !strings.Contains(ver, "ffmpeg version test-9.1") {
		t.Fatalf("unexpected tar.xz Version output: %q", ver)
	}
}

// TestLiveManagedFFmpegInstall exercises the real pinned upstream release for
// the current host platform when MEDIA_TEST_FFMPEG_ONLINE=1 is set.
func TestLiveManagedFFmpegInstall(t *testing.T) {
	if os.Getenv("MEDIA_TEST_FFMPEG_ONLINE") != "1" {
		t.Skip("set MEDIA_TEST_FFMPEG_ONLINE=1 to verify live upstream FFmpeg download and checksum")
	}
	dir := t.TempDir()
	ffPath, err := Install(context.Background(), dir, nil)
	if err != nil {
		t.Fatalf("Install live FFmpeg: %v", err)
	}
	ver := Version(context.Background(), ffPath)
	if !strings.Contains(strings.ToLower(ver), "ffmpeg version") {
		t.Fatalf("unexpected live FFmpeg version: %q", ver)
	}
	t.Logf("LIVE_FFMPEG_INSTALLED version=%s", ver)
	if _, ok := FindFFprobe("", dir); !ok {
		t.Fatal("expected managed ffprobe alongside ffmpeg")
	}
	if err := Remove(dir); err != nil {
		t.Fatalf("Remove live FFmpeg: %v", err)
	}
	if HasManaged(dir) {
		t.Fatal("expected managed FFmpeg removed")
	}
}
