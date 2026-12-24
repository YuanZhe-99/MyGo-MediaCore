// Package ffmpegbin resolves, validates, and optionally installs private
// desktop FFmpeg and FFprobe executables into a node's data directory.
package ffmpegbin

import (
	"archive/tar"
	"archive/zip"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"debug/elf"
	"debug/macho"
	"debug/pe"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/ulikunitz/xz"
)

// DesktopVersion identifies the pinned FFmpeg release downloaded by Install.
const DesktopVersion = "9.1"

// Source constants describe where FindFFmpeg resolved the active binary.
const (
	SourceCustom  = "custom"
	SourceManaged = "managed"
	SourceBundled = "bundled"
	SourcePath    = "path"
	SourceSystem  = "system"
)

var (
	// ErrNotFound reports that no usable FFmpeg executable was located.
	ErrNotFound = errors.New("ffmpegbin: ffmpeg not found")
	// ErrUnsupportedPlatform reports that managed desktop FFmpeg installation is
	// unavailable on the current OS/architecture.
	ErrUnsupportedPlatform = errors.New("ffmpegbin: managed install unsupported on this platform")
	// ErrInvalidBinary reports a missing, non-executable, or wrong-architecture binary.
	ErrInvalidBinary = errors.New("ffmpegbin: invalid ffmpeg executable")
	// ErrChecksumMismatch reports an upstream archive SHA-256 verification failure.
	ErrChecksumMismatch = errors.New("ffmpegbin: downloaded archive checksum mismatch")
	// ErrDownloadFailed reports an HTTP or network failure fetching the archive.
	ErrDownloadFailed = errors.New("ffmpegbin: download failed")
	// ErrStorage reports an invalid state directory or filesystem failure.
	ErrStorage = errors.New("ffmpegbin: storage error")
)

// InstallProgress describes real-time download, verification, and extraction
// progress during managed FFmpeg installation.
type InstallProgress struct {
	Phase           string `json:"phase"`
	DownloadedBytes int64  `json:"downloadedBytes"`
	TotalBytes      int64  `json:"totalBytes"`
	Percent         int    `json:"percent"`
}

type archiveSpec struct {
	url     string
	sha256  string
	format  string // "zip" or "tar.xz"
	targets []string
}

// releases pins immutable upstream GPL-3.0 static FFmpeg 9.1 archives with
// verified SHA-256 digests (BtbN/FFmpeg-Builds end-of-month archive for
// Windows and Linux; Martin Riedl release archives for macOS).
var releases = map[string][]archiveSpec{
	"windows/amd64": {
		{
			url:     "https://github.com/FFmpeg-Builds/FFmpeg-Builds/releases/download/autobuild-2026-11-30-12-45/ffmpeg-n9.1-7-gb19b76de55-win64-gpl-9.1.zip",
			sha256:  "9eed0a1d7afe36f2ecb44c03104a545c62ef87cc017f7d862ea18bffe0204a14",
			format:  "zip",
			targets: []string{"ffmpeg.exe", "ffprobe.exe"},
		},
	},
	"windows/arm64": {
		{
			url:     "https://github.com/FFmpeg-Builds/FFmpeg-Builds/releases/download/autobuild-2026-11-30-12-45/ffmpeg-n9.1-7-gb19b76de55-winarm64-gpl-9.1.zip",
			sha256:  "aacf1a4bb73a3da118361d0a7e02dc9a3ebbd805b9218994b1a1cfad2579b73f",
			format:  "zip",
			targets: []string{"ffmpeg.exe", "ffprobe.exe"},
		},
	},
	"linux/amd64": {
		{
			url:     "https://github.com/FFmpeg-Builds/FFmpeg-Builds/releases/download/autobuild-2026-11-30-12-45/ffmpeg-n9.1-7-gb19b76de55-linux64-gpl-9.1.tar.xz",
			sha256:  "1baa4ab43583a6c9882e7c7e61ed3bf16f8f09254c9a4265d616c30fe1fdf173",
			format:  "tar.xz",
			targets: []string{"ffmpeg", "ffprobe"},
		},
	},
	"linux/arm64": {
		{
			url:     "https://github.com/FFmpeg-Builds/FFmpeg-Builds/releases/download/autobuild-2026-11-30-12-45/ffmpeg-n9.1-7-gb19b76de55-linuxarm64-gpl-9.1.tar.xz",
			sha256:  "4d1269102e02fc809d6564c8c914b955e8210c7cda4a0ae6abaa8601a6388c0f",
			format:  "tar.xz",
			targets: []string{"ffmpeg", "ffprobe"},
		},
	},
	"darwin/arm64": {
		{
			url:     "https://ffmpeg.martin-riedl.de/download/macos/arm64/1795207104_9.1/ffmpeg.zip",
			sha256:  "1f66e9a690a7f1c9e60b012379f8869c11818d1797f45b21dbb2f2564ba61ae1",
			format:  "zip",
			targets: []string{"ffmpeg"},
		},
		{
			url:     "https://ffmpeg.martin-riedl.de/download/macos/arm64/1795207104_9.1/ffprobe.zip",
			sha256:  "6ef2df5f575042923a28537ab37adf936f28bf3e7b85de23a1447ed447ec1dbd",
			format:  "zip",
			targets: []string{"ffprobe"},
		},
	},
	"darwin/amd64": {
		{
			url:     "https://ffmpeg.martin-riedl.de/download/macos/amd64/1795212433_9.1/ffmpeg.zip",
			sha256:  "35b3d82cccc2c1d644d49d15f5e57eb913a08ef68f798042c90eecec62c51f1e",
			format:  "zip",
			targets: []string{"ffmpeg"},
		},
		{
			url:     "https://ffmpeg.martin-riedl.de/download/macos/amd64/1795212433_9.1/ffprobe.zip",
			sha256:  "41ca7b7cba7992e33f1da3f1bf54db8ec103a4d387b1bfac3162062e8b1074ad",
			format:  "zip",
			targets: []string{"ffprobe"},
		},
	},
}

var (
	cfgMu      sync.RWMutex
	customPath string
	stateDir   string
)

// Configure records the active node's custom FFmpeg path and private state
// directory so probe, peer streaming, live transcoding, and the AV1 optimizer
// resolve the same FFmpeg and FFprobe binaries automatically.
func Configure(custom, dir string) {
	cfgMu.Lock()
	customPath = strings.TrimSpace(custom)
	stateDir = strings.TrimSpace(dir)
	cfgMu.Unlock()
}

// CustomPath returns the currently configured custom FFmpeg path, if any.
func CustomPath() string {
	cfgMu.RLock()
	defer cfgMu.RUnlock()
	return customPath
}

// StateDir returns the currently configured node data directory, if any.
func StateDir() string {
	cfgMu.RLock()
	defer cfgMu.RUnlock()
	return stateDir
}

// SupportedPlatform reports whether Install supports the current OS/arch.
func SupportedPlatform() bool {
	_, ok := releases[runtime.GOOS+"/"+runtime.GOARCH]
	return ok
}

// ExecutableName returns the platform executable filename for base ("ffmpeg" or "ffprobe").
func ExecutableName(base string) string {
	if runtime.GOOS == "windows" {
		if !strings.HasSuffix(strings.ToLower(base), ".exe") {
			return base + ".exe"
		}
	}
	return base
}

// ValidateBinary resolves and validates candidate as an executable for base
// ("ffmpeg" or "ffprobe"). Accepts either an absolute path to the binary itself
// or an absolute directory containing the binary (or bin/<binary>).
// Inputs: candidate path, base tool name ("ffmpeg" or "ffprobe").
// Returns: the cleaned absolute executable path or ErrInvalidBinary.
func ValidateBinary(candidate, base string) (string, error) {
	clean := strings.TrimSpace(candidate)
	if clean == "" || !filepath.IsAbs(clean) {
		return "", ErrInvalidBinary
	}
	clean = filepath.Clean(clean)
	fi, err := os.Stat(clean)
	if err != nil {
		return "", ErrInvalidBinary
	}
	name := ExecutableName(base)
	if fi.IsDir() {
		for _, sub := range []string{filepath.Join(clean, name), filepath.Join(clean, "bin", name)} {
			if isUsableExecutable(sub) {
				return filepath.Clean(sub), nil
			}
		}
		return "", ErrInvalidBinary
	}
	if !isUsableExecutable(clean) {
		return "", ErrInvalidBinary
	}
	return clean, nil
}

func isUsableExecutable(p string) bool {
	if p == "" || !filepath.IsAbs(p) {
		return false
	}
	if runtime.GOOS == "windows" && !strings.EqualFold(filepath.Ext(p), ".exe") {
		return false
	}
	fi, err := os.Stat(p)
	if err != nil || !fi.Mode().IsRegular() {
		return false
	}
	if runtime.GOOS != "windows" && fi.Mode()&0o111 == 0 {
		return false
	}
	return true
}

func bundledDir() string {
	exe, err := os.Executable()
	if err != nil || exe == "" {
		return ""
	}
	return filepath.Dir(exe)
}

// FindFFmpeg searches for a usable FFmpeg executable in deterministic priority
// order: custom path -> managed <dir>/bin -> bundled alongside executable ->
// inherited PATH -> OS package-manager / live registry PATH directories.
// Returns: resolved absolute path, source constant, and found flag.
func FindFFmpeg(custom, dir string) (string, string, bool) {
	if runtime.GOOS == "android" {
		return "", "", false
	}
	if strings.TrimSpace(custom) != "" {
		if p, err := ValidateBinary(custom, "ffmpeg"); err == nil {
			return p, SourceCustom, true
		}
	}
	name := ExecutableName("ffmpeg")
	if strings.TrimSpace(dir) != "" {
		managed := filepath.Join(dir, "bin", name)
		if isUsableExecutable(managed) {
			return filepath.Clean(managed), SourceManaged, true
		}
	}
	if bdir := bundledDir(); bdir != "" {
		for _, cand := range []string{filepath.Join(bdir, name), filepath.Join(bdir, "bin", name)} {
			if isUsableExecutable(cand) {
				return filepath.Clean(cand), SourceBundled, true
			}
		}
	}
	if p, err := exec.LookPath("ffmpeg"); err == nil {
		if abs, aerr := filepath.Abs(p); aerr == nil && isUsableExecutable(abs) {
			return filepath.Clean(abs), SourcePath, true
		}
	}
	for _, searchDir := range platformSearchDirs() {
		cand := filepath.Join(searchDir, name)
		if isUsableExecutable(cand) {
			return filepath.Clean(cand), SourceSystem, true
		}
	}
	return "", "", false
}

// FindFFprobe locates a usable FFprobe executable, preferring a sibling next to
// the resolved FFmpeg executable, then managed <dir>/bin, bundled dir, PATH,
// and standard OS package-manager directories.
func FindFFprobe(customFFmpeg, dir string) (string, bool) {
	if runtime.GOOS == "android" {
		return "", false
	}
	name := ExecutableName("ffprobe")
	if ffPath, _, ok := FindFFmpeg(customFFmpeg, dir); ok {
		sib := filepath.Join(filepath.Dir(ffPath), name)
		if isUsableExecutable(sib) {
			return filepath.Clean(sib), true
		}
	}
	if strings.TrimSpace(dir) != "" {
		managed := filepath.Join(dir, "bin", name)
		if isUsableExecutable(managed) {
			return filepath.Clean(managed), true
		}
	}
	if bdir := bundledDir(); bdir != "" {
		for _, cand := range []string{filepath.Join(bdir, name), filepath.Join(bdir, "bin", name)} {
			if isUsableExecutable(cand) {
				return filepath.Clean(cand), true
			}
		}
	}
	if p, err := exec.LookPath("ffprobe"); err == nil {
		if abs, aerr := filepath.Abs(p); aerr == nil && isUsableExecutable(abs) {
			return filepath.Clean(abs), true
		}
	}
	for _, searchDir := range platformSearchDirs() {
		cand := filepath.Join(searchDir, name)
		if isUsableExecutable(cand) {
			return filepath.Clean(cand), true
		}
	}
	return "", false
}

// ResolveFFmpeg resolves FFmpeg using the process-configured custom path and
// node state directory set via Configure.
func ResolveFFmpeg() (string, string, bool) {
	cfgMu.RLock()
	c, d := customPath, stateDir
	cfgMu.RUnlock()
	return FindFFmpeg(c, d)
}

// ResolveFFprobe resolves FFprobe using the process-configured custom path and
// node state directory set via Configure.
func ResolveFFprobe() (string, bool) {
	cfgMu.RLock()
	c, d := customPath, stateDir
	cfgMu.RUnlock()
	return FindFFprobe(c, d)
}

// HasManaged reports whether a managed FFmpeg binary is currently installed
// inside <dir>/bin.
func HasManaged(dir string) bool {
	if strings.TrimSpace(dir) == "" || !filepath.IsAbs(dir) {
		return false
	}
	return isUsableExecutable(filepath.Join(dir, "bin", ExecutableName("ffmpeg")))
}

// Version executes `<ffmpegPath> -version` with a short timeout and returns
// its trimmed first banner line (empty string on error).
func Version(ctx context.Context, ffmpegPath string) string {
	if strings.TrimSpace(ffmpegPath) == "" {
		return ""
	}
	if ctx == nil {
		ctx = context.Background()
	}
	tctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	cmd := exec.CommandContext(tctx, ffmpegPath, "-version")
	HideWindow(cmd)
	out, err := cmd.Output()
	if err != nil || len(out) == 0 {
		return ""
	}
	line := strings.TrimSpace(strings.SplitN(string(out), "\n", 2)[0])
	if len(line) > 160 {
		line = line[:160]
	}
	return line
}

const (
	maxArchiveBytes    = 320 << 20 // 320 MiB upper bound on downloaded archive
	maxExecutableBytes = 320 << 20 // 320 MiB upper bound per extracted static binary
)

// Install downloads the pinned FFmpeg and FFprobe binaries for the current
// desktop OS/architecture, verifies archive SHA-256 digests and executable
// binary formats, and publishes them atomically into <dir>/bin without
// system-wide side effects.
// Inputs: ctx for cancellation, absolute node data directory dir, and optional
// onProgress callback receiving download/verification/extraction updates.
// Returns: the installed ffmpeg binary path, or an error.
func Install(ctx context.Context, dir string, onProgress func(InstallProgress)) (string, error) {
	platform := runtime.GOOS + "/" + runtime.GOARCH
	specs, ok := releases[platform]
	if !ok {
		return "", ErrUnsupportedPlatform
	}
	return installSpecs(ctx, dir, platform, specs, httpClient(), onProgress)
}

func httpClient() *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			Proxy:                 http.ProxyFromEnvironment,
			TLSHandshakeTimeout:   15 * time.Second,
			ResponseHeaderTimeout: 30 * time.Second,
			IdleConnTimeout:       30 * time.Second,
		},
	}
}

func installSpecs(
	ctx context.Context,
	dir, platform string,
	specs []archiveSpec,
	client *http.Client,
	onProgress func(InstallProgress),
) (string, error) {
	if strings.TrimSpace(dir) == "" || !filepath.IsAbs(dir) {
		return "", ErrStorage
	}
	if ctx == nil {
		ctx = context.Background()
	}
	binRoot, err := privateBin(dir, true)
	if err != nil {
		return "", ErrStorage
	}
	defer binRoot.Close()
	binDir := filepath.Join(dir, "bin")

	emit := func(p InstallProgress) {
		if onProgress != nil {
			onProgress(p)
		}
	}

	// Stage into a temporary subdirectory inside <dir>/bin so partial files never
	// touch live binaries and cleanup is guaranteed on failure or cancellation.
	stageName := ".ffmpeg-stage-" + randomHex(8)
	if err := binRoot.Mkdir(stageName, 0o700); err != nil {
		return "", ErrStorage
	}
	stageDir := filepath.Join(binDir, stageName)
	defer os.RemoveAll(stageDir)

	stagedBins := map[string]string{}
	nSpecs := len(specs)
	for idx, spec := range specs {
		archivePath := filepath.Join(stageDir, fmt.Sprintf("archive-%d", idx))
		if err := downloadAndVerify(ctx, client, spec.url, spec.sha256, archivePath, func(dl, total int64) {
			pct := 0
			if total > 0 {
				part := float64(dl) / float64(total)
				if part > 1 {
					part = 1
				}
				// Reserve 0..85% for downloads across specs, 85..100% for extraction/verify.
				pct = int(((float64(idx) + part) / float64(nSpecs)) * 85.0)
			}
			emit(InstallProgress{
				Phase:           "downloading",
				DownloadedBytes: dl,
				TotalBytes:      total,
				Percent:         pct,
			})
		}); err != nil {
			return "", err
		}

		emit(InstallProgress{Phase: "extracting", Percent: 85 + ((idx * 10) / nSpecs)})
		extracted, err := extractTargets(archivePath, spec.format, spec.targets, stageDir)
		_ = os.Remove(archivePath)
		if err != nil {
			return "", err
		}
		for name, p := range extracted {
			if err := verifyExecutableFormat(p, platform); err != nil {
				return "", ErrInvalidBinary
			}
			stagedBins[name] = p
		}
	}

	ffName := ExecutableName("ffmpeg")
	if _, ok := stagedBins[ffName]; !ok {
		return "", ErrInvalidBinary
	}

	emit(InstallProgress{Phase: "verifying", Percent: 96})
	if err := ctx.Err(); err != nil {
		return "", err
	}

	// Publish binaries into <dir>/bin atomically.
	for name, stagedPath := range stagedBins {
		dst := filepath.Join(binDir, name)
		if runtime.GOOS != "windows" {
			_ = os.Chmod(stagedPath, 0o700)
		}
		if err := os.Rename(stagedPath, dst); err != nil {
			// On Windows, replacing an existing executable may require removing the old file first.
			if runtime.GOOS == "windows" {
				_ = os.Remove(dst)
				if rerr := os.Rename(stagedPath, dst); rerr != nil {
					return "", ErrStorage
				}
			} else {
				return "", ErrStorage
			}
		}
	}

	emit(InstallProgress{Phase: "verifying", Percent: 100})
	return filepath.Join(binDir, ffName), nil
}

func downloadAndVerify(
	ctx context.Context,
	client *http.Client,
	rawURL, expectedSHA, destPath string,
	onBytes func(downloaded, total int64),
) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return ErrDownloadFailed
	}
	req.Header.Set("User-Agent", "MyGo-MediaCore-FFmpeg-Installer/1.0")
	resp, err := client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("%w: %v", ErrDownloadFailed, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%w: HTTP %d", ErrDownloadFailed, resp.StatusCode)
	}
	if resp.ContentLength > maxArchiveBytes {
		return ErrChecksumMismatch
	}
	f, err := os.OpenFile(destPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return ErrStorage
	}
	defer f.Close()

	h := sha256.New()
	limited := io.LimitReader(resp.Body, maxArchiveBytes+1)
	buf := make([]byte, 256<<10)
	var written int64
	lastEmit := time.Time{}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, rerr := limited.Read(buf)
		if n > 0 {
			written += int64(n)
			if written > maxArchiveBytes {
				return ErrChecksumMismatch
			}
			if _, werr := f.Write(buf[:n]); werr != nil {
				return ErrStorage
			}
			_, _ = h.Write(buf[:n])
			now := time.Now()
			if onBytes != nil && (lastEmit.IsZero() || now.Sub(lastEmit) >= 150*time.Millisecond) {
				lastEmit = now
				onBytes(written, resp.ContentLength)
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("%w: %v", ErrDownloadFailed, rerr)
		}
	}
	if onBytes != nil {
		onBytes(written, resp.ContentLength)
	}
	if err := f.Sync(); err != nil {
		return ErrStorage
	}
	gotSHA := hex.EncodeToString(h.Sum(nil))
	if !strings.EqualFold(gotSHA, strings.TrimSpace(expectedSHA)) {
		return ErrChecksumMismatch
	}
	return nil
}

func extractTargets(archivePath, format string, targets []string, stageDir string) (map[string]string, error) {
	want := make(map[string]bool, len(targets))
	for _, t := range targets {
		want[strings.ToLower(t)] = true
	}
	extracted := map[string]string{}

	switch format {
	case "zip":
		zr, err := zip.OpenReader(archivePath)
		if err != nil {
			return nil, ErrInvalidBinary
		}
		defer zr.Close()
		for _, f := range zr.File {
			if !f.Mode().IsRegular() {
				continue
			}
			base, ok := matchArchiveBinaryPath(f.Name, want)
			if !ok {
				continue
			}
			if f.UncompressedSize64 > maxExecutableBytes {
				return nil, ErrInvalidBinary
			}
			rc, err := f.Open()
			if err != nil {
				return nil, ErrInvalidBinary
			}
			dst := filepath.Join(stageDir, "bin-"+base)
			err = copyBoundedFile(dst, rc, maxExecutableBytes)
			_ = rc.Close()
			if err != nil {
				return nil, err
			}
			extracted[base] = dst
		}
	case "tar.xz":
		f, err := os.Open(archivePath)
		if err != nil {
			return nil, ErrStorage
		}
		defer f.Close()
		xr, err := xz.NewReader(f)
		if err != nil {
			return nil, ErrInvalidBinary
		}
		tr := tar.NewReader(xr)
		for {
			hdr, err := tr.Next()
			if err == io.EOF {
				break
			}
			if err != nil {
				return nil, ErrInvalidBinary
			}
			if hdr.Typeflag != tar.TypeReg {
				continue
			}
			base, ok := matchArchiveBinaryPath(hdr.Name, want)
			if !ok {
				continue
			}
			if hdr.Size < 0 || hdr.Size > maxExecutableBytes {
				return nil, ErrInvalidBinary
			}
			dst := filepath.Join(stageDir, "bin-"+base)
			if err := copyBoundedFile(dst, tr, maxExecutableBytes); err != nil {
				return nil, err
			}
			extracted[base] = dst
		}
	default:
		return nil, ErrInvalidBinary
	}

	for _, t := range targets {
		if _, ok := extracted[t]; !ok {
			return nil, ErrInvalidBinary
		}
	}
	return extracted, nil
}

// matchArchiveBinaryPath matches strictly `<name>` or `<top>/bin/<name>`
// without allowing path traversal or unexpected nested executables.
func matchArchiveBinaryPath(entryName string, want map[string]bool) (string, bool) {
	cleaned := path.Clean(strings.ReplaceAll(entryName, `\`, "/"))
	if strings.HasPrefix(cleaned, "/") || strings.HasPrefix(cleaned, "..") {
		return "", false
	}
	parts := strings.Split(cleaned, "/")
	base := parts[len(parts)-1]
	if !want[strings.ToLower(base)] {
		return "", false
	}
	if len(parts) == 1 {
		return base, true
	}
	if len(parts) == 3 && parts[1] == "bin" && parts[0] != "" && parts[0] != "." && parts[0] != ".." {
		return base, true
	}
	return "", false
}

func copyBoundedFile(dst string, src io.Reader, limit int64) error {
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o700)
	if err != nil {
		return ErrStorage
	}
	n, err := io.Copy(out, io.LimitReader(src, limit+1))
	closeErr := out.Close()
	if err != nil || closeErr != nil || n == 0 || n > limit {
		_ = os.Remove(dst)
		if n > limit {
			return ErrInvalidBinary
		}
		return ErrStorage
	}
	return nil
}

// verifyExecutableFormat checks the binary header and CPU architecture on disk
// without loading the full static executable into memory.
func verifyExecutableFormat(binPath, platform string) error {
	switch platform {
	case "windows/arm64", "windows/amd64":
		f, err := pe.Open(binPath)
		if err != nil {
			return ErrInvalidBinary
		}
		defer f.Close()
		ok := f.Characteristics&pe.IMAGE_FILE_EXECUTABLE_IMAGE != 0 &&
			f.Characteristics&pe.IMAGE_FILE_DLL == 0 &&
			((platform == "windows/arm64" && f.Machine == pe.IMAGE_FILE_MACHINE_ARM64) ||
				(platform == "windows/amd64" && f.Machine == pe.IMAGE_FILE_MACHINE_AMD64))
		if !ok {
			return ErrInvalidBinary
		}
		return nil
	case "darwin/arm64", "darwin/amd64":
		// Support both single-arch Mach-O and universal (fat) Mach-O binaries.
		if ff, err := macho.OpenFat(binPath); err == nil {
			defer ff.Close()
			wantCPU := macho.CpuArm64
			if platform == "darwin/amd64" {
				wantCPU = macho.CpuAmd64
			}
			for _, arch := range ff.Arches {
				if arch.Type == macho.TypeExec && arch.Cpu == wantCPU {
					return nil
				}
			}
			return ErrInvalidBinary
		}
		f, err := macho.Open(binPath)
		if err != nil {
			return ErrInvalidBinary
		}
		defer f.Close()
		ok := f.Type == macho.TypeExec &&
			((platform == "darwin/arm64" && f.Cpu == macho.CpuArm64) ||
				(platform == "darwin/amd64" && f.Cpu == macho.CpuAmd64))
		if !ok {
			return ErrInvalidBinary
		}
		return nil
	case "linux/arm64", "linux/amd64":
		f, err := elf.Open(binPath)
		if err != nil {
			return ErrInvalidBinary
		}
		defer f.Close()
		ok := f.Entry != 0 &&
			(f.Type == elf.ET_EXEC || f.Type == elf.ET_DYN) &&
			((platform == "linux/arm64" && f.Machine == elf.EM_AARCH64) ||
				(platform == "linux/amd64" && f.Machine == elf.EM_X86_64))
		if !ok {
			return ErrInvalidBinary
		}
		return nil
	default:
		return ErrUnsupportedPlatform
	}
}

// Remove deletes only the managed ffmpeg and ffprobe executables inside
// <dir>/bin, leaving system installations untouched.
func Remove(dir string) error {
	bin, err := privateBin(dir, false)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	defer bin.Close()
	var firstErr error
	for _, base := range []string{"ffmpeg", "ffprobe"} {
		name := ExecutableName(base)
		fi, err := bin.Lstat(name)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if !fi.Mode().IsRegular() {
			if firstErr == nil {
				firstErr = ErrStorage
			}
			continue
		}
		if err := bin.Remove(name); err != nil && !errors.Is(err, os.ErrNotExist) && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// privateBin opens strictly the node's own <dir>/bin root without following
// symlinks outside dir.
func privateBin(dir string, create bool) (*os.Root, error) {
	if !filepath.IsAbs(dir) {
		return nil, ErrStorage
	}
	r, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	if create {
		if err := r.Mkdir("bin", 0o700); err != nil && !errors.Is(err, os.ErrExist) {
			return nil, err
		}
	}
	fi, err := r.Lstat("bin")
	if err != nil {
		return nil, err
	}
	if !fi.IsDir() {
		return nil, ErrStorage
	}
	return r.OpenRoot("bin")
}

func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
