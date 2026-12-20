package download

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"debug/elf"
	"debug/macho"
	"debug/pe"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

// DesktopVersion pins the standalone release, independently of the host application's version.
const DesktopVersion = "1.37.0-motrix.28"

// artifact describes one upstream archive and its expected digest.
type artifact struct{ suffix, sha string }

var releases = map[string]artifact{
	"windows/arm64": {"win32-arm64.zip", "2436c89f061aac48bd22b1361b1c0fe741ad2488cd08bab2ec832dcbd35243ec"},
	"windows/amd64": {"win32-x64.zip", "05d1116cb253eef51f1b5b3c8e98d47aed2ed299495114ab68e130855cffe7f6"},
	"linux/arm64":   {"linux-arm64.tar.gz", "2b67269740ee61b86a14f5aec21b85024a3d4fe543549cc774accd5c52322fd8"},
	"linux/amd64":   {"linux-x64.tar.gz", "b7a15e35309e59b26a4d36dd8d35d21dab407f4a5e5bbc55254ddbe2769fc3e9"},
	"darwin/arm64":  {"darwin-arm64.tar.gz", "6b80f9ac0b8b2b4a328985848ed8ca520be1716d52f7286981c1c5d8765699ea"},
	"darwin/amd64":  {"darwin-x64.tar.gz", "ef0abfc7e6cfce64053b10c15deb3422656169f3736c02766a3a10a5e514eeb2"},
}

// executableName gives the platform leaf of the independently managed process.
func executableName() string {
	if runtime.GOOS == "windows" {
		return "aria2c.exe"
	}
	return "aria2c"
}

// FindEngine searches an explicit selection, the private install, the bundle, then system packages.
// Inputs: bundle points to the directory holding the optional executable.
func FindEngine(custom, stateDir, bundle string) (string, error) {
	if runtime.GOOS == "android" {
		return "", ErrEngine
	}
	name := executableName()
	paths := []string{custom, filepath.Join(stateDir, "bin", name), filepath.Join(bundle, name)}
	if runtime.GOOS != "windows" {
		for _, prefix := range []string{"/opt/homebrew/bin", "/usr/local/bin", "/usr/bin", "/opt/local/bin"} {
			paths = append(paths, filepath.Join(prefix, name))
		}
	}
	if p, e := exec.LookPath(name); e == nil {
		paths = append(paths, p)
	}
	for _, p := range paths {
		if !filepath.IsAbs(p) {
			continue
		}
		if runtime.GOOS == "windows" && !strings.EqualFold(filepath.Ext(p), ".exe") {
			continue
		}
		fi, e := os.Stat(p)
		if e == nil && fi.Mode().IsRegular() && (runtime.GOOS == "windows" || fi.Mode()&0111 != 0) {
			return filepath.Clean(p), nil
		}
	}
	return "", ErrEngine
}

// matchesPlatform verifies the actual executable format and target before installing.
func matchesPlatform(data []byte, platform string) bool {
	r := bytes.NewReader(data)
	switch platform {
	case "windows/arm64", "windows/amd64":
		f, e := pe.NewFile(r)
		if e != nil {
			return false
		}
		defer f.Close()
		return f.Characteristics&pe.IMAGE_FILE_EXECUTABLE_IMAGE != 0 && f.Characteristics&pe.IMAGE_FILE_DLL == 0 && (platform == "windows/arm64" && f.Machine == pe.IMAGE_FILE_MACHINE_ARM64 || platform == "windows/amd64" && f.Machine == pe.IMAGE_FILE_MACHINE_AMD64)
	case "darwin/arm64", "darwin/amd64":
		f, e := macho.NewFile(r)
		if e != nil {
			return false
		}
		defer f.Close()
		return f.Type == macho.TypeExec && (platform == "darwin/arm64" && f.Cpu == macho.CpuArm64 || platform == "darwin/amd64" && f.Cpu == macho.CpuAmd64)
	case "linux/arm64", "linux/amd64":
		f, e := elf.NewFile(r)
		if e != nil {
			return false
		}
		defer f.Close()
		return f.Entry != 0 && (f.Type == elf.ET_EXEC || f.Type == elf.ET_DYN) && (platform == "linux/arm64" && f.Machine == elf.EM_AARCH64 || platform == "linux/amd64" && f.Machine == elf.EM_X86_64)
	}
	return false
}

// unpack checks the whole archive before unpacking exactly one bounded ordinary file into memory.
func unpack(data []byte, platform string) ([]byte, error) {
	a, ok := releases[platform]
	sum := sha256.Sum256(data)
	if !ok || hex.EncodeToString(sum[:]) != a.sha {
		return nil, ErrInvalid
	}
	const maxSize = 48 << 20
	var exe []byte
	if strings.HasSuffix(a.suffix, ".zip") {
		z, e := zip.NewReader(bytes.NewReader(data), int64(len(data)))
		if e != nil || len(z.File) != 1 {
			return nil, ErrInvalid
		}
		f := z.File[0]
		if f.Name != "aria2c.exe" || !f.Mode().IsRegular() || f.UncompressedSize64 > maxSize {
			return nil, ErrInvalid
		}
		r, e := f.Open()
		if e != nil {
			return nil, ErrInvalid
		}
		defer r.Close()
		exe, e = readBounded(r, maxSize)
		if e != nil {
			return nil, e
		}
	} else {
		gz, e := gzip.NewReader(bytes.NewReader(data))
		if e != nil {
			return nil, ErrInvalid
		}
		defer gz.Close()
		tr := tar.NewReader(io.LimitReader(gz, maxSize+32768))
		f, e := tr.Next()
		if e != nil || f.Name != "aria2c" || f.Typeflag != tar.TypeReg || f.Size > maxSize {
			return nil, ErrInvalid
		}
		exe, e = readBounded(tr, maxSize)
		if e != nil {
			return nil, e
		}
		if _, e = tr.Next(); e != io.EOF {
			return nil, ErrInvalid
		}
	}
	if !matchesPlatform(exe, platform) {
		return nil, ErrInvalid
	}
	return exe, nil
}

// Install downloads only the pinned release. The operation has no system-wide side effects.
func Install(ctx context.Context, stateDir string) (string, error) {
	platform := runtime.GOOS + "/" + runtime.GOARCH
	a, ok := releases[platform]
	if !ok || !filepath.IsAbs(stateDir) {
		return "", ErrEngine
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	url := "https://github.com/motrixapp/aria2/releases/download/v" + DesktopVersion + "/aria2c-" + DesktopVersion + "-" + a.suffix
	r, e := http.NewRequestWithContext(ctx, "GET", url, nil)
	if e != nil {
		return "", ErrInvalid
	}
	c := publicClient()
	defer c.CloseIdleConnections()
	resp, e := c.Do(r)
	if e != nil {
		return "", ErrOffline
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return "", ErrOffline
	}
	data, e := readBounded(resp.Body, 20<<20)
	if e != nil {
		return "", e
	}
	return installArchive(ctx, stateDir, data)
}

// privateBin opens only the device's own bin directory, never a redirected install location.
func privateBin(dir string, create bool) (*os.Root, error) {
	if !filepath.IsAbs(dir) {
		return nil, ErrStorage
	}
	r, e := os.OpenRoot(dir)
	if e != nil {
		return nil, e
	}
	defer r.Close()
	if create {
		if e = r.Mkdir("bin", 0700); e != nil && !errors.Is(e, os.ErrExist) {
			return nil, e
		}
	}
	fi, e := r.Lstat("bin")
	if e != nil || !fi.IsDir() {
		return nil, ErrStorage
	}
	return r.OpenRoot("bin")
}

// installArchive publishes a complete verified executable without replacing an unknown file.
func installArchive(ctx context.Context, dir string, data []byte) (string, error) {
	exe, e := unpack(data, runtime.GOOS+"/"+runtime.GOARCH)
	if e != nil {
		return "", e
	}
	bin, e := privateBin(dir, true)
	if e != nil {
		return "", ErrStorage
	}
	defer bin.Close()
	name, tmp := executableName(), ".install-"+NewID()
	p := filepath.Join(dir, "bin", name)
	if fi, e := bin.Lstat(name); e == nil {
		if fi.Mode().IsRegular() && fi.Size() == int64(len(exe)) {
			if old, e := bin.ReadFile(name); e == nil && bytes.Equal(old, exe) {
				return p, nil
			}
		}
		return "", ErrConflict
	}
	f, e := bin.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0700)
	if e != nil {
		return "", ErrStorage
	}
	defer bin.Remove(tmp)
	_, e = f.Write(exe)
	if errors.Join(e, f.Sync(), f.Close()) != nil {
		return "", ErrStorage
	}
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	if e = bin.Link(tmp, name); e != nil {
		return "", ErrStorage
	}
	return p, nil
}

// RemovePrivate removes only the executable under the device's private bin directory.
func RemovePrivate(dir string) error {
	bin, e := privateBin(dir, false)
	if e != nil {
		return e
	}
	defer bin.Close()
	fi, e := bin.Lstat(executableName())
	if e != nil {
		return e
	}
	if !fi.Mode().IsRegular() {
		return ErrStorage
	}
	return bin.Remove(executableName())
}
