package download

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// TestPrivateInstallBoundary verifies integrity and search order without network access.
func TestPrivateInstallBoundary(t *testing.T) {
	if runtime.GOOS == "android" {
		t.Skip("desktop install")
	}
	dir, bundle := t.TempDir(), t.TempDir()
	name := executableName()
	ctx := t.Context()
	if _, e := installArchive(ctx, dir, []byte("invalid")); !errors.Is(e, ErrInvalid) {
		t.Fatal(e)
	}
	if _, e := os.Stat(filepath.Join(dir, "bin")); !errors.Is(e, os.ErrNotExist) {
		t.Fatal("bad archive touched destination")
	}
	if e := os.Mkdir(filepath.Join(dir, "bin"), 0700); e != nil {
		t.Fatal(e)
	}
	custom := filepath.Join(t.TempDir(), name)
	private := filepath.Join(dir, "bin", name)
	bundled := filepath.Join(bundle, name)
	for _, p := range []string{bundled, private, custom} {
		if e := os.WriteFile(p, []byte("test"), 0700); e != nil {
			t.Fatal(e)
		}
		if got, e := FindEngine(custom, dir, bundle); e != nil || got != p {
			t.Fatal(got, e)
		}
	}
	if e := RemovePrivate(dir); e != nil {
		t.Fatal(e)
	}
	if got, e := FindEngine("", dir, bundle); e != nil || got != bundled {
		t.Fatal(got, e)
	}
}

// TestLiveInstall verifies a real platform archive, the program version and removal in an isolated profile.
func TestLiveInstall(t *testing.T) {
	source := os.Getenv("MEDIA_TEST_ARCHIVE")
	if source == "" {
		t.Skip("set MEDIA_TEST_ARCHIVE to a release file or online")
	}
	dir := t.TempDir()
	var p string
	var e error
	if source == "online" {
		p, e = Install(t.Context(), dir)
	} else {
		b, err := os.ReadFile(source)
		if err != nil {
			t.Fatal(err)
		}
		p, e = installArchive(t.Context(), dir, b)
		b[len(b)/2] ^= 1
		if _, err = installArchive(t.Context(), dir, b); !errors.Is(err, ErrInvalid) {
			t.Fatal("corrupted archive accepted", err)
		}
	}
	if e != nil {
		t.Fatal(e)
	}
	output, e := exec.CommandContext(t.Context(), p, "--version").Output()
	if e != nil || !strings.Contains(string(output), DesktopVersion) {
		t.Fatal(e)
	}
	t.Log(strings.SplitN(string(output), "\n", 2)[0])
	if e = RemovePrivate(dir); e != nil {
		t.Fatal(e)
	}
	if _, e = os.Stat(p); !errors.Is(e, os.ErrNotExist) {
		t.Fatal("still installed")
	}
}
