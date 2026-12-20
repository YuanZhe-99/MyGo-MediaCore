package safefs

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestLinkOrMoveNoOverwriteCaseOnlyRename(t *testing.T) {
	dir := t.TempDir()
	lower := filepath.Join(dir, "media-104.mkv")
	upper := filepath.Join(dir, "MEDIA-104.mkv")
	if err := os.WriteFile(lower, []byte("case-payload"), 0o600); err != nil {
		t.Fatal(err)
	}

	if err := LinkOrMoveNoOverwrite(lower, upper); err != nil {
		t.Fatalf("LinkOrMoveNoOverwrite case-only: %v", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "MEDIA-104.mkv" {
		names := make([]string, len(entries))
		for i, e := range entries {
			names[i] = e.Name()
		}
		t.Fatalf("dir entries = %v, want [MEDIA-104.mkv]", names)
	}
	got, err := os.ReadFile(upper)
	if err != nil || string(got) != "case-payload" {
		t.Fatalf("renamed payload = %q err=%v", got, err)
	}

	// MoveNoOverwrite also succeeds for same-volume case-only rename.
	if usedCopy, _, err := MoveNoOverwrite(context.Background(), upper, lower, "", false); err != nil || usedCopy {
		t.Fatalf("MoveNoOverwrite case-only: usedCopy=%v err=%v", usedCopy, err)
	}
	entries, _ = os.ReadDir(dir)
	if len(entries) != 1 || entries[0].Name() != "media-104.mkv" {
		t.Fatalf("expected media-104.mkv after MoveNoOverwrite, got %+v", entries)
	}

	// Distinct file with colliding case must still return os.ErrExist on case-insensitive FS.
	other := filepath.Join(dir, "other.mkv")
	if err := os.WriteFile(other, []byte("other-payload"), 0o600); err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS == "windows" || runtime.GOOS == "darwin" {
		if err := LinkOrMoveNoOverwrite(other, upper); !errors.Is(err, os.ErrExist) {
			t.Fatalf("expected os.ErrExist for distinct case-colliding file, got %v", err)
		}
		if b, _ := os.ReadFile(lower); string(b) != "case-payload" {
			t.Fatalf("existing file overwritten: %q", b)
		}
	}

	// Fallback path (when atomic rename-no-replace is forced off) also handles case-only rename.
	restore := setTestForceNoLinkFallback(true)
	defer restore()
	if err := LinkOrMoveNoOverwrite(lower, upper); err != nil {
		t.Fatalf("fallback case-only rename: %v", err)
	}
	foundUpper := false
	entries, _ = os.ReadDir(dir)
	for _, e := range entries {
		if e.Name() == "MEDIA-104.mkv" {
			foundUpper = true
		}
		if strings.HasPrefix(e.Name(), ".media-case-") {
			t.Fatalf("leftover temp file %q", e.Name())
		}
	}
	if !foundUpper {
		t.Fatal("expected MEDIA-104.mkv after fallback case-only rename")
	}
}

func TestCheckRootHealthAndMarker(t *testing.T) {
	// Empty path -> no_roots.
	if h := CheckRootHealth("", "", 0); h.Healthy || h.Reason != ReasonRootMissing || h.DetailCode != DetailNoRoots {
		t.Fatalf("empty root = %+v", h)
	}

	base := t.TempDir()
	// Missing path -> root_missing.
	missing := filepath.Join(base, "does-not-exist")
	if h := CheckRootHealth(missing, "", 0); h.Healthy || h.Reason != ReasonRootMissing || h.Status != RootStatusUnhealthy {
		t.Fatalf("missing root = %+v", h)
	}

	// Regular file -> root_missing + not_directory.
	filePath := filepath.Join(base, "not-a-dir")
	if err := os.WriteFile(filePath, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if h := CheckRootHealth(filePath, "", 0); h.Healthy || h.Reason != ReasonRootMissing || h.DetailCode != DetailNotDirectory {
		t.Fatalf("file root = %+v", h)
	}

	// Empty new root with priorAvailable == 0 is healthy.
	root := filepath.Join(base, "lib")
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	if h := CheckRootHealth(root, "", 0); !h.Healthy || h.Status != RootStatusHealthy || h.MarkerPresent {
		t.Fatalf("empty fresh root = %+v", h)
	}

	// Empty root with priorAvailable >= 1 -> root_empty_mount.
	if h := CheckRootHealth(root, "", 1); h.Healthy || h.Reason != ReasonRootEmptyMount {
		t.Fatalf("empty prior root = %+v", h)
	}

	// OS junk entries alone still count as empty mount.
	for _, junk := range []string{".DS_Store", "Thumbs.db", "desktop.ini"} {
		if err := os.WriteFile(filepath.Join(root, junk), []byte("j"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, junkDir := range []string{"$RECYCLE.BIN", "System Volume Information"} {
		if err := os.MkdirAll(filepath.Join(root, junkDir), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if h := CheckRootHealth(root, "", 5); h.Healthy || h.Reason != ReasonRootEmptyMount {
		t.Fatalf("junk-only root = %+v", h)
	}

	// EnsureRootMarker creates marker once and is idempotent.
	tok1, present, err := EnsureRootMarker(root)
	if err != nil || !present || len(tok1) != 32 {
		t.Fatalf("EnsureRootMarker = (%q, %v, %v)", tok1, present, err)
	}
	tok2, present2, err := EnsureRootMarker(root)
	if err != nil || !present2 || tok2 != tok1 {
		t.Fatalf("second EnsureRootMarker = (%q, %v, %v), want %q", tok2, present2, err, tok1)
	}

	// Even with matching marker, priorAvailable >= 1 with only junk is still empty mount.
	if h := CheckRootHealth(root, tok1, 2); h.Healthy || h.Reason != ReasonRootEmptyMount {
		t.Fatalf("marker+junk-only root = %+v", h)
	}

	// Add real file -> healthy and marker matches.
	if err := os.WriteFile(filepath.Join(root, "MEDIA-104.mkv"), []byte("v"), 0o600); err != nil {
		t.Fatal(err)
	}
	h := CheckRootHealth(root, tok1, 2)
	if !h.Healthy || !h.MarkerPresent || h.MarkerToken != tok1 || h.RootHash != HashRootPath(root) {
		t.Fatalf("healthy root = %+v", h)
	}

	// Wrong expected token -> root_io_error + root_marker_mismatch.
	if h := CheckRootHealth(root, "00000000000000000000000000000000", 2); h.Healthy || h.Reason != ReasonRootIOError || h.DetailCode != DetailRootMarkerMismatch {
		t.Fatalf("mismatched marker = %+v", h)
	}

	// Missing marker when expected -> root_empty_mount.
	if err := os.Remove(filepath.Join(root, RootMarkerFilename())); err != nil {
		t.Fatal(err)
	}
	if h := CheckRootHealth(root, tok1, 2); h.Healthy || h.Reason != ReasonRootEmptyMount {
		t.Fatalf("missing expected marker = %+v", h)
	}
}

func TestHashRootPath(t *testing.T) {
	if HashRootPath("   ") != "" {
		t.Fatal("expected empty hash for blank path")
	}
	h1 := HashRootPath(filepath.Join("C:", "Media", "Main"))
	h2 := HashRootPath(filepath.Join("C:", "Media", "Other"))
	if len(h1) != 64 || h1 == h2 {
		t.Fatalf("unexpected hashes: %q vs %q", h1, h2)
	}
	if strings.Contains(h1, "Media") {
		t.Fatalf("hash leaked raw path: %q", h1)
	}
	if runtime.GOOS == "windows" || runtime.GOOS == "darwin" {
		hLower := HashRootPath(filepath.Join("c:", "media", "main"))
		if h1 != hLower {
			t.Fatalf("expected case-insensitive hash match on %s: %q vs %q", runtime.GOOS, h1, hLower)
		}
	}
}

func TestShouldTripMassDeleteGuard(t *testing.T) {
	cases := []struct {
		prior, vanished int
		want            bool
	}{
		{0, 0, false},
		{2, 2, false},
		{3, 2, false},
		{3, 3, true},
		{9, 8, false},
		{9, 9, true},
		{10, 4, false},
		{10, 5, true},
		{10, 6, true},
	}
	for _, tc := range cases {
		if got := ShouldTripMassDeleteGuard(tc.prior, tc.vanished); got != tc.want {
			t.Errorf("ShouldTripMassDeleteGuard(%d, %d) = %v, want %v", tc.prior, tc.vanished, got, tc.want)
		}
	}
}

func TestValidateRelPathForTargetOS(t *testing.T) {
	valid := []string{
		"MEDIA-104.mkv",
		"Studio/2026/MEDIA-104.mkv",
		"合集/MEDIA-104 が.mkv",
		"CONSOLE.mkv",
		"file.with.dots.mp4",
		"a.CON",
		"COM10.mkv",
	}
	for _, p := range valid {
		if err := ValidateRelPathForTargetOS(p, "windows"); err != nil {
			t.Errorf("windows unexpectedly rejected %q: %v", p, err)
		}
		if err := ValidateRelPathForTargetOS(p, "linux"); err != nil {
			t.Errorf("linux unexpectedly rejected %q: %v", p, err)
		}
	}

	universalBad := []string{
		"",
		"/abs.mkv",
		"trailing/",
		"a//b.mkv",
		"a\\b.mkv",
		".",
		"..",
		"a/../b.mkv",
		"a/./b.mkv",
		"bad\x00name.mkv",
		"bad\x1fname.mkv",
		"bad\x7fname.mkv",
		string([]byte{0xff, 0xfe}),
		"nfd-か\u3099.mkv",
	}
	for _, p := range universalBad {
		for _, goos := range []string{"windows", "linux", "darwin"} {
			if err := ValidateRelPathForTargetOS(p, goos); !errors.Is(err, ErrInvalidRelPath) {
				t.Errorf("%s expected ErrInvalidRelPath for %q, got %v", goos, p, err)
			}
		}
	}

	windowsOnlyBad := []string{
		"MEDIA:104?.mkv",
		"a<b.mkv",
		"a>b.mkv",
		`a"b.mkv`,
		"a|b.mkv",
		"a*b.mkv",
		"CON",
		"con.mkv",
		"NUL.txt",
		"sub/prn.tar.gz",
		"AUX",
		"com1.mp4",
		"LPT9.mkv",
		"trailing-dot.",
		"trailing-space ",
		"dir./file.mkv",
		"dir /file.mkv",
	}
	for _, p := range windowsOnlyBad {
		err := ValidateRelPathForTargetOS(p, "windows")
		if !errors.Is(err, ErrInvalidRelPath) {
			t.Errorf("windows expected ErrInvalidRelPath for %q, got %v", p, err)
		}
		if err != nil && strings.Contains(err.Error(), "MEDIA:104") {
			t.Errorf("error leaked raw path: %v", err)
		}
		if err := ValidateRelPathForTargetOS(p, "linux"); err != nil {
			t.Errorf("linux unexpectedly rejected %q: %v", p, err)
		}
	}

	// Host wrapper matches runtime.GOOS.
	if err := ValidateRelPathForOS("Studio/MEDIA-104.mkv"); err != nil {
		t.Fatalf("ValidateRelPathForOS valid: %v", err)
	}
	if runtime.GOOS == "windows" {
		if err := ValidateRelPathForOS("MEDIA:104?.mkv"); !errors.Is(err, ErrInvalidRelPath) {
			t.Fatalf("ValidateRelPathForOS on windows expected ErrInvalidRelPath, got %v", err)
		}
	}
}
