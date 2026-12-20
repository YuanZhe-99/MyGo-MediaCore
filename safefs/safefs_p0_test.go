package safefs

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
)

func TestPathWithinRootNonExistentRootUnderSymlinkedParent(t *testing.T) {
	base := t.TempDir()
	realDir := filepath.Join(base, "real")
	if err := os.MkdirAll(realDir, 0o755); err != nil {
		t.Fatal(err)
	}
	linkDir := filepath.Join(base, "link")
	if err := os.Symlink(realDir, linkDir); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	// Non-existent root under a symlinked ancestor (mirrors macOS /var -> /private/var).
	nonExistentRoot := filepath.Join(linkDir, "Backups")
	cand := filepath.Join(nonExistentRoot, "MEDIA-104")
	if _, err := PathWithinRoot(nonExistentRoot, cand); err != nil {
		t.Fatalf("PathWithinRoot failed for valid path under non-existent symlinked root: %v", err)
	}
	// Escape via .. must still be rejected!
	escape := filepath.Join(nonExistentRoot, "..", "outside.mp4")
	if _, err := PathWithinRoot(nonExistentRoot, escape); !errors.Is(err, ErrPathEscape) {
		t.Fatalf("expected ErrPathEscape for traversal, got %v", err)
	}
}

func TestLinkOrMoveNoOverwriteConcurrentRace(t *testing.T) {
	runRace := func(t *testing.T, name string) {
		t.Helper()
		dir := t.TempDir()
		dst := filepath.Join(dir, "target.mkv")
		const workers = 16
		srcs := make([]string, workers)
		payloads := make([]string, workers)
		for i := 0; i < workers; i++ {
			payloads[i] = fmt.Sprintf("WORKER-%02d-PAYLOAD-0123456789ABCDEF", i)
			srcs[i] = filepath.Join(dir, fmt.Sprintf("src-%02d.tmp", i))
			if err := os.WriteFile(srcs[i], []byte(payloads[i]), 0o600); err != nil {
				t.Fatal(err)
			}
		}

		start := make(chan struct{})
		var wins atomic.Int32
		var exists atomic.Int32
		var otherErrs atomic.Int32
		var winnerIdx atomic.Int32
		winnerIdx.Store(-1)

		var wg sync.WaitGroup
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-start
				err := LinkOrMoveNoOverwrite(srcs[idx], dst)
				if err == nil {
					wins.Add(1)
					winnerIdx.Store(int32(idx))
				} else if errors.Is(err, os.ErrExist) {
					exists.Add(1)
				} else {
					otherErrs.Add(1)
					t.Errorf("%s worker %d unexpected err: %v", name, idx, err)
				}
			}(i)
		}
		close(start)
		wg.Wait()

		if wins.Load() != 1 {
			t.Fatalf("%s: wins=%d exists=%d other=%d, want exactly 1 win", name, wins.Load(), exists.Load(), otherErrs.Load())
		}
		if exists.Load() != workers-1 {
			t.Fatalf("%s: exists=%d, want %d", name, exists.Load(), workers-1)
		}
		got, err := os.ReadFile(dst)
		if err != nil {
			t.Fatalf("%s: read winner dst: %v", name, err)
		}
		w := winnerIdx.Load()
		if string(got) != payloads[w] {
			t.Fatalf("%s: dst content corrupted/overwritten: got %q want %q", name, got, payloads[w])
		}
		// All losing sources must remain completely untouched on disk.
		for i := 0; i < workers; i++ {
			if int32(i) == w {
				continue
			}
			b, err := os.ReadFile(srcs[i])
			if err != nil || string(b) != payloads[i] {
				t.Fatalf("%s: losing source %d was damaged: err=%v got=%q", name, i, err, b)
			}
		}
	}

	t.Run("native_atomic_path", func(t *testing.T) {
		runRace(t, "native")
	})

	t.Run("exfat_smb_exclusive_fallback_no_overwrite", func(t *testing.T) {
		forceFallback := setTestForceNoLinkFallback(true)
		defer forceFallback()
		runRace(t, "fallback")
	})
}
