package watcher

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

func TestWatcherLockFreeCallbackRecordKnownForgetAndVanishing(t *testing.T) {
	ctx := context.Background()
	st, err := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), func() time.Time {
		return time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	root := t.TempDir()
	keep := filepath.Join(root, "KEEP-001.mp4")
	gone := filepath.Join(root, "GONE-002.wmv")
	_ = os.WriteFile(keep, []byte("keep-bytes"), 0o600)
	_ = os.WriteFile(gone, []byte("gone-bytes"), 0o600)

	// Files under skipped system directories must be ignored completely.
	for _, skipDir := range []string{"@eaDir", "$RECYCLE.BIN", "System Volume Information", ".hidden"} {
		d := filepath.Join(root, skipDir)
		_ = os.MkdirAll(d, 0o755)
		_ = os.WriteFile(filepath.Join(d, "IGNORED-001.mp4"), []byte("x"), 0o600)
	}

	lib, err := st.CreateLibrary(ctx, storage.Library{Name: "Watch", Roots: []string{root}})
	if err != nil {
		t.Fatal(err)
	}

	var w *Watcher
	calls := 0
	unlockedInCallback := false
	w = New(st, time.Second, 2, func(_ context.Context, _ identity.LibraryID) {
		calls++
		// Must not deadlock: w.mu is released before invoking onReady.
		if w.mu.TryLock() {
			unlockedInCallback = true
			w.mu.Unlock()
		}
		w.RecordKnown(keep)
	})

	// Baseline poll.
	if _, err := w.Poll(ctx); err != nil {
		t.Fatal(err)
	}

	// RecordKnown suppresses sync-written new files (including .wmv).
	syncedNew := filepath.Join(root, "SYNC-003.wmv")
	_ = os.WriteFile(syncedNew, []byte("synced-wmv"), 0o600)
	w.RecordKnown(syncedNew)
	for i := 0; i < 3; i++ {
		if ready, err := w.Poll(ctx); err != nil || len(ready) != 0 {
			t.Fatalf("RecordKnown file triggered onReady on poll %d: ready=%v err=%v", i, ready, err)
		}
	}

	// Forget suppresses sync-deleted files.
	_ = os.Remove(syncedNew)
	w.Forget(syncedNew)
	for i := 0; i < 3; i++ {
		if ready, err := w.Poll(ctx); err != nil || len(ready) != 0 {
			t.Fatalf("Forgotten file triggered onReady on poll %d: ready=%v err=%v", i, ready, err)
		}
	}

	// Adding a file inside @eaDir must not trigger.
	_ = os.WriteFile(filepath.Join(root, "@eaDir", "NEW-999.mp4"), []byte("y"), 0o600)
	for i := 0; i < 3; i++ {
		if ready, err := w.Poll(ctx); err != nil || len(ready) != 0 {
			t.Fatalf("@eaDir file triggered onReady: %v err=%v", ready, err)
		}
	}

	// External deletion of GONE-002.wmv on a healthy root triggers after quietPolls=2 consecutive absences.
	_ = os.Remove(gone)
	if ready, err := w.Poll(ctx); err != nil || len(ready) != 0 {
		t.Fatalf("vanishing file triggered too early (poll 1): ready=%v err=%v", ready, err)
	}
	ready, err := w.Poll(ctx)
	if err != nil || len(ready) != 1 || ready[0] != lib.LibraryID || calls != 1 {
		t.Fatalf("vanishing file did not trigger on poll 2: ready=%v calls=%d err=%v", ready, calls, err)
	}
	if !unlockedInCallback {
		t.Fatal("w.mu was still held while invoking onReady")
	}
	// Poll 3 should be quiet again.
	if ready, err := w.Poll(ctx); err != nil || len(ready) != 0 {
		t.Fatalf("expected 0 triggers on poll 3 after vanish settled, got %v err=%v", ready, err)
	}
}

func TestWatcherUnhealthyRootSilenceAndCancel(t *testing.T) {
	ctx := context.Background()
	st, err := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	root := filepath.Join(t.TempDir(), "nas")
	_ = os.MkdirAll(root, 0o755)
	_ = os.WriteFile(filepath.Join(root, "A-001.mp4"), []byte("a"), 0o600)
	_ = os.WriteFile(filepath.Join(root, "B-002.mp4"), []byte("b"), 0o600)
	_, err = st.CreateLibrary(ctx, storage.Library{Name: "NAS", Roots: []string{root}})
	if err != nil {
		t.Fatal(err)
	}

	w := New(st, time.Second, 2, nil)
	if _, err := w.Poll(ctx); err != nil {
		t.Fatal(err)
	}

	// Replace root with empty mountpoint -> CheckRootHealth flags unhealthy, 0 triggers across 3 polls.
	backup := root + ".bak"
	if err := os.Rename(root, backup); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if ready, err := w.Poll(ctx); err != nil || len(ready) != 0 {
			t.Fatalf("empty mount triggered on poll %d: %v err=%v", i, ready, err)
		}
	}
	// Missing root directory -> 0 triggers across 3 polls.
	_ = os.RemoveAll(root)
	for i := 0; i < 3; i++ {
		if ready, err := w.Poll(ctx); err != nil || len(ready) != 0 {
			t.Fatalf("missing root triggered on poll %d: %v err=%v", i, ready, err)
		}
	}

	// Restore root and verify known entries were retained (no spurious re-trigger).
	if err := os.Rename(backup, root); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if ready, err := w.Poll(ctx); err != nil || len(ready) != 0 {
			t.Fatalf("restored root triggered spurious event on poll %d: %v err=%v", i, ready, err)
		}
	}

	// Context cancellation inside WalkDir aborts immediately with context.Canceled.
	cancelCtx, cancel := context.WithCancel(ctx)
	origWalk := walkDirFn
	visited := 0
	walkDirFn = func(r string, fn fs.WalkDirFunc) error {
		return origWalk(r, func(p string, d fs.DirEntry, err error) error {
			visited++
			if visited == 2 {
				cancel()
			}
			return fn(p, d, err)
		})
	}
	t.Cleanup(func() { walkDirFn = origWalk })
	if _, err := w.Poll(cancelCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from Poll, got %v", err)
	}
	if visited > 2 {
		t.Fatalf("WalkDir did not stop on cancel: visited=%d", visited)
	}
}
