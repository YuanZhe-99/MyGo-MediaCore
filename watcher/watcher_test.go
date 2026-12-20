package watcher

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// TestWatcherRequiresConsecutiveStablePolls alternates two file signatures during an in-place write.
func TestWatcherRequiresConsecutiveStablePolls(t *testing.T) {
	ctx := t.Context()
	s, err := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	root := t.TempDir()
	lib, err := s.CreateLibrary(ctx, storage.Library{Name: "Watch", Roots: []string{root}})
	if err != nil {
		t.Fatal(err)
	}
	w := New(s, time.Second, 2, nil)
	target := filepath.Join(root, "video.mp4")
	observe := func(size int64) []identity.LibraryID {
		t.Helper()
		f, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY, 0600)
		if err != nil {
			t.Fatal(err)
		}
		if err = f.Truncate(size); err != nil {
			t.Fatal(err)
		}
		if err = f.Close(); err != nil {
			t.Fatal(err)
		}
		at := time.Unix(1000, 0)
		if err = os.Chtimes(target, at, at); err != nil {
			t.Fatal(err)
		}
		ready, err := w.Poll(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return ready
	}
	for i, size := range []int64{128, 256, 128, 256} {
		if ready := observe(size); len(ready) > 0 {
			t.Fatalf("trigger at changing sample %d: %v", i, ready)
		}
	}
	if ready := observe(256); len(ready) != 1 || ready[0] != lib.LibraryID {
		t.Fatalf("stable file ignored: %v", ready)
	}
}

func TestWatcherWaitsForFileStabilityBeforeTriggering(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	st, err := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	root := t.TempDir()
	lib, err := st.CreateLibrary(ctx, storage.Library{Name: "Watch Lib", Roots: []string{root}})
	if err != nil {
		t.Fatal(err)
	}

	var calls []identity.LibraryID
	w := New(st, time.Second, 2, func(_ context.Context, lid identity.LibraryID) {
		calls = append(calls, lid)
	})

	// Initial baseline poll.
	if _, err := w.Poll(ctx); err != nil {
		t.Fatal(err)
	}

	// New file appears while still being written (size grows between polls).
	target := filepath.Join(root, "MEDIA-505.mp4")
	if err := os.WriteFile(target, []byte("chunk1"), 0o600); err != nil {
		t.Fatal(err)
	}
	if ready, _ := w.Poll(ctx); len(ready) != 0 {
		t.Fatalf("expected 0 ready on first observation, got %v", ready)
	}
	// File grows -> stability counter must reset!
	if err := os.WriteFile(target, []byte("chunk1-chunk2-final"), 0o600); err != nil {
		t.Fatal(err)
	}
	if ready, _ := w.Poll(ctx); len(ready) != 0 {
		t.Fatalf("expected 0 ready while file is still growing, got %v", ready)
	}
	// Next poll with unchanged size/mtime reaches quietPolls=2 and triggers!
	ready, err := w.Poll(ctx)
	if err != nil || len(ready) != 1 || ready[0] != lib.LibraryID || len(calls) != 1 {
		t.Fatalf("expected stabilized trigger for %s, got ready=%v calls=%v err=%v", lib.LibraryID, ready, calls, err)
	}

	// Aborted/deleted file during pending phase must be pruned without triggering or leaking memory.
	tempDrop := filepath.Join(root, "MEDIA-999.mp4")
	if err := os.WriteFile(tempDrop, []byte("partial"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if _, ok := w.pending[tempDrop]; !ok {
		t.Fatal("expected tempDrop in pending after first observation")
	}
	_ = os.Remove(tempDrop)
	if ready, err := w.Poll(ctx); err != nil || len(ready) != 0 {
		t.Fatalf("removed pending file should not trigger ready=%v err=%v", ready, err)
	}
	if _, ok := w.pending[tempDrop]; ok {
		t.Fatal("expected vanished pending entry to be pruned")
	}
}
