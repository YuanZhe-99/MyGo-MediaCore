package watcher

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// TestIdleReviewBudget counts full reviews after startup, overflow and cancellation.
func TestIdleReviewBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		failure := make(chan struct{}, 1)
		e := eventLoop{Watcher: New(nil, 15*time.Second, 2, nil), failure: failure}
		var full atomic.Int32
		go e.listen(ctx, func(_ context.Context, all bool) {
			if all {
				full.Add(1)
				e.partial = false
			}
		})
		synctest.Wait()
		if full.Load() != 1 {
			t.Fatal("missing initial root review")
		}
		time.Sleep(30 * time.Minute)
		synctest.Wait()
		if full.Load() != 1 {
			t.Fatal("idle watcher repeated a root walk")
		}
		for range 1000 {
			failure <- struct{}{}
		}
		synctest.Wait()
		time.Sleep(15*time.Minute - time.Second)
		synctest.Wait()
		if full.Load() != 1 {
			t.Fatal("overflow bypassed repair cooldown")
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if full.Load() != 2 {
			t.Fatal("overflow did not produce one repair")
		}
		time.Sleep(30 * time.Minute)
		synctest.Wait()
		if full.Load() != 2 {
			t.Fatal("healthy repair left an obsolete review scheduled")
		}
		cancel()
		synctest.Wait()
		time.Sleep(2 * time.Hour)
		synctest.Wait()
		if full.Load() != 2 {
			t.Fatal("canceled watcher continued reviewing roots")
		}
	})
}

// TestDirectoryEventReader checks registration below the root and native reader shutdown.
func TestDirectoryEventReader(t *testing.T) {
	ctx := t.Context()
	s, err := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	root := t.TempDir()
	sub := filepath.Join(root, "nested")
	if err := os.Mkdir(sub, 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CreateLibrary(ctx, storage.Library{Name: "Watch", Roots: []string{root}}); err != nil {
		t.Fatal(err)
	}
	e := eventLoop{Watcher: New(s, time.Second, 2, nil), dirty: map[string]bool{}}
	defer e.closeSource()
	e.reload(ctx, true)
	if e.fs == nil || e.partial {
		t.Skip("native directory events unavailable")
	}
	if !e.dirs[sub] {
		t.Fatal("nested directory was not registered")
	}
	target := filepath.Join(sub, "video.mkv")
	if err := os.WriteFile(target, []byte{1}, 0600); err != nil {
		t.Fatal(err)
	}
	deadline := time.After(3 * time.Second)
	for {
		select {
		case ev, ok := <-e.events:
			if !ok {
				t.Fatal("native reader exited early")
			}
			if filepath.Clean(ev.Name) == target {
				return
			}
		case <-deadline:
			t.Fatal("no nested filesystem event")
		}
	}
}

// TestDirtyFileIsolation checks that observing one edit cannot retire a sibling.
func TestDirtyFileIsolation(t *testing.T) {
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
	calls := 0
	w := New(s, time.Second, 2, func(context.Context, identity.LibraryID) { calls++ })
	a, b := filepath.Join(root, "a.mp4"), filepath.Join(root, "b.mp4")
	for _, path := range []string{a, b} {
		if err := os.WriteFile(path, nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := w.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(a, []byte{1}, 0600); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		w.observePaths(ctx, lib.LibraryID, root, []string{a})
	}
	if _, ok := w.known[b]; !ok || len(w.missing) != 0 || calls != 1 {
		t.Fatal("dirty observation affected unrelated files or skipped stabilization")
	}
}

// TestNestedEventBurst checks that a directory and its children provide one sample per interval.
func TestNestedEventBurst(t *testing.T) {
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
	calls := 0
	w := New(s, time.Second, 2, func(context.Context, identity.LibraryID) { calls++ })
	r := watchRoot{lib.LibraryID, root}
	e := eventLoop{Watcher: w, roots: map[watchRoot]bool{r: true}, dirs: map[string]bool{}, dirty: map[string]bool{}}
	dir := filepath.Join(root, "new")
	nested := filepath.Join(dir, "nested")
	if err := os.MkdirAll(nested, 0700); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(nested, "clip.mkv")
	if err := os.WriteFile(file, []byte{1}, 0600); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{dir, nested, file} {
		e.mark(p)
	}
	e.flush(ctx)
	if calls != 0 {
		t.Fatal("one event burst satisfied two quiet intervals")
	}
	e.flush(ctx)
	if calls != 1 || len(e.dirty) != 0 {
		t.Fatal("stable nested file did not settle once")
	}
}

// TestLargeLibraryBurst checks duplicate events at capacity and recovery of a dropped edit.
func TestLargeLibraryBurst(t *testing.T) {
	root := t.TempDir()
	const size = 50000
	paths := make([]string, size)
	rs := rootSnapshot{cleanRoot: root, healthy: true, cur: make(map[string]fileSig, size)}
	for i := range paths {
		paths[i] = filepath.Join(root, strconv.Itoa(i)+".mkv")
		rs.cur[paths[i]] = fileSig{1, 1}
	}
	calls := 0
	w := New(nil, time.Second, 2, func(context.Context, identity.LibraryID) { calls++ })
	e := eventLoop{Watcher: w, dirty: make(map[string]bool)}
	w.apply(t.Context(), []rootSnapshot{rs}, 0, true)
	for _, p := range paths[:maxDirty] {
		e.mark(p)
	}
	for range 1000 {
		e.mark(paths[0])
	}
	if e.partial {
		t.Error("duplicate events scheduled a needless full repair")
	}
	last := paths[size-1]
	rs.cur[last] = fileSig{2, 2}
	e.mark(last)
	if !e.partial || len(e.dirty) != maxDirty || e.dirty[last] {
		t.Fatal("overflow was not bounded")
	}
	clear(e.dirty)
	w.apply(t.Context(), []rootSnapshot{rs}, 0, false)
	e.queuePending(root)
	if calls != 0 || len(e.dirty) != 1 || !e.dirty[last] {
		t.Fatal("repair failed to isolate the dropped edit")
	}
	w.apply(t.Context(), []rootSnapshot{{cleanRoot: root, healthy: true, paths: []string{last}, cur: map[string]fileSig{last: rs.cur[last]}}}, 0, false)
	if calls != 1 || len(w.known) != size || len(w.missing) != 0 {
		t.Fatal("repair did not preserve unrelated paths")
	}
}

// TestWatchRepairWithoutEvents checks fallback recovery and the bounded dirty set.
func TestWatchRepairWithoutEvents(t *testing.T) {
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
	calls := 0
	w := New(s, time.Second, 2, func(context.Context, identity.LibraryID) { calls++ })
	e := eventLoop{Watcher: w, dirs: map[string]bool{}, dirty: map[string]bool{}}
	r := watchRoot{lib.LibraryID, root}
	e.review(ctx, r, root, true)
	path := filepath.Join(root, "new.mkv")
	if err := os.WriteFile(path, []byte{1}, 0600); err != nil {
		t.Fatal(err)
	}
	e.review(ctx, r, root, false)
	if !e.partial || !e.dirty[path] || calls != 0 {
		t.Fatal("failed watch did not request a quiet sample")
	}
	w.observePaths(ctx, lib.LibraryID, root, []string{path})
	if calls != 1 {
		t.Fatal("repair failed to stabilize a new file")
	}
	e.partial = false
	for i := range maxDirty + 1 {
		e.mark(string(rune(i)))
	}
	if !e.partial || len(e.dirty) != maxDirty {
		t.Fatal("event burst escaped the dirty path budget")
	}
}
