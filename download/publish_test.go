package download

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/safefs"
)

// stagedJob creates a real task and private stage without starting a network writer.
func stagedJob(t *testing.T, q *Queue, state string, files map[string]string) job {
	t.Helper()
	ctx := t.Context()
	task, err := q.Submit(ctx, "caller", testSource())
	if err != nil {
		t.Fatal(err)
	}
	lib, err := q.library(ctx, "caller", task.LibraryID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := q.db.Exec(`UPDATE download_tasks SET state=? WHERE id=?`, state, task.ID); err != nil {
		t.Fatal(err)
	}
	j := job{Task: task, lib: lib, owner: "caller"}
	j.State = state
	if err := q.openStage(&j, true); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { j.stage.Close() })
	for name, data := range files {
		if err := j.stage.MkdirAll(filepath.Dir(name), 0700); err != nil {
			t.Fatal(err)
		}
		if err := j.stage.WriteFile(name, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	return j
}

// assertStageRemoved waits for worker cleanup after the durable terminal state is visible.
func assertStageRemoved(t *testing.T, j job) {
	t.Helper()
	for deadline := time.Now().Add(time.Second); ; {
		_, err := os.Lstat(filepath.Join(j.lib.Root, j.rel))
		if errors.Is(err, os.ErrNotExist) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("task staging retained", j.State, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestUnownedStage protects a pre-existing directory from adoption and cleanup.
func TestUnownedStage(t *testing.T) {
	q := testQueue(t)
	ctx := t.Context()
	task, err := q.Submit(ctx, "caller", testSource())
	if err != nil {
		t.Fatal(err)
	}
	lib, err := q.library(ctx, "caller", task.LibraryID)
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(lib.Root, q.host.Staging, "downloads", task.ID)
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, "existing.mp4")
	if err := os.WriteFile(file, []byte("original"), 0600); err != nil {
		t.Fatal(err)
	}
	j := job{Task: task, lib: lib}
	if err := q.openStage(&j, true); !errors.Is(err, ErrStorage) {
		t.Fatal("unowned directory accepted", err)
	}
	if _, err := q.Control(ctx, "caller", task.ID, "cancel"); err != nil {
		t.Fatal(err)
	}
	q.Cleanup(ctx)
	if b, err := os.ReadFile(file); err != nil || string(b) != "original" {
		t.Fatal("cleanup affected unowned content", err)
	}
}

// TestPublishCopiedRetry verifies that import retries reuse only a proven task-owned copy.
func TestPublishCopiedRetry(t *testing.T) {
	for _, existing := range []bool{false, true} {
		t.Run(map[bool]string{false: "plain", true: "equal-preexisting"}[existing], func(t *testing.T) {
			q := testQueue(t)
			ctx := t.Context()
			j := stagedJob(t, q, Publishing, map[string]string{"movie.mp4": "media"})
			base := filepath.Join(j.lib.Root, "movie.mp4")
			if existing {
				if err := os.WriteFile(base, []byte("media"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			copies := 0
			j.link = func(*os.Root, string, string) error { return errors.ErrUnsupported }
			q.host.CopyVerified = func(ctx context.Context, src, dst string) error {
				copies++
				_, err := safefs.StageCopyNoOverwrite(ctx, src, dst, "")
				return err
			}
			var first []string
			q.host.Indexed = func(_ context.Context, _, _ string, paths []string) error {
				if first == nil {
					first = slices.Clone(paths)
					return ErrOffline
				}
				if !slices.Equal(first, paths) {
					t.Errorf("retry published another name: %v instead of %v", paths, first)
				}
				return nil
			}
			if err := q.publish(ctx, &j); !errors.Is(err, ErrOffline) || len(first) != 1 || existing && first[0] == base {
				t.Fatal("unexpected first publication", first, err)
			}
			j.stage.Close()
			j.stage = nil
			q = NewQueue(q.db, q.host)
			if err := q.publish(ctx, &j); err != nil {
				t.Fatal("resuming publication", err)
			}
			defer j.stage.Close()
			if copies != 1 {
				t.Fatal("verified copy count", copies)
			}
		})
	}
}

// TestPublishNestedNames preserves colliding inputs and existing files through interrupted indexing.
func TestPublishNestedNames(t *testing.T) {
	q := testQueue(t)
	j := stagedJob(t, q, Publishing, map[string]string{"one/clip.mp4": "one", "two/clip.mp4": "two", "three/clip.mp4": "three"})
	for _, name := range []string{"clip.mp4", "clip (" + j.ID[:8] + ").mp4"} {
		if err := os.WriteFile(filepath.Join(j.lib.Root, name), []byte("one"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	var first []string
	q.host.Imported = func(_ context.Context, _ string, paths []string) error {
		if first == nil {
			first = slices.Clone(paths)
			return ErrOffline
		}
		if !slices.Equal(first, paths) {
			t.Error("publication changed on restart")
		}
		return nil
	}
	if err := q.publish(t.Context(), &j); !errors.Is(err, ErrOffline) || len(first) != 3 {
		t.Fatal("cannot publish same-name files", err, first)
	}
	j.stage.Close()
	q = NewQueue(q.db, q.host)
	stop := startQueue(t, q, &Engine{})
	defer stop()
	awaitTask(t, q, j.ID, Completed)
	assertStageRemoved(t, j)
	for i, want := range []string{"one", "three", "two"} {
		if b, err := os.ReadFile(first[i]); err != nil || string(b) != want || filepath.Base(first[i]) == "clip.mp4" || filepath.Base(first[i]) == "clip ("+j.ID[:8]+").mp4" {
			t.Fatal("wrong ownership or contents", i, string(b), err)
		}
	}
}

// TestPublishIdleCleanup covers terminal actions when no worker remains to remove the stage.
func TestPublishIdleCleanup(t *testing.T) {
	for _, tc := range []struct{ state, action string }{{Paused, "cancel"}, {Failed, "cancel"}, {Failed, "delete"}, {ImportFailed, "cancel"}, {Paused, "revoke"}} {
		t.Run(tc.state+"-"+tc.action, func(t *testing.T) {
			q := testQueue(t)
			j := stagedJob(t, q, tc.state, map[string]string{"clip.mp4": "media"})
			j.stage.Close()
			published := filepath.Join(j.lib.Root, "published.mp4")
			if err := os.Link(filepath.Join(j.lib.Root, j.rel, "clip.mp4"), published); err != nil {
				t.Fatal(err)
			}
			var err error
			if tc.action == "revoke" {
				err = q.Revoke(t.Context(), "caller")
			} else {
				_, err = q.Control(t.Context(), "caller", j.ID, tc.action)
			}
			if err != nil {
				t.Fatal(err)
			}
			assertStageRemoved(t, j)
			if b, err := os.ReadFile(published); err != nil || string(b) != "media" {
				t.Fatal("lost published file", err)
			}
		})
	}
}

// TestPublishCrashCleanup simulates records removed by SQL triggers and a crash during seeding.
func TestPublishCrashCleanup(t *testing.T) {
	q := testQueue(t)
	seed := stagedJob(t, q, Seeding, map[string]string{"clip.mp4": "media"})
	orphan := stagedJob(t, q, Paused, map[string]string{"clip.mp4": "partial"})
	paused := stagedJob(t, q, Paused, map[string]string{"clip.mp4": "resume"})
	for _, j := range []job{seed, orphan, paused} {
		j.stage.Close()
	}
	if _, err := q.db.Exec(`DELETE FROM download_tasks WHERE id=?`, orphan.ID); err != nil {
		t.Fatal(err)
	}
	unknown := filepath.Join(seed.lib.Root, q.host.Staging, "downloads", NewID())
	if err := os.Mkdir(unknown, 0700); err != nil {
		t.Fatal(err)
	}
	q = NewQueue(q.db, q.host)
	stop := startQueue(t, q, &Engine{Mobile: true, WiFi: func() bool { return false }})
	defer stop()
	awaitTask(t, q, seed.ID, Completed)
	assertStageRemoved(t, seed)
	assertStageRemoved(t, orphan)
	for _, p := range []string{unknown, filepath.Join(paused.lib.Root, paused.rel, "clip.mp4")} {
		if _, err := os.Stat(p); err != nil {
			t.Fatal("removed unrelated or resumable content", err)
		}
	}
}

// TestPublishChecksGrantAfterScan blocks indexing when authorization is withdrawn during the scan.
func TestPublishChecksGrantAfterScan(t *testing.T) {
	q := testQueue(t)
	j := stagedJob(t, q, Publishing, map[string]string{"clip.mp4": "media"})
	libs := q.host.Libraries
	denied, indexed := false, false
	q.host.Libraries = func(ctx context.Context, caller string) ([]Library, error) {
		if denied && caller != "" {
			return nil, nil
		}
		return libs(ctx, caller)
	}
	q.host.Imported = func(context.Context, string, []string) error { denied = true; return nil }
	q.host.Indexed = func(context.Context, string, string, []string) error { indexed = true; return nil }
	if err := q.publish(t.Context(), &j); !errors.Is(err, ErrForbidden) || indexed {
		t.Fatal("published despite revocation", indexed, err)
	}
}
