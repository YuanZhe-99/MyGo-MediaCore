package download

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/safefs"
)

// TestPublishCopiedFileReplaced distinguishes another entry even with identical bytes and mtime.
func TestPublishCopiedFileReplaced(t *testing.T) {
	q := testQueue(t)
	j := stagedJob(t, q, Publishing, map[string]string{"clip.mp4": "media"})
	j.link = func(*os.Root, string, string) error { return errors.ErrUnsupported }
	q.host.CopyVerified = func(ctx context.Context, src, dst string) error {
		_, err := safefs.StageCopyNoOverwrite(ctx, src, dst, "")
		return err
	}
	q.host.Indexed = func(context.Context, string, string, []string) error { return ErrOffline }
	if err := q.publish(t.Context(), &j); !errors.Is(err, ErrOffline) {
		t.Fatal(err)
	}
	base := filepath.Join(j.lib.Root, "clip.mp4")
	fi, err := os.Stat(base)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(base, base+".removed"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(base, []byte("media"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(base, fi.ModTime(), fi.ModTime()); err != nil {
		t.Fatal(err)
	}
	q = NewQueue(q.db, q.host)
	q.host.Indexed = func(_ context.Context, _, _ string, paths []string) error {
		if paths[0] == base {
			t.Error("claimed another file with identical bytes and mtime")
		}
		return nil
	}
	if err := q.publish(t.Context(), &j); err != nil {
		t.Fatal(err)
	}
}

// TestPublishRetainsAlternateLink keeps a previously published link if a competing name disappears.
func TestPublishRetainsAlternateLink(t *testing.T) {
	q := testQueue(t)
	j := stagedJob(t, q, Publishing, map[string]string{"clip.mp4": "media"})
	base := filepath.Join(j.lib.Root, "clip.mp4")
	if err := os.WriteFile(base, []byte("other"), 0600); err != nil {
		t.Fatal(err)
	}
	q.host.Imported = func(context.Context, string, []string) error { return ErrOffline }
	if err := q.publish(t.Context(), &j); !errors.Is(err, ErrOffline) {
		t.Fatal(err)
	}
	if err := os.Remove(base); err != nil {
		t.Fatal(err)
	}
	q.host.Imported = nil
	if err := q.publish(t.Context(), &j); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(base); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("second link published on retry", err)
	}
}

// TestPublishCopyInterruptedBeforeMove resumes an already verified copy after a mount hold.
func TestPublishCopyInterruptedBeforeMove(t *testing.T) {
	q := testQueue(t)
	j := stagedJob(t, q, Publishing, map[string]string{"clip.mp4": "media"})
	j.link = func(*os.Root, string, string) error { return errors.ErrUnsupported }
	libs := q.host.Libraries
	guard, copies := false, 0
	q.host.Libraries = func(ctx context.Context, caller string) ([]Library, error) {
		all, err := libs(ctx, caller)
		all[0].Guarded = guard
		return all, err
	}
	q.host.CopyVerified = func(ctx context.Context, src, dst string) error {
		copies++
		_, err := safefs.StageCopyNoOverwrite(ctx, src, dst, "")
		guard = true
		return err
	}
	if err := q.publish(t.Context(), &j); !errors.Is(err, ErrGuarded) {
		t.Fatal("mount hold ignored", err)
	}
	j.stage.Close()
	j.stage = nil
	base := filepath.Join(j.lib.Root, "clip.mp4")
	if _, err := os.Stat(base); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("wrote to guarded library", err)
	}
	if err := os.WriteFile(base, []byte("media"), 0600); err != nil {
		t.Fatal(err)
	}
	guard = false
	q = NewQueue(q.db, q.host)
	var published string
	q.host.Indexed = func(_ context.Context, _, _ string, paths []string) error {
		published = paths[0]
		return nil
	}
	if err := q.publish(t.Context(), &j); err != nil {
		t.Fatal(err)
	}
	defer j.stage.Close()
	if published == "" || published == base || copies != 1 {
		t.Fatal("claimed a competing file or recopied", published, copies)
	}
}

// TestPublishReplacedDuringScan never assigns an unrelated replacement to the task's file IDs.
func TestPublishReplacedDuringScan(t *testing.T) {
	q := testQueue(t)
	j := stagedJob(t, q, Publishing, map[string]string{"clip.mp4": "media"})
	var indexed bool
	q.host.Imported = func(_ context.Context, _ string, paths []string) error {
		if err := os.Remove(paths[0]); err != nil {
			return err
		}
		return os.WriteFile(paths[0], []byte("other"), 0600)
	}
	q.host.Indexed = func(context.Context, string, string, []string) error { indexed = true; return nil }
	if err := q.publish(t.Context(), &j); err == nil || indexed {
		t.Fatal("indexed a replacement", indexed, err)
	}
	if b, err := os.ReadFile(filepath.Join(j.lib.Root, "clip.mp4")); err != nil || string(b) != "other" {
		t.Fatal("modified unrelated replacement", err)
	}
}

// TestPublishRejectsStageRedirection protects an outside directory during publication and cancellation.
func TestPublishRejectsStageRedirection(t *testing.T) {
	q := testQueue(t)
	j := stagedJob(t, q, Publishing, map[string]string{"clip.mp4": "media"})
	outside := t.TempDir()
	file := filepath.Join(outside, "private.mp4")
	if err := os.WriteFile(file, []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(file, filepath.Join(j.stage.Name(), "other.mp4")); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	if err := q.publish(t.Context(), &j); !errors.Is(err, ErrStorage) {
		t.Fatal("accepted symlink", err)
	}
	j.stage.Close()
	if _, err := q.db.Exec(`DELETE FROM download_tasks WHERE id=?`, j.ID); err != nil {
		t.Fatal(err)
	}
	q.Cleanup(t.Context())
	assertStageRemoved(t, j)
	if b, err := os.ReadFile(file); err != nil || string(b) != "keep" {
		t.Fatal("touched external file", err)
	}
}

// TestPublishStalledWorker interrupts a silent upstream on a guard or a SQL grant deletion.
func TestPublishStalledWorker(t *testing.T) {
	for _, mode := range []string{"guard", "revoke"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			q := testQueue(t)
			j := stagedJob(t, q, Queued, map[string]string{"movie.mp4": "resume"})
			j.stage.Close()
			var hold atomic.Bool
			libs := q.host.Libraries
			q.host.Libraries = func(ctx context.Context, caller string) ([]Library, error) {
				all, err := libs(ctx, caller)
				all[0].Guarded = hold.Load()
				return all, err
			}
			started, stopped := make(chan struct{}), make(chan struct{})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				close(started)
				<-r.Context().Done()
				close(stopped)
			}))
			defer srv.Close()
			engine := &Engine{Mobile: true, WiFi: func() bool { return true }, Foreground: func(bool) error { return nil }, http: &http.Client{Transport: fixtureTransport{srv.URL}}}
			stop := startQueue(t, q, engine)
			defer stop()
			select {
			case <-started:
			case <-time.After(5 * time.Second):
				t.Fatal("transfer did not start")
			}
			if mode == "guard" {
				hold.Store(true)
			} else if _, err := q.db.Exec(`DELETE FROM download_tasks WHERE id=?`, j.ID); err != nil {
				t.Fatal(err)
			}
			select {
			case <-stopped:
			case <-time.After(5 * time.Second):
				t.Fatal("upstream still active")
			}
			if mode == "guard" {
				awaitTask(t, q, j.ID, Paused)
				if b, err := os.ReadFile(filepath.Join(j.lib.Root, j.rel, "movie.mp4")); err != nil || string(b) != "resume" {
					t.Fatal("lost guarded partial", err)
				}
				if _, err := q.Control(ctx, "caller", j.ID, "resume"); !errors.Is(err, ErrGuarded) {
					t.Fatal("resumed on unhealthy root", err)
				}
				hold.Store(false)
				if _, err := q.Control(ctx, "caller", j.ID, "cancel"); err != nil {
					t.Fatal(err)
				}
			}
			assertStageRemoved(t, j)
			if _, err := os.Stat(filepath.Join(j.lib.Root, "movie.mp4")); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("interrupted download was published", err)
			}
		})
	}
}
