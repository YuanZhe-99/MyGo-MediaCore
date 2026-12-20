package download

import (
	"context"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// mobileStream delivers a prefix, stalls until cancellation and then accepts only a validated resume.
type mobileStream struct {
	hits atomic.Int32
}

// stalledRead represents a silent upstream that still observes cancellation.
type stalledRead struct{ context.Context }

// Read returns once the scheduler has stopped the active request.
func (s stalledRead) Read([]byte) (int, error) {
	<-s.Done()
	return 0, s.Err()
}

// RoundTrip performs no network I/O and verifies the second request uses the original validator.
func (s *mobileStream) RoundTrip(req *http.Request) (*http.Response, error) {
	h := make(http.Header)
	h.Set("ETag", `"v1"`)
	switch s.hits.Add(1) {
	case 1:
		body := io.MultiReader(strings.NewReader("part"), stalledRead{req.Context()})
		return &http.Response{StatusCode: 200, Header: h, Body: io.NopCloser(body), ContentLength: 8}, nil
	case 2:
		if req.Header.Get("Range") == "bytes=4-" && req.Header.Get("If-Range") == `"v1"` {
			h.Set("Content-Range", "bytes 4-7/8")
			return &http.Response{StatusCode: 206, Header: h, Body: io.NopCloser(strings.NewReader("more")), ContentLength: 4}, nil
		}
	}
	return nil, ErrTransfer
}

// mobileTask waits for the scheduler to become idle and checks its durable single-task projection.
func mobileTask(t *testing.T, q *Queue, state string) Task {
	t.Helper()
	synctest.Wait()
	rows, err := q.List(t.Context(), "")
	if err != nil || len(rows) != 1 || rows[0].State != state {
		t.Fatalf("want %s, got %+v, %v", state, rows, err)
	}
	return rows[0]
}

// TestMobileSchedulerNetwork checks offline startup, a mid-transfer drop and the timeout barrier.
func TestMobileSchedulerNetwork(t *testing.T) {
	for _, scenario := range []string{"network", "running-timeout", "offline-timeout"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				q := testQueue(t)
				ctx := t.Context()
				task, err := q.Submit(ctx, "", testSource())
				if err != nil {
					t.Fatal(err)
				}
				var wifi, service atomic.Bool
				s := &mobileStream{}
				engine := &Engine{Mobile: true, WiFi: wifi.Load, http: &http.Client{Transport: s}, Foreground: func(on bool) error {
					if service.Swap(on) == on {
						t.Error("unbalanced service transition", on)
					}
					return nil
				}}
				stop := startQueue(t, q, engine)
				defer func() { stop() }()
				mobileTask(t, q, WaitingWiFi)
				if s.hits.Load() != 0 || service.Load() {
					t.Fatal("started offline")
				}
				wifi.Store(true)
				q.Wake()
				if row := mobileTask(t, q, Running); row.Done != 4 || !service.Load() {
					t.Fatal("missing partial transfer", row)
				}
				if scenario != "running-timeout" {
					wifi.Store(false)
					q.Wake()
					mobileTask(t, q, WaitingWiFi)
				}
				if scenario != "network" {
					q.pauseMobile()
					if row := mobileTask(t, q, Paused); row.Reason != "timeout" || row.Done != 4 {
						t.Fatal("timeout lost reason or progress", row)
					}
				}
				if service.Load() || s.hits.Load() != 1 {
					t.Fatal("worker still active after interruption")
				}
				if scenario == "offline-timeout" {
					stop()
					q = NewQueue(q.db, q.host)
					stop = startQueue(t, q, engine)
					mobileTask(t, q, Paused)
				}
				wifi.Store(true)
				q.Wake()
				if scenario != "network" {
					time.Sleep(10 * time.Second)
					mobileTask(t, q, Paused)
					if s.hits.Load() != 1 || service.Load() {
						t.Fatal("timeout automatically resumed on Wi-Fi")
					}
					if _, err := q.Control(ctx, "", task.ID, "resume"); err != nil {
						t.Fatal(err)
					}
				}
				if row := mobileTask(t, q, Completed); row.Done != 8 || row.Reason != "" || service.Load() || s.hits.Load() != 2 {
					t.Fatal("resume failed", row, s.hits.Load())
				}
				lib, err := q.library(ctx, "", task.LibraryID)
				if err != nil {
					t.Fatal(err)
				}
				if b, err := os.ReadFile(filepath.Join(lib.Root, "movie.mp4")); err != nil || string(b) != "partmore" {
					t.Fatal("bad resumed data", string(b), err)
				}
			})
		})
	}
}

// TestMobileTimeoutBusy holds a real SQLite writer over the timeout and races explicit resume with retry.
func TestMobileTimeoutBusy(t *testing.T) {
	for _, resume := range []bool{false, true} {
		t.Run(map[bool]string{false: "durable", true: "explicit-resume"}[resume], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				q := testQueue(t)
				ctx := t.Context()
				q.db.SetMaxOpenConns(3)
				task, err := q.Submit(ctx, "", testSource())
				if err != nil {
					t.Fatal(err)
				}
				tx, err := q.db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback()
				if _, err = tx.Exec(`UPDATE download_tasks SET state=state`); err != nil {
					t.Fatal(err)
				}
				worker, cancel := context.WithCancel(ctx)
				defer cancel()
				q.active[task.ID] = cancel
				done := make(chan struct{})
				go func() { q.pauseMobile(); close(done) }()
				synctest.Wait()
				if worker.Err() == nil {
					t.Error("timeout waited for writer before cancelling")
				}
				if err := tx.Commit(); err != nil {
					t.Fatal(err)
				}
				if resume {
					if _, err := q.Control(ctx, "", task.ID, "resume"); err != nil {
						t.Error("resume during timeout persistence", err)
					}
				}
				<-done
				time.Sleep(6 * time.Second)
				reopened := NewQueue(q.db, q.host)
				if resume {
					if row := mobileTask(t, reopened, Queued); row.Reason != "" {
						t.Fatal("late pause overwrote resume", row)
					}
				} else if row := mobileTask(t, reopened, Paused); row.Reason != "timeout" {
					t.Fatal("timeout was lost", row)
				}
			})
		})
	}
}

// TestMobileTimeoutLongWriter holds SQLite beyond the callback deadline while Wi-Fi returns.
func TestMobileTimeoutLongWriter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := testQueue(t)
		q.db.SetMaxOpenConns(3)
		ctx := t.Context()
		if _, err := q.Submit(ctx, "", testSource()); err != nil {
			t.Fatal(err)
		}
		var wifi atomic.Bool
		s := &mobileStream{}
		engine := &Engine{Mobile: true, WiFi: wifi.Load, http: &http.Client{Transport: s}, Foreground: func(bool) error { return nil }}
		stop := startQueue(t, q, engine)
		defer stop()
		mobileTask(t, q, WaitingWiFi)
		tx, err := q.db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if _, err := tx.Exec(`UPDATE download_tasks SET state=state`); err != nil {
			t.Fatal(err)
		}
		go q.pauseMobile()
		synctest.Wait()
		time.Sleep(6 * time.Second)
		wifi.Store(true)
		q.Wake()
		synctest.Wait()
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		time.Sleep(3 * time.Second)
		if row := mobileTask(t, q, Paused); row.Reason != "timeout" || s.hits.Load() != 0 {
			t.Fatal("Wi-Fi bypassed pending timeout", row, s.hits.Load())
		}
	})
}

// TestMobileResumeBusy checks that an explicit resume survives a transient competing writer.
func TestMobileResumeBusy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := testQueue(t)
		q.db.SetMaxOpenConns(2)
		ctx := t.Context()
		task, err := q.Submit(ctx, "", testSource())
		if err != nil {
			t.Fatal(err)
		}
		q.pauseMobile()
		tx, err := q.db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if _, err = tx.Exec(`UPDATE download_tasks SET state=state`); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { _, err := q.Control(ctx, "", task.ID, "resume"); done <- err }()
		synctest.Wait()
		if err = tx.Commit(); err != nil {
			t.Fatal(err)
		}
		if err = <-done; err != nil {
			t.Fatal("resume lost to SQLite contention", err)
		}
		mobileTask(t, q, Queued)
	})
}
