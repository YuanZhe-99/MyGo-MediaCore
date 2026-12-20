package download

import (
	"context"
	"errors"
	"os"
	"testing"
	"testing/synctest"
	"time"
)

// TestDirectImportIsNeverSeeding checks the state persisted while the process shuts down.
func TestDirectImportIsNeverSeeding(t *testing.T) {
	q := testQueue(t)
	ctx := t.Context()
	src := testSource()
	task, e := q.Submit(ctx, "", src)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = q.db.Exec(`UPDATE download_tasks SET state='publishing'`); e != nil {
		t.Fatal(e)
	}
	lib, e := q.library(ctx, "", "main")
	if e != nil {
		t.Fatal(e)
	}
	j := job{Task: task, lib: lib, source: src}
	j.State = Publishing
	if e = q.openStage(&j, true); e != nil {
		t.Fatal(e)
	}
	defer j.stage.Close()
	if e = j.stage.WriteFile("clip.mp4", []byte("media"), os.FileMode(0600)); e != nil {
		t.Fatal(e)
	}
	if e = q.publish(ctx, &j); e != nil {
		t.Fatal(e)
	}
	rows, e := q.List(ctx, "")
	if e != nil || len(rows) != 1 || rows[0].State == Seeding {
		t.Fatal("direct link reported as seeding", rows, e)
	}
}

// TestPairedPlatformDefault uses the exact GOOS/GOARCH strings sent by real pairing clients.
func TestPairedPlatformDefault(t *testing.T) {
	mac := Destination{Peer: "mac", Platform: "darwin/arm64", Target: Target{LibraryID: "main"}, Offline: true}
	pc := Destination{Peer: "pc", Platform: "windows/amd64", Target: Target{LibraryID: "main"}}
	if got, ok := DefaultTarget([]Destination{pc, mac}); !ok || got != mac {
		t.Fatal("missing default for paired Mac", got, ok)
	}
	mac.Guarded = true
	if got, ok := DefaultTarget([]Destination{mac, pc}); !ok || got != pc {
		t.Fatal("paused library selected", got, ok)
	}
}

// TestStartupWriteContention proves a concurrent initial submit cannot permanently stop the scheduler.
func TestStartupWriteContention(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := testQueue(t)
		q.db.SetMaxOpenConns(2)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		task, e := q.Submit(ctx, "", testSource())
		if e != nil {
			t.Fatal(e)
		}
		tx, e := q.db.BeginTx(ctx, nil)
		if e != nil {
			t.Fatal(e)
		}
		defer tx.Rollback()
		if _, e = tx.Exec(`UPDATE download_tasks SET state=state`); e != nil {
			t.Fatal(e)
		}
		done := make(chan error, 1)
		go func() { done <- q.Run(ctx, &Engine{Mobile: true, WiFi: func() bool { return false }}) }()
		synctest.Wait()
		select {
		case e := <-done:
			t.Fatalf("scheduler stopped during initial write: %v", e)
		default:
		}
		if e = tx.Commit(); e != nil {
			t.Fatal(e)
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		ts, e := q.List(ctx, "")
		if e != nil || len(ts) != 1 || ts[0].ID != task.ID || ts[0].State != WaitingWiFi {
			t.Fatal(ts, e)
		}
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	})
}
