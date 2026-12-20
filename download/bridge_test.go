package download

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

// TestBridgeEntityChange makes a failed resume recoverable without mixing bytes from two versions.
func TestBridgeEntityChange(t *testing.T) {
	root, e := os.OpenRoot(t.TempDir())
	if e != nil {
		t.Fatal(e)
	}
	defer root.Close()
	for name, data := range map[string]string{"movie.mp4": "old", "movie.mp4.aria2": "partial", ".validator": `"v1"`} {
		if e = root.WriteFile(name, []byte(data), 0600); e != nil {
			t.Fatal(e)
		}
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"v2"`)
		_, _ = io.WriteString(w, "updated")
	}))
	defer srv.Close()
	client := &http.Client{Transport: fixtureTransport{srv.URL}}
	for _, resume := range []bool{true, false} {
		addr, stop, e := directBridge(t.Context(), client, testSource().URI, root)
		if e != nil {
			t.Fatal(e)
		}
		r, e := http.NewRequestWithContext(t.Context(), "GET", addr, nil)
		if e != nil {
			t.Fatal(e)
		}
		if resume {
			r.Header.Set("Range", "bytes=3-")
		}
		res, e := http.DefaultClient.Do(r)
		if e != nil {
			stop()
			t.Fatal(e)
		}
		data, e := io.ReadAll(res.Body)
		res.Body.Close()
		stop()
		if e != nil {
			t.Fatal(e)
		}
		if resume {
			if res.StatusCode != 412 {
				t.Fatal("accepted mixed range", res.StatusCode)
			}
			continue
		}
		if res.StatusCode != 200 || string(data) != "updated" {
			t.Fatalf("new attempt still pinned to stale content: %d", res.StatusCode)
		}
		for _, file := range []string{"movie.mp4", "movie.mp4.aria2"} {
			if _, e := root.Stat(file); !os.IsNotExist(e) {
				t.Fatal("old partial retained", file, e)
			}
		}
	}
}

// TestLiveEngineExitRetry kills only this fixture's private process during a blocked transfer.
// The same durable task must succeed on an explicit retry with a fresh process.
func TestLiveEngineExitRetry(t *testing.T) {
	exe := os.Getenv("MEDIA_TEST_ARIA")
	if exe == "" {
		t.Skip("supply aria2")
	}
	q := testQueue(t)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	ready := make(chan struct{})
	var seen atomic.Bool
	data := bytes.Repeat([]byte("fixture"), 16000)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !seen.Swap(true) {
			close(ready)
			select {
			case <-ctx.Done():
			case <-r.Context().Done():
			}
			return
		}
		w.Header().Set("ETag", `"fixture"`)
		http.ServeContent(w, r, "movie.mp4", time.Time{}, bytes.NewReader(data))
	}))
	defer srv.Close()
	engine := &Engine{http: &http.Client{Transport: fixtureTransport{srv.URL}}, Preferences: func() Settings { s := Defaults(); s.CustomPath = exe; return s }}
	task, e := q.Submit(ctx, "", testSource())
	if e != nil {
		t.Fatal(e)
	}
	stop := startQueue(t, q, engine)
	defer stop()
	select {
	case <-ready:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	engine.mu.Lock()
	p := engine.proc
	engine.mu.Unlock()
	if p == nil {
		t.Fatal("no private process")
	}
	if e = p.cmd.Process.Kill(); e != nil {
		t.Fatal(e)
	}
	awaitTask(t, q, task.ID, Failed)
	if _, e = q.Control(ctx, "", task.ID, "retry"); e != nil {
		t.Fatal(e)
	}
	awaitTask(t, q, task.ID, Completed)
	lib, e := q.library(ctx, "", "main")
	if e != nil {
		t.Fatal(e)
	}
	got, e := os.ReadFile(filepath.Join(lib.Root, "movie.mp4"))
	if e != nil || !bytes.Equal(got, data) {
		t.Fatal("incomplete retry", len(got), e)
	}
}
