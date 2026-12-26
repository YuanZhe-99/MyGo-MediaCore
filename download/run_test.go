package download

import (
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/binary"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// fixtureTransport directs the test-only public hostname to an isolated synthetic media server.
type fixtureTransport struct{ url string }

// RoundTrip redirects only the test fixture. It leaves production address checks intact.
func (f fixtureTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Host != "example.org" {
		return nil, ErrInvalid
	}
	r = r.Clone(r.Context())
	r.URL.Scheme = "http"
	r.URL.Host = strings.TrimPrefix(f.url, "http://")
	return http.DefaultTransport.RoundTrip(r)
}

// TestRangeResume exercises both correct suffix delivery and a lying content range.
func TestRangeResume(t *testing.T) {
	for _, mode := range []string{"resume", "changed", "bad"} {
		t.Run(mode, func(t *testing.T) {
			root, e := os.OpenRoot(t.TempDir())
			if e != nil {
				t.Fatal(e)
			}
			defer root.Close()
			if e = root.WriteFile("movie.mp4", []byte("part"), 0600); e != nil {
				t.Fatal(e)
			}
			if e = root.WriteFile(".validator", []byte(`"v1"`), 0600); e != nil {
				t.Fatal(e)
			}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Range") != "bytes=4-" || r.Header.Get("If-Range") != `"v1"` {
					t.Error("missing range validator")
				}
				if mode == "changed" {
					w.Header().Set("ETag", `"v2"`)
					_, _ = w.Write([]byte("new"))
					return
				}
				w.Header().Set("ETag", `"v1"`)
				cr := "bytes 4-7/8"
				if mode == "bad" {
					cr = "bytes 3-6/7"
				}
				w.Header().Set("Content-Range", cr)
				w.WriteHeader(206)
				_, _ = w.Write([]byte("more"))
			}))
			defer srv.Close()
			e = direct(t.Context(), &http.Client{Transport: fixtureTransport{srv.URL}}, root, testSource().URI, 0, func(int64, int64) error { return nil })
			got, _ := root.ReadFile("movie.mp4")
			want := map[string]string{"resume": "partmore", "changed": "new", "bad": "part"}[mode]
			if string(got) != want || (e != nil) != (mode == "bad") {
				t.Fatal(e, string(got))
			}
		})
	}
}

// awaitTask bounds a live integration wait and fails immediately on any unexpected terminal state.
func awaitTask(t *testing.T, q *Queue, id, state string) Task {
	t.Helper()
	deadline := time.NewTimer(25 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(40 * time.Millisecond)
	defer tick.Stop()
	for {
		tasks, e := q.List(t.Context(), "")
		if e != nil {
			t.Fatal(e)
		}
		for _, task := range tasks {
			if task.ID != id {
				continue
			}
			if task.State == state {
				return task
			}
			if task.State == Failed || task.State == ImportFailed || task.State == Cancelled || task.State == Completed {
				t.Fatalf("wanted %s, got %+v", state, task)
			}
		}
		select {
		case <-deadline.C:
			t.Fatalf("waiting for %s: %+v", state, tasks)
		case <-tick.C:
		}
	}
}

// startQueue joins every worker before releasing the database and test roots.
func startQueue(t *testing.T, q *Queue, engine *Engine) func() {
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- q.Run(ctx, engine) }()
	return func() {
		cancel()
		if e := <-done; e != nil && !errors.Is(e, context.Canceled) {
			t.Error(e)
		}
	}
}

// TestTransferLifecycle proves publication precedes cleanup, retries never rewrite, and clearing keeps files.
func TestTransferLifecycle(t *testing.T) {
	for _, backend := range []string{"range", "managed"} {
		t.Run(backend, func(t *testing.T) {
			exe := os.Getenv("MEDIA_TEST_ARIA")
			if backend == "managed" && exe == "" {
				t.Skip("set MEDIA_TEST_ARIA")
			}
			q := testQueue(t)
			ctx := t.Context()
			lib, e := q.library(ctx, "", "main")
			if e != nil {
				t.Fatal(e)
			}
			original := filepath.Join(lib.Root, "movie.mp4")
			if e = os.WriteFile(original, []byte("original"), 0600); e != nil {
				t.Fatal(e)
			}
			data := bytes.Repeat([]byte("video data"), 8000)
			var hits, imports, active, starts atomic.Int32
			q.host.BeginTransfer = func(ctx context.Context, reason string) (context.Context, context.CancelFunc, bool) {
				starts.Add(1)
				active.Add(1)
				return ctx, func() { active.Add(-1) }, true
			}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if active.Load() != 1 {
					t.Error("unprotected download")
				}
				hits.Add(1)
				w.Header().Set("ETag", `"media"`)
				http.ServeContent(w, r, "movie.mp4", time.Time{}, bytes.NewReader(data))
			}))
			defer srv.Close()
			task, e := q.Submit(ctx, "caller", testSource())
			if e != nil {
				t.Fatal(e)
			}
			stage := filepath.Join(lib.Root, q.host.Staging, "downloads", task.ID, "movie.mp4")
			var published string
			q.host.Imported = func(ctx context.Context, id string, paths []string) error {
				if active.Load() != 0 {
					t.Error("import retained completed transfer")
				}
				if len(paths) != 1 || id != "main" {
					return ErrInvalid
				}
				a, e1 := os.Stat(paths[0])
				b, e2 := os.Stat(stage)
				if e1 != nil || e2 != nil || !os.SameFile(a, b) {
					t.Error("missing hard link", e1, e2)
					return ErrStorage
				}
				published = paths[0]
				if imports.Add(1) == 1 {
					return ErrStorage
				}
				return nil
			}
			engine := &Engine{http: &http.Client{Transport: fixtureTransport{srv.URL}}, Preferences: func() Settings { s := Defaults(); s.CustomPath = exe; return s }}
			if backend == "range" {
				engine.Mobile = true
				engine.WiFi = func() bool { return true }
				engine.Foreground = func(bool) error { return nil }
			}
			stop := startQueue(t, q, engine)
			defer stop()
			awaitTask(t, q, task.ID, ImportFailed)
			before := hits.Load()
			if _, e = q.Control(ctx, "caller", task.ID, "retry"); e != nil {
				t.Fatal(e)
			}
			awaitTask(t, q, task.ID, Completed)
			if before == 0 || hits.Load() != before || imports.Load() != 2 || starts.Load() != 1 || active.Load() != 0 {
				t.Fatal("unexpected transfer on retry")
			}
			if _, e = q.Control(ctx, "caller", task.ID, "delete"); e != nil {
				t.Fatal(e)
			}
			if b, e := os.ReadFile(published); e != nil || !bytes.Equal(b, data) {
				t.Fatal("published bytes changed", e)
			}
			if b, e := os.ReadFile(original); e != nil || string(b) != "original" {
				t.Fatal("existing file overwritten", e)
			}
		})
	}
}

// torrentFixture builds a v1 torrent for a single piece of synthetic test media.
func torrentFixture(data []byte, name string) []byte {
	hash := sha1.Sum(data)
	info := fmt.Sprintf("d6:lengthi%de4:name%d:%s12:piece lengthi16384e6:pieces20:%se", len(data), len(name), name, hash[:])
	return []byte("d4:info" + info + "e")
}

// TestTorrentBoundary pairs a safe torrent with traversal, malformed values and filtered tracker peers.
func TestTorrentBoundary(t *testing.T) {
	if _, e := parseTorrent(torrentFixture([]byte("media"), "clip.mp4")); e != nil {
		t.Fatal(e)
	}
	for _, b := range [][]byte{torrentFixture([]byte("media"), "../bad"), []byte("d4:infoi12ee"), []byte("d1:a1:b1:a1:ce"), bytes.Repeat([]byte("l"), 100)} {
		if _, e := parseTorrent(b); e == nil {
			t.Fatal("unsafe metadata accepted")
		}
	}
	var peers []byte
	for _, ip := range []string{"127.0.0.1", "192.168.1.10", "169.254.0.1", "10.0.0.1", "1.1.1.1", "8.8.8.8"} {
		peers = append(peers, netip.MustParseAddr(ip).AsSlice()...)
		peers = binary.BigEndian.AppendUint16(peers, 9123)
	}
	filtered := filterPeers(peers, map[netip.Addr]bool{netip.MustParseAddr("1.1.1.1"): true})
	if !bytes.Equal(filtered, peers[len(peers)-6:]) {
		t.Fatal("wrong peer set")
	}
}

// TestLiveSeedImport runs real aria2 against a complete local piece. No external swarm is contacted.
func TestLiveSeedImport(t *testing.T) {
	exe := os.Getenv("MEDIA_TEST_ARIA")
	if exe == "" {
		t.Skip("set MEDIA_TEST_ARIA")
	}
	ctx := t.Context()
	q := testQueue(t)
	data := bytes.Repeat([]byte("movie"), 3000)
	src := Request{RequestID: NewID(), LibraryID: "main", Torrent: torrentFixture(data, "seed.mp4")}
	task, e := q.Submit(ctx, "caller", src)
	if e != nil {
		t.Fatal(e)
	}
	lib, _ := q.library(ctx, "", "main")
	j := job{Task: task, lib: lib}
	if e = q.openStage(&j, true); e != nil {
		t.Fatal(e)
	}
	if e = j.stage.WriteFile("seed.mp4", data, 0600); e != nil {
		t.Fatal(e)
	}
	j.stage.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("d8:intervali60e5:peers0:e")) }))
	defer srv.Close()
	engine := &Engine{http: &http.Client{Transport: fixtureTransport{srv.URL}}, Preferences: func() Settings {
		s := Defaults()
		s.CustomPath = exe
		s.Seed = 1
		s.Trackers = []string{"https://example.org/announce"}
		return s
	}}
	stop := startQueue(t, q, engine)
	defer stop()
	awaitTask(t, q, task.ID, Seeding)
	srcInfo, e1 := os.Stat(filepath.Join(lib.Root, j.rel, "seed.mp4"))
	dst := filepath.Join(lib.Root, "seed.mp4")
	dstInfo, e2 := os.Stat(dst)
	if e1 != nil || e2 != nil || !os.SameFile(srcInfo, dstInfo) {
		t.Fatal("not linked during seeding", e1, e2)
	}
	if _, e = q.Control(ctx, "caller", task.ID, "cancel"); e != nil {
		t.Fatal(e)
	}
	if b, e := os.ReadFile(dst); e != nil || !bytes.Equal(b, data) {
		t.Fatal("cancel affected library", e)
	}
}
