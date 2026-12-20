package download

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	_ "modernc.org/sqlite"
)

// testQueue gives each device a real private directory, library and SQLite database.
func testQueue(t *testing.T) *Queue {
	t.Helper()
	dir := t.TempDir()
	lib := t.TempDir()
	db, e := sql.Open("sqlite", filepath.Join(dir, "db.sqlite"))
	if e != nil {
		t.Fatal(e)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { db.Close() })
	if _, e = db.Exec(Schema); e != nil {
		t.Fatal(e)
	}
	return NewQueue(db, Host{StateDir: dir, Staging: ".test-staging", Libraries: func(context.Context, string) ([]Library, error) {
		return []Library{{Target{"main", "Home", false}, lib}}, nil
	}})
}

// testSource contains a private query that must stay out of diagnostics and public responses.
func testSource() Request {
	return Request{RequestID: NewID(), LibraryID: "main", URI: "https://example.org/movie.mp4?token=private-source"}
}

// TestQueueProtocol covers two independent nodes, offline retargeting, lost replies, holds and revocation.
func TestQueueProtocol(t *testing.T) {
	ctx := t.Context()
	origin, target := testQueue(t), testQueue(t)
	var down, drop, hold, deny atomic.Bool
	libs := target.host.Libraries
	target.host.Libraries = func(ctx context.Context, caller string) ([]Library, error) {
		if deny.Load() {
			return nil, nil
		}
		all, e := libs(ctx, caller)
		all[0].Guarded = hold.Load()
		return all, e
	}
	mux := http.NewServeMux()
	target.Register(func(pattern string, h http.HandlerFunc) { mux.Handle(pattern, h) }, func(context.Context) string { return "caller" })
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" && drop.Swap(false) {
			rt := httptest.NewRecorder()
			mux.ServeHTTP(rt, r)
			w.WriteHeader(503)
			return
		}
		mux.ServeHTTP(w, r)
	}))
	defer server.Close()
	remote := Remote{server.Client(), strings.TrimPrefix(server.URL, "https://")}
	origin.host.Peer = func(context.Context, string) (Remote, error) {
		if down.Load() {
			return Remote{}, ErrOffline
		}
		return remote, nil
	}
	req := testSource()
	first, e := origin.Dispatch(ctx, "other", req)
	if e != nil || first.State != Queued {
		t.Fatalf("submit: %+v, %v", first, e)
	}
	list, e := remote.List(ctx)
	if e != nil || len(list) != 1 || list[0] != first {
		t.Fatal(list, e)
	}
	var raw []byte
	if e = target.db.QueryRow(`SELECT payload FROM download_tasks`).Scan(&raw); e != nil || bytes.Contains(raw, []byte("private-source")) {
		t.Fatal("unprotected payload", e)
	}
	if _, e = target.Control(ctx, "different", first.ID, "cancel"); !errors.Is(e, ErrForbidden) {
		t.Fatal(e)
	}
	hold.Store(true)
	if _, e = remote.Control(ctx, first.ID, "pause"); !errors.Is(e, ErrGuarded) {
		t.Fatal(e)
	}
	if offers, e := origin.Refresh(ctx, "other"); e != nil || len(offers) != 1 || !offers[0].Guarded {
		t.Fatal(offers, e)
	}
	hold.Store(false)
	for _, action := range []string{"pause", "resume", "cancel", "delete"} {
		if _, e = remote.Control(ctx, first.ID, action); e != nil {
			t.Fatal(action, e)
		}
	}
	if tasks, e := remote.List(ctx); e != nil || len(tasks) != 0 {
		t.Fatal(tasks, e)
	}
	again, e := origin.Dispatch(ctx, "other", req)
	if e != nil || again.ID != first.ID || again.State != cleared {
		t.Fatal(again, e)
	}
	req.URI += "-different"
	if _, e = target.Submit(ctx, "caller", req); !errors.Is(e, ErrConflict) {
		t.Fatal(e)
	}
	down.Store(true)
	store := NewCenter(origin, &Engine{Mobile: true})
	for _, bt := range []Request{
		{RequestID: NewID(), LibraryID: "main", URI: "magnet:?xt=urn:btih:" + strings.Repeat("a", 40)},
		{RequestID: NewID(), LibraryID: "main", Torrent: torrentFixture([]byte("clip"), "clip.mp4")},
	} {
		waiting, err := origin.Dispatch(ctx, "other", bt)
		if err != nil || waiting.State != Waiting {
			t.Fatal("cannot delegate", waiting, err)
		}
		pending := Item{Task: waiting, Pending: true, Peer: "other"}
		if err = store.Control(ctx, pending, "local", "main"); !errors.Is(err, ErrEngine) {
			t.Fatalf("store channel consumed pending torrent: %v", err)
		}
		if rows, err := origin.Outbox(ctx, "other"); err != nil || len(rows) != 1 || rows[0].RequestID != bt.RequestID {
			t.Fatal("pending job lost", rows, err)
		}
		if err = store.Control(ctx, pending, "cancel", ""); err != nil {
			t.Fatal(err)
		}
	}
	offline := testSource()
	if row, e := origin.Dispatch(ctx, "other", offline); e != nil || row.State != Waiting {
		t.Fatal(row, e)
	}
	origin = NewQueue(origin.db, origin.host)
	if _, e = origin.TakeLocal(ctx, offline.RequestID, "unknown"); !errors.Is(e, ErrForbidden) {
		t.Fatal(e)
	}
	store = NewCenter(origin, &Engine{Mobile: true})
	if err := store.Control(ctx, Item{Task: Task{ID: offline.RequestID}, Pending: true, Peer: "other"}, "local", "main"); err != nil {
		t.Fatal("direct link unavailable on store build", err)
	}
	if local, e := origin.List(ctx, ""); e != nil || len(local) != 1 || local[0].State != Queued || local[0].RequestID != offline.RequestID {
		t.Fatal(local, e)
	}
	retry := testSource()
	if _, e = origin.Dispatch(ctx, "other", retry); e != nil {
		t.Fatal(e)
	}
	down.Store(false)
	drop.Store(true)
	if e = origin.Replay(ctx, "other"); e != nil {
		t.Fatal(e)
	}
	if _, e = origin.TakeLocal(ctx, retry.RequestID, "main"); !errors.Is(e, ErrConflict) {
		t.Fatal("duplicated an unconfirmed request", e)
	}
	if e = origin.Replay(ctx, "other"); e != nil {
		t.Fatal(e)
	}
	if pending, e := origin.Outbox(ctx, ""); e != nil || len(pending) != 0 {
		t.Fatal(pending, e)
	}
	if tasks, e := remote.List(ctx); e != nil || len(tasks) != 1 || tasks[0].RequestID != retry.RequestID {
		t.Fatal(tasks, e)
	}
	down.Store(true)
	if _, e = origin.Dispatch(ctx, "other", testSource()); e != nil {
		t.Fatal(e)
	}
	down.Store(false)
	deny.Store(true)
	if e = origin.Replay(ctx, "other"); !errors.Is(e, ErrForbidden) {
		t.Fatal(e)
	}
	if pending, e := origin.Outbox(ctx, ""); e != nil || len(pending) != 0 {
		t.Fatal(pending, e)
	}
	if ts, e := remote.List(ctx); e != nil || len(ts) != 0 {
		t.Fatal(ts, e)
	}
	if e = target.Revoke(ctx, "caller"); e != nil {
		t.Fatal(e)
	}
}

// TestConcurrentSubmission verifies durable duplicate handling under real concurrent delivery.
func TestConcurrentSubmission(t *testing.T) {
	q := testQueue(t)
	req := testSource()
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if _, e := q.Submit(t.Context(), "caller", req); e != nil {
				t.Error(e)
			}
		})
	}
	wg.Wait()
	if tasks, e := q.List(t.Context(), "caller"); e != nil || len(tasks) != 1 {
		t.Fatal(tasks, e)
	}
	if task, e := q.Submit(t.Context(), "another", req); e != nil || task.State != Queued {
		t.Fatal(task, e)
	}
}

// TestDownloadBoundary verifies server-side projection, default denial and strict input fields.
func TestDownloadBoundary(t *testing.T) {
	q := testQueue(t)
	var caller string
	mux := http.NewServeMux()
	q.Register(func(pattern string, h http.HandlerFunc) { mux.Handle(pattern, h) }, func(context.Context) string { return caller })
	request := func(method, path string, body io.Reader) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest(method, base+path, body))
		return w
	}
	if w := request("GET", "targets", nil); w.Code != 403 {
		t.Fatal(w.Code)
	}
	caller = "trusted"
	if w := request("GET", "targets", nil); w.Code != 200 || strings.Contains(strings.ToLower(w.Body.String()), "root") {
		t.Fatal(w.Code, w.Body.String())
	}
	raw, _ := json.Marshal(testSource())
	if w := request("POST", "tasks", strings.NewReader(string(raw[:len(raw)-1])+`,"dir":"external"}`)); w.Code != 400 {
		t.Fatal(w.Code)
	}
	if w := request("POST", "tasks", bytes.NewReader(raw)); w.Code != 200 || strings.Contains(w.Body.String(), "private-source") {
		t.Fatal(w.Code, w.Body.String())
	}
	remote := Destination{Target: Target{LibraryID: "a"}, Peer: "desktop", Platform: "darwin", Offline: true}
	local := Destination{Target: Target{LibraryID: "b"}}
	if d, ok := DefaultTarget([]Destination{local, remote}); !ok || d != remote {
		t.Fatal(d, ok)
	}
	if _, ok := DefaultTarget([]Destination{remote, remote}); ok {
		t.Fatal("silently selected ambiguous device")
	}
}

// TestSourcePolicy pairs normal media inputs with private-network and path rejections.
func TestSourcePolicy(t *testing.T) {
	for _, s := range []string{"file:///tmp/movie.mp4", "http://localhost/x", "http://127.0.0.1/", "https://[::ffff:127.0.0.1]/", "http://169.254.169.254/", "http://[fe80::1%25eth0]/", "http://10.0.0.1/", "http://100.64.0.1/", "http://[::1]/", "http://192.168.1.1/", "http://[64:ff9b::7f00:1]/", "https://u:p@site.example/x", "http://2130706433/", "magnet:?xt=urn:btih:" + strings.Repeat("a", 40) + "&tr=http://127.0.0.1/"} {
		r := testSource()
		r.URI = s
		if r.validate() == nil {
			t.Errorf("accepted %s", s)
		}
	}
	for _, s := range []string{"https://example.org/film.mp4?part=1", "http://[2606:4700:4700::1111]/a", "magnet:?xt=urn:btih:" + strings.Repeat("a", 40) + "&tr=udp://tracker.example.org:8080/announce"} {
		r := testSource()
		r.URI = s
		if r.validate() != nil {
			t.Errorf("rejected %s", s)
		}
	}
	for _, s := range []string{"..", "x/y", `..\x`, "C:folder", "x.", "CON.mp4", "nul", string(rune(0))} {
		if component(s) {
			t.Error(s)
		}
	}
}
