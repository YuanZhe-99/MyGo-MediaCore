package core

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	fetch "github.com/YuanZhe-99/MyGo-MediaCore/fetchcore"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// lookupSite supplies a deterministic HTTP-backed member of a test catalog.
type lookupSite struct {
	id, url string
	calls   atomic.Int32
}

// ID identifies this member independently of its catalog group.
func (s *lookupSite) ID() string { return s.id }

// Version identifies the cache format.
func (s *lookupSite) Version() string { return "1" }

// SupportsNamespace accepts all synthetic works.
func (s *lookupSite) SupportsNamespace(string) bool { return true }

// Lookup asks the fixture for the exact work and returns the supplied studio.
func (s *lookupSite) Lookup(ctx context.Context, q fetch.LookupQuery) (fetch.Candidate, error) {
	s.calls.Add(1)
	if s.url == "" {
		return fetch.Candidate{}, &fetch.ChallengeError{IsChallenge: true, URL: "https://test.invalid/"}
	}
	body, err := fetch.DoMetadataGET(ctx, nil, nil, s.url+"/"+s.id+"/"+filepath.Base(q.FilePath), nil)
	if err != nil {
		return fetch.Candidate{}, err
	}
	return fetch.Candidate{ProviderID: s.id, Studio: string(body), Title: "Unrequested"}, nil
}

// TestFetchContinueScope protects existing prompts, independent tasks, cancellation and manual pauses.
func TestFetchContinueScope(t *testing.T) {
	var allowed atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !allowed.Load() {
			w.Header().Set("Cf-Mitigated", "challenge")
			w.WriteHeader(403)
			return
		}
		w.WriteHeader(404)
	}))
	defer srv.Close()
	gate := &lookupSite{id: "first", url: srv.URL}
	other := &lookupSite{id: "second", url: srv.URL}
	n, lib, ids := fetchFixture(t, gate)
	ctx := t.Context()
	if err := n.Store().UpsertFetchProvider(ctx, storage.FetchProviderRecord{ProviderID: "second", Category: "catalog", Enabled: true, HealthStatus: "ready"}); err != nil {
		t.Fatal(err)
	}
	n.FetchEngine().Register(other)
	a, first := startWaitingFetch(t, n, lib, ids[:1], fetch.FetchOptions{OnlyProviderID: "group"})
	b, second := startWaitingFetch(t, n, lib, ids[1:], fetch.FetchOptions{OnlyProviderID: "group"})
	if ch := n.ListFetchChallenges(); len(ch) != 1 || ch[0].AffectedWorks != 2 || !slices.Contains(ch[0].TaskIDs, first) || !slices.Contains(ch[0].TaskIDs, second) || gate.calls.Load() != 1 {
		t.Fatalf("expected one shared challenge: %+v", ch)
	}
	c, third := startWaitingFetch(t, n, lib, ids[1:], fetch.FetchOptions{OnlyProviderID: "second"})
	if ch := n.ListWorkFetchChallenges(ids[0]); len(ch) != 1 || !slices.Equal(ch[0].TaskIDs, []string{first}) {
		t.Fatalf("incorrect work scope: %+v", ch)
	}
	if err := n.CancelTask(ctx, first); err != nil {
		t.Fatal(err)
	}
	if end := <-a; !errors.Is(end.err, context.Canceled) || end.result.ProcessedWorks != 0 {
		t.Fatalf("cancelled work was finalized: %+v", end)
	}
	if err := n.PauseTask(ctx, third); err != nil {
		t.Fatal(err)
	}
	if err := n.SkipFetchChallenge(ctx, "second"); err != nil {
		t.Fatal(err)
	}
	allowed.Store(true)
	if err := n.ResolveFetchChallenge(ctx, "first", ""); err != nil {
		t.Fatal(err)
	}
	if end := <-b; end.err != nil || end.result.ProcessedWorks != 1 || end.result.UpdatedWorks != 0 || len(end.result.Challenges) != 0 || gate.calls.Load() != 2 {
		t.Fatalf("miss or unrelated task mishandled: %+v", end)
	}
	if st := n.ListFetchSiteStatuses()["first"]; st.LastLookup != "no_match" || st.LastLookupAt.IsZero() {
		t.Fatalf("wrong site outcome: %+v", st)
	}
	select {
	case <-c:
		t.Fatal("skip resumed a manual pause")
	default:
	}
	if err := n.ResumeTask(ctx, third); err != nil {
		t.Fatal(err)
	}
	if end := <-c; end.err != nil || end.result.ProcessedWorks != 1 || other.calls.Load() != 1 || !n.FetchEngine().ShouldSkipSite("second") {
		t.Fatalf("skip contacted site: %+v", end)
	}
}

// TestFetchContinueGeneration checks that stale browser actions and duplicate clicks cannot reissue work.
func TestFetchContinueGeneration(t *testing.T) {
	var attempt atomic.Int32
	entered := make(chan struct{})
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch attempt.Add(1) {
		case 1:
			w.Header().Set("Cf-Mitigated", "challenge")
			w.WriteHeader(403)
		case 2:
			w.WriteHeader(429)
		case 3:
			close(entered)
			select {
			case <-release:
				_, _ = w.Write([]byte("Studio"))
			case <-r.Context().Done():
			}
		default:
			w.WriteHeader(500)
		}
	}))
	defer srv.Close()
	gate := &lookupSite{id: "only", url: srv.URL}
	n, lib, ids := fetchFixture(t, gate)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	key := string(ids[0]) + ":group:1"
	if err := n.Store().PutFetchCache(ctx, storage.FetchCacheEntry{CacheKey: key, MediaID: ids[0], ProviderID: "group", ProviderVersion: "1", Status: "missing", PayloadJSON: "{}"}, time.Hour); err != nil {
		t.Fatal(err)
	}
	done, _ := startWaitingFetch(t, n, lib, ids[:1], fetch.FetchOptions{})
	old := n.ListFetchChallenges()[0].Generation
	n.FetchEngine().SetCredential("only", "key")
	if err := n.RecheckFetchChallenge(ctx, "only", old, "sid=test"); err == nil || n.FetchEngine().Credential("only") != "key" {
		t.Fatal("temporary cookie replaced an API key")
	}
	if err := n.RecheckFetchChallenge(ctx, "only", old, ""); !errors.Is(err, fetch.ErrRateLimited) {
		t.Fatalf("wrong retry failure: %v", err)
	}
	ch := n.ListFetchChallenges()[0]
	if ch.Rechecking || ch.Generation == old || ch.LastError != "rate_limited" {
		t.Fatalf("wrong failure state: %+v", ch)
	}
	if err := n.RecheckFetchChallenge(ctx, "only", old, ""); err == nil {
		t.Fatal("stale generation accepted")
	}
	result := make(chan error, 1)
	go func() { result <- n.RecheckFetchChallenge(ctx, "only", ch.Generation, "") }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if !n.ListFetchChallenges()[0].Rechecking {
		t.Fatal("retry not visible")
	}
	if err := n.RecheckFetchChallenge(ctx, "only", ch.Generation, ""); err == nil {
		t.Fatal("overlapping retry accepted")
	}
	if err := n.Store().SetFieldLock(ctx, ids[0], "studio", true); err != nil {
		t.Fatal(err)
	}
	close(release)
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	if end := <-done; end.err != nil || end.result.UpdatedWorks != 0 || attempt.Load() != 3 {
		t.Fatalf("lock/retry violation: %+v", end)
	}
	if cache, hit, err := n.Store().GetFetchCache(ctx, key); err != nil || !hit || cache.Status != "ok" {
		t.Fatalf("did not repair historical group miss: %v", err)
	}
}

// TestFetchContinuePartial protects host-selected member enrichment and a single provenance record.
func TestFetchContinuePartial(t *testing.T) {
	var verified atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthy/TEST-101.mp4" {
			_, _ = w.Write([]byte("Studio"))
			return
		}
		if !verified.Load() {
			w.Header().Set("Cf-Mitigated", "challenge")
			w.WriteHeader(403)
			return
		}
		_, _ = w.Write([]byte("Series"))
	}))
	defer srv.Close()
	healthy, other := &lookupSite{id: "healthy", url: srv.URL}, &lookupSite{id: "other", url: srv.URL}
	n, lib, ids := fetchFixture(t, healthy, other)
	n.FetchEngine().Register(&fetch.ChainProvider{ProviderID: "group", Ver: "1", Members: []fetch.Provider{healthy, other}, MergeMember: func(c *fetch.Candidate, v fetch.Candidate) bool {
		if v.ProviderID == "healthy" {
			c.Studio = v.Studio
		} else {
			c.Series = v.Studio
		}
		return c.Series == ""
	}})
	ctx := t.Context()
	done, _ := startWaitingFetch(t, n, lib, ids[:1], fetch.FetchOptions{Mode: fetch.ModeFields, Fields: []string{"studio", "series"}})
	if _, hit, _ := n.Store().GetFetchCache(ctx, string(ids[0])+":group:1"); hit {
		t.Fatal("incomplete match should not suppress enrichment")
	}
	verified.Store(true)
	if err := n.ResolveFetchChallenge(ctx, "other", ""); err != nil {
		t.Fatal(err)
	}
	end := <-done
	if end.err != nil || end.result.UpdatedWorks != 1 || healthy.calls.Load() != 1 || other.calls.Load() != 2 {
		t.Fatalf("duplicated requests: %+v", end)
	}
	work, err := n.GetWorkDetail(ctx, ids[0])
	if err != nil || work.Relations.StudioName != "Studio" || work.Relations.SeriesName != "Series" {
		t.Fatalf("incomplete merge: %+v %v", work, err)
	}
	if rows, err := n.Store().ListFetchProvenanceByBatch(ctx, end.result.BatchID); err != nil || len(rows) != 1 {
		t.Fatalf("provenance rows: %d, %v", len(rows), err)
	}
}

// TestFetchContinueHealthy lets another member finish a work without a needless verification prompt.
func TestFetchContinueHealthy(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("Studio")) }))
	defer srv.Close()
	gate, healthy := &lookupSite{id: "first"}, &lookupSite{id: "second", url: srv.URL}
	n, lib, ids := fetchFixture(t, gate, healthy)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	n.FetchEngine().SetSpeedProfile(fetch.SpeedFast)
	ids = append(ids, ids[0])
	res, err := n.RunFetchIDsWithOptions(ctx, lib.LibraryID, ids, fetch.FetchOptions{Mode: fetch.ModeFields, Fields: []string{"studio"}})
	if err != nil || res.ProcessedWorks != 2 || res.UpdatedWorks != 2 || len(n.ListFetchChallenges()) != 0 || healthy.calls.Load() != 2 {
		t.Fatalf("unnecessary wait or duplicate work: %+v %v", res, err)
	}
}

// TestFetchContinueCancelInFlight ensures a delayed retry cannot merge into a cancelled work.
func TestFetchContinueCancelInFlight(t *testing.T) {
	entered := make(chan struct{})
	stopped := make(chan struct{})
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.Header().Set("Cf-Mitigated", "challenge")
			w.WriteHeader(403)
			return
		}
		close(entered)
		<-r.Context().Done()
		close(stopped)
	}))
	defer srv.Close()
	n, lib, ids := fetchFixture(t, &lookupSite{id: "cancel", url: srv.URL})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done, task := startWaitingFetch(t, n, lib, ids[:1], fetch.FetchOptions{})
	retried := make(chan error, 1)
	go func() { retried <- n.ResolveFetchChallenge(ctx, "cancel", "") }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := n.CancelTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	select {
	case <-stopped:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := <-retried; !errors.Is(err, context.Canceled) {
		t.Fatalf("discarded retry reported success: %v", err)
	}
	if end := <-done; !errors.Is(end.err, context.Canceled) || end.result.ProcessedWorks != 0 || len(n.ListFetchChallenges()) != 0 {
		t.Fatalf("cancelled continuation was not discarded: %+v", end)
	}
}

// TestFetchContinueExpiry advances a synthetic wait without contacting a network.
func TestFetchContinueExpiry(t *testing.T) {
	n, lib, ids := fetchFixture(t, &lookupSite{id: "expire"})
	synctest.Test(t, func(t *testing.T) {
		result, err := n.RunFetchIDsWithOptions(t.Context(), lib.LibraryID, ids[:1], fetch.FetchOptions{OnlyProviderID: "group"})
		if !errors.Is(err, context.DeadlineExceeded) || result.ProcessedWorks != 0 || len(n.ListFetchChallenges()) != 0 {
			t.Fatalf("expired lookup retained: %+v %v", result, err)
		}
	})
}

// TestFetchContinueDisabled prevents retries from contacting disabled groups.
func TestFetchContinueDisabled(t *testing.T) {
	gate := &lookupSite{id: "inactive"}
	n, lib, ids := fetchFixture(t, gate)
	ctx := t.Context()
	done, _ := startWaitingFetch(t, n, lib, ids, fetch.FetchOptions{})
	if err := n.UpdateFetchProvider(ctx, "group", false, 5); err != nil {
		t.Fatal(err)
	}
	if end := <-done; end.err != nil || end.result.ProcessedWorks != 2 || end.result.UpdatedWorks != 0 {
		t.Fatalf("disable: %+v", end)
	}
	if err := n.ResolveFetchChallenge(ctx, "inactive", ""); err == nil || gate.calls.Load() != 1 || len(n.ListFetchChallenges()) != 0 {
		t.Fatal("disabled group kept a live verification")
	}
}

// TestFetchContinueRestart leaves a specific, actionable outcome after losing a browser session.
func TestFetchContinueRestart(t *testing.T) {
	n, lib, _ := fetchFixture(t)
	ctx := t.Context()
	if _, err := n.Store().CreateTask(ctx, storage.TaskRecord{LibraryID: string(lib.LibraryID), Kind: "fetch", Status: "paused", Detail: "verification_required"}); err != nil {
		t.Fatal(err)
	}
	if _, err := n.Store().CleanupStaleRunningTasks(ctx, "interrupted"); err != nil {
		t.Fatal(err)
	}
	tasks, err := n.ListTasks(ctx, 10)
	if err != nil || len(tasks) == 0 || tasks[0].Status != "failed" || tasks[0].Detail != "verification_interrupted" {
		t.Fatalf("missing verification restart status: %+v %v", tasks, err)
	}
}

// TestFetchContinueDisableDuringLookup checks that a late reply never re-enables the provider.
func TestFetchContinueDisableDuringLookup(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		select {
		case <-release:
			_, _ = w.Write([]byte("Studio"))
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	n, lib, ids := fetchFixture(t, &lookupSite{id: "slow", url: srv.URL})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := n.RunFetchWork(ctx, lib.LibraryID, ids[0], fetch.ModeFillMissing); done <- err }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := n.UpdateFetchProvider(ctx, "group", false, 42); err != nil {
		t.Fatal(err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	provs, err := n.ListFetchProviders(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range provs {
		if p.ProviderID == "group" && (p.Enabled || p.HealthStatus != "disabled" || p.Priority != 42) {
			t.Fatal("late lookup restored obsolete provider settings")
		}
	}
}

// fetchFixture registers a test library with an isolated chain and deterministic work order.
func fetchFixture(t *testing.T, members ...fetch.Provider) (*Node, storage.Library, []identity.MediaID) {
	t.Helper()
	ctx := t.Context()
	n, err := Open(ctx, t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })
	lib, err := n.CreateLibrary(ctx, CreateLibraryInput{Name: "Fixture", Roots: []string{t.TempDir()}})
	if err != nil {
		t.Fatal(err)
	}
	var ids []identity.MediaID
	for _, code := range []string{"TEST-101", "TEST-102"} {
		w, _, _, err := n.RegisterWork(ctx, RegisterWorkInput{LibraryID: lib.LibraryID, RawCode: code + ".mp4", RelPath: code + ".mp4", RootPath: lib.Roots[0], Title: code})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, w.MediaID)
	}
	n.FetchEngine().SetSpeedProfile(fetch.SpeedGentle)
	if err := n.Store().UpsertFetchProvider(ctx, storage.FetchProviderRecord{ProviderID: "group", Category: "catalog", Enabled: true, HealthStatus: "ready"}); err != nil {
		t.Fatal(err)
	}
	n.FetchEngine().Register(&fetch.ChainProvider{ProviderID: "group", Ver: "1", Members: members, OnMember: n.FetchEngine().RecordSiteOutcome, ShouldSkip: n.FetchEngine().ShouldSkipSite})
	return n, lib, ids
}

// batchEnd carries the final result across the caller's background operation.
type batchEnd struct {
	result fetch.BatchResult
	err    error
}

// startWaitingFetch runs an original request until it reports a verification pause.
func startWaitingFetch(t *testing.T, n *Node, lib storage.Library, ids []identity.MediaID, opts fetch.FetchOptions) (<-chan batchEnd, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	changed := make(chan struct{}, 1)
	unsub := n.Subscribe(func() {
		select {
		case changed <- struct{}{}:
		default:
		}
	})
	defer unsub()
	prior, _ := n.ListTasks(ctx, 100)
	seen := map[string]bool{}
	for _, task := range prior {
		seen[task.TaskID] = true
	}
	done := make(chan batchEnd, 1)
	go func() {
		r, err := n.RunFetchIDsWithOptions(ctx, lib.LibraryID, ids, opts)
		done <- batchEnd{r, err}
	}()
	for {
		select {
		case <-changed:
			tasks, err := n.ListTasks(ctx, 100)
			if err != nil {
				t.Fatal(err)
			}
			for _, task := range tasks {
				if !seen[task.TaskID] && task.Kind == "fetch" && task.Status == "paused" && task.Detail == "verification_required" {
					return done, task.TaskID
				}
			}
		case end := <-done:
			t.Fatalf("finished before original request was checked: %+v, %v", end.result, end.err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}

// TestFetchContinueOriginal protects single and final items from premature completion and stale misses.
func TestFetchContinueOriginal(t *testing.T) {
	for _, count := range []int{1, 2} {
		t.Run([]string{"single", "last"}[count-1], func(t *testing.T) {
			var allow atomic.Bool
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/lookup/TEST-102.mp4" {
					if allow.Load() {
						_, _ = w.Write([]byte("Studio"))
						return
					}
					w.Header().Set("Cf-Mitigated", "challenge")
					w.WriteHeader(http.StatusForbidden)
					return
				}
				w.WriteHeader(http.StatusNotFound)
			}))
			defer srv.Close()
			miss, gate := &lookupSite{id: "miss", url: srv.URL}, &lookupSite{id: "lookup", url: srv.URL}
			n, lib, ids := fetchFixture(t, miss, gate)
			ctx := t.Context()
			done, _ := startWaitingFetch(t, n, lib, ids[2-count:], fetch.FetchOptions{Mode: fetch.ModeFields, Fields: []string{"studio"}, BatchID: "batch"})
			if _, hit, _ := n.Store().GetFetchCache(ctx, string(ids[1])+":group:1"); hit {
				t.Fatal("incomplete chain cached as a miss")
			}
			if err := n.ResolveFetchChallenge(ctx, "lookup", ""); !errors.Is(err, fetch.ErrAccessBlocked) || len(n.ListFetchChallenges()) != 1 {
				t.Fatalf("unverified retry dismissed the request: %v", err)
			}
			allow.Store(true)
			if err := n.ResolveFetchChallenge(ctx, "lookup", ""); err != nil {
				t.Fatal(err)
			}
			end := <-done
			if end.err != nil || end.result.ProcessedWorks != count || end.result.UpdatedWorks != 1 || len(end.result.Challenges) != 0 || end.result.BatchID != "batch" {
				t.Fatalf("result %+v %v", end.result, end.err)
			}
			if int(miss.calls.Load()) != count || int(gate.calls.Load()) != count+2 {
				t.Fatalf("wrong lookup replay count: %d %d", miss.calls.Load(), gate.calls.Load())
			}
			work, err := n.GetWorkDetail(ctx, ids[1])
			if err != nil || work.Relations.StudioName != "Studio" || work.Work.Title == "Unrequested" {
				t.Fatalf("wrong fields after retry: %+v %v", work, err)
			}
			if err := n.UndoFetchBatch(ctx, "batch"); err != nil {
				t.Fatal(err)
			}
			work, _ = n.GetWorkDetail(ctx, ids[1])
			if work.Relations.StudioName != "" {
				t.Fatal("original batch did not undo continuation")
			}
		})
	}
}
