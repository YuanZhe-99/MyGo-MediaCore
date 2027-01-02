package fetchcore

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// TestMetadataGates distinguishes passive dependencies from a document withholding its content.
func TestMetadataGates(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		html   string
		want   error
	}{
		{"passive", 200, `<html><head><script src="/challenge-platform/fixture.js"></script></head><body><h1>Fixture</h1></body></html>`, nil},
		{"footer", 200, `<main><h1>Fixture</h1></main><footer><div class="g-recaptcha"></div></footer>`, nil},
		{"login", 200, `<h1>Login</h1><form action="/login"><input type=password></form>`, ErrUnauthorized},
		{"prompt", 200, `<title>Just a moment...</title><form id="challenge-form"></form>`, ErrAccessBlocked},
		{"widget", 200, `<div class="cf-turnstile"></div>`, ErrAccessBlocked},
		{"interstitial", 503, `<title>Checking your browser</title>`, ErrAccessBlocked},
		{"localized", 403, `<title>请稍候…</title><script>window._cf_chl_opt = {}</script><noscript>Enable JavaScript and cookies to continue</noscript>`, ErrAccessBlocked},
		{"captcha form", 200, `<h1>安全验证</h1><form><div class="cf-turnstile"></div></form>`, ErrAccessBlocked},
		{"captcha frame", 200, `<iframe src="https://challenges.cloudflare.com/cdn-cgi/challenge-platform/h/g/turnstile/if/ov2/"></iframe>`, ErrAccessBlocked},
		{"passive widget", 200, `<h1>Fixture page</h1><div class="cf-turnstile"></div>`, nil},
		{"slow", 429, `<p>Later</p>`, ErrRateLimited},
		{"missing", 404, "", ErrNotFound},
		{"denied", 403, "", ErrAccessBlocked},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.html))
			}))
			defer srv.Close()
			b, err := DoMetadataGET(t.Context(), srv.Client(), nil, srv.URL, nil)
			if !errors.Is(err, tc.want) || tc.want == nil && (string(b) != tc.html || IsChallengePage(string(b))) {
				t.Fatalf("wrong result: %v", err)
			}
			var ch *ChallengeError
			if errors.Is(err, ErrAccessBlocked) && (!errors.As(err, &ch) || ch.IsChallenge == (tc.name == "denied")) {
				t.Fatal("wrong interactive status")
			}
		})
	}
}

// TestBrowserRecheck verifies the original member in a private session, including a second gate and a joined task.
func TestBrowserRecheck(t *testing.T) {
	for _, mode := range []string{SiteAuthOptionalCookie, SiteAuthNone} {
		t.Run(mode, func(t *testing.T) { testBrowserRecheck(t, mode) })
	}
}

// testBrowserRecheck checks both public and optional-cookie adapters with the same isolated origin.
func testBrowserRecheck(t *testing.T, mode string) {
	ctx := t.Context()
	var calls atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Cf-Mitigated", "challenge")
		w.WriteHeader(403)
	}))
	defer srv.Close()
	prev := installed.Swap(nil)
	t.Cleanup(func() { installed.Store(prev) })
	InstallCatalog(Catalog{Sites: []SiteSpec{{ID: "cookie", GroupID: "group", AuthMode: mode, ProbeURL: srv.URL + "/"}}})
	store, err := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	e, err := NewEngine(ctx, store)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertFetchProvider(ctx, storage.FetchProviderRecord{ProviderID: "group", Enabled: true, HealthStatus: "ready"}); err != nil {
		t.Fatal(err)
	}
	var verified atomic.Int32
	e.Register(&ChainProvider{ProviderID: "group", Ver: "1", Members: []Provider{loginMember{Provider: LocalSidecarProvider{}, id: "cookie", server: srv, verified: &verified}}})
	// A probe can be checked explicitly but cannot complete any work or grant a later lookup access.
	e.RecordChallenge("cookie", srv.URL+"/")
	probe := e.PendingChallenges()[0]
	if probe.AffectedWorks != 0 || e.Recheck(ctx, "cookie", probe.Generation, "", nil) == nil {
		t.Fatal("an empty probe became a work")
	}
	if _, _, err := e.RecheckInBrowser(ctx, "cookie", probe.Generation, func(context.Context, string, int64) (string, int, error) {
		return `<form id="challenge-form"></form>`, 200, nil
	}, nil); !errors.Is(err, ErrAccessBlocked) {
		t.Fatal("unresolved gate incorrectly classified", err)
	}
	probe = e.PendingChallenges()[0]
	matchedProbe, missedProbe, err := e.RecheckInBrowser(ctx, "cookie", probe.Generation, func(_ context.Context, target string, _ int64) (string, int, error) {
		if target != srv.URL+"/" {
			t.Fatal("wrong probe origin")
		}
		return `<h1>Welcome</h1>`, 200, nil
	}, nil)
	if err != nil || matchedProbe != 0 || missedProbe != 0 || len(e.PendingChallenges()) != 0 || e.SiteStatuses()["cookie"].LastLookup != "" {
		t.Fatal("probe changed metadata status", err)
	}
	ready := make(chan *Continuation, 2)
	for _, code := range []string{"A", "B"} {
		item, err := store.UpsertWork(ctx, storage.WorkMetadataUpdate{MediaID: identity.NewLocalMediaID(), Namespace: "sample", Code: code})
		if err != nil {
			t.Fatal(err)
		}
		result, err := e.StartWork(ctx, item.MediaID, FetchOptions{BatchID: "one"}, "task"+code, ready)
		if err != nil || result.Waiting == nil {
			t.Fatal("lost wait", err)
		}
	}
	ch := e.PendingChallenges()[0]
	if mode == SiteAuthNone && e.Recheck(ctx, "cookie", ch.Generation, "sid=denied", nil) == nil {
		t.Fatal("public site accepted a cookie")
	}
	read := func(ctx context.Context, target string, limit int64) (string, int, error) {
		if !strings.HasPrefix(target, srv.URL+"/items/") || limit > 2<<20 || ctx.Err() != nil {
			t.Fatal("unexpected browser scope")
		}
		if strings.HasSuffix(target, "B") {
			return `<title>Just a moment...</title>`, 200, nil
		}
		return "Fixture A", 200, nil
	}
	if _, _, err := e.RecheckInBrowser(ctx, "cookie", ch.Generation, func(ctx context.Context, target string, limit int64) (string, int, error) {
		return `<form id="challenge-form"></form>`, 200, nil
	}, nil); !errors.Is(err, ErrAccessBlocked) {
		t.Fatal("expected another verification", err)
	}
	if verified.Load() != 1 {
		t.Fatal("did not resume the checked document")
	}
	ch = e.PendingChallenges()[0]
	matched, missed, err := e.RecheckInBrowser(ctx, "cookie", ch.Generation, read, nil)
	if !errors.Is(err, ErrAccessBlocked) || matched != 1 || missed != 0 || len(ready) != 1 || calls.Load() != 1 {
		t.Fatalf("wrong partial response: %d %d %v", matched, missed, err)
	}
	if verified.Load() != 2 {
		t.Fatal("a joined lookup inherited the other item's verified URL")
	}
	next := e.PendingChallenges()[0]
	if next.Generation == ch.Generation || next.URL != srv.URL+"/items/B" || next.AffectedWorks != 1 || next.Rechecking {
		t.Fatal("wrong challenge target")
	}
	if _, _, err = e.RecheckInBrowser(ctx, "cookie", ch.Generation, read, nil); err == nil {
		t.Fatal("stale browser accepted")
	}
	matched, missed, err = e.RecheckInBrowser(ctx, "cookie", next.Generation, func(context.Context, string, int64) (string, int, error) { return "", 404, nil }, nil)
	if err != nil || matched != 0 || missed != 1 || len(ready) != 2 || calls.Load() != 1 {
		t.Fatalf("miss not completed %v", err)
	}
	for i := range 2 {
		c := <-ready
		result, err := c.Resume()
		if err != nil || result.Updated != (i == 0) {
			t.Fatal("wrong merge", err)
		}
		if _, err = c.Resume(); err == nil {
			t.Fatal("duplicate merge")
		}
	}
}

// LookupVerified models a provider that can authenticate a previously selected result directly.
func (m loginMember) LookupVerified(ctx context.Context, q LookupQuery, target string) (Candidate, error) {
	if m.verified == nil || target != m.server.URL+"/items/"+q.Code {
		return Candidate{}, ErrLayoutChanged
	}
	m.verified.Add(1)
	return m.Lookup(ctx, q)
}

// TestProbeDoesNotReplaceItem checks that an idle homepage prompt cannot hijack
// a later item lookup, including when the item is available without a check.
func TestProbeDoesNotReplaceItem(t *testing.T) {
	ctx := t.Context()
	var calls atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path == "/items/A" {
			_, _ = w.Write([]byte("Sample A"))
			return
		}
		w.Header().Set("Cf-Mitigated", "challenge")
		w.WriteHeader(403)
	}))
	defer srv.Close()
	prev := installed.Swap(nil)
	t.Cleanup(func() { installed.Store(prev) })
	InstallCatalog(Catalog{Sites: []SiteSpec{{ID: "site", GroupID: "group", AuthMode: SiteAuthNone, ProbeURL: srv.URL + "/"}}})
	store, err := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	e, err := NewEngine(ctx, store)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertFetchProvider(ctx, storage.FetchProviderRecord{ProviderID: "group", Enabled: true, HealthStatus: "blocked"}); err != nil {
		t.Fatal(err)
	}
	e.Register(&ChainProvider{ProviderID: "group", Ver: "1", ShouldSkip: e.ShouldSkipSite, Members: []Provider{loginMember{Provider: LocalSidecarProvider{}, id: "site", server: srv}}})
	for _, code := range []string{"A", "B"} {
		e.RecordChallenge("site", srv.URL+"/")
		original := e.PendingChallenges()[0]
		work, err := store.UpsertWork(ctx, storage.WorkMetadataUpdate{MediaID: identity.NewLocalMediaID(), Namespace: "sample", Code: code})
		if err != nil {
			t.Fatal(err)
		}
		res, err := e.StartWork(ctx, work.MediaID, FetchOptions{}, "job", make(chan *Continuation, 1))
		if err != nil {
			t.Fatal(err)
		}
		if res.Waiting != nil {
			defer res.Waiting.Cancel()
		}
		if code == "A" {
			if !res.Updated || res.Waiting != nil || len(e.PendingChallenges()) != 0 {
				t.Fatal("reachable item was blocked by a homepage check")
			}
		} else if pending := e.PendingChallenges(); res.Waiting == nil || len(pending) != 1 || pending[0].URL != srv.URL+"/items/B" || pending[0].Generation == original.Generation {
			t.Fatal("missing fresh prompt for the actual item")
		}
	}
	if calls.Load() != 2 {
		t.Fatal("unexpected number of item lookups", calls.Load())
	}
}

// TestProbeDoesNotAuthorizeNewWork keeps a task arriving during an isolated probe awaiting confirmation.
func TestProbeDoesNotAuthorizeNewWork(t *testing.T) {
	ctx := t.Context()
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { t.Error("unexpected network request") }))
	defer srv.Close()
	prev := installed.Swap(nil)
	t.Cleanup(func() { installed.Store(prev) })
	InstallCatalog(Catalog{Sites: []SiteSpec{{ID: "site", GroupID: "group", AuthMode: SiteAuthNone, ProbeURL: srv.URL + "/"}}})
	store, err := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	e, err := NewEngine(ctx, store)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertFetchProvider(ctx, storage.FetchProviderRecord{ProviderID: "group", Enabled: true, HealthStatus: "ready"}); err != nil {
		t.Fatal(err)
	}
	e.Register(&ChainProvider{ProviderID: "group", Ver: "1", Members: []Provider{loginMember{Provider: LocalSidecarProvider{}, id: "site", server: srv}}})
	work, err := store.UpsertWork(ctx, storage.WorkMetadataUpdate{MediaID: identity.NewLocalMediaID(), Namespace: "sample", Code: "ITEM"})
	if err != nil {
		t.Fatal(err)
	}
	e.RecordChallenge("site", srv.URL+"/")
	probe := e.PendingChallenges()[0]
	ready := make(chan *Continuation, 1)
	matched, missed, err := e.RecheckInBrowser(ctx, "site", probe.Generation, func(context.Context, string, int64) (string, int, error) {
		result, err := e.StartWork(ctx, work.MediaID, FetchOptions{}, "task", ready)
		if err != nil || result.Waiting == nil {
			t.Fatal("task not parked", err)
		}
		return "<h1>Ready</h1>", 200, nil
	}, nil)
	if err != nil || matched+missed != 0 || len(ready) != 0 {
		t.Fatal("probe consumed work", err)
	}
	ch := e.PendingChallenges()
	if len(ch) != 1 || ch[0].Generation == probe.Generation || ch[0].AffectedWorks != 1 || ch[0].Rechecking {
		t.Fatal("invalid pending lookup")
	}
	if _, _, err := e.RecheckInBrowser(ctx, "site", probe.Generation, func(context.Context, string, int64) (string, int, error) {
		t.Fatal("stale check executed")
		return "", 0, nil
	}, nil); err == nil {
		t.Fatal("old probe authorized request")
	}
	e.SkipChallenge("site")
}

// loginMember exercises the real metadata transport using an isolated HTTPS catalog.
type loginMember struct {
	Provider
	server   *httptest.Server
	id       string
	verified *atomic.Int32
}

// ID distinguishes the credential policies of the fixture members.
func (m loginMember) ID() string { return m.id }

// SupportsQuery models a catalog which does not carry certain release identifiers.
func (m loginMember) SupportsQuery(q LookupQuery) bool { return q.Code != "INELIGIBLE" }

// Lookup models a configured website, an API rejection or an unconfigured adapter.
func (m loginMember) Lookup(ctx context.Context, q LookupQuery) (Candidate, error) {
	switch m.id {
	case "missing":
		return Candidate{}, ErrMissingCredential
	case "key":
		return Candidate{}, ErrUnauthorized
	}
	body, err := DoMetadataGET(ctx, m.server.Client(), nil, m.server.URL+"/items/"+q.Code, nil)
	if err != nil {
		return Candidate{}, err
	}
	return Candidate{ProviderID: m.id, Title: string(body)}, nil
}

// TestVerificationLogin checks an approved temporary cookie through a full lookup and recheck.
func TestVerificationLogin(t *testing.T) {
	ctx := t.Context()
	var calls atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path != "/items/SAMPLE" {
			t.Error("retry used the login page instead of the item")
		}
		if r.Header.Get("Cookie") != "sid=approved" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte("Fixture"))
	}))
	defer srv.Close()
	// The package's other test exercises a hostless process. Restore its policy after this serial fixture.
	prev := installed.Swap(nil)
	t.Cleanup(func() { installed.Store(prev) })
	InstallCatalog(Catalog{Sites: []SiteSpec{
		{ID: "cookie", GroupID: "group", AuthMode: SiteAuthOptionalCookie, ProbeURL: srv.URL + "/login"},
		{ID: "key", GroupID: "group", AuthMode: SiteAuthAPIKey, ProbeURL: srv.URL + "/api"},
		{ID: "missing", GroupID: "group", AuthMode: SiteAuthOptionalCookie, ProbeURL: srv.URL + "/other"},
	}})
	store, err := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	e, err := NewEngine(ctx, store)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertFetchProvider(ctx, storage.FetchProviderRecord{ProviderID: "group", Enabled: true, HealthStatus: "ready"}); err != nil {
		t.Fatal(err)
	}
	chain := &ChainProvider{ProviderID: "group", Ver: "1"}
	for _, id := range []string{"key", "missing", "cookie"} {
		chain.Members = append(chain.Members, loginMember{Provider: LocalSidecarProvider{}, id: id, server: srv})
	}
	e.Register(chain)
	e.SetCredential("key", "api-secret")
	ready := make(chan *Continuation, 2)
	for range 2 {
		work, err := store.UpsertWork(ctx, storage.WorkMetadataUpdate{MediaID: identity.NewLocalMediaID(), Namespace: "sample", Code: "SAMPLE"})
		if err != nil {
			t.Fatal(err)
		}
		result, err := e.StartWork(ctx, work.MediaID, FetchOptions{}, "task", ready)
		if err != nil || result.Waiting == nil || len(result.PausedSources) != 0 {
			t.Fatalf("login rejection lost the original request: %+v %v", result, err)
		}
	}
	pending := e.PendingChallenges()
	if len(pending) != 1 || pending[0].SiteID != "cookie" || pending[0].URL != srv.URL+"/login" || pending[0].LastError != "waiting_auth" || pending[0].AffectedWorks != 2 || calls.Load() != 1 {
		t.Fatalf("unexpected login scope: %+v", pending)
	}
	other, err := store.UpsertWork(ctx, storage.WorkMetadataUpdate{MediaID: identity.NewLocalMediaID(), Namespace: "sample", Code: "INELIGIBLE"})
	if err != nil {
		t.Fatal(err)
	}
	if result, err := e.StartWork(ctx, other.MediaID, FetchOptions{}, "other", ready); err != nil || result.Waiting != nil || calls.Load() != 1 {
		t.Fatal("ineligible work joined another item's login")
	}
	if err := e.Recheck(ctx, "cookie", pending[0].Generation, "", nil); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("unverified login succeeded: %v", err)
	}
	if err := e.Recheck(ctx, "cookie", e.PendingChallenges()[0].Generation, "sid=approved", nil); err != nil {
		t.Fatal(err)
	}
	if len(ready) != 2 || calls.Load() != 4 || e.Credential("cookie") != "" || e.Credential("key") != "api-secret" || len(e.PendingChallenges()) != 0 {
		t.Fatal("session leaked or verification was replayed incorrectly")
	}
	for range 2 {
		if result, err := (<-ready).Resume(); err != nil || !result.Updated {
			t.Fatalf("original result missing: %+v %v", result, err)
		}
	}
}

// TestVerificationSessionOrigin checks scope during direct requests and off-origin redirects.
func TestVerificationSessionOrigin(t *testing.T) {
	private := context.WithValue(t.Context(), sessionKey{}, retrySession{origin: "https://fixture.invalid", read: func(context.Context, string, int64) (string, int, error) {
		t.Fatal("cross-origin browser read")
		return "", 0, nil
	}})
	for _, other := range []string{"https://other.invalid/a", "https://fixture.invalid:444/a", "https://fixture.invalid/a#fragment", "http://fixture.invalid/a"} {
		if _, err := DoMetadataGET(private, nil, nil, other, nil); !errors.Is(err, ErrAccessBlocked) {
			t.Fatal("outside session scope", err)
		}
	}
	var leaked, unexpected atomic.Bool
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Cookie") != "" || r.Header.Get("Authorization") != "" {
			leaked.Store(true)
		}
		if r.URL.Path != "/direct" {
			unexpected.Store(true)
		}
	}))
	defer other.Close()
	site := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/same":
			if r.Header.Get("Cookie") != "sid=synthetic" {
				t.Error("temporary credential missing")
			}
		case "/fresh":
			if r.Header.Get("Cookie") != "" {
				leaked.Store(true)
			}
		case "/redirect":
			http.Redirect(w, r, other.URL+"/redirected", http.StatusFound)
		}
	}))
	defer site.Close()
	ctx := context.WithValue(t.Context(), sessionKey{}, retrySession{origin: site.URL, cookie: "sid=synthetic"})
	if _, err := DoMetadataGET(ctx, site.Client(), nil, site.URL+"/same", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := DoMetadataGET(ctx, other.Client(), nil, other.URL+"/direct", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := DoMetadataGET(t.Context(), site.Client(), nil, site.URL+"/fresh", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := DoMetadataGET(ctx, site.Client(), nil, site.URL+"/redirect", nil); err == nil {
		t.Fatal("temporary cookie redirect followed")
	}
	client := NewSafeHTTPClient(time.Second)
	client.Transport = site.Client().Transport
	if _, err := DoMetadataGET(t.Context(), client, nil, site.URL+"/redirect", map[string]string{"Authorization": "Bearer fixture"}); err == nil {
		t.Fatal("credential redirect followed")
	}
	if leaked.Load() || unexpected.Load() {
		t.Fatal("request escaped the chosen origin")
	}
}
