package fetchcore

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// loginMember exercises the real metadata transport using an isolated HTTPS catalog.
type loginMember struct {
	Provider
	server *httptest.Server
	id     string
}

// ID distinguishes the credential policies of the fixture members.
func (m loginMember) ID() string { return m.id }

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
	ctx := context.WithValue(t.Context(), sessionKey{}, retrySession{site.URL, "sid=synthetic"})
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
