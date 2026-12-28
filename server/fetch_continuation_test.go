package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/core"
	"github.com/YuanZhe-99/MyGo-MediaCore/fetchcore"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// TestFetchVerificationRoutes exercises concurrent authenticated headless requests against a JSON catalog.
func TestFetchVerificationRoutes(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	n, err := core.Open(ctx, t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	var calls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/SAMPLE-1.json" || r.Header.Get("Authorization") != "Bearer fixture" || r.Header.Get("Cookie") != "" {
			t.Error("wrong operation or credential scope")
		}
		if calls.Add(1) == 1 {
			w.Header().Set("Cf-Mitigated", "challenge")
			w.WriteHeader(403)
			return
		}
		_, _ = w.Write([]byte(`{"studio":"Fixture"}`))
	}))
	defer upstream.Close()
	provider, err := n.UpsertCustomFetchProvider(ctx, "catalog", "Catalog", upstream.URL, "fixture")
	if err != nil {
		t.Fatal(err)
	}
	work, err := n.Store().UpsertWork(ctx, storage.WorkMetadataUpdate{MediaID: identity.NewLocalMediaID(), Namespace: "sample", Code: "SAMPLE-1"})
	if err != nil {
		t.Fatal(err)
	}
	srv := New(n)
	request := func(method, path, body string) *httptest.ResponseRecorder {
		r := httptest.NewRequestWithContext(ctx, method, "/api/v1/"+path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+srv.Token())
		w := httptest.NewRecorder()
		srv.srv.Handler.ServeHTTP(w, r)
		return w
	}
	changed := make(chan struct{}, 1)
	unsub := n.Subscribe(func() {
		select {
		case changed <- struct{}{}:
		default:
		}
	})
	defer unsub()
	end := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		end <- request("POST", "fetch/work", fmt.Sprintf(`{"mediaId":%q,"onlyProviderId":%q}`, work.MediaID, provider.ProviderID))
	}()
	var pending struct {
		Challenges []fetchcore.PendingChallenge `json:"challenges"`
	}
	for len(pending.Challenges) == 0 {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case early := <-end:
			t.Fatalf("finished before verification: %s", early.Body)
		case <-changed:
			w := request("GET", "sources/challenges", "")
			if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &pending) != nil {
				t.Fatalf("challenge list: %d", w.Code)
			}
		}
	}
	ch := pending.Challenges[0]
	if ch.SiteID != provider.ProviderID || ch.AffectedWorks != 1 || len(ch.TaskIDs) != 1 {
		t.Fatalf("wrong task scope: %+v", ch)
	}
	path := "sources/challenges/" + ch.SiteID + "/resolve"
	for _, body := range []string{"{", `{"generation":"old"}`, `{"cookie":"sid=synthetic"}`} {
		if w := request("POST", path, body); w.Code != 400 || calls.Load() != 1 {
			t.Fatal("invalid resolution was accepted")
		}
	}
	if w := request("POST", path, fmt.Sprintf(`{"generation":%q}`, ch.Generation)); w.Code != 200 {
		t.Fatalf("resolve: %s", w.Body)
	}
	resp := <-end
	var result fetchcore.BatchResult
	if resp.Code != 200 || json.Unmarshal(resp.Body.Bytes(), &result) != nil || result.UpdatedWorks != 1 || calls.Load() != 2 || strings.Contains(resp.Body.String(), "fixture") {
		t.Fatalf("wrong result: %d %+v", resp.Code, result)
	}
}
