package download

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// TestMagnetReviewLateDenial rejects an apparent offline offer when the live peer has just denied access.
func TestMagnetReviewLateDenial(t *testing.T) {
	q := testQueue(t)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == base+"targets" {
			_, _ = w.Write([]byte(`[{"libraryId":"main","name":"Synthetic"}]`))
			return
		}
		w.WriteHeader(http.StatusForbidden)
	}))
	defer server.Close()
	q.host.Peer = func(context.Context, string) (Remote, error) {
		return Remote{server.Client(), strings.TrimPrefix(server.URL, "https://")}, nil
	}
	c := NewCenter(q, &Engine{})
	c.Devices = func(context.Context) ([]Device, error) { return []Device{{ID: "peer"}}, nil }
	snap, _, err := c.ReviewMagnets(t.Context())
	if err != nil || len(snap.Targets) != 1 || snap.Targets[0].Peer != "" {
		t.Fatal("request denial left an offline target selectable", err)
	}
	if cached, e := q.Cached(t.Context(), "peer"); e != nil || len(cached) != 0 {
		t.Fatal("denied offer persisted", e)
	}
	if _, err := c.ConfirmMagnet(t.Context(), "peer", Request{LibraryID: "main", RequestID: NewID(), URI: "magnet:?xt=urn:btih:" + strings.Repeat("1", 40)}); !errors.Is(err, ErrForbidden) {
		t.Fatal("denied grant admitted", err)
	}
	if out, e := q.Outbox(t.Context(), "peer"); e != nil || len(out) != 0 {
		t.Fatal("denied request retained", e)
	}
}

// TestMagnetBoundary rejects alternate authorities and fragments at dispatch too.
func TestMagnetBoundary(t *testing.T) {
	q := testQueue(t)
	for _, uri := range []string{"magnet://user@?xt=urn:btih:" + strings.Repeat("0", 40), "magnet:?xt=urn:btih:" + strings.Repeat("0", 40) + "#private"} {
		if _, e := q.Dispatch(t.Context(), "", Request{RequestID: NewID(), LibraryID: "main", URI: uri}); !errors.Is(e, ErrInvalid) {
			t.Errorf("invalid candidate reached the queue: %v", e)
		}
	}
}

// TestMagnetReview normalizes alternate encodings, enforces engine policy and serializes repeated approvals.
func TestMagnetReview(t *testing.T) {
	q := testQueue(t)
	c := NewCenter(q, &Engine{})
	ctx := t.Context()
	a := "magnet:?xt=urn:btih:" + strings.Repeat("0", 40)
	b := "magnet:?dn=fixture&xt=URN:BTIH:" + strings.Repeat("A", 32)
	key, err := MagnetKey(a)
	if x, e := MagnetKey(b); e != nil || err != nil || key == "" || x != key {
		t.Fatal("alternate encodings diverged")
	}
	for _, invalid := range []string{a + "&tr=https://127.0.0.1:45", a + "&ws=https://example.org", a + "&xt=urn:btih:bad", "magnet:?xt=urn:btmh:invalid", "https://example.org/clip"} {
		if _, e := c.ConfirmMagnet(ctx, "", Request{RequestID: NewID(), LibraryID: "main", URI: invalid}); !errors.Is(e, ErrInvalid) {
			t.Fatal("unsupported source", e)
		}
	}
	if _, matches, e := c.ReviewMagnets(ctx); e != nil || len(matches) != 0 {
		t.Fatal("premature transfer", e)
	}
	if _, e := os.Stat(filepath.Join(q.host.StateDir, "download.key")); !errors.Is(e, os.ErrNotExist) {
		t.Fatal("review created a secret")
	}
	r := Request{RequestID: NewID(), LibraryID: "main", URI: a}
	c.Engine.Mobile = true
	if _, e := c.ConfirmMagnet(ctx, "", r); !errors.Is(e, ErrEngine) {
		t.Fatal("direct only", e)
	}
	c.Engine.Mobile = false
	libs := q.host.Libraries
	q.host.Libraries = func(ctx context.Context, caller string) ([]Library, error) {
		l, e := libs(ctx, caller)
		l[0].Guarded = true
		return l, e
	}
	if _, e := c.ConfirmMagnet(ctx, "", r); !errors.Is(e, ErrGuarded) {
		t.Fatal("late hold", e)
	}
	q.host.Libraries = libs
	var wg sync.WaitGroup
	for _, uri := range []string{a, b} {
		wg.Go(func() {
			got, e := c.ConfirmMagnet(ctx, "", Request{RequestID: NewID(), LibraryID: "main", URI: uri})
			if got.ID == "" || e != nil && !errors.Is(e, ErrConflict) {
				t.Error("concurrent submission", e)
			}
		})
	}
	wg.Wait()
	s, found, e := NewCenter(q, &Engine{}).ReviewMagnets(ctx)
	if e != nil || len(s.Tasks) != 1 || found[key].ID != s.Tasks[0].ID {
		t.Fatal("lost local match", e)
	}
	if e := c.Control(ctx, s.Tasks[0], "cancel", ""); e != nil {
		t.Fatal(e)
	}
	if _, e = c.ConfirmMagnet(ctx, "", r); e != nil {
		t.Fatal("cancelled request blocked a new transfer", e)
	}
}
