package fetchcore

import (
	"context"
	"testing"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// reviewProvider supplies independently mutable proposals for repeated lookups.
type reviewProvider struct {
	LocalSidecarProvider
	proposal Candidate
}

// ID identifies the registered source of a proposal.
func (p *reviewProvider) ID() string { return p.proposal.ProviderID }

// Lookup returns normalized metadata without external traffic.
func (p *reviewProvider) Lookup(context.Context, LookupQuery) (Candidate, error) {
	return p.proposal, nil
}

// TestRepeatedFetchReview covers replays from cache, explicit decisions and new evidence on empty fields.
func TestRepeatedFetchReview(t *testing.T) {
	ctx := t.Context()
	store, err := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	e, err := NewEngine(ctx, store)
	if err != nil {
		t.Fatal(err)
	}
	a := &reviewProvider{proposal: Candidate{ProviderID: "alpha", Title: "First", Studio: "A", Series: "Series A"}}
	b := &reviewProvider{proposal: Candidate{ProviderID: "beta", Title: "Second", Studio: "B", Series: "Series B"}}
	for _, p := range []*reviewProvider{a, b} {
		e.Register(p)
		if err := store.UpsertFetchProvider(ctx, storage.FetchProviderRecord{ProviderID: p.ID(), Enabled: true, HealthStatus: "ready"}); err != nil {
			t.Fatal(err)
		}
	}
	for _, decision := range []string{"resolved", "dismissed"} {
		t.Run(decision, func(t *testing.T) {
			b.proposal.Studio = "B"
			w, err := store.UpsertWork(ctx, storage.WorkMetadataUpdate{MediaID: identity.NewLocalMediaID(), Namespace: "sample", Code: decision, Title: "Kept"})
			if err != nil {
				t.Fatal(err)
			}
			check := func(opts FetchOptions, want bool) {
				t.Helper()
				_, fresh, _, err := e.FetchWorkWithOptions(ctx, w.MediaID, opts)
				if err != nil || fresh != want {
					t.Errorf("new conflict for %v = %v, want %v, err=%v", opts, fresh, want, err)
				}
			}
			pending := func() []storage.ReviewItem {
				t.Helper()
				r, err := store.ListReviewItems(ctx, "pending", 100)
				if err != nil {
					t.Fatal(err)
				}
				return r
			}
			opts := FetchOptions{Mode: ModeFields, Fields: []string{"studio"}}
			check(opts, true)
			check(opts, false)
			items := pending()
			if len(items) != 1 {
				t.Fatalf("replay created %d pending reviews", len(items))
			}
			for _, c := range items[0].Candidates {
				for field := range c.Fields {
					if field != "studio" {
						t.Errorf("unrequested %s", field)
					}
				}
			}
			if _, err := store.ResolveReviewItem(ctx, items[0].ReviewID, decision); err != nil {
				t.Fatal(err)
			}
			check(opts, false)
			check(FetchOptions{Mode: ModeFullRefresh}, true)
			items = pending()
			if len(items) != 1 || items[0].Summary != "Providers disagree on series" {
				t.Fatalf("expected only the new series dispute, got %+v", items)
			}
			if _, err := store.ResolveReviewItem(ctx, items[0].ReviewID, decision); err != nil {
				t.Fatal(err)
			}
			check(FetchOptions{}, false)
			b.proposal.Studio = "Changed"
			check(FetchOptions{Mode: ModeFullRefresh}, true)
			items = pending()
			if len(items) != 1 || items[0].Summary != "Providers disagree on studio" {
				t.Fatalf("lost changed proposal: %+v", items)
			}
			if _, err := store.ResolveReviewItem(ctx, items[0].ReviewID, decision); err != nil {
				t.Fatal(err)
			}
			if item, err := store.GetWork(ctx, w.MediaID); err != nil || item.StudioID != "" || item.Title != "Kept" {
				t.Fatal("decision overwritten", err)
			}
		})
	}
}
