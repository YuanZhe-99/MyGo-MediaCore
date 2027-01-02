package storage

import (
	"sync"
	"sync/atomic"
	"testing"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
)

// TestFetchReviewLifecycle checks concurrent lookup, legacy duplicates, background eligibility and unrelated decisions.
func TestFetchReviewLifecycle(t *testing.T) {
	s, _ := newTestStore(t)
	ctx := t.Context()
	lib, err := s.CreateLibrary(ctx, Library{Name: "Fixture", Roots: []string{t.TempDir()}})
	if err != nil {
		t.Fatal(err)
	}
	mid, _ := identity.MediaIDForCode(identity.NamespaceStandard, "SYN-056")
	if _, err := s.UpsertWork(ctx, WorkMetadataUpdate{MediaID: mid, Namespace: identity.NamespaceStandard, Code: "SYN-056"}); err != nil {
		t.Fatal(err)
	}
	ed, err := s.AddEdition(ctx, identity.Edition{MediaID: mid, Label: "Original", CutKind: identity.CutStandard})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.AddMediaFile(ctx, identity.MediaFile{MediaID: mid, EditionID: ed.EditionID, LibraryID: lib.LibraryID, RootPath: lib.Roots[0], RelPath: "fixture.mp4", Available: true}); err != nil {
		t.Fatal(err)
	}
	checkEligible := func(want int) {
		t.Helper()
		ids, err := s.ListLibraryMissingMetadataMediaIDs(ctx, lib.LibraryID, 100)
		if err != nil || len(ids) != want {
			t.Fatalf("scheduled %d, want %d: %v", len(ids), want, err)
		}
	}
	checkEligible(1)
	proposals := []ReviewCandidate{{Source: "Current", Fields: map[string]string{}}, {Source: "one", Fields: map[string]string{"performers": "A, B"}}, {Source: "two", Fields: map[string]string{"performers": "C"}}}
	var added atomic.Int32
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			fresh, err := s.QueueFetchReview(ctx, mid, lib.LibraryID, []string{"performers"}, proposals)
			if err != nil {
				t.Error(err)
			}
			if fresh {
				added.Add(1)
			}
		})
	}
	wg.Wait()
	if added.Load() != 1 {
		t.Fatalf("concurrent arrivals added %d reviews", added.Load())
	}
	checkEligible(0)
	item := ReviewItem{MediaID: mid, LibraryID: lib.LibraryID, Kind: "fetch_conflict", Candidates: proposals, Summary: "Providers disagree on performers"}
	copy, err := s.UpsertReviewItem(ctx, item)
	if err != nil {
		t.Fatal(err)
	}
	item.Kind = "source_mismatch"
	other, err := s.UpsertReviewItem(ctx, item)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.ResolveReviewItem(ctx, copy.ReviewID, "dismissed"); err != nil {
		t.Fatal(err)
	}
	if p, err := s.ListReviewItems(ctx, "pending", 10); err != nil || len(p) != 1 || p[0].ReviewID != other.ReviewID {
		t.Fatalf("unrelated review or duplicate: %+v %v", p, err)
	}
	if _, err := s.ResolveReviewItem(ctx, other.ReviewID, "resolved"); err != nil {
		t.Fatal(err)
	}
	checkEligible(0)
	proposals[1].Fields["performers"] = "b, A"
	proposals[1], proposals[2] = proposals[2], proposals[1]
	if fresh, err := s.QueueFetchReview(ctx, mid, lib.LibraryID, []string{"performers"}, proposals); err != nil || fresh {
		t.Fatal("reopened a decision after reordering", err)
	}
}
