package online_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/online"
)

// TestCapabilities checks that a catalog can operate alone and page its results.
func TestCapabilities(t *testing.T) {
	var a online.Adapter = catalog{}
	if _, ok := a.(online.PlaybackResolver); ok {
		t.Fatal("catalog gained playback")
	}
	if _, ok := a.(online.MagnetSearcher); ok {
		t.Fatal("catalog gained magnet search")
	}
	s := a.(online.Searcher)
	for _, q := range []online.Query{{Text: "   "}, {Text: "demo", Limit: -1}, {Text: "demo", Cursor: "unknown"}} {
		if _, err := s.Search(t.Context(), q); !errors.Is(err, online.ErrInvalid) {
			t.Fatal("invalid search accepted")
		}
	}
	q := online.Query{Text: "demo", Limit: 1}
	p, err := s.Search(t.Context(), q)
	if err != nil || len(p.Items) != 1 || p.NextCursor == "" {
		t.Fatal("first page", err)
	}
	q.Cursor = p.NextCursor
	next, err := s.Search(t.Context(), q)
	if err != nil || len(next.Items) != 1 || next.NextCursor != "" || next.Items[0].Ref == p.Items[0].Ref {
		t.Fatal("second page", err)
	}
	empty, err := s.Search(t.Context(), online.Query{Text: "missing"})
	if err != nil || len(empty.Items) != 0 || empty.NextCursor != "" {
		t.Fatal("empty page", err)
	}
}

// TestSourceAndCancellation checks ownership and propagation of caller cancellation.
func TestSourceAndCancellation(t *testing.T) {
	s := fullSource{}
	for _, ref := range []online.Ref{{}, {AdapterID: "other", ItemID: "1"}, {AdapterID: s.ID(), ItemID: " "}} {
		if _, err := s.ResolvePlayback(t.Context(), online.PlaybackRequest{Item: ref}); !errors.Is(err, online.ErrInvalid) {
			t.Fatal("invalid reference accepted")
		}
	}
	if _, err := s.ResolvePlayback(t.Context(), online.PlaybackRequest{Item: online.Ref{AdapterID: s.ID(), ItemID: "gone"}}); !errors.Is(err, online.ErrNotFound) {
		t.Fatal("missing item did not report unavailability")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, search := s.Search(ctx, online.Query{})
	_, play := s.ResolvePlayback(ctx, online.PlaybackRequest{})
	_, magnets := s.SearchMagnets(ctx, online.Query{})
	for _, err := range []error{search, play, magnets} {
		if !errors.Is(err, context.Canceled) {
			t.Fatal("lost cancellation", err)
		}
	}
}

// TestStreamValidity checks the offline boundary, including exact expiry.
func TestStreamValidity(t *testing.T) {
	now := time.Unix(100, 0)
	s := online.Stream{URL: online.NewLink("https://stream.invalid/demo?temporary=example")}
	if !errors.Is(s.Validate(now), online.ErrUnsupported) {
		t.Fatal("unknown transport accepted")
	}
	for _, format := range []online.Format{online.HLS, online.DASH, online.Progressive} {
		s.Format = format
		if err := s.Validate(now); err != nil {
			t.Fatal(err)
		}
	}
	s.ExpiresAt = now
	if s.Validate(now.Add(-time.Second)) != nil || !errors.Is(s.Validate(now), online.ErrExpired) {
		t.Fatal("wrong expiry boundary")
	}
	s.ExpiresAt = time.Time{}
	for _, raw := range []string{"", "file:///demo", "http://stream.invalid", "https:///empty", "https://user@stream.invalid/", "https://stream.invalid/#fragment"} {
		s.URL = online.NewLink(raw)
		if !errors.Is(s.Validate(now), online.ErrInvalid) {
			t.Fatal("invalid stream accepted")
		}
	}
}

// TestMagnetReview checks the distinction between unavailable and zero counts.
func TestMagnetReview(t *testing.T) {
	s := fullSource{}
	page, err := s.SearchMagnets(t.Context(), online.Query{Text: "demo"})
	if err != nil || len(page.Items) != 1 {
		t.Fatal("missing candidate", err)
	}
	m := page.Items[0]
	if m.Seeders != nil || m.Validate(s.ID()) != nil || !errors.Is(m.Validate("other"), online.ErrInvalid) {
		t.Fatal("invalid source or unknown count")
	}
	m.Seeders = new(int)
	if m.Validate(s.ID()) != nil {
		t.Fatal("zero count rejected")
	}
	*m.Seeders = -1
	if m.Validate(s.ID()) == nil {
		t.Fatal("negative count accepted")
	}
	m.Seeders = nil
	for _, raw := range []string{"", "https://stream.invalid/", "magnet:?dn=demo", "magnet://host?xt=demo", "magnet:?xt=%zz", "magnet:?xt=bad", "magnet:?xt=urn:btih:", "magnet:?xt=urn:btih:a&xt="} {
		m.URI = online.NewLink(raw)
		if !errors.Is(m.Validate(s.ID()), online.ErrInvalid) {
			t.Fatal("invalid magnet accepted")
		}
	}
}

// TestLinkRedaction ensures that normal formatting and JSON omit transient addresses.
func TestLinkRedaction(t *testing.T) {
	const marker = "fixture-only-value"
	link := online.NewLink(marker)
	if link.Raw() != marker {
		t.Fatal("explicit access failed")
	}
	for _, item := range []any{link, online.Stream{URL: link}, online.Magnet{URI: link}} {
		b, err := json.Marshal(item)
		if err != nil || strings.Contains(string(b)+fmt.Sprintf("%v %+v %#v", item, item, item), marker) {
			t.Fatal("transient address leaked")
		}
	}
}
