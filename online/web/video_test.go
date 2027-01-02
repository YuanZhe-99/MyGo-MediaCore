package web

import (
	"context"
	"errors"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/online"
	"golang.org/x/net/html"
)

// TestDirectStreams checks item origin, duplicate choices and website-only players.
func TestDirectStreams(t *testing.T) {
	c := testClient()
	c.SetEnabled("video", true)
	c.Now = func() time.Time { return time.Unix(100, 0) }
	base, _ := url.Parse("https://film.example.com/item/1")
	for _, tc := range []struct {
		markup string
		want   error
	}{
		{`<video><source src="/movie.mp4" label="720p"><source src="/movie.mp4"></video>`, nil},
		{`<video src="/movie.mp4?exp=5"></video>`, online.ErrExpired},
		{`<video src="https://wrong.example.com/movie.mp4"></video>`, ErrWebsite},
		{`<video src="/first.mp4"></video><video src="/second.mp4"></video>`, ErrWebsite},
		{`<iframe></iframe>`, ErrWebsite},
	} {
		root, _ := html.Parse(strings.NewReader(tc.markup))
		streams, err := c.DirectStreams("video", root, base)
		if !errors.Is(err, tc.want) || err == nil && (len(streams) != 1 || streams[0].Label != "720p") {
			t.Fatal("unexpected media decision", err)
		}
	}
}

// TestLearnedRoutes excludes alternate language metadata and hidden templates from the active path table.
func TestLearnedRoutes(t *testing.T) {
	c := New(map[string]Site{"library": {Domain: "a.example.com", PathKey: func(path string) string {
		_, tail, ok := strings.Cut(strings.TrimPrefix(path, "/"), "/")
		if ok {
			return "/" + tail
		}
		return path
	}}})
	c.SetEnabled("library", true)
	base, _ := url.Parse("https://a.example.com/item")
	_, err := Request(t.Context(), c, "library", func(ctx context.Context, _ uint64) (bool, error) {
		root, _ := html.Parse(strings.NewReader(`<link rel="alternate" hreflang="ko" href="/ko/item"><template><a href="/hidden/item">Hidden</a></template><a href="/live/item">Item</a>`))
		c.rememberPaths(ctx, "library", base, root)
		if c.PageAddress("library", base) != "https://a.example.com/live/item" {
			t.Fatal("alternate or inert route selected")
		}
		root, _ = html.Parse(strings.NewReader(`<a hreflang="ko" href="/ko/item">Other</a><a hidden href="/disabled/item">Hidden</a><link rel="canonical" href="/default/item">`))
		c.rememberPaths(ctx, "library", base, root)
		if c.PageAddress("library", base) != "https://a.example.com/live/item" {
			t.Fatal("non-navigation link replaced existing route")
		}
		return true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// TestSessionReplacement verifies that changing the configured domain cancels
// older work and discards its learned routes without touching another source.
func TestSessionReplacement(t *testing.T) {
	c := New(map[string]Site{"library": {Domain: "a.example.com", Editable: true, PathKey: func(path string) string { return strings.TrimPrefix(path, "/prefix") }}, "other": {Domain: "b.example.com"}})
	c.SetEnabled("library", true)
	c.SetEnabled("other", true)
	base, _ := url.Parse("https://a.example.com/item")
	_, err := Request(t.Context(), c, "library", func(ctx context.Context, _ uint64) (bool, error) {
		root, _ := html.Parse(strings.NewReader(`<a href="/prefix/item?secret=value">Item</a>`))
		c.rememberPaths(ctx, "library", base, root)
		if c.PageAddress("library", base) != "https://a.example.com/prefix/item" {
			t.Fatal("route missing")
		}
		if !c.SetDomain("library", "new.example.com") {
			t.Fatal("valid host refused")
		}
		return true, nil
	})
	if err != context.Canceled || c.Enabled("library") || !c.Enabled("other") || c.PageAddress("library", base) != "https://new.example.com/item" {
		t.Fatal("session not isolated", err)
	}
}
