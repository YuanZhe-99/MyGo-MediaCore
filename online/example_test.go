package online_test

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/online"
)

// catalog is a search-only fixture. It does not imply playback or download access.
type catalog struct{}

// ID returns the stable identity of this in-memory example.
func (catalog) ID() string { return "fixture" }

// Search models two pages with a source-owned continuation token.
func (c catalog) Search(ctx context.Context, q online.Query) (online.Page[online.Item], error) {
	var page online.Page[online.Item]
	if err := ctx.Err(); err != nil {
		return page, err
	}
	if err := q.Validate(); err != nil {
		return page, err
	}
	if q.Text != "demo" {
		return page, nil
	}
	var id string
	switch q.Cursor {
	case "":
		id, page.NextCursor = "1", "more"
	case "more":
		id = "2"
	default:
		return page, online.ErrInvalid
	}
	page.Items = []online.Item{{Ref: online.Ref{AdapterID: c.ID(), ItemID: id}, Title: "Demo " + id}}
	return page, nil
}

// fullSource adds two optional capabilities to the same in-memory source.
type fullSource struct{ catalog }

// ResolvePlayback returns a synthetic address for a known item only.
func (s fullSource) ResolvePlayback(ctx context.Context, req online.PlaybackRequest) ([]online.Stream, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := req.Item.Validate(s.ID()); err != nil {
		return nil, err
	}
	if req.Item.ItemID != "1" && req.Item.ItemID != "2" {
		return nil, online.ErrNotFound
	}
	return []online.Stream{{Label: "HD", Format: online.HLS, URL: online.NewLink("https://stream.invalid/" + req.Item.ItemID + "/index.m3u8")}}, nil
}

// SearchMagnets returns a synthetic candidate without starting a torrent client.
func (s fullSource) SearchMagnets(ctx context.Context, q online.Query) (online.Page[online.Magnet], error) {
	var page online.Page[online.Magnet]
	if err := ctx.Err(); err != nil {
		return page, err
	}
	if q.Validate() != nil || q.Cursor != "" {
		return page, online.ErrInvalid
	}
	if q.Text == "demo" {
		page.Items = []online.Magnet{{
			Ref: online.Ref{AdapterID: s.ID(), ItemID: "demo-transfer"}, Title: "Demo file",
			URI: online.NewLink("magnet:?xt=urn:btih:" + strings.Repeat("0", 40)),
		}}
	}
	return page, nil
}

// ExampleAdapter demonstrates independent capability discovery with no I/O.
func ExampleAdapter() {
	ctx := context.Background()
	var a online.Adapter = fullSource{}
	q := online.Query{Text: "demo", Locale: "en", Limit: 1}
	search, ok := a.(online.Searcher)
	if !ok {
		return
	}
	first, err := search.Search(ctx, q)
	if err != nil || len(first.Items) == 0 {
		return
	}
	selected := first.Items[0]
	fmt.Println(selected.Title)

	// A later playback action uses the selected reference, not the query text.
	if resolver, ok := a.(online.PlaybackResolver); ok {
		streams, err := resolver.ResolvePlayback(ctx, online.PlaybackRequest{Item: selected.Ref, Locale: q.Locale})
		if err == nil && len(streams) > 0 && streams[0].Validate(time.Now()) == nil {
			fmt.Println(streams[0].Label, streams[0].Format)
		}
	}

	// A separate user request starts at page one of magnet results.
	if search, ok := a.(online.MagnetSearcher); ok {
		results, err := search.SearchMagnets(ctx, q)
		if err == nil && len(results.Items) > 0 && results.Items[0].Validate(a.ID()) == nil {
			fmt.Println(results.Items[0].Title)
		}
	}
	// Output:
	// Demo 1
	// HD hls
	// Demo file
}
