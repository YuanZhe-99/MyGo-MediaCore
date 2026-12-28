package online_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/online"
)

// shelf is an offline catalog with two date views and a nested directory.
type shelf struct{ catalog }

// Channels advertises the available date fields independently of text search.
func (s shelf) Channels(ctx context.Context, locale string) ([]online.Channel, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return []online.Channel{
		{Ref: online.Ref{AdapterID: s.ID(), ItemID: "new"}, Name: "New releases", Date: online.ReleaseDate},
		{Ref: online.Ref{AdapterID: s.ID(), ItemID: "recent"}, Name: "Recently added", Date: online.AdditionDate, Categories: true},
	}, nil
}

// Categories exposes a root group with one selectable child.
func (s shelf) Categories(ctx context.Context, q online.BrowseQuery) (online.Page[online.Category], error) {
	var page online.Page[online.Category]
	channels, err := s.Channels(ctx, q.Locale)
	if err != nil {
		return page, err
	}
	if err := q.Validate(channels[1]); err != nil || q.Cursor != "" {
		return page, online.ErrInvalid
	}
	switch q.Category.ItemID {
	case "":
		page.Items = []online.Category{{Ref: online.Ref{AdapterID: s.ID(), ItemID: "group"}, Name: "Topics", HasChildren: true}}
	case "group":
		page.Items = []online.Category{{Ref: online.Ref{AdapterID: s.ID(), ItemID: "leaf"}, Name: "Nature", Kind: "topic"}}
	default:
		return page, online.ErrNotFound
	}
	return page, nil
}

// Browse pages through an older release and a new release added on the same day.
func (s shelf) Browse(ctx context.Context, q online.BrowseQuery) (online.Page[online.Item], error) {
	var page online.Page[online.Item]
	channels, err := s.Channels(ctx, q.Locale)
	if err != nil {
		return page, err
	}
	channel := channels[0]
	if q.Channel == channels[1].Ref {
		channel = channels[1]
	}
	if err := q.Validate(channel); err != nil {
		return page, err
	}
	if q.Category.ItemID != "" && q.Category.ItemID != "leaf" {
		return page, online.ErrNotFound
	}
	day := time.Date(2026, 2, 3, 0, 0, 0, 0, time.UTC)
	item := online.Item{Ref: online.Ref{AdapterID: s.ID()}, Added: day}
	switch q.Cursor {
	case "":
		item.Ref.ItemID, item.Title, item.Released = "1", "Demo 1", day.AddDate(-3, 0, 0)
		page.NextCursor = "next"
	case "next":
		item.Ref.ItemID, item.Title, item.Released = "2", "Demo 2", day
	default:
		return page, online.ErrInvalid
	}
	date := item.Released
	if channel.Date == online.AdditionDate {
		date = item.Added
	}
	if q.Includes(date) {
		page.Items = []online.Item{item}
	}
	return page, nil
}

// ExampleBrowser follows a category path and changes the date criterion without a search.
func ExampleBrowser() {
	ctx := context.Background()
	var source online.Browser = shelf{}
	channels, err := source.Channels(ctx, "en")
	directory, ok := source.(online.CategoryLister)
	if err != nil || len(channels) < 2 || !ok {
		return
	}
	day := time.Date(2026, 2, 3, 0, 0, 0, 0, time.UTC)
	q := online.BrowseQuery{Channel: channels[1].Ref, Locale: "en", Limit: 1}
	for {
		page, err := directory.Categories(ctx, q)
		if err != nil || len(page.Items) == 0 {
			return
		}
		selected := page.Items[0]
		fmt.Println(selected.Name)
		q.Category = selected.Ref
		if !selected.HasChildren {
			break
		}
	}
	q.From, q.Until = day, day.AddDate(0, 0, 1)
	for page, err := range online.BrowsePages(ctx, q, source.Browse) {
		if err != nil {
			return
		}
		for _, item := range page.Items {
			fmt.Println("Added:", item.Title)
		}
	}
	q.Channel, q.Category = channels[0].Ref, online.Ref{}
	for page, err := range online.BrowsePages(ctx, q, source.Browse) {
		if err != nil {
			return
		}
		for _, item := range page.Items {
			fmt.Println("Released:", item.Title)
		}
	}
	// Output:
	// Topics
	// Nature
	// Added: Demo 1
	// Added: Demo 2
	// Released: Demo 2
}

// resources is a separate source with no catalog or playback capabilities.
type resources struct{}

// ID returns the independent resource source identifier.
func (resources) ID() string { return "resources" }

// MagnetChannels describes the resource publication view.
func (r resources) MagnetChannels(ctx context.Context, locale string) ([]online.Channel, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return []online.Channel{{Ref: online.Ref{AdapterID: r.ID(), ItemID: "latest"}, Name: "Latest", Date: online.PublicationDate}}, nil
}

// BrowseMagnets returns synthetic candidates without starting a transfer.
func (r resources) BrowseMagnets(ctx context.Context, q online.BrowseQuery) (online.Page[online.Magnet], error) {
	var page online.Page[online.Magnet]
	channels, err := r.MagnetChannels(ctx, q.Locale)
	if err != nil {
		return page, err
	}
	if err := q.Validate(channels[0]); err != nil {
		return page, err
	}
	var id string
	switch q.Cursor {
	case "":
		id, page.NextCursor = "1", "remaining"
	case "remaining":
		id = "2"
	default:
		return page, online.ErrInvalid
	}
	date := time.Date(2026, 2, 4, 0, 0, 0, 0, time.UTC)
	if q.Includes(date) {
		page.Items = []online.Magnet{{
			Ref: online.Ref{AdapterID: r.ID(), ItemID: id}, Title: "Demo file " + id,
			URI: online.NewLink("magnet:?xt=urn:btih:" + strings.Repeat(id, 40)), Published: date,
		}}
	}
	return page, nil
}

// SearchMagnets accepts only a fresh, independently confirmed text query.
func (r resources) SearchMagnets(ctx context.Context, q online.Query) (online.Page[online.Magnet], error) {
	if err := ctx.Err(); err != nil {
		return online.Page[online.Magnet]{}, err
	}
	if q.Validate() != nil || q.Cursor != "" {
		return online.Page[online.Magnet]{}, online.ErrInvalid
	}
	if q.Text != "Demo 1" {
		return online.Page[online.Magnet]{}, nil
	}
	page, err := r.BrowseMagnets(ctx, online.BrowseQuery{Channel: online.Ref{AdapterID: r.ID(), ItemID: "latest"}})
	page.NextCursor = ""
	return page, err
}

// ExampleMagnetSearcher passes only user-confirmed text between two sources.
func ExampleMagnetSearcher() {
	ctx := context.Background()
	var catalog online.Browser = shelf{}
	channels, err := catalog.Channels(ctx, "en")
	if err != nil || len(channels) == 0 {
		return
	}
	items, err := catalog.Browse(ctx, online.BrowseQuery{Channel: channels[0].Ref})
	if err != nil || len(items.Items) == 0 {
		return
	}
	// The host shows this editable title and the new source before submission.
	var target online.MagnetSearcher = resources{}
	confirmed := online.Query{Text: items.Items[0].Title}
	results, err := target.SearchMagnets(ctx, confirmed)
	if err == nil && len(results.Items) > 0 && results.Items[0].Validate(target.ID()) == nil {
		fmt.Println(target.ID(), results.Items[0].Title)
	}
	// Output:
	// resources Demo file 1
}

// TestBrowseCapabilities checks independent capability declarations and source ownership.
func TestBrowseCapabilities(t *testing.T) {
	var search online.Searcher = catalog{}
	if _, ok := search.(online.Browser); ok {
		t.Fatal("keyword-only adapter acquired browsing")
	}
	var source online.Browser = shelf{}
	if _, ok := source.(online.MagnetBrowser); ok {
		t.Fatal("catalog gained resource browsing")
	}
	if _, ok := source.(online.PlaybackResolver); ok {
		t.Fatal("catalog gained playback")
	}
	var target online.MagnetBrowser = resources{}
	if _, ok := target.(online.Browser); ok {
		t.Fatal("resource adapter gained catalog browsing")
	}
	ctx := t.Context()
	if _, err := (resources{}).SearchMagnets(ctx, online.Query{Text: " "}); err != online.ErrInvalid {
		t.Fatal("resource browsing weakened the search keyword requirement")
	}
	channels, err := target.MagnetChannels(ctx, "en")
	if err != nil || len(channels) != 1 || channels[0].Date != online.PublicationDate {
		t.Fatal("missing publication channel", err)
	}
	q := online.BrowseQuery{Channel: channels[0].Ref, Limit: 1}
	if _, err := source.Browse(ctx, q); err != online.ErrInvalid {
		t.Fatal("cross-source channel accepted", err)
	}
	seen := map[online.Ref]bool{}
	for page, err := range online.BrowsePages(ctx, q, target.BrowseMagnets) {
		if err != nil || len(page.Items) != 1 {
			t.Fatal("missing candidate", err)
		}
		m := page.Items[0]
		if seen[m.Ref] || m.Validate(target.ID()) != nil || m.Published.IsZero() {
			t.Fatal("duplicate or invalid resource")
		}
		seen[m.Ref] = true
	}
	if len(seen) != 2 {
		t.Fatal("missing second resource page")
	}
	q.From = time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	pages := 0
	for page, err := range online.BrowsePages(ctx, q, target.BrowseMagnets) {
		if err != nil || len(page.Items) != 0 {
			t.Fatal("unexpected result in empty range", err)
		}
		pages++
	}
	if pages != 2 {
		t.Fatal("empty page interrupted pagination")
	}
}

// TestBrowseSwitchSource holds an old result until the replacement source returns.
func TestBrowseSwitchSource(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	started := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	finished := make(chan error, 1)
	q := online.BrowseQuery{Channel: online.Ref{AdapterID: "old", ItemID: "new"}}
	old := online.BrowsePages(ctx, q, func(context.Context, online.BrowseQuery) (online.Page[online.Item], error) {
		close(started)
		<-release
		return online.Page[online.Item]{Items: []online.Item{{Title: "Stale"}}}, nil
	})
	go func() {
		for page, err := range old {
			if len(page.Items) > 0 {
				t.Error("stale page escaped")
			}
			finished <- err
			return
		}
		finished <- nil
	}()
	<-started
	cancel()
	source := shelf{}
	q.Channel.AdapterID = source.ID()
	var count int
	for page, err := range online.BrowsePages(t.Context(), q, source.Browse) {
		if err != nil || len(page.Items) != 1 || page.Items[0].Ref.Validate(source.ID()) != nil {
			t.Error("replacement source unavailable", err)
		}
		count++
	}
	release <- struct{}{}
	if err := <-finished; err != context.Canceled || count != 2 {
		t.Fatal("source change lost cancellation or replacement pages", err, count)
	}
}

// TestBrowseQuery checks filter declarations, source boundaries and missing dates.
func TestBrowseQuery(t *testing.T) {
	ref := online.Ref{AdapterID: "s", ItemID: "news"}
	channel := online.Channel{Ref: ref, Date: online.ReleaseDate, Categories: true, Filters: []string{"topic"}, Sorts: []string{"title"}}
	from := time.Unix(100, 0)
	until := from.Add(time.Hour)
	q := online.BrowseQuery{Channel: ref, Category: online.Ref{AdapterID: "s", ItemID: "a"}, From: from, Until: until, Sort: "title", Filters: map[string]string{"topic": "nature"}}
	if q.Validate(channel) != nil || !q.Includes(from) || !q.Includes(until.Add(-1)) || q.Includes(until) || q.Includes(from.Add(-1)) || q.Includes(time.Time{}) {
		t.Fatal("wrong half-open date range")
	}
	if !(online.BrowseQuery{}).Includes(time.Time{}) {
		t.Fatal("unknown dates must remain visible without a date filter")
	}
	for _, tc := range []struct {
		name string
		q    online.BrowseQuery
		want error
	}{
		{"missing channel", online.BrowseQuery{}, online.ErrInvalid},
		{"wrong category source", online.BrowseQuery{Channel: ref, Category: online.Ref{AdapterID: "other", ItemID: "a"}}, online.ErrInvalid},
		{"negative size", online.BrowseQuery{Channel: ref, Limit: -1}, online.ErrInvalid},
		{"empty interval", online.BrowseQuery{Channel: ref, From: from, Until: from}, online.ErrInvalid},
		{"inverted interval", online.BrowseQuery{Channel: ref, From: until, Until: from}, online.ErrInvalid},
		{"empty filter", online.BrowseQuery{Channel: ref, Filters: map[string]string{"topic": " "}}, online.ErrInvalid},
		{"unknown filter", online.BrowseQuery{Channel: ref, Filters: map[string]string{"other": "one"}}, online.ErrUnsupported},
		{"unknown sort", online.BrowseQuery{Channel: ref, Sort: "other"}, online.ErrUnsupported},
	} {
		if err := tc.q.Validate(channel); err != tc.want {
			t.Errorf("%s: got %v, want %v", tc.name, err, tc.want)
		}
	}
	channel.Date = ""
	if q.Validate(channel) != online.ErrUnsupported {
		t.Fatal("undeclared date filter accepted")
	}
	channel.Date, channel.Categories = online.ReleaseDate, false
	if q.Validate(channel) != online.ErrUnsupported {
		t.Fatal("undeclared category accepted")
	}
}

// TestBrowsePages checks immutable inputs, cycle detection and cancellation at the handoff.
func TestBrowsePages(t *testing.T) {
	for _, tc := range []struct {
		name   string
		cursor string
		calls  int
		pages  int
		want   error
	}{
		{"initial cursor", "another-session", 0, 0, online.ErrInvalid},
		{"cycle", "", 3, 2, online.ErrInvalid},
		{"oversized", "", 1, 0, online.ErrInvalid},
		{"cancel before", "", 0, 0, context.Canceled},
		{"cancel during", "", 1, 0, context.Canceled},
		{"access revoked", "", 1, 0, online.ErrUnauthorized},
		{"stop early", "", 1, 1, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.name == "cancel before" {
				cancel()
			}
			q := online.BrowseQuery{Channel: online.Ref{AdapterID: "a", ItemID: "c"}, Filters: map[string]string{"topic": "nature"}, Cursor: tc.cursor, Locale: "en", Limit: 1}
			calls, pages := 0, 0
			seq := online.BrowsePages(ctx, q, func(ctx context.Context, in online.BrowseQuery) (online.Page[online.Item], error) {
				calls++
				if calls > tc.calls || in.Channel.AdapterID != "a" || in.Locale != "en" || in.Filters["topic"] != "nature" {
					t.Fatal("unexpected continuation or mutable input")
				}
				in.Filters["topic"] = "changed"
				page := online.Page[online.Item]{Items: []online.Item{{Title: "Demo"}}, NextCursor: "a"}
				if in.Cursor == "a" {
					page.NextCursor = "b"
				}
				switch tc.name {
				case "oversized":
					page.Items = append(page.Items, online.Item{})
				case "cancel during":
					cancel()
				case "access revoked":
					return page, online.ErrUnauthorized
				}
				return page, nil
			})
			q.Channel.AdapterID, q.Locale, q.Filters["topic"] = "b", "de", "other"
			var got error
			for page, err := range seq {
				if err != nil {
					if len(page.Items) != 0 || page.NextCursor != "" || got != nil {
						t.Fatal("invalid result escaped or repeated")
					}
					got = err
					continue
				}
				pages++
				if tc.name == "stop early" {
					break
				}
			}
			if got != tc.want || calls != tc.calls || pages != tc.pages {
				t.Fatalf("err=%v calls=%d pages=%d", got, calls, pages)
			}
		})
	}
}
