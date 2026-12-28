package online

import (
	"context"
	"iter"
	"maps"
	"slices"
	"strings"
	"time"
)

// Browser offers keyword-free catalog pages without requiring search or playback.
type Browser interface {
	Adapter
	// Channels lists the catalog channels available to this session.
	Channels(ctx context.Context, locale string) ([]Channel, error)
	// Browse lists one page without resolving playback or contacting other sources.
	Browse(ctx context.Context, q BrowseQuery) (Page[Item], error)
}

// MagnetBrowser offers independently requested resource listings without tracker I/O.
type MagnetBrowser interface {
	Adapter
	// MagnetChannels lists only channels that yield resource candidates.
	MagnetChannels(ctx context.Context, locale string) ([]Channel, error)
	// BrowseMagnets returns a page for review without submitting any transfer.
	BrowseMagnets(ctx context.Context, q BrowseQuery) (Page[Magnet], error)
}

// CategoryLister lists the root or the selected category's immediate children.
type CategoryLister interface {
	Adapter
	// Categories uses q.Channel and an optional q.Category as its parent.
	Categories(ctx context.Context, q BrowseQuery) (Page[Category], error)
}

// DateField identifies the one date used for a channel's range filter.
type DateField string

// These fields refer to independent events. An empty field disables date filters.
const (
	ReleaseDate     DateField = "released"
	AdditionDate    DateField = "added"
	PublicationDate DateField = "published"
)

// Channel describes a source-owned listing. Filter and sort keys are opaque to
// the package. The host supplies localized labels and selectable filter values.
type Channel struct {
	Ref        Ref
	Name       string
	Date       DateField
	Categories bool
	Filters    []string
	Sorts      []string
}

// Category identifies one selectable node within a channel's directory.
type Category struct {
	Ref         Ref
	Kind, Name  string
	HasChildren bool
}

// BrowseQuery selects one channel without a keyword. A zero Category selects
// the root. From is inclusive and Until is exclusive. Zero bounds are open.
type BrowseQuery struct {
	Channel, Category Ref
	From, Until       time.Time
	Filters           map[string]string
	Sort, Locale      string
	Limit             int
	Cursor            string `json:"-"`
}

// Validate checks a request against the adapter's own channel description.
// The adapter also checks directory membership, filter values and access.
func (q BrowseQuery) Validate(channel Channel) error {
	if q.Channel.Validate(channel.Ref.AdapterID) != nil || q.Channel != channel.Ref || q.Limit < 0 ||
		!q.From.IsZero() && !q.Until.IsZero() && !q.From.Before(q.Until) {
		return ErrInvalid
	}
	if q.Category != (Ref{}) {
		if q.Category.Validate(channel.Ref.AdapterID) != nil {
			return ErrInvalid
		}
		if !channel.Categories {
			return ErrUnsupported
		}
	}
	if !q.From.IsZero() || !q.Until.IsZero() {
		switch channel.Date {
		case ReleaseDate, AdditionDate, PublicationDate:
		default:
			return ErrUnsupported
		}
	}
	if q.Sort != "" && !slices.Contains(channel.Sorts, q.Sort) {
		return ErrUnsupported
	}
	for key, value := range q.Filters {
		if strings.TrimSpace(key) == "" || strings.TrimSpace(value) == "" {
			return ErrInvalid
		}
		if !slices.Contains(channel.Filters, key) {
			return ErrUnsupported
		}
	}
	return nil
}

// Includes reports whether the channel's declared date is in range. An
// unknown date matches only when neither boundary is set.
func (q BrowseQuery) Includes(date time.Time) bool {
	if date.IsZero() {
		return q.From.IsZero() && q.Until.IsZero()
	}
	return (q.From.IsZero() || !date.Before(q.From)) && (q.Until.IsZero() || date.Before(q.Until))
}

// BrowsePages reads one page at a time from a bound adapter method. The caller
// cancels ctx when the view or account changes. Each iteration starts at page
// one with a snapshot of the same inputs and stops on error or an empty cursor.
func BrowsePages[T any](ctx context.Context, q BrowseQuery, load func(context.Context, BrowseQuery) (Page[T], error)) iter.Seq2[Page[T], error] {
	q.Filters = maps.Clone(q.Filters)
	return func(yield func(Page[T], error) bool) {
		if q.Cursor != "" || q.Limit < 0 {
			yield(Page[T]{}, ErrInvalid)
			return
		}
		seen := make(map[string]bool)
		request := q
		for {
			if err := ctx.Err(); err != nil {
				yield(Page[T]{}, err)
				return
			}
			request.Filters = maps.Clone(q.Filters)
			page, err := load(ctx, request)
			if ctx.Err() != nil {
				err = ctx.Err()
			}
			if err == nil && (seen[page.NextCursor] || q.Limit > 0 && len(page.Items) > q.Limit) {
				err = ErrInvalid
			}
			if err != nil {
				yield(Page[T]{}, err)
				return
			}
			if !yield(page, nil) || page.NextCursor == "" {
				return
			}
			seen[page.NextCursor] = true
			request.Cursor = page.NextCursor
		}
	}
}
