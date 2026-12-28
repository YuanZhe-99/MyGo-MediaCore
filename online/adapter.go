// Package online defines optional host-owned capabilities for browsing,
// search and playback resolution. It registers no sources and performs
// no network, storage, player or download operations.
package online

import (
	"context"
	"errors"
	"net/url"
	"strings"
	"time"
)

// Stable error categories let hosts translate failures without exposing a
// source's response. Implementations also preserve context cancellation errors.
var (
	ErrUnsupported  = errors.New("online: unsupported capability or format")
	ErrInvalid      = errors.New("online: invalid request or result")
	ErrNotFound     = errors.New("online: item no longer available")
	ErrUnauthorized = errors.New("online: authorization required")
	ErrRateLimited  = errors.New("online: rate limited")
	ErrExpired      = errors.New("online: playback address expired")
)

// Adapter identifies a source in the host's own set of enabled instances.
// Test for each optional interface separately. Calls must respect ctx and
// cannot authorize another capability or initiate a transfer.
type Adapter interface {
	// ID returns a stable, non-secret source identifier, independent of locale.
	ID() string
}

// Searcher looks up displayable items without resolving any playback URLs.
type Searcher interface {
	Adapter
	// Search returns one page. No matches is a successful empty page.
	Search(ctx context.Context, q Query) (Page[Item], error)
}

// PlaybackResolver exchanges a selected reference for temporary playback choices.
type PlaybackResolver interface {
	Adapter
	// ResolvePlayback checks the source and access before returning streams
	// in preference order. An unavailable item yields ErrNotFound.
	ResolvePlayback(ctx context.Context, req PlaybackRequest) ([]Stream, error)
}

// MagnetSearcher supports an explicit magnet query separately from media search.
type MagnetSearcher interface {
	Adapter
	// SearchMagnets returns candidates for review without contacting trackers.
	SearchMagnets(ctx context.Context, q Query) (Page[Magnet], error)
}

// Query selects a page of one search operation. Locale is an optional BCP 47
// tag. Limit zero selects the adapter default. Cursor is empty for page one.
type Query struct {
	Text   string
	Locale string
	Limit  int
	Cursor string `json:"-"`
}

// Validate rejects empty searches and invalid page sizes before any request.
func (q Query) Validate() error {
	if strings.TrimSpace(q.Text) == "" || q.Limit < 0 {
		return ErrInvalid
	}
	return nil
}

// Page holds one response. An empty NextCursor ends pagination. A cursor is
// valid only for the same adapter, account, operation and query parameters.
type Page[T any] struct {
	Items      []T
	NextCursor string `json:"-"`
}

// Ref identifies a source item, channel or category without assigning a local media ID.
type Ref struct {
	AdapterID string
	ItemID    string
}

// Validate rejects empty references and accidental cross-source resolution.
func (r Ref) Validate(adapterID string) error {
	if strings.TrimSpace(adapterID) == "" || r.AdapterID != adapterID || strings.TrimSpace(r.ItemID) == "" {
		return ErrInvalid
	}
	return nil
}

// Item describes a catalog entry. Released is the original release date and
// Added is the source listing date. Zero dates and durations are unknown.
type Item struct {
	Ref      Ref
	Title    string
	Summary  string
	Duration time.Duration
	Released time.Time `json:",omitzero"`
	Added    time.Time `json:",omitzero"`
}

// PlaybackRequest identifies the exact item selected by the user. A resolver
// must validate Item against its own ID and independently verify access.
type PlaybackRequest struct {
	Item   Ref
	Locale string
}

// Format identifies a stream transport, independent of decoder availability.
type Format string

// Transport formats describe candidates only. Hosts choose a compatible player.
const (
	Progressive Format = "progressive"
	HLS         Format = "hls"
	DASH        Format = "dash"
)

// Link keeps temporary addresses private during ordinary formatting and JSON encoding.
// Hosts must still avoid logging queries, identifiers, raw links and credentials.
type Link struct{ raw string }

// NewLink wraps an untrusted address without parsing it or contacting its source.
func NewLink(raw string) Link { return Link{raw: raw} }

// Raw returns the original value for explicit validation and authorized use.
func (l Link) Raw() string { return l.raw }

// String redacts addresses in ordinary diagnostic messages.
func (Link) String() string { return "[redacted]" }

// GoString also redacts addresses when values are printed with %#v.
func (Link) GoString() string { return "[redacted]" }

// Stream is one playback option. Zero ExpiresAt means no expiry was supplied.
type Stream struct {
	Label     string
	Format    Format
	URL       Link `json:"-"`
	ExpiresAt time.Time
}

// Validate checks the declared format, lifetime and address syntax offline.
// The host still enforces destination, redirect and authorization policy at use.
func (s Stream) Validate(now time.Time) error {
	switch s.Format {
	case Progressive, HLS, DASH:
	default:
		return ErrUnsupported
	}
	if !s.ExpiresAt.IsZero() && !now.Before(s.ExpiresAt) {
		return ErrExpired
	}
	u, err := url.Parse(s.URL.Raw())
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
		return ErrInvalid
	}
	return nil
}

// Magnet is an untrusted search result, never a queue request. A nil size or
// count means unknown. Published is the resource publication date if known.
// Keep the URI in memory until the user makes a decision.
type Magnet struct {
	Ref       Ref
	Title     string
	URI       Link `json:"-"`
	SizeBytes *int64
	Seeders   *int
	Leechers  *int
	Published time.Time `json:",omitzero"`
}

// Validate checks the source, nonnegative measurements and magnet URI shape.
// This does not validate hashes or trackers. The receiving download engine must
// validate the complete source before accepting any independently approved job.
func (m Magnet) Validate(adapterID string) error {
	if m.Ref.Validate(adapterID) != nil || m.SizeBytes != nil && *m.SizeBytes < 0 ||
		m.Seeders != nil && *m.Seeders < 0 || m.Leechers != nil && *m.Leechers < 0 {
		return ErrInvalid
	}
	u, err := url.Parse(m.URI.Raw())
	if err != nil || u.Scheme != "magnet" || u.Opaque != "" || u.Host != "" || u.User != nil || u.Path != "" || u.Fragment != "" {
		return ErrInvalid
	}
	values, err := url.ParseQuery(u.RawQuery)
	if err != nil || len(values["xt"]) == 0 {
		return ErrInvalid
	}
	for _, topic := range values["xt"] {
		scheme, rest, _ := strings.Cut(topic, ":")
		namespace, value, _ := strings.Cut(rest, ":")
		if !strings.EqualFold(scheme, "urn") || namespace == "" || value == "" || strings.ContainsAny(topic, " \t\r\n") {
			return ErrInvalid
		}
	}
	return nil
}
