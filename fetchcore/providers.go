// Package fetchcore orchestrates host-supplied metadata providers, field locks and provenance.
package fetchcore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/nfo"
)

// Provider error classifications matching PLAN.md §6.2.
var (
	ErrNotFound          = errors.New("fetch: not found")
	ErrUnauthorized      = errors.New("fetch: authorization required or rejected")
	ErrMissingCredential = fmt.Errorf("%w: credential not configured", ErrUnauthorized)
	ErrAccessBlocked     = errors.New("fetch: access blocked or verification required")
	ErrRateLimited       = errors.New("fetch: rate limited")
	ErrLayoutChanged     = errors.New("fetch: unexpected upstream structure")
	ErrNamespaceSkip     = errors.New("fetch: namespace not handled by provider")
)

// LookupQuery describes a single work or performer metadata lookup.
type LookupQuery struct {
	MediaID    identity.MediaID
	Namespace  string
	Code       string
	FilePath   string
	RootPath   string
	Performers []string
}

// Candidate holds normalized metadata fields returned by one Provider.
type Candidate struct {
	ProviderID       string            `json:"providerId"`
	ExternalID       string            `json:"externalId"`
	Confidence       float64           `json:"confidence"`
	Title            string            `json:"title"`
	Studio           string            `json:"studio"`
	Series           string            `json:"series"`
	ReleaseDate      string            `json:"releaseDate"`
	Synopsis         string            `json:"synopsis"`
	CoverURL         string            `json:"coverUrl"`
	StudioLogoURL    string            `json:"studioLogoUrl,omitempty"`
	Performers       []string          `json:"performers"`
	PerformerAvatars map[string]string `json:"performerAvatars,omitempty"`
	Tags             []string          `json:"tags"`
}

// FieldMap converts non-empty candidate fields into a flat map for Review UI comparison.
func (c Candidate) FieldMap() map[string]string {
	m := map[string]string{}
	if c.Title != "" {
		m["title"] = c.Title
	}
	if c.Studio != "" {
		m["studio"] = c.Studio
	}
	if c.Series != "" {
		m["series"] = c.Series
	}
	if c.ReleaseDate != "" {
		m["release_date"] = c.ReleaseDate
	}
	if c.Synopsis != "" {
		m["synopsis"] = c.Synopsis
	}
	if len(c.Performers) > 0 {
		m["performers"] = strings.Join(c.Performers, ", ")
	}
	if len(c.Tags) > 0 {
		m["tags"] = strings.Join(c.Tags, ", ")
	}
	return m
}

// Provider is the plural boundary for metadata source adapters.
type Provider interface {
	ID() string
	Version() string
	SupportsNamespace(ns string) bool
	Lookup(ctx context.Context, q LookupQuery) (Candidate, error)
}

// LocalSidecarProvider enriches metadata from companion .nfo files beside local media.
type LocalSidecarProvider struct{}

func (LocalSidecarProvider) ID() string                    { return "local" }
func (LocalSidecarProvider) Version() string               { return "1" }
func (LocalSidecarProvider) SupportsNamespace(string) bool { return true }
func (LocalSidecarProvider) Lookup(_ context.Context, q LookupQuery) (Candidate, error) {
	if q.FilePath == "" || q.RootPath == "" {
		return Candidate{}, ErrNotFound
	}
	nfoPath := nfo.FindCompanionNFO(q.FilePath, q.RootPath)
	if nfoPath == "" {
		return Candidate{}, ErrNotFound
	}
	raw, err := os.ReadFile(nfoPath)
	if err != nil {
		return Candidate{}, ErrNotFound
	}
	meta, err := nfo.Parse(bytes.NewReader(raw))
	if err != nil {
		return Candidate{}, fmt.Errorf("%w: %v", ErrLayoutChanged, err)
	}
	perfs := make([]string, 0, len(meta.Performers))
	for _, p := range meta.Performers {
		perfs = append(perfs, p.Name)
	}
	return Candidate{
		ProviderID:  "local",
		ExternalID:  meta.Code,
		Confidence:  0.95,
		Title:       meta.Title,
		Studio:      meta.Studio,
		Series:      meta.Series,
		ReleaseDate: meta.ReleaseDate,
		Synopsis:    meta.Synopsis,
		Performers:  perfs,
		Tags:        meta.Tags,
	}, nil
}

// JSONCatalogProvider queries a host-configured endpoint for structured catalog metadata.
type JSONCatalogProvider struct {
	ProviderID string
	Ver        string
	BaseURL    string
	BaseURLFn  func() string
	Namespaces map[string]bool
	APIKey     string
	APIKeyFn   func() string
	Client     *http.Client
	Limiter    *HostRateLimiter
}

func (p *JSONCatalogProvider) ID() string      { return p.ProviderID }
func (p *JSONCatalogProvider) Version() string { return p.Ver }
func (p *JSONCatalogProvider) SupportsNamespace(ns string) bool {
	if len(p.Namespaces) == 0 {
		return true
	}
	return p.Namespaces[ns]
}

// Lookup fetches JSON metadata for q.Code and distinguishes interactive checks from failed login.
func (p *JSONCatalogProvider) Lookup(ctx context.Context, q LookupQuery) (Candidate, error) {
	if !p.SupportsNamespace(q.Namespace) {
		return Candidate{}, ErrNamespaceSkip
	}
	baseURL := strings.TrimSpace(p.BaseURL)
	if p.BaseURLFn != nil {
		if dynamic := strings.TrimSpace(p.BaseURLFn()); dynamic != "" {
			baseURL = dynamic
		}
	}
	if baseURL == "" || strings.TrimSpace(q.Code) == "" {
		return Candidate{}, ErrNotFound
	}
	parsedBase, err := url.Parse(baseURL)
	if err != nil || (parsedBase.Scheme != "http" && parsedBase.Scheme != "https") {
		return Candidate{}, fmt.Errorf("%w: invalid endpoint URL", ErrLayoutChanged)
	}
	endpoint := strings.TrimRight(baseURL, "/") + "/" + url.PathEscape(q.Code) + ".json"
	apiKey := strings.TrimSpace(p.APIKey)
	if p.APIKeyFn != nil {
		if k := strings.TrimSpace(p.APIKeyFn()); k != "" {
			apiKey = k
		}
	}
	headers := map[string]string{"Accept": "application/json"}
	if apiKey != "" {
		headers["Authorization"] = "Bearer " + apiKey
	}
	body, err := DoMetadataGET(ctx, p.Client, p.Limiter, endpoint, headers)
	if err != nil {
		return Candidate{}, err
	}
	var wire struct {
		ID          string   `json:"id"`
		Title       string   `json:"title"`
		Studio      string   `json:"studio"`
		Series      string   `json:"series"`
		ReleaseDate string   `json:"release_date"`
		Synopsis    string   `json:"synopsis"`
		CoverURL    string   `json:"cover_url"`
		Performers  []string `json:"performers"`
		Tags        []string `json:"tags"`
	}
	if err := json.Unmarshal(body, &wire); err != nil {
		if IsChallengePage(string(body)) {
			return Candidate{}, &ChallengeError{SiteID: p.ID(), URL: endpoint, Status: http.StatusOK, IsChallenge: true}
		}
		return Candidate{}, fmt.Errorf("%w: invalid json", ErrLayoutChanged)
	}
	if wire.Title == "" && wire.Studio == "" && wire.ReleaseDate == "" && len(wire.Performers) == 0 {
		return Candidate{}, fmt.Errorf("%w: empty metadata payload", ErrLayoutChanged)
	}
	return Candidate{
		ProviderID:  p.ProviderID,
		ExternalID:  wire.ID,
		Confidence:  0.96,
		Title:       strings.TrimSpace(wire.Title),
		Studio:      strings.TrimSpace(wire.Studio),
		Series:      strings.TrimSpace(wire.Series),
		ReleaseDate: strings.TrimSpace(wire.ReleaseDate),
		Synopsis:    strings.TrimSpace(wire.Synopsis),
		CoverURL:    strings.TrimSpace(wire.CoverURL),
		Performers:  wire.Performers,
		Tags:        wire.Tags,
	}, nil
}
