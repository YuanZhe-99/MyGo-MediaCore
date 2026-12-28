package fetchcore

import (
	"context"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// Catalog supplies the host's site matrix, health probes and provider constructors.
// Notes: each node owns its network client, secrets, limiter and challenge queue.
type Catalog struct {
	Sites     []SiteSpec
	Defaults  func() []storage.FetchProviderRecord
	Register  func(*Engine, *http.Client, *HostRateLimiter)
	Probe     func(*Engine, context.Context, *http.Client, SiteSpec) SiteStatus
	Normalize func(string) string
	// NeedsMore selects gaps worth waiting for outside targeted field mode. Inputs are read-only.
	NeedsMore                     func(opts FetchOptions, current map[string]string, locked map[string]bool, candidates []Candidate) bool
	PublicFallback, PortraitGroup string
	LegacyCredentialKeys          []string
}

var installed atomic.Pointer[Catalog]

// InstallCatalog freezes the adapter definitions before the first node is opened.
func InstallCatalog(c Catalog) {
	c.Sites = slices.Clone(c.Sites)
	c.LegacyCredentialKeys = slices.Clone(c.LegacyCredentialKeys)
	if c.Normalize == nil {
		c.Normalize = strings.TrimSpace
	}
	if !installed.CompareAndSwap(nil, &c) {
		panic("fetchcore: catalog already in use")
	}
}

// catalog resolves an optional host adapter matrix, defaulting to local sidecars.
func catalog() *Catalog {
	if c := installed.Load(); c != nil {
		return c
	}
	installed.CompareAndSwap(nil, &Catalog{Normalize: strings.TrimSpace})
	return installed.Load()
}

// DefaultProviders returns a fresh copy of the host's initial source settings.
func DefaultProviders() []storage.FetchProviderRecord {
	if defaults := catalog().Defaults; defaults != nil {
		return defaults()
	}
	return []storage.FetchProviderRecord{{ProviderID: "local", Category: "local", AccessMode: "local", Enabled: true, HealthStatus: "ready"}}
}

// LegacyCredentialKeys returns host credential aliases used by earlier installations.
func LegacyCredentialKeys() []string { return slices.Clone(catalog().LegacyCredentialKeys) }

// HasPublicFallback reports whether this group can run without a credential.
func HasPublicFallback(id string) bool { return id != "" && id == catalog().PublicFallback }

// MinGap returns the effective per-host request interval.
func (e *Engine) MinGap() time.Duration { return e.limiter.MinGap() }
