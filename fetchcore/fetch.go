package fetchcore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"net/http"
	"net/url"

	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// RefreshMode controls how Fetch merges discovered fields into an existing work.
const (
	ModeFillMissing = "missing"
	ModeFields      = "fields"
	ModeFullRefresh = "full"

	// FetchSourceScopeDefault uses the global fetch provider and field-priority tables.
	FetchSourceScopeDefault = "default"
	// FetchSourceScopeCustom overlays per-library provider and field-priority overrides.
	FetchSourceScopeCustom = "custom"

	// Speed profile constants controlling per-host request pacing and batch concurrency.
	SpeedGentle   = "gentle"
	SpeedBalanced = "balanced"
	SpeedFast     = "fast"
)

// FetchSpeedSpec translates a speed profile name into its per-host minimum
// request gap and maximum concurrent work workers. Unknown values default to
// SpeedBalanced (750 ms per host, concurrency 2).
func FetchSpeedSpec(level string) (minGap time.Duration, concurrency int) {
	switch strings.ToLower(strings.TrimSpace(level)) {
	case SpeedGentle:
		return 1500 * time.Millisecond, 1
	case SpeedFast:
		return 350 * time.Millisecond, 4
	default:
		return 750 * time.Millisecond, 2
	}
}

// PendingChallenge describes an upstream site that returned an interactive
// human-verification or CAPTCHA gate and is paused waiting for the user to
// complete the check in their own browser or skip the site.
type PendingChallenge struct {
	SiteID        string    `json:"siteId"`
	GroupID       string    `json:"groupId"`
	Label         string    `json:"label"`
	URL           string    `json:"url"`
	DetectedAt    time.Time `json:"detectedAt"`
	Generation    string    `json:"generation"`
	AffectedWorks int       `json:"affectedWorks"`
	TaskIDs       []string  `json:"taskIds,omitempty"`
	Rechecking    bool      `json:"rechecking,omitempty"`
	LastError     string    `json:"lastError,omitempty"`
}

// FetchOptions configures a single FetchWorkWithOptions execution, supporting
// fill-missing, targeted field refresh, full refresh, per-library overrides
// (when LibraryID is non-empty), and single-provider retry.
type FetchOptions struct {
	LibraryID      identity.LibraryID
	Mode           string
	Fields         []string
	OnlyProviderID string
	BatchID        string
	DownloadMedia  bool
}

// BatchResult summarizes one Fetch run across one or more works.
type BatchResult struct {
	BatchID        string             `json:"batchId"`
	ProcessedWorks int                `json:"processedWorks"`
	UpdatedWorks   int                `json:"updatedWorks"`
	ConflictsFound int                `json:"conflictsFound"`
	PausedSources  []string           `json:"pausedSources"`
	Challenges     []PendingChallenge `json:"challenges,omitempty"`
	LogLines       []string           `json:"logLines"`
}

type WorkSnapshot struct {
	Title           string   `json:"title"`
	TranslatedTitle string   `json:"translatedTitle"`
	StudioName      string   `json:"studioName"`
	PublisherID     string   `json:"publisherId"`
	SeriesName      string   `json:"seriesName"`
	ReleaseDate     string   `json:"releaseDate"`
	Synopsis        string   `json:"synopsis"`
	CoverAsset      string   `json:"coverAsset"`
	Performers      []string `json:"performers"`
	Tags            []string `json:"tags"`
	HasExtended     bool     `json:"hasExtended,omitempty"`
}

// SiteAuthMode describes whether an individual catalog site inside a provider
// group accepts or requires its own independent credential.
const (
	SiteAuthNone           = "none"
	SiteAuthOptionalCookie = "optional_cookie"
	SiteAuthAPIKey         = "api_key"
)

// SiteSpec describes one individual catalog site inside a provider group, its
// independent credential key (ID), auth requirement, and lightweight probe URL.
type SiteSpec struct {
	ID       string `json:"id"`
	Label    string `json:"label"`
	GroupID  string `json:"groupId"`
	AuthMode string `json:"authMode"`
	ProbeURL string `json:"-"`
}

// SiteStatus holds the latest observed reachability status for one site.
type SiteStatus struct {
	SiteID       string    `json:"siteId"`
	Status       string    `json:"status"` // "ready", "blocked", "waiting_auth", "rate_limited", "not_configured", "error", "unverified"
	LatencyMs    int       `json:"latencyMs,omitempty"`
	NeedsVerify  bool      `json:"needsVerify,omitempty"`
	ChallengeURL string    `json:"challengeUrl,omitempty"`
	LastLookup   string    `json:"lastLookup,omitempty"`
	LastLookupAt time.Time `json:"lastLookupAt,omitzero"`
}

// ProviderCheckResult summarizes a connectivity check for one provider group.
type ProviderCheckResult struct {
	ProviderID string       `json:"providerId"`
	Enabled    bool         `json:"enabled"`
	Status     string       `json:"status"`
	LatencyMs  int          `json:"latencyMs,omitempty"`
	Sites      []SiteStatus `json:"sites,omitempty"`
}

// Engine orchestrates registered metadata providers with TTL caching, lock
// protection, conflict detection, and undoable provenance.
type Engine struct {
	mu           sync.RWMutex
	store        *storage.Store
	providers    map[string]Provider
	credentials  map[string]string // in-memory only; never persisted to media.db, logs, or sync
	endpoints    map[string]string // providerID -> configured custom base URL
	siteStatus   map[string]SiteStatus
	challenges   map[string]PendingChallenge
	waiters      map[string]map[*Continuation]*blockedLookup
	running      map[*Continuation]bool
	skippedSites map[string]bool
	speed        string
	httpClient   *http.Client
	limiter      *HostRateLimiter
	cacheTTL     time.Duration
}

// SiteSpecsByGroup returns a fresh map of group providerID -> ordered individual
// SiteSpec entries.
func SiteSpecsByGroup() map[string][]SiteSpec {
	out := make(map[string][]SiteSpec)
	for _, sp := range catalog().Sites {
		out[sp.GroupID] = append(out[sp.GroupID], sp)
	}
	return out
}

// GroupForSite returns the parent provider group ID for an individual site ID,
// or "" if siteID is not a built-in sub-site.
func GroupForSite(siteID string) string {
	id := strings.TrimSpace(siteID)
	for _, sp := range catalog().Sites {
		if sp.ID == id {
			return sp.GroupID
		}
	}
	return ""
}

// SiteStatuses returns a snapshot of the latest observed status per site ID.
func (e *Engine) SiteStatuses() map[string]SiteStatus {
	e.mu.RLock()
	defer e.mu.RUnlock()
	out := make(map[string]SiteStatus, len(e.siteStatus))
	for k, v := range e.siteStatus {
		out[k] = v
	}
	return out
}

func findSiteSpec(siteID string) (SiteSpec, bool) {
	id := strings.TrimSpace(siteID)
	for _, sp := range catalog().Sites {
		if sp.ID == id {
			return sp, true
		}
	}
	return SiteSpec{}, false
}

// SiteSpecByID returns the built-in SiteSpec for siteID, if registered.
func SiteSpecByID(siteID string) (SiteSpec, bool) {
	return findSiteSpec(siteID)
}

func isValidHTTPURL(raw string) bool {
	u, err := url.Parse(strings.TrimSpace(raw))
	return err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Hostname() != "" && u.User == nil
}

// SetSpeedProfile updates the Fetch engine's pacing profile ("gentle",
// "balanced", or "fast") and adjusts the shared per-host rate limiter immediately.
func (e *Engine) SetSpeedProfile(level string) {
	norm := SpeedBalanced
	switch strings.ToLower(strings.TrimSpace(level)) {
	case SpeedGentle:
		norm = SpeedGentle
	case SpeedFast:
		norm = SpeedFast
	}
	gap, _ := FetchSpeedSpec(norm)
	e.mu.Lock()
	e.speed = norm
	lim := e.limiter
	e.mu.Unlock()
	if lim != nil {
		lim.SetMinGap(gap)
	}
}

// SpeedProfile returns the active speed profile name.
func (e *Engine) SpeedProfile() string {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.speed == "" {
		return SpeedBalanced
	}
	return e.speed
}

// Concurrency returns the maximum number of concurrent work fetches allowed by
// the active speed profile.
func (e *Engine) Concurrency() int {
	_, c := FetchSpeedSpec(e.SpeedProfile())
	return c
}

// RecordChallenge records a pending user-assisted verification challenge for
// siteID and marks the site so automated fetches pause contacting it until the
// user resolves or skips it.
// Inputs: siteID and rawURL (must be http/https; falls back to SiteSpec.ProbeURL).
func (e *Engine) RecordChallenge(siteID, rawURL string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.recordChallengeLocked(siteID, rawURL)
}

// recordChallengeLocked keeps one generation for all outstanding operations on a site.
func (e *Engine) recordChallengeLocked(siteID, rawURL string) {
	sid := strings.TrimSpace(siteID)
	if sid == "" || e.skippedSites[sid] || e.challenges[sid].SiteID != "" {
		return
	}
	sp, hasSpec := findSiteSpec(sid)
	target := strings.TrimSpace(rawURL)
	if !isValidHTTPURL(target) {
		if hasSpec && isValidHTTPURL(sp.ProbeURL) {
			target = sp.ProbeURL
		} else {
			target = ""
		}
	}
	groupID := sp.GroupID
	label := sp.Label
	if groupID == "" {
		groupID = sid
	}
	if label == "" {
		label = sid
	}
	now := time.Now().UTC()
	if e.challenges == nil {
		e.challenges = map[string]PendingChallenge{}
	}
	e.challenges[sid] = PendingChallenge{
		SiteID:     sid,
		GroupID:    groupID,
		Label:      label,
		URL:        target,
		DetectedAt: now,
		Generation: string(identity.NewFileID()),
		LastError:  "verification_required",
	}
	if e.siteStatus == nil {
		e.siteStatus = map[string]SiteStatus{}
	}
	st := e.siteStatus[sid]
	st.SiteID = sid
	st.Status = "blocked"
	st.NeedsVerify = true
	if target != "" {
		st.ChallengeURL = target
	}
	e.siteStatus[sid] = st
}

// PendingChallenges returns a sorted snapshot of all active human-verification
// challenges waiting for user action.
func (e *Engine) PendingChallenges() []PendingChallenge {
	return e.WorkChallenges("")
}

// WorkChallenges lists only sites blocking mediaID, or all pending sites for an empty ID.
func (e *Engine) WorkChallenges(mediaID identity.MediaID) []PendingChallenge {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if len(e.challenges) == 0 {
		return nil
	}
	out := make([]PendingChallenge, 0, len(e.challenges))
	for _, ch := range e.challenges {
		works := map[identity.MediaID]bool{}
		tasks := map[string]bool{}
		for work := range e.waiters[ch.SiteID] {
			if mediaID != "" && mediaID != work.mediaID {
				continue
			}
			works[work.mediaID] = true
			if !tasks[work.taskID] {
				tasks[work.taskID] = true
				ch.TaskIDs = append(ch.TaskIDs, work.taskID)
			}
		}
		if mediaID != "" && len(works) == 0 {
			continue
		}
		sort.Strings(ch.TaskIDs)
		ch.AffectedWorks = len(works)
		out = append(out, ch)
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].DetectedAt.Equal(out[j].DetectedAt) {
			return out[i].DetectedAt.Before(out[j].DetectedAt)
		}
		return out[i].SiteID < out[j].SiteID
	})
	return out
}

// ShouldSkipSite reports whether siteID is currently paused waiting for user
// verification or explicitly skipped by the user.
func (e *Engine) ShouldSkipSite(siteID string) bool {
	sid := strings.TrimSpace(siteID)
	if sid == "" {
		return false
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	if _, ok := e.challenges[sid]; ok {
		return true
	}
	return e.skippedSites[sid]
}

// ResolveChallenge clears the pending challenge and skip flag for siteID and
// resets its (and its parent group's) blocked status to "unverified" so the
// next fetch or probe can retry cleanly.
// Returns: the parent provider group ID (or siteID for standalone providers).
func (e *Engine) ResolveChallenge(ctx context.Context, siteID string) string {
	sid := strings.TrimSpace(siteID)
	if sid == "" {
		return ""
	}
	e.mu.Lock()
	if len(e.waiters[sid]) != 0 {
		e.mu.Unlock()
		return ""
	}
	delete(e.challenges, sid)
	delete(e.skippedSites, sid)
	if e.siteStatus != nil {
		if st, ok := e.siteStatus[sid]; ok {
			st.Status = "unverified"
			st.NeedsVerify = false
			st.ChallengeURL = ""
			e.siteStatus[sid] = st
		}
	}
	e.mu.Unlock()
	groupID := GroupForSite(sid)
	if groupID == "" {
		groupID = sid
	}
	if e.store != nil && ctx != nil {
		if provs, err := e.store.ListFetchProviders(ctx); err == nil {
			for _, p := range provs {
				if (p.ProviderID == sid || p.ProviderID == groupID) && p.Enabled && p.HealthStatus == "blocked" {
					_ = e.store.RecordFetchHealth(ctx, p, "unverified", p.LastLatencyMs, "")
				}
			}
		}
	}
	return groupID
}

// SkipChallenge dismisses the pending challenge prompt for siteID and keeps
// the site skipped until the user manually resolves it, saves a credential, or
// checks connections.
func (e *Engine) SkipChallenge(siteID string) {
	sid := strings.TrimSpace(siteID)
	if sid == "" {
		return
	}
	e.mu.Lock()
	for work := range e.waiters[sid] {
		e.detachLocked(sid, work)
	}
	e.clearChallengeLocked(sid)
	if e.skippedSites == nil {
		e.skippedSites = map[string]bool{}
	}
	e.skippedSites[sid] = true
	e.mu.Unlock()
}

// ClearSkippedSite lifts one explicit skip without satisfying a pending verification request.
func (e *Engine) ClearSkippedSite(id string) {
	e.mu.Lock()
	delete(e.skippedSites, id)
	e.mu.Unlock()
}

// ClearSkippedSites clears temporary user-skipped site flags (called when the
// user runs an explicit connectivity check).
func (e *Engine) ClearSkippedSites() {
	e.mu.Lock()
	e.skippedSites = map[string]bool{}
	e.mu.Unlock()
}

// HasEnabledOnlineProvider reports whether at least one enabled, non-local
// provider for libraryID can currently accept requests (not paused,
// rate-limited, waiting_auth, or completely blocked/challenged).
func (e *Engine) HasEnabledOnlineProvider(ctx context.Context, libraryID identity.LibraryID) (bool, error) {
	recs, err := e.effectiveProviders(ctx, libraryID)
	if err != nil {
		return false, err
	}
	sitesByGroup := SiteSpecsByGroup()
	for _, r := range recs {
		if !r.Enabled || r.ProviderID == "local" || r.AccessMode == "local" {
			continue
		}
		switch r.HealthStatus {
		case "paused", "rate_limited", "waiting_auth":
			continue
		}
		if sites := sitesByGroup[r.ProviderID]; len(sites) > 0 {
			anyAvail := false
			for _, sp := range sites {
				if !e.ShouldSkipSite(sp.ID) {
					if sp.AuthMode == SiteAuthAPIKey && strings.TrimSpace(e.Credential(sp.ID)) == "" {
						continue
					}
					anyAvail = true
					break
				}
			}
			if anyAvail && r.HealthStatus != "blocked" {
				return true, nil
			}
			continue
		}
		if r.HealthStatus != "blocked" && !e.ShouldSkipSite(r.ProviderID) {
			return true, nil
		}
	}
	return false, nil
}

// FilterUncachedMediaIDs returns the subset of ids that still have at least one
// enabled, healthy, namespace-matching provider without a live fetch_cache
// entry (so background auto-fetch avoids creating empty tasks for cached works).
func (e *Engine) FilterUncachedMediaIDs(ctx context.Context, libraryID identity.LibraryID, ids []identity.MediaID) []identity.MediaID {
	if len(ids) == 0 {
		return nil
	}
	recs, err := e.effectiveProviders(ctx, libraryID)
	if err != nil {
		return ids
	}
	var active []Provider
	for _, r := range recs {
		if !r.Enabled || r.ProviderID == "local" || r.AccessMode == "local" {
			continue
		}
		switch r.HealthStatus {
		case "paused", "rate_limited", "waiting_auth", "blocked":
			continue
		}
		if e.ShouldSkipSite(r.ProviderID) {
			continue
		}
		e.mu.RLock()
		p, ok := e.providers[r.ProviderID]
		e.mu.RUnlock()
		if ok {
			active = append(active, p)
		}
	}
	if len(active) == 0 {
		return nil
	}
	works, err := e.store.ListWorksByIDs(ctx, ids)
	if err != nil {
		return ids
	}
	out := make([]identity.MediaID, 0, len(ids))
	for _, mid := range ids {
		if ctx.Err() != nil {
			break
		}
		w, ok := works[mid]
		if !ok || w.Namespace == identity.NamespaceLocal || strings.TrimSpace(w.Code) == "" {
			continue
		}
		needsFetch := false
		for _, p := range active {
			if !p.SupportsNamespace(w.Namespace) {
				continue
			}
			cacheKey := fmt.Sprintf("%s:%s:%s", mid, p.ID(), p.Version())
			if cached, hit, _ := e.store.GetFetchCache(ctx, cacheKey); !hit || !usableCache(p, cached) {
				needsFetch = true
				break
			}
		}
		if needsFetch {
			out = append(out, mid)
		}
	}
	return out
}

func (e *Engine) effectiveProviders(ctx context.Context, libraryID identity.LibraryID) ([]storage.FetchProviderRecord, error) {
	globalRecs, err := e.store.ListFetchProviders(ctx)
	if err != nil {
		return nil, err
	}
	recs := make([]storage.FetchProviderRecord, len(globalRecs))
	copy(recs, globalRecs)
	if libraryID != "" {
		if lib, lerr := e.store.GetLibrary(ctx, libraryID); lerr == nil &&
			strings.EqualFold(strings.TrimSpace(lib.FetchSourceScope), FetchSourceScopeCustom) {
			if overrides, oerr := e.store.ListLibraryFetchProviders(ctx, libraryID); oerr == nil && len(overrides) > 0 {
				ovByID := make(map[string]storage.LibraryFetchProvider, len(overrides))
				for _, ov := range overrides {
					ovByID[ov.ProviderID] = ov
				}
				for i := range recs {
					if ov, ok := ovByID[recs[i].ProviderID]; ok {
						recs[i].Enabled = ov.Enabled
						recs[i].Priority = ov.Priority
					}
				}
				sort.SliceStable(recs, func(i, j int) bool {
					if recs[i].Priority != recs[j].Priority {
						return recs[i].Priority < recs[j].Priority
					}
					return recs[i].ProviderID < recs[j].ProviderID
				})
			}
		}
	}
	return recs, nil
}

// RecordSiteOutcome records an actual lookup separately from connectivity probes.
func (e *Engine) RecordSiteOutcome(siteID string, latencyMs int, err error) {
	e.recordLookup(siteID, latencyMs, err, true)
}

// recordLookup optionally publishes an untracked adapter's challenge immediately.
func (e *Engine) recordLookup(siteID string, latencyMs int, err error, publish bool) {
	if siteID == "" || errors.Is(err, ErrNamespaceSkip) {
		return
	}
	status := "ready"
	needsVerify := false
	chalURL := ""
	switch {
	case err == nil, errors.Is(err, ErrNotFound):
		status = "ready"
	case errors.Is(err, ErrMissingCredential):
		status = "not_configured"
	case errors.Is(err, ErrUnauthorized):
		sp, hasSpec := findSiteSpec(siteID)
		if (hasSpec && sp.AuthMode == SiteAuthAPIKey) || strings.TrimSpace(e.Credential(siteID)) != "" {
			status = "waiting_auth"
		} else {
			status = "blocked"
		}
	case errors.Is(err, ErrAccessBlocked):
		status = "blocked"
		var ce *ChallengeError
		if errors.As(err, &ce) && ce.IsChallenge {
			needsVerify = true
			if isValidHTTPURL(ce.URL) {
				chalURL = ce.URL
			}
		}
	case errors.Is(err, ErrRateLimited):
		status = "rate_limited"
	default:
		status = "error"
	}
	e.mu.Lock()
	if e.siteStatus == nil {
		e.siteStatus = map[string]SiteStatus{}
	}
	e.siteStatus[siteID] = SiteStatus{
		SiteID:       siteID,
		Status:       status,
		LatencyMs:    latencyMs,
		NeedsVerify:  needsVerify,
		ChallengeURL: chalURL,
		LastLookup:   lookupStatus(err),
		LastLookupAt: time.Now().UTC(),
	}
	e.mu.Unlock()
	if needsVerify && publish {
		e.RecordChallenge(siteID, chalURL)
	}
}

// NewEngine seeds host defaults and installs adapters for a single node.
// Side effects: writes missing provider rows, without initiating remote requests.
func NewEngine(ctx context.Context, store *storage.Store) (*Engine, error) {
	if err := store.SeedFetchProviders(ctx, DefaultProviders()); err != nil {
		return nil, err
	}
	cli := NewSafeHTTPClient(10 * time.Second)
	lim := NewHostRateLimiter(750 * time.Millisecond)
	e := &Engine{
		store:        store,
		providers:    map[string]Provider{},
		credentials:  map[string]string{},
		endpoints:    map[string]string{},
		siteStatus:   map[string]SiteStatus{},
		challenges:   map[string]PendingChallenge{},
		waiters:      map[string]map[*Continuation]*blockedLookup{},
		running:      map[*Continuation]bool{},
		skippedSites: map[string]bool{},
		speed:        SpeedBalanced,
		httpClient:   cli,
		limiter:      lim,
		cacheTTL:     24 * time.Hour,
	}

	e.Register(LocalSidecarProvider{})
	if register := catalog().Register; register != nil {
		register(e, cli, lim)
	}
	e.Register(&JSONCatalogProvider{
		ProviderID: "custom",
		Ver:        "1",
		BaseURLFn:  func() string { return e.Endpoint("custom") },
		APIKeyFn:   func() string { return e.Credential("custom") },
		Client:     cli,
		Limiter:    lim,
	})
	_ = e.SyncCustomEndpoints(ctx)
	e.clearStaleWaitingAuth(ctx)
	return e, nil
}

// clearStaleWaitingAuth resets old authentication flags for groups with public sources.
func (e *Engine) clearStaleWaitingAuth(ctx context.Context) {
	recs, err := e.store.ListFetchProviders(ctx)
	if err != nil {
		return
	}
	for _, r := range recs {
		if r.HealthStatus != "waiting_auth" {
			continue
		}
		if r.AccessMode != "api_key" || HasPublicFallback(r.ProviderID) {
			next := "unverified"
			if !r.Enabled {
				next = "disabled"
			}
			_ = e.store.RecordFetchHealth(ctx, r, next, r.LastLatencyMs, "")
		}
	}
}

// SetHTTPClient overrides the HTTP client used for cover/avatar downloads and
// custom endpoints (primarily for deterministic httptest contract tests).
func (e *Engine) SetHTTPClient(cli *http.Client) {
	if cli == nil {
		return
	}
	e.mu.Lock()
	e.httpClient = cli
	e.mu.Unlock()
}

// SetEndpoint sets the active base URL for a configurable/custom provider.
func (e *Engine) SetEndpoint(providerID, baseURL string) {
	e.mu.Lock()
	old := e.endpoints[providerID]
	if strings.TrimSpace(baseURL) == "" {
		delete(e.endpoints, providerID)
	} else {
		e.endpoints[providerID] = strings.TrimSpace(baseURL)
	}
	e.mu.Unlock()
	if old != strings.TrimSpace(baseURL) {
		e.DropProvider(providerID, "")
	}
}

// Endpoint returns the configured base URL for providerID, or empty if unset.
func (e *Engine) Endpoint(providerID string) string {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.endpoints[providerID]
}

// SyncCustomEndpoints loads endpoint_url rows from fetch_providers and ensures
// every user-added custom provider has a live JSONCatalogProvider registered.
func (e *Engine) SyncCustomEndpoints(ctx context.Context) error {
	recs, err := e.store.ListFetchProviders(ctx)
	if err != nil {
		return err
	}
	e.mu.Lock()
	cli := e.httpClient
	lim := e.limiter
	for _, r := range recs {
		if strings.TrimSpace(r.EndpointURL) != "" {
			e.endpoints[r.ProviderID] = strings.TrimSpace(r.EndpointURL)
		} else {
			delete(e.endpoints, r.ProviderID)
		}
		if r.Category == "custom" {
			if _, ok := e.providers[r.ProviderID]; !ok {
				pid := r.ProviderID
				e.providers[pid] = &JSONCatalogProvider{
					ProviderID: pid,
					Ver:        "1",
					BaseURLFn:  func() string { return e.Endpoint(pid) },
					APIKeyFn:   func() string { return e.Credential(pid) },
					Client:     cli,
					Limiter:    lim,
				}
			}
		}
	}
	e.mu.Unlock()
	return nil
}

// SetCredential stores an in-memory API key or cookie for providerID.
// Notes: credentials are never written to media.db, logs, exports, or peer sync.
func (e *Engine) SetCredential(providerID, secret string) {
	e.mu.Lock()
	if strings.TrimSpace(secret) == "" {
		delete(e.credentials, providerID)
	} else {
		e.credentials[providerID] = secret
	}
	e.mu.Unlock()
}

// Credential returns the in-memory credential for providerID (empty if unset).
func (e *Engine) Credential(providerID string) string {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.credentials[providerID]
}

// IsRegistered reports whether a concrete adapter is registered for providerID.
func (e *Engine) IsRegistered(providerID string) bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	_, ok := e.providers[providerID]
	return ok
}

// Register binds a concrete Provider adapter by its ID.
func (e *Engine) Register(p Provider) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.providers[p.ID()] = p
}

// CheckProviders performs lightweight, bounded-concurrency connectivity probes
// against every currently enabled metadata provider (respecting per-library
// custom scope when libraryID is non-empty), records per-site status in memory,
// and persists the aggregated health status on fetch_providers. Disabled groups
// and unconfigured API-key/cookie-required sites emit zero outbound traffic.
func (e *Engine) CheckProviders(ctx context.Context, libraryID identity.LibraryID) ([]ProviderCheckResult, error) {
	e.ClearSkippedSites()
	globalRecs, err := e.store.ListFetchProviders(ctx)
	if err != nil {
		return nil, err
	}
	enabledByID := make(map[string]bool, len(globalRecs))
	globalByID := make(map[string]storage.FetchProviderRecord, len(globalRecs))
	for _, r := range globalRecs {
		enabledByID[r.ProviderID] = r.Enabled
		globalByID[r.ProviderID] = r
	}
	if libraryID != "" {
		if lib, lerr := e.store.GetLibrary(ctx, libraryID); lerr == nil &&
			strings.EqualFold(strings.TrimSpace(lib.FetchSourceScope), FetchSourceScopeCustom) {
			if overrides, oerr := e.store.ListLibraryFetchProviders(ctx, libraryID); oerr == nil && len(overrides) > 0 {
				for _, ov := range overrides {
					enabledByID[ov.ProviderID] = ov.Enabled
				}
			}
		}
	}

	e.mu.RLock()
	baseCli := e.httpClient
	e.mu.RUnlock()
	if baseCli == nil {
		baseCli = NewSafeHTTPClient(5 * time.Second)
	}
	probeCli := &http.Client{
		Transport:     baseCli.Transport,
		CheckRedirect: baseCli.CheckRedirect,
		Timeout:       5 * time.Second,
	}

	sitesByGroup := SiteSpecsByGroup()
	results := make([]ProviderCheckResult, len(globalRecs))
	sem := make(chan struct{}, 6)
	var wg sync.WaitGroup

	for i, rec := range globalRecs {
		en := enabledByID[rec.ProviderID]
		if !en {
			results[i] = ProviderCheckResult{ProviderID: rec.ProviderID, Enabled: false, Status: "disabled"}
			continue
		}
		if rec.ProviderID == "local" || rec.AccessMode == "local" {
			results[i] = ProviderCheckResult{ProviderID: rec.ProviderID, Enabled: true, Status: "ready"}
			_ = e.store.RecordFetchHealth(ctx, rec, "ready", 0, "")
			continue
		}
		wg.Add(1)
		go func(idx int, gr storage.FetchProviderRecord) {
			defer wg.Done()
			var siteResults []SiteStatus
			if specs := sitesByGroup[gr.ProviderID]; len(specs) > 0 {
				siteResults = make([]SiteStatus, len(specs))
				var swg sync.WaitGroup
				for j, sp := range specs {
					swg.Add(1)
					go func(sj int, spec SiteSpec) {
						defer swg.Done()
						select {
						case sem <- struct{}{}:
							defer func() { <-sem }()
						case <-ctx.Done():
							siteResults[sj] = SiteStatus{SiteID: spec.ID, Status: "error"}
							return
						}
						st := e.probeSite(ctx, probeCli, spec)
						e.mu.Lock()
						if st.Status == "ready" && len(e.waiters[spec.ID]) == 0 && !e.challenges[spec.ID].Rechecking {
							e.clearChallengeLocked(spec.ID)
						}
						if e.siteStatus == nil {
							e.siteStatus = map[string]SiteStatus{}
						}
						st.LastLookup, st.LastLookupAt = e.siteStatus[spec.ID].LastLookup, e.siteStatus[spec.ID].LastLookupAt
						siteResults[sj] = st
						e.siteStatus[spec.ID] = st
						e.mu.Unlock()
					}(j, sp)
				}
				swg.Wait()
			} else {
				// Custom or single-endpoint provider.
				select {
				case sem <- struct{}{}:
					ep := strings.TrimSpace(e.Endpoint(gr.ProviderID))
					if ep == "" {
						siteResults = []SiteStatus{{SiteID: gr.ProviderID, Status: "not_configured"}}
					} else {
						spec := SiteSpec{ID: gr.ProviderID, GroupID: gr.ProviderID, AuthMode: SiteAuthAPIKey, ProbeURL: ep}
						if e.Credential(gr.ProviderID) == "" {
							// Custom JSON endpoints may be public on a user's LAN.
							spec.AuthMode = SiteAuthNone
						}
						st := e.probeSite(ctx, probeCli, spec)
						e.mu.Lock()
						if e.siteStatus == nil {
							e.siteStatus = map[string]SiteStatus{}
						}
						st.LastLookup, st.LastLookupAt = e.siteStatus[gr.ProviderID].LastLookup, e.siteStatus[gr.ProviderID].LastLookupAt
						siteResults = []SiteStatus{st}
						e.siteStatus[gr.ProviderID] = st
						e.mu.Unlock()
					}
					<-sem
				case <-ctx.Done():
					siteResults = []SiteStatus{{SiteID: gr.ProviderID, Status: "error"}}
				}
			}
			groupStatus, bestLat := AggregateSiteStatuses(siteResults)
			lastErr := ""
			if groupStatus != "ready" {
				lastErr = "fetch: probe " + groupStatus
			}
			if ctx.Err() == nil {
				orig := globalByID[gr.ProviderID]
				_ = e.store.RecordFetchHealth(ctx, orig, groupStatus, bestLat, lastErr)
			}
			results[idx] = ProviderCheckResult{
				ProviderID: gr.ProviderID,
				Enabled:    true,
				Status:     groupStatus,
				LatencyMs:  bestLat,
				Sites:      siteResults,
			}
		}(i, rec)
	}
	wg.Wait()
	return results, ctx.Err()
}

// probeSite checks host-specific authentication and response conventions.
func (e *Engine) probeSite(ctx context.Context, cli *http.Client, spec SiteSpec) SiteStatus {
	if probe := catalog().Probe; probe != nil {
		return probe(e, ctx, cli, spec)
	}
	return SiteStatus{SiteID: spec.ID, Status: "unverified"}
}
func AggregateSiteStatuses(sites []SiteStatus) (status string, bestLatency int) {
	if len(sites) == 0 {
		return "unverified", 0
	}
	var hasReady, hasAuth, hasRate, hasBlocked, hasErr, hasUnconf bool
	for _, st := range sites {
		switch st.Status {
		case "ready":
			hasReady = true
			if bestLatency == 0 || (st.LatencyMs > 0 && st.LatencyMs < bestLatency) {
				bestLatency = st.LatencyMs
			}
		case "waiting_auth":
			hasAuth = true
		case "rate_limited":
			hasRate = true
		case "blocked":
			hasBlocked = true
		case "not_configured":
			hasUnconf = true
		case "error":
			hasErr = true
		}
	}
	switch {
	case hasReady:
		return "ready", bestLatency
	case hasAuth:
		return "waiting_auth", bestLatency
	case hasRate:
		return "rate_limited", bestLatency
	case hasBlocked:
		return "blocked", bestLatency
	case hasErr:
		return "error", bestLatency
	case hasUnconf:
		return "waiting_auth", bestLatency
	default:
		return "unverified", bestLatency
	}
}

// FetchWork queries all enabled, matching providers for mediaID in priority
// order, merges non-conflicting fields while respecting field_locks, routes
// provider disagreements to review_items, downloads missing covers/avatars,
// and records provenance for undo.
func (e *Engine) FetchWork(ctx context.Context, mediaID identity.MediaID, mode, batchID string) (updated bool, conflict bool, logs []string, err error) {
	return e.FetchWorkWithOptions(ctx, mediaID, FetchOptions{
		Mode:          mode,
		BatchID:       batchID,
		DownloadMedia: true,
	})
}

// FetchWorkWithOptions runs Fetch for mediaID using explicit refresh mode,
// optional per-library source/field-priority overrides and default fetch_mode
// (when opts.LibraryID is set), optional targeted field list (ModeFields), and
// optional single-provider retry (OnlyProviderID, bypassing cached misses/hits
// and paused health status for that provider).
func (e *Engine) FetchWorkWithOptions(ctx context.Context, mediaID identity.MediaID, opts FetchOptions) (updated bool, conflict bool, logs []string, err error) {
	return e.fetchWork(ctx, mediaID, opts, &Continuation{engine: e, mediaID: mediaID})
}

// fetchWork collects results once and applies a single merge after any verification waits.
func (e *Engine) fetchWork(ctx context.Context, mediaID identity.MediaID, opts FetchOptions, work *Continuation) (updated bool, conflict bool, logs []string, err error) {
	if err := ctx.Err(); err != nil {
		return false, false, nil, err
	}
	batchID := opts.BatchID
	if batchID == "" {
		batchID = string(identity.NewFileID())
	}
	mode := strings.TrimSpace(opts.Mode)
	useCustomLibScope := false
	if opts.LibraryID != "" {
		if lib, lerr := e.store.GetLibrary(ctx, opts.LibraryID); lerr == nil {
			if mode == "" && strings.TrimSpace(lib.FetchMode) != "" {
				mode = strings.TrimSpace(lib.FetchMode)
			}
			useCustomLibScope = strings.EqualFold(strings.TrimSpace(lib.FetchSourceScope), FetchSourceScopeCustom)
		}
	}
	if mode == "" {
		mode = ModeFillMissing
	}
	targetFields := map[string]bool{}
	for _, f := range opts.Fields {
		if cf := strings.TrimSpace(storage.CanonicalFieldLockName(f)); cf != "" {
			targetFields[cf] = true
		}
	}
	fieldAllowed := func(field string) bool {
		if mode != ModeFields || len(targetFields) == 0 {
			return true
		}
		return targetFields[storage.CanonicalFieldLockName(field)]
	}
	w, err := e.store.GetWork(ctx, mediaID)
	if err != nil {
		return false, false, nil, err
	}
	rel, err := e.store.GetWorkRelations(ctx, mediaID)
	if err != nil {
		return false, false, nil, err
	}
	locksList, err := e.store.ListFieldLocks(ctx, mediaID)
	if err != nil {
		return false, false, nil, err
	}
	locked := map[string]bool{}
	for _, f := range locksList {
		locked[f] = true
		if cf := storage.CanonicalFieldLockName(f); cf != "" {
			locked[cf] = true
		}
	}
	files, _ := e.store.ListMediaFiles(ctx, mediaID)
	var filePath, rootPath string
	var primaryLibID identity.LibraryID
	for _, mf := range files {
		if primaryLibID == "" {
			primaryLibID = mf.LibraryID
		}
		if mf.Available {
			if opts.LibraryID != "" && mf.LibraryID == opts.LibraryID {
				rootPath = mf.RootPath
				filePath = mf.RootPath + "/" + mf.RelPath
				primaryLibID = mf.LibraryID
				break
			}
			if filePath == "" {
				rootPath = mf.RootPath
				filePath = mf.RootPath + "/" + mf.RelPath
				primaryLibID = mf.LibraryID
			}
		}
	}

	globalRecs, err := e.store.ListFetchProviders(ctx)
	if err != nil {
		return false, false, nil, err
	}
	globalByID := make(map[string]storage.FetchProviderRecord, len(globalRecs))
	recs := make([]storage.FetchProviderRecord, len(globalRecs))
	for i, r := range globalRecs {
		globalByID[r.ProviderID] = r
		recs[i] = r
	}
	if useCustomLibScope {
		if overrides, oerr := e.store.ListLibraryFetchProviders(ctx, opts.LibraryID); oerr == nil && len(overrides) > 0 {
			ovByID := make(map[string]storage.LibraryFetchProvider, len(overrides))
			for _, ov := range overrides {
				ovByID[ov.ProviderID] = ov
			}
			for i := range recs {
				if ov, ok := ovByID[recs[i].ProviderID]; ok {
					recs[i].Enabled = ov.Enabled
					recs[i].Priority = ov.Priority
				}
			}
			sort.SliceStable(recs, func(i, j int) bool {
				if recs[i].Priority != recs[j].Priority {
					return recs[i].Priority < recs[j].Priority
				}
				return recs[i].ProviderID < recs[j].ProviderID
			})
		}
	}

	perfs := make([]string, 0, len(rel.Performers))
	for _, p := range rel.Performers {
		if nm := strings.TrimSpace(p.Name); nm != "" {
			perfs = append(perfs, nm)
		}
	}
	q := LookupQuery{
		MediaID:    mediaID,
		Namespace:  w.Namespace,
		Code:       w.Code,
		FilePath:   filePath,
		RootPath:   rootPath,
		Performers: perfs,
	}

	var candidates []Candidate
	if work.resuming {
		candidates = work.candidates
		recs = nil
		logs = append(logs, work.logs...)
	}
	for _, rec := range recs {
		work.incomplete = false
		if err := ctx.Err(); err != nil {
			return false, false, logs, err
		}
		if opts.OnlyProviderID != "" {
			if rec.ProviderID != opts.OnlyProviderID {
				continue
			}
		} else {
			if !rec.Enabled {
				continue
			}
			switch rec.HealthStatus {
			case "paused", "rate_limited", "waiting_auth":
				work.issues = append(work.issues, rec.ProviderID)
				logs = append(logs, fmt.Sprintf("[fetch] %s %s skipped (%s)", w.Code, rec.ProviderID, rec.HealthStatus))
				continue
			case "blocked":
				if len(SiteSpecsByGroup()[rec.ProviderID]) == 0 && !e.ShouldSkipSite(rec.ProviderID) {
					work.issues = append(work.issues, rec.ProviderID)
					logs = append(logs, fmt.Sprintf("[fetch] %s %s skipped (blocked)", w.Code, rec.ProviderID))
					continue
				}
			}
		}
		e.mu.RLock()
		prov, ok := e.providers[rec.ProviderID]
		disabled := work.disabled[rec.ProviderID]
		e.mu.RUnlock()
		if !ok || disabled {
			continue
		}
		if !prov.SupportsNamespace(w.Namespace) {
			logs = append(logs, fmt.Sprintf("[fetch] %s %s skipped (namespace mismatch)", w.Code, rec.ProviderID))
			continue
		}

		cacheKey := fmt.Sprintf("%s:%s:%s", mediaID, prov.ID(), prov.Version())
		if mode != ModeFullRefresh && opts.OnlyProviderID == "" {
			if cached, hit, _ := e.store.GetFetchCache(ctx, cacheKey); hit && usableCache(prov, cached) {
				if cached.Status == "ok" {
					var c Candidate
					if json.Unmarshal([]byte(cached.PayloadJSON), &c) == nil {
						candidates = append(candidates, c)
						logs = append(logs, fmt.Sprintf("[fetch] %s %s cache hit", w.Code, rec.ProviderID))
					}
				}
				continue
			}
		}

		start := time.Now()
		var cand Candidate
		var lookupErr error
		if chain, ok := prov.(*ChainProvider); ok {
			cand, lookupErr = chain.lookup(ctx, q, work)
		} else if work.blocked(prov, prov, q) {
			logs = append(logs, fmt.Sprintf("[fetch] %s %s skipped (waiting_verification)", w.Code, rec.ProviderID))
			continue
		} else {
			cand, lookupErr = prov.Lookup(ctx, q)
			work.outcome(prov, prov, q, int(time.Since(start).Milliseconds()), lookupErr)
		}
		latMs := int(time.Since(start).Milliseconds())
		e.mu.RLock()
		disabled = work.disabled[rec.ProviderID]
		e.mu.RUnlock()
		if disabled {
			continue
		}

		globalRec := globalByID[rec.ProviderID]
		if lookupErr != nil {
			// Only abort the whole work when the caller's context was cancelled
			// or expired; a single upstream HTTP client timeout must not prevent
			// remaining providers from running.
			if cerr := ctx.Err(); cerr != nil {
				return false, false, logs, cerr
			}
			if work.waitingForLogin(rec.ProviderID) {
				logs = append(logs, fmt.Sprintf("[fetch] %s %s awaiting site login", w.Code, rec.ProviderID))
				continue
			}
			if !errors.Is(lookupErr, ErrNamespaceSkip) && !errors.Is(lookupErr, ErrNotFound) && lookupStatus(lookupErr) != "verification_required" {
				work.issues = append(work.issues, rec.ProviderID)
			}
			switch {
			case errors.Is(lookupErr, ErrNamespaceSkip):
				logs = append(logs, fmt.Sprintf("[fetch] %s %s skipped (namespace)", w.Code, rec.ProviderID))
			case errors.Is(lookupErr, ErrNotFound):
				if globalRec.HealthStatus == "unverified" {
					_ = e.store.RecordFetchHealth(ctx, globalRec, "ready", latMs, "")
				}
				if !work.incomplete {
					_ = e.store.PutFetchCache(ctx, storage.FetchCacheEntry{
						CacheKey: cacheKey, MediaID: mediaID, ProviderID: prov.ID(),
						ProviderVersion: prov.Version(), Status: "missing", PayloadJSON: `{"complete":true}`,
					}, 6*time.Hour)
				}
				logs = append(logs, fmt.Sprintf("[fetch] %s %s no match", w.Code, rec.ProviderID))
			case errors.Is(lookupErr, ErrUnauthorized):
				if globalRec.AccessMode == "api_key" || strings.TrimSpace(e.Credential(rec.ProviderID)) != "" {
					_ = e.store.RecordFetchHealth(ctx, globalRec, "waiting_auth", latMs, ErrUnauthorized.Error())
					logs = append(logs, fmt.Sprintf("[fetch] %s %s paused: authorization required", w.Code, rec.ProviderID))
				} else {
					_ = e.store.RecordFetchHealth(ctx, globalRec, "blocked", latMs, ErrUnauthorized.Error())
					logs = append(logs, fmt.Sprintf("[fetch] %s %s blocked: unauthorized without credentials", w.Code, rec.ProviderID))
				}
			case errors.Is(lookupErr, ErrAccessBlocked):
				var ce *ChallengeError
				if !errors.As(lookupErr, &ce) || !ce.IsChallenge {
					_ = e.store.RecordFetchHealth(ctx, globalRec, "blocked", latMs, ErrAccessBlocked.Error())
				}
				logs = append(logs, fmt.Sprintf("[fetch] %s %s access blocked or verification required", w.Code, rec.ProviderID))
			case errors.Is(lookupErr, ErrRateLimited):
				_ = e.store.RecordFetchHealth(ctx, globalRec, "rate_limited", latMs, ErrRateLimited.Error())
				logs = append(logs, fmt.Sprintf("[fetch] %s %s rate limited; other sources continue", w.Code, rec.ProviderID))
			case errors.Is(lookupErr, ErrLayoutChanged):
				_ = e.store.RecordFetchHealth(ctx, globalRec, "paused", latMs, ErrLayoutChanged.Error())
				logs = append(logs, fmt.Sprintf("[fetch] %s %s paused: unexpected structure", w.Code, rec.ProviderID))
			default:
				if globalRec.HealthStatus == "unverified" {
					_ = e.store.RecordFetchHealth(ctx, globalRec, "error", latMs, "fetch: network error")
				}
				logs = append(logs, fmt.Sprintf("[fetch] %s %s transient error", w.Code, rec.ProviderID))
			}
			continue
		}

		_ = e.store.RecordFetchHealth(ctx, globalRec, "ready", latMs, "")
		if !work.partial[prov.ID()] && !(work.incomplete && mode == ModeFields) {
			e.cacheCandidate(ctx, mediaID, prov, cand)
		}
		candidates = append(candidates, cand)
		if len(q.Performers) == 0 && len(cand.Performers) > 0 {
			q.Performers = append([]string(nil), cand.Performers...)
		}
		logs = append(logs, fmt.Sprintf("[fetch] %s %s ok", w.Code, rec.ProviderID))
	}

	if !work.resuming && len(work.requests) != 0 && work.taskID != "" {
		work.opts.Mode = mode
		work.candidates = candidates
		work.targets = targetFields
		work.locked = locked
		work.current = CurrentFieldMap(w, rel)
		work.current["cover"] = w.CoverAsset
		work.reviewed = w.ReviewState == "reviewed"
		for _, rec := range recs {
			work.order = append(work.order, rec.ProviderID)
		}
		if work.park() {
			return false, false, logs, nil
		}
	}
	if len(candidates) == 0 {
		return false, false, logs, nil
	}

	// Only ask about values this operation can change. Even a previously decided
	// disagreement must still block automatic selection of either proposal.
	reviewed := w.ReviewState == "reviewed"
	overwriteAllowed := (mode == ModeFullRefresh || mode == ModeFields) && !reviewed
	current := CurrentFieldMap(w, rel)
	conflictFields := slices.DeleteFunc(DetectConflicts(candidates, locked), func(field string) bool {
		return !fieldAllowed(field) || !overwriteAllowed && strings.TrimSpace(current[field]) != ""
	})
	if len(conflictFields) > 0 {
		revCands := make([]storage.ReviewCandidate, 0, len(candidates)+1)
		revCands = append(revCands, storage.ReviewCandidate{
			Source:     "Current",
			Confidence: 1.0,
			Fields:     current,
		})
		for _, c := range candidates {
			revCands = append(revCands, storage.ReviewCandidate{
				Source:     c.ProviderID,
				Confidence: c.Confidence,
				Fields:     c.FieldMap(),
			})
		}
		reviewLibID := opts.LibraryID
		if reviewLibID == "" {
			reviewLibID = primaryLibID
		}
		conflict, err = e.store.QueueFetchReview(ctx, mediaID, reviewLibID, conflictFields, revCands)
		if err != nil {
			return false, false, logs, err
		}
	}

	// Merge non-conflicting fields in priority order, strictly respecting locks.
	conflictSet := map[string]bool{}
	for _, f := range conflictFields {
		conflictSet[f] = true
	}

	prevSnap := SnapshotWork(w, rel)
	upd := storage.WorkMetadataUpdate{
		MediaID:   mediaID,
		Namespace: w.Namespace,
		Code:      w.Code,
		Source:    storage.SourceFetch,
	}
	var applied []string
	winProvider := candidates[0].ProviderID

	rawFieldPriorities, _ := e.store.ListFetchFieldPriorities(ctx)
	fieldPriorities := make(map[string][]string, len(rawFieldPriorities))
	for k, v := range rawFieldPriorities {
		fieldPriorities[storage.CanonicalFieldLockName(k)] = v
	}
	if useCustomLibScope {
		if libFP, fperr := e.store.ListLibraryFetchFieldPriorities(ctx, opts.LibraryID); fperr == nil {
			for k, v := range libFP {
				fieldPriorities[storage.CanonicalFieldLockName(k)] = v
			}
		}
	}
	orderedForField := func(field string) []Candidate {
		canon := storage.CanonicalFieldLockName(field)
		prefs := fieldPriorities[canon]
		if len(prefs) == 0 {
			return candidates
		}
		rank := make(map[string]int, len(prefs))
		for i, pid := range prefs {
			rank[pid] = i
		}
		cp := append([]Candidate(nil), candidates...)
		sort.SliceStable(cp, func(i, j int) bool {
			ri, oki := rank[cp[i].ProviderID]
			rj, okj := rank[cp[j].ProviderID]
			if oki && okj {
				return ri < rj
			}
			return oki
		})
		return cp
	}

	pickStr := func(field, cur string, get func(Candidate) string) string {
		canon := storage.CanonicalFieldLockName(field)
		if !fieldAllowed(canon) || locked[field] || locked[canon] || conflictSet[field] || conflictSet[canon] {
			return ""
		}
		if !overwriteAllowed && strings.TrimSpace(cur) != "" {
			return ""
		}
		for _, c := range orderedForField(canon) {
			if v := strings.TrimSpace(get(c)); v != "" && v != cur {
				applied = append(applied, canon)
				return v
			}
		}
		return ""
	}

	upd.Title = pickStr("title", w.Title, func(c Candidate) string { return c.Title })
	upd.StudioName = pickStr("studio", rel.StudioName, func(c Candidate) string { return c.Studio })
	upd.SeriesName = pickStr("series", rel.SeriesName, func(c Candidate) string { return c.Series })
	upd.ReleaseDate = pickStr("release_date", w.ReleaseDate, func(c Candidate) string { return c.ReleaseDate })
	upd.Synopsis = pickStr("synopsis", w.Synopsis, func(c Candidate) string { return c.Synopsis })

	if fieldAllowed("performers") && !locked["performers"] && !conflictSet["performers"] && (overwriteAllowed || len(rel.Performers) == 0) {
		for _, c := range orderedForField("performers") {
			if c.ProviderID == catalog().PortraitGroup && c.Title == "" && len(c.PerformerAvatars) > 0 && len(rel.Performers) > 0 {
				continue
			}
			if len(c.Performers) > 0 {
				upd.Performers = c.Performers
				upd.ReplacePerfs = overwriteAllowed
				applied = append(applied, "performers")
				break
			}
		}
	}
	if fieldAllowed("tags") && !locked["tags"] && !conflictSet["tags"] && (overwriteAllowed || len(rel.Tags) == 0) {
		for _, c := range orderedForField("tags") {
			if len(c.Tags) > 0 {
				upd.Tags = c.Tags
				upd.ReplaceTags = overwriteAllowed
				applied = append(applied, "tags")
				break
			}
		}
	}

	// Download & persist cover image into assets/ when unlocked and permitted.
	e.mu.RLock()
	imgCli := e.httpClient
	imgLim := e.limiter
	e.mu.RUnlock()
	if opts.DownloadMedia && fieldAllowed("cover") && !locked["cover"] && (overwriteAllowed || strings.TrimSpace(w.CoverAsset) == "") {
		for _, c := range orderedForField("cover") {
			if c.ProviderID == catalog().PortraitGroup && len(c.PerformerAvatars) > 0 {
				continue // do not replace a work's cover poster with a performer headshot
			}
			if u := strings.TrimSpace(c.CoverURL); u != "" {
				if assetName, derr := DownloadImageAsset(ctx, imgCli, imgLim, e.store.AssetsDir(), u, "cover"); derr == nil && assetName != "" && assetName != w.CoverAsset {
					upd.CoverAsset = assetName
					applied = append(applied, "cover")
					break
				}
			}
		}
	}

	// Collect performer avatars returned by image enrichment adapters; persisted
	// after UpsertWork so newly discovered performers already exist in media.db.
	pendingAvatars := map[string]string{}
	if opts.DownloadMedia && fieldAllowed("avatar") {
		for _, c := range candidates {
			for perfName, avatarURL := range c.PerformerAvatars {
				if strings.TrimSpace(perfName) != "" && strings.TrimSpace(avatarURL) != "" {
					if _, exists := pendingAvatars[perfName]; !exists {
						pendingAvatars[perfName] = avatarURL
					}
				}
			}
		}
	}

	if len(applied) > 0 {
		// Commit to media.db first, then sync catalog.db revision across all local libraries,
		// and record undoable provenance.
		_, err = e.store.UpsertWork(ctx, upd)
		if err != nil {
			return false, conflict, logs, err
		}
		if primaryLibID != "" {
			if err := e.store.PublishWorkCatalogRevision(ctx, mediaID); err != nil {
				return false, conflict, logs, err
			}
		}
		prevBytes, _ := json.Marshal(prevSnap)
		_ = e.store.RecordFetchProvenance(ctx, storage.FetchProvenance{
			BatchID:          batchID,
			MediaID:          mediaID,
			ProviderID:       winProvider,
			PrevSnapshotJSON: string(prevBytes),
			AppliedFields:    applied,
		})
		logs = append(logs, fmt.Sprintf("[fetch] %s committed fields=%s (locked fields untouched)", w.Code, strings.Join(applied, ",")))
	}

	avatarsUpdated := 0
	for perfName, avatarURL := range pendingAvatars {
		if assetName, derr := DownloadImageAsset(ctx, imgCli, imgLim, e.store.AssetsDir(), avatarURL, "avatar"); derr == nil && assetName != "" {
			if ok, aerr := e.store.SetPerformerAvatarByName(ctx, perfName, assetName, overwriteAllowed); aerr == nil && ok {
				avatarsUpdated++
			}
		}
	}
	if avatarsUpdated > 0 {
		logs = append(logs, fmt.Sprintf("[fetch] %s saved %d performer avatar(s)", w.Code, avatarsUpdated))
	}

	// Download studio logo when a provider exposed one (e.g. JSON-LD brand/publisher logo).
	if opts.DownloadMedia {
		studioName := strings.TrimSpace(upd.StudioName)
		if studioName == "" {
			studioName = strings.TrimSpace(rel.StudioName)
		}
		if studioName != "" {
			existing, exists, serr := e.store.GetStudioLogoAsset(ctx, studioName)
			if serr == nil && exists && (existing == "" || overwriteAllowed) {
				for _, c := range candidates {
					if u := strings.TrimSpace(c.StudioLogoURL); u != "" {
						if assetName, derr := DownloadImageAsset(ctx, imgCli, imgLim, e.store.AssetsDir(), u, "logo"); derr == nil && assetName != "" {
							_, _ = e.store.SetStudioLogoByName(ctx, studioName, assetName, overwriteAllowed)
							break
						}
					}
				}
			}
		}
	}

	if len(applied) == 0 {
		return avatarsUpdated > 0, conflict, logs, nil
	}
	return true, conflict, logs, nil
}

// UndoBatch restores the pre-fetch metadata snapshot for every work touched in
// batchID, explicitly clearing unlocked fields that were originally empty while
// leaving user-locked fields untouched.
func (e *Engine) UndoBatch(ctx context.Context, batchID string) error {
	rows, err := e.store.ListFetchProvenanceByBatch(ctx, batchID)
	if err != nil {
		return err
	}
	for _, r := range rows {
		if !r.UndoneAt.IsZero() {
			continue
		}
		var snap WorkSnapshot
		if err := json.Unmarshal([]byte(r.PrevSnapshotJSON), &snap); err != nil {
			continue
		}
		w, err := e.store.GetWork(ctx, r.MediaID)
		if err != nil {
			continue
		}
		appliedSet := map[string]bool{}
		for _, f := range r.AppliedFields {
			if cf := storage.CanonicalFieldLockName(f); cf != "" {
				appliedSet[cf] = true
			}
		}
		var clearFields []string
		maybeClear := func(field, prevVal string, extended bool) {
			if prevVal != "" {
				return
			}
			if len(appliedSet) > 0 {
				if !appliedSet[field] {
					return
				}
			} else if extended && !snap.HasExtended {
				return
			}
			clearFields = append(clearFields, field)
		}
		maybeClear("title", snap.Title, false)
		maybeClear("translated_title", snap.TranslatedTitle, true)
		maybeClear("studio", snap.StudioName, false)
		maybeClear("publisher", snap.PublisherID, true)
		maybeClear("series", snap.SeriesName, false)
		maybeClear("release_date", snap.ReleaseDate, false)
		maybeClear("synopsis", snap.Synopsis, false)
		maybeClear("cover", snap.CoverAsset, true)

		_, err = e.store.UpsertWork(ctx, storage.WorkMetadataUpdate{
			MediaID:         r.MediaID,
			Namespace:       w.Namespace,
			Code:            w.Code,
			Title:           snap.Title,
			TranslatedTitle: snap.TranslatedTitle,
			StudioName:      snap.StudioName,
			PublisherID:     snap.PublisherID,
			SeriesName:      snap.SeriesName,
			ReleaseDate:     snap.ReleaseDate,
			Synopsis:        snap.Synopsis,
			CoverAsset:      snap.CoverAsset,
			Performers:      snap.Performers,
			ReplacePerfs:    len(appliedSet) == 0 || appliedSet["performers"],
			Tags:            snap.Tags,
			ReplaceTags:     len(appliedSet) == 0 || appliedSet["tags"],
			ClearFields:     clearFields,
			Source:          storage.SourceFetch, // still respects user field locks
		})
		if err != nil {
			return err
		}
		_ = e.store.PublishWorkCatalogRevision(ctx, r.MediaID)
	}
	return e.store.MarkFetchProvenanceUndone(ctx, batchID)
}

func DetectConflicts(cands []Candidate, locked map[string]bool) []string {
	if len(cands) < 2 {
		return nil
	}
	canonLocked := make(map[string]bool, len(locked))
	for k, v := range locked {
		if !v {
			continue
		}
		canonLocked[k] = true
		if cf := storage.CanonicalFieldLockName(k); cf != "" {
			canonLocked[cf] = true
		}
	}
	isLocked := func(field string) bool {
		return canonLocked[field] || canonLocked[storage.CanonicalFieldLockName(field)]
	}
	checks := map[string]map[string]bool{
		"title":        {},
		"series":       {},
		"release_date": {},
		"studio":       {},
		"performers":   {},
	}
	for _, c := range cands {
		if !isLocked("title") {
			if v := strings.TrimSpace(c.Title); v != "" {
				checks["title"][strings.ToLower(v)] = true
			}
		}
		if !isLocked("series") {
			if v := strings.TrimSpace(c.Series); v != "" {
				checks["series"][strings.ToLower(v)] = true
			}
		}
		if !isLocked("release_date") {
			if v := strings.TrimSpace(c.ReleaseDate); v != "" {
				checks["release_date"][v] = true
			}
		}
		if !isLocked("studio") {
			if v := strings.TrimSpace(c.Studio); v != "" {
				checks["studio"][strings.ToLower(v)] = true
			}
		}
		if !isLocked("performers") && len(c.Performers) > 0 && !(c.ProviderID == catalog().PortraitGroup && c.Title == "") {
			cp := append([]string(nil), c.Performers...)
			sort.Strings(cp)
			checks["performers"][strings.ToLower(strings.Join(cp, ","))] = true
		}
	}
	var out []string
	for field, vals := range checks {
		if len(vals) > 1 {
			out = append(out, field)
		}
	}
	sort.Strings(out)
	return out
}

func SnapshotWork(w identity.Work, rel storage.WorkRelations) WorkSnapshot {
	perfs := make([]string, 0, len(rel.Performers))
	for _, p := range rel.Performers {
		perfs = append(perfs, p.Name)
	}
	tags := make([]string, 0, len(rel.Tags))
	for _, t := range rel.Tags {
		tags = append(tags, t.Name)
	}
	return WorkSnapshot{
		Title:           w.Title,
		TranslatedTitle: w.TranslatedTitle,
		StudioName:      rel.StudioName,
		PublisherID:     w.PublisherID,
		SeriesName:      rel.SeriesName,
		ReleaseDate:     w.ReleaseDate,
		Synopsis:        w.Synopsis,
		CoverAsset:      w.CoverAsset,
		Performers:      perfs,
		Tags:            tags,
		HasExtended:     true,
	}
}

func CurrentFieldMap(w identity.Work, rel storage.WorkRelations) map[string]string {
	m := map[string]string{}
	if w.Title != "" {
		m["title"] = w.Title
	}
	if w.TranslatedTitle != "" {
		m["translated_title"] = w.TranslatedTitle
	}
	if rel.StudioName != "" {
		m["studio"] = rel.StudioName
	}
	if rel.SeriesName != "" {
		m["series"] = rel.SeriesName
	}
	if w.ReleaseDate != "" {
		m["release_date"] = w.ReleaseDate
	}
	if w.Synopsis != "" {
		m["synopsis"] = w.Synopsis
	}
	if len(rel.Performers) > 0 {
		names := make([]string, 0, len(rel.Performers))
		for _, p := range rel.Performers {
			names = append(names, p.Name)
		}
		m["performers"] = strings.Join(names, ", ")
	}
	if len(rel.Tags) > 0 {
		names := make([]string, 0, len(rel.Tags))
		for _, t := range rel.Tags {
			names = append(names, t.Name)
		}
		m["tags"] = strings.Join(names, ", ")
	}
	return m
}
