package core

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/config"
	fetch "github.com/YuanZhe-99/MyGo-MediaCore/fetchcore"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"

	"github.com/YuanZhe-99/MyGo-MediaCore/organize"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// FetchEngine returns the node's host-configured metadata Fetch engine so
// callers or tests can register provider adapters.
func (n *Node) FetchEngine() *fetch.Engine { return n.fetchEng }

// UpdateLibraryPolicy updates a library's organization mode, path template,
// and AutoFetch flag.
func (n *Node) UpdateLibraryPolicy(ctx context.Context, libraryID identity.LibraryID, mode, pathTemplate string, autoFetch bool) (storage.Library, error) {
	prevAuto := false
	prevTpl := ""
	if cur, err := n.store.GetLibrary(ctx, libraryID); err == nil {
		prevAuto = cur.AutoFetch
		prevTpl = cur.PathTemplate
	}
	lib, err := n.store.UpdateLibraryPolicy(ctx, libraryID, mode, pathTemplate, autoFetch)
	if err != nil {
		return storage.Library{}, err
	}
	if !prevAuto && lib.AutoFetch {
		n.triggerAutoFetch(lib.LibraryID, true)
	}
	if prevTpl != lib.PathTemplate && lib.SidecarsInLibrary() && !lib.OrganizeConfirmChanges {
		n.triggerAutoOrganize(lib.LibraryID, true)
	}
	n.notify()
	return lib, nil
}

// DeviceFetchSettings carries partial updates to device-local metadata Fetch
// settings persisted in node.json (never synced to peers).
type DeviceFetchSettings struct {
	Speed             *string `json:"speed,omitempty"`
	BackgroundEnabled *bool   `json:"backgroundEnabled,omitempty"`
}

// UpdateDeviceFetchSettings updates device-local Fetch speed and background
// auto-fetch knobs in node.json, applies the new rate profile immediately, and
// kicks off a background cycle when background auto-fetch is newly enabled.
// Inputs: in, partial DeviceFetchSettings where non-nil fields are applied.
// Returns: the saved normalized NodeConfig or an error.
func (n *Node) UpdateDeviceFetchSettings(in DeviceFetchSettings) (config.NodeConfig, error) {
	n.mu.Lock()
	cfg := n.cfg
	wasBG := cfg.EffectiveFetchBackgroundEnabled()
	if in.Speed != nil {
		cfg.FetchSpeed = config.NormalizeFetchSpeed(*in.Speed)
	}
	if in.BackgroundEnabled != nil {
		v := *in.BackgroundEnabled
		cfg.FetchBackgroundEnabled = &v
	}
	if err := config.Save(n.dir, cfg); err != nil {
		n.mu.Unlock()
		return config.NodeConfig{}, err
	}
	n.cfg = cfg
	n.mu.Unlock()
	if n.fetchEng != nil {
		n.fetchEng.SetSpeedProfile(cfg.EffectiveFetchSpeed())
	}
	if !wasBG && cfg.EffectiveFetchBackgroundEnabled() && n.bgCtx != nil {
		n.fetchAutoMu.Lock()
		if !n.fetchAutoClosed {
			n.fetchAutoWg.Add(1)
			go func() {
				defer n.fetchAutoWg.Done()
				n.RunBackgroundFetchCycle(n.bgCtx)
			}()
		}
		n.fetchAutoMu.Unlock()
	}
	n.notify()
	return cfg, nil
}

// ListFetchChallenges returns active upstream human-verification challenges
// waiting for the user to complete in their browser or skip.
func (n *Node) ListFetchChallenges() []fetch.PendingChallenge {
	if n.fetchEng == nil {
		return nil
	}
	return n.fetchEng.PendingChallenges()
}

// ListWorkFetchChallenges returns prompts linked to this work and the tasks requesting it.
func (n *Node) ListWorkFetchChallenges(id identity.MediaID) []fetch.PendingChallenge {
	if id == "" || n.fetchEng == nil {
		return nil
	}
	return n.fetchEng.WorkChallenges(id)
}

// ResolveFetchChallenge requests an original lookup retry for the current site prompt.
func (n *Node) ResolveFetchChallenge(ctx context.Context, siteID, cookie string) error {
	return n.RecheckFetchChallenge(ctx, siteID, "", cookie)
}

// RecheckFetchChallenge guards asynchronous browser callbacks with the observed generation.
// The optional cookie is temporary and can never replace a saved API key.
func (n *Node) RecheckFetchChallenge(ctx context.Context, siteID, generation, cookie string) error {
	return n.fetchEng.Recheck(ctx, strings.TrimSpace(siteID), generation, strings.TrimSpace(cookie), n.notify)
}

// RecheckFetchInBrowser resumes a pending site generation with a temporary same-origin reader.
// A match is counted before the task reapplies field locks and checks for conflicts.
func (n *Node) RecheckFetchInBrowser(ctx context.Context, siteID, generation string, read func(context.Context, string, int64) (string, int, error)) (int, int, error) {
	return n.fetchEng.RecheckInBrowser(ctx, strings.TrimSpace(siteID), generation, read, n.notify)
}

// SkipFetchChallenge dismisses a pending verification prompt for siteID,
// leaving unrelated sites and manual task pauses untouched.
func (n *Node) SkipFetchChallenge(ctx context.Context, siteID string) error {
	sid := strings.TrimSpace(siteID)
	if sid == "" {
		return errors.New("core: site ID is required")
	}
	n.fetchEng.SkipChallenge(sid)
	n.notify()
	return nil
}

// ListFetchProviders returns the host-configured metadata source
// matrix ordered by priority.
func (n *Node) ListFetchProviders(ctx context.Context) ([]storage.FetchProviderRecord, error) {
	return n.store.ListFetchProviders(ctx)
}

// UpdateFetchProvider enables, disables, or re-prioritizes a Fetch provider.
func (n *Node) UpdateFetchProvider(ctx context.Context, providerID string, enabled bool, priority int) error {
	provs, err := n.store.ListFetchProviders(ctx)
	if err != nil {
		return err
	}
	for _, p := range provs {
		if p.ProviderID == providerID {
			status := p.HealthStatus
			if !enabled {
				status = "disabled"
			} else if status == "disabled" {
				if p.AccessMode == "api_key" && !fetch.HasPublicFallback(p.ProviderID) && !n.HasFetchCredential(providerID) {
					status = "waiting_auth"
				} else if p.AccessMode == "local" {
					status = "ready"
				} else {
					status = "unverified"
				}
			}
			if priority <= 0 {
				priority = p.Priority
			}
			if err := n.store.UpdateFetchProvider(ctx, providerID, enabled, priority, status, p.LastLatencyMs, p.LastError); err != nil {
				return err
			}
			if !enabled {
				n.fetchEng.DropProvider(providerID, "")
			}
			n.notify()
			return nil
		}
	}
	return fmt.Errorf("core: fetch provider %q not found", providerID)
}

var (
	reProviderSlug = regexp.MustCompile(`[^a-z0-9_]+`)
)

// SetFetchCredential saves or clears a provider API key or cookie in memory
// and, when an OS credential store is attached, persists it under
// "fetch:<providerID>". Credentials never enter SQLite, logs, or sync.
func (n *Node) SetFetchCredential(ctx context.Context, providerID, secret string) error {
	pid := strings.TrimSpace(providerID)
	if pid == "" {
		return errors.New("core: provider ID is required")
	}
	clean := strings.TrimSpace(secret)
	n.fetchEng.SetCredential(pid, clean)

	n.mu.RLock()
	ss := n.secrets
	n.mu.RUnlock()
	if ss != nil {
		if clean == "" {
			_ = ss.Delete("fetch:" + pid)
		} else if err := ss.Set("fetch:"+pid, []byte(clean)); err != nil {
			return fmt.Errorf("core: store credential in OS keychain: %w", err)
		}
	}

	targetGroup := fetch.GroupForSite(pid)
	if provs, err := n.store.ListFetchProviders(ctx); err == nil {
		for _, p := range provs {
			if p.ProviderID != pid && p.ProviderID != targetGroup {
				continue
			}
			newStatus := p.HealthStatus
			if clean != "" && p.Enabled && (p.HealthStatus == "waiting_auth" || p.HealthStatus == "blocked") {
				newStatus = "unverified"
			} else if p.ProviderID == pid && clean == "" && p.Enabled && p.AccessMode == "api_key" && !fetch.HasPublicFallback(p.ProviderID) {
				newStatus = "waiting_auth"
			}
			if newStatus != p.HealthStatus {
				_ = n.store.RecordFetchHealth(ctx, p, newStatus, p.LastLatencyMs, "")
			}
		}
	}
	if clean != "" {
		n.fetchEng.ClearSkippedSite(pid)
	}
	n.notify()
	return nil
}

// DeleteFetchCredential removes a provider credential from memory and OS storage.
func (n *Node) DeleteFetchCredential(ctx context.Context, providerID string) error {
	return n.SetFetchCredential(ctx, providerID, "")
}

// HasFetchCredential reports whether a non-empty credential is loaded for providerID.
func (n *Node) HasFetchCredential(providerID string) bool {
	return strings.TrimSpace(n.fetchEng.Credential(strings.TrimSpace(providerID))) != ""
}

// LoadSavedFetchCredentials restores persisted provider credentials from the
// attached OS credential store into the Fetch engine's in-memory map.
func (n *Node) LoadSavedFetchCredentials(ctx context.Context) {
	n.mu.RLock()
	ss := n.secrets
	n.mu.RUnlock()
	if ss == nil {
		return
	}
	seen := map[string]bool{}
	loadKey := func(k string) {
		if k == "" || seen[k] {
			return
		}
		seen[k] = true
		if raw, err := ss.Get("fetch:" + k); err == nil && len(strings.TrimSpace(string(raw))) > 0 {
			n.fetchEng.SetCredential(k, strings.TrimSpace(string(raw)))
		}
	}
	if provs, err := n.store.ListFetchProviders(ctx); err == nil {
		for _, p := range provs {
			loadKey(p.ProviderID)
		}
	}
	for _, k := range fetch.LegacyCredentialKeys() {
		loadKey(k)
	}
	for _, specs := range fetch.SiteSpecsByGroup() {
		for _, sp := range specs {
			loadKey(sp.ID)
		}
	}
}

func validateEndpointURL(raw string) (string, error) {
	uStr := strings.TrimSpace(raw)
	if uStr == "" {
		return "", nil
	}
	u, err := url.Parse(uStr)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return "", errors.New("core: endpoint URL must be a valid http or https URL")
	}
	return uStr, nil
}

// SetFetchProviderEndpoint updates the base URL for a configurable/custom provider.
func (n *Node) SetFetchProviderEndpoint(ctx context.Context, providerID, endpointURL string) error {
	pid := strings.TrimSpace(providerID)
	if pid == "" {
		return errors.New("core: provider ID is required")
	}
	clean, err := validateEndpointURL(endpointURL)
	if err != nil {
		return err
	}
	if err := n.store.SetFetchProviderEndpoint(ctx, pid, clean); err != nil {
		return err
	}
	n.fetchEng.SetEndpoint(pid, clean)
	_ = n.fetchEng.SyncCustomEndpoints(ctx)
	n.notify()
	return nil
}

// UpsertCustomFetchProvider adds or updates a user-defined JSON catalog provider.
func (n *Node) UpsertCustomFetchProvider(ctx context.Context, id, name, endpointURL, apiKey string) (storage.FetchProviderRecord, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return storage.FetchProviderRecord{}, errors.New("core: custom provider name is required")
	}
	cleanURL, err := validateEndpointURL(endpointURL)
	if err != nil || cleanURL == "" {
		return storage.FetchProviderRecord{}, errors.New("core: custom provider endpoint URL is required (http/https)")
	}
	pid := strings.ToLower(strings.TrimSpace(id))
	if pid == "" {
		slug := strings.Trim(reProviderSlug.ReplaceAllString(strings.ToLower(name), "_"), "_")
		if slug == "" {
			slug = string(identity.NewFileID())[:8]
		}
		pid = "custom_" + slug
	} else if pid != "custom" && !strings.HasPrefix(pid, "custom_") {
		pid = "custom_" + strings.Trim(reProviderSlug.ReplaceAllString(pid, "_"), "_")
	}
	rec := storage.FetchProviderRecord{
		ProviderID:   pid,
		Category:     "custom",
		Name:         name,
		SourcesDesc:  "Custom JSON Catalog API",
		Capabilities: []string{"metadata", "cover"},
		AccessMode:   "api_key",
		EndpointURL:  cleanURL,
		Enabled:      true,
		Priority:     90,
		HealthStatus: "unverified",
	}
	if err := n.store.UpsertFetchProvider(ctx, rec); err != nil {
		return storage.FetchProviderRecord{}, err
	}
	n.fetchEng.SetEndpoint(pid, cleanURL)
	if err := n.fetchEng.SyncCustomEndpoints(ctx); err != nil {
		return storage.FetchProviderRecord{}, err
	}
	if strings.TrimSpace(apiKey) != "" {
		if err := n.SetFetchCredential(ctx, pid, apiKey); err != nil {
			return storage.FetchProviderRecord{}, err
		}
	}
	n.notify()
	return rec, nil
}

// DeleteCustomFetchProvider removes a user-added custom provider (refusing to
// remove built-in categories) and clears its saved credential.
func (n *Node) DeleteCustomFetchProvider(ctx context.Context, providerID string) error {
	pid := strings.TrimSpace(providerID)
	if pid == "" || pid == "custom" {
		return errors.New("core: cannot delete built-in provider")
	}
	provs, err := n.store.ListFetchProviders(ctx)
	if err != nil {
		return err
	}
	found := false
	for _, p := range provs {
		if p.ProviderID == pid {
			if p.Category != "custom" {
				return errors.New("core: cannot delete built-in provider")
			}
			found = true
			break
		}
	}
	if !found {
		return fmt.Errorf("core: fetch provider %q not found", pid)
	}
	_ = n.DeleteFetchCredential(ctx, pid)
	n.fetchEng.SetEndpoint(pid, "")
	if err := n.store.DeleteFetchProvider(ctx, pid); err != nil {
		return err
	}
	n.notify()
	return nil
}

// CheckFetchProviders probes every currently enabled metadata provider
// (respecting libraryID's custom source scope when set), updates stored health
// status, and notifies observers.
func (n *Node) CheckFetchProviders(ctx context.Context, libraryID identity.LibraryID) ([]fetch.ProviderCheckResult, error) {
	results, err := n.fetchEng.CheckProviders(ctx, libraryID)
	n.notify()
	return results, err
}

// ListFetchSiteSpecs returns the canonical map of provider group ID -> ordered
// individual SiteSpec entries (each with its own independent credential ID).
func (n *Node) ListFetchSiteSpecs() map[string][]fetch.SiteSpec {
	return fetch.SiteSpecsByGroup()
}

// ListFetchSiteStatuses returns the latest observed per-site reachability map.
func (n *Node) ListFetchSiteStatuses() map[string]fetch.SiteStatus {
	return n.fetchEng.SiteStatuses()
}

// ListFetchFieldPriorities returns configured per-field provider preference order.
func (n *Node) ListFetchFieldPriorities(ctx context.Context) (map[string][]string, error) {
	return n.store.ListFetchFieldPriorities(ctx)
}

// SetFetchFieldPriority updates the preferred provider order for fieldName.
func (n *Node) SetFetchFieldPriority(ctx context.Context, field string, providers []string) error {
	if err := n.store.SetFetchFieldPriority(ctx, field, providers); err != nil {
		return err
	}
	n.notify()
	return nil
}

// ListLibraryFetchProviders returns per-library metadata Fetch provider
// overrides used when the library's fetch_source_scope is "custom".
func (n *Node) ListLibraryFetchProviders(ctx context.Context, libraryID identity.LibraryID) ([]storage.LibraryFetchProvider, error) {
	return n.store.ListLibraryFetchProviders(ctx, libraryID)
}

// ReplaceLibraryFetchProviders replaces all per-library Fetch provider
// overrides for libraryID, advances policy_rev, and notifies sync peers.
func (n *Node) ReplaceLibraryFetchProviders(ctx context.Context, libraryID identity.LibraryID, providers []storage.LibraryFetchProvider) error {
	if err := n.store.ReplaceLibraryFetchProviders(ctx, libraryID, providers); err != nil {
		return err
	}
	for _, p := range providers {
		if !p.Enabled {
			n.fetchEng.DropProvider(p.ProviderID, libraryID)
		}
	}
	n.bumpLibraryPolicyRev(ctx, libraryID)
	n.notifyPeersIfReady(ctx, libraryID, "policy")
	n.notify()
	return nil
}

// ListLibraryFetchFieldPriorities returns per-library per-field provider
// preference overrides for libraryID.
func (n *Node) ListLibraryFetchFieldPriorities(ctx context.Context, libraryID identity.LibraryID) (map[string][]string, error) {
	return n.store.ListLibraryFetchFieldPriorities(ctx, libraryID)
}

// SetLibraryFetchFieldPriority updates the per-library preferred provider order
// for field on libraryID, advances policy_rev, and notifies sync peers.
func (n *Node) SetLibraryFetchFieldPriority(ctx context.Context, libraryID identity.LibraryID, field string, providers []string) error {
	if err := n.store.SetLibraryFetchFieldPriority(ctx, libraryID, field, providers); err != nil {
		return err
	}
	n.bumpLibraryPolicyRev(ctx, libraryID)
	n.notifyPeersIfReady(ctx, libraryID, "policy")
	n.notify()
	return nil
}

func normalizeFetchMode(mode string) string {
	switch strings.TrimSpace(mode) {
	case "", "missing", "fill_missing":
		return fetch.ModeFillMissing
	case fetch.ModeFields, fetch.ModeFullRefresh:
		return strings.TrimSpace(mode)
	default:
		return fetch.ModeFillMissing
	}
}

// RunFetchMissing runs metadata Fetch strictly across ALL works in libraryID
// (or all local works if libraryID is empty), with no 100-item ceiling, and
// publishes updated catalog revisions for modified works.
func (n *Node) RunFetchMissing(ctx context.Context, libraryID identity.LibraryID, mode string) (fetch.BatchResult, error) {
	ids, err := n.store.ListLibraryMediaIDs(ctx, libraryID)
	if err != nil {
		return fetch.BatchResult{}, err
	}
	return n.RunFetchIDsWithOptions(ctx, libraryID, ids, fetch.FetchOptions{
		Mode:          normalizeFetchMode(mode),
		DownloadMedia: true,
	})
}

// RunFetchWork runs metadata Fetch for a single work (mediaID) and publishes
// its updated catalog revision if modified.
func (n *Node) RunFetchWork(ctx context.Context, libraryID identity.LibraryID, mediaID identity.MediaID, mode string) (fetch.BatchResult, error) {
	return n.RunFetchIDsWithOptions(ctx, libraryID, []identity.MediaID{mediaID}, fetch.FetchOptions{
		Mode:          normalizeFetchMode(mode),
		DownloadMedia: true,
	})
}

// RunFetchWorkWithOptions executes metadata Fetch for one work with explicit
// options (targeted fields, full refresh, or single-provider retry).
func (n *Node) RunFetchWorkWithOptions(ctx context.Context, libraryID identity.LibraryID, mediaID identity.MediaID, opts fetch.FetchOptions) (fetch.BatchResult, error) {
	opts.Mode = normalizeFetchMode(opts.Mode)
	return n.RunFetchIDsWithOptions(ctx, libraryID, []identity.MediaID{mediaID}, opts)
}

// RetryFetchProvider retries a single metadata provider for mediaID, bypassing
// cached hits/misses for that provider while leaving other sources untouched.
func (n *Node) RetryFetchProvider(ctx context.Context, libraryID identity.LibraryID, mediaID identity.MediaID, providerID string) (fetch.BatchResult, error) {
	return n.RunFetchIDsWithOptions(ctx, libraryID, []identity.MediaID{mediaID}, fetch.FetchOptions{
		Mode:           fetch.ModeFillMissing,
		OnlyProviderID: strings.TrimSpace(providerID),
		DownloadMedia:  true,
	})
}

const (
	backgroundFetchInitialDelay = 5 * time.Second
	backgroundFetchInterval     = 15 * time.Minute
	backgroundFetchCooldown     = 10 * time.Minute
	backgroundFetchBatchLimit   = 100
)

func (n *Node) runBackgroundFetchLoop(ctx context.Context) {
	if ctx == nil {
		return
	}
	initial := time.NewTimer(backgroundFetchInitialDelay)
	defer initial.Stop()
	select {
	case <-ctx.Done():
		return
	case <-initial.C:
		n.RunBackgroundFetchCycle(ctx)
	}
	ticker := time.NewTicker(backgroundFetchInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			n.RunBackgroundFetchCycle(ctx)
		}
	}
}

// RunBackgroundFetchCycle checks every non-offline library opted into AutoFetch
// and schedules a bounded missing-metadata Fetch for each library that has
// uncached incomplete works and at least one enabled online source.
// Notes: respects the device-local FetchBackgroundEnabled setting and per-library
// cooldown; never creates empty tasks or makes network calls when disabled.
func (n *Node) RunBackgroundFetchCycle(ctx context.Context) {
	if ctx == nil || ctx.Err() != nil || !n.BackgroundWorkAllowed() || !n.Config().EffectiveFetchBackgroundEnabled() {
		return
	}
	libs, err := n.store.ListLibraries(ctx)
	if err != nil {
		return
	}
	for _, lib := range libs {
		if ctx.Err() != nil {
			return
		}
		if !lib.AutoFetch || n.isOfflineCacheLibrary(lib) {
			continue
		}
		n.triggerAutoFetch(lib.LibraryID, false)
	}
}

func (n *Node) triggerAutoFetch(libraryID identity.LibraryID, force bool) {
	ctx, _ := n.workGeneration()
	if libraryID == "" || !n.Config().EffectiveFetchBackgroundEnabled() || ctx == nil {
		return
	}
	now := n.clock()
	n.fetchAutoMu.Lock()
	if n.fetchAutoClosed || n.fetchAutoRunning[libraryID] {
		n.fetchAutoMu.Unlock()
		return
	}
	if !force {
		if last, ok := n.fetchAutoLastRun[libraryID]; ok && now.Sub(last) < backgroundFetchCooldown {
			n.fetchAutoMu.Unlock()
			return
		}
	}
	n.fetchAutoRunning[libraryID] = true
	n.fetchAutoLastRun[libraryID] = now
	n.fetchAutoWg.Add(1)
	n.fetchAutoMu.Unlock()

	go func() {
		defer n.fetchAutoWg.Done()
		defer func() {
			n.fetchAutoMu.Lock()
			delete(n.fetchAutoRunning, libraryID)
			if ctx.Err() != nil {
				delete(n.fetchAutoLastRun, libraryID)
			}
			n.fetchAutoMu.Unlock()
		}()
		if ctx.Err() != nil || !n.Config().EffectiveFetchBackgroundEnabled() {
			return
		}
		lib, err := n.store.GetLibrary(ctx, libraryID)
		if err != nil || !lib.AutoFetch || n.isOfflineCacheLibrary(lib) {
			return
		}
		hasOnline, err := n.fetchEng.HasEnabledOnlineProvider(ctx, libraryID)
		if err != nil || !hasOnline {
			return
		}
		// Skip if a fetch task is already active for this library.
		if tasks, terr := n.store.ListTasks(ctx, 50); terr == nil {
			for _, t := range tasks {
				if t.Kind == "fetch" && (t.Status == "running" || t.Status == "paused") && t.LibraryID == string(libraryID) {
					return
				}
			}
		}
		missingIDs, err := n.store.ListLibraryMissingMetadataMediaIDs(ctx, libraryID, backgroundFetchBatchLimit)
		if err != nil || len(missingIDs) == 0 {
			return
		}
		pending := n.fetchEng.FilterUncachedMediaIDs(ctx, libraryID, missingIDs)
		if len(pending) == 0 {
			return
		}
		_, _ = n.RunFetchIDsWithOptions(ctx, libraryID, pending, fetch.FetchOptions{
			Mode:          fetch.ModeFillMissing,
			DownloadMedia: true,
		})
	}()
}

// RunFetchIDsWithOptions processes each work once and retains blocked operations between worker rounds.
// Results are scoped to this task. Manual pauses remain independent of verification waits.
func (n *Node) RunFetchIDsWithOptions(ctx context.Context, libraryID identity.LibraryID, ids []identity.MediaID, opts fetch.FetchOptions) (fetch.BatchResult, error) {
	seen := make(map[identity.MediaID]bool, len(ids))
	ids = slices.DeleteFunc(slices.Clone(ids), func(id identity.MediaID) bool {
		duplicate := seen[id]
		seen[id] = true
		return duplicate
	})
	opts.Fields = slices.Clone(opts.Fields)
	task, err := n.store.CreateTask(ctx, storage.TaskRecord{
		Kind:      "fetch",
		Title:     "Fetch metadata",
		Detail:    fmt.Sprintf("Processing %d works", len(ids)),
		Status:    "running",
		LibraryID: string(libraryID),
	})
	if err != nil {
		return fetch.BatchResult{}, err
	}

	taskCtx, cleanup := n.registerTaskForLibrary(ctx, task.TaskID, libraryID)
	defer cleanup()
	n.notify()

	res := fetch.BatchResult{BatchID: string(identity.NewFileID())}
	if opts.BatchID != "" {
		res.BatchID = opts.BatchID
	}
	opts.BatchID = res.BatchID
	if opts.LibraryID == "" && libraryID != "" {
		opts.LibraryID = libraryID
	}

	var (
		resMu        sync.Mutex
		lastNotify   time.Time
		cancelledErr error
		pending      = map[*fetch.Continuation]identity.MediaID{}
		ready        = make(chan *fetch.Continuation, len(ids))
	)
	processOne := func(mid identity.MediaID, resume *fetch.Continuation) bool {
		if err := n.waitIfTaskPaused(taskCtx, task.TaskID); err != nil {
			resMu.Lock()
			if cancelledErr == nil {
				cancelledErr = err
			}
			resMu.Unlock()
			return false
		}
		var result fetch.WorkResult
		var ferr error
		if resume == nil {
			result, ferr = n.fetchEng.StartWork(taskCtx, mid, opts, task.TaskID, ready)
		} else {
			result, ferr = resume.Resume()
		}
		if result.Updated {
			_, _ = n.SyncWorkSidecars(ctx, mid)
		}
		resMu.Lock()
		res.LogLines = append(res.LogLines, result.Logs...)
		for _, source := range result.PausedSources {
			if !slices.Contains(res.PausedSources, source) {
				res.PausedSources = append(res.PausedSources, source)
			}
		}
		if result.Waiting != nil {
			pending[result.Waiting] = mid
			resMu.Unlock()
			n.notify()
			return taskCtx.Err() == nil
		}
		res.ProcessedWorks++
		if result.Updated {
			res.UpdatedWorks++
		}
		if result.Conflict {
			res.ConflictsFound++
		}
		if ferr != nil {
			if errors.Is(ferr, context.Canceled) && taskCtx.Err() != nil && cancelledErr == nil {
				cancelledErr = ferr
			}
			res.LogLines = append(res.LogLines, ferr.Error())
		}
		done := res.ProcessedWorks
		pct := (done * 100) / max(len(ids), 1)
		shouldNotify := done == len(ids) || time.Since(lastNotify) >= 200*time.Millisecond
		if shouldNotify {
			lastNotify = time.Now()
		}
		if !n.isTaskPaused(task.TaskID) && taskCtx.Err() == nil {
			_ = n.store.UpdateTask(taskCtx, task.TaskID, "running", fmt.Sprintf("%d / %d works", done, len(ids)), pct, "")
		}
		resMu.Unlock()
		if shouldNotify {
			n.notify()
		}
		return taskCtx.Err() == nil
	}

	workers := n.fetchEng.Concurrency()
	if workers <= 1 || len(ids) <= 1 {
		for _, mid := range ids {
			if !processOne(mid, nil) {
				break
			}
		}
	} else {
		if workers > len(ids) {
			workers = len(ids)
		}
		workCh := make(chan identity.MediaID)
		var wg sync.WaitGroup
		for range workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for mid := range workCh {
					if !processOne(mid, nil) {
						return
					}
				}
			}()
		}
	feedLoop:
		for _, mid := range ids {
			select {
			case <-taskCtx.Done():
				break feedLoop
			case workCh <- mid:
			}
		}
		close(workCh)
		wg.Wait()
	}

	// All workers are now free. Only this task coordinator waits for user action.
	for len(pending) > 0 && taskCtx.Err() == nil {
		if len(ready) == 0 {
			n.taskMu.Lock()
			n.taskVerifyPaused[task.TaskID] = true
			manual := n.taskPaused[task.TaskID]
			n.taskMu.Unlock()
			if !manual {
				_ = n.store.UpdateTask(taskCtx, task.TaskID, "paused", "verification_required", res.ProcessedWorks*100/len(ids), "")
				n.notify()
			}
		}
		select {
		case <-taskCtx.Done():
		case <-time.After(30 * time.Minute):
			_ = n.store.UpdateTask(taskCtx, task.TaskID, "needs_attention", "verification_expired", res.ProcessedWorks*100/len(ids), "")
			for work := range pending {
				work.Cancel()
			}
			n.notify()
			return res, context.DeadlineExceeded
		case work := <-ready:
			n.taskMu.Lock()
			delete(n.taskVerifyPaused, task.TaskID)
			n.taskMu.Unlock()
			mid := pending[work]
			delete(pending, work)
			processOne(mid, work)
		}
	}
	if cancelledErr != nil || taskCtx.Err() != nil {
		if cancelledErr == nil {
			cancelledErr = taskCtx.Err()
		}
		for work := range pending {
			work.Cancel()
		}
		_ = n.store.UpdateTask(context.Background(), task.TaskID, "cancelled", "Cancelled by user", (res.ProcessedWorks*100)/max(len(ids), 1), "")
		n.notify()
		return res, cancelledErr
	}

	slices.Sort(res.PausedSources)
	finalStatus := "completed"
	if res.ConflictsFound > 0 {
		finalStatus = "needs_attention"
	}
	summary := fmt.Sprintf("Processed %d · Updated %d · Conflicts %d", res.ProcessedWorks, res.UpdatedWorks, res.ConflictsFound)
	_ = n.store.UpdateTask(ctx, task.TaskID, finalStatus, summary, 100, strings.Join(res.LogLines, "\n"))
	n.notify()
	if res.UpdatedWorks > 0 && libraryID != "" {
		n.notifyPeersIfReady(ctx, libraryID, "metadata")
		n.triggerAutoOrganize(libraryID, true)
	} else if res.UpdatedWorks > 0 {
		for _, id := range ids {
			n.triggerAutoOrganizeForMedia(ctx, id)
		}
	}
	if res.UpdatedWorks > 0 || res.ConflictsFound > 0 {
		n.emitTaskNotification("fetch", task.Title, finalStatus, res.UpdatedWorks)
	}
	return res, nil
}

// UndoFetchBatch restores unlocked metadata fields changed by batchID.
func (n *Node) UndoFetchBatch(ctx context.Context, batchID string) error {
	if err := n.fetchEng.UndoBatch(ctx, batchID); err != nil {
		return err
	}
	n.notify()
	return nil
}

// ListReviewItems returns pending (or all) items waiting for user confirmation.
func (n *Node) ListReviewItems(ctx context.Context, status string, limit int) ([]storage.ReviewItem, error) {
	return n.store.ListReviewItems(ctx, status, limit)
}

// ListReviewItemsByLibrary returns review items scoped to libraryID (or all
// libraries when libraryID is empty).
func (n *Node) ListReviewItemsByLibrary(ctx context.Context, libraryID identity.LibraryID, status string, limit int) ([]storage.ReviewItem, error) {
	if libraryID == "" {
		return n.store.ListReviewItems(ctx, status, limit)
	}
	return n.store.ListReviewItemsByLibrary(ctx, libraryID, status, limit)
}

// ResolveReviewItem applies the user's chosen field values to the work,
// optionally locks each chosen field, marks the review item resolved, and
// clears any associated sync path conflict deferred op so SyncStateConflict
// clears immediately.
func (n *Node) ResolveReviewItem(ctx context.Context, reviewID string, chosen map[string]string, lockChosen bool) error {
	revItem, _ := n.store.GetReviewItem(ctx, reviewID)
	mid, err := n.store.ResolveReviewItem(ctx, reviewID, "resolved")
	if err != nil {
		return err
	}
	if revItem.Kind == "sync_path_conflict" || strings.HasPrefix(revItem.ConflictKey, "path_conflict:") || strings.HasPrefix(revItem.ConflictKey, "invalid_platform_path:") || strings.HasPrefix(revItem.ConflictKey, "case_collision:") {
		_ = n.store.DeleteSyncDeferredConflictByKey(ctx, revItem.LibraryID, mid, revItem.ConflictKey)
	}
	if len(chosen) > 0 {
		in := EditWorkInput{
			Title:           chosen["title"],
			TranslatedTitle: chosen["translated_title"],
			StudioName:      chosen["studio"],
			SeriesName:      chosen["series"],
			ReleaseDate:     chosen["release_date"],
			Synopsis:        chosen["synopsis"],
			LockEdited:      lockChosen,
		}
		if v := strings.TrimSpace(chosen["performers"]); v != "" {
			for _, p := range strings.Split(v, ",") {
				if s := strings.TrimSpace(p); s != "" {
					in.Performers = append(in.Performers, s)
				}
			}
			in.ReplacePerfs = true
		}
		if v := strings.TrimSpace(chosen["tags"]); v != "" {
			for _, t := range strings.Split(v, ",") {
				if s := strings.TrimSpace(t); s != "" {
					in.Tags = append(in.Tags, s)
				}
			}
			in.ReplaceTags = true
		}
		if _, err := n.EditWorkMetadata(ctx, mid, in); err != nil {
			return err
		}
	} else {
		n.triggerAutoOrganizeForMedia(ctx, mid)
	}
	n.notify()
	return nil
}

// DismissReviewItem dismisses a pending review item without changing metadata
// and clears any associated sync path conflict deferred op so SyncStateConflict
// does not remain stuck.
func (n *Node) DismissReviewItem(ctx context.Context, reviewID string) error {
	revItem, _ := n.store.GetReviewItem(ctx, reviewID)
	mid, err := n.store.ResolveReviewItem(ctx, reviewID, "dismissed")
	if err != nil {
		return err
	}
	if revItem.Kind == "sync_path_conflict" || strings.HasPrefix(revItem.ConflictKey, "path_conflict:") || strings.HasPrefix(revItem.ConflictKey, "invalid_platform_path:") || strings.HasPrefix(revItem.ConflictKey, "case_collision:") {
		_ = n.store.DeleteSyncDeferredConflictByKey(ctx, revItem.LibraryID, mid, revItem.ConflictKey)
	}
	n.notify()
	return nil
}

// PlanLibraryOrganize runs a non-destructive Dry Run plan for libraryID.
func (n *Node) PlanLibraryOrganize(ctx context.Context, libraryID identity.LibraryID, templateOverride string) (organize.Plan, error) {
	lib, err := n.findLibrary(ctx, libraryID)
	if err != nil {
		return organize.Plan{}, err
	}
	return organize.PlanLibrary(ctx, n.store, lib, templateOverride)
}

// PlanLibraryOrganizePreview runs a non-destructive Dry Run plan for libraryID
// using optional unsaved unknown-year and missing-code folder overrides so the
// Organize UI reflects edits immediately before saving.
// Inputs: ctx, libraryID, templateOverride, unknownYearOverride, missingCodeOverride.
// Returns: preview Plan or an error.
func (n *Node) PlanLibraryOrganizePreview(ctx context.Context, libraryID identity.LibraryID, templateOverride, unknownYearOverride, missingCodeOverride string) (organize.Plan, error) {
	lib, err := n.findLibrary(ctx, libraryID)
	if err != nil {
		return organize.Plan{}, err
	}
	lib.UnknownYearLabel = organize.NormalizeStoredUnknownYearLabel(unknownYearOverride)
	lib.MissingCodeFolder = organize.NormalizeMissingCodeFolder(missingCodeOverride)
	return organize.PlanLibrary(ctx, n.store, lib, templateOverride)
}

// ApplyLibraryOrganizePlan executes the exact previewed Dry Run plan with
// recovery journaling and logs the batch to Task Center (without silently
// recomputing moves between preview and apply). On the first successful apply
// of a ModeOrganize library, it marks organize_confirmed and migrates NFO and
// cover sidecars into the library directory (removing verified <dataDir>/assets/
// copies once unreferenced elsewhere).
func (n *Node) ApplyLibraryOrganizePlan(ctx context.Context, plan organize.Plan) (storage.OrganizeBatch, error) {
	return n.applyLibraryOrganizePlan(ctx, plan, true)
}

func (n *Node) applyLibraryOrganizePlan(ctx context.Context, plan organize.Plan, confirmOrganize bool) (storage.OrganizeBatch, error) {
	n.orgOpMu.Lock()
	defer n.orgOpMu.Unlock()
	return n.applyLibraryOrganizePlanLocked(ctx, plan, confirmOrganize)
}

func (n *Node) applyLibraryOrganizePlanLocked(ctx context.Context, plan organize.Plan, confirmOrganize bool) (storage.OrganizeBatch, error) {
	lib, err := n.findLibrary(ctx, plan.LibraryID)
	if err != nil {
		return storage.OrganizeBatch{}, err
	}
	task, _ := n.store.CreateTask(ctx, storage.TaskRecord{
		Kind:      "organize",
		Title:     "Organize · " + lib.Name,
		Detail:    fmt.Sprintf("Applying %d moves (%d conflicts skipped)", plan.ReadyCount, plan.ConflictCount),
		Status:    "running",
		LibraryID: string(lib.LibraryID),
	})
	if task.TaskID != "" {
		n.notify()
	}
	taskCtx, cleanup := n.registerTaskForLibrary(ctx, task.TaskID, lib.LibraryID)
	defer cleanup()

	willSyncSidecars := lib.Mode == storage.ModeOrganize
	var progMu sync.Mutex
	lastDone := -1
	lastPct := -1
	lastName := ""
	var lastUpdate time.Time
	batch, err := organize.ApplyPlanWithProgress(taskCtx, n.store, plan, false, func(pr organize.ApplyProgress) {
		if task.TaskID == "" {
			return
		}
		if n.isTaskPaused(task.TaskID) {
			_ = n.waitIfTaskPaused(taskCtx, task.TaskID)
			if taskCtx.Err() != nil {
				return
			}
		}
		pct := pr.Percent
		if willSyncSidecars && pct >= 100 && pr.Total > 0 {
			pct = 99
		}
		now := time.Now()
		progMu.Lock()
		changed := pr.Done != lastDone || pct != lastPct || pr.CurrentName != lastName
		boundary := pr.Done == 0 || (pr.Total > 0 && pr.Done == pr.Total)
		shouldEmit := changed && (boundary || lastUpdate.IsZero() || now.Sub(lastUpdate) >= 200*time.Millisecond)
		if shouldEmit {
			lastDone = pr.Done
			lastPct = pct
			lastName = pr.CurrentName
			lastUpdate = now
		}
		progMu.Unlock()
		if !shouldEmit || n.isTaskPaused(task.TaskID) {
			return
		}
		detail := fmt.Sprintf("%d / %d", pr.Done, pr.Total)
		if pr.CurrentName != "" {
			detail += " · " + pr.CurrentName
		}
		_ = n.store.UpdateTask(context.Background(), task.TaskID, "running", detail, pct, "")
		n.notify()
	})
	if err != nil {
		status := "failed"
		if errors.Is(err, context.Canceled) || errors.Is(taskCtx.Err(), context.Canceled) {
			status = "cancelled"
		}
		if task.TaskID != "" {
			_ = n.store.UpdateTask(context.Background(), task.TaskID, status, storage.RedactLog(err.Error()), -1, err.Error())
		}
		n.notify()
		n.emitTaskNotification("organize", task.Title, status, batch.MovedCount)
		return batch, err
	}
	if batch.MovedCount > 0 {
		n.recordOrganizeOpsWithWatcher(ctx, batch.BatchID, false)
		n.notifyPeersIfReady(ctx, lib.LibraryID, "files")
	}
	sidecarsSynced := 0
	if batch.FailedCount == 0 && lib.Mode == storage.ModeOrganize {
		if confirmOrganize && !lib.OrganizeConfirmed && (batch.MovedCount > 0 || plan.ReadyCount == 0) {
			if cerr := n.store.SetLibraryOrganizeConfirmed(ctx, lib.LibraryID, true); cerr == nil {
				lib.OrganizeConfirmed = true
				if task.TaskID != "" {
					_ = n.store.UpdateTask(context.Background(), task.TaskID, "running", "Syncing sidecars...", 99, "")
					n.notify()
				}
				sidecarsSynced, _ = n.SyncLibrarySidecars(ctx, lib.LibraryID)
			}
		} else if lib.SidecarsInLibrary() && batch.MovedCount > 0 {
			if task.TaskID != "" {
				_ = n.store.UpdateTask(context.Background(), task.TaskID, "running", "Syncing sidecars...", 99, "")
				n.notify()
			}
			seen := map[identity.MediaID]bool{}
			for _, it := range plan.Items {
				if it.Status == "ready" && it.MediaID != "" && !seen[it.MediaID] {
					seen[it.MediaID] = true
					if ok, _ := n.SyncWorkSidecars(ctx, it.MediaID); ok {
						sidecarsSynced++
					}
				}
			}
		}
	}
	tStatus := "completed"
	if batch.FailedCount > 0 {
		tStatus = "needs_attention"
	}
	detail := fmt.Sprintf("Moved %d files · %d conflicts skipped · %d failed", batch.MovedCount, batch.ConflictCount, batch.FailedCount)
	if sidecarsSynced > 0 {
		detail += fmt.Sprintf(" · %d sidecars synced", sidecarsSynced)
	}
	_ = n.store.UpdateTask(ctx, task.TaskID, tStatus, detail, 100, "")
	n.notify()
	if batch.MovedCount > 0 || batch.FailedCount > 0 {
		n.emitTaskNotification("organize", task.Title, tStatus, batch.MovedCount)
	}
	return batch, nil
}

// AutoOrganizeHighConfidence organizes unambiguous, non-pending-review files
// with status "ready" for libraryID. Uncoded/local files are included when
// libraryID configures MissingCodeFolder (preserving original filenames) and
// skipped otherwise.
func (n *Node) AutoOrganizeHighConfidence(ctx context.Context, libraryID identity.LibraryID) (storage.OrganizeBatch, error) {
	return n.autoOrganizeLibrary(ctx, libraryID, false)
}

func (n *Node) autoOrganizeLibrary(ctx context.Context, libraryID identity.LibraryID, allowSyncedRelocate bool) (storage.OrganizeBatch, error) {
	n.orgOpMu.Lock()
	defer n.orgOpMu.Unlock()
	if tasks, terr := n.store.ListTasks(ctx, 50); terr == nil {
		for _, t := range tasks {
			if t.Kind == "organize" && (t.Status == "running" || t.Status == "paused") && t.LibraryID == string(libraryID) {
				return storage.OrganizeBatch{}, nil
			}
		}
	}
	lib, err := n.findLibrary(ctx, libraryID)
	if err != nil {
		return storage.OrganizeBatch{}, err
	}
	allowUncoded := strings.TrimSpace(lib.MissingCodeFolder) != ""
	plan, err := organize.PlanLibrary(ctx, n.store, lib, "")
	if err != nil {
		return storage.OrganizeBatch{}, err
	}
	filtered := organize.Plan{
		LibraryID:   plan.LibraryID,
		LibraryName: plan.LibraryName,
		Template:    plan.Template,
	}
	hasSyncPeer := false
	if !allowSyncedRelocate {
		if perms, perr := n.store.ListLibraryPeerPermissions(ctx, libraryID); perr == nil {
			for _, p := range perms {
				if p.SyncMode == storage.SyncModeSync {
					hasSyncPeer = true
					break
				}
			}
		}
	}
	for _, it := range plan.Items {
		if it.Status != "ready" {
			continue
		}
		if hasSyncPeer {
			if smf, serr := n.store.GetSyncMediaFile(ctx, it.FileID); serr == nil && smf.PathRev > 0 {
				continue
			}
		}
		w, werr := n.store.GetWork(ctx, it.MediaID)
		if werr != nil || w.ReviewState == "pending" {
			continue
		}
		if (w.Namespace == "local" || strings.TrimSpace(w.Code) == "") && !allowUncoded {
			continue
		}
		filtered.Items = append(filtered.Items, it)
		filtered.ReadyCount++
		if it.CrossVolume {
			filtered.CrossVolCount++
		}
	}
	if filtered.ReadyCount == 0 {
		return storage.OrganizeBatch{}, nil
	}
	return n.applyLibraryOrganizePlanLocked(ctx, filtered, false)
}

// triggerAutoOrganize schedules a coalesced background auto-organize pass for
// libraryID when it has formally entered Organize mode and has not enabled
// OrganizeConfirmChanges.
// Inputs: libraryID and allowSyncedRelocate (true after local metadata or
// organize-rule changes so previously synced files relocate and propagate
// 0-byte moves via path_rev).
func (n *Node) triggerAutoOrganize(libraryID identity.LibraryID, allowSyncedRelocate bool) {
	ctx, _ := n.workGeneration()
	if libraryID == "" || ctx == nil {
		return
	}
	n.orgAutoMu.Lock()
	if n.orgAutoClosed {
		n.orgAutoMu.Unlock()
		return
	}
	if n.orgAutoRunning[libraryID] {
		n.orgAutoPending[libraryID] = true
		if allowSyncedRelocate {
			n.orgAutoPendingMeta[libraryID] = true
		}
		n.orgAutoMu.Unlock()
		return
	}
	n.orgAutoRunning[libraryID] = true
	n.orgAutoWg.Add(1)
	n.orgAutoMu.Unlock()

	go func(relocate bool) {
		defer n.orgAutoWg.Done()
		for {
			if ctx.Err() == nil {
				if lib, err := n.store.GetLibrary(ctx, libraryID); err == nil &&
					lib.SidecarsInLibrary() && !lib.OrganizeConfirmChanges && !n.isOfflineCacheLibrary(lib) {
					_, _ = n.autoOrganizeLibrary(ctx, libraryID, relocate)
				}
			}
			n.orgAutoMu.Lock()
			again := !n.orgAutoClosed && n.orgAutoPending[libraryID]
			nextRelocate := n.orgAutoPendingMeta[libraryID]
			delete(n.orgAutoPending, libraryID)
			delete(n.orgAutoPendingMeta, libraryID)
			if !again || ctx.Err() != nil {
				delete(n.orgAutoRunning, libraryID)
				n.orgAutoMu.Unlock()
				return
			}
			n.orgAutoMu.Unlock()
			relocate = nextRelocate
		}
	}(allowSyncedRelocate)
}

func (n *Node) triggerAutoOrganizeForMedia(ctx context.Context, mediaID identity.MediaID) {
	files, err := n.store.ListMediaFiles(ctx, mediaID)
	if err != nil {
		return
	}
	seen := map[identity.LibraryID]bool{}
	for _, f := range files {
		if !f.Available || f.FileRole == identity.FileRoleOfflineCache || f.LibraryID == "" || seen[f.LibraryID] {
			continue
		}
		seen[f.LibraryID] = true
		n.triggerAutoOrganize(f.LibraryID, true)
	}
}

// ApplyLibraryOrganize builds a Dry Run plan for libraryID and executes it via
// ApplyLibraryOrganizePlan. Callers with a previewed plan should call
// ApplyLibraryOrganizePlan directly.
func (n *Node) ApplyLibraryOrganize(ctx context.Context, libraryID identity.LibraryID, templateOverride string) (storage.OrganizeBatch, error) {
	plan, err := n.PlanLibraryOrganize(ctx, libraryID, templateOverride)
	if err != nil {
		return storage.OrganizeBatch{}, err
	}
	return n.ApplyLibraryOrganizePlan(ctx, plan)
}

// ListOrganizeBatches returns recent undoable organize batches.
func (n *Node) ListOrganizeBatches(ctx context.Context, libraryID identity.LibraryID, limit int) ([]storage.OrganizeBatch, error) {
	return n.store.ListOrganizeBatches(ctx, string(libraryID), limit)
}

// UndoOrganizeBatch reverses a committed organize batch using its recovery journal,
// suppresses watcher feedback on moved paths, and notifies sync peers.
func (n *Node) UndoOrganizeBatch(ctx context.Context, batchID string) error {
	n.orgOpMu.Lock()
	var libID identity.LibraryID
	if batches, err := n.store.ListOrganizeBatches(ctx, "", 200); err == nil {
		for _, b := range batches {
			if b.BatchID == batchID {
				libID = identity.LibraryID(b.LibraryID)
				break
			}
		}
	}
	if err := organize.UndoBatch(ctx, n.store, batchID); err != nil {
		n.orgOpMu.Unlock()
		return err
	}
	n.recordOrganizeOpsWithWatcher(ctx, batchID, true)
	n.orgOpMu.Unlock()
	if libID != "" {
		n.notifyPeersIfReady(ctx, libID, "files")
	}
	n.notify()
	return nil
}

func (n *Node) recordOrganizeOpsWithWatcher(ctx context.Context, batchID string, undone bool) {
	if batchID == "" {
		return
	}
	n.mu.RLock()
	w := n.watcher
	n.mu.RUnlock()
	if w == nil {
		return
	}
	ops, err := n.store.ListOrganizeOps(ctx, batchID)
	if err != nil {
		return
	}
	for _, op := range ops {
		srcAbs := filepath.Join(op.SrcRoot, filepath.FromSlash(op.SrcRel))
		dstAbs := filepath.Join(op.DstRoot, filepath.FromSlash(op.DstRel))
		if !undone {
			if op.Stage != "done" && op.Stage != "db_committed" && op.Status != "moved" {
				continue
			}
			w.Forget(srcAbs)
			w.RecordKnown(dstAbs)
			for _, c := range op.CompanionsMoved {
				w.Forget(filepath.Join(op.SrcRoot, filepath.FromSlash(c.SrcRel)))
				w.RecordKnown(filepath.Join(op.DstRoot, filepath.FromSlash(c.DstRel)))
			}
		} else {
			if op.Stage != "undone" && op.Status != "undone" {
				continue
			}
			w.Forget(dstAbs)
			w.RecordKnown(srcAbs)
			comps := op.CompanionsMoved
			if len(comps) == 0 {
				comps = op.Companions
			}
			for _, c := range comps {
				w.Forget(filepath.Join(op.DstRoot, filepath.FromSlash(c.DstRel)))
				w.RecordKnown(filepath.Join(op.SrcRoot, filepath.FromSlash(c.SrcRel)))
			}
		}
	}
}

// ListTasks returns recent Task Center jobs.
func (n *Node) ListTasks(ctx context.Context, limit int) ([]storage.TaskRecord, error) {
	return n.store.ListTasks(ctx, limit)
}

func (n *Node) RegisterTask(parent context.Context, taskID string) (context.Context, func()) {
	return n.registerTaskForLibrary(parent, taskID, "")
}

func (n *Node) registerTaskForLibrary(parent context.Context, taskID string, libraryID identity.LibraryID) (context.Context, func()) {
	if taskID == "" {
		return parent, func() {}
	}
	tctx, cancel := context.WithCancel(parent)
	n.taskMu.Lock()
	if n.taskCancels == nil {
		n.taskCancels = map[string]context.CancelFunc{}
	}
	if n.taskLibs == nil {
		n.taskLibs = map[string]identity.LibraryID{}
	}
	n.taskCancels[taskID] = cancel
	if libraryID != "" {
		n.taskLibs[taskID] = libraryID
	}
	n.taskMu.Unlock()
	return tctx, func() {
		cancel()
		n.taskMu.Lock()
		delete(n.taskCancels, taskID)
		delete(n.taskPaused, taskID)
		delete(n.taskVerifyPaused, taskID)
		delete(n.taskLibs, taskID)
		n.taskMu.Unlock()
	}
}

func (n *Node) cancelLibraryTasks(libraryID identity.LibraryID) {
	if libraryID == "" {
		return
	}
	n.taskMu.Lock()
	var cancels []context.CancelFunc
	for tid, lid := range n.taskLibs {
		if lid == libraryID {
			if fn := n.taskCancels[tid]; fn != nil {
				cancels = append(cancels, fn)
			}
			delete(n.taskPaused, tid)
			delete(n.taskVerifyPaused, tid)
		}
	}
	n.taskMu.Unlock()
	for _, fn := range cancels {
		fn()
	}
}

func (n *Node) isTaskPaused(taskID string) bool {
	if taskID == "" {
		return false
	}
	n.taskMu.Lock()
	defer n.taskMu.Unlock()
	return n.taskPaused[taskID]
}

func (n *Node) waitIfTaskPaused(ctx context.Context, taskID string) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n.taskMu.Lock()
		paused := n.taskPaused[taskID]
		n.taskMu.Unlock()
		if !paused {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(150 * time.Millisecond):
		}
	}
}

// PauseTask pauses a running task loop until ResumeTask or CancelTask is called.
func (n *Node) PauseTask(ctx context.Context, taskID string) error {
	n.taskMu.Lock()
	if n.taskPaused == nil {
		n.taskPaused = map[string]bool{}
	}
	n.taskPaused[taskID] = true
	n.taskMu.Unlock()
	if err := n.store.UpdateTask(ctx, taskID, "paused", "Paused", -1, ""); err != nil {
		return err
	}
	n.notify()
	return nil
}

// ResumeTask resumes a previously paused running task.
func (n *Node) ResumeTask(ctx context.Context, taskID string) error {
	n.taskMu.Lock()
	delete(n.taskPaused, taskID)
	waiting := n.taskVerifyPaused[taskID]
	n.taskMu.Unlock()
	status, detail := "running", "Resumed"
	if waiting {
		status, detail = "paused", "verification_required"
	}
	if err := n.store.UpdateTask(ctx, taskID, status, detail, -1, ""); err != nil {
		return err
	}
	n.notify()
	return nil
}

// CancelTask cancels a running task's context immediately and marks it cancelled
// in Task Center.
func (n *Node) CancelTask(ctx context.Context, taskID string) error {
	n.taskMu.Lock()
	cancel := n.taskCancels[taskID]
	delete(n.taskPaused, taskID)
	delete(n.taskVerifyPaused, taskID)
	n.taskMu.Unlock()
	if cancel != nil {
		cancel()
	}
	if err := n.store.UpdateTask(ctx, taskID, "cancelled", "Cancelled", -1, ""); err != nil {
		return err
	}
	n.notify()
	return nil
}

// ClearFinishedTasks removes completed and cancelled jobs from Task Center.
func (n *Node) ClearFinishedTasks(ctx context.Context) error {
	if err := n.store.ClearFinishedTasks(ctx); err != nil {
		return err
	}
	n.notify()
	return nil
}

// DismissTask removes a single non-active task (such as a failed, warning, or
// needs_attention alert) from Task Center.
func (n *Node) DismissTask(ctx context.Context, taskID string) error {
	if err := n.store.DeleteTask(ctx, taskID); err != nil {
		return err
	}
	n.notify()
	return nil
}

// ClearAttentionTasks removes all failed, warning, error, and needs_attention
// task alerts from Task Center.
func (n *Node) ClearAttentionTasks(ctx context.Context) error {
	if err := n.store.ClearAttentionTasks(ctx); err != nil {
		return err
	}
	n.notify()
	return nil
}

// ImportProgress reports a host connector's current phase and progress.
type ImportProgress struct {
	Phase                   string
	Current, Total, Percent int
}

// ImportSummary reports the connector's final match counts without retaining source records.
type ImportSummary struct{ MatchedCount, ConflictCount, UnmatchedCount int }

// RunImport runs an authorized host import with task cancellation, progress and sidecar updates.
// Inputs: libraryID optionally scopes the job, run receives the cancellable task context.
// Side effects: records the task and refreshes peers and organization after successful matches.
func (n *Node) RunImport(ctx context.Context, libraryID identity.LibraryID, run func(context.Context, func(ImportProgress)) (ImportSummary, error)) error {
	task, _ := n.store.CreateTask(ctx, storage.TaskRecord{
		Kind:      "import",
		Title:     "Import",
		Detail:    "Starting import",
		Status:    "running",
		LibraryID: string(libraryID),
	})
	n.notify()

	taskCtx, cleanup := n.registerTaskForLibrary(ctx, task.TaskID, libraryID)
	defer cleanup()

	var progMu sync.Mutex
	lastPhase := ""
	lastCurrent := 0
	var lastUpdate time.Time

	onProgress := func(u ImportProgress) {
		if task.TaskID != "" {
			if n.isTaskPaused(task.TaskID) {
				_ = n.waitIfTaskPaused(taskCtx, task.TaskID)
				if taskCtx.Err() != nil {
					return
				}
			}
			now := time.Now()
			progMu.Lock()
			delta := u.Current - lastCurrent
			if delta < 0 {
				delta = -delta
			}
			shouldEmit := u.Phase != lastPhase || u.Phase == "done" || u.Percent >= 100 ||
				delta >= 25 || now.Sub(lastUpdate) >= 250*time.Millisecond
			if shouldEmit {
				lastPhase = u.Phase
				lastCurrent = u.Current
				lastUpdate = now
			}
			progMu.Unlock()
			if shouldEmit && !n.isTaskPaused(task.TaskID) {
				detail := fmt.Sprintf("%s · %d / %d", u.Phase, u.Current, u.Total)
				_ = n.store.UpdateTask(context.Background(), task.TaskID, "running", detail, u.Percent, "")
				n.notify()
			}
		}
	}
	rep, err := run(taskCtx, onProgress)
	if err != nil {
		status := "failed"
		if errors.Is(err, context.Canceled) || errors.Is(taskCtx.Err(), context.Canceled) {
			status = "cancelled"
		}
		if task.TaskID != "" {
			_ = n.store.UpdateTask(context.Background(), task.TaskID, status, storage.RedactLog(err.Error()), -1, err.Error())
		}
		n.notify()
		return err
	}
	if task.TaskID != "" {
		detail := fmt.Sprintf("Matched %d · Conflicts %d · Unmatched %d", rep.MatchedCount, rep.ConflictCount, rep.UnmatchedCount)
		_ = n.store.UpdateTask(context.Background(), task.TaskID, "completed", detail, 100, "")
	}
	if rep.MatchedCount > 0 {
		if libraryID != "" {
			_, _ = n.SyncLibrarySidecars(ctx, libraryID)
			n.notifyPeersIfReady(ctx, libraryID, "metadata")
			n.triggerAutoOrganize(libraryID, true)
		} else if libs, lerr := n.store.ListLibraries(ctx); lerr == nil {
			for _, l := range libs {
				if l.SidecarsInLibrary() {
					_, _ = n.SyncLibrarySidecars(ctx, l.LibraryID)
					n.triggerAutoOrganize(l.LibraryID, true)
				}
			}
		}
	}
	n.notify()
	return nil
}

// ListImportBatches returns recent completed migration batches.
func (n *Node) ListImportBatches(ctx context.Context, limit int) ([]storage.ImportBatch, error) {
	return n.store.ListImportBatches(ctx, limit)
}

func (n *Node) findLibrary(ctx context.Context, libraryID identity.LibraryID) (storage.Library, error) {
	libs, err := n.store.ListLibraries(ctx)
	if err != nil {
		return storage.Library{}, err
	}
	for _, l := range libs {
		if l.LibraryID == libraryID {
			return l, nil
		}
	}
	return storage.Library{}, fmt.Errorf("core: library %q not found", libraryID)
}
