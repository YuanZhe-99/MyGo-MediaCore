package fetchcore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// Continuation retains only the original work's candidates and blocked lookups in memory.
// The worker owns it until park, then Engine.mu protects it until the single wakeup.
type Continuation struct {
	engine                                 *Engine
	ctx                                    context.Context
	taskID                                 string
	mediaID                                identity.MediaID
	opts                                   FetchOptions
	ready                                  chan<- *Continuation
	requests                               map[string]*blockedLookup
	partial                                map[string]bool
	disabled                               map[string]bool
	issues                                 []string
	candidates                             []Candidate
	order, logs                            []string
	targets, locked                        map[string]bool
	current                                map[string]string
	reviewed, incomplete, parked, resuming bool
}

// WorkResult reports one worker pass. A waiting work has no final counters until Resume.
type WorkResult struct {
	Updated, Conflict   bool
	Logs, PausedSources []string
	Waiting             *Continuation
}

// blockedLookup binds a failed operation to the concrete adapter and the original query.
type blockedLookup struct {
	group, member Provider
	query         LookupQuery
	url           string
	cancel        context.CancelFunc
	original      bool
	login         bool
}

// sessionKey scopes a temporary credential to a single adapter call.
type sessionKey struct{}

// retrySession restricts user-authorized reads to the exact origin of a single verification.
type retrySession struct {
	origin, cookie string
	read           func(context.Context, string, int64) (string, int, error)
}

// origin includes the scheme and port when comparing authorized HTTP destinations.
func origin(u *url.URL) string { return u.Scheme + "://" + u.Host }

// usableCache disregards ambiguous historical chain misses while keeping successful matches.
func usableCache(p Provider, entry storage.FetchCacheEntry) bool {
	_, chain := p.(*ChainProvider)
	return !chain || entry.Status == "ok" || entry.PayloadJSON == `{"complete":true}`
}

// cacheCandidate stores normalized matches without retaining incomplete chain responses.
func (e *Engine) cacheCandidate(ctx context.Context, id identity.MediaID, p Provider, c Candidate) {
	payload, err := json.Marshal(c)
	if err != nil {
		return
	}
	key := fmt.Sprintf("%s:%s:%s", id, p.ID(), p.Version())
	_ = e.store.PutFetchCache(ctx, storage.FetchCacheEntry{CacheKey: key, MediaID: id, ProviderID: p.ID(), ProviderVersion: p.Version(), Status: "ok", PayloadJSON: string(payload)}, e.cacheTTL)
}

// lookupStatus exposes a fixed vocabulary without persisting upstream errors or raw responses.
func lookupStatus(err error) string {
	var gate *ChallengeError
	switch {
	case err == nil:
		return "matched"
	case errors.Is(err, ErrNotFound):
		return "no_match"
	case errors.As(err, &gate) && gate.IsChallenge:
		return "verification_required"
	case errors.Is(err, ErrAccessBlocked):
		return "blocked"
	case errors.Is(err, ErrUnauthorized):
		return "waiting_auth"
	case errors.Is(err, ErrRateLimited):
		return "rate_limited"
	case errors.Is(err, ErrLayoutChanged):
		return "layout_changed"
	default:
		return "network_error"
	}
}

// StartWork processes a work or returns a continuation that will be sent to ready exactly once.
// Inputs: ready must have capacity for every work in this task, including cancelled ones.
func (e *Engine) StartWork(ctx context.Context, id identity.MediaID, opts FetchOptions, taskID string, ready chan<- *Continuation) (WorkResult, error) {
	if taskID == "" || cap(ready) == 0 {
		return WorkResult{}, errors.New("fetch: task and buffered continuation queue required")
	}
	w := &Continuation{engine: e, ctx: ctx, taskID: taskID, mediaID: id, opts: opts, ready: ready}
	e.mu.Lock()
	e.running[w] = true
	e.mu.Unlock()
	defer func() {
		e.mu.Lock()
		delete(e.running, w)
		e.mu.Unlock()
	}()
	var result WorkResult
	var err error
	result.Updated, result.Conflict, result.Logs, err = e.fetchWork(ctx, id, opts, w)
	result.PausedSources = w.issues
	if w.parked {
		result.Waiting = w
	}
	return result, err
}

// Resume applies retained candidates with fresh field locks, review state and the original batch ID.
func (w *Continuation) Resume() (WorkResult, error) {
	w.engine.mu.Lock()
	if len(w.requests) != 0 || w.resuming {
		w.engine.mu.Unlock()
		return WorkResult{}, errors.New("fetch: continuation not ready")
	}
	w.resuming = true
	w.engine.mu.Unlock()
	slices.SortStableFunc(w.candidates, func(a, b Candidate) int {
		return slices.Index(w.order, a.ProviderID) - slices.Index(w.order, b.ProviderID)
	})
	var result WorkResult
	var err error
	result.Updated, result.Conflict, result.Logs, err = w.engine.fetchWork(w.ctx, w.mediaID, w.opts, w)
	return result, err
}

// blocked joins a live item challenge or honors an explicit skip. A standalone
// homepage probe says nothing about access to the requested item. Retire that
// generation before the first real lookup, except during an active recheck.
func (w *Continuation) blocked(group, member Provider, q LookupQuery) bool {
	e := w.engine
	id := member.ID()
	e.mu.Lock()
	ch, found := e.challenges[id]
	if found && w.taskID != "" && !ch.Rechecking && len(e.waiters[id]) == 0 {
		if spec, ok := findSiteSpec(id); ok && ch.URL == spec.ProbeURL {
			e.clearChallengeLocked(id)
			found = false
		}
	}
	skipped := e.skippedSites[id]
	e.mu.Unlock()
	if found {
		w.remember(group, member, q, ch.URL)
		w.requests[member.ID()].login = ch.LastError == "waiting_auth"
	}
	if skipped {
		w.incomplete = true
	}
	return found || skipped
}

// remember collects requests visited by this lookup before deciding whether gaps remain.
func (w *Continuation) remember(group, member Provider, q LookupQuery, target string) {
	if w.requests == nil {
		w.requests = make(map[string]*blockedLookup)
	}
	w.requests[member.ID()] = &blockedLookup{group: group, member: member, query: q, url: target}
	w.incomplete = true
}

// outcome records the actual member and prevents partial negative cache entries.
func (w *Continuation) outcome(group, member Provider, q LookupQuery, latency int, err error) {
	if err != nil && !errors.Is(err, ErrNotFound) && !errors.Is(err, ErrNamespaceSkip) {
		w.incomplete = true
	}
	w.engine.recordLookup(member.ID(), latency, err, w.taskID == "")
	var gate *ChallengeError
	if errors.As(err, &gate) && gate.IsChallenge {
		w.remember(group, member, q, gate.URL)
		w.requests[member.ID()].original = true
	} else if w.taskID != "" && errors.Is(err, ErrUnauthorized) && !errors.Is(err, ErrMissingCredential) {
		// Only a registered, cookie-capable origin can accept a temporary sign-in.
		sp, ok := findSiteSpec(member.ID())
		u, parseErr := url.Parse(sp.ProbeURL)
		if ok && sp.AuthMode == SiteAuthOptionalCookie && parseErr == nil && u.Scheme == "https" && u.Hostname() != "" && u.User == nil {
			w.remember(group, member, q, sp.ProbeURL)
			op := w.requests[member.ID()]
			op.original, op.login = true, true
		}
	}
}

// waitingForLogin distinguishes a recoverable member login from group-wide authorization failure.
func (w *Continuation) waitingForLogin(group string) bool {
	for _, op := range w.requests {
		if op.login && op.group.ID() == group {
			return true
		}
	}
	return false
}

// needsLookup gives explicit target fields precedence over the ordinary first-match policy.
func (w *Continuation) needsLookup() bool {
	if w.opts.Mode != ModeFields || len(w.targets) == 0 {
		if need := catalog().NeedsMore; need != nil {
			return need(w.opts, w.current, w.locked, w.candidates)
		}
		for _, op := range w.requests {
			if w.partial[op.group.ID()] {
				return true
			}
		}
		return len(w.candidates) == 0
	}
	for field := range w.targets {
		if w.locked[field] || w.reviewed && w.current[field] != "" {
			continue
		}
		if !slices.ContainsFunc(w.candidates, func(c Candidate) bool {
			switch field {
			case "avatar":
				return len(c.PerformerAvatars) > 0
			case "cover":
				return c.CoverURL != ""
			default:
				return c.FieldMap()[field] != ""
			}
		}) {
			return true
		}
	}
	return false
}

// park registers all dependencies together so a retry can never race a half-registered work.
func (w *Continuation) park() bool {
	if !w.needsLookup() {
		return false
	}
	e := w.engine
	e.mu.Lock()
	defer e.mu.Unlock()
	for id, op := range w.requests {
		if e.skippedSites[id] || w.disabled[op.group.ID()] {
			delete(w.requests, id)
			continue
		}
		e.recordChallengeLocked(id, op.url)
		ch := e.challenges[id]
		ch.GroupID = op.group.ID()
		if op.login && len(e.waiters[id]) == 0 {
			ch.LastError = "waiting_auth"
		}
		e.challenges[id] = ch
		if e.waiters[id] == nil {
			e.waiters[id] = make(map[*Continuation]*blockedLookup)
		}
		e.waiters[id][w] = op
	}
	w.parked = len(w.requests) > 0
	return w.parked
}

// clearChallengeLocked removes a completed prompt independently of any saved credential.
func (e *Engine) clearChallengeLocked(id string) {
	delete(e.challenges, id)
	delete(e.waiters, id)
	st := e.siteStatus[id]
	st.NeedsVerify, st.ChallengeURL = false, ""
	if st.SiteID != "" {
		e.siteStatus[id] = st
	}
}

// detachLocked releases one dependency and schedules the final merge when the last one leaves.
func (e *Engine) detachLocked(id string, w *Continuation) {
	op := e.waiters[id][w]
	if op == nil {
		return
	}
	if op.cancel != nil {
		op.cancel()
	}
	delete(w.requests, id)
	delete(e.waiters[id], w)
	if len(e.waiters[id]) == 0 {
		e.clearChallengeLocked(id)
	}
	if len(w.requests) == 0 {
		w.ready <- w
	}
}

// Cancel releases the work's retained lookups without affecting other callers at the same site.
func (w *Continuation) Cancel() {
	e := w.engine
	e.mu.Lock()
	defer e.mu.Unlock()
	for id := range w.requests {
		e.detachLocked(id, w)
	}
}

// DropProvider removes waits when a provider is disabled, removed or its endpoint changes.
// An empty library applies to all pending tasks for this provider.
func (e *Engine) DropProvider(group string, library identity.LibraryID) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for w := range e.running {
		if library == "" || w.opts.LibraryID == library {
			if w.disabled == nil {
				w.disabled = map[string]bool{}
			}
			w.disabled[group] = true
		}
	}
	if library == "" {
		for id, ch := range e.challenges {
			if ch.GroupID == group && len(e.waiters[id]) == 0 {
				e.clearChallengeLocked(id)
			}
		}
	}
	for id, pending := range e.waiters {
		for w, op := range pending {
			if op.group.ID() == group && (library == "" || w.opts.LibraryID == library) {
				e.detachLocked(id, w)
			}
		}
	}
}

// Recheck repeats original lookups for one generation. Each valid response is consumed once.
// Side effects: failed requests remain queued and notify reports state changes outside the mutex.
func (e *Engine) Recheck(ctx context.Context, sid, generation, cookie string, notify func()) error {
	_, _, err := e.recheck(ctx, sid, generation, retrySession{cookie: cookie}, notify)
	return err
}

// VerifiedProvider can resume from a specific page in a user-approved browser session.
// LookupVerified must validate the page against q and use DoMetadataGET for reads.
// The URL is ephemeral and must never be logged, cached or treated as proof of identity.
type VerifiedProvider interface {
	Provider
	LookupVerified(ctx context.Context, q LookupQuery, target string) (Candidate, error)
}

// RecheckInBrowser repeats the original metadata reads in a user-approved private view.
// A standalone probe checks reachability only and returns zero work counts.
// The reader receives the exact HTTPS URL and the byte limit. Only the adapter can confirm a match.
// Returns: counts of matches and definite misses, including any completed before a later failure.
func (e *Engine) RecheckInBrowser(ctx context.Context, sid, generation string, read func(context.Context, string, int64) (string, int, error), notify func()) (int, int, error) {
	if generation == "" || read == nil {
		return 0, 0, ErrUnauthorized
	}
	return e.recheck(ctx, sid, generation, retrySession{read: read}, notify)
}

// recheck serializes a site's pending lookups, starting with the page the user just checked.
func (e *Engine) recheck(ctx context.Context, sid, generation string, session retrySession, notify func()) (matched, missed int, result error) {
	if err := ctx.Err(); err != nil {
		return 0, 0, err
	}
	if notify == nil {
		notify = func() {}
	}
	e.mu.Lock()
	ch, ok := e.challenges[sid]
	probeOnly := len(e.waiters[sid]) == 0
	if !ok || ch.Rechecking || probeOnly && session.read == nil || generation != "" && ch.Generation != generation {
		e.mu.Unlock()
		return 0, 0, errors.New("fetch: no matching pending lookup")
	}
	if session.cookie != "" || session.read != nil {
		spec, ok := findSiteSpec(sid)
		u, err := url.Parse(ch.URL)
		probe, probeErr := url.Parse(spec.ProbeURL)
		// A registered public site can be read inside its private browser. It
		// never accepts cookie handoff, and API keys stay out of browser retries.
		allowed := spec.AuthMode == SiteAuthOptionalCookie || spec.AuthMode == SiteAuthNone && session.read != nil && session.cookie == ""
		if !ok || !allowed || err != nil || u.Scheme != "https" || u.User != nil || u.Hostname() == "" || u.Fragment != "" || probeErr != nil || probe.User != nil || !strings.EqualFold(origin(u), origin(probe)) || strings.ContainsAny(session.cookie, "\r\n") {
			e.mu.Unlock()
			return 0, 0, errors.New("fetch: session not supported for this site")
		}
		session.origin = origin(u)
		ctx = context.WithValue(ctx, sessionKey{}, session)
	}
	limiter := e.limiter
	ch.Rechecking = true
	e.challenges[sid] = ch
	e.mu.Unlock()
	notify()
	defer notify()
	if probeOnly {
		// A probe never publishes metadata or saves access for future tasks. If
		// work arrived meanwhile it needs its own confirmation and generation.
		body, err := DoMetadataGET(ctx, nil, limiter, ch.URL, nil)
		if err == nil && len(body) == 0 {
			err = ErrLayoutChanged
		}
		e.mu.Lock()
		defer e.mu.Unlock()
		current := e.challenges[sid]
		if current.Generation != ch.Generation {
			return 0, 0, context.Canceled
		}
		if err == nil && len(e.waiters[sid]) == 0 {
			e.clearChallengeLocked(sid)
			st := e.siteStatus[sid]
			st.Status = "ready"
			e.siteStatus[sid] = st
		} else {
			current.Rechecking = false
			current.Generation = string(identity.NewFileID())
			if err != nil {
				current.LastError = lookupStatus(err)
			}
			e.challenges[sid] = current
		}
		return 0, 0, err
	}
	for {
		e.mu.Lock()
		current := e.challenges[sid]
		if current.Generation != ch.Generation || len(e.waiters[sid]) == 0 {
			e.mu.Unlock()
			if matched+missed == 0 {
				return 0, 0, context.Canceled
			}
			return matched, missed, nil
		}
		var work *Continuation
		var op *blockedLookup
		for w, req := range e.waiters[sid] {
			if op == nil || req.original && !op.original {
				work, op = w, req
			}
			if req.original && req.url == current.URL {
				work, op = w, req
				break
			}
		}
		if work.ctx.Err() != nil {
			e.detachLocked(sid, work)
			e.mu.Unlock()
			continue
		}
		requestCtx, cancel := context.WithCancel(ctx)
		op.cancel = cancel
		stop := context.AfterFunc(work.ctx, cancel)
		// A joined request can share the session, but it never inherits another item's page.
		verified, canResume := op.member.(VerifiedProvider)
		resumePage := session.read != nil && canResume && op.original && op.url == current.URL && current.LastError == "verification_required"
		e.mu.Unlock()
		start := time.Now()
		var cand Candidate
		var err error
		if resumePage {
			cand, err = verified.LookupVerified(requestCtx, op.query, current.URL)
		} else {
			cand, err = op.member.Lookup(requestCtx, op.query)
		}
		stop()
		cancel()
		e.mu.Lock()
		if e.waiters[sid][work] != op {
			e.mu.Unlock()
			continue
		}
		if work.ctx.Err() != nil {
			e.detachLocked(sid, work)
			e.mu.Unlock()
			continue
		}
		if ctx.Err() != nil {
			err = ctx.Err()
		}
		if err != nil && !errors.Is(err, ErrNotFound) {
			var gate *ChallengeError
			if errors.As(err, &gate) && gate.IsChallenge && isValidHTTPURL(gate.URL) {
				next, _ := url.Parse(gate.URL)
				base, parseErr := url.Parse(current.URL)
				if parseErr == nil && next.Fragment == "" && strings.EqualFold(origin(next), origin(base)) {
					current.URL, op.url, op.original = gate.URL, gate.URL, true
				}
			} else if errors.Is(err, ErrUnauthorized) {
				if spec, ok := findSiteSpec(sid); ok && spec.AuthMode == SiteAuthOptionalCookie && isValidHTTPURL(spec.ProbeURL) {
					current.URL = spec.ProbeURL
				}
			}
			current.Rechecking = false
			current.Generation = string(identity.NewFileID())
			current.LastError = lookupStatus(err)
			e.challenges[sid] = current
			e.mu.Unlock()
			e.recordLookup(sid, int(time.Since(start).Milliseconds()), err, false)
			for _, kind := range []error{ErrAccessBlocked, ErrUnauthorized, ErrRateLimited, ErrLayoutChanged, context.Canceled, context.DeadlineExceeded} {
				if errors.Is(err, kind) {
					return matched, missed, kind
				}
			}
			return matched, missed, errors.New("fetch: network error")
		}
		if err == nil {
			matched++
		} else {
			missed++
		}
		cache := err == nil
		if err == nil {
			groupID := op.group.ID()
			if chain, ok := op.group.(*ChainProvider); ok && chain.MergeMember != nil {
				i := slices.IndexFunc(work.candidates, func(c Candidate) bool { return c.ProviderID == groupID })
				if i < 0 {
					i = len(work.candidates)
					work.candidates = append(work.candidates, Candidate{})
				}
				more := chain.MergeMember(&work.candidates[i], cand)
				work.candidates[i].ProviderID = groupID
				cand = work.candidates[i]
				cache = !more
				if !more {
					delete(work.partial, groupID)
				} else {
					if work.partial == nil {
						work.partial = map[string]bool{}
					}
					work.partial[groupID] = true
				}
			} else {
				cand.ProviderID = groupID
				work.candidates = append(work.candidates, cand)
			}
		}
		work.logs = append(work.logs, fmt.Sprintf("[fetch] %s %s", sid, lookupStatus(err)))
		e.detachLocked(sid, work)
		if len(work.requests) > 0 && !work.needsLookup() {
			for other := range work.requests {
				e.detachLocked(other, work)
			}
		}
		e.mu.Unlock()
		e.recordLookup(sid, int(time.Since(start).Milliseconds()), err, false)
		if cache {
			e.cacheCandidate(ctx, work.mediaID, op.group, cand)
		}
		notify()
	}
}
