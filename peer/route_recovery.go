package peer

import (
	"context"
	"net"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/YuanZhe-99/MyGo-Network/nodeid"
)

// recoveryKey separates pairing pins even when devices share a network address.
type recoveryKey struct {
	generation context.Context
	device     nodeid.NodeID
	pin        string
}

// newRecoveryKey canonicalizes the wire identity before sharing any route evidence.
func newRecoveryKey(gen context.Context, device, pin string) recoveryKey {
	id, err := nodeid.Parse(device)
	if gen == nil || err != nil || id.IsZero() || !validCertificateHex(pin, 64) {
		return recoveryKey{}
	}
	return recoveryKey{gen, id, strings.ToLower(pin)}
}

// routeRecovery shares discovery work, never HTTP requests or their bodies.
type routeRecovery struct {
	mu      sync.Mutex
	entries map[recoveryKey]*recoveryEntry
}

// recoveryEntry keeps untrusted discovery answers separate from authenticated paths.
type recoveryEntry struct {
	flight     *recoveryFlight
	paths      []storage.PeerEndpoint
	retry      time.Time
	delay      time.Duration
	verified   storage.PeerEndpoint
	recovered  bool
	validUntil time.Time
}

// recoveryFlight belongs to the route generation and is canceled by its final waiter.
type recoveryFlight struct {
	done    chan struct{}
	cancel  context.CancelFunc
	waiters int
	paths   []storage.PeerEndpoint
}

// entryLocked bounds retained identities without evicting live lookups.
func (r *routeRecovery) entryLocked(key recoveryKey, now time.Time) *recoveryEntry {
	if r.entries == nil {
		r.entries = make(map[recoveryKey]*recoveryEntry)
	}
	if e := r.entries[key]; e != nil {
		return e
	}
	const limit = 256
	if len(r.entries) >= limit {
		var oldest recoveryKey
		var expiry time.Time
		for k, e := range r.entries {
			if e.flight != nil {
				continue
			}
			until := e.retry
			if e.validUntil.After(until) {
				until = e.validUntil
			}
			if k.generation.Err() != nil || !now.Before(until) {
				delete(r.entries, k)
				continue
			}
			if oldest.generation == nil || until.Before(expiry) {
				oldest, expiry = k, until
			}
		}
		if len(r.entries) >= limit {
			if oldest.generation == nil {
				return nil
			}
			delete(r.entries, oldest)
		}
	}
	e := new(recoveryEntry)
	r.entries[key] = e
	return e
}

// hasRecoveryPath compares authorities only within the same network scope.
func hasRecoveryPath(paths []storage.PeerEndpoint, ep storage.PeerEndpoint) bool {
	return slices.ContainsFunc(paths, func(p storage.PeerEndpoint) bool {
		return p.NetworkID == ep.NetworkID && strings.EqualFold(p.Addr, ep.Addr)
	})
}

// recoveryPaths applies each waiter's exclusions to a private copy, preserving network scope.
func recoveryPaths(paths, failed []storage.PeerEndpoint) []storage.PeerEndpoint {
	return slices.DeleteFunc(slices.Clone(paths), func(ep storage.PeerEndpoint) bool {
		return hasRecoveryPath(failed, ep)
	})
}

// recoverPaths joins a bounded lookup without inheriting the first request's deadline.
func (m *NetworkManager) recoverPaths(ctx context.Context, key recoveryKey, failed []storage.PeerEndpoint, lookup func(context.Context, []storage.PeerEndpoint) []storage.PeerEndpoint) []storage.PeerEndpoint {
	if ctx == nil || ctx.Err() != nil || key.generation == nil || key.generation.Err() != nil {
		return nil
	}
	r := &m.recovery
	now := m.nowTime()
	r.mu.Lock()
	e := r.entryLocked(key, now)
	if e == nil {
		r.mu.Unlock()
		return nil
	}
	if now.Before(e.validUntil) {
		if hasRecoveryPath(failed, e.verified) {
			e.validUntil = time.Time{}
		} else if e.recovered {
			verified := e.verified
			r.mu.Unlock()
			return []storage.PeerEndpoint{verified}
		}
	}
	if now.Before(e.retry) {
		paths := e.paths
		r.mu.Unlock()
		if ctx.Err() != nil || key.generation.Err() != nil {
			return nil
		}
		return recoveryPaths(paths, failed)
	}
	f := e.flight
	if f == nil {
		job, cancel := context.WithTimeout(key.generation, 3*time.Second)
		f = &recoveryFlight{done: make(chan struct{}), cancel: cancel}
		e.flight = f
		prior := slices.Clone(failed)
		go func() {
			defer cancel()
			paths := lookup(job, prior)
			finished := m.nowTime()
			r.mu.Lock()
			defer r.mu.Unlock()
			defer close(f.done)
			if e.flight != f {
				return
			}
			e.flight = nil
			if key.generation.Err() != nil {
				delete(r.entries, key)
				return
			}
			if job.Err() == nil {
				f.paths = slices.Clone(paths)
			}
			// A candidate is not proof of reachability. Only a pinned response resets the delay.
			e.paths = f.paths
			if finished.Sub(e.retry) > time.Minute {
				e.delay = 0
			}
			e.delay = min(time.Minute, max(5*time.Second, 2*e.delay))
			e.retry = finished.Add(e.delay)
		}()
	}
	f.waiters++
	r.mu.Unlock()
	select {
	case <-ctx.Done():
	case <-key.generation.Done():
	case <-f.done:
	}
	r.mu.Lock()
	f.waiters--
	if f.waiters == 0 && e.flight == f {
		e.flight = nil
		f.cancel()
	}
	paths := f.paths
	r.mu.Unlock()
	if ctx.Err() != nil || key.generation.Err() != nil {
		return nil
	}
	return recoveryPaths(paths, failed)
}

// rememberRoute resets backoff on authenticated success and promotes only numeric auto paths.
func (m *NetworkManager) rememberRoute(key recoveryKey, ep storage.PeerEndpoint) {
	if key.generation == nil || key.generation.Err() != nil {
		return
	}
	host, _, _ := net.SplitHostPort(ep.Addr)
	now := m.nowTime()
	r := &m.recovery
	r.mu.Lock()
	defer r.mu.Unlock()
	e := r.entryLocked(key, now)
	if e == nil {
		return
	}
	e.delay = 0
	if len(e.paths) == 0 {
		e.retry = time.Time{}
	} else if e.retry.After(now.Add(5 * time.Second)) {
		e.retry = now.Add(5 * time.Second)
	}
	if candidateTier(ep) == 3 && net.ParseIP(host) != nil {
		e.recovered = hasRecoveryPath(e.paths, ep) || e.recovered && e.verified == ep
		e.verified = ep
		e.validUntil = now.Add(time.Minute)
	}
}

// recentRoute promotes a configured IP or a newly discovered IP authenticated on this generation.
func (m *NetworkManager) recentRoute(key recoveryKey, paths []storage.PeerEndpoint) storage.PeerEndpoint {
	if key.generation == nil || key.generation.Err() != nil {
		return storage.PeerEndpoint{}
	}
	now := m.nowTime()
	r := &m.recovery
	r.mu.Lock()
	defer r.mu.Unlock()
	if e := r.entries[key]; e != nil && now.Before(e.validUntil) {
		for _, ep := range paths {
			if candidateTier(ep) == 3 && ep.NetworkID == e.verified.NetworkID && ep.Addr == e.verified.Addr {
				return ep
			}
		}
		if e.recovered && !hasRecoveryPath(paths, e.verified) {
			return e.verified
		}
	}
	return storage.PeerEndpoint{}
}
