package peer

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptrace"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// directPlayKey identifies interactive byte reads without imposing playback deadlines on file transfers.
type directPlayKey struct{}

// WithDirectPlay bounds connection, headers and the first media byte for a direct playback request.
// A previously stalled path moves behind its own tier's other candidates. It never adds an address.
func WithDirectPlay(ctx context.Context, stalled storage.PeerEndpoint) context.Context {
	return context.WithValue(ctx, directPlayKey{}, stalled)
}

// deferStalledPath retains tier priority and distinguishes sockets on different networks.
func deferStalledPath(paths []storage.PeerEndpoint, stalled storage.PeerEndpoint) []storage.PeerEndpoint {
	if stalled.Addr == "" {
		return paths
	}
	for i, ep := range paths {
		if ep.NetworkID != stalled.NetworkID || !strings.EqualFold(ep.Addr, stalled.Addr) {
			continue
		}
		end := i + 1
		for end < len(paths) && candidateTier(paths[end]) == candidateTier(ep) {
			end++
		}
		if end > i+1 {
			paths = slices.Clone(paths)
			copy(paths[i:end-1], paths[i+1:end])
			paths[end-1] = ep
		}
		break
	}
	return paths
}

// NewPeerHTTPClient binds one paired identity to ranked paths and a total RPC timeout.
// A nil manager uses the request route or the sole registered manager.
func NewPeerHTTPClient(local Identity, rec storage.PairedPeer, manager *NetworkManager, timeout time.Duration) *http.Client {
	return pairedClient(NewPinnedHTTPClient(local, rec.CertSHA256, timeout), rec, manager)
}

// NewPeerStreamingHTTPClient bounds setup and response headers without a body deadline.
// Close idle connections when retiring the pairing or its network manager.
func NewPeerStreamingHTTPClient(local Identity, rec storage.PairedPeer, manager *NetworkManager, headerTimeout time.Duration) *http.Client {
	return pairedClient(NewPinnedStreamingHTTPClient(local, rec.CertSHA256, headerTimeout), rec, manager)
}

// poolScope separates identical authorities across managers, route changes and LAN policies.
type poolScope struct {
	manager         *NetworkManager
	generation      context.Context
	network, source string
}

// pairedTransport owns one immutable pin and never shares sockets across route scopes.
type pairedTransport struct {
	template    *http.Transport
	manager     *NetworkManager
	paths       []storage.PeerEndpoint
	device, pin string
	mu          sync.Mutex
	pools       map[poolScope]*http.Transport
	preferred   storage.PeerEndpoint
	owner       *NetworkManager
	generation  context.Context
}

// pairedClient captures a copy of the candidate set before the caller can mutate it.
func pairedClient(cli *http.Client, rec storage.PairedPeer, m *NetworkManager) *http.Client {
	cli.Transport = &pairedTransport{
		template: cli.Transport.(*http.Transport), manager: m,
		paths: PeerCandidates(rec), device: rec.MyGoNodeID, pin: rec.CertSHA256,
		pools: make(map[poolScope]*http.Transport),
	}
	return cli
}

// preferPath moves a verified path ahead of its own tier without overwriting manual ports.
func preferPath(paths []storage.PeerEndpoint, preferred storage.PeerEndpoint) []storage.PeerEndpoint {
	if preferred.Addr == "" {
		return paths
	}
	start := 0
	for i, ep := range paths {
		if candidateTier(ep) < candidateTier(preferred) {
			start = i + 1
		}
		if ep.NetworkID == preferred.NetworkID && strings.EqualFold(ep.Addr, preferred.Addr) {
			if i <= start {
				return paths
			}
			out := slices.Clone(paths)
			copy(out[start+1:i+1], paths[start:i])
			out[start] = ep
			return out
		}
	}
	return slices.Insert(slices.Clone(paths), start, preferred)
}

// RouteContext is canceled when the current route is retired, suspended or closed.
func (m *NetworkManager) RouteContext() context.Context { return routeGeneration(m) }

// routeGeneration identifies the current immutable network configuration.
func routeGeneration(m *NetworkManager) context.Context {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.routeCtx
}

// pool returns a reusable transport for exactly one live scope.
func (p *pairedTransport) pool(m *NetworkManager, ep storage.PeerEndpoint) *http.Transport {
	key := poolScope{manager: m, network: ep.NetworkID, source: ep.Source, generation: routeGeneration(m)}
	p.mu.Lock()
	defer p.mu.Unlock()
	if tr := p.pools[key]; tr != nil {
		return tr
	}
	for k, tr := range p.pools {
		if k.manager != m || k.generation != key.generation || len(p.pools) >= 16 {
			delete(p.pools, k)
			tr.CloseIdleConnections()
		}
	}
	tr := p.template.Clone()
	tr.DisableKeepAlives = false
	tr.IdleConnTimeout = 30 * time.Second
	tr.MaxIdleConns = 16
	tr.MaxIdleConnsPerHost = 4
	p.pools[key] = tr
	return tr
}

// CloseIdleConnections drains every network without interrupting active readers.
func (p *pairedTransport) CloseIdleConnections() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, tr := range p.pools {
		tr.CloseIdleConnections()
	}
}

// RoundTrip tries ranked paths under one caller budget and refreshes once after transport failure.
// Only bodyless reads may switch paths after a connection was handed to HTTP.
func (p *pairedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return p.roundTrip(req, nil)
}

// roundTrip accepts the targeted lookup separately so it cannot initiate an unbounded retry loop.
func (p *pairedTransport) roundTrip(req *http.Request, resolve func(*NetworkManager, context.Context, string, string, []storage.PeerEndpoint) []storage.PeerEndpoint) (*http.Response, error) {
	ctx := req.Context()
	// A non-rewindable body passes to exactly one underlying transport.
	owned := req.Body
	defer func() {
		if owned != nil {
			owned.Close()
		}
	}()
	if req.URL.Scheme != "https" {
		return nil, errors.New("peer: missing HTTPS endpoint")
	}
	route, _ := ctx.Value(peerRouteKey{}).(peerRoute)
	m := p.manager
	if m == nil {
		m = route.manager
	}
	if m == nil {
		m = onlyNetworkManager()
	}
	read := (req.Method == http.MethodGet || req.Method == http.MethodHead) && (req.Body == nil || req.Body == http.NoBody)
	stalled, direct := ctx.Value(directPlayKey{}).(storage.PeerEndpoint)
	direct = direct && read
	last := errors.New("peer: missing HTTPS endpoint")
	generation := routeGeneration(m)
	key := newRecoveryKey(generation, p.device, p.pin)
	recoverable := key.generation != nil
	p.mu.Lock()
	preferred := p.preferred
	if p.owner != m || p.generation != generation {
		preferred = storage.PeerEndpoint{}
	}
	p.mu.Unlock()
	// A caller can select an existing path, never introduce a new authority.
	explicitNetwork := false
	if route.manager == m && route.endpoint.Addr != "" {
		for _, ep := range p.paths {
			if ep.NetworkID == route.endpoint.NetworkID && strings.EqualFold(ep.Addr, route.endpoint.Addr) {
				preferred = ep
				explicitNetwork = ep.NetworkID != ""
				break
			}
		}
	}
	known := preferPath(p.paths, preferred)
	// An explicitly selected network outranks cached evidence within its tier.
	if recoverable && !explicitNetwork {
		known = preferPath(known, m.recentRoute(key, known))
	}
	if direct && !explicitNetwork {
		known = deferStalledPath(known, stalled)
	}
	paths := known
	// Bound all streaming setup attempts together without limiting the body.
	setupEnd := time.Now().Add(8*time.Second + p.template.ResponseHeaderTimeout)
	if direct {
		setupEnd = time.Now().Add(4 * time.Second)
	}
	if deadline, ok := ctx.Deadline(); ok && (deadline.Before(setupEnd) || !direct && p.template.ResponseHeaderTimeout == 0) {
		setupEnd = deadline
	}
	for round := 0; round < 2; round++ {
		if round == 1 {
			if !recoverable || ctx.Err() != nil || time.Until(setupEnd) <= 0 || generation.Err() != nil || generation != routeGeneration(m) || !m.allowActive() {
				break
			}
			refresh, stop := context.WithDeadline(ctx, setupEnd)
			var fresh []storage.PeerEndpoint
			if resolve == nil {
				fresh = m.resolveAfterFailure(refresh, key, known)
			} else {
				fresh = resolve(m, refresh, p.device, p.pin, known)
			}
			stop()
			paths = PeerCandidates(storage.PairedPeer{RemoteEndpoints: fresh})
		}
		for i, ep := range paths {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if m != nil && (!m.allowActive() || routeGeneration(m) != generation) {
				return nil, errors.New("peer: network inactive")
			}
			remaining := time.Until(setupEnd)
			if remaining <= 0 {
				return nil, context.DeadlineExceeded
			}
			attempt, cancel := context.WithCancel(WithPeerEndpoint(ctx, m, ep))
			var connected atomic.Bool
			// Bound connection and header waits separately. Neither timer follows the body.
			budget := min(remaining, 5*time.Second)
			headerBudget := remaining
			if left := len(paths) - i; left > 1 || round == 0 && recoverable {
				budget = min(2*time.Second, remaining/time.Duration(min(left+1, 4)))
				if read {
					headerBudget = remaining / 2
				}
				if direct && left > 1 {
					headerBudget = min(headerBudget, time.Second)
				}
			}
			timer := time.AfterFunc(budget, cancel)
			headerTimer := time.AfterFunc(headerBudget, cancel)
			trace := &httptrace.ClientTrace{GotConn: func(httptrace.GotConnInfo) { connected.Store(true); timer.Stop() }}
			r := req.Clone(httptrace.WithClientTrace(attempt, trace))
			r.URL.Host = ep.Addr
			r.Host = ep.Addr
			if req.Body != nil && req.GetBody != nil {
				body, err := req.GetBody()
				if err != nil {
					timer.Stop()
					headerTimer.Stop()
					cancel()
					return nil, err
				}
				r.Body = body
			} else {
				owned = nil
			}
			resp, err := p.pool(m, ep).RoundTrip(r)
			timer.Stop()
			// A flushed 206 header alone is not evidence of a working media path.
			// Until the first byte arrives we can still try another authorized path.
			if err == nil && direct && req.Method == http.MethodGet && (resp.StatusCode == 200 || resp.StatusCode == 206) && resp.ContentLength != 0 {
				buf := bufio.NewReader(resp.Body)
				if _, err = buf.Peek(1); err != nil {
					resp.Body.Close()
				} else {
					resp.Body = struct {
						io.Reader
						io.Closer
					}{buf, resp.Body}
				}
			}
			if !headerTimer.Stop() && err == nil && direct && resp.StatusCode >= 200 && resp.StatusCode < 300 {
				resp.Body.Close()
				err = context.DeadlineExceeded
			}
			if err == nil {
				if resp.StatusCode >= 200 && resp.StatusCode < 300 {
					p.mu.Lock()
					p.preferred, p.owner, p.generation = ep, m, generation
					p.mu.Unlock()
					if recoverable {
						m.rememberRoute(key, ep)
					}
				}
				resp.Body = &cancelReadCloser{ReadCloser: resp.Body, cancel: cancel}
				return resp, nil
			}
			cancel()
			if !read && (connected.Load() || req.Body != nil && req.GetBody == nil) {
				return nil, err
			}
			last = err
		}
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return nil, last
}

// peerAddress returns the initial authority. A paired transport can recover an empty one before sending.
func peerAddress(rec storage.PairedPeer) string {
	if paths := PeerCandidates(rec); len(paths) > 0 {
		return paths[0].Addr
	}
	return ""
}

// PeerResponseEndpoint returns the actual pinned route, including a newly resolved port.
func PeerResponseEndpoint(resp *http.Response) storage.PeerEndpoint {
	if resp == nil || resp.Request == nil || resp.Request.URL == nil {
		return storage.PeerEndpoint{}
	}
	route, _ := resp.Request.Context().Value(peerRouteKey{}).(peerRoute)
	if strings.EqualFold(route.endpoint.Addr, resp.Request.URL.Host) {
		return route.endpoint
	}
	return storage.PeerEndpoint{Addr: resp.Request.URL.Host}
}
