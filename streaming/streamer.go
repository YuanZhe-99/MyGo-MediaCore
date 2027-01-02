// Package streaming manages ephemeral loopback playback tickets for remote
// mTLS Direct Play (HTTP Range proxy) and optional FFmpeg live remux/transcode
// streams that never touch or modify original media files.
package streaming

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"github.com/YuanZhe-99/MyGo-MediaCore/ffmpegbin"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/resolver"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

const (
	defaultResponseHeaderTimeout = 30 * time.Second
	defaultTLSHandshakeTimeout   = 10 * time.Second
	defaultBodyIdleTimeout       = 15 * time.Second
)

// Ticket describes one short-lived local loopback playback session.
type Ticket struct {
	ID             string
	Mode           string // direct_play, direct_stream, live_transcode
	MaxHeight      int
	MaxBitrateKbps int
	StartMs        int64
	IsLocal        bool
	LocalPath      string
	Peer           storage.PairedPeer
	FileID         identity.FileID
	ExpiresAt      time.Time
}

// activeTicket tracks path notifications separately from the immutable ticket candidates.
type activeTicket struct {
	Ticket
	matched  storage.PeerEndpoint
	progress *playbackRead
}

// playbackRead aggregates concurrent Range reads for a single player without locking each block.
type playbackRead struct {
	received    atomic.Int64
	interrupted atomic.Bool
	denied      atomic.Bool
	mu          sync.Mutex
	size        int64
	digest      string
}

// acceptRange binds all byte reads on one ticket to a consistent size and optional
// sender digest. Only the requested single interval, clipped at EOF, can reach the decoder.
func (p *playbackRead) acceptRange(requested string, resp *http.Response) bool {
	size := resp.ContentLength
	if requested == "" {
		if resp.StatusCode != 200 || resp.Header.Get("Content-Range") != "" {
			return false
		}
	} else {
		interval, total, ok := strings.Cut(resp.Header.Get("Content-Range"), "/")
		if resp.StatusCode != 206 || !ok || !strings.HasPrefix(requested, "bytes=") || !strings.HasPrefix(interval, "bytes ") {
			return false
		}
		first, last, ok := strings.Cut(strings.TrimPrefix(requested, "bytes="), "-")
		var err error
		size, err = strconv.ParseInt(total, 10, 64)
		if !ok || err != nil || size <= 0 {
			return false
		}
		var start int64
		end := size - 1
		if first == "" {
			suffix, err := strconv.ParseInt(last, 10, 64)
			if err != nil || suffix <= 0 {
				return false
			}
			start = max(0, size-suffix)
		} else {
			start, err = strconv.ParseInt(first, 10, 64)
			if err != nil || start < 0 {
				return false
			}
			if last != "" {
				n, err := strconv.ParseInt(last, 10, 64)
				if err != nil {
					return false
				}
				end = min(end, n)
			}
		}
		if end < start || interval != "bytes "+strconv.FormatInt(start, 10)+"-"+strconv.FormatInt(end, 10) || resp.ContentLength != end-start+1 {
			return false
		}
	}
	digest := resp.Header.Get(domain.Header("SHA256"))
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.size > 0 && size != p.size || p.digest != "" && !strings.EqualFold(p.digest, digest) {
		return false
	}
	p.size, p.digest = size, digest
	return true
}

// activeStream identifies one in-flight request, even after ticket expiry.
type activeStream struct {
	ticketID string
	cancel   context.CancelFunc
}

// Manager issues and serves short-lived 128-bit loopback stream tickets,
// reuses bounded pinned mTLS HTTP clients per peer to prevent socket and
// goroutine leaks across high-frequency Range requests, fails over across
// ranked peer endpoints when an address stalls or changes, and tracks active
// in-flight stream cancel functions so RevokePeer and Close abort them immediately.
type Manager struct {
	mu                    sync.RWMutex
	localID               peer.Identity
	tickets               map[string]activeTicket
	clients               map[identity.NodeID]peerHTTPClient
	activeStreams         map[identity.NodeID]map[*activeStream]struct{}
	responseHeaderTimeout time.Duration
	bodyIdleTimeout       time.Duration
	peerLookup            func(context.Context, identity.NodeID) (storage.PairedPeer, bool)
	networkLookup         func() *peer.NetworkManager
	onPeerEndpointMatched func(context.Context, identity.NodeID, storage.PeerEndpoint)
	onTicketEndpoint      func(context.Context, storage.PairedPeer, storage.PeerEndpoint)
	onPeerAddrMatched     func(context.Context, identity.NodeID, string)
	leaseAcquire          func(reason string) func()
}

// peerHTTPClient caches the immutable routes and trust binding used by a playback client.
type peerHTTPClient struct {
	certSHA256 string
	pairedAt   time.Time
	device     string
	manager    *peer.NetworkManager
	paths      []storage.PeerEndpoint
	client     *http.Client
	stalled    storage.PeerEndpoint
	avoidUntil time.Time
}

// NewManager constructs a stream ticket Manager bound to localID.
func NewManager(localID peer.Identity) *Manager {
	return &Manager{
		localID:       localID,
		tickets:       map[string]activeTicket{},
		clients:       map[identity.NodeID]peerHTTPClient{},
		activeStreams: map[identity.NodeID]map[*activeStream]struct{}{},
	}
}

// SetPeerLookup registers an optional lookup callback so active remote tickets
// dynamically pick up refreshed or manually updated peer endpoints mid-session.
func (m *Manager) SetPeerLookup(fn func(context.Context, identity.NodeID) (storage.PairedPeer, bool)) {
	m.mu.Lock()
	m.peerLookup = fn
	m.mu.Unlock()
}

// SetNetworkManagerLookup supplies the current route owner for each playback request.
func (m *Manager) SetNetworkManagerLookup(fn func() *peer.NetworkManager) {
	m.mu.Lock()
	m.networkLookup = fn
	m.mu.Unlock()
}

// SetOnTicketEndpoint reports the original ticket pin alongside the authenticated path.
func (m *Manager) SetOnTicketEndpoint(fn func(context.Context, storage.PairedPeer, storage.PeerEndpoint)) {
	m.mu.Lock()
	m.onTicketEndpoint = fn
	m.mu.Unlock()
}

// SetOnPeerEndpointMatched reports authenticated fallback paths with their network identity.
func (m *Manager) SetOnPeerEndpointMatched(fn func(context.Context, identity.NodeID, storage.PeerEndpoint)) {
	m.mu.Lock()
	m.onPeerEndpointMatched = fn
	m.mu.Unlock()
}

// SetOnPeerAddrMatched reports unscoped fallback addresses to legacy callers.
func (m *Manager) SetOnPeerAddrMatched(fn func(context.Context, identity.NodeID, string)) {
	m.mu.Lock()
	m.onPeerAddrMatched = fn
	m.mu.Unlock()
}

// SetLeaseAcquireFunc registers an optional transfer-lease callback invoked
// when remote playback streams start and released immediately when they end.
func (m *Manager) SetLeaseAcquireFunc(fn func(reason string) func()) {
	m.mu.Lock()
	m.leaseAcquire = fn
	m.mu.Unlock()
}

// CanLiveTranscode reports whether ffmpeg is available (custom, managed,
// bundled, PATH, or system install) for live remuxing or playback transcoding.
func CanLiveTranscode() bool {
	_, _, ok := ffmpegbin.ResolveFFmpeg()
	return ok
}

// Issue registers a new 128-bit random loopback playback ticket valid for ttl
// and prunes expired tickets to keep memory bounded in long-running sessions.
func (m *Manager) Issue(t Ticket, ttl time.Duration) string {
	if ttl <= 0 {
		ttl = 2 * time.Hour
	}
	now := time.Now().UTC()
	t.ID = string(identity.NewFileID())
	t.ExpiresAt = now.Add(ttl)
	entry := activeTicket{Ticket: t, progress: &playbackRead{}}
	entry.matched.Addr = t.Peer.Address
	for _, ep := range peer.PeerCandidates(t.Peer) {
		if strings.EqualFold(ep.Addr, t.Peer.Address) {
			entry.matched = ep
			break
		}
	}
	m.mu.Lock()
	for id, existing := range m.tickets {
		if now.After(existing.ExpiresAt) {
			delete(m.tickets, id)
		}
	}
	m.tickets[t.ID] = entry
	m.mu.Unlock()
	return t.ID
}

// PlaybackProgress returns cumulative media bytes, a read interruption and an access denial.
// Retired tickets have no observation. Reopening still requires a current grant.
func (m *Manager) PlaybackProgress(ticketID string) (received int64, interrupted, denied bool) {
	m.mu.RLock()
	p := m.tickets[ticketID].progress
	m.mu.RUnlock()
	if p == nil {
		return 0, false, false
	}
	return p.received.Load(), p.interrupted.Load(), p.denied.Load()
}

// TicketCount returns the number of currently active (non-expired) tickets.
func (m *Manager) TicketCount() int {
	now := time.Now().UTC()
	m.mu.RLock()
	n := 0
	for _, t := range m.tickets {
		if !now.After(t.ExpiresAt) {
			n++
		}
	}
	m.mu.RUnlock()
	return n
}

// Close revokes all tickets, cancels every active in-flight stream, and closes
// idle connections on every cached peer mTLS HTTP transport.
func (m *Manager) Close() {
	m.mu.Lock()
	clients := m.clients
	cancels := m.drainAllCancelsLocked()
	m.tickets = map[string]activeTicket{}
	m.clients = map[identity.NodeID]peerHTTPClient{}
	m.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
	for _, pc := range clients {
		if pc.client != nil {
			pc.client.CloseIdleConnections()
		}
	}
}

// Revoke withdraws a ticket and interrupts its requests without affecting other sessions.
func (m *Manager) Revoke(ticketID string) {
	m.mu.Lock()
	delete(m.tickets, ticketID)
	var cancels []context.CancelFunc
	for peerID, streams := range m.activeStreams {
		for stream := range streams {
			if stream.ticketID == ticketID {
				cancels = append(cancels, stream.cancel)
				delete(streams, stream)
			}
		}
		if len(streams) == 0 {
			delete(m.activeStreams, peerID)
		}
	}
	m.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
}

// RevokePeer invalidates every active playback ticket referencing peerNodeID,
// cancels all in-flight streams to peerNodeID immediately, and closes any cached
// mTLS HTTP connections to that peer.
// Inputs: peerNodeID of the revoked peer (empty IDs are ignored so local streams
// are unaffected).
// Side effects: removes tickets, stream registrations, and the cached HTTP
// client for peerNodeID, then invokes stream cancel functions outside m.mu.
func (m *Manager) RevokePeer(peerNodeID identity.NodeID) {
	if peerNodeID == "" {
		return
	}
	m.mu.Lock()
	for id, t := range m.tickets {
		if !t.IsLocal && t.Peer.NodeID == peerNodeID {
			delete(m.tickets, id)
		}
	}
	pc, hadClient := m.clients[peerNodeID]
	delete(m.clients, peerNodeID)
	cancels := m.drainPeerCancelsLocked(peerNodeID)
	m.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
	if hadClient && pc.client != nil {
		pc.client.CloseIdleConnections()
	}
}

func (m *Manager) drainPeerCancelsLocked(peerNodeID identity.NodeID) []context.CancelFunc {
	byID := m.activeStreams[peerNodeID]
	if len(byID) == 0 {
		delete(m.activeStreams, peerNodeID)
		return nil
	}
	cancels := make([]context.CancelFunc, 0, len(byID))
	for stream := range byID {
		cancels = append(cancels, stream.cancel)
	}
	delete(m.activeStreams, peerNodeID)
	return cancels
}

func (m *Manager) drainAllCancelsLocked() []context.CancelFunc {
	var cancels []context.CancelFunc
	for peerID := range m.activeStreams {
		cancels = append(cancels, m.drainPeerCancelsLocked(peerID)...)
	}
	return cancels
}

// beginStream atomically validates ticketID and registers a cancellable child
// context under m.mu so a concurrent RevokePeer or Close cannot miss a stream
// starting between ticket lookup and upstream execution.
func (m *Manager) beginStream(parent context.Context, ticketID string) (Ticket, context.Context, func(), bool) {
	now := time.Now().UTC()
	m.mu.Lock()
	t, ok := m.tickets[ticketID]
	if !ok || now.After(t.ExpiresAt) {
		if ok {
			delete(m.tickets, ticketID)
		}
		m.mu.Unlock()
		return Ticket{}, nil, nil, false
	}
	ctx, cancel := context.WithCancel(parent)
	stream := &activeStream{ticketID: ticketID, cancel: cancel}
	var peerKey identity.NodeID
	if !t.IsLocal {
		peerKey = t.Peer.NodeID
	}
	if m.activeStreams == nil {
		m.activeStreams = map[identity.NodeID]map[*activeStream]struct{}{}
	}
	byID := m.activeStreams[peerKey]
	if byID == nil {
		byID = map[*activeStream]struct{}{}
		m.activeStreams[peerKey] = byID
	}
	byID[stream] = struct{}{}
	leaseFn := m.leaseAcquire
	m.mu.Unlock()
	var releaseLease func()
	if !t.IsLocal && leaseFn != nil {
		releaseLease = leaseFn("remote-stream")
	}
	cleanup := func() {
		cancel()
		if releaseLease != nil {
			releaseLease()
		}
		m.mu.Lock()
		if cur := m.activeStreams[peerKey]; cur != nil {
			delete(cur, stream)
			if len(cur) == 0 {
				delete(m.activeStreams, peerKey)
			}
		}
		m.mu.Unlock()
	}
	return t.Ticket, ctx, cleanup, true
}

func (m *Manager) headerTimeout() time.Duration {
	if m.responseHeaderTimeout > 0 {
		return m.responseHeaderTimeout
	}
	return defaultResponseHeaderTimeout
}

func (m *Manager) idleTimeout() time.Duration {
	if m.bodyIdleTimeout > 0 {
		return m.bodyIdleTimeout
	}
	return defaultBodyIdleTimeout
}

func resolveStartMs(r *http.Request, t Ticket) int64 {
	if r != nil {
		if raw := strings.TrimSpace(r.URL.Query().Get("startMs")); raw != "" {
			if v, err := strconv.ParseInt(raw, 10, 64); err == nil && v >= 0 {
				return v
			}
		}
	}
	if t.StartMs > 0 {
		return t.StartMs
	}
	return 0
}

// ServeHTTP serves GET /stream/{ticketID} on loopback for Direct Play (local
// or pinned mTLS 1.3 Range proxy) and temporary FFmpeg live remux/transcode.
func (m *Manager) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	tid := r.PathValue("ticketID")
	t, ctx, cleanup, ok := m.beginStream(r.Context(), tid)
	if !ok {
		http.Error(w, "invalid or expired stream ticket", http.StatusUnauthorized)
		return
	}
	defer cleanup()
	w, release := peer.BindStreamResponse(ctx, w)
	defer release()

	if !t.IsLocal {
		m.proxyRemoteRange(ctx, w, r, t)
		return
	}
	switch t.Mode {
	case resolver.ModeDirectStream, resolver.ModeLiveTranscode:
		m.serveFFmpegPipe(ctx, w, r, t)
	default:
		http.ServeFile(w, r, t.LocalPath)
	}
}

// clientForPeer retires cached routes when the peer, manager or ordered candidate set changes.
func (m *Manager) clientForPeer(ctx context.Context, p storage.PairedPeer) *http.Client {
	if ctx.Err() != nil {
		return nil
	}
	m.mu.RLock()
	lookup := m.networkLookup
	m.mu.RUnlock()
	var manager *peer.NetworkManager
	if lookup != nil {
		manager = lookup()
	}
	paths := peer.PeerCandidates(p)
	if len(paths) == 0 {
		// A pin alone supplies transport settings only. The proxy rejects empty routes.
		return peer.NewPinnedStreamingHTTPClient(m.localID, p.CertSHA256, m.headerTimeout())
	}
	m.mu.Lock()
	if ctx.Err() != nil {
		m.mu.Unlock()
		return nil
	}
	prev := m.clients[p.NodeID]
	if prev.client != nil && prev.certSHA256 == p.CertSHA256 && prev.pairedAt.Equal(p.PairedAt) && prev.manager == manager && prev.device == p.MyGoNodeID && slices.EqualFunc(prev.paths, paths, sameStreamPath) {
		m.mu.Unlock()
		return prev.client
	}
	cli := peer.NewPeerStreamingHTTPClient(m.localID, p, manager, m.headerTimeout())
	m.clients[p.NodeID] = peerHTTPClient{certSHA256: p.CertSHA256, pairedAt: p.PairedAt, device: p.MyGoNodeID, manager: manager, paths: paths, client: cli}
	m.mu.Unlock()
	if prev.client != nil {
		prev.client.CloseIdleConnections()
	}
	return cli
}

// sameStreamPath ignores measurement churn while retaining the routing policy.
func sameStreamPath(a, b storage.PeerEndpoint) bool {
	return a.Addr == b.Addr && a.NetworkID == b.NetworkID && a.Source == b.Source
}

// idleWatchdogReader bounds each upstream read independently of downstream write time.
type idleWatchdogReader struct {
	progress *playbackRead
	r        io.Reader
	timeout  time.Duration
	onIdle   func()
	timer    *time.Timer
	failed   bool
}

// Read reuses one timer per response and disarms it during player backpressure.
func (ir *idleWatchdogReader) Read(p []byte) (int, error) {
	if ir.timeout <= 0 {
		return ir.r.Read(p)
	}
	if ir.timer == nil {
		ir.timer = time.AfterFunc(ir.timeout, ir.onIdle)
	} else {
		ir.timer.Reset(ir.timeout)
	}
	n, err := ir.r.Read(p)
	ir.timer.Stop()
	if ir.progress != nil && n > 0 {
		ir.progress.received.Add(int64(n))
	}
	ir.failed = err != nil && err != io.EOF
	return n, err
}

// resolveTicketPeer rejects a removed or replaced pairing without reviving ticket addresses.
func (m *Manager) resolveTicketPeer(ctx context.Context, t Ticket) (storage.PairedPeer, bool) {
	m.mu.RLock()
	lookup := m.peerLookup
	m.mu.RUnlock()
	if lookup == nil || t.Peer.NodeID == "" {
		return t.Peer, t.Peer.CertSHA256 != ""
	}
	fresh, ok := lookup(ctx, t.Peer.NodeID)
	if !ok || fresh.NodeID != t.Peer.NodeID || fresh.CertSHA256 == "" || !strings.EqualFold(fresh.CertSHA256, t.Peer.CertSHA256) || (!t.Peer.PairedAt.IsZero() && !fresh.PairedAt.Equal(t.Peer.PairedAt)) {
		return storage.PairedPeer{}, false
	}
	return fresh, true
}

// recordMatchedTicketAddr reports a change without converting a scoped route into a direct address.
func (m *Manager) recordMatchedTicketAddr(ctx context.Context, ticketID string, peerID identity.NodeID, ep storage.PeerEndpoint) {
	m.mu.Lock()
	cur, ok := m.tickets[ticketID]
	if !ok || ctx.Err() != nil || cur.Peer.NodeID != peerID || peerID == "" || ep.Addr == "" {
		m.mu.Unlock()
		return
	}
	if strings.EqualFold(cur.matched.Addr, ep.Addr) && cur.matched.NetworkID == ep.NetworkID {
		m.mu.Unlock()
		return
	}
	cur.matched = ep
	m.tickets[ticketID] = cur
	hook, scoped, ticket := m.onPeerAddrMatched, m.onPeerEndpointMatched, m.onTicketEndpoint
	m.mu.Unlock()
	if ticket != nil {
		ticket(ctx, cur.Peer, ep)
	} else if scoped != nil {
		scoped(ctx, peerID, ep)
	} else if hook != nil && ep.NetworkID == "" {
		hook(ctx, peerID, ep.Addr)
	}
}

// proxyRemoteRange submits one logical request and lets the paired transport select a path.
func (m *Manager) proxyRemoteRange(ctx context.Context, w http.ResponseWriter, r *http.Request, t Ticket) {
	m.mu.RLock()
	progress := m.tickets[t.ID].progress
	m.mu.RUnlock()
	if progress == nil {
		http.Error(w, "stream ticket revoked", http.StatusUnauthorized)
		return
	}
	peerRec, ok := m.resolveTicketPeer(ctx, t)
	if !ok {
		progress.denied.Store(true)
		http.Error(w, "stream ticket revoked", http.StatusUnauthorized)
		return
	}
	paths := peer.PeerCandidates(peerRec)
	if len(paths) == 0 {
		http.Error(w, "remote peer unreachable", http.StatusBadGateway)
		return
	}
	cli := m.clientForPeer(ctx, peerRec)
	if cli == nil {
		http.Error(w, "stream ticket revoked", http.StatusUnauthorized)
		return
	}
	startMs := resolveStartMs(r, t)
	buildTargetURL := func(addr string) string {
		u := "https://" + addr + "/peer/v1/files/" + string(t.FileID) + "/stream"
		if t.Mode == resolver.ModeDirectStream || t.Mode == resolver.ModeLiveTranscode {
			q := url.Values{}
			q.Set("mode", t.Mode)
			if t.MaxHeight > 0 {
				q.Set("height", strconv.Itoa(t.MaxHeight))
			}
			if t.MaxBitrateKbps > 0 {
				q.Set("bitrate", strconv.Itoa(t.MaxBitrateKbps))
			}
			if startMs > 0 {
				q.Set("startMs", strconv.FormatInt(startMs, 10))
			}
			u += "?" + q.Encode()
		}
		return u
	}

	attemptAddr := func(reqCtx context.Context, addr string) (*http.Response, error) {
		method := http.MethodGet
		if r.Method == http.MethodHead {
			method = http.MethodHead
		}
		req, err := http.NewRequestWithContext(reqCtx, method, buildTargetURL(addr), nil)
		if err != nil {
			return nil, err
		}
		if rng := r.Header.Get("Range"); rng != "" && t.Mode == resolver.ModeDirectPlay {
			req.Header.Set("Range", rng)
		}
		return cli.Do(req)
	}

	reqCtx, reqCancel := context.WithCancel(ctx)
	defer reqCancel()
	direct := t.Mode == resolver.ModeDirectPlay
	if direct {
		var stalled storage.PeerEndpoint
		m.mu.RLock()
		if entry := m.clients[peerRec.NodeID]; entry.client == cli && time.Now().Before(entry.avoidUntil) {
			stalled = entry.stalled
		}
		m.mu.RUnlock()
		reqCtx = peer.WithDirectPlay(reqCtx, stalled)
	}

	resp, err := attemptAddr(reqCtx, paths[0].Addr)

	if err != nil || resp == nil {
		if ctx.Err() == nil {
			progress.interrupted.Store(true)
		}
		if ctx.Err() != nil && r.Context().Err() == nil {
			http.Error(w, "stream ticket revoked", http.StatusUnauthorized)
			return
		}
		http.Error(w, "remote peer unreachable", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	if ctx.Err() != nil {
		if r.Context().Err() == nil {
			http.Error(w, "stream ticket revoked", http.StatusUnauthorized)
		}
		return
	}
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		if direct && r.Method != http.MethodHead && !progress.acceptRange(r.Header.Get("Range"), resp) {
			progress.interrupted.Store(true)
			http.Error(w, "invalid media response", http.StatusBadGateway)
			return
		}
		m.recordMatchedTicketAddr(ctx, t.ID, peerRec.NodeID, peer.PeerResponseEndpoint(resp))
	} else if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		progress.denied.Store(true)
	}

	for _, hdr := range []string{"Content-Type", "Content-Length", "Content-Range", "Accept-Ranges", domain.Header("Delivery-Mode"), domain.Header("Transcode-Height")} {
		if v := resp.Header.Get(hdr); v != "" {
			w.Header().Set(hdr, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	if r.Method == http.MethodHead {
		return
	}
	reader := &idleWatchdogReader{
		r:       resp.Body,
		timeout: m.idleTimeout(),
		onIdle:  reqCancel,
	}
	if resp.StatusCode == 200 || resp.StatusCode == 206 {
		reader.progress = progress
		progress.interrupted.Store(false)
	}
	if direct && len(paths) > 1 {
		reader.timeout = min(reader.timeout, 1500*time.Millisecond)
	}
	_, copyErr := io.Copy(w, reader)
	// A decoder seek or a blocked downstream write says nothing about the peer.
	// Never append replacement data to a response the decoder has already seen.
	if copyErr != nil && reader.failed && ctx.Err() == nil && reader.progress != nil {
		progress.interrupted.Store(true)
		if !direct {
			return
		}
		m.mu.Lock()
		if entry := m.clients[peerRec.NodeID]; entry.client == cli {
			entry.stalled = peer.PeerResponseEndpoint(resp)
			entry.avoidUntil = time.Now().Add(10 * time.Second)
			m.clients[peerRec.NodeID] = entry
		}
		m.mu.Unlock()
	}
}

func (m *Manager) serveFFmpegPipe(ctx context.Context, w http.ResponseWriter, r *http.Request, t Ticket) {
	if !t.IsLocal || t.LocalPath == "" {
		http.Error(w, "live transcoding requires local input path", http.StatusBadRequest)
		return
	}
	if r != nil && r.Method == http.MethodHead {
		peer.ServeLiveStreamHead(w, t.LocalPath, t.Mode, t.MaxHeight, t.MaxBitrateKbps)
		return
	}
	peer.ServeLiveStreamAt(ctx, w, t.LocalPath, t.Mode, t.MaxHeight, t.MaxBitrateKbps, resolveStartMs(r, t))
}

// StreamError reports a playback routing or permission failure.
var ErrNoPlayableSource = errors.New("streaming: no playable source available")

// ProbePeerRTT returns cached or live RTT in ms; helper for callers.
func ProbePeerRTT(ctx context.Context, localID peer.Identity, p storage.PairedPeer) (int, error) {
	return peer.PingPeer(ctx, localID, p)
}
