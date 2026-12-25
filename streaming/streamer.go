// Package streaming manages ephemeral loopback playback tickets for remote
// mTLS Direct Play (HTTP Range proxy) and optional FFmpeg live remux/transcode
// streams that never touch or modify original media files.
package streaming

import (
	"context"
	"errors"
	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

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

// Manager issues and serves short-lived 128-bit loopback stream tickets,
// reuses bounded pinned mTLS HTTP clients per peer to prevent socket and
// goroutine leaks across high-frequency Range requests, fails over across
// ranked peer endpoints when an address stalls or changes, and tracks active
// in-flight stream cancel functions so RevokePeer and Close abort them immediately.
type Manager struct {
	mu                    sync.RWMutex
	localID               peer.Identity
	tickets               map[string]Ticket
	clients               map[identity.NodeID]peerHTTPClient
	nextStreamID          uint64
	activeStreams         map[identity.NodeID]map[uint64]context.CancelFunc
	responseHeaderTimeout time.Duration
	bodyIdleTimeout       time.Duration
	peerLookup            func(context.Context, identity.NodeID) (storage.PairedPeer, bool)
	onPeerAddrMatched     func(context.Context, identity.NodeID, string)
	leaseAcquire          func(reason string) func()
}

type peerHTTPClient struct {
	certSHA256 string
	client     *http.Client
}

// NewManager constructs a stream ticket Manager bound to localID.
func NewManager(localID peer.Identity) *Manager {
	return &Manager{
		localID:       localID,
		tickets:       map[string]Ticket{},
		clients:       map[identity.NodeID]peerHTTPClient{},
		activeStreams: map[identity.NodeID]map[uint64]context.CancelFunc{},
	}
}

// SetPeerLookup registers an optional lookup callback so active remote tickets
// dynamically pick up refreshed or manually updated peer endpoints mid-session.
func (m *Manager) SetPeerLookup(fn func(context.Context, identity.NodeID) (storage.PairedPeer, bool)) {
	m.mu.Lock()
	m.peerLookup = fn
	m.mu.Unlock()
}

// SetOnPeerAddrMatched registers an optional callback invoked when remote
// stream failover switches to a healthy alternate peer endpoint.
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
	m.mu.Lock()
	for id, existing := range m.tickets {
		if now.After(existing.ExpiresAt) {
			delete(m.tickets, id)
		}
	}
	m.tickets[t.ID] = t
	m.mu.Unlock()
	return t.ID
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
	m.tickets = map[string]Ticket{}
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

// Revoke deletes an active playback ticket.
func (m *Manager) Revoke(ticketID string) {
	m.mu.Lock()
	delete(m.tickets, ticketID)
	m.mu.Unlock()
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
	for _, cancel := range byID {
		cancels = append(cancels, cancel)
	}
	delete(m.activeStreams, peerNodeID)
	return cancels
}

func (m *Manager) drainAllCancelsLocked() []context.CancelFunc {
	var cancels []context.CancelFunc
	for _, byID := range m.activeStreams {
		for _, cancel := range byID {
			cancels = append(cancels, cancel)
		}
	}
	m.activeStreams = map[identity.NodeID]map[uint64]context.CancelFunc{}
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
	m.nextStreamID++
	sid := m.nextStreamID
	var peerKey identity.NodeID
	if !t.IsLocal {
		peerKey = t.Peer.NodeID
	}
	if m.activeStreams == nil {
		m.activeStreams = map[identity.NodeID]map[uint64]context.CancelFunc{}
	}
	byID := m.activeStreams[peerKey]
	if byID == nil {
		byID = map[uint64]context.CancelFunc{}
		m.activeStreams[peerKey] = byID
	}
	byID[sid] = cancel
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
			delete(cur, sid)
			if len(cur) == 0 {
				delete(m.activeStreams, peerKey)
			}
		}
		m.mu.Unlock()
	}
	return t, ctx, cleanup, true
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

func (m *Manager) clientForPeer(ctx context.Context, p storage.PairedPeer) *http.Client {
	if ctx.Err() != nil {
		return nil
	}
	m.mu.RLock()
	pc, ok := m.clients[p.NodeID]
	m.mu.RUnlock()
	if ok && pc.certSHA256 == p.CertSHA256 && pc.client != nil {
		return pc.client
	}
	cli := peer.NewPinnedHTTPClient(m.localID, p.CertSHA256, 0)
	// peer.NewPinnedHTTPClient substitutes a 10s whole-request timeout when
	// timeout <= 0, which would abort long movies mid-body. Clear cli.Timeout
	// and bound only TLS handshake and upstream response-header latency.
	cli.Timeout = 0
	if tr, ok := cli.Transport.(*http.Transport); ok {
		tr.MaxIdleConns = 16
		tr.MaxIdleConnsPerHost = 4
		tr.IdleConnTimeout = 30 * time.Second
		tr.ResponseHeaderTimeout = m.headerTimeout()
		if tr.TLSHandshakeTimeout == 0 {
			tr.TLSHandshakeTimeout = defaultTLSHandshakeTimeout
		}
	}
	m.mu.Lock()
	if ctx.Err() != nil {
		m.mu.Unlock()
		cli.CloseIdleConnections()
		return nil
	}
	prev := m.clients[p.NodeID]
	m.clients[p.NodeID] = peerHTTPClient{certSHA256: p.CertSHA256, client: cli}
	m.mu.Unlock()
	if prev.client != nil {
		prev.client.CloseIdleConnections()
	}
	return cli
}

func candidatePeerAddresses(p storage.PairedPeer) []string {
	var out []string
	seen := map[string]bool{}
	add := func(raw string) {
		a := strings.TrimSpace(raw)
		if a == "" {
			return
		}
		key := strings.ToLower(a)
		if seen[key] {
			return
		}
		seen[key] = true
		out = append(out, a)
	}
	add(p.Address)
	for _, a := range p.RankedEffectiveAddresses() {
		add(a)
	}
	return out
}

func isTimeoutError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

type idleWatchdogReader struct {
	r       io.Reader
	timeout time.Duration
	onIdle  func()
}

func (ir *idleWatchdogReader) Read(p []byte) (int, error) {
	if ir.timeout <= 0 {
		return ir.r.Read(p)
	}
	timer := time.AfterFunc(ir.timeout, ir.onIdle)
	n, err := ir.r.Read(p)
	timer.Stop()
	return n, err
}

func (m *Manager) resolveTicketPeer(ctx context.Context, t Ticket) storage.PairedPeer {
	m.mu.RLock()
	lookup := m.peerLookup
	m.mu.RUnlock()
	if lookup == nil || t.Peer.NodeID == "" {
		return t.Peer
	}
	fresh, ok := lookup(ctx, t.Peer.NodeID)
	if !ok || fresh.CertSHA256 == "" || (t.Peer.CertSHA256 != "" && !strings.EqualFold(fresh.CertSHA256, t.Peer.CertSHA256)) {
		return t.Peer
	}
	if fresh.Address == "" && t.Peer.Address != "" {
		fresh.Address = t.Peer.Address
	}
	return fresh
}

func (m *Manager) recordMatchedTicketAddr(ctx context.Context, ticketID string, peerID identity.NodeID, addr string) {
	var hook func(context.Context, identity.NodeID, string)
	m.mu.Lock()
	if cur, ok := m.tickets[ticketID]; ok && cur.Peer.Address != addr {
		cur.Peer.Address = addr
		m.tickets[ticketID] = cur
	}
	hook = m.onPeerAddrMatched
	m.mu.Unlock()
	if hook != nil && peerID != "" && addr != "" {
		hook(ctx, peerID, addr)
	}
}

func (m *Manager) proxyRemoteRange(ctx context.Context, w http.ResponseWriter, r *http.Request, t Ticket) {
	peerRec := m.resolveTicketPeer(ctx, t)
	cli := m.clientForPeer(ctx, peerRec)
	if cli == nil {
		http.Error(w, "stream ticket revoked", http.StatusUnauthorized)
		return
	}
	addrs := candidatePeerAddresses(peerRec)
	if len(addrs) == 0 {
		http.Error(w, "remote peer unreachable", http.StatusBadGateway)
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
		if r.Method == http.MethodHead && t.Mode == resolver.ModeDirectPlay {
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

	var (
		resp        *http.Response
		err         error
		matchedAddr string
	)
	for i, addr := range addrs {
		if ctx.Err() != nil {
			break
		}
		attemptCtx := reqCtx
		var attemptCancel context.CancelFunc
		if len(addrs) > 1 && i < len(addrs)-1 {
			perTry := min(m.headerTimeout(), 6*time.Second)
			if t.Mode == resolver.ModeDirectStream || t.Mode == resolver.ModeLiveTranscode {
				perTry = min(m.headerTimeout(), 10*time.Second)
			}
			dialCtx, dialCancel := context.WithCancel(reqCtx)
			dialTimer := time.AfterFunc(perTry, dialCancel)
			resp, err = attemptAddr(dialCtx, addr)
			dialTimer.Stop()
			attemptCancel = dialCancel
		} else {
			resp, err = attemptAddr(attemptCtx, addr)
			if err != nil && len(addrs) == 1 && ctx.Err() == nil && !isTimeoutError(err) {
				// Evict stale half-open pooled connections and retry once on a fresh socket.
				cli.CloseIdleConnections()
				resp, err = attemptAddr(attemptCtx, addr)
			}
		}
		if err == nil && resp != nil {
			if resp.StatusCode >= 500 && len(addrs) > 1 && i < len(addrs)-1 {
				resp.Body.Close()
				if attemptCancel != nil {
					attemptCancel()
				}
				cli.CloseIdleConnections()
				resp = nil
				continue
			}
			matchedAddr = addr
			if attemptCancel != nil {
				defer attemptCancel()
			}
			break
		}
		if attemptCancel != nil {
			attemptCancel()
		}
		cli.CloseIdleConnections()
	}

	if err != nil || resp == nil {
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
	if matchedAddr != "" && matchedAddr != t.Peer.Address {
		m.recordMatchedTicketAddr(ctx, t.ID, peerRec.NodeID, matchedAddr)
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
		onIdle: func() {
			reqCancel()
			cli.CloseIdleConnections()
		},
	}
	_, _ = io.Copy(w, reader)
}

func (m *Manager) serveFFmpegPipe(ctx context.Context, w http.ResponseWriter, r *http.Request, t Ticket) {
	if !t.IsLocal || t.LocalPath == "" {
		http.Error(w, "live transcoding requires local input path", http.StatusBadRequest)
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
