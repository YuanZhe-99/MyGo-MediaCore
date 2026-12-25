package peer

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/YuanZhe-99/MyGo-MediaCore/config"
	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/YuanZhe-99/MyGo-Network/bridge"
	"github.com/YuanZhe-99/MyGo-Network/endpoints"
	"github.com/YuanZhe-99/MyGo-Network/netaddr"
)

// PeerProtocolVersion is the version of the mTLS /peer/v1 protocol.
// Version 2 adds deviceKind/preferredAv1Encoder negotiation and symmetric
// library sync under /peer/v1/sync/*. Peers advertising protocolVersion < 2
// are capped at "stream" mode.
const PeerProtocolVersion = 2

// HeaderDisplayName carries the sender's URL-query-escaped UTF-8 device display
// name on authenticated mTLS /peer/v1 requests and responses so paired devices
// (including thin mobile clients without a listener) stay renamed in sync.
func HeaderDisplayName() string { return domain.Header("Display-Name") }

// HeaderMyGoNodeID carries the sender's canonical 16-hex unified MyGo NodeID on
// authenticated mTLS /peer/v1 requests and responses so paired devices learn
// and hot-update each other's 4x4 MyGo NodeID automatically on connect.
func HeaderMyGoNodeID() string { return domain.Header("MyGo-Node-ID") }

// DecodeMyGoNodeIDHeader validates and normalizes a HeaderMyGoNodeID header value.
func DecodeMyGoNodeIDHeader(raw string) string {
	return identity.NormalizeMyGoNodeID(raw)
}

func setMyGoNodeIDHeader(h http.Header, mygoNodeID string) {
	if norm := identity.NormalizeMyGoNodeID(mygoNodeID); norm != "" {
		h.Set(HeaderMyGoNodeID(), norm)
	}
}

// ValidateDisplayName trims raw and verifies that it is non-empty, contains at
// most 64 Unicode runes, and contains no control characters.
// Inputs: raw candidate device display name.
// Returns: trimmed name and true when valid; empty string and false otherwise.
func ValidateDisplayName(raw string) (string, bool) {
	clean := strings.TrimSpace(raw)
	if clean == "" || utf8.RuneCountInString(clean) > 64 {
		return "", false
	}
	for _, r := range clean {
		if unicode.IsControl(r) {
			return "", false
		}
	}
	return clean, true
}

// DecodeDisplayNameHeader decodes and validates a HeaderDisplayName value,
// rejecting oversized or malformed inputs.
func DecodeDisplayNameHeader(raw string) (string, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" || len(raw) > 512 {
		return "", false
	}
	unescaped, err := url.QueryUnescape(raw)
	if err != nil {
		return "", false
	}
	return ValidateDisplayName(unescaped)
}

func setDisplayNameHeader(h http.Header, name string) {
	if clean, ok := ValidateDisplayName(name); ok {
		h.Set(HeaderDisplayName(), url.QueryEscape(clean))
	}
}

// DefaultDeviceKind returns the device_kind ("mobile" or "desktop") for the
// current runtime operating system.
func DefaultDeviceKind() string {
	return NormalizeDeviceKind("", runtime.GOOS)
}

// NormalizeDeviceKind returns "mobile" or "desktop", honoring an explicit
// value when valid and otherwise inferring from platform (android*/ios*).
func NormalizeDeviceKind(kind, platform string) string {
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case storage.DeviceKindMobile:
		return storage.DeviceKindMobile
	case storage.DeviceKindDesktop:
		return storage.DeviceKindDesktop
	}
	lp := strings.ToLower(strings.TrimSpace(platform))
	if strings.HasPrefix(lp, "android") || strings.HasPrefix(lp, "ios") {
		return storage.DeviceKindMobile
	}
	return storage.DeviceKindDesktop
}

// EffectiveSyncModeForProtocol caps a requested local sync mode when talking
// to an older peer whose protocolVersion is below 2 (downgrading "sync" to
// "stream" so legacy peers continue browsing and streaming cleanly).
func EffectiveSyncModeForProtocol(localMode string, remoteProtocolVersion int) string {
	if remoteProtocolVersion < 2 && localMode == storage.SyncModeSync {
		return storage.SyncModeStream
	}
	return localMode
}

type peerCtxKey struct{}

// WithCallerContext returns a child context carrying caller as the
// authenticated paired peer (primarily for handler tests and mounted routers).
func WithCallerContext(ctx context.Context, caller storage.PairedPeer) context.Context {
	return context.WithValue(ctx, peerCtxKey{}, caller)
}

// CallerFromContext returns the authenticated paired peer attached by mTLS middleware.
func CallerFromContext(ctx context.Context) (storage.PairedPeer, bool) {
	p, ok := ctx.Value(peerCtxKey{}).(storage.PairedPeer)
	return p, ok
}

// muxListener multiplexes a TCP listener with injected inbound streams (such as
// EasyTier MyGo userspace bridge.ListenInbound connections) so both pass
// through the same TLS 1.3 mTLS listener while preserving real peer RemoteAddr.
type muxListener struct {
	base       net.Listener
	conns      chan net.Conn
	errs       chan error
	done       chan struct{}
	acceptDone chan struct{}
	once       sync.Once
}

func newMuxListener(base net.Listener) *muxListener {
	ml := &muxListener{
		base:       base,
		conns:      make(chan net.Conn, 32),
		errs:       make(chan error, 1),
		done:       make(chan struct{}),
		acceptDone: make(chan struct{}),
	}
	go func() {
		defer close(ml.acceptDone)
		for {
			c, err := base.Accept()
			if err != nil {
				select {
				case <-ml.done:
					return
				default:
				}
				select {
				case ml.errs <- err:
				default:
				}
				return
			}
			select {
			case <-ml.done:
				_ = c.Close()
				return
			default:
			}
			select {
			case ml.conns <- c:
			case <-ml.done:
				_ = c.Close()
				return
			}
		}
	}()
	return ml
}

func (ml *muxListener) Accept() (net.Conn, error) {
	select {
	case c := <-ml.conns:
		return c, nil
	case err := <-ml.errs:
		return nil, err
	case <-ml.done:
		return nil, net.ErrClosed
	}
}

func (ml *muxListener) Close() error {
	var err error
	ml.once.Do(func() {
		close(ml.done)
		err = ml.base.Close()
	})
	<-ml.acceptDone
	return err
}

func (ml *muxListener) Addr() net.Addr {
	return ml.base.Addr()
}

func (ml *muxListener) Inject(c net.Conn) error {
	if c == nil {
		return errors.New("peer: nil injected conn")
	}
	select {
	case <-ml.done:
		_ = c.Close()
		return net.ErrClosed
	case ml.conns <- c:
		return nil
	}
}

// Server hosts the mutual-TLS 1.3 /peer/v1 HTTPS listener for one Media Core
// node. It is started only when RemoteAccessEnabled is true.
type Server struct {
	mu                  sync.Mutex
	id                  Identity
	mygoNodeID          string
	displayName         string
	store               *storage.Store
	pairing             *pairingManager
	mux                 *http.ServeMux
	srv                 *http.Server
	ln                  net.Listener
	muxLn               *muxListener
	serveDone           chan struct{}
	onPaired            func(storage.PairedPeer)
	onPeerUpdated       func()
	onUnpaired          func(identity.NodeID, string)
	canTranscode        func() bool
	preferredAV1Encoder func() string
	bridgeStatusFn      func() *bridge.Status
	extraEndpointsFn    func(port string) []AdvertisedEndpoint
	deviceKind          string
	advertiseAddrs      []string
	discoverRateMu      sync.Mutex
	discoverWindowAt    time.Time
	discoverWindowHits  int
}

// DiscoverInfo is the strictly public, unauthenticated discovery metadata
// returned by GET /api/v1/peer/discover while RemoteAccessEnabled is true.
// It never contains library names, file paths, or secrets.
type DiscoverInfo struct {
	ProtocolVersion int             `json:"protocolVersion"`
	NodeID          identity.NodeID `json:"nodeId"`
	MyGoNodeID      string          `json:"mygoNodeId,omitempty"`
	DisplayName     string          `json:"displayName"`
	CertSHA256      string          `json:"certSha256"`
	Platform        string          `json:"platform"`
}

// ErrPeerRevoked is returned when a remote peer rejects this node's pinned
// certificate with HTTP 403 Forbidden.
var ErrPeerRevoked = errors.New("peer: access revoked (403)")

// ErrEndpointUnsupported is returned when an older peer responds with HTTP 404
// to a newer optional /peer/v1 endpoint (such as POST /peer/v1/device/name).
var ErrEndpointUnsupported = errors.New("peer: endpoint unsupported (404)")

// ErrCertPinMismatch is returned when the remote TLS certificate SHA-256
// fingerprint does not match the paired peer's pinned fingerprint (for example
// when a private IP collides with another host or a local proxy intercepts TLS).
var ErrCertPinMismatch = errors.New("peer: certificate pin mismatch")

// IsPeerRevokedBody reports whether an HTTP 403 response body indicates that
// the remote peer's requirePeer middleware rejected this node's certificate as
// untrusted or revoked (as opposed to a per-library sync permission denial).
func IsPeerRevokedBody(body []byte) bool {
	low := strings.ToLower(string(body))
	return strings.Contains(low, "peer_revoked") || strings.Contains(low, "untrusted or revoked peer")
}

// SetOnPeerUpdated registers a callback invoked when an authenticated peer
// updates persisted peer metadata such as its display name.
func (s *Server) SetOnPeerUpdated(fn func()) {
	s.mu.Lock()
	s.onPeerUpdated = fn
	s.mu.Unlock()
}

// SetOnUnpaired registers a callback invoked when an authenticated peer calls
// POST /peer/v1/unpair so the host node can perform full symmetric cleanup
// (cancelling transfers, purging caches, and notifying the UI).
func (s *Server) SetOnUnpaired(fn func(identity.NodeID, string)) {
	s.mu.Lock()
	s.onUnpaired = fn
	s.mu.Unlock()
}

// SetDisplayName updates the human-readable node name advertised during pairing
// and authenticated /peer/v1/ping responses.
func (s *Server) SetDisplayName(name string) {
	s.mu.Lock()
	s.displayName = strings.TrimSpace(name)
	s.mu.Unlock()
}

// DisplayName returns the server's current advertised display name.
func (s *Server) DisplayName() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.displayName
}

// SetMyGoNodeID updates this node's unified 16-hex MyGo NodeID advertised in
// pairing invites, headers, pings, and manifests (supporting live runtime
// convergence on Android).
func (s *Server) SetMyGoNodeID(id string) {
	norm := identity.NormalizeMyGoNodeID(id)
	s.mu.Lock()
	s.mygoNodeID = norm
	s.id.MyGoNodeID = norm
	s.mu.Unlock()
}

// MyGoNodeID returns this server's current canonical 16-hex MyGo NodeID.
func (s *Server) MyGoNodeID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.mygoNodeID
}

// SetBridgeStatusFunc registers an optional provider returning the live
// EasyTier MyGo bridge.Status so AdvertisedEndpoints merges authoritative
// overlay domains and virtual IPs automatically.
func (s *Server) SetBridgeStatusFunc(fn func() *bridge.Status) {
	s.mu.Lock()
	s.bridgeStatusFn = fn
	s.mu.Unlock()
	InvalidateLocalEndpointCache()
}

// SetExtraEndpointsFunc registers an optional provider returning additional
// auto-discovered endpoints (such as standalone no_tun EasyTier virtual IPs)
// for the active peer listener port.
func (s *Server) SetExtraEndpointsFunc(fn func(port string) []AdvertisedEndpoint) {
	s.mu.Lock()
	s.extraEndpointsFn = fn
	s.mu.Unlock()
}

// NewServer constructs a peer Server backed by id and store.
func NewServer(id Identity, displayName string, store *storage.Store, onPaired func(storage.PairedPeer)) *Server {
	s := &Server{
		id:          id,
		mygoNodeID:  identity.NormalizeMyGoNodeID(id.MyGoNodeID),
		displayName: displayName,
		store:       store,
		pairing:     &pairingManager{},
		mux:         http.NewServeMux(),
		onPaired:    onPaired,
	}
	s.mux.HandleFunc("GET /api/v1/peer/discover", s.handleDiscover)
	s.mux.HandleFunc("POST /peer/v1/pair", s.handlePair)
	s.mux.HandleFunc("POST /peer/v1/unpair", s.requirePeer(s.handleUnpair))
	s.mux.HandleFunc("GET /peer/v1/ping", s.requirePeer(s.handlePing))
	s.mux.HandleFunc("POST /peer/v1/device/name", s.requirePeer(s.handleSetDisplayName))
	s.mux.HandleFunc("POST /peer/v1/device/endpoints", s.requirePeer(s.handleSetPeerEndpoints))
	return s
}

// HandleAuthenticated registers an additional mTLS-authenticated peer route
// (used by Workflow 06 catalog sync and on-demand metadata handlers).
func (s *Server) HandleAuthenticated(pattern string, h http.HandlerFunc) {
	s.mux.HandleFunc(pattern, s.requirePeer(h))
}

// Start binds addr with TLS 1.3 (requesting client certificates so /pair and
// authenticated mTLS routes share one port securely). It uses
// endpoints.ListenDynamicTCP so port 0 allocates a free OS dynamic port and any
// occupied preferred port falls back automatically to an OS-allocated port.
func (s *Server) Start(addr string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ln != nil {
		return nil
	}
	trimmed := strings.TrimSpace(addr)
	if trimmed == "" {
		trimmed = config.DefaultPeerListenAddr
	}
	host, portStr, err := net.SplitHostPort(trimmed)
	if err != nil {
		return err
	}
	preferredPort, err := strconv.Atoi(portStr)
	if err != nil || preferredPort < 0 || preferredPort > 65535 {
		return fmt.Errorf("peer: invalid listen port %q", portStr)
	}
	rawLn, _, err := endpoints.ListenDynamicTCP(host, preferredPort)
	if err != nil {
		return err
	}
	ml := newMuxListener(rawLn)
	tlsCfg := &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{s.id.Certificate},
		ClientAuth:   tls.RequestClientCert,
	}
	tlsLn := tls.NewListener(ml, tlsCfg)
	srv := &http.Server{
		Handler:           s.mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	serveDone := make(chan struct{})
	s.muxLn = ml
	s.ln = tlsLn
	s.srv = srv
	s.serveDone = serveDone
	go func() {
		defer close(serveDone)
		_ = srv.Serve(tlsLn)
	}()
	return nil
}

// InjectRawConn feeds an inbound virtual TCP stream (such as a connection
// accepted via bridge.Client.ListenInbound in Android userspace mode) directly
// into the server's TLS 1.3 mTLS listener while preserving the connection's
// authentic virtual RemoteAddr.
func (s *Server) InjectRawConn(rawConn net.Conn) error {
	s.mu.Lock()
	ml := s.muxLn
	s.mu.Unlock()
	if ml == nil {
		if rawConn != nil {
			_ = rawConn.Close()
		}
		return net.ErrClosed
	}
	return ml.Inject(rawConn)
}

// Stop shuts down the peer TLS listener and waits for the underlying listening
// socket to close before returning.
func (s *Server) Stop(ctx context.Context) error {
	s.mu.Lock()
	srv := s.srv
	ln := s.ln
	serveDone := s.serveDone
	s.srv = nil
	s.ln = nil
	s.muxLn = nil
	s.serveDone = nil
	s.mu.Unlock()
	var err error
	if srv != nil {
		err = srv.Shutdown(ctx)
	}
	if ln != nil {
		_ = ln.Close()
	}
	if serveDone != nil {
		select {
		case <-serveDone:
		case <-ctx.Done():
		}
	}
	return err
}

// Port returns the active TCP listener port, or 0 when stopped.
func (s *Server) Port() uint16 {
	addr := s.Addr()
	if addr == "" {
		return 0
	}
	_, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return 0
	}
	n, err := strconv.ParseUint(portStr, 10, 16)
	if err != nil {
		return 0
	}
	return uint16(n)
}

// Addr returns the bound listener address, or empty string when stopped.
func (s *Server) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ln == nil {
		return ""
	}
	return s.ln.Addr().String()
}

// Running reports whether the peer mTLS listener is currently active.
func (s *Server) Running() bool { return s.Addr() != "" }

// Identity returns this node's TLS Identity.
func (s *Server) Identity() Identity { return s.id }

// SetCanTranscodeFunc registers a callback reporting whether this node has a
// working FFmpeg binary for authorized live remote transcoding.
func (s *Server) SetCanTranscodeFunc(fn func() bool) {
	s.mu.Lock()
	s.canTranscode = fn
	s.mu.Unlock()
}

// CanTranscode reports whether this node advertises live transcoding support.
func (s *Server) CanTranscode() bool {
	s.mu.Lock()
	fn := s.canTranscode
	s.mu.Unlock()
	if fn == nil {
		return false
	}
	return fn()
}

// SetDeviceKind overrides the advertised device_kind ("desktop" or "mobile")
// returned in /pair and /ping responses.
func (s *Server) SetDeviceKind(kind string) {
	s.mu.Lock()
	s.deviceKind = NormalizeDeviceKind(kind, runtime.GOOS)
	s.mu.Unlock()
}

// DeviceKind returns the node's advertised device_kind ("desktop" or "mobile").
func (s *Server) DeviceKind() string {
	s.mu.Lock()
	k := s.deviceKind
	s.mu.Unlock()
	if k == "" {
		return DefaultDeviceKind()
	}
	return k
}

// SetPreferredAV1EncoderFunc registers an optional callback returning this
// node's preferred AV1 encoder label for /pair and /ping capability negotiation.
func (s *Server) SetPreferredAV1EncoderFunc(fn func() string) {
	s.mu.Lock()
	s.preferredAV1Encoder = fn
	s.mu.Unlock()
}

// PreferredAV1Encoder returns this node's advertised preferred AV1 encoder label.
func (s *Server) PreferredAV1Encoder() string {
	s.mu.Lock()
	fn := s.preferredAV1Encoder
	s.mu.Unlock()
	if fn == nil {
		return ""
	}
	return strings.TrimSpace(fn())
}

// SetAdvertiseAddrs configures optional explicit host:port addresses (such as
// Tailscale, EasyTier, or DDNS endpoints) to include first as host-shared
// manual endpoints (Tier 2 on peers) in pairing invites and sync handshakes.
func (s *Server) SetAdvertiseAddrs(addrs []string) {
	norm := storage.MergePeerAddresses(addrs)
	s.mu.Lock()
	s.advertiseAddrs = norm
	s.mu.Unlock()
	InvalidateLocalEndpointCache()
}

// AdvertisedEndpoints returns all client-connectable endpoints for this server:
// host-configured manual advertise addresses first (Manual == true, Tier 2 on
// peers), followed by filtered auto-detected LAN, verified mDNS (.local),
// Tailscale, EasyTier, bridge overlay, standalone no_tun EasyTier, mesh, and
// WAN endpoints when bound to 0.0.0.0 or ::, or the explicit bind address (such
// as 127.0.0.1 in tests) when bound specifically.
func (s *Server) AdvertisedEndpoints() []AdvertisedEndpoint {
	s.mu.Lock()
	custom := append([]string(nil), s.advertiseAddrs...)
	ln := s.ln
	bridgeFn := s.bridgeStatusFn
	extraFn := s.extraEndpointsFn
	s.mu.Unlock()
	if ln == nil {
		return nil
	}
	seen := map[string]bool{}
	out := make([]AdvertisedEndpoint, 0, len(custom)+4)
	add := func(ep AdvertisedEndpoint) {
		norm := storage.NormalizePeerAddress(ep.Addr)
		if norm == "" {
			return
		}
		key := strings.ToLower(norm)
		if seen[key] {
			return
		}
		seen[key] = true
		ep.Addr = norm
		ep.Kind = storage.NormalizeEndpointKind(ep.Kind, norm)
		out = append(out, ep)
	}
	for _, a := range custom {
		add(AdvertisedEndpoint{
			Addr:   a,
			Kind:   storage.InferEndpointKind(a),
			Manual: true,
		})
	}
	addr := ln.Addr().String()
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		add(AdvertisedEndpoint{Addr: addr, Kind: storage.InferEndpointKind(addr)})
		return out
	}
	var hubStatus *bridge.Status
	if bridgeFn != nil {
		hubStatus = bridgeFn()
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		for _, ep := range detectAdvertiseEndpointsWithBridge(port, hubStatus) {
			add(ep)
		}
		if extraFn != nil {
			for _, ep := range extraFn(port) {
				add(ep)
			}
		}
		if len(out) == 0 {
			add(AdvertisedEndpoint{
				Addr: net.JoinHostPort("127.0.0.1", port),
				Kind: storage.EndpointKindLAN,
			})
		}
		return out
	}
	add(AdvertisedEndpoint{Addr: addr, Kind: storage.InferEndpointKind(addr)})
	if hubStatus != nil {
		for _, ep := range fromNetAddrAdvertised(netaddr.MergeBridgeStatus(nil, port, hubStatus)) {
			add(ep)
		}
	}
	if extraFn != nil {
		for _, ep := range extraFn(port) {
			add(ep)
		}
	}
	return out
}

// AdvertisedAddrs returns all client-connectable host:port addresses for this
// server in advertisement priority order.
func (s *Server) AdvertisedAddrs() []string {
	eps := s.AdvertisedEndpoints()
	if len(eps) == 0 {
		return nil
	}
	out := make([]string, 0, len(eps))
	for _, ep := range eps {
		out = append(out, ep.Addr)
	}
	return out
}

// AdvertisedAddr returns the primary client-connectable host:port for this server.
func (s *Server) AdvertisedAddr() string {
	addrs := s.AdvertisedAddrs()
	if len(addrs) == 0 {
		return ""
	}
	return addrs[0]
}

// IssuePairingInvite generates a single-use 6-digit code and QR URI embedding
// prioritized advertised addresses within the QR byte budget alongside the full
// AdvertisedEndpoints list and this node's unified 4x4 MyGo NodeID.
func (s *Server) IssuePairingInvite(ttl time.Duration) (PairingInvite, error) {
	eps := s.AdvertisedEndpoints()
	if len(eps) == 0 {
		return PairingInvite{}, errors.New("peer: remote access must be enabled before creating a pairing code")
	}
	return s.pairing.issue(s.id.NodeID, s.MyGoNodeID(), eps, s.id.CertSHA256, ttl)
}

func isLoopbackRemoteAddr(remoteAddr string) bool {
	host, _, err := net.SplitHostPort(strings.TrimSpace(remoteAddr))
	if err != nil {
		host = strings.TrimSpace(remoteAddr)
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
		return true
	}
	return false
}

func (s *Server) requirePeer(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
			http.Error(w, "client certificate required", http.StatusForbidden)
			return
		}
		fp := CertFingerprintHex(r.TLS.PeerCertificates[0].Raw)
		peerRec, err := s.store.GetPairedPeerByCert(r.Context(), fp)
		if err != nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"error":"peer_revoked","message":"untrusted or revoked peer"}`))
			return
		}
		_ = s.store.TouchPeerSeen(r.Context(), peerRec.NodeID, "")
		_ = s.store.SetPeerOnline(r.Context(), peerRec.NodeID, true)
		if hdr := r.Header.Get(HeaderDisplayName()); hdr != "" {
			if clean, ok := DecodeDisplayNameHeader(hdr); ok {
				s.applyCallerDisplayName(r.Context(), &peerRec, clean)
			}
		}
		if mgHdr := r.Header.Get(HeaderMyGoNodeID()); mgHdr != "" {
			if norm := DecodeMyGoNodeIDHeader(mgHdr); norm != "" {
				s.applyCallerMyGoNodeID(r.Context(), &peerRec, norm)
			}
		}
		setDisplayNameHeader(w.Header(), s.DisplayName())
		setMyGoNodeIDHeader(w.Header(), s.MyGoNodeID())
		ctx := context.WithValue(r.Context(), peerCtxKey{}, peerRec)
		next(w, r.WithContext(ctx))
	}
}

func (s *Server) applyCallerMyGoNodeID(ctx context.Context, peerRec *storage.PairedPeer, norm string) {
	if peerRec == nil || norm == "" || norm == peerRec.MyGoNodeID {
		return
	}
	changed, err := s.store.UpdatePeerMyGoNodeID(ctx, peerRec.NodeID, norm)
	if err != nil || !changed {
		return
	}
	peerRec.MyGoNodeID = norm
	s.mu.Lock()
	cb := s.onPeerUpdated
	s.mu.Unlock()
	if cb != nil {
		cb()
	}
}

func (s *Server) applyCallerDisplayName(ctx context.Context, peerRec *storage.PairedPeer, clean string) {
	if peerRec == nil || clean == "" || clean == peerRec.DisplayName {
		return
	}
	if err := s.store.UpdatePeerDisplayName(ctx, peerRec.NodeID, clean); err != nil {
		return
	}
	peerRec.DisplayName = clean
	s.mu.Lock()
	cb := s.onPeerUpdated
	s.mu.Unlock()
	if cb != nil {
		cb()
	}
}

type pairRequest struct {
	NodeID              identity.NodeID      `json:"nodeId"`
	MyGoNodeID          string               `json:"mygoNodeId,omitempty"`
	DisplayName         string               `json:"displayName"`
	Platform            string               `json:"platform"`
	DeviceKind          string               `json:"deviceKind,omitempty"`
	PeerAddr            string               `json:"peerAddr"`
	PeerAddrs           []string             `json:"peerAddrs,omitempty"`
	AdvertisedEndpoints []AdvertisedEndpoint `json:"advertisedEndpoints,omitempty"`
	Code                string               `json:"code"`
	Proof               string               `json:"proof"`
}

type pairResponse struct {
	ProtocolVersion     int                  `json:"protocolVersion"`
	NodeID              identity.NodeID      `json:"nodeId"`
	MyGoNodeID          string               `json:"mygoNodeId,omitempty"`
	DisplayName         string               `json:"displayName"`
	Platform            string               `json:"platform"`
	DeviceKind          string               `json:"deviceKind,omitempty"`
	PreferredAV1Encoder string               `json:"preferredAv1Encoder,omitempty"`
	PeerAddrs           []string             `json:"peerAddrs,omitempty"`
	AdvertisedEndpoints []AdvertisedEndpoint `json:"advertisedEndpoints,omitempty"`
	CertSHA256          string               `json:"certSha256"`
	Proof               string               `json:"proof"`
}

func (s *Server) allowDiscoverRequest(now time.Time) bool {
	s.discoverRateMu.Lock()
	defer s.discoverRateMu.Unlock()
	if s.discoverWindowAt.IsZero() || now.Sub(s.discoverWindowAt) >= time.Minute {
		s.discoverWindowAt = now
		s.discoverWindowHits = 0
	}
	if s.discoverWindowHits >= 120 {
		return false
	}
	s.discoverWindowHits++
	return true
}

func (s *Server) handleDiscover(w http.ResponseWriter, _ *http.Request) {
	if !s.allowDiscoverRequest(time.Now()) {
		http.Error(w, "rate limit exceeded", http.StatusTooManyRequests)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(DiscoverInfo{
		ProtocolVersion: PeerProtocolVersion,
		NodeID:          s.id.NodeID,
		MyGoNodeID:      s.MyGoNodeID(),
		DisplayName:     s.DisplayName(),
		CertSHA256:      s.id.CertSHA256,
		Platform:        runtime.GOOS + "/" + runtime.GOARCH,
	})
}

// ProbeDiscover queries GET /api/v1/peer/discover over TLS 1.3 at addr using
// dialCtx (falling back to peerDialContext when nil) and verifies that the
// server's presented leaf TLS certificate SHA-256 matches the reported
// certSha256 before returning the public discovery payload.
func ProbeDiscover(
	ctx context.Context,
	dialCtx func(context.Context, string, string) (net.Conn, error),
	addr string,
) (DiscoverInfo, error) {
	norm := storage.NormalizePeerAddress(addr)
	if norm == "" {
		return DiscoverInfo{}, errors.New("peer: empty discover address")
	}
	if dialCtx == nil {
		dialCtx = peerDialContext(&net.Dialer{Timeout: 1200 * time.Millisecond})
	}
	var presentedFP string
	tr := &http.Transport{
		DialContext:       dialCtx,
		DisableKeepAlives: true,
		TLSClientConfig: &tls.Config{
			MinVersion:         tls.VersionTLS13,
			InsecureSkipVerify: true, // unpaired discovery; bound to response certSha256 below
			VerifyPeerCertificate: func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
				if len(rawCerts) == 0 {
					return errors.New("peer: server presented no certificate")
				}
				presentedFP = CertFingerprintHex(rawCerts[0])
				return nil
			},
		},
	}
	defer tr.CloseIdleConnections()
	cli := &http.Client{Transport: tr, Timeout: 1500 * time.Millisecond}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+norm+"/api/v1/peer/discover", nil)
	if err != nil {
		return DiscoverInfo{}, err
	}
	resp, err := cli.Do(req)
	if err != nil {
		return DiscoverInfo{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return DiscoverInfo{}, fmt.Errorf("peer: discover HTTP %d", resp.StatusCode)
	}
	var info DiscoverInfo
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<10)).Decode(&info); err != nil {
		return DiscoverInfo{}, err
	}
	info.MyGoNodeID = identity.NormalizeMyGoNodeID(info.MyGoNodeID)
	info.CertSHA256 = strings.ToLower(strings.TrimSpace(info.CertSHA256))
	info.DisplayName = strings.TrimSpace(info.DisplayName)
	if !identity.ValidID(string(info.NodeID)) {
		return DiscoverInfo{}, errors.New("peer: invalid discover nodeId")
	}
	if presentedFP == "" || info.CertSHA256 == "" || info.CertSHA256 != presentedFP {
		return DiscoverInfo{}, ErrCertPinMismatch
	}
	return info, nil
}

func (s *Server) handlePair(w http.ResponseWriter, r *http.Request) {
	if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
		http.Error(w, "client TLS certificate required for pairing", http.StatusForbidden)
		return
	}
	var req pairRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 32<<10)).Decode(&req); err != nil {
		http.Error(w, "invalid pairing request", http.StatusBadRequest)
		return
	}
	if !identity.ValidID(string(req.NodeID)) || req.NodeID == s.id.NodeID {
		http.Error(w, "invalid peer nodeId", http.StatusBadRequest)
		return
	}
	clientDER := r.TLS.PeerCertificates[0].Raw
	if err := s.pairing.verifyAndConsume(req.Code, clientDER, s.id.CertDER, req.Proof); err != nil {
		http.Error(w, err.Error(), http.StatusForbidden)
		return
	}

	allowLoopback := isLoopbackRemoteAddr(r.RemoteAddr)
	var callerEndpoints []storage.PeerEndpoint
	if len(req.AdvertisedEndpoints) > 0 {
		callerEndpoints = FilterRemoteEndpoints(req.AdvertisedEndpoints, allowLoopback)
	} else {
		rawList := storage.MergePeerAddresses([]string{req.PeerAddr}, req.PeerAddrs)
		adv := make([]AdvertisedEndpoint, 0, len(rawList))
		for _, a := range rawList {
			adv = append(adv, AdvertisedEndpoint{Addr: a, Kind: storage.InferEndpointKind(a)})
		}
		callerEndpoints = FilterRemoteEndpoints(adv, allowLoopback)
	}
	callerAddrs := make([]string, 0, len(callerEndpoints))
	for _, ep := range callerEndpoints {
		callerAddrs = append(callerAddrs, ep.Addr)
	}
	callerPrimary := ""
	if len(callerAddrs) > 0 {
		callerPrimary = callerAddrs[0]
	}
	peerRec := storage.PairedPeer{
		NodeID:          req.NodeID,
		MyGoNodeID:      identity.NormalizeMyGoNodeID(req.MyGoNodeID),
		DisplayName:     strings.TrimSpace(req.DisplayName),
		Address:         callerPrimary,
		Addresses:       callerAddrs,
		RemoteEndpoints: callerEndpoints,
		CertSHA256:      CertFingerprintHex(clientDER),
		Platform:        req.Platform,
		DeviceKind:      NormalizeDeviceKind(req.DeviceKind, req.Platform),
		Online:          true,
	}
	if peerRec.DisplayName == "" {
		peerRec.DisplayName = "Peer PC"
	}
	if err := s.store.ResetPeerSessionOnPair(r.Context(), peerRec); err != nil {
		http.Error(w, "failed to record peer", http.StatusInternalServerError)
		return
	}

	srvEndpoints := s.AdvertisedEndpoints()
	srvAddrs := make([]string, 0, len(srvEndpoints))
	for _, ep := range srvEndpoints {
		srvAddrs = append(srvAddrs, ep.Addr)
	}
	serverProof := hex.EncodeToString(computePairingProof(strings.ReplaceAll(strings.TrimSpace(req.Code), " ", ""), clientDER, s.id.CertDER, "server"))
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(pairResponse{
		ProtocolVersion:     PeerProtocolVersion,
		NodeID:              s.id.NodeID,
		MyGoNodeID:          s.MyGoNodeID(),
		DisplayName:         s.DisplayName(),
		Platform:            runtime.GOOS + "/" + runtime.GOARCH,
		DeviceKind:          s.DeviceKind(),
		PreferredAV1Encoder: s.PreferredAV1Encoder(),
		PeerAddrs:           srvAddrs,
		AdvertisedEndpoints: srvEndpoints,
		CertSHA256:          s.id.CertSHA256,
		Proof:               serverProof,
	})
	if fl, ok := w.(http.Flusher); ok {
		fl.Flush()
	}
	if s.onPaired != nil {
		s.onPaired(peerRec)
	}
}

// PingInfo carries the authenticated capability payload returned by
// GET /peer/v1/ping along with the measured round-trip time, advertised
// endpoints, and per-address probe diagnostics.
type PingInfo struct {
	OK                  bool                   `json:"ok"`
	ProtocolVersion     int                    `json:"protocolVersion"`
	NodeID              identity.NodeID        `json:"nodeId"`
	MyGoNodeID          string                 `json:"mygoNodeId,omitempty"`
	DisplayName         string                 `json:"displayName"`
	Platform            string                 `json:"platform"`
	DeviceKind          string                 `json:"deviceKind,omitempty"`
	PreferredAV1Encoder string                 `json:"preferredAv1Encoder,omitempty"`
	CanTranscode        bool                   `json:"canTranscode"`
	ServerAddr          string                 `json:"serverAddr,omitempty"`
	AdvertisedEndpoints []AdvertisedEndpoint   `json:"advertisedEndpoints,omitempty"`
	MatchedAddr         string                 `json:"-"`
	RTTMs               int                    `json:"-"`
	NameHeaderSeen      bool                   `json:"-"`
	ProbeResults        []storage.PeerEndpoint `json:"-"`
	CertMismatchAddrs   []string               `json:"-"`
}

func (s *Server) handleSetDisplayName(w http.ResponseWriter, r *http.Request) {
	caller, ok := CallerFromContext(r.Context())
	if !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	var body struct {
		DisplayName string `json:"displayName"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<10)).Decode(&body); err != nil {
		http.Error(w, "invalid display name payload", http.StatusBadRequest)
		return
	}
	clean, ok := ValidateDisplayName(body.DisplayName)
	if !ok {
		http.Error(w, "invalid display name", http.StatusBadRequest)
		return
	}
	s.applyCallerDisplayName(r.Context(), &caller, clean)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"ok":          true,
		"displayName": s.DisplayName(),
	})
}

func (s *Server) handleSetPeerEndpoints(w http.ResponseWriter, r *http.Request) {
	caller, ok := CallerFromContext(r.Context())
	if !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	var body struct {
		MyGoNodeID string               `json:"mygoNodeId,omitempty"`
		Endpoints  []AdvertisedEndpoint `json:"endpoints"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 32<<10)).Decode(&body); err != nil {
		http.Error(w, "invalid endpoints payload", http.StatusBadRequest)
		return
	}
	if norm := identity.NormalizeMyGoNodeID(body.MyGoNodeID); norm != "" {
		s.applyCallerMyGoNodeID(r.Context(), &caller, norm)
	}
	if len(body.Endpoints) > 0 {
		filtered := FilterRemoteEndpoints(body.Endpoints, isLoopbackRemoteAddr(r.RemoteAddr))
		if len(filtered) > 0 {
			_, _ = s.store.SyncPeerRemoteEndpoints(r.Context(), caller.NodeID, filtered, true)
			s.mu.Lock()
			cb := s.onPeerUpdated
			s.mu.Unlock()
			if cb != nil {
				cb()
			}
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"ok":                  true,
		"mygoNodeId":          s.MyGoNodeID(),
		"advertisedEndpoints": s.AdvertisedEndpoints(),
	})
}

func (s *Server) handleUnpair(w http.ResponseWriter, r *http.Request) {
	caller, ok := CallerFromContext(r.Context())
	if !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	s.mu.Lock()
	cb := s.onUnpaired
	s.mu.Unlock()
	if cb != nil {
		cb(caller.NodeID, caller.DisplayName)
	} else {
		_ = s.store.RemovePairedPeer(r.Context(), caller.NodeID)
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]bool{"ok": true})
}

func (s *Server) handlePing(w http.ResponseWriter, r *http.Request) {
	eps := s.AdvertisedEndpoints()
	primary := ""
	if len(eps) > 0 {
		primary = eps[0].Addr
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(PingInfo{
		OK:                  true,
		ProtocolVersion:     PeerProtocolVersion,
		NodeID:              s.id.NodeID,
		MyGoNodeID:          s.MyGoNodeID(),
		DisplayName:         s.DisplayName(),
		Platform:            runtime.GOOS + "/" + runtime.GOARCH,
		DeviceKind:          s.DeviceKind(),
		PreferredAV1Encoder: s.PreferredAV1Encoder(),
		CanTranscode:        s.CanTranscode(),
		ServerAddr:          primary,
		AdvertisedEndpoints: eps,
	})
}

// PairWithPeer initiates a mutual TLS 1.3 pairing handshake against addr (or a
// comma/semicolon/newline-separated address list) using a single-use 6-digit
// code and optional expectedCertSHA256 fingerprint pin.
func PairWithPeer(ctx context.Context, localID Identity, localName, localPeerAddr, addr, code, expectedCertSHA256 string) (storage.PairedPeer, error) {
	return PairWithPeerAddrs(ctx, localID, localName, storage.ParsePeerAddresses(localPeerAddr), storage.ParsePeerAddresses(addr), code, expectedCertSHA256)
}

// PairWithPeerAddrs probes candidate remote addresses in parallel over TLS 1.3,
// completes the HMAC-bound pairing handshake once against the first reachable
// address whose certificate matches expectedCertSHA256 (when provided), and
// returns a PairedPeer containing the winning Address plus all candidate and
// server-advertised endpoints.
func PairWithPeerAddrs(ctx context.Context, localID Identity, localName string, localPeerAddrs, addrs []string, code, expectedCertSHA256 string) (storage.PairedPeer, error) {
	localNorm := storage.MergePeerAddresses(localPeerAddrs)
	localEps := make([]AdvertisedEndpoint, 0, len(localNorm))
	for _, a := range localNorm {
		localEps = append(localEps, AdvertisedEndpoint{Addr: a, Kind: storage.InferEndpointKind(a)})
	}
	return PairWithPeerEndpoints(ctx, localID, localName, localEps, addrs, code, expectedCertSHA256)
}

// PairWithPeerEndpoints behaves like PairWithPeerAddrs while transmitting this
// node's structured AdvertisedEndpoints (preserving host-shared manual vs auto
// provenance) and recording the remote peer's structured AdvertisedEndpoints.
func PairWithPeerEndpoints(ctx context.Context, localID Identity, localName string, localEndpoints []AdvertisedEndpoint, addrs []string, code, expectedCertSHA256 string) (storage.PairedPeer, error) {
	cands := storage.MergePeerAddresses(addrs)
	code = strings.ReplaceAll(strings.TrimSpace(code), " ", "")
	if len(cands) == 0 || len(code) != 6 {
		return storage.PairedPeer{}, errors.New("peer: address and 6-digit pairing code are required")
	}

	addr, serverDER, err := probeFirstPairingTLS(ctx, localID, cands, expectedCertSHA256)
	if err != nil {
		return storage.PairedPeer{}, err
	}

	clientProof := hex.EncodeToString(computePairingProof(code, localID.CertDER, serverDER, "client"))
	cli := NewPinnedHTTPClient(localID, CertFingerprintHex(serverDER), 10*time.Second)

	localAddrs := make([]string, 0, len(localEndpoints))
	for _, ep := range localEndpoints {
		if norm := storage.NormalizePeerAddress(ep.Addr); norm != "" {
			localAddrs = append(localAddrs, norm)
		}
	}
	localAddrs = storage.MergePeerAddresses(localAddrs)
	localPrimary := ""
	if len(localAddrs) > 0 {
		localPrimary = localAddrs[0]
	}
	payload, _ := json.Marshal(pairRequest{
		NodeID:              localID.NodeID,
		MyGoNodeID:          identity.NormalizeMyGoNodeID(localID.MyGoNodeID),
		DisplayName:         localName,
		Platform:            runtime.GOOS + "/" + runtime.GOARCH,
		DeviceKind:          DefaultDeviceKind(),
		PeerAddr:            localPrimary,
		PeerAddrs:           localAddrs,
		AdvertisedEndpoints: localEndpoints,
		Code:                code,
		Proof:               clientProof,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+addr+"/peer/v1/pair", bytes.NewReader(payload))
	if err != nil {
		return storage.PairedPeer{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := cli.Do(req)
	if err != nil {
		return storage.PairedPeer{}, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode != http.StatusOK {
		return storage.PairedPeer{}, fmt.Errorf("peer: pairing rejected (%d): %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var pr pairResponse
	if err := json.Unmarshal(body, &pr); err != nil {
		return storage.PairedPeer{}, err
	}
	wantServerProof := computePairingProof(code, localID.CertDER, serverDER, "server")
	gotServerProof, err := hex.DecodeString(pr.Proof)
	if err != nil || !hmac.Equal(gotServerProof, wantServerProof) {
		return storage.PairedPeer{}, errors.New("peer: server pairing proof verification failed")
	}

	allowLoopback := storage.IsLoopbackPeerAddress(addr)
	var remoteEps []storage.PeerEndpoint
	if len(pr.AdvertisedEndpoints) > 0 {
		remoteEps = FilterRemoteEndpoints(pr.AdvertisedEndpoints, allowLoopback)
	} else {
		rawList := storage.MergePeerAddresses([]string{addr}, cands, pr.PeerAddrs)
		adv := make([]AdvertisedEndpoint, 0, len(rawList))
		for _, a := range rawList {
			adv = append(adv, AdvertisedEndpoint{Addr: a, Kind: storage.InferEndpointKind(a)})
		}
		remoteEps = FilterRemoteEndpoints(adv, allowLoopback)
	}
	// Ensure the winning pairing address is always represented and marked reachable.
	nowUnix := time.Now().UTC().Unix()
	winFound := false
	for i := range remoteEps {
		if strings.EqualFold(remoteEps[i].Addr, addr) {
			remoteEps[i].Reachable = true
			remoteEps[i].LastVerifiedAt = nowUnix
			winFound = true
			break
		}
	}
	if !winFound && !storage.IsInvalidProxyOrReservedAddress(addr) {
		remoteEps = append([]storage.PeerEndpoint{{
			Addr:           addr,
			Kind:           storage.InferEndpointKind(addr),
			Source:         storage.EndpointSourcePeerAuto,
			Reachable:      true,
			LastVerifiedAt: nowUnix,
		}}, remoteEps...)
	}
	remoteEps = storage.NormalizePeerEndpoints(remoteEps)

	rec := storage.PairedPeer{
		NodeID:          pr.NodeID,
		MyGoNodeID:      identity.NormalizeMyGoNodeID(pr.MyGoNodeID),
		DisplayName:     pr.DisplayName,
		Address:         addr,
		Addresses:       storage.MergePeerAddresses([]string{addr}, cands, pr.PeerAddrs),
		RemoteEndpoints: remoteEps,
		CertSHA256:      CertFingerprintHex(serverDER),
		Platform:        pr.Platform,
		DeviceKind:      NormalizeDeviceKind(pr.DeviceKind, pr.Platform),
		Online:          true,
	}
	rec.Addresses = rec.RankedEffectiveAddresses()
	return rec, nil
}

func probeFirstPairingTLS(ctx context.Context, localID Identity, cands []string, expectedCertSHA256 string) (string, []byte, error) {
	wantFP := strings.ToLower(strings.TrimSpace(expectedCertSHA256))
	dialFn := peerDialContext(&net.Dialer{Timeout: 6 * time.Second})
	probeOne := func(pctx context.Context, target string) ([]byte, error) {
		var der []byte
		rawConn, err := dialFn(pctx, "tcp", target)
		if err != nil {
			return nil, fmt.Errorf("peer: connect %s: %w", target, err)
		}
		tlsConn := tls.Client(rawConn, &tls.Config{
			MinVersion:         tls.VersionTLS13,
			Certificates:       []tls.Certificate{localID.Certificate},
			InsecureSkipVerify: true, // verified via expectedCertSHA256 pin + HMAC binding proof
			VerifyPeerCertificate: func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
				if len(rawCerts) == 0 {
					return errors.New("peer: server presented no certificate")
				}
				fp := CertFingerprintHex(rawCerts[0])
				if wantFP != "" && !strings.EqualFold(fp, wantFP) {
					return errors.New("peer: server TLS certificate fingerprint mismatch (possible MITM)")
				}
				der = append([]byte(nil), rawCerts[0]...)
				return nil
			},
		})
		if err := tlsConn.HandshakeContext(pctx); err != nil {
			_ = tlsConn.Close()
			return nil, fmt.Errorf("peer: connect %s: %w", target, err)
		}
		_ = tlsConn.Close()
		if len(der) == 0 {
			return nil, errors.New("peer: missing server certificate")
		}
		return der, nil
	}
	if len(cands) == 1 {
		der, err := probeOne(ctx, cands[0])
		return cands[0], der, err
	}
	probeCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	type result struct {
		addr string
		der  []byte
		err  error
	}
	ch := make(chan result, len(cands))
	for _, target := range cands {
		t := target
		go func() {
			der, err := probeOne(probeCtx, t)
			ch <- result{addr: t, der: der, err: err}
		}()
	}
	var lastErr error
	for range cands {
		res := <-ch
		if res.err == nil {
			cancel()
			return res.addr, res.der, nil
		}
		lastErr = res.err
	}
	return "", nil, lastErr
}

// NewPinnedHTTPClient returns an HTTPS client enforcing TLS 1.3 mutual
// authentication with strict SHA-256 certificate pinning to expectedCertSHA256
// and Fake-IP-bypassing MagicDNS dial support.
func NewPinnedHTTPClient(localID Identity, expectedCertSHA256 string, timeout time.Duration) *http.Client {
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	want := strings.ToLower(strings.TrimSpace(expectedCertSHA256))
	return &http.Client{
		Timeout: timeout,
		Transport: &http.Transport{
			DialContext: peerDialContext(&net.Dialer{Timeout: 8 * time.Second, KeepAlive: 30 * time.Second}),
			TLSClientConfig: &tls.Config{
				MinVersion:         tls.VersionTLS13,
				Certificates:       []tls.Certificate{localID.Certificate},
				InsecureSkipVerify: true, // strictly pinned in VerifyPeerCertificate below
				VerifyPeerCertificate: func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
					if len(rawCerts) == 0 {
						return errors.New("peer: missing remote certificate")
					}
					if CertFingerprintHex(rawCerts[0]) != want {
						return ErrCertPinMismatch
					}
					return nil
				},
			},
		},
	}
}

// NewPinnedStreamingHTTPClient returns a pinned mTLS 1.3 HTTPS client suitable
// for long-running streaming or chunked Range transfers. Unlike
// NewPinnedHTTPClient (which substitutes a 10s whole-request Timeout when passed
// 0), it leaves Client.Timeout at 0 so per-chunk context deadlines control body
// reads, while bounding connection setup and response headers.
// Inputs: localID, expectedCertSHA256, and responseHeaderTimeout (defaults to 30s).
// Returns: a configured *http.Client with Timeout == 0.
func NewPinnedStreamingHTTPClient(localID Identity, expectedCertSHA256 string, responseHeaderTimeout time.Duration) *http.Client {
	if responseHeaderTimeout <= 0 {
		responseHeaderTimeout = 30 * time.Second
	}
	cli := NewPinnedHTTPClient(localID, expectedCertSHA256, 10*time.Second)
	cli.Timeout = 0
	if tr, ok := cli.Transport.(*http.Transport); ok && tr != nil {
		tr.DialContext = peerDialContext(&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second})
		tr.TLSHandshakeTimeout = 10 * time.Second
		tr.ResponseHeaderTimeout = responseHeaderTimeout
		tr.IdleConnTimeout = 90 * time.Second
	}
	return cli
}

// PingPeer sends an authenticated mTLS GET /peer/v1/ping and returns RTT in ms.
func PingPeer(ctx context.Context, localID Identity, peerRec storage.PairedPeer) (int, error) {
	info, err := PingPeerInfo(ctx, localID, peerRec)
	if err != nil {
		return 0, err
	}
	return info.RTTMs, nil
}

// PingPeerInfo sends an authenticated mTLS GET /peer/v1/ping across all of
// peerRec's candidate addresses in parallel, enforcing strict tier precedence
// (Tier 1 local manual > Tier 2 peer-shared manual > Tier 3 auto, lowest RTT
// within the winning tier) and collecting per-endpoint reachability plus any
// certificate-pin mismatch conflicts.
func PingPeerInfo(ctx context.Context, localID Identity, peerRec storage.PairedPeer) (PingInfo, error) {
	return PingPeerInfoWithName(ctx, localID, "", peerRec)
}

// PingPeerInfoWithName behaves like PingPeerInfo and includes localName via
// HeaderDisplayName so the remote peer updates its cached display name on the
// same round-trip (including for thin mobile clients without a listener).
func PingPeerInfoWithName(ctx context.Context, localID Identity, localName string, peerRec storage.PairedPeer) (PingInfo, error) {
	cands := peerRec.RankedEffectiveAddresses()
	if len(cands) == 0 {
		return PingInfo{}, errors.New("peer: empty address")
	}
	nowUnix := time.Now().UTC().Unix()
	if len(cands) == 1 {
		info, err := pingPeerInfoAt(ctx, localID, localName, cands[0], peerRec.CertSHA256)
		if err != nil {
			out := PingInfo{}
			if errors.Is(err, ErrCertPinMismatch) {
				out.CertMismatchAddrs = []string{cands[0]}
			} else if !errors.Is(err, ErrPeerRevoked) {
				out.ProbeResults = []storage.PeerEndpoint{{
					Addr:           cands[0],
					Reachable:      false,
					LastVerifiedAt: nowUnix,
				}}
			}
			return out, err
		}
		info.ProbeResults = []storage.PeerEndpoint{{
			Addr:           cands[0],
			Reachable:      true,
			RTTMs:          info.RTTMs,
			LastVerifiedAt: nowUnix,
		}}
		return info, nil
	}

	probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	type result struct {
		addr string
		tier int
		info PingInfo
		err  error
	}
	ch := make(chan result, len(cands))
	pendingByTier := [4]int{}
	for _, addr := range cands {
		a := addr
		tier := peerRec.EndpointTier(a)
		if tier < 1 || tier > 3 {
			tier = 3
		}
		pendingByTier[tier]++
		go func() {
			info, err := pingPeerInfoAt(probeCtx, localID, localName, a, peerRec.CertSHA256)
			ch <- result{addr: a, tier: tier, info: info, err: err}
		}()
	}

	var (
		hasBest      bool
		bestTier     = 4
		bestInfo     PingInfo
		lastErr      error
		probeResults = make([]storage.PeerEndpoint, 0, len(cands))
		mismatches   []string
		graceTimer   *time.Timer
		graceCh      <-chan time.Time
		graceMode    int // 0 = none, 1 = waiting on higher tier (1500ms), 2 = same-tier tiebreak (150ms)
	)
	stopGrace := func() {
		if graceTimer != nil {
			graceTimer.Stop()
			graceTimer = nil
			graceCh = nil
			graceMode = 0
		}
	}
	defer stopGrace()

	hasPendingHigherTier := func(tier int) bool {
		for t := 1; t < tier; t++ {
			if pendingByTier[t] > 0 {
				return true
			}
		}
		return false
	}

	remaining := len(cands)
	for remaining > 0 {
		select {
		case res := <-ch:
			remaining--
			pendingByTier[res.tier]--
			if res.err == nil {
				probeResults = append(probeResults, storage.PeerEndpoint{
					Addr:           res.addr,
					Reachable:      true,
					RTTMs:          res.info.RTTMs,
					LastVerifiedAt: nowUnix,
				})
				if !hasBest || res.tier < bestTier || (res.tier == bestTier && res.info.RTTMs < bestInfo.RTTMs) {
					hasBest = true
					bestTier = res.tier
					bestInfo = res.info
				}
			} else {
				if errors.Is(res.err, ErrPeerRevoked) {
					cancel()
					return PingInfo{}, res.err
				}
				if errors.Is(res.err, ErrCertPinMismatch) {
					mismatches = append(mismatches, res.addr)
				} else {
					probeResults = append(probeResults, storage.PeerEndpoint{
						Addr:           res.addr,
						Reachable:      false,
						RTTMs:          0,
						LastVerifiedAt: nowUnix,
					})
				}
				lastErr = res.err
			}

			if hasBest && remaining > 0 {
				if hasPendingHigherTier(bestTier) {
					if graceMode != 1 {
						stopGrace()
						graceTimer = time.NewTimer(1500 * time.Millisecond)
						graceCh = graceTimer.C
						graceMode = 1
					}
				} else if pendingByTier[bestTier] > 0 {
					if graceMode != 2 {
						stopGrace()
						graceTimer = time.NewTimer(150 * time.Millisecond)
						graceCh = graceTimer.C
						graceMode = 2
					}
				} else {
					// Winning tier is complete and no higher-tier probes remain.
					if graceMode != 2 {
						stopGrace()
						graceTimer = time.NewTimer(80 * time.Millisecond)
						graceCh = graceTimer.C
						graceMode = 2
					}
				}
			}
		case <-graceCh:
			cancel()
			remaining = 0
		}
	}
	if hasBest {
		bestInfo.ProbeResults = probeResults
		bestInfo.CertMismatchAddrs = mismatches
		return bestInfo, nil
	}
	return PingInfo{
		ProbeResults:      probeResults,
		CertMismatchAddrs: mismatches,
	}, lastErr
}

func pingPeerInfoAt(ctx context.Context, localID Identity, localName, addr, certSHA256 string) (PingInfo, error) {
	if strings.TrimSpace(addr) == "" {
		return PingInfo{}, errors.New("peer: empty address")
	}
	cli := NewPinnedHTTPClient(localID, certSHA256, 5*time.Second)
	defer cli.CloseIdleConnections()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+addr+"/peer/v1/ping", nil)
	if err != nil {
		return PingInfo{}, err
	}
	setDisplayNameHeader(req.Header, localName)
	setMyGoNodeIDHeader(req.Header, localID.MyGoNodeID)
	start := time.Now()
	resp, err := cli.Do(req)
	if err != nil {
		return PingInfo{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusForbidden {
		return PingInfo{}, ErrPeerRevoked
	}
	if resp.StatusCode != http.StatusOK {
		return PingInfo{}, fmt.Errorf("peer: ping HTTP %d", resp.StatusCode)
	}
	var info PingInfo
	if err := json.NewDecoder(io.LimitReader(resp.Body, 32<<10)).Decode(&info); err != nil {
		return PingInfo{}, err
	}
	if info.ProtocolVersion <= 0 {
		info.ProtocolVersion = 1
	}
	info.MyGoNodeID = identity.NormalizeMyGoNodeID(info.MyGoNodeID)
	if info.MyGoNodeID == "" {
		info.MyGoNodeID = DecodeMyGoNodeIDHeader(resp.Header.Get(HeaderMyGoNodeID()))
	}
	info.DeviceKind = NormalizeDeviceKind(info.DeviceKind, info.Platform)
	info.MatchedAddr = addr
	info.RTTMs = int(time.Since(start).Milliseconds())
	if rawHdr := resp.Header.Get(HeaderDisplayName()); rawHdr != "" {
		info.NameHeaderSeen = true
		if info.DisplayName == "" {
			if dn, ok := DecodeDisplayNameHeader(rawHdr); ok {
				info.DisplayName = dn
			}
		}
	}
	return info, nil
}

// AnnounceDisplayName pushes localName to peerRec over pinned mTLS 1.3 via
// POST /peer/v1/device/name (racing peerRec.EffectiveAddresses() in parallel)
// and returns the peer's current display name and winning address.
// Inputs: ctx, localID, peerRec, and validated localName.
// Returns: remoteName, matchedAddr, and nil, ErrEndpointUnsupported (HTTP 404
// on older peers), ErrPeerRevoked (HTTP 403), or a transport error.
func AnnounceDisplayName(ctx context.Context, localID Identity, peerRec storage.PairedPeer, localName string) (string, string, error) {
	clean, ok := ValidateDisplayName(localName)
	if !ok {
		return "", "", errors.New("peer: invalid display name")
	}
	cands := peerRec.EffectiveAddresses()
	if len(cands) == 0 {
		return "", "", errors.New("peer: empty address")
	}
	if len(cands) == 1 {
		rn, err := announceDisplayNameAt(ctx, localID, clean, cands[0], peerRec.CertSHA256)
		return rn, cands[0], err
	}
	probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	type result struct {
		name string
		addr string
		err  error
	}
	ch := make(chan result, len(cands))
	for _, addr := range cands {
		a := addr
		go func() {
			rn, err := announceDisplayNameAt(probeCtx, localID, clean, a, peerRec.CertSHA256)
			ch <- result{name: rn, addr: a, err: err}
		}()
	}
	var lastErr error
	for range cands {
		res := <-ch
		if res.err == nil || errors.Is(res.err, ErrEndpointUnsupported) || errors.Is(res.err, ErrPeerRevoked) {
			cancel()
			return res.name, res.addr, res.err
		}
		lastErr = res.err
	}
	return "", "", lastErr
}

func announceDisplayNameAt(ctx context.Context, localID Identity, cleanName, addr, certSHA256 string) (string, error) {
	payload, err := json.Marshal(map[string]string{"displayName": cleanName})
	if err != nil {
		return "", err
	}
	cli := NewPinnedHTTPClient(localID, certSHA256, 5*time.Second)
	defer cli.CloseIdleConnections()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+addr+"/peer/v1/device/name", bytes.NewReader(payload))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	setDisplayNameHeader(req.Header, cleanName)
	setMyGoNodeIDHeader(req.Header, localID.MyGoNodeID)
	resp, err := cli.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	hdrName, _ := DecodeDisplayNameHeader(resp.Header.Get(HeaderDisplayName()))
	if resp.StatusCode == http.StatusForbidden {
		return "", ErrPeerRevoked
	}
	if resp.StatusCode == http.StatusNotFound {
		return hdrName, ErrEndpointUnsupported
	}
	if resp.StatusCode != http.StatusOK {
		return hdrName, fmt.Errorf("peer: announce display name HTTP %d", resp.StatusCode)
	}
	var out struct {
		DisplayName string `json:"displayName"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<10)).Decode(&out); err == nil {
		if dn, ok := ValidateDisplayName(out.DisplayName); ok {
			return dn, nil
		}
	}
	return hdrName, nil
}

// AnnounceEndpoints pushes this node's latest AdvertisedEndpoints to peerRec
// over pinned mTLS 1.3 via POST /peer/v1/device/endpoints (racing candidate
// addresses in parallel) and returns the peer's current AdvertisedEndpoints
// along with the winning address.
func AnnounceEndpoints(ctx context.Context, localID Identity, peerRec storage.PairedPeer, endpoints []AdvertisedEndpoint) ([]AdvertisedEndpoint, string, error) {
	if len(endpoints) == 0 {
		return nil, "", nil
	}
	cands := peerRec.EffectiveAddresses()
	if len(cands) == 0 {
		return nil, "", errors.New("peer: empty address")
	}
	if len(cands) == 1 {
		eps, err := announceEndpointsAt(ctx, localID, endpoints, cands[0], peerRec.CertSHA256)
		return eps, cands[0], err
	}
	probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	type result struct {
		eps  []AdvertisedEndpoint
		addr string
		err  error
	}
	ch := make(chan result, len(cands))
	for _, addr := range cands {
		a := addr
		go func() {
			eps, err := announceEndpointsAt(probeCtx, localID, endpoints, a, peerRec.CertSHA256)
			ch <- result{eps: eps, addr: a, err: err}
		}()
	}
	var lastErr error
	for range cands {
		res := <-ch
		if res.err == nil || errors.Is(res.err, ErrEndpointUnsupported) || errors.Is(res.err, ErrPeerRevoked) {
			cancel()
			return res.eps, res.addr, res.err
		}
		lastErr = res.err
	}
	return nil, "", lastErr
}

func announceEndpointsAt(ctx context.Context, localID Identity, endpoints []AdvertisedEndpoint, addr, certSHA256 string) ([]AdvertisedEndpoint, error) {
	payload, err := json.Marshal(map[string]any{
		"mygoNodeId": identity.NormalizeMyGoNodeID(localID.MyGoNodeID),
		"endpoints":  endpoints,
	})
	if err != nil {
		return nil, err
	}
	cli := NewPinnedHTTPClient(localID, certSHA256, 5*time.Second)
	defer cli.CloseIdleConnections()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+addr+"/peer/v1/device/endpoints", bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	setMyGoNodeIDHeader(req.Header, localID.MyGoNodeID)
	resp, err := cli.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusForbidden {
		return nil, ErrPeerRevoked
	}
	if resp.StatusCode == http.StatusNotFound {
		return nil, ErrEndpointUnsupported
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("peer: announce endpoints HTTP %d", resp.StatusCode)
	}
	var out struct {
		AdvertisedEndpoints []AdvertisedEndpoint `json:"advertisedEndpoints"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 32<<10)).Decode(&out); err == nil {
		return out.AdvertisedEndpoints, nil
	}
	return nil, nil
}

// NotifyUnpair sends a best-effort authenticated POST /peer/v1/unpair notice
// to peerRec over pinned mTLS 1.3 before this node deletes peerRec's trust
// record, allowing online peers to unpair symmetrically without stale bindings.
func NotifyUnpair(ctx context.Context, localID Identity, peerRec storage.PairedPeer) error {
	cands := peerRec.EffectiveAddresses()
	if len(cands) == 0 {
		return nil
	}
	probeCtx, cancel := context.WithTimeout(ctx, 2500*time.Millisecond)
	defer cancel()
	if len(cands) == 1 {
		return notifyUnpairAt(probeCtx, localID, cands[0], peerRec.CertSHA256)
	}
	ch := make(chan error, len(cands))
	for _, addr := range cands {
		a := addr
		go func() {
			ch <- notifyUnpairAt(probeCtx, localID, a, peerRec.CertSHA256)
		}()
	}
	var lastErr error
	for range cands {
		err := <-ch
		if err == nil || errors.Is(err, ErrPeerRevoked) || errors.Is(err, ErrEndpointUnsupported) {
			cancel()
			return err
		}
		lastErr = err
	}
	return lastErr
}

func notifyUnpairAt(ctx context.Context, localID Identity, addr, certSHA256 string) error {
	cli := NewPinnedHTTPClient(localID, certSHA256, 2500*time.Millisecond)
	defer cli.CloseIdleConnections()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+addr+"/peer/v1/unpair", bytes.NewReader([]byte(`{}`)))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := cli.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusForbidden {
		return ErrPeerRevoked
	}
	if resp.StatusCode == http.StatusNotFound {
		return ErrEndpointUnsupported
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("peer: unpair HTTP %d", resp.StatusCode)
	}
	return nil
}
