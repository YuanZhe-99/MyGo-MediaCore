package peer

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/config"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/YuanZhe-99/MyGo-Network/bridge"
	"github.com/YuanZhe-99/MyGo-Network/endpoints"
)

// Server hosts the mutual-TLS 1.3 /peer/v1 HTTPS listener for one Media Core
// node. It is started only when RemoteAccessEnabled is true.
type Server struct {
	mu                  sync.Mutex
	id                  Identity
	mygoNodeID          string
	displayName         string
	store               *storage.Store
	pairing             *pairingManager
	pendingPairs        map[string]int // outbound TLS pins awaiting the local pairing commit
	inviteGeneration    uint64
	mux                 *http.ServeMux
	srv                 *http.Server
	ln                  net.Listener
	muxLn               *muxListener
	serveDone           chan struct{}
	activeRequests      int
	requestsDone        chan struct{}
	stopRequests        context.CancelFunc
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

// ErrPeerRevoked identifies a structured rejection of this node's certificate.
// Confirm the pairing independently before removing any local data.
var ErrPeerRevoked = errors.New("peer: access revoked (403)")

// ErrPeerForbidden denotes an operation denial without a trust decision.
var ErrPeerForbidden = errors.New("peer: operation forbidden (403)")

// confirmedMissingPin distinguishes a definitive lookup miss from legacy
// responses that also reported database failures as revocations.
var confirmedMissingPin = fmt.Errorf("%w: certificate not registered", ErrPeerRevoked)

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
	return errors.Is(classifyDenial(body), ErrPeerRevoked)
}

// classifyDenial accepts only a complete protocol error envelope.
func classifyDenial(body []byte) error {
	var envelope struct {
		Error     string `json:"error"`
		Confirmed bool   `json:"confirmed"`
	}
	if json.Unmarshal(body, &envelope) != nil || envelope.Error != "peer_revoked" {
		return ErrPeerForbidden
	}
	if envelope.Confirmed {
		return confirmedMissingPin
	}
	return ErrPeerRevoked
}

// forbiddenResponse bounds untrusted input and rejects partial reads.
func forbiddenResponse(resp *http.Response) error {
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4097))
	if err != nil || len(body) > 4096 {
		return ErrPeerForbidden
	}
	return classifyDenial(body)
}

// ConfirmPeerRevocation independently checks the pinned peer across its
// current endpoints. A successful ping or ambiguous rejection vetoes removal.
func ConfirmPeerRevocation(ctx context.Context, local Identity, rec storage.PairedPeer) error {
	_, err := PingPeerInfo(ctx, local, rec)
	if errors.Is(err, confirmedMissingPin) {
		return ctx.Err()
	}
	if err != nil && !errors.Is(err, ErrPeerRevoked) {
		return err
	}
	return errors.New("peer: revocation not confirmed")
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
	if s.mygoNodeID != norm {
		s.invalidateInviteLocked()
		s.mygoNodeID = norm
	}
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
	s.serveLocked(rawLn)
	return nil
}

// ReplaceListener takes ownership of a bound listener and publishes it before retiring the old generation.
// Callers must supply a live, non-nil listener and serialize configuration changes.
func (s *Server) ReplaceListener(raw net.Listener) {
	s.mu.Lock()
	old, ln, cancel, done := s.srv, s.ln, s.stopRequests, s.serveDone
	s.serveLocked(raw)
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if old != nil {
		_ = old.Close()
	}
	if ln != nil {
		_ = ln.Close()
	}
	if done != nil {
		<-done
	}
}

// serveRequest admits only the current listener and tracks handlers across listener replacement.
func (s *Server) serveRequest(owner *http.Server, w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	if s.srv != owner || r.Context().Err() != nil {
		s.mu.Unlock()
		http.Error(w, "listener stopped", http.StatusServiceUnavailable)
		return
	}
	if s.activeRequests == 0 {
		s.requestsDone = make(chan struct{})
	}
	s.activeRequests++
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.activeRequests--
		if s.activeRequests == 0 {
			close(s.requestsDone)
			s.requestsDone = nil
		}
		s.mu.Unlock()
	}()
	s.mux.ServeHTTP(w, r)
}

// serveLocked installs one mTLS generation using the already reserved socket.
func (s *Server) serveLocked(rawLn net.Listener) {
	s.invalidateInviteLocked()
	ml := newMuxListener(rawLn)
	tlsCfg := &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{s.id.Certificate},
		ClientAuth:   tls.RequestClientCert,
	}
	tlsLn := tls.NewListener(ml, tlsCfg)
	requests, cancelRequests := context.WithCancel(context.Background())
	srv := &http.Server{
		BaseContext:       func(net.Listener) context.Context { return requests },
		ReadHeaderTimeout: 10 * time.Second,
	}
	srv.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { s.serveRequest(srv, w, r) })
	serveDone := make(chan struct{})
	s.muxLn = ml
	s.ln = tlsLn
	s.srv = srv
	s.serveDone = serveDone
	s.stopRequests = cancelRequests
	go func() {
		defer close(serveDone)
		defer cancelRequests()
		if err := srv.Serve(tlsLn); !errors.Is(err, http.ErrServerClosed) {
			s.mu.Lock()
			if s.srv == srv {
				s.invalidateInviteLocked()
				s.srv, s.ln, s.muxLn, s.serveDone, s.stopRequests = nil, nil, nil, nil, nil
			}
			s.mu.Unlock()
			_ = srv.Close()
		}
	}()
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

// Stop cancels this listener's request contexts, drains queued connections,
// and forces active sockets closed if graceful shutdown exceeds ctx. A later
// Stop can still wait for handlers unwinding after the sockets have closed.
func (s *Server) Stop(ctx context.Context) error {
	s.mu.Lock()
	s.invalidateInviteLocked()
	srv := s.srv
	ln := s.ln
	serveDone := s.serveDone
	requestsDone := s.requestsDone
	cancelRequests := s.stopRequests
	s.stopRequests = nil
	s.srv = nil
	s.ln = nil
	s.muxLn = nil
	s.serveDone = nil
	s.mu.Unlock()
	var err error
	if cancelRequests != nil {
		cancelRequests()
	}
	if srv != nil {
		err = srv.Shutdown(ctx)
		if err != nil {
			_ = srv.Close()
		}
	}
	if ln != nil {
		_ = ln.Close()
	}
	if serveDone != nil {
		<-serveDone
	}
	if requestsDone != nil && err == nil {
		select {
		case <-requestsDone:
		case <-ctx.Done():
			return ctx.Err()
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
func (s *Server) Identity() Identity {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := s.id
	id.MyGoNodeID = s.mygoNodeID
	return id
}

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
