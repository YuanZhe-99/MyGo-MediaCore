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
	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"io"
	"net"
	"net/http"
	"net/url"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/YuanZhe-99/MyGo-MediaCore/config"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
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

// Server hosts the mutual-TLS 1.3 /peer/v1 HTTPS listener for one Media Core
// node. It is started only when RemoteAccessEnabled is true.
type Server struct {
	mu                  sync.Mutex
	id                  Identity
	displayName         string
	store               *storage.Store
	pairing             *pairingManager
	mux                 *http.ServeMux
	srv                 *http.Server
	ln                  net.Listener
	onPaired            func(storage.PairedPeer)
	onPeerUpdated       func()
	canTranscode        func() bool
	preferredAV1Encoder func() string
	deviceKind          string
	advertiseAddrs      []string
}

// ErrPeerRevoked is returned when a remote peer rejects this node's pinned
// certificate with HTTP 403 Forbidden.
var ErrPeerRevoked = errors.New("peer: access revoked (403)")

// ErrEndpointUnsupported is returned when an older peer responds with HTTP 404
// to a newer optional /peer/v1 endpoint (such as POST /peer/v1/device/name).
var ErrEndpointUnsupported = errors.New("peer: endpoint unsupported (404)")

// SetOnPeerUpdated registers a callback invoked when an authenticated peer
// updates persisted peer metadata such as its display name.
func (s *Server) SetOnPeerUpdated(fn func()) {
	s.mu.Lock()
	s.onPeerUpdated = fn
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

// NewServer constructs a peer Server backed by id and store.
func NewServer(id Identity, displayName string, store *storage.Store, onPaired func(storage.PairedPeer)) *Server {
	s := &Server{
		id:          id,
		displayName: displayName,
		store:       store,
		pairing:     &pairingManager{},
		mux:         http.NewServeMux(),
		onPaired:    onPaired,
	}
	s.mux.HandleFunc("POST /peer/v1/pair", s.handlePair)
	s.mux.HandleFunc("GET /peer/v1/ping", s.requirePeer(s.handlePing))
	s.mux.HandleFunc("POST /peer/v1/device/name", s.requirePeer(s.handleSetDisplayName))
	return s
}

// HandleAuthenticated registers an additional mTLS-authenticated peer route
// (used by Workflow 06 catalog sync and on-demand metadata handlers).
func (s *Server) HandleAuthenticated(pattern string, h http.HandlerFunc) {
	s.mux.HandleFunc(pattern, s.requirePeer(h))
}

// Start binds addr with TLS 1.3 (requesting client certificates so /pair and
// authenticated mTLS routes share one port securely).
func (s *Server) Start(addr string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ln != nil {
		return nil
	}
	if strings.TrimSpace(addr) == "" {
		addr = config.DefaultPeerListenAddr
	}
	rawLn, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	tlsCfg := &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{s.id.Certificate},
		ClientAuth:   tls.RequestClientCert,
	}
	tlsLn := tls.NewListener(rawLn, tlsCfg)
	srv := &http.Server{
		Handler:           s.mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	s.ln = tlsLn
	s.srv = srv
	go func() {
		_ = srv.Serve(tlsLn)
	}()
	return nil
}

// Stop shuts down the peer TLS listener immediately.
func (s *Server) Stop(ctx context.Context) error {
	s.mu.Lock()
	srv := s.srv
	ln := s.ln
	s.srv = nil
	s.ln = nil
	s.mu.Unlock()
	if srv != nil {
		return srv.Shutdown(ctx)
	}
	if ln != nil {
		return ln.Close()
	}
	return nil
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
// Tailscale, EasyTier, or DDNS endpoints) to include first in pairing invites
// and handshake responses.
func (s *Server) SetAdvertiseAddrs(addrs []string) {
	norm := storage.MergePeerAddresses(addrs)
	s.mu.Lock()
	s.advertiseAddrs = norm
	s.mu.Unlock()
}

// AdvertisedAddrs returns all client-connectable host:port addresses for this
// server (user-configured SetAdvertiseAddrs first, followed by auto-detected
// LAN/EasyTier/Tailscale/public IPv4 addresses when bound to 0.0.0.0 or ::, or
// the explicit bind address such as 127.0.0.1 when bound specifically).
func (s *Server) AdvertisedAddrs() []string {
	s.mu.Lock()
	custom := append([]string(nil), s.advertiseAddrs...)
	ln := s.ln
	s.mu.Unlock()
	if ln == nil {
		return nil
	}
	addr := ln.Addr().String()
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return storage.MergePeerAddresses(custom, []string{addr})
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		detected := detectedAdvertiseIPv4s(port)
		out := storage.MergePeerAddresses(custom, detected)
		if len(out) == 0 {
			return []string{net.JoinHostPort("127.0.0.1", port)}
		}
		return out
	}
	return storage.MergePeerAddresses(custom, []string{addr})
}

// AdvertisedAddr returns the primary client-connectable host:port for this server.
func (s *Server) AdvertisedAddr() string {
	addrs := s.AdvertisedAddrs()
	if len(addrs) == 0 {
		return ""
	}
	return addrs[0]
}

func isCGNATIPv4(ip net.IP) bool {
	v4 := ip.To4()
	return v4 != nil && v4[0] == 100 && v4[1] >= 64 && v4[1] <= 127
}

func detectedAdvertiseIPv4s(port string) []string {
	ifaces, err := net.Interfaces()
	if err != nil {
		return nil
	}
	var lan, cgnat, pub []string
	seen := map[string]bool{}
	for _, iface := range ifaces {
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
			continue
		}
		addrs, err := iface.Addrs()
		if err != nil {
			continue
		}
		for _, a := range addrs {
			ipNet, ok := a.(*net.IPNet)
			if !ok {
				continue
			}
			ip := ipNet.IP.To4()
			if ip == nil || ip.IsLoopback() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsUnspecified() {
				continue
			}
			s := ip.String()
			if seen[s] {
				continue
			}
			seen[s] = true
			ep := net.JoinHostPort(s, port)
			switch {
			case ip.IsPrivate():
				lan = append(lan, ep)
			case isCGNATIPv4(ip):
				cgnat = append(cgnat, ep)
			default:
				pub = append(pub, ep)
			}
		}
	}
	sort.Strings(lan)
	sort.Strings(cgnat)
	sort.Strings(pub)
	return storage.MergePeerAddresses(lan, cgnat, pub)
}

// IssuePairingInvite generates a single-use 6-digit code and QR URI embedding
// all advertised addresses for this node.
func (s *Server) IssuePairingInvite(ttl time.Duration) (PairingInvite, error) {
	addrs := s.AdvertisedAddrs()
	if len(addrs) == 0 {
		return PairingInvite{}, errors.New("peer: remote access must be enabled before creating a pairing code")
	}
	return s.pairing.issue(s.id.NodeID, addrs, s.id.CertSHA256, ttl)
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
			http.Error(w, "untrusted or revoked peer", http.StatusForbidden)
			return
		}
		_ = s.store.TouchPeerSeen(r.Context(), peerRec.NodeID, "")
		_ = s.store.SetPeerOnline(r.Context(), peerRec.NodeID, true)
		if hdr := r.Header.Get(HeaderDisplayName()); hdr != "" {
			if clean, ok := DecodeDisplayNameHeader(hdr); ok {
				s.applyCallerDisplayName(r.Context(), &peerRec, clean)
			}
		}
		setDisplayNameHeader(w.Header(), s.DisplayName())
		ctx := context.WithValue(r.Context(), peerCtxKey{}, peerRec)
		next(w, r.WithContext(ctx))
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
	NodeID      identity.NodeID `json:"nodeId"`
	DisplayName string          `json:"displayName"`
	Platform    string          `json:"platform"`
	DeviceKind  string          `json:"deviceKind,omitempty"`
	PeerAddr    string          `json:"peerAddr"`
	PeerAddrs   []string        `json:"peerAddrs,omitempty"`
	Code        string          `json:"code"`
	Proof       string          `json:"proof"`
}

type pairResponse struct {
	ProtocolVersion     int             `json:"protocolVersion"`
	NodeID              identity.NodeID `json:"nodeId"`
	DisplayName         string          `json:"displayName"`
	Platform            string          `json:"platform"`
	DeviceKind          string          `json:"deviceKind,omitempty"`
	PreferredAV1Encoder string          `json:"preferredAv1Encoder,omitempty"`
	PeerAddrs           []string        `json:"peerAddrs,omitempty"`
	CertSHA256          string          `json:"certSha256"`
	Proof               string          `json:"proof"`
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

	callerAddrs := storage.MergePeerAddresses([]string{req.PeerAddr}, req.PeerAddrs)
	callerPrimary := ""
	if len(callerAddrs) > 0 {
		callerPrimary = callerAddrs[0]
	}
	peerRec := storage.PairedPeer{
		NodeID:      req.NodeID,
		DisplayName: strings.TrimSpace(req.DisplayName),
		Address:     callerPrimary,
		Addresses:   callerAddrs,
		CertSHA256:  CertFingerprintHex(clientDER),
		Platform:    req.Platform,
		DeviceKind:  NormalizeDeviceKind(req.DeviceKind, req.Platform),
		Online:      true,
	}
	if peerRec.DisplayName == "" {
		peerRec.DisplayName = "Peer PC"
	}
	if err := s.store.UpsertPairedPeer(r.Context(), peerRec); err != nil {
		http.Error(w, "failed to record peer", http.StatusInternalServerError)
		return
	}
	if s.onPaired != nil {
		s.onPaired(peerRec)
	}

	serverProof := hex.EncodeToString(computePairingProof(strings.ReplaceAll(strings.TrimSpace(req.Code), " ", ""), clientDER, s.id.CertDER, "server"))
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(pairResponse{
		ProtocolVersion:     PeerProtocolVersion,
		NodeID:              s.id.NodeID,
		DisplayName:         s.DisplayName(),
		Platform:            runtime.GOOS + "/" + runtime.GOARCH,
		DeviceKind:          s.DeviceKind(),
		PreferredAV1Encoder: s.PreferredAV1Encoder(),
		PeerAddrs:           s.AdvertisedAddrs(),
		CertSHA256:          s.id.CertSHA256,
		Proof:               serverProof,
	})
}

// PingInfo carries the authenticated capability payload returned by
// GET /peer/v1/ping along with the measured round-trip time in milliseconds.
type PingInfo struct {
	OK                  bool            `json:"ok"`
	ProtocolVersion     int             `json:"protocolVersion"`
	NodeID              identity.NodeID `json:"nodeId"`
	DisplayName         string          `json:"displayName"`
	Platform            string          `json:"platform"`
	DeviceKind          string          `json:"deviceKind,omitempty"`
	PreferredAV1Encoder string          `json:"preferredAv1Encoder,omitempty"`
	CanTranscode        bool            `json:"canTranscode"`
	ServerAddr          string          `json:"serverAddr,omitempty"`
	MatchedAddr         string          `json:"-"`
	RTTMs               int             `json:"-"`
	NameHeaderSeen      bool            `json:"-"`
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

func (s *Server) handlePing(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(PingInfo{
		OK:                  true,
		ProtocolVersion:     PeerProtocolVersion,
		NodeID:              s.id.NodeID,
		DisplayName:         s.DisplayName(),
		Platform:            runtime.GOOS + "/" + runtime.GOARCH,
		DeviceKind:          s.DeviceKind(),
		PreferredAV1Encoder: s.PreferredAV1Encoder(),
		CanTranscode:        s.CanTranscode(),
		ServerAddr:          s.AdvertisedAddr(),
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
// server-advertised addresses.
func PairWithPeerAddrs(ctx context.Context, localID Identity, localName string, localPeerAddrs, addrs []string, code, expectedCertSHA256 string) (storage.PairedPeer, error) {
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

	localNorm := storage.MergePeerAddresses(localPeerAddrs)
	localPrimary := ""
	if len(localNorm) > 0 {
		localPrimary = localNorm[0]
	}
	payload, _ := json.Marshal(pairRequest{
		NodeID:      localID.NodeID,
		DisplayName: localName,
		Platform:    runtime.GOOS + "/" + runtime.GOARCH,
		DeviceKind:  DefaultDeviceKind(),
		PeerAddr:    localPrimary,
		PeerAddrs:   localNorm,
		Code:        code,
		Proof:       clientProof,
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

	return storage.PairedPeer{
		NodeID:      pr.NodeID,
		DisplayName: pr.DisplayName,
		Address:     addr,
		Addresses:   storage.MergePeerAddresses([]string{addr}, cands, pr.PeerAddrs),
		CertSHA256:  CertFingerprintHex(serverDER),
		Platform:    pr.Platform,
		DeviceKind:  NormalizeDeviceKind(pr.DeviceKind, pr.Platform),
		Online:      true,
	}, nil
}

func probeFirstPairingTLS(ctx context.Context, localID Identity, cands []string, expectedCertSHA256 string) (string, []byte, error) {
	wantFP := strings.ToLower(strings.TrimSpace(expectedCertSHA256))
	probeOne := func(pctx context.Context, target string) ([]byte, error) {
		var der []byte
		dialer := &tls.Dialer{
			NetDialer: &net.Dialer{Timeout: 6 * time.Second},
			Config: &tls.Config{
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
			},
		}
		conn, err := dialer.DialContext(pctx, "tcp", target)
		if err != nil {
			return nil, fmt.Errorf("peer: connect %s: %w", target, err)
		}
		_ = conn.Close()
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
// authentication with strict SHA-256 certificate pinning to expectedCertSHA256.
func NewPinnedHTTPClient(localID Identity, expectedCertSHA256 string, timeout time.Duration) *http.Client {
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	want := strings.ToLower(strings.TrimSpace(expectedCertSHA256))
	return &http.Client{
		Timeout: timeout,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{
				MinVersion:         tls.VersionTLS13,
				Certificates:       []tls.Certificate{localID.Certificate},
				InsecureSkipVerify: true, // strictly pinned in VerifyPeerCertificate below
				VerifyPeerCertificate: func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
					if len(rawCerts) == 0 {
						return errors.New("peer: missing remote certificate")
					}
					if CertFingerprintHex(rawCerts[0]) != want {
						return errors.New("peer: certificate pin mismatch")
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
		tr.DialContext = (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext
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

// PingPeerInfo sends an authenticated mTLS GET /peer/v1/ping across peerRec's
// effective addresses in parallel (first reachable address wins) and returns
// the peer's protocol version, device kind, optional preferred AV1 encoder,
// winning MatchedAddr, and RTT.
func PingPeerInfo(ctx context.Context, localID Identity, peerRec storage.PairedPeer) (PingInfo, error) {
	return PingPeerInfoWithName(ctx, localID, "", peerRec)
}

// PingPeerInfoWithName behaves like PingPeerInfo and includes localName via
// HeaderDisplayName so the remote peer updates its cached display name on the
// same round-trip (including for thin mobile clients without a listener).
func PingPeerInfoWithName(ctx context.Context, localID Identity, localName string, peerRec storage.PairedPeer) (PingInfo, error) {
	cands := peerRec.EffectiveAddresses()
	if len(cands) == 0 {
		return PingInfo{}, errors.New("peer: empty address")
	}
	if len(cands) == 1 {
		return pingPeerInfoAt(ctx, localID, localName, cands[0], peerRec.CertSHA256)
	}
	probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	type result struct {
		info PingInfo
		err  error
	}
	ch := make(chan result, len(cands))
	for _, addr := range cands {
		a := addr
		go func() {
			info, err := pingPeerInfoAt(probeCtx, localID, localName, a, peerRec.CertSHA256)
			ch <- result{info: info, err: err}
		}()
	}
	var lastErr error
	for range cands {
		res := <-ch
		if res.err == nil {
			cancel()
			return res.info, nil
		}
		if errors.Is(res.err, ErrPeerRevoked) {
			cancel()
			return PingInfo{}, res.err
		}
		lastErr = res.err
	}
	return PingInfo{}, lastErr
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
