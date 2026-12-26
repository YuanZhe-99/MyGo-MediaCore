package peer

import (
	"context"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"runtime"
	"strings"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

type pairRequest struct {
	TargetNodeID        identity.NodeID      `json:"targetNodeId,omitempty"`
	TargetMyGoNodeID    string               `json:"targetMygoNodeId,omitempty"`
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
	tr := &http.Transport{
		DialContext:       dialCtx,
		DisableKeepAlives: true,
		TLSClientConfig: &tls.Config{
			MinVersion:         tls.VersionTLS13,
			InsecureSkipVerify: true, // unpaired discovery; bound to response certSha256 below
		},
	}
	defer tr.CloseIdleConnections()
	cli := &http.Client{Transport: tr, Timeout: 1500 * time.Millisecond, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return discoverIdentity(ctx, cli, norm)
}

// discoverIdentity checks the public identity against the actual response connection.
func discoverIdentity(ctx context.Context, cli *http.Client, norm string) (DiscoverInfo, error) {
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
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4097))
	if err != nil || len(body) > 4096 {
		return DiscoverInfo{}, errors.New("peer: invalid discovery body")
	}
	if err := json.Unmarshal(body, &info); err != nil {
		return DiscoverInfo{}, err
	}
	info.MyGoNodeID = identity.NormalizeMyGoNodeID(info.MyGoNodeID)
	info.CertSHA256 = strings.ToLower(strings.TrimSpace(info.CertSHA256))
	info.DisplayName = strings.TrimSpace(info.DisplayName)
	if !identity.ValidID(string(info.NodeID)) {
		return DiscoverInfo{}, errors.New("peer: invalid discover nodeId")
	}
	if resp.TLS == nil || len(resp.TLS.PeerCertificates) == 0 || info.CertSHA256 != CertFingerprintHex(resp.TLS.PeerCertificates[0].Raw) {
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
	self := s.Identity()
	if req.TargetNodeID != "" && req.TargetNodeID != self.NodeID || req.TargetMyGoNodeID != "" && req.TargetMyGoNodeID != self.MyGoNodeID {
		http.Error(w, "pairing target changed", http.StatusConflict)
		return
	}
	if r.TLS.PeerCertificates[0].Subject.CommonName != string(req.NodeID) {
		http.Error(w, "invalid client identity", http.StatusForbidden)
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
		MyGoNodeID:          self.MyGoNodeID,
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
