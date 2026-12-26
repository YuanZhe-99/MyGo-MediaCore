package peer

import (
	"bytes"
	"context"
	"crypto/hmac"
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
	"sync/atomic"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// PairWithPeer initiates a mutual TLS 1.3 pairing handshake against addr (or a
// comma/semicolon/newline-separated address list) using a single-use 6-digit
// code and optional expectedCertSHA256 fingerprint pin.
func PairWithPeer(ctx context.Context, localID Identity, localName, localPeerAddr, addr, code, expectedCertSHA256 string) (storage.PairedPeer, error) {
	return PairWithPeerAddrs(ctx, localID, localName, storage.ParsePeerAddresses(localPeerAddr), storage.ParsePeerAddresses(addr), code, expectedCertSHA256)
}

// PairWithPeerAddrs probes candidate remote addresses in parallel over TLS 1.3,
// rejects conflicting identities when no pin is supplied, completes the
// HMAC-bound pairing handshake once against a matching address, and
// returns a PairedPeer containing the winning Address plus the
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
	return PairWithIntent(ctx, localID, localName, localEndpoints, PairingIntent{Source: "manual", Addresses: addrs, CertSHA256: expectedCertSHA256}, code, nil)
}

// PairingTimeout bounds resolution, parallel probes and a single submission together.
const PairingTimeout = 18 * time.Second

// ErrPairIdentityMismatch requires a fresh selection before pairing can proceed.
var ErrPairIdentityMismatch = errors.New("peer: pairing identity changed")

// PairingIntent binds one selection to addresses on a single shared network.
// Discovery sources require a complete application ID and SHA-256 pin. Only
// manual entry and legacy invitations may omit these fields.
type PairingIntent struct {
	// Resolved is reserved for a local MyGo ID lookup across several networks.
	Resolved   []storage.PeerEndpoint `json:"-"`
	Source     string                 `json:"source"`
	Addresses  []string               `json:"addresses"`
	NodeID     identity.NodeID        `json:"nodeId,omitempty"`
	MyGoNodeID string                 `json:"mygoNodeId,omitempty"`
	CertSHA256 string                 `json:"certSha256,omitempty"`
	NetworkID  string                 `json:"networkId,omitempty"`
}

// PairingIntent copies one discovery observation for PreviewPairing. A legacy
// fingerprint prefix constrains preview only and cannot authorize submission.
func (p DiscoveredPeer) PairingIntent() PairingIntent {
	pin := p.CertSHA256
	if pin == "" {
		pin = p.certPrefix
	}
	return PairingIntent{
		Source:     p.Source,
		Addresses:  []string{p.PeerAddr},
		NodeID:     p.NodeID,
		MyGoNodeID: p.MyGoNodeID,
		CertSHA256: pin,
		NetworkID:  p.NetworkID,
	}
}

// normalize checks all supplied constraints without dropping malformed fields.
func (i *PairingIntent) normalize(preview bool) error {
	i.Addresses = storage.MergePeerAddresses(i.Addresses)
	if len(i.Resolved) > 0 {
		if preview || i.Source != "manual" || i.MyGoNodeID == "" || i.NetworkID != "" || len(i.Addresses) > 0 {
			return errors.New("peer: ambiguous target paths")
		}
		i.Resolved = storage.NormalizePeerEndpoints(i.Resolved)
	}
	if len(i.Addresses) == 0 && len(i.Resolved) == 0 {
		return errors.New("peer: pairing address required")
	}
	if i.NetworkID != "" && strings.TrimSpace(i.NetworkID) != i.NetworkID {
		return errors.New("peer: invalid pairing network")
	}
	switch i.Source {
	case DiscoverySourceLAN:
		if i.NetworkID != "" {
			return errors.New("peer: unexpected LAN network scope")
		}
	case DiscoverySourceAssistant, DiscoverySourceEasyTier:
		if i.NetworkID == "" {
			return errors.New("peer: pairing network required")
		}
	case "manual", "invite":
	default:
		return errors.New("peer: invalid pairing source")
	}
	selected := !preview && i.Source != "manual" && i.Source != "invite"
	if (selected || i.NodeID != "") && !identity.ValidID(string(i.NodeID)) {
		return ErrPairIdentityMismatch
	}
	if i.MyGoNodeID != "" {
		i.MyGoNodeID = identity.NormalizeMyGoNodeID(i.MyGoNodeID)
		if i.MyGoNodeID == "" {
			return ErrPairIdentityMismatch
		}
	}
	if selected || i.CertSHA256 != "" {
		i.CertSHA256 = strings.ToLower(strings.TrimSpace(i.CertSHA256))
		if b, err := hex.DecodeString(i.CertSHA256); err != nil || len(b) != 32 && (!preview || len(b) != 8) {
			return ErrCertPinMismatch
		}
	}
	return nil
}

// PreviewPairing checks one candidate without a code. A missing pin or a
// 16-hex hint is permitted only for preview. The caller confirms the full pin.
func PreviewPairing(ctx context.Context, local Identity, i PairingIntent, m *NetworkManager) (PairingIntent, error) {
	if err := i.normalize(true); err != nil {
		return PairingIntent{}, err
	}
	if len(i.Addresses) != 1 {
		return PairingIntent{}, errors.New("peer: select one address for preview")
	}
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	p, err := i.probe(ctx, local, m, i.paths()[0], true)
	if err != nil {
		return PairingIntent{}, err
	}
	defer p.close()
	i.NodeID = p.node
	i.MyGoNodeID = p.device
	i.CertSHA256 = CertFingerprintHex(p.der)
	return i, nil
}

// PairWithIntent races only read-only probes and submits the code once on the
// winning TLS connection. A failed POST has an unknown outcome and is never replayed.
func PairWithIntent(ctx context.Context, localID Identity, localName string, localEndpoints []AdvertisedEndpoint, intent PairingIntent, code string, manager *NetworkManager) (storage.PairedPeer, error) {
	return pairWithIntent(ctx, localID, localName, localEndpoints, intent, code, manager, nil)
}

// PairAndStore keeps reverse requests for the selected TLS peer retryable until
// the outgoing pair is committed. Only a successful store lookup grants access.
func (s *Server) PairAndStore(ctx context.Context, intent PairingIntent, code string, manager *NetworkManager) (storage.PairedPeer, error) {
	return pairWithIntent(ctx, s.Identity(), s.DisplayName(), s.AdvertisedEndpoints(), intent, code, manager, s)
}

// pairPending checks only the certificate selected by a live outbound pairing.
func (s *Server) pairPending(pin string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pendingPairs[pin] > 0
}

// beginPairCommit counts overlapping submissions independently of their completion order.
func (s *Server) beginPairCommit(pin string) func() {
	s.mu.Lock()
	if s.pendingPairs == nil {
		s.pendingPairs = make(map[string]int)
	}
	s.pendingPairs[pin]++
	s.mu.Unlock()
	return func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.pendingPairs[pin]--
		if s.pendingPairs[pin] == 0 {
			delete(s.pendingPairs, pin)
		}
	}
}

// pairWithIntent optionally commits on the initiating server before retiring its pending pin.
func pairWithIntent(ctx context.Context, localID Identity, localName string, localEndpoints []AdvertisedEndpoint, intent PairingIntent, code string, manager *NetworkManager, server *Server) (storage.PairedPeer, error) {
	ctx, cancel := context.WithTimeout(ctx, PairingTimeout)
	defer cancel()
	if err := intent.normalize(false); err != nil {
		return storage.PairedPeer{}, err
	}
	code = strings.ReplaceAll(strings.TrimSpace(code), " ", "")
	if len(code) != 6 || strings.Trim(code, "0123456789") != "" {
		return storage.PairedPeer{}, errors.New("peer: address and 6-digit pairing code are required")
	}

	win, err := probeFirstPairingTLS(ctx, localID, intent, manager)
	if err != nil {
		return storage.PairedPeer{}, fmt.Errorf("peer: pairing probe: %w", err)
	}
	defer win.close()
	addr, serverDER, cli := win.addr, win.der, win.client
	if server != nil {
		defer server.beginPairCommit(CertFingerprintHex(serverDER))()
	}

	clientProof := hex.EncodeToString(computePairingProof(code, localID.CertDER, serverDER, "client"))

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
		TargetNodeID:        win.node,
		TargetMyGoNodeID:    win.device,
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
	req.GetBody = nil
	resp, err := cli.Do(req)
	if err != nil {
		return storage.PairedPeer{}, fmt.Errorf("peer: pairing submission: %w", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, (64<<10)+1))
	if err != nil {
		return storage.PairedPeer{}, fmt.Errorf("peer: pairing response: %w", err)
	}
	if len(body) > 64<<10 {
		return storage.PairedPeer{}, errors.New("peer: oversized pairing response")
	}
	if resp.StatusCode != http.StatusOK {
		return storage.PairedPeer{}, fmt.Errorf("peer: pairing rejected (%d)", resp.StatusCode)
	}
	var pr pairResponse
	if err := json.Unmarshal(body, &pr); err != nil {
		return storage.PairedPeer{}, err
	}
	if pr.NodeID != win.node || win.device != "" && identity.NormalizeMyGoNodeID(pr.MyGoNodeID) != win.device || !strings.EqualFold(pr.CertSHA256, CertFingerprintHex(serverDER)) {
		return storage.PairedPeer{}, ErrPairIdentityMismatch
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
		rawList := storage.MergePeerAddresses(pr.PeerAddrs)
		adv := make([]AdvertisedEndpoint, 0, len(rawList))
		for _, a := range rawList {
			adv = append(adv, AdvertisedEndpoint{Addr: a, Kind: storage.InferEndpointKind(a)})
		}
		remoteEps = FilterRemoteEndpoints(adv, allowLoopback)
	}
	// Only a verified literal typed by this user is a local override. Invitations,
	// discovered cards and addresses resolved from a device ID retain their scope.
	var manual []string
	if intent.Source == "manual" && len(intent.Resolved) == 0 && win.networkID == "" && !storage.IsInvalidProxyOrReservedAddress(addr) {
		manual = []string{addr}
	}
	nowUnix := time.Now().UTC().Unix()
	winFound := false
	for i := range remoteEps {
		if strings.EqualFold(remoteEps[i].Addr, addr) && remoteEps[i].NetworkID == win.networkID {
			remoteEps[i].Reachable = true
			remoteEps[i].LastVerifiedAt = nowUnix
			winFound = true
			break
		}
	}
	if !winFound && len(manual) == 0 && !storage.IsInvalidProxyOrReservedAddress(addr) {
		remoteEps = append([]storage.PeerEndpoint{{
			NetworkID:      win.networkID,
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
		ManualAddresses: manual,
		RemoteEndpoints: remoteEps,
		CertSHA256:      CertFingerprintHex(serverDER),
		Platform:        pr.Platform,
		DeviceKind:      NormalizeDeviceKind(pr.DeviceKind, pr.Platform),
		Online:          true,
	}
	rec.Addresses = rec.RankedEffectiveAddresses()
	if server != nil {
		if err := server.store.ResetPeerSessionOnPair(ctx, rec); err != nil {
			return storage.PairedPeer{}, err
		}
	}
	return rec, nil
}

// pairingPath owns one authenticated connection until submission or cancellation.
type pairingPath struct {
	networkID string
	addr      string
	der       []byte
	node      identity.NodeID
	device    string
	client    *http.Client
	close     func()
}

// paths retains local resolution evidence or applies a single card's scope.
func (i PairingIntent) paths() []storage.PeerEndpoint {
	if len(i.Resolved) > 0 {
		return i.Resolved
	}
	var source string
	switch i.Source {
	case DiscoverySourceLAN:
		source = storage.EndpointSourceLANDiscovery
	case DiscoverySourceAssistant:
		source = storage.EndpointSourceBridge
	}
	paths := make([]storage.PeerEndpoint, 0, len(i.Addresses))
	for _, addr := range i.Addresses {
		paths = append(paths, storage.PeerEndpoint{Addr: addr, NetworkID: i.NetworkID, Source: source})
	}
	return paths
}

// probe verifies the certificate and any selected identities before creating a proof.
func (i PairingIntent) probe(ctx context.Context, local Identity, m *NetworkManager, ep storage.PeerEndpoint, preview bool) (*pairingPath, error) {
	if ep.NetworkID != "" && m == nil {
		return nil, errors.New("peer: scoped pairing route unavailable")
	}
	addr := ep.Addr
	ctx = WithPeerEndpoint(ctx, m, ep)
	raw, err := peerDialContext(&net.Dialer{Timeout: 6 * time.Second})(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	conn := tls.Client(raw, &tls.Config{
		MinVersion:         tls.VersionTLS13,
		Certificates:       []tls.Certificate{local.Certificate},
		InsecureSkipVerify: true, // Self-signed leaf checked before client authentication below.
		VerifyConnection: func(state tls.ConnectionState) error {
			leaf := state.PeerCertificates[0]
			fp := CertFingerprintHex(leaf.Raw)
			if i.CertSHA256 != "" && fp != i.CertSHA256 && !(preview && strings.HasPrefix(fp, i.CertSHA256)) {
				return ErrCertPinMismatch
			}
			node := identity.NodeID(leaf.Subject.CommonName)
			if !identity.ValidID(string(node)) || node == local.NodeID || i.NodeID != "" && node != i.NodeID {
				return ErrPairIdentityMismatch
			}
			return nil
		},
	})
	if err := conn.HandshakeContext(ctx); err != nil {
		_ = raw.Close()
		return nil, err
	}
	leaf := conn.ConnectionState().PeerCertificates[0]
	node := identity.NodeID(leaf.Subject.CommonName)
	// Never permit redial between public discovery and submission, even if a
	// reused connection goes away or the server requests a redirect.
	var used atomic.Bool
	tr := &http.Transport{MaxConnsPerHost: 1, DialTLSContext: func(context.Context, string, string) (net.Conn, error) {
		if used.Swap(true) {
			return nil, net.ErrClosed
		}
		return conn, nil
	}}
	cli := &http.Client{Transport: tr, Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	p := &pairingPath{addr: addr, networkID: ep.NetworkID, node: node, der: leaf.Raw, client: cli, close: func() { _ = raw.Close(); tr.CloseIdleConnections() }}
	if preview || i.MyGoNodeID != "" || i.Source != "manual" && i.Source != "invite" {
		info, err := discoverIdentity(ctx, cli, addr)
		if err != nil {
			p.close()
			return nil, err
		}
		if info.NodeID != node || i.MyGoNodeID != "" && info.MyGoNodeID != i.MyGoNodeID {
			p.close()
			return nil, ErrPairIdentityMismatch
		}
		p.device = info.MyGoNodeID
	}
	return p, nil
}

// probeFirstPairingTLS shares one eight-second budget across all candidates.
// The unbuffered transfer leaves ownership with each loser until it closes.
func probeFirstPairingTLS(ctx context.Context, local Identity, i PairingIntent, m *NetworkManager) (*pairingPath, error) {
	if m == nil {
		return probeWithInviteRecovery(ctx, local, i, nil, nil)
	}
	return probeWithInviteRecovery(ctx, local, i, m, m.ResolvePeerEndpoints)
}

// probeWithInviteRecovery refreshes a fully pinned invitation once, before the only POST.
func probeWithInviteRecovery(ctx context.Context, local Identity, i PairingIntent, m *NetworkManager, resolve func(context.Context, string, string, uint16) []storage.PeerEndpoint) (*pairingPath, error) {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	if resolve == nil || i.Source != "invite" || i.MyGoNodeID == "" || i.NodeID == "" || len(i.CertSHA256) != 64 || i.NetworkID != "" {
		return probePairingPaths(ctx, local, i, m)
	}
	initial, stop := context.WithTimeout(ctx, 4*time.Second)
	win, err := probePairingPaths(initial, local, i, m)
	stop()
	if err == nil || ctx.Err() != nil {
		return win, err
	}
	paths := resolve(ctx, i.MyGoNodeID, i.CertSHA256, 0)
	if len(paths) == 0 {
		return nil, err
	}
	i.Resolved = paths
	return probePairingPaths(ctx, local, i, m)
}

// probePairingPaths limits simultaneous handshakes and closes unfinished attempts on return.
func probePairingPaths(ctx context.Context, local Identity, i PairingIntent, m *NetworkManager) (*pairingPath, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	type result struct {
		p   *pairingPath
		err error
	}
	ch := make(chan result)
	paths := i.paths()
	queue := make(chan storage.PeerEndpoint, len(paths))
	for _, ep := range paths {
		queue <- ep
	}
	close(queue)
	for range min(2, len(paths)) {
		go func() {
			for ep := range queue {
				if ctx.Err() != nil {
					return
				}
				p, err := i.probe(ctx, local, m, ep, false)
				select {
				case ch <- result{p, err}:
				case <-ctx.Done():
					if p != nil {
						p.close()
					}
					return
				}
			}
		}()
	}
	var failures []error
	var first *pairingPath
	for range paths {
		select {
		case <-ctx.Done():
			if first != nil {
				first.close()
			}
			return nil, ctx.Err()
		case r := <-ch:
			if r.err == nil {
				if ctx.Err() != nil {
					r.p.close()
					if first != nil {
						first.close()
					}
					return nil, ctx.Err()
				}
				if i.CertSHA256 != "" {
					return r.p, nil
				}
				if first == nil {
					first = r.p
					continue
				}
				r.p.close()
				if r.p.node != first.node || r.p.device != first.device || !bytes.Equal(r.p.der, first.der) {
					first.close()
					return nil, ErrPairIdentityMismatch
				}
				continue
			}
			failures = append(failures, r.err)
		}
	}
	if ctx.Err() != nil {
		if first != nil {
			first.close()
		}
		return nil, ctx.Err()
	}
	if first != nil {
		return first, nil
	}
	return nil, errors.Join(failures...)
}
