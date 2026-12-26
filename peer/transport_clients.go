package peer

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// NewPinnedHTTPClient returns an HTTPS client enforcing TLS 1.3 mutual
// authentication with strict SHA-256 certificate pinning to expectedCertSHA256
// and Fake-IP-bypassing MagicDNS dial support.
func NewPinnedHTTPClient(localID Identity, expectedCertSHA256 string, timeout time.Duration) *http.Client {
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	want := strings.ToLower(strings.TrimSpace(expectedCertSHA256))
	return &http.Client{
		Timeout:       timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		Transport: &http.Transport{
			// Address-only clients may receive different scopes on consecutive calls.
			// Paired transports enable reuse inside their isolated pools.
			DisableKeepAlives:   true,
			TLSHandshakeTimeout: 10 * time.Second,
			DialContext:         peerDialContext(&net.Dialer{Timeout: 8 * time.Second, KeepAlive: 30 * time.Second}),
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

// candidateTier ranks one path without promoting overlapping addresses on other networks.
func candidateTier(ep storage.PeerEndpoint) int {
	switch ep.Source {
	case storage.EndpointSourceLocalManual:
		return 1
	case storage.EndpointSourcePeerManual:
		return 2
	}
	return 3
}

// PeerCandidates expands the ranked addresses into independently dialable paths.
// Multiple observations of a path share a dial, distinct networks never do.
func PeerCandidates(rec storage.PairedPeer) []storage.PeerEndpoint {
	remote := storage.NormalizePeerEndpoints(rec.RemoteEndpoints)
	var paths []storage.PeerEndpoint
	for _, addr := range rec.RankedEffectiveAddresses() {
		var matches []storage.PeerEndpoint
		if rec.EndpointTier(addr) == 1 {
			matches = append(matches, storage.PeerEndpoint{Addr: addr, Source: storage.EndpointSourceLocalManual})
		}
		for _, ep := range remote {
			if strings.EqualFold(ep.Addr, addr) {
				matches = append(matches, ep)
			}
		}
		if len(matches) == 0 {
			matches = append(matches, storage.PeerEndpoint{Addr: addr})
		}
		sort.SliceStable(matches, func(i, j int) bool {
			a, b := matches[i], matches[j]
			if candidateTier(a) != candidateTier(b) {
				return candidateTier(a) < candidateTier(b)
			}
			if a.Reachable != b.Reachable {
				return a.Reachable
			}
			if a.LastVerifiedAt != b.LastVerifiedAt {
				return a.LastVerifiedAt > b.LastVerifiedAt
			}
			if a.RTTMs != b.RTTMs {
				return a.RTTMs < b.RTTMs
			}
			return a.NetworkID < b.NetworkID
		})
		seen := map[string]bool{}
		for _, ep := range matches {
			if !seen[ep.NetworkID] {
				paths = append(paths, ep)
				seen[ep.NetworkID] = true
			}
		}
	}
	sort.SliceStable(paths, func(i, j int) bool { return candidateTier(paths[i]) < candidateTier(paths[j]) })
	return paths
}

// candidateContext retains the caller's manager and selects one isolated HTTP path.
func candidateContext(ctx context.Context, ep storage.PeerEndpoint) context.Context {
	route, _ := ctx.Value(peerRouteKey{}).(peerRoute)
	return WithPeerEndpoint(ctx, route.manager, ep)
}

// probeSlots caps simultaneous pings and announcements across overlapping calls.
type probeSlots struct {
	active chan struct{}
	users  int
}

var probeMu sync.Mutex
var peerProbes = make(map[identity.NodeID]*probeSlots)

// acquireProbe reserves a per-peer slot, including queue time in the caller's budget.
func acquireProbe(ctx context.Context, id identity.NodeID) (func(), error) {
	probeMu.Lock()
	s := peerProbes[id]
	if s == nil {
		s = &probeSlots{active: make(chan struct{}, 2)}
		peerProbes[id] = s
	}
	s.users++
	probeMu.Unlock()
	drop := func() {
		probeMu.Lock()
		defer probeMu.Unlock()
		s.users--
		if s.users == 0 {
			delete(peerProbes, id)
		}
	}
	select {
	case s.active <- struct{}{}:
		return func() { <-s.active; drop() }, nil
	case <-ctx.Done():
		drop()
		return nil, ctx.Err()
	}
}
