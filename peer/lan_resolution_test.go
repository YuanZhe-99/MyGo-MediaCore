package peer

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/YuanZhe-99/MyGo-Network/landisc"
)

// TestVerifiedPingSkipsName prevents an already-working IP from racing a redundant DNS request.
func TestVerifiedPingSkipsName(t *testing.T) {
	id, err := LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	var delayed atomic.Bool
	s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if delayed.Load() {
			time.Sleep(260 * time.Millisecond)
		}
		_ = json.NewEncoder(w).Encode(PingInfo{OK: true, NodeID: id.NodeID})
	}))
	s.TLS = &tls.Config{Certificates: []tls.Certificate{id.Certificate}, ClientAuth: tls.RequireAnyClientCert}
	s.StartTLS()
	defer s.Close()
	var queries atomic.Int32
	netProbeMu.Lock()
	old := systemLookupIPFn
	systemLookupIPFn = func(context.Context, string) ([]net.IP, error) {
		queries.Add(1)
		return nil, errors.New("unexpected lookup")
	}
	netProbeMu.Unlock()
	defer func() { netProbeMu.Lock(); systemLookupIPFn = old; netProbeMu.Unlock() }()
	rec := storage.PairedPeer{NodeID: id.NodeID, CertSHA256: id.CertSHA256, RemoteEndpoints: []storage.PeerEndpoint{
		{Addr: "fallback.invalid:443", Source: storage.EndpointSourcePeerAuto},
		{Addr: s.Listener.Addr().String(), Source: storage.EndpointSourcePeerAuto, Reachable: true, LastVerifiedAt: time.Now().Unix()},
	}}
	for i, age := range []int64{0, 61, 0} {
		delayed.Store(i == 2)
		rec.RemoteEndpoints[1].LastVerifiedAt = time.Now().Unix() - age
		info, err := PingPeerInfo(t.Context(), id, rec)
		if err != nil || !info.OK {
			t.Fatal("verified ping failed", err)
		}
	}
	if queries.Load() != 0 {
		t.Fatalf("redundant lookups=%d", queries.Load())
	}
	if err := s.Listener.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := PingPeerInfo(t.Context(), id, rec); err == nil || queries.Load() != 1 {
		t.Fatal("failed IP did not release name fallback")
	}
}

// TestPingBlackholeReleasesName reserves time for a working name after a silent numeric path.
func TestPingBlackholeReleasesName(t *testing.T) {
	id, err := LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	serve := func(h http.HandlerFunc) string {
		s := httptest.NewUnstartedServer(h)
		s.TLS = &tls.Config{Certificates: []tls.Certificate{id.Certificate}, ClientAuth: tls.RequireAnyClientCert}
		s.StartTLS()
		t.Cleanup(s.Close)
		return s.Listener.Addr().String()
	}
	silent := serve(func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() })
	working := serve(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(PingInfo{OK: true, NodeID: id.NodeID})
	})
	_, port, err := net.SplitHostPort(working)
	if err != nil {
		t.Fatal(err)
	}
	fallback := net.JoinHostPort("alternate.invalid", port)
	var queries atomic.Int32
	netProbeMu.Lock()
	old := systemLookupIPFn
	systemLookupIPFn = func(context.Context, string) ([]net.IP, error) {
		queries.Add(1)
		return []net.IP{net.IPv4(127, 0, 0, 1)}, nil
	}
	netProbeMu.Unlock()
	defer func() { netProbeMu.Lock(); systemLookupIPFn = old; netProbeMu.Unlock() }()
	ctx, cancel := context.WithTimeout(t.Context(), 1500*time.Millisecond)
	defer cancel()
	paths := []storage.PeerEndpoint{{Addr: silent, Reachable: true, LastVerifiedAt: time.Now().Unix()}, {Addr: fallback}}
	// More silent IPs than worker slots must not queue the only name behind all of them.
	for range 3 {
		paths = append(paths, storage.PeerEndpoint{Addr: serve(func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() })})
	}
	info, err := PingPeerInfo(ctx, id, storage.PairedPeer{NodeID: id.NodeID, CertSHA256: id.CertSHA256,
		RemoteEndpoints: paths})
	if err != nil || info.MatchedAddr != fallback || queries.Load() != 1 {
		t.Fatal("name did not recover within the caller deadline", err)
	}
}

// TestLocalServiceNameEvidence rejects another port, application, or conflicting LAN host.
func TestLocalServiceNameEvidence(t *testing.T) {
	row := landisc.Peer{AppID: "org.example.client", Service: "media", TargetHost: "desk.local.", Host: net.IPv4(10, 1, 2, 3).String(), Port: 443}
	match := func(rows ...landisc.Peer) string {
		return localServiceHost(rows, row.AppID, row.Service, "DESK.local", "443")
	}
	if match(row) != row.Host {
		t.Fatal("missing current LAN evidence")
	}
	other := row
	other.Port++
	if match(other) != "" {
		t.Fatal("stale port")
	}
	other = row
	other.AppID = "org.example.different"
	if match(other) != "" {
		t.Fatal("other app")
	}
	other = row
	other.Host = net.IPv4(10, 1, 2, 4).String()
	if match(row, other) != "" {
		t.Fatal("ambiguous LAN identity")
	}
}

// TestAutomaticLocalNameIsolation counts system calls for stale automatic names and manual input.
func TestAutomaticLocalNameIsolation(t *testing.T) {
	var calls atomic.Int32
	netProbeMu.Lock()
	old := systemLookupIPFn
	systemLookupIPFn = func(context.Context, string) ([]net.IP, error) {
		calls.Add(1)
		return nil, errors.New("no system answer")
	}
	netProbeMu.Unlock()
	defer func() { netProbeMu.Lock(); systemLookupIPFn = old; netProbeMu.Unlock() }()
	var m *NetworkManager
	for _, source := range []string{storage.EndpointSourcePeerAuto, storage.EndpointSourceLANDiscovery, storage.EndpointSourceLocalPTR, storage.EndpointSourceBridge} {
		for range 3 {
			if c, err := m.DialEndpointContext(t.Context(), "tcp", storage.PeerEndpoint{Addr: "previous.LOCAL.:443", Source: source}); err == nil {
				c.Close()
				t.Fatal("unexpected connection")
			}
		}
	}
	if got := calls.Swap(0); got != 0 {
		t.Errorf("automatic names caused %d system queries", got)
	}
	for _, source := range []string{storage.EndpointSourceLocalManual, storage.EndpointSourcePeerManual} {
		_, _ = m.DialEndpointContext(t.Context(), "tcp", storage.PeerEndpoint{Addr: "chosen.local:443", Source: source})
	}
	if calls.Load() != 2 {
		t.Error("manual name resolution lost")
	}
}
