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
	s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
	for range 3 {
		info, err := PingPeerInfo(t.Context(), id, rec)
		if err != nil || !info.OK {
			t.Fatal("verified ping failed", err)
		}
	}
	if queries.Load() != 0 {
		t.Fatalf("redundant lookups=%d", queries.Load())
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
