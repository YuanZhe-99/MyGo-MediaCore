package peer

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// TestInboundAnnouncementDirection checks repeat delivery, failed writes and inbound-only visibility.
func TestInboundAnnouncementDirection(t *testing.T) {
	ctx := t.Context()
	st, err := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	cert := &x509.Certificate{Raw: []byte("fixture")}
	rec := storage.PairedPeer{NodeID: identity.NewNodeID(), CertSHA256: CertFingerprintHex(cert.Raw)}
	if err := st.UpsertPairedPeer(ctx, rec); err != nil {
		t.Fatal(err)
	}
	s := NewServer(Identity{}, "local", st, nil)
	changes := 0
	s.SetOnPeerUpdated(func() { changes++ })
	send := func(fail bool) int {
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/peer/v1/device/endpoints", strings.NewReader(`{"endpoints":[{"addr":"example.invalid:443","networkId":"mesh"}]}`))
		req.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{cert}}
		w := httptest.NewRecorder()
		s.requirePeer(func(w http.ResponseWriter, r *http.Request) {
			if fail {
				c, cancel := context.WithCancel(r.Context())
				cancel()
				r = r.WithContext(c)
			}
			s.handleSetPeerEndpoints(w, r)
		})(w, req)
		return w.Code
	}
	if send(false) != 200 || send(false) != 200 || send(true) < 500 || changes != 1 {
		t.Fatalf("announcement changes %d", changes)
	}
	p, err := st.GetPairedPeer(ctx, rec.NodeID)
	if err != nil || p.Online || p.LastSeenAt.IsZero() || len(p.RemoteEndpoints) != 1 || p.RemoteEndpoints[0].NetworkID != "mesh" {
		t.Fatalf("unexpected inbound state: %v", err)
	}
}

// TestBusinessPoolScope guards against reusing an authenticated socket on an unavailable network.
func TestBusinessPoolScope(t *testing.T) {
	id, err := LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Method == http.MethodPost {
			panic(http.ErrAbortHandler)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	s.TLS = &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{id.Certificate}, ClientAuth: tls.RequireAnyClientCert}
	s.StartTLS()
	defer s.Close()
	addr := s.Listener.Addr().String()
	cli := NewPinnedHTTPClient(id, id.CertSHA256, time.Second)
	defer cli.CloseIdleConnections()
	for _, scope := range []string{"", "mesh"} {
		ctx := WithPeerEndpoint(t.Context(), nil, storage.PeerEndpoint{Addr: addr, NetworkID: scope})
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, s.URL, nil)
		resp, err := cli.Do(req)
		if resp != nil {
			resp.Body.Close()
		}
		if (err == nil) != (scope == "") {
			t.Fatal("scope bypass")
		}
	}
	second := httptest.NewUnstartedServer(s.Config.Handler)
	second.TLS = s.TLS.Clone()
	second.StartTLS()
	defer second.Close()
	rec := storage.PairedPeer{NodeID: id.NodeID, CertSHA256: id.CertSHA256, ManualAddresses: []string{addr, second.Listener.Addr().String()}}
	sc := NewSyncClient(id, rec)
	defer sc.CloseIdleConnections()
	if err := sc.PostSyncNotify(t.Context(), struct{}{}); err == nil || calls.Load() != 2 {
		t.Fatalf("ambiguous write replayed, calls %d", calls.Load())
	}
}

// TestPeerProbeAdmission verifies the shared per-node bound and cancellation while queued.
func TestPeerProbeAdmission(t *testing.T) {
	id := identity.NewNodeID()
	for range 2 {
		release, err := acquireProbe(t.Context(), id)
		if err != nil {
			t.Fatal(err)
		}
		defer release()
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if release, err := acquireProbe(ctx, id); err == nil {
		release()
		t.Fatal("third simultaneous probe")
	}
	release, err := acquireProbe(t.Context(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	release()
}

// TestBusinessScopeKey checks same-network reuse and case-sensitive separation.
func TestBusinessScopeKey(t *testing.T) {
	cli := NewPeerHTTPClient(Identity{}, storage.PairedPeer{}, nil, time.Second)
	defer cli.CloseIdleConnections()
	p := cli.Transport.(*pairedTransport)
	ep := storage.PeerEndpoint{NetworkID: "mesh"}
	a := p.pool(nil, ep)
	if a.DisableKeepAlives || p.pool(nil, ep) != a {
		t.Fatal("no same-network reuse")
	}
	ep.NetworkID = "Mesh"
	if p.pool(nil, ep) == a {
		t.Fatal("merged distinct networks")
	}
}

// TestBusinessPathPreference preserves tier order while promoting only the verified network.
func TestBusinessPathPreference(t *testing.T) {
	const addr = "example.invalid:443"
	rec := storage.PairedPeer{ManualAddresses: []string{"example.invalid:8443"}, RemoteEndpoints: []storage.PeerEndpoint{{Addr: addr, NetworkID: "a"}, {Addr: addr, NetworkID: "b"}}}
	paths := PeerCandidates(rec)
	if len(paths) != 3 {
		t.Fatal("missing route")
	}
	order := preferPath(paths, paths[2])
	if order[0].Addr != rec.ManualAddresses[0] || order[1].NetworkID != "b" || paths[1].NetworkID != "a" {
		t.Fatal("lost manual override or mutated shared paths")
	}
	if retry := deferStalledPath(order, order[1]); retry[0] != order[0] || retry[1].NetworkID != "a" || retry[2].NetworkID != "b" || order[1].NetworkID != "b" {
		t.Fatal("stall crossed tiers or suppressed the wrong network")
	}
	if retry := deferStalledPath(order, order[0]); retry[0] != order[0] {
		t.Fatal("lost manual tier priority")
	}
}

// TestSyncScopeNotification prevents a recovered scoped path becoming an unscoped storage hint.
func TestSyncScopeNotification(t *testing.T) {
	const addr = "example.invalid:443"
	c := NewSyncClient(Identity{}, storage.PairedPeer{Address: addr})
	defer c.CloseIdleConnections()
	var got storage.PeerEndpoint
	c.SetOnAddressWorked(func(string) { t.Fatal("lost scope") })
	c.SetOnEndpointWorked(func(ep storage.PeerEndpoint) { got = ep })
	ep := storage.PeerEndpoint{Addr: addr, NetworkID: "mesh"}
	req, _ := http.NewRequestWithContext(WithPeerEndpoint(t.Context(), nil, ep), http.MethodGet, "https://"+addr, nil)
	c.observeResponse(&http.Response{Request: req, StatusCode: 200})
	if got != ep {
		t.Fatal("missing scoped callback")
	}
}

// TestBusinessFallbackBeforeWrite verifies manual port selection and pin enforcement before submission.
func TestBusinessFallbackBeforeWrite(t *testing.T) {
	id, err := LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		b, _ := io.ReadAll(r.Body)
		if string(b) != "{}" {
			t.Error("lost payload")
		}
		w.WriteHeader(200)
	})
	wrong := httptest.NewTLSServer(handler)
	defer wrong.Close()
	good := httptest.NewUnstartedServer(handler)
	good.TLS = &tls.Config{Certificates: []tls.Certificate{id.Certificate}, ClientAuth: tls.RequireAnyClientCert}
	good.StartTLS()
	defer good.Close()
	rec := storage.PairedPeer{CertSHA256: id.CertSHA256, ManualAddresses: []string{wrong.Listener.Addr().String(), good.Listener.Addr().String()}}
	sc := NewSyncClient(id, rec)
	defer sc.CloseIdleConnections()
	if err := sc.PostSyncNotify(t.Context(), struct{}{}); err != nil || calls.Load() != 1 {
		t.Fatalf("fallback: %v, calls %d", err, calls.Load())
	}
}

// TestBusinessWithoutOldEndpoint verifies that a paired read can use a recovered path after total withdrawal.
func TestBusinessWithoutOldEndpoint(t *testing.T) {
	ctx := t.Context()
	m := NewNetworkManager(NetworkConfig{})
	m.Start(ctx)
	defer m.Close()
	id, err := LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	var hits atomic.Int32
	s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { hits.Add(1); w.WriteHeader(http.StatusNoContent) }))
	s.TLS = &tls.Config{Certificates: []tls.Certificate{id.Certificate}, ClientAuth: tls.RequireAnyClientCert}
	s.StartTLS()
	defer s.Close()
	rec := storage.PairedPeer{NodeID: id.NodeID, MyGoNodeID: string(id.NodeID)[:16], CertSHA256: id.CertSHA256}
	key := newRecoveryKey(m.RouteContext(), rec.MyGoNodeID, rec.CertSHA256)
	ep := storage.PeerEndpoint{Addr: s.Listener.Addr().String(), Source: storage.EndpointSourceLANDiscovery}
	m.recoverPaths(ctx, key, nil, func(context.Context, []storage.PeerEndpoint) []storage.PeerEndpoint {
		return []storage.PeerEndpoint{ep}
	})
	cli := NewPeerHTTPClient(id, rec, m, time.Second)
	defer cli.CloseIdleConnections()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+peerAddress(rec)+"/peer/v1/ping", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := cli.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if hits.Load() != 1 || PeerResponseEndpoint(resp).Addr != ep.Addr {
		t.Fatal("missing recovered path")
	}
}

// TestBusinessRecovery checks a single scoped refresh, pin continuity and reuse of a recovered port.
func TestBusinessRecovery(t *testing.T) {
	ctx := t.Context()
	m := NewNetworkManager(NetworkConfig{})
	m.Start(ctx)
	defer m.Close()
	id, err := LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	var hits atomic.Int32
	s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { hits.Add(1); w.WriteHeader(http.StatusNoContent) }))
	s.TLS = &tls.Config{Certificates: []tls.Certificate{id.Certificate}, ClientAuth: tls.RequireAnyClientCert}
	s.StartTLS()
	defer s.Close()
	addr := s.Listener.Addr().String()
	old := storage.PeerEndpoint{Addr: addr, NetworkID: "unavailable", Source: storage.EndpointSourcePeerAuto}
	rec := storage.PairedPeer{NodeID: id.NodeID, MyGoNodeID: string(id.NodeID)[:16], CertSHA256: id.CertSHA256, RemoteEndpoints: []storage.PeerEndpoint{old}}
	for _, available := range []bool{true, false} {
		cli := NewPeerStreamingHTTPClient(id, rec, m, time.Second)
		tr := cli.Transport.(*pairedTransport)
		calls := 0
		resolve := func(manager *NetworkManager, ctx context.Context, device, pin string, failed []storage.PeerEndpoint) []storage.PeerEndpoint {
			calls++
			if manager != m || ctx.Err() != nil || device != rec.MyGoNodeID || pin != id.CertSHA256 || len(failed) != 1 || failed[0].NetworkID != old.NetworkID {
				t.Fatal("lost recovery constraints")
			}
			ep := storage.PeerEndpoint{Addr: addr, Source: storage.EndpointSourceLANDiscovery}
			if !available {
				ep.NetworkID = "other"
			}
			return []storage.PeerEndpoint{ep}
		}
		for range 2 {
			req, _ := http.NewRequestWithContext(ctx, http.MethodGet, s.URL, nil)
			resp, err := tr.roundTrip(req, resolve)
			if (err == nil) != available {
				t.Fatalf("unexpected recovery: %v", err)
			}
			if resp == nil {
				break
			}
			resp.Body.Close()
			if ep := PeerResponseEndpoint(resp); ep.NetworkID != "" || ep.Addr != addr {
				t.Fatal("wrong recovered route")
			}
		}
		cli.CloseIdleConnections()
		if calls != 1 {
			t.Fatalf("refresh count %d", calls)
		}
	}
	if hits.Load() != 2 {
		t.Fatal("scoped path bypassed routing")
	}
}
