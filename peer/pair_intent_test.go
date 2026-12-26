package peer

import (
	"context"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// TestDiscoveryCardIntent keeps the selected observation intact, including preview-only hints.
func TestDiscoveryCardIntent(t *testing.T) {
	card := DiscoveredPeer{Source: DiscoverySourceEasyTier, PeerAddr: "example.invalid:443", NetworkID: "mesh", NodeID: identity.NewNodeID(), MyGoNodeID: string(identity.NewNodeID())[:16]}
	card.CertSHA256 = strings.Repeat(string(card.NodeID), 2)
	i := card.PairingIntent()
	if i.NodeID != card.NodeID || i.MyGoNodeID != card.MyGoNodeID || i.Source != card.Source || i.NetworkID != card.NetworkID || i.CertSHA256 != card.CertSHA256 || len(i.Addresses) != 1 || i.Addresses[0] != card.PeerAddr {
		t.Fatal("card selection lost identity or network")
	}
	card.certPrefix, card.CertSHA256 = card.CertSHA256[:16], ""
	hint := card.PairingIntent()
	if hint.CertSHA256 != card.certPrefix || hint.normalize(false) == nil {
		t.Fatal("prefix must remain a preview-only constraint")
	}
}

// TestScopedPeerCandidates keeps overlapping networks distinct through request selection.
func TestScopedPeerCandidates(t *testing.T) {
	const addr = "example.invalid:443"
	rec := storage.PairedPeer{Address: addr, RemoteEndpoints: []storage.PeerEndpoint{{Addr: addr, NetworkID: "a"}, {Addr: addr, NetworkID: "b", Reachable: true}}}
	paths := PeerCandidates(rec)
	if len(paths) != 2 || paths[0].NetworkID != "b" || paths[1].NetworkID != "a" {
		t.Fatalf("lost scope: %+v", paths)
	}
	for _, ep := range paths {
		ctx := candidateContext(t.Context(), ep)
		route := ctx.Value(peerRouteKey{}).(peerRoute)
		if route.endpoint.NetworkID != ep.NetworkID {
			t.Fatal("changed network")
		}
	}
}

// TestPairIntentChecksBeforeAndAfterSubmission uses the same TLS credential on two instances.
func TestPairIntentChecksBeforeAndAfterSubmission(t *testing.T) {
	makeID := func() Identity {
		id, err := LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	local, remote := makeID(), makeID()
	device := string(identity.NewNodeID())[:16]
	wrong := identity.NewNodeID()
	var posts, unexpected atomic.Int32
	var change atomic.Bool
	serve := func(node identity.NodeID) string {
		srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				_ = json.NewEncoder(w).Encode(DiscoverInfo{NodeID: node, MyGoNodeID: device, CertSHA256: remote.CertSHA256})
				return
			}
			if node == wrong {
				unexpected.Add(1)
			}
			posts.Add(1)
			var req pairRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Error(err)
				return
			}
			reply := pairResponse{NodeID: node, MyGoNodeID: device, CertSHA256: remote.CertSHA256, Proof: hex.EncodeToString(computePairingProof(req.Code, local.CertDER, remote.CertDER, "server"))}
			if change.Load() {
				reply.NodeID = wrong
			}
			_ = json.NewEncoder(w).Encode(reply)
		}))
		srv.TLS = &tls.Config{Certificates: []tls.Certificate{remote.Certificate}, ClientAuth: tls.RequireAnyClientCert}
		srv.StartTLS()
		t.Cleanup(srv.Close)
		return srv.Listener.Addr().String()
	}
	a, b := serve(wrong), serve(remote.NodeID)
	intent := PairingIntent{Source: DiscoverySourceLAN, Addresses: []string{a}, NodeID: remote.NodeID, MyGoNodeID: device, CertSHA256: remote.CertSHA256}
	hint := PairingIntent{Source: DiscoverySourceLAN, Addresses: []string{b}, CertSHA256: remote.CertSHA256[:16]}
	preview, err := PreviewPairing(t.Context(), local, hint, nil)
	if err != nil || preview.CertSHA256 != remote.CertSHA256 || preview.MyGoNodeID != device || preview.NodeID != remote.NodeID {
		t.Fatalf("incomplete preview: %v", err)
	}
	pair := func(i PairingIntent) error {
		_, err := PairWithIntent(t.Context(), local, "client", nil, i, strings.Repeat("1", 6), nil)
		return err
	}
	if err := pair(intent); err == nil {
		t.Fatal("wrong instance accepted")
	}
	intent.Addresses = []string{a, b}
	for _, edit := range []func(*PairingIntent){
		func(i *PairingIntent) { i.CertSHA256 = i.CertSHA256[:16] },
		func(i *PairingIntent) { i.MyGoNodeID = string(identity.NewNodeID())[:16] },
		func(i *PairingIntent) { i.Source = DiscoverySourceAssistant; i.NetworkID = "unavailable" },
	} {
		bad := intent
		edit(&bad)
		if err := pair(bad); err == nil {
			t.Fatal("invalid selection accepted")
		}
	}
	if posts.Load() != 0 {
		t.Fatal("submitted before checking identity")
	}
	// A stale invitation may refresh its route, but a different instance must never receive the code.
	stale := intent
	stale.Source = "invite"
	stale.Addresses = []string{a}
	calls := 0
	win, err := probeWithInviteRecovery(t.Context(), local, stale, nil, func(_ context.Context, mg, fp string, _ uint16) []storage.PeerEndpoint {
		calls++
		if mg != device || fp != remote.CertSHA256 {
			t.Fatal("lost invitation constraints")
		}
		return []storage.PeerEndpoint{{Addr: b}}
	})
	if err != nil || win.addr != b || calls != 1 || posts.Load() != 0 {
		t.Fatal("invite recovery", err, calls)
	}
	win.close()
	change.Store(true)
	if err := pair(intent); !errors.Is(err, ErrPairIdentityMismatch) {
		t.Fatalf("changed response accepted: %v", err)
	}
	change.Store(false)
	if err := pair(intent); err != nil {
		t.Fatal(err)
	}
	if posts.Load() != 2 || unexpected.Load() != 0 {
		t.Fatal("unexpected submission count or destination")
	}
}

// TestManualPairingAmbiguousTargets rejects a list spanning multiple applications before submission.
func TestManualPairingAmbiguousTargets(t *testing.T) {
	var posts atomic.Int32
	var addrs []string
	for range 2 {
		id, err := LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
		if err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost {
				posts.Add(1)
			}
			w.WriteHeader(http.StatusForbidden)
		}))
		srv.TLS = &tls.Config{Certificates: []tls.Certificate{id.Certificate}}
		srv.StartTLS()
		t.Cleanup(srv.Close)
		addrs = append(addrs, srv.Listener.Addr().String())
	}
	_, err := PairWithPeerAddrs(t.Context(), Identity{}, "", nil, addrs, strings.Repeat("1", 6), "")
	if !errors.Is(err, ErrPairIdentityMismatch) || posts.Load() != 0 {
		t.Fatalf("ambiguous pairing: %v, posts %d", err, posts.Load())
	}
}

// TestPairHandshakeBudget bounds an accepted connection that sends no TLS response.
func TestPairHandshakeBudget(t *testing.T) {
	t.Parallel()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	done := make(chan error, 1)
	go func() {
		_, err := PairWithPeer(t.Context(), Identity{}, "", "", l.Addr().String(), strings.Repeat("1", 6), "")
		done <- err
	}()
	_ = l.(*net.TCPListener).SetDeadline(time.Now().Add(3 * time.Second))
	c, err := l.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("unexpected probe failure: %v", err)
		}
	case <-time.After(11 * time.Second):
		t.Fatal("single candidate exceeded probe budget")
	}
}

// TestPairHandshakeCancellation checks caller cancellation and connection release.
func TestPairHandshakeCancellation(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := PairWithPeer(ctx, Identity{}, "", "", l.Addr().String(), strings.Repeat("1", 6), "")
		done <- err
	}()
	_ = l.(*net.TCPListener).SetDeadline(time.Now().Add(3 * time.Second))
	c, err := l.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = c.SetReadDeadline(time.Now().Add(3 * time.Second))
	var buf [4096]byte
	if _, err := c.Read(buf[:]); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("handshake still active")
	}
	for {
		if _, err := c.Read(buf[:]); err != nil {
			if e, ok := err.(net.Error); ok && e.Timeout() {
				t.Fatal("connection leaked")
			}
			break
		}
	}
}

// TestServerIdentitySnapshot exercises concurrent reads during convergence under the race detector.
func TestServerIdentitySnapshot(t *testing.T) {
	s := NewServer(Identity{}, "test", nil, nil)
	id := string(identity.NewNodeID())[:16]
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 100 {
			s.SetMyGoNodeID(id)
		}
	}()
	for range 100 {
		_ = s.Identity()
	}
	<-done
	if s.Identity().MyGoNodeID != id {
		t.Fatal("stale identity")
	}
}
