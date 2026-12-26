package peer

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// TestPeerLookupFailure checks that only a missing pin advertises revocation.
func TestPeerLookupFailure(t *testing.T) {
	ctx := context.Background()
	st, err := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	s := NewServer(Identity{}, "local", st, nil)
	cert := &x509.Certificate{Raw: []byte("test certificate")}
	check := func(ctx context.Context, want int) {
		t.Helper()
		req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/peer/v1/ping", nil)
		req.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{cert}}
		w := httptest.NewRecorder()
		s.requirePeer(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) })(w, req)
		if w.Code != want || IsPeerRevokedBody(w.Body.Bytes()) != (want == http.StatusForbidden) {
			t.Fatalf("got %d %q, want %d", w.Code, w.Body.String(), want)
		}
	}
	check(ctx, http.StatusForbidden)
	other := s.beginPairCommit(CertFingerprintHex([]byte("other fixture")))
	check(ctx, http.StatusForbidden)
	first := s.beginPairCommit(CertFingerprintHex(cert.Raw))
	second := s.beginPairCommit(CertFingerprintHex(cert.Raw))
	check(ctx, http.StatusServiceUnavailable)
	first()
	check(ctx, http.StatusServiceUnavailable)
	second()
	check(ctx, http.StatusForbidden)
	other()
	if err := st.UpsertPairedPeer(ctx, storage.PairedPeer{NodeID: identity.NewNodeID(), CertSHA256: CertFingerprintHex(cert.Raw)}); err != nil {
		t.Fatal(err)
	}
	check(ctx, http.StatusNoContent)
	expired, cancel := context.WithDeadline(ctx, time.Now().Add(-time.Second))
	defer cancel()
	check(expired, http.StatusServiceUnavailable)
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	check(ctx, http.StatusServiceUnavailable)
}

// TestMixedPingResponses makes the revocation endpoint reply before a second
// endpoint using the same pinned identity can report a successful ping.
func TestMixedPingResponses(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	local, err := LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	remote, err := LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	serve := func(h http.HandlerFunc) string {
		s := httptest.NewUnstartedServer(h)
		s.TLS = &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{remote.Certificate}, ClientAuth: tls.RequireAnyClientCert}
		s.StartTLS()
		t.Cleanup(s.Close)
		return s.Listener.Addr().String()
	}
	denied := make(chan struct{})
	var first sync.Once
	a := serve(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		w.Write([]byte(`{"error":"peer_revoked","confirmed":true}`))
		w.(http.Flusher).Flush()
		first.Do(func() { close(denied) })
	})
	b := serve(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-denied:
		case <-ctx.Done():
			return
		}
		w.Write([]byte(`{"ok":true}`))
	})
	rec := storage.PairedPeer{NodeID: remote.NodeID, CertSHA256: remote.CertSHA256, ManualAddresses: []string{a, b}}
	info, err := PingPeerInfo(ctx, local, rec)
	if err != nil || info.MatchedAddr != b {
		t.Fatalf("mixed ping: %+v %v", info, err)
	}
	if ConfirmPeerRevocation(ctx, local, rec) == nil {
		t.Fatal("success did not veto cleanup")
	}
}

// TestStopCancelsPeerRequest checks that a handler waiting on its request
// context can exit before the store is closed.
func TestStopCancelsPeerRequest(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	id, err := LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	s := NewServer(id, "local", nil, nil)
	started, finished := make(chan struct{}), make(chan struct{})
	s.mux.HandleFunc("GET /test", func(w http.ResponseWriter, r *http.Request) { close(started); <-r.Context().Done(); close(finished) })
	if err := s.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer s.Stop(ctx)
	cli := NewPinnedHTTPClient(id, id.CertSHA256, 10*time.Second)
	defer cli.CloseIdleConnections()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+s.Addr()+"/test", nil)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		if resp, err := cli.Do(req); err == nil {
			resp.Body.Close()
		}
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := s.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-finished:
	default:
		t.Fatal("handler survived shutdown")
	}
	<-done
}

// TestPeerForbiddenClassification exercises the wire format used by all RPCs.
func TestPeerForbiddenClassification(t *testing.T) {
	for _, body := range []string{"forbidden", `{"message":"peer_revoked"}`, `{"error":"peer_revoked_later"}`, `{"error":"peer_revoked"} extra`, "untrusted or revoked peer"} {
		if IsPeerRevokedBody([]byte(body)) {
			t.Errorf("false revocation for %q", body)
		}
	}
}

// TestMuxCloseDrainsInjectedConnections checks queue ownership across shutdown.
func TestMuxCloseDrainsInjectedConnections(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ml := newMuxListener(ln)
	a, b := net.Pipe()
	defer b.Close()
	if err := ml.Inject(a); err != nil {
		t.Fatal(err)
	}
	if err := ml.Close(); err != nil {
		t.Fatal(err)
	}
	if len(ml.conns) != 0 {
		t.Fatal("queued connection survived close")
	}
	for range 32 {
		x, y := net.Pipe()
		err := ml.Inject(x)
		y.Close()
		if !errors.Is(err, net.ErrClosed) {
			t.Fatalf("late injection: %v", err)
		}
	}
}
