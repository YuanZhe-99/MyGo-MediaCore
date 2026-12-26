package peer

import (
	"context"
	"crypto/tls"
	"crypto/x509"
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

// TestAnnouncementRePair rejects an admitted request after a same-pin session reset.
func TestAnnouncementRePair(t *testing.T) {
	ctx := t.Context()
	db, err := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), time.Now)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	cert := &x509.Certificate{Raw: []byte("paired fixture")}
	rec := storage.PairedPeer{NodeID: identity.NewNodeID(), CertSHA256: CertFingerprintHex(cert.Raw), Address: "original.invalid:443"}
	if err := db.UpsertPairedPeer(ctx, rec); err != nil {
		t.Fatal(err)
	}
	s := NewServer(Identity{}, "local", db, nil)
	var changes int
	s.SetOnPeerUpdated(func() { changes++ })
	for _, body := range []string{`{"endpoints":[{"addr":"late.invalid:443"}]}`, `{"endpoints":[]}`} {
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/peer/v1/device/endpoints", strings.NewReader(body))
		req.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{cert}}
		w := httptest.NewRecorder()
		s.requirePeer(func(w http.ResponseWriter, r *http.Request) {
			rec.RemoteEndpoints = []storage.PeerEndpoint{{Addr: "new.invalid:443"}}
			if err := db.ResetPeerSessionOnPair(ctx, rec); err != nil {
				t.Fatal(err)
			}
			s.handleSetPeerEndpoints(w, r)
		})(w, req)
		got, err := db.GetPairedPeer(ctx, rec.NodeID)
		if err != nil || got.Address != "new.invalid:443" || w.Code < 400 || changes != 0 {
			t.Fatalf("stale request committed: status=%d notices=%d err=%v", w.Code, changes, err)
		}
	}
}

// TestManualNameAfterPairing reuses an explicitly typed hostname with no DNS-SD observation.
func TestManualNameAfterPairing(t *testing.T) {
	ctx := t.Context()
	a := newStreamNode(t, ctx, "first", "10.0.1.1")
	b := newStreamNode(t, ctx, "second", "10.0.1.2")
	var calls atomic.Int32
	netProbeMu.Lock()
	old := systemLookupIPFn
	systemLookupIPFn = func(_ context.Context, host string) ([]net.IP, error) {
		if host != "typed.local" {
			return nil, net.ErrClosed
		}
		calls.Add(1)
		return []net.IP{net.IPv4(127, 0, 0, 1)}, nil
	}
	netProbeMu.Unlock()
	defer func() { netProbeMu.Lock(); systemLookupIPFn = old; netProbeMu.Unlock() }()
	_, port, err := net.SplitHostPort(b.srv.Addr())
	if err != nil {
		t.Fatal(err)
	}
	addr := net.JoinHostPort("typed.local", port)
	inv, err := b.srv.IssuePairingInvite(time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.srv.PairAndStore(ctx, PairingIntent{Source: "manual", Addresses: []string{addr}}, inv.Code, nil); err != nil {
		t.Fatal(err)
	}
	rec, err := a.db.GetPairedPeer(ctx, b.id.NodeID)
	if err != nil || rec.EndpointTier(addr) != 1 || len(rec.ManualAddresses) != 1 {
		t.Fatal("manual origin lost", err)
	}
	if _, err := PingPeer(ctx, a.id, rec); err != nil || calls.Load() != 2 {
		t.Fatal("unable to reconnect through the chosen host", err)
	}
	cleared, err := a.db.SetPeerManualAddresses(ctx, b.id.NodeID, nil)
	if err != nil || len(PeerCandidates(cleared)) != 0 {
		t.Fatal("removed manual name reappeared as automatic", err)
	}
	// Preview adds identity constraints without changing how the address was supplied.
	preview, err := PreviewPairing(ctx, a.id, PairingIntent{Source: "manual", Addresses: []string{addr}}, nil)
	if err != nil || preview.MyGoNodeID == "" {
		t.Fatal("manual preview failed", err)
	}
	inv, err = b.srv.IssuePairingInvite(time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	paired, err := a.srv.PairAndStore(ctx, preview, inv.Code, nil)
	if err != nil || paired.EndpointTier(addr) != 1 {
		t.Fatal("preview dropped the typed address", err)
	}
}

// TestRemoteWithdrawal sends explicit and omitted snapshots through pinned HTTP.
func TestRemoteWithdrawal(t *testing.T) {
	ctx := t.Context()
	a := newStreamNode(t, ctx, "origin", "10.0.1.1")
	b := newStreamNode(t, ctx, "target", "10.0.1.2")
	caller := storage.PairedPeer{NodeID: a.id.NodeID, CertSHA256: a.id.CertSHA256, ManualAddresses: []string{"keep.invalid:443"}, RemoteEndpoints: []storage.PeerEndpoint{{Addr: "lan.invalid:443", Source: storage.EndpointSourceLANDiscovery}}}
	if err := b.db.UpsertPairedPeer(ctx, caller); err != nil {
		t.Fatal(err)
	}
	target := storage.PairedPeer{NodeID: b.id.NodeID, CertSHA256: b.id.CertSHA256, Address: b.srv.Addr()}
	var changes atomic.Int32
	b.srv.SetOnPeerUpdated(func() { changes.Add(1) })
	announce := func(list []AdvertisedEndpoint) {
		t.Helper()
		if _, _, err := AnnounceEndpointsWithPath(ctx, a.id, target, list); err != nil {
			t.Fatal(err)
		}
	}
	announce([]AdvertisedEndpoint{{Addr: "initial.invalid:443"}})
	before := changes.Load()
	cli := NewPinnedHTTPClient(a.id, b.id.CertSHA256, 3*time.Second)
	defer cli.CloseIdleConnections()
	for _, data := range []string{`{}`, `{"endpoints":null}`, `{"endpoints":[{"addr":"198.18.0.1:443"}]}`} {
		resp, err := cli.Post("https://"+target.Address+"/peer/v1/device/endpoints", "application/json", strings.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		got, err := b.db.GetPairedPeer(ctx, caller.NodeID)
		if err != nil || len(got.RemoteEndpoints) != 2 || changes.Load() != before {
			t.Fatal("unknown snapshot withdrew an endpoint", err)
		}
	}
	announce([]AdvertisedEndpoint{})
	announce([]AdvertisedEndpoint{})
	got, err := b.db.GetPairedPeer(ctx, caller.NodeID)
	if err != nil || len(got.RemoteEndpoints) != 1 || got.RemoteEndpoints[0].Source != storage.EndpointSourceLANDiscovery || len(got.ManualAddresses) != 1 || changes.Load() != before+1 {
		t.Fatal("withdrawal lost independent owners or failed to converge", err)
	}
}
