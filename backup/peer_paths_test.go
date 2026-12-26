package backup

import (
	"crypto/tls"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// TestBackupScopedUpload exercises resumed PUT and an ambiguous commit across two pinned routes.
func TestBackupScopedUpload(t *testing.T) {
	id, err := peer.LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	var uploads, commits atomic.Int32
	serve := func() string {
		s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.Method {
			case http.MethodHead:
				w.Header().Set(domain.Header("Offset"), "2")
			case http.MethodPut:
				uploads.Add(1)
				b, _ := io.ReadAll(r.Body)
				if string(b) != "cd" || r.Header.Get(domain.Header("Offset")) != "2" {
					t.Error("wrong resumed body")
				}
			case http.MethodPost:
				commits.Add(1)
				panic(http.ErrAbortHandler)
			}
		}))
		s.TLS = &tls.Config{Certificates: []tls.Certificate{id.Certificate}, ClientAuth: tls.RequireAnyClientCert}
		s.StartTLS()
		t.Cleanup(s.Close)
		return s.Listener.Addr().String()
	}
	a, b := serve(), serve()
	rec := storage.PairedPeer{CertSHA256: id.CertSHA256, ManualAddresses: []string{a, b}}
	cli, addr, err := backupClient(id, rec, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	defer cli.CloseIdleConnections()
	path := filepath.Join(t.TempDir(), "source")
	if err := os.WriteFile(path, []byte("abcd"), 0600); err != nil {
		t.Fatal(err)
	}
	_, _, err = uploadAndCommit(t.Context(), cli, addr, "", "unit", path, 0, commitRequest{ExpectedSize: 4})
	if err == nil || uploads.Load() != 1 || commits.Load() != 1 {
		t.Fatal("ambiguous submission was repeated")
	}
}

// TestUserdataScope blocks address-only fallback when the matching network is unavailable.
func TestUserdataScope(t *testing.T) {
	ctx := t.Context()
	id, err := peer.LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	st, err := storage.Open(ctx, t.TempDir(), id.NodeID, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	var hits atomic.Int32
	s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { hits.Add(1); io.WriteString(w, `{"ops":[]}`) }))
	defer s.Close()
	addr := s.Listener.Addr().String()
	rec := storage.PairedPeer{NodeID: identity.NewNodeID(), Address: addr, CertSHA256: peer.CertFingerprintHex(s.Certificate().Raw), RemoteEndpoints: []storage.PeerEndpoint{{Addr: addr, NetworkID: "scoped"}}}
	if err := st.UpsertPairedPeer(ctx, rec); err != nil {
		t.Fatal(err)
	}
	if _, err := SyncUserdataFromPeer(ctx, st, id, rec); err == nil || hits.Load() != 0 {
		t.Fatal("scoped address was dialed directly")
	}
	rec.ManualAddresses = []string{addr}
	if _, err := SyncUserdataFromPeer(ctx, st, id, rec); err != nil || hits.Load() != 1 {
		t.Fatalf("manual path: %v", err)
	}
}

// TestUserdataPushNeedsAcknowledgement checks that a failed or incomplete reply leaves the cursor retryable.
func TestUserdataPushNeedsAcknowledgement(t *testing.T) {
	ctx := t.Context()
	id, err := peer.LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	st, err := storage.Open(ctx, t.TempDir(), id.NodeID, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if _, err := st.CreateLibrary(ctx, storage.Library{Name: "Shared", Roots: []string{t.TempDir()}}); err != nil {
		t.Fatal(err)
	}
	var hits atomic.Int32
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Error("unexpected method")
		}
		switch hits.Add(1) {
		case 1:
			w.WriteHeader(http.StatusServiceUnavailable)
		case 2:
			io.WriteString(w, `{}`)
		default:
			io.WriteString(w, `{"applied":1}`)
		}
	})
	a, b := httptest.NewTLSServer(handler), httptest.NewTLSServer(handler)
	defer a.Close()
	defer b.Close()
	rec := storage.PairedPeer{NodeID: identity.NewNodeID(), CertSHA256: peer.CertFingerprintHex(a.Certificate().Raw), ManualAddresses: []string{a.Listener.Addr().String(), b.Listener.Addr().String()}}
	if err := st.UpsertPairedPeer(ctx, rec); err != nil {
		t.Fatal(err)
	}
	if _, err := st.CreateCustomList(ctx, "Shared list"); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 3; i++ {
		_, err := PushUserdataToPeer(ctx, st, id, rec)
		if (err == nil) != (i == 3) || int(hits.Load()) != i {
			t.Fatalf("attempt %d, calls %d, error %v", i, hits.Load(), err)
		}
		cursor, err := st.UserdataPeerCursorState(ctx, rec.NodeID)
		if err != nil || (cursor.LastPushSeq > 0) != (i == 3) {
			t.Fatal("bad acknowledgement advanced the cursor")
		}
	}
}
