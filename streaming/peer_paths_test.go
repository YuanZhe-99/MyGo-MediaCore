package streaming

import (
	"context"
	"crypto/tls"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/resolver"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// TestRangeIdentity rejects a changed representation or incorrect byte interval before delivery.
func TestRangeIdentity(t *testing.T) {
	local, err := peer.LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	_, rec, _ := newMockMTLSPeer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(domain.Header("SHA256"), "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
		switch r.Header.Get("Range") {
		case "bytes=0-2":
			w.Header().Set("Content-Range", "bytes 0-2/12")
		case "bytes=3-5":
			w.Header().Set("Content-Range", "bytes 4-6/12")
		case "bytes=6-8":
			w.Header().Set("Content-Range", "bytes 6-8/14")
		case "bytes=9-":
			w.Header().Set("Content-Range", "bytes 9-11/12")
			w.Header().Set(domain.Header("SHA256"), "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
		default:
			w.WriteHeader(200)
			_, _ = io.WriteString(w, "abc")
			return
		}
		w.WriteHeader(206)
		_, _ = io.WriteString(w, "abc")
	})
	m := NewManager(local)
	defer m.Close()
	tid := m.Issue(Ticket{Peer: rec, FileID: identity.NewFileID(), Mode: resolver.ModeDirectPlay}, 0)
	for i, rng := range []string{"0-2", "3-5", "6-8", "9-", "1-"} {
		r := httptest.NewRequest(http.MethodGet, "/stream/"+tid, nil)
		r.SetPathValue("ticketID", tid)
		r.Header.Set("Range", "bytes="+rng)
		w := httptest.NewRecorder()
		m.ServeHTTP(w, r)
		if i == 0 && w.Code != 206 || i != 0 && (w.Code != 502 || w.Body.String() == "abc") {
			t.Errorf("unexpected response for %s: %d", rng, w.Code)
		}
	}
}

// TestDirectPlayRecovery exercises two paths to one pinned peer. Only a fresh
// request may follow a partial response. A denial must never trigger another try.
func TestDirectPlayRecovery(t *testing.T) {
	for _, fault := range []string{"no headers", "no first byte", "partial", "denied"} {
		t.Run(fault, func(t *testing.T) {
			var primary, backup atomic.Int32
			remote, rec, _ := newMockMTLSPeer(t, func(w http.ResponseWriter, r *http.Request) {
				primary.Add(1)
				switch fault {
				case "denied":
					w.WriteHeader(http.StatusForbidden)
					return
				case "no headers":
				case "no first byte", "partial":
					w.Header().Set("Content-Length", "6")
					w.Header().Set("Content-Range", "bytes 1-6/7")
					w.WriteHeader(http.StatusPartialContent)
					if fault == "partial" {
						_, _ = io.WriteString(w, "ab")
					}
					w.(http.Flusher).Flush()
				}
				<-r.Context().Done()
			})
			other := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				backup.Add(1)
				if r.Method != http.MethodGet || r.Header.Get("Range") != "bytes=1-6" || len(r.TLS.PeerCertificates) == 0 {
					t.Error("lost request range or client certificate")
				}
				w.Header().Set("Content-Range", "bytes 1-6/7")
				w.WriteHeader(http.StatusPartialContent)
				_, _ = io.WriteString(w, "ABCDEF")
			}))
			other.TLS = &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{remote.Certificate}, ClientAuth: tls.RequireAnyClientCert}
			other.StartTLS()
			defer other.Close()
			rec.ManualAddresses = []string{rec.Address, other.Listener.Addr().String()}
			local, err := peer.LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
			if err != nil {
				t.Fatal(err)
			}
			mgr := NewManager(local)
			defer mgr.Close()
			mgr.bodyIdleTimeout = 150 * time.Millisecond
			server := newLocalStreamServer(t, mgr)
			client := server.Client()
			client.Timeout = 3 * time.Second
			file := identity.NewFileID()
			for i := range 2 {
				ticket := mgr.Issue(Ticket{Peer: rec, FileID: file, Mode: resolver.ModeDirectPlay}, 0)
				req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+"/stream/"+ticket, nil)
				req.Header.Set("Range", "bytes=1-6")
				resp, err := client.Do(req)
				if err != nil {
					t.Fatalf("read %d failed before a response: %T", i, err)
				}
				body, readErr := io.ReadAll(resp.Body)
				resp.Body.Close()
				received, interrupted, denied := mgr.PlaybackProgress(ticket)
				if received != int64(len(body)) || interrupted != (fault == "partial" && i == 0) || denied != (fault == "denied") {
					t.Fatalf("unexpected read progress: %d %t %t", received, interrupted, denied)
				}
				mgr.Revoke(ticket)
				if fault == "denied" {
					if resp.StatusCode != 403 || backup.Load() != 0 {
						t.Fatal("denial retried")
					}
					return
				}
				if fault == "partial" && i == 0 {
					if string(body) != "ab" || readErr == nil || backup.Load() != 0 {
						t.Fatal("partial response spliced or hidden")
					}
					continue
				}
				if resp.StatusCode != 206 || readErr != nil || string(body) != "ABCDEF" || primary.Load() != 1 {
					t.Fatalf("read %d: status=%d, body=%q, err=%v primary=%d backup=%d", i, resp.StatusCode, body, readErr, primary.Load(), backup.Load())
				}
			}
		})
	}
}

// TestStreamRefreshScope checks that a cached connection cannot bypass a network change or removal.
func TestStreamRefreshScope(t *testing.T) {
	local, err := peer.LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	_, rec, _ := newMockMTLSPeer(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Method != http.MethodHead || r.Header.Get("Range") != "bytes=1-2" {
			t.Error("lost range probe")
		}
		w.WriteHeader(206)
	})
	m := NewManager(local)
	defer m.Close()
	live := rec
	m.SetPeerLookup(func(context.Context, identity.NodeID) (storage.PairedPeer, bool) { return live, true })
	ticket := m.Issue(Ticket{Mode: resolver.ModeDirectPlay, Peer: rec, FileID: identity.NewFileID()}, 0)
	check := func(want int) {
		t.Helper()
		r := httptest.NewRequest(http.MethodHead, "/stream/"+ticket, nil)
		r.SetPathValue("ticketID", ticket)
		r.Header.Set("Range", "bytes=1-2")
		w := httptest.NewRecorder()
		m.ServeHTTP(w, r)
		if w.Code != want {
			t.Fatalf("status %d, want %d", w.Code, want)
		}
	}
	check(206)
	live.RemoteEndpoints = []storage.PeerEndpoint{{Addr: rec.Address, NetworkID: "scoped"}}
	check(502)
	live = rec
	live.Address = ""
	check(502)
	live = rec
	live.CertSHA256 = local.CertSHA256
	check(401)
	m.SetPeerLookup(func(context.Context, identity.NodeID) (storage.PairedPeer, bool) { return storage.PairedPeer{}, false })
	check(401)
	if calls.Load() != 1 {
		t.Fatal("stale route was reused")
	}
}

// TestStreamScopedCallback preserves same-address network changes and ignores repeated range requests.
func TestStreamScopedCallback(t *testing.T) {
	m := NewManager(peer.Identity{})
	defer m.Close()
	p := storage.PairedPeer{NodeID: identity.NewNodeID(), Address: "example.invalid:443"}
	tid := m.Issue(Ticket{Peer: p}, 0)
	m.SetOnPeerAddrMatched(func(context.Context, identity.NodeID, string) { t.Fatal("scope lost") })
	calls := 0
	m.SetOnPeerEndpointMatched(func(_ context.Context, id identity.NodeID, ep storage.PeerEndpoint) {
		if id != p.NodeID || ep.NetworkID != "mesh" {
			t.Fatal("wrong route")
		}
		calls++
	})
	for range 2 {
		m.recordMatchedTicketAddr(t.Context(), tid, p.NodeID, storage.PeerEndpoint{Addr: p.Address, NetworkID: "mesh"})
	}
	if calls != 1 {
		t.Fatalf("notifications %d", calls)
	}
}

// TestStreamManagerChange retires the previous pool even with identical peer paths.
func TestStreamManagerChange(t *testing.T) {
	m := NewManager(peer.Identity{})
	defer m.Close()
	first, second := peer.NewNetworkManager(peer.NetworkConfig{}), peer.NewNetworkManager(peer.NetworkConfig{})
	defer first.Close()
	defer second.Close()
	active := first
	m.SetNetworkManagerLookup(func() *peer.NetworkManager { return active })
	rec := storage.PairedPeer{NodeID: identity.NewNodeID(), Address: "example.invalid:443"}
	a := m.clientForPeer(t.Context(), rec)
	if a == nil || m.clientForPeer(t.Context(), rec) != a {
		t.Fatal("stable pool was lost")
	}
	active = second
	if m.clientForPeer(t.Context(), rec) == a {
		t.Fatal("manager replacement reused the previous pool")
	}
}
