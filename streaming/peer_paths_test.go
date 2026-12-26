package streaming

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/resolver"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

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
