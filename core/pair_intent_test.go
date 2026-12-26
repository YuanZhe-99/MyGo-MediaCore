package core

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/url"
	"sync/atomic"
	"testing"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
)

// TestCatalogRetryUsesCurrentIdentity checks an explicit retry after a pinned 503.
// A server-side error must not trigger a route sweep or a redundant ping.
func TestCatalogRetryUsesCurrentIdentity(t *testing.T) {
	ctx := t.Context()
	current := string(identity.NewNodeID())[:16]
	var manifests, pings atomic.Int32
	var node atomic.Pointer[Node]
	id := identity.NewNodeID()
	n, rec := faultPeerWithID(t, id, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/peer/v1/catalog/manifest":
			if manifests.Add(1) == 1 {
				local := node.Load()
				local.mu.Lock()
				local.cfg.MyGoNodeID = current
				local.mu.Unlock()
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
		case "/peer/v1/ping":
			pings.Add(1)
		default:
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.Header.Get(peer.HeaderMyGoNodeID()) != current {
			t.Error("request used stale device identity")
		}
		w.Header().Set(peer.HeaderDisplayName(), "remote")
		_ = json.NewEncoder(w).Encode(peer.CatalogManifestResponse{NodeID: id, SnapshotHash: peer.CatalogSnapshotHash(nil)})
	})
	node.Store(n)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	unused := l.Addr().String()
	_ = l.Close()
	if _, err := n.store.SetPeerManualAddresses(ctx, rec.NodeID, []string{rec.Address, unused}); err != nil {
		t.Fatal(err)
	}
	if _, err = n.SyncPeer(ctx, rec.NodeID); err == nil || pings.Load() != 0 || manifests.Load() != 1 {
		t.Fatalf("unexpected recovery from 503: %v", err)
	}
	if _, err = n.SyncPeer(ctx, rec.NodeID); err != nil {
		t.Fatal(err)
	}
	if pings.Load() != 0 || manifests.Load() != 2 {
		t.Fatalf("pings %d, manifests %d", pings.Load(), manifests.Load())
	}
}

// TestHiddenPeerMaintenance stops before storage access without interrupting a leased transfer.
func TestHiddenPeerMaintenance(t *testing.T) {
	n := &Node{bgCtx: t.Context()}
	task, finish, ok := n.BeginNetworkTask(t.Context(), "transfer")
	defer finish()
	n.SetForeground(false)
	n.SyncCycle(t.Context())
	if _, err := n.SyncAllPeers(t.Context()); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := n.ProbePeer(t.Context(), identity.NewNodeID()); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if !ok || task.Err() != nil {
		t.Fatal("interrupted transfer")
	}
}

// TestInvitationChecksTargetBeforeReset preserves both sessions and the unused invitation on mismatch.
func TestInvitationChecksTargetBeforeReset(t *testing.T) {
	ctx := t.Context()
	open := func() *Node {
		n, err := Open(ctx, t.TempDir(), nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = n.Close() })
		return n
	}
	a, b := open(), open()
	if err := a.SetRemoteAccess(ctx, true, "127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	pairTwoCoreNodes(t, ctx, a, b)
	inv, err := a.CreatePairingInvite(ctx)
	if err != nil {
		t.Fatal(err)
	}
	check := func(local, remote *Node) func() {
		id := remote.Config().NodeID
		old, err := local.Store().GetPairedPeer(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		return func() {
			cur, err := local.Store().GetPairedPeer(ctx, id)
			if err != nil || old.GrantedPermVersion != cur.GrantedPermVersion || !old.PairedAt.Equal(cur.PairedAt) {
				t.Fatalf("session changed: %v", err)
			}
		}
	}
	verifyA, verifyB := check(a, b), check(b, a)
	for key, val := range map[string]string{"node": string(identity.NewNodeID()), "mg": string(identity.NewNodeID())[:16]} {
		u, err := url.Parse(inv.URI)
		if err != nil {
			t.Fatal(err)
		}
		q := u.Query()
		q.Set(key, val)
		u.RawQuery = q.Encode()
		if _, err := b.PairWithPeer(ctx, u.String(), "", ""); !errors.Is(err, peer.ErrPairIdentityMismatch) {
			t.Fatalf("unexpected result for %s: %v", key, err)
		}
		verifyA()
		verifyB()
	}
	if _, err := b.PairWithPeer(ctx, inv.URI, "", ""); err != nil {
		t.Fatal(err)
	}
}
