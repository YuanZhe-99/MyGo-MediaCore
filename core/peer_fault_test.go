package core

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// faultPeer installs a pinned loopback handler without starting pairing sync.
func faultPeer(t *testing.T, h http.HandlerFunc) (*Node, storage.PairedPeer) {
	t.Helper()
	return faultPeerWithID(t, identity.NewNodeID(), h)
}

// faultPeerWithID lets catalog handlers return the expected node identity.
func faultPeerWithID(t *testing.T, id identity.NodeID, h http.HandlerFunc) (*Node, storage.PairedPeer) {
	t.Helper()
	n, err := Open(t.Context(), t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { n.Close() })
	srv := httptest.NewUnstartedServer(h)
	srv.TLS = &tls.Config{MinVersion: tls.VersionTLS13, ClientAuth: tls.RequireAnyClientCert}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	rec := storage.PairedPeer{NodeID: id, Address: srv.Listener.Addr().String(), CertSHA256: peer.CertFingerprintHex(srv.Certificate().Raw)}
	if err := n.store.UpsertPairedPeer(t.Context(), rec); err != nil {
		t.Fatal(err)
	}
	return n, rec
}

// TestDeniedPeerPreservesData exercises both automatic cleanup entry points.
func TestDeniedPeerPreservesData(t *testing.T) {
	ctx := t.Context()
	var mode atomic.Int32
	var confirmed atomic.Int32
	n, rec := faultPeer(t, func(w http.ResponseWriter, r *http.Request) {
		switch mode.Load() {
		case 0:
			http.Error(w, "forbidden", http.StatusForbidden)
		case 1:
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
		case 2:
			http.Error(w, `{"error":"peer_revoked"}`, http.StatusForbidden)
		default:
			confirmed.Add(1)
			w.WriteHeader(http.StatusForbidden)
			w.Write([]byte(`{"error":"peer_revoked","confirmed":true}`))
		}
	})
	var notices atomic.Int32
	n.SetPeerRevokedNotifier(func(identity.NodeID, string) { notices.Add(1) })
	root := t.TempDir()
	lib, err := n.CreateLibrary(ctx, CreateLibraryInput{Name: "Local", Roots: []string{root}})
	if err != nil {
		t.Fatal(err)
	}
	f := seedCoreVideoFile(t, ctx, n, lib.LibraryID, root, "sample.mkv", []byte("sample"))
	f.FileRole = identity.FileRoleOfflineCache
	f.OriginNodeID = rec.NodeID
	if _, err := n.store.AddMediaFile(ctx, f); err != nil {
		t.Fatal(err)
	}
	mid, eid := identity.NewLocalMediaID(), identity.NewEditionID()
	if _, err := n.store.ApplyPeerUserdataOps(ctx, rec.NodeID, []storage.UserdataOp{
		{Seq: 1, EntityKind: "favorite", EntityID: string(mid), OpJSON: `{"favored":true}`, DeviceID: rec.NodeID, LogicalRev: 1, CreatedAt: 100},
		{Seq: 2, EntityKind: "edition_progress", EntityID: string(eid), OpJSON: `{"mediaId":"` + string(mid) + `","positionMs":2000,"durationMs":100000}`, DeviceID: rec.NodeID, LogicalRev: 2, CreatedAt: 101},
	}); err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		mode.Store(int32(i))
		for _, call := range []func(context.Context, identity.NodeID) (int, error){n.ProbePeer, n.SyncPeer} {
			if _, err := call(ctx, rec.NodeID); err == nil || errors.Is(err, peer.ErrPeerRevoked) {
				t.Fatalf("mode %d: %v", i, err)
			} else if i == 0 && !errors.Is(err, peer.ErrPeerForbidden) {
				t.Fatalf("ordinary denial lost its error class: %v", err)
			}
			if _, err := n.store.GetPairedPeer(ctx, rec.NodeID); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(filepath.Join(root, f.RelPath)); err != nil {
				t.Fatal(err)
			}
			if _, err := n.store.GetMediaFile(ctx, f.FileID); err != nil {
				t.Fatal(err)
			}
			if fav, err := n.store.GetFavorite(ctx, mid); err != nil || !fav.Favored {
				t.Fatalf("favorite: %+v %v", fav, err)
			}
			if p, err := n.store.GetEditionProgress(ctx, eid); err != nil || p.PositionMs != 2000 {
				t.Fatalf("progress: %+v %v", p, err)
			}
			if notices.Load() != 0 {
				t.Fatal("unexpected removal notice")
			}
		}
	}
	mode.Store(3)
	if _, err := n.ProbePeer(ctx, rec.NodeID); !errors.Is(err, peer.ErrPeerRevoked) {
		t.Fatalf("confirmed removal: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, f.RelPath)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("offline file survived confirmed removal: %v", err)
	}
	if _, err := n.ProbePeer(ctx, rec.NodeID); err == nil || notices.Load() != 1 || confirmed.Load() != 2 {
		t.Fatalf("repeat probe: %v, notices %d, confirmations %d", err, notices.Load(), confirmed.Load())
	}
}

// TestDelayedRevocationAfterPair covers same-pin resets in the same second.
func TestDelayedRevocationAfterPair(t *testing.T) {
	started, release := make(chan struct{}, 1), make(chan struct{})
	n, rec := faultPeer(t, func(w http.ResponseWriter, r *http.Request) {
		select {
		case started <- struct{}{}:
		default:
		}
		select {
		case <-release:
		case <-t.Context().Done():
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		json.NewEncoder(w).Encode(map[string]any{"error": "peer_revoked", "confirmed": true})
	})
	// Time the probe and re-pair barrier independently of database creation.
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := n.ProbePeer(ctx, rec.NodeID); done <- err }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	rec.DisplayName = "new"
	if err := n.store.ResetPeerSessionOnPair(ctx, rec); err != nil {
		t.Fatal(err)
	}
	close(release)
	if err := <-done; err == nil || errors.Is(err, peer.ErrPeerRevoked) {
		t.Fatalf("stale result: %v", err)
	}
	if fresh, err := n.store.GetPairedPeer(ctx, rec.NodeID); err != nil || fresh.DisplayName != "new" {
		t.Fatalf("replacement: %+v %v", fresh, err)
	}
}
