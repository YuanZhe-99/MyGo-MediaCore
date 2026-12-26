package core

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// queuedContext signals when a caller has registered to wait for a round.
type queuedContext struct {
	context.Context
	once    sync.Once
	waiting chan struct{}
}

// Done marks entry to the queue select without depending on wall-clock timing.
func (c *queuedContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}

// TestCatalogRoundCoalesces blocks an old snapshot while multiple callers
// request a newer permission generation. Only one trailing pass may run.
func TestCatalogRoundCoalesces(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	id := identity.NewNodeID()
	libs := []identity.LibraryID{identity.NewLibraryID()}
	var manifests atomic.Int64
	started, release := make(chan struct{}), make(chan struct{})
	n, _ := faultPeerWithID(t, id, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(peer.HeaderDisplayName(), "remote")
		switch r.URL.Path {
		case "/peer/v1/catalog/manifest":
			rev := manifests.Add(1)
			json.NewEncoder(w).Encode(peer.CatalogManifestResponse{NodeID: id, AllowedLibraries: libs, HeadSeq: rev, PermVersion: rev, SnapshotHash: peer.CatalogSnapshotHash(nil)})
		case "/peer/v1/catalog/snapshot":
			rev := manifests.Load()
			if rev == 1 {
				close(started)
				select {
				case <-release:
				case <-ctx.Done():
					return
				}
			}
			json.NewEncoder(w).Encode(peer.CatalogSnapshotResponse{NodeID: id, AllowedLibraries: libs, HeadSeq: rev, PermVersion: rev, SnapshotHash: peer.CatalogSnapshotHash(nil)})
		default:
			http.NotFound(w, r)
		}
	})
	results := make(chan error, 6)
	run := func(ctx context.Context) { _, err := n.SyncPeer(ctx, id); results <- err }
	go run(ctx)
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for range 5 {
		waiter := &queuedContext{Context: ctx, waiting: make(chan struct{})}
		go run(waiter)
		select {
		case <-waiter.waiting:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if manifests.Load() != 1 {
		t.Fatal("overlapping requests")
	}
	close(release)
	for range 6 {
		select {
		case err := <-results:
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	cursor, err := n.store.GetPeerSyncCursor(ctx, id)
	if err != nil || manifests.Load() != 2 || cursor.LastSeq != 2 || cursor.PermVersion != 2 {
		t.Fatalf("requests %d cursor %+v error %v", manifests.Load(), cursor, err)
	}
}

// TestCatalogRejectsStaleSnapshot verifies both cursor and pairing fences.
func TestCatalogRejectsStaleSnapshot(t *testing.T) {
	ctx := t.Context()
	id := identity.NewNodeID()
	libs := []identity.LibraryID{identity.NewLibraryID()}
	manifest := peer.CatalogManifestResponse{NodeID: id, HeadSeq: 2, PermVersion: 2, AllowedLibraries: libs, SnapshotHash: peer.CatalogSnapshotHash(nil)}
	var mismatch atomic.Bool
	n, rec := faultPeerWithID(t, id, func(w http.ResponseWriter, r *http.Request) {
		page := peer.CatalogSnapshotResponse{NodeID: id, HeadSeq: 2, PermVersion: 2, AllowedLibraries: libs, SnapshotHash: manifest.SnapshotHash}
		if mismatch.Load() {
			page.PermVersion++
		}
		json.NewEncoder(w).Encode(page)
	})
	_, session, err := n.store.BeginPeerSession(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	reject := func(seq int64) {
		t.Helper()
		if _, err := n.syncPeerFullSnapshot(ctx, rec, manifest, session); err == nil {
			t.Fatal("accepted stale snapshot")
		}
		cursor, err := n.store.GetPeerSyncCursor(ctx, id)
		if err != nil || cursor.LastSeq != seq {
			t.Fatalf("cursor %+v, want %d, err %v", cursor, seq, err)
		}
	}
	mismatch.Store(true)
	reject(0)
	mismatch.Store(false)
	if _, err := n.store.ApplyPeerCatalogBatchWithCursor(ctx, id, []storage.CatalogEntry{}, 3, 3, libs, "", true); err != nil {
		t.Fatal(err)
	}
	reject(3)
	if err := n.store.ResetPeerSessionOnPair(ctx, rec); err != nil {
		t.Fatal(err)
	}
	reject(0)
}
