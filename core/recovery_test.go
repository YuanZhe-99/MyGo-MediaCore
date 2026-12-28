package core

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// TestRecoveryPairLifetime rejects both permission and catalog results when a
// fresh pairing uses exactly the same certificate and ID.
func TestRecoveryPairLifetime(t *testing.T) {
	id := identity.NewNodeID()
	started, release := make(chan string, 2), make(chan struct{})
	n, rec := faultPeerWithID(t, id, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/peer/v1/catalog/manifest", "/peer/v1/permissions/me":
			select {
			case started <- r.URL.Path:
			case <-t.Context().Done():
				return
			}
			select {
			case <-release:
			case <-t.Context().Done():
				return
			}
			if r.URL.Path == "/peer/v1/catalog/manifest" {
				_ = json.NewEncoder(w).Encode(peer.CatalogManifestResponse{NodeID: id, DisplayName: "old"})
			} else {
				_ = json.NewEncoder(w).Encode(peer.PeerSelfPermissions{CanSyncUserdata: true})
			}
		default:
			w.WriteHeader(http.StatusNoContent)
		}
	})
	// Keep database initialization outside the network operation deadline.
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	grants, catalog := make(chan error, 1), make(chan error, 1)
	go func() { _, err := n.FetchPeerSelfPermissions(ctx, id); grants <- err }()
	go func() { _, err := n.RefreshPairedCatalogs(ctx); catalog <- err }()
	for range 2 {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("missing outbound request")
		}
	}
	if err := n.RevokePeer(ctx, id); err != nil {
		t.Fatal(err)
	}
	rec.DisplayName = "new"
	if err := n.store.ResetPeerSessionOnPair(ctx, rec); err != nil {
		t.Fatal(err)
	}
	close(release)
	if err := <-grants; err == nil {
		t.Fatal("previous pairing's grants survived replacement")
	}
	if err := <-catalog; !errors.Is(err, context.Canceled) {
		t.Fatalf("previous refresh completed with %v", err)
	}
	if fresh, err := n.store.GetPairedPeer(ctx, id); err != nil || fresh.DisplayName != "new" || n.CatalogRecovery() != (CatalogRecovery{}) {
		t.Fatalf("old session remained visible: %v %+v", err, n.CatalogRecovery())
	}
}

// TestRecoveryDelay checks retry limits and the handshake exception against explicit delays.
func TestRecoveryDelay(t *testing.T) {
	for _, tc := range []struct {
		err            error
		paired         bool
		attempt        int
		delay, minimum time.Duration
	}{
		{&url.Error{Err: peer.ErrCertPinMismatch}, true, 0, 0, 0},
		{peer.ErrPeerForbidden, true, 0, 0, 0},
		{peer.ErrPeerRevoked, false, 0, 0, 0},
		{peer.ErrPeerRevoked, true, 0, 250 * time.Millisecond, 0},
		{peer.ErrPeerRevoked, true, 1, 0, 0},
		{errCatalogAdvanced, true, 0, 150 * time.Millisecond, 0},
		{errCatalogAdvanced, false, 2, 0, 0},
		{context.DeadlineExceeded, false, 0, time.Second, 0},
		{context.DeadlineExceeded, false, 1, 2 * time.Second, 0},
		{context.DeadlineExceeded, false, 2, 0, 0},
		{&peer.HTTPError{StatusCode: 503, RetryAfter: 3 * time.Second}, true, 0, 3 * time.Second, 3 * time.Second},
		{&peer.HTTPError{StatusCode: 503, RetryAfter: time.Minute}, true, 0, 0, time.Minute},
	} {
		if d, m := recoveryDelay(tc.err, tc.paired, tc.attempt); d != tc.delay || m != tc.minimum {
			t.Errorf("%v attempt %d got %s, floor %s", tc.err, tc.attempt, d, m)
		}
	}
}

// TestRecoveryJoinAndRetry checks a real pinned exchange while the remote pairing commits.
func TestRecoveryJoinAndRetry(t *testing.T) {
	id := identity.NewNodeID()
	first, second := make(chan time.Time, 1), make(chan time.Time, 1)
	var attempts atomic.Int32
	n, _ := faultPeerWithID(t, id, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/peer/v1/catalog/manifest" {
			_, _ = w.Write([]byte("{}"))
			return
		}
		switch attempts.Add(1) {
		case 1:
			first <- time.Now()
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		case 2:
			second <- time.Now()
		}
		_ = json.NewEncoder(w).Encode(peer.CatalogManifestResponse{NodeID: id})
	})
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	n.syncNewPeerAsync(id)
	var started time.Time
	select {
	case started = <-first:
	case <-ctx.Done():
		t.Fatal("missing first manifest")
	}
	results := make(chan PeerSyncSummary, 8)
	for range cap(results) {
		go func() {
			sum, _ := n.RefreshPairedCatalogs(ctx)
			results <- sum
		}()
	}
	select {
	case next := <-second:
		if next.Sub(started) < time.Second {
			t.Fatal("manual refresh bypassed Retry-After")
		}
	case <-ctx.Done():
		t.Fatal("missing automatic retry")
	}
	for range cap(results) {
		if sum := <-results; sum.PeersSynced != 1 {
			t.Fatalf("unexpected summary %+v", sum)
		}
	}
	if attempts.Load() != 2 || n.CatalogRecovery().Ready != 1 {
		t.Fatalf("burst created %d attempts", attempts.Load())
	}
}

// TestRecoveryPermissionChange rechecks the authorized manifest when its grants
// change between the initial pairing request and the first snapshot page.
func TestRecoveryPermissionChange(t *testing.T) {
	id := identity.NewNodeID()
	lib := identity.NewLibraryID()
	entries := []storage.CatalogEntry{{NodeID: id, MediaID: identity.NewLocalMediaID(), LibraryID: lib, Availability: storage.AvailabilityAvailable, Seq: 1}}
	libs := []identity.LibraryID{lib}
	hash := peer.CatalogSnapshotHash(entries)
	var manifests, pages atomic.Int64
	n, _ := faultPeerWithID(t, id, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/peer/v1/catalog/manifest":
			_ = json.NewEncoder(w).Encode(peer.CatalogManifestResponse{NodeID: id, AllowedLibraries: libs, Count: 1, HeadSeq: 1, PermVersion: manifests.Add(1), SnapshotHash: hash})
		case "/peer/v1/catalog/snapshot":
			pages.Add(1)
			_ = json.NewEncoder(w).Encode(peer.CatalogSnapshotResponse{NodeID: id, AllowedLibraries: libs, Total: 1, HeadSeq: 1, PermVersion: 2, SnapshotHash: hash, Entries: entries})
		default:
			_, _ = w.Write([]byte("{}"))
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	sum, err := n.RefreshPairedCatalogs(ctx)
	if err != nil || sum.PeersSynced != 1 || sum.EntriesAdded != 1 || manifests.Load() != 2 || pages.Load() != 2 {
		t.Fatalf("expected a fresh manifest and matching page, got %+v %v, %d manifests, %d pages", sum, err, manifests.Load(), pages.Load())
	}
	cursor, err := n.store.GetPeerSyncCursor(ctx, id)
	if err != nil || cursor.PermVersion != 2 || cursor.LastSeq != 1 {
		t.Fatal("did not commit the updated authorized revision", err)
	}
}

// TestLibraryPreview checks cached page publication before any remote metadata request.
func TestLibraryPreview(t *testing.T) {
	ctx := t.Context()
	id := identity.NewLocalMediaID()
	var published atomic.Bool
	n, rec := faultPeer(t, func(w http.ResponseWriter, r *http.Request) {
		if !summaryRequest(t, w, r) {
			return
		}
		if !published.Load() {
			t.Error("metadata requested before local rows were available")
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"summaries": []peer.RemoteSummary{{MediaID: id, Title: "hydrated"}}})
	})
	entry := storage.CatalogEntry{NodeID: rec.NodeID, MediaID: id, LibraryID: identity.NewLibraryID(), Availability: storage.AvailabilityAvailable, Seq: 1}
	if _, err := n.store.ApplyPeerCatalogBatch(ctx, rec.NodeID, []storage.CatalogEntry{entry}, false); err != nil {
		t.Fatal(err)
	}
	if err := n.store.SetPeerOnline(ctx, rec.NodeID, true); err != nil {
		t.Fatal(err)
	}
	var preview CatalogSummaryPage
	page, err := n.QueryLibraryPreview(ctx, LibraryQuery{Page: 1, PageSize: 24}, func(p CatalogSummaryPage) {
		preview = p
		published.Store(true)
	})
	if err != nil || len(preview.Items) != 1 || len(page.Items) != 1 || preview.Items[0].Title == "hydrated" || page.Items[0].Title != "hydrated" {
		t.Fatalf("preview=%+v final=%+v err=%v", preview, page, err)
	}
}
