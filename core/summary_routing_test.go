package core

import (
	"crypto/tls"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// summaryRequest separates the startup name announcement from summary traffic.
func summaryRequest(t *testing.T, w http.ResponseWriter, r *http.Request) bool {
	t.Helper()
	if r.Method == http.MethodPost && r.URL.Path == "/peer/v1/device/name" {
		w.WriteHeader(http.StatusNoContent)
		return false
	}
	if r.Method != http.MethodPost || r.URL.Path != "/peer/v1/metadata/summaries" {
		t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusNotFound)
		return false
	}
	return true
}

// TestSummaryBatchLimit checks the server limit and ignores unsolicited labels.
func TestSummaryBatchLimit(t *testing.T) {
	ctx := t.Context()
	extra := identity.NewLocalMediaID()
	var calls atomic.Int32
	n, p := faultPeer(t, func(w http.ResponseWriter, r *http.Request) {
		if !summaryRequest(t, w, r) {
			return
		}
		calls.Add(1)
		var body struct {
			MediaIDs []identity.MediaID `json:"mediaIds"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
			return
		}
		if len(body.MediaIDs) > 100 {
			t.Error("oversized summary request")
		}
		sums := []peer.RemoteSummary{{MediaID: extra, Title: "unsolicited"}}
		for _, id := range body.MediaIDs {
			sums = append(sums, peer.RemoteSummary{MediaID: id, Title: "resolved"})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"summaries": sums})
	})
	if err := n.store.SetPeerOnline(ctx, p.NodeID, true); err != nil {
		t.Fatal(err)
	}
	ids := make([]identity.MediaID, 101)
	for i := range ids {
		ids[i] = identity.NewLocalMediaID()
	}
	labels := n.ResolveWorkLabels(ctx, ids)
	if calls.Load() != 2 || len(labels) != len(ids) || labels[extra].Title != "" {
		t.Fatalf("got %d requests and %d labels", calls.Load(), len(labels))
	}
	if _, ok, err := n.store.GetCachedPeerMetadata(ctx, p.NodeID, extra, 0); err != nil || ok {
		t.Fatalf("unsolicited cache entry = %v, err = %v", ok, err)
	}
}

// TestSummaryRouting checks both callers against overlapping peer catalogs.
func TestSummaryRouting(t *testing.T) {
	for _, mode := range []string{"page", "labels"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			n, err := Open(ctx, t.TempDir(), nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { n.Close() })
			shared, retry, unknown := identity.NewLocalMediaID(), identity.NewLocalMediaID(), identity.NewLocalMediaID()
			ids := []identity.MediaID{shared, retry, unknown, shared}
			var mu sync.Mutex
			counts := make(map[identity.MediaID]int)
			for range 2 {
				remote, err := peer.LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
				if err != nil {
					t.Fatal(err)
				}
				only := identity.NewLocalMediaID()
				ids = append(ids, only)
				srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if !summaryRequest(t, w, r) {
						return
					}
					var body struct {
						MediaIDs []identity.MediaID `json:"mediaIds"`
					}
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
						t.Error(err)
						return
					}
					mu.Lock()
					defer mu.Unlock()
					var sums []peer.RemoteSummary
					for _, id := range body.MediaIDs {
						if id != only && id != shared && id != retry && id != unknown {
							t.Error("request reached a non-owner")
						}
						counts[id]++
						if id == retry && counts[id] == 1 {
							continue
						}
						sums = append(sums, peer.RemoteSummary{NodeID: remote.NodeID, MediaID: id, Title: "resolved", MetadataRevision: 1})
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"summaries": sums})
				}))
				srv.TLS = &tls.Config{MinVersion: tls.VersionTLS13, ClientAuth: tls.RequireAnyClientCert, Certificates: []tls.Certificate{remote.Certificate}}
				srv.StartTLS()
				t.Cleanup(srv.Close)
				p := storage.PairedPeer{NodeID: remote.NodeID, Address: srv.Listener.Addr().String(), CertSHA256: remote.CertSHA256}
				if err := n.store.UpsertPairedPeer(ctx, p); err != nil {
					t.Fatal(err)
				}
				var entries []storage.CatalogEntry
				lib := identity.NewLibraryID()
				for i, id := range []identity.MediaID{shared, retry, only} {
					entries = append(entries, storage.CatalogEntry{NodeID: p.NodeID, LibraryID: lib, MediaID: id, Availability: storage.AvailabilityAvailable, Seq: int64(i + 1)})
				}
				if _, err := n.store.ApplyPeerCatalogBatch(ctx, p.NodeID, entries, false); err != nil {
					t.Fatal(err)
				}
				if err := n.store.SetPeerOnline(ctx, p.NodeID, true); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "labels" {
				labels := n.ResolveWorkLabels(ctx, ids)
				for _, id := range ids {
					if labels[id].Title != "resolved" {
						t.Error("missing label")
					}
				}
			} else {
				rows := []CatalogSummary{{MediaID: shared}, {MediaID: retry}, {MediaID: unknown}, {MediaID: ids[4]}, {MediaID: ids[5]}}
				n.hydrateRemoteSummaries(ctx, ids, rows)
				for _, row := range rows {
					if row.Title != "resolved" {
						t.Error("missing summary")
					}
				}
			}
			mu.Lock()
			defer mu.Unlock()
			for _, id := range ids {
				want := 1
				if id == retry {
					want = 2
				}
				if counts[id] != want {
					t.Errorf("request count = %d, want %d", counts[id], want)
				}
			}
		})
	}
}
