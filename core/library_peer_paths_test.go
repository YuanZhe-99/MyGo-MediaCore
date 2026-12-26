package core

import (
	"io"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// TestBrowseAndSyncScopedPaths requires both read paths to honor a scoped-only pairing.
func TestBrowseAndSyncScopedPaths(t *testing.T) {
	var hits atomic.Int32
	n, rec := faultPeer(t, func(w http.ResponseWriter, r *http.Request) {
		// The node's startup name announcement is independent of these two reads.
		if r.URL.Path == "/peer/v1/metadata/browse" || r.URL.Path == "/peer/v1/sync/libraries" {
			hits.Add(1)
		}
		io.WriteString(w, `{}`)
	})
	ctx := t.Context()
	rec.RemoteEndpoints = []storage.PeerEndpoint{{Addr: rec.Address, NetworkID: "scoped"}}
	if err := n.store.UpsertPairedPeer(ctx, rec); err != nil {
		t.Fatal(err)
	}
	if _, err := n.LibraryFacets(ctx, rec.NodeID, "", "tag", ""); err == nil {
		t.Fatal("browse bypassed scope")
	}
	if _, err := n.ListRemotePeerLibraries(ctx, rec.NodeID); err == nil || hits.Load() != 0 {
		t.Fatalf("sync bypassed scope, requests %d, error %v", hits.Load(), err)
	}
	if _, err := n.store.SetPeerManualAddresses(ctx, rec.NodeID, []string{rec.Address}); err != nil {
		t.Fatal(err)
	}
	if _, err := n.LibraryFacets(ctx, rec.NodeID, "", "tag", ""); err != nil {
		t.Fatal(err)
	}
	if _, err := n.ListRemotePeerLibraries(ctx, rec.NodeID); err != nil || hits.Load() != 2 {
		t.Fatalf("manual path: %v", err)
	}
}
