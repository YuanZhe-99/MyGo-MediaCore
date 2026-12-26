package peer

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/YuanZhe-99/MyGo-Network/bridge"
)

// TestManifestSingleProjection verifies the primary address and full advertisement use one observation.
func TestManifestSingleProjection(t *testing.T) {
	ctx := t.Context()
	id := identity.NewNodeID()
	st, err := storage.Open(ctx, t.TempDir(), id, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	caller := storage.PairedPeer{NodeID: identity.NewNodeID(), CertSHA256: string(id)}
	if err = st.UpsertPairedPeer(ctx, caller); err != nil {
		t.Fatal(err)
	}
	s := NewServer(Identity{NodeID: id}, "node", st, nil)
	if err = s.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer s.Stop(ctx)
	reads := 0
	s.SetBridgeStatusFunc(func() *bridge.Status { reads++; return nil })
	req := httptest.NewRequestWithContext(WithCallerContext(ctx, caller), http.MethodGet, "/peer/v1/catalog/manifest", nil)
	w := httptest.NewRecorder()
	s.handleCatalogManifest(w, req)
	if w.Code != 200 || reads != 1 {
		t.Fatalf("status=%d provider reads=%d", w.Code, reads)
	}
}
