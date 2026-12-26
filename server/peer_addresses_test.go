package server

import (
	"net"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/YuanZhe-99/MyGo-MediaCore/core"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// TestPeerAddressesRequiresExplicitList rejects ambiguous writes before accessing storage.
func TestPeerAddressesRequiresExplicitList(t *testing.T) {
	for _, input := range []string{`{}`, `{"addresses":null}`, `{"replaceAll":true}`, `{"addresses":[],"manualAddresses":[]}`, `{"manualAddresses":[],"replaceAll":true}`, `{"replaceAll":true,"addresses":[]} {}`} {
		r := httptest.NewRequest("PUT", "/", strings.NewReader(input))
		r.SetPathValue("nodeID", string(identity.NewNodeID()))
		w := httptest.NewRecorder()
		new(Server).handlePeerAddresses(w, r)
		if w.Code != 400 {
			t.Errorf("%s returned %d", input, w.Code)
		}
	}
}

// TestLegacyAddressUpdatePreservesRemotePaths exercises both meanings of an empty array.
func TestLegacyAddressUpdatePreservesRemotePaths(t *testing.T) {
	ctx := t.Context()
	n, err := core.Open(ctx, t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	id := identity.NewNodeID()
	rec := storage.PairedPeer{NodeID: id, DisplayName: "remote", CertSHA256: strings.Repeat(string(id), 2), Address: addr, RemoteEndpoints: []storage.PeerEndpoint{{Addr: addr, Source: storage.EndpointSourcePeerAuto}}}
	if err := n.Store().UpsertPairedPeer(ctx, rec); err != nil {
		t.Fatal(err)
	}
	srv := New(n)
	for index, input := range []string{`{"addresses":[]}`, `{"addresses":[],"replaceAll":true}`} {
		r := httptest.NewRequest("PUT", "/", strings.NewReader(input))
		r.SetPathValue("nodeID", string(id))
		w := httptest.NewRecorder()
		srv.handlePeerAddresses(w, r)
		got, err := n.Store().GetPairedPeer(ctx, id)
		if err != nil || w.Code != 200 || len(got.RemoteEndpoints) != 1-index {
			t.Fatalf("update %d: HTTP %d, endpoints %d, error %v", index, w.Code, len(got.RemoteEndpoints), err)
		}
	}
}
