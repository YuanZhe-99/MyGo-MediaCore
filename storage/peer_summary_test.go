package storage

import (
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
)

// TestPeerSummaryBatch compares the bulk view against effective individual grants and injects a root read failure.
func TestPeerSummaryBatch(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	s, err := Open(ctx, dir, identity.NewNodeID(), time.Now)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.mediaDB.SetMaxOpenConns(1)
	for _, root := range []string{t.TempDir(), t.TempDir(), filepath.Join(dir, "cache", "offline")} {
		if _, err = s.CreateLibrary(ctx, Library{Name: string(identity.NewNodeID()), Roots: []string{root}}); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 3 {
		id := identity.NewNodeID()
		if err = s.UpsertPairedPeer(ctx, PairedPeer{NodeID: id, CertSHA256: string(id), Online: i == 1}); err != nil {
			t.Fatal(err)
		}
	}
	peers, err := s.ListPairedPeers(ctx)
	if err != nil || len(peers) != 3 {
		t.Fatal(err)
	}
	perms, err := s.PeerPermissions(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range peers {
		single, e := s.GetPairedPeer(ctx, p.NodeID)
		if e != nil || !reflect.DeepEqual(single, p) {
			t.Fatal("summary drift", e)
		}
		one, e := s.ListPeerLibraryPermissions(ctx, p.NodeID)
		if e != nil || len(one) != 2 || !reflect.DeepEqual(one, perms[p.NodeID]) {
			t.Fatal("grant drift", e, len(one))
		}
	}
	if _, err = s.mediaDB.ExecContext(ctx, `ALTER TABLE library_roots RENAME TO unavailable_roots`); err != nil {
		t.Fatal(err)
	}
	if _, err = s.PeerPermissions(ctx); err == nil {
		t.Fatal("ignored missing roots")
	}
	if _, err = s.ListPeerLibraryPermissions(ctx, peers[0].NodeID); err == nil {
		t.Fatal("permission lookup failed open")
	}
}
