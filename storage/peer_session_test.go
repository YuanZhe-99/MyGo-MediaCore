package storage

import (
	"testing"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
)

// TestPeerSessionGeneration exercises same-pin, same-clock replacements and
// the race between retrying partial cleanup and pairing again.
func TestPeerSessionGeneration(t *testing.T) {
	ctx := t.Context()
	s, _ := newTestStore(t)
	rec := PairedPeer{NodeID: identity.NewNodeID(), CertSHA256: string(identity.NewNodeID())}
	if err := s.UpsertPairedPeer(ctx, rec); err != nil {
		t.Fatal(err)
	}
	_, op, err := s.BeginPeerSession(ctx, rec.NodeID)
	if err != nil {
		t.Fatal(err)
	}
	defer op.Close()
	if err := s.ResetPeerSessionOnPair(ctx, rec); err != nil {
		t.Fatal(err)
	}
	stale := func() error { t.Fatal("stale removal ran"); return nil }
	if err := op.Apply(ctx, stale); err == nil {
		t.Fatal("stale operation accepted")
	}
	if err := s.RetryUnpairedCleanup(ctx, rec.NodeID, stale); err == nil {
		t.Fatal("re-paired peer treated as absent")
	}
	_, fresh, err := s.BeginPeerSession(ctx, rec.NodeID)
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()
	if err := fresh.Apply(ctx, func() error { return s.RemovePairedPeer(ctx, rec.NodeID) }); err != nil {
		t.Fatal(err)
	}
	if err := fresh.Apply(ctx, stale); err == nil {
		t.Fatal("duplicate removal accepted")
	}
}

// TestPurgeRequiresOwnershipLookup prevents a transient catalog read failure
// from being interpreted as proof that no other node holds the work.
func TestPurgeRequiresOwnershipLookup(t *testing.T) {
	ctx := t.Context()
	s, _ := newTestStore(t)
	remote, mid := identity.NewNodeID(), identity.NewLocalMediaID()
	if _, err := s.ApplyPeerUserdataOps(ctx, remote, []UserdataOp{{Seq: 1, EntityKind: "favorite", EntityID: string(mid), OpJSON: `{"favored":true}`, DeviceID: remote, LogicalRev: 1, CreatedAt: 100}}); err != nil {
		t.Fatal(err)
	}
	if err := s.catalogDB.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.PurgeRevokedPeerUserdata(ctx, remote); err == nil {
		t.Fatal("catalog failure ignored")
	}
	if f, err := s.GetFavorite(ctx, mid); err != nil || !f.Favored {
		t.Fatalf("favorite: %+v %v", f, err)
	}
}
