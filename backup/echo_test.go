package backup

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

func TestUserdataEchoSuppressionThreeNodeTransitive(t *testing.T) {
	ctx := context.Background()
	idA, idB, stA, stB, _, _, libA, libB, _, srvB, _, _ := setupTwoBackupNodes(t)

	// Add third node C paired only with B (A <-> B <-> C).
	idC, err := peer.LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	stC, err := storage.Open(ctx, t.TempDir(), idC.NodeID, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer stC.Close()
	libC, err := stC.CreateLibrary(ctx, storage.Library{Name: "C-Lib", Roots: []string{t.TempDir()}})
	if err != nil {
		t.Fatal(err)
	}
	srvC := peer.NewServer(idC, "NodeC", stC, nil)
	RegisterPeerRoutes(srvC, stC, nil)
	if err := srvC.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srvC.Stop(ctx)

	invBC, err := srvB.IssuePairingInvite(5 * time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	pairedBOnC, err := peer.PairWithPeer(ctx, idC, "NodeC", "", srvB.Addr(), invBC.Code, idB.CertSHA256)
	if err != nil {
		t.Fatal(err)
	}
	_ = stC.UpsertPairedPeer(ctx, pairedBOnC)
	if pairedCOnB, err := stB.GetPairedPeer(ctx, idC.NodeID); err == nil {
		pairedCOnB.Address = srvC.Addr()
		_ = stB.UpsertPairedPeer(ctx, pairedCOnB)
	}

	// Authorize userdata and browse scope across A <-> B <-> C.
	_ = stA.SetPeerUserdataPermission(ctx, idB.NodeID, true)
	_ = stB.SetPeerUserdataPermission(ctx, idA.NodeID, true)
	_ = stB.SetPeerUserdataPermission(ctx, idC.NodeID, true)
	_ = stC.SetPeerUserdataPermission(ctx, idB.NodeID, true)
	_ = stA.SetPeerLibraryPermission(ctx, storage.PeerLibraryPermission{NodeID: idB.NodeID, LibraryID: libA.LibraryID, CanBrowse: true})
	_ = stB.SetPeerLibraryPermission(ctx, storage.PeerLibraryPermission{NodeID: idA.NodeID, LibraryID: libB.LibraryID, CanBrowse: true})
	_ = stB.SetPeerLibraryPermission(ctx, storage.PeerLibraryPermission{NodeID: idC.NodeID, LibraryID: libB.LibraryID, CanBrowse: true})
	_ = stC.SetPeerLibraryPermission(ctx, storage.PeerLibraryPermission{NodeID: idB.NodeID, LibraryID: libC.LibraryID, CanBrowse: true})

	mid, _ := identity.MediaIDForCode(identity.NamespaceStandard, "ECHO-001")
	for _, n := range []struct {
		st  *storage.Store
		lib storage.Library
	}{{stA, libA}, {stB, libB}, {stC, libC}} {
		_, _ = n.st.UpsertWork(ctx, storage.WorkMetadataUpdate{MediaID: mid, Namespace: identity.NamespaceStandard, Code: "ECHO-001", Source: storage.SourceUser})
		ed, _ := n.st.AddEdition(ctx, identity.Edition{MediaID: mid, Label: "Original", DurationMs: 60000})
		_, _ = n.st.AddMediaFile(ctx, identity.MediaFile{MediaID: mid, EditionID: ed.EditionID, LibraryID: n.lib.LibraryID, RootPath: n.lib.Roots[0], RelPath: "echo.mp4", Available: true})
		_, _ = n.st.UpsertLocalCatalogEntry(ctx, mid, n.lib.LibraryID, identity.NamespaceStandard, "ECHO-001", storage.AvailabilityAvailable, 1)
	}
	syncAuthorizedCatalog(t, stA, stB, idA.NodeID, idB.NodeID)
	syncAuthorizedCatalog(t, stB, stA, idB.NodeID, idA.NodeID)
	syncAuthorizedCatalog(t, stB, stC, idB.NodeID, idC.NodeID)
	syncAuthorizedCatalog(t, stC, stB, idC.NodeID, idB.NodeID)

	// A writes a favorite and pushes A -> B.
	if _, err := stA.SetFavorite(ctx, mid, true, 5, "FromA"); err != nil {
		t.Fatal(err)
	}
	peerBOnA, _ := stA.GetPairedPeer(ctx, idB.NodeID)
	if applied, err := PushUserdataToPeer(ctx, stA, idA, peerBOnA); err != nil || applied != 1 {
		t.Fatalf("Push A->B = (%d, %v), want (1, nil)", applied, err)
	}

	// Raw pull from B as A must return 0 ops (echo suppressed) and advance maxSeq past B's re-appended op.
	cliA := peer.NewPinnedHTTPClient(idA, peerBOnA.CertSHA256, 5*time.Second)
	resp, err := cliA.Get("https://" + peerBOnA.Address + "/peer/v1/userdata/ops?afterSeq=0&limit=500")
	if err != nil {
		t.Fatal(err)
	}
	var wire struct {
		Ops     []storage.UserdataOp `json:"ops"`
		MaxSeq  int64                `json:"maxSeq"`
		HasMore bool                 `json:"hasMore"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&wire); err != nil {
		resp.Body.Close()
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || len(wire.Ops) != 0 || wire.MaxSeq == 0 || wire.HasMore {
		t.Fatalf("expected echo-suppressed empty pull for A with maxSeq>0, got status=%d ops=%d maxSeq=%d hasMore=%v",
			resp.StatusCode, len(wire.Ops), wire.MaxSeq, wire.HasMore)
	}

	// Push B -> A must send 0 ops and advance push cursor past the excluded op.
	peerAOnB, _ := stB.GetPairedPeer(ctx, idA.NodeID)
	if applied, err := PushUserdataToPeer(ctx, stB, idB, peerAOnB); err != nil || applied != 0 {
		t.Fatalf("Push B->A expected 0 (echo suppressed), got (%d, %v)", applied, err)
	}
	curState, _ := stB.UserdataPeerCursorState(ctx, idA.NodeID)
	if curState.LastPushSeq < wire.MaxSeq {
		t.Fatalf("Push cursor did not advance past excluded ops: got %d, want >= %d", curState.LastPushSeq, wire.MaxSeq)
	}

	// Transitive propagation: C pulls from B and MUST receive A's favorite.
	peerBOnC, _ := stC.GetPairedPeer(ctx, idB.NodeID)
	if applied, err := SyncUserdataFromPeer(ctx, stC, idC, peerBOnC); err != nil || applied != 1 {
		t.Fatalf("Pull C<-B = (%d, %v), want (1, nil)", applied, err)
	}
	favC, _ := stC.GetFavorite(ctx, mid)
	if !favC.Favored || favC.Note != "FromA" {
		t.Fatalf("transitive A->B->C favorite missing on C: %+v", favC)
	}
}
