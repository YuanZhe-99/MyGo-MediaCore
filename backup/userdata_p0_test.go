package backup

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

func syncAuthorizedCatalog(t *testing.T, src, dst *storage.Store, srcNode, dstNode identity.NodeID) {
	t.Helper()
	ctx := context.Background()
	allowedMap, err := src.AllowedBrowseLibraryIDs(ctx, dstNode)
	if err != nil {
		t.Fatalf("AllowedBrowseLibraryIDs: %v", err)
	}
	allowed := storage.AllowedLibraryIDSlice(allowedMap)
	entries, headSeq, err := src.ActiveCatalogSnapshot(ctx, srcNode, allowed)
	if err != nil {
		t.Fatalf("ActiveCatalogSnapshot: %v", err)
	}
	hash, _, _, err := src.CatalogManifestHash(ctx, srcNode, allowed)
	if err != nil {
		t.Fatalf("CatalogManifestHash: %v", err)
	}
	peerRec, err := src.GetPairedPeer(ctx, dstNode)
	if err != nil {
		t.Fatalf("GetPairedPeer: %v", err)
	}
	if _, err := dst.ReplacePeerCatalogFromSnapshot(ctx, srcNode, entries, headSeq, peerRec.GrantedPermVersion, allowed, hash); err != nil {
		t.Fatalf("ReplacePeerCatalogFromSnapshot: %v", err)
	}
}

func TestUserdataPushNeverLeaksUnsharedLibraryAndReceiverRejectsUnknown(t *testing.T) {
	ctx := context.Background()
	idA, idB, stA, stB, _, _, libA, _, _, srvB, _, _ := setupTwoBackupNodes(t)
	// Internal offline cache library (<dataDir>/cache/offline) must NEVER be shared with peers.
	offlineDir := filepath.Join(stA.Dir(), "cache", "offline")
	if err := os.MkdirAll(offlineDir, 0o700); err != nil {
		t.Fatal(err)
	}
	libOffline, err := stA.CreateLibrary(ctx, storage.Library{Name: "Offline Cache", Roots: []string{offlineDir}})
	if err != nil {
		t.Fatal(err)
	}

	mShared, _ := identity.MediaIDForCode("std", "SHR-101")
	mOfflineOnly, _ := identity.MediaIDForCode("std", "HID-101")
	mFilelessShared, _ := identity.MediaIDForCode("std", "FLS-101")
	mUnowned, _ := identity.MediaIDForCode("std", "FLH-101")

	_, _ = stA.UpsertWork(ctx, storage.WorkMetadataUpdate{MediaID: mShared, Namespace: "std", Code: "SHR-101", Title: "Shared", Source: storage.SourceUser})
	_, _ = stA.UpsertWork(ctx, storage.WorkMetadataUpdate{MediaID: mOfflineOnly, Namespace: "std", Code: "HID-101", Title: "OfflineOnly", Source: storage.SourceUser})
	_, _ = stA.UpsertWork(ctx, storage.WorkMetadataUpdate{MediaID: mFilelessShared, Namespace: "std", Code: "FLS-101", Title: "Fileless Shared", Source: storage.SourceUser})
	_, _ = stA.UpsertWork(ctx, storage.WorkMetadataUpdate{MediaID: mUnowned, Namespace: "std", Code: "FLH-101", Title: "Unowned", Source: storage.SourceUser})

	edS, _ := stA.AddEdition(ctx, identity.Edition{MediaID: mShared, Label: "Original", DurationMs: 60000})
	edH, _ := stA.AddEdition(ctx, identity.Edition{MediaID: mOfflineOnly, Label: "Original", DurationMs: 60000})
	_, _ = stA.AddMediaFile(ctx, identity.MediaFile{MediaID: mShared, EditionID: edS.EditionID, LibraryID: libA.LibraryID, RootPath: libA.Roots[0], RelPath: "s.mp4", Available: true})
	_, _ = stA.AddMediaFile(ctx, identity.MediaFile{MediaID: mOfflineOnly, EditionID: edH.EditionID, LibraryID: libOffline.LibraryID, RootPath: offlineDir, RelPath: "h.mp4", FileRole: identity.FileRoleOfflineCache, Available: true})

	_, _ = stA.UpsertLocalCatalogEntry(ctx, mShared, libA.LibraryID, "std", "SHR-101", storage.AvailabilityAvailable, 1)
	_, _ = stA.UpsertLocalCatalogEntry(ctx, mOfflineOnly, libOffline.LibraryID, "std", "HID-101", storage.AvailabilityAvailable, 1)
	_, _ = stA.UpsertLocalCatalogEntry(ctx, mFilelessShared, libA.LibraryID, "std", "FLS-101", storage.AvailabilityAvailable, 1)

	syncAuthorizedCatalog(t, stA, stB, idA.NodeID, idB.NodeID)
	syncAuthorizedCatalog(t, stB, stA, idB.NodeID, idA.NodeID)

	// Record offline-cache-only favorite/note, progress, custom list, and unowned favorite.
	_, _ = stA.SetFavorite(ctx, mOfflineOnly, true, 5, "Secret")
	_, _ = stA.RecordEditionProgress(ctx, mOfflineOnly, edH.EditionID, 12000, 60000, false)
	_, _ = stA.SetFavorite(ctx, mUnowned, true, 5, "HiddenUnowned")
	secretList, err := stA.CreateCustomList(ctx, "SecretOnlyList")
	if err != nil {
		t.Fatal(err)
	}
	if err := stA.SetCustomListItem(ctx, secretList.ListID, mOfflineOnly, true); err != nil {
		t.Fatal(err)
	}

	// 1. Pull B <- A must not receive offline-cache-only work or list.
	peerAOnB, _ := stB.GetPairedPeer(ctx, idA.NodeID)
	if _, err := SyncUserdataFromPeer(ctx, stB, idB, peerAOnB); err != nil {
		t.Fatalf("SyncUserdataFromPeer: %v", err)
	}
	if favH, _ := stB.GetFavorite(ctx, mOfflineOnly); favH.Favored || favH.Note != "" {
		t.Fatalf("offline-cache work leaked on pull: %+v", favH)
	}
	if progH, _ := stB.GetEditionProgress(ctx, edH.EditionID); progH.PositionMs != 0 {
		t.Fatalf("offline-cache progress leaked on pull: %+v", progH)
	}

	// 2. Push A -> B MUST filter offline-cache/unowned works on sender before sending!
	peerBOnA, _ := stA.GetPairedPeer(ctx, idB.NodeID)
	pushed, err := PushUserdataToPeer(ctx, stA, idA, peerBOnA)
	if err != nil {
		t.Fatalf("PushUserdataToPeer: %v", err)
	}
	if pushed != 0 {
		t.Fatalf("push applied=%d, want 0 (offline/unowned ops leaked!)", pushed)
	}
	if favH, _ := stB.GetFavorite(ctx, mOfflineOnly); favH.Favored || favH.Note != "" {
		t.Fatalf("offline favorite/note leaked on push: %+v", favH)
	}
	if favFH, _ := stB.GetFavorite(ctx, mUnowned); favFH.Favored || favFH.Note != "" {
		t.Fatalf("unowned favorite leaked on push: %+v", favFH)
	}
	if progH, _ := stB.GetEditionProgress(ctx, edH.EditionID); progH.PositionMs != 0 {
		t.Fatalf("offline progress leaked on push: %+v", progH)
	}
	if listsB, _ := stB.ListCustomLists(ctx); len(listsB) != 0 {
		t.Fatalf("offline-only custom list leaked to B: %+v", listsB)
	}

	// 3. Direct forged push of an unknown/offline work to B MUST be rejected by B's receiver!
	mUnknown, _ := identity.MediaIDForCode("std", "UNK-999")
	cli := peer.NewPinnedHTTPClient(idA, idB.CertSHA256, 10*time.Second)
	forgedBody, _ := json.Marshal(map[string]any{
		"ops": []storage.UserdataOp{
			{
				Seq:        999,
				EntityKind: "favorite",
				EntityID:   string(mUnknown),
				OpJSON:     `{"favored":true,"rating":5,"note":"Forged"}`,
				DeviceID:   idA.NodeID,
				LogicalRev: 1,
				CreatedAt:  time.Now().Unix(),
			},
			{
				Seq:        1000,
				EntityKind: "favorite",
				EntityID:   string(mOfflineOnly),
				OpJSON:     `{"favored":true,"rating":5,"note":"ForgedHidden"}`,
				DeviceID:   idA.NodeID,
				LogicalRev: 9,
				CreatedAt:  time.Now().Unix(),
			},
		},
	})
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+srvB.Addr()+"/peer/v1/userdata/push", bytes.NewReader(forgedBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err := cli.Do(req)
	if err != nil {
		t.Fatalf("forged push request: %v", err)
	}
	var out struct {
		Applied  int `json:"applied"`
		Rejected int `json:"rejected"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	resp.Body.Close()
	if out.Applied != 0 || out.Rejected != 2 {
		t.Fatalf("receiver accepted unauthorized/unknown works: applied=%d rejected=%d, want 0/2", out.Applied, out.Rejected)
	}
	if favU, _ := stB.GetFavorite(ctx, mUnknown); favU.Favored {
		t.Fatal("unknown work was accepted by receiver")
	}

	// 4. Shared work & fileless shared work & shared custom list + watch history MUST push cleanly!
	_, _ = stA.SetFavorite(ctx, mShared, true, 4, "PublicNote")
	_, _ = stA.SetFavorite(ctx, mFilelessShared, true, 3, "FilelessOK")
	_, _ = stA.RecordEditionProgress(ctx, mShared, edS.EditionID, 25000, 60000, false)
	sharedList, _ := stA.CreateCustomList(ctx, "Weekend")
	_ = stA.SetCustomListItem(ctx, sharedList.ListID, mShared, true)
	// Also add mShared to secretList (now has 1 shared + 1 offline-only item: mShared item should sync, mOfflineOnly item must NOT).
	_ = stA.SetCustomListItem(ctx, secretList.ListID, mShared, true)

	pushed2, err := PushUserdataToPeer(ctx, stA, idA, peerBOnA)
	if err != nil {
		t.Fatalf("PushUserdataToPeer shared: %v", err)
	}
	if pushed2 < 5 {
		t.Fatalf("expected >=5 shared ops applied, got %d", pushed2)
	}
	if favS, _ := stB.GetFavorite(ctx, mShared); !favS.Favored || favS.Rating != 4 || favS.Note != "PublicNote" {
		t.Fatalf("shared favorite not synced: %+v", favS)
	}
	if favFS, _ := stB.GetFavorite(ctx, mFilelessShared); !favFS.Favored || favFS.Note != "FilelessOK" {
		t.Fatalf("fileless shared favorite not synced: %+v", favFS)
	}
	if progS, _ := stB.GetEditionProgress(ctx, edS.EditionID); progS.PositionMs != 25000 {
		t.Fatalf("shared progress not synced: %+v", progS)
	}
	if histB, _ := stB.ListWatchHistory(ctx, 20, 0); len(histB) == 0 || histB[0].MediaID != mShared {
		t.Fatalf("shared watch history not synced: %+v", histB)
	}
	if items, _ := stB.ListCustomListMediaIDs(ctx, secretList.ListID); len(items) != 1 || items[0] != mShared {
		t.Fatalf("mixed custom list leaked hidden item or missed shared item: %+v", items)
	}
}

func TestUserdataSyncMobileBidirectionalAndMultiPCIsolation(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	// Set up PC_A, PC_C, and Mobile (zero local libraries initially).
	idA, _ := peer.LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	idC, _ := peer.LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	idM, _ := peer.LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())

	stA, err := storage.Open(ctx, t.TempDir(), idA.NodeID, clock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stA.Close() })
	stC, err := storage.Open(ctx, t.TempDir(), idC.NodeID, clock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stC.Close() })
	stM, err := storage.Open(ctx, t.TempDir(), idM.NodeID, clock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stM.Close() })

	libA, _ := stA.CreateLibrary(ctx, storage.Library{Name: "PC-A-Main", Roots: []string{t.TempDir()}})
	offlineA := filepath.Join(stA.Dir(), "cache", "offline")
	_ = os.MkdirAll(offlineA, 0o700)
	libAHidden, _ := stA.CreateLibrary(ctx, storage.Library{Name: "Offline Cache", Roots: []string{offlineA}})
	libC, _ := stC.CreateLibrary(ctx, storage.Library{Name: "PC-C-Main", Roots: []string{t.TempDir()}})

	srvA := peer.NewServer(idA, "PC-A", stA, nil)
	RegisterPeerRoutes(srvA, stA, nil)
	if err := srvA.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srvA.Stop(context.Background()) })

	srvC := peer.NewServer(idC, "PC-C", stC, nil)
	RegisterPeerRoutes(srvC, stC, nil)
	if err := srvC.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srvC.Stop(context.Background()) })

	srvM := peer.NewServer(idM, "Android-Phone", stM, nil)
	RegisterPeerRoutes(srvM, stM, nil)
	if err := srvM.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srvM.Stop(context.Background()) })

	// Pair Mobile with PC_A and PC_C.
	invA, _ := srvA.IssuePairingInvite(5 * time.Minute)
	pAOnM, err := peer.PairWithPeer(ctx, idM, "Android-Phone", srvM.Addr(), srvA.Addr(), invA.Code, idA.CertSHA256)
	if err != nil {
		t.Fatal(err)
	}
	_ = stM.UpsertPairedPeer(ctx, pAOnM)
	_ = stA.TouchPeerSeen(ctx, idM.NodeID, srvM.Addr())

	invC, _ := srvC.IssuePairingInvite(5 * time.Minute)
	pCOnM, err := peer.PairWithPeer(ctx, idM, "Android-Phone", srvM.Addr(), srvC.Addr(), invC.Code, idC.CertSHA256)
	if err != nil {
		t.Fatal(err)
	}
	_ = stM.UpsertPairedPeer(ctx, pCOnM)
	_ = stC.TouchPeerSeen(ctx, idM.NodeID, srvM.Addr())

	_ = stA.SetPeerUserdataPermission(ctx, idM.NodeID, true)
	_ = stM.SetPeerUserdataPermission(ctx, idA.NodeID, true)
	_ = stC.SetPeerUserdataPermission(ctx, idM.NodeID, true)
	_ = stM.SetPeerUserdataPermission(ctx, idC.NodeID, true)
	_ = stA.SetPeerLibraryPermission(ctx, storage.PeerLibraryPermission{NodeID: idM.NodeID, LibraryID: libA.LibraryID, CanBrowse: true, CanPlay: true})
	_ = stC.SetPeerLibraryPermission(ctx, storage.PeerLibraryPermission{NodeID: idM.NodeID, LibraryID: libC.LibraryID, CanBrowse: true, CanPlay: true})

	mA, _ := identity.MediaIDForCode("std", "PCA-001")
	mAHidden, _ := identity.MediaIDForCode("std", "PCA-999")
	mC, _ := identity.MediaIDForCode("std", "PCC-001")
	_, _ = stA.UpsertWork(ctx, storage.WorkMetadataUpdate{MediaID: mA, Namespace: "std", Code: "PCA-001", Title: "From A", Source: storage.SourceUser})
	_, _ = stA.UpsertWork(ctx, storage.WorkMetadataUpdate{MediaID: mAHidden, Namespace: "std", Code: "PCA-999", Title: "Hidden A", Source: storage.SourceUser})
	_, _ = stC.UpsertWork(ctx, storage.WorkMetadataUpdate{MediaID: mC, Namespace: "std", Code: "PCC-001", Title: "From C", Source: storage.SourceUser})
	edA, _ := stA.AddEdition(ctx, identity.Edition{MediaID: mA, Label: "Original", DurationMs: 90000})
	edAH, _ := stA.AddEdition(ctx, identity.Edition{MediaID: mAHidden, Label: "Original", DurationMs: 90000})
	edC, _ := stC.AddEdition(ctx, identity.Edition{MediaID: mC, Label: "Original", DurationMs: 90000})
	_, _ = stA.AddMediaFile(ctx, identity.MediaFile{MediaID: mA, EditionID: edA.EditionID, LibraryID: libA.LibraryID, RootPath: libA.Roots[0], RelPath: "a.mp4", Available: true})
	_, _ = stA.AddMediaFile(ctx, identity.MediaFile{MediaID: mAHidden, EditionID: edAH.EditionID, LibraryID: libAHidden.LibraryID, RootPath: libAHidden.Roots[0], RelPath: "ah.mp4", FileRole: identity.FileRoleOfflineCache, Available: true})
	_, _ = stC.AddMediaFile(ctx, identity.MediaFile{MediaID: mC, EditionID: edC.EditionID, LibraryID: libC.LibraryID, RootPath: libC.Roots[0], RelPath: "c.mp4", Available: true})
	_, _ = stA.UpsertLocalCatalogEntry(ctx, mA, libA.LibraryID, "std", "PCA-001", storage.AvailabilityAvailable, 1)
	_, _ = stA.UpsertLocalCatalogEntry(ctx, mAHidden, libAHidden.LibraryID, "std", "PCA-999", storage.AvailabilityAvailable, 1)
	_, _ = stC.UpsertLocalCatalogEntry(ctx, mC, libC.LibraryID, "std", "PCC-001", storage.AvailabilityAvailable, 1)

	syncAuthorizedCatalog(t, stA, stM, idA.NodeID, idM.NodeID)
	syncAuthorizedCatalog(t, stC, stM, idC.NodeID, idM.NodeID)

	// PC_A pushes both mA (shared) and mAHidden (private) -> Android receives ONLY mA.
	_, _ = stA.SetFavorite(ctx, mA, true, 4, "FromPCA")
	_, _ = stA.SetFavorite(ctx, mAHidden, true, 5, "SecretA")
	pMOnA, _ := stA.GetPairedPeer(ctx, idM.NodeID)
	if n, err := PushUserdataToPeer(ctx, stA, idA, pMOnA); err != nil || n != 1 {
		t.Fatalf("PC_A -> Android push: n=%d err=%v, want 1", n, err)
	}
	if favH, _ := stM.GetFavorite(ctx, mAHidden); favH.Favored {
		t.Fatal("PC_A hidden work leaked to Android")
	}
	if favA, _ := stM.GetFavorite(ctx, mA); !favA.Favored || favA.Note != "FromPCA" {
		t.Fatalf("PC_A shared work missing on Android: %+v", favA)
	}

	// Android (with ZERO local libraries, AND then with an offline_cache copy of mA!) updates mA and mC.
	offLib, _ := stM.CreateLibrary(ctx, storage.Library{Name: "Offline Cache", Roots: []string{t.TempDir()}})
	_, _ = stM.UpsertWork(ctx, storage.WorkMetadataUpdate{MediaID: mA, Namespace: "std", Code: "PCA-001", Title: "From A", Source: storage.SourceImport})
	edM, _ := stM.AddEdition(ctx, identity.Edition{EditionID: edA.EditionID, MediaID: mA, Label: "Original", DurationMs: 90000})
	_, _ = stM.AddMediaFile(ctx, identity.MediaFile{
		MediaID: mA, EditionID: edM.EditionID, LibraryID: offLib.LibraryID,
		RootPath: offLib.Roots[0], RelPath: "cached.mp4",
		OriginNodeID: idA.NodeID, FileRole: identity.FileRoleOfflineCache, Available: true,
	})
	_, _ = stM.UpsertLocalCatalogEntry(ctx, mA, offLib.LibraryID, "std", "PCA-001", storage.AvailabilityAvailable, 1)

	_, _ = stM.SetFavorite(ctx, mA, true, 5, "LovedOnPhone")
	_, _ = stM.RecordEditionProgress(ctx, mA, edA.EditionID, 42000, 90000, false)
	_, _ = stM.SetFavorite(ctx, mC, true, 3, "PhoneNoteC")

	// Android pushes to PC_A -> PC_A receives mA favorite & progress, MUST NOT receive mC!
	pAOnM, _ = stM.GetPairedPeer(ctx, idA.NodeID)
	if n, err := PushUserdataToPeer(ctx, stM, idM, pAOnM); err != nil || n != 2 {
		t.Fatalf("Android -> PC_A push: n=%d err=%v, want 2", n, err)
	}
	if favA, _ := stA.GetFavorite(ctx, mA); !favA.Favored || favA.Rating != 5 || favA.Note != "LovedOnPhone" {
		t.Fatalf("Android favorite did not reach PC_A: %+v", favA)
	}
	if progA, _ := stA.GetEditionProgress(ctx, edA.EditionID); progA.PositionMs != 42000 {
		t.Fatalf("Android progress did not reach PC_A: %+v", progA)
	}
	if favCOnA, _ := stA.GetFavorite(ctx, mC); favCOnA.Favored {
		t.Fatal("Android leaked PC_C work userdata to PC_A!")
	}

	// Android pushes to PC_C -> PC_C receives mC ONLY, MUST NOT receive mA!
	pCOnM, _ = stM.GetPairedPeer(ctx, idC.NodeID)
	if n, err := PushUserdataToPeer(ctx, stM, idM, pCOnM); err != nil || n != 1 {
		t.Fatalf("Android -> PC_C push: n=%d err=%v, want 1", n, err)
	}
	if favC, _ := stC.GetFavorite(ctx, mC); !favC.Favored || favC.Note != "PhoneNoteC" {
		t.Fatalf("Android favorite did not reach PC_C: %+v", favC)
	}
	if favAOnC, _ := stC.GetFavorite(ctx, mA); favAOnC.Favored {
		t.Fatal("Android leaked PC_A work userdata to PC_C!")
	}
}

func TestUserdataSyncOver500FilteredOpsAndPermissionExpansionReauth(t *testing.T) {
	ctx := context.Background()
	idA, idB, stA, stB, _, _, libA, _, _, _, _, _ := setupTwoBackupNodes(t)

	mShared, _ := identity.MediaIDForCode("std", "PAG-001")
	mLater, _ := identity.MediaIDForCode("std", "PAG-002")
	_, _ = stA.UpsertWork(ctx, storage.WorkMetadataUpdate{MediaID: mShared, Namespace: "std", Code: "PAG-001", Source: storage.SourceUser})
	_, _ = stA.UpsertWork(ctx, storage.WorkMetadataUpdate{MediaID: mLater, Namespace: "std", Code: "PAG-002", Source: storage.SourceUser})
	edS, _ := stA.AddEdition(ctx, identity.Edition{MediaID: mShared, Label: "Original", DurationMs: 60000})
	edL, _ := stA.AddEdition(ctx, identity.Edition{MediaID: mLater, Label: "Original", DurationMs: 60000})
	_, _ = stA.AddMediaFile(ctx, identity.MediaFile{MediaID: mShared, EditionID: edS.EditionID, LibraryID: libA.LibraryID, RootPath: libA.Roots[0], RelPath: "s.mp4", Available: true})
	_, _ = stA.UpsertLocalCatalogEntry(ctx, mShared, libA.LibraryID, "std", "PAG-001", storage.AvailabilityAvailable, 1)

	syncAuthorizedCatalog(t, stA, stB, idA.NodeID, idB.NodeID)

	// 1. Emit 520 ops on mLater (not yet owned in any regular library -> entire first 500-row page filtered out!), then 1 op on mShared.
	_, _ = stA.SetFavorite(ctx, mLater, true, 5, "EarlySecretNote")
	for i := 0; i < 519; i++ {
		_, _ = stA.RecordEditionProgressWithOpts(ctx, mLater, edL.EditionID, int64((i+1)*10), 60000, false, storage.EditionProgressOptions{ForceFlush: true})
	}
	_, _ = stA.SetFavorite(ctx, mShared, true, 4, "After520Filtered")

	peerBOnA, _ := stA.GetPairedPeer(ctx, idB.NodeID)
	pushed, err := PushUserdataToPeer(ctx, stA, idA, peerBOnA)
	if err != nil || pushed != 1 {
		t.Fatalf("Push across 520 filtered ops: pushed=%d err=%v, want 1", pushed, err)
	}
	if favS, _ := stB.GetFavorite(ctx, mShared); !favS.Favored || favS.Note != "After520Filtered" {
		t.Fatalf("shared op after 520 filtered ops missed: %+v", favS)
	}
	if favL, _ := stB.GetFavorite(ctx, mLater); favL.Favored {
		t.Fatal("mLater leaked before library ownership existed")
	}
	// Repeating push must be a strict 0-op no-op (cursor advanced cleanly across filtered ops).
	if pushedAgain, err := PushUserdataToPeer(ctx, stA, idA, peerBOnA); err != nil || pushedAgain != 0 {
		t.Fatalf("repeat push expected 0, got %d err=%v", pushedAgain, err)
	}

	// Pull path must also advance across filtered ops cleanly without stalling.
	peerAOnB, _ := stB.GetPairedPeer(ctx, idA.NodeID)
	if _, err := SyncUserdataFromPeer(ctx, stB, idB, peerAOnB); err != nil {
		t.Fatalf("SyncUserdataFromPeer initial: %v", err)
	}

	// 2. Scope expansion: A creates a new library owning mLater (automatically shared with paired peer B!).
	libLater, err := stA.CreateLibrary(ctx, storage.Library{Name: "A-Later", Roots: []string{t.TempDir()}})
	if err != nil {
		t.Fatal(err)
	}
	_, _ = stA.AddMediaFile(ctx, identity.MediaFile{MediaID: mLater, EditionID: edL.EditionID, LibraryID: libLater.LibraryID, RootPath: libLater.Roots[0], RelPath: "l.mp4", Available: true})
	_, _ = stA.UpsertLocalCatalogEntry(ctx, mLater, libLater.LibraryID, "std", "PAG-002", storage.AvailabilityAvailable, 1)
	syncAuthorizedCatalog(t, stA, stB, idA.NodeID, idB.NodeID)

	// Push A -> B must NOT permanently miss the earlier mLater favorite/progress!
	peerBOnA, _ = stA.GetPairedPeer(ctx, idB.NodeID)
	if _, err := PushUserdataToPeer(ctx, stA, idA, peerBOnA); err != nil {
		t.Fatalf("PushUserdataToPeer after expansion: %v", err)
	}
	if favL, _ := stB.GetFavorite(ctx, mLater); !favL.Favored || favL.Note != "EarlySecretNote" {
		t.Fatalf("previously filtered mLater favorite permanently missed after permission expansion: %+v", favL)
	}
	if progL, _ := stB.GetEditionProgress(ctx, edL.EditionID); progL.PositionMs != 5190 {
		t.Fatalf("previously filtered mLater progress missed after expansion: %+v", progL)
	}
	// Repeat push must settle to 0 (no infinite retries or replay loop).
	if pushed0, err := PushUserdataToPeer(ctx, stA, idA, peerBOnA); err != nil || pushed0 != 0 {
		t.Fatalf("post-expansion steady state expected 0, got %d err=%v", pushed0, err)
	}

	// 3. Offline-cache-only media must NOT sync on pull; adding it to a new regular library MUST backfill on pull!
	mPullLater, _ := identity.MediaIDForCode("std", "PAG-003")
	_, _ = stA.UpsertWork(ctx, storage.WorkMetadataUpdate{MediaID: mPullLater, Namespace: "std", Code: "PAG-003", Source: storage.SourceUser})
	edPL, _ := stA.AddEdition(ctx, identity.Edition{MediaID: mPullLater, Label: "Original", DurationMs: 60000})
	_, _ = stA.SetFavorite(ctx, mPullLater, true, 2, "BeforeRegularLibrary")
	peerAOnB, _ = stB.GetPairedPeer(ctx, idA.NodeID)
	if _, err := SyncUserdataFromPeer(ctx, stB, idB, peerAOnB); err != nil {
		t.Fatalf("pull before regular library: %v", err)
	}
	if favPL, _ := stB.GetFavorite(ctx, mPullLater); favPL.Note == "BeforeRegularLibrary" {
		t.Fatal("note written for unowned media leaked to B on pull")
	}

	libPullLater, err := stA.CreateLibrary(ctx, storage.Library{Name: "A-PullLater", Roots: []string{t.TempDir()}})
	if err != nil {
		t.Fatal(err)
	}
	_, _ = stA.AddMediaFile(ctx, identity.MediaFile{MediaID: mPullLater, EditionID: edPL.EditionID, LibraryID: libPullLater.LibraryID, RootPath: libPullLater.Roots[0], RelPath: "pl.mp4", Available: true})
	_, _ = stA.UpsertLocalCatalogEntry(ctx, mPullLater, libPullLater.LibraryID, "std", "PAG-003", storage.AvailabilityAvailable, 1)
	syncAuthorizedCatalog(t, stA, stB, idA.NodeID, idB.NodeID)
	if _, err := SyncUserdataFromPeer(ctx, stB, idB, peerAOnB); err != nil {
		t.Fatalf("pull after new regular library: %v", err)
	}
	if favPL, _ := stB.GetFavorite(ctx, mPullLater); favPL.Note != "BeforeRegularLibrary" || favPL.Rating != 2 {
		t.Fatalf("note missed after scope-expansion pull: %+v", favPL)
	}

	// 4. Unpairing / Revoking A on B purges peer cursors and orphaned A-only userdata while preserving B's local data.
	mLocalB, _ := identity.MediaIDForCode("std", "LOC-B01")
	libsB, _ := stB.ListLibraries(ctx)
	_, _ = stB.UpsertWork(ctx, storage.WorkMetadataUpdate{MediaID: mLocalB, Namespace: "std", Code: "LOC-B01", Source: storage.SourceUser})
	edLocalB, _ := stB.AddEdition(ctx, identity.Edition{MediaID: mLocalB, Label: "Original", DurationMs: 60000})
	_, _ = stB.AddMediaFile(ctx, identity.MediaFile{MediaID: mLocalB, EditionID: edLocalB.EditionID, LibraryID: libsB[0].LibraryID, RootPath: libsB[0].Roots[0], RelPath: "b.mp4", Available: true})
	_, _ = stB.SetFavorite(ctx, mLocalB, true, 5, "KeepMyLocal")

	if err := stB.RemovePairedPeer(ctx, idA.NodeID); err != nil {
		t.Fatalf("RemovePairedPeer: %v", err)
	}
	if favL, _ := stB.GetFavorite(ctx, mLater); favL.Favored || favL.Note != "" {
		t.Fatalf("orphaned peer userdata survived RemovePairedPeer: %+v", favL)
	}
	if favB, _ := stB.GetFavorite(ctx, mLocalB); !favB.Favored || favB.Note != "KeepMyLocal" {
		t.Fatalf("local userdata was damaged by RemovePairedPeer: %+v", favB)
	}
}
