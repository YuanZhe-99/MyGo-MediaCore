package storage

import (
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
)

func newTestStore(t *testing.T) (*Store, func(time.Duration)) {
	t.Helper()
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	advance := func(d time.Duration) { now = now.Add(d) }
	s, err := Open(context.Background(), t.TempDir(), identity.NewNodeID(), clock)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s, advance
}

func TestCatalogSchemaBoundary(t *testing.T) {
	s, _ := newTestStore(t)
	ctx := context.Background()

	forbidden := map[string]bool{
		"title": true, "translated_title": true, "synopsis": true,
		"cover": true, "cover_asset": true, "path": true, "rel_path": true, "root_path": true,
	}

	rows, err := s.catalogDB.QueryContext(ctx, `SELECT name FROM sqlite_master WHERE type='table'`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()

	for rows.Next() {
		var table string
		if err := rows.Scan(&table); err != nil {
			t.Fatal(err)
		}
		if strings.HasPrefix(table, "catalog_fts") || strings.HasPrefix(table, "sqlite_") {
			continue
		}
		crows, err := s.catalogDB.QueryContext(ctx, `PRAGMA table_info(`+table+`)`)
		if err != nil {
			t.Fatal(err)
		}
		for crows.Next() {
			var cid int
			var name, ctype string
			var notnull, pk int
			var dflt sql.NullString
			if err := crows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
				_ = crows.Close()
				t.Fatal(err)
			}
			if forbidden[strings.ToLower(name)] {
				_ = crows.Close()
				t.Fatalf("catalog.db table %q contains forbidden column %q", table, name)
			}
		}
		_ = crows.Close()
	}
}

func TestWorkEditionFileSeparationAndProgress(t *testing.T) {
	s, advance := newTestStore(t)
	ctx := context.Background()

	lib, err := s.CreateLibrary(ctx, Library{Name: "Local Synthetic", Roots: []string{t.TempDir()}})
	if err != nil {
		t.Fatal(err)
	}
	if lib.Mode != ModeIndexOnly {
		t.Fatalf("default library mode = %q, want %q", lib.Mode, ModeIndexOnly)
	}

	mid, _ := identity.MediaIDForCode(identity.NamespaceStandard, "SORA-042")
	w, err := s.UpsertWork(ctx, WorkMetadataUpdate{
		MediaID:   mid,
		Namespace: identity.NamespaceStandard,
		Code:      "SORA-042",
		Title:     "Winter Observatory",
		Source:    SourceUser,
	})
	if err != nil {
		t.Fatal(err)
	}

	ed1, err := s.AddEdition(ctx, identity.Edition{MediaID: mid, Label: "Original", CutKind: identity.CutStandard, DurationMs: 7200_000})
	if err != nil {
		t.Fatal(err)
	}
	advance(time.Second)
	ed2, err := s.AddEdition(ctx, identity.Edition{MediaID: mid, Label: "Director's Cut", CutKind: identity.CutDirectorsCut, DurationMs: 8040_000})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := s.AddMediaFile(ctx, identity.MediaFile{
		MediaID: mid, EditionID: ed1.EditionID, LibraryID: lib.LibraryID,
		RootPath: lib.Roots[0], RelPath: "SORA-042-std.mp4", VideoCodec: "h264", Available: true,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AddMediaFile(ctx, identity.MediaFile{
		MediaID: mid, EditionID: ed2.EditionID, LibraryID: lib.LibraryID,
		RootPath: lib.Roots[0], RelPath: "SORA-042-dc.mp4", VideoCodec: "av1", Available: true,
	}); err != nil {
		t.Fatal(err)
	}

	if _, err := s.UpsertLocalCatalogEntry(ctx, mid, lib.LibraryID, w.Namespace, w.Code, AvailabilityAvailable, w.MetadataRevision); err != nil {
		t.Fatal(err)
	}

	if _, err := s.RecordEditionProgress(ctx, mid, ed1.EditionID, 3000_000, 7200_000, false); err != nil {
		t.Fatal(err)
	}
	p1, err := s.GetEditionProgress(ctx, ed1.EditionID)
	if err != nil {
		t.Fatal(err)
	}
	p2, err := s.GetEditionProgress(ctx, ed2.EditionID)
	if err != nil {
		t.Fatal(err)
	}
	if p1.PositionMs != 3000_000 {
		t.Fatalf("edition 1 progress = %d, want 3000000", p1.PositionMs)
	}
	if p2.PositionMs != 0 {
		t.Fatalf("edition 2 progress = %d, want 0 (must not inherit from edition 1)", p2.PositionMs)
	}
}

func TestFieldLocksWinOverAutomatedUpdate(t *testing.T) {
	s, _ := newTestStore(t)
	ctx := context.Background()

	mid, _ := identity.MediaIDForCode(identity.NamespaceStandard, "MEDIA-104")
	if _, err := s.UpsertWork(ctx, WorkMetadataUpdate{
		MediaID:   mid,
		Namespace: identity.NamespaceStandard,
		Code:      "MEDIA-104",
		Title:     "User Verified Title",
		Synopsis:  "Old synopsis",
		Source:    SourceUser,
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.SetFieldLock(ctx, mid, "title", true); err != nil {
		t.Fatal(err)
	}

	updated, err := s.UpsertWork(ctx, WorkMetadataUpdate{
		MediaID:  mid,
		Title:    "Provider Overwrite Attempt",
		Synopsis: "Fresh synopsis",
		Source:   SourceFetch,
	})
	if err != nil {
		t.Fatal(err)
	}
	if updated.Title != "User Verified Title" {
		t.Fatalf("locked title was overwritten: got %q", updated.Title)
	}
	if updated.Synopsis != "Fresh synopsis" {
		t.Fatalf("unlocked synopsis did not update: got %q", updated.Synopsis)
	}
	if updated.MetadataRevision != 2 {
		t.Fatalf("metadata_revision = %d, want 2", updated.MetadataRevision)
	}
}

func TestPeerCatalogReplayAndRevocation(t *testing.T) {
	s, _ := newTestStore(t)
	ctx := context.Background()

	peer := identity.NewNodeID()
	peerLib := identity.NewLibraryID()
	mid, _ := identity.MediaIDForCode(identity.NamespaceStandard, "KAZE-218")

	batch := []CatalogEntry{
		{MediaID: mid, NodeID: peer, LibraryID: peerLib, Namespace: identity.NamespaceStandard, Code: "KAZE-218", Availability: AvailabilityAvailable, MetadataRevision: 3, Seq: 10},
	}
	if seq, err := s.ApplyPeerCatalogBatch(ctx, peer, batch, true); err != nil || seq != 10 {
		t.Fatalf("ApplyPeerCatalogBatch = (%d, %v), want (10, nil)", seq, err)
	}
	// Replay an older sequence: must be ignored idempotently.
	stale := []CatalogEntry{
		{MediaID: mid, NodeID: peer, LibraryID: peerLib, Namespace: identity.NamespaceStandard, Code: "KAZE-218", Availability: AvailabilityUnavailable, MetadataRevision: 1, Seq: 5},
	}
	if seq, err := s.ApplyPeerCatalogBatch(ctx, peer, stale, true); err != nil || seq != 10 {
		t.Fatalf("stale replay = (%d, %v), want (10, nil)", seq, err)
	}
	if err := s.CachePeerMetadata(ctx, peer, mid, 3, `{"title":"Evening Train"}`, time.Hour); err != nil {
		t.Fatal(err)
	}

	page, err := s.QueryGlobalCatalog(ctx, CatalogQuery{Scope: "remote", Query: "KAZE-218"})
	if err != nil || page.Total != 1 || page.Items[0].OnlinePeerCount != 1 {
		t.Fatalf("remote catalog page = %+v, err=%v", page, err)
	}

	// Mark peer offline: still browsable, marked offline.
	if err := s.SetPeerOnline(ctx, peer, false); err != nil {
		t.Fatal(err)
	}
	page, err = s.QueryGlobalCatalog(ctx, CatalogQuery{Scope: "remote"})
	if err != nil || page.Total != 1 || page.Items[0].OnlinePeerCount != 0 || page.Items[0].OfflinePeerCount != 1 {
		t.Fatalf("offline peer catalog = %+v, err=%v", page, err)
	}

	// Revoke peer: both catalog entries and cached remote metadata must be purged.
	if err := s.RevokePeer(ctx, peer); err != nil {
		t.Fatal(err)
	}
	page, err = s.QueryGlobalCatalog(ctx, CatalogQuery{Scope: "all"})
	if err != nil || page.Total != 0 {
		t.Fatalf("expected 0 entries after peer revocation, got %+v err=%v", page, err)
	}
	var cached int
	if err := s.mediaDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM peer_metadata_cache WHERE node_id = ?`, string(peer)).Scan(&cached); err != nil {
		t.Fatal(err)
	}
	if cached != 0 {
		t.Fatalf("expected 0 peer_metadata_cache rows after revocation, got %d", cached)
	}
}

func TestConsistentSnapshotDuringUncommittedWrite(t *testing.T) {
	s, _ := newTestStore(t)
	ctx := context.Background()

	lib, err := s.CreateLibrary(ctx, Library{Name: "SnapLib", Roots: []string{t.TempDir()}})
	if err != nil {
		t.Fatal(err)
	}
	mid, _ := identity.MediaIDForCode(identity.NamespaceStandard, "HARU-309")
	if _, err := s.UpsertLocalCatalogEntry(ctx, mid, lib.LibraryID, identity.NamespaceStandard, "HARU-309", AvailabilityAvailable, 1); err != nil {
		t.Fatal(err)
	}

	// Hold an uncommitted delete transaction while taking a VACUUM INTO snapshot.
	tx, err := s.catalogDB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM catalog_entries WHERE media_id = ?`, string(mid)); err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}

	snapDir := filepath.Join(t.TempDir(), "snap")
	if err := s.SnapshotAll(ctx, snapDir); err != nil {
		_ = tx.Rollback()
		t.Fatalf("SnapshotAll during uncommitted write failed: %v", err)
	}
	_ = tx.Rollback()

	snapDB, err := sql.Open("sqlite", filepath.Join(snapDir, "catalog.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer snapDB.Close()

	var count int
	if err := snapDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM catalog_entries WHERE media_id = ?`, string(mid)).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("snapshot lost committed row during concurrent uncommitted delete: count=%d", count)
	}
}

func TestEntitiesAliasesMergeAndFullTextSearch(t *testing.T) {
	s, _ := newTestStore(t)
	ctx := context.Background()

	mid1, _ := identity.MediaIDForCode(identity.NamespaceStandard, "MEDIA-104")
	mid2, _ := identity.MediaIDForCode(identity.NamespaceStandard, "KAZE-218")
	if _, err := s.UpsertWork(ctx, WorkMetadataUpdate{
		MediaID: mid1, Namespace: identity.NamespaceStandard, Code: "MEDIA-104",
		Title: "Summer Harbor Walk", StudioName: "KAZE Studio", SeriesName: "Seasonal",
		Performers: []string{"Aoi Sato"}, Tags: []string{"Harbor", "4K"}, Source: SourceUser,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.UpsertWork(ctx, WorkMetadataUpdate{
		MediaID: mid2, Namespace: identity.NamespaceStandard, Code: "KAZE-218",
		Title: "Evening Train", StudioName: "KAZE Films", SeriesName: "Seasonal",
		Performers: []string{"Aoi S."}, Tags: []string{"Train"}, Source: SourceUser,
	}); err != nil {
		t.Fatal(err)
	}

	// Search by performer name via works_fts.
	ids, total, err := s.QueryWorksFiltered(ctx, WorkFilter{Query: "Aoi Sato"})
	if err != nil || total != 1 || ids[0] != mid1 {
		t.Fatalf("QueryWorksFiltered performer = (%v, %d, %v)", ids, total, err)
	}

	// Merge duplicate studios ("KAZE Films" -> "KAZE Studio") and confirm alias preservation.
	studios, stTotal, err := s.ListEntities(ctx, EntityStudio, "", 20, 0)
	if err != nil || stTotal != 2 {
		t.Fatalf("ListEntities studios = (%+v, %d, %v)", studios, stTotal, err)
	}
	var targetID, sourceID string
	for _, st := range studios {
		if st.Name == "KAZE Studio" {
			targetID = st.ID
		} else {
			sourceID = st.ID
		}
	}
	if err := s.MergeEntities(ctx, EntityStudio, targetID, sourceID); err != nil {
		t.Fatalf("MergeEntities: %v", err)
	}
	studios, stTotal, err = s.ListEntities(ctx, EntityStudio, "KAZE Films", 20, 0)
	if err != nil || stTotal != 1 || studios[0].ID != targetID || studios[0].WorkCount != 2 {
		t.Fatalf("merged studio lookup by alias = (%+v, %d, %v)", studios, stTotal, err)
	}
}
