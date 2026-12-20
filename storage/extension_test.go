package storage

import (
	"encoding/json"
	"strings"
	"testing"
)

// TestUnitMetadataRoundTrip exercises v17 defaults, identity-preserving writes and scoped restores.
func TestUnitMetadataRoundTrip(t *testing.T) {
	ctx := t.Context()
	src, err := Open(ctx, seedLegacySet(t), legacyNode, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	w, err := src.GetWork(ctx, legacyWork)
	if err != nil || w.DomainMetaJSON != "{}" {
		t.Fatalf("work defaults %+v: %v", w, err)
	}
	editions, err := src.ListEditions(ctx, legacyWork)
	if err != nil || len(editions) != 1 || editions[0].UnitKind != "feature" || editions[0].UnitIndex != 0 {
		t.Fatalf("edition defaults %+v: %v", editions, err)
	}
	f, err := src.GetMediaFile(ctx, legacyFile)
	if err != nil || f.UnitKind != "feature" || f.UnitIndex != 0 {
		t.Fatalf("file defaults %+v: %v", f, err)
	}
	const meta = `{"region":"synthetic"}`
	if _, err = src.UpsertWork(ctx, WorkMetadataUpdate{MediaID: legacyWork, DomainMetaJSON: "[false]"}); err == nil {
		t.Fatal("accepted non-object metadata")
	}
	w, err = src.UpsertWork(ctx, WorkMetadataUpdate{MediaID: legacyWork, DomainMetaJSON: meta})
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(w)
	if err != nil || strings.Contains(string(data), "synthetic") {
		t.Fatalf("opaque metadata in public response: %s %v", data, err)
	}
	if err = src.SetFieldLock(ctx, legacyWork, "domain_meta_json", true); err != nil {
		t.Fatal(err)
	}
	if _, err = src.UpsertWork(ctx, WorkMetadataUpdate{MediaID: legacyWork, Source: SourceImport, DomainMetaJSON: `{}`}); err != nil {
		t.Fatal(err)
	}
	ed := editions[0]
	ed.UnitKind = "chapter"
	ed.UnitIndex = 7
	if _, err = src.AddEdition(ctx, ed); err != nil {
		t.Fatal(err)
	}
	f.UnitKind = "chapter"
	f.UnitIndex = 7
	if _, err = src.AddMediaFile(ctx, f); err != nil {
		t.Fatal(err)
	}
	ed.UnitKind = ""
	ed.UnitIndex = 0
	f.UnitKind = ""
	f.UnitIndex = 0
	if _, err = src.AddEdition(ctx, ed); err != nil {
		t.Fatal(err)
	}
	if _, err = src.AddMediaFile(ctx, f); err != nil {
		t.Fatal(err)
	}
	backup := t.TempDir()
	if _, err = src.ExportLibraryMetadataSnapshot(ctx, backup, legacyLibrary, true); err != nil {
		t.Fatal(err)
	}
	dst, _ := newTestStore(t)
	if _, err = dst.ImportLibraryMetadataSnapshot(ctx, backup, "", t.TempDir(), true); err != nil {
		t.Fatal(err)
	}
	for _, s := range []*Store{src, dst} {
		w, err := s.GetWork(ctx, legacyWork)
		if err != nil || w.DomainMetaJSON != meta {
			t.Fatalf("metadata %q: %v", w.DomainMetaJSON, err)
		}
		got, err := s.GetSyncMediaFile(ctx, legacyFile)
		if err != nil || got.UnitIndex != 7 || got.UnitKind != "chapter" || got.PartNumber != 2 || got.SyncFileID != legacySync {
			t.Fatalf("file %+v: %v", got, err)
		}
		rows, err := s.ListEditionSyncRecords(ctx, legacyWork, false)
		if err != nil || len(rows) != 1 || rows[0].UnitIndex != 7 || rows[0].UnitKind != "chapter" || rows[0].EditionID != legacyEdition {
			t.Fatalf("editions %+v: %v", rows, err)
		}
	}
}

// TestOutOfOrderProgressReplay keeps history events independent from current edition position.
func TestOutOfOrderProgressReplay(t *testing.T) {
	ctx := t.Context()
	s, _ := newTestStore(t)
	earlier := UserdataOp{Seq: 1, EntityKind: "edition_progress", EntityID: string(legacyEdition), OpJSON: `{"mediaId":"` + string(legacyWork) + `","eventId":"session-one","positionMs":92000,"durationMs":100000,"playCount":1,"rewatchEpoch":0}`, DeviceID: legacyNode, LogicalRev: 1, CreatedAt: 100}
	current := UserdataOp{Seq: 2, EntityKind: "edition_progress", EntityID: string(legacyEdition), OpJSON: `{"mediaId":"` + string(legacyWork) + `","eventId":"session-two","positionMs":2000,"durationMs":100000,"playCount":2,"rewatchEpoch":1}`, DeviceID: legacyNode, LogicalRev: 2, CreatedAt: 5500}
	for _, batch := range [][]UserdataOp{{current}, {earlier}, {current, earlier, current}} {
		if _, err := s.ApplyPeerUserdataOps(ctx, legacyNode, batch); err != nil {
			t.Fatal(err)
		}
	}
	p, err := s.GetEditionProgress(ctx, legacyEdition)
	if err != nil || p.PositionMs != 2000 || p.RewatchEpoch != 1 || p.PlayCount != 2 {
		t.Fatalf("progress %+v: %v", p, err)
	}
	h, err := s.ListWatchHistory(ctx, 10, 0)
	if err != nil || len(h) != 2 || h[0].EventID != "session-two" || h[1].EventID != "session-one" {
		t.Errorf("out-of-order history %+v: %v", h, err)
	}
	ops, err := s.UserdataOpsSince(ctx, 0, 10)
	if err != nil || len(ops) != 2 {
		t.Errorf("transitive oplog %d, want 2: %v", len(ops), err)
	}
}
