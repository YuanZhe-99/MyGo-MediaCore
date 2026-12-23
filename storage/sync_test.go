package storage

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
)

func filterMigrations(migs []migration, maxVer int) []migration {
	var out []migration
	for _, m := range migs {
		if m.version <= maxVer {
			out = append(out, m)
		}
	}
	return out
}

func TestMigrationsV2V9V4ToLatest(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbDir := filepath.Join(dir, "db")
	if err := os.MkdirAll(dbDir, 0o700); err != nil {
		t.Fatal(err)
	}
	now := func() int64 { return 1700000000 }
	localNode := identity.NewNodeID()
	devB := identity.NewNodeID()
	peerWin := identity.NewNodeID()
	peerAnd := identity.NewNodeID()
	peerIOS := identity.NewNodeID()

	libIdx := identity.NewLibraryID()
	libOrg := identity.NewLibraryID()
	libCustom := identity.NewLibraryID()
	mid1, _ := identity.MediaIDForCode(identity.NamespaceStandard, "MEDIA-101")
	ed1 := identity.NewEditionID()
	ed2 := identity.NewEditionID()
	fAvail := identity.NewFileID()
	fOff := identity.NewFileID()
	fCache := identity.NewFileID()

	// Seed catalog.db v2.
	catDB, err := openSQLite(ctx, filepath.Join(dbDir, "catalog.db"), filterMigrations(catalogMigrations, 2), now)
	if err != nil {
		t.Fatalf("open v2 catalog: %v", err)
	}
	if _, err := catDB.ExecContext(ctx, `
		INSERT INTO catalog_entries (media_id, node_id, library_id, namespace, code, availability, metadata_revision, seq, deleted, updated_at)
		VALUES (?, ?, ?, 'std', 'MEDIA-101', 1, 1, 1, 0, 100)`, string(mid1), string(localNode), string(libIdx)); err != nil {
		t.Fatal(err)
	}
	_ = catDB.Close()

	// Seed media.db v9.
	medDB, err := openSQLite(ctx, filepath.Join(dbDir, "media.db"), filterMigrations(mediaMigrations, 9), now)
	if err != nil {
		t.Fatalf("open v9 media: %v", err)
	}
	for _, st := range []struct {
		q    string
		args []any
	}{
		{`INSERT INTO libraries (library_id, name, mode, path_template, created_at, updated_at) VALUES (?, 'Idx', 'index_only', '{Studio}/{Code}/{Code}.{Ext}', 1, 1)`, []any{string(libIdx)}},
		{`INSERT INTO libraries (library_id, name, mode, path_template, created_at, updated_at) VALUES (?, 'Org', 'organize', '{Studio}/{Code}/{Code}.{Ext}', 2, 2)`, []any{string(libOrg)}},
		{`INSERT INTO libraries (library_id, name, mode, path_template, created_at, updated_at) VALUES (?, 'Custom', 'index_only', 'Custom/{Code}.{Ext}', 3, 3)`, []any{string(libCustom)}},
		{`INSERT INTO library_roots (library_id, root_path, available) VALUES (?, '/lib', 1)`, []any{string(libIdx)}},
		{`INSERT INTO works (media_id, namespace, code, title, updated_at) VALUES (?, 'std', 'MEDIA-101', 'Synthetic', 10)`, []any{string(mid1)}},
		{`INSERT INTO editions (edition_id, media_id, label, cut_kind, duration_ms, created_at) VALUES (?, ?, 'Std', 'standard', 3600000, 10)`, []any{string(ed1), string(mid1)}},
		{`INSERT INTO editions (edition_id, media_id, label, cut_kind, duration_ms, created_at) VALUES (?, ?, 'Alt', 'uncut', 4000000, 11)`, []any{string(ed2), string(mid1)}},
		{`INSERT INTO media_files (file_id, media_id, edition_id, library_id, root_path, rel_path, file_role, available, updated_at) VALUES (?, ?, ?, ?, '/lib', 'a.mp4', 'original', 1, 10)`, []any{string(fAvail), string(mid1), string(ed1), string(libIdx)}},
		{`INSERT INTO media_files (file_id, media_id, edition_id, library_id, root_path, rel_path, file_role, available, updated_at) VALUES (?, ?, ?, ?, '/lib', 'b.mp4', 'original', 0, 10)`, []any{string(fOff), string(mid1), string(ed1), string(libIdx)}},
		{`INSERT INTO media_files (file_id, media_id, edition_id, library_id, root_path, rel_path, file_role, available, updated_at) VALUES (?, ?, ?, ?, '/lib', 'c.mp4', 'offline_cache', 1, 10)`, []any{string(fCache), string(mid1), string(ed1), string(libIdx)}},
		{`INSERT INTO paired_peers (node_id, display_name, address, cert_sha256, platform, paired_at) VALUES (?, 'Win', '127.0.0.1:1', 'aa', 'windows', 1)`, []any{string(peerWin)}},
		{`INSERT INTO paired_peers (node_id, display_name, address, cert_sha256, platform, paired_at) VALUES (?, 'And', '127.0.0.1:2', 'bb', 'Android 15', 1)`, []any{string(peerAnd)}},
		{`INSERT INTO paired_peers (node_id, display_name, address, cert_sha256, platform, paired_at) VALUES (?, 'iOS', '127.0.0.1:3', 'cc', 'iOS 18', 1)`, []any{string(peerIOS)}},
		{`INSERT INTO peer_library_permissions (node_id, library_id, can_browse, can_play, can_backup, can_files) VALUES (?, ?, 1, 1, 1, 1)`, []any{string(peerWin), string(libIdx)}},
		{`INSERT INTO peer_library_permissions (node_id, library_id, can_browse, can_play, can_av1) VALUES (?, ?, 0, 0, 1)`, []any{string(peerAnd), string(libIdx)}},
		{`INSERT INTO backup_rules (rule_id, library_id, target_node_id, mode, updated_at) VALUES ('rule-1', ?, ?, 'full', 1)`, []any{string(libIdx), string(peerWin)}},
		{`INSERT INTO backup_copies (copy_id, rule_id, media_id, edition_id, src_file_id, target_node_id, remote_file_id, verified) VALUES ('copy-1', 'rule-1', ?, ?, ?, ?, 'rf', 1)`, []any{string(mid1), string(ed1), string(fAvail), string(peerWin)}},
		{`INSERT INTO backup_metadata_snapshots (snapshot_id, source_node_id, source_library_id, target_library_id, payload_sha256, size_bytes, file_path, created_at) VALUES ('snap-1', ?, ?, ?, 'deadbeef', 12, '/snap', 1)`, []any{string(localNode), string(libIdx), string(libIdx)}},
		{`INSERT INTO restore_drills (drill_id, checked_files, passed_files, snapshot_ok, status, summary, created_at) VALUES ('drill-1', 1, 1, 1, 'passed', 'ok', 1)`, nil},
	} {
		if _, err := medDB.ExecContext(ctx, st.q, st.args...); err != nil {
			t.Fatalf("seed v9 media (%s): %v", st.q, err)
		}
	}
	_ = medDB.Close()

	// Seed userdata.db v4 with duplicate watch_history + imp:% row + another device + interleaved edition.
	udDB, err := openSQLite(ctx, filepath.Join(dbDir, "userdata.db"), filterMigrations(userdataMigrations, 4), now)
	if err != nil {
		t.Fatalf("open v4 userdata: %v", err)
	}
	for _, st := range []struct {
		id, dev string
		ed      identity.EditionID
		ts      int64
	}{
		{"e1", string(localNode), ed1, 1000},
		{"e2", string(localNode), ed1, 1500},
		{"imp:source:1", string(localNode), ed1, 1600},
		{"e3", string(localNode), ed1, 2000},
		{"e4", string(localNode), ed1, 4500}, // > 1800s after e3
		{"e5", string(localNode), ed2, 4600}, // different edition
		{"b1", string(devB), ed1, 1100},      // different device
	} {
		if _, err := udDB.ExecContext(ctx, `
			INSERT INTO watch_history (event_id, media_id, edition_id, position_ms, played_at, device_id)
			VALUES (?, ?, ?, 100, ?, ?)`, st.id, string(mid1), string(st.ed), st.ts, st.dev); err != nil {
			t.Fatal(err)
		}
	}
	_ = udDB.Close()

	// Open with latest migrations.
	s, err := Open(ctx, dir, localNode, func() time.Time { return time.Unix(1700001000, 0).UTC() })
	if err != nil {
		t.Fatalf("Open (v2/v9/v4 -> latest): %v", err)
	}
	defer s.Close()

	// Pre-migrate backup must exist and pass integrity_check.
	if err := ValidateSnapshotDir(ctx, filepath.Join(dir, "upgrade-backup-pre-migrate")); err != nil {
		t.Fatalf("pre-migrate backup invalid: %v", err)
	}

	// Verify schema versions.
	var cv, mv, uv int
	_ = s.catalogDB.QueryRowContext(ctx, `SELECT MAX(version) FROM schema_migrations`).Scan(&cv)
	_ = s.mediaDB.QueryRowContext(ctx, `SELECT MAX(version) FROM schema_migrations`).Scan(&mv)
	_ = s.userdataDB.QueryRowContext(ctx, `SELECT MAX(version) FROM schema_migrations`).Scan(&uv)
	if cv != 3 || mv != mediaMigrations[len(mediaMigrations)-1].version || uv != 5 {
		t.Fatalf("versions = (cat=%d, med=%d, ud=%d), want latest versions", cv, mv, uv)
	}

	// Verify catalog indexes & sync_group_id.
	for _, idx := range []string{"idx_catalog_node_lib", "idx_catalog_sync_group"} {
		var name string
		if err := s.catalogDB.QueryRowContext(ctx, `SELECT name FROM sqlite_master WHERE type='index' AND name=?`, idx).Scan(&name); err != nil {
			t.Fatalf("missing catalog index %s: %v", idx, err)
		}
	}
	// Verify media_files derived_sha partial index.
	var idxName string
	if err := s.mediaDB.QueryRowContext(ctx, `SELECT name FROM sqlite_master WHERE type='index' AND name='idx_media_files_derived_sha'`).Scan(&idxName); err != nil {
		t.Fatalf("missing idx_media_files_derived_sha: %v", err)
	}

	// Verify library organize_template_rev backfill.
	lIdx, _ := s.GetLibrary(ctx, libIdx)
	lOrg, _ := s.GetLibrary(ctx, libOrg)
	lCus, _ := s.GetLibrary(ctx, libCustom)
	if lIdx.OrganizeTemplateRev != 0 || lOrg.OrganizeTemplateRev != 1 || lCus.OrganizeTemplateRev != 1 {
		t.Fatalf("organize_template_rev backfill = (%d, %d, %d), want (0, 1, 1)", lIdx.OrganizeTemplateRev, lOrg.OrganizeTemplateRev, lCus.OrganizeTemplateRev)
	}

	// Verify media_files sync_file_id & content_rev backfill.
	sfA, _ := s.GetSyncMediaFile(ctx, fAvail)
	sfO, _ := s.GetSyncMediaFile(ctx, fOff)
	sfC, _ := s.GetSyncMediaFile(ctx, fCache)
	if sfA.SyncFileID != string(fAvail) || sfA.ContentRev != 1 {
		t.Fatalf("avail file backfill = %+v", sfA)
	}
	if sfO.SyncFileID != string(fOff) || sfO.ContentRev != 0 {
		t.Fatalf("offline file backfill = %+v", sfO)
	}
	if sfC.SyncFileID != "" {
		t.Fatalf("offline_cache file should have empty sync_file_id, got %q", sfC.SyncFileID)
	}

	// Verify paired_peers device_kind backfill.
	pW, _ := s.GetPairedPeer(ctx, peerWin)
	pA, _ := s.GetPairedPeer(ctx, peerAnd)
	pI, _ := s.GetPairedPeer(ctx, peerIOS)
	if pW.DeviceKind != DeviceKindDesktop || pA.DeviceKind != DeviceKindMobile || pI.DeviceKind != DeviceKindMobile {
		t.Fatalf("device_kind backfill = (%s, %s, %s)", pW.DeviceKind, pA.DeviceKind, pI.DeviceKind)
	}

	// Verify peer_library_permissions backfill (Migration 20) -> stream + av1 + download + userdata, never auto-sync!
	permW, _ := s.GetPeerLibraryPermission(ctx, peerWin, libIdx)
	permA, _ := s.GetPeerLibraryPermission(ctx, peerAnd, libIdx)
	permI, _ := s.GetPeerLibraryPermission(ctx, peerIOS, libCustom)
	if permW.SyncMode != SyncModeStream || permW.CanSync || !permW.CanBrowse || !permW.CanPlay || !permW.CanAV1 || !permW.CanDownload {
		t.Fatalf("existing browse/backup grant must backfill to stream+av1+download (never sync), got %+v", permW)
	}
	if permA.SyncMode != SyncModeStream || permA.CanSync || !permA.CanBrowse || !permA.CanPlay || !permA.CanAV1 || !permA.CanDownload {
		t.Fatalf("existing paired peer must upgrade to default stream+av1+download, got %+v", permA)
	}
	if permI.SyncMode != SyncModeStream || permI.CanSync || !permI.CanDownload {
		t.Fatalf("previously permissionless paired peer must backfill to stream+download, got %+v", permI)
	}
	if !pW.CanSyncUserdata || !pA.CanSyncUserdata || !pI.CanSyncUserdata {
		t.Fatalf("all paired peers must have can_sync_userdata=true after migration 20")
	}

	// Verify legacy backup tables preserved intact.
	for _, tbl := range []string{"backup_rules", "backup_copies", "backup_metadata_snapshots", "restore_drills"} {
		var cnt int
		if err := s.mediaDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM `+tbl).Scan(&cnt); err != nil || cnt != 1 {
			t.Fatalf("legacy table %s count=%d err=%v, want 1", tbl, cnt, err)
		}
	}

	// Verify userdata watch_history v5 collapse & no session_id column.
	tx, _ := s.userdataDB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	hasSession := tableHasColumnTx(ctx, tx, "main", "watch_history", "session_id")
	_ = tx.Rollback()
	if hasSession {
		t.Fatal("watch_history must NOT have session_id column in unified v5")
	}
	hist, err := s.ListWatchHistory(ctx, 50, 0)
	if err != nil {
		t.Fatal(err)
	}
	var gotIDs []string
	for _, h := range hist {
		gotIDs = append(gotIDs, h.EventID)
		if h.UpdatedAt.Unix() != h.PlayedAt.Unix() || h.LogicalRev != 1 {
			t.Fatalf("watch_history backfill mismatch for %s: %+v", h.EventID, h)
		}
	}
	slices.Sort(gotIDs)
	wantIDs := []string{"b1", "e3", "e4", "e5", "imp:source:1"}
	if !slices.Equal(gotIDs, wantIDs) {
		t.Fatalf("watch_history after v5 collapse = %v, want %v", gotIDs, wantIDs)
	}
}

func TestSyncLibraryGuardSurvivesDeleteAndCRUD(t *testing.T) {
	s, advance := newTestStore(t)
	ctx := context.Background()
	root1 := t.TempDir()
	root2 := t.TempDir()

	lib, err := s.CreateLibrary(ctx, Library{Name: "Main", Roots: []string{root1}})
	if err != nil {
		t.Fatal(err)
	}
	if !lib.MoveSidecars || !lib.SanitizeFilenames || lib.FetchSourceScope != "default" || lib.FetchMode != "missing" {
		t.Fatalf("unexpected CreateLibrary defaults: %+v", lib)
	}
	lib, err = s.RenameLibrary(ctx, lib.LibraryID, "Renamed")
	if err != nil || lib.Name != "Renamed" {
		t.Fatalf("RenameLibrary = (%+v, %v)", lib, err)
	}
	lib, err = s.AddLibraryRoot(ctx, lib.LibraryID, root2)
	if err != nil || len(lib.Roots) != 2 {
		t.Fatalf("AddLibraryRoot = (%+v, %v)", lib, err)
	}
	if err := s.UpdateLibraryRootMarker(ctx, lib.LibraryID, root1, "tok-123", true, s.clock()); err != nil {
		t.Fatal(err)
	}
	roots, err := s.ListLibraryRoots(ctx, lib.LibraryID)
	if err != nil || len(roots) != 2 {
		t.Fatalf("ListLibraryRoots = (%+v, %v)", roots, err)
	}
	if err := s.RemoveLibraryRoot(ctx, lib.LibraryID, root2); err != nil {
		t.Fatal(err)
	}
	if err := s.SetLibrarySyncGroup(ctx, lib.LibraryID, "grp-1"); err != nil {
		t.Fatal(err)
	}

	mid, _ := identity.MediaIDForCode(identity.NamespaceStandard, "GRD-001")
	_, _ = s.UpsertWork(ctx, WorkMetadataUpdate{MediaID: mid, Namespace: "std", Code: "GRD-001", Source: SourceUser})
	ed, _ := s.AddEdition(ctx, identity.Edition{MediaID: mid, Label: "Std", DurationMs: 600_000})
	_, _ = s.AddMediaFile(ctx, identity.MediaFile{MediaID: mid, EditionID: ed.EditionID, LibraryID: lib.LibraryID, RootPath: root1, RelPath: "g.mp4", Available: true})
	_, _ = s.UpsertLocalCatalogEntryWithGroup(ctx, mid, lib.LibraryID, "grp-1", "std", "GRD-001", AvailabilityAvailable, 1)

	peerPC := identity.NewNodeID()
	peerStream := identity.NewNodeID()
	peerPhone := identity.NewNodeID()
	_ = s.UpsertPairedPeer(ctx, PairedPeer{NodeID: peerPC, DisplayName: "PC", Address: "127.0.0.1:10", CertSHA256: "11", Platform: "linux"})
	_ = s.UpsertPairedPeer(ctx, PairedPeer{NodeID: peerStream, DisplayName: "Stream", Address: "127.0.0.1:11", CertSHA256: "22", Platform: "darwin"})
	_ = s.UpsertPairedPeer(ctx, PairedPeer{NodeID: peerPhone, DisplayName: "Phone", Address: "127.0.0.1:12", CertSHA256: "33", Platform: "android"})

	if _, err := s.SetPeerLibrarySyncMode(ctx, peerPhone, lib.LibraryID, SyncModeSync, "", "grp-1", false); !errors.Is(err, ErrMobileSyncUnsupported) {
		t.Fatalf("expected ErrMobileSyncUnsupported for mobile peer, got %v", err)
	}
	remoteLib := identity.NewLibraryID()
	if _, err := s.SetPeerLibrarySyncMode(ctx, peerPC, lib.LibraryID, SyncModeSync, remoteLib, "grp-1", true); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SetPeerLibrarySyncMode(ctx, peerStream, lib.LibraryID, SyncModeStream, "", "", false); err != nil {
		t.Fatal(err)
	}
	if p, _ := s.GetPairedPeer(ctx, peerPC); !p.CanSyncUserdata {
		t.Fatal("expected can_sync_userdata=true after enabling sync mode")
	}

	advance(time.Minute)
	guard, err := s.DeleteLibraryWithGuard(ctx, lib.LibraryID, GuardReasonLibraryRemoved, "user deleted /Users/secret/file")
	if err != nil {
		t.Fatalf("DeleteLibraryWithGuard: %v", err)
	}
	if guard == nil || !guard.Paused || guard.Reason != GuardReasonLibraryRemoved || guard.GuardRev != 1 {
		t.Fatalf("unexpected guard: %+v", guard)
	}
	if len(guard.PeerBindings) != 1 || guard.PeerBindings[0].NodeID != peerPC || guard.PeerBindings[0].RemoteLibraryID != remoteLib {
		t.Fatalf("guard PeerBindings = %+v, want only peerPC", guard.PeerBindings)
	}
	if strings.Contains(guard.Detail, "/Users/secret") {
		t.Fatalf("guard detail was not redacted: %q", guard.Detail)
	}
	// Guard survives in SQLite after DELETE FROM libraries.
	loaded, ok, err := s.GetSyncLibraryGuard(ctx, lib.LibraryID)
	if err != nil || !ok || !loaded.Paused || loaded.LibraryName != "Renamed" {
		t.Fatalf("GetSyncLibraryGuard = (%+v, %v, %v)", loaded, ok, err)
	}
	// Library is gone, local catalog marked deleted, zero tombstones created.
	if _, err := s.GetLibrary(ctx, lib.LibraryID); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected library deleted, got %v", err)
	}
	page, _ := s.QueryGlobalCatalog(ctx, CatalogQuery{Scope: "all"})
	if page.Total != 0 {
		t.Fatalf("expected 0 catalog entries after library delete, got %+v", page)
	}
	var tombCnt int
	_ = s.mediaDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM sync_file_tombstones`).Scan(&tombCnt)
	if tombCnt != 0 {
		t.Fatalf("DeleteLibraryWithGuard must emit 0 tombstones, got %d", tombCnt)
	}

	// Deleting a library with no sync peers produces nil guard.
	lib2, _ := s.CreateLibrary(ctx, Library{Name: "Solo"})
	g2, err := s.DeleteLibraryWithGuard(ctx, lib2.LibraryID, "", "")
	if err != nil || g2 != nil {
		t.Fatalf("expected nil guard for solo library, got (%+v, %v)", g2, err)
	}
	// Raw DELETE FROM libraries also preserves an explicit guard.
	lib3, _ := s.CreateLibrary(ctx, Library{Name: "Raw"})
	_ = s.UpsertSyncLibraryGuard(ctx, SyncLibraryGuard{LibraryID: lib3.LibraryID, Paused: true, Reason: GuardReasonRootMissing, GuardRev: 2})
	if _, err := s.mediaDB.ExecContext(ctx, `DELETE FROM libraries WHERE library_id = ?`, string(lib3.LibraryID)); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := s.GetSyncLibraryGuard(ctx, lib3.LibraryID); !ok {
		t.Fatal("guard did not survive raw DELETE FROM libraries")
	}
}

func TestWatchHistoryCoalescingThrottleAndTransitiveReplay(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	advance := func(d time.Duration) { now = now.Add(d) }

	stA, err := Open(ctx, t.TempDir(), identity.NewNodeID(), clock)
	if err != nil {
		t.Fatal(err)
	}
	defer stA.Close()
	stB, err := Open(ctx, t.TempDir(), identity.NewNodeID(), clock)
	if err != nil {
		t.Fatal(err)
	}
	defer stB.Close()
	stC, err := Open(ctx, t.TempDir(), identity.NewNodeID(), clock)
	if err != nil {
		t.Fatal(err)
	}
	defer stC.Close()

	mid, _ := identity.MediaIDForCode("std", "WCH-001")
	ed := identity.NewEditionID()

	countOps := func(s *Store) int {
		ops, err := s.UserdataOpsSince(ctx, 0, 1000)
		if err != nil {
			t.Fatal(err)
		}
		return len(ops)
	}

	// 1. First write emits 1 op and 1 watch_history row.
	p1, err := stA.RecordEditionProgress(ctx, mid, ed, 10_000, 100_000, false)
	if err != nil || p1.LogicalRev != 1 || countOps(stA) != 1 {
		t.Fatalf("first write: p=%+v ops=%d err=%v", p1, countOps(stA), err)
	}
	// 2. Identical write is a strict no-op.
	pNoop, err := stA.RecordEditionProgress(ctx, mid, ed, 10_000, 100_000, false)
	if err != nil || pNoop.LogicalRev != 1 || countOps(stA) != 1 {
		t.Fatalf("noop write: p=%+v ops=%d err=%v", pNoop, countOps(stA), err)
	}
	// 3. Small tick (+2s, dt=5s): coalesces watch_history (bumps logical_rev), throttles oplog.
	advance(5 * time.Second)
	if _, err := stA.RecordEditionProgress(ctx, mid, ed, 12_000, 100_000, false); err != nil {
		t.Fatal(err)
	}
	hist, _ := stA.ListWatchHistory(ctx, 10, 0)
	if len(hist) != 1 || hist[0].PositionMs != 12_000 || hist[0].LogicalRev != 2 || hist[0].UpdatedAt.Unix() != now.Unix() {
		t.Fatalf("coalesced history = %+v", hist)
	}
	evID1 := hist[0].EventID
	if countOps(stA) != 1 {
		t.Fatalf("expected oplog throttled at 1, got %d", countOps(stA))
	}
	// 4. Crossing |delta| >= 15s from last emitted (10s -> 26s) emits oplog.
	advance(5 * time.Second)
	if _, err := stA.RecordEditionProgress(ctx, mid, ed, 26_000, 100_000, false); err != nil {
		t.Fatal(err)
	}
	if countOps(stA) != 2 {
		t.Fatalf("expected oplog emitted on >=15s delta, got %d", countOps(stA))
	}
	// 5. Crossing dt >= 30s emits oplog even for +1s delta.
	advance(31 * time.Second)
	if _, err := stA.RecordEditionProgress(ctx, mid, ed, 27_000, 100_000, false); err != nil {
		t.Fatal(err)
	}
	if countOps(stA) != 3 {
		t.Fatalf("expected oplog emitted on >=30s dt, got %d", countOps(stA))
	}
	// 6. ForceFlush emits even with tiny delta and dt=1s.
	advance(time.Second)
	if _, err := stA.RecordEditionProgressWithOpts(ctx, mid, ed, 27_500, 100_000, false, EditionProgressOptions{ForceFlush: true}); err != nil {
		t.Fatal(err)
	}
	if countOps(stA) != 4 {
		t.Fatalf("expected ForceFlush to emit oplog, got %d", countOps(stA))
	}
	// 7. Rapid scrub guard inside same session: 96% -> 10% -> 96% keeps play_count=1, rewatch_epoch=0.
	advance(2 * time.Second)
	pc1, _ := stA.RecordEditionProgress(ctx, mid, ed, 96_000, 100_000, true)
	advance(2 * time.Second)
	pc2, _ := stA.RecordEditionProgress(ctx, mid, ed, 10_000, 100_000, false)
	advance(2 * time.Second)
	pc3, _ := stA.RecordEditionProgress(ctx, mid, ed, 97_000, 100_000, true)
	if pc1.PlayCount != 1 || pc2.RewatchEpoch != 0 || pc3.PlayCount != 1 {
		t.Fatalf("rapid scrub guard failed: pc1=%+v pc2=%+v pc3=%+v", pc1, pc2, pc3)
	}
	// Still 1 coalesced watch_history row.
	if hist, _ = stA.ListWatchHistory(ctx, 10, 0); len(hist) != 1 || hist[0].EventID != evID1 {
		t.Fatalf("expected single coalesced row %s, got %+v", evID1, hist)
	}
	// 8. Deleting the row prevents future same-window writes from reusing it (#21).
	advance(2 * time.Second)
	if err := stA.DeleteWatchHistoryEntry(ctx, evID1); err != nil {
		t.Fatal(err)
	}
	if hist, _ = stA.ListWatchHistory(ctx, 10, 0); len(hist) != 0 {
		t.Fatalf("expected 0 active history rows after delete, got %+v", hist)
	}
	// New session (>30m) starts fresh event_id, increments rewatch_epoch and play_count.
	advance(31 * time.Minute)
	rw1, _ := stA.RecordEditionProgress(ctx, mid, ed, 5_000, 100_000, false)
	advance(5 * time.Second)
	rw2, _ := stA.RecordEditionProgress(ctx, mid, ed, 98_000, 100_000, true)
	if rw1.RewatchEpoch != 1 || rw2.PlayCount != 2 {
		t.Fatalf("new session rewatch failed: rw1=%+v rw2=%+v", rw1, rw2)
	}
	hist, _ = stA.ListWatchHistory(ctx, 10, 0)
	if len(hist) != 1 || hist[0].EventID == evID1 {
		t.Fatalf("expected fresh event_id after delete + 30m, got %+v", hist)
	}

	// 9. 3-PC transitive replay A -> B -> C, delete tombstone prevents resurrection, no echo to A.
	opsA, _ := stA.UserdataOpsSince(ctx, 0, 1000)
	appliedB, err := stB.ApplyPeerUserdataOps(ctx, stA.LocalNode(), opsA)
	if err != nil || appliedB == 0 {
		t.Fatalf("ApplyPeerUserdataOps A->B = (%d, %v)", appliedB, err)
	}
	// Re-applying same opsA on B is a strict no-op (zero extra oplog).
	opsBBefore := countOps(stB)
	if appliedAgain, _ := stB.ApplyPeerUserdataOps(ctx, stA.LocalNode(), opsA); appliedAgain != 0 || countOps(stB) != opsBBefore {
		t.Fatalf("duplicate A->B replay applied=%d ops=%d->%d", appliedAgain, opsBBefore, countOps(stB))
	}
	// Echo skip for A on B returns 0 ops while advancing nextSeq.
	forA, nextA, hasMoreA, err := stB.UserdataOpsSinceExcluding(ctx, stA.LocalNode(), 0, 100)
	if err != nil || len(forA) != 0 || hasMoreA || nextA == 0 {
		t.Fatalf("echo skip for A = (len=%d, next=%d, more=%v, err=%v)", len(forA), nextA, hasMoreA, err)
	}
	// For C, B forwards A's ops preserving DeviceID == stA.LocalNode().
	forC, _, _, err := stB.UserdataOpsSinceExcluding(ctx, stC.LocalNode(), 0, 100)
	if err != nil || len(forC) == 0 || forC[0].DeviceID != stA.LocalNode() {
		t.Fatalf("transitive ops for C = %+v err=%v", forC, err)
	}
	if _, err := stC.ApplyPeerUserdataOps(ctx, stB.LocalNode(), forC); err != nil {
		t.Fatal(err)
	}
	// On C, evID1 must remain deleted (not resurrected) and only the second event is active.
	histC, _ := stC.ListWatchHistory(ctx, 10, 0)
	if len(histC) != 1 || histC[0].EventID == evID1 {
		t.Fatalf("C watch_history = %+v, want only second event", histC)
	}
	// ClearWatchHistory tombstones remaining row and emits oplog.
	beforeClear := countOps(stC)
	if err := stC.ClearWatchHistory(ctx); err != nil {
		t.Fatal(err)
	}
	if hc, _ := stC.ListWatchHistory(ctx, 10, 0); len(hc) != 0 || countOps(stC) != beforeClear+1 {
		t.Fatalf("ClearWatchHistory failed: len=%d ops=%d->%d", len(hc), beforeClear, countOps(stC))
	}
}

func TestDeleteMediaFileAndReconcileGhostCleanup(t *testing.T) {
	s, _ := newTestStore(t)
	ctx := context.Background()
	lib, _ := s.CreateLibrary(ctx, Library{Name: "Main", Roots: []string{t.TempDir()}})
	mid, _ := identity.MediaIDForCode("std", "DEL-001")
	_, _ = s.UpsertWork(ctx, WorkMetadataUpdate{MediaID: mid, Namespace: "std", Code: "DEL-001", Source: SourceUser})
	ed, _ := s.AddEdition(ctx, identity.Edition{MediaID: mid, Label: "Std", DurationMs: 600_000})
	f1, _ := s.AddMediaFile(ctx, identity.MediaFile{MediaID: mid, EditionID: ed.EditionID, LibraryID: lib.LibraryID, RootPath: lib.Roots[0], RelPath: "1.mp4", Available: true})
	f2, _ := s.AddMediaFile(ctx, identity.MediaFile{MediaID: mid, EditionID: ed.EditionID, LibraryID: lib.LibraryID, RootPath: lib.Roots[0], RelPath: "2.mp4", Available: false})
	_, _ = s.UpsertLocalCatalogEntry(ctx, mid, lib.LibraryID, "std", "DEL-001", AvailabilityAvailable, 1)

	// Delete f1 while f2 (unavailable) still exists -> availability=0, deleted=0.
	if err := s.DeleteMediaFile(ctx, f1.FileID); err != nil {
		t.Fatal(err)
	}
	var avail, del int
	_ = s.catalogDB.QueryRowContext(ctx, `SELECT availability, deleted FROM catalog_entries WHERE media_id=? AND library_id=?`, string(mid), string(lib.LibraryID)).Scan(&avail, &del)
	if avail != 0 || del != 0 {
		t.Fatalf("with 1 unavailable file remaining got (avail=%d, del=%d), want (0, 0)", avail, del)
	}

	// Delete last file f2 -> must call MarkLocalCatalogDeleted (deleted=1, NOT ghost row!).
	if err := s.DeleteMediaFile(ctx, f2.FileID); err != nil {
		t.Fatal(err)
	}
	_ = s.catalogDB.QueryRowContext(ctx, `SELECT availability, deleted FROM catalog_entries WHERE media_id=? AND library_id=?`, string(mid), string(lib.LibraryID)).Scan(&avail, &del)
	if del != 1 {
		t.Fatalf("after deleting last file expected deleted=1, got (avail=%d, del=%d)", avail, del)
	}

	// Re-insert active catalog row while works row still exists but 0 media_files exist -> ReconcileCatalog deletes it.
	_, _ = s.UpsertLocalCatalogEntry(ctx, mid, lib.LibraryID, "std", "DEL-001", AvailabilityUnavailable, 1)
	repaired, err := s.ReconcileCatalog(ctx)
	if err != nil || repaired != 1 {
		t.Fatalf("ReconcileCatalog = (%d, %v), want (1, nil)", repaired, err)
	}
	_ = s.catalogDB.QueryRowContext(ctx, `SELECT deleted FROM catalog_entries WHERE media_id=? AND library_id=?`, string(mid), string(lib.LibraryID)).Scan(&del)
	if del != 1 {
		t.Fatalf("ReconcileCatalog left ghost row with deleted=%d", del)
	}
}

func TestAddMediaFileRolePreservationAndWorkFieldsClear(t *testing.T) {
	s, _ := newTestStore(t)
	ctx := context.Background()
	lib, _ := s.CreateLibrary(ctx, Library{Name: "Main", Roots: []string{t.TempDir()}})
	mid, _ := identity.MediaIDForCode("std", "ROL-001")
	_, _ = s.UpsertWork(ctx, WorkMetadataUpdate{MediaID: mid, Namespace: "std", Code: "ROL-001", Title: "T", Synopsis: "S", Source: SourceUser})
	ed, _ := s.AddEdition(ctx, identity.Edition{MediaID: mid, Label: "Std", DurationMs: 600_000})

	// Explicit FileRoleOriginal with OriginFileID stays original.
	f1, err := s.AddMediaFile(ctx, identity.MediaFile{
		MediaID: mid, EditionID: ed.EditionID, LibraryID: lib.LibraryID,
		RootPath: lib.Roots[0], RelPath: "sync.mp4", OriginFileID: identity.NewFileID(),
		FileRole: identity.FileRoleOriginal, Available: true,
	})
	if err != nil || f1.FileRole != identity.FileRoleOriginal {
		t.Fatalf("explicit original role = (%+v, %v)", f1.FileRole, err)
	}
	// Empty FileRole with OriginFileID defaults to backup_copy.
	f2, err := s.AddMediaFile(ctx, identity.MediaFile{
		MediaID: mid, EditionID: ed.EditionID, LibraryID: lib.LibraryID,
		RootPath: lib.Roots[0], RelPath: "bak.mp4", OriginFileID: identity.NewFileID(),
		ContentHash: "h1", Available: true,
	})
	if err != nil || f2.FileRole != identity.FileRoleBackupCopy {
		t.Fatalf("default backup role = (%+v, %v)", f2.FileRole, err)
	}
	// Re-adding with omitted FileRole preserves backup_copy.
	f2Rescan, _ := s.AddMediaFile(ctx, identity.MediaFile{
		MediaID: mid, EditionID: ed.EditionID, LibraryID: lib.LibraryID,
		RootPath: lib.Roots[0], RelPath: "bak.mp4", ContentHash: "h1", Available: true,
	})
	if f2Rescan.FileRole != identity.FileRoleBackupCopy {
		t.Fatalf("rescan should preserve backup_copy, got %q", f2Rescan.FileRole)
	}
	// Re-adding with explicit FileRoleOriginal promotes it.
	f2Promoted, _ := s.AddMediaFile(ctx, identity.MediaFile{
		MediaID: mid, EditionID: ed.EditionID, LibraryID: lib.LibraryID,
		RootPath: lib.Roots[0], RelPath: "bak.mp4", ContentHash: "h1", FileRole: identity.FileRoleOriginal, Available: true,
	})
	if f2Promoted.FileRole != identity.FileRoleOriginal {
		t.Fatalf("explicit role on update should set original, got %q", f2Promoted.FileRole)
	}

	// Field locks: unlock tombstones, does not block automated update.
	_ = s.SetFieldLock(ctx, mid, "title", true)
	w, err := s.UpdateWorkFields(ctx, mid, map[string]string{"title": "", "synopsis": ""}, SourceFetch)
	if err != nil || w.Title != "T" || w.Synopsis != "" {
		t.Fatalf("UpdateWorkFields with lock = (%+v, %v)", w, err)
	}
	_ = s.SetFieldLock(ctx, mid, "title", false)
	if locks, _ := s.ListFieldLocks(ctx, mid); len(locks) != 0 {
		t.Fatalf("expected 0 active locks after unlock, got %v", locks)
	}
	if allLocks, _ := s.ListFieldLockRecords(ctx, mid, true); len(allLocks) != 1 || !allLocks[0].Deleted || allLocks[0].LogicalRev != 2 {
		t.Fatalf("expected tombstoned lock record, got %+v", allLocks)
	}
	w, _ = s.UpdateWorkFields(ctx, mid, map[string]string{"title": ""}, SourceFetch)
	if w.Title != "" {
		t.Fatalf("expected title cleared after unlock tombstone, got %q", w.Title)
	}
	// Editions soft delete.
	if err := s.SoftDeleteEdition(ctx, ed.EditionID); err != nil {
		t.Fatal(err)
	}
	if eds, _ := s.ListEditions(ctx, mid); len(eds) != 0 {
		t.Fatalf("expected 0 active editions, got %+v", eds)
	}
	if allEds, _ := s.ListEditionSyncRecords(ctx, mid, true); len(allEds) != 1 || !allEds[0].Deleted {
		t.Fatalf("expected tombstoned edition, got %+v", allEds)
	}
}

func TestMigrationHelpersAndRemapUserdataIDs(t *testing.T) {
	s, advance := newTestStore(t)
	ctx := context.Background()

	list1, created, err := s.EnsureCustomListByName(ctx, "  Watch Later ")
	if err != nil || !created || list1.Name != "Watch Later" {
		t.Fatalf("EnsureCustomListByName 1 = (%+v, %v, %v)", list1, created, err)
	}
	list2, created2, err := s.EnsureCustomListByName(ctx, "watch later")
	if err != nil || created2 || list2.ListID != list1.ListID {
		t.Fatalf("EnsureCustomListByName 2 = (%+v, %v, %v)", list2, created2, err)
	}

	mid1, _ := identity.MediaIDForCode("std", "MIG-001")
	mid2, _ := identity.MediaIDForCode("std", "MIG-002")
	added, err := s.AddCustomListItemIfAbsent(ctx, list1.ListID, mid1)
	if err != nil || !added {
		t.Fatalf("AddCustomListItemIfAbsent 1 = (%v, %v)", added, err)
	}
	opsBefore, _ := s.UserdataOpsSince(ctx, 0, 100)
	added2, err := s.AddCustomListItemIfAbsent(ctx, list1.ListID, mid1)
	opsAfter, _ := s.UserdataOpsSince(ctx, 0, 100)
	if err != nil || added2 || len(opsAfter) != len(opsBefore) {
		t.Fatalf("AddCustomListItemIfAbsent 2 must be strict no-op: added=%v ops=%d->%d err=%v", added2, len(opsBefore), len(opsAfter), err)
	}

	ed1 := identity.NewEditionID()
	ed2 := identity.NewEditionID()
	past := time.Date(2025, 1, 15, 8, 30, 0, 0, time.UTC)
	changed, err := s.ImportEditionProgressAt(ctx, "remote", "srv1", "item1", mid1, ed1, 45_000, 120_000, false, 0, past)
	if err != nil || !changed {
		t.Fatalf("ImportEditionProgressAt = (%v, %v)", changed, err)
	}
	ep, _ := s.GetEditionProgress(ctx, ed1)
	if ep.LastPlayedAt.Unix() != past.Unix() {
		t.Fatalf("LastPlayedAt = %v, want %v", ep.LastPlayedAt, past)
	}

	// AddEntityAliasByName.
	lib, _ := s.CreateLibrary(ctx, Library{Name: "Main", Roots: []string{t.TempDir()}})
	_, _ = s.UpsertWork(ctx, WorkMetadataUpdate{MediaID: mid1, Namespace: "std", Code: "MIG-001", Performers: []string{"Aoi Sato"}, Source: SourceUser})
	if err := s.AddEntityAliasByName(ctx, EntityPerformer, "aoi sato", "Aoi S."); err != nil {
		t.Fatal(err)
	}
	if err := s.AddEntityAliasByName(ctx, EntityPerformer, "missing", "X"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected sql.ErrNoRows, got %v", err)
	}
	_, _ = s.AddEdition(ctx, identity.Edition{EditionID: ed1, MediaID: mid1, Label: "Std"})
	_, _ = s.AddMediaFile(ctx, identity.MediaFile{MediaID: mid1, EditionID: ed1, LibraryID: lib.LibraryID, RootPath: lib.Roots[0], RelPath: "on.mp4", Available: true})
	_, _ = s.AddMediaFile(ctx, identity.MediaFile{MediaID: mid1, EditionID: ed1, LibraryID: lib.LibraryID, RootPath: lib.Roots[0], RelPath: "off.mp4", Available: false})
	availFiles, err := s.ListLibraryAvailableFiles(ctx, lib.LibraryID)
	if err != nil || len(availFiles) != 1 || availFiles[0].RelPath != "on.mp4" {
		t.Fatalf("ListLibraryAvailableFiles = (%+v, %v)", availFiles, err)
	}

	// RemapUserdataIDs merges mid1/ed1 into mid2/ed2 cleanly.
	_, _ = s.SetFavorite(ctx, mid1, true, 5, "from-old")
	advance(time.Second)
	_, _ = s.SetFavorite(ctx, mid1, true, 5, "higher-rev")
	_, _ = s.SetFavorite(ctx, mid2, false, 1, "lower-rev")
	if err := s.RemapUserdataIDs(ctx, mid1, mid2, ed1, ed2); err != nil {
		t.Fatal(err)
	}
	fav2, _ := s.GetFavorite(ctx, mid2)
	if !fav2.Favored || fav2.Note != "higher-rev" {
		t.Fatalf("remapped favorite = %+v, want higher-rev winner", fav2)
	}
	ep2, _ := s.GetEditionProgress(ctx, ed2)
	if ep2.MediaID != mid2 || ep2.PositionMs != 45_000 {
		t.Fatalf("remapped edition_progress = %+v", ep2)
	}
	ids, _ := s.ListCustomListMediaIDs(ctx, list1.ListID)
	if len(ids) != 1 || ids[0] != mid2 {
		t.Fatalf("remapped custom_list_items = %v, want [%s]", ids, mid2)
	}
}

func TestSyncCRUDDerivedLineageTasksAndMetadataExport(t *testing.T) {
	s, advance := newTestStore(t)
	ctx := context.Background()
	root := t.TempDir()
	lib, _ := s.CreateLibrary(ctx, Library{Name: "SyncLib", Roots: []string{root}})
	_ = s.SetLibrarySyncGroup(ctx, lib.LibraryID, "sg-42")
	peer := identity.NewNodeID()
	_ = s.UpsertPairedPeer(ctx, PairedPeer{NodeID: peer, DisplayName: "Peer", Address: "127.0.0.1:9", CertSHA256: "99", Platform: "linux"})

	// Counters & Lamport.
	seq1, _ := s.NextSyncSeq(ctx, SyncFileScope(lib.LibraryID))
	seq2, _ := s.NextSyncSeq(ctx, SyncFileScope(lib.LibraryID))
	if seq1 != 1 || seq2 != 2 {
		t.Fatalf("seq = (%d, %d)", seq1, seq2)
	}
	if lam, _ := s.NextLamport(ctx, 10); lam != 11 {
		t.Fatalf("lamport = %d, want 11", lam)
	}
	if obs, _ := s.ObserveSyncSeq(ctx, SyncScopeLamport, 25); obs != 25 {
		t.Fatalf("observe = %d, want 25", obs)
	}

	// File lineage, fast hash lookup, sidecar hash lookup, tombstone.
	mid, _ := identity.MediaIDForCode("std", "SYN-001")
	_, _ = s.UpsertWork(ctx, WorkMetadataUpdate{MediaID: mid, Namespace: "std", Code: "SYN-001", Title: "Title", Source: SourceUser})
	ed, _ := s.AddEdition(ctx, identity.Edition{MediaID: mid, Label: "Std", DurationMs: 600_000})
	mf, _ := s.AddMediaFile(ctx, identity.MediaFile{MediaID: mid, EditionID: ed.EditionID, LibraryID: lib.LibraryID, RootPath: root, RelPath: "SYN-001.mkv", SizeBytes: 1234, ContentHash: "av1sha", Available: true})
	_, _ = s.UpsertLocalCatalogEntryWithGroup(ctx, mid, lib.LibraryID, "sg-42", "std", "SYN-001", AvailabilityAvailable, 1)
	if _, err := s.UpdateMediaFileSyncMeta(ctx, mf.FileID, string(mf.FileID), "fh1:abc", 2, s.LocalNode(), 3, s.LocalNode(), true); err != nil {
		t.Fatal(err)
	}
	if err := s.SetMediaFileDerivedLineage(ctx, mf.FileID, "ORIGSHA", "orig-sync-id"); err != nil {
		t.Fatal(err)
	}
	byFH, _ := s.FindFilesBySizeAndFastHash(ctx, lib.LibraryID, 1234, "fh1:abc")
	byLin, _ := s.FindFilesByDerivedSHA256(ctx, lib.LibraryID, "origsha")
	if len(byFH) != 1 || len(byLin) != 1 || byLin[0].DerivedFromSyncFileID != "orig-sync-id" {
		t.Fatalf("lookup mismatch: byFH=%d byLin=%+v", len(byFH), byLin)
	}
	if _, err := s.UpsertMediaSidecar(ctx, MediaSidecar{LibraryID: lib.LibraryID, SyncFileID: string(mf.FileID), Kind: "subtitle", RelPath: "SYN-001.srt", Rev: 1}, true); err != nil {
		t.Fatal(err)
	}
	if sc, ok, _ := s.GetMediaSidecarByPathHash(ctx, lib.LibraryID, SidecarPathHash("SYN-001.srt")); !ok || sc.Kind != "subtitle" {
		t.Fatalf("sidecar lookup = (%+v, %v)", sc, ok)
	}
	if _, err := s.UpsertSyncFileTombstone(ctx, SyncFileTombstone{LibraryID: lib.LibraryID, SyncFileID: "dead-1", DeletedRev: 2, DeletedNode: s.LocalNode()}, true); err != nil {
		t.Fatal(err)
	}
	// Deferred ops: encode_diff_keep_local excluded from conflicts & due list.
	_ = s.UpsertSyncDeferredOp(ctx, SyncDeferredOp{LibraryID: lib.LibraryID, SyncFileID: "alt-1", OpKind: "download", Reason: DeferredReasonEncodeDiffKeepLocal})
	_ = s.UpsertSyncDeferredOp(ctx, SyncDeferredOp{LibraryID: lib.LibraryID, SyncFileID: "err-1", OpKind: "move", Reason: "path_conflict"})
	if cnt, _ := s.CountSyncDeferredConflicts(ctx, lib.LibraryID); cnt != 1 {
		t.Fatalf("CountSyncDeferredConflicts = %d, want 1 (excluding encode_diff_keep_local)", cnt)
	}
	if due, _ := s.ListDueSyncDeferredOps(ctx, lib.LibraryID, 10); len(due) != 1 || due[0].SyncFileID != "err-1" {
		t.Fatalf("ListDueSyncDeferredOps = %+v", due)
	}

	// SyncPeerLibraryState with EncodeDiffPolicy default & round-trip.
	if st, ok, _ := s.GetSyncPeerLibraryState(ctx, peer, lib.LibraryID); ok || st.EncodeDiffPolicy != EncodeDiffRetainLocal {
		t.Fatalf("default state = (%+v, %v)", st, ok)
	}
	_ = s.UpsertSyncPeerLibraryState(ctx, SyncPeerLibraryState{
		NodeID: peer, LibraryID: lib.LibraryID, State: SyncStateAwaitingInitialPlan,
		InitialMode: InitialSyncModeBaseline, InitialBaselineNodeID: peer,
		EncodeDiffPolicy: EncodeDiffPreferAV1,
	})
	if st, ok, _ := s.GetSyncPeerLibraryState(ctx, peer, lib.LibraryID); !ok || st.EncodeDiffPolicy != EncodeDiffPreferAV1 {
		t.Fatalf("loaded state = (%+v, %v)", st, ok)
	}

	// WorkFieldRev, recovery, move journal, sync_path_conflict review item.
	_ = s.UpsertWorkFieldRev(ctx, WorkFieldRev{MediaID: mid, FieldName: "title", LogicalRev: 2, NodeID: s.LocalNode(), Source: SourceUser})
	_, _ = s.RecordSyncRecovery(ctx, SyncRecoveryRecord{LibraryID: lib.LibraryID, Reason: "remote_delete", OrigRelPath: "x.mkv", RecoveryPath: "/rec/x.mkv", ExpiresAt: s.clock().Add(time.Hour)})
	_, _ = s.UpsertSyncMoveJournal(ctx, SyncMoveJournalEntry{LibraryID: lib.LibraryID, RootPath: root, SrcRel: "a.mkv", DstRel: "b.mkv", Stage: "to_tmp"})
	_, _ = s.UpsertReviewItemByConflictKey(ctx, ReviewItem{MediaID: mid, LibraryID: lib.LibraryID, Kind: "sync_path_conflict", Summary: "bad", ConflictKey: "k1"})
	_, _ = s.UpsertReviewItemByConflictKey(ctx, ReviewItem{MediaID: mid, LibraryID: lib.LibraryID, Kind: "sync_path_conflict", Summary: "bad2", ConflictKey: "k1"})
	if revs, _ := s.ListReviewItemsByLibrary(ctx, lib.LibraryID, "pending", 10); len(revs) != 1 || revs[0].Summary != "bad2" {
		t.Fatalf("conflict_key dedup failed: %+v", revs)
	}

	// Tasks: preserve progress_pct when < 0 & cleanup stale running tasks.
	tk, _ := s.CreateTask(ctx, TaskRecord{Kind: "scan", Title: "Scan", Status: "running", ProgressPct: 65})
	_ = s.UpdateTask(ctx, tk.TaskID, "paused", "p", -1, "")
	if tasks, _ := s.ListTasks(ctx, 10); len(tasks) != 1 || tasks[0].ProgressPct != 65 {
		t.Fatalf("UpdateTask with -1 overwrote progress: %+v", tasks)
	}
	if n, err := s.CleanupStaleRunningTasks(ctx, "restarted"); err != nil || n != 1 {
		t.Fatalf("CleanupStaleRunningTasks = (%d, %v)", n, err)
	}

	// RedactLog.
	red := RedactLog("Cookie: a=1; b=2\nX-Media-Token: tok123 /Volumes/NAS/x.mp4 \\\\srv\\share\\y.mp4")
	if strings.Contains(red, "b=2") || strings.Contains(red, "tok123") || strings.Contains(red, "NAS") || strings.Contains(red, "share") {
		t.Fatalf("RedactLog leaked sensitive text: %q", red)
	}

	// Watch history tombstone for export check.
	_, _ = s.RecordEditionProgress(ctx, mid, ed.EditionID, 1000, 600_000, false)
	advance(time.Second)
	_ = s.ClearWatchHistory(ctx)

	// Export v10 library metadata & verify device-local tables excluded and lineage included.
	expDir := filepath.Join(t.TempDir(), "exp")
	if _, err := s.ExportLibraryMetadataSnapshot(ctx, expDir, lib.LibraryID, true); err != nil {
		t.Fatalf("ExportLibraryMetadataSnapshot: %v", err)
	}
	expMed, err := sql.Open("sqlite", filepath.Join(expDir, "media.db"))
	if err != nil {
		t.Fatal(err)
	}
	for _, tbl := range []string{"sync_peer_library_state", "sync_deferred_ops", "sync_recovery", "sync_move_journal", "sync_library_guards", "sync_file_tombstones", "sync_seq_counters"} {
		var cnt int
		if err := expMed.QueryRowContext(ctx, `SELECT COUNT(*) FROM `+tbl).Scan(&cnt); err != nil || cnt != 0 {
			t.Fatalf("exported media.db leaked %d rows in device-local table %s (err=%v)", cnt, tbl, err)
		}
	}
	var revCnt int
	_ = expMed.QueryRowContext(ctx, `SELECT COUNT(*) FROM review_items WHERE kind = 'sync_path_conflict'`).Scan(&revCnt)
	if revCnt != 0 {
		t.Fatal("exported media.db leaked sync_path_conflict review item")
	}
	_ = expMed.Close()

	// Import v10 export into fresh store.
	dst, _ := newTestStore(t)
	if _, err := dst.ImportLibraryMetadataSnapshot(ctx, expDir, "", t.TempDir(), true); err != nil {
		t.Fatalf("ImportLibraryMetadataSnapshot v10: %v", err)
	}
	dstFile, err := dst.GetSyncMediaFile(ctx, mf.FileID)
	if err != nil || dstFile.DerivedFromSHA256 != "origsha" || dstFile.DerivedFromSyncFileID != "orig-sync-id" || dstFile.FastHash != "fh1:abc" {
		t.Fatalf("imported v10 file mismatch: %+v err=%v", dstFile, err)
	}
	dstLib, _ := dst.GetLibrary(ctx, lib.LibraryID)
	if dstLib.SyncGroupID != "sg-42" {
		t.Fatalf("imported v10 library sync_group_id = %q, want sg-42", dstLib.SyncGroupID)
	}
	if h, _ := dst.ListWatchHistory(ctx, 10, 0); len(h) != 0 {
		t.Fatalf("imported watch_history should preserve tombstone, got %+v", h)
	}

	// Import legacy v9/v2/v4 backup directory into fresh v10 store.
	legDir := filepath.Join(t.TempDir(), "leg")
	_ = os.MkdirAll(legDir, 0o700)
	legLib := identity.NewLibraryID()
	legMid, _ := identity.MediaIDForCode("std", "LEG-009")
	legEd := identity.NewEditionID()
	legFile := identity.NewFileID()
	nowFn := func() int64 { return 1700000000 }
	lm, _ := openSQLite(ctx, filepath.Join(legDir, "media.db"), filterMigrations(mediaMigrations, 9), nowFn)
	_, _ = lm.ExecContext(ctx, `INSERT INTO libraries (library_id, name, created_at, updated_at) VALUES (?, 'Legacy9', 1, 1)`, string(legLib))
	_, _ = lm.ExecContext(ctx, `INSERT INTO library_roots (library_id, root_path, available) VALUES (?, 'root://0', 1)`, string(legLib))
	_, _ = lm.ExecContext(ctx, `INSERT INTO works (media_id, namespace, code, title, updated_at) VALUES (?, 'std', 'LEG-009', 'Old', 1)`, string(legMid))
	_, _ = lm.ExecContext(ctx, `INSERT INTO editions (edition_id, media_id, label, created_at) VALUES (?, ?, 'Std', 1)`, string(legEd), string(legMid))
	_, _ = lm.ExecContext(ctx, `INSERT INTO media_files (file_id, media_id, edition_id, library_id, root_path, rel_path, available, updated_at) VALUES (?, ?, ?, ?, 'root://0', 'old.mp4', 1, 1)`, string(legFile), string(legMid), string(legEd), string(legLib))
	_, _ = lm.ExecContext(ctx, `INSERT INTO field_locks (media_id, field_name, locked_by, locked_at) VALUES (?, 'title', 'user', 1)`, string(legMid))
	_, _ = lm.ExecContext(ctx, `INSERT INTO optimizer_policies (library_id, enabled, updated_at) VALUES (?, 1, 1)`, string(legLib))
	_ = lm.Close()
	lc, _ := openSQLite(ctx, filepath.Join(legDir, "catalog.db"), filterMigrations(catalogMigrations, 2), nowFn)
	_, _ = lc.ExecContext(ctx, `INSERT INTO catalog_entries (media_id, node_id, library_id, namespace, code, availability, metadata_revision, seq, deleted, updated_at) VALUES (?, ?, ?, 'std', 'LEG-009', 1, 1, 1, 0, 1)`, string(legMid), string(s.LocalNode()), string(legLib))
	_ = lc.Close()
	lu, _ := openSQLite(ctx, filepath.Join(legDir, "userdata.db"), filterMigrations(userdataMigrations, 4), nowFn)
	_, _ = lu.ExecContext(ctx, `INSERT INTO watch_history (event_id, media_id, edition_id, position_ms, played_at, device_id) VALUES ('leg-ev', ?, ?, 500, 123, ?)`, string(legMid), string(legEd), string(s.LocalNode()))
	_ = lu.Close()

	dstLeg, _ := newTestStore(t)
	if _, err := dstLeg.ImportLibraryMetadataSnapshot(ctx, legDir, "", t.TempDir(), true); err != nil {
		t.Fatalf("legacy v9 import failed: %v", err)
	}
	lf, err := dstLeg.GetSyncMediaFile(ctx, legFile)
	if err != nil || lf.SyncFileID != string(legFile) || lf.ContentRev != 1 {
		t.Fatalf("legacy imported file = (%+v, %v)", lf, err)
	}
	lp, _ := dstLeg.GetOptimizerPolicy(ctx, legLib)
	if !lp.EncodeLocally {
		t.Fatalf("legacy imported optimizer_policy should default encode_locally=true, got %+v", lp)
	}
	lh, _ := dstLeg.ListWatchHistory(ctx, 10, 0)
	if len(lh) != 1 || lh[0].EventID != "leg-ev" || lh[0].UpdatedAt.Unix() != 123 {
		t.Fatalf("legacy imported watch_history = %+v", lh)
	}
}
