package storage

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
)

func TestCatalog50KScalePaginationAndSnapshot(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping 50k catalog scale test in -short mode")
	}
	ctx := context.Background()
	nodeID := identity.NewNodeID()
	st, err := Open(ctx, t.TempDir(), nodeID, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	// Bulk-insert 50,000 lightweight catalog entries directly in one transaction
	// to verify page-scoped pagination and VACUUM INTO snapshot at target scale.
	start := time.Now()
	tx, err := st.catalogDB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	stmt, err := tx.PrepareContext(ctx, `
		INSERT INTO catalog_entries
			(media_id, node_id, library_id, namespace, code, availability, metadata_revision, seq, updated_at)
		VALUES (?, ?, 'lib_scale', 'standard', ?, 'available', 1, ?, 1700000000)`)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 50_000; i++ {
		code := fmt.Sprintf("SCL-%05d", i)
		mid, _ := identity.MediaIDForCode("standard", code)
		if _, err := stmt.ExecContext(ctx, string(mid), string(nodeID), code, int64(i+1)); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}
	stmt.Close()
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	insertDur := time.Since(start)

	qStart := time.Now()
	page, err := st.QueryGlobalCatalog(ctx, CatalogQuery{Page: 100, PageSize: 24})
	if err != nil {
		t.Fatalf("QueryGlobalCatalog page 100: %v", err)
	}
	qDur := time.Since(qStart)
	if page.Total != 50_000 || len(page.Items) != 24 {
		t.Fatalf("expected total=50000 pageLen=24, got total=%d len=%d", page.Total, len(page.Items))
	}

	snapStart := time.Now()
	if err := st.SnapshotAll(ctx, t.TempDir()); err != nil {
		t.Fatalf("SnapshotAll at 50k scale: %v", err)
	}
	t.Logf("CATALOG_50K_SCALE insert=%s page100=%s snapshot=%s", insertDur.Round(time.Millisecond), qDur.Round(time.Millisecond), time.Since(snapStart).Round(time.Millisecond))
}
