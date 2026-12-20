package fetchcore

import (
	"testing"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// TestStandaloneCatalogOnlyEnablesLocalSidecars checks the policy in a process without a host.
func TestStandaloneCatalogOnlyEnablesLocalSidecars(t *testing.T) {
	ctx := t.Context()
	store, err := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	e, err := NewEngine(ctx, store)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := store.ListFetchProviders(ctx)
	if err != nil || len(rows) != 1 || rows[0].ProviderID != "local" || !rows[0].Enabled {
		t.Fatalf("default source list %+v: %v", rows, err)
	}
	if online, err := e.HasEnabledOnlineProvider(ctx, ""); err != nil || online || len(SiteSpecsByGroup()) != 0 || len(LegacyCredentialKeys()) != 0 {
		t.Fatalf("unexpected remote sources or credential aliases, enabled=%v, err=%v", online, err)
	}
}
