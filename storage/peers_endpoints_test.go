package storage

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
)

func TestMediaMigration21SplitsHostnamesAndDropsInvalidTUNIPs(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	nowFn := func() int64 { return now.Unix() }

	dir := t.TempDir()
	dbDir := filepath.Join(dir, "db")
	if err := os.MkdirAll(dbDir, 0o700); err != nil {
		t.Fatal(err)
	}
	localID := identity.NewNodeID()
	peerID := identity.NewNodeID()

	// Seed legacy v20 media.db (before Migration 21) with mixed addresses including
	// a proxy Fake-IP TUN (198.18.0.1), MagicDNS service IP, valid IP, and user hostname.
	cdb, err := openSQLite(ctx, filepath.Join(dbDir, "catalog.db"), catalogMigrations, nowFn)
	if err != nil {
		t.Fatal(err)
	}
	if err := cdb.Close(); err != nil {
		t.Fatal(err)
	}
	udb, err := openSQLite(ctx, filepath.Join(dbDir, "userdata.db"), userdataMigrations, nowFn)
	if err != nil {
		t.Fatal(err)
	}
	if err := udb.Close(); err != nil {
		t.Fatal(err)
	}
	mdb, err := openSQLite(ctx, filepath.Join(dbDir, "media.db"), filterMigrations(mediaMigrations, 20), nowFn)
	if err != nil {
		t.Fatal(err)
	}
	_, err = mdb.ExecContext(ctx, `
		INSERT INTO paired_peers (node_id, display_name, address, addresses_json, cert_sha256, platform, device_kind, can_sync_userdata, paired_at)
		VALUES (?, 'Mac mini', '198.18.0.1:42891', '["198.18.0.1:42891","192.168.156.62:42891","mac-mini.local:42891","100.100.100.100:42891"]', 'aabbcc', 'darwin/arm64', 'desktop', 1, ?)`,
		string(peerID), now.Unix())
	if err != nil {
		_ = mdb.Close()
		t.Fatal(err)
	}
	if err := mdb.Close(); err != nil {
		t.Fatal(err)
	}

	// Open with full migrations -> runs Migration 21.
	st, err := Open(ctx, dir, localID, func() time.Time { return now })
	if err != nil {
		t.Fatalf("storage.Open upgrade to v21: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	p, err := st.GetPairedPeer(ctx, peerID)
	if err != nil {
		t.Fatalf("GetPairedPeer: %v", err)
	}
	if len(p.ManualAddresses) != 1 || p.ManualAddresses[0] != "mac-mini.local:42891" {
		t.Fatalf("ManualAddresses = %v, want [mac-mini.local:42891]", p.ManualAddresses)
	}
	if len(p.RemoteEndpoints) != 1 || p.RemoteEndpoints[0].Addr != "192.168.156.62:42891" {
		t.Fatalf("RemoteEndpoints = %+v, want single 192.168.156.62:42891 (TUN & Quad100 dropped)", p.RemoteEndpoints)
	}
	if p.Address != "mac-mini.local:42891" {
		t.Fatalf("active Address = %q, want promoted mac-mini.local:42891 (not dropped 198.18.0.1)", p.Address)
	}
}

func TestTieredPeerManualAndRemoteEndpointLifecycle(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	st, err := Open(ctx, t.TempDir(), identity.NewNodeID(), func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	pid := identity.NewNodeID()
	if err := st.UpsertPairedPeer(ctx, PairedPeer{
		NodeID:      pid,
		DisplayName: "Studio-Mac",
		Address:     "192.168.1.50:42891",
		CertSHA256:  "deadbeef",
		Platform:    "darwin/arm64",
		RemoteEndpoints: []PeerEndpoint{
			{Addr: "home.ddns.example.com:42891", Kind: EndpointKindManual, Source: EndpointSourcePeerManual},
			{Addr: "192.168.1.50:42891", Kind: EndpointKindLAN, Source: EndpointSourcePeerAuto},
			{Addr: "10.0.0.99:42891", Kind: EndpointKindMesh, Source: EndpointSourcePeerAuto},
		},
	}); err != nil {
		t.Fatal(err)
	}

	// 1. Set Tier 1 manual override without touching remote endpoints.
	p, err := st.SetPeerManualAddresses(ctx, pid, []string{"custom-route.local"})
	if err != nil {
		t.Fatal(err)
	}
	if len(p.ManualAddresses) != 1 || p.ManualAddresses[0] != "custom-route.local:42891" {
		t.Fatalf("ManualAddresses = %v", p.ManualAddresses)
	}
	if len(p.RemoteEndpoints) != 3 {
		t.Fatalf("RemoteEndpoints unexpectedly modified: %+v", p.RemoteEndpoints)
	}
	ranked := p.RankedEffectiveAddresses()
	if ranked[0] != "custom-route.local:42891" || ranked[1] != "home.ddns.example.com:42891" {
		t.Fatalf("expected Tier 1 > Tier 2 > Tier 3 order, got %v", ranked)
	}

	// 2. SyncPeerRemoteEndpoints replaces stale peer_auto (10.0.0.99 disappears!) without touching Tier 1 manual!
	p, err = st.SyncPeerRemoteEndpoints(ctx, pid, []PeerEndpoint{
		{Addr: "new-ddns.example.com:42891", Kind: EndpointKindManual, Source: EndpointSourcePeerManual},
		{Addr: "192.168.1.55:42891", Kind: EndpointKindLAN, Source: EndpointSourcePeerAuto},
		{Addr: "198.18.0.1:42891", Kind: EndpointKindWAN, Source: EndpointSourcePeerAuto}, // dropped
	}, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.ManualAddresses) != 1 || p.ManualAddresses[0] != "custom-route.local:42891" {
		t.Fatalf("sync must never overwrite ManualAddresses, got %v", p.ManualAddresses)
	}
	if len(p.RemoteEndpoints) != 2 {
		t.Fatalf("expected stale IP + Fake-IP gone, leaving 2 endpoints, got %+v", p.RemoteEndpoints)
	}

	// 3. RecordPeerEndpointProbes purges cert-mismatched auto IP but NEVER deletes peer_manual or ManualAddresses!
	p, err = st.RecordPeerEndpointProbes(ctx, pid, "new-ddns.example.com:42891",
		[]PeerEndpoint{{Addr: "new-ddns.example.com:42891", Reachable: true, RTTMs: 18, LastVerifiedAt: now.Unix()}},
		[]string{"192.168.1.55:42891", "new-ddns.example.com:42891", "custom-route.local:42891"},
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.ManualAddresses) != 1 {
		t.Fatalf("ManualAddresses must survive conflict purge: %v", p.ManualAddresses)
	}
	if len(p.RemoteEndpoints) != 1 || p.RemoteEndpoints[0].Addr != "new-ddns.example.com:42891" || !p.RemoteEndpoints[0].Reachable || p.RemoteEndpoints[0].RTTMs != 18 {
		t.Fatalf("expected auto conflict purged and peer_manual preserved with RTT=18, got %+v", p.RemoteEndpoints)
	}

	// 4. Clearing Tier 1 manual addresses cleanly reverts to synced Tier 2/3 endpoints.
	p, err = st.SetPeerManualAddresses(ctx, pid, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.ManualAddresses) != 0 || p.Address != "new-ddns.example.com:42891" {
		t.Fatalf("clearing manual failed: manual=%v addr=%q", p.ManualAddresses, p.Address)
	}
}
