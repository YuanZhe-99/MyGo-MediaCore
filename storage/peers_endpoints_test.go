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

func TestMediaMigration22AndBridgeMyGoNodeIDPersistence(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	nowFn := func() int64 { return now.Unix() }

	dir := t.TempDir()
	dbDir := filepath.Join(dir, "db")
	if err := os.MkdirAll(dbDir, 0o700); err != nil {
		t.Fatal(err)
	}
	localID := identity.NewNodeID()
	peerID := identity.NewNodeID()

	// Seed v21 databases (before Migration 22) with an existing paired peer.
	cdb, err := openSQLite(ctx, filepath.Join(dbDir, "catalog.db"), catalogMigrations, nowFn)
	if err != nil {
		t.Fatal(err)
	}
	_ = cdb.Close()
	udb, err := openSQLite(ctx, filepath.Join(dbDir, "userdata.db"), userdataMigrations, nowFn)
	if err != nil {
		t.Fatal(err)
	}
	_ = udb.Close()
	mdb, err := openSQLite(ctx, filepath.Join(dbDir, "media.db"), filterMigrations(mediaMigrations, 21), nowFn)
	if err != nil {
		t.Fatal(err)
	}
	_, err = mdb.ExecContext(ctx, `
		INSERT INTO paired_peers (node_id, display_name, address, addresses_json, manual_addresses_json, remote_endpoints_json, cert_sha256, platform, device_kind, can_sync_userdata, paired_at)
		VALUES (?, 'Existing-PC', '100.100.100.2:42891', '["100.100.100.2:42891","192.168.1.50:42891"]', '["100.100.100.1:42891","et.net:42891","tail12345.ts.net:42891","home.ddns.example.com:42891"]', '[{"addr":"100.100.100.1:42891","kind":"mesh","source":"peer_auto"},{"addr":"100.100.100.53:42891","kind":"mesh","source":"peer_auto"},{"addr":"169.254.12.34:42891","kind":"lan","source":"peer_auto"},{"addr":"198.18.0.5:42891","kind":"wan","source":"peer_auto"},{"addr":"[fd4d:7947:6f00::2]:42891","kind":"mesh","source":"peer_auto"},{"addr":"et.net:42891","kind":"easytier","source":"peer_auto"},{"addr":"tail12345.ts.net:42891","kind":"tailscale","source":"peer_auto"},{"addr":"mygo.internal:42891","kind":"easytier","source":"peer_auto"},{"addr":"192.168.1.50:42891","kind":"lan","source":"peer_auto"},{"addr":"pc.tail12345.ts.net:42891","kind":"tailscale","source":"peer_auto"}]', 'cafebabe', 'linux/amd64', 'desktop', 1, ?)`,
		string(peerID), now.Unix())
	if err != nil {
		_ = mdb.Close()
		t.Fatal(err)
	}
	_ = mdb.Close()

	// Open with full migrations -> upgrades cleanly to v22 without losing peer or cert pin,
	// AND purges all stale Fusion sentinels, Fake-IPs, link-local IPs, and bare DNS zones!
	st, err := Open(ctx, dir, localID, func() time.Time { return now })
	if err != nil {
		t.Fatalf("storage.Open upgrade to v22: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	p, err := st.GetPairedPeer(ctx, peerID)
	if err != nil {
		t.Fatalf("GetPairedPeer: %v", err)
	}
	if p.NodeID != peerID || p.CertSHA256 != "cafebabe" || p.MyGoNodeID != "" {
		t.Fatalf("unexpected upgraded peer: %+v", p)
	}
	if len(p.ManualAddresses) != 1 || p.ManualAddresses[0] != "home.ddns.example.com:42891" {
		t.Fatalf("v22 migration failed to purge invalid manual addrs: %v", p.ManualAddresses)
	}
	if len(p.RemoteEndpoints) != 2 {
		t.Fatalf("v22 migration expected exactly 2 valid remote endpoints (LAN + 4-label ts.net), got %+v", p.RemoteEndpoints)
	}
	if p.Address != "home.ddns.example.com:42891" {
		t.Fatalf("v22 migration expected active Address promoted off sentinel 100.100.100.2, got %q", p.Address)
	}
	// Verify URL normalization accepts https://, http://, tcp://, and bare host/IP seamlessly.
	for in, want := range map[string]string{
		"https://home.example.com:42891/path": "home.example.com:42891",
		"http://192.168.1.50:42891/foo":       "192.168.1.50:42891",
		"tcp://10.126.126.2:42891":            "10.126.126.2:42891",
		"home.example.com":                    "home.example.com:42891",
	} {
		if got := NormalizePeerAddress(in); got != want {
			t.Fatalf("NormalizePeerAddress(%q) = %q, want %q", in, got, want)
		}
	}

	// Auto-populate mygo_node_id on connect and look up by 4x4 formatted ID.
	changed, err := st.UpdatePeerMyGoNodeID(ctx, peerID, "E4A9 1C08 7B3D 2F10")
	if err != nil || !changed {
		t.Fatalf("UpdatePeerMyGoNodeID: changed=%v err=%v", changed, err)
	}
	changed, err = st.UpdatePeerMyGoNodeID(ctx, peerID, "e4a91c087b3d2f10")
	if err != nil || changed {
		t.Fatalf("repeat UpdatePeerMyGoNodeID should be no-op: changed=%v err=%v", changed, err)
	}
	matches, err := st.ListPairedPeersByMyGoNodeID(ctx, "e4a9 1c08 7b3d 2f10")
	if err != nil || len(matches) != 1 || matches[0].NodeID != peerID || matches[0].MyGoNodeIDFormatted() != "e4a9 1c08 7b3d 2f10" {
		t.Fatalf("ListPairedPeersByMyGoNodeID = %+v, err=%v", matches, err)
	}

	// Bridge endpoints merge without touching peer_auto or manual, drop sentinels, and replace cleanly.
	p, epChanged, err := st.SyncPeerBridgeEndpoints(ctx, peerID, []PeerEndpoint{
		{Addr: "host.office.mygo.internal:42891", Kind: EndpointKindEasyTier},
		{Addr: "100.100.100.2:42891", Kind: EndpointKindEasyTier},   // Fusion sentinel -> dropped
		{Addr: "100.100.100.53:42891", Kind: EndpointKindEasyTier},  // Fusion DNS sentinel -> dropped
		{Addr: "[fd4d:7947:6f00::1]:42891", Kind: EndpointKindMesh}, // Fusion IPv6 sentinel -> dropped
	})
	if err != nil || !epChanged {
		t.Fatalf("SyncPeerBridgeEndpoints: changed=%v err=%v", epChanged, err)
	}
	if len(p.RemoteEndpoints) != 3 {
		t.Fatalf("expected 2 existing + 1 bridge endpoint (sentinels dropped), got %+v", p.RemoteEndpoints)
	}
	foundBridge := false
	for _, ep := range p.RemoteEndpoints {
		if ep.Addr == "host.office.mygo.internal:42891" && ep.Source == EndpointSourceBridge && ep.Kind == EndpointKindEasyTier {
			foundBridge = true
		}
	}
	if !foundBridge {
		t.Fatalf("missing bridge endpoint: %+v", p.RemoteEndpoints)
	}
}
