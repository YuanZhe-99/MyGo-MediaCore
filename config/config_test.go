package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
)

func TestLoadOrCreateDefaultsAndPersistence(t *testing.T) {
	dir := t.TempDir()
	cfg, err := LoadOrCreate(dir)
	if err != nil {
		t.Fatalf("LoadOrCreate: %v", err)
	}
	if !identity.ValidID(string(cfg.NodeID)) {
		t.Fatalf("invalid generated NodeID %q", cfg.NodeID)
	}
	if cfg.RemoteAccessEnabled {
		t.Fatal("RemoteAccessEnabled must default to false")
	}
	if cfg.ListenAddr != "127.0.0.1:0" {
		t.Fatalf("ListenAddr = %q, want 127.0.0.1:0", cfg.ListenAddr)
	}
	if cfg.PeerListenAddr != "0.0.0.0:0" {
		t.Fatalf("PeerListenAddr = %q, want 0.0.0.0:0", cfg.PeerListenAddr)
	}

	cfg.PrivacyBlur = true
	if err := Save(dir, cfg); err != nil {
		t.Fatalf("Save: %v", err)
	}
	reloaded, err := LoadOrCreate(dir)
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	if reloaded.NodeID != cfg.NodeID || !reloaded.PrivacyBlur {
		t.Fatalf("reloaded config mismatch: %+v vs %+v", reloaded, cfg)
	}
	if _, err := os.Stat(filepath.Join(dir, "node.json")); err != nil {
		t.Fatalf("node.json missing: %v", err)
	}
	if cfg.AV1MinFreeGB != DefaultAV1MinFreeGB || cfg.EffectiveAV1MinFreeGB() != 2 {
		t.Fatalf("default AV1MinFreeGB = %d (eff %d), want 2", cfg.AV1MinFreeGB, cfg.EffectiveAV1MinFreeGB())
	}
	if cfg.EffectiveSyncDeleteRecoveryDays() != 14 {
		t.Fatalf("default EffectiveSyncDeleteRecoveryDays = %d, want 14", cfg.EffectiveSyncDeleteRecoveryDays())
	}
	if !cfg.EffectiveSyncPauseWhilePlaying() {
		t.Fatal("default EffectiveSyncPauseWhilePlaying must be true")
	}
	if cfg.EffectiveSyncRateLimitBps() != 0 || cfg.EffectiveAV1MaxThreads() != 0 {
		t.Fatalf("unexpected non-zero defaults: rate=%d threads=%d", cfg.EffectiveSyncRateLimitBps(), cfg.EffectiveAV1MaxThreads())
	}
}

func TestNormalizeSyncDeleteRecoveryDays(t *testing.T) {
	cases := []struct {
		in   int
		want int
	}{
		{-5, 0},
		{0, 0},
		{1, 7},
		{6, 7},
		{7, 7},
		{8, 14},
		{14, 14},
		{15, 30},
		{30, 30},
		{90, 30},
	}
	for _, tc := range cases {
		if got := NormalizeSyncDeleteRecoveryDays(tc.in); got != tc.want {
			t.Errorf("NormalizeSyncDeleteRecoveryDays(%d) = %d, want %d", tc.in, got, tc.want)
		}
	}
}

func TestDeviceLocalAV1AndSyncFieldsPersistence(t *testing.T) {
	dir := t.TempDir()
	// Legacy node.json without any of the new fields must load with safe defaults.
	id := identity.NewNodeID()
	legacy := `{"nodeId":"` + string(id) + `","displayName":"Legacy"}` + "\n"
	if err := os.WriteFile(filepath.Join(dir, "node.json"), []byte(legacy), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadOrCreate(dir)
	if err != nil {
		t.Fatalf("LoadOrCreate legacy: %v", err)
	}
	if cfg.EffectiveAV1MinFreeGB() != 2 || cfg.EffectiveSyncDeleteRecoveryDays() != 14 || !cfg.EffectiveSyncPauseWhilePlaying() {
		t.Fatalf("legacy defaults wrong: %+v", cfg)
	}
	if cfg.SyncDeleteRecoveryDays != nil || cfg.SyncPauseWhilePlaying != nil {
		t.Fatalf("expected nil pointers for unset legacy sync fields, got %+v", cfg)
	}

	// Explicit zero/false pointer overrides and AV1 knobs must survive round-trip.
	zeroDays := 0
	pauseFalse := false
	cfg.AV1MaxThreads = 4
	cfg.AV1OnlyOnAC = true
	cfg.AV1OnlyWhenIdle = true
	cfg.AV1MinFreeGB = 10
	cfg.AV1DeviceMigrated = true
	cfg.SyncDeleteRecoveryDays = &zeroDays
	cfg.SyncPauseWhilePlaying = &pauseFalse
	cfg.SyncRateLimitBps = 25 << 20
	if err := Save(dir, cfg); err != nil {
		t.Fatalf("Save: %v", err)
	}
	got, err := LoadOrCreate(dir)
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	if got.AV1MaxThreads != 4 || !got.AV1OnlyOnAC || !got.AV1OnlyWhenIdle || got.AV1MinFreeGB != 10 || !got.AV1DeviceMigrated {
		t.Fatalf("AV1 fields mismatch: %+v", got)
	}
	if got.SyncDeleteRecoveryDays == nil || *got.SyncDeleteRecoveryDays != 0 || got.EffectiveSyncDeleteRecoveryDays() != 0 {
		t.Fatalf("explicit 0 recovery days lost: %+v", got.SyncDeleteRecoveryDays)
	}
	if got.SyncPauseWhilePlaying == nil || *got.SyncPauseWhilePlaying || got.EffectiveSyncPauseWhilePlaying() {
		t.Fatalf("explicit false pause-while-playing lost: %+v", got.SyncPauseWhilePlaying)
	}
	if got.SyncRateLimitBps != 25<<20 || got.EffectiveSyncRateLimitBps() != 25<<20 {
		t.Fatalf("SyncRateLimitBps = %d, want %d", got.SyncRateLimitBps, 25<<20)
	}

	// Negative / out-of-set values clamp safely on save and reload.
	oddDays := 10
	cfg.AV1MaxThreads = -3
	cfg.SyncRateLimitBps = -100
	cfg.SyncDeleteRecoveryDays = &oddDays
	if err := Save(dir, cfg); err != nil {
		t.Fatalf("Save odd: %v", err)
	}
	clamped, err := LoadOrCreate(dir)
	if err != nil {
		t.Fatalf("reload odd: %v", err)
	}
	if clamped.AV1MaxThreads != 0 || clamped.SyncRateLimitBps != 0 || clamped.EffectiveSyncDeleteRecoveryDays() != 14 {
		t.Fatalf("expected clamped values, got %+v", clamped)
	}
	if oddDays != 10 {
		t.Fatalf("Save mutated caller pointer target: got %d", oddDays)
	}

	// Zero-value NodeConfig getters return safe defaults.
	var zero NodeConfig
	if zero.EffectiveAV1MinFreeGB() != 2 || zero.EffectiveSyncDeleteRecoveryDays() != 14 || !zero.EffectiveSyncPauseWhilePlaying() || !zero.EffectiveUseAppAssistant() {
		t.Fatalf("zero-value getters wrong: %+v", zero)
	}
}

func TestMyGoNodeIDAndNetworkFieldsPersistence(t *testing.T) {
	dir := t.TempDir()
	cfg, err := LoadOrCreate(dir)
	if err != nil {
		t.Fatalf("LoadOrCreate: %v", err)
	}
	if !cfg.EffectiveUseAppAssistant() {
		t.Fatal("UseAppAssistant must default to true")
	}
	off := false
	cfg.MyGoNodeID = "E4A9 1C08 7B3D 2F10"
	cfg.UseAppAssistant = &off
	cfg.EasyTierProfiles = []EasyTierProfile{
		{
			ID:          "prof-1",
			Name:        "home-mesh",
			HasSecret:   true,
			PublicNetID: "AABBCCDD00112233445566778899AABB",
			Peers:       []string{"tcp://public.easytier.top:11010", "tcp://public.easytier.top:11010"},
			Enabled:     true,
		},
	}
	if err := Save(dir, cfg); err != nil {
		t.Fatalf("Save: %v", err)
	}
	got, err := LoadOrCreate(dir)
	if err != nil {
		t.Fatalf("LoadOrCreate reload: %v", err)
	}
	if got.MyGoNodeID != "e4a91c087b3d2f10" {
		t.Fatalf("MyGoNodeID = %q, want canonical 16-hex", got.MyGoNodeID)
	}
	if got.EffectiveUseAppAssistant() {
		t.Fatal("explicit false UseAppAssistant lost on reload")
	}
	if len(got.EasyTierProfiles) != 1 || got.EasyTierProfiles[0].PublicNetID != "aabbccdd00112233445566778899aabb" || len(got.EasyTierProfiles[0].Peers) != 1 {
		t.Fatalf("EasyTierProfiles normalization mismatch: %+v", got.EasyTierProfiles)
	}
}

func TestLegacyPeerListenAddrMigratesToDynamicWhilePreservingCustomPort(t *testing.T) {
	id := identity.NewNodeID()
	for _, legacyAddr := range []string{"", "0.0.0.0:42891", ":42891", "[::]:42891"} {
		dir := t.TempDir()
		raw := `{"nodeId":"` + string(id) + `","displayName":"Node","peerListenAddr":"` + legacyAddr + `"}` + "\n"
		if err := os.WriteFile(filepath.Join(dir, "node.json"), []byte(raw), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg, err := LoadOrCreate(dir)
		if err != nil {
			t.Fatalf("LoadOrCreate(%q): %v", legacyAddr, err)
		}
		if cfg.PeerListenAddr != "0.0.0.0:0" {
			t.Fatalf("legacy %q -> PeerListenAddr = %q, want 0.0.0.0:0", legacyAddr, cfg.PeerListenAddr)
		}
	}

	// User-configured or previously persisted dynamic port must be preserved.
	dir := t.TempDir()
	raw := `{"nodeId":"` + string(id) + `","displayName":"Node","peerListenAddr":"0.0.0.0:54321"}` + "\n"
	if err := os.WriteFile(filepath.Join(dir, "node.json"), []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadOrCreate(dir)
	if err != nil {
		t.Fatalf("LoadOrCreate custom port: %v", err)
	}
	if cfg.PeerListenAddr != "0.0.0.0:54321" {
		t.Fatalf("custom PeerListenAddr = %q, want 0.0.0.0:54321", cfg.PeerListenAddr)
	}
}
