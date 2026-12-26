// Package config manages Media Core's node configuration and data directory
// layout. It never stores plaintext peer credentials or API tokens.
package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
)

// DefaultPeerListenAddr is the default TCP bind address for the mTLS 1.3 peer
// listener when remote access is enabled without an explicit override.
// Port 0 delegates allocation to the OS kernel (endpoints.ListenDynamicTCP),
// and the allocated port is persisted back to node.json for stable restarts.
const DefaultPeerListenAddr = "0.0.0.0:0"

// legacyPeerListenPort identifies retired wildcard TCP binds during migration only.
const legacyPeerListenPort = "42891"

// IsLegacyDefaultPeerListenAddr recognizes empty and retired wildcard TCP binds.
// Explicit host bindings retain their port even when it matches the old default.
func IsLegacyDefaultPeerListenAddr(addr string) bool {
	switch strings.TrimSpace(addr) {
	case "", "0.0.0.0:" + legacyPeerListenPort, ":" + legacyPeerListenPort, "[::]:" + legacyPeerListenPort:
		return true
	default:
		return false
	}
}

// DefaultEasyTierPeer is the default public bootstrap relay used when a
// standalone EasyTier network profile specifies no custom peer servers.
const DefaultEasyTierPeer = "tcp://public.easytier.top:11010"

// EasyTierProfile stores non-secret metadata for one user-configured standalone
// EasyTier mesh network in node.json.
// Notes: network secrets are write-only and never stored in node.json; PublicNetID
// holds the non-reversible netkey.PublicID() digest used for assistant arbitration.
type EasyTierProfile struct {
	ID          string   `json:"id"`
	Name        string   `json:"name"`
	HasSecret   bool     `json:"hasSecret,omitempty"`
	PublicNetID string   `json:"publicNetId,omitempty"`
	Peers       []string `json:"peers,omitempty"`
	Enabled     bool     `json:"enabled"`
}

// Default device-local AV1 optimizer and peer sync settings used when a field
// is omitted or unset in node.json.
const (
	DefaultAV1MinFreeGB           = 2
	DefaultSyncDeleteRecoveryDays = 14
	DefaultSyncPauseWhilePlaying  = true

	FetchSpeedGentle              = "gentle"
	FetchSpeedBalanced            = "balanced"
	FetchSpeedFast                = "fast"
	DefaultFetchSpeed             = FetchSpeedBalanced
	DefaultFetchBackgroundEnabled = true
)

// NodeConfig holds persistent per-node settings stored in node.json.
// Notes: RemoteAccessEnabled defaults to false (local-only until explicitly
// enabled by the user). AV1 hardware/scheduling knobs and sync policy overrides
// below are strictly device-local and never synced to peers.
type NodeConfig struct {
	NodeID                 identity.NodeID   `json:"nodeId"`
	MyGoNodeID             string            `json:"mygoNodeId,omitempty"`
	DisplayName            string            `json:"displayName"`
	RemoteAccessEnabled    bool              `json:"remoteAccessEnabled"`
	ListenAddr             string            `json:"listenAddr"`
	PeerListenAddr         string            `json:"peerListenAddr"`
	PeerAdvertiseAddrs     []string          `json:"peerAdvertiseAddrs,omitempty"`
	UseAppAssistant        *bool             `json:"useAppAssistant,omitempty"`
	EasyTierProfiles       []EasyTierProfile `json:"easytierProfiles,omitempty"`
	PrivacyBlur            bool              `json:"privacyBlur"`
	HideTitles             bool              `json:"hideTitles"`
	PlayerInWindow         bool              `json:"playerInWindow"`
	AV1MaxThreads          int               `json:"av1MaxThreads,omitempty"`
	AV1OnlyOnAC            bool              `json:"av1OnlyOnAc,omitempty"`
	AV1OnlyWhenIdle        bool              `json:"av1OnlyWhenIdle,omitempty"`
	AV1MinFreeGB           int               `json:"av1MinFreeGb,omitempty"`
	AV1DeviceMigrated      bool              `json:"av1DeviceMigrated,omitempty"`
	FFmpegPath             string            `json:"ffmpegPath,omitempty"`
	SyncDeleteRecoveryDays *int              `json:"syncDeleteRecoveryDays,omitempty"`
	SyncPauseWhilePlaying  *bool             `json:"syncPauseWhilePlaying,omitempty"`
	SyncRateLimitBps       int64             `json:"syncRateLimitBps,omitempty"`
	FetchSpeed             string            `json:"fetchSpeed,omitempty"`
	FetchBackgroundEnabled *bool             `json:"fetchBackgroundEnabled,omitempty"`
}

// NormalizeSyncDeleteRecoveryDays clamps a recovery retention window to the
// allowed set {0, 7, 14, 30}.
// Inputs: days, requested retention in days (0 disables recovery retention).
// Returns: 0 when days <= 0; otherwise the smallest allowed positive bucket
// >= days, capped at 30, so positive requests never silently drop to 0.
func NormalizeSyncDeleteRecoveryDays(days int) int {
	switch {
	case days <= 0:
		return 0
	case days <= 7:
		return 7
	case days <= 14:
		return 14
	default:
		return 30
	}
}

// EffectiveAV1MaxThreads returns the configured AV1 thread cap, or 0 (auto)
// when unset or negative.
func (c NodeConfig) EffectiveAV1MaxThreads() int {
	if c.AV1MaxThreads <= 0 {
		return 0
	}
	return c.AV1MaxThreads
}

// EffectiveAV1MinFreeGB returns the minimum free disk space in GiB required
// before starting local AV1 optimization, defaulting to DefaultAV1MinFreeGB (2).
func (c NodeConfig) EffectiveAV1MinFreeGB() int {
	if c.AV1MinFreeGB <= 0 {
		return DefaultAV1MinFreeGB
	}
	return c.AV1MinFreeGB
}

// EffectiveSyncDeleteRecoveryDays returns the normalized sync-delete recovery
// retention in days ({0, 7, 14, 30}), defaulting to 14 when unset (nil).
func (c NodeConfig) EffectiveSyncDeleteRecoveryDays() int {
	if c.SyncDeleteRecoveryDays == nil {
		return DefaultSyncDeleteRecoveryDays
	}
	return NormalizeSyncDeleteRecoveryDays(*c.SyncDeleteRecoveryDays)
}

// EffectiveSyncPauseWhilePlaying reports whether peer sync transfers pause
// while local playback is active, defaulting to true when unset (nil).
func (c NodeConfig) EffectiveSyncPauseWhilePlaying() bool {
	if c.SyncPauseWhilePlaying == nil {
		return DefaultSyncPauseWhilePlaying
	}
	return *c.SyncPauseWhilePlaying
}

// NormalizeFetchSpeed maps an arbitrary speed string to one of "gentle",
// "balanced", or "fast", defaulting to DefaultFetchSpeed ("balanced").
func NormalizeFetchSpeed(speed string) string {
	switch strings.ToLower(strings.TrimSpace(speed)) {
	case FetchSpeedGentle:
		return FetchSpeedGentle
	case FetchSpeedFast:
		return FetchSpeedFast
	default:
		return DefaultFetchSpeed
	}
}

// EffectiveFetchSpeed returns the normalized device-local metadata Fetch speed
// profile ("gentle", "balanced", or "fast").
func (c NodeConfig) EffectiveFetchSpeed() string {
	return NormalizeFetchSpeed(c.FetchSpeed)
}

// EffectiveFetchBackgroundEnabled reports whether periodic background metadata
// auto-fetch is permitted on this device for libraries that opt into AutoFetch.
// Defaults to true when unset (nil); libraries themselves still default to off.
func (c NodeConfig) EffectiveFetchBackgroundEnabled() bool {
	if c.FetchBackgroundEnabled == nil {
		return DefaultFetchBackgroundEnabled
	}
	return *c.FetchBackgroundEnabled
}

// EffectiveSyncRateLimitBps returns the sync transfer bandwidth limit in bytes
// per second, or 0 (unlimited) when unset or negative.
func (c NodeConfig) EffectiveSyncRateLimitBps() int64 {
	if c.SyncRateLimitBps <= 0 {
		return 0
	}
	return c.SyncRateLimitBps
}

// EffectiveUseAppAssistant reports whether EasyTier MyGo App Network Assistant
// integration is enabled on this device, defaulting to true when unset (nil).
func (c NodeConfig) EffectiveUseAppAssistant() bool {
	if c.UseAppAssistant == nil {
		return true
	}
	return *c.UseAppAssistant
}

// DefaultDataDir returns the per-user configuration and database directory for
// Media Core, isolated by profile when non-empty.
// Inputs: profile, optional development or test profile suffix.
// Returns: the absolute path under os.UserConfigDir() or an error.
func DefaultDataDir(profile string) (string, error) {
	base, err := os.UserConfigDir()
	if err != nil {
		return "", fmt.Errorf("config: user config dir: %w", err)
	}
	name := domain.Current().DataName
	if p := sanitizeProfile(profile); p != "" {
		name += "-" + p
	}
	return filepath.Join(base, name), nil
}

// DefaultDisplayName returns a human-friendly node label for this machine.
func DefaultDisplayName() string {
	if host, err := os.Hostname(); err == nil && strings.TrimSpace(host) != "" {
		h := strings.TrimSpace(host)
		if !(runtime.GOOS == "android" && strings.EqualFold(h, "localhost")) {
			return h
		}
	}
	switch runtime.GOOS {
	case "darwin":
		return "This Mac"
	case "android":
		return "Android"
	default:
		return "This PC"
	}
}

// LoadOrCreate reads node.json from dir, or generates and atomically writes a
// new local-only NodeConfig with a fresh NodeID on first boot.
// Inputs: dir, the node's data directory.
// Returns: the loaded or newly persisted NodeConfig, or an error.
// Side effects: creates dir (0700) and node.json (0600) on first boot.
func LoadOrCreate(dir string) (NodeConfig, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return NodeConfig{}, fmt.Errorf("config: create dir: %w", err)
	}
	path := filepath.Join(dir, "node.json")
	b, err := os.ReadFile(path)
	if err == nil {
		var cfg NodeConfig
		if err := json.Unmarshal(b, &cfg); err != nil {
			return NodeConfig{}, fmt.Errorf("config: parse node.json: %w", err)
		}
		if !identity.ValidID(string(cfg.NodeID)) {
			return NodeConfig{}, errors.New("config: invalid nodeId in node.json")
		}
		if cfg.DisplayName == "" {
			cfg.DisplayName = DefaultDisplayName()
		}
		if cfg.ListenAddr == "" {
			cfg.ListenAddr = "127.0.0.1:0"
		}
		if IsLegacyDefaultPeerListenAddr(cfg.PeerListenAddr) {
			cfg.PeerListenAddr = DefaultPeerListenAddr
		}
		if cfg.AV1MinFreeGB <= 0 {
			cfg.AV1MinFreeGB = DefaultAV1MinFreeGB
		}
		normalizeDeviceFields(&cfg)
		return cfg, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return NodeConfig{}, fmt.Errorf("config: read node.json: %w", err)
	}
	cfg := NodeConfig{
		NodeID:              identity.NewNodeID(),
		DisplayName:         DefaultDisplayName(),
		RemoteAccessEnabled: false,
		ListenAddr:          "127.0.0.1:0",
		PeerListenAddr:      DefaultPeerListenAddr,
		AV1MinFreeGB:        DefaultAV1MinFreeGB,
	}
	if err := Save(dir, cfg); err != nil {
		return NodeConfig{}, err
	}
	return cfg, nil
}

// Save writes cfg atomically to <dir>/node.json with 0600 permissions.
func Save(dir string, cfg NodeConfig) error {
	if !identity.ValidID(string(cfg.NodeID)) {
		return errors.New("config: invalid nodeId")
	}
	normalizeDeviceFields(&cfg)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	b, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return err
	}
	b = append(b, '\n')
	tmp := filepath.Join(dir, "node.json.tmp")
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(dir, "node.json"))
}

func normalizeDeviceFields(cfg *NodeConfig) {
	if cfg.MyGoNodeID != "" {
		cfg.MyGoNodeID = identity.NormalizeMyGoNodeID(cfg.MyGoNodeID)
	}
	if cfg.AV1MaxThreads < 0 {
		cfg.AV1MaxThreads = 0
	}
	if cfg.AV1MinFreeGB < 0 {
		cfg.AV1MinFreeGB = 0
	}
	if cfg.SyncDeleteRecoveryDays != nil {
		d := NormalizeSyncDeleteRecoveryDays(*cfg.SyncDeleteRecoveryDays)
		cfg.SyncDeleteRecoveryDays = &d
	}
	if cfg.SyncRateLimitBps < 0 {
		cfg.SyncRateLimitBps = 0
	}
	if strings.TrimSpace(cfg.FetchSpeed) != "" {
		cfg.FetchSpeed = NormalizeFetchSpeed(cfg.FetchSpeed)
	}
	if len(cfg.EasyTierProfiles) > 0 {
		clean := make([]EasyTierProfile, 0, len(cfg.EasyTierProfiles))
		seen := map[string]bool{}
		for _, p := range cfg.EasyTierProfiles {
			p.ID = strings.TrimSpace(p.ID)
			p.Name = strings.TrimSpace(p.Name)
			p.PublicNetID = strings.ToLower(strings.TrimSpace(p.PublicNetID))
			if p.ID == "" || p.Name == "" || seen[p.ID] {
				continue
			}
			seen[p.ID] = true
			var peers []string
			seenPeer := map[string]bool{}
			for _, rawPeer := range p.Peers {
				u := strings.TrimSpace(rawPeer)
				if u == "" {
					continue
				}
				k := strings.ToLower(u)
				if !seenPeer[k] {
					seenPeer[k] = true
					peers = append(peers, u)
				}
			}
			p.Peers = peers
			clean = append(clean, p)
		}
		cfg.EasyTierProfiles = clean
	}
}

func sanitizeProfile(p string) string {
	p = strings.TrimSpace(p)
	var b strings.Builder
	for _, r := range p {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		}
	}
	return b.String()
}
