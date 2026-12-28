package core

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/config"
	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/YuanZhe-99/MyGo-Network/androidbridge"
	"github.com/YuanZhe-99/MyGo-Network/bridge"
	"github.com/YuanZhe-99/MyGo-Network/netkey"
	"github.com/YuanZhe-99/MyGo-Network/nodeid"
)

// NetworkOptions configures a Node's App Network Assistant and standalone
// on-demand EasyTier connectivity manager. Unset naming fields default to
// domain.Current() so MediaCore remains 100% domain-neutral.
type NetworkOptions struct {
	AppID            string
	AppName          string
	ServiceName      string
	BackgroundPolicy bridge.BackgroundPolicy
	// MobileClient enables foreground contact with paired computers on a listener-less host.
	// Mobile platforms already use this policy by default.
	MobileClient      bool
	InitialForeground *bool
	IdleGrace         time.Duration
	BridgeClient      *bridge.Client
	CoresDir          string
	// LegacyProbePort optionally supplies a TCP candidate for peers missing a service port.
	// Zero leaves compatibility probing disabled unless DiscoverPort is set.
	LegacyProbePort uint16
	// Deprecated: use LegacyProbePort. This never configures mDNS or the TCP listener.
	DiscoverPort  uint16
	Debounce      time.Duration
	Now           func() time.Time
	OnIdleSuspend func()
	OnWake        func()
}

// legacyProbePort resolves the old option once at the manager boundary.
func (opts NetworkOptions) legacyProbePort() uint16 {
	if opts.LegacyProbePort != 0 {
		return opts.LegacyProbePort
	}
	return opts.DiscoverPort
}

// EasyTierProfileInput creates or updates one standalone EasyTier network
// profile. Secret is strictly write-only and never echoed back by any API.
type EasyTierProfileInput struct {
	ID         string   `json:"id,omitempty"`
	Name       string   `json:"name"`
	Secret     string   `json:"secret,omitempty"`
	KeepSecret bool     `json:"keepSecret,omitempty"`
	Peers      []string `json:"peers,omitempty"`
	Enabled    bool     `json:"enabled"`
}

const (
	easyTierSecretKeyPrefix = "easytier:secret:"
	easyTierSecretsFileName = ".easytier_secrets"
)

// buildNetworkManager wires callbacks only for a live network session.
func (n *Node) buildNetworkManager(opts NetworkOptions) *peer.NetworkManager {
	spec := domain.Current()
	appID := strings.TrimSpace(opts.AppID)
	if appID == "" {
		appID = spec.AppID
	}
	appName := strings.TrimSpace(opts.AppName)
	if appName == "" {
		appName = spec.Name
	}
	svcName := strings.TrimSpace(opts.ServiceName)
	if svcName == "" {
		svcName = spec.Scheme + "-peer"
	}
	cfg := n.Config()
	pid := n.PeerIdentity()
	initFG := opts.InitialForeground
	if initFG == nil {
		n.mu.RLock()
		if n.appForeground != nil {
			v := *n.appForeground
			initFG = &v
		}
		n.mu.RUnlock()
	}
	nc := peer.NetworkConfig{
		AppID:             appID,
		AppName:           appName,
		ServiceName:       svcName,
		UseAppAssistant:   cfg.EffectiveUseAppAssistant(),
		BackgroundPolicy:  opts.BackgroundPolicy,
		InitialForeground: initFG,
		IdleGrace:         opts.IdleGrace,
		LocalNodeID:       cfg.NodeID,
		LocalMyGoNodeID:   cfg.MyGoNodeID,
		DisplayName:       cfg.DisplayName,
		CertSHA256:        pid.CertSHA256,
		DiscoverPort:      opts.legacyProbePort(),
		BridgeClient:      opts.BridgeClient,
		CoresDir:          opts.CoresDir,
		Debounce:          opts.Debounce,
		Now:               opts.Now,
		OnIdleSuspend:     opts.OnIdleSuspend,
		OnWake:            opts.OnWake,
	}
	var nm *peer.NetworkManager
	if n.discovery != nil {
		n.discovery.SetService(svcName, appID)
		nc.LANService = n.discovery.LANService()
	}
	nc.DisplayNameFunc = func() string { return n.Config().DisplayName }
	nc.LocalListenerFunc = n.peerSrv.ListenerTCP
	nc.InjectInboundConn = n.peerSrv.InjectRawConn
	nc.SecretStore = n
	nc.OnStatusChanged = func() { signalWork(n.statusUpdates) }
	native, _ := androidbridge.CurrentProvider().(androidbridge.BridgeIdleSuspender)
	nc.OnIdleSuspend = func() {
		n.networkMu.Lock()
		current := n.networkManager() == nm && n.bgCtx.Err() == nil && nm.Status().Suspended
		if current && opts.OnIdleSuspend == nil && native != nil {
			native.CloseBridge()
		}
		n.networkMu.Unlock()
		if current && opts.OnIdleSuspend != nil {
			opts.OnIdleSuspend()
		}
	}
	nc.OnWake = func() {
		if n.networkManager() != nm || n.bgCtx.Err() != nil {
			return
		}
		if n.BackgroundWorkAllowed() {
			signalWork(n.resumeUpdates)
		}
		if opts.OnWake != nil {
			opts.OnWake()
		}
	}
	nc.OnBridgePeers = func(st *bridge.Status, records []bridge.PeerRecord) {
		if n.networkManager() == nm {
			n.enqueueBridge(nm, st, records)
		}
	}
	nc.OnStandaloneUpdate = func([]peer.AdvertisedEndpoint) {
		if n.networkManager() != nm || !n.BackgroundWorkAllowed() {
			return
		}
		signalWork(n.resumeUpdates)
		n.announceEndpointsAsync()
	}
	nc.OnStandalonePeers = func(ids []string) {
		n.routesReady(nm, ids)
	}
	nm = peer.NewNetworkManager(nc)
	nm.SetProfiles(cfg.EasyTierProfiles)
	return nm
}

// routesReady merges simultaneous route updates by device. Status-only changes
// and stale managers cannot start catalog work on unrelated computers.
func (n *Node) routesReady(nm *peer.NetworkManager, ids []string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.network != nm || n.bgCtx.Err() != nil || n.appForeground != nil && !*n.appForeground {
		return
	}
	if n.pathDevices == nil {
		n.pathDevices = make(map[string]bool)
	}
	for _, id := range ids {
		n.pathDevices[id] = true
	}
	signalWork(n.pathUpdates)
}

// StartNetwork configures and starts the node's coordinated network manager
// (EasyTier MyGo App Network Assistant + standalone on-demand no_tun EasyTier
// arbitration). Call after SetSecretStore and any Android network bridge setup;
// Node.Close tears down all sessions, leases, and child processes automatically.
func (n *Node) StartNetwork(opts NetworkOptions) error {
	n.networkMu.Lock()
	defer n.networkMu.Unlock()
	if n.bgCtx == nil || n.bgCtx.Err() != nil {
		return errors.New("core: node is closed")
	}
	n.mu.Lock()
	if opts.InitialForeground != nil {
		n.setVisibilityLocked(*opts.InitialForeground)
	}
	old := n.network
	n.network = nil
	n.pathDevices = nil
	n.mu.Unlock()
	n.releaseManagerLeases()
	if old != nil {
		old.Close()
	}
	nm := n.buildNetworkManager(opts)
	if n.bgCtx.Err() != nil {
		nm.Close()
		return context.Canceled
	}
	if n.BackgroundWorkAllowed() || len(n.leases) != 0 {
		wakeNativeBridge()
	}
	nm.Start(n.bgCtx)
	for lease := range n.leases {
		lease.release = nm.AcquireTransferLease(lease.reason)
	}
	n.mu.Lock()
	if n.bgCtx.Err() != nil {
		n.mu.Unlock()
		n.releaseManagerLeases()
		nm.Close()
		return context.Canceled
	}
	n.network = nm
	n.mobileClient = opts.MobileClient || peer.DefaultDeviceKind() == storage.DeviceKindMobile
	mobile := n.mobileClient
	n.mu.Unlock()
	// A replacement between Start and publication could not notify this manager.
	nm.NotifyLocalListenerChanged()
	signalWork(n.statusUpdates)
	n.onBridgePeersUpdated(nil, nil)
	if old != nil || mobile && n.BackgroundWorkAllowed() {
		signalWork(n.resumeUpdates)
	}
	return nil
}

// networkEvents emits only changed public snapshots outside manager callbacks.
func (n *Node) networkEvents(ctx context.Context) {
	var last *peer.NetworkStatus
	for {
		select {
		case <-ctx.Done():
			return
		case <-n.statusUpdates:
			nm := n.networkManager()
			if nm == nil || ctx.Err() != nil {
				continue
			}
			st := nm.Status()
			// Passive reads may refresh observation times without changing a route.
			for _, peers := range st.DiscoveredByNetwork {
				for i := range peers {
					peers[i].LastSeen = time.Time{}
				}
			}
			if last == nil || !reflect.DeepEqual(*last, st) {
				last = &st
				n.publishChange(NetworkChanged)
			}
		}
	}
}

func (n *Node) networkManager() *peer.NetworkManager {
	n.mu.RLock()
	nm := n.network
	n.mu.RUnlock()
	return nm
}

// bridgeStatus supplies the peer server with network scopes usable by other nodes.
func (n *Node) bridgeStatus() *bridge.Status {
	if nm := n.networkManager(); nm != nil {
		return nm.AdvertisedBridgeStatus()
	}
	return nil
}

func (n *Node) standaloneEndpoints(port string) []peer.AdvertisedEndpoint {
	if nm := n.networkManager(); nm != nil {
		return nm.StandaloneAdvertisedEndpoints(port)
	}
	return nil
}

func (n *Node) notifyNetworkListenerChanged() {
	if nm := n.networkManager(); nm != nil {
		nm.NotifyLocalListenerChanged()
	}
}

// MyGoNodeID returns this device's canonical 16-hex unified MyGo NodeID.
func (n *Node) MyGoNodeID() string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.cfg.MyGoNodeID
}

// MyGoNodeIDFormatted returns this device's unified MyGo NodeID formatted in
// 4x4 lowercase hex groups ("xxxx xxxx xxxx xxxx"), or "" when unavailable.
func (n *Node) MyGoNodeIDFormatted() string {
	return identity.FormatMyGoNodeID(n.MyGoNodeID())
}

// UpdateMyGoNodeID applies a live runtime update to this node's unified 64-bit
// MyGo NodeID (for example when Android sibling identity consensus converges),
// persisting node.json, updating peer headers/invites/discovery, re-registering
// with EasyTier MyGo, announcing to online peers, and notifying subscribers.
// Returns: true when the node's unified MyGo NodeID changed.
func (n *Node) UpdateMyGoNodeID(raw string) bool {
	norm := identity.NormalizeMyGoNodeID(raw)
	if norm == "" {
		return false
	}
	n.mu.Lock()
	if n.cfg.MyGoNodeID == norm {
		n.mu.Unlock()
		return false
	}
	cfg := n.cfg
	cfg.MyGoNodeID = norm
	if err := config.Save(n.dir, cfg); err != nil {
		n.mu.Unlock()
		return false
	}
	n.cfg = cfg
	nm := n.network
	n.mu.Unlock()

	if n.peerSrv != nil {
		n.peerSrv.SetMyGoNodeID(norm)
	}
	if n.discovery != nil {
		n.discovery.SetMyGoNodeID(norm)
	}
	if nm != nil {
		nm.SetLocalMyGoNodeID(norm)
	}
	n.epSyncMu.Lock()
	n.epAnnouncedDig = ""
	n.epSyncMu.Unlock()
	if n.BackgroundWorkAllowed() {
		n.announceEndpointsAsync()
		signalWork(n.resumeUpdates)
	}
	n.notify()
	return true
}

// RefreshMyGoNodeID re-queries MyGo-Network/nodeid.LocalNodeID() and applies
// any converged value live via UpdateMyGoNodeID.
func (n *Node) RefreshMyGoNodeID() string {
	if !n.BackgroundWorkAllowed() {
		return n.MyGoNodeID()
	}
	if id, err := identity.LocalMyGoNodeID(); err == nil && !id.IsZero() {
		n.UpdateMyGoNodeID(id.Hex())
	}
	return n.MyGoNodeID()
}

// NetworkStatus returns a live snapshot of this device's unified MyGo NodeID,
// EasyTier MyGo App Network Assistant status, on-demand easytier-core status,
// and standalone EasyTier network profiles.
func (n *Node) NetworkStatus() peer.NetworkStatus {
	if nm := n.networkManager(); nm != nil {
		return nm.Status()
	}
	cfg := n.Config()
	return peer.OfflineNetworkStatus(cfg.MyGoNodeID, cfg.EffectiveUseAppAssistant(), cfg.EasyTierProfiles)
}

// SetUseAppAssistant toggles EasyTier MyGo App Network Assistant integration,
// persisting the preference in node.json and immediately reconciling active
// assistant sessions and standalone EasyTier arbitration.
func (n *Node) SetUseAppAssistant(_ context.Context, enabled bool) (peer.NetworkStatus, error) {
	n.networkMu.Lock()
	n.mu.Lock()
	cfg := n.cfg
	if cfg.EffectiveUseAppAssistant() == enabled && cfg.UseAppAssistant != nil {
		n.mu.Unlock()
		n.networkMu.Unlock()
		return n.NetworkStatus(), nil
	}
	val := enabled
	cfg.UseAppAssistant = &val
	if err := config.Save(n.dir, cfg); err != nil {
		n.mu.Unlock()
		n.networkMu.Unlock()
		return peer.NetworkStatus{}, err
	}
	n.cfg = cfg
	nm := n.network
	n.mu.Unlock()

	if nm != nil {
		nm.SetUseAppAssistant(enabled)
	}
	n.networkMu.Unlock()
	if nm == nil {
		n.notify()
	} else {
		signalWork(n.statusUpdates)
	}
	return n.NetworkStatus(), nil
}

// ListEasyTierProfiles returns all configured standalone EasyTier profiles with
// live delegation and runtime status (never exposing saved secrets).
func (n *Node) ListEasyTierProfiles() []peer.EasyTierProfileStatus {
	return n.NetworkStatus().EasyTierProfiles
}

// UpsertEasyTierProfile creates or updates a standalone EasyTier network
// profile, persisting write-only network secrets outside node.json and SQLite,
// computing the non-reversible PublicNetID for assistant arbitration, and
// reconciling immediately.
func (n *Node) UpsertEasyTierProfile(_ context.Context, in EasyTierProfileInput) (peer.EasyTierProfileStatus, error) {
	name := strings.TrimSpace(in.Name)
	if name == "" {
		return peer.EasyTierProfileStatus{}, errors.New("core: EasyTier network name is required")
	}
	id := strings.TrimSpace(in.ID)
	if id == "" {
		var raw [8]byte
		if _, err := rand.Read(raw[:]); err != nil {
			return peer.EasyTierProfileStatus{}, err
		}
		id = "et-" + hex.EncodeToString(raw[:])
	}

	n.mu.RLock()
	var existing *config.EasyTierProfile
	for i := range n.cfg.EasyTierProfiles {
		if n.cfg.EasyTierProfiles[i].ID == id {
			cp := n.cfg.EasyTierProfiles[i]
			existing = &cp
			break
		}
	}
	n.mu.RUnlock()

	secret := in.Secret
	hasSecret := secret != ""
	if secret == "" && in.KeepSecret && existing != nil && existing.HasSecret {
		if loaded, err := n.LoadEasyTierSecret(id); err == nil && loaded != "" {
			secret = loaded
			hasSecret = true
		}
	}

	if hasSecret {
		if err := n.saveEasyTierSecret(id, secret); err != nil {
			return peer.EasyTierProfileStatus{}, fmt.Errorf("core: save EasyTier secret: %w", err)
		}
	} else {
		_ = n.deleteEasyTierSecret(id)
	}

	pubNetID := netkey.EasyTierKey(name, secret).PublicID()
	var peers []string
	seenPeer := map[string]bool{}
	for _, rawPeer := range in.Peers {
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
	if len(peers) == 0 {
		peers = []string{config.DefaultEasyTierPeer}
	}

	prof := config.EasyTierProfile{
		ID:          id,
		Name:        name,
		HasSecret:   hasSecret,
		PublicNetID: pubNetID,
		Peers:       peers,
		Enabled:     in.Enabled,
	}

	n.mu.Lock()
	cfg := n.cfg
	updated := make([]config.EasyTierProfile, 0, len(cfg.EasyTierProfiles)+1)
	replaced := false
	for _, cur := range cfg.EasyTierProfiles {
		if cur.ID == id {
			updated = append(updated, prof)
			replaced = true
		} else {
			updated = append(updated, cur)
		}
	}
	if !replaced {
		updated = append(updated, prof)
	}
	cfg.EasyTierProfiles = updated
	if err := config.Save(n.dir, cfg); err != nil {
		n.mu.Unlock()
		return peer.EasyTierProfileStatus{}, err
	}
	n.cfg = cfg
	nm := n.network
	n.mu.Unlock()

	if nm != nil {
		nm.SetProfiles(cfg.EasyTierProfiles)
	}
	n.notify()
	for _, st := range n.ListEasyTierProfiles() {
		if st.ID == id {
			return st, nil
		}
	}
	return peer.EasyTierProfileStatus{
		ID:          prof.ID,
		Name:        prof.Name,
		HasSecret:   prof.HasSecret,
		PublicNetID: prof.PublicNetID,
		Peers:       prof.Peers,
		Enabled:     prof.Enabled,
		State:       "disabled",
	}, nil
}

// SetEasyTierProfileEnabled toggles whether profileID is joined and reconciles
// arbitration and standalone no_tun execution immediately.
func (n *Node) SetEasyTierProfileEnabled(_ context.Context, profileID string, enabled bool) (peer.EasyTierProfileStatus, error) {
	id := strings.TrimSpace(profileID)
	if id == "" {
		return peer.EasyTierProfileStatus{}, errors.New("core: profileId is required")
	}
	n.mu.Lock()
	cfg := n.cfg
	found := false
	updated := make([]config.EasyTierProfile, len(cfg.EasyTierProfiles))
	copy(updated, cfg.EasyTierProfiles)
	for i := range updated {
		if updated[i].ID == id {
			updated[i].Enabled = enabled
			found = true
			break
		}
	}
	if !found {
		n.mu.Unlock()
		return peer.EasyTierProfileStatus{}, errors.New("core: EasyTier profile not found")
	}
	cfg.EasyTierProfiles = updated
	if err := config.Save(n.dir, cfg); err != nil {
		n.mu.Unlock()
		return peer.EasyTierProfileStatus{}, err
	}
	n.cfg = cfg
	nm := n.network
	n.mu.Unlock()

	if nm != nil {
		nm.SetProfiles(cfg.EasyTierProfiles)
	}
	n.notify()
	for _, st := range n.ListEasyTierProfiles() {
		if st.ID == id {
			return st, nil
		}
	}
	return peer.EasyTierProfileStatus{}, errors.New("core: EasyTier profile not found")
}

// DeleteEasyTierProfile stops any standalone instance for profileID, wipes its
// stored write-only secret, and removes the profile from node.json.
func (n *Node) DeleteEasyTierProfile(_ context.Context, profileID string) error {
	id := strings.TrimSpace(profileID)
	if id == "" {
		return errors.New("core: profileId is required")
	}
	n.mu.Lock()
	cfg := n.cfg
	updated := make([]config.EasyTierProfile, 0, len(cfg.EasyTierProfiles))
	found := false
	for _, p := range cfg.EasyTierProfiles {
		if p.ID == id {
			found = true
			continue
		}
		updated = append(updated, p)
	}
	if !found {
		n.mu.Unlock()
		return errors.New("core: EasyTier profile not found")
	}
	cfg.EasyTierProfiles = updated
	if err := config.Save(n.dir, cfg); err != nil {
		n.mu.Unlock()
		return err
	}
	n.cfg = cfg
	nm := n.network
	n.mu.Unlock()

	_ = n.deleteEasyTierSecret(id)
	if nm != nil {
		nm.SetProfiles(cfg.EasyTierProfiles)
	}
	n.notify()
	return nil
}

// SetForeground updates whether the host application currently has a visible
// foreground UI, driving battery-safe BackgroundSuspend / BackgroundPassiveInbound
// transitions via MyGo-Network/bridge.Manager and Channel 3 landisc suspension.
// Safe to call before or after StartNetwork.
func (n *Node) SetForeground(fg bool) {
	n.networkMu.Lock()
	defer n.networkMu.Unlock()
	if n.bgCtx == nil || n.bgCtx.Err() != nil {
		return
	}
	n.mu.Lock()
	changed := n.setVisibilityLocked(fg)
	nm := n.network
	mobile := n.mobileClient
	n.mu.Unlock()
	if fg {
		wakeNativeBridge()
	}
	if nm != nil {
		nm.SetForeground(fg)
	} else if runtime.GOOS == "android" && n.discovery != nil {
		n.discovery.SetSuspended(!fg)
	}
	if changed && fg {
		n.onBridgePeersUpdated(nil, nil)
		// A mobile manifest carries the name. Avoid queuing redundant name
		// announcements ahead of the catalog in the same network slots.
		if n.store != nil && !mobile {
			n.announceDisplayNameAsync()
		}
		signalWork(n.resumeUpdates)
	}
}

// RefreshDiscovery executes strictly on-demand, bounded Channel 3 LAN mDNS
// queries (_mygo._tcp.local.) in parallel with Channel 1 (EasyTier MyGo
// Assistant) and Channel 2 (built-in no_tun EasyTier) /api/v1/peer/discover
// probes, returning the freshly merged DiscoveredPeer list.
func (n *Node) RefreshDiscovery(ctx context.Context) ([]peer.DiscoveredPeer, error) {
	ctx, cancel, ok := n.BackgroundWorkContext(ctx)
	defer cancel()
	if !ok {
		return nil, ctx.Err()
	}
	cfg := n.Config()
	if nm := n.networkManager(); nm != nil {
		disc := nm.RefreshDiscovery(ctx)
		if n.discovery != nil && cfg.RemoteAccessEnabled {
			disc = peer.MergeDiscoveredPeers(cfg.NodeID, cfg.MyGoNodeID, n.discovery.List(), disc)
		}
		if ctx.Err() != nil || nm != n.networkManager() {
			return nil, context.Canceled
		}
		return disc, nil
	}
	var lanDisc []peer.DiscoveredPeer
	if n.discovery != nil {
		if queried, err := n.discovery.Query(ctx); err == nil {
			lanDisc = queried
		} else {
			lanDisc = n.discovery.List()
		}
	}
	return peer.MergeDiscoveredPeers(cfg.NodeID, cfg.MyGoNodeID, lanDisc), ctx.Err()
}

// AcquireNetworkLease acquires a transfer-scoped EasyTier MyGo wake lease for
// the duration of an active sync, download, or remote streaming transfer.
// Returns an idempotent release function that must be called when the transfer ends.
func (n *Node) AcquireNetworkLease(reason string) func() {
	return n.acquireLease(reason)
}

// resolveLANNodeIDAddrs provides only unscoped LAN observations during manager-free pairing.
// A concurrently installed manager owns its own scoped lookup and must never be flattened here.
func (n *Node) resolveLANNodeIDAddrs(ctx context.Context, targetID nodeid.NodeID) []string {
	ctx, cancel, ok := n.BackgroundWorkContext(ctx)
	defer cancel()
	if !ok || n.networkManager() != nil || n.discovery == nil {
		return nil
	}
	wantHex := identity.NormalizeMyGoNodeID(targetID.Hex())
	if wantHex == "" {
		return nil
	}
	var addrs []string
	collect := func(peers []peer.DiscoveredPeer) {
		for _, dp := range peers {
			if identity.NormalizeMyGoNodeID(dp.MyGoNodeID) == wantHex && dp.PeerAddr != "" {
				addrs = append(addrs, dp.PeerAddr)
			}
		}
	}
	if queried, err := n.discovery.Query(ctx); err == nil {
		collect(queried)
	}
	collect(n.discovery.List())
	return storage.MergePeerAddresses(addrs)
}

// wakeNativeBridge authorizes a new binding before a foreground or transfer wake.
func wakeNativeBridge() {
	if p, ok := androidbridge.CurrentProvider().(interface{ WakeBridge() }); ok {
		p.WakeBridge()
	}
}

func (n *Node) saveEasyTierSecret(profileID, secret string) error {
	n.mu.RLock()
	ss := n.secrets
	n.mu.RUnlock()
	if ss != nil && ss.IsAvailable() {
		buf := []byte(secret)
		defer clear(buf)
		if err := ss.Set(easyTierSecretKeyPrefix+profileID, buf); err == nil {
			_ = n.deleteEasyTierSecretFileEntry(profileID)
			return nil
		}
	}
	return n.writeEasyTierSecretFileEntry(profileID, secret)
}

// LoadEasyTierSecret reads the write-only EasyTier network secret for profileID
// strictly for passing into standalone easytier-core via ET_NETWORK_SECRET.
func (n *Node) LoadEasyTierSecret(profileID string) (string, error) {
	n.mu.RLock()
	ss := n.secrets
	n.mu.RUnlock()
	if ss != nil {
		if b, err := ss.Get(easyTierSecretKeyPrefix + profileID); err == nil {
			s := string(b)
			clear(b)
			return s, nil
		}
	}
	return n.readEasyTierSecretFileEntry(profileID)
}

func (n *Node) deleteEasyTierSecret(profileID string) error {
	n.mu.RLock()
	ss := n.secrets
	n.mu.RUnlock()
	if ss != nil {
		_ = ss.Delete(easyTierSecretKeyPrefix + profileID)
	}
	return n.deleteEasyTierSecretFileEntry(profileID)
}

func (n *Node) easyTierSecretsPath() string {
	return filepath.Join(n.dir, easyTierSecretsFileName)
}

func (n *Node) readEasyTierSecretFileEntry(profileID string) (string, error) {
	n.easyTierSecretMu.Lock()
	defer n.easyTierSecretMu.Unlock()
	b, err := os.ReadFile(n.easyTierSecretsPath())
	if err != nil {
		return "", err
	}
	defer clear(b)
	var m map[string]string
	if err := json.Unmarshal(b, &m); err != nil {
		return "", err
	}
	return m[profileID], nil
}

func (n *Node) writeEasyTierSecretFileEntry(profileID, secret string) error {
	n.easyTierSecretMu.Lock()
	defer n.easyTierSecretMu.Unlock()
	p := n.easyTierSecretsPath()
	m := map[string]string{}
	if b, err := os.ReadFile(p); err == nil {
		_ = json.Unmarshal(b, &m)
		clear(b)
	}
	m[profileID] = secret
	raw, err := json.Marshal(m)
	if err != nil {
		return err
	}
	defer clear(raw)
	if err := os.MkdirAll(n.dir, 0o700); err != nil {
		return err
	}
	tmp := p + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, p)
}

func (n *Node) deleteEasyTierSecretFileEntry(profileID string) error {
	n.easyTierSecretMu.Lock()
	defer n.easyTierSecretMu.Unlock()
	p := n.easyTierSecretsPath()
	b, err := os.ReadFile(p)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	m := map[string]string{}
	_ = json.Unmarshal(b, &m)
	clear(b)
	if _, ok := m[profileID]; !ok {
		return nil
	}
	delete(m, profileID)
	if len(m) == 0 {
		return os.Remove(p)
	}
	raw, err := json.Marshal(m)
	if err != nil {
		return err
	}
	defer clear(raw)
	tmp := p + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, p)
}
