package peer

import (
	"context"
	"net"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/config"
	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/YuanZhe-99/MyGo-Network/arbitrator"
	"github.com/YuanZhe-99/MyGo-Network/bridge"
	"github.com/YuanZhe-99/MyGo-Network/dialer"
	"github.com/YuanZhe-99/MyGo-Network/etcores"
	"github.com/YuanZhe-99/MyGo-Network/landisc"
	"github.com/YuanZhe-99/MyGo-Network/nodeid"
	"github.com/YuanZhe-99/MyGo-Network/orchestrator"
	"github.com/YuanZhe-99/MyGo-Network/peerdisc"
)

// EasyTierSecretStore loads write-only EasyTier network secrets on demand when
// starting a standalone no_tun easytier-core process or Android FFI instance.
// Secrets are never logged or emitted in status structs.
type EasyTierSecretStore interface {
	LoadEasyTierSecret(profileID string) (string, error)
}

// NetworkConfig configures a domain-neutral peer.NetworkManager coordinating
// EasyTier MyGo App Network Assistant (via MyGo-Network/bridge.Manager),
// standalone on-demand no_tun EasyTier profiles (desktop binary or Android FFI),
// unified Channel 1/2 NodeID discovery (via MyGo-Network/peerdisc.Engine), and
// direct/LAN endpoint dialing.
type NetworkConfig struct {
	AppID             string
	AppName           string
	ServiceName       string
	UseAppAssistant   bool
	BackgroundPolicy  bridge.BackgroundPolicy
	InitialForeground *bool
	IdleGrace         time.Duration
	LocalNodeID       identity.NodeID
	LocalMyGoNodeID   string
	DisplayName       string
	DisplayNameFunc   func() string
	CertSHA256        string
	DiscoverPort      uint16
	LocalPortFunc     func() uint16
	// LocalListenerFunc supersedes LocalPortFunc and reports whether the bound port accepts 127.0.0.1.
	LocalListenerFunc  func() (port uint16, loopbackIPv4 bool)
	InjectInboundConn  func(net.Conn) error
	BridgeClient       *bridge.Client
	EnableLAN          bool
	LANService         *landisc.Service
	LANConfig          *landisc.Config
	CoresDir           string
	SecretStore        EasyTierSecretStore
	Debounce           time.Duration
	Now                func() time.Time
	OnStatusChanged    func()
	OnBridgePeers      func(status *bridge.Status, peers []bridge.PeerRecord)
	OnStandaloneUpdate func(endpoints []AdvertisedEndpoint)
	// OnStandalonePeers reports devices with new or changed usable paths, separately from local advertisements.
	OnStandalonePeers func(deviceIDs []string)
	OnIdleSuspend     func()
	OnWake            func()

	standaloneFactory standaloneRunnerFactory
	ffiLib            easyTierFFILib
	ffiPollInterval   time.Duration
}

// AssistantNetworkInfo describes one EasyTier or Tailscale overlay network
// currently shared through EasyTier MyGo's App Network Assistant without
// exposing any network secrets.
type AssistantNetworkInfo struct {
	ID             string `json:"id"`
	Kind           string `json:"kind"`
	Name           string `json:"name"`
	PublicNetID    string `json:"publicNetId"`
	Connected      bool   `json:"connected"`
	SelfIPv4       string `json:"selfIpv4,omitempty"`
	SelfIPv6       string `json:"selfIpv6,omitempty"`
	MagicDNSDomain string `json:"magicDnsDomain,omitempty"`
	ScopedDomain   string `json:"scopedDomain,omitempty"`
	PeerCount      int    `json:"peerCount,omitempty"`
}

// AssistantStatus reports live EasyTier MyGo App Network Assistant state.
type AssistantStatus struct {
	Enabled              bool                   `json:"enabled"`
	Connected            bool                   `json:"connected"`
	Dataplane            string                 `json:"dataplane,omitempty"`
	NetworkMode          string                 `json:"networkMode,omitempty"`
	AndroidUserspaceMode bool                   `json:"androidUserspaceMode,omitempty"`
	CallerRouted         bool                   `json:"callerRouted,omitempty"`
	NeedsProxy           bool                   `json:"needsProxy,omitempty"`
	NeedsInboundForward  bool                   `json:"needsInboundForward,omitempty"`
	DNSAddr              string                 `json:"dnsAddr,omitempty"`
	Socks5Addr           string                 `json:"socks5Addr,omitempty"`
	ServiceRegistered    bool                   `json:"serviceRegistered,omitempty"`
	ActiveLease          bool                   `json:"activeLease,omitempty"`
	HubNodeID            string                 `json:"hubNodeId,omitempty"`
	Networks             []AssistantNetworkInfo `json:"networks,omitempty"`
	SharedNetworkCount   int                    `json:"sharedNetworkCount"`
	PeerCount            int                    `json:"peerCount"`
	LastError            string                 `json:"lastError,omitempty"`
}

// EasyTierCoreStatus reports built-in EasyTier runtime availability (on-demand
// desktop easytier-core binary or bundled Android libeasytier_ffi.so library)
// and desktop download progress.
type EasyTierCoreStatus struct {
	Supported       bool   `json:"supported"`
	Installed       bool   `json:"installed"`
	Bundled         bool   `json:"bundled,omitempty"`
	Version         string `json:"version"`
	Downloading     bool   `json:"downloading,omitempty"`
	DownloadedBytes int64  `json:"downloadedBytes,omitempty"`
	TotalBytes      int64  `json:"totalBytes,omitempty"`
	LastError       string `json:"lastError,omitempty"`
}

// EasyTierProfileStatus combines persisted standalone EasyTier profile metadata
// with live arbitration (DelegatedToAssistant) and runtime process telemetry.
type EasyTierProfileStatus struct {
	ID                        string   `json:"id"`
	Name                      string   `json:"name"`
	HasSecret                 bool     `json:"hasSecret"`
	PublicNetID               string   `json:"publicNetId,omitempty"`
	Peers                     []string `json:"peers,omitempty"`
	Enabled                   bool     `json:"enabled"`
	State                     string   `json:"state"`
	DelegatedToAssistant      bool     `json:"delegatedToAssistant,omitempty"`
	MatchedAssistantNetworkID string   `json:"matchedAssistantNetworkId,omitempty"`
	DebouncePending           bool     `json:"debouncePending,omitempty"`
	VirtualIPv4               string   `json:"virtualIpv4,omitempty"`
	VirtualDomain             string   `json:"virtualDomain,omitempty"`
	Socks5Addr                string   `json:"socks5Addr,omitempty"`
	PeerCount                 int      `json:"peerCount,omitempty"`
	LastError                 string   `json:"lastError,omitempty"`
}

// NetworkStatus summarizes all three connectivity layers for UI and API consumers.
type NetworkStatus struct {
	MyGoNodeID          string                      `json:"mygoNodeId,omitempty"`
	MyGoNodeIDFormatted string                      `json:"mygoNodeIdFormatted,omitempty"`
	Suspended           bool                        `json:"suspended,omitempty"`
	BackgroundPolicy    string                      `json:"backgroundPolicy,omitempty"`
	Assistant           AssistantStatus             `json:"assistant"`
	EasyTierCore        EasyTierCoreStatus          `json:"easytierCore"`
	EasyTierProfiles    []EasyTierProfileStatus     `json:"easytierProfiles,omitempty"`
	DiscoveredByNetwork map[string][]DiscoveredPeer `json:"discoveredByNetwork,omitempty"`
}

// DataplaneNeedsProxy reports whether outbound overlay traffic through EasyTier
// MyGo must traverse the assistant's SOCKS5 channel (desktop userspace_socks5,
// Android non-VPN android_userspace Clash coexistence, or Android VPN when this
// app is excluded from VPN routing).
func DataplaneNeedsProxy(st *bridge.Status) bool {
	if st == nil {
		return false
	}
	return dialer.RequiresProxy(*st)
}

// DataplaneNeedsInboundForward reports whether inbound overlay connections to
// registered service ports arrive over bridge.Client.ListenInbound streams
// rather than directly on the OS network stack.
func DataplaneNeedsInboundForward(st *bridge.Status) bool {
	if st == nil {
		return false
	}
	return bridge.DataplaneNeedsInboundForward(*st)
}

// NetworkManager coordinates EasyTier MyGo App Network Assistant (via
// MyGo-Network/bridge.Manager), standalone on-demand no_tun EasyTier profiles
// with duplicate-mesh arbitration, unified Channel 1/2 NodeID discovery (via
// MyGo-Network/peerdisc.Engine), and overlay-aware SOCKS5/DNS peer dialing.
//
// Lock ordering invariant: never hold m.mu while calling any method on m.mgr.
type NetworkManager struct {
	cfg        NetworkConfig
	client     *bridge.Client
	arb        *arbitrator.Arbitrator
	disc       *peerdisc.Engine
	debDur     time.Duration
	idleGrace  time.Duration
	certSHA256 string
	certPre    string

	mu                   sync.RWMutex
	started              bool
	closed               bool
	runCtx               context.Context
	runCancel            context.CancelFunc
	mgr                  *bridge.Manager
	useAppAssistant      bool
	foreground           bool
	bgPolicy             bridge.BackgroundPolicy
	suspended            bool
	bridgeReady          bool // Registered routed or virtual delivery. Native delivery is per network.
	standaloneIdleTimer  *time.Timer
	activeTransfers      int
	leases               map[*transferLease]struct{}
	localMyGoNodeID      string
	displayName          string
	profiles             []config.EasyTierProfile
	bridgeConnected      bool
	initialAssistantDone bool
	registrationGrace    *time.Timer
	bridgeStatus         *bridge.Status
	bridgePeers          []bridge.PeerRecord
	bridgeErr            string
	bridgeServiceReg     bool
	bridgeRegisteredPort uint16
	bridgeActiveLease    bool
	lastBridgeDigest     string
	lastServiceKey       string
	serviceRead          uint64
	listenerPort         uint16
	listenerLoopback     bool
	serviceNameFallback  string

	coreStatus    EasyTierCoreStatus
	coreInstallMu sync.Mutex
	ffiReg        *ffiInstanceRegistry
	ffiOwner      uint64
	evals         map[string]arbitrator.Evaluation
	runners       map[string]*standaloneRunner

	life                                 sync.Mutex
	owner                                *orchestrator.Manager
	revision, idleEpoch                  uint64
	desired                              map[string]runnerSettings
	known                                map[string]bool
	retry                                map[string]*runnerRetry
	debounce                             *time.Timer
	bridgeDirty, runnerDirty, closedDone chan struct{}
	events                               chan struct{}
	pending                              networkEvents
	observed                             time.Time
	standaloneObserved                   time.Time
	lastStandalone                       string
	lastEndpoints                        string
	routeCtx                             context.Context
	recovery                             routeRecovery
	revoke                               context.CancelFunc
	wg                                   sync.WaitGroup
}

// NewNetworkManager constructs a NetworkManager with domain-neutral defaults
// derived from domain.Current() whenever AppID, AppName, or ServiceName is unset.
func NewNetworkManager(cfg NetworkConfig) *NetworkManager {
	spec := domain.Current()
	if strings.TrimSpace(cfg.AppID) == "" {
		cfg.AppID = spec.AppID
	}
	if strings.TrimSpace(cfg.AppName) == "" {
		cfg.AppName = spec.Name
	}
	if strings.TrimSpace(cfg.ServiceName) == "" {
		cfg.ServiceName = spec.Scheme + "-peer"
	}
	client := cfg.BridgeClient
	if client == nil {
		client = bridge.NewDefaultClient()
	}
	deb := cfg.Debounce
	if deb <= 0 {
		deb = arbitrator.DefaultDisconnectDebounce
	}
	bgPolicy := backgroundPolicy(cfg.BackgroundPolicy)
	initFG := true
	if cfg.InitialForeground != nil {
		initFG = *cfg.InitialForeground
	}
	idleGrace := cfg.IdleGrace
	if idleGrace == 0 {
		idleGrace = bridge.DefaultIdleGrace
	} else if idleGrace < 0 {
		idleGrace = 0
	}

	certFull := strings.ToLower(strings.TrimSpace(cfg.CertSHA256))
	certPre := certFull
	if len(certPre) > 16 {
		certPre = certPre[:16]
	}

	ffiReg := defaultFFIRegistry
	if cfg.ffiLib != nil {
		ffiReg = newFFIInstanceRegistry()
	}

	m := &NetworkManager{
		cfg:             cfg,
		client:          client,
		arb:             arbitrator.New(arbitrator.Options{Debounce: deb, Now: cfg.Now}),
		debDur:          deb,
		idleGrace:       idleGrace,
		certSHA256:      certFull,
		certPre:         certPre,
		useAppAssistant: cfg.UseAppAssistant,
		foreground:      initFG,
		bgPolicy:        bgPolicy,
		localMyGoNodeID: identity.NormalizeMyGoNodeID(cfg.LocalMyGoNodeID),
		displayName:     strings.TrimSpace(cfg.DisplayName),
		ffiReg:          ffiReg,
		ffiOwner:        ffiManagerSequence.Add(1),
		evals:           map[string]arbitrator.Evaluation{},
		runners:         map[string]*standaloneRunner{},
	}

	m.owner = orchestrator.New(m.runStandalone)
	m.leases = make(map[*transferLease]struct{})
	m.desired = make(map[string]runnerSettings)
	m.known = make(map[string]bool)
	m.retry = make(map[string]*runnerRetry)
	m.bridgeDirty = make(chan struct{}, 1)
	m.runnerDirty = make(chan struct{}, 1)
	m.closedDone = make(chan struct{})
	m.events = make(chan struct{}, 1)
	m.routeCtx, m.revoke = context.WithCancel(context.Background())
	var defaultPorts []uint16
	if cfg.DiscoverPort > 0 {
		defaultPorts = []uint16{cfg.DiscoverPort}
	}
	m.disc = peerdisc.New(peerdisc.Config{
		Service: cfg.ServiceName,
		AppID:   cfg.AppID,
		SelfNodeID: func() nodeid.NodeID {
			m.mu.RLock()
			raw := m.localMyGoNodeID
			m.mu.RUnlock()
			id, _ := nodeid.Parse(raw)
			return id
		},
		BridgeClient:   client,
		AllowActive:    m.allowActive,
		EnableLAN:      cfg.EnableLAN,
		LANService:     cfg.LANService,
		LANConfig:      cfg.LANConfig,
		DefaultPorts:   defaultPorts,
		ProbeEndpoint:  m.probeDiscoverForPeerDisc,
		StandaloneDial: m.standaloneDialerForPeerDisc,
		Now:            cfg.Now,
	})

	m.refreshCoreStatusLocked()
	return m
}

// SetLocalMyGoNodeID updates this node's unified 16-hex MyGo NodeID at runtime
// (for example when Android identity consensus converges), refreshing any active
// EasyTier MyGo service registration and Channel 2 standalone mesh hostname.
func (m *NetworkManager) SetLocalMyGoNodeID(raw string) {
	norm := identity.NormalizeMyGoNodeID(raw)
	m.mu.Lock()
	if m.localMyGoNodeID == norm {
		m.mu.Unlock()
		return
	}
	m.localMyGoNodeID = norm
	started := m.started && !m.closed
	if started {
		m.resetRoutesLocked()
		m.disc.InvalidateCache()
		m.reconcileLocked()
	}
	m.mu.Unlock()

	if !started {
		return
	}
	m.syncManagerService()
	m.notifyChanged()
}

// SetDisplayName updates the node display name advertised in EasyTier MyGo
// service registration metadata and refreshes any active service session.
func (m *NetworkManager) SetDisplayName(name string) {
	clean := strings.TrimSpace(name)
	m.mu.Lock()
	if m.displayName == clean {
		m.mu.Unlock()
		return
	}
	m.displayName = clean
	started := m.started && !m.closed
	m.mu.Unlock()

	if !started {
		return
	}
	m.syncManagerService()
	m.notifyChanged()
}

// SetProfiles replaces the configured standalone EasyTier profiles and
// immediately reconciles arbitration and standalone instances.
func (m *NetworkManager) SetProfiles(profiles []config.EasyTierProfile) {
	cp := append([]config.EasyTierProfile(nil), profiles...)
	m.mu.Lock()
	for i := range cp {
		cp[i].Peers = slices.Clone(cp[i].Peers)
	}
	m.profiles = cp
	started := m.started && !m.closed
	if started {
		m.reconcileLocked()
	}
	m.mu.Unlock()

	if !started {
		return
	}
	m.notifyChanged()
}

// NotifyLocalListenerChanged refreshes EasyTier MyGo service registration,
// userspace inbound forwarding, and standalone Channel 2 mesh hostname +
// --tcp-whitelist forwarding whenever the local peer mTLS listener starts,
// stops, changes address or changes dynamic port.
func (m *NetworkManager) NotifyLocalListenerChanged() {
	m.mu.RLock()
	started := m.started && !m.closed
	m.mu.RUnlock()
	if !started {
		return
	}
	m.syncManagerService()
}

// BridgeStatus returns a defensive copy of the latest live EasyTier MyGo
// bridge.Status snapshot, or nil when disconnected, suspended, or disabled.
func (m *NetworkManager) BridgeStatus() *bridge.Status {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed || m.suspended || !m.useAppAssistant || !m.bridgeConnected || m.bridgeStatus == nil {
		return nil
	}
	cp := *m.bridgeStatus
	cp.ConnectedApps = nil
	cp.Networks = append([]bridge.NetworkStatus(nil), m.bridgeStatus.Networks...)
	cp.Capabilities = append([]string(nil), m.bridgeStatus.Capabilities...)
	return &cp
}

// backgroundPolicy applies the same platform defaults to offline and live views.
func backgroundPolicy(policy bridge.BackgroundPolicy) bridge.BackgroundPolicy {
	if policy != "" {
		return policy
	}
	if runtime.GOOS == "android" {
		return bridge.BackgroundSuspend
	}
	return bridge.BackgroundPassiveInbound
}

// OfflineNetworkStatus projects saved intent without starting discovery or checking installation.
func OfflineNetworkStatus(id string, enabled bool, profiles []config.EasyTierProfile) NetworkStatus {
	id = identity.NormalizeMyGoNodeID(id)
	_, supported := etcores.PinnedAsset(runtime.GOOS, runtime.GOARCH)
	st := NetworkStatus{MyGoNodeID: id, MyGoNodeIDFormatted: identity.FormatMyGoNodeID(id),
		BackgroundPolicy: string(backgroundPolicy("")), Assistant: AssistantStatus{Enabled: enabled},
		EasyTierCore:     EasyTierCoreStatus{Version: etcores.PinnedTag, Supported: supported || androidEasyTierFFISupported, Bundled: androidEasyTierFFISupported},
		EasyTierProfiles: make([]EasyTierProfileStatus, 0, len(profiles))}
	for _, p := range profiles {
		ps := profileStatus(p)
		if p.Enabled {
			ps.State = "inactive"
		}
		st.EasyTierProfiles = append(st.EasyTierProfiles, ps)
	}
	return st
}

// profileStatus copies the public fields and keeps peer lists independent of saved settings.
func profileStatus(p config.EasyTierProfile) EasyTierProfileStatus {
	return EasyTierProfileStatus{ID: p.ID, Name: p.Name, HasSecret: p.HasSecret, PublicNetID: p.PublicNetID,
		Peers: slices.Clone(p.Peers), Enabled: p.Enabled, State: "disabled"}
}

// Status returns a complete snapshot of local NodeID, lifecycle state,
// EasyTier MyGo App Network Assistant state, EasyTier core status, standalone
// EasyTier profiles, and passive per-network discovered peers.
func (m *NetworkManager) Status() NetworkStatus {
	m.mu.RLock()
	as := AssistantStatus{
		Enabled:           m.useAppAssistant,
		Connected:         m.useAppAssistant && m.bridgeConnected && m.bridgeStatus != nil,
		ServiceRegistered: m.bridgeServiceReg,
		ActiveLease:       m.bridgeActiveLease,
		LastError:         m.bridgeErr,
	}
	if as.Connected && m.bridgeStatus != nil {
		st := m.bridgeStatus
		as.Dataplane = string(st.Dataplane)
		as.NetworkMode = st.NetworkMode
		as.AndroidUserspaceMode = st.Dataplane == bridge.DataplaneAndroidUserspace
		as.CallerRouted = st.CallerRouted
		as.NeedsProxy = DataplaneNeedsProxy(st)
		as.NeedsInboundForward = DataplaneNeedsInboundForward(st)
		as.DNSAddr = st.DNSAddr
		as.Socks5Addr = st.Socks5Addr
		as.HubNodeID = st.NodeID.Hex()
		as.PeerCount = len(m.bridgePeers)
		for _, n := range st.Networks {
			if n.Connected {
				as.SharedNetworkCount++
			}
			as.Networks = append(as.Networks, AssistantNetworkInfo{
				ID:             n.ID,
				Kind:           n.Kind,
				Name:           n.Name,
				PublicNetID:    n.PublicNetID,
				Connected:      n.Connected,
				SelfIPv4:       n.SelfIPv4,
				SelfIPv6:       n.SelfIPv6,
				MagicDNSDomain: n.MagicDNSDomain,
				ScopedDomain:   n.ScopedDomain,
				PeerCount:      n.PeerCount,
			})
		}
	}

	suspended := m.suspended
	profiles := make([]EasyTierProfileStatus, 0, len(m.profiles))
	for _, p := range m.profiles {
		ps := profileStatus(p)
		if p.Enabled {
			if suspended {
				ps.State = "suspended"
			} else {
				if ev, ok := m.evals[p.ID]; ok {
					ps.DebouncePending = ev.DebouncePending
					if ev.Decision == arbitrator.DelegatedToHub && m.owner.Status(p.ID).Phase == orchestrator.Idle {
						ps.State = "delegated"
						ps.DelegatedToAssistant = true
						ps.MatchedAssistantNetworkID = ev.MatchedHubNetworkID
					}
				}
				if !ps.DelegatedToAssistant {
					state := m.owner.Status(p.ID)
					if state.Mode == orchestrator.Suspended {
						ps.State = "suspended"
					} else if state.Err != nil {
						ps.State = "error"
						ps.LastError = storage.RedactLog(state.Err.Error())
					} else if state.Mode == orchestrator.Duplicate {
						ps.State = "duplicate"
					} else if r := m.runners[p.ID]; m.availableLocked(r) {
						snap := r.Snapshot()
						ps.State = snap.State
						ps.VirtualIPv4 = snap.VirtualIPv4
						ps.VirtualDomain = snap.VirtualDomain
						ps.Socks5Addr = snap.Socks5Addr
						ps.PeerCount = snap.PeerCount
						ps.LastError = snap.LastError
					} else if !m.coreStatus.Supported && m.cfg.standaloneFactory == nil {
						ps.State = "unsupported"
					} else if m.coreStatus.Downloading {
						ps.State = "downloading"
					} else {
						ps.State = "starting"
					}
				}
			}
		}
		profiles = append(profiles, ps)
	}

	mygoID := m.localMyGoNodeID
	bgPolicy := string(m.bgPolicy)
	coreSt := m.coreStatus
	started := m.started && !m.closed
	m.mu.RUnlock()

	var byNet map[string][]DiscoveredPeer
	if started {
		byNet = m.DiscoveredByNetwork()
		if len(byNet) == 0 {
			byNet = nil
		}
	}

	return NetworkStatus{
		MyGoNodeID:          mygoID,
		MyGoNodeIDFormatted: identity.FormatMyGoNodeID(mygoID),
		Suspended:           suspended,
		BackgroundPolicy:    bgPolicy,
		Assistant:           as,
		EasyTierCore:        coreSt,
		EasyTierProfiles:    profiles,
		DiscoveredByNetwork: byNet,
	}
}

// StandaloneAdvertisedEndpoints returns virtual IPv4 and verified <hostname>.et.net
// endpoints assigned to any running standalone no_tun EasyTier instances for
// inclusion in Server.AdvertisedEndpoints.
func (m *NetworkManager) StandaloneAdvertisedEndpoints(port string) []AdvertisedEndpoint {
	port = strings.TrimSpace(port)
	if port == "" {
		return nil
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []AdvertisedEndpoint
	seen := map[string]bool{}
	add := func(host, netID string) {
		addr := storage.NormalizePeerAddress(net.JoinHostPort(host, port))
		if addr == "" || storage.IsInvalidProxyOrReservedAddress(addr) {
			return
		}
		key := netID + "|" + strings.ToLower(addr)
		if seen[key] {
			return
		}
		seen[key] = true
		out = append(out, AdvertisedEndpoint{
			Addr:      addr,
			Kind:      storage.EndpointKindEasyTier,
			NetworkID: netID,
		})
	}
	for _, r := range m.runners {
		if !m.availableLocked(r) {
			continue
		}
		snap := r.Snapshot()
		if snap.State != "running" {
			continue
		}
		if dom := strings.TrimSpace(snap.VirtualDomain); dom != "" && !storage.IsBareOverlayZone(dom) {
			add(dom, r.instance.PublicNetID)
		}
		if ip := net.ParseIP(strings.TrimSpace(snap.VirtualIPv4)); ip != nil && !ip.IsLoopback() && !storage.IsInvalidProxyOrReservedIP(ip) {
			add(ip.String(), r.instance.PublicNetID)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Addr == out[j].Addr {
			return out[i].NetworkID < out[j].NetworkID
		}
		return out[i].Addr < out[j].Addr
	})
	return out
}

// localListener reads a single binding. A port alone cannot establish IPv4 coverage.
func (m *NetworkManager) localListener() (uint16, bool) {
	if m.cfg.LocalListenerFunc != nil {
		return m.cfg.LocalListenerFunc()
	}
	if m.cfg.LocalPortFunc != nil {
		return m.cfg.LocalPortFunc(), false
	}
	return 0, false
}

// hostService reads host-supplied listener and display callbacks outside state locks.
func (m *NetworkManager) hostService() (uint16, bool, string) {
	var name string
	if m.cfg.DisplayNameFunc != nil {
		name = strings.TrimSpace(m.cfg.DisplayNameFunc())
	}
	port, loop := m.localListener()
	return port, port != 0 && loop, name
}

// currentDisplayNameLocked prefers an explicit name over the host default.
func (m *NetworkManager) currentDisplayNameLocked() string {
	if m.displayName != "" {
		return m.displayName
	}
	return m.serviceNameFallback
}

// truncateUTF8Bytes keeps the advertised label within the protocol limit.
func truncateUTF8Bytes(s string, maxBytes int) string {
	if len(s) <= maxBytes || maxBytes <= 0 {
		return s
	}
	cut := 0
	for i := range s {
		if i > maxBytes {
			break
		}
		cut = i
	}
	return strings.TrimSpace(s[:cut])
}

// buildServiceRegistrationLocked projects the current listener and public identity.
func (m *NetworkManager) buildServiceRegistrationLocked() (*bridge.ServiceRegistration, string) {
	port := m.listenerPort
	if port == 0 {
		return nil, ""
	}
	curNodeID := m.localMyGoNodeID
	curDisplayName := truncateUTF8Bytes(m.currentDisplayNameLocked(), 128)
	meta := map[string]string{
		"protocol": strconv.Itoa(PeerProtocolVersion),
		"platform": runtime.GOOS + "/" + runtime.GOARCH,
	}
	if curNodeID != "" {
		meta["mygo_node_id"] = curNodeID
	}
	if identity.ValidID(string(m.cfg.LocalNodeID)) {
		meta["node_id"] = string(m.cfg.LocalNodeID)
	}
	if curDisplayName != "" {
		meta["display_name"] = curDisplayName
	}
	if m.certPre != "" {
		meta["cert_fp"] = m.certPre
	}
	if m.certSHA256 != "" {
		meta["cert_sha256"] = m.certSHA256
	}
	reg := &bridge.ServiceRegistration{
		AppID:   m.cfg.AppID,
		AppName: m.cfg.AppName,
		Service: m.cfg.ServiceName,
		Port:    port,
		Protos:  []string{"tcp"},
		Meta:    meta,
	}
	key := strconv.Itoa(int(port)) + "|" + curNodeID + "|" + curDisplayName + "|" + string(m.cfg.LocalNodeID) + "|" + m.certPre
	return reg, key
}

// syncManagerService serializes registration changes with replacement and shutdown.
func (m *NetworkManager) syncManagerService() {
	// A slow host callback must not restore the binding from before a later notification.
	m.mu.Lock()
	m.serviceRead++
	read := m.serviceRead
	m.mu.Unlock()
	port, loop, name := m.hostService()
	m.life.Lock()
	defer m.life.Unlock()
	m.mu.Lock()
	if !m.started || m.closed || m.mgr == nil || read != m.serviceRead {
		m.mu.Unlock()
		return
	}
	coverageChanged := m.listenerLoopback != loop
	m.listenerPort, m.listenerLoopback, m.serviceNameFallback = port, loop, name
	reg, key := m.buildServiceRegistrationLocked()
	if key == m.lastServiceKey {
		if coverageChanged {
			m.reconcileLocked()
		}
		m.mu.Unlock()
		if coverageChanged {
			m.enqueue(eventBridge | eventStatus)
		}
		return
	}
	m.lastServiceKey = key
	registered := m.bridgeServiceReg
	m.bridgeServiceReg = false
	m.bridgeRegisteredPort = 0
	m.bridgeReady = false
	m.reconcileLocked()
	mgr := m.mgr
	m.mu.Unlock()

	mgr.SetService(reg)
	if registered {
		m.enqueue(eventBridge | eventStatus)
	}
}

// refreshCoreStatusLocked checks availability without installing a core.
func (m *NetworkManager) refreshCoreStatusLocked() {
	m.coreStatus.Version = etcores.PinnedTag
	if m.cfg.ffiLib != nil {
		m.coreStatus.Supported = true
		m.coreStatus.Bundled = true
		m.coreStatus.Installed = true
		m.coreStatus.LastError = ""
		return
	}
	if androidEasyTierFFISupported {
		m.coreStatus.Supported = true
		m.coreStatus.Bundled = true
		if _, err := openAndroidEasyTierFFI(); err != nil {
			m.coreStatus.Installed = false
			m.coreStatus.LastError = storage.RedactLog(err.Error())
		} else {
			m.coreStatus.Installed = true
			m.coreStatus.LastError = ""
		}
		return
	}
	_, supported := etcores.PinnedAsset(runtime.GOOS, runtime.GOARCH)
	m.coreStatus.Supported = supported
	m.coreStatus.Bundled = false
	if !supported {
		m.coreStatus.Installed = false
		return
	}
	baseDir := m.cfg.CoresDir
	if strings.TrimSpace(baseDir) == "" {
		if dir, err := etcores.SharedDir(); err == nil {
			baseDir = dir
		}
	}
	if baseDir != "" {
		_, ok := etcores.FindInstalled(baseDir, etcores.PinnedTag)
		m.coreStatus.Installed = ok
	}
}
