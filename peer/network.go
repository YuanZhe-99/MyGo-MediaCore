package peer

import (
	"context"
	"errors"
	"net"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/config"
	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/YuanZhe-99/MyGo-Network/androidbridge"
	"github.com/YuanZhe-99/MyGo-Network/arbitrator"
	"github.com/YuanZhe-99/MyGo-Network/bridge"
	"github.com/YuanZhe-99/MyGo-Network/dialer"
	"github.com/YuanZhe-99/MyGo-Network/etcores"
	"github.com/YuanZhe-99/MyGo-Network/landisc"
	"github.com/YuanZhe-99/MyGo-Network/netaddr"
	"github.com/YuanZhe-99/MyGo-Network/nodeid"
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
	AppID              string
	AppName            string
	ServiceName        string
	UseAppAssistant    bool
	BackgroundPolicy   bridge.BackgroundPolicy
	InitialForeground  *bool
	IdleGrace          time.Duration
	LocalNodeID        identity.NodeID
	LocalMyGoNodeID    string
	DisplayName        string
	DisplayNameFunc    func() string
	CertSHA256         string
	DiscoverPort       uint16
	LocalPortFunc      func() uint16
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
	OnIdleSuspend      func()
	OnWake             func()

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
	return st.Dataplane == bridge.DataplaneUserspaceSOCKS5 ||
		st.Dataplane == bridge.DataplaneAndroidUserspace ||
		(st.Dataplane == bridge.DataplaneAndroidVPN && !st.CallerRouted)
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
	standaloneSuspended  bool
	standaloneIdleTimer  *time.Timer
	activeTransfers      int
	localMyGoNodeID      string
	displayName          string
	profiles             []config.EasyTierProfile
	bridgeConnected      bool
	initialAssistantDone bool
	bridgeStatus         *bridge.Status
	bridgePeers          []bridge.PeerRecord
	bridgeErr            string
	bridgeServiceReg     bool
	bridgeActiveLease    bool
	lastBridgeDigest     string
	lastServiceKey       string

	coreStatus    EasyTierCoreStatus
	coreInstallMu sync.Mutex
	ffiReg        *ffiInstanceRegistry
	evals         map[string]arbitrator.Evaluation
	runners       map[string]*standaloneRunner

	wg sync.WaitGroup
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
	bgPolicy := cfg.BackgroundPolicy
	if bgPolicy == "" {
		if runtime.GOOS == "android" {
			bgPolicy = bridge.BackgroundSuspend
		} else {
			bgPolicy = bridge.BackgroundPassiveInbound
		}
	}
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
	if cfg.OnIdleSuspend == nil {
		cfg.OnIdleSuspend = androidbridge.IdleSuspendHook()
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
		evals:           map[string]arbitrator.Evaluation{},
		runners:         map[string]*standaloneRunner{},
	}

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

// Start activates zero-polling EasyTier MyGo assistant lifecycle management
// (via bridge.Manager), overlay routing, and standalone no_tun EasyTier
// reconciliation. Safe to call once; repeated calls are no-ops.
func (m *NetworkManager) Start(parent context.Context) {
	if parent == nil {
		parent = context.Background()
	}
	m.mu.Lock()
	if m.started || m.closed {
		m.mu.Unlock()
		return
	}
	m.started = true
	m.runCtx, m.runCancel = context.WithCancel(parent)
	useAssistant := m.useAppAssistant
	fg := m.foreground
	bgPolicy := m.bgPolicy
	svcReg, svcKey := m.buildServiceRegistrationLocked()
	m.lastServiceKey = svcKey
	if !useAssistant {
		m.initialAssistantDone = true
	}

	var onInbound func(net.Conn)
	if m.cfg.InjectInboundConn != nil {
		inject := m.cfg.InjectInboundConn
		onInbound = func(c net.Conn) {
			if err := inject(c); err != nil {
				_ = c.Close()
			}
		}
	}
	mgrCfg := bridge.ManagerConfig{
		Client:            m.client,
		AppID:             m.cfg.AppID,
		AppName:           m.cfg.AppName,
		Service:           svcReg,
		InitialForeground: fg,
		BackgroundPolicy:  bgPolicy,
		Disabled:          !useAssistant,
		IdleGrace:         m.cfg.IdleGrace,
		ReconnectInitial:  200 * time.Millisecond,
		ReconnectMax:      10 * time.Second,
		ArbitrateDebounce: m.debDur,
		ListenFilter:      bridge.DataplaneNeedsInboundForward,
		OnInbound:         onInbound,
		Arbitrate:         m.arbitrateFromManager,
		OnUpdate:          m.onManagerUpdate,
		OnIdleSuspend:     m.onManagerIdleSuspend,
		OnWake:            m.onManagerWake,
	}
	rctx := m.runCtx
	if !useAssistant && !fg && bgPolicy == bridge.BackgroundSuspend && m.activeTransfers == 0 {
		m.armStandaloneIdleTimerLocked()
	}
	m.mu.Unlock()

	registerOverlayMatcher(m)
	// Construct bridge.Manager outside m.mu because NewManager invokes OnUpdate synchronously.
	mgr := bridge.NewManager(mgrCfg)
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		_ = mgr.Close()
		return
	}
	m.mgr = mgr
	m.mu.Unlock()

	mgr.Start(rctx)
	if !useAssistant {
		m.Reconcile()
	}
}

// Close shuts down bridge.Manager (releasing OpWatch, service registrations,
// leases, and inbound listeners), terminates standalone easytier-core / FFI
// instances, and unregisters overlay dialing.
func (m *NetworkManager) Close() {
	unregisterOverlayMatcher(m)

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.closed = true
	runCancel := m.runCancel
	mgr := m.mgr
	m.mgr = nil
	if m.standaloneIdleTimer != nil {
		m.standaloneIdleTimer.Stop()
		m.standaloneIdleTimer = nil
	}
	m.bridgeConnected = false
	m.bridgeStatus = nil
	m.bridgePeers = nil
	m.bridgeServiceReg = false
	m.bridgeActiveLease = false
	runners := make([]*standaloneRunner, 0, len(m.runners))
	for id, r := range m.runners {
		runners = append(runners, r)
		delete(m.runners, id)
	}
	m.mu.Unlock()

	if mgr != nil {
		_ = mgr.Close()
	}
	if m.disc != nil {
		_ = m.disc.Close()
	}
	if runCancel != nil {
		runCancel()
	}
	for _, r := range runners {
		r.Stop()
	}
	m.wg.Wait()
}

// SetForeground updates whether the host application currently has a visible
// foreground UI. On Android (BackgroundSuspend), leaving foreground with zero
// active transfer leases transitions after IdleGrace (default 15s) to full
// idle suspend: closing OpWatch, unregistering service, stopping standalone
// EasyTier, pausing active peerdisc probes, and calling OnIdleSuspend
// (Host.CloseBridge -> MyGoBridgeClient.close -> unbindService).
func (m *NetworkManager) SetForeground(fg bool) {
	m.mu.Lock()
	if m.foreground == fg {
		m.mu.Unlock()
		return
	}
	m.foreground = fg
	started := m.started && !m.closed
	useAssistant := m.useAppAssistant
	bgPolicy := m.bgPolicy
	mgr := m.mgr
	needWakeStandalone := false
	if started && !useAssistant && bgPolicy == bridge.BackgroundSuspend {
		if fg {
			if m.standaloneIdleTimer != nil {
				m.standaloneIdleTimer.Stop()
				m.standaloneIdleTimer = nil
			}
			if m.standaloneSuspended {
				m.standaloneSuspended = false
				needWakeStandalone = true
			}
		} else if m.activeTransfers == 0 {
			m.armStandaloneIdleTimerLocked()
		}
	}
	m.mu.Unlock()

	if !started {
		return
	}
	if mgr != nil {
		mgr.SetForeground(fg)
	}
	if needWakeStandalone {
		m.disc.SetSuspended(false)
		m.Reconcile()
		if m.cfg.OnWake != nil {
			m.cfg.OnWake()
		}
		m.notifyChanged()
	}
}

// SetBackgroundPolicy switches between bridge.BackgroundSuspend and
// bridge.BackgroundPassiveInbound at runtime.
func (m *NetworkManager) SetBackgroundPolicy(policy bridge.BackgroundPolicy) {
	if policy != bridge.BackgroundPassiveInbound {
		policy = bridge.BackgroundSuspend
	}
	m.mu.Lock()
	if m.bgPolicy == policy {
		m.mu.Unlock()
		return
	}
	m.bgPolicy = policy
	started := m.started && !m.closed
	mgr := m.mgr
	m.mu.Unlock()

	if started && mgr != nil {
		mgr.SetBackgroundPolicy(policy)
	}
}

// SetUseAppAssistant enables or disables EasyTier MyGo App Network Assistant
// integration at runtime and immediately reconciles standalone EasyTier profiles.
func (m *NetworkManager) SetUseAppAssistant(enabled bool) {
	m.mu.Lock()
	if m.useAppAssistant == enabled {
		m.mu.Unlock()
		return
	}
	m.useAppAssistant = enabled
	started := m.started && !m.closed
	mgr := m.mgr
	if !enabled {
		m.initialAssistantDone = true
		m.suspended = false
		if started && !m.foreground && m.bgPolicy == bridge.BackgroundSuspend && m.activeTransfers == 0 {
			m.armStandaloneIdleTimerLocked()
		}
	} else {
		if m.standaloneIdleTimer != nil {
			m.standaloneIdleTimer.Stop()
			m.standaloneIdleTimer = nil
		}
		m.standaloneSuspended = false
	}
	m.mu.Unlock()

	if !started {
		return
	}
	if mgr != nil {
		mgr.SetEnabled(enabled)
	}
	if !enabled {
		m.disc.SetSuspended(m.isIdleSuspended())
		InvalidateLocalEndpointCache()
		m.Reconcile()
	}
	m.notifyChanged()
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
	m.mu.Unlock()

	if !started {
		return
	}
	m.syncManagerService()
	m.Reconcile()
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
	m.profiles = cp
	started := m.started && !m.closed
	m.mu.Unlock()

	if !started {
		return
	}
	m.Reconcile()
	m.notifyChanged()
}

// NotifyLocalListenerChanged refreshes EasyTier MyGo service registration,
// userspace inbound forwarding, and standalone Channel 2 mesh hostname +
// --tcp-whitelist forwarding whenever the local peer mTLS listener starts,
// stops, or changes dynamic port.
func (m *NetworkManager) NotifyLocalListenerChanged() {
	m.mu.RLock()
	started := m.started && !m.closed
	m.mu.RUnlock()
	if !started {
		return
	}
	m.syncManagerService()
	m.Reconcile()
}

// BridgeStatus returns a defensive copy of the latest live EasyTier MyGo
// bridge.Status snapshot, or nil when disconnected, suspended, or disabled.
func (m *NetworkManager) BridgeStatus() *bridge.Status {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if !m.useAppAssistant || !m.bridgeConnected || m.bridgeStatus == nil {
		return nil
	}
	cp := *m.bridgeStatus
	cp.Networks = append([]bridge.NetworkStatus(nil), m.bridgeStatus.Networks...)
	cp.Capabilities = append([]string(nil), m.bridgeStatus.Capabilities...)
	return &cp
}

// AcquireTransferLease acquires a reference-counted activity wake lease via
// bridge.Manager.AcquireActivity for the duration of an active sync, download,
// or remote streaming transfer. Calling the returned release function decrements
// the reference count and releases the hub wake lease immediately once active
// references drop to zero so Android can enter zero-power idle suspend.
func (m *NetworkManager) AcquireTransferLease(reason string) func() {
	reason = strings.TrimSpace(reason)
	if reason == "" {
		reason = "active-transfer"
	}
	m.mu.Lock()
	m.activeTransfers++
	if m.standaloneIdleTimer != nil {
		m.standaloneIdleTimer.Stop()
		m.standaloneIdleTimer = nil
	}
	needWakeStandalone := false
	if m.standaloneSuspended {
		m.standaloneSuspended = false
		needWakeStandalone = true
	}
	mgr := m.mgr
	m.mu.Unlock()

	var mgrRelease func()
	if mgr != nil {
		mgrRelease = mgr.AcquireActivity(reason)
	}
	if needWakeStandalone {
		m.disc.SetSuspended(false)
		m.Reconcile()
		if m.cfg.OnWake != nil {
			m.cfg.OnWake()
		}
		m.notifyChanged()
	}

	var once sync.Once
	return func() {
		once.Do(func() {
			if mgrRelease != nil {
				mgrRelease()
			}
			m.mu.Lock()
			if m.activeTransfers > 0 {
				m.activeTransfers--
			}
			if m.started && !m.closed && !m.useAppAssistant && !m.foreground &&
				m.bgPolicy == bridge.BackgroundSuspend && m.activeTransfers == 0 {
				m.armStandaloneIdleTimerLocked()
			}
			m.mu.Unlock()
		})
	}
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

	suspended := m.suspended || m.standaloneSuspended
	profiles := make([]EasyTierProfileStatus, 0, len(m.profiles))
	for _, p := range m.profiles {
		ps := EasyTierProfileStatus{
			ID:          p.ID,
			Name:        p.Name,
			HasSecret:   p.HasSecret,
			PublicNetID: p.PublicNetID,
			Peers:       append([]string(nil), p.Peers...),
			Enabled:     p.Enabled,
			State:       "disabled",
		}
		if p.Enabled {
			if suspended {
				ps.State = "suspended"
			} else {
				if ev, ok := m.evals[p.ID]; ok {
					ps.DebouncePending = ev.DebouncePending
					if ev.Decision == arbitrator.DelegatedToHub {
						ps.State = "delegated"
						ps.DelegatedToAssistant = true
						ps.MatchedAssistantNetworkID = ev.MatchedHubNetworkID
					}
				}
				if !ps.DelegatedToAssistant {
					if r := m.runners[p.ID]; r != nil {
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
	started := m.started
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

// ResolvePeerEndpoints resolves authoritative overlay endpoints for a paired
// peer identified by its unified 16-hex MyGo NodeID across EasyTier MyGo's
// shared EasyTier and Tailscale networks.
func (m *NetworkManager) ResolvePeerEndpoints(ctx context.Context, mygoNodeID, certSHA256 string, fallbackPort uint16) []storage.PeerEndpoint {
	norm := identity.NormalizeMyGoNodeID(mygoNodeID)
	if norm == "" {
		return nil
	}
	targetID, err := nodeid.Parse(norm)
	if err != nil {
		return nil
	}

	m.mu.RLock()
	enabled := m.useAppAssistant
	connected := m.bridgeConnected
	st := m.bridgeStatus
	cachedPeers := append([]bridge.PeerRecord(nil), m.bridgePeers...)
	serviceName := m.cfg.ServiceName
	m.mu.RUnlock()

	if !enabled || !connected {
		return nil
	}

	var matched []bridge.PeerRecord
	for _, p := range cachedPeers {
		if p.NodeID == targetID {
			matched = append(matched, p)
		}
	}
	if len(matched) == 0 && ctx != nil {
		qctx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
		recs, qerr := m.client.Resolve(qctx, bridge.ResolveQuery{
			NodeID:  targetID,
			Service: serviceName,
			Refresh: true,
		})
		if qerr == nil && len(recs) == 0 {
			recs, qerr = m.client.Resolve(qctx, bridge.ResolveQuery{
				NodeID:  targetID,
				Refresh: true,
			})
		}
		cancel()
		if qerr == nil {
			matched = recs
		}
	}
	if len(matched) == 0 {
		return nil
	}

	return buildBridgePeerEndpoints(matched, st, serviceName, certSHA256, fallbackPort)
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
		key := strings.ToLower(addr)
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
		snap := r.Snapshot()
		if dom := strings.TrimSpace(snap.VirtualDomain); dom != "" && !storage.IsBareOverlayZone(dom) {
			add(dom, r.profileID)
		}
		if ip := net.ParseIP(strings.TrimSpace(snap.VirtualIPv4)); ip != nil && !ip.IsLoopback() && !storage.IsInvalidProxyOrReservedIP(ip) {
			add(ip.String(), r.profileID)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Addr < out[j].Addr })
	return out
}

// DialContext dials addr using Fake-IP protection, Hub/MagicDNS fallback, and
// transparent SOCKS5 tunneling through EasyTier MyGo (userspace/Android Mode B)
// or standalone no_tun EasyTier when addr targets an overlay network.
func (m *NetworkManager) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return (&net.Dialer{Timeout: 8 * time.Second}).DialContext(ctx, network, addr)
	}
	cfg := dialer.Config{
		Base:       &net.Dialer{Timeout: 8 * time.Second, KeepAlive: 30 * time.Second},
		HubDNSAddr: m.hubDNSAddress(),
	}
	if match, ok := m.matchOverlayDial(host); ok {
		cfg.OpenProxyConn = match.opener
		if match.hubDNSAddr != "" {
			cfg.HubDNSAddr = match.hubDNSAddr
		}
		cfg.ForceProxy = match.forceProxy
		if match.resolvedIP != "" {
			addr = net.JoinHostPort(match.resolvedIP, port)
		}
	}
	return dialer.New(cfg).DialContext(ctx, network, addr)
}

func (m *NetworkManager) hubDNSAddress() string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if !m.useAppAssistant || !m.bridgeConnected || m.bridgeStatus == nil {
		return ""
	}
	return strings.TrimSpace(m.bridgeStatus.DNSAddr)
}

func (m *NetworkManager) matchOverlayDial(host string) (overlayDialMatch, bool) {
	cleanHost := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(host), "."))
	if cleanHost == "" {
		return overlayDialMatch{}, false
	}

	m.mu.RLock()
	useAssistant := m.useAppAssistant
	connected := m.bridgeConnected
	st := m.bridgeStatus
	peers := m.bridgePeers
	runners := make([]*standaloneRunner, 0, len(m.runners))
	for _, r := range m.runners {
		runners = append(runners, r)
	}
	m.mu.RUnlock()

	// 1. Check EasyTier MyGo App Network Assistant userspace / Android Mode B routing.
	if useAssistant && connected && st != nil && DataplaneNeedsProxy(st) {
		if matchesAssistantOverlayHost(cleanHost, st, peers) {
			opener := m.client.OpenSOCKS5
			if st.Dataplane == bridge.DataplaneUserspaceSOCKS5 && strings.TrimSpace(st.Socks5Addr) != "" {
				// Prefer loopback SOCKS5 if advertised on desktop userspace mode,
				// falling back transparently to bridge OpenSOCKS5 when unavailable.
				tcpOpen := dialer.TCPProxyOpener(st.Socks5Addr, nil)
				opener = func(ctx context.Context) (net.Conn, error) {
					if c, err := m.client.OpenSOCKS5(ctx); err == nil {
						return c, nil
					}
					return tcpOpen(ctx)
				}
			}
			return overlayDialMatch{
				opener:     opener,
				hubDNSAddr: strings.TrimSpace(st.DNSAddr),
				forceProxy: true,
			}, true
		}
	}

	// 2. Check running standalone no_tun EasyTier instances (ephemeral 127.0.0.1 SOCKS5).
	// Pass 2a: prefer an exact peer-hostname (.et.net -> peer VirtualIPv4) or peer/subnet IP match
	// so multi-profile setups always route through the exact profile that owns the target peer.
	var fallbackStandalone *standaloneSnapshot
	for _, r := range runners {
		snap := r.Snapshot()
		if snap.State != "running" || snap.Socks5Addr == "" {
			continue
		}
		if resolvedIP, exact := matchStandaloneExactHost(cleanHost, snap); exact {
			return overlayDialMatch{
				opener:     dialer.TCPProxyOpener(snap.Socks5Addr, nil),
				resolvedIP: resolvedIP,
				forceProxy: true,
			}, true
		}
		if fallbackStandalone == nil && strings.HasSuffix(cleanHost, ".et.net") {
			cp := snap
			fallbackStandalone = &cp
		}
	}
	if fallbackStandalone != nil {
		return overlayDialMatch{
			opener:     dialer.TCPProxyOpener(fallbackStandalone.Socks5Addr, nil),
			forceProxy: true,
		}, true
	}

	return overlayDialMatch{}, false
}

func matchesAssistantOverlayHost(lowerHost string, st *bridge.Status, peers []bridge.PeerRecord) bool {
	if strings.HasSuffix(lowerHost, ".mygo.internal") ||
		strings.HasSuffix(lowerHost, ".ts.net") ||
		strings.HasSuffix(lowerHost, ".et.net") {
		return true
	}
	ip := net.ParseIP(lowerHost)
	if ip != nil {
		if netaddr.IsCGNATIP(ip) {
			return true
		}
		if ip.To4() == nil {
			if v6 := ip.To16(); v6 != nil &&
				v6[0] == 0xfd && v6[1] == 0x7a && v6[2] == 0x11 && v6[3] == 0x5c && v6[4] == 0xa1 && v6[5] == 0xe0 {
				// Tailscale IPv6 ULA prefix fd7a:115c:a1e0::/48.
				return true
			}
		}
	}
	for _, p := range peers {
		if sd := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(p.ScopedDomain), ".")); sd != "" && sd == lowerHost {
			return true
		}
		if ip != nil {
			for _, v4 := range p.IPv4s {
				if strings.EqualFold(strings.TrimSpace(v4), ip.String()) {
					return true
				}
			}
			for _, v6 := range p.IPv6s {
				if pip := net.ParseIP(strings.TrimSpace(v6)); pip != nil && pip.Equal(ip) {
					return true
				}
			}
		}
	}
	if ip != nil && st != nil {
		if v4 := ip.To4(); v4 != nil {
			for _, n := range st.Networks {
				if !n.Connected || n.SelfIPv4 == "" {
					continue
				}
				selfIP := net.ParseIP(n.SelfIPv4).To4()
				if selfIP != nil && selfIP[0] == v4[0] && selfIP[1] == v4[1] && selfIP[2] == v4[2] {
					return true
				}
			}
		} else if v6 := ip.To16(); v6 != nil {
			for _, n := range st.Networks {
				if !n.Connected || strings.TrimSpace(n.SelfIPv6) == "" {
					continue
				}
				selfRaw := net.ParseIP(strings.TrimSpace(n.SelfIPv6))
				if selfRaw == nil || selfRaw.To4() != nil {
					continue
				}
				self6 := selfRaw.To16()
				if self6 != nil &&
					self6[0] == v6[0] && self6[1] == v6[1] && self6[2] == v6[2] && self6[3] == v6[3] &&
					self6[4] == v6[4] && self6[5] == v6[5] && self6[6] == v6[6] && self6[7] == v6[7] {
					return true
				}
			}
		}
	}
	return false
}

func matchStandaloneExactHost(lowerHost string, snap standaloneSnapshot) (string, bool) {
	if strings.HasSuffix(lowerHost, ".et.net") {
		label := strings.TrimSuffix(lowerHost, ".et.net")
		if label != "" && !strings.Contains(label, ".") {
			for _, p := range snap.Peers {
				if sanitizeStandaloneHostname(p.Hostname) == label && p.IPv4 != "" {
					return p.IPv4, true
				}
			}
		}
		return "", false
	}
	ip := net.ParseIP(lowerHost)
	if ip == nil {
		return "", false
	}
	v4 := ip.To4()
	if v4 == nil {
		return "", false
	}
	ipStr := v4.String()
	for _, p := range snap.Peers {
		if strings.EqualFold(strings.TrimSpace(p.IPv4), ipStr) {
			return "", true
		}
	}
	if selfIP := net.ParseIP(strings.TrimSpace(snap.VirtualIPv4)).To4(); selfIP != nil {
		if selfIP[0] == v4[0] && selfIP[1] == v4[1] && selfIP[2] == v4[2] {
			return "", true
		}
	}
	return "", false
}

func buildBridgePeerEndpoints(
	recs []bridge.PeerRecord,
	st *bridge.Status,
	serviceName, certSHA256 string,
	fallbackPort uint16,
) []storage.PeerEndpoint {
	netKinds := map[string]string{}
	if st != nil {
		for _, n := range st.Networks {
			kind := storage.EndpointKindEasyTier
			if strings.EqualFold(n.Kind, "tailscale") {
				kind = storage.EndpointKindTailscale
			}
			netKinds[n.ID] = kind
		}
	}
	certPre := strings.ToLower(strings.TrimSpace(certSHA256))
	if len(certPre) > 16 {
		certPre = certPre[:16]
	}

	var out []storage.PeerEndpoint
	for _, rec := range recs {
		var port uint16
		for _, svc := range rec.Services {
			if svc.Port == 0 {
				continue
			}
			if serviceName != "" && !strings.EqualFold(svc.Service, serviceName) {
				continue
			}
			if fp := strings.ToLower(strings.TrimSpace(svc.Meta["cert_fp"])); fp != "" && certPre != "" && !strings.HasPrefix(certPre, fp) && !strings.HasPrefix(fp, certPre) {
				continue
			}
			port = svc.Port
			break
		}
		if port == 0 {
			if hi, ok := peerdisc.ParseMeshHostname(rec.Hostname); ok && hi.Port > 0 {
				port = hi.Port
			}
		}
		if port == 0 {
			port = fallbackPort
		}
		if port == 0 {
			continue
		}
		portStr := strconv.Itoa(int(port))

		defaultKind := storage.EndpointKindEasyTier
		for _, nid := range rec.NetworkIDs {
			if k, ok := netKinds[nid]; ok {
				defaultKind = k
				break
			}
		}

		if sd := strings.TrimSpace(strings.TrimSuffix(rec.ScopedDomain, ".")); sd != "" && !storage.IsBareOverlayZone(sd) {
			addr := net.JoinHostPort(strings.ToLower(sd), portStr)
			out = append(out, storage.PeerEndpoint{
				Addr:   addr,
				Kind:   storage.NormalizeEndpointKind(storage.InferEndpointKind(addr), addr),
				Source: storage.EndpointSourceBridge,
				RTTMs:  max(0, rec.RTTMs),
			})
		}
		for _, rawIP := range rec.IPv4s {
			ip := net.ParseIP(strings.TrimSpace(rawIP))
			if ip == nil || netaddr.IsInvalidProxyOrReservedIP(ip) {
				continue
			}
			if ip.IsLoopback() && !rec.SameHostVerified {
				continue
			}
			addr := net.JoinHostPort(ip.String(), portStr)
			kind := defaultKind
			if netaddr.IsCGNATIP(ip) && kind != storage.EndpointKindEasyTier {
				kind = storage.EndpointKindTailscale
			}
			out = append(out, storage.PeerEndpoint{
				Addr:   addr,
				Kind:   kind,
				Source: storage.EndpointSourceBridge,
				RTTMs:  max(0, rec.RTTMs),
			})
		}
		for _, rawIP := range rec.IPv6s {
			ip := net.ParseIP(strings.TrimSpace(rawIP))
			if ip == nil || netaddr.IsInvalidProxyOrReservedIP(ip) {
				continue
			}
			if ip.IsLoopback() && !rec.SameHostVerified {
				continue
			}
			addr := net.JoinHostPort(ip.String(), portStr)
			out = append(out, storage.PeerEndpoint{
				Addr:   addr,
				Kind:   defaultKind,
				Source: storage.EndpointSourceBridge,
				RTTMs:  max(0, rec.RTTMs),
			})
		}
	}
	return storage.NormalizePeerEndpoints(out)
}

func (m *NetworkManager) localListenerPort() uint16 {
	if m.cfg.LocalPortFunc == nil {
		return 0
	}
	return m.cfg.LocalPortFunc()
}

func (m *NetworkManager) currentDisplayNameLocked() string {
	if m.displayName != "" {
		return m.displayName
	}
	if m.cfg.DisplayNameFunc != nil {
		return strings.TrimSpace(m.cfg.DisplayNameFunc())
	}
	return ""
}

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

func (m *NetworkManager) buildServiceRegistrationLocked() (*bridge.ServiceRegistration, string) {
	port := m.localListenerPort()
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

func (m *NetworkManager) syncManagerService() {
	m.mu.Lock()
	if !m.started || m.closed || m.mgr == nil {
		m.mu.Unlock()
		return
	}
	reg, key := m.buildServiceRegistrationLocked()
	if key == m.lastServiceKey {
		m.mu.Unlock()
		return
	}
	m.lastServiceKey = key
	mgr := m.mgr
	m.mu.Unlock()

	mgr.SetService(reg)
}

func bridgeSnapshotDigest(st *bridge.Status, peers []bridge.PeerRecord) string {
	var b strings.Builder
	if st != nil {
		b.WriteString(string(st.Dataplane))
		b.WriteByte('|')
		b.WriteString(st.NodeID.Hex())
		b.WriteByte('|')
		b.WriteString(st.DNSAddr)
		b.WriteByte('|')
		b.WriteString(st.Socks5Addr)
		b.WriteByte('|')
		for _, n := range st.Networks {
			b.WriteString(n.ID)
			b.WriteByte(':')
			if n.Connected {
				b.WriteByte('1')
			} else {
				b.WriteByte('0')
			}
			b.WriteByte(':')
			b.WriteString(n.SelfIPv4)
			b.WriteByte(':')
			b.WriteString(n.SelfIPv6)
			b.WriteByte(':')
			b.WriteString(n.MagicDNSDomain)
			b.WriteByte(':')
			b.WriteString(n.ScopedDomain)
			b.WriteByte(';')
		}
	}
	b.WriteByte('#')
	for _, p := range peers {
		b.WriteString(p.NodeID.Hex())
		b.WriteByte(':')
		b.WriteString(p.Hostname)
		b.WriteByte(':')
		b.WriteString(strings.Join(p.IPv4s, ","))
		b.WriteByte(':')
		b.WriteString(p.ScopedDomain)
		b.WriteByte(':')
		for _, s := range p.Services {
			b.WriteString(s.Service)
			b.WriteByte('@')
			b.WriteString(strconv.Itoa(int(s.Port)))
			b.WriteByte(',')
		}
		b.WriteByte(';')
	}
	return b.String()
}

func (m *NetworkManager) onManagerUpdate(snap bridge.ManagerSnapshot) {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	prevConnected := m.bridgeConnected
	wasDone := m.initialAssistantDone
	m.bridgeConnected = m.useAppAssistant && snap.Connected && snap.Status != nil
	if m.bridgeConnected {
		m.bridgeStatus = snap.Status
		m.bridgePeers = snap.Peers
	} else {
		m.bridgeStatus = nil
		m.bridgePeers = nil
	}
	m.bridgeServiceReg = snap.ServiceRegistered
	m.bridgeActiveLease = snap.LeaseHeldOnHub
	m.suspended = snap.Suspended && snap.State == bridge.ManagerStateSuspended
	if snap.State != bridge.ManagerStateConnecting {
		m.initialAssistantDone = true
	}
	if snap.Connected || snap.LastError == nil || errors.Is(snap.LastError, context.Canceled) || errors.Is(snap.LastError, bridge.ErrUnavailable) {
		m.bridgeErr = ""
	} else {
		m.bridgeErr = storage.RedactLog(snap.LastError.Error())
	}

	digest := ""
	if m.bridgeConnected {
		digest = bridgeSnapshotDigest(m.bridgeStatus, m.bridgePeers)
	}
	bridgeDataChanged := m.bridgeConnected && digest != m.lastBridgeDigest
	if bridgeDataChanged || !m.bridgeConnected {
		m.lastBridgeDigest = digest
	}

	firstInitialFail := !wasDone && m.initialAssistantDone && !m.bridgeConnected && !m.suspended && len(m.profiles) > 0
	cbPeers := m.cfg.OnBridgePeers
	stCopy := m.bridgeStatus
	peersCopy := append([]bridge.PeerRecord(nil), m.bridgePeers...)
	m.mu.Unlock()

	if prevConnected != (stCopy != nil) || bridgeDataChanged {
		InvalidateLocalEndpointCache()
	}
	if firstInitialFail {
		m.Reconcile()
	}
	if bridgeDataChanged && cbPeers != nil && stCopy != nil {
		cbPeers(stCopy, peersCopy)
	}
	m.notifyChanged()
}

func (m *NetworkManager) onManagerIdleSuspend() {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.suspended = true
	m.mu.Unlock()

	m.disc.SetSuspended(true)
	m.stopAllStandaloneRunners()
	if m.cfg.OnIdleSuspend != nil {
		m.cfg.OnIdleSuspend()
	}
	m.notifyChanged()
}

func (m *NetworkManager) onManagerWake() {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.suspended = false
	m.mu.Unlock()

	m.disc.SetSuspended(false)
	if m.cfg.OnWake != nil {
		m.cfg.OnWake()
	}
	m.Reconcile()
	m.notifyChanged()
}

func (m *NetworkManager) isIdleSuspended() bool {
	m.mu.RLock()
	mgr := m.mgr
	useAssistant := m.useAppAssistant
	standaloneSusp := m.standaloneSuspended
	susp := m.suspended
	m.mu.RUnlock()
	if !useAssistant {
		return standaloneSusp
	}
	if mgr != nil {
		return mgr.Snapshot().State == bridge.ManagerStateSuspended
	}
	return susp
}

func (m *NetworkManager) armStandaloneIdleTimerLocked() {
	if m.standaloneIdleTimer != nil {
		m.standaloneIdleTimer.Stop()
		m.standaloneIdleTimer = nil
	}
	delay := m.idleGrace
	if delay <= 0 {
		go m.applyStandaloneIdleSuspend()
		return
	}
	m.standaloneIdleTimer = time.AfterFunc(delay, func() {
		m.applyStandaloneIdleSuspend()
	})
}

func (m *NetworkManager) applyStandaloneIdleSuspend() {
	m.mu.Lock()
	m.standaloneIdleTimer = nil
	if m.closed || !m.started || m.useAppAssistant || m.foreground || m.activeTransfers > 0 || m.bgPolicy != bridge.BackgroundSuspend {
		m.mu.Unlock()
		return
	}
	m.standaloneSuspended = true
	m.mu.Unlock()

	m.disc.SetSuspended(true)
	m.stopAllStandaloneRunners()
	if m.cfg.OnIdleSuspend != nil {
		m.cfg.OnIdleSuspend()
	}
	m.notifyChanged()
}

func (m *NetworkManager) stopAllStandaloneRunners() {
	m.mu.Lock()
	runners := make([]*standaloneRunner, 0, len(m.runners))
	for id, r := range m.runners {
		runners = append(runners, r)
		delete(m.runners, id)
	}
	m.evals = map[string]arbitrator.Evaluation{}
	m.mu.Unlock()

	for _, r := range runners {
		r.Stop()
	}
	if len(runners) > 0 {
		m.notifyStandaloneEndpoints()
	}
}

func (m *NetworkManager) arbitrateFromManager(hub *bridge.Status) bool {
	if m.isIdleSuspended() {
		m.stopAllStandaloneRunners()
		return false
	}
	return m.reconcileWithHub(hub)
}

// Reconcile evaluates duplicate-mesh arbitration for all configured standalone
// EasyTier profiles against the live EasyTier MyGo bridge status, immediately
// pausing delegated profiles and starting/stopping standalone no_tun instances.
func (m *NetworkManager) Reconcile() {
	m.mu.RLock()
	started := m.started && !m.closed
	useAssistant := m.useAppAssistant
	initialDone := m.initialAssistantDone
	mgr := m.mgr
	m.mu.RUnlock()
	if !started {
		return
	}
	if useAssistant && !initialDone {
		return
	}
	if useAssistant && mgr != nil {
		mgr.TriggerArbitrate()
		return
	}
	if m.isIdleSuspended() {
		m.stopAllStandaloneRunners()
		return
	}
	m.reconcileWithHub(nil)
}

func (m *NetworkManager) reconcileWithHub(hub *bridge.Status) bool {
	m.mu.RLock()
	if !m.started || m.closed {
		m.mu.RUnlock()
		return false
	}
	if m.useAppAssistant && !m.initialAssistantDone && hub == nil {
		m.mu.RUnlock()
		return false
	}
	profiles := append([]config.EasyTierProfile(nil), m.profiles...)
	mygoID := m.localMyGoNodeID
	m.mu.RUnlock()

	var enabledConfigs []arbitrator.NetworkConfig
	enabledByID := map[string]config.EasyTierProfile{}
	for _, p := range profiles {
		if !p.Enabled {
			continue
		}
		enabledByID[p.ID] = p
		enabledConfigs = append(enabledConfigs, arbitrator.NetworkConfig{
			ID:          p.ID,
			Name:        p.Name,
			PublicNetID: p.PublicNetID,
		})
	}

	var (
		evalMap        map[string]arbitrator.Evaluation
		wantStandalone map[string]config.EasyTierProfile
	)
	hook := m.arb.ManagerHook(
		func() []arbitrator.NetworkConfig { return enabledConfigs },
		func(evals []arbitrator.Evaluation) {
			evalMap = make(map[string]arbitrator.Evaluation, len(evals))
			wantStandalone = map[string]config.EasyTierProfile{}
			for _, ev := range evals {
				evalMap[ev.NetworkID] = ev
				if ev.Decision == arbitrator.RunStandalone {
					if p, ok := enabledByID[ev.NetworkID]; ok {
						wantStandalone[ev.NetworkID] = p
					}
				}
			}
		},
	)
	debouncePending := hook(hub)

	localPort := m.localListenerPort()
	var toStop []*standaloneRunner
	var toStart []config.EasyTierProfile

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return false
	}
	m.evals = evalMap
	for id, r := range m.runners {
		prof, keep := wantStandalone[id]
		if !keep || r.needsRestart(prof, mygoID, localPort) {
			toStop = append(toStop, r)
			delete(m.runners, id)
		}
	}
	runtimeOK := m.coreStatus.Supported || m.cfg.standaloneFactory != nil
	if runtimeOK {
		for id, prof := range wantStandalone {
			if _, running := m.runners[id]; !running {
				toStart = append(toStart, prof)
			}
		}
	}
	m.mu.Unlock()

	for _, r := range toStop {
		r.Stop()
	}
	for _, prof := range toStart {
		m.launchStandaloneAsync(prof, mygoID, localPort)
	}
	if len(toStop) > 0 || len(toStart) > 0 {
		m.notifyStandaloneEndpoints()
	}
	m.notifyChanged()
	return debouncePending
}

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

func (m *NetworkManager) notifyChanged() {
	if m.cfg.OnStatusChanged != nil {
		m.cfg.OnStatusChanged()
	}
}

func (m *NetworkManager) notifyStandaloneEndpoints() {
	if m.cfg.OnStandaloneUpdate == nil {
		return
	}
	port := m.localListenerPort()
	if port == 0 {
		m.cfg.OnStandaloneUpdate(nil)
		return
	}
	m.cfg.OnStandaloneUpdate(m.StandaloneAdvertisedEndpoints(strconv.Itoa(int(port))))
}
