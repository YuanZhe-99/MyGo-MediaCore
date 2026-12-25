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
	"github.com/YuanZhe-99/MyGo-Network/arbitrator"
	"github.com/YuanZhe-99/MyGo-Network/bridge"
	"github.com/YuanZhe-99/MyGo-Network/dialer"
	"github.com/YuanZhe-99/MyGo-Network/etcores"
	"github.com/YuanZhe-99/MyGo-Network/netaddr"
	"github.com/YuanZhe-99/MyGo-Network/nodeid"
)

// EasyTierSecretStore loads write-only EasyTier network secrets on demand when
// starting a standalone no_tun easytier-core process. Secrets are never logged
// or emitted in status structs.
type EasyTierSecretStore interface {
	LoadEasyTierSecret(profileID string) (string, error)
}

// NetworkConfig configures a domain-neutral peer.NetworkManager coordinating
// EasyTier MyGo App Network Assistant, standalone on-demand no_tun EasyTier
// profiles, and direct/LAN endpoint dialing.
type NetworkConfig struct {
	AppID              string
	AppName            string
	ServiceName        string
	UseAppAssistant    bool
	LocalMyGoNodeID    string
	CertSHA256         string
	LocalPortFunc      func() uint16
	InjectInboundConn  func(net.Conn) error
	BridgeClient       *bridge.Client
	CoresDir           string
	SecretStore        EasyTierSecretStore
	Debounce           time.Duration
	Now                func() time.Time
	OnStatusChanged    func()
	OnBridgePeers      func(status *bridge.Status, peers []bridge.PeerRecord)
	OnStandaloneUpdate func(endpoints []AdvertisedEndpoint)

	standaloneFactory standaloneRunnerFactory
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

// EasyTierCoreStatus reports desktop on-demand EasyTier core binary availability
// and live download progress.
type EasyTierCoreStatus struct {
	Supported       bool   `json:"supported"`
	Installed       bool   `json:"installed"`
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
	MyGoNodeID          string                  `json:"mygoNodeId,omitempty"`
	MyGoNodeIDFormatted string                  `json:"mygoNodeIdFormatted,omitempty"`
	Assistant           AssistantStatus         `json:"assistant"`
	EasyTierCore        EasyTierCoreStatus      `json:"easytierCore"`
	EasyTierProfiles    []EasyTierProfileStatus `json:"easytierProfiles,omitempty"`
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
	if st.Dataplane == bridge.DataplaneAndroidUserspace ||
		(st.Dataplane == bridge.DataplaneAndroidVPN && !st.CallerRouted) {
		return true
	}
	if st.Dataplane == bridge.DataplaneUserspaceSOCKS5 {
		for _, c := range st.Capabilities {
			lc := strings.ToLower(strings.TrimSpace(c))
			if lc == "listen.accept" || lc == "inbound_forward" {
				return true
			}
		}
	}
	return false
}

// NetworkManager coordinates EasyTier MyGo App Network Assistant, standalone
// on-demand no_tun EasyTier profiles with duplicate-mesh arbitration, and
// overlay-aware SOCKS5/DNS peer dialing.
type NetworkManager struct {
	cfg     NetworkConfig
	client  *bridge.Client
	arb     *arbitrator.Arbitrator
	debDur  time.Duration
	certPre string

	mu              sync.RWMutex
	started         bool
	closed          bool
	runCtx          context.Context
	runCancel       context.CancelFunc
	watchCancel     context.CancelFunc
	useAppAssistant bool
	localMyGoNodeID string
	profiles        []config.EasyTierProfile

	bridgeConnected      bool
	initialAssistantDone bool
	bridgeStatus         *bridge.Status
	bridgePeers          []bridge.PeerRecord
	bridgeErr            string

	svcSession    *bridge.Session
	svcPort       uint16
	svcNodeID     string
	inboundCancel context.CancelFunc
	inboundPort   uint16

	leaseRefs    int
	leaseReason  string
	leaseSession *bridge.Session

	coreStatus    EasyTierCoreStatus
	coreInstallMu sync.Mutex
	evals         map[string]arbitrator.Evaluation
	runners       map[string]*standaloneRunner
	debounceTimer *time.Timer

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
	certPre := strings.ToLower(strings.TrimSpace(cfg.CertSHA256))
	if len(certPre) > 16 {
		certPre = certPre[:16]
	}

	m := &NetworkManager{
		cfg:             cfg,
		client:          client,
		arb:             arbitrator.New(arbitrator.Options{Debounce: deb, Now: cfg.Now}),
		debDur:          deb,
		certPre:         certPre,
		useAppAssistant: cfg.UseAppAssistant,
		localMyGoNodeID: identity.NormalizeMyGoNodeID(cfg.LocalMyGoNodeID),
		evals:           map[string]arbitrator.Evaluation{},
		runners:         map[string]*standaloneRunner{},
	}
	m.refreshCoreStatusLocked()
	return m
}

// Start activates background EasyTier MyGo assistant watching, overlay routing,
// and standalone no_tun EasyTier reconciliation. Safe to call once; repeated
// calls are no-ops.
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
	m.mu.Unlock()

	registerOverlayMatcher(m)
	if useAssistant {
		m.startAssistantWatch()
		return
	}
	m.mu.Lock()
	m.initialAssistantDone = true
	m.mu.Unlock()
	m.Reconcile()
}

// Close shuts down assistant watchers, releases active leases and service
// registrations, stops inbound forwarders, terminates standalone easytier-core
// child processes, and unregisters overlay dialing.
func (m *NetworkManager) Close() {
	unregisterOverlayMatcher(m)

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.closed = true
	runCancel := m.runCancel
	watchCancel := m.watchCancel
	inboundCancel := m.inboundCancel
	svc := m.svcSession
	lease := m.leaseSession
	m.svcSession = nil
	m.leaseSession = nil
	m.inboundCancel = nil
	m.watchCancel = nil
	m.bridgeConnected = false
	m.bridgeStatus = nil
	m.bridgePeers = nil
	if m.debounceTimer != nil {
		m.debounceTimer.Stop()
		m.debounceTimer = nil
	}
	runners := make([]*standaloneRunner, 0, len(m.runners))
	for id, r := range m.runners {
		runners = append(runners, r)
		delete(m.runners, id)
	}
	m.mu.Unlock()

	if watchCancel != nil {
		watchCancel()
	}
	if inboundCancel != nil {
		inboundCancel()
	}
	if runCancel != nil {
		runCancel()
	}
	if svc != nil {
		_ = svc.Close()
	}
	if lease != nil {
		_ = lease.Close()
	}
	for _, r := range runners {
		r.Stop()
	}
	m.wg.Wait()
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
	m.mu.Unlock()

	if !started {
		m.notifyChanged()
		return
	}
	if enabled {
		m.startAssistantWatch()
		m.notifyChanged()
		return
	}
	m.stopAssistantWatch()
	m.mu.Lock()
	m.initialAssistantDone = true
	m.mu.Unlock()
	m.Reconcile()
	m.notifyChanged()
}

// SetLocalMyGoNodeID updates this node's unified 16-hex MyGo NodeID at runtime
// (for example when Android identity consensus converges) and refreshes any
// active EasyTier MyGo service registration.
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

	if started {
		m.reconcileAssistantSessionsAsync()
	}
	m.notifyChanged()
}

// SetProfiles replaces the configured standalone EasyTier profiles and
// immediately reconciles arbitration and child processes.
func (m *NetworkManager) SetProfiles(profiles []config.EasyTierProfile) {
	cp := append([]config.EasyTierProfile(nil), profiles...)
	m.mu.Lock()
	m.profiles = cp
	started := m.started && !m.closed
	m.mu.Unlock()

	if started {
		m.Reconcile()
	}
	m.notifyChanged()
}

// NotifyLocalListenerChanged refreshes EasyTier MyGo service registration,
// userspace inbound forwarding, and standalone --tcp-whitelist forwarding
// whenever the local peer mTLS listener starts, stops, or changes port.
func (m *NetworkManager) NotifyLocalListenerChanged() {
	m.mu.RLock()
	started := m.started && !m.closed
	m.mu.RUnlock()
	if !started {
		return
	}
	m.reconcileAssistantSessionsAsync()
	m.Reconcile()
}

// BridgeStatus returns a defensive copy of the latest live EasyTier MyGo
// bridge.Status snapshot, or nil when disconnected or disabled.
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

// AcquireTransferLease acquires a reference-counted EasyTier MyGo standby
// keep-awake lease for the duration of an active sync, download, or streaming
// transfer. Calling the returned release function decrements the reference count
// and closes the bridge lease immediately once no transfers remain active.
func (m *NetworkManager) AcquireTransferLease(reason string) func() {
	reason = strings.TrimSpace(reason)
	if reason == "" {
		reason = "active-transfer"
	}
	m.mu.Lock()
	m.leaseRefs++
	if m.leaseReason == "" {
		m.leaseReason = reason
	}
	shouldAcquire := m.started && !m.closed && m.useAppAssistant && m.bridgeConnected && m.leaseSession == nil
	m.mu.Unlock()

	if shouldAcquire {
		m.reconcileLeaseAsync()
	}

	var once sync.Once
	return func() {
		once.Do(func() {
			var toClose *bridge.Session
			m.mu.Lock()
			if m.leaseRefs > 0 {
				m.leaseRefs--
			}
			if m.leaseRefs == 0 {
				m.leaseReason = ""
				toClose = m.leaseSession
				m.leaseSession = nil
			}
			m.mu.Unlock()
			if toClose != nil {
				_ = toClose.Close()
				m.notifyChanged()
			}
		})
	}
}

// Status returns a complete snapshot of local NodeID, EasyTier MyGo App Network
// Assistant state, on-demand easytier-core status, and standalone EasyTier profiles.
func (m *NetworkManager) Status() NetworkStatus {
	m.mu.RLock()
	defer m.mu.RUnlock()

	as := AssistantStatus{
		Enabled:           m.useAppAssistant,
		Connected:         m.useAppAssistant && m.bridgeConnected && m.bridgeStatus != nil,
		ServiceRegistered: m.svcSession != nil,
		ActiveLease:       m.leaseSession != nil,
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
		profiles = append(profiles, ps)
	}

	return NetworkStatus{
		MyGoNodeID:          m.localMyGoNodeID,
		MyGoNodeIDFormatted: identity.FormatMyGoNodeID(m.localMyGoNodeID),
		Assistant:           as,
		EasyTierCore:        m.coreStatus,
		EasyTierProfiles:    profiles,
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
		})
		if qerr == nil && len(recs) == 0 {
			recs, qerr = m.client.Resolve(qctx, bridge.ResolveQuery{NodeID: targetID})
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

// ResolveTargetAddrs resolves connectable host:port addresses for an arbitrary
// target 64-bit MyGo NodeID (for example when pairing directly by 4x4 NodeID)
// across EasyTier MyGo's Assistant and any running standalone EasyTier meshes.
func (m *NetworkManager) ResolveTargetAddrs(ctx context.Context, targetID nodeid.NodeID, fallbackPort uint16) []string {
	if targetID.IsZero() {
		return nil
	}
	if fallbackPort == 0 {
		fallbackPort = 42891
	}
	var addrs []string
	for _, ep := range m.ResolvePeerEndpoints(ctx, targetID.Hex(), "", fallbackPort) {
		addrs = append(addrs, ep.Addr)
	}

	// Also inspect running standalone no_tun EasyTier peers whose hostname carries mg-<16hex>.
	m.mu.RLock()
	runners := make([]*standaloneRunner, 0, len(m.runners))
	for _, r := range m.runners {
		runners = append(runners, r)
	}
	m.mu.RUnlock()

	wantTag := strings.ToLower(targetID.Hex())
	portStr := strconv.Itoa(int(fallbackPort))
	for _, r := range runners {
		snap := r.Snapshot()
		for _, peer := range snap.Peers {
			lh := strings.ToLower(strings.TrimSpace(peer.Hostname))
			if lh == wantTag || lh == "mg-"+wantTag || strings.HasSuffix(lh, "-"+wantTag) {
				if ip := net.ParseIP(strings.TrimSpace(peer.IPv4)); ip != nil && !ip.IsLoopback() && !netaddr.IsInvalidProxyOrReservedIP(ip) {
					addrs = append(addrs, net.JoinHostPort(ip.String(), portStr))
				}
			}
		}
	}
	return storage.MergePeerAddresses(addrs)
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
	host, _, err := net.SplitHostPort(addr)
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
	for _, r := range runners {
		snap := r.Snapshot()
		if snap.State != "running" || snap.Socks5Addr == "" {
			continue
		}
		if matchesStandaloneHost(cleanHost, snap) {
			return overlayDialMatch{
				opener:     dialer.TCPProxyOpener(snap.Socks5Addr, nil),
				forceProxy: true,
			}, true
		}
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

func matchesStandaloneHost(lowerHost string, snap standaloneSnapshot) bool {
	if strings.HasSuffix(lowerHost, ".et.net") {
		return true
	}
	ip := net.ParseIP(lowerHost)
	if ip == nil {
		return false
	}
	v4 := ip.To4()
	if v4 == nil {
		return false
	}
	ipStr := v4.String()
	for _, p := range snap.Peers {
		if strings.EqualFold(strings.TrimSpace(p.IPv4), ipStr) {
			return true
		}
	}
	if selfIP := net.ParseIP(strings.TrimSpace(snap.VirtualIPv4)).To4(); selfIP != nil {
		if selfIP[0] == v4[0] && selfIP[1] == v4[1] && selfIP[2] == v4[2] {
			return true
		}
	}
	return false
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
		port := fallbackPort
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
			port = 42891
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

func (m *NetworkManager) startAssistantWatch() {
	m.mu.Lock()
	if !m.started || m.closed || !m.useAppAssistant || m.watchCancel != nil {
		m.mu.Unlock()
		return
	}
	wctx, cancel := context.WithCancel(m.runCtx)
	m.watchCancel = cancel
	m.wg.Add(1)
	m.mu.Unlock()

	go func() {
		defer m.wg.Done()
		m.runAssistantWatchLoop(wctx)
	}()
}

func (m *NetworkManager) stopAssistantWatch() {
	m.mu.Lock()
	cancel := m.watchCancel
	m.watchCancel = nil
	inboundCancel := m.inboundCancel
	m.inboundCancel = nil
	m.inboundPort = 0
	svc := m.svcSession
	m.svcSession = nil
	m.svcPort = 0
	m.svcNodeID = ""
	lease := m.leaseSession
	m.leaseSession = nil
	m.bridgeConnected = false
	m.bridgeStatus = nil
	m.bridgePeers = nil
	m.bridgeErr = ""
	m.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if inboundCancel != nil {
		inboundCancel()
	}
	if svc != nil {
		_ = svc.Close()
	}
	if lease != nil {
		_ = lease.Close()
	}
	InvalidateLocalEndpointCache()
}

func (m *NetworkManager) runAssistantWatchLoop(ctx context.Context) {
	backoff := 500 * time.Millisecond
	const maxBackoff = 10 * time.Second

	for {
		if ctx.Err() != nil {
			return
		}
		sctx, scancel := context.WithTimeout(ctx, 2500*time.Millisecond)
		st, err := m.client.Status(sctx)
		scancel()
		if err != nil {
			m.handleAssistantDisconnected(err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
				backoff = min(backoff*2, maxBackoff)
			}
			continue
		}
		backoff = 500 * time.Millisecond

		pctx, pcancel := context.WithTimeout(ctx, 2500*time.Millisecond)
		peers, _ := m.client.Peers(pctx)
		pcancel()

		m.applyAssistantSnapshot(&st, peers, true)

		werr := m.client.Watch(ctx, func(ev bridge.WatchEvent) {
			m.applyAssistantWatchEvent(ev)
		})
		if ctx.Err() != nil {
			return
		}
		m.handleAssistantDisconnected(werr)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
			backoff = min(backoff*2, maxBackoff)
		}
	}
}

func (m *NetworkManager) applyAssistantSnapshot(st *bridge.Status, peers []bridge.PeerRecord, replacePeers bool) {
	m.mu.Lock()
	if !m.useAppAssistant || m.closed {
		m.mu.Unlock()
		return
	}
	if st != nil {
		cp := *st
		cp.Networks = append([]bridge.NetworkStatus(nil), st.Networks...)
		cp.Capabilities = append([]string(nil), st.Capabilities...)
		m.bridgeStatus = &cp
	}
	if replacePeers {
		m.bridgePeers = append([]bridge.PeerRecord(nil), peers...)
	}
	m.bridgeConnected = true
	m.initialAssistantDone = true
	m.bridgeErr = ""
	stCopy := m.bridgeStatus
	peersCopy := append([]bridge.PeerRecord(nil), m.bridgePeers...)
	cbPeers := m.cfg.OnBridgePeers
	m.mu.Unlock()

	InvalidateLocalEndpointCache()
	m.reconcileAssistantSessionsAsync()
	m.reconcileLeaseAsync()
	m.Reconcile()
	if cbPeers != nil && stCopy != nil {
		cbPeers(stCopy, peersCopy)
	}
	m.notifyChanged()
}

func (m *NetworkManager) applyAssistantWatchEvent(ev bridge.WatchEvent) {
	m.mu.Lock()
	if !m.useAppAssistant || m.closed {
		m.mu.Unlock()
		return
	}
	if ev.Status != nil {
		cp := *ev.Status
		cp.Networks = append([]bridge.NetworkStatus(nil), ev.Status.Networks...)
		cp.Capabilities = append([]string(nil), ev.Status.Capabilities...)
		m.bridgeStatus = &cp
	}
	if ev.Peers != nil {
		m.bridgePeers = append([]bridge.PeerRecord(nil), ev.Peers...)
	}
	m.bridgeConnected = true
	m.initialAssistantDone = true
	m.bridgeErr = ""
	stCopy := m.bridgeStatus
	peersCopy := append([]bridge.PeerRecord(nil), m.bridgePeers...)
	cbPeers := m.cfg.OnBridgePeers
	m.mu.Unlock()

	InvalidateLocalEndpointCache()
	m.reconcileAssistantSessionsAsync()
	m.reconcileLeaseAsync()
	m.Reconcile()
	if cbPeers != nil && stCopy != nil {
		cbPeers(stCopy, peersCopy)
	}
	m.notifyChanged()
}

func (m *NetworkManager) handleAssistantDisconnected(err error) {
	m.mu.Lock()
	wasConnected := m.bridgeConnected
	wasDone := m.initialAssistantDone
	m.bridgeConnected = false
	m.initialAssistantDone = true
	m.bridgeStatus = nil
	m.bridgePeers = nil
	if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, bridge.ErrUnavailable) {
		m.bridgeErr = storage.RedactLog(err.Error())
	} else {
		m.bridgeErr = ""
	}
	svc := m.svcSession
	m.svcSession = nil
	m.svcPort = 0
	m.svcNodeID = ""
	lease := m.leaseSession
	m.leaseSession = nil
	inboundCancel := m.inboundCancel
	m.inboundCancel = nil
	m.inboundPort = 0
	m.mu.Unlock()

	if inboundCancel != nil {
		inboundCancel()
	}
	if svc != nil {
		_ = svc.Close()
	}
	if lease != nil {
		_ = lease.Close()
	}
	if wasConnected || !wasDone {
		InvalidateLocalEndpointCache()
		m.Reconcile()
		m.notifyChanged()
	}
}

func (m *NetworkManager) localListenerPort() uint16 {
	if m.cfg.LocalPortFunc == nil {
		return 0
	}
	return m.cfg.LocalPortFunc()
}

func (m *NetworkManager) reconcileAssistantSessionsAsync() {
	m.mu.Lock()
	if !m.started || m.closed {
		m.mu.Unlock()
		return
	}
	rctx := m.runCtx
	m.wg.Add(1)
	m.mu.Unlock()

	go func() {
		defer m.wg.Done()
		m.reconcileServiceAndInbound(rctx)
	}()
}

func (m *NetworkManager) reconcileServiceAndInbound(ctx context.Context) {
	port := m.localListenerPort()

	m.mu.Lock()
	wantReg := m.useAppAssistant && m.bridgeConnected && port > 0 && !m.closed
	curNodeID := m.localMyGoNodeID
	curSvc := m.svcSession
	needReplaceSvc := wantReg && (curSvc == nil || m.svcPort != port || m.svcNodeID != curNodeID)
	needStopSvc := (!wantReg && curSvc != nil) || needReplaceSvc
	var oldSvc *bridge.Session
	if needStopSvc {
		oldSvc = m.svcSession
		m.svcSession = nil
		m.svcPort = 0
		m.svcNodeID = ""
	}

	needsInbound := wantReg && DataplaneNeedsInboundForward(m.bridgeStatus) && m.cfg.InjectInboundConn != nil
	var oldInbound context.CancelFunc
	if !needsInbound && m.inboundCancel != nil {
		oldInbound = m.inboundCancel
		m.inboundCancel = nil
		m.inboundPort = 0
	} else if needsInbound && m.inboundCancel != nil && m.inboundPort != port {
		oldInbound = m.inboundCancel
		m.inboundCancel = nil
		m.inboundPort = 0
	}
	appID := m.cfg.AppID
	appName := m.cfg.AppName
	serviceName := m.cfg.ServiceName
	certPre := m.certPre
	m.mu.Unlock()

	if oldInbound != nil {
		oldInbound()
	}
	if oldSvc != nil {
		_ = oldSvc.Close()
	}

	if needReplaceSvc {
		meta := map[string]string{
			"protocol": strconv.Itoa(PeerProtocolVersion),
		}
		if curNodeID != "" {
			meta["mygo_node_id"] = curNodeID
		}
		if certPre != "" {
			meta["cert_fp"] = certPre
		}
		reg := bridge.ServiceRegistration{
			AppID:   appID,
			AppName: appName,
			Service: serviceName,
			Port:    port,
			Protos:  []string{"tcp"},
			Meta:    meta,
		}
		rctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		sess, err := m.client.RegisterServiceSession(rctx, reg)
		cancel()
		if err == nil {
			m.mu.Lock()
			if !m.closed && m.useAppAssistant && m.bridgeConnected && m.localListenerPort() == port {
				if m.svcSession != nil {
					_ = m.svcSession.Close()
				}
				m.svcSession = sess
				m.svcPort = port
				m.svcNodeID = curNodeID
				m.mu.Unlock()
				m.notifyChanged()
			} else {
				m.mu.Unlock()
				_ = sess.Close()
			}
		}
	}

	if needsInbound {
		m.mu.Lock()
		if !m.closed && m.inboundCancel == nil && m.useAppAssistant && m.bridgeConnected && DataplaneNeedsInboundForward(m.bridgeStatus) {
			ictx, icancel := context.WithCancel(m.runCtx)
			m.inboundCancel = icancel
			m.inboundPort = port
			m.wg.Add(1)
			m.mu.Unlock()
			go func() {
				defer m.wg.Done()
				m.runInboundForwarder(ictx, appID, serviceName, port)
			}()
		} else {
			m.mu.Unlock()
		}
	}
}

func (m *NetworkManager) runInboundForwarder(ctx context.Context, appID, serviceName string, port uint16) {
	ln := m.client.ListenInbound(ctx, bridge.ListenRequest{
		AppID:   appID,
		Service: serviceName,
		Port:    port,
		Proto:   "tcp",
	})
	defer ln.Close()

	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, bridge.ErrClosed) {
				return
			}
			var apiErr *bridge.APIError
			if errors.As(err, &apiErr) && (apiErr.Code == bridge.CodeUnsupported || apiErr.Code == bridge.CodeForbidden) {
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(300 * time.Millisecond):
			}
			continue
		}
		if inject := m.cfg.InjectInboundConn; inject != nil {
			if err := inject(conn); err != nil {
				_ = conn.Close()
			}
		} else {
			_ = conn.Close()
		}
	}
}

func (m *NetworkManager) reconcileLeaseAsync() {
	m.mu.Lock()
	if !m.started || m.closed || !m.useAppAssistant || !m.bridgeConnected || m.leaseRefs <= 0 || m.leaseSession != nil {
		m.mu.Unlock()
		return
	}
	rctx := m.runCtx
	req := bridge.LeaseRequest{
		AppID:   m.cfg.AppID,
		AppName: m.cfg.AppName,
		Reason:  m.leaseReason,
	}
	m.wg.Add(1)
	m.mu.Unlock()

	go func() {
		defer m.wg.Done()
		lctx, cancel := context.WithTimeout(rctx, 3*time.Second)
		sess, err := m.client.AcquireLease(lctx, req)
		cancel()
		if err != nil {
			return
		}
		m.mu.Lock()
		if !m.closed && m.useAppAssistant && m.bridgeConnected && m.leaseRefs > 0 && m.leaseSession == nil {
			m.leaseSession = sess
			m.mu.Unlock()
			m.notifyChanged()
			return
		}
		m.mu.Unlock()
		_ = sess.Close()
	}()
}

// Reconcile evaluates duplicate-mesh arbitration for all configured standalone
// EasyTier profiles against the live EasyTier MyGo bridge status, immediately
// pausing delegated profiles and starting/stopping standalone no_tun instances.
func (m *NetworkManager) Reconcile() {
	m.mu.Lock()
	if !m.started || m.closed {
		m.mu.Unlock()
		return
	}
	if m.useAppAssistant && !m.initialAssistantDone {
		m.mu.Unlock()
		return
	}
	profiles := append([]config.EasyTierProfile(nil), m.profiles...)
	var hub *bridge.Status
	if m.useAppAssistant && m.bridgeConnected && m.bridgeStatus != nil {
		cp := *m.bridgeStatus
		cp.Networks = append([]bridge.NetworkStatus(nil), m.bridgeStatus.Networks...)
		hub = &cp
	}
	m.mu.Unlock()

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

	evals := m.arb.Evaluate(enabledConfigs, hub)
	evalMap := make(map[string]arbitrator.Evaluation, len(evals))
	wantStandalone := map[string]config.EasyTierProfile{}
	debouncePending := false
	for _, ev := range evals {
		evalMap[ev.NetworkID] = ev
		if ev.DebouncePending {
			debouncePending = true
		}
		if ev.Decision == arbitrator.RunStandalone {
			if p, ok := enabledByID[ev.NetworkID]; ok {
				wantStandalone[ev.NetworkID] = p
			}
		}
	}

	localPort := m.localListenerPort()
	var toStop []*standaloneRunner
	var toStart []config.EasyTierProfile

	m.mu.Lock()
	m.evals = evalMap
	if debouncePending {
		if m.debounceTimer != nil {
			m.debounceTimer.Stop()
		}
		wait := m.debDur + 50*time.Millisecond
		m.debounceTimer = time.AfterFunc(wait, func() {
			m.Reconcile()
		})
	} else if m.debounceTimer != nil {
		m.debounceTimer.Stop()
		m.debounceTimer = nil
	}

	for id, r := range m.runners {
		prof, keep := wantStandalone[id]
		if !keep || r.needsRestart(prof, localPort) {
			toStop = append(toStop, r)
			delete(m.runners, id)
		}
	}
	desktopOK := m.coreStatus.Supported || m.cfg.standaloneFactory != nil
	if desktopOK {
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
		m.launchStandaloneAsync(prof, localPort)
	}
	m.notifyStandaloneEndpoints()
	m.notifyChanged()
}

func (m *NetworkManager) refreshCoreStatusLocked() {
	_, supported := etcores.PinnedAsset(runtime.GOOS, runtime.GOARCH)
	m.coreStatus.Supported = supported
	m.coreStatus.Version = etcores.PinnedTag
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
