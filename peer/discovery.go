package peer

import (
	"context"
	"errors"
	"net"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/YuanZhe-99/MyGo-Network/bridge"
	"github.com/YuanZhe-99/MyGo-Network/landisc"
	"github.com/YuanZhe-99/MyGo-Network/netaddr"
	"github.com/YuanZhe-99/MyGo-Network/nodeid"
	"github.com/YuanZhe-99/MyGo-Network/peerdisc"
)

// AdvertisedBridgeStatus returns inbound networks and legacy address hints for Server.SetBridgeStatusFunc.
// Endpoint merging uses ID as the wire scope. Prefer a shared identity when
// available and preserve legacy scopes when the bridge supplies no replacement.
func (m *NetworkManager) AdvertisedBridgeStatus() *bridge.Status {
	var port uint16
	var loop bool
	if m.cfg.LocalListenerFunc != nil {
		port, loop = m.localListener()
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed || m.suspended || !m.useAppAssistant || !m.bridgeConnected || m.bridgeStatus == nil || !m.bridgeServiceReg {
		return nil
	}
	if m.cfg.LocalListenerFunc != nil && (port != m.listenerPort || loop != m.listenerLoopback) {
		return nil
	}
	st := m.inboundStatusLocked(false)
	// Old desktop hubs supplied only a global proxy and overlay addresses.
	// Preserve hints for paired peers without promoting them for arbitration.
	legacyHints := st.Dataplane == bridge.DataplaneUserspaceSOCKS5 && m.listenerLoopback && m.listenerPort != 0 && m.bridgeRegisteredPort == m.listenerPort && !slices.ContainsFunc(st.Networks, func(n bridge.NetworkStatus) bool { return n.CapabilitiesKnown })
	st.Networks = slices.DeleteFunc(st.Networks, func(n bridge.NetworkStatus) bool {
		return !n.Connected || !n.InboundTCP && (n.CapabilitiesKnown || !m.bridgeReady && !legacyHints)
	})
	for i := range st.Networks {
		if shared := strings.TrimSpace(st.Networks[i].PublicNetID); shared != "" {
			st.Networks[i].ID = shared
		}
	}
	return st
}

// BridgeDiscoverySnapshot copies one passive view. A nil peer list means that
// the watch has supplied status only. An explicit empty list permits withdrawal.
func (m *NetworkManager) BridgeDiscoverySnapshot() (*bridge.Status, []bridge.PeerRecord) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed || m.suspended || !m.useAppAssistant || !m.bridgeConnected || m.bridgeStatus == nil {
		return nil, nil
	}
	st := m.inboundStatusLocked(false)
	// Both fields belong to the same publication. A nil table is still pending.
	return st, cloneBridgePeers(m.bridgePeers)
}

// DiscoveryEndpoints projects one indexed device without querying the bridge,
// LAN or standalone runners. Candidates still require pinned TLS authentication.
func (m *NetworkManager) DiscoveryEndpoints(st *bridge.Status, records []bridge.PeerRecord, pin string) []storage.PeerEndpoint {
	eps, _ := m.BridgeProjection(st, records, pin)
	return eps
}

// BridgeProjection reports whether the supplied device paths can replace stored
// bridge evidence. A conflict withdraws the path. Cancellation preserves it.
func (m *NetworkManager) BridgeProjection(st *bridge.Status, records []bridge.PeerRecord, pin string) ([]storage.PeerEndpoint, bool) {
	if records == nil || st == nil || !validCertificateHex(pin, 64) || !m.allowActive() {
		return nil, false
	}
	if len(records) == 0 {
		return nil, true
	}
	target := records[0].NodeID
	records = m.discoveryBridgeRecords(records, pin)
	if len(records) == 0 {
		return nil, true
	}
	in := peerdisc.Input{PassiveOnly: true, HubStatus: st, BridgePeers: records, LANPeers: []landisc.Peer{}}
	resolved, err := m.disc.ResolveNodeID(nil, target, nil, in)
	if err != nil {
		return nil, errors.Is(err, peerdisc.ErrPeerNotFound)
	}
	var out []storage.PeerEndpoint
	for _, r := range resolved {
		if r.Channel != peerdisc.ChannelBridge || r.NodeID != target || r.Port == 0 || !matchingDiscoveryIdentity(r.Meta, target, pin) {
			continue
		}
		// Unidentified legacy hints may be tried during recovery, but never stored here.
		if strings.TrimSpace(r.Meta["cert_sha256"]) == "" && strings.TrimSpace(r.Meta["cert_fp"]) == "" {
			continue
		}
		addr := storage.NormalizePeerAddress(r.Addr)
		if addr == "" || netaddr.IsInvalidProxyOrReservedAddress(addr) || netaddr.IsBareOverlayZone(r.Host) || netaddr.IsLoopbackAddress(addr) {
			continue
		}
		kind := storage.InferEndpointKind(addr)
		for _, network := range st.Networks {
			if network.ID == r.NetworkID {
				kind = storage.NormalizeEndpointKind(network.Kind, addr)
				break
			}
		}
		out = append(out, storage.PeerEndpoint{Addr: addr, NetworkID: r.PublicNetID, Kind: kind, Source: storage.EndpointSourceBridge, RTTMs: max(0, r.RTTMs)})
	}
	return storage.NormalizePeerEndpoints(out), true
}

// DefaultMDNSPort is the shared RFC 6762 multicast UDP port.
const DefaultMDNSPort = landisc.DefaultPort

// Deprecated: use DefaultMDNSPort for multicast UDP only.
const DefaultDiscoveryPort = DefaultMDNSPort

// Discovery source tags identifying where a DiscoveredPeer was found.
const (
	DiscoverySourceLAN       = "lan"
	DiscoverySourceAssistant = "assistant"
	DiscoverySourceEasyTier  = "easytier"
)

// DiscoveredPeer represents an unpaired or paired Media Core node discovered
// on the local LAN (Channel 3 via _mygo._tcp.local. mDNS), via EasyTier MyGo
// App Network Assistant (Channel 1), or via a built-in standalone no_tun
// EasyTier mesh (Channel 2).
type DiscoveredPeer struct {
	ProtocolVersion int             `json:"protocolVersion"`
	NodeID          identity.NodeID `json:"nodeId"`
	MyGoNodeID      string          `json:"mygoNodeId,omitempty"`
	DisplayName     string          `json:"displayName"`
	PeerAddr        string          `json:"peerAddr"`
	CertSHA256      string          `json:"certSha256"`
	Platform        string          `json:"platform"`
	Source          string          `json:"source,omitempty"`
	NetworkName     string          `json:"networkName,omitempty"`
	NetworkID       string          `json:"networkId,omitempty"` // Public network identity, empty for LAN.
	LastSeen        time.Time       `json:"lastSeen"`
	certPrefix      string          // Legacy discovery hint, never used as a pairing pin.
}

// MergeDiscoveredPeers selects whole observations per application instance and certificate.
// A device alone cannot identify an application, so anonymous paths stay separate.
func MergeDiscoveredPeers(localNodeID identity.NodeID, localMyGoNodeID string, groups ...[]DiscoveredPeer) []DiscoveredPeer {
	selfMyGo := identity.NormalizeMyGoNodeID(localMyGoNodeID)
	var out []DiscoveredPeer
	// instance identifies a certificate owner or a single incomplete observation.
	type instance struct {
		node                        identity.NodeID
		device, cert, addr, network string
	}
	seen := make(map[instance]int)
	full := make(map[instance]bool)

	discoverySourcePriority := func(src string) int {
		switch strings.ToLower(strings.TrimSpace(src)) {
		case DiscoverySourceLAN:
			return 0
		case DiscoverySourceAssistant:
			return 1
		case DiscoverySourceEasyTier:
			return 2
		default:
			return 3
		}
	}

	prefer := func(a, b DiscoveredPeer) bool {
		if (a.PeerAddr == "") != (b.PeerAddr == "") {
			return a.PeerAddr != ""
		}
		if x, y := discoverySourcePriority(a.Source), discoverySourcePriority(b.Source); x != y {
			return x < y
		}
		if !a.LastSeen.Equal(b.LastSeen) {
			return a.LastSeen.After(b.LastSeen)
		}
		if a.NetworkID != b.NetworkID {
			return a.NetworkID < b.NetworkID
		}
		return a.PeerAddr < b.PeerAddr
	}

	for _, grp := range groups {
		for _, p := range grp {
			p.MyGoNodeID = identity.NormalizeMyGoNodeID(p.MyGoNodeID)
			if p.Source == "" {
				p.Source = DiscoverySourceLAN
			}
			if p.NodeID != "" && localNodeID != "" && p.NodeID == localNodeID {
				continue
			}
			if p.NodeID != "" && !identity.ValidID(string(p.NodeID)) {
				continue
			}
			if p.NodeID == "" && (p.MyGoNodeID == "" || p.MyGoNodeID == selfMyGo) {
				continue
			}
			p.CertSHA256 = strings.ToLower(strings.TrimSpace(p.CertSHA256))
			if p.CertSHA256 != "" && !validCertificateHex(p.CertSHA256, 64) {
				continue
			}
			key := instance{node: p.NodeID, device: p.MyGoNodeID, cert: p.CertSHA256}
			if p.CertSHA256 == "" {
				key.cert = p.certPrefix
				key.addr, key.network = p.PeerAddr, p.NetworkID
			} else if p.NodeID != "" && p.PeerAddr != "" {
				full[instance{node: p.NodeID, device: p.MyGoNodeID, cert: p.CertSHA256[:16]}] = true
			}
			if i, ok := seen[key]; ok {
				if prefer(p, out[i]) {
					out[i] = p
				}
				continue
			}
			seen[key] = len(out)
			out = append(out, p)
		}
	}
	// Suppress a matching prefix-only advertisement without transferring its address.
	result := out[:0]
	for _, p := range out {
		if p.CertSHA256 == "" && full[instance{node: p.NodeID, device: p.MyGoNodeID, cert: p.certPrefix}] {
			continue
		}
		result = append(result, p)
	}
	return result
}

// Discovery runs unified zero-custom-port RFC 6762 / RFC 6763 LAN mDNS / DNS-SD
// discovery (_mygo._tcp.local.) via MyGo-Network/landisc strictly while remote
// access is enabled. It occupies zero private UDP ports, performs zero
// background polling, and tears down its shared mDNS socket with a TTL=0
// goodbye packet on Stop, Close, or background idle suspend.
type Discovery struct {
	mu          sync.Mutex
	advertiseMu sync.Mutex
	advertised  *landisc.Advertisement
	parentEpoch uint64
	closed      bool
	localID     Identity
	mygoNodeID  string
	name        string
	serviceName string
	appID       string
	addrFn      func() string
	lan         *landisc.Service
	running     bool
	stopParent  func() bool
}

// NewDiscovery constructs a LAN Discovery service backed by MyGo-Network/landisc
// (_mygo._tcp.local.) using domain-neutral defaults from domain.Current().
// mdnsPort overrides only the multicast UDP destination. The advertised TCP
// service port always comes from the live listener returned by addrFn.
func NewDiscovery(localID Identity, displayName string, mdnsPort int, addrFn func() string) *Discovery {
	spec := domain.Current()
	var cfg landisc.Config
	if mdnsPort > 0 && mdnsPort != DefaultMDNSPort {
		cfg.MulticastAddr = net.JoinHostPort(landisc.DefaultMulticastIP, strconv.Itoa(mdnsPort))
	}
	return NewDiscoveryWithConfig(localID, displayName, spec.Scheme+"-peer", spec.AppID, addrFn, &cfg)
}

// NewDiscoveryWithConfig constructs a LAN Discovery service with an explicit
// service name, app ID, and optional landisc.Config (used by host apps and
// loopback unit tests).
func NewDiscoveryWithConfig(
	localID Identity,
	displayName, serviceName, appID string,
	addrFn func() string,
	lanCfg *landisc.Config,
) *Discovery {
	spec := domain.Current()
	if strings.TrimSpace(serviceName) == "" {
		serviceName = spec.Scheme + "-peer"
	}
	if strings.TrimSpace(appID) == "" {
		appID = spec.AppID
	}
	d := &Discovery{
		localID:     localID,
		mygoNodeID:  identity.NormalizeMyGoNodeID(localID.MyGoNodeID),
		name:        strings.TrimSpace(displayName),
		serviceName: strings.TrimSpace(serviceName),
		appID:       strings.TrimSpace(appID),
		addrFn:      addrFn,
	}
	var cfg landisc.Config
	if lanCfg != nil {
		cfg = *lanCfg
	}
	if strings.TrimSpace(cfg.Service) == "" {
		cfg.Service = d.serviceName
	}
	if strings.TrimSpace(cfg.AppID) == "" {
		cfg.AppID = d.appID
	}
	if cfg.SelfNodeID == nil {
		cfg.SelfNodeID = d.selfNodeID
	}
	d.lan = landisc.New(cfg)
	return d
}

// LANService returns the underlying MyGo-Network/landisc.Service so
// NetworkManager's peerdisc.Engine shares the same mDNS responder and cache.
func (d *Discovery) LANService() *landisc.Service {
	if d == nil {
		return nil
	}
	return d.lan
}

func (d *Discovery) selfNodeID() nodeid.NodeID {
	d.mu.Lock()
	raw := d.mygoNodeID
	legacy := d.localID.NodeID
	d.mu.Unlock()
	if id, err := nodeid.Parse(raw); err == nil && !id.IsZero() {
		return id
	}
	if id, err := nodeid.LocalNodeID(); err == nil && !id.IsZero() {
		return id
	}
	if legacy != "" {
		return nodeid.Derive("mediacore", string(legacy))
	}
	return nodeid.NodeID{}
}

// SetService updates the logical service name and app ID advertised in
// _mygo._tcp.local. records and refreshes any active advertisement.
func (d *Discovery) SetService(serviceName, appID string) {
	d.mu.Lock()
	changed := false
	if s := strings.TrimSpace(serviceName); s != "" && s != d.serviceName {
		d.serviceName = s
		changed = true
	}
	if a := strings.TrimSpace(appID); a != "" && a != d.appID {
		d.appID = a
		changed = true
	}
	running := d.running
	d.mu.Unlock()
	if changed && running {
		_ = d.RefreshAdvertisement()
	}
}

// SetDisplayName updates the node display name advertised in _mygo._tcp.local.
// TXT records and refreshes any active advertisement.
func (d *Discovery) SetDisplayName(name string) {
	clean := strings.TrimSpace(name)
	d.mu.Lock()
	if d.name == clean {
		d.mu.Unlock()
		return
	}
	d.name = clean
	running := d.running
	d.mu.Unlock()
	if running {
		_ = d.RefreshAdvertisement()
	}
}

// SetMyGoNodeID updates the unified 16-hex MyGo NodeID advertised in
// _mygo._tcp.local. records and refreshes any active advertisement.
func (d *Discovery) SetMyGoNodeID(id string) {
	norm := identity.NormalizeMyGoNodeID(id)
	d.mu.Lock()
	if d.mygoNodeID == norm {
		d.mu.Unlock()
		return
	}
	d.mygoNodeID = norm
	running := d.running
	d.mu.Unlock()
	if running {
		_ = d.RefreshAdvertisement()
	}
}

// SetSuspended pauses or resumes the shared mDNS responder (sending a TTL=0
// goodbye and closing the UDP socket on suspend for 0% background battery use).
func (d *Discovery) SetSuspended(suspended bool) {
	if d == nil || d.lan == nil {
		return
	}
	_ = d.lan.SetSuspended(suspended)
}

// Start activates passive _mygo._tcp.local. mDNS responding for this node's
// actual dynamic peer listener port. Safe to call repeatedly when the dynamic
// port changes.
func (d *Discovery) Start(parent context.Context) error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return context.Canceled
	}
	d.parentEpoch++
	epoch := d.parentEpoch
	d.running = true
	if d.stopParent != nil {
		d.stopParent()
		d.stopParent = nil
	}
	if parent != nil {
		d.stopParent = context.AfterFunc(parent, func() {
			d.stop(epoch)
		})
	}
	d.mu.Unlock()
	return d.RefreshAdvertisement()
}

// RefreshAdvertisement updates the active _mygo._tcp.local. advertisement with
// the current dynamic TCP port, NodeID, and display name.
func (d *Discovery) RefreshAdvertisement() error {
	d.advertiseMu.Lock()
	defer d.advertiseMu.Unlock()
	d.mu.Lock()
	var ad *landisc.Advertisement
	if d.running && !d.closed {
		ad = d.buildAdvertisementLocked()
	}
	d.mu.Unlock()
	if reflect.DeepEqual(ad, d.advertised) {
		return nil
	}
	var err error
	if ad == nil {
		err = d.lan.StopResponder()
	} else {
		err = d.lan.SetAdvertising(ad)
	}
	if err == nil {
		d.advertised = ad
	}
	return err
}

// Stop halts LAN mDNS advertising immediately, sending a 1-shot TTL=0 goodbye
// packet and closing the responder UDP socket.
func (d *Discovery) Stop() {
	d.stop(0)
}

// stop ignores a parent cancellation delivered after a later Start.
func (d *Discovery) stop(epoch uint64) {
	d.advertiseMu.Lock()
	defer d.advertiseMu.Unlock()
	d.mu.Lock()
	if epoch != 0 && epoch != d.parentEpoch || d.closed {
		d.mu.Unlock()
		return
	}
	d.parentEpoch++
	d.advertised = nil
	d.running = false
	if d.stopParent != nil {
		d.stopParent()
		d.stopParent = nil
	}
	d.mu.Unlock()
	_ = d.lan.StopResponder()
}

// Close permanently tears down the underlying landisc.Service.
func (d *Discovery) Close() {
	d.advertiseMu.Lock()
	defer d.advertiseMu.Unlock()
	d.mu.Lock()
	d.closed = true
	d.advertised = nil
	d.running = false
	if d.stopParent != nil {
		d.stopParent()
		d.stopParent = nil
	}
	d.mu.Unlock()
	_ = d.lan.Close()
}

// Query executes a bounded on-demand _mygo._tcp.local. mDNS query (<450ms) and
// returns discovered LAN peers matching this node's service.
func (d *Discovery) Query(ctx context.Context) ([]DiscoveredPeer, error) {
	d.mu.Lock()
	svc := d.serviceName
	localNodeID := d.localID.NodeID
	localMyGo := d.mygoNodeID
	d.mu.Unlock()

	peers, err := d.lan.Query(ctx, svc)
	if err != nil {
		return nil, err
	}
	return convertLandiscPeers(localNodeID, localMyGo, peers), nil
}

// List returns currently cached LAN peers in O(N) with zero network traffic.
func (d *Discovery) List() []DiscoveredPeer {
	d.mu.Lock()
	svc := d.serviceName
	localNodeID := d.localID.NodeID
	localMyGo := d.mygoNodeID
	d.mu.Unlock()

	return convertLandiscPeers(localNodeID, localMyGo, d.lan.Peers(svc))
}

func (d *Discovery) buildAdvertisementLocked() *landisc.Advertisement {
	if d.addrFn == nil {
		return nil
	}
	addr := strings.TrimSpace(d.addrFn())
	if addr == "" {
		return nil
	}
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return nil
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() && !d.lan.AllowLoopback() {
		return nil
	}
	p, err := strconv.ParseUint(portStr, 10, 16)
	if err != nil || p == 0 {
		return nil
	}
	var nid nodeid.NodeID
	if parsed, err := nodeid.Parse(d.mygoNodeID); err == nil && !parsed.IsZero() {
		nid = parsed
	} else if local, err := nodeid.LocalNodeID(); err == nil && !local.IsZero() {
		nid = local
	} else if d.localID.NodeID != "" {
		nid = nodeid.Derive("mediacore", string(d.localID.NodeID))
	}
	if nid.IsZero() {
		return nil
	}
	meta := map[string]string{
		"protocol": strconv.Itoa(PeerProtocolVersion),
	}
	if identity.ValidID(string(d.localID.NodeID)) {
		meta["node_id"] = string(d.localID.NodeID)
	}
	if fp := strings.ToLower(strings.TrimSpace(d.localID.CertSHA256)); fp != "" {
		meta["cert_sha256"] = fp
	}
	return &landisc.Advertisement{
		NodeID:      nid,
		Service:     d.serviceName,
		AppID:       d.appID,
		DisplayName: d.name,
		Platform:    runtime.GOOS + "/" + runtime.GOARCH,
		Port:        uint16(p),
		Meta:        meta,
	}
}

// convertLandiscPeers validates the identity claims on each individual LAN announcement.
func convertLandiscPeers(localNodeID identity.NodeID, localMyGo string, in []landisc.Peer) []DiscoveredPeer {
	if len(in) == 0 {
		return nil
	}
	out := make([]DiscoveredPeer, 0, len(in))
	for _, p := range in {
		if !matchingDiscoveryIdentity(p.Meta, p.NodeID, "") {
			continue
		}
		dp := DiscoveredPeer{
			ProtocolVersion: PeerProtocolVersion,
			MyGoNodeID:      identity.NormalizeMyGoNodeID(p.NodeID.Hex()),
			DisplayName:     strings.TrimSpace(p.DisplayName),
			PeerAddr:        storage.NormalizePeerAddress(p.Addr),
			Platform:        strings.TrimSpace(p.Platform),
			Source:          DiscoverySourceLAN,
			NetworkName:     "LAN",
			LastSeen:        p.SeenAt.UTC(),
			certPrefix:      strings.ToLower(strings.TrimSpace(p.Meta["cert_fp"])),
		}
		if rawProto := strings.TrimSpace(p.Meta["protocol"]); rawProto != "" {
			if n, err := strconv.Atoi(rawProto); err == nil && n > 0 {
				dp.ProtocolVersion = n
			}
		}
		if nid := strings.TrimSpace(p.Meta["node_id"]); identity.ValidID(nid) {
			dp.NodeID = identity.NodeID(nid)
		}
		if fp := strings.ToLower(strings.TrimSpace(p.Meta["cert_sha256"])); fp != "" {
			dp.CertSHA256 = fp
		}
		if dp.DisplayName == "" {
			dp.DisplayName = "Peer Device"
		}
		out = append(out, dp)
	}
	return MergeDiscoveredPeers(localNodeID, localMyGo, out)
}
