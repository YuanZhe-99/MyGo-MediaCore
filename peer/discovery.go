package peer

import (
	"context"
	"net"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/YuanZhe-99/MyGo-Network/landisc"
	"github.com/YuanZhe-99/MyGo-Network/nodeid"
)

// DefaultDiscoveryPort is the standard RFC 6762 shared mDNS UDP port (5353)
// used by MyGo-Network/landisc (_mygo._tcp.local.), eliminating legacy private
// fixed UDP discovery ports.
const DefaultDiscoveryPort = landisc.DefaultPort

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
	LastSeen        time.Time       `json:"lastSeen"`
}

// MergeDiscoveredPeers deduplicates discovered peers across Channel 3 (LAN),
// Channel 1 (EasyTier MyGo Assistant), and Channel 2 (built-in EasyTier) by
// canonical NodeID and unified 16-hex MyGoNodeID while excluding this node
// itself and keeping the richest verified metadata and freshest reachable address.
func MergeDiscoveredPeers(localNodeID identity.NodeID, localMyGoNodeID string, groups ...[]DiscoveredPeer) []DiscoveredPeer {
	selfMyGo := identity.NormalizeMyGoNodeID(localMyGoNodeID)
	var out []DiscoveredPeer
	byNode := map[identity.NodeID]int{}
	byMyGo := map[string]int{}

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

	mergeInto := func(dst *DiscoveredPeer, cand DiscoveredPeer) {
		if dst.ProtocolVersion == 0 && cand.ProtocolVersion > 0 {
			dst.ProtocolVersion = cand.ProtocolVersion
		}
		if !identity.ValidID(string(dst.NodeID)) && identity.ValidID(string(cand.NodeID)) {
			dst.NodeID = cand.NodeID
		}
		if dst.MyGoNodeID == "" && cand.MyGoNodeID != "" {
			dst.MyGoNodeID = cand.MyGoNodeID
		}
		if dst.CertSHA256 == "" && cand.CertSHA256 != "" {
			dst.CertSHA256 = cand.CertSHA256
		}
		if dst.DisplayName == "" && cand.DisplayName != "" {
			dst.DisplayName = cand.DisplayName
		}
		if dst.Platform == "" && cand.Platform != "" {
			dst.Platform = cand.Platform
		}
		// Prefer richer/fresher reachable PeerAddr (with higher-priority source).
		replaceAddr := false
		if dst.PeerAddr == "" && cand.PeerAddr != "" {
			replaceAddr = true
		} else if cand.PeerAddr != "" {
			dp := discoverySourcePriority(dst.Source)
			cp := discoverySourcePriority(cand.Source)
			if cp < dp || (cp == dp && cand.LastSeen.After(dst.LastSeen)) {
				replaceAddr = true
			}
		}
		if replaceAddr {
			dst.PeerAddr = cand.PeerAddr
			if cand.Source != "" {
				dst.Source = cand.Source
			}
			if cand.NetworkName != "" {
				dst.NetworkName = cand.NetworkName
			}
		} else if dst.NetworkName == "" && cand.NetworkName != "" {
			dst.NetworkName = cand.NetworkName
		}
		if cand.LastSeen.After(dst.LastSeen) {
			dst.LastSeen = cand.LastSeen
		}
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
			if p.MyGoNodeID != "" && selfMyGo != "" && p.MyGoNodeID == selfMyGo {
				continue
			}
			if !identity.ValidID(string(p.NodeID)) && p.MyGoNodeID == "" {
				continue
			}
			idx := -1
			if identity.ValidID(string(p.NodeID)) {
				if i, ok := byNode[p.NodeID]; ok {
					idx = i
				}
			}
			if idx < 0 && p.MyGoNodeID != "" {
				if i, ok := byMyGo[p.MyGoNodeID]; ok {
					idx = i
				}
			}
			if idx >= 0 {
				mergeInto(&out[idx], p)
				if identity.ValidID(string(out[idx].NodeID)) {
					byNode[out[idx].NodeID] = idx
				}
				if out[idx].MyGoNodeID != "" {
					byMyGo[out[idx].MyGoNodeID] = idx
				}
				continue
			}
			idx = len(out)
			out = append(out, p)
			if identity.ValidID(string(p.NodeID)) {
				byNode[p.NodeID] = idx
			}
			if p.MyGoNodeID != "" {
				byMyGo[p.MyGoNodeID] = idx
			}
		}
	}
	return out
}

// Discovery runs unified zero-custom-port RFC 6762 / RFC 6763 LAN mDNS / DNS-SD
// discovery (_mygo._tcp.local.) via MyGo-Network/landisc strictly while remote
// access is enabled. It occupies zero private UDP ports, performs zero
// background polling, and tears down its shared mDNS socket with a TTL=0
// goodbye packet on Stop, Close, or background idle suspend.
type Discovery struct {
	mu          sync.Mutex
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
// The port parameter is kept for signature compatibility; when port <= 0 or
// port == DefaultDiscoveryPort (5353), standard RFC 6762 224.0.0.251:5353 is used.
func NewDiscovery(localID Identity, displayName string, port int, addrFn func() string) *Discovery {
	spec := domain.Current()
	var cfg landisc.Config
	if port > 0 && port != DefaultDiscoveryPort {
		cfg.MulticastAddr = net.JoinHostPort(landisc.DefaultMulticastIP, strconv.Itoa(port))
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
	d.running = true
	if d.stopParent != nil {
		d.stopParent()
		d.stopParent = nil
	}
	if parent != nil {
		d.stopParent = context.AfterFunc(parent, func() {
			d.Stop()
		})
	}
	d.mu.Unlock()
	return d.RefreshAdvertisement()
}

// RefreshAdvertisement updates the active _mygo._tcp.local. advertisement with
// the current dynamic TCP port, NodeID, and display name.
func (d *Discovery) RefreshAdvertisement() error {
	d.mu.Lock()
	running := d.running
	ad := d.buildAdvertisementLocked()
	d.mu.Unlock()
	if !running || ad == nil {
		return d.lan.StopResponder()
	}
	return d.lan.SetAdvertising(ad)
}

// Stop halts LAN mDNS advertising immediately, sending a 1-shot TTL=0 goodbye
// packet and closing the responder UDP socket.
func (d *Discovery) Stop() {
	d.mu.Lock()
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
	d.mu.Lock()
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

func convertLandiscPeers(localNodeID identity.NodeID, localMyGo string, in []landisc.Peer) []DiscoveredPeer {
	if len(in) == 0 {
		return nil
	}
	out := make([]DiscoveredPeer, 0, len(in))
	for _, p := range in {
		dp := DiscoveredPeer{
			ProtocolVersion: PeerProtocolVersion,
			MyGoNodeID:      identity.NormalizeMyGoNodeID(p.NodeID.Hex()),
			DisplayName:     strings.TrimSpace(p.DisplayName),
			PeerAddr:        storage.NormalizePeerAddress(p.Addr),
			Platform:        strings.TrimSpace(p.Platform),
			Source:          DiscoverySourceLAN,
			NetworkName:     "LAN",
			LastSeen:        p.SeenAt.UTC(),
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
