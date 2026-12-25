package peer

import (
	"context"
	"net"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/YuanZhe-99/MyGo-Network/bridge"
	"github.com/YuanZhe-99/MyGo-Network/dialer"
	"github.com/YuanZhe-99/MyGo-Network/netaddr"
)

const (
	// TailscaleQuad100Addr is Tailscale's device-local MagicDNS resolver.
	TailscaleQuad100Addr = netaddr.TailscaleQuad100Addr
	// EasyTierMagicDNSAddr is EasyTier's default device-local MagicDNS resolver.
	EasyTierMagicDNSAddr = netaddr.EasyTierMagicDNSAddr

	maxAdvertisedEndpoints = 16
	localEndpointCacheTTL  = 2 * time.Minute
)

// ErrFakeIPBlocked reports that a peer hostname resolved exclusively to a
// proxy Fake-IP (198.18.0.0/15) and could not be resolved to a real endpoint.
// Notes: aliases dialer.ErrFakeIPBlocked so callers checking either sentinel
// via errors.Is match reliably.
var ErrFakeIPBlocked = dialer.ErrFakeIPBlocked

// AdvertisedEndpoint describes one connectable host:port advertised by a node,
// tagged with its network kind (manual, lan, mdns, tailscale, easytier, mesh,
// wan) and whether it came from explicit host configuration (Manual == true).
type AdvertisedEndpoint struct {
	Addr      string `json:"addr"`
	Kind      string `json:"kind"`
	Manual    bool   `json:"manual,omitempty"`
	NetworkID string `json:"networkId,omitempty"`
}

// netInterfaceSnapshot is an immutable snapshot of one OS network interface
// used for deterministic cross-platform filtering and unit tests.
type netInterfaceSnapshot struct {
	Name      string
	Flags     net.Flags
	HasHWAddr bool
	Cellular  bool
	Addrs     []net.IPNet
}

// MeshProbeResult carries verified local overlay and mDNS domain discoveries.
type MeshProbeResult struct {
	TailscaleIPs     map[string]bool
	EasyTierIPs      map[string]bool
	TailscaleDomains []string
	EasyTierDomains  []string
	MDNSHostname     string
}

type overlayDialMatch struct {
	opener     dialer.ProxyConnOpener
	hubDNSAddr string
	resolvedIP string
	forceProxy bool
}

type overlayDialMatcher interface {
	matchOverlayDial(host string) (overlayDialMatch, bool)
	hubDNSAddress() string
}

var (
	netProbeMu            sync.RWMutex
	tailscaleDNSServer    = TailscaleQuad100Addr
	easyTierDNSServer     = EasyTierMagicDNSAddr
	dnsOverrideActive     bool
	systemLookupIPFn      = defaultSystemLookupIP
	tailscaleCLIProbeFn   func(context.Context) (string, []string)
	easyTierCLIProbeFn    func(context.Context) (string, []string)
	localMDNSHostnameFn   func(context.Context) string
	localInterfacesSnapFn func() ([]netInterfaceSnapshot, error)

	overlayRoutersMu sync.RWMutex
	overlayRouters   []overlayDialMatcher

	localCacheMu        sync.Mutex
	localCacheKey       string
	localCacheAt        time.Time
	localCacheEndpoints []AdvertisedEndpoint
)

func registerOverlayMatcher(m overlayDialMatcher) {
	if m == nil {
		return
	}
	overlayRoutersMu.Lock()
	for _, cur := range overlayRouters {
		if cur == m {
			overlayRoutersMu.Unlock()
			return
		}
	}
	overlayRouters = append(overlayRouters, m)
	overlayRoutersMu.Unlock()
}

func unregisterOverlayMatcher(m overlayDialMatcher) {
	if m == nil {
		return
	}
	overlayRoutersMu.Lock()
	for i, cur := range overlayRouters {
		if cur == m {
			overlayRouters = append(overlayRouters[:i], overlayRouters[i+1:]...)
			break
		}
	}
	overlayRoutersMu.Unlock()
}

func matchActiveOverlayDial(host string) (overlayDialMatch, bool) {
	overlayRoutersMu.RLock()
	defer overlayRoutersMu.RUnlock()
	for _, m := range overlayRouters {
		if res, ok := m.matchOverlayDial(host); ok {
			return res, true
		}
	}
	return overlayDialMatch{}, false
}

func activeOverlayHubDNS() string {
	overlayRoutersMu.RLock()
	defer overlayRoutersMu.RUnlock()
	for _, m := range overlayRouters {
		if dns := strings.TrimSpace(m.hubDNSAddress()); dns != "" {
			return dns
		}
	}
	return ""
}

func defaultSystemLookupIP(ctx context.Context, host string) ([]net.IP, error) {
	addrs, err := net.DefaultResolver.LookupIPAddr(ctx, host)
	if err != nil {
		return nil, err
	}
	out := make([]net.IP, 0, len(addrs))
	for _, a := range addrs {
		if a.IP != nil {
			out = append(out, a.IP)
		}
	}
	return out, nil
}

// InvalidateLocalEndpointCache clears the cached local interface and domain
// discovery snapshot so the next call re-probes immediately.
func InvalidateLocalEndpointCache() {
	netaddr.InvalidateLocalCache()
	localCacheMu.Lock()
	localCacheKey = ""
	localCacheAt = time.Time{}
	localCacheEndpoints = nil
	localCacheMu.Unlock()
}

func toNetAddrSnapshots(ifaces []netInterfaceSnapshot) []netaddr.InterfaceSnapshot {
	out := make([]netaddr.InterfaceSnapshot, 0, len(ifaces))
	for _, iface := range ifaces {
		out = append(out, netaddr.InterfaceSnapshot{
			Name:      iface.Name,
			Flags:     iface.Flags,
			HasHWAddr: iface.HasHWAddr,
			Cellular:  iface.Cellular,
			Addrs:     iface.Addrs,
		})
	}
	return out
}

func fromNetAddrAdvertised(in []netaddr.AdvertisedEndpoint) []AdvertisedEndpoint {
	if len(in) == 0 {
		return nil
	}
	out := make([]AdvertisedEndpoint, 0, len(in))
	for _, ep := range in {
		out = append(out, AdvertisedEndpoint{
			Addr:      ep.Addr,
			Kind:      ep.Kind,
			Manual:    ep.Manual,
			NetworkID: ep.NetworkID,
		})
	}
	return out
}

func toNetAddrAdvertised(in []AdvertisedEndpoint) []netaddr.AdvertisedEndpoint {
	if len(in) == 0 {
		return nil
	}
	out := make([]netaddr.AdvertisedEndpoint, 0, len(in))
	for _, ep := range in {
		out = append(out, netaddr.AdvertisedEndpoint{
			Addr:      ep.Addr,
			Kind:      ep.Kind,
			Manual:    ep.Manual,
			NetworkID: ep.NetworkID,
		})
	}
	return out
}

func toNetAddrEndpoints(in []storage.PeerEndpoint) []netaddr.Endpoint {
	if len(in) == 0 {
		return nil
	}
	out := make([]netaddr.Endpoint, 0, len(in))
	for _, ep := range in {
		out = append(out, netaddr.Endpoint{
			Addr:           ep.Addr,
			Kind:           ep.Kind,
			Source:         ep.Source,
			Reachable:      ep.Reachable,
			RTTMs:          ep.RTTMs,
			LastVerifiedAt: ep.LastVerifiedAt,
		})
	}
	return out
}

func fromNetAddrEndpoints(in []netaddr.Endpoint) []storage.PeerEndpoint {
	if len(in) == 0 {
		return nil
	}
	out := make([]storage.PeerEndpoint, 0, len(in))
	for _, ep := range in {
		out = append(out, storage.PeerEndpoint{
			Addr:           ep.Addr,
			Kind:           ep.Kind,
			Source:         ep.Source,
			Reachable:      ep.Reachable,
			RTTMs:          ep.RTTMs,
			LastVerifiedAt: ep.LastVerifiedAt,
		})
	}
	return storage.NormalizePeerEndpoints(out)
}

// classifyInterfaces delegates interface filtering (proxy TUN adapters,
// Fake-IP/Fusion-sentinel/reserved ranges, cellular carrier CGNAT adapters, and
// local VM/container bridges) and endpoint ranking to MyGo-Network/netaddr.
func classifyInterfaces(ifaces []netInterfaceSnapshot, port string, mesh MeshProbeResult) []AdvertisedEndpoint {
	eps := netaddr.ClassifyInterfaces(toNetAddrSnapshots(ifaces), port, netaddr.MeshProbeResult{
		TailscaleIPs:     mesh.TailscaleIPs,
		EasyTierIPs:      mesh.EasyTierIPs,
		TailscaleDomains: mesh.TailscaleDomains,
		EasyTierDomains:  mesh.EasyTierDomains,
		MDNSHostname:     mesh.MDNSHostname,
	})
	return fromNetAddrAdvertised(eps)
}

// LookupPTRAt executes a bounded pure-Go reverse DNS (PTR) lookup against a
// specific local MagicDNS or Hub DNS resolver via MyGo-Network/netaddr.
func LookupPTRAt(ctx context.Context, dnsServer, ip string) ([]string, error) {
	return netaddr.LookupPTRAt(ctx, dnsServer, ip)
}

// LookupHostAt resolves host directly against dnsServer via MyGo-Network/netaddr
// (bypassing OS DNS and proxy Fake-IP hijacking) while filtering out Fake-IP,
// sentinel, and reserved results.
func LookupHostAt(ctx context.Context, dnsServer, host string) ([]net.IP, error) {
	return netaddr.LookupHostAt(ctx, dnsServer, host)
}

// detectAdvertiseEndpoints enumerates, filters, caches, and optionally merges
// authoritative EasyTier MyGo bridge overlay endpoints for port.
func detectAdvertiseEndpoints(port string) []AdvertisedEndpoint {
	return detectAdvertiseEndpointsWithBridge(port, nil)
}

func detectAdvertiseEndpointsWithBridge(port string, hubStatus *bridge.Status) []AdvertisedEndpoint {
	netProbeMu.RLock()
	snapFn := localInterfacesSnapFn
	override := dnsOverrideActive
	netProbeMu.RUnlock()

	if snapFn == nil && !override {
		ctx, cancel := context.WithTimeout(context.Background(), 700*time.Millisecond)
		defer cancel()
		return fromNetAddrAdvertised(netaddr.DetectLocalEndpoints(ctx, port, hubStatus))
	}

	var ifaces []netInterfaceSnapshot
	var err error
	if snapFn != nil {
		ifaces, err = snapFn()
	} else {
		ifaces, err = snapshotLocalInterfaces()
	}
	if err != nil {
		return fromNetAddrAdvertised(netaddr.MergeBridgeStatus(nil, port, hubStatus))
	}

	fp := interfaceFingerprint(ifaces, port)
	localCacheMu.Lock()
	var base []AdvertisedEndpoint
	if localCacheKey == fp && time.Since(localCacheAt) < localEndpointCacheTTL && localCacheEndpoints != nil {
		base = append([]AdvertisedEndpoint(nil), localCacheEndpoints...)
	}
	localCacheMu.Unlock()

	if base == nil {
		ctx, cancel := context.WithTimeout(context.Background(), 600*time.Millisecond)
		defer cancel()
		mesh := probeLocalMeshDomains(ctx, ifaces)
		base = classifyInterfaces(ifaces, port, mesh)

		localCacheMu.Lock()
		localCacheKey = fp
		localCacheAt = time.Now()
		localCacheEndpoints = append([]AdvertisedEndpoint(nil), base...)
		localCacheMu.Unlock()
	}
	return fromNetAddrAdvertised(netaddr.MergeBridgeStatus(toNetAddrAdvertised(base), port, hubStatus))
}

func snapshotLocalInterfaces() ([]netInterfaceSnapshot, error) {
	ifaces, err := net.Interfaces()
	if err != nil {
		return nil, err
	}
	out := make([]netInterfaceSnapshot, 0, len(ifaces))
	for _, iface := range ifaces {
		rawAddrs, err := iface.Addrs()
		if err != nil {
			continue
		}
		var nets []net.IPNet
		for _, a := range rawAddrs {
			if ipNet, ok := a.(*net.IPNet); ok && ipNet != nil && ipNet.IP != nil {
				nets = append(nets, *ipNet)
			}
		}
		out = append(out, netInterfaceSnapshot{
			Name:      iface.Name,
			Flags:     iface.Flags,
			HasHWAddr: len(iface.HardwareAddr) > 0,
			Cellular:  netaddr.IsCellularInterfaceName(iface.Name),
			Addrs:     nets,
		})
	}
	return out, nil
}

func interfaceFingerprint(ifaces []netInterfaceSnapshot, port string) string {
	var parts []string
	for _, iface := range ifaces {
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
			continue
		}
		for _, n := range iface.Addrs {
			if v4 := n.IP.To4(); v4 != nil {
				ones, _ := n.Mask.Size()
				parts = append(parts, iface.Name+"|"+v4.String()+"/"+string(rune('0'+ones)))
			}
		}
	}
	sort.Strings(parts)
	return port + "::" + strings.Join(parts, ";")
}

func probeLocalMeshDomains(ctx context.Context, ifaces []netInterfaceSnapshot) MeshProbeResult {
	res := MeshProbeResult{
		TailscaleIPs: map[string]bool{},
		EasyTierIPs:  map[string]bool{},
	}
	netProbeMu.RLock()
	tsDNS := tailscaleDNSServer
	etDNS := easyTierDNSServer
	lookupIP := systemLookupIPFn
	tsCLI := tailscaleCLIProbeFn
	etCLI := easyTierCLIProbeFn
	mdnsHostFn := localMDNSHostnameFn
	override := dnsOverrideActive
	netProbeMu.RUnlock()

	lanIPs := map[string]bool{}
	var cgnatIPs []string
	var virtualIPs []string
	hasTailscaleHint := override
	hasEasyTierHint := override

	for _, iface := range ifaces {
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
			continue
		}
		lower := strings.ToLower(strings.TrimSpace(iface.Name))
		if netaddr.IsProxyTUNName(lower) || netaddr.IsLocalVirtualBridgeName(lower) || iface.Cellular || netaddr.IsCellularInterfaceName(lower) {
			continue
		}
		p2p := (iface.Flags&net.FlagPointToPoint != 0 && iface.Flags&net.FlagBroadcast == 0 && !iface.HasHWAddr) ||
			strings.HasPrefix(lower, "utun") || strings.HasPrefix(lower, "tun") || strings.Contains(lower, "wintun")
		if strings.Contains(lower, "tailscale") {
			hasTailscaleHint = true
		}
		if strings.Contains(lower, "easytier") || strings.HasPrefix(lower, "et_") || strings.HasPrefix(lower, "et-") || p2p {
			hasEasyTierHint = true
		}
		for _, ipNet := range iface.Addrs {
			ip := ipNet.IP.To4()
			if ip == nil || ip.IsLoopback() || netaddr.IsInvalidProxyOrReservedIP(ip) {
				continue
			}
			s := ip.String()
			if netaddr.IsCGNATIP(ip) {
				cgnatIPs = append(cgnatIPs, s)
				hasTailscaleHint = true
				virtualIPs = append(virtualIPs, s)
			} else if p2p {
				ones, bits := ipNet.Mask.Size()
				if !(bits == 32 && ones >= 30) && !(bits == 32 && ones >= 28 && ip[0] == 172 && ip[1] == 19) {
					virtualIPs = append(virtualIPs, s)
				}
			} else if ip.IsPrivate() {
				lanIPs[s] = true
			}
		}
	}

	var mu sync.Mutex
	var wg sync.WaitGroup

	if hasTailscaleHint && len(cgnatIPs) > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			foundTS := false
			for _, ip := range cgnatIPs {
				names, err := LookupPTRAt(ctx, tsDNS, ip)
				if err != nil {
					continue
				}
				for _, name := range names {
					if strings.HasSuffix(name, ".ts.net") {
						mu.Lock()
						res.TailscaleIPs[ip] = true
						res.TailscaleDomains = appendUniqueString(res.TailscaleDomains, name)
						mu.Unlock()
						foundTS = true
					}
				}
			}
			if !foundTS && tsCLI != nil {
				if domain, ips := tsCLI(ctx); domain != "" || len(ips) > 0 {
					mu.Lock()
					for _, ip := range ips {
						res.TailscaleIPs[ip] = true
					}
					if domain != "" {
						res.TailscaleDomains = appendUniqueString(res.TailscaleDomains, domain)
					}
					mu.Unlock()
				}
			}
		}()
	}

	if hasEasyTierHint && len(virtualIPs) > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			foundET := false
			for _, ip := range virtualIPs {
				names, err := LookupPTRAt(ctx, etDNS, ip)
				if err != nil {
					continue
				}
				for _, name := range names {
					if !strings.HasSuffix(name, ".ts.net") && !strings.HasSuffix(name, ".local") {
						mu.Lock()
						res.EasyTierIPs[ip] = true
						res.EasyTierDomains = appendUniqueString(res.EasyTierDomains, name)
						mu.Unlock()
						foundET = true
					}
				}
			}
			if !foundET && etCLI != nil {
				if domain, ips := etCLI(ctx); domain != "" || len(ips) > 0 {
					mu.Lock()
					for _, ip := range ips {
						res.EasyTierIPs[ip] = true
					}
					if domain != "" {
						res.EasyTierDomains = appendUniqueString(res.EasyTierDomains, domain)
					}
					mu.Unlock()
				}
			}
		}()
	}

	if len(lanIPs) > 0 && mdnsHostFn != nil && lookupIP != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cand := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(mdnsHostFn(ctx)), "."))
			if cand == "" || !strings.HasSuffix(cand, ".local") {
				return
			}
			lctx, cancel := context.WithTimeout(ctx, 400*time.Millisecond)
			defer cancel()
			ips, err := lookupIP(lctx, cand)
			if err != nil {
				return
			}
			for _, ip := range ips {
				if v4 := ip.To4(); v4 != nil && !netaddr.IsFakeIP(v4) && !netaddr.IsInvalidProxyOrReservedIP(v4) && lanIPs[v4.String()] {
					mu.Lock()
					res.MDNSHostname = cand
					mu.Unlock()
					return
				}
			}
		}()
	}

	wg.Wait()
	return res
}

func appendUniqueString(list []string, val string) []string {
	for _, x := range list {
		if strings.EqualFold(x, val) {
			return list
		}
	}
	return append(list, val)
}

// FilterRemoteEndpoints converts a peer's advertised endpoints into sanitized
// storage.PeerEndpoint entries via MyGo-Network/netaddr, discarding proxy
// Fake-IP, EasyTier MyGo Fusion sentinels, reserved ranges, non-loopback
// self-IP collisions, and remote loopback entries unless allowLoopback is true.
func FilterRemoteEndpoints(in []AdvertisedEndpoint, allowLoopback bool) []storage.PeerEndpoint {
	filtered := netaddr.FilterRemoteEndpoints(toNetAddrAdvertised(in), netaddr.FilterOptions{
		AllowLoopback: allowLoopback,
		DefaultPort:   storage.DefaultPeerPort,
	})
	return fromNetAddrEndpoints(filtered)
}

func filterRemoteEndpointsWithLocalIPs(in []AdvertisedEndpoint, allowLoopback bool, localIPs map[string]bool) []storage.PeerEndpoint {
	filtered := netaddr.FilterRemoteEndpoints(toNetAddrAdvertised(in), netaddr.FilterOptions{
		AllowLoopback: allowLoopback,
		LocalIPs:      localIPs,
		DefaultPort:   storage.DefaultPeerPort,
	})
	return fromNetAddrEndpoints(filtered)
}

// EnrichPeerEndpointsByLocalPTR checks this host's local Tailscale
// (100.100.100.100:53), EasyTier (100.100.100.101:53), and any active Hub DNS
// server for reverse PTR names of remote peer IP endpoints, verifying forward A
// resolution matches before appending local_ptr domain endpoints.
func EnrichPeerEndpointsByLocalPTR(ctx context.Context, eps []storage.PeerEndpoint) []storage.PeerEndpoint {
	if len(eps) == 0 {
		return nil
	}
	netProbeMu.RLock()
	tsDNS := tailscaleDNSServer
	etDNS := easyTierDNSServer
	override := dnsOverrideActive
	netProbeMu.RUnlock()

	hubDNS := activeOverlayHubDNS()
	if !override {
		var extra []string
		if hubDNS != "" {
			extra = append(extra, hubDNS)
		}
		return fromNetAddrEndpoints(netaddr.EnrichEndpointsByLocalPTR(ctx, toNetAddrEndpoints(eps), extra...))
	}

	// Deterministic test override path using custom mock MagicDNS ports.
	out := append([]storage.PeerEndpoint(nil), eps...)
	var added []storage.PeerEndpoint
	for i := range out {
		ep := &out[i]
		host, port, err := net.SplitHostPort(storage.NormalizePeerAddress(ep.Addr))
		if err != nil {
			continue
		}
		ip := net.ParseIP(host)
		if ip == nil {
			continue
		}
		v4 := ip.To4()
		if v4 == nil || v4.IsLoopback() || netaddr.IsInvalidProxyOrReservedIP(v4) {
			continue
		}
		ipStr := v4.String()

		tryPTR := func(dnsAddr, kind string, suffixCheck func(string) bool) bool {
			names, err := LookupPTRAt(ctx, dnsAddr, ipStr)
			if err != nil {
				return false
			}
			for _, fqdn := range names {
				if !suffixCheck(fqdn) {
					continue
				}
				fwdIPs, ferr := LookupHostAt(ctx, dnsAddr, fqdn)
				if ferr != nil {
					continue
				}
				matched := false
				for _, fi := range fwdIPs {
					if fv4 := fi.To4(); fv4 != nil && fv4.String() == ipStr {
						matched = true
						break
					}
				}
				if !matched {
					continue
				}
				if ep.Source != storage.EndpointSourcePeerManual {
					ep.Kind = kind
				}
				added = append(added, storage.PeerEndpoint{
					Addr:   net.JoinHostPort(fqdn, port),
					Kind:   kind,
					Source: storage.EndpointSourceLocalPTR,
				})
				return true
			}
			return false
		}

		if netaddr.IsCGNATIP(v4) {
			if tryPTR(tsDNS, storage.EndpointKindTailscale, func(d string) bool { return strings.HasSuffix(d, ".ts.net") }) {
				continue
			}
		}
		if v4.IsPrivate() || netaddr.IsCGNATIP(v4) {
			_ = tryPTR(etDNS, storage.EndpointKindEasyTier, func(d string) bool {
				return !strings.HasSuffix(d, ".ts.net") && !strings.HasSuffix(d, ".local")
			})
		}
	}
	if len(added) == 0 {
		return out
	}
	return storage.NormalizePeerEndpoints(append(out, added...))
}

// peerDialContext returns a DialContext function backed by MyGo-Network/dialer
// that blocks proxy Fake-IPs (198.18.0.0/15), transparently falls back to Hub
// DNS / Tailscale Quad100 / EasyTier MagicDNS, and routes overlay targets
// through active EasyTier MyGo userspace SOCKS5 or standalone no_tun EasyTier
// SOCKS5 proxies when needed.
func peerDialContext(base *net.Dialer) func(ctx context.Context, network, addr string) (net.Conn, error) {
	if base == nil {
		base = &net.Dialer{Timeout: 8 * time.Second, KeepAlive: 30 * time.Second}
	}
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return base.DialContext(ctx, network, addr)
		}
		// Loopback targets (including local test servers) always dial directly.
		if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
			if netaddr.IsEasyTierSentinelIP(ip) {
				return nil, ErrFakeIPBlocked
			}
			return base.DialContext(ctx, network, addr)
		}
		if strings.EqualFold(host, "localhost") {
			return base.DialContext(ctx, network, addr)
		}

		netProbeMu.RLock()
		lookupIP := systemLookupIPFn
		tsDNS := tailscaleDNSServer
		etDNS := easyTierDNSServer
		netProbeMu.RUnlock()

		cfg := dialer.Config{
			Base:             base,
			HubDNSAddr:       activeOverlayHubDNS(),
			TailscaleDNSAddr: tsDNS,
			EasyTierDNSAddr:  etDNS,
			SystemLookupIP:   lookupIP,
		}
		if match, ok := matchActiveOverlayDial(host); ok {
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
}
