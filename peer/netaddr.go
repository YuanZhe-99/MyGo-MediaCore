package peer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

const (
	// TailscaleQuad100Addr is Tailscale's device-local MagicDNS resolver.
	TailscaleQuad100Addr = "100.100.100.100:53"
	// EasyTierMagicDNSAddr is EasyTier's default device-local MagicDNS resolver.
	EasyTierMagicDNSAddr = "100.100.100.101:53"

	maxAdvertisedEndpoints = 12
	localEndpointCacheTTL  = 2 * time.Minute
)

// ErrFakeIPBlocked reports that a peer hostname resolved exclusively to a
// proxy Fake-IP (198.18.0.0/15) and could not be resolved to a real endpoint.
var ErrFakeIPBlocked = errors.New("peer: address resolved only to proxy Fake-IP")

// AdvertisedEndpoint describes one connectable host:port advertised by a node,
// tagged with its network kind (manual, lan, mdns, tailscale, easytier, mesh,
// wan) and whether it came from explicit host configuration (Manual == true).
type AdvertisedEndpoint struct {
	Addr   string `json:"addr"`
	Kind   string `json:"kind"`
	Manual bool   `json:"manual,omitempty"`
}

// netInterfaceSnapshot is an immutable snapshot of one OS network interface
// used for deterministic cross-platform filtering and unit tests.
type netInterfaceSnapshot struct {
	Name      string
	Flags     net.Flags
	HasHWAddr bool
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

var (
	netProbeMu            sync.RWMutex
	tailscaleDNSServer    = TailscaleQuad100Addr
	easyTierDNSServer     = EasyTierMagicDNSAddr
	dnsOverrideActive     bool
	systemLookupIPFn      = defaultSystemLookupIP
	tailscaleCLIProbeFn   = probeTailscaleCLI
	easyTierCLIProbeFn    = probeEasyTierCLI
	localMDNSHostnameFn   = detectLocalMDNSHostname
	localInterfacesSnapFn = snapshotOSInterfaces

	localCacheMu        sync.Mutex
	localCacheKey       string
	localCacheAt        time.Time
	localCacheEndpoints []AdvertisedEndpoint
)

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
	localCacheMu.Lock()
	localCacheKey = ""
	localCacheAt = time.Time{}
	localCacheEndpoints = nil
	localCacheMu.Unlock()
}

func snapshotOSInterfaces() ([]netInterfaceSnapshot, error) {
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
				parts = append(parts, fmt.Sprintf("%s|%d|%s/%d", iface.Name, iface.Flags, v4.String(), ones))
			}
		}
	}
	sort.Strings(parts)
	return port + "::" + strings.Join(parts, ";")
}

func matchAdapterToken(lower, tok string) bool {
	if lower == tok {
		return true
	}
	if strings.HasPrefix(lower, tok) {
		rest := lower[len(tok):]
		if len(rest) > 0 && (rest[0] == '-' || rest[0] == '_' || rest[0] == ' ' || (rest[0] >= '0' && rest[0] <= '9')) {
			return true
		}
	}
	for _, sep := range []string{" ", "-", "_", "(", ")"} {
		if strings.Contains(lower, sep+tok+sep) || strings.HasSuffix(lower, sep+tok) {
			return true
		}
	}
	return false
}

// isProxyTUNName reports whether a lowercased OS interface name belongs to a
// local proxy TUN adapter (Clash, Mihomo, Surge, Sing-box, tun2socks, etc.).
func isProxyTUNName(lower string) bool {
	for _, sub := range []string{
		"mihomo", "clash", "sing-box", "singbox", "surge", "tun2socks",
		"nekoray", "nekobox", "v2ray", "xray", "hiddify", "karing",
		"flclash", "shadowrocket", "proxifier",
	} {
		if strings.Contains(lower, sub) {
			return true
		}
	}
	for _, tok := range []string{"meta", "loon", "stash"} {
		if matchAdapterToken(lower, tok) {
			return true
		}
	}
	return false
}

func isDockerBridgeName(lower string) bool {
	if !strings.HasPrefix(lower, "br-") || len(lower) < 15 {
		return false
	}
	hexPart := lower[3:]
	for i := 0; i < len(hexPart); i++ {
		c := hexPart[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func isMacOSVMBridge(lower string) bool {
	if !strings.HasPrefix(lower, "bridge") || len(lower) <= len("bridge") {
		return false
	}
	for i := len("bridge"); i < len(lower); i++ {
		if lower[i] < '0' || lower[i] > '9' {
			return false
		}
	}
	return true
}

// isLocalVirtualBridgeName reports whether a lowercased interface name belongs
// to a local-only container, VM host-only switch, or OS peer-to-peer link.
func isLocalVirtualBridgeName(lower string) bool {
	if isDockerBridgeName(lower) || isMacOSVMBridge(lower) {
		return true
	}
	for _, sub := range []string{
		"docker", "veth", "virbr", "podman", "flannel", "calico",
		"lxcbr", "lxdbr", "waydroid",
		"vethernet (default switch)", "vethernet (wsl",
		"vmware", "vmnet", "virtualbox", "vboxnet",
		"npcap loopback", "vmenet",
	} {
		if strings.Contains(lower, sub) {
			return true
		}
	}
	for _, prefix := range []string{"cni", "awdl", "llw", "anpi", "ap1", "wsl"} {
		if matchAdapterToken(lower, prefix) {
			return true
		}
	}
	return false
}

func knownMeshKindFromName(lower string) (string, bool) {
	if strings.Contains(lower, "tailscale") {
		return storage.EndpointKindTailscale, true
	}
	if strings.Contains(lower, "easytier") || strings.HasPrefix(lower, "et_") || strings.HasPrefix(lower, "et-") {
		return storage.EndpointKindEasyTier, true
	}
	if strings.Contains(lower, "wireguard") || strings.Contains(lower, "zerotier") || strings.Contains(lower, "netbird") ||
		lower == "wt0" || matchAdapterToken(lower, "wg") || strings.HasPrefix(lower, "zt") {
		return storage.EndpointKindMesh, true
	}
	return "", false
}

func isPointToPointTUN(iface netInterfaceSnapshot, lower string) bool {
	if iface.Flags&net.FlagPointToPoint != 0 && iface.Flags&net.FlagBroadcast == 0 && !iface.HasHWAddr {
		return true
	}
	return strings.HasPrefix(lower, "utun") || strings.HasPrefix(lower, "tun") || strings.Contains(lower, "wintun")
}

// classifyInterfaces filters out proxy TUN adapters, Fake-IP/reserved ranges,
// and local VM/container bridges while classifying valid LAN, mDNS, Tailscale,
// EasyTier, generic mesh, and WAN endpoints in deterministic priority order.
func classifyInterfaces(ifaces []netInterfaceSnapshot, port string, mesh MeshProbeResult) []AdvertisedEndpoint {
	type bucketItem struct {
		ep       AdvertisedEndpoint
		isDomain bool
	}
	var items []bucketItem
	seen := map[string]int{}
	add := func(ep AdvertisedEndpoint, isDomain bool) {
		norm := storage.NormalizePeerAddress(ep.Addr)
		if norm == "" || (!ep.Manual && storage.IsInvalidProxyOrReservedAddress(norm)) {
			return
		}
		ep.Addr = norm
		key := strings.ToLower(norm)
		if idx, ok := seen[key]; ok {
			prev := items[idx].ep
			if endpointAdvertiseRank(ep, isDomain) < endpointAdvertiseRank(prev, items[idx].isDomain) {
				items[idx] = bucketItem{ep: ep, isDomain: isDomain}
			}
			return
		}
		seen[key] = len(items)
		items = append(items, bucketItem{ep: ep, isDomain: isDomain})
	}

	for _, iface := range ifaces {
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
			continue
		}
		lower := strings.ToLower(strings.TrimSpace(iface.Name))
		if isProxyTUNName(lower) || isLocalVirtualBridgeName(lower) {
			continue
		}
		for _, ipNet := range iface.Addrs {
			ip := ipNet.IP.To4()
			if ip == nil || ip.IsLoopback() || storage.IsInvalidProxyOrReservedIP(ip) {
				continue
			}
			ipStr := ip.String()
			var kind string
			switch {
			case mesh.TailscaleIPs[ipStr]:
				kind = storage.EndpointKindTailscale
			case mesh.EasyTierIPs[ipStr]:
				kind = storage.EndpointKindEasyTier
			default:
				if mk, ok := knownMeshKindFromName(lower); ok {
					kind = mk
				} else if storage.IsCGNATIP(ip) {
					kind = storage.EndpointKindMesh
				} else if isPointToPointTUN(iface, lower) {
					ones, bits := ipNet.Mask.Size()
					// Drop tiny point-to-point proxy TUN links (e.g., Sing-box 172.19.0.1/30,
					// Hiddify 172.19.0.1/28, Clash /32) while preserving /24 mesh subnets
					// such as macOS utun EasyTier (10.126.126.x/24 or custom 192.168.x.x/24).
					if bits == 32 && ones >= 30 {
						continue
					}
					if bits == 32 && ones >= 28 && ip[0] == 172 && ip[1] == 19 {
						continue
					}
					kind = storage.EndpointKindMesh
				} else if ip.IsPrivate() {
					kind = storage.EndpointKindLAN
				} else {
					kind = storage.EndpointKindWAN
				}
			}
			add(AdvertisedEndpoint{
				Addr: net.JoinHostPort(ipStr, port),
				Kind: kind,
			}, false)
		}
	}

	if h := cleanDomainLabel(mesh.MDNSHostname); h != "" {
		add(AdvertisedEndpoint{
			Addr: net.JoinHostPort(h, port),
			Kind: storage.EndpointKindMDNS,
		}, true)
	}
	for _, d := range mesh.TailscaleDomains {
		if h := cleanDomainLabel(d); h != "" {
			add(AdvertisedEndpoint{
				Addr: net.JoinHostPort(h, port),
				Kind: storage.EndpointKindTailscale,
			}, true)
		}
	}
	for _, d := range mesh.EasyTierDomains {
		if h := cleanDomainLabel(d); h != "" {
			add(AdvertisedEndpoint{
				Addr: net.JoinHostPort(h, port),
				Kind: storage.EndpointKindEasyTier,
			}, true)
		}
	}

	sort.SliceStable(items, func(i, j int) bool {
		ri := endpointAdvertiseRank(items[i].ep, items[i].isDomain)
		rj := endpointAdvertiseRank(items[j].ep, items[j].isDomain)
		if ri != rj {
			return ri < rj
		}
		return strings.ToLower(items[i].ep.Addr) < strings.ToLower(items[j].ep.Addr)
	})
	if len(items) > maxAdvertisedEndpoints {
		items = items[:maxAdvertisedEndpoints]
	}
	out := make([]AdvertisedEndpoint, len(items))
	for i, it := range items {
		out[i] = it.ep
	}
	return out
}

func endpointAdvertiseRank(ep AdvertisedEndpoint, isDomain bool) int {
	if ep.Manual {
		return 0
	}
	switch ep.Kind {
	case storage.EndpointKindLAN:
		return 10
	case storage.EndpointKindMDNS:
		return 20
	case storage.EndpointKindTailscale:
		if isDomain {
			return 30
		}
		return 31
	case storage.EndpointKindEasyTier:
		if isDomain {
			return 40
		}
		return 41
	case storage.EndpointKindMesh:
		if isDomain {
			return 50
		}
		return 51
	case storage.EndpointKindWAN:
		return 60
	default:
		return 70
	}
}

func cleanDomainLabel(raw string) string {
	s := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(raw), "."))
	if s == "" || len(s) > 253 || net.ParseIP(s) != nil {
		return ""
	}
	s = strings.ToLower(s)
	if !strings.Contains(s, ".") {
		return ""
	}
	for _, r := range s {
		if !((r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '.') {
			return ""
		}
	}
	if strings.HasPrefix(s, ".") || strings.HasSuffix(s, ".") || strings.Contains(s, "..") {
		return ""
	}
	return s
}

func newDirectDNSResolver(dnsServer string) *net.Resolver {
	return &net.Resolver{
		PreferGo: true,
		Dial: func(ctx context.Context, network, _ string) (net.Conn, error) {
			d := &net.Dialer{Timeout: 300 * time.Millisecond}
			proto := "udp"
			if strings.HasPrefix(network, "tcp") {
				proto = "tcp"
			}
			return d.DialContext(ctx, proto, dnsServer)
		},
	}
}

// LookupPTRAt executes a bounded pure-Go reverse DNS (PTR) lookup against a
// specific local MagicDNS resolver (such as 100.100.100.100:53 or
// 100.100.100.101:53) without touching the system resolver or spawning a shell.
func LookupPTRAt(ctx context.Context, dnsServer, ip string) ([]string, error) {
	if strings.TrimSpace(dnsServer) == "" || net.ParseIP(strings.TrimSpace(ip)) == nil {
		return nil, errors.New("peer: invalid PTR lookup arguments")
	}
	lctx, cancel := context.WithTimeout(ctx, 350*time.Millisecond)
	defer cancel()
	names, err := newDirectDNSResolver(dnsServer).LookupAddr(lctx, ip)
	if err != nil {
		return nil, err
	}
	var clean []string
	seen := map[string]bool{}
	for _, n := range names {
		d := cleanDomainLabel(n)
		if d != "" && !seen[d] {
			seen[d] = true
			clean = append(clean, d)
		}
	}
	return clean, nil
}

// LookupHostAt resolves host directly against dnsServer (bypassing OS DNS and
// any local proxy Fake-IP hijack), filtering out Fake-IP results.
func LookupHostAt(ctx context.Context, dnsServer, host string) ([]net.IP, error) {
	if strings.TrimSpace(dnsServer) == "" || strings.TrimSpace(host) == "" {
		return nil, errors.New("peer: invalid direct host lookup arguments")
	}
	lctx, cancel := context.WithTimeout(ctx, 350*time.Millisecond)
	defer cancel()
	addrs, err := newDirectDNSResolver(dnsServer).LookupIPAddr(lctx, host)
	if err != nil {
		return nil, err
	}
	var out []net.IP
	for _, a := range addrs {
		if a.IP != nil && !storage.IsFakeIP(a.IP) && !storage.IsInvalidProxyOrReservedIP(a.IP) {
			out = append(out, a.IP)
		}
	}
	if len(out) == 0 {
		return nil, errors.New("peer: no valid IP returned by MagicDNS")
	}
	return out, nil
}

// detectAdvertiseEndpoints enumerates, filters, and caches this node's valid
// auto-discovered endpoints (LAN, verified mDNS .local, Tailscale, EasyTier,
// generic mesh, and WAN) for port.
func detectAdvertiseEndpoints(port string) []AdvertisedEndpoint {
	netProbeMu.RLock()
	snapFn := localInterfacesSnapFn
	netProbeMu.RUnlock()

	ifaces, err := snapFn()
	if err != nil {
		return nil
	}
	fp := interfaceFingerprint(ifaces, port)
	localCacheMu.Lock()
	if localCacheKey == fp && time.Since(localCacheAt) < localEndpointCacheTTL && localCacheEndpoints != nil {
		cp := append([]AdvertisedEndpoint(nil), localCacheEndpoints...)
		localCacheMu.Unlock()
		return cp
	}
	localCacheMu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 600*time.Millisecond)
	defer cancel()
	mesh := probeLocalMeshDomains(ctx, ifaces)
	eps := classifyInterfaces(ifaces, port, mesh)

	localCacheMu.Lock()
	localCacheKey = fp
	localCacheAt = time.Now()
	localCacheEndpoints = append([]AdvertisedEndpoint(nil), eps...)
	localCacheMu.Unlock()
	return eps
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
		if isProxyTUNName(lower) || isLocalVirtualBridgeName(lower) {
			continue
		}
		mk, hasMeshName := knownMeshKindFromName(lower)
		if mk == storage.EndpointKindTailscale {
			hasTailscaleHint = true
		}
		if mk == storage.EndpointKindEasyTier {
			hasEasyTierHint = true
		}
		p2p := isPointToPointTUN(iface, lower)
		if p2p {
			hasEasyTierHint = true
		}
		for _, ipNet := range iface.Addrs {
			ip := ipNet.IP.To4()
			if ip == nil || ip.IsLoopback() || storage.IsInvalidProxyOrReservedIP(ip) {
				continue
			}
			s := ip.String()
			if storage.IsCGNATIP(ip) {
				cgnatIPs = append(cgnatIPs, s)
				hasTailscaleHint = true
				virtualIPs = append(virtualIPs, s)
			} else if p2p || hasMeshName {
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

	// 1. Tailscale MagicDNS (Quad100 PTR -> CLI fallback).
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

	// 2. EasyTier MagicDNS (100.100.100.101 PTR -> easytier-cli fallback).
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

	// 3. Verified local mDNS (<hostname>.local resolves to a valid local LAN IP).
	if len(lanIPs) > 0 && mdnsHostFn != nil && lookupIP != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cand := cleanDomainLabel(mdnsHostFn(ctx))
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
				if v4 := ip.To4(); v4 != nil && !storage.IsFakeIP(v4) && lanIPs[v4.String()] {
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

func detectLocalMDNSHostname(ctx context.Context) string {
	if runtime.GOOS == "android" || runtime.GOOS == "ios" {
		return ""
	}
	var host string
	if runtime.GOOS == "darwin" {
		cctx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
		cmd := exec.CommandContext(cctx, "scutil", "--get", "LocalHostName")
		if out, err := cmd.Output(); err == nil {
			host = strings.TrimSpace(string(out))
		}
		cancel()
	}
	if host == "" {
		if h, err := os.Hostname(); err == nil {
			host = strings.TrimSpace(h)
		}
	}
	if dot := strings.IndexByte(host, '.'); dot > 0 {
		host = host[:dot]
	}
	host = strings.ToLower(strings.TrimSpace(host))
	if host == "" || host == "localhost" || len(host) > 63 {
		return ""
	}
	for _, r := range host {
		if !((r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-') {
			return ""
		}
	}
	return host + ".local"
}

func probeTailscaleCLI(ctx context.Context) (string, []string) {
	if runtime.GOOS == "android" || runtime.GOOS == "ios" {
		return "", nil
	}
	bin := findOptionalBinary("tailscale", []string{
		"/Applications/Tailscale.app/Contents/MacOS/Tailscale",
		"/usr/local/bin/tailscale",
		"/opt/homebrew/bin/tailscale",
		`C:\Program Files\Tailscale\tailscale.exe`,
	})
	if bin == "" {
		return "", nil
	}
	cctx, cancel := context.WithTimeout(ctx, 450*time.Millisecond)
	defer cancel()
	cmd := exec.CommandContext(cctx, bin, "status", "--json")
	hideCmdWindow(cmd)
	out, err := cmd.Output()
	if err != nil || len(out) == 0 {
		return "", nil
	}
	var status struct {
		Self struct {
			DNSName      string   `json:"DNSName"`
			TailscaleIPs []string `json:"TailscaleIPs"`
		} `json:"Self"`
	}
	if json.Unmarshal(out, &status) != nil {
		return "", nil
	}
	var ips []string
	for _, raw := range status.Self.TailscaleIPs {
		if ip := net.ParseIP(strings.TrimSpace(raw)); ip != nil {
			if v4 := ip.To4(); v4 != nil && !storage.IsInvalidProxyOrReservedIP(v4) {
				ips = append(ips, v4.String())
			}
		}
	}
	return cleanDomainLabel(status.Self.DNSName), ips
}

func probeEasyTierCLI(ctx context.Context) (string, []string) {
	if runtime.GOOS == "android" || runtime.GOOS == "ios" {
		return "", nil
	}
	bin := findOptionalBinary("easytier-cli", []string{
		"/usr/local/bin/easytier-cli",
		"/opt/homebrew/bin/easytier-cli",
	})
	if bin == "" {
		return "", nil
	}
	cctx, cancel := context.WithTimeout(ctx, 450*time.Millisecond)
	defer cancel()
	cmd := exec.CommandContext(cctx, bin, "-o", "json", "node")
	hideCmdWindow(cmd)
	out, err := cmd.Output()
	if err != nil || len(out) == 0 {
		return "", nil
	}
	var raw map[string]any
	if json.Unmarshal(out, &raw) != nil {
		return "", nil
	}
	var ips []string
	if v, ok := raw["ipv4_addr"].(string); ok {
		ipPart := strings.TrimSpace(v)
		if slash := strings.IndexByte(ipPart, '/'); slash >= 0 {
			ipPart = ipPart[:slash]
		}
		if ip := net.ParseIP(ipPart); ip != nil {
			if v4 := ip.To4(); v4 != nil && !storage.IsInvalidProxyOrReservedIP(v4) {
				ips = append(ips, v4.String())
			}
		}
	}
	host := ""
	if h, ok := raw["hostname"].(string); ok {
		host = sanitizeEasyTierHostname(h)
	}
	if host == "" {
		return "", ips
	}
	zone := "et.net"
	if z, ok := raw["tld_dns_zone"].(string); ok {
		if cz := cleanDomainLabel("x." + strings.TrimPrefix(strings.TrimSuffix(strings.TrimSpace(z), "."), ".")); cz != "" {
			zone = strings.TrimPrefix(cz, "x.")
		}
	}
	return cleanDomainLabel(host + "." + zone), ips
}

func sanitizeEasyTierHostname(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		return ""
	}
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' {
			b.WriteRune(r)
		} else if r == '_' || r == ' ' {
			b.WriteByte('-')
		}
	}
	return strings.Trim(b.String(), "-")
}

func findOptionalBinary(name string, extraPaths []string) string {
	if p, err := exec.LookPath(name); err == nil && p != "" {
		return p
	}
	for _, cand := range extraPaths {
		if cand == "" {
			continue
		}
		if info, err := os.Stat(filepath.Clean(cand)); err == nil && !info.IsDir() {
			return filepath.Clean(cand)
		}
	}
	return ""
}

// localNonLoopbackIPSet returns all non-loopback IPv4/IPv6 addresses assigned
// to this host's active interfaces so incoming remote endpoints that collide
// with this host's own interfaces are dropped immediately.
func localNonLoopbackIPSet() map[string]bool {
	netProbeMu.RLock()
	snapFn := localInterfacesSnapFn
	netProbeMu.RUnlock()
	ifaces, err := snapFn()
	if err != nil {
		return nil
	}
	out := map[string]bool{}
	for _, iface := range ifaces {
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
			continue
		}
		for _, n := range iface.Addrs {
			if n.IP == nil || n.IP.IsLoopback() || n.IP.IsUnspecified() {
				continue
			}
			if v4 := n.IP.To4(); v4 != nil {
				out[v4.String()] = true
			} else {
				out[n.IP.String()] = true
			}
		}
	}
	return out
}

// FilterRemoteEndpoints converts a peer's advertised endpoints into sanitized
// storage.PeerEndpoint entries, directly discarding proxy Fake-IP/reserved
// addresses, non-loopback self-IP collisions, and remote loopback entries
// (unless allowLoopback is true for same-host testing).
func FilterRemoteEndpoints(in []AdvertisedEndpoint, allowLoopback bool) []storage.PeerEndpoint {
	localIPs := localNonLoopbackIPSet()
	return filterRemoteEndpointsWithLocalIPs(in, allowLoopback, localIPs)
}

func filterRemoteEndpointsWithLocalIPs(in []AdvertisedEndpoint, allowLoopback bool, localIPs map[string]bool) []storage.PeerEndpoint {
	out := make([]storage.PeerEndpoint, 0, len(in))
	for _, ae := range in {
		norm := storage.NormalizePeerAddress(ae.Addr)
		if norm == "" || storage.IsInvalidProxyOrReservedAddress(norm) {
			continue
		}
		host, _, err := net.SplitHostPort(norm)
		if err != nil || host == "" {
			continue
		}
		src := storage.EndpointSourcePeerAuto
		if ae.Manual {
			src = storage.EndpointSourcePeerManual
		}
		if !ae.Manual {
			if !allowLoopback && storage.IsLoopbackPeerAddress(norm) {
				continue
			}
			if ip := net.ParseIP(host); ip != nil {
				key := ip.String()
				if v4 := ip.To4(); v4 != nil {
					key = v4.String()
				}
				if localIPs[key] {
					continue
				}
			}
		}
		kind := storage.NormalizeEndpointKind(ae.Kind, norm)
		if ae.Manual && kind == "" {
			kind = storage.EndpointKindManual
		}
		out = append(out, storage.PeerEndpoint{
			Addr:   norm,
			Kind:   kind,
			Source: src,
		})
	}
	return storage.NormalizePeerEndpoints(out)
}

// EnrichPeerEndpointsByLocalPTR checks this host's local Tailscale
// (100.100.100.100:53) and EasyTier (100.100.100.101:53) MagicDNS resolvers
// for reverse PTR names of remote peer IP endpoints, verifying forward A
// resolution matches the peer IP before appending local_ptr domain endpoints.
// Notes: Skips queries automatically when this host has no active overlay/TUN
// interfaces so machines without Tailscale or EasyTier pay zero DNS latency.
func EnrichPeerEndpointsByLocalPTR(ctx context.Context, eps []storage.PeerEndpoint) []storage.PeerEndpoint {
	if len(eps) == 0 {
		return nil
	}
	netProbeMu.RLock()
	tsDNS := tailscaleDNSServer
	etDNS := easyTierDNSServer
	snapFn := localInterfacesSnapFn
	override := dnsOverrideActive
	netProbeMu.RUnlock()

	hasTS, hasET := override, override
	if !override {
		if ifaces, err := snapFn(); err == nil {
			for _, iface := range ifaces {
				if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
					continue
				}
				lower := strings.ToLower(strings.TrimSpace(iface.Name))
				if isProxyTUNName(lower) || isLocalVirtualBridgeName(lower) {
					continue
				}
				mk, _ := knownMeshKindFromName(lower)
				if mk == storage.EndpointKindTailscale {
					hasTS = true
				}
				if mk == storage.EndpointKindEasyTier || isPointToPointTUN(iface, lower) {
					hasET = true
				}
				for _, ipNet := range iface.Addrs {
					if v4 := ipNet.IP.To4(); v4 != nil && storage.IsCGNATIP(v4) {
						hasTS = true
					}
				}
			}
		}
	}
	if !hasTS && !hasET {
		return eps
	}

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
		if v4 == nil || v4.IsLoopback() || storage.IsInvalidProxyOrReservedIP(v4) {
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

		if hasTS && storage.IsCGNATIP(v4) {
			if tryPTR(tsDNS, storage.EndpointKindTailscale, func(d string) bool { return strings.HasSuffix(d, ".ts.net") }) {
				continue
			}
		}
		if hasET && (v4.IsPrivate() || storage.IsCGNATIP(v4)) {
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

// peerDialContext returns a DialContext function that prevents connecting to
// proxy Fake-IP addresses (198.18.0.0/15) and transparently falls back to
// Tailscale (100.100.100.100:53) or EasyTier (100.100.100.101:53) direct DNS
// resolution whenever the system resolver fails or returns a Fake-IP for
// *.ts.net or *.et.net hostnames.
func peerDialContext(base *net.Dialer) func(ctx context.Context, network, addr string) (net.Conn, error) {
	if base == nil {
		base = &net.Dialer{Timeout: 8 * time.Second, KeepAlive: 30 * time.Second}
	}
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return base.DialContext(ctx, network, addr)
		}
		if ip := net.ParseIP(host); ip != nil {
			if storage.IsFakeIP(ip) {
				return nil, ErrFakeIPBlocked
			}
			return base.DialContext(ctx, network, addr)
		}

		netProbeMu.RLock()
		lookupIP := systemLookupIPFn
		tsDNS := tailscaleDNSServer
		etDNS := easyTierDNSServer
		netProbeMu.RUnlock()

		var realIPs []net.IP
		sawFake := false
		sysIPs, sysErr := lookupIP(ctx, host)
		for _, ip := range sysIPs {
			if storage.IsFakeIP(ip) {
				sawFake = true
				continue
			}
			if !storage.IsInvalidProxyOrReservedIP(ip) {
				realIPs = append(realIPs, ip)
			}
		}
		if len(realIPs) == 0 {
			lh := strings.ToLower(strings.TrimSuffix(host, "."))
			switch {
			case strings.HasSuffix(lh, ".ts.net"):
				if ips, err := LookupHostAt(ctx, tsDNS, lh); err == nil {
					realIPs = append(realIPs, ips...)
				}
			case strings.HasSuffix(lh, ".et.net"):
				if ips, err := LookupHostAt(ctx, etDNS, lh); err == nil {
					realIPs = append(realIPs, ips...)
				}
			}
		}
		if len(realIPs) == 0 {
			if sawFake {
				return nil, fmt.Errorf("%w: %s", ErrFakeIPBlocked, host)
			}
			if sysErr != nil {
				return nil, sysErr
			}
			return nil, fmt.Errorf("peer: cannot resolve host %s", host)
		}
		var lastErr error
		for _, ip := range realIPs {
			conn, derr := base.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
			if derr == nil {
				return conn, nil
			}
			lastErr = derr
		}
		return nil, lastErr
	}
}
