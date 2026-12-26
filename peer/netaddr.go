package peer

import (
	"context"
	"errors"
	"net"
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

// MeshProbeResult carries verified local overlay and mDNS domain discoveries.
type MeshProbeResult netaddr.MeshProbeResult

// overlayDialMatch binds proxy selection and DNS to the same manager generation.
type overlayDialMatch struct {
	generation context.Context
	runner     *standaloneRunner
	err        error
	opener     dialer.ProxyConnOpener
	hubDNSAddr string
	resolvedIP string
	forceProxy bool
}

var (
	netProbeMu         sync.RWMutex
	tailscaleDNSServer = TailscaleQuad100Addr
	easyTierDNSServer  = EasyTierMagicDNSAddr
	systemLookupIPFn   = netaddr.LookupSystemIP

	overlayRoutersMu sync.RWMutex
	overlayRouters   []*NetworkManager
)

// registerOverlayMatcher registers a started manager for unscoped compatibility calls.
func registerOverlayMatcher(m *NetworkManager) {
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

// unregisterOverlayMatcher withdraws the exact owner before waiting for shutdown.
func unregisterOverlayMatcher(m *NetworkManager) {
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

// onlyNetworkManager restricts legacy implicit routing to a single active owner.
func onlyNetworkManager() *NetworkManager {
	overlayRoutersMu.RLock()
	defer overlayRoutersMu.RUnlock()
	if len(overlayRouters) == 1 {
		return overlayRouters[0]
	}
	return nil
}

// InvalidateLocalEndpointCache revokes both system lookups and generation-bound probes on link changes.
func InvalidateLocalEndpointCache() {
	netaddr.InvalidateLocalCache()
	overlayRoutersMu.RLock()
	list := append([]*NetworkManager(nil), overlayRouters...)
	overlayRoutersMu.RUnlock()
	for _, m := range list {
		m.InvalidateDiscovery()
	}
}

// fromNetAddrAdvertised preserves the advertised network scope.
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

// toNetAddrAdvertised passes wire evidence to the shared validator.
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

// toNetAddrEndpoints projects stored paths for explicit diagnostics.
func toNetAddrEndpoints(in []storage.PeerEndpoint) []netaddr.Endpoint {
	if len(in) == 0 {
		return nil
	}
	out := make([]netaddr.Endpoint, 0, len(in))
	for _, ep := range in {
		out = append(out, netaddr.Endpoint{
			Addr: ep.Addr, NetworkID: ep.NetworkID,
			Kind:           ep.Kind,
			Source:         ep.Source,
			Reachable:      ep.Reachable,
			RTTMs:          ep.RTTMs,
			LastVerifiedAt: ep.LastVerifiedAt,
		})
	}
	return out
}

// fromNetAddrEndpoints normalizes validated paths for storage.
func fromNetAddrEndpoints(in []netaddr.Endpoint) []storage.PeerEndpoint {
	if len(in) == 0 {
		return nil
	}
	out := make([]storage.PeerEndpoint, 0, len(in))
	for _, ep := range in {
		out = append(out, storage.PeerEndpoint{
			Addr: ep.Addr, NetworkID: ep.NetworkID,
			Kind:           ep.Kind,
			Source:         ep.Source,
			Reachable:      ep.Reachable,
			RTTMs:          ep.RTTMs,
			LastVerifiedAt: ep.LastVerifiedAt,
		})
	}
	return storage.NormalizePeerEndpoints(out)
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

// detectAdvertiseEndpointsWithBridge projects interface and bridge snapshots without probing names.
func detectAdvertiseEndpointsWithBridge(port string, hub *bridge.Status) []AdvertisedEndpoint {
	if hub != nil {
		st := *hub
		st.Networks = append([]bridge.NetworkStatus(nil), hub.Networks...)
		for i := range st.Networks {
			st.Networks[i].ID = st.Networks[i].PublicNetID
		}
		hub = &st
	}
	ctx, cancel := context.WithTimeout(context.Background(), 700*time.Millisecond)
	defer cancel()
	return fromNetAddrAdvertised(netaddr.DetectLocalEndpoints(ctx, port, hub))
}

// FilterRemoteEndpoints applies shared address and loopback validation.
func FilterRemoteEndpoints(in []AdvertisedEndpoint, allowLoopback bool) []storage.PeerEndpoint {
	filtered := netaddr.FilterRemoteEndpoints(toNetAddrAdvertised(in), netaddr.FilterOptions{
		AllowLoopback: allowLoopback,
		DefaultPort:   storage.DefaultPeerPort,
	})
	return fromNetAddrEndpoints(filtered)
}

// EnrichPeerEndpointsByLocalPTR runs an explicit, forward-confirmed diagnostic only.
func EnrichPeerEndpointsByLocalPTR(ctx context.Context, eps []storage.PeerEndpoint) []storage.PeerEndpoint {
	if ctx == nil || len(eps) == 0 {
		return eps
	}
	var dns []string
	if m := onlyNetworkManager(); m != nil {
		if !m.allowActive() {
			return eps
		}
		if st := m.BridgeStatus(); st != nil && st.DNSAddr != "" {
			dns = append(dns, st.DNSAddr)
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return fromNetAddrEndpoints(netaddr.EnrichEndpointsByLocalPTR(ctx, toNetAddrEndpoints(eps), dns...))
}

// peerDialContext preserves legacy address-only calls and honors an explicit manager and network scope.
func peerDialContext(base *net.Dialer) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		route, _ := ctx.Value(peerRouteKey{}).(peerRoute)
		m := route.manager
		if m == nil {
			m = onlyNetworkManager()
		}
		if m == nil && route.endpoint.NetworkID != "" {
			return nil, errors.New("peer: scoped network unavailable")
		}
		ep := route.endpoint
		ep.Addr = addr
		return m.dialEndpoint(ctx, network, ep, base)
	}
}
