package peer

import (
	"context"
	"errors"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/YuanZhe-99/MyGo-Network/bridge"
	"github.com/YuanZhe-99/MyGo-Network/dialer"
	"github.com/YuanZhe-99/MyGo-Network/landisc"
	"github.com/YuanZhe-99/MyGo-Network/netaddr"
)

// peerRouteKey isolates request routing from unrelated transports.
type peerRouteKey struct{}

// peerRoute carries the originating manager and one path through HTTP dialing.
type peerRoute struct {
	manager  *NetworkManager
	endpoint storage.PeerEndpoint
}

// WithPeerEndpoint binds a request to its selected candidate. Use a separate connection pool per scope.
func WithPeerEndpoint(ctx context.Context, m *NetworkManager, ep storage.PeerEndpoint) context.Context {
	return context.WithValue(ctx, peerRouteKey{}, peerRoute{m, ep})
}

// DialEndpointContext dials one path using its shared network identifier.
func (m *NetworkManager) DialEndpointContext(ctx context.Context, network string, ep storage.PeerEndpoint) (net.Conn, error) {
	return m.dialEndpoint(ctx, network, ep, nil)
}

// DialContext preserves legacy address-only dialing on this manager.
func (m *NetworkManager) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	return m.DialEndpointContext(ctx, network, storage.PeerEndpoint{Addr: addr})
}

// scopedConn holds a standalone dependency until the stream is closed.
type scopedConn struct {
	net.Conn
	closeOnce func() error
}

// Close releases exactly once, including on an underlying close error.
func (c *scopedConn) Close() error { return c.closeOnce() }

// errLocalEvidence distinguishes a missing LAN record from a failed connection.
var errLocalEvidence = errors.New("peer: no current LAN service address")

// localServiceHost projects one unambiguous DNS-SD target from the current LAN lease set.
func localServiceHost(peers []landisc.Peer, app, service, host, port string) string {
	var selected string
	for _, p := range peers {
		if p.AppID != "" && p.AppID != app || !strings.EqualFold(p.Service, service) || strconv.Itoa(int(p.Port)) != port || !strings.EqualFold(strings.TrimSuffix(p.TargetHost, "."), host) {
			continue
		}
		ip := net.ParseIP(p.Host)
		if ip == nil || !ip.IsGlobalUnicast() || netaddr.IsInvalidProxyOrReservedIP(ip) || netaddr.IsCGNATIP(ip) {
			continue
		}
		if selected != "" && selected != ip.String() {
			return ""
		}
		selected = ip.String()
	}
	return selected
}

// dialEndpoint rejects stale routes and reserves the chosen process before opening its proxy.
func (m *NetworkManager) dialEndpoint(ctx context.Context, network string, ep storage.PeerEndpoint, base *net.Dialer) (net.Conn, error) {
	if ep.NetworkID != "" && (m == nil || netaddr.IsLoopbackAddress(ep.Addr)) {
		return nil, errors.New("peer: scoped network unavailable")
	}
	if m != nil && !m.allowActive() {
		return nil, net.ErrClosed
	}
	host, port, err := net.SplitHostPort(ep.Addr)
	if err != nil {
		return nil, err
	}
	// Stored automatic .local names must not trigger system DNS during routine work.
	name := strings.TrimSuffix(host, ".")
	if strings.HasSuffix(strings.ToLower(name), ".local") && ep.Source != "" && candidateTier(ep) == 3 {
		if m == nil || m.disc == nil || ep.NetworkID != "" || ep.Source == storage.EndpointSourceBridge {
			return nil, errLocalEvidence
		}
		lan := m.disc.LANService()
		if lan == nil || lan.IsSuspended() {
			return nil, errLocalEvidence
		}
		host = localServiceHost(lan.Peers(m.cfg.ServiceName), m.cfg.AppID, m.cfg.ServiceName, name, port)
		if host == "" {
			return nil, errLocalEvidence
		}
		ep.Addr = net.JoinHostPort(host, port)
		ep.Source = storage.EndpointSourceLANDiscovery
	}
	if base == nil {
		base = &net.Dialer{Timeout: 8 * time.Second, KeepAlive: 30 * time.Second}
	}
	if ip := net.ParseIP(host); ip != nil && netaddr.IsInvalidProxyOrReservedIP(ip) {
		return nil, ErrFakeIPBlocked
	}
	if ip := net.ParseIP(host); ip.IsLoopback() || strings.EqualFold(host, "localhost") {
		return base.DialContext(ctx, network, ep.Addr)
	}
	netProbeMu.RLock()
	cfg := dialer.Config{Base: base, SystemLookupIP: systemLookupIPFn, TailscaleDNSAddr: tailscaleDNSServer, EasyTierDNSAddr: easyTierDNSServer}
	netProbeMu.RUnlock()
	var match overlayDialMatch
	if m != nil {
		match, _ = m.selectRoute(host, ep.NetworkID, ep.Source)
		if match.err != nil {
			return nil, match.err
		}
	}
	if match.generation != nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithCancel(ctx)
		defer cancel()
		detach := context.AfterFunc(match.generation, cancel)
		defer detach()
		if match.generation.Err() != nil {
			return nil, context.Canceled
		}
	}
	var release func()
	if match.runner != nil {
		release = m.owner.Acquire(match.runner.instance)
		if release == nil {
			return nil, net.ErrClosed
		}
	}
	cfg.ForceProxy = match.forceProxy
	cfg.OpenProxyConn = match.opener
	cfg.HubDNSAddr = match.hubDNSAddr
	if match.resolvedIP != "" {
		ep.Addr = net.JoinHostPort(match.resolvedIP, port)
	} else if match.hubDNSAddr != "" && net.ParseIP(host) == nil {
		cfg.SystemLookupIP = func(ctx context.Context, name string) ([]net.IP, error) {
			return netaddr.LookupHostAt(ctx, match.hubDNSAddr, name)
		}
	}
	c, err := dialer.New(cfg).DialContext(ctx, network, ep.Addr)
	if err == nil && match.runner != nil {
		// A sibling profile can retire during the handshake. Only the selected
		// process and its current hostname mapping determine this stream's owner.
		current, ok := m.selectRoute(host, ep.NetworkID, ep.Source)
		if !ok || current.runner != match.runner || current.resolvedIP != match.resolvedIP || !m.allowActive() {
			_ = c.Close()
			err = context.Canceled
		}
	}
	if err == nil && match.generation != nil && match.generation.Err() != nil {
		_ = c.Close()
		err = context.Canceled
	}
	if err != nil {
		if release != nil {
			release()
		}
		return nil, err
	}
	if release == nil {
		return c, nil
	}
	return &scopedConn{c, sync.OnceValue(func() error { defer release(); return c.Close() })}, nil
}

// matchOverlayDial selects a legacy route only when the match is unambiguous.
func (m *NetworkManager) matchOverlayDial(host string) (overlayDialMatch, bool) {
	return m.selectRoute(host, "", "")
}

// selectRoute prefers a shared network and exact peer evidence over unscoped overlay heuristics.
func (m *NetworkManager) selectRoute(host, scope, source string) (overlayDialMatch, bool) {
	host = strings.ToLower(strings.TrimSuffix(strings.TrimSpace(host), "."))
	scope = strings.TrimSpace(scope)
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed || m.suspended {
		return overlayDialMatch{err: net.ErrClosed}, false
	}
	if source == storage.EndpointSourceLANDiscovery && scope == "" {
		return overlayDialMatch{generation: m.routeCtx}, false
	}
	var candidates []overlayDialMatch
	for _, r := range m.runners {
		if source == storage.EndpointSourceBridge {
			continue
		}
		if !m.availableLocked(r) || scope != "" && scope != r.instance.PublicNetID {
			continue
		}
		snap := r.Snapshot()
		if snap.State != "running" || snap.Socks5Addr == "" {
			continue
		}
		ip, exact := matchStandaloneExactHost(host, snap)
		if !exact && (scope == "" || net.ParseIP(host) == nil) {
			continue
		}
		candidates = append(candidates, overlayDialMatch{runner: r, generation: r.lifetime, opener: dialer.TCPProxyOpener(snap.Socks5Addr, nil), forceProxy: true, resolvedIP: ip})
	}
	if len(candidates) > 1 {
		return overlayDialMatch{err: errors.New("peer: ambiguous standalone route")}, false
	}
	if len(candidates) == 1 {
		return candidates[0], true
	}
	st := m.bridgeStatus
	if m.useAppAssistant && m.bridgeConnected && st != nil && (m.foreground || m.activeTransfers > 0) {
		matched := scope == "" && matchesAssistantOverlayHost(host, st, m.bridgePeers)
		localID := ""
		if source == storage.EndpointSourceBridge && scope == "" {
			// A saved bridge address can outlive its network. Require current path evidence
			// even when the replacement hub now has only one connected network.
			for _, p := range bridge.SplitPeerPaths(m.bridgePeers) {
				if !peerOwnsHost(host, p) {
					continue
				}
				if len(p.NetworkIDs) != 1 || p.NetworkIDs[0] == "" || localID != "" && localID != p.NetworkIDs[0] {
					return overlayDialMatch{err: bridge.ErrUnavailable}, false
				}
				localID = p.NetworkIDs[0]
			}
			if localID == "" {
				return overlayDialMatch{err: bridge.ErrUnavailable}, false
			}
			matched = true
		}
		for _, n := range st.Networks {
			if !n.Connected {
				continue
			}
			if scope != "" && n.PublicNetID == scope {
				if localID != "" || n.ID == "" {
					return overlayDialMatch{err: errors.New("peer: ambiguous assistant route")}, false
				}
				localID = n.ID
				matched = true
			}
			if scope == "" {
				for _, name := range []string{n.MagicDNSDomain, n.ScopedDomain} {
					if _, zone, ok := strings.Cut(strings.TrimSuffix(strings.ToLower(name), "."), "."); ok && strings.Contains(zone, ".") && strings.HasSuffix(host, "."+zone) {
						matched = true
					}
				}
			}
		}
		if matched {
			proxyScope, err := bridge.ProxyScope(*st, localID, host, m.bridgePeers)
			if err != nil {
				return overlayDialMatch{err: err}, false
			}
			if proxyScope != "" {
				return overlayDialMatch{generation: m.routeCtx, forceProxy: true, opener: func(ctx context.Context) (net.Conn, error) { return m.client.OpenSOCKS5ForNetwork(ctx, proxyScope) }}, true
			}
			route := overlayDialMatch{generation: m.routeCtx, hubDNSAddr: st.DNSAddr, forceProxy: dialer.RequiresProxy(*st)}
			if route.forceProxy {
				route.opener = m.client.OpenSOCKS5
				if st.Dataplane == bridge.DataplaneUserspaceSOCKS5 && st.Socks5Addr != "" {
					if h, _, err := net.SplitHostPort(st.Socks5Addr); err == nil && net.ParseIP(h).IsLoopback() {
						fallback := dialer.TCPProxyOpener(st.Socks5Addr, nil)
						route.opener = func(ctx context.Context) (net.Conn, error) {
							if c, err := m.client.OpenSOCKS5(ctx); err == nil {
								return c, nil
							}
							return fallback(ctx)
						}
					}
				}
			}
			return route, true
		}
	}
	if scope != "" || source == storage.EndpointSourceBridge {
		return overlayDialMatch{err: errors.New("peer: network path unavailable")}, false
	}
	return overlayDialMatch{generation: m.routeCtx}, false
}

// peerOwnsHost checks a single projected path without inferring ownership from a prefix.
func peerOwnsHost(host string, p bridge.PeerRecord) bool {
	if host != "" && strings.EqualFold(strings.TrimSuffix(strings.TrimSpace(p.ScopedDomain), "."), host) {
		return true
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return false
	}
	for _, addrs := range [][]string{p.IPv4s, p.IPv6s} {
		for _, addr := range addrs {
			if ip.Equal(net.ParseIP(strings.TrimSpace(addr))) {
				return true
			}
		}
	}
	return false
}

// matchesAssistantOverlayHost recognizes unscoped legacy overlay addresses.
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
	for _, p := range bridge.SplitPeerPaths(peers) {
		if peerOwnsHost(lowerHost, p) {
			return true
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

// matchStandaloneExactHost matches concrete peer addresses in the observed DNS zone.
func matchStandaloneExactHost(lowerHost string, snap standaloneSnapshot) (string, bool) {
	zone := "et.net"
	if _, z, ok := strings.Cut(snap.VirtualDomain, "."); ok && z != "" {
		zone = strings.ToLower(z)
	}
	if strings.HasSuffix(lowerHost, "."+zone) {
		label := strings.TrimSuffix(lowerHost, "."+zone)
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
	return "", false
}
