package peer

import (
	"context"
	"encoding/hex"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/YuanZhe-99/MyGo-Network/bridge"
	"github.com/YuanZhe-99/MyGo-Network/netaddr"
	"github.com/YuanZhe-99/MyGo-Network/nodeid"
	"github.com/YuanZhe-99/MyGo-Network/peerdisc"
)

// ResolveTargetAddrs projects scoped pairing candidates for address-only callers.
func (m *NetworkManager) ResolveTargetAddrs(ctx context.Context, target nodeid.NodeID, fallbackPort uint16) []string {
	var addrs []string
	for _, ep := range m.ResolveTargetEndpoints(ctx, target, fallbackPort) {
		addrs = append(addrs, ep.Addr)
	}
	return storage.MergePeerAddresses(addrs)
}

// ResolveTargetEndpoints resolves a pairing target and preserves the shared network on each path.
func (m *NetworkManager) ResolveTargetEndpoints(ctx context.Context, target nodeid.NodeID, fallbackPort uint16) []storage.PeerEndpoint {
	return m.resolveEndpoints(ctx, target, "", fallbackPort, nil, true)
}

// ResolvePeerEndpoints returns paired candidates from all channels. A nil context is passive.
// Authenticate every candidate against the original pairing pin before persisting success.
func (m *NetworkManager) ResolvePeerEndpoints(ctx context.Context, mygoNodeID, certSHA256 string, fallbackPort uint16) []storage.PeerEndpoint {
	id, _ := nodeid.Parse(identity.NormalizeMyGoNodeID(mygoNodeID))
	return m.resolveEndpoints(ctx, id, certSHA256, fallbackPort, nil, false)
}

// ResolveAfterFailure shares targeted recovery across paired callers on the same route generation.
// An empty failed set means all previously saved addresses were withdrawn.
func (m *NetworkManager) ResolveAfterFailure(ctx context.Context, mygoNodeID, certSHA256 string, failed []storage.PeerEndpoint) []storage.PeerEndpoint {
	return m.resolveAfterFailure(ctx, newRecoveryKey(routeGeneration(m), mygoNodeID, certSHA256), failed)
}

// resolveAfterFailure keeps an old request from initiating discovery on a replacement route.
func (m *NetworkManager) resolveAfterFailure(ctx context.Context, key recoveryKey, failed []storage.PeerEndpoint) []storage.PeerEndpoint {
	if key.generation == nil || key.generation != routeGeneration(m) || !m.allowActive() {
		return nil
	}
	paths := m.recoverPaths(ctx, key, failed, func(job context.Context, prior []storage.PeerEndpoint) []storage.PeerEndpoint {
		if job.Err() != nil || key.generation != routeGeneration(m) || !m.allowActive() {
			return nil
		}
		if len(prior) == 0 {
			if passive := m.resolveEndpoints(nil, key.device, key.pin, 0, nil, false); len(passive) > 0 {
				return passive
			}
		}
		return m.resolveEndpoints(job, key.device, key.pin, 0, prior, false)
	})
	if key.generation != routeGeneration(m) || !m.allowActive() {
		return nil
	}
	return paths
}

// failedPaths maps shared identities back to the current local path keys used by peerdisc.
func failedPaths(in peerdisc.Input, failed []storage.PeerEndpoint) []peerdisc.ResolvedEndpoint {
	var paths []peerdisc.ResolvedEndpoint
	for _, ep := range failed {
		add := func(ch peerdisc.Channel, id, public string) {
			if public == ep.NetworkID {
				paths = append(paths, peerdisc.ResolvedEndpoint{Addr: ep.Addr, Channel: ch, NetworkID: id, PublicNetID: public})
			}
		}
		before := len(paths)
		if in.HubStatus != nil {
			for _, n := range in.HubStatus.Networks {
				add(peerdisc.ChannelBridge, n.ID, n.PublicNetID)
			}
		}
		host, _, _ := net.SplitHostPort(ep.Addr)
		for _, p := range in.StandalonePeers {
			if p.IPv4 == host {
				add(peerdisc.ChannelStandalone, p.NetworkID, p.PublicNetID)
			}
		}
		if ep.NetworkID == "" {
			add(peerdisc.ChannelBridge, "", "")
			add(peerdisc.ChannelLAN, peerdisc.LANNetworkID, "")
		}
		if len(paths) == before {
			paths = append(paths, peerdisc.ResolvedEndpoint{Addr: ep.Addr, PublicNetID: ep.NetworkID})
		}
	}
	return paths
}

// matchesMeshService recognizes the configured name and its wire-format abbreviation.
func (m *NetworkManager) matchesMeshService(service string) bool {
	name := strings.TrimSpace(m.cfg.ServiceName)
	return service != "" && (strings.EqualFold(service, name) || strings.EqualFold(service, peerdisc.FormatMeshHostname(name, "", 0)))
}

// discoveryBridgeRecords removes conflicting registrations before cache lookup or probing.
// Dropping the entire path when all registrations fail prevents hostname fallback.
func (m *NetworkManager) discoveryBridgeRecords(records []bridge.PeerRecord, pin string) []bridge.PeerRecord {
	paths := bridge.SplitPeerPaths(records)
	out := paths[:0]
	for _, p := range paths {
		host := strings.TrimSpace(p.Hostname)
		if host == "" {
			host = p.DisplayName
		}
		hi, parsed := peerdisc.ParseMeshHostname(host)
		device := p.NodeID
		if parsed {
			if !device.IsZero() && !hi.NodeID.IsZero() && hi.NodeID != device {
				continue
			}
			if device.IsZero() {
				device = hi.NodeID
			}
		}
		if len(p.Services) == 0 {
			if parsed && hi.Service != "" && !m.matchesMeshService(hi.Service) {
				continue
			}
		} else {
			var accepted []bridge.ServiceRegistration
			for _, s := range p.Services {
				if s.Port == 0 || !strings.EqualFold(strings.TrimSpace(s.Service), m.cfg.ServiceName) ||
					s.AppID != "" && s.AppID != m.cfg.AppID || !matchingDiscoveryIdentity(s.Meta, device, pin) {
					continue
				}
				accepted = append(accepted, s)
			}
			if len(accepted) == 0 {
				continue
			}
			p.Services = accepted
		}
		out = append(out, p)
	}
	return out
}

// legacyPort uses only a previously verified port on the same mesh for recovery.
func legacyPort(public string, failed []storage.PeerEndpoint) uint16 {
	var port uint16
	var latest int64
	for _, ep := range failed {
		if public == "" || ep.NetworkID != public || !ep.Reachable || ep.LastVerifiedAt <= latest {
			continue
		}
		_, raw, err := net.SplitHostPort(ep.Addr)
		if err != nil {
			continue
		}
		n, err := strconv.ParseUint(raw, 10, 16)
		if err == nil && n != 0 {
			port = uint16(n)
			latest = ep.LastVerifiedAt
		}
	}
	return port
}

// allowLoopbackEndpoint honors the LAN service's explicit fixture option only for LAN records.
func (m *NetworkManager) allowLoopbackEndpoint(ep peerdisc.ResolvedEndpoint) bool {
	if ep.Channel == peerdisc.ChannelLAN {
		lan := m.disc.LANService()
		return lan != nil && lan.AllowLoopback()
	}
	return ep.Channel == peerdisc.ChannelBridge && ep.Evidence == peerdisc.EvidenceNetwork
}

// resolveEndpoints applies one admission policy to passive, pairing and recovery requests.
func (m *NetworkManager) resolveEndpoints(ctx context.Context, target nodeid.NodeID, pin string, fallback uint16, failed []storage.PeerEndpoint, pair bool) []storage.PeerEndpoint {
	if target.IsZero() || pin != "" && !validCertificateHex(pin, 64) {
		return nil
	}
	m.mu.RLock()
	generation := m.routeCtx
	m.mu.RUnlock()
	in := m.peerDiscInputForPin(pin)
	in.PassiveOnly = in.PassiveOnly || ctx == nil
	in.AllowProbeSweep = pair && !in.PassiveOnly
	if ctx != nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		detach := context.AfterFunc(generation, cancel)
		defer detach()
	}
	if generation.Err() != nil {
		return nil
	}
	if fallback != 0 || len(failed) != 0 {
		for i, p := range in.StandalonePeers {
			if hi, ok := peerdisc.ParseMeshHostname(p.Hostname); ok && hi.NodeID == target && hi.Port == 0 && m.matchesMeshService(hi.Service) {
				port := legacyPort(p.PublicNetID, failed)
				if port == 0 {
					port = fallback
				}
				if port != 0 {
					in.StandalonePeers[i].Ports = []uint16{port}
				}
			}
		}
	}
	var resolved []peerdisc.ResolvedEndpoint
	if len(failed) > 0 {
		if in.PassiveOnly {
			return nil
		}
		resolved, _ = m.disc.ResolveAfterFailure(ctx, target, nil, in, failedPaths(in, failed))
	} else {
		// A bridge registration index cannot look up a peer whose only identity is
		// its mesh hostname. Use the live watch and probe cache before requesting
		// a refresh. The engine still enforces service, target and rejection rules.
		if !in.PassiveOnly && len(in.BridgePeers) > 0 {
			passive := in
			passive.PassiveOnly = true
			passive.AllowProbeSweep = false
			resolved, _ = m.disc.ResolveNodeID(nil, target, nil, passive)
		}
		if len(resolved) == 0 {
			resolved, _ = m.disc.ResolveNodeID(ctx, target, nil, in)
		}
	}
	if generation.Err() != nil || ctx != nil && ctx.Err() != nil {
		return nil
	}
	var out []storage.PeerEndpoint
	for _, r := range resolved {
		if r.Port == 0 || r.NodeID != target || !matchingDiscoveryIdentity(r.Meta, target, pin) {
			continue
		}
		addr := storage.NormalizePeerAddress(r.Addr)
		if addr == "" || netaddr.IsInvalidProxyOrReservedAddress(addr) || netaddr.IsBareOverlayZone(r.Host) {
			continue
		}
		if netaddr.IsLoopbackAddress(addr) && !m.allowLoopbackEndpoint(r) {
			continue
		}
		ep := storage.PeerEndpoint{Addr: addr, NetworkID: r.PublicNetID, Kind: storage.InferEndpointKind(addr), Source: storage.EndpointSourcePeerAuto, RTTMs: max(0, r.RTTMs)}
		switch r.Channel {
		case peerdisc.ChannelBridge:
			ep.Source = storage.EndpointSourceBridge
			if in.HubStatus != nil {
				for _, n := range in.HubStatus.Networks {
					if n.ID == r.NetworkID {
						ep.Kind = storage.NormalizeEndpointKind(n.Kind, addr)
						break
					}
				}
			}
		case peerdisc.ChannelStandalone:
			ep.Kind = storage.EndpointKindEasyTier
		case peerdisc.ChannelLAN:
			ep.Source = storage.EndpointSourceLANDiscovery
			ep.NetworkID = ""
		}
		tried := false
		for _, old := range failed {
			if strings.EqualFold(old.Addr, addr) && old.NetworkID == ep.NetworkID {
				tried = true
				break
			}
		}
		if !tried {
			out = append(out, ep)
		}
	}
	return storage.NormalizePeerEndpoints(out)
}

// matchingDiscoveryIdentity rejects invalid application IDs and contradictory device claims.
func matchingDiscoveryIdentity(meta map[string]string, target nodeid.NodeID, pin string) bool {
	if raw := strings.TrimSpace(meta["node_id"]); raw != "" && !identity.ValidID(raw) {
		return false
	}
	if raw := strings.TrimSpace(meta["mygo_node_id"]); raw != "" {
		id, err := nodeid.Parse(raw)
		if err != nil || id.IsZero() || !target.IsZero() && id != target {
			return false
		}
	}
	return matchingCertificate(meta, pin)
}

// validCertificateHex checks the exact wire length before decoding a fingerprint or prefix.
func validCertificateHex(value string, length int) bool {
	if len(value) != length {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}

// matchingCertificate rejects contradictory hints. Only the subsequent TLS handshake authenticates a peer.
func matchingCertificate(meta map[string]string, pin string) bool {
	full := strings.ToLower(meta["cert_sha256"])
	prefix := strings.ToLower(meta["cert_fp"])
	pin = strings.ToLower(pin)
	if full != "" && !validCertificateHex(full, 64) ||
		prefix != "" && !validCertificateHex(prefix, 16) ||
		pin != "" && !validCertificateHex(pin, 64) {
		return false
	}
	if full != "" && prefix != "" && !strings.HasPrefix(full, prefix) {
		return false
	}
	return pin == "" || (full == "" || full == pin) && (prefix == "" || strings.HasPrefix(pin, prefix))
}
