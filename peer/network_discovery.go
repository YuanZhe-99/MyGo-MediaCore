package peer

import (
	"context"
	"maps"
	"net"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/YuanZhe-99/MyGo-Network/bridge"
	"github.com/YuanZhe-99/MyGo-Network/landisc"
	"github.com/YuanZhe-99/MyGo-Network/nodeid"
	"github.com/YuanZhe-99/MyGo-Network/peerdisc"
)

// nowTime reads the configured observation clock.
func (m *NetworkManager) nowTime() time.Time {
	if m.cfg.Now != nil {
		return m.cfg.Now()
	}
	return time.Now()
}

// assistantNetworkDisplayName labels a network using its current kind.
func assistantNetworkDisplayName(st *bridge.Status, netIDs []string) string {
	if st != nil {
		for _, nid := range netIDs {
			for _, n := range st.Networks {
				if n.ID != nid {
					continue
				}
				switch strings.ToLower(strings.TrimSpace(n.Kind)) {
				case "tailscale":
					return "EasyTier MyGo · Tailscale"
				case "easytier":
					return "EasyTier MyGo · EasyTier"
				default:
					if strings.TrimSpace(n.Name) != "" {
						return "EasyTier MyGo · " + strings.TrimSpace(n.Name)
					}
				}
			}
		}
	}
	return "EasyTier MyGo"
}

// peerDiscInput takes a passive snapshot and supplies explicit activity permissions.
func (m *NetworkManager) peerDiscInput() peerdisc.Input {
	return m.peerDiscInputForPin("")
}

// peerDiscInputForPin scopes cached registrations to a paired certificate when known.
func (m *NetworkManager) peerDiscInputForPin(pin string) peerdisc.Input {
	m.mu.RLock()
	useAssistant := m.useAppAssistant && !m.closed && !m.suspended && m.started
	passive := m.closed || m.suspended || !m.started || (!m.foreground && m.activeTransfers == 0)
	connected := m.bridgeConnected
	st := m.bridgeStatus
	bridgePeers := append([]bridge.PeerRecord(nil), m.bridgePeers...)
	runners := make([]*standaloneRunner, 0, len(m.runners))
	for _, r := range m.runners {
		if m.availableLocked(r) {
			runners = append(runners, r)
		}
	}
	m.mu.RUnlock()

	in := peerdisc.Input{DisableBridge: !useAssistant, PassiveOnly: passive}
	if useAssistant && connected && st != nil {
		in.HubStatus = st
		in.BridgePeers = m.discoveryBridgeRecords(bridgePeers, pin)
	}
	for _, r := range runners {
		snap := r.Snapshot()
		if snap.State != "running" {
			continue
		}
		netName := strings.TrimSpace(r.prof.Name)
		if netName == "" {
			netName = "EasyTier"
		}
		for _, p := range snap.Peers {
			if p.IPv4 == "" || p.IPv4 == snap.VirtualIPv4 {
				continue
			}
			in.StandalonePeers = append(in.StandalonePeers, peerdisc.StandalonePeer{
				NetworkID:   r.profileID,
				NetworkName: netName,
				PublicNetID: r.instance.PublicNetID,
				Hostname:    p.Hostname,
				IPv4:        p.IPv4,
			})
		}
	}
	slices.SortFunc(in.StandalonePeers, func(a, b peerdisc.StandalonePeer) int {
		if a.NetworkID != b.NetworkID {
			return strings.Compare(a.NetworkID, b.NetworkID)
		}
		if a.IPv4 != b.IPv4 {
			return strings.Compare(a.IPv4, b.IPv4)
		}
		return strings.Compare(a.Hostname, b.Hostname)
	})
	return in
}

// probeDiscoverForPeerDisc projects a certificate-bound discovery response without authenticating future sessions.
func (m *NetworkManager) probeDiscoverForPeerDisc(
	ctx context.Context,
	dial func(context.Context, string, string) (net.Conn, error),
	addr string,
) (peerdisc.ProbedIdentity, error) {
	info, err := ProbeDiscover(ctx, dial, addr)
	if err != nil {
		return peerdisc.ProbedIdentity{}, err
	}
	var nid nodeid.NodeID
	if info.MyGoNodeID != "" {
		nid, _ = nodeid.Parse(info.MyGoNodeID)
	}
	meta := map[string]string{
		"protocol":     strconv.Itoa(info.ProtocolVersion),
		"display_name": info.DisplayName,
		"platform":     info.Platform,
	}
	if identity.ValidID(string(info.NodeID)) {
		meta["node_id"] = string(info.NodeID)
	}
	if info.MyGoNodeID != "" {
		meta["mygo_node_id"] = info.MyGoNodeID
	}
	if info.CertSHA256 != "" {
		meta["cert_sha256"] = info.CertSHA256
	}
	return peerdisc.ProbedIdentity{
		NodeID:      nid,
		DisplayName: info.DisplayName,
		Platform:    info.Platform,
		Service:     m.cfg.ServiceName,
		Meta:        meta,
	}, nil
}

// standaloneDialerForPeerDisc binds a probe to the originating profile.
func (m *NetworkManager) standaloneDialerForPeerDisc(networkID string) func(context.Context, string, string) (net.Conn, error) {
	m.mu.RLock()
	r := m.runners[networkID]
	m.mu.RUnlock()
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		if r == nil || !m.allowActive() {
			return nil, net.ErrClosed
		}
		return m.DialEndpointContext(ctx, network, storage.PeerEndpoint{Addr: addr, NetworkID: r.instance.PublicNetID})
	}
}

// convertDiscoveryEndpoint keeps the address and all application claims on one path.
func convertDiscoveryEndpoint(device nodeid.NodeID, ep peerdisc.DiscoveredEndpoint, st *bridge.Status, now time.Time) (DiscoveredPeer, bool) {
	if !matchingDiscoveryIdentity(ep.Meta, device, "") {
		return DiscoveredPeer{}, false
	}
	mygoHex := identity.NormalizeMyGoNodeID(device.Hex())
	if device.IsZero() {
		mygoHex = identity.NormalizeMyGoNodeID(ep.Meta["mygo_node_id"])
	}
	nodeID := identity.NodeID(strings.TrimSpace(ep.Meta["node_id"]))
	if nodeID == "" && mygoHex == "" {
		return DiscoveredPeer{}, false
	}

	protoVer := PeerProtocolVersion
	if rawProto := strings.TrimSpace(ep.Meta["protocol"]); rawProto != "" {
		if n, err := strconv.Atoi(rawProto); err == nil && n > 0 {
			protoVer = n
		}
	}

	displayName := strings.TrimSpace(ep.Meta["display_name"])
	if displayName == "" {
		displayName = "Peer Device"
	}
	var source, netName, peerAddr string
	public := strings.TrimSpace(ep.PublicNetID)
	switch ep.Channel {
	case peerdisc.ChannelLAN:
		source, netName, public = DiscoverySourceLAN, peerdisc.LANNetworkName, ""
	case peerdisc.ChannelStandalone:
		source, netName = DiscoverySourceEasyTier, strings.TrimSpace(ep.NetworkName)
		if netName == "" {
			netName = "EasyTier"
		}
	case peerdisc.ChannelBridge:
		source, netName = DiscoverySourceAssistant, assistantNetworkDisplayName(st, []string{ep.NetworkID})
	default:
		return DiscoveredPeer{}, false
	}
	if ep.Port > 0 {
		peerAddr = storage.NormalizePeerAddress(ep.Addr)
		_, port, err := net.SplitHostPort(peerAddr)
		if err != nil || port != strconv.Itoa(int(ep.Port)) {
			return DiscoveredPeer{}, false
		}
	}

	return DiscoveredPeer{
		ProtocolVersion: protoVer,
		NodeID:          nodeID,
		MyGoNodeID:      mygoHex,
		DisplayName:     displayName,
		PeerAddr:        peerAddr,
		CertSHA256:      strings.ToLower(strings.TrimSpace(ep.Meta["cert_sha256"])),
		certPrefix:      strings.ToLower(strings.TrimSpace(ep.Meta["cert_fp"])),
		Platform:        strings.TrimSpace(ep.Meta["platform"]),
		Source:          source,
		NetworkName:     netName,
		NetworkID:       public,
		LastSeen:        now.UTC(),
	}, true
}

// lanObservations indexes the original LAN labels and observation times by socket.
// The DNS-SD name and platform live outside the registration metadata.
func (m *NetworkManager) lanObservations() map[string]landisc.Peer {
	byAddr := make(map[string]landisc.Peer)
	if m.disc == nil || m.disc.LANService() == nil {
		return byAddr
	}
	for _, lp := range m.disc.LANService().Peers(m.cfg.ServiceName) {
		byAddr[lp.Addr] = lp
		for _, hosts := range [][]string{lp.IPv4s, lp.IPv6s} {
			for _, host := range hosts {
				byAddr[net.JoinHostPort(host, strconv.Itoa(int(lp.Port)))] = lp
			}
		}
	}
	return byAddr
}

// convertSnapshotPeers filters local identities and merges display records.
func (m *NetworkManager) convertSnapshotPeers(peers []peerdisc.DiscoveredPeer, st *bridge.Status, now time.Time) []DiscoveredPeer {
	m.mu.RLock()
	localNodeID := m.cfg.LocalNodeID
	localMyGo := m.localMyGoNodeID
	standaloneObserved := m.standaloneObserved
	m.mu.RUnlock()

	out := make([]DiscoveredPeer, 0, len(peers))
	var lan map[string]landisc.Peer
	for _, p := range peers {
		for _, ep := range p.Endpoints {
			dp, ok := convertDiscoveryEndpoint(p.NodeID, ep, st, now)
			if !ok {
				continue
			}
			if dp.Source == DiscoverySourceEasyTier && !ep.Verified {
				dp.LastSeen = standaloneObserved.UTC()
			}
			if ep.Channel == peerdisc.ChannelLAN {
				if lan == nil {
					lan = m.lanObservations()
				}
				if lp, ok := lan[ep.Addr]; ok && lp.NodeID == p.NodeID && maps.Equal(lp.Meta, ep.Meta) {
					if lp.AppID != "" && lp.AppID != m.cfg.AppID {
						continue
					}
					if name := strings.TrimSpace(lp.DisplayName); name != "" {
						dp.DisplayName = name
					}
					dp.Platform = strings.TrimSpace(lp.Platform)
					dp.LastSeen = lp.SeenAt.UTC()
				}
			}
			out = append(out, dp)
		}
	}
	return MergeDiscoveredPeers(localNodeID, localMyGo, out)
}

// DiscoveredPeers returns deduplicated Media Core nodes discovered across
// Channel 1 (EasyTier MyGo App Network Assistant) and Channel 2 (built-in
// standalone no_tun EasyTier) strictly in memory via peerdisc.Engine.BuildSnapshot.
// Notes: Zero background polling and zero network traffic; call RefreshDiscovery
// on user action (such as opening the Peers/Network view or tapping Refresh) to
// execute bounded on-demand /api/v1/peer/discover probes.
func (m *NetworkManager) DiscoveredPeers() []DiscoveredPeer {
	in := m.peerDiscInput()
	snap := m.disc.BuildSnapshot(in)
	return m.convertSnapshotPeers(snap.Peers, in.HubStatus, m.observationTime())
}

// DiscoveredByNetwork returns passive in-memory discovered Media Core peers
// grouped by overlay network ID (matching Assistant.Networks[i].ID for Channel 1
// and EasyTierProfiles[i].ID for Channel 2).
func (m *NetworkManager) DiscoveredByNetwork() map[string][]DiscoveredPeer {
	in := m.peerDiscInput()
	snap := m.disc.BuildSnapshot(in)
	if len(snap.ByNetwork) == 0 {
		return nil
	}
	now := m.observationTime()
	out := make(map[string][]DiscoveredPeer, len(snap.ByNetwork))
	for netID, list := range snap.ByNetwork {
		converted := m.convertSnapshotPeers(list, in.HubStatus, now)
		if len(converted) > 0 {
			out[netID] = converted
		}
	}
	return out
}

// RefreshDiscovery executes strictly on-demand, bounded /api/v1/peer/discover
// probes across unverified online Channel 1 and Channel 2 peers via
// peerdisc.Engine.Refresh, returning the freshly enriched peer list.
// Notes: Skips active network probing when suspended in the background.
func (m *NetworkManager) RefreshDiscovery(ctx context.Context) []DiscoveredPeer {
	m.mu.RLock()
	generation := m.routeCtx
	m.mu.RUnlock()
	in := m.peerDiscInput()
	if in.PassiveOnly || ctx == nil || ctx.Err() != nil || generation.Err() != nil {
		return m.DiscoveredPeers()
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	detach := context.AfterFunc(generation, cancel)
	defer detach()
	m.disc.InvalidateCache()
	if generation.Err() != nil {
		return m.DiscoveredPeers()
	}
	snap := m.disc.Refresh(ctx, in)
	if ctx.Err() != nil || generation.Err() != nil || !m.allowActive() {
		return m.DiscoveredPeers()
	}
	now := m.nowTime()
	m.mu.Lock()
	if generation != m.routeCtx || m.closed {
		m.mu.Unlock()
		return nil
	}
	m.observed = now
	m.mu.Unlock()
	m.notifyChanged()
	return m.convertSnapshotPeers(snap.Peers, in.HubStatus, now)
}

// observationTime preserves the observation timestamp across passive display reads.
func (m *NetworkManager) observationTime() time.Time {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.observed
}

// InvalidateDiscovery retires all probes and in-flight routes for a replaced network view.
func (m *NetworkManager) InvalidateDiscovery() {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.observed = time.Time{}
	m.standaloneObserved = time.Time{}
	m.resetRoutesLocked()
	m.mu.Unlock()
	m.disc.InvalidateCache()
}
