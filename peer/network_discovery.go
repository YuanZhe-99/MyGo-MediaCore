package peer

import (
	"context"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/YuanZhe-99/MyGo-Network/bridge"
	"github.com/YuanZhe-99/MyGo-Network/dialer"
	"github.com/YuanZhe-99/MyGo-Network/nodeid"
	"github.com/YuanZhe-99/MyGo-Network/peerdisc"
)

func (m *NetworkManager) nowTime() time.Time {
	if m.cfg.Now != nil {
		return m.cfg.Now()
	}
	return time.Now()
}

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

func (m *NetworkManager) peerDiscInput() peerdisc.Input {
	m.mu.RLock()
	useAssistant := m.useAppAssistant
	connected := m.bridgeConnected
	st := m.bridgeStatus
	bridgePeers := append([]bridge.PeerRecord(nil), m.bridgePeers...)
	runners := make([]*standaloneRunner, 0, len(m.runners))
	for _, r := range m.runners {
		runners = append(runners, r)
	}
	m.mu.RUnlock()

	var in peerdisc.Input
	if useAssistant && connected && st != nil {
		in.HubStatus = st
		in.BridgePeers = bridgePeers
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
				PublicNetID: r.prof.PublicNetID,
				Hostname:    p.Hostname,
				IPv4:        p.IPv4,
			})
		}
	}
	return in
}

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
		"protocol": strconv.Itoa(info.ProtocolVersion),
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

func (m *NetworkManager) standaloneDialerForPeerDisc(networkID string) func(context.Context, string, string) (net.Conn, error) {
	m.mu.RLock()
	r := m.runners[networkID]
	m.mu.RUnlock()
	if r != nil {
		snap := r.Snapshot()
		if snap.State == "running" && snap.Socks5Addr != "" {
			return dialer.New(dialer.Config{
				Base:          &net.Dialer{Timeout: 1500 * time.Millisecond},
				OpenProxyConn: dialer.TCPProxyOpener(snap.Socks5Addr, nil),
				ForceProxy:    true,
			}).DialContext
		}
	}
	return m.DialContext
}

func convertPeerDiscPeer(p peerdisc.DiscoveredPeer, st *bridge.Status, now time.Time) (DiscoveredPeer, bool) {
	mygoHex := identity.NormalizeMyGoNodeID(p.NodeID.Hex())
	if mygoHex == "" {
		mygoHex = identity.NormalizeMyGoNodeID(p.Meta["mygo_node_id"])
	}
	var nodeID identity.NodeID
	if nid := strings.TrimSpace(p.Meta["node_id"]); identity.ValidID(nid) {
		nodeID = identity.NodeID(nid)
	}
	if !identity.ValidID(string(nodeID)) && mygoHex == "" {
		return DiscoveredPeer{}, false
	}

	protoVer := PeerProtocolVersion
	if rawProto := strings.TrimSpace(p.Meta["protocol"]); rawProto != "" {
		if n, err := strconv.Atoi(rawProto); err == nil && n > 0 {
			protoVer = n
		}
	}

	certSHA := strings.ToLower(strings.TrimSpace(p.Meta["cert_sha256"]))
	certPre := strings.ToLower(strings.TrimSpace(p.Meta["cert_fp"]))
	if certSHA != "" && certPre != "" && !strings.HasPrefix(certSHA, certPre) {
		// Guard against mismatched cert metadata on service-registered peers.
		certSHA = ""
	}

	displayName := strings.TrimSpace(p.DisplayName)
	if !p.ProbedVerified {
		if metaName := strings.TrimSpace(p.Meta["display_name"]); metaName != "" {
			displayName = metaName
		}
	}
	if displayName == "" {
		displayName = strings.TrimSpace(p.Hostname)
	}
	if displayName == "" {
		displayName = "Peer Device"
	}

	platform := strings.TrimSpace(p.Platform)
	if platform == "" {
		platform = strings.TrimSpace(p.Meta["platform"])
	}

	source := DiscoverySourceAssistant
	netName := ""
	peerAddr := ""
	if len(p.Endpoints) > 0 {
		ep := p.Endpoints[0]
		switch ep.Channel {
		case peerdisc.ChannelLAN:
			source = DiscoverySourceLAN
			netName = peerdisc.LANNetworkName
		case peerdisc.ChannelStandalone:
			source = DiscoverySourceEasyTier
			netName = strings.TrimSpace(ep.NetworkName)
			if netName == "" {
				netName = "EasyTier"
			}
		default:
			source = DiscoverySourceAssistant
			netName = assistantNetworkDisplayName(st, []string{ep.NetworkID})
		}
		if ep.Port > 0 && ep.Addr != "" {
			peerAddr = storage.NormalizePeerAddress(ep.Addr)
		}
	} else if len(p.Channels) > 0 {
		switch p.Channels[0] {
		case peerdisc.ChannelLAN:
			source = DiscoverySourceLAN
			netName = peerdisc.LANNetworkName
		case peerdisc.ChannelStandalone:
			source = DiscoverySourceEasyTier
			netName = "EasyTier"
		default:
			netName = assistantNetworkDisplayName(st, p.NetworkIDs)
		}
	} else {
		netName = assistantNetworkDisplayName(st, p.NetworkIDs)
	}

	return DiscoveredPeer{
		ProtocolVersion: protoVer,
		NodeID:          nodeID,
		MyGoNodeID:      mygoHex,
		DisplayName:     displayName,
		PeerAddr:        peerAddr,
		CertSHA256:      certSHA,
		Platform:        platform,
		Source:          source,
		NetworkName:     netName,
		LastSeen:        now.UTC(),
	}, true
}

func (m *NetworkManager) convertSnapshotPeers(peers []peerdisc.DiscoveredPeer, st *bridge.Status, now time.Time) []DiscoveredPeer {
	m.mu.RLock()
	localNodeID := m.cfg.LocalNodeID
	localMyGo := m.localMyGoNodeID
	m.mu.RUnlock()

	out := make([]DiscoveredPeer, 0, len(peers))
	for _, p := range peers {
		if dp, ok := convertPeerDiscPeer(p, st, now); ok {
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
	return m.convertSnapshotPeers(snap.Peers, in.HubStatus, m.nowTime())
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
	now := m.nowTime()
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
	if ctx == nil {
		ctx = context.Background()
	}
	in := m.peerDiscInput()
	snap := m.disc.Refresh(ctx, in)
	res := m.convertSnapshotPeers(snap.Peers, in.HubStatus, m.nowTime())
	m.notifyChanged()
	return res
}

// ResolveTargetAddrs resolves connectable host:port addresses for an arbitrary
// target 64-bit MyGo NodeID (for example when pairing directly by 4x4 NodeID)
// via peerdisc.Engine.ResolveNodeID:
//  1. Cached discovered peers (Channel 1 + Channel 2 + warm probe cache)
//  2. EasyTier MyGo bridge.Client.Resolve with ResolveQuery{Refresh: true}
//  3. Mesh hostname match (FormatMeshHostname dynamic <4hexport> & legacy tags)
//  4. Bounded on-demand /api/v1/peer/discover sweep across online overlay peers
//
// Zero hardcoded legacy port fallbacks are assumed; fallbackPort is used only
// when explicitly provided (> 0) by the caller.
func (m *NetworkManager) ResolveTargetAddrs(ctx context.Context, targetID nodeid.NodeID, fallbackPort uint16) []string {
	if targetID.IsZero() {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	// If assistant is enabled and currently idle-suspended, wake it briefly for this
	// explicit user-initiated NodeID pairing/resolution (EnsureAwake auto-rearms IdleGrace).
	m.mu.RLock()
	useAssistant := m.useAppAssistant
	mgr := m.mgr
	m.mu.RUnlock()
	if useAssistant && mgr != nil && mgr.IsSuspended() {
		wctx, wcancel := context.WithTimeout(ctx, 2*time.Second)
		_, _ = mgr.EnsureAwake(wctx)
		wcancel()
	}

	var cli *bridge.Client
	if useAssistant {
		cli = m.client
	}
	in := m.peerDiscInput()
	resolved, err := m.disc.ResolveNodeID(ctx, targetID, cli, in)
	if (err != nil || len(resolved) == 0) && fallbackPort > 0 && fallbackPort != m.cfg.DiscoverPort {
		alt := peerdisc.New(peerdisc.Config{
			Service: m.cfg.ServiceName,
			SelfNodeID: func() nodeid.NodeID {
				m.mu.RLock()
				raw := m.localMyGoNodeID
				m.mu.RUnlock()
				id, _ := nodeid.Parse(raw)
				return id
			},
			BridgeClient:   cli,
			DefaultPorts:   []uint16{fallbackPort},
			ProbeEndpoint:  m.probeDiscoverForPeerDisc,
			StandaloneDial: m.standaloneDialerForPeerDisc,
			Now:            m.cfg.Now,
		})
		alt.SetSuspended(m.disc.IsSuspended())
		if eps, aerr := alt.ResolveNodeID(ctx, targetID, cli, in); aerr == nil {
			resolved = eps
		}
	}

	var addrs []string
	for _, ep := range resolved {
		if ep.Addr != "" {
			addrs = append(addrs, ep.Addr)
		}
	}
	return storage.MergePeerAddresses(addrs)
}
