package core

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/backup"
	"github.com/YuanZhe-99/MyGo-MediaCore/config"
	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/YuanZhe-99/MyGo-Network/nodeid"
)

// PeerOverview combines paired peers, per-library permissions, discovered LAN
// nodes, and this node's active peer listener, advertised endpoints, unified
// 4x4 MyGo NodeID, and coordinated network assistant / EasyTier state.
type PeerOverview struct {
	RemoteAccessEnabled bool                                                `json:"remoteAccessEnabled"`
	PeerListenAddr      string                                              `json:"peerListenAddr"`
	PeerAdvertiseAddrs  []string                                            `json:"peerAdvertiseAddrs,omitempty"`
	LocalEndpoints      []peer.AdvertisedEndpoint                           `json:"localEndpoints,omitempty"`
	CertSHA256          string                                              `json:"certSha256"`
	MyGoNodeID          string                                              `json:"mygoNodeId,omitempty"`
	MyGoNodeIDFormatted string                                              `json:"mygoNodeIdFormatted,omitempty"`
	Network             peer.NetworkStatus                                  `json:"network"`
	Paired              []storage.PairedPeer                                `json:"paired"`
	Permissions         map[identity.NodeID][]storage.PeerLibraryPermission `json:"permissions"`
	Discovered          []peer.DiscoveredPeer                               `json:"discovered"`
}

// PeerListenAddr returns the active mTLS peer listener address (empty when
// RemoteAccessEnabled is false).
func (n *Node) PeerListenAddr() string {
	if n.peerSrv == nil {
		return ""
	}
	return n.peerSrv.Addr()
}

// ErrInvalidDisplayName is returned when a requested local device name is
// empty, contains control characters, or exceeds 64 runes.
var ErrInvalidDisplayName = errors.New("core: invalid device display name")

// SetDisplayName updates and persists this device's display name in node.json,
// immediately propagating it to the active peer server, LAN discovery, and all
// reachable paired peers over pinned mTLS 1.3.
// Inputs: ctx (unused, reserved for parity) and name.
// Returns: ErrInvalidDisplayName on invalid input, or any config persistence error.
func (n *Node) SetDisplayName(_ context.Context, name string) error {
	clean, ok := peer.ValidateDisplayName(name)
	if !ok {
		return ErrInvalidDisplayName
	}
	n.mu.Lock()
	cfg := n.cfg
	if cfg.DisplayName == clean {
		n.mu.Unlock()
		return nil
	}
	cfg.DisplayName = clean
	if err := config.Save(n.dir, cfg); err != nil {
		n.mu.Unlock()
		return err
	}
	n.cfg = cfg
	n.mu.Unlock()
	n.nameSyncMu.Lock()
	n.nameAnnounced = map[identity.NodeID]string{}
	n.nameSyncMu.Unlock()
	if n.peerSrv != nil {
		n.peerSrv.SetDisplayName(clean)
	}
	if n.discovery != nil {
		n.discovery.SetDisplayName(clean)
	}
	if nm := n.networkManager(); nm != nil {
		nm.SetDisplayName(clean)
	}
	n.notify()
	n.announceDisplayNameAsync()
	return nil
}

func (n *Node) markDisplayNameAnnounced(peerID identity.NodeID, name string) {
	if peerID == "" || name == "" {
		return
	}
	n.nameSyncMu.Lock()
	if n.nameAnnounced == nil {
		n.nameAnnounced = map[identity.NodeID]string{}
	}
	n.nameAnnounced[peerID] = name
	n.nameSyncMu.Unlock()
}

func (n *Node) displayNameAnnounced(peerID identity.NodeID) string {
	n.nameSyncMu.Lock()
	defer n.nameSyncMu.Unlock()
	return n.nameAnnounced[peerID]
}

func (n *Node) applyPeerDisplayName(ctx context.Context, peerID identity.NodeID, prevName, rawName string) bool {
	clean, ok := peer.ValidateDisplayName(rawName)
	if !ok || clean == prevName {
		return false
	}
	if err := n.store.UpdatePeerDisplayName(ctx, peerID, clean); err != nil {
		return false
	}
	return true
}

func (n *Node) syncPeerDisplayName(ctx context.Context, rec storage.PairedPeer) bool {
	curName := strings.TrimSpace(n.Config().DisplayName)
	if curName == "" || len(rec.EffectiveAddresses()) == 0 {
		return false
	}
	if n.displayNameAnnounced(rec.NodeID) == curName {
		return false
	}
	remoteName, matchedAddr, err := peer.AnnounceDisplayName(ctx, n.PeerIdentity(), rec, curName)
	if err == nil || errors.Is(err, peer.ErrEndpointUnsupported) {
		n.markDisplayNameAnnounced(rec.NodeID, curName)
		if matchedAddr != "" && matchedAddr != rec.Address {
			_ = n.store.TouchPeerSeen(ctx, rec.NodeID, matchedAddr)
		}
		return n.applyPeerDisplayName(ctx, rec.NodeID, rec.DisplayName, remoteName)
	}
	return false
}

func (n *Node) runTrackedBg(fn func(context.Context)) {
	if n.bgCtx == nil || n.bgCtx.Err() != nil {
		return
	}
	n.syncWakeMu.Lock()
	if n.syncWakeClosed {
		n.syncWakeMu.Unlock()
		return
	}
	n.syncWakeWg.Add(1)
	n.syncWakeMu.Unlock()
	go func() {
		defer n.syncWakeWg.Done()
		fn(n.bgCtx)
	}()
}

func (n *Node) announceDisplayNameAsync() {
	if strings.TrimSpace(n.Config().DisplayName) == "" {
		return
	}
	n.runTrackedBg(func(bg context.Context) {
		peers, err := n.store.ListPairedPeers(bg)
		if err != nil || len(peers) == 0 {
			return
		}
		var (
			wg      sync.WaitGroup
			mu      sync.Mutex
			changed bool
		)
		for _, pr := range peers {
			if len(pr.EffectiveAddresses()) == 0 {
				continue
			}
			rec := pr
			wg.Add(1)
			go func() {
				defer wg.Done()
				pctx, cancel := context.WithTimeout(bg, 8*time.Second)
				defer cancel()
				if n.syncPeerDisplayName(pctx, rec) {
					mu.Lock()
					changed = true
					mu.Unlock()
				}
			}()
		}
		wg.Wait()
		if changed {
			n.notify()
		}
	})
}

// PeerIdentity returns this node's Ed25519 TLS identity with its current
// unified 16-hex MyGo NodeID.
func (n *Node) PeerIdentity() peer.Identity {
	n.mu.RLock()
	id := n.peerID
	id.MyGoNodeID = n.cfg.MyGoNodeID
	n.mu.RUnlock()
	return id
}

// persistBoundPeerListenAddr writes the actual OS-assigned TCP port back into
// node.json whenever the peer listener bound a dynamic port (or fell back to a
// new free port because the previously saved port was occupied).
func (n *Node) persistBoundPeerListenAddr(requestedAddr string) {
	if n.peerSrv == nil {
		return
	}
	port := n.peerSrv.Port()
	if port == 0 {
		return
	}
	host := "0.0.0.0"
	if h, _, err := net.SplitHostPort(strings.TrimSpace(requestedAddr)); err == nil {
		host = h
	}
	persisted := net.JoinHostPort(host, strconv.Itoa(int(port)))
	n.mu.Lock()
	if n.cfg.PeerListenAddr != persisted {
		cfg := n.cfg
		cfg.PeerListenAddr = persisted
		if err := config.Save(n.dir, cfg); err == nil {
			n.cfg = cfg
		}
	}
	n.mu.Unlock()
}

// SetRemoteAccess enables or disables incoming mTLS peer connections and LAN
// discovery, persisting RemoteAccessEnabled and the bound PeerListenAddr to node.json.
func (n *Node) SetRemoteAccess(ctx context.Context, enabled bool, listenAddr string) error {
	n.mu.Lock()
	cfg := n.cfg
	prevAddr := cfg.PeerListenAddr
	if strings.TrimSpace(listenAddr) != "" {
		cfg.PeerListenAddr = strings.TrimSpace(listenAddr)
	} else if config.IsLegacyDefaultPeerListenAddr(cfg.PeerListenAddr) {
		cfg.PeerListenAddr = config.DefaultPeerListenAddr
	}
	cfg.RemoteAccessEnabled = enabled
	if err := config.Save(n.dir, cfg); err != nil {
		n.mu.Unlock()
		return err
	}
	n.cfg = cfg
	n.mu.Unlock()

	if enabled {
		if prevAddr != cfg.PeerListenAddr && n.peerSrv.Running() {
			shutCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			_ = n.peerSrv.Stop(shutCtx)
			cancel()
		}
		if err := n.peerSrv.Start(cfg.PeerListenAddr); err != nil {
			return err
		}
		n.persistBoundPeerListenAddr(cfg.PeerListenAddr)
		_ = n.discovery.Start(ctx)
		n.notifyNetworkListenerChanged()
		n.epSyncMu.Lock()
		n.epAnnouncedDig = ""
		n.epSyncMu.Unlock()
		n.announceEndpointsAsync()
	} else {
		n.discovery.Stop()
		shutCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		_ = n.peerSrv.Stop(shutCtx)
		cancel()
		n.notifyNetworkListenerChanged()
	}
	n.notify()
	return nil
}

// LocalAdvertisedEndpoints returns this node's current classified advertised
// endpoints (host-configured manual addresses first, followed by filtered
// auto-detected LAN, verified mDNS, Tailscale, EasyTier, mesh, and WAN
// endpoints while remote access is running).
func (n *Node) LocalAdvertisedEndpoints() []peer.AdvertisedEndpoint {
	if n.peerSrv != nil && n.peerSrv.Running() {
		return n.peerSrv.AdvertisedEndpoints()
	}
	custom := n.Config().PeerAdvertiseAddrs
	if len(custom) == 0 {
		return nil
	}
	out := make([]peer.AdvertisedEndpoint, 0, len(custom))
	for _, a := range storage.MergePeerAddresses(custom) {
		out = append(out, peer.AdvertisedEndpoint{
			Addr:   a,
			Kind:   storage.InferEndpointKind(a),
			Manual: true,
		})
	}
	return out
}

// RefreshLocalEndpoints invalidates the local interface/domain probe cache,
// recomputes this node's AdvertisedEndpoints, and pushes any change to online
// paired peers over pinned mTLS 1.3.
func (n *Node) RefreshLocalEndpoints() []peer.AdvertisedEndpoint {
	peer.InvalidateLocalEndpointCache()
	eps := n.LocalAdvertisedEndpoints()
	n.epSyncMu.Lock()
	n.epAnnouncedDig = ""
	n.epSyncMu.Unlock()
	if n.peerSrv != nil && n.peerSrv.Running() {
		n.announceEndpointsAsync()
	}
	n.notify()
	return eps
}

func endpointsDigest(eps []peer.AdvertisedEndpoint) string {
	if len(eps) == 0 {
		return ""
	}
	var b strings.Builder
	for _, ep := range eps {
		b.WriteString(ep.Addr)
		b.WriteByte('|')
		b.WriteString(ep.Kind)
		if ep.Manual {
			b.WriteString("|m;")
		} else {
			b.WriteString("|a;")
		}
	}
	return b.String()
}

func (n *Node) announceEndpointsAsync() {
	if n.peerSrv == nil || !n.peerSrv.Running() {
		return
	}
	n.epSyncMu.Lock()
	n.epAnnouncePending = true
	if n.epAnnounceRunning {
		n.epSyncMu.Unlock()
		return
	}
	n.epAnnounceRunning = true
	n.epSyncMu.Unlock()

	n.runTrackedBg(func(bg context.Context) {
		exitedClean := false
		defer func() {
			if !exitedClean {
				n.epSyncMu.Lock()
				n.epAnnounceRunning = false
				n.epSyncMu.Unlock()
			}
		}()
		for {
			if bg.Err() != nil {
				return
			}
			n.epSyncMu.Lock()
			if !n.epAnnouncePending {
				n.epAnnounceRunning = false
				exitedClean = true
				n.epSyncMu.Unlock()
				return
			}
			n.epAnnouncePending = false
			n.epSyncMu.Unlock()

			if n.peerSrv == nil || !n.peerSrv.Running() {
				continue
			}
			eps := n.peerSrv.AdvertisedEndpoints()
			if len(eps) == 0 {
				continue
			}
			dig := endpointsDigest(eps)
			n.epSyncMu.Lock()
			if n.epAnnouncedDig == dig {
				n.epSyncMu.Unlock()
				continue
			}
			n.epAnnouncedDig = dig
			n.epSyncMu.Unlock()

			clearDigest := func() {
				n.epSyncMu.Lock()
				if n.epAnnouncedDig == dig {
					n.epAnnouncedDig = ""
				}
				n.epSyncMu.Unlock()
			}
			peers, err := n.store.ListPairedPeers(bg)
			if err != nil || len(peers) == 0 {
				clearDigest()
				continue
			}
			var (
				wg        sync.WaitGroup
				mu        sync.Mutex
				changed   bool
				transient bool
			)
			for _, pr := range peers {
				if len(pr.EffectiveAddresses()) == 0 {
					continue
				}
				rec := pr
				wg.Add(1)
				go func() {
					defer wg.Done()
					pctx, cancel := context.WithTimeout(bg, 8*time.Second)
					defer cancel()
					remoteEps, matchedAddr, err := peer.AnnounceEndpoints(pctx, n.PeerIdentity(), rec, eps)
					if err != nil {
						if !errors.Is(err, peer.ErrEndpointUnsupported) && !errors.Is(err, peer.ErrPeerRevoked) {
							mu.Lock()
							transient = true
							mu.Unlock()
						}
						return
					}
					if len(remoteEps) > 0 {
						if n.applyRemoteAdvertisedEndpoints(pctx, rec.NodeID, matchedAddr, remoteEps) {
							mu.Lock()
							changed = true
							mu.Unlock()
						}
					}
				}()
			}
			wg.Wait()
			if transient {
				clearDigest()
			}
			if changed {
				n.notify()
			}
		}
	})
}

func (n *Node) applyRemoteAdvertisedEndpoints(ctx context.Context, peerID identity.NodeID, connectedAddr string, eps []peer.AdvertisedEndpoint) bool {
	if peerID == "" || len(eps) == 0 {
		return false
	}
	filtered := peer.FilterRemoteEndpoints(eps, storage.IsLoopbackPeerAddress(connectedAddr))
	if len(filtered) == 0 {
		return false
	}
	enriched := peer.EnrichPeerEndpointsByLocalPTR(ctx, filtered)
	if _, err := n.store.SyncPeerRemoteEndpoints(ctx, peerID, enriched, true); err != nil {
		return false
	}
	return true
}

// SetPeerAdvertiseAddrs persists explicit advertised peer addresses (such as
// Tailscale, EasyTier, or DDNS endpoints) in node.json, updates the active
// peer server immediately for subsequent pairing invites and handshakes, and
// actively pushes the updated host-shared manual endpoints to online peers.
func (n *Node) SetPeerAdvertiseAddrs(_ context.Context, addrs []string) ([]string, error) {
	norm := storage.MergePeerAddresses(addrs)
	n.mu.Lock()
	cfg := n.cfg
	cfg.PeerAdvertiseAddrs = norm
	if err := config.Save(n.dir, cfg); err != nil {
		n.mu.Unlock()
		return nil, err
	}
	n.cfg = cfg
	n.mu.Unlock()
	if n.peerSrv != nil {
		n.peerSrv.SetAdvertiseAddrs(norm)
	}
	n.epSyncMu.Lock()
	n.epAnnouncedDig = ""
	n.epSyncMu.Unlock()
	n.notify()
	n.announceEndpointsAsync()
	return norm, nil
}

// CreatePairingInvite issues a single-use 6-digit pairing code and QR URI.
func (n *Node) CreatePairingInvite(_ context.Context) (peer.PairingInvite, error) {
	return n.peerSrv.IssuePairingInvite(5 * time.Minute)
}

// PairWithPeer connects to a remote Media Core node over TLS 1.3 using a single
// address, a comma/semicolon/newline-separated list of addresses (e.g. LAN,
// Tailscale, EasyTier), a unified 4x4 MyGo NodeID (resolved via EasyTier MyGo
// App Network Assistant or standalone EasyTier), or a <scheme>://pair?... URI
// (optionally followed by extra whitespace/newline-separated fallback addresses),
// plus a 6-digit single-use code and optional pinned SHA-256 fingerprint.
func (n *Node) PairWithPeer(ctx context.Context, addr, code, expectedCertSHA256 string) (storage.PairedPeer, error) {
	trimmed := strings.TrimSpace(addr)
	var addrs []string
	if strings.HasPrefix(strings.ToLower(trimmed), domain.Current().Scheme+"://") {
		fields := strings.Fields(trimmed)
		if len(fields) > 0 {
			if uAddrs, uFP, uCode, ok := peer.ParsePairingURIAll(fields[0]); ok {
				addrs = append(addrs, uAddrs...)
				if uFP != "" {
					expectedCertSHA256 = uFP
				}
				if uCode != "" {
					code = uCode
				}
				for _, extra := range fields[1:] {
					addrs = append(addrs, storage.ParsePeerAddresses(extra)...)
				}
			}
		}
	} else if target, err := nodeid.ParseTarget(trimmed); err == nil && target.Kind == nodeid.KindNodeID {
		addrs = n.resolveNodeIDAddrs(ctx, target.NodeID)
		if len(addrs) == 0 {
			return storage.PairedPeer{}, errors.New("core: unable to resolve overlay endpoints for that MyGo NodeID")
		}
	}
	if len(addrs) == 0 {
		addrs = storage.ParsePeerAddresses(trimmed)
	}
	return n.PairWithPeerAddrs(ctx, addrs, code, expectedCertSHA256)
}

// PairWithPeerAddrs connects to a remote Media Core node across multiple
// candidate addresses in parallel, completes pairing once against the first
// reachable address, enriches any discovered overlay endpoints via local
// MagicDNS PTR, and stores the peer record.
func (n *Node) PairWithPeerAddrs(ctx context.Context, addrs []string, code, expectedCertSHA256 string) (storage.PairedPeer, error) {
	cfg := n.Config()
	var localEndpoints []peer.AdvertisedEndpoint
	if n.peerSrv != nil && n.peerSrv.Running() {
		localEndpoints = n.peerSrv.AdvertisedEndpoints()
	}
	rec, err := peer.PairWithPeerEndpoints(ctx, n.PeerIdentity(), cfg.DisplayName, localEndpoints, addrs, code, expectedCertSHA256)
	if err != nil {
		return storage.PairedPeer{}, err
	}
	if len(rec.RemoteEndpoints) > 0 {
		rec.RemoteEndpoints = peer.EnrichPeerEndpointsByLocalPTR(ctx, rec.RemoteEndpoints)
		rec.Addresses = rec.RankedEffectiveAddresses()
	}
	if err := n.store.ResetPeerSessionOnPair(ctx, rec); err != nil {
		return storage.PairedPeer{}, err
	}
	n.notify()
	n.syncNewPeerAsync(rec.NodeID)
	return rec, nil
}

type skipAutoRevokeKey struct{}

func withSkipAutoRevoke(ctx context.Context) context.Context {
	return context.WithValue(ctx, skipAutoRevokeKey{}, true)
}

func shouldSkipAutoRevoke(ctx context.Context) bool {
	v, _ := ctx.Value(skipAutoRevokeKey{}).(bool)
	return v
}

// syncNewPeerAsync triggers an immediate best-effort catalog, personal-data,
// and download-target refresh for a newly paired peer so its libraries are
// ready for streaming and downloads right away.
// Notes: skips auto-revocation on transient 403 peer_revoked during the initial
// handshake window while the remote peer is still committing its paired_peers
// row, retrying once briefly before giving up.
func (n *Node) syncNewPeerAsync(peerID identity.NodeID) {
	if peerID == "" {
		return
	}
	n.runTrackedBg(func(bg context.Context) {
		defer n.pairSyncDone.Add(1)
		pctx, cancel := context.WithTimeout(withSkipAutoRevoke(bg), 15*time.Second)
		defer cancel()
		if _, err := n.SyncPeer(pctx, peerID); errors.Is(err, peer.ErrPeerRevoked) {
			select {
			case <-time.After(250 * time.Millisecond):
				_, _ = n.SyncPeer(pctx, peerID)
			case <-pctx.Done():
				return
			}
		}
		_ = n.syncUserdataForPeer(pctx, peerID)
		if n.Downloads != nil {
			_, _ = n.Downloads.Queue.Refresh(pctx, string(peerID))
		}
		n.notify()
	})
}

// SetPeerManualAddresses replaces only this device's Tier 1 manual override
// addresses for peerNodeID without touching peer-shared or auto-discovered
// endpoints. An empty slice clears all local manual overrides. When any
// effective address exists, probes the peer immediately under strict
// Tier 1 > Tier 2 > Tier 3 precedence.
func (n *Node) SetPeerManualAddresses(ctx context.Context, peerNodeID identity.NodeID, manualAddrs []string) (storage.PairedPeer, error) {
	updated, err := n.store.SetPeerManualAddresses(ctx, peerNodeID, manualAddrs)
	if err != nil {
		return storage.PairedPeer{}, err
	}
	if len(updated.RankedEffectiveAddresses()) > 0 {
		pctx, cancel := context.WithTimeout(ctx, 4*time.Second)
		_, _ = n.ProbePeer(pctx, peerNodeID)
		cancel()
		if fresh, ferr := n.store.GetPairedPeer(ctx, peerNodeID); ferr == nil {
			updated = fresh
		}
	} else {
		n.notify()
	}
	return updated, nil
}

// SetPeerAddresses replaces peerNodeID's stored address list (legacy API;
// prefer SetPeerManualAddresses for Tier 1 manual overrides), probes for the
// first reachable endpoint when non-empty, and returns the updated PairedPeer.
func (n *Node) SetPeerAddresses(ctx context.Context, peerNodeID identity.NodeID, addrs []string) (storage.PairedPeer, error) {
	updated, err := n.store.SetPeerAddresses(ctx, peerNodeID, addrs)
	if err != nil {
		return storage.PairedPeer{}, err
	}
	if len(updated.EffectiveAddresses()) > 0 {
		pctx, cancel := context.WithTimeout(ctx, 4*time.Second)
		_, _ = n.ProbePeer(pctx, peerNodeID)
		cancel()
		if fresh, ferr := n.store.GetPairedPeer(ctx, peerNodeID); ferr == nil {
			updated = fresh
		}
	} else {
		n.notify()
	}
	return updated, nil
}

// ListPeers returns paired nodes, their per-library permissions, local
// advertised endpoints, and nearby discovered LAN nodes.
func (n *Node) ListPeers(ctx context.Context) (PeerOverview, error) {
	paired, err := n.store.ListPairedPeers(ctx)
	if err != nil {
		return PeerOverview{}, err
	}
	perms := make(map[identity.NodeID][]storage.PeerLibraryPermission, len(paired))
	for _, p := range paired {
		list, _ := n.store.ListPeerLibraryPermissions(ctx, p.NodeID)
		perms[p.NodeID] = list
	}
	cfg := n.Config()
	var lanDisc []peer.DiscoveredPeer
	if n.discovery != nil && cfg.RemoteAccessEnabled {
		lanDisc = n.discovery.List()
	}
	var overlayDisc []peer.DiscoveredPeer
	if nm := n.networkManager(); nm != nil {
		overlayDisc = nm.DiscoveredPeers()
	}
	disc := peer.MergeDiscoveredPeers(cfg.NodeID, cfg.MyGoNodeID, lanDisc, overlayDisc)
	return PeerOverview{
		RemoteAccessEnabled: cfg.RemoteAccessEnabled,
		PeerListenAddr:      n.PeerListenAddr(),
		PeerAdvertiseAddrs:  append([]string(nil), cfg.PeerAdvertiseAddrs...),
		LocalEndpoints:      n.LocalAdvertisedEndpoints(),
		CertSHA256:          n.PeerIdentity().CertSHA256,
		MyGoNodeID:          cfg.MyGoNodeID,
		MyGoNodeIDFormatted: identity.FormatMyGoNodeID(cfg.MyGoNodeID),
		Network:             n.NetworkStatus(),
		Paired:              paired,
		Permissions:         perms,
		Discovered:          disc,
	}, nil
}

// SetPeerLibraryPermission updates per-library, per-operation authorization for
// a paired peer node. Use SetDownloadGrant for the independent download permission.
func (n *Node) SetPeerLibraryPermission(ctx context.Context, perm storage.PeerLibraryPermission) error {
	if err := n.store.SetPeerLibraryPermission(ctx, perm); err != nil {
		return err
	}
	n.notify()
	return nil
}

// SetPeerUserdataPermission keeps personal-data sync enabled for peerNodeID.
func (n *Node) SetPeerUserdataPermission(ctx context.Context, peerNodeID identity.NodeID, _ bool) error {
	if err := n.store.SetPeerUserdataPermission(ctx, peerNodeID, true); err != nil {
		return err
	}
	n.notify()
	return nil
}

// ProbePeer tests live mTLS connectivity to peerNodeID across all tiers
// (Tier 1 > Tier 2 > Tier 3), refreshes the peer's advertised endpoints,
// purges certificate-mismatched auto endpoints, and updates online state/RTT.
func (n *Node) ProbePeer(ctx context.Context, peerNodeID identity.NodeID) (int, error) {
	rec, err := n.store.GetPairedPeer(ctx, peerNodeID)
	if err != nil {
		return 0, err
	}
	localName := strings.TrimSpace(n.Config().DisplayName)
	info, err := peer.PingPeerInfoWithName(ctx, n.PeerIdentity(), localName, rec)
	if err != nil {
		if errors.Is(err, peer.ErrPeerRevoked) {
			n.handleRemotePeerRevoked(ctx, peerNodeID, rec.DisplayName)
			return 0, peer.ErrPeerRevoked
		}
		if len(info.ProbeResults) > 0 || len(info.CertMismatchAddrs) > 0 {
			_, _ = n.store.RecordPeerEndpointProbes(ctx, peerNodeID, "", info.ProbeResults, info.CertMismatchAddrs)
		}
		_ = n.store.SetPeerOnline(ctx, peerNodeID, false)
		n.notify()
		return 0, err
	}
	if len(info.AdvertisedEndpoints) > 0 {
		n.applyRemoteAdvertisedEndpoints(ctx, peerNodeID, info.MatchedAddr, info.AdvertisedEndpoints)
	}
	if info.MyGoNodeID != "" {
		if changed, uerr := n.store.UpdatePeerMyGoNodeID(ctx, peerNodeID, info.MyGoNodeID); uerr == nil && changed {
			n.onBridgePeersUpdated(nil, nil)
		}
	}
	_, _ = n.store.RecordPeerEndpointProbes(ctx, peerNodeID, info.MatchedAddr, info.ProbeResults, info.CertMismatchAddrs)
	n.applyPeerDisplayName(ctx, peerNodeID, rec.DisplayName, info.DisplayName)
	if localName != "" && info.NameHeaderSeen {
		n.markDisplayNameAnnounced(peerNodeID, localName)
	}
	_ = n.store.SetPeerRTT(ctx, peerNodeID, info.RTTMs)
	n.setPeerRTTTime(peerNodeID, n.clock().UTC())
	n.Downloads.replay(peerNodeID)
	if n.peersync != nil {
		pid := peerNodeID
		n.runTrackedBg(func(bg context.Context) {
			n.peersync.RetryPendingOutgoingRequests(bg, pid)
		})
	}
	_ = n.store.SetPeerOnline(ctx, peerNodeID, true)
	n.notify()
	return info.RTTMs, nil
}

// SetPeerRevokedNotifier registers an optional callback invoked when a remote
// paired peer symmetrically unpairs or rejects this node's certificate as
// revoked (peer_revoked), so the host UI can show a calm notice.
func (n *Node) SetPeerRevokedNotifier(fn func(nodeID identity.NodeID, displayName string)) {
	n.mu.Lock()
	n.peerRevokedNotifier = fn
	n.mu.Unlock()
}

// RevokePeer notifies peerNodeID over pinned mTLS (best-effort) so online peers
// unpair symmetrically, then removes local trust, purges cached catalog/cover/
// offline files, prunes orphaned sync guards, and resolves stale sync tasks
// without touching local library media files.
func (n *Node) RevokePeer(ctx context.Context, peerNodeID identity.NodeID) error {
	var peerName string
	if rec, err := n.store.GetPairedPeer(ctx, peerNodeID); err == nil {
		peerName = rec.DisplayName
		if len(rec.EffectiveAddresses()) > 0 {
			_ = peer.NotifyUnpair(ctx, n.peerID, rec)
		}
	}
	return n.revokePeerLocal(ctx, peerNodeID, peerName)
}

func (n *Node) revokePeerLocal(ctx context.Context, peerNodeID identity.NodeID, peerName string) error {
	if n.peersync != nil {
		n.peersync.OnPeerRevoked(ctx, peerNodeID)
	}
	if cachedFiles, err := n.store.DeleteOfflineCacheFilesForOrigin(ctx, peerNodeID); err == nil {
		for _, pair := range cachedFiles {
			parts := strings.SplitN(pair, "\x00", 2)
			if len(parts) == 2 && parts[0] != "" && parts[1] != "" {
				_ = os.Remove(filepath.Join(parts[0], filepath.FromSlash(parts[1])))
			}
		}
	}
	if err := n.store.RemovePairedPeer(ctx, peerNodeID); err != nil {
		return err
	}
	if n.Downloads != nil {
		if err := n.Downloads.Queue.Revoke(ctx, string(peerNodeID)); err != nil {
			return err
		}
	}
	n.nameSyncMu.Lock()
	delete(n.nameAnnounced, peerNodeID)
	n.nameSyncMu.Unlock()
	if n.streams != nil {
		n.streams.RevokePeer(peerNodeID)
	}
	n.purgePeerCoverCache(peerNodeID, nil)
	if strings.TrimSpace(peerName) != "" {
		_ = n.store.ResolveSyncTasksForLibrary(ctx, "", peerName)
	}
	n.notify()
	return nil
}

func (n *Node) handleRemotePeerRevoked(ctx context.Context, peerNodeID identity.NodeID, fallbackName string) {
	if peerNodeID == "" {
		return
	}
	rec, err := n.store.GetPairedPeer(ctx, peerNodeID)
	if err != nil {
		return // already removed locally; avoid duplicate notifications
	}
	name := strings.TrimSpace(rec.DisplayName)
	if name == "" {
		name = strings.TrimSpace(fallbackName)
	}
	_ = n.revokePeerLocal(ctx, peerNodeID, name)
	n.mu.RLock()
	cb := n.peerRevokedNotifier
	n.mu.RUnlock()
	if cb != nil {
		cb(peerNodeID, name)
	}
}

// DowngradePeerAllSyncToStream switches every local library currently bound in
// symmetric "sync" mode with peerNodeID back to "stream" mode (notifying the
// peer bilaterally while keeping the device paired and all local files intact).
// Returns: the number of libraries downgraded from sync to stream, or an error.
func (n *Node) DowngradePeerAllSyncToStream(ctx context.Context, peerNodeID identity.NodeID) (int, error) {
	perms, err := n.store.ListPeerLibraryPermissions(ctx, peerNodeID)
	if err != nil {
		return 0, err
	}
	count := 0
	for _, perm := range perms {
		if perm.SyncMode != storage.SyncModeSync {
			continue
		}
		if _, err := n.SetPeerLibrarySyncMode(ctx, perm.LibraryID, peerNodeID, storage.SyncModeStream, "", true); err != nil {
			return count, err
		}
		count++
	}
	return count, nil
}

// FullSyncSummary summarizes a manual full sync triggered from Devices across
// catalog indexes, symmetric peer-sync libraries, and personal user data.
type FullSyncSummary struct {
	PeersSynced  int   `json:"peersSynced"`
	PeersOffline int   `json:"peersOffline"`
	PeersRevoked int   `json:"peersRevoked"`
	EntriesAdded int   `json:"entriesAdded"`
	SyncErr      error `json:"-"`
}

// SyncAllNow executes an immediate user-initiated full sync pass across all
// paired peers: refreshes local/discovered endpoints, reconciles peer catalogs,
// runs symmetric library sync (including retrying pending outgoing requests),
// and exchanges bidirectional personal user data for online peers.
func (n *Node) SyncAllNow(ctx context.Context) (FullSyncSummary, error) {
	n.announceEndpointsAsync()
	n.RefreshPeerAddresses(ctx)
	peers, err := n.store.ListPairedPeers(ctx)
	if err != nil {
		return FullSyncSummary{}, err
	}
	var sum FullSyncSummary
	for _, p := range peers {
		cnt, serr := n.SyncPeer(ctx, p.NodeID)
		if serr != nil {
			if errors.Is(serr, peer.ErrPeerRevoked) {
				sum.PeersRevoked++
			} else {
				sum.PeersOffline++
			}
			continue
		}
		sum.PeersSynced++
		sum.EntriesAdded += cnt
	}
	if err := n.runPeerSyncCycle(ctx); err != nil {
		sum.SyncErr = err
	}
	if freshPeers, ferr := n.store.ListPairedPeers(ctx); ferr == nil {
		for _, p := range freshPeers {
			if !p.Online || len(p.EffectiveAddresses()) == 0 {
				continue
			}
			sctx, cancel := context.WithTimeout(ctx, 15*time.Second)
			_, _ = backup.SyncUserdataFromPeer(sctx, n.store, n.peerID, p)
			_, _ = backup.PushUserdataToPeer(sctx, n.store, n.peerID, p)
			cancel()
		}
	}
	n.notify()
	return sum, nil
}

// RefreshPeerAddresses updates stored addresses of paired peers whose NodeID
// and pinned TLS certificate fingerprint match a freshly discovered LAN node
// with a new host:port (for example after a DHCP change or port restart).
func (n *Node) RefreshPeerAddresses(ctx context.Context) int {
	if n.discovery == nil {
		return 0
	}
	disc := n.discovery.List()
	if len(disc) == 0 {
		return 0
	}
	paired, err := n.store.ListPairedPeers(ctx)
	if err != nil {
		return 0
	}
	byID := make(map[identity.NodeID]storage.PairedPeer, len(paired))
	for _, p := range paired {
		byID[p.NodeID] = p
	}
	updated := 0
	for _, d := range disc {
		p, ok := byID[d.NodeID]
		if !ok || d.PeerAddr == "" {
			continue
		}
		if !strings.EqualFold(strings.TrimSpace(d.CertSHA256), strings.TrimSpace(p.CertSHA256)) {
			continue
		}
		if d.MyGoNodeID != "" && d.MyGoNodeID != p.MyGoNodeID {
			if changed, uerr := n.store.UpdatePeerMyGoNodeID(ctx, d.NodeID, d.MyGoNodeID); uerr == nil && changed {
				n.onBridgePeersUpdated(nil, nil)
			}
		}
		if norm := storage.NormalizePeerAddress(d.PeerAddr); norm != "" && !storage.IsInvalidProxyOrReservedAddress(norm) {
			known := false
			for _, a := range p.RankedEffectiveAddresses() {
				if strings.EqualFold(a, norm) {
					known = true
					break
				}
			}
			if !known {
				if _, err := n.store.SyncPeerRemoteEndpoints(ctx, d.NodeID, []storage.PeerEndpoint{{
					Addr:   norm,
					Kind:   storage.EndpointKindLAN,
					Source: storage.EndpointSourceLANDiscovery,
				}}, false); err == nil {
					updated++
				}
				pid := d.NodeID
				n.runTrackedBg(func(bg context.Context) {
					pctx, cancel := context.WithTimeout(bg, 4*time.Second)
					defer cancel()
					_, _ = n.ProbePeer(pctx, pid)
				})
			}
		}
		n.Downloads.replay(d.NodeID)
		if dn, valid := peer.ValidateDisplayName(d.DisplayName); valid && dn != p.DisplayName {
			pid := d.NodeID
			n.runTrackedBg(func(bg context.Context) {
				pctx, cancel := context.WithTimeout(bg, 4*time.Second)
				defer cancel()
				_, _ = n.ProbePeer(pctx, pid)
			})
		}
	}
	return updated
}

// SyncCycle runs one maintenance round: purges expired caches and recovery
// entries, announces changed local endpoints, refreshes discovered LAN
// addresses, reconciles paired peer catalogs, runs the symmetric peer sync
// engine (never auto-resuming paused_warning), runs bidirectional user-data
// sync for online peers with CanSyncUserdata enabled, and triggers any elapsed
// scheduled backup rules.
func (n *Node) SyncCycle(ctx context.Context) {
	_, _ = n.store.PurgeExpiredCaches(ctx)
	_, _, _ = n.PurgeExpiredOptimizerRecoveries(ctx)
	if n.peersync != nil {
		_, _, _ = n.peersync.PurgeExpiredRecoveries(ctx)
	}
	n.announceEndpointsAsync()
	n.RefreshPeerAddresses(ctx)
	peers, err := n.store.ListPairedPeers(ctx)
	if err != nil || len(peers) == 0 {
		return
	}
	_, _ = n.SyncAllPeers(ctx)
	_ = n.runPeerSyncCycle(ctx)
	appliedUD := 0
	for _, p := range peers {
		if len(p.EffectiveAddresses()) == 0 {
			continue
		}
		fresh, err := n.store.GetPairedPeer(ctx, p.NodeID)
		if err != nil || !fresh.Online || len(fresh.EffectiveAddresses()) == 0 {
			continue
		}
		sctx, cancel := context.WithTimeout(ctx, 15*time.Second)
		applied, _ := backup.SyncUserdataFromPeer(sctx, n.store, n.peerID, fresh)
		_, _ = backup.PushUserdataToPeer(sctx, n.store, n.peerID, fresh)
		cancel()
		appliedUD += applied
	}
	if appliedUD > 0 {
		n.notify()
	}
	n.RunScheduledBackups(ctx)
}

func (n *Node) runBackgroundSyncLoop(ctx context.Context) {
	ticker := time.NewTicker(60 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			n.SyncCycle(ctx)
		}
	}
}

// PeerServer returns the authenticated listener for host route registration before serving requests.
func (n *Node) PeerServer() *peer.Server { return n.peerSrv }
