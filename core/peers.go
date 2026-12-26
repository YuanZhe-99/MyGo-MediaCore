package core

import (
	"context"
	"database/sql"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"slices"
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
	ctx, cancel, allowed := n.BackgroundWorkContext(ctx)
	defer cancel()
	if !allowed {
		return false
	}
	curName := strings.TrimSpace(n.Config().DisplayName)
	if curName == "" || len(rec.EffectiveAddresses()) == 0 {
		return false
	}
	if n.displayNameAnnounced(rec.NodeID) == curName {
		return false
	}
	current, session, err := n.store.BeginPeerSession(ctx, rec.NodeID)
	if err != nil {
		return false
	}
	defer session.Close()
	if current.CertSHA256 != rec.CertSHA256 {
		return false
	}
	remoteName, matched, err := peer.AnnounceDisplayNameWithPath(n.peerRequestContext(ctx, current), n.PeerIdentity(), current, curName)
	if err == nil || errors.Is(err, peer.ErrEndpointUnsupported) {
		var changed bool
		err = session.Apply(ctx, func() error {
			if matched.Addr != "" && (matched.Addr != current.Address || matched.NetworkID != "") {
				if err := n.store.TouchPeerEndpoint(ctx, current, matched); err != nil {
					return err
				}
			}
			n.markDisplayNameAnnounced(current.NodeID, curName)
			changed = n.applyPeerDisplayName(ctx, current.NodeID, current.DisplayName, remoteName)
			return nil
		})
		return err == nil && changed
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
	n.RunBackgroundWork(func(bg context.Context) {
		peers, err := n.store.ListPeerBindings(bg)
		if err != nil || len(peers) == 0 {
			return
		}
		var (
			wg      peerBatch
			mu      sync.Mutex
			changed bool
		)
		for _, pr := range peers {
			if len(pr.EffectiveAddresses()) == 0 {
				continue
			}
			rec := pr
			if !wg.start(bg, n, func() {
				pctx, cancel := context.WithTimeout(bg, 8*time.Second)
				defer cancel()
				if n.syncPeerDisplayName(pctx, rec) {
					mu.Lock()
					changed = true
					mu.Unlock()
				}
			}) {
				break
			}
		}
		wg.wait()
		if changed {
			n.notify()
		}
	})
}

// peerRequestContext binds one operation to this node's manager and active path.
func (n *Node) peerRequestContext(ctx context.Context, rec storage.PairedPeer) context.Context {
	ep := storage.PeerEndpoint{Addr: rec.Address}
	for _, candidate := range peer.PeerCandidates(rec) {
		if rec.Address == "" || strings.EqualFold(candidate.Addr, rec.Address) {
			ep = candidate
			break
		}
	}
	return peer.WithPeerEndpoint(ctx, n.networkManager(), ep)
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

// LocalAdvertisedEndpoints returns this node's current classified advertised
// endpoints (host-configured manual addresses first, followed by filtered
// auto-detected LAN, verified mDNS, Tailscale, EasyTier, mesh, and WAN
// endpoints while remote access is running). Hidden overview reads return
// only configured addresses, without waking a native interface provider.
func (n *Node) LocalAdvertisedEndpoints() []peer.AdvertisedEndpoint {
	if n.peerSrv != nil && n.peerSrv.Running() && n.BackgroundWorkAllowed() {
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
	if !n.BackgroundWorkAllowed() {
		return n.LocalAdvertisedEndpoints()
	}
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
		b.WriteString(ep.NetworkID)
		b.WriteByte('|')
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

// announceEndpointsAsync serializes complete snapshots and deliberate withdrawals.
func (n *Node) announceEndpointsAsync() {
	if n.peerSrv == nil || !n.BackgroundWorkAllowed() {
		return
	}
	running := n.peerSrv.Running()
	n.epSyncMu.Lock()
	if !running && !n.epWithdraw {
		n.epSyncMu.Unlock()
		return
	}
	n.epAnnouncePending = true
	if n.epAnnounceRunning {
		n.epSyncMu.Unlock()
		return
	}
	n.epAnnounceRunning = true
	n.epSyncMu.Unlock()

	// The owner must always run its cleanup even if the generation expires before dispatch.
	work, cancel, ok := n.BackgroundWorkContext(n.bgCtx)
	if !ok || !n.RunNodeTask(func(context.Context) {
		defer cancel()
		bg := work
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
			withdraw := n.epWithdraw
			n.epSyncMu.Unlock()

			if n.peerSrv == nil || n.peerSrv.Running() == withdraw {
				continue
			}
			peers, err := n.store.ListPeerBindings(bg)
			if err != nil || !slices.ContainsFunc(peers, func(p storage.PairedPeer) bool { return len(p.EffectiveAddresses()) > 0 }) {
				continue
			}
			eps := []peer.AdvertisedEndpoint{}
			if !withdraw {
				eps = n.peerSrv.AdvertisedEndpoints()
				if len(eps) == 0 {
					continue
				}
			}
			local := n.PeerIdentity()
			dig := local.MyGoNodeID + "\x00" + endpointsDigest(eps)
			n.epSyncMu.Lock()
			if n.epWithdraw != withdraw || n.epAnnouncedDig == dig {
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
			var (
				wg        peerBatch
				mu        sync.Mutex
				changed   bool
				transient bool
			)
			for _, pr := range peers {
				if len(pr.EffectiveAddresses()) == 0 {
					continue
				}
				rec := pr
				key := dig + "\x00" + rec.CertSHA256
				if !n.announcementDue(rec.NodeID, key, n.clock()) {
					mu.Lock()
					transient = transient || n.announcementPending(rec.NodeID)
					mu.Unlock()
					continue
				}
				if !wg.start(bg, n, func() {
					pctx, cancel := context.WithTimeout(bg, 8*time.Second)
					defer cancel()
					rec, session, err := n.store.BeginPeerSession(pctx, rec.NodeID)
					if err != nil {
						mu.Lock()
						transient = true
						mu.Unlock()
						return
					}
					defer session.Close()
					if local.MyGoNodeID != n.MyGoNodeID() {
						return
					}
					remoteEps, matched, err := peer.AnnounceEndpointsWithPath(n.peerRequestContext(pctx, rec), local, rec, eps)
					if err != nil {
						terminal := errors.Is(err, peer.ErrEndpointUnsupported) || errors.Is(err, peer.ErrPeerRevoked)
						if bg.Err() == nil {
							n.recordAnnouncement(rec.NodeID, key, n.clock(), terminal)
						}
						if !terminal {
							mu.Lock()
							transient = true
							mu.Unlock()
						}
						return
					}
					var updated bool
					err = session.Apply(pctx, func() error {
						if matched.Addr != "" && (matched.Addr != rec.Address || matched.NetworkID != "") {
							if e := n.store.TouchPeerEndpoint(pctx, rec, matched); e != nil {
								return e
							}
						}
						var writeErr error
						updated, writeErr = n.applyRemoteAdvertisedEndpoints(pctx, rec.NodeID, matched.Addr, remoteEps)
						return writeErr
					})
					n.recordAnnouncement(rec.NodeID, key, n.clock(), err == nil)
					mu.Lock()
					changed = changed || updated
					transient = transient || err != nil
					mu.Unlock()
				}) {
					break
				}
			}
			wg.wait()
			if transient || bg.Err() != nil {
				clearDigest()
			}
			if changed {
				n.notify()
			}
		}
	}) {
		cancel()
		n.epSyncMu.Lock()
		n.epAnnounceRunning = false
		n.epSyncMu.Unlock()
	}
}

// applyRemoteAdvertisedEndpoints preserves existing owners when the sender omitted
// the field or supplied only invalid candidates. A present empty array is authoritative.
func (n *Node) applyRemoteAdvertisedEndpoints(ctx context.Context, peerID identity.NodeID, connectedAddr string, eps []peer.AdvertisedEndpoint) (bool, error) {
	if peerID == "" || eps == nil {
		return false, nil
	}
	var filtered []storage.PeerEndpoint
	if len(eps) > 0 {
		filtered = peer.FilterRemoteEndpoints(eps, storage.IsLoopbackPeerAddress(connectedAddr))
		if len(filtered) == 0 {
			return false, nil
		}
	}
	_, changed, err := n.store.SyncPeerRemoteEndpointsChanged(ctx, peerID, filtered, true)
	return changed, err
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
func (n *Node) CreatePairingInvite(ctx context.Context) (peer.PairingInvite, error) {
	n.listenerMu.Lock()
	defer n.listenerMu.Unlock()
	if err := ctx.Err(); err != nil {
		return peer.PairingInvite{}, err
	}
	return n.peerSrv.IssuePairingInvite(5 * time.Minute)
}

// PairWithPeer connects to a remote Media Core node over TLS 1.3 using a single
// address, a comma/semicolon/newline-separated list of addresses (e.g. LAN,
// Tailscale, EasyTier), a unified 4x4 MyGo NodeID (resolved via EasyTier MyGo
// App Network Assistant or standalone EasyTier), or a <scheme>://pair?... URI
// (optionally followed by extra whitespace/newline-separated fallback addresses),
// plus a 6-digit single-use code and optional pinned SHA-256 fingerprint.
func (n *Node) PairWithPeer(ctx context.Context, addr, code, expectedCertSHA256 string) (storage.PairedPeer, error) {
	ctx, cancel := context.WithTimeout(ctx, peer.PairingTimeout)
	defer cancel()
	intent := peer.PairingIntent{Source: "manual", CertSHA256: expectedCertSHA256}
	trimmed := strings.TrimSpace(addr)
	var addrs []string
	if strings.HasPrefix(strings.ToLower(trimmed), domain.Current().Scheme+"://") {
		fields := strings.Fields(trimmed)
		uAddrs, uFP, uCode, ok := peer.ParsePairingURIAll(fields[0])
		if !ok {
			return storage.PairedPeer{}, errors.New("core: invalid pairing invitation")
		}
		u, _ := url.Parse(fields[0])
		q, err := url.ParseQuery(u.RawQuery)
		if err != nil {
			return storage.PairedPeer{}, errors.New("core: invalid pairing invitation")
		}
		for _, key := range []string{"node", "mg", "fp", "code"} {
			if q.Has(key) && (len(q[key]) != 1 || strings.TrimSpace(q.Get(key)) == "") {
				return storage.PairedPeer{}, errors.New("core: ambiguous pairing invitation")
			}
		}
		intent.Source = "invite"
		intent.NodeID = identity.NodeID(q.Get("node"))
		intent.MyGoNodeID = q.Get("mg")
		if uFP != "" {
			intent.CertSHA256 = uFP
		}
		code = uCode
		addrs = uAddrs
		for _, extra := range fields[1:] {
			addrs = append(addrs, storage.ParsePeerAddresses(extra)...)
		}
	} else if target, err := nodeid.ParseTarget(trimmed); err == nil && target.Kind == nodeid.KindNodeID {
		intent.MyGoNodeID = target.NodeID.Hex()
		nm := n.networkManager()
		if nm != nil {
			intent.Resolved = nm.ResolveTargetEndpoints(ctx, target.NodeID, 0)
		} else {
			// A LAN lookup supplies discovered paths. A manual preview also has
			// a device ID, so that field alone cannot identify a resolved path.
			for _, addr := range n.resolveLANNodeIDAddrs(ctx, target.NodeID) {
				intent.Resolved = append(intent.Resolved, storage.PeerEndpoint{Addr: addr, Source: storage.EndpointSourceLANDiscovery})
			}
		}
		if ctx.Err() != nil {
			return storage.PairedPeer{}, ctx.Err()
		}
		if nm != n.networkManager() {
			return storage.PairedPeer{}, context.Canceled
		}
		if len(intent.Resolved) > 0 {
			return n.pairOnManager(ctx, intent, code, nm)
		}
		return storage.PairedPeer{}, errors.New("core: unable to resolve overlay endpoints for that MyGo NodeID")
	}
	if len(addrs) == 0 {
		addrs = storage.ParsePeerAddresses(trimmed)
	}
	intent.Addresses = addrs
	return n.PairWithIntent(ctx, intent, code)
}

// PairWithPeerAddrs connects to a remote Media Core node across multiple
// candidate addresses in parallel, completes pairing once against the first
// matching address and stores the verified peer record.
func (n *Node) PairWithPeerAddrs(ctx context.Context, addrs []string, code, expectedCertSHA256 string) (storage.PairedPeer, error) {
	return n.PairWithIntent(ctx, peer.PairingIntent{Source: "manual", Addresses: addrs, CertSHA256: expectedCertSHA256}, code)
}

// PreviewPairing resolves a selected card without sending or consuming a code.
// Present the complete result for confirmation and discard it on any target edit.
func (n *Node) PreviewPairing(ctx context.Context, intent peer.PairingIntent) (peer.PairingIntent, error) {
	return peer.PreviewPairing(ctx, n.PeerIdentity(), intent, n.networkManager())
}

// PairWithIntent verifies the selection before submitting a single-use code
// and resets only the matching session after a verified response.
func (n *Node) PairWithIntent(ctx context.Context, intent peer.PairingIntent, code string) (storage.PairedPeer, error) {
	ctx, cancel := context.WithTimeout(ctx, peer.PairingTimeout)
	defer cancel()
	return n.pairOnManager(ctx, intent, code, n.networkManager())
}

// pairOnManager keeps the manager used for resolution through the final TLS exchange.
func (n *Node) pairOnManager(ctx context.Context, intent peer.PairingIntent, code string, nm *peer.NetworkManager) (storage.PairedPeer, error) {
	rec, err := n.peerSrv.PairAndStore(ctx, intent, code, nm)
	if err != nil {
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
	n.epSyncMu.Lock()
	delete(n.epReceipts, peerID)
	n.epAnnouncedDig = ""
	n.epSyncMu.Unlock()
	n.RunBackgroundWork(func(bg context.Context) {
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
	if len(paired) > 0 {
		all, err := n.store.PeerPermissions(ctx)
		if err != nil {
			return PeerOverview{}, err
		}
		for _, p := range paired {
			perms[p.NodeID] = all[p.NodeID]
		}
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
		RemoteAccessEnabled: n.PeerListenAddr() != "",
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

// probePeerOnce tests live mTLS connectivity to peerNodeID across all tiers
// (Tier 1 > Tier 2 > Tier 3), refreshes the peer's advertised endpoints,
// purges certificate-mismatched auto endpoints, and updates online state/RTT.
func (n *Node) probePeerOnce(ctx context.Context, peerNodeID identity.NodeID) (int, error) {
	ctx, cancel, ok := n.BackgroundWorkContext(ctx)
	defer cancel()
	if !ok {
		return 0, ctx.Err()
	}
	rec, session, err := n.store.BeginPeerSession(ctx, peerNodeID)
	if err != nil {
		return 0, err
	}
	defer session.Close()
	localName := strings.TrimSpace(n.Config().DisplayName)
	info, err := peer.PingPeerInfoWithName(n.peerRequestContext(ctx, rec), n.PeerIdentity(), localName, rec)
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	if err != nil {
		if errors.Is(err, peer.ErrPeerRevoked) {
			return 0, n.confirmRemoteRevocation(ctx, rec, session)
		}
		if errors.Is(err, peer.ErrPeerForbidden) {
			return 0, err
		}
		committed := false
		writeErr := session.ObserveOutbound(ctx, false, func() error {
			committed = true
			if len(info.ProbeResults) == 0 && len(info.CertMismatchAddrs) == 0 {
				return nil
			}
			_, e := n.store.RecordPeerEndpointProbes(ctx, peerNodeID, "", info.ProbeResults, info.CertMismatchAddrs)
			return e
		})
		if writeErr != nil {
			return 0, errors.Join(err, writeErr)
		}
		if committed && (rec.Online || len(info.CertMismatchAddrs) > 0) {
			n.notify()
		}
		return 0, err
	}
	var committed, identityChanged bool
	err = session.ObserveOutbound(ctx, true, func() error {
		if _, e := n.applyRemoteAdvertisedEndpoints(ctx, peerNodeID, info.MatchedAddr, info.AdvertisedEndpoints); e != nil {
			return e
		}
		if info.Recovered && (info.AdvertisedEndpoints == nil || len(info.AdvertisedEndpoints) > 0) {
			if _, _, e := n.store.SyncPeerRemoteEndpointsChanged(ctx, peerNodeID, []storage.PeerEndpoint{info.MatchedEndpoint}, false); e != nil {
				return e
			}
		}
		if info.MyGoNodeID != "" {
			var e error
			identityChanged, e = n.store.UpdatePeerMyGoNodeID(ctx, peerNodeID, info.MyGoNodeID)
			if e != nil {
				return e
			}
		}
		if _, e := n.store.RecordPeerEndpointProbes(ctx, peerNodeID, info.MatchedAddr, info.ProbeResults, info.CertMismatchAddrs); e != nil {
			return e
		}
		n.applyPeerDisplayName(ctx, peerNodeID, rec.DisplayName, info.DisplayName)
		committed = true
		return n.store.SetPeerRTT(ctx, peerNodeID, info.RTTMs)
	})
	if err != nil {
		return 0, err
	}
	if !committed {
		return info.RTTMs, nil
	}
	if identityChanged {
		n.onBridgePeersUpdated(nil, nil)
	}
	if localName != "" && info.NameHeaderSeen {
		n.markDisplayNameAnnounced(peerNodeID, localName)
	}
	n.setPeerRTTTime(peerNodeID, n.clock().UTC())
	n.Downloads.replay(peerNodeID)
	if n.peersync != nil {
		pid := peerNodeID
		n.RunBackgroundWork(func(bg context.Context) {
			n.peersync.RetryPendingOutgoingRequests(bg, pid)
		})
	}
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
	rec, session, err := n.store.BeginPeerSession(ctx, peerNodeID)
	if errors.Is(err, sql.ErrNoRows) {
		if !identity.ValidID(string(peerNodeID)) || peerNodeID == n.Config().NodeID {
			return errors.New("core: invalid peer ID")
		}
		return n.store.RetryUnpairedCleanup(ctx, peerNodeID, func() error { return n.revokePeerLocal(ctx, peerNodeID, "") })
	}
	if err != nil {
		return err
	}
	defer session.Close()
	if len(rec.EffectiveAddresses()) > 0 {
		_ = peer.NotifyUnpair(n.peerRequestContext(ctx, rec), n.PeerIdentity(), rec)
	}
	err = session.Apply(ctx, func() error { return n.revokePeerLocal(ctx, peerNodeID, rec.DisplayName) })
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	return err
}

// revokePeerLocal runs under the pairing commit lock. Remove trust before
// touching cached files so a failed trust deletion keeps those files intact.
func (n *Node) revokePeerLocal(ctx context.Context, peerNodeID identity.NodeID, peerName string) error {
	if err := n.store.RemovePairedPeer(ctx, peerNodeID); err != nil {
		return err
	}
	n.epSyncMu.Lock()
	delete(n.epReceipts, peerNodeID)
	n.epSyncMu.Unlock()
	if n.peersync != nil {
		n.peersync.OnPeerRevoked(ctx, peerNodeID)
	}
	cachedFiles, cleanupErr := n.store.DeleteOfflineCacheFilesForOrigin(ctx, peerNodeID)
	for _, pair := range cachedFiles {
		parts := strings.SplitN(pair, "\x00", 2)
		if len(parts) == 2 && parts[0] != "" && parts[1] != "" {
			if err := os.Remove(filepath.Join(parts[0], filepath.FromSlash(parts[1]))); err != nil && !errors.Is(err, os.ErrNotExist) {
				cleanupErr = errors.Join(cleanupErr, errors.New("core: offline file removal failed"))
			}
		}
	}
	if n.Downloads != nil {
		if err := n.Downloads.Queue.Revoke(ctx, string(peerNodeID)); err != nil {
			cleanupErr = errors.Join(cleanupErr, err)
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
		cleanupErr = errors.Join(cleanupErr, n.store.ResolveSyncTasksForLibrary(ctx, "", peerName))
	}
	n.notify()
	return cleanupErr
}

// confirmRemoteRevocation requires a fresh pinned lookup and a still-current
// session. Failed confirmation never counts as a completed revocation.
func (n *Node) confirmRemoteRevocation(ctx context.Context, rec storage.PairedPeer, session *storage.PeerSession) error {
	if shouldSkipAutoRevoke(ctx) {
		return peer.ErrPeerRevoked
	}
	if err := peer.ConfirmPeerRevocation(n.peerRequestContext(ctx, rec), n.PeerIdentity(), rec); err != nil {
		return err
	}
	if err := session.Apply(ctx, func() error { return n.removeRemotePeer(ctx, rec.NodeID, rec.DisplayName) }); err != nil {
		return err
	}
	return peer.ErrPeerRevoked
}

// handleRemotePeerRevoked handles authenticated unpair and independently
// confirmed sync notices. Both dispatchers hold the peer's session guard.
func (n *Node) handleRemotePeerRevoked(ctx context.Context, peerNodeID identity.NodeID, fallbackName string) {
	// Shutdown can force-close the transport before a synchronous cleanup
	// finishes. Keep the databases open until the admitted callback exits.
	n.syncWakeMu.Lock()
	if n.syncWakeClosed {
		n.syncWakeMu.Unlock()
		return
	}
	n.syncWakeWg.Add(1)
	n.syncWakeMu.Unlock()
	defer n.syncWakeWg.Done()
	_ = n.removeRemotePeer(ctx, peerNodeID, fallbackName)
}

// removeRemotePeer reports cleanup failure without emitting a success notice.
func (n *Node) removeRemotePeer(ctx context.Context, peerNodeID identity.NodeID, fallbackName string) error {
	rec, err := n.store.GetPairedPeer(ctx, peerNodeID)
	if err != nil {
		return err
	}
	name := strings.TrimSpace(rec.DisplayName)
	if name == "" {
		name = strings.TrimSpace(fallbackName)
	}
	if err := n.revokePeerLocal(ctx, peerNodeID, name); err != nil {
		_, _ = n.store.CreateTask(context.WithoutCancel(ctx), storage.TaskRecord{Kind: "sync", Title: "Peer cleanup", Status: "failed", Detail: storage.RedactLog(err.Error())})
		return err
	}
	n.mu.RLock()
	cb := n.peerRevokedNotifier
	n.mu.RUnlock()
	if cb != nil {
		cb(peerNodeID, name)
	}
	return nil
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
			sctx, cancel := context.WithTimeout(n.peerRequestContext(ctx, p), 15*time.Second)
			_, _ = backup.SyncUserdataFromPeer(sctx, n.store, n.PeerIdentity(), p)
			_, _ = backup.PushUserdataToPeer(sctx, n.store, n.PeerIdentity(), p)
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
	ctx, cancel, ok := n.BackgroundWorkContext(ctx)
	defer cancel()
	if !ok {
		return 0
	}
	if n.discovery == nil {
		return 0
	}
	disc := n.discovery.List()
	if len(disc) == 0 {
		return 0
	}
	paired, err := n.store.ListPeerBindings(ctx)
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
		probe := d.MyGoNodeID != "" && d.MyGoNodeID != p.MyGoNodeID
		if norm := storage.NormalizePeerAddress(d.PeerAddr); norm != "" && !storage.IsInvalidProxyOrReservedAddress(norm) {
			known := false
			for _, ep := range peer.PeerCandidates(p) {
				if ep.NetworkID == "" && strings.EqualFold(ep.Addr, norm) {
					known = true
					break
				}
			}
			if !known {
				changed, err := n.commitLANAddress(ctx, p, norm)
				if err != nil {
					continue
				}
				if changed {
					updated++
				}
				probe = true
			}
		}
		n.Downloads.replay(d.NodeID)
		if dn, valid := peer.ValidateDisplayName(d.DisplayName); probe || valid && dn != p.DisplayName {
			pid := d.NodeID
			n.RunBackgroundWork(func(bg context.Context) {
				pctx, cancel := context.WithTimeout(bg, 4*time.Second)
				defer cancel()
				_, _ = n.ProbePeer(pctx, pid)
			})
		}
	}
	return updated
}

// commitLANAddress rechecks the discovery pin against a live pairing before committing.
func (n *Node) commitLANAddress(ctx context.Context, observed storage.PairedPeer, addr string) (bool, error) {
	current, session, err := n.store.BeginPeerSession(ctx, observed.NodeID)
	if err != nil {
		return false, err
	}
	defer session.Close()
	if current.CertSHA256 == "" || !strings.EqualFold(current.CertSHA256, observed.CertSHA256) || current.MyGoNodeID != observed.MyGoNodeID {
		return false, peer.ErrPairIdentityMismatch
	}
	var changed bool
	err = session.Apply(ctx, func() error {
		var writeErr error
		_, changed, writeErr = n.store.SyncPeerRemoteEndpointsChanged(ctx, observed.NodeID, []storage.PeerEndpoint{{Addr: addr, Kind: storage.EndpointKindLAN, Source: storage.EndpointSourceLANDiscovery}}, false)
		return writeErr
	})
	return changed, err
}

// SyncCycle runs one maintenance round: purges expired caches and recovery
// entries, announces changed local endpoints, refreshes discovered LAN
// addresses, reconciles paired peer catalogs, runs the symmetric peer sync
// engine (never auto-resuming paused_warning), runs bidirectional user-data
// sync for online peers with CanSyncUserdata enabled, and triggers any elapsed
// scheduled backup rules.
func (n *Node) SyncCycle(ctx context.Context) {
	ctx, cancel, ok := n.BackgroundWorkContext(ctx)
	defer cancel()
	if !ok {
		return
	}
	_, _ = n.store.PurgeExpiredCaches(ctx)
	_, _, _ = n.PurgeExpiredOptimizerRecoveries(ctx)
	if n.peersync != nil {
		_, _, _ = n.peersync.PurgeExpiredRecoveries(ctx)
	}
	peers, err := n.store.ListPairedPeers(ctx)
	if err != nil || len(peers) == 0 {
		return
	}
	n.RefreshPeerAddresses(ctx)
	n.announceEndpointsAsync()
	_, _ = n.SyncAllPeers(ctx)
	_ = n.runPeerSyncCycle(ctx)
	appliedUD := 0
	for _, p := range peers {
		fresh, err := n.store.GetPairedPeer(ctx, p.NodeID)
		if err != nil || !fresh.Online || len(fresh.EffectiveAddresses()) == 0 {
			continue
		}
		sctx, cancel := context.WithTimeout(n.peerRequestContext(ctx, fresh), 15*time.Second)
		applied, _ := backup.SyncUserdataFromPeer(sctx, n.store, n.PeerIdentity(), fresh)
		_, _ = backup.PushUserdataToPeer(sctx, n.store, n.PeerIdentity(), fresh)
		cancel()
		appliedUD += applied
	}
	if appliedUD > 0 {
		n.notify()
	}
	n.RunScheduledBackups(ctx)
}

// PeerServer returns the authenticated listener for host route registration before serving requests.
func (n *Node) PeerServer() *peer.Server { return n.peerSrv }
