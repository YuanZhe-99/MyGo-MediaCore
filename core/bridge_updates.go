package core

import (
	"context"
	"reflect"
	"slices"
	"sync"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/YuanZhe-99/MyGo-Network/bridge"
)

// bridgeQueue owns one running reconciliation and the latest pending manager.
type bridgeQueue struct {
	mu      sync.Mutex
	wake    chan struct{}
	next    *peer.NetworkManager
	cancel  context.CancelFunc
	refresh bool
}

// bridgeUpdate holds the worker's detached snapshot and its route lifetime.
type bridgeUpdate struct {
	manager *peer.NetworkManager
	route   context.Context
	status  *bridge.Status
	records []bridge.PeerRecord
}

// onBridgePeersUpdated requests a fresh pairing index after pairing or identity changes.
func (n *Node) onBridgePeersUpdated(_ *bridge.Status, _ []bridge.PeerRecord) {
	nm := n.networkManager()
	if nm == nil || !n.BackgroundWorkAllowed() {
		return
	}
	n.queueBridge(nm, true)
}

// enqueueBridge accepts only the currently published manager's updates.
func (n *Node) enqueueBridge(nm *peer.NetworkManager, st *bridge.Status, records []bridge.PeerRecord) {
	// Preserve the need to reload persisted sources if a reconnect overtakes a disconnect.
	n.queueBridge(nm, st == nil || records == nil)
}

// queueBridge cancels superseded work before publishing the next version.
func (n *Node) queueBridge(manager *peer.NetworkManager, refresh bool) {
	q := &n.bridgeUpdates
	q.mu.Lock()
	defer q.mu.Unlock()
	if manager == nil || n.store == nil || n.networkManager() != manager || !n.BackgroundWorkAllowed() {
		return
	}
	if q.cancel != nil {
		q.cancel()
	}
	q.next = manager
	q.refresh = q.refresh || refresh
	signalWork(q.wake)
}

// bridgeIndex groups paths once per device so unchanged devices require no I/O.
func bridgeIndex(records []bridge.PeerRecord) map[string][]bridge.PeerRecord {
	index := make(map[string][]bridge.PeerRecord)
	for _, record := range records {
		if !record.NodeID.IsZero() {
			record.RTTMs = 0
			record.Paths = slices.Clone(record.Paths)
			for i := range record.Paths {
				record.Paths[i].RTTMs = 0
			}
			key := record.NodeID.Hex()
			index[key] = append(index[key], record)
		}
	}
	return index
}

// bridgeState retains the last completed comparison and its pairing index.
type bridgeState struct {
	last     *bridgeUpdate
	previous map[string][]bridge.PeerRecord
	paired   map[string][]bridgeBinding
	pending  map[string]bool
}

// bridgeBinding identifies the trust record used to select a device.
type bridgeBinding struct {
	id       identity.NodeID
	pin      string
	pairedAt time.Time
}

// bridgeChangedDevices visits only the watch sets, independent of the pairing count.
func bridgeChangedDevices(previous, next map[string][]bridge.PeerRecord, all bool) map[string]bool {
	keys := make(map[string]bool)
	for key, rows := range next {
		if all || !reflect.DeepEqual(previous[key], rows) {
			keys[key] = true
		}
	}
	for key := range previous {
		if len(next[key]) == 0 {
			keys[key] = true
		}
	}
	return keys
}

// bridgeLoop reads the current view after coalescing so delayed callbacks cannot
// attach old records to a replacement route. Only the worker touches state.
func (n *Node) bridgeLoop(bg context.Context) {
	q := &n.bridgeUpdates
	var state bridgeState
	for {
		select {
		case <-bg.Done():
			return
		case <-q.wake:
		}
		q.mu.Lock()
		manager, refresh := q.next, q.refresh
		q.next, q.refresh = nil, false
		gen, _ := n.workGeneration()
		if manager == nil || gen == nil || manager != n.networkManager() {
			q.mu.Unlock()
			continue
		}
		ctx, cancel := context.WithTimeout(gen, 4*time.Second)
		q.cancel = cancel
		q.mu.Unlock()
		u := &bridgeUpdate{manager: manager, route: manager.RouteContext()}
		u.status, u.records = u.manager.BridgeDiscoverySnapshot()
		// A completed peer list publishes its own event, including the first empty list.
		stop := context.AfterFunc(u.route, cancel)
		n.reconcileBridge(ctx, &state, u, refresh)
		stop()
		cancel()
	}
}

// reconcileBridge withdraws persisted bridge sources only from a complete view.
func (n *Node) reconcileBridge(ctx context.Context, state *bridgeState, u *bridgeUpdate, refresh bool) {
	if ctx.Err() != nil || u.route.Err() != nil || u.manager != n.networkManager() {
		if refresh {
			state.paired = nil
		}
		return
	}
	last := state.last
	newManager := last == nil || last.manager != u.manager
	if u.status != nil {
		st := *u.status
		st.Networks = append([]bridge.NetworkStatus(nil), st.Networks...)
		st.ConnectedApps = nil
		for i := range st.Networks {
			st.Networks[i].PeerCount = 0
		}
		u.status = &st
	}
	localChanged := newManager || !reflect.DeepEqual(last.status, u.status)
	if localChanged && ctx.Err() == nil {
		n.announceEndpointsAsync()
	}
	if u.status == nil || u.records == nil {
		*state = bridgeState{}
		return
	}
	index := bridgeIndex(u.records)
	refresh = refresh || newManager || state.paired == nil
	keys := bridgeChangedDevices(state.previous, index, refresh || localChanged)
	// A canceled round may have committed only a prefix. Revisit those devices
	// even if the next view is identical to the last completed one.
	for key := range state.pending {
		keys[key] = true
	}
	if refresh {
		peers, err := n.store.ListPeerBindings(ctx)
		if err != nil {
			state.paired = nil
			return
		}
		state.paired = make(map[string][]bridgeBinding)
		for _, p := range peers {
			if key := identity.NormalizeMyGoNodeID(p.MyGoNodeID); key != "" {
				state.paired[key] = append(state.paired[key], bridgeBinding{p.NodeID, p.CertSHA256, p.PairedAt})
				for _, ep := range p.RemoteEndpoints {
					if ep.Source == storage.EndpointSourceBridge {
						keys[key] = true
						break
					}
				}
			}
		}
	}
	var changed []string
	failed := false
	state.pending = keys
	for key := range keys {
		if ctx.Err() != nil {
			break
		}
		for _, binding := range state.paired[key] {
			if ctx.Err() != nil || u.manager != n.networkManager() {
				break
			}
			if updated, err := n.applyBridgeUpdate(ctx, u, binding, key, index[key]); err != nil {
				failed = true
			} else if updated {
				changed = append(changed, key)
			}
		}
	}
	if ctx.Err() == nil && u.route.Err() == nil && u.manager == n.networkManager() {
		if failed {
			state.paired = nil
		} else {
			state.previous, state.last = index, u
			state.pending = nil
		}
		if len(changed) > 0 {
			n.notify()
		}
		n.mu.RLock()
		mobile := n.mobileClient
		n.mu.RUnlock()
		if mobile && len(changed) > 0 {
			n.routesReady(u.manager, changed)
		} else if !mobile && (len(changed) > 0 || newManager) {
			signalWork(n.resumeUpdates)
		}
	}
}

// applyBridgeUpdate checks ownership again after projecting a detached device snapshot.
func (n *Node) applyBridgeUpdate(ctx context.Context, u *bridgeUpdate, binding bridgeBinding, key string, records []bridge.PeerRecord) (bool, error) {
	p, session, err := n.store.BeginPeerSession(ctx, binding.id)
	if err != nil {
		return false, err
	}
	defer session.Close()
	if p.MyGoNodeID != key || p.CertSHA256 != binding.pin || !p.PairedAt.Equal(binding.pairedAt) {
		return false, context.Canceled
	}
	if records == nil && u.records != nil {
		// The full view omitted this device. No resolver call is needed.
		records = []bridge.PeerRecord{}
	}
	eps, authoritative := u.manager.BridgeProjection(u.status, records, p.CertSHA256)
	if !authoritative {
		return false, context.Canceled
	}
	return n.commitBridge(ctx, u, session, key, eps)
}

// commitBridge ties SQL cancellation directly to route retirement. Session.Apply
// may wait for an unpair callback that needs networkMu, so never hold it here.
func (n *Node) commitBridge(ctx context.Context, u *bridgeUpdate, session *storage.PeerSession, key string, eps []storage.PeerEndpoint) (bool, error) {
	write, cancel := context.WithCancel(u.route)
	defer cancel()
	stop := context.AfterFunc(ctx, cancel)
	defer stop()
	if ctx.Err() != nil || u.route.Err() != nil || u.manager != n.networkManager() || u.route != u.manager.RouteContext() {
		return false, context.Canceled
	}
	return session.SyncBridgeEndpoints(write, key, eps)
}
