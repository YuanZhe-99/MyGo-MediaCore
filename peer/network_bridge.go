package peer

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"sort"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/YuanZhe-99/MyGo-Network/bridge"
)

// materialDigest hashes a structured snapshot, including map keys in canonical order.
func materialDigest(v any) string {
	data, _ := json.Marshal(v)
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// cloneBridgePeers isolates nested path and service metadata for asynchronous consumers.
func cloneBridgePeers(in []bridge.PeerRecord) []bridge.PeerRecord {
	if in == nil {
		return nil
	}
	out := bridge.SplitPeerPaths(in)
	for i := range out {
		p := &out[i]
		p.IPv4s = slices.Clone(p.IPv4s)
		p.IPv6s = slices.Clone(p.IPv6s)
		p.NetworkIDs = slices.Clone(p.NetworkIDs)
		p.PublicNetIDs = slices.Clone(p.PublicNetIDs)
		p.Services = slices.Clone(p.Services)
		for j := range p.Services {
			s := &p.Services[j]
			s.Protos = slices.Clone(s.Protos)
			s.Meta = maps.Clone(s.Meta)
		}
	}
	return out
}

// bridgeSnapshotDigest excludes counters, latency and ordering from address and trust changes.
func bridgeSnapshotDigest(st *bridge.Status, peers []bridge.PeerRecord) string {
	var status bridge.Status
	if st != nil {
		status = *st
		status.ConnectedApps = nil
		status.Capabilities = slices.Sorted(slices.Values(st.Capabilities))
		status.Networks = slices.Clone(st.Networks)
		for i := range status.Networks {
			status.Networks[i].PeerCount = 0
		}
		sort.Slice(status.Networks, func(i, j int) bool { return status.Networks[i].ID < status.Networks[j].ID })
	}
	if peers == nil {
		return materialDigest(status)
	}
	keys := []string{materialDigest(status)}
	for _, p := range cloneBridgePeers(peers) {
		p.RTTMs = 0
		slices.Sort(p.IPv4s)
		slices.Sort(p.IPv6s)
		services := make([]string, 0, len(p.Services))
		for _, svc := range p.Services {
			slices.Sort(svc.Protos)
			services = append(services, materialDigest(svc))
		}
		slices.Sort(services)
		p.Services = nil
		keys = append(keys, materialDigest(p)+materialDigest(services))
	}
	slices.Sort(keys[1:])
	return materialDigest(keys)
}

// clearBridgeLocked withdraws all resources advertised by the previous session.
func (m *NetworkManager) clearBridgeLocked() {
	m.bridgeConnected = false
	m.bridgeReady = false
	m.bridgeServiceReg = false
	m.bridgeRegisteredPort = 0
	m.bridgeActiveLease = false
	m.bridgeStatus = nil
	m.bridgePeers = nil
	m.lastBridgeDigest = ""
	m.bridgeErr = ""
}

// applyServiceLocked keeps legacy delivery independent of the native port receipt.
func (m *NetworkManager) applyServiceLocked(snap bridge.ManagerSnapshot) {
	m.bridgeServiceReg = m.listenerPort != 0 && snap.ServiceRegistered && snap.ServiceError == nil
	m.bridgeRegisteredPort = 0
	if m.bridgeServiceReg {
		m.bridgeRegisteredPort = snap.RegisteredServicePort
	}
	m.bridgeReady = m.bridgeServiceReg && (snap.Status.CallerRouted || bridge.SupportsInboundTCP(*snap.Status) && snap.InboundListening && snap.InboundError == nil)
}

// inboundStatusLocked projects local delivery on a detached copy of the hub snapshot.
// A virtual acceptor needs its own receipt even when another network forwards to loopback.
// prospective allows startup to wait for the service receipt without publishing it.
func (m *NetworkManager) inboundStatusLocked(prospective bool) *bridge.Status {
	st := *m.bridgeStatus
	st.ConnectedApps = nil
	st.Networks = slices.Clone(st.Networks)
	st.Capabilities = slices.Clone(st.Capabilities)
	if !m.bridgeReady {
		for i := range st.Networks {
			st.Networks[i].InboundTCP = false
		}
	}
	if m.listenerLoopback && m.listenerPort != 0 && (prospective || m.bridgeRegisteredPort == m.listenerPort) {
		return bridge.WithLoopbackTCP(&st, m.listenerPort)
	}
	return &st
}

// awaitingInboundLocked keeps standalone startup behind an attainable service registration.
func (m *NetworkManager) awaitingInboundLocked(snap bridge.ManagerSnapshot) bool {
	if m.listenerPort == 0 || m.bridgeReady || snap.ServiceError != nil {
		return false
	}
	if m.listenerLoopback {
		for _, n := range m.inboundStatusLocked(true).Networks {
			if n.InboundTCP {
				return m.bridgeRegisteredPort != m.listenerPort
			}
		}
	}
	return snap.InboundError == nil && (snap.Status.CallerRouted || bridge.SupportsInboundTCP(*snap.Status) && m.cfg.InjectInboundConn != nil)
}

// refreshBridge reads current state after coalescing events so a stale callback cannot restore a session.
func (m *NetworkManager) refreshBridge() {
	m.life.Lock()
	defer m.life.Unlock()
	m.mu.RLock()
	mgr := m.mgr
	allowed := !m.closed && !m.suspended && m.useAppAssistant
	m.mu.RUnlock()
	if mgr == nil || !allowed {
		return
	}
	snap := mgr.Snapshot()
	connected := snap.Enabled && snap.Connected && snap.Status != nil && !snap.Suspended
	digest := ""
	if connected {
		digest = bridgeSnapshotDigest(snap.Status, snap.Peers)
	}
	now := m.nowTime()
	m.mu.Lock()
	changed := digest != m.lastBridgeDigest
	first := !m.initialAssistantDone
	ready := m.bridgeReady
	registered := m.bridgeServiceReg
	registeredPort := m.bridgeRegisteredPort
	if connected {
		m.bridgeConnected = true
		m.bridgeStatus = snap.Status
		m.bridgePeers = bridge.SplitPeerPaths(snap.Peers)
		if snap.Peers == nil {
			m.bridgePeers = nil
		}
		m.lastBridgeDigest = digest
		m.applyServiceLocked(snap)
		m.bridgeActiveLease = snap.LeaseHeldOnHub
		m.bridgeErr = ""
	} else {
		m.clearBridgeLocked()
		if err := snap.LastError; err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, bridge.ErrUnavailable) {
			m.bridgeErr = storage.RedactLog(err.Error())
		}
	}
	if first && snap.State != bridge.ManagerStateConnecting && snap.State != bridge.ManagerStateDisabled && snap.State != bridge.ManagerStateSuspended {
		pending := connected && m.awaitingInboundLocked(snap)
		if !pending {
			m.initialAssistantDone = true
		} else if m.registrationGrace == nil {
			m.registrationGrace = time.AfterFunc(time.Second, func() {
				m.mu.Lock()
				defer m.mu.Unlock()
				if !m.closed && !m.initialAssistantDone {
					m.initialAssistantDone = true
					m.reconcileLocked()
				}
			})
		}
	}
	if changed {
		m.observed = now
		m.resetRoutesLocked()
	}
	inboundChanged := registered != m.bridgeServiceReg || registeredPort != m.bridgeRegisteredPort || ready != m.bridgeReady
	if changed || first && m.initialAssistantDone || inboundChanged {
		m.reconcileLocked()
	}
	m.mu.Unlock()
	if changed {
		m.disc.InvalidateOverlay()
	}
	if changed || inboundChanged {
		m.enqueue(eventBridge)
	}
	m.notifyChanged()
}
