package peer

import (
	"context"
	"net"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/YuanZhe-99/MyGo-Network/androidbridge"
	"github.com/YuanZhe-99/MyGo-Network/bridge"
	"github.com/YuanZhe-99/MyGo-Network/peerdisc"
)

// signalNetwork coalesces changes without blocking library callbacks.
func signalNetwork(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// Start publishes one manager and synchronously aligns all resources to the initial policy.
func (m *NetworkManager) Start(parent context.Context) {
	if parent == nil {
		parent = context.Background()
	}
	port, loop, name := m.hostService()
	m.life.Lock()
	defer m.life.Unlock()
	m.mu.Lock()
	if m.started || m.closed || parent.Err() != nil {
		m.mu.Unlock()
		return
	}
	m.started = true
	m.listenerPort, m.listenerLoopback, m.serviceNameFallback = port, loop, name
	m.runCtx, m.runCancel = context.WithCancel(parent)
	m.suspended = m.idleLocked()
	m.initialAssistantDone = !m.useAppAssistant || m.suspended
	reg, key := m.buildServiceRegistrationLocked()
	m.lastServiceKey = key
	cfg := bridge.ManagerConfig{Client: m.client, AppID: m.cfg.AppID, AppName: m.cfg.AppName, Service: reg,
		InitialForeground: m.foreground, BackgroundPolicy: m.bgPolicy, Disabled: !m.useAppAssistant || m.suspended,
		IdleGrace: m.cfg.IdleGrace, ReconnectInitial: 200 * time.Millisecond, ReconnectMax: 10 * time.Second,
		ListenFilter: bridge.DataplaneNeedsInboundForward, OnUpdate: func(bridge.ManagerSnapshot) { signalNetwork(m.bridgeDirty) }}
	// Capture the owner before starting any streams. A late close must not unbind its successor.
	if native, ok := androidbridge.CurrentProvider().(androidbridge.BridgeIdleSuspender); ok {
		cfg.OnClose = native.CloseBridge
		if m.cfg.OnIdleSuspend == nil {
			cfg.OnIdleSuspend = native.CloseBridge
		}
	}
	if inject := m.cfg.InjectInboundConn; inject != nil {
		cfg.OnInbound = func(c net.Conn) {
			m.mu.RLock()
			allowed := !m.closed && !m.suspended && m.useAppAssistant
			m.mu.RUnlock()
			if !allowed || inject(c) != nil {
				_ = c.Close()
			}
		}
	}
	mgr := bridge.NewManager(cfg)
	m.mgr = mgr
	suspended := m.suspended
	m.mu.Unlock()
	m.disc.SetSuspended(suspended)
	registerOverlayMatcher(m)
	m.wg.Add(1)
	go m.monitorNetwork()
	go m.dispatchEvents()
	mgr.Start(m.runCtx)
	for lease := range m.leases {
		lease.release = mgr.AcquireActivity(lease.reason)
	}
	context.AfterFunc(m.runCtx, m.Close)
	if suspended {
		m.enqueue(eventIdle)
	}
	m.Reconcile()
}

// Close revokes admission before waiting for outstanding attempts and process cleanup.
func (m *NetworkManager) Close() {
	m.life.Lock()
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		m.life.Unlock()
		<-m.closedDone
		return
	}
	m.closed = true
	m.stopIdleLocked()
	if m.registrationGrace != nil {
		m.registrationGrace.Stop()
		m.registrationGrace = nil
	}
	m.revoke()
	if m.debounce != nil {
		m.debounce.Stop()
	}
	for _, retry := range m.retry {
		retry.stop()
	}
	m.revision++
	m.owner.Apply(m.revision, nil)
	mgr := m.mgr
	m.mgr = nil
	m.clearBridgeLocked()
	if m.runCancel != nil {
		m.runCancel()
	}
	m.mu.Unlock()
	unregisterOverlayMatcher(m)
	m.life.Unlock()
	if mgr != nil {
		mgr.RequestClose()
		mgr.WaitClosed()
	}
	_ = m.disc.Close()
	m.wg.Wait()
	m.drainRunners()
	close(m.closedDone)
}

// idleLocked describes the full-suspension policy independently of bridge availability.
func (m *NetworkManager) idleLocked() bool {
	return !m.foreground && m.activeTransfers == 0 && m.bgPolicy == bridge.BackgroundSuspend
}

// allowActive gates on-demand network work even during the background grace period.
func (m *NetworkManager) allowActive() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.started && !m.closed && !m.suspended && (m.foreground || m.activeTransfers > 0)
}

// stopIdleLocked invalidates a timer even when its callback is already waiting.
func (m *NetworkManager) stopIdleLocked() {
	m.idleEpoch++
	if m.standaloneIdleTimer != nil {
		m.standaloneIdleTimer.Stop()
		m.standaloneIdleTimer = nil
	}
}

// alignLifecycle applies the latest intent under life. No process is stopped synchronously here.
func (m *NetworkManager) alignLifecycle(immediate bool) {
	m.mu.Lock()
	if !m.started || m.closed {
		m.mu.Unlock()
		return
	}
	idle := m.idleLocked()
	if !idle || immediate {
		m.stopIdleLocked()
	} else if !m.suspended && m.standaloneIdleTimer == nil {
		m.idleEpoch++
		epoch := m.idleEpoch
		m.standaloneIdleTimer = time.AfterFunc(m.idleGrace, func() {
			m.life.Lock()
			defer m.life.Unlock()
			m.mu.RLock()
			valid := epoch == m.idleEpoch && !m.closed && m.idleLocked()
			m.mu.RUnlock()
			if valid {
				m.alignLifecycle(true)
			}
		})
	}
	before := m.suspended
	m.suspended = idle && (immediate || before)
	suspended, fg, policy, mgr := m.suspended, m.foreground, m.bgPolicy, m.mgr
	enabled := m.useAppAssistant && !suspended
	withdrawn := !enabled && m.bridgeConnected
	if !enabled {
		m.clearBridgeLocked()
		m.initialAssistantDone = true
	}
	if before != suspended || idle {
		m.resetRoutesLocked()
	}
	if suspended {
		m.reconcileLocked()
	}
	m.mu.Unlock()
	if !enabled {
		mgr.SetEnabled(false)
	}
	mgr.SetForeground(fg)
	mgr.SetBackgroundPolicy(policy)
	if enabled {
		mgr.SetEnabled(true)
	}
	m.disc.SetSuspended(suspended)
	if withdrawn {
		m.enqueue(eventBridge)
	}
	if !suspended {
		m.Reconcile()
	}
	if before != suspended {
		if suspended {
			m.enqueue(eventIdle)
		} else {
			m.enqueue(eventWake)
		}
	}
	m.notifyChanged()
}

// SetForeground starts the idle grace period or cancels any pending suspension.
func (m *NetworkManager) SetForeground(fg bool) {
	m.life.Lock()
	defer m.life.Unlock()
	m.mu.Lock()
	if m.closed || m.foreground == fg {
		m.mu.Unlock()
		return
	}
	m.foreground = fg
	m.mu.Unlock()
	m.alignLifecycle(false)
}

// SetBackgroundPolicy realigns both the assistant and standalone resources.
func (m *NetworkManager) SetBackgroundPolicy(policy bridge.BackgroundPolicy) {
	if policy != bridge.BackgroundPassiveInbound {
		policy = bridge.BackgroundSuspend
	}
	m.life.Lock()
	defer m.life.Unlock()
	m.mu.Lock()
	if m.closed || m.bgPolicy == policy {
		m.mu.Unlock()
		return
	}
	m.bgPolicy = policy
	m.mu.Unlock()
	m.alignLifecycle(true)
}

// SetUseAppAssistant withdraws bridge data and cancels old discovery work on changes.
func (m *NetworkManager) SetUseAppAssistant(enabled bool) {
	m.life.Lock()
	defer m.life.Unlock()
	m.mu.Lock()
	if m.closed || m.useAppAssistant == enabled {
		m.mu.Unlock()
		return
	}
	m.useAppAssistant = enabled
	// A newly enabled assistant must prove readiness before taking over existing runners.
	m.initialAssistantDone = true
	m.arb.Reset()
	m.resetRoutesLocked()
	m.mu.Unlock()
	m.disc.InvalidateOverlay()
	m.alignLifecycle(true)
}

// transferLease lets an activity acquired before Start participate in the first bridge session.
type transferLease struct {
	reason  string
	release func()
}

// AcquireTransferLease allows network work until the idempotent release is called.
func (m *NetworkManager) AcquireTransferLease(reason string) func() {
	m.life.Lock()
	defer m.life.Unlock()
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return func() {}
	}
	if strings.TrimSpace(reason) == "" {
		reason = "active-transfer"
	}
	lease := &transferLease{reason: reason}
	m.leases[lease] = struct{}{}
	m.activeTransfers++
	mgr := m.mgr
	m.mu.Unlock()
	if mgr != nil {
		lease.release = mgr.AcquireActivity(reason)
	}
	m.alignLifecycle(false)
	return sync.OnceFunc(func() {
		m.life.Lock()
		defer m.life.Unlock()
		if lease.release != nil {
			lease.release()
		}
		m.mu.Lock()
		delete(m.leases, lease)
		m.activeTransfers--
		m.mu.Unlock()
		m.alignLifecycle(false)
	})
}

// resetRoutesLocked revokes in-flight dials on the superseded network view.
func (m *NetworkManager) resetRoutesLocked() {
	m.revoke()
	m.routeCtx, m.revoke = context.WithCancel(context.Background())
}

// networkEvents identifies snapshot callbacks pending on the independent host dispatcher.
type networkEvents uint8

const (
	eventStatus networkEvents = 1 << iota
	eventBridge
	eventStandalone
	eventRemotePaths
	eventIdle
	eventWake
)

// enqueue schedules callbacks outside all manager, runner and bridge locks.
func (m *NetworkManager) enqueue(events networkEvents) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.started || m.closed {
		return
	}
	m.pending |= events
	signalNetwork(m.events)
}

// notifyChanged marks the host's status projection dirty.
func (m *NetworkManager) notifyChanged() { m.enqueue(eventStatus) }

// dispatchEvents serializes host calls. A callback can synchronously close its own manager.
func (m *NetworkManager) dispatchEvents() {
	ctx := m.runCtx
	var lastStatus string
	var previous map[string][]string
	for {
		select {
		case <-ctx.Done():
			return
		case <-m.events:
		}
		m.mu.Lock()
		events := m.pending
		m.pending = 0
		m.mu.Unlock()
		for _, event := range []networkEvents{eventIdle, eventWake, eventBridge, eventStandalone, eventRemotePaths, eventStatus} {
			if events&event == 0 {
				continue
			}
			m.mu.RLock()
			idle, closed := m.suspended, m.closed
			m.mu.RUnlock()
			if closed {
				return
			}
			switch event {
			case eventIdle:
				if idle {
					previous = nil
				}
				if idle && m.cfg.OnIdleSuspend != nil {
					m.cfg.OnIdleSuspend()
				}
			case eventWake:
				if !idle && m.cfg.OnWake != nil {
					m.cfg.OnWake()
				}
			case eventBridge:
				if cb := m.cfg.OnBridgePeers; cb != nil {
					cb(m.BridgeDiscoverySnapshot())
				}
			case eventStandalone:
				if cb := m.cfg.OnStandaloneUpdate; cb != nil {
					cb(m.currentStandaloneEndpoints())
				}
			case eventRemotePaths:
				if cb := m.cfg.OnStandalonePeers; cb != nil && !idle {
					next := make(map[string][]string)
					for _, p := range m.peerDiscInput().StandalonePeers {
						hi, ok := peerdisc.ParseMeshHostname(p.Hostname)
						if !ok || hi.NodeID.IsZero() || !m.matchesMeshService(hi.Service) {
							continue
						}
						key := hi.NodeID.Hex()
						next[key] = append(next[key], materialDigest(p))
					}
					var changed []string
					for id, paths := range next {
						if !slices.Equal(paths, previous[id]) {
							changed = append(changed, id)
						}
					}
					previous = next
					if len(changed) > 0 {
						slices.Sort(changed)
						cb(changed)
					}
				}
			case eventStatus:
				if cb := m.cfg.OnStatusChanged; cb != nil {
					digest := materialDigest(m.Status())
					if digest != lastStatus && ctx.Err() == nil {
						lastStatus = digest
						cb()
					}
				}
			}
		}
	}
}
