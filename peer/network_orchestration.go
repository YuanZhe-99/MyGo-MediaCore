package peer

import (
	"context"
	"errors"
	"io"
	"reflect"
	"slices"
	"strconv"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/config"
	"github.com/YuanZhe-99/MyGo-Network/arbitrator"
	"github.com/YuanZhe-99/MyGo-Network/bridge"
	"github.com/YuanZhe-99/MyGo-Network/orchestrator"
	"github.com/YuanZhe-99/MyGo-Network/peerdisc"
)

// runnerSettings captures one immutable listener and profile revision without credentials.
type runnerSettings struct {
	profile config.EasyTierProfile
	node    string
	port    uint16
	version uint64
}

// runnerRetry bounds startup and cleanup retries for one profile configuration.
type runnerRetry struct {
	attempts int
	timer    *time.Timer
}

// stop cancels any outstanding retry.
func (r *runnerRetry) stop() {
	if r.timer != nil {
		r.timer.Stop()
		r.timer = nil
	}
}

// Reconcile serializes arbitration and submits the complete desired set to the shared owner.
func (m *NetworkManager) Reconcile() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reconcileLocked()
}

// reconcileLocked commits intent in the same critical section as its input revision.
func (m *NetworkManager) reconcileLocked() {
	if !m.started || m.closed {
		return
	}
	m.revision++
	port := m.listenerPort
	// A passive desktop can receive traffic only with a real listener. A
	// transfer lease independently keeps outbound routes and observation alive.
	passive := !m.foreground && m.activeTransfers == 0 && m.bgPolicy == bridge.BackgroundPassiveInbound
	pause := m.suspended || passive && port == 0
	for _, r := range m.runners {
		if p, ok := r.proc.(*realEasyTierProcess); ok {
			p.setPassive(passive)
		}
	}
	hub := m.bridgeStatus
	if !m.useAppAssistant || !m.bridgeConnected {
		hub = nil
	} else if port != 0 && hub != nil {
		hub = m.inboundStatusLocked(false)
		if !m.bridgeReady {
			// Keep the existing disconnect debounce for legacy networks during re-registration.
			// Known networks must make their own inbound decision even in a mixed snapshot.
			hub.Networks = slices.DeleteFunc(hub.Networks, func(n bridge.NetworkStatus) bool { return !n.CapabilitiesKnown })
		}
	}
	var configs []arbitrator.NetworkConfig
	desired := make(map[string]runnerSettings)
	for _, p := range m.profiles {
		if !p.Enabled || p.ID == "" || desired[p.ID].version != 0 {
			continue
		}
		prev := m.desired[p.ID]
		next := runnerSettings{p, m.localMyGoNodeID, port, prev.version}
		if !reflect.DeepEqual(prev, next) {
			next.version = m.revision
		}
		desired[p.ID] = next
		m.known[p.ID] = true
		configs = append(configs, arbitrator.NetworkConfig{ID: p.ID, Name: p.Name, PublicNetID: p.PublicNetID, RequireInboundTCP: port != 0})
	}
	for id, r := range m.retry {
		if pause || desired[id].version != m.desired[id].version {
			r.stop()
			delete(m.retry, id)
		}
	}
	changed := !reflect.DeepEqual(m.desired, desired)
	m.desired = desired
	if changed {
		m.resetRoutesLocked()
		m.disc.InvalidateOverlay()
	}
	evals := m.arb.Evaluate(configs, hub)
	clear(m.evals)
	var intents []orchestrator.Intent
	for _, ev := range evals {
		m.evals[ev.NetworkID] = ev
		intents = append(intents, orchestrator.Intent{Evaluation: ev, Config: desired[ev.NetworkID].version, Enabled: m.coreStatus.Supported || m.cfg.standaloneFactory != nil, Suspended: pause || !m.initialAssistantDone})
	}
	m.owner.Apply(m.revision, intents)
	if !pause && arbitrator.HasDebouncePending(evals) {
		if m.debounce == nil {
			m.debounce = time.AfterFunc(m.debDur, func() { m.mu.Lock(); defer m.mu.Unlock(); m.debounce = nil; m.reconcileLocked() })
		}
	} else if m.debounce != nil {
		m.debounce.Stop()
		m.debounce = nil
	}
}

// runStandalone transfers every handle, including late and failed attempts, to the owner.
func (m *NetworkManager) runStandalone(start context.Context, i orchestrator.Instance) (io.Closer, error) {
	m.mu.Lock()
	cfg := m.desired[i.NetworkID]
	if m.closed || m.suspended || cfg.version != i.Config || start.Err() != nil {
		m.mu.Unlock()
		return nil, context.Canceled
	}
	ctx, cancel := context.WithCancel(m.runCtx)
	r := &standaloneRunner{instance: i, profileID: i.NetworkID, prof: cfg.profile, lifetime: ctx, cancel: cancel, manager: m}
	m.mu.Unlock()
	detach := context.AfterFunc(start, cancel)
	defer detach()
	var secret string
	if cfg.profile.HasSecret && (m.cfg.standaloneFactory == nil || m.cfg.SecretStore != nil) {
		if m.cfg.SecretStore == nil {
			return r, errors.New("peer: missing credential store")
		}
		var err error
		secret, err = m.cfg.SecretStore.LoadEasyTierSecret(i.NetworkID)
		if err != nil || secret == "" {
			return r, errors.New("peer: profile credential unavailable")
		}
	}
	if start.Err() != nil || ctx.Err() != nil {
		return r, context.Canceled
	}
	host := peerdisc.FormatMeshHostname(m.cfg.ServiceName, cfg.node, cfg.port)
	if host == "" {
		host = "mygo-node"
	}
	update := func() { signalNetwork(m.runnerDirty) }
	switch {
	case m.cfg.standaloneFactory != nil:
		r.proc = m.cfg.standaloneFactory(ctx, cfg.profile, secret, cfg.port, update)
	case m.cfg.ffiLib != nil || androidEasyTierFFISupported:
		lib := m.cfg.ffiLib
		if lib == nil {
			var err error
			lib, err = openAndroidEasyTierFFI()
			if err != nil {
				return r, err
			}
		}
		proc, err := startFFIEasyTierProcess(ctx, lib, m.ffiReg, m.ffiInstanceName(i.NetworkID), cfg.profile, secret, host, cfg.port, m.cfg.ffiPollInterval, update)
		if proc != nil {
			r.proc = proc
		}
		if err != nil {
			return r, err
		}
	default:
		core, release, err := m.acquireCore(ctx)
		if err != nil {
			return r, err
		}
		r.release = release
		if start.Err() != nil || ctx.Err() != nil {
			return r, context.Canceled
		}
		proc, err := startRealEasyTierProcess(ctx, core, cfg.profile, secret, host, cfg.port, update)
		if err != nil {
			return r, err
		}
		r.proc = proc
	}
	if r.proc == nil {
		return r, errors.New("peer: no standalone process")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if ctx.Err() != nil || start.Err() != nil || m.closed || m.suspended || m.desired[i.NetworkID].version != i.Config {
		return r, context.Canceled
	}
	if p, ok := r.proc.(*realEasyTierProcess); ok {
		p.setPassive(!m.foreground && m.activeTransfers == 0 && m.bgPolicy == bridge.BackgroundPassiveInbound)
	}
	m.runners[i.NetworkID] = r
	return r, nil
}

// availableLocked excludes draining, replaced and revoked instances from new work.
func (m *NetworkManager) availableLocked(r *standaloneRunner) bool {
	if r == nil || m.closed || m.suspended {
		return false
	}
	if !m.started {
		return r.instance.Generation == 0
	}
	s := m.owner.Status(r.profileID)
	return s.Mode == orchestrator.Standalone && s.Phase == orchestrator.Running && s.Instance == r.instance
}

// monitorNetwork consumes coalesced notifications without polling the assistant.
func (m *NetworkManager) monitorNetwork() {
	defer m.wg.Done()
	for {
		select {
		case <-m.runCtx.Done():
			return
		case <-m.bridgeDirty:
			m.refreshBridge()
		case <-m.owner.Changes():
			m.runnerChanges()
		case <-m.runnerDirty:
			m.runnerChanges()
		}
	}
}

// runnerChanges withdraws failed resources before scheduling bounded recovery.
func (m *NetworkManager) runnerChanges() {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	for id := range m.known {
		st := m.owner.Status(id)
		if st.Phase == orchestrator.Idle && st.Mode == orchestrator.Disabled {
			delete(m.known, id)
			continue
		}
		if st.Phase == orchestrator.Running {
			if r := m.runners[id]; r != nil && r.instance == st.Instance && r.Snapshot().State == "error" {
				m.owner.Fail(st.Instance, errors.New("peer: standalone service unavailable"))
			}
		}
		if st.Phase != orchestrator.Failed && st.Phase != orchestrator.StopFailed {
			continue
		}
		retry := m.retry[id]
		if retry == nil {
			retry = &runnerRetry{}
			m.retry[id] = retry
		}
		if retry.timer != nil || retry.attempts >= 3 {
			continue
		}
		delay := time.Second << retry.attempts
		retry.attempts++
		retry.timer = time.AfterFunc(delay, func() {
			m.mu.Lock()
			defer m.mu.Unlock()
			if m.closed || m.retry[id] != retry {
				return
			}
			retry.timer = nil
			m.owner.Retry(st.Instance)
		})
	}
	m.mu.Unlock()
	eps := m.currentStandaloneEndpoints()
	paths := materialDigest(m.peerDiscInput().StandalonePeers)
	now := m.nowTime()
	digest := materialDigest(eps)
	m.mu.Lock()
	peersChanged := paths != m.lastStandalone
	if peersChanged {
		m.lastStandalone = paths
		m.standaloneObserved = now
	}
	changed := digest != m.lastEndpoints
	if (changed || peersChanged) && m.lastEndpoints != "" && !m.closed {
		m.resetRoutesLocked()
		m.disc.InvalidateOverlay()
	}
	m.lastEndpoints = digest
	m.mu.Unlock()
	// Remote topology is visible through status. Only a local address change
	// should trigger the host's outbound advertisement and resume work.
	if changed {
		m.enqueue(eventStandalone)
	}
	if peersChanged {
		m.enqueue(eventRemotePaths)
	}
	m.notifyChanged()
}

// currentStandaloneEndpoints projects only the current listener.
func (m *NetworkManager) currentStandaloneEndpoints() []AdvertisedEndpoint {
	m.mu.RLock()
	port := m.listenerPort
	m.mu.RUnlock()
	if port == 0 {
		return nil
	}
	return m.StandaloneAdvertisedEndpoints(strconv.Itoa(int(port)))
}

// drainRunners waits for all reservations, including those removed before Close.
func (m *NetworkManager) drainRunners() {
	retries := map[string]int{}
	for {
		pending := false
		for id := range m.known {
			st := m.owner.Status(id)
			switch st.Phase {
			case orchestrator.Starting, orchestrator.Stopping, orchestrator.Running:
				pending = true
			case orchestrator.StopFailed:
				if retries[id] < 3 {
					retries[id]++
					m.owner.Retry(st.Instance)
					pending = true
				}
			}
		}
		if !pending {
			return
		}
		<-m.owner.Changes()
	}
}
