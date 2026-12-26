package peer

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/config"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/YuanZhe-99/MyGo-Network/androidbridge"
	"github.com/YuanZhe-99/MyGo-Network/bridge"
	"github.com/YuanZhe-99/MyGo-Network/landisc"
	"github.com/YuanZhe-99/MyGo-Network/nodeid"
	"github.com/YuanZhe-99/MyGo-Network/peerdisc"
)

// TestIdleCallbackAcrossResume holds an old notification while new foreground and transfer demand arrive.
func TestIdleCallbackAcrossResume(t *testing.T) {
	entered, release, woke := make(chan struct{}), make(chan struct{}), make(chan struct{}, 2)
	var idle atomic.Int32
	m := NewNetworkManager(NetworkConfig{BackgroundPolicy: bridge.BackgroundSuspend, IdleGrace: 10 * time.Millisecond,
		OnIdleSuspend: func() {
			if idle.Add(1) == 1 {
				close(entered)
				<-release
			}
		}, OnWake: func() { woke <- struct{}{} }})
	m.Start(t.Context())
	defer m.Close()
	m.SetForeground(false)
	select {
	case <-entered:
	case <-time.After(time.Second):
		close(release)
		t.Fatal("missing idle notification")
	}
	m.SetForeground(true)
	finish := m.AcquireTransferLease("stream")
	m.SetForeground(false)
	close(release)
	select {
	case <-woke:
	case <-time.After(time.Second):
		t.Fatal("missing transfer wake")
	}
	if m.Status().Suspended || m.disc.IsSuspended() || !m.allowActive() {
		t.Fatal("old callback suspended a live transfer")
	}
	finish()
	finish()
	waitUntil(t, time.Second, func() bool { return idle.Load() == 2 && m.disc.IsSuspended() && m.Status().Suspended })
	m.SetForeground(true)
	if m.disc.IsSuspended() || !m.allowActive() {
		t.Fatal("discovery failed to resume")
	}
}

// TestDesktopIdleRunner releases outbound-only instances and preserves a passive listener.
func TestDesktopIdleRunner(t *testing.T) {
	for _, port := range []uint16{0, 9123} {
		var starts, stops atomic.Int32
		m := NewNetworkManager(NetworkConfig{BackgroundPolicy: bridge.BackgroundPassiveInbound,
			LocalPortFunc: func() uint16 { return port },
			standaloneFactory: func(context.Context, config.EasyTierProfile, string, uint16, func()) standaloneProcess {
				starts.Add(1)
				return &countingStandaloneProc{fakeStandaloneProc: &fakeStandaloneProc{snap: standaloneSnapshot{State: "running"}}, onStop: func() { stops.Add(1) }}
			}})
		m.SetProfiles([]config.EasyTierProfile{{ID: "one", Name: "test", Enabled: true}})
		m.Start(t.Context())
		t.Cleanup(m.Close)
		waitUntil(t, time.Second, func() bool { return starts.Load() == 1 })
		m.SetForeground(false)
		if port == 0 {
			waitUntil(t, time.Second, func() bool { return stops.Load() == 1 })
			release := m.AcquireTransferLease("stream")
			waitUntil(t, time.Second, func() bool { return starts.Load() == 2 })
			release()
			waitUntil(t, time.Second, func() bool { return stops.Load() == 2 })
			m.SetForeground(true)
			waitUntil(t, time.Second, func() bool { return starts.Load() == 3 })
		} else {
			m.SetForeground(true)
			if starts.Load() != 1 || stops.Load() != 0 {
				t.Fatal("listener restarted on visibility change")
			}
		}
		m.Close()
	}
}

// TestAssistantEnabledDuringGrace verifies teardown of a real runner reservation during an idle policy change.
func TestAssistantEnabledDuringGrace(t *testing.T) {
	var starts, stops, opens atomic.Int32
	m := NewNetworkManager(NetworkConfig{BackgroundPolicy: bridge.BackgroundSuspend, IdleGrace: time.Hour,
		BridgeClient: bridge.NewClient(func(context.Context) (net.Conn, error) { opens.Add(1); return nil, bridge.ErrUnavailable }),
		standaloneFactory: func(context.Context, config.EasyTierProfile, string, uint16, func()) standaloneProcess {
			starts.Add(1)
			return &countingStandaloneProc{fakeStandaloneProc: &fakeStandaloneProc{snap: standaloneSnapshot{State: "running"}}, onStop: func() { stops.Add(1) }}
		}})
	m.SetProfiles([]config.EasyTierProfile{{ID: "one", Name: "mesh", Enabled: true}})
	m.Start(t.Context())
	defer m.Close()
	waitUntil(t, time.Second, func() bool { return starts.Load() == 1 })
	m.SetForeground(false)
	m.SetUseAppAssistant(true)
	waitUntil(t, time.Second, func() bool { return stops.Load() == 1 })
	if !m.disc.IsSuspended() || !m.Status().Suspended || opens.Load() != 0 {
		t.Fatal("background enable leaked resources")
	}
}

// TestNetworkPolicyNoImplicitWake checks both the default client and explicit recovery paths.
func TestNetworkPolicyNoImplicitWake(t *testing.T) {
	var attempts atomic.Int32
	client := bridge.NewClient(func(context.Context) (net.Conn, error) { attempts.Add(1); return nil, bridge.ErrUnavailable })
	fg := false
	m := NewNetworkManager(NetworkConfig{BridgeClient: client, InitialForeground: &fg, BackgroundPolicy: bridge.BackgroundSuspend})
	defer m.Close()
	m.Start(t.Context())
	id := nodeid.NodeID{12}
	for _, enabled := range []bool{false, true, false} {
		m.SetUseAppAssistant(enabled)
		m.RefreshDiscovery(t.Context())
		m.ResolveTargetAddrs(t.Context(), id, 1234)
		m.ResolveAfterFailure(t.Context(), id.Hex(), "", []storage.PeerEndpoint{{Addr: "host.invalid:1234"}})
		if !m.disc.IsSuspended() || !m.Status().Suspended || attempts.Load() != 0 {
			t.Fatal("idle network was reactivated")
		}
	}
	m.SetForeground(true)
	m.ResolveTargetAddrs(t.Context(), id, 0)
	if attempts.Load() != 0 || m.disc.IsSuspended() {
		t.Fatal("disabled assistant or stale idle state")
	}
}

// TestBridgePathDigest checks identity, IPv6 and order-independent material changes.
func TestBridgePathDigest(t *testing.T) {
	p := bridge.PeerRecord{Paths: []bridge.PeerPath{{NetworkID: "a", IPv6: "2001:db8::1"}, {NetworkID: "b", IPv6: "2001:db8::2"}}}
	digest := func() string { return bridgeSnapshotDigest(nil, []bridge.PeerRecord{p}) }
	d := digest()
	p.Paths[0], p.Paths[1] = p.Paths[1], p.Paths[0]
	p.RTTMs++
	if d != digest() {
		t.Fatal("ordering and timing must not invalidate discovery")
	}
	p.Paths[0].IPv6 = "2001:db8::3"
	if d == digest() {
		t.Fatal("lost IPv6 change")
	}
	d = digest()
	p.SameHostVerified = true
	if d == digest() {
		t.Fatal("lost verification change")
	}
	p.Paths[0].Services = []bridge.ServiceRegistration{{Service: "unit", Port: 1234, Meta: map[string]string{"cert_sha256": "first"}}}
	d = digest()
	p.Paths[0].Services[0].Meta["cert_sha256"] = "second"
	if d == digest() {
		t.Fatal("lost service identity change")
	}
}

// TestDelegationRequiresReadyService checks that an outbound path cannot retire an inbound listener.
func TestDelegationRequiresReadyService(t *testing.T) {
	m := NewNetworkManager(NetworkConfig{LocalPortFunc: func() uint16 { return 1234 }, standaloneFactory: func(context.Context, config.EasyTierProfile, string, uint16, func()) standaloneProcess {
		return &fakeStandaloneProc{snap: standaloneSnapshot{State: "running"}}
	}})
	m.SetProfiles([]config.EasyTierProfile{{ID: "local", Name: "unit", PublicNetID: "shared", Enabled: true}})
	m.Start(t.Context())
	defer m.Close()
	waitUntil(t, time.Second, func() bool { return m.Status().EasyTierProfiles[0].State == "running" })
	m.mu.Lock()
	m.useAppAssistant = true
	m.bridgeConnected = true
	m.bridgeStatus = &bridge.Status{Dataplane: bridge.DataplaneAndroidUserspace, Networks: []bridge.NetworkStatus{{ID: "remote", PublicNetID: "shared", Connected: true}}}
	m.reconcileLocked()
	missing := m.availableLocked(m.runners["local"])
	m.bridgeStatus.Capabilities = []string{bridge.CapabilityListenTCP}
	m.reconcileLocked()
	unregistered := m.availableLocked(m.runners["local"])
	m.bridgeReady = true
	m.reconcileLocked()
	m.mu.Unlock()
	if !missing || !unregistered {
		t.Fatal("premature delegation")
	}
	waitUntil(t, time.Second, func() bool { return m.Status().EasyTierProfiles[0].DelegatedToAssistant })
}

// TestStandaloneLateStart checks cleanup after revocation during a blocked factory call.
func TestStandaloneLateStart(t *testing.T) {
	entered, resume := make(chan struct{}), make(chan struct{})
	var starts, stops atomic.Int32
	m := NewNetworkManager(NetworkConfig{standaloneFactory: func(context.Context, config.EasyTierProfile, string, uint16, func()) standaloneProcess {
		if starts.Add(1) == 1 {
			close(entered)
		}
		<-resume
		return &countingStandaloneProc{fakeStandaloneProc: &fakeStandaloneProc{snap: standaloneSnapshot{State: "running"}}, onStop: func() { stops.Add(1) }}
	}})
	m.SetProfiles([]config.EasyTierProfile{{ID: "one", Name: "mesh", Enabled: true}})
	m.Start(t.Context())
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		close(resume)
		m.Close()
		t.Fatal("factory did not start")
	}
	for range 10 {
		m.Reconcile()
	}
	m.SetProfiles(nil)
	close(resume)
	m.Close()
	if starts.Load() != 1 || stops.Load() != 1 {
		t.Fatal("late process leaked or duplicated")
	}
}

// TestStandaloneRecoveryScope checks dynamic ports and shared network identity without a bridge.
func TestStandaloneRecoveryScope(t *testing.T) {
	id := nodeid.NodeID{42}
	ip := net.IPv4(100, 64, 0, 7).String()
	m := NewNetworkManager(NetworkConfig{ServiceName: "media", standaloneFactory: func(context.Context, config.EasyTierProfile, string, uint16, func()) standaloneProcess {
		return &fakeStandaloneProc{snap: standaloneSnapshot{State: "running", Peers: []standalonePeerInfo{{Hostname: peerdisc.FormatMeshHostname("media", id.Hex(), 3456), IPv4: ip}}}}
	}})
	m.SetProfiles([]config.EasyTierProfile{{ID: "local", Name: "mesh", PublicNetID: "shared", Enabled: true}})
	m.Start(t.Context())
	defer m.Close()
	waitUntil(t, 2*time.Second, func() bool { return len(m.peerDiscInput().StandalonePeers) > 0 })
	eps := m.ResolvePeerEndpoints(nil, id.Hex(), "", 0)
	if len(eps) == 0 || eps[0].NetworkID != "shared" || eps[0].Addr != net.JoinHostPort(ip, "3456") {
		t.Fatal("missing scoped passive endpoint")
	}
	paths := m.ResolveAfterFailure(t.Context(), id.Hex(), strings.Repeat("a", 64), nil)
	if len(paths) != 1 || paths[0].Addr != eps[0].Addr || paths[0].NetworkID != "shared" {
		t.Fatal("no recovery after last old address was withdrawn")
	}
}

// TestFFIProfileNames checks that normalization cannot alias two profiles.
func TestFFIProfileNames(t *testing.T) {
	if easyTierFFIInstanceName("lab_a") == easyTierFFIInstanceName("lab-a") {
		t.Fatal("FFI identity collision")
	}
}

// TestLANLoopbackRequiresExplicitService checks that only opted-in LAN fixtures use local hints.
func TestLANLoopbackRequiresExplicitService(t *testing.T) {
	for _, allow := range []bool{false, true} {
		m := NewNetworkManager(NetworkConfig{EnableLAN: true, LANConfig: &landisc.Config{AllowLoopback: allow}})
		if m.allowLoopbackEndpoint(peerdisc.ResolvedEndpoint{Channel: peerdisc.ChannelLAN}) != allow {
			t.Error("LAN loopback policy ignored")
		}
		if m.allowLoopbackEndpoint(peerdisc.ResolvedEndpoint{Channel: peerdisc.ChannelBridge}) {
			t.Error("LAN option admitted bridge hint")
		}
		m.Close()
	}
}

// TestPairingMeshHostnameSurvivesEmptyRegistrationIndex covers a peer known only from the watch hostname.
func TestPairingMeshHostnameSurvivesEmptyRegistrationIndex(t *testing.T) {
	id := nodeid.NodeID{73}
	ip := net.IPv4(100, 64, 0, 9).String()
	var calls atomic.Int32
	client := bridge.NewClient(func(context.Context) (net.Conn, error) { calls.Add(1); return nil, bridge.ErrUnavailable })
	m := NewNetworkManager(NetworkConfig{ServiceName: "media", BridgeClient: client})
	m.Start(t.Context())
	defer m.Close()
	m.mu.Lock()
	m.useAppAssistant = true
	m.bridgeConnected = true
	m.bridgeStatus = &bridge.Status{Networks: []bridge.NetworkStatus{{ID: "local", PublicNetID: "shared", Connected: true}}}
	m.bridgePeers = []bridge.PeerRecord{{Hostname: peerdisc.FormatMeshHostname("media", id.Hex(), 4567), IPv4s: []string{ip}, NetworkIDs: []string{"local"}}}
	m.mu.Unlock()
	eps := m.ResolveTargetEndpoints(t.Context(), id, 0)
	if len(eps) != 1 || eps[0].Addr != net.JoinHostPort(ip, "4567") || eps[0].NetworkID != "shared" || calls.Load() != 0 {
		t.Fatal("pairing discarded the watch-only mesh path")
	}
}

// terminalProvider records native teardown without opening any platform sockets.
type terminalProvider struct {
	androidbridge.NativeProvider
	closed atomic.Int32
}

// CloseBridge counts completed terminal unbinds.
func (p *terminalProvider) CloseBridge() { p.closed.Add(1) }

// TestTerminalBindingOwner prevents a delayed teardown from unbinding a new provider.
func TestTerminalBindingOwner(t *testing.T) {
	defer androidbridge.RegisterNativeProvider(nil, "", "")
	for _, replace := range []bool{false, true} {
		old, next := new(terminalProvider), new(terminalProvider)
		androidbridge.RegisterNativeProvider(old, "", "")
		m := NewNetworkManager(NetworkConfig{BridgeClient: bridge.NewClient(func(context.Context) (net.Conn, error) { return nil, bridge.ErrUnavailable }), UseAppAssistant: true})
		m.Start(t.Context())
		if replace {
			androidbridge.RegisterNativeProvider(next, "", "")
		}
		m.Close()
		if old.closed.Load() != 1 || next.closed.Load() != 0 {
			t.Errorf("replace=%v old=%d next=%d", replace, old.closed.Load(), next.closed.Load())
		}
	}
}

// TestManagerCallbackMayClose verifies that a host callback can synchronously reenter teardown.
func TestManagerCallbackMayClose(t *testing.T) {
	done := make(chan struct{})
	var m *NetworkManager
	m = NewNetworkManager(NetworkConfig{OnStatusChanged: func() { m.Close(); close(done) }})
	m.Start(t.Context())
	m.SetDisplayName("host")
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("callback blocked on its own teardown")
	}
}

// TestBridgeRouteEvidence verifies that cached bridge addresses never migrate to another network.
func TestBridgeRouteEvidence(t *testing.T) {
	m := NewNetworkManager(NetworkConfig{UseAppAssistant: true})
	defer m.Close()
	m.bridgeConnected = true
	st := &bridge.Status{Dataplane: bridge.DataplaneAndroidUserspace, Networks: []bridge.NetworkStatus{
		{ID: "a", PublicNetID: "one", Connected: true, ScopedSOCKS5: true, SelfIPv4: "10.144.0.2"},
		{ID: "b", PublicNetID: "two", Connected: true, ScopedSOCKS5: true},
	}}
	m.bridgeStatus = st
	const host = "10.144.0.99"
	check := func(scope string, want bool) {
		t.Helper()
		match, ok := m.selectRoute(host, scope, storage.EndpointSourceBridge)
		if ok != want || want && (!match.forceProxy || match.opener == nil) || !want && match.err == nil {
			t.Errorf("scope=%q ok=%v error=%v", scope, ok, match.err)
		}
	}
	check("", false)
	m.bridgePeers = []bridge.PeerRecord{{Paths: []bridge.PeerPath{{NetworkID: "a", IPv4: host}, {NetworkID: "b", IPv4: host}}}}
	check("", false)
	check("one", true)
	check("two", true)
	st.Networks[1].PublicNetID = "one"
	check("one", false)
	st.Networks[1].Connected = false
	check("two", false)
	m.bridgePeers[0].Paths = m.bridgePeers[0].Paths[1:]
	check("", false)
	st.Networks[0].Connected = false
	check("", false)
}

// TestScopedRouteRejectsAmbiguity checks exact matching before bridge suffix fallback.
func TestScopedRouteRejectsAmbiguity(t *testing.T) {
	ip := net.IPv4(100, 64, 1, 7).String()
	m := NewNetworkManager(NetworkConfig{standaloneFactory: func(context.Context, config.EasyTierProfile, string, uint16, func()) standaloneProcess {
		return &fakeStandaloneProc{snap: standaloneSnapshot{State: "running", VirtualDomain: "self.zone.invalid", Socks5Addr: net.JoinHostPort("localhost", "1"), Peers: []standalonePeerInfo{{Hostname: "unit", IPv4: ip}}}}
	}})
	m.SetProfiles([]config.EasyTierProfile{{ID: "a", Name: "a", PublicNetID: "one", Enabled: true}, {ID: "b", Name: "b", PublicNetID: "two", Enabled: true}})
	m.Start(t.Context())
	defer m.Close()
	waitUntil(t, time.Second, func() bool { return len(m.peerDiscInput().StandalonePeers) == 2 })
	if match, ok := m.selectRoute(ip, "", storage.EndpointSourceBridge); ok || match.runner != nil || match.err == nil {
		t.Fatal("unscoped bridge endpoint escaped to standalone")
	}
	if match, ok := m.selectRoute(ip, "", ""); ok || match.err == nil {
		t.Fatal("ambiguous address picked an arbitrary profile")
	}
	if match, ok := m.selectRoute("unit.zone.invalid", "two", ""); !ok || match.resolvedIP != ip || match.runner.profileID != "b" {
		t.Fatal("scoped hostname used the wrong profile")
	}
	if _, ok := m.selectRoute(ip, "a", ""); ok {
		t.Fatal("foreign local ID selected a profile")
	}
}

// failingRetainLib simulates a native cleanup failure without deleting its reservation.
type failingRetainLib struct {
	*mockEasyTierFFILib
	fail bool
}

// Retain injects a transient failure before forwarding the keep set.
func (l *failingRetainLib) Retain(names ...string) error {
	if l.fail {
		return errors.New("busy")
	}
	return l.mockEasyTierFFILib.Retain(names...)
}

// TestFFIStopRetainsReservation checks ownership across failed and stale shutdown attempts.
func TestFFIStopRetainsReservation(t *testing.T) {
	reg := newFFIInstanceRegistry()
	lib := &failingRetainLib{newMockEasyTierFFILib(), true}
	p := &ffiEasyTierProcess{instanceName: "unit", lib: lib, reg: reg, cancel: func() {}}
	reg.active[p.instanceName] = p
	if p.Close() == nil || reg.active[p.instanceName] != p {
		t.Fatal("lost pending native reservation")
	}
	lib.fail = false
	if p.Close() != nil || len(reg.active) != 0 {
		t.Fatal("cleanup did not converge")
	}
	other := &ffiEasyTierProcess{}
	reg.active[p.instanceName] = other
	if p.Close() != nil || reg.active[p.instanceName] != other {
		t.Fatal("stale close removed replacement")
	}
}
