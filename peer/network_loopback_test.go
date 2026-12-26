package peer

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-Helper/localipc"
	"github.com/YuanZhe-99/MyGo-MediaCore/config"
	"github.com/YuanZhe-99/MyGo-Network/bridge"
	"github.com/YuanZhe-99/MyGo-Network/nodeid"
)

// TestListenerTCP checks bound sockets without connecting to them.
func TestListenerTCP(t *testing.T) {
	for _, tc := range []struct {
		network, addr string
		want          bool
	}{
		{"tcp4", "127.0.0.1:0", true}, {"tcp4", "0.0.0.0:0", true},
		// Go uses a dual-stack wildcard for this bind when the OS supports it.
		{"tcp", "0.0.0.0:0", true},
		{"tcp6", "[::1]:0", false}, {"tcp6", "[::]:0", false},
	} {
		t.Run(tc.network+tc.addr, func(t *testing.T) {
			ln, err := net.Listen(tc.network, tc.addr)
			if err != nil {
				if tc.network == "tcp6" {
					t.Skip(err)
				}
				t.Fatal(err)
			}
			defer ln.Close()
			srv := &Server{muxLn: &muxListener{base: ln}, ln: ln}
			if p, ok := srv.ListenerTCP(); p != srv.Port() || p == 0 || ok != tc.want {
				t.Fatalf("listener %v gave %d, %v", ln.Addr(), p, ok)
			}
		})
	}
}

// lanBinding supplies a specific LAN address without depending on a test host's interfaces.
type lanBinding struct{ net.Listener }

// Addr returns a LAN address sharing the assistant's allowed port.
func (lanBinding) Addr() net.Addr { return &net.TCPAddr{IP: net.IPv4(192, 168, 1, 7), Port: 4321} }

// TestNativeLoopbackKeepsLAN checks that a port-only host cannot grant inbound access.
func TestNativeLoopbackKeepsLAN(t *testing.T) {
	ln := lanBinding{}
	s := &Server{ln: ln, muxLn: &muxListener{base: ln}}
	if port, ok := s.ListenerTCP(); port != 4321 || ok {
		t.Fatalf("LAN binding %d, %v", port, ok)
	}
	m := NewNetworkManager(NetworkConfig{UseAppAssistant: true, LocalPortFunc: s.Port})
	defer m.Close()
	m.listenerPort, m.listenerLoopback = m.localListener()
	m.bridgeConnected, m.bridgeServiceReg = true, true
	m.bridgeRegisteredPort = m.listenerPort
	m.bridgeStatus = &bridge.Status{Networks: []bridge.NetworkStatus{{ID: "local", PublicNetID: "shared", Connected: true, CapabilitiesKnown: true, ScopedSOCKS5: true, LoopbackTCPPorts: "4321", SelfIPv4: "10.144.0.1"}}}
	s.SetBridgeStatusFunc(m.AdvertisedBridgeStatus)
	if eps := s.AdvertisedEndpoints(); len(eps) != 1 || eps[0].Addr != ln.Addr().String() || eps[0].NetworkID != "" {
		t.Fatalf("LAN endpoints %v", eps)
	}
}

// TestLegacyOverlayHints keeps address exchange independent from listener delegation.
func TestLegacyOverlayHints(t *testing.T) {
	st := &bridge.Status{Dataplane: bridge.DataplaneUserspaceSOCKS5, Networks: []bridge.NetworkStatus{{ID: "old", Connected: true, SelfIPv4: "192.0.2.1"}}}
	m := &NetworkManager{useAppAssistant: true, bridgeConnected: true, bridgeStatus: st, listenerPort: 4321, listenerLoopback: true}
	m.applyServiceLocked(bridge.ManagerSnapshot{Status: st, ServiceRegistered: true, RegisteredServicePort: 4321})
	ad := m.AdvertisedBridgeStatus()
	if ad == nil || len(ad.Networks) != 1 || ad.Networks[0].InboundTCP || m.bridgeReady {
		t.Fatal("legacy hints dropped or promoted to inbound")
	}
	st.Networks[0].CapabilitiesKnown = true
	if ad = m.AdvertisedBridgeStatus(); ad != nil && len(ad.Networks) > 0 {
		t.Fatal("known outbound-only network advertised")
	}
}

// TestNativeLoopbackReceipt rejects other registrations even when both ports are allowed.
func TestNativeLoopbackReceipt(t *testing.T) {
	st := &bridge.Status{Networks: []bridge.NetworkStatus{
		{ID: "native", Connected: true, CapabilitiesKnown: true, ScopedSOCKS5: true, LoopbackTCPPorts: "4321,4322"},
		{ID: "legacy", Connected: true},
	}}
	m := &NetworkManager{useAppAssistant: true, bridgeConnected: true, bridgeStatus: st, listenerPort: 4322, listenerLoopback: true}
	for _, tc := range []struct {
		registered bool
		port       uint16
		want       bool
	}{
		{true, 0, false}, {true, 4321, false}, {true, 4322, true}, {true, 4321, false}, {false, 4322, false},
	} {
		snap := bridge.ManagerSnapshot{Status: st, ServiceRegistered: tc.registered, RegisteredServicePort: tc.port}
		m.applyServiceLocked(snap)
		ad := m.AdvertisedBridgeStatus()
		advertised := ad != nil && len(ad.Networks) > 0
		if advertised != tc.want || advertised && (len(ad.Networks) != 1 || ad.Networks[0].ID != "native") || m.awaitingInboundLocked(snap) == tc.want {
			t.Fatalf("registered=%v receipt=%d advertised=%v pending=%v", tc.registered, tc.port, ad, m.awaitingInboundLocked(snap))
		}
	}
	st.CallerRouted = true
	m.applyServiceLocked(bridge.ManagerSnapshot{Status: st, ServiceRegistered: true})
	if ad := m.AdvertisedBridgeStatus(); ad == nil || len(ad.Networks) != 1 || ad.Networks[0].ID != "legacy" {
		t.Fatalf("legacy route without port receipt: %v", ad)
	}
	st.CallerRouted = false
	st.Dataplane = bridge.DataplaneAndroidUserspace
	st.Capabilities = []string{bridge.CapabilityListenTCP}
	m.applyServiceLocked(bridge.ManagerSnapshot{Status: st, ServiceRegistered: true, InboundListening: true})
	if ad := m.AdvertisedBridgeStatus(); ad == nil || len(ad.Networks) != 1 || ad.Networks[0].ID != "legacy" {
		t.Fatalf("virtual listener without port receipt: %v", ad)
	}
}

// gatedRegistration holds the second port's receipt until the test releases it.
type gatedRegistration struct {
	*mockBridgeHandler
	pending chan struct{}
}

// RegisterService delays acknowledgment while leaving watch updates available.
func (h *gatedRegistration) RegisterService(ctx context.Context, c bridge.Caller, id string, reg bridge.ServiceRegistration) error {
	if reg.Port == 4322 {
		select {
		case <-h.pending:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return h.mockBridgeHandler.RegisterService(ctx, c, id, reg)
}

// TestNativeLoopbackRegistration keeps delegation and advertisement scoped to the current socket and receipt.
func TestNativeLoopbackRegistration(t *testing.T) {
	st := bridge.Status{Protocol: bridge.Protocol, NodeID: nodeid.NodeID{1}, Dataplane: bridge.DataplaneUserspaceSOCKS5, Networks: []bridge.NetworkStatus{
		{ID: "allowed", PublicNetID: "one", Connected: true, CapabilitiesKnown: true, ScopedSOCKS5: true, LoopbackTCPPorts: "4321,4322", SelfIPv4: "10.144.0.1"},
		{ID: "other", PublicNetID: "two", Connected: true, CapabilitiesKnown: true, ScopedSOCKS5: true, LoopbackTCPPorts: "43210", SelfIPv4: "10.145.0.1"},
		{ID: "virtual", PublicNetID: "three", Connected: true, CapabilitiesKnown: true, InboundTCP: true},
	}}
	h := &gatedRegistration{newMockBridgeHandler(st, nil), make(chan struct{})}
	server := bridge.NewServer(h, localipc.Permissions{})
	ctx := t.Context()
	client := bridge.NewClient(func(context.Context) (net.Conn, error) {
		c, s := net.Pipe()
		go server.ServeConn(ctx, s, bridge.Caller{TrustedAndroid: true})
		return c, nil
	})
	var port atomic.Uint32
	var loop atomic.Bool
	port.Store(4321)
	loop.Store(true)
	m := NewNetworkManager(NetworkConfig{UseAppAssistant: true, BridgeClient: client, LocalListenerFunc: func() (uint16, bool) { return uint16(port.Load()), loop.Load() },
		standaloneFactory: func(context.Context, config.EasyTierProfile, string, uint16, func()) standaloneProcess {
			return &fakeStandaloneProc{snap: standaloneSnapshot{State: "running"}}
		},
	})
	m.SetProfiles([]config.EasyTierProfile{{ID: "local", Name: "local", PublicNetID: "one", Enabled: true}, {ID: "second", Name: "second", PublicNetID: "two", Enabled: true}})
	m.Start(ctx)
	defer m.Close()
	defer func() {
		select {
		case <-h.pending:
		default:
			close(h.pending)
		}
	}()
	check := func(want bool) {
		t.Helper()
		waitUntil(t, 3*time.Second, func() bool {
			status := m.Status()
			ad := m.AdvertisedBridgeStatus()
			if !status.Assistant.ServiceRegistered || status.EasyTierProfiles[1].DelegatedToAssistant || status.EasyTierProfiles[0].DelegatedToAssistant != want {
				return false
			}
			if !want {
				return ad == nil || len(ad.Networks) == 0
			}
			return ad != nil && len(ad.Networks) == 1 && ad.Networks[0].ID == "one" && ad.Networks[0].InboundTCP && !ad.CallerRouted && !bridge.SupportsInboundTCP(*ad)
		})
	}
	check(true)
	if route, ok := m.selectRoute("10.144.0.9", "one", ""); !ok || !route.forceProxy || route.opener == nil || route.runner != nil {
		t.Fatal("delegation lost scoped proxy routing")
	}
	if m.BridgeStatus().Networks[0].InboundTCP {
		t.Fatal("raw bridge snapshot was promoted")
	}
	loop.Store(false)
	m.NotifyLocalListenerChanged()
	check(false)
	loop.Store(true)
	m.NotifyLocalListenerChanged()
	check(true)
	port.Store(4322)
	m.NotifyLocalListenerChanged()
	if ad := m.AdvertisedBridgeStatus(); m.Status().Assistant.ServiceRegistered || ad != nil && len(ad.Networks) > 0 {
		t.Fatal("old receipt survived port change")
	}
	close(h.pending)
	check(true)
	next := st
	next.Networks = append([]bridge.NetworkStatus(nil), st.Networks...)
	next.Networks[0].LoopbackTCPPorts = "4321"
	h.pushUpdate(next, nil)
	check(false)
	port.Store(0)
	m.NotifyLocalListenerChanged()
	if ad := m.AdvertisedBridgeStatus(); m.Status().Assistant.ServiceRegistered || ad != nil && len(ad.Networks) > 0 {
		t.Fatal("withdrawn listener advertised")
	}
}
