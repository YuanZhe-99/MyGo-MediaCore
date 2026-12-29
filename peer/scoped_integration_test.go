package peer

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-Helper/localipc"
	"github.com/YuanZhe-99/MyGo-MediaCore/config"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/YuanZhe-99/MyGo-Network/bridge"
	"github.com/YuanZhe-99/MyGo-Network/netkey"
	"github.com/YuanZhe-99/MyGo-Network/peerdisc"
)

// scopedStreamProxy checks the common SOCKS destination and relays to this network's listener.
func scopedStreamProxy(t *testing.T, ctx context.Context, common, backend *streamNode) (*streamProxy, string) {
	t.Helper()
	ln, err := net.Listen("tcp4", net.JoinHostPort(net.IPv4(127, 0, 0, 1).String(), "0"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	p := &streamProxy{mockBridgeHandler: newMockBridgeHandler(bridge.Status{}, nil), target: common, viaInbound: true}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go p.HandleSOCKS5(ctx, bridge.Caller{}, c)
		}
	}()
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case relay := <-p.inboundBridge:
				up, err := (&net.Dialer{}).DialContext(ctx, "tcp4", backend.srv.Addr())
				if err != nil {
					return
				}
				go relay(up)
			}
		}
	}()
	return p, ln.Addr().String()
}

// TestLegacyPortEvidence accepts only a successfully verified port from the same network.
func TestLegacyPortEvidence(t *testing.T) {
	paths := []storage.PeerEndpoint{
		{Addr: "foreign.invalid:9411", NetworkID: "foreign", Reachable: true, LastVerifiedAt: 10},
		{Addr: "failed.invalid:9412", NetworkID: "home", LastVerifiedAt: 9},
	}
	if legacyPort("home", paths) != 0 {
		t.Error("failed path supplied an unverified port")
	}
	paths = append(paths, storage.PeerEndpoint{Addr: "old.invalid:9413", NetworkID: "home", Reachable: true, LastVerifiedAt: 7})
	if legacyPort("home", paths) != 9413 {
		t.Error("missing last successful port")
	}
	if legacyPort("", paths) != 0 || legacyPort("home", nil) != 0 {
		t.Fatal("invented a port without evidence")
	}
}

// TestStandalonePortRecovery checks pinned manifest and ping requests after the only saved port disappears.
func TestStandalonePortRecovery(t *testing.T) {
	// Each node migrates its own SQLite databases. Keep that work outside the
	// port recovery budget, especially on instrumented Windows builds.
	setup, stop := context.WithTimeout(t.Context(), time.Minute)
	defer stop()
	client := newStreamNode(t, setup, "client", net.IPv4(10, 3, 2, 1).String())
	server := newStreamNode(t, setup, "remote", net.IPv4(10, 3, 2, 2).String())
	stop()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	if err := server.db.UpsertPairedPeer(ctx, storage.PairedPeer{NodeID: client.id.NodeID, CertSHA256: client.id.CertSHA256}); err != nil {
		t.Fatal(err)
	}
	proxy, local := scopedStreamProxy(t, ctx, server, server)
	scope := netkey.EasyTierKey("zone", "").PublicID()
	name := peerdisc.FormatMeshHostname("media", server.id.MyGoNodeID, server.srv.Port())
	m := NewNetworkManager(NetworkConfig{ServiceName: "media", LocalMyGoNodeID: client.id.MyGoNodeID, standaloneFactory: func(context.Context, config.EasyTierProfile, string, uint16, func()) standaloneProcess {
		return &fakeStandaloneProc{snap: standaloneSnapshot{State: "running", VirtualIPv4: client.ip, VirtualDomain: "self.private.invalid", Socks5Addr: local, Peers: []standalonePeerInfo{{Hostname: name, IPv4: server.ip}}}}
	}})
	m.SetProfiles([]config.EasyTierProfile{{ID: "one", Name: "zone", PublicNetID: scope, Enabled: true}})
	m.Start(ctx)
	defer m.Close()
	waitUntil(t, 2*time.Second, func() bool { return len(m.DiscoveredPeers()) == 1 })
	var queries atomic.Int32
	netProbeMu.Lock()
	old := systemLookupIPFn
	systemLookupIPFn = func(context.Context, string) ([]net.IP, error) {
		queries.Add(1)
		return nil, errors.New("unexpected lookup")
	}
	netProbeMu.Unlock()
	defer func() { netProbeMu.Lock(); systemLookupIPFn = old; netProbeMu.Unlock() }()
	port := strconv.Itoa(int(server.srv.Port()))
	rec := storage.PairedPeer{NodeID: server.id.NodeID, MyGoNodeID: server.id.MyGoNodeID, CertSHA256: server.id.CertSHA256}
	request := WithPeerEndpoint(ctx, m, storage.PeerEndpoint{})
	manifest, err := FetchCatalogManifest(request, client.id, rec)
	if err != nil || manifest.NodeID != server.id.NodeID || manifest.MatchedEndpoint.NetworkID != scope || manifest.MatchedEndpoint.Addr != net.JoinHostPort(server.ip, port) {
		t.Fatal("manifest did not recover the scoped dynamic port", err)
	}
	rec.RemoteEndpoints = []storage.PeerEndpoint{{Addr: net.JoinHostPort(name+".private.invalid", port), Source: storage.EndpointSourcePeerAuto, NetworkID: scope}}
	info, err := PingPeerInfo(request, client.id, rec)
	if err != nil || !info.OK || info.Recovered || info.MatchedEndpoint.NetworkID != scope {
		t.Fatal("custom zone did not use the matching proxy", err)
	}
	rec.RemoteEndpoints = []storage.PeerEndpoint{{Addr: "old.local:443", Source: storage.EndpointSourcePeerAuto}}
	info, err = PingPeerInfo(request, client.id, rec)
	if err != nil || !info.Recovered || info.MatchedEndpoint.NetworkID != scope || queries.Load() != 0 || proxy.connections.Load() != 3 {
		t.Fatalf("recovery error=%v system=%d connects=%d", err, queries.Load(), proxy.connections.Load())
	}
	// A legacy host advertises the device only. Recover its current IP from the
	// profile and the port from a verified, now unavailable address on that profile.
	m.Close()
	legacy := NewNetworkManager(NetworkConfig{ServiceName: "media", LocalMyGoNodeID: client.id.MyGoNodeID, standaloneFactory: func(context.Context, config.EasyTierProfile, string, uint16, func()) standaloneProcess {
		return &fakeStandaloneProc{snap: standaloneSnapshot{State: "running", VirtualIPv4: client.ip, Socks5Addr: local, Peers: []standalonePeerInfo{{Hostname: peerdisc.FormatMeshHostname("media", server.id.MyGoNodeID, 0), IPv4: server.ip}}}}
	}})
	legacy.SetProfiles([]config.EasyTierProfile{{ID: "legacy", Name: "zone", PublicNetID: scope, Enabled: true}})
	legacy.Start(ctx)
	defer legacy.Close()
	waitUntil(t, time.Second, func() bool { return len(legacy.peerDiscInput().StandalonePeers) == 1 })
	if eps := legacy.ResolvePeerEndpoints(nil, server.id.MyGoNodeID, server.id.CertSHA256, 0); len(eps) != 0 {
		t.Fatal("guessed a port for a device-only name")
	}
	rec.RemoteEndpoints = []storage.PeerEndpoint{{Addr: net.JoinHostPort("obsolete.invalid", port), Source: storage.EndpointSourcePeerAuto, NetworkID: scope, Reachable: true, LastVerifiedAt: time.Now().Unix()}}
	info, err = PingPeerInfo(WithPeerEndpoint(ctx, legacy, storage.PeerEndpoint{}), client.id, rec)
	if err != nil || !info.Recovered || info.MatchedEndpoint.Addr != net.JoinHostPort(server.ip, port) || info.MatchedEndpoint.NetworkID != scope || queries.Load() != 0 {
		t.Fatal("verified legacy port was not recovered in its original network", err)
	}
}

// overlappingHub serves only acknowledged upgrades to the third network.
type overlappingHub struct {
	*mockBridgeHandler
	relay *streamProxy
}

// PrepareSOCKS5 rejects an incorrect local network identifier before releasing a stream.
func (h *overlappingHub) PrepareSOCKS5(ctx context.Context, caller bridge.Caller, id string) (func(net.Conn) error, error) {
	if id != "third" {
		return nil, bridge.ErrUnavailable
	}
	return func(c net.Conn) error { return h.relay.HandleSOCKS5(ctx, caller, c) }, nil
}

// HandleSOCKS5 forbids unscoped fallback during the overlapping network test.
func (h *overlappingHub) HandleSOCKS5(context.Context, bridge.Caller, net.Conn) error {
	return bridge.ErrUnavailable
}

// TestScopedPeerDialOverlappingNetworks checks pairing, manifests, playback and withdrawal on three paths.
func TestScopedPeerDialOverlappingNetworks(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	client := newStreamNode(t, ctx, "client", net.IPv4(100, 64, 0, 1).String())
	ip := net.IPv4(100, 64, 0, 2).String()
	first := newStreamNode(t, ctx, "first", ip)
	second := newStreamNode(t, ctx, "second", ip)
	third := newStreamNode(t, ctx, "third", ip)
	addr := net.JoinHostPort(ip, strconv.Itoa(int(first.srv.Port())))
	a, proxyA := scopedStreamProxy(t, ctx, first, first)
	b, proxyB := scopedStreamProxy(t, ctx, first, second)
	thirdRelay, _ := scopedStreamProxy(t, ctx, first, third)
	thirdScope := netkey.EasyTierKey("third", "").PublicID()
	status := bridge.Status{Protocol: bridge.Protocol, Dataplane: bridge.DataplaneAndroidUserspace, Networks: []bridge.NetworkStatus{{ID: "third", Connected: true, Kind: "easytier", PublicNetID: thirdScope, CapabilitiesKnown: true, ScopedSOCKS5: true}}}
	hub := &overlappingHub{newMockBridgeHandler(status, nil), thirdRelay}
	srv := bridge.NewServer(hub, localipc.Permissions{})
	bridgeClient := bridge.NewClient(func(context.Context) (net.Conn, error) {
		c, s := net.Pipe()
		go srv.ServeConn(ctx, s, bridge.Caller{TrustedAndroid: true})
		return c, nil
	})
	profiles := []config.EasyTierProfile{
		{ID: "local-a", Name: "alpha", PublicNetID: netkey.EasyTierKey("alpha", "").PublicID(), Enabled: true},
		{ID: "local-b", Name: "bravo", PublicNetID: netkey.EasyTierKey("bravo", "").PublicID(), Enabled: true},
	}
	proxies := map[string]string{profiles[0].ID: proxyA, profiles[1].ID: proxyB}
	m := NewNetworkManager(NetworkConfig{
		UseAppAssistant: true, BridgeClient: bridgeClient, ServiceName: "media",
		LocalNodeID: client.id.NodeID, LocalMyGoNodeID: client.id.MyGoNodeID,
		CertSHA256: client.id.CertSHA256, LocalPortFunc: client.srv.Port,
		standaloneFactory: func(_ context.Context, profile config.EasyTierProfile, _ string, _ uint16, _ func()) standaloneProcess {
			return &fakeStandaloneProc{snap: standaloneSnapshot{
				State: "running", VirtualIPv4: client.ip, Socks5Addr: proxies[profile.ID],
				Peers: []standalonePeerInfo{{Hostname: "remote", IPv4: ip}},
			}}
		},
	})
	m.SetProfiles(profiles)
	m.Start(ctx)
	defer m.Close()
	ready := func(i int) bool {
		r, ok := m.selectRoute(ip, profiles[i].PublicNetID, storage.EndpointSourcePeerAuto)
		return ok && r.runner != nil && r.runner.profileID == profiles[i].ID
	}
	waitUntil(t, 5*time.Second, func() bool { return ready(0) && ready(1) && m.BridgeStatus() != nil })
	check := func(wantA, wantB int32) {
		t.Helper()
		if gotA, gotB := a.connections.Load(), b.connections.Load(); gotA != wantA || gotB != wantB {
			t.Fatalf("SOCKS CONNECT counts (%d, %d), want (%d, %d)", gotA, gotB, wantA, wantB)
		}
	}
	pair := func(dst *streamNode, scope string) storage.PairedPeer {
		t.Helper()
		invite, err := dst.srv.IssuePairingInvite(time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		card := DiscoveredPeer{Source: DiscoverySourceEasyTier, PeerAddr: addr, NetworkID: scope,
			NodeID: dst.id.NodeID, MyGoNodeID: dst.id.MyGoNodeID, CertSHA256: dst.id.CertSHA256}
		if scope == thirdScope {
			card.Source = DiscoverySourceAssistant
		}
		rec, err := PairWithIntent(ctx, client.id, "client", nil, card.PairingIntent(), invite.Code, m)
		if err != nil || rec.NodeID != dst.id.NodeID || rec.CertSHA256 != dst.id.CertSHA256 || rec.Address != addr {
			t.Fatalf("scoped pairing failed: %v", err)
		}
		if err := client.db.UpsertPairedPeer(ctx, rec); err != nil {
			t.Fatal(err)
		}
		stored, err := client.db.GetPairedPeer(ctx, dst.id.NodeID)
		if err != nil || stored.CertSHA256 != dst.id.CertSHA256 {
			t.Fatalf("missing paired identity: %v", err)
		}
		// Exclude listener addresses and device lookup so only the saved path can succeed.
		for _, ep := range stored.RemoteEndpoints {
			if ep.Addr == addr && ep.NetworkID == scope && ep.Reachable {
				return storage.PairedPeer{NodeID: stored.NodeID, CertSHA256: stored.CertSHA256,
					Address: addr, RemoteEndpoints: []storage.PeerEndpoint{ep}}
			}
		}
		t.Fatal("pairing lost the selected network")
		return storage.PairedPeer{}
	}
	ping := func(rec storage.PairedPeer, reachable bool) {
		t.Helper()
		ep := rec.RemoteEndpoints[0]
		info, err := PingPeerInfo(WithPeerEndpoint(ctx, m, ep), client.id, rec)
		if !reachable {
			if err == nil || info.OK || ctx.Err() != nil {
				t.Fatal("withdrawn path was not rejected within the test deadline")
			}
			return
		}
		if err != nil || !info.OK || info.NodeID != rec.NodeID || info.MatchedEndpoint.Addr != addr || info.MatchedEndpoint.NetworkID != ep.NetworkID {
			t.Fatalf("scoped ping failed: %v", err)
		}
	}
	left := pair(first, profiles[0].PublicNetID)
	check(1, 0)
	right := pair(second, profiles[1].PublicNetID)
	check(1, 1)
	ping(left, true)
	check(2, 1)
	ping(right, true)
	check(2, 2)
	viaHub := pair(third, thirdScope)
	ping(viaHub, true)
	for dst, rec := range map[*streamNode]storage.PairedPeer{first: left, second: right, third: viaHub} {
		if _, err := dst.db.SetPeerLibrarySyncMode(ctx, client.id.NodeID, dst.file.LibraryID, storage.SyncModeStream, "", "", false); err != nil {
			t.Fatal(err)
		}
		ep := rec.RemoteEndpoints[0]
		rctx := WithPeerEndpoint(ctx, m, ep)
		manifest, err := FetchCatalogManifest(rctx, client.id, rec)
		if err != nil || manifest.NodeID != dst.id.NodeID || manifest.MatchedEndpoint.NetworkID != ep.NetworkID {
			t.Fatal("wrong scoped manifest", err)
		}
		cli := NewPeerStreamingHTTPClient(client.id, rec, m, 3*time.Second)
		req, err := http.NewRequestWithContext(rctx, http.MethodGet, "https://"+addr+"/peer/v1/files/"+string(dst.file.FileID)+"/stream", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Range", "bytes=1-5")
		resp, err := cli.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		cli.CloseIdleConnections()
		if err != nil || resp.StatusCode != http.StatusPartialContent || string(data) != dst.body[1:6] || PeerResponseEndpoint(resp).NetworkID != ep.NetworkID {
			t.Fatal("cross-network playback", err)
		}
	}
	check(4, 4)
	if thirdRelay.connections.Load() != 4 {
		t.Fatal("missing acknowledged bridge traffic")
	}

	// Both listeners stay live. The remaining network now owns the only exact IP match.
	m.SetProfiles(profiles[1:])
	waitUntil(t, 5*time.Second, func() bool { return !ready(0) && ready(1) })
	ping(left, false)
	check(4, 4)
	ping(right, true)
	check(4, 5)
	ping(viaHub, true)
	if thirdRelay.connections.Load() != 5 {
		t.Fatal("unrelated profile withdrawal changed bridge ownership")
	}
}
