package core

import (
	"net"
	"strings"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/YuanZhe-99/MyGo-Network/bridge"
	"github.com/YuanZhe-99/MyGo-Network/nodeid"
	"github.com/YuanZhe-99/MyGo-Network/peerdisc"
)

// TestBridgeReconcileOwnership exercises the worker's persisted baseline and commit guards.
func TestBridgeReconcileOwnership(t *testing.T) {
	ctx := t.Context()
	s, err := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), time.Now)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	device := nodeid.NodeID{17}
	host := net.IPv4(100, 64, 0, 17).String()
	addr := net.JoinHostPort(host, "3456")
	p := storage.PairedPeer{NodeID: identity.NewNodeID(), MyGoNodeID: device.Hex(), CertSHA256: strings.Repeat("a", 64)}
	if err := s.UpsertPairedPeer(ctx, p); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SyncPeerRemoteEndpoints(ctx, p.NodeID, []storage.PeerEndpoint{{Addr: addr, Source: storage.EndpointSourceLANDiscovery}}, false); err != nil {
		t.Fatal(err)
	}
	seed := func() {
		t.Helper()
		if _, _, err := s.SyncPeerBridgeEndpoints(ctx, p.NodeID, []storage.PeerEndpoint{{Addr: addr}}); err != nil {
			t.Fatal(err)
		}
	}
	check := func(want bool) {
		t.Helper()
		got, err := s.GetPairedPeer(ctx, p.NodeID)
		if err != nil {
			t.Fatal(err)
		}
		var lan, bridged bool
		for _, ep := range got.RemoteEndpoints {
			lan = lan || ep.Source == storage.EndpointSourceLANDiscovery && ep.Addr == addr
			bridged = bridged || ep.Source == storage.EndpointSourceBridge
		}
		if !lan || bridged != want {
			t.Fatalf("LAN=%v bridge=%v want bridge=%v", lan, bridged, want)
		}
	}
	m := peer.NewNetworkManager(peer.NetworkConfig{ServiceName: "media"})
	m.Start(ctx)
	defer m.Close()
	n := &Node{store: s, network: m, bgCtx: ctx}
	var state bridgeState
	update := func(st *bridge.Status, rows []bridge.PeerRecord) {
		t.Helper()
		u := &bridgeUpdate{manager: m, status: st, records: rows, route: m.RouteContext()}
		n.reconcileBridge(ctx, &state, u, false)
	}
	st := &bridge.Status{}
	empty := []bridge.PeerRecord{}
	seed()
	update(st, empty)
	check(false)
	seed()
	update(nil, nil)
	update(st, nil)
	check(true)
	update(st, empty)
	check(false)
	row := bridge.PeerRecord{
		NodeID: device, IPv4s: []string{host}, Hostname: peerdisc.FormatMeshHostname("media", device.Hex(), 3456),
		Services: []bridge.ServiceRegistration{{Service: "media", Port: 3456, Meta: map[string]string{"cert_sha256": p.CertSHA256}}},
	}
	update(st, []bridge.PeerRecord{row})
	check(true)
	row.Services = []bridge.ServiceRegistration{{Service: "media", Port: 3456, Meta: map[string]string{"cert_sha256": strings.Repeat("b", 64)}}}
	update(st, []bridge.PeerRecord{row})
	check(false)
	seed()
	stale := &bridgeUpdate{manager: m, status: st, records: empty, route: m.RouteContext()}
	m.InvalidateDiscovery()
	n.reconcileBridge(ctx, &state, stale, true)
	check(true)
	old := m
	m = peer.NewNetworkManager(peer.NetworkConfig{ServiceName: "media"})
	m.Start(ctx)
	defer m.Close()
	n.network = m
	stale.route = old.RouteContext()
	n.reconcileBridge(ctx, &state, stale, true)
	check(true)
	update(st, empty)
	check(false)
	seed()
	_, session, err := s.BeginPeerSession(ctx, p.NodeID)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	if err := s.UpsertPairedPeer(ctx, p); err != nil {
		t.Fatal(err)
	}
	u := &bridgeUpdate{manager: m, status: st, records: empty, route: m.RouteContext()}
	if changed, err := n.commitBridge(ctx, u, session, device.Hex(), nil); err == nil || changed {
		t.Fatal("obsolete pairing accepted")
	}
	check(true)
	p.CertSHA256 = strings.Repeat("c", 64)
	if err := s.UpsertPairedPeer(ctx, p); err != nil {
		t.Fatal(err)
	}
	if changed, err := n.applyBridgeUpdate(ctx, u, state.paired[device.Hex()][0], device.Hex(), nil); err == nil || changed {
		t.Fatal("obsolete pairing index accepted")
	}
	check(true)
}

// TestBridgeChangedDevices excludes absent and unchanged pairings from incremental work.
func TestBridgeChangedDevices(t *testing.T) {
	a, b := nodeid.NodeID{1}, nodeid.NodeID{2}
	prior := bridgeIndex([]bridge.PeerRecord{{NodeID: a}, {NodeID: b}})
	next := bridgeIndex([]bridge.PeerRecord{{NodeID: b, RTTMs: 12}})
	keys := bridgeChangedDevices(prior, next, false)
	if len(keys) != 1 || !keys[a.Hex()] {
		t.Fatal("expected only the withdrawn device")
	}
}
