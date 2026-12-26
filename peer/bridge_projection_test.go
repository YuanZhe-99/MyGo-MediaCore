package peer

import (
	"context"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-Helper/localipc"
	"github.com/YuanZhe-99/MyGo-Network/bridge"
	"github.com/YuanZhe-99/MyGo-Network/nodeid"
	"github.com/YuanZhe-99/MyGo-Network/peerdisc"
)

// projectionWatch counts any active lookup that escaped passive reconciliation.
type projectionWatch struct {
	*mockBridgeHandler
	resolves atomic.Int32
}

// Resolve records requests without returning extra evidence.
func (h *projectionWatch) Resolve(context.Context, bridge.Caller, bridge.ResolveQuery) ([]bridge.PeerRecord, error) {
	h.resolves.Add(1)
	return nil, nil
}

// TestBridgeDigestCompleteness distinguishes an unknown peer table from an authoritative empty one.
func TestBridgeDigestCompleteness(t *testing.T) {
	st := &bridge.Status{Protocol: bridge.Protocol}
	if bridgeSnapshotDigest(st, nil) == bridgeSnapshotDigest(st, []bridge.PeerRecord{}) {
		t.Fatal("initial empty list cannot trigger withdrawal")
	}
}

// TestBridgeWatchCompleteness checks the actual watch and manager cache across reconnect.
func TestBridgeWatchCompleteness(t *testing.T) {
	ctx := t.Context()
	st := bridge.Status{Protocol: bridge.Protocol, NodeID: nodeid.NodeID{1}}
	h := &projectionWatch{mockBridgeHandler: newMockBridgeHandler(st, nil)}
	srv := bridge.NewServer(h, localipc.Permissions{})
	var down atomic.Bool
	client := bridge.NewClient(func(context.Context) (net.Conn, error) {
		if down.Load() {
			return nil, bridge.ErrUnavailable
		}
		a, b := net.Pipe()
		go srv.ServeConn(ctx, b, bridge.Caller{TrustedAndroid: true})
		return a, nil
	})
	m := NewNetworkManager(NetworkConfig{ServiceName: "media", UseAppAssistant: true, BridgeClient: client})
	m.Start(ctx)
	defer m.Close()
	empty := func() bool {
		status, rows := m.BridgeDiscoverySnapshot()
		return status != nil && rows != nil && len(rows) == 0
	}
	waitUntil(t, 3*time.Second, empty)
	pin := strings.Repeat("a", 64)
	h.pushUpdate(st, []bridge.PeerRecord{{NodeID: nodeid.NodeID{2}, IPv4s: []string{net.IPv4(100, 64, 0, 2).String()}, Services: []bridge.ServiceRegistration{{Service: "media", Port: 5678, Meta: map[string]string{"cert_sha256": pin}}}}})
	waitUntil(t, 3*time.Second, func() bool {
		status, rows := m.BridgeDiscoverySnapshot()
		return len(m.DiscoveryEndpoints(status, rows, pin)) == 1
	})
	down.Store(true)
	h.disconnectAll()
	waitUntil(t, 3*time.Second, func() bool { status, rows := m.BridgeDiscoverySnapshot(); return status == nil && rows == nil })
	h.pushUpdate(st, []bridge.PeerRecord{})
	down.Store(false)
	waitUntil(t, 5*time.Second, empty)
	if h.resolves.Load() != 0 {
		t.Fatal("passive projection issued an active lookup")
	}
}

// TestPassiveBridgeObservation checks that list reads cannot renew a device or preserve a withdrawn route.
func TestPassiveBridgeObservation(t *testing.T) {
	var clock atomic.Int64
	clock.Store(1000)
	now := func() time.Time { return time.Unix(clock.Load(), 0).UTC() }
	st := bridge.Status{Protocol: bridge.Protocol, NodeID: nodeid.NodeID{1}, Networks: []bridge.NetworkStatus{{ID: "left", Connected: true, PublicNetID: "shared"}}}
	row := bridge.PeerRecord{NodeID: nodeid.NodeID{2}, NetworkIDs: []string{"left"}, IPv4s: []string{net.IPv4(10, 2, 1, 3).String()}, Services: []bridge.ServiceRegistration{{Service: "media", Port: 443}}}
	h := &projectionWatch{mockBridgeHandler: newMockBridgeHandler(st, []bridge.PeerRecord{row})}
	srv := bridge.NewServer(h, localipc.Permissions{})
	client := bridge.NewClient(func(context.Context) (net.Conn, error) {
		a, b := net.Pipe()
		go srv.ServeConn(t.Context(), b, bridge.Caller{TrustedAndroid: true})
		return a, nil
	})
	m := NewNetworkManager(NetworkConfig{ServiceName: "media", UseAppAssistant: true, BridgeClient: client, Now: now})
	m.Start(t.Context())
	defer m.Close()
	waitUntil(t, 2*time.Second, func() bool { return len(m.DiscoveredPeers()) == 1 })
	observed := now()
	route := m.RouteContext()
	clock.Add(60)
	for range 100 {
		ps := m.DiscoveredPeers()
		if len(ps) != 1 || !ps[0].LastSeen.Equal(observed) {
			t.Fatal("passive list renewed discovery")
		}
	}
	row.Services = []bridge.ServiceRegistration{{Service: "media", Port: 8443}}
	h.pushUpdate(st, []bridge.PeerRecord{row})
	waitUntil(t, 2*time.Second, func() bool {
		ps := m.DiscoveredPeers()
		return len(ps) == 1 && ps[0].LastSeen.Equal(now()) && strings.HasSuffix(ps[0].PeerAddr, ":8443")
	})
	if route.Err() == nil || h.resolves.Load() != 0 {
		t.Fatal("route lifetime or passive isolation lost")
	}
}

// TestBridgeProjectionAuthority distinguishes unavailable evidence from a rejected registration.
func TestBridgeProjectionAuthority(t *testing.T) {
	m := NewNetworkManager(NetworkConfig{ServiceName: "media"})
	defer m.Close()
	id := nodeid.NodeID{23}
	pin := strings.Repeat("a", 64)
	st := &bridge.Status{}
	host := net.IPv4(100, 64, 0, 23).String()
	rows := []bridge.PeerRecord{{
		NodeID: id, Hostname: peerdisc.FormatMeshHostname("media", id.Hex(), 4321), IPv4s: []string{host},
		Services: []bridge.ServiceRegistration{{Service: "media", Port: 1234, Meta: map[string]string{"cert_sha256": strings.Repeat("b", 64)}}},
	}}
	if _, ok := m.BridgeProjection(st, rows, pin); ok {
		t.Fatal("inactive manager supplied evidence")
	}
	m.Start(t.Context())
	if _, ok := m.BridgeProjection(nil, rows, pin); ok {
		t.Fatal("disconnect supplied evidence")
	}
	if _, ok := m.BridgeProjection(st, nil, pin); ok {
		t.Fatal("missing list supplied evidence")
	}
	if eps, ok := m.BridgeProjection(st, []bridge.PeerRecord{}, pin); !ok || len(eps) != 0 {
		t.Fatal("empty snapshot ignored")
	}
	if eps, ok := m.BridgeProjection(st, rows, pin); !ok || len(eps) != 0 {
		t.Fatal("conflict retained an address")
	}
	rows[0].Services = append(rows[0].Services, bridge.ServiceRegistration{Service: "media", Port: 5678, Meta: map[string]string{"cert_sha256": pin}})
	if eps, ok := m.BridgeProjection(st, rows, pin); !ok || len(eps) != 1 || eps[0].Addr != net.JoinHostPort(host, "5678") {
		t.Fatal("lost or mixed sibling registration")
	}
}
