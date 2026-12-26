package storage

import (
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
)

// TestEndpointNetworkCapacity keeps a second network and all sources of its only route.
func TestEndpointNetworkCapacity(t *testing.T) {
	var input []PeerEndpoint
	for i := range maxPeerAddresses {
		input = append(input, PeerEndpoint{Addr: fmt.Sprintf("10.1.2.%d:443", i+1), NetworkID: "one", Source: EndpointSourceBridge, Reachable: true, LastVerifiedAt: 10})
	}
	other := input[0]
	other.NetworkID = "two"
	input = append(input, other)
	other.Source = EndpointSourcePeerAuto
	input = append(input, other)
	for range 2 {
		got := NormalizePeerEndpoints(input)
		if len(got) != maxPeerAddresses+1 || !slices.Contains(got, NormalizePeerEndpoints([]PeerEndpoint{other})[0]) {
			t.Fatal("lost alternate network or source")
		}
		slices.Reverse(input)
	}
}

// TestEndpointWithdrawal checks that persisted address projections cannot recreate a removed source.
func TestEndpointWithdrawal(t *testing.T) {
	ctx := t.Context()
	id := identity.NewNodeID()
	local := identity.NewNodeID()
	dir := t.TempDir()
	s, err := Open(ctx, dir, local, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if s != nil {
			_ = s.Close()
		}
	}()
	const a = "10.3.1.2:37891"
	if err = s.UpsertPairedPeer(ctx, PairedPeer{NodeID: id, Address: a, CertSHA256: string(id)}); err != nil {
		t.Fatal(err)
	}
	p, err := s.RecordPeerEndpointProbes(ctx, id, "", nil, []string{a})
	if err != nil {
		t.Fatal(err)
	}
	checkEmpty := func(p PairedPeer) {
		t.Helper()
		if p.Address != "" || len(p.Addresses) > 0 || len(p.EffectiveAddresses()) > 0 {
			t.Errorf("withdrawn address %q, candidates %v", p.Address, p.EffectiveAddresses())
		}
	}
	checkEmpty(p)
	if _, err = s.SetPeerManualAddresses(ctx, id, []string{a}); err != nil {
		t.Fatal(err)
	}
	p, err = s.SetPeerManualAddresses(ctx, id, nil)
	if err != nil {
		t.Fatal(err)
	}
	checkEmpty(p)
	if _, _, err = s.SyncPeerBridgeEndpoints(ctx, id, []PeerEndpoint{{Addr: a}}); err != nil {
		t.Fatal(err)
	}
	if err = s.TouchPeerSeen(ctx, id, a); err != nil {
		t.Fatal(err)
	}
	p, _, err = s.SyncPeerBridgeEndpoints(ctx, id, nil)
	if err != nil {
		t.Fatal(err)
	}
	checkEmpty(p)
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(ctx, dir, local, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	p, err = s.GetPairedPeer(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	checkEmpty(p)
}

// TestEndpointConcurrentSources verifies concurrent commits and scoped probe ownership on overlapping networks.
func TestEndpointConcurrentSources(t *testing.T) {
	ctx := t.Context()
	s, err := Open(ctx, t.TempDir(), identity.NewNodeID(), time.Now)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	id := identity.NewNodeID()
	if err = s.UpsertPairedPeer(ctx, PairedPeer{NodeID: id, CertSHA256: string(id)}); err != nil {
		t.Fatal(err)
	}
	const a = "10.3.1.2:37891"
	for i := range 8 {
		start := make(chan struct{})
		var wg sync.WaitGroup
		manual := fmt.Sprintf("box.example:%d", 23000+i)
		remote := fmt.Sprintf("remote.example:%d", 34000+i)
		for _, write := range []func() error{
			func() error { _, e := s.SetPeerManualAddresses(ctx, id, []string{manual}); return e },
			func() error {
				_, e := s.SyncPeerRemoteEndpoints(ctx, id, []PeerEndpoint{{Addr: remote, Source: EndpointSourcePeerAuto}}, true)
				return e
			},
			func() error {
				_, _, e := s.SyncPeerBridgeEndpoints(ctx, id, []PeerEndpoint{{Addr: a, NetworkID: "north"}, {Addr: a, NetworkID: "south"}})
				return e
			},
		} {
			wg.Go(func() {
				<-start
				if e := write(); e != nil {
					t.Error(e)
				}
			})
		}
		close(start)
		wg.Wait()
		p, err := s.RecordPeerEndpointProbes(ctx, id, a, []PeerEndpoint{{Addr: a, NetworkID: "north", Reachable: true, LastVerifiedAt: int64(i + 1)}}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(p.ManualAddresses) != 1 || p.ManualAddresses[0] != manual || len(p.RemoteEndpoints) != 3 {
			t.Fatalf("lost source: %v %v", p.ManualAddresses, p.RemoteEndpoints)
		}
		for _, ep := range p.RemoteEndpoints {
			if ep.Reachable != (ep.NetworkID == "north") || ep.NetworkID == "" && ep.Addr != remote {
				t.Fatalf("stale or cross-network evidence: %+v", ep)
			}
		}
	}
}

// TestBridgeWriteOwnership rejects updates from replaced pairings and stale device mappings.
func TestBridgeWriteOwnership(t *testing.T) {
	ctx := t.Context()
	s, err := Open(ctx, t.TempDir(), identity.NewNodeID(), time.Now)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	id := identity.NewNodeID()
	p := PairedPeer{NodeID: id, MyGoNodeID: "0123456789abcdef", CertSHA256: string(id)}
	if err = s.UpsertPairedPeer(ctx, p); err != nil {
		t.Fatal(err)
	}
	_, old, err := s.BeginPeerSession(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	if err = s.UpsertPairedPeer(ctx, p); err != nil {
		t.Fatal(err)
	}
	eps := []PeerEndpoint{{NetworkID: "home", Addr: "10.0.3.4:5678"}}
	if _, err = old.SyncBridgeEndpoints(ctx, p.MyGoNodeID, eps); err == nil {
		t.Fatal("accepted obsolete session")
	}
	_, current, err := s.BeginPeerSession(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	defer current.Close()
	if _, err = s.UpdatePeerMyGoNodeID(ctx, id, "fedcba9876543210"); err != nil {
		t.Fatal(err)
	}
	if _, err = current.SyncBridgeEndpoints(ctx, p.MyGoNodeID, eps); err == nil {
		t.Fatal("accepted obsolete mapping")
	}
	got, err := s.GetPairedPeer(ctx, id)
	if err != nil || len(got.RemoteEndpoints) != 0 {
		t.Fatal("mutated replacement", err)
	}
	if changed, err := current.SyncBridgeEndpoints(ctx, got.MyGoNodeID, eps); err != nil || !changed {
		t.Fatal("current mapping rejected", err)
	}
}

// TestAdvertisementNoWrite rejects any SQL update on a repeated advertisement.
func TestAdvertisementNoWrite(t *testing.T) {
	ctx := t.Context()
	s, err := Open(ctx, t.TempDir(), identity.NewNodeID(), time.Now)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	id := identity.NewNodeID()
	if err = s.UpsertPairedPeer(ctx, PairedPeer{NodeID: id, CertSHA256: string(id)}); err != nil {
		t.Fatal(err)
	}
	eps := []PeerEndpoint{{Addr: "host.example:8789", Source: EndpointSourcePeerAuto}}
	if _, changed, err := s.SyncPeerRemoteEndpointsChanged(ctx, id, eps, true); err != nil || !changed {
		t.Fatal(changed, err)
	}
	if _, err = s.mediaDB.ExecContext(ctx, `CREATE TRIGGER reject_duplicate BEFORE UPDATE ON paired_peers BEGIN SELECT RAISE(ABORT,'duplicate'); END`); err != nil {
		t.Fatal(err)
	}
	if _, changed, err := s.SyncPeerRemoteEndpointsChanged(ctx, id, eps, true); err != nil || changed {
		t.Fatal(changed, err)
	}
	if _, changed, err := s.SyncPeerRemoteEndpointsChanged(ctx, id, nil, true); err == nil || changed {
		t.Fatal("reported a failed update as committed")
	}
}

// TestOutboundObservationOrder verifies stale failures, incoming requests and restart do not fabricate reachability.
func TestOutboundObservationOrder(t *testing.T) {
	ctx := t.Context()
	local, id := identity.NewNodeID(), identity.NewNodeID()
	dir := t.TempDir()
	s, err := Open(ctx, dir, local, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if s != nil {
			_ = s.Close()
		}
	}()
	if err = s.UpsertPairedPeer(ctx, PairedPeer{NodeID: id, CertSHA256: string(id)}); err != nil {
		t.Fatal(err)
	}
	_, a, err := s.BeginPeerSession(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	_, b, err := s.BeginPeerSession(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if err = b.ObserveOutbound(ctx, true, nil); err != nil {
		t.Fatal(err)
	}
	if err = a.ObserveOutbound(ctx, false, func() error { t.Fatal("stale probe committed"); return nil }); err != nil {
		t.Fatal(err)
	}
	if p, err := s.GetPairedPeer(ctx, id); err != nil || !p.Online {
		t.Fatal("stale failure", err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(ctx, dir, local, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.TouchPeerSeen(ctx, id, ""); err != nil {
		t.Fatal(err)
	}
	if p, err := s.GetPairedPeer(ctx, id); err != nil || p.Online {
		t.Fatal("stale online evidence", err)
	}
}

// TestEndpointRetention checks independent source withdrawal and ranking before truncation.
func TestEndpointRetention(t *testing.T) {
	const a = "10.3.1.2:37891"
	eps := NormalizePeerEndpoints([]PeerEndpoint{{Addr: a, Source: EndpointSourcePeerAuto}, {Addr: a, Source: EndpointSourceBridge}})
	if len(eps) != 2 {
		t.Error("lost independent source")
	}
	var old []PeerEndpoint
	for i := range maxPeerAddresses {
		old = append(old, PeerEndpoint{Addr: fmt.Sprintf("10.1.0.%d:4567", i+1), Source: EndpointSourcePeerAuto, LastVerifiedAt: 1})
	}
	next := mergeRemoteEndpoints(old, []PeerEndpoint{{Addr: a, Source: EndpointSourceLANDiscovery}}, false)
	for _, ep := range next {
		if ep.Addr == a {
			return
		}
	}
	t.Fatal("fresh candidate lost before ranking")
}
