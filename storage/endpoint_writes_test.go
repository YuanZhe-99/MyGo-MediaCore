package storage

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
)

// TestRTTWriteChanges checks matched rows even when SQLite could elide the disk write.
func TestRTTWriteChanges(t *testing.T) {
	ctx := t.Context()
	s, err := Open(ctx, t.TempDir(), identity.NewNodeID(), time.Now)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	id := identity.NewNodeID()
	if err := s.UpsertPairedPeer(ctx, PairedPeer{NodeID: id, CertSHA256: string(id)}); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{`CREATE TABLE rtt_writes (value INTEGER)`, `CREATE TRIGGER watch_rtt AFTER UPDATE OF last_rtt_ms ON paired_peers BEGIN INSERT INTO rtt_writes VALUES (NEW.last_rtt_ms); END`} {
		if _, err := s.mediaDB.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for _, rtt := range []int{5, 5, 6, 6, -1, 0} {
		if err := s.SetPeerRTT(ctx, id, rtt); err != nil {
			t.Fatal(err)
		}
	}
	var count int
	if err := s.mediaDB.QueryRowContext(ctx, `SELECT count(*) FROM rtt_writes`).Scan(&count); err != nil || count != 3 {
		t.Fatalf("RTT assignments=%d, err=%v", count, err)
	}
}

// TestEndpointProbeWriteCounts counts SQL assignments even when a column retains its value.
func TestEndpointProbeWriteCounts(t *testing.T) {
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Second)
	s, err := Open(ctx, t.TempDir(), identity.NewNodeID(), func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	id := identity.NewNodeID()
	a, b := NormalizePeerAddress("a.example"), NormalizePeerAddress("b.example")
	if err := s.UpsertPairedPeer(ctx, PairedPeer{NodeID: id, CertSHA256: string(id), Address: a, Addresses: []string{b}}); err != nil {
		t.Fatal(err)
	}
	exec := func(query string) {
		t.Helper()
		if _, err := s.mediaDB.ExecContext(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	exec(`CREATE TABLE writes (slot INTEGER)`)
	for i, column := range []string{"", " OF last_seen_at", " OF address", " OF addresses_json", " OF remote_endpoints_json"} {
		exec(fmt.Sprintf(`CREATE TRIGGER count_%d AFTER UPDATE%s ON paired_peers BEGIN INSERT INTO writes VALUES (%d); END`, i, column, i))
	}
	check := func(want [5]int) {
		t.Helper()
		var got [5]int
		for i := range got {
			if err := s.mediaDB.QueryRowContext(ctx, `SELECT count(*) FROM writes WHERE slot=?`, i).Scan(&got[i]); err != nil {
				t.Fatal(err)
			}
		}
		if got != want {
			t.Fatalf("writes [total seen primary ranked remote] = %v, want %v", got, want)
		}
	}
	result := PeerEndpoint{Addr: b, Reachable: true, RTTMs: 5, LastVerifiedAt: now.Unix()}
	record := func(winner string) PairedPeer {
		t.Helper()
		p, err := s.RecordPeerEndpointProbes(ctx, id, winner, []PeerEndpoint{result}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	record(b)
	for range 10 {
		record(b)
	}
	check([5]int{1, 0, 1, 1, 1})
	now = now.Add(time.Second)
	if !record(b).LastSeenAt.Equal(now) {
		t.Fatal("missing heartbeat")
	}
	check([5]int{2, 1, 1, 1, 1})
	now = now.Add(-time.Second)
	if !record(b).LastSeenAt.Equal(now.Add(time.Second)) {
		t.Fatal("heartbeat regressed")
	}
	check([5]int{2, 1, 1, 1, 1})
	now = now.Add(time.Second)
	result.LastVerifiedAt = now.Unix()
	record(b)
	check([5]int{3, 1, 1, 1, 2})
	result.RTTMs++
	record(b)
	check([5]int{4, 1, 1, 1, 3})
	now = now.Add(time.Second)
	result.Reachable, result.RTTMs = false, 0
	result.LastVerifiedAt--
	record("")
	check([5]int{4, 1, 1, 1, 3})
	result.LastVerifiedAt = now.Unix()
	record("")
	record("")
	check([5]int{5, 1, 1, 2, 4})
	exec(`CREATE TRIGGER reject_probe BEFORE UPDATE ON paired_peers BEGIN SELECT RAISE(ABORT,'write rejected'); END`)
	if _, err := s.RecordPeerEndpointProbes(ctx, id, a, nil, []string{b}); err == nil {
		t.Fatal("ignored failed update")
	}
	p, err := s.GetPairedPeer(ctx, id)
	if err != nil || p.Address != b || len(p.RemoteEndpoints) != 2 || p.RemoteEndpoints[1].LastVerifiedAt != result.LastVerifiedAt {
		t.Fatal("failed update changed stored state", err)
	}
	check([5]int{5, 1, 1, 2, 4})
}

// TestEndpointConcurrentProbeWrites checks that each independent observation survives concurrent commits.
func TestEndpointConcurrentProbeWrites(t *testing.T) {
	ctx := t.Context()
	s, err := Open(ctx, t.TempDir(), identity.NewNodeID(), time.Now)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	id := identity.NewNodeID()
	var endpoints []PeerEndpoint
	for i := range maxPeerAddresses {
		endpoints = append(endpoints, PeerEndpoint{Addr: fmt.Sprintf("peer%02d.example", i)})
	}
	if err := s.UpsertPairedPeer(ctx, PairedPeer{NodeID: id, CertSHA256: string(id), RemoteEndpoints: endpoints}); err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i, ep := range endpoints {
		wg.Go(func() {
			<-start
			ep.LastVerifiedAt = int64(i + 1)
			if _, err := s.RecordPeerEndpointProbes(ctx, id, "", []PeerEndpoint{ep}, nil); err != nil {
				t.Error(err)
			}
		})
	}
	close(start)
	wg.Wait()
	p, err := s.GetPairedPeer(ctx, id)
	if err != nil || len(p.RemoteEndpoints) != len(endpoints) {
		t.Fatal("missing paths", err)
	}
	for i, ep := range p.RemoteEndpoints {
		if ep.LastVerifiedAt != int64(i+1) {
			t.Errorf("missing observation %d", i)
		}
	}
}

// TestEndpointReadFailurePreservesSources checks invalid persisted data cannot become an empty merge base.
func TestEndpointReadFailurePreservesSources(t *testing.T) {
	ctx := t.Context()
	s, err := Open(ctx, t.TempDir(), identity.NewNodeID(), time.Now)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	p := PairedPeer{NodeID: identity.NewNodeID(), Address: "a.example"}
	p.CertSHA256 = string(p.NodeID)
	if err = s.UpsertPairedPeer(ctx, p); err != nil {
		t.Fatal(err)
	}
	before, err := s.GetPairedPeer(ctx, p.NodeID)
	if err != nil {
		t.Fatal(err)
	}
	for _, column := range []string{"remote_endpoints_json", "manual_addresses_json"} {
		if _, err = s.mediaDB.ExecContext(ctx, `UPDATE paired_peers SET `+column+`='['`); err != nil {
			t.Fatal(err)
		}
		if err = s.UpsertPairedPeer(ctx, p); err == nil {
			t.Error("upsert ignored invalid", column)
		}
		if err = s.TouchPeerSeen(ctx, p.NodeID, "b.example"); err == nil {
			t.Error("touch ignored invalid", column)
		}
		if _, err = s.RecordPeerEndpointProbes(ctx, p.NodeID, p.Address, nil, nil); err == nil {
			t.Error("probe ignored invalid", column)
		}
		if err = s.ResetPeerSessionOnPair(ctx, p); err == nil {
			t.Error("reset ignored invalid", column)
		}
		var version int64
		if err = s.mediaDB.QueryRowContext(ctx, `SELECT granted_perm_version FROM paired_peers`).Scan(&version); err != nil || version != before.GrantedPermVersion {
			t.Fatal("reset mutated permissions before reading sources", version, err)
		}
		res, err := s.mediaDB.ExecContext(ctx, `UPDATE paired_peers SET `+column+`='[]' WHERE `+column+`='['`)
		if err != nil {
			t.Fatal(err)
		}
		if n, err := res.RowsAffected(); err != nil || n != 1 {
			t.Fatal("overwritten source", column, err)
		}
	}
}

// TestEndpointLimitCountsPaths checks enrichment precedes selection and all owners survive for each retained path.
func TestEndpointLimitCountsPaths(t *testing.T) {
	var incoming []PeerEndpoint
	for i := 0; i <= maxPeerAddresses; i++ {
		for _, source := range []string{EndpointSourcePeerAuto, EndpointSourceLANDiscovery} {
			incoming = append(incoming, PeerEndpoint{Addr: fmt.Sprintf("candidate%02d.example", i), Source: source})
		}
	}
	verified := incoming[len(incoming)-1]
	verified.LastVerifiedAt, verified.Reachable = 10, true
	got := mergeRemoteEndpoints([]PeerEndpoint{verified, incoming[len(incoming)-2]}, incoming, true)
	owners := map[endpointPath]int{}
	verifiedCount := 0
	for _, ep := range got {
		owners[ep.pathKey()]++
		if ep.Reachable && ep.LastVerifiedAt == 10 && ep.Addr == NormalizePeerAddress(verified.Addr) {
			verifiedCount++
		}
	}
	if len(owners) != maxPeerAddresses || len(got) != 2*maxPeerAddresses || verifiedCount != 2 {
		t.Fatalf("paths=%d records=%d verified=%d", len(owners), len(got), verifiedCount)
	}
}
