package core

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

func TestDualNodeEndpointAutoSyncManualSharingAndConflictPurge(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 24, 15, 0, 0, 0, time.UTC)
	clk := func() time.Time { return now }

	nodeA, err := Open(ctx, t.TempDir(), clk)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = nodeA.Close() })
	nodeB, err := Open(ctx, t.TempDir(), clk)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = nodeB.Close() })
	nodeRogue, err := Open(ctx, t.TempDir(), clk)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = nodeRogue.Close() })

	if err := nodeA.SetRemoteAccess(ctx, true, "127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	if err := nodeB.SetRemoteAccess(ctx, true, "127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	if err := nodeRogue.SetRemoteAccess(ctx, true, "127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}

	// Pair B -> A, then wait for both nodes' initial async post-pair sync to finish
	// so background SyncPeer cannot race against the explicit SetPeerAdvertiseAddrs push below.
	aPairBefore := nodeA.pairSyncDone.Load()
	bPairBefore := nodeB.pairSyncDone.Load()
	inv, err := nodeA.CreatePairingInvite(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := nodeB.PairWithPeer(ctx, inv.URI, inv.Code, inv.CertSHA256); err != nil {
		t.Fatalf("PairWithPeer: %v", err)
	}
	pairDeadline := time.Now().Add(15 * time.Second)
	for nodeA.pairSyncDone.Load() <= aPairBefore || nodeB.pairSyncDone.Load() <= bPairBefore {
		if time.Now().After(pairDeadline) {
			t.Fatalf("timed out waiting for initial post-pair sync (a=%d b=%d)", nodeA.pairSyncDone.Load(), nodeB.pairSyncDone.Load())
		}
		time.Sleep(10 * time.Millisecond)
	}

	// 1. Node B configures a Tier 1 local manual override for Node A (unreachable dead address + live fallback).
	updatedB, err := nodeB.SetPeerManualAddresses(ctx, nodeA.Config().NodeID, []string{"127.0.0.1:1"})
	if err != nil {
		t.Fatalf("SetPeerManualAddresses: %v", err)
	}
	if len(updatedB.ManualAddresses) != 1 || updatedB.ManualAddresses[0] != "127.0.0.1:1" {
		t.Fatalf("Tier 1 ManualAddresses = %v", updatedB.ManualAddresses)
	}
	// Despite dead Tier 1 manual address, Node B stays online via Tier 3 auto address ("两者都用")!
	if !updatedB.Online || updatedB.Address != nodeA.PeerListenAddr() {
		t.Fatalf("expected online fallback to Node A %s, got online=%v addr=%q", nodeA.PeerListenAddr(), updatedB.Online, updatedB.Address)
	}

	// 2. Node A configures a host-shared manual advertise address -> actively pushed to Node B as Tier 2 (peer_manual)
	// without disturbing Node B's Tier 1 ManualAddresses!
	if _, err := nodeA.SetPeerAdvertiseAddrs(ctx, []string{"studio-a.ddns.example.com:42891"}); err != nil {
		t.Fatalf("SetPeerAdvertiseAddrs: %v", err)
	}
	deadline := time.Now().Add(10 * time.Second)
	var peerAOnB storage.PairedPeer
	foundTier2 := false
	for time.Now().Before(deadline) {
		p, err := nodeB.Store().GetPairedPeer(ctx, nodeA.Config().NodeID)
		if err == nil {
			peerAOnB = p
			for _, ep := range p.RemoteEndpoints {
				if ep.Addr == "studio-a.ddns.example.com:42891" && ep.Source == storage.EndpointSourcePeerManual {
					foundTier2 = true
					break
				}
			}
			if foundTier2 {
				break
			}
		}
		time.Sleep(40 * time.Millisecond)
	}
	if !foundTier2 {
		t.Fatalf("expected Node A's host-shared manual address pushed to Node B as peer_manual, got %+v", peerAOnB.RemoteEndpoints)
	}
	if len(peerAOnB.ManualAddresses) != 1 || peerAOnB.ManualAddresses[0] != "127.0.0.1:1" {
		t.Fatalf("push must not overwrite Node B Tier 1 ManualAddresses, got %v", peerAOnB.ManualAddresses)
	}

	// 3. Inject a rogue cert-colliding auto endpoint on Node B and verify ProbePeer purges it directly!
	if _, err := nodeB.Store().SyncPeerRemoteEndpoints(ctx, nodeA.Config().NodeID, []storage.PeerEndpoint{
		{Addr: nodeRogue.PeerListenAddr(), Kind: storage.EndpointKindLAN, Source: storage.EndpointSourceLANDiscovery},
	}, false); err != nil {
		t.Fatal(err)
	}
	if _, err := nodeB.ProbePeer(ctx, nodeA.Config().NodeID); err != nil {
		t.Fatalf("ProbePeer with rogue auto collision: %v", err)
	}
	afterProbe, err := nodeB.Store().GetPairedPeer(ctx, nodeA.Config().NodeID)
	if err != nil {
		t.Fatal(err)
	}
	for _, ep := range afterProbe.RemoteEndpoints {
		if ep.Addr == nodeRogue.PeerListenAddr() {
			t.Fatalf("expected rogue cert-mismatched auto endpoint %s to be directly purged, still present in %+v", nodeRogue.PeerListenAddr(), afterProbe.RemoteEndpoints)
		}
	}

	// 4. Clearing Node B Tier 1 manual addresses leaves Tier 2 + Tier 3 intact and online.
	cleared, err := nodeB.SetPeerManualAddresses(ctx, nodeA.Config().NodeID, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(cleared.ManualAddresses) != 0 || !cleared.Online {
		t.Fatalf("expected cleared manual + online via synced endpoints, got manual=%v online=%v", cleared.ManualAddresses, cleared.Online)
	}

	// 5. Verify ListPeers returns LocalEndpoints and ExportDiagnosticsBundle reports redacted counts only.
	ov, err := nodeA.ListPeers(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(ov.LocalEndpoints) == 0 {
		t.Fatal("expected non-empty LocalEndpoints in PeerOverview")
	}
	foundManualLocal := false
	for _, ep := range ov.LocalEndpoints {
		if ep.Addr == "studio-a.ddns.example.com:42891" && ep.Manual {
			foundManualLocal = true
		}
	}
	if !foundManualLocal {
		t.Fatalf("expected host-shared manual endpoint in LocalEndpoints, got %+v", ov.LocalEndpoints)
	}

	diag, err := nodeA.ExportDiagnosticsBundle(ctx)
	if err != nil {
		t.Fatal(err)
	}
	rawDiag, _ := json.Marshal(diag)
	if diag.LocalEndpointCounts[storage.EndpointKindManual] < 1 {
		t.Fatalf("expected manual count in LocalEndpointCounts, got %+v", diag.LocalEndpointCounts)
	}
	if strings.Contains(string(rawDiag), "studio-a.ddns.example.com") {
		t.Fatalf("DiagnosticsBundle leaked raw hostname: %s", string(rawDiag))
	}
	// Silence unused import check when running minimal subsets.
	_ = peer.TailscaleQuad100Addr
}
