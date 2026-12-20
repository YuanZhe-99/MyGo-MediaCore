package peer

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

func TestMutualTLS13PairingPinningBruteForceAndRevocation(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)

	// Node A (server) and Node B (client), each with its own Ed25519 identity and DBs.
	nodeAID := identity.NewNodeID()
	nodeBID := identity.NewNodeID()
	dirA, dirB := t.TempDir(), t.TempDir()

	idA, err := LoadOrCreateIdentity(dirA, nodeAID)
	if err != nil {
		t.Fatal(err)
	}
	idB, err := LoadOrCreateIdentity(dirB, nodeBID)
	if err != nil {
		t.Fatal(err)
	}
	// Reloading must return the exact same pinned SHA-256 fingerprint.
	idAReload, err := LoadOrCreateIdentity(dirA, nodeAID)
	if err != nil || idAReload.CertSHA256 != idA.CertSHA256 {
		t.Fatalf("identity reload mismatch: %v", err)
	}

	stA, err := storage.Open(ctx, dirA, nodeAID, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stA.Close() })
	stB, err := storage.Open(ctx, dirB, nodeBID, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stB.Close() })

	srvA := NewServer(idA, "Node-A", stA, nil)

	// While stopped (remote access off), issuing a pairing code must fail.
	if _, err := srvA.IssuePairingInvite(5 * time.Minute); err == nil {
		t.Fatal("expected IssuePairingInvite to fail while server is stopped")
	}

	if err := srvA.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srvA.Stop(context.Background()) })

	// 1. Unpaired Node B cannot ping Node A (403).
	if _, err := PingPeer(ctx, idB, storage.PairedPeer{
		NodeID: nodeAID, Address: srvA.Addr(), CertSHA256: idA.CertSHA256,
	}); err == nil {
		t.Fatal("unpaired peer unexpectedly passed PingPeer")
	}

	// 2. Wrong fingerprint pin must be rejected (MITM protection).
	inv, err := srvA.IssuePairingInvite(5 * time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	pAddr, pFP, pCode, ok := ParsePairingURI(inv.URI)
	if !ok || pAddr != srvA.Addr() || pFP != idA.CertSHA256 || pCode != inv.Code {
		t.Fatalf("ParsePairingURI failed: %q -> %q %q %q ok=%v", inv.URI, pAddr, pFP, pCode, ok)
	}
	if _, err := PairWithPeer(ctx, idB, "Node-B", "", srvA.Addr(), inv.Code, strings.Repeat("0", 64)); err == nil {
		t.Fatal("expected MITM fingerprint mismatch to be rejected")
	}

	// 3. Brute-force protection: 5 wrong codes invalidate the active invite.
	for i := 0; i < maxPairingFailures; i++ {
		if _, err := PairWithPeer(ctx, idB, "Node-B", "", srvA.Addr(), "000000", idA.CertSHA256); err == nil {
			if inv.Code != "000000" {
				t.Fatal("wrong pairing code unexpectedly accepted")
			}
		}
	}
	if _, err := PairWithPeer(ctx, idB, "Node-B", "", srvA.Addr(), inv.Code, idA.CertSHA256); err == nil {
		t.Fatal("invite should have been invalidated after max failures")
	}

	// 4. Fresh invite pairs mutually over TLS 1.3 and persists in both stores.
	inv2, err := srvA.IssuePairingInvite(5 * time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	peerAOnB, err := PairWithPeer(ctx, idB, "Node-B", "", srvA.Addr(), inv2.Code, idA.CertSHA256)
	if err != nil {
		t.Fatalf("PairWithPeer: %v", err)
	}
	if err := stB.UpsertPairedPeer(ctx, peerAOnB); err != nil {
		t.Fatal(err)
	}

	// Reusing the single-use code must fail immediately.
	if _, err := PairWithPeer(ctx, idB, "Node-B", "", srvA.Addr(), inv2.Code, idA.CertSHA256); err == nil {
		t.Fatal("single-use pairing code was accepted twice")
	}

	// 5. Authenticated mTLS Ping succeeds.
	if _, err := PingPeer(ctx, idB, peerAOnB); err != nil {
		t.Fatalf("PingPeer after pairing: %v", err)
	}

	// 6. Revoking Node B on Node A immediately blocks subsequent mTLS requests with 403!
	if err := stA.RemovePairedPeer(ctx, nodeBID); err != nil {
		t.Fatal(err)
	}
	if _, err := PingPeer(ctx, idB, peerAOnB); err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("expected 403 after revocation, got err=%v", err)
	}
}

func TestProtocolV2NegotiationPermissionsAndStreamingClientTimeouts(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 18, 0, 0, 0, 0, time.UTC)

	idA, err := LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	idB, err := LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	stA, err := storage.Open(ctx, t.TempDir(), idA.NodeID, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stA.Close() })

	secretRoot := t.TempDir()
	libA, err := stA.CreateLibrary(ctx, storage.Library{Name: "MainVault", Roots: []string{secretRoot}})
	if err != nil {
		t.Fatal(err)
	}

	srvA := NewServer(idA, "Node-A", stA, nil)
	srvA.SetDeviceKind(storage.DeviceKindDesktop)
	srvA.SetPreferredAV1EncoderFunc(func() string { return "libsvtav1" })
	srvA.RegisterManageRoute(nil)
	if err := srvA.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srvA.Stop(context.Background()) })

	inv, err := srvA.IssuePairingInvite(5 * time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	peerAOnB, err := PairWithPeer(ctx, idB, "Node-B", "", srvA.Addr(), inv.Code, idA.CertSHA256)
	if err != nil {
		t.Fatalf("PairWithPeer: %v", err)
	}
	if peerAOnB.DeviceKind != storage.DeviceKindDesktop {
		t.Fatalf("expected desktop deviceKind, got %q", peerAOnB.DeviceKind)
	}

	info, err := PingPeerInfo(ctx, idB, peerAOnB)
	if err != nil {
		t.Fatalf("PingPeerInfo: %v", err)
	}
	if info.ProtocolVersion != PeerProtocolVersion || PeerProtocolVersion != 2 {
		t.Fatalf("expected protocolVersion=2, got %d (const=%d)", info.ProtocolVersion, PeerProtocolVersion)
	}
	if info.DeviceKind != storage.DeviceKindDesktop || info.PreferredAV1Encoder != "libsvtav1" {
		t.Fatalf("unexpected ping capabilities: %+v", info)
	}

	if got := EffectiveSyncModeForProtocol(storage.SyncModeSync, 1); got != storage.SyncModeStream {
		t.Fatalf("expected v1 peer capped at stream, got %q", got)
	}
	if got := EffectiveSyncModeForProtocol(storage.SyncModeSync, 2); got != storage.SyncModeSync {
		t.Fatalf("expected v2 peer to allow sync, got %q", got)
	}

	// Grant sync and verify permissions/me carries syncMode + libraryName without root_path.
	if _, err := stA.SetPeerLibrarySyncMode(ctx, idB.NodeID, libA.LibraryID, storage.SyncModeSync, "", "grp-1", true); err != nil {
		t.Fatal(err)
	}
	perms, err := FetchPeerSelfPermissions(ctx, idB, peerAOnB)
	if err != nil {
		t.Fatalf("FetchPeerSelfPermissions: %v", err)
	}
	if perms.ProtocolVersion != 2 || len(perms.Libraries) != 1 {
		t.Fatalf("unexpected perms: %+v", perms)
	}
	if perms.Libraries[0].SyncMode != storage.SyncModeSync || !perms.Libraries[0].CanSync {
		t.Fatalf("expected sync mode on permissions/me: %+v", perms.Libraries[0])
	}
	if perms.LibraryNames[libA.LibraryID] != "MainVault" {
		t.Fatalf("expected libraryName MainVault, got %q", perms.LibraryNames[libA.LibraryID])
	}
	raw, _ := json.Marshal(perms)
	if strings.Contains(string(raw), secretRoot) || strings.Contains(string(raw), `"libraryName":"MainVault"`) == false {
		t.Fatalf("permissions/me wire check failed: %s", string(raw))
	}

	// Streaming client must leave Client.Timeout == 0 (unlike NewPinnedHTTPClient's 10s default).
	legacy := NewPinnedHTTPClient(idB, idA.CertSHA256, 0)
	if legacy.Timeout != 10*time.Second {
		t.Fatalf("expected legacy NewPinnedHTTPClient(0) timeout=10s, got %v", legacy.Timeout)
	}
	streamCli := NewPinnedStreamingHTTPClient(idB, idA.CertSHA256, 15*time.Second)
	if streamCli.Timeout != 0 {
		t.Fatalf("expected streaming client Timeout=0, got %v", streamCli.Timeout)
	}
	tr, ok := streamCli.Transport.(*http.Transport)
	if !ok || tr.ResponseHeaderTimeout != 15*time.Second {
		t.Fatalf("expected ResponseHeaderTimeout=15s, got %+v", tr)
	}
	sc := NewSyncClient(idB, peerAOnB)
	defer sc.CloseIdleConnections()
	if sc.HTTPClient().Timeout != 0 {
		t.Fatalf("expected SyncClient HTTPClient.Timeout=0, got %v", sc.HTTPClient().Timeout)
	}
}

func TestMultiAddressPairingURIAndFailover(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)

	// Address normalization & parsing.
	parsed := storage.ParsePeerAddresses("https://100.64.1.2, 10.126.0.5:50000； [fd7a::1] \n 100.64.1.2:42891, 0.0.0.0:42891")
	wantParsed := []string{"100.64.1.2:42891", "10.126.0.5:50000", "[fd7a::1]:42891"}
	if len(parsed) != len(wantParsed) {
		t.Fatalf("ParsePeerAddresses = %v, want %v", parsed, wantParsed)
	}
	for i := range wantParsed {
		if parsed[i] != wantParsed[i] {
			t.Fatalf("ParsePeerAddresses[%d] = %q, want %q", i, parsed[i], wantParsed[i])
		}
	}

	// Reserve a closed localhost port as an immediately-unreachable first address.
	deadLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	deadAddr := deadLn.Addr().String()
	_ = deadLn.Close()

	idA, _ := LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	idB, _ := LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	stA, _ := storage.Open(ctx, t.TempDir(), idA.NodeID, func() time.Time { return now })
	t.Cleanup(func() { _ = stA.Close() })
	stB, _ := storage.Open(ctx, t.TempDir(), idB.NodeID, func() time.Time { return now })
	t.Cleanup(func() { _ = stB.Close() })

	srvA := NewServer(idA, "Host-A", stA, nil)
	srvA.SetAdvertiseAddrs([]string{deadAddr, "100.64.9.9"})
	if err := srvA.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srvA.Stop(context.Background()) })

	inv, err := srvA.IssuePairingInvite(5 * time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	uAddrs, uFP, uCode, ok := ParsePairingURIAll(inv.URI)
	if !ok || uFP != idA.CertSHA256 || uCode != inv.Code || len(uAddrs) != 3 {
		t.Fatalf("ParsePairingURIAll(%q) = addrs=%v fp=%q code=%q ok=%v", inv.URI, uAddrs, uFP, uCode, ok)
	}

	// Pair using dead first address + live server address -> picks live address and retains all.
	rec, err := PairWithPeerAddrs(ctx, idB, "Client-B", nil, []string{deadAddr, srvA.Addr()}, inv.Code, idA.CertSHA256)
	if err != nil {
		t.Fatalf("PairWithPeerAddrs: %v", err)
	}
	if rec.Address != srvA.Addr() {
		t.Fatalf("winning address = %q, want %q", rec.Address, srvA.Addr())
	}
	if err := stB.UpsertPairedPeer(ctx, rec); err != nil {
		t.Fatal(err)
	}
	// TouchPeerSeen with a new address must merge rather than wipe previously saved addresses.
	if err := stB.TouchPeerSeen(ctx, idA.NodeID, "10.126.1.7:42891"); err != nil {
		t.Fatal(err)
	}
	loaded, err := stB.GetPairedPeer(ctx, idA.NodeID)
	if err != nil {
		t.Fatal(err)
	}
	if len(loaded.EffectiveAddresses()) < 4 {
		t.Fatalf("expected merged addresses >= 4, got %v", loaded.EffectiveAddresses())
	}

	// PingPeerInfo with dead primary address fails over to live fallback and reports MatchedAddr.
	loaded.Address = deadAddr
	loaded.Addresses = []string{deadAddr, srvA.Addr()}
	info, err := PingPeerInfo(ctx, idB, loaded)
	if err != nil {
		t.Fatalf("PingPeerInfo failover: %v", err)
	}
	if info.MatchedAddr != srvA.Addr() {
		t.Fatalf("MatchedAddr = %q, want %q", info.MatchedAddr, srvA.Addr())
	}

	// SetPeerAddresses replaces list while preserving valid active address or promoting first.
	replaced, err := stB.SetPeerAddresses(ctx, idA.NodeID, []string{"100.64.2.2", "10.126.2.2:51000"})
	if err != nil {
		t.Fatal(err)
	}
	if replaced.Address != "100.64.2.2:42891" || len(replaced.Addresses) != 2 {
		t.Fatalf("SetPeerAddresses = %+v", replaced)
	}
}

// TestCrossOSTwoNodeMTLS is an opt-in live two-process harness (invoked only
// when MEDIA_CROSS_OS_ROLE=server|client is set) used to verify real mTLS 1.3
// pairing, ping, and revocation between Windows 11 ARM64 and WSL2 Debian ARM64.
func TestCrossOSTwoNodeMTLS(t *testing.T) {
	role := os.Getenv("MEDIA_CROSS_OS_ROLE")
	if role == "" {
		t.Skip("set MEDIA_CROSS_OS_ROLE=server|client for live cross-OS two-node run")
	}
	ctx := context.Background()
	nid := identity.NewNodeID()
	dir := t.TempDir()
	id, err := LoadOrCreateIdentity(dir, nid)
	if err != nil {
		t.Fatal(err)
	}
	st, err := storage.Open(ctx, dir, nid, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	if role == "server" {
		srv := NewServer(id, "WSL2-Node", st, nil)
		if err := srv.Start("0.0.0.0:0"); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = srv.Stop(context.Background()) })
		inv, err := srv.IssuePairingInvite(2 * time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		fmt.Printf("READY %s %s %s\n", srv.Addr(), inv.Code, inv.CertSHA256)
		deadline := time.Now().Add(15 * time.Second)
		var peerID identity.NodeID
		for time.Now().Before(deadline) {
			list, _ := st.ListPairedPeers(ctx)
			if len(list) > 0 {
				peerID = list[0].NodeID
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		if peerID == "" {
			t.Fatal("server timed out waiting for cross-OS peer")
		}
		time.Sleep(1500 * time.Millisecond)
		if err := st.RemovePairedPeer(ctx, peerID); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * time.Second)
		return
	}

	addr := os.Getenv("MEDIA_CROSS_OS_ADDR")
	code := os.Getenv("MEDIA_CROSS_OS_CODE")
	fp := os.Getenv("MEDIA_CROSS_OS_FP")
	rec, err := PairWithPeer(ctx, id, "Win11-Node", "", addr, code, fp)
	if err != nil {
		t.Fatalf("cross-OS PairWithPeer: %v", err)
	}
	rtt, err := PingPeer(ctx, id, rec)
	if err != nil {
		t.Fatalf("cross-OS PingPeer: %v", err)
	}
	t.Logf("CROSS_OS_PAIRED_AND_PINGED rtt=%dms remotePlatform=%s", rtt, rec.Platform)
	time.Sleep(2 * time.Second)
	if _, err := PingPeer(ctx, id, rec); err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("expected 403 after cross-OS revocation, got %v", err)
	}
	t.Log("CROSS_OS_403_AFTER_REVOKE_OK")
}
