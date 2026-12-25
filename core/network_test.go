package core

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-Helper/localipc"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-Network/bridge"
	"github.com/YuanZhe-99/MyGo-Network/netkey"
	"github.com/YuanZhe-99/MyGo-Network/nodeid"
)

type coreMockBridgeHandler struct {
	mu       sync.Mutex
	status   bridge.Status
	peers    []bridge.PeerRecord
	watchChs map[int]chan bridge.WatchEvent
	seq      int
}

func newCoreMockBridgeHandler(st bridge.Status, peers []bridge.PeerRecord) *coreMockBridgeHandler {
	return &coreMockBridgeHandler{
		status:   st,
		peers:    peers,
		watchChs: map[int]chan bridge.WatchEvent{},
	}
}

func (h *coreMockBridgeHandler) Status(_ context.Context, _ bridge.Caller) (bridge.Status, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.status, nil
}
func (h *coreMockBridgeHandler) Peers(_ context.Context, _ bridge.Caller) ([]bridge.PeerRecord, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]bridge.PeerRecord(nil), h.peers...), nil
}
func (h *coreMockBridgeHandler) Resolve(_ context.Context, _ bridge.Caller, q bridge.ResolveQuery) ([]bridge.PeerRecord, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []bridge.PeerRecord
	for _, p := range h.peers {
		if !q.NodeID.IsZero() && p.NodeID != q.NodeID {
			continue
		}
		out = append(out, p)
	}
	return out, nil
}
func (h *coreMockBridgeHandler) Watch(ctx context.Context, _ bridge.Caller, send func(bridge.WatchEvent) error) error {
	ch := make(chan bridge.WatchEvent, 4)
	h.mu.Lock()
	h.seq++
	id := h.seq
	h.watchChs[id] = ch
	h.mu.Unlock()
	defer func() {
		h.mu.Lock()
		delete(h.watchChs, id)
		h.mu.Unlock()
	}()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case ev := <-ch:
			if err := send(ev); err != nil {
				return err
			}
		}
	}
}
func (h *coreMockBridgeHandler) RegisterService(context.Context, bridge.Caller, string, bridge.ServiceRegistration) error {
	return nil
}
func (h *coreMockBridgeHandler) UnregisterService(context.Context, bridge.Caller, string, bridge.ServiceRegistration) error {
	return nil
}
func (h *coreMockBridgeHandler) AcquireLease(context.Context, bridge.Caller, string, bridge.LeaseRequest) error {
	return nil
}
func (h *coreMockBridgeHandler) ReleaseLease(context.Context, bridge.Caller, string, string) error {
	return nil
}
func (h *coreMockBridgeHandler) HandleSOCKS5(context.Context, bridge.Caller, net.Conn) error {
	return nil
}
func (h *coreMockBridgeHandler) HandleListenAccept(ctx context.Context, _ bridge.Caller, _ string, _ bridge.ListenRequest, _ net.Conn) error {
	<-ctx.Done()
	return ctx.Err()
}
func (h *coreMockBridgeHandler) HandleForward(context.Context, bridge.Caller, bridge.ForwardHeader, net.Conn) error {
	return nil
}
func (h *coreMockBridgeHandler) OnDisconnect(string) {}

func TestNodeUnifiedMyGoNodeIDLiveUpdateAndEasyTierProfiles(t *testing.T) {
	ctx := context.Background()
	dirA := t.TempDir()
	dirB := t.TempDir()

	nodeA, err := Open(ctx, dirA, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = nodeA.Close() })
	nodeB, err := Open(ctx, dirB, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = nodeB.Close() })

	// 1. NodeStatus and PeerOverview expose unified 4x4 MyGo NodeID while preserving 32-hex NodeID!
	stA, err := nodeA.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !identity.ValidID(string(stA.NodeID)) || !identity.ValidMyGoNodeID(stA.MyGoNodeID) {
		t.Fatalf("unexpected NodeStatus IDs: nodeId=%q mygoNodeId=%q", stA.NodeID, stA.MyGoNodeID)
	}
	if stA.MyGoNodeIDFormatted != identity.FormatMyGoNodeID(stA.MyGoNodeID) {
		t.Fatalf("MyGoNodeIDFormatted mismatch: %q vs %q", stA.MyGoNodeIDFormatted, stA.MyGoNodeID)
	}

	// 2. Live runtime UpdateMyGoNodeID updates node.json, PeerServer, and notifies subscribers!
	var notified atomic.Int32
	unsub := nodeA.Subscribe(func() { notified.Add(1) })
	defer unsub()

	if !nodeA.UpdateMyGoNodeID("E4A9 1C08 7B3D 2F10") {
		t.Fatal("expected UpdateMyGoNodeID to report change")
	}
	if nodeA.MyGoNodeID() != "e4a91c087b3d2f10" || nodeA.MyGoNodeIDFormatted() != "e4a9 1c08 7b3d 2f10" {
		t.Fatalf("unexpected updated MyGoNodeID: %q / %q", nodeA.MyGoNodeID(), nodeA.MyGoNodeIDFormatted())
	}
	if notified.Load() == 0 {
		t.Fatal("expected Subscribe callback on live NodeID convergence")
	}
	if !nodeB.UpdateMyGoNodeID("1234 5678 9abc def0") {
		t.Fatal("expected nodeB UpdateMyGoNodeID to succeed")
	}

	// 3. Pair by 4x4 MyGo NodeID via Assistant bridge + check bridge endpoint auto-population!
	if err := nodeB.SetRemoteAccess(ctx, true, "127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	invB, err := nodeB.CreatePairingInvite(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if invB.MyGoNodeID != "123456789abcdef0" || invB.MyGoNodeIDFormatted != "1234 5678 9abc def0" {
		t.Fatalf("PairingInvite missing unified NodeID: %+v", invB)
	}

	peerBID, _ := nodeid.Parse("123456789abcdef0")
	hubID, _ := nodeid.Parse("e4a91c087b3d2f10")
	sharedPubID := netkey.EasyTierKey("family-mesh", "top-secret-99").PublicID()

	mockH := newCoreMockBridgeHandler(bridge.Status{
		Protocol:  bridge.Protocol,
		NodeID:    hubID,
		Dataplane: bridge.DataplaneTUN,
		Networks: []bridge.NetworkStatus{{
			ID:          "net-1",
			Kind:        "easytier",
			Name:        "family-mesh",
			PublicNetID: sharedPubID,
			Connected:   true,
			SelfIPv4:    "10.126.126.10",
		}},
	}, []bridge.PeerRecord{{
		NodeID:           peerBID,
		DisplayName:      "Node-B",
		SameHostVerified: true,
		IPv4s:            []string{"127.0.0.1"},
		NetworkIDs:       []string{"net-1"},
		Services: []bridge.ServiceRegistration{{
			AppID:   "org.example.mediacore",
			Service: "media-peer",
			Port:    nodeB.PeerServer().Port(),
			Protos:  []string{"tcp"},
			Meta:    map[string]string{"cert_fp": nodeB.PeerIdentity().CertSHA256[:16]},
		}},
	}})
	bsrv := bridge.NewServer(mockH, localipc.Permissions{})
	bcli := bridge.NewClient(func(dctx context.Context) (net.Conn, error) {
		c1, c2 := net.Pipe()
		go bsrv.ServeConn(dctx, c2, bridge.Caller{TrustedAndroid: true})
		return c1, nil
	})
	if err := nodeA.StartNetwork(NetworkOptions{BridgeClient: bcli}); err != nil {
		t.Fatal(err)
	}

	// Wait for assistant to connect.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if nodeA.NetworkStatus().Assistant.Connected {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !nodeA.NetworkStatus().Assistant.Connected {
		t.Fatal("expected nodeA Assistant to connect")
	}

	// Upsert EasyTier profile matching Assistant -> write-only secret MUST stay out of node.json & be DelegatedToAssistant!
	prof, err := nodeA.UpsertEasyTierProfile(ctx, EasyTierProfileInput{
		Name:    "family-mesh",
		Secret:  "top-secret-99",
		Enabled: true,
	})
	if err != nil {
		t.Fatalf("UpsertEasyTierProfile: %v", err)
	}
	if !prof.HasSecret || prof.PublicNetID != sharedPubID || !prof.DelegatedToAssistant {
		t.Fatalf("unexpected delegated profile status: %+v", prof)
	}
	rawCfg, err := os.ReadFile(filepath.Join(dirA, "node.json"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(rawCfg), "top-secret-99") {
		t.Fatal("EasyTier secret leaked into node.json!")
	}

	// KeepSecret preserves secret when updating Peers.
	prof2, err := nodeA.UpsertEasyTierProfile(ctx, EasyTierProfileInput{
		ID:         prof.ID,
		Name:       "family-mesh",
		KeepSecret: true,
		Peers:      []string{"tcp://custom.example.com:11010"},
		Enabled:    true,
	})
	if err != nil || !prof2.HasSecret || prof2.PublicNetID != sharedPubID {
		t.Fatalf("KeepSecret failed: %+v err=%v", prof2, err)
	}

	// Pair nodeA -> nodeB using ONLY nodeB's 4x4 MyGo NodeID + 6-digit code!
	paired, err := nodeA.PairWithPeer(ctx, "1234 5678 9abc def0", invB.Code, invB.CertSHA256)
	if err != nil {
		t.Fatalf("PairWithPeer by 4x4 NodeID failed: %v", err)
	}
	if paired.NodeID != nodeB.Config().NodeID || paired.MyGoNodeID != "123456789abcdef0" {
		t.Fatalf("unexpected paired peer: %+v", paired)
	}

	// Verify DeleteEasyTierProfile wipes profile and secret cleanly.
	if err := nodeA.DeleteEasyTierProfile(ctx, prof.ID); err != nil {
		t.Fatalf("DeleteEasyTierProfile: %v", err)
	}
	if len(nodeA.ListEasyTierProfiles()) != 0 {
		t.Fatalf("expected 0 EasyTier profiles after delete, got %+v", nodeA.ListEasyTierProfiles())
	}

	// DiagnosticsBundle includes redacted network summary and zero secrets.
	diag, err := nodeA.ExportDiagnosticsBundle(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !diag.Network.AssistantConnected || diag.Network.SharedNetworks != 1 {
		t.Fatalf("unexpected DiagnosticsBundle.Network: %+v", diag.Network)
	}
}

func TestAsymmetricChannel1HostToChannel3StandalonePeerAutoSync(t *testing.T) {
	ctx := context.Background()
	nodeA, err := Open(ctx, t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = nodeA.Close() })
	nodeB, err := Open(ctx, t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = nodeB.Close() })

	// Peer B has NO EasyTier MyGo assistant (standalone Tailscale / EasyTier peer).
	if _, err := nodeB.SetUseAppAssistant(ctx, false); err != nil {
		t.Fatal(err)
	}
	if err := nodeA.SetRemoteAccess(ctx, true, "127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	if err := nodeB.SetRemoteAccess(ctx, true, "127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}

	// Pair Host A <-> standalone Peer B via direct Channel 3 address and drain
	// initial post-pair sync so background SyncPeer cannot race against the
	// assistant-triggered Channel 3 endpoint announcement below.
	aPairBefore := nodeA.pairSyncDone.Load()
	bPairBefore := nodeB.pairSyncDone.Load()
	invA, err := nodeA.CreatePairingInvite(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := nodeB.PairWithPeer(ctx, invA.PeerAddr, invA.Code, invA.CertSHA256); err != nil {
		t.Fatalf("PairWithPeer A<-B failed: %v", err)
	}
	pairDeadline := time.Now().Add(15 * time.Second)
	for nodeA.pairSyncDone.Load() <= aPairBefore || nodeB.pairSyncDone.Load() <= bPairBefore {
		if time.Now().After(pairDeadline) {
			t.Fatalf("timed out waiting for initial post-pair sync (a=%d b=%d)", nodeA.pairSyncDone.Load(), nodeB.pairSyncDone.Load())
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Now activate Channel 1 (EasyTier MyGo App Network Assistant) ONLY on Host A
	// with both Tailscale and EasyTier connected (including SelfIPv4, *.ts.net, *.et.net, and *.mygo.internal).
	hubID, _ := nodeid.Parse("1111222233334444")
	mockH := newCoreMockBridgeHandler(bridge.Status{
		Protocol:  bridge.Protocol,
		NodeID:    hubID,
		Dataplane: bridge.DataplaneUserspaceSOCKS5,
		Networks: []bridge.NetworkStatus{
			{
				ID:             "ts-net",
				Kind:           "tailscale",
				Name:           "tailnet",
				PublicNetID:    netkey.TailscaleKey("tailnet").PublicID(),
				Connected:      true,
				SelfIPv4:       "100.88.10.1",
				MagicDNSDomain: "host-a.tailnet.ts.net",
				ScopedDomain:   "host-a.ts.mygo.internal",
			},
			{
				ID:             "et-net",
				Kind:           "easytier",
				Name:           "studio",
				PublicNetID:    netkey.EasyTierKey("studio", "sec").PublicID(),
				Connected:      true,
				SelfIPv4:       "10.144.0.5",
				MagicDNSDomain: "host-a.et.net",
				ScopedDomain:   "host-a.studio.mygo.internal",
			},
		},
	}, nil)
	bsrv := bridge.NewServer(mockH, localipc.Permissions{})
	bcli := bridge.NewClient(func(dctx context.Context) (net.Conn, error) {
		c1, c2 := net.Pipe()
		go bsrv.ServeConn(dctx, c2, bridge.Caller{TrustedAndroid: true})
		return c1, nil
	})
	if err := nodeA.StartNetwork(NetworkOptions{BridgeClient: bcli}); err != nil {
		t.Fatal(err)
	}

	portA := nodeA.PeerServer().Port()
	wantAddrs := []string{
		net.JoinHostPort("100.88.10.1", strings.Split(nodeA.PeerServer().Addr(), ":")[1]),
		net.JoinHostPort("host-a.tailnet.ts.net", strings.Split(nodeA.PeerServer().Addr(), ":")[1]),
		net.JoinHostPort("10.144.0.5", strings.Split(nodeA.PeerServer().Addr(), ":")[1]),
		net.JoinHostPort("host-a.et.net", strings.Split(nodeA.PeerServer().Addr(), ":")[1]),
	}
	if portA == 0 {
		t.Fatal("expected non-zero peer server port on nodeA")
	}

	// Host A MUST automatically broadcast Channel 3 overlay IPs & *.ts.net / *.et.net domains
	// to standalone Peer B even though Host A has Channel 1 active and Peer B does not!
	deadline := time.Now().Add(10 * time.Second)
	var synced bool
	for time.Now().Before(deadline) {
		peerAOnB, gerr := nodeB.Store().GetPairedPeer(ctx, nodeA.Config().NodeID)
		if gerr == nil {
			have := map[string]bool{}
			for _, ep := range peerAOnB.RemoteEndpoints {
				have[strings.ToLower(ep.Addr)] = true
			}
			allPresent := true
			for _, w := range wantAddrs {
				if !have[strings.ToLower(w)] {
					allPresent = false
					break
				}
			}
			if allPresent {
				synced = true
				break
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !synced {
		peerAOnB, _ := nodeB.Store().GetPairedPeer(ctx, nodeA.Config().NodeID)
		t.Fatalf("standalone Peer B did not receive Channel 3 auto-synced overlay IPs/domains %v from Channel-1 Host A; got %+v", wantAddrs, peerAOnB.RemoteEndpoints)
	}

	// Standalone Peer B (with zero EasyTier MyGo) must still authenticate & ping Host A over Channel 3
	// (including direct TCP / userspace 127.0.0.1 forward inbound acceptance).
	peerAOnB, err := nodeB.Store().GetPairedPeer(ctx, nodeA.Config().NodeID)
	if err != nil {
		t.Fatal(err)
	}
	pingInfo, err := peer.PingPeerInfoWithName(ctx, nodeB.PeerIdentity(), nodeB.Config().DisplayName, peerAOnB)
	if err != nil || !pingInfo.OK {
		t.Fatalf("standalone Peer B PingPeerInfo to Channel-1 Host A failed: %+v err=%v", pingInfo, err)
	}
}

func TestNetworkStatusAndListPeersBeforeStartNetworkNeverNotify(t *testing.T) {
	ctx := context.Background()
	node, err := Open(ctx, t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = node.Close() })

	// Configure a standalone profile without calling StartNetwork.
	if _, err := node.UpsertEasyTierProfile(ctx, EasyTierProfileInput{
		Name:    "offline-mesh",
		Enabled: false,
	}); err != nil {
		t.Fatal(err)
	}

	var calls atomic.Int32
	unsub := node.Subscribe(func() {
		if calls.Add(1) > 10 {
			return
		}
		_, _ = node.ListPeers(ctx)
		_ = node.NetworkStatus()
	})
	defer unsub()

	// Read-only getters before StartNetwork must NEVER fire Subscribe callbacks or recurse!
	st := node.NetworkStatus()
	if len(st.EasyTierProfiles) != 1 || st.EasyTierProfiles[0].Name != "offline-mesh" {
		t.Fatalf("unexpected NetworkStatus before StartNetwork: %+v", st)
	}
	ov, err := node.ListPeers(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(ov.Network.EasyTierProfiles) != 1 {
		t.Fatalf("unexpected ListPeers.Network before StartNetwork: %+v", ov.Network)
	}
	if calls.Load() != 0 {
		t.Fatalf("read-only NetworkStatus/ListPeers before StartNetwork fired %d notify callbacks (expected 0)", calls.Load())
	}
}
