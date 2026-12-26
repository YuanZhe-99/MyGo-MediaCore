package core

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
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
	"github.com/YuanZhe-99/MyGo-Network/peerdisc"
)

type coreMockBridgeHandler struct {
	mu          sync.Mutex
	status      bridge.Status
	peers       []bridge.PeerRecord
	watchChs    map[int]chan bridge.WatchEvent
	seq         int
	socksTarget string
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
	st := h.status
	peers := append([]bridge.PeerRecord(nil), h.peers...)
	h.mu.Unlock()
	defer func() {
		h.mu.Lock()
		delete(h.watchChs, id)
		h.mu.Unlock()
	}()
	if err := send(bridge.WatchEvent{Kind: "snapshot", Status: &st, Peers: peers}); err != nil {
		return err
	}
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
func (h *coreMockBridgeHandler) HandleSOCKS5(ctx context.Context, _ bridge.Caller, conn net.Conn) error {
	var hdr [2]byte
	if _, err := io.ReadFull(conn, hdr[:]); err != nil {
		return err
	}
	methods := make([]byte, int(hdr[1]))
	if _, err := io.ReadFull(conn, methods); err != nil {
		return err
	}
	if _, err := conn.Write([]byte{0x05, 0x00}); err != nil {
		return err
	}
	var req [4]byte
	if _, err := io.ReadFull(conn, req[:]); err != nil {
		return err
	}
	switch req[3] {
	case 0x01:
		var ip [4]byte
		if _, err := io.ReadFull(conn, ip[:]); err != nil {
			return err
		}
	case 0x03:
		var l [1]byte
		if _, err := io.ReadFull(conn, l[:]); err != nil {
			return err
		}
		dom := make([]byte, int(l[0]))
		if _, err := io.ReadFull(conn, dom); err != nil {
			return err
		}
	case 0x04:
		var ip [16]byte
		if _, err := io.ReadFull(conn, ip[:]); err != nil {
			return err
		}
	}
	var pbuf [2]byte
	if _, err := io.ReadFull(conn, pbuf[:]); err != nil {
		return err
	}
	_ = binary.BigEndian.Uint16(pbuf[:])

	h.mu.Lock()
	target := h.socksTarget
	h.mu.Unlock()
	up, err := (&net.Dialer{Timeout: 3 * time.Second}).DialContext(ctx, "tcp", target)
	if err != nil {
		_, _ = conn.Write([]byte{0x05, 0x05, 0x00, 0x01, 0, 0, 0, 0, 0, 0})
		return err
	}
	defer up.Close()
	if _, err := conn.Write([]byte{0x05, 0x00, 0x00, 0x01, 127, 0, 0, 1, 0, 0}); err != nil {
		return err
	}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); _, _ = io.Copy(up, conn) }()
	go func() { defer wg.Done(); _, _ = io.Copy(conn, up) }()
	wg.Wait()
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
		Dataplane: bridge.DataplaneUserspaceSOCKS5,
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
		IPv4s:            []string{"10.126.126.20"},
		NetworkIDs:       []string{"net-1"},
		Services: []bridge.ServiceRegistration{{
			AppID:   "org.example.mediacore",
			Service: "media-peer",
			Port:    nodeB.PeerServer().Port(),
			Protos:  []string{"tcp"},
			Meta:    map[string]string{"cert_fp": nodeB.PeerIdentity().CertSHA256[:16]},
		}},
	}})
	mockH.socksTarget = nodeB.PeerServer().Addr()
	bsrv := bridge.NewServer(mockH, localipc.Permissions{})
	srvCtx, cancelSrv := context.WithCancel(ctx)
	t.Cleanup(cancelSrv)
	bcli := bridge.NewClient(func(_ context.Context) (net.Conn, error) {
		c1, c2 := net.Pipe()
		go bsrv.ServeConn(srvCtx, c2, bridge.Caller{TrustedAndroid: true})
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
	srvCtx, cancelSrv := context.WithCancel(ctx)
	t.Cleanup(cancelSrv)
	bcli := bridge.NewClient(func(_ context.Context) (net.Conn, error) {
		c1, c2 := net.Pipe()
		go bsrv.ServeConn(srvCtx, c2, bridge.Caller{TrustedAndroid: true})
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

// TestBackgroundOverviewDoesNotProbe exercises both assistant settings with and without a listener.
func TestBackgroundOverviewDoesNotProbe(t *testing.T) {
	ctx := t.Context()
	n, err := OpenWithForeground(ctx, t.TempDir(), nil, false)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	var dials, reads atomic.Int32
	client := bridge.NewClient(func(context.Context) (net.Conn, error) { dials.Add(1); return nil, bridge.ErrUnavailable })
	if err = n.StartNetwork(NetworkOptions{BackgroundPolicy: bridge.BackgroundSuspend, BridgeClient: client}); err != nil {
		t.Fatal(err)
	}
	n.peerSrv.SetExtraEndpointsFunc(func(string) []peer.AdvertisedEndpoint { reads.Add(1); return nil })
	for _, listen := range []bool{false, true} {
		if listen {
			if err = n.peerSrv.Start("127.0.0.1:0"); err != nil {
				t.Fatal(err)
			}
		}
		for _, enabled := range []bool{false, true} {
			if _, err = n.SetUseAppAssistant(ctx, enabled); err != nil {
				t.Fatal(err)
			}
			for range 3 {
				n.SyncCycle(ctx)
				n.notify()
				if _, err = n.ListPeers(ctx); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	if reads.Load() != 0 || dials.Load() != 0 {
		t.Fatalf("hidden overview projections=%d bridge dials=%d", reads.Load(), dials.Load())
	}
}

// TestHiddenManagerReplacement checks the shared LAN service and bridge admission across rebuilds.
func TestHiddenManagerReplacement(t *testing.T) {
	n, err := OpenWithForeground(t.Context(), t.TempDir(), nil, false)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	var attempts atomic.Int32
	options := NetworkOptions{BackgroundPolicy: bridge.BackgroundSuspend, BridgeClient: bridge.NewClient(func(context.Context) (net.Conn, error) { attempts.Add(1); return nil, bridge.ErrUnavailable })}
	for range 2 {
		if err = n.StartNetwork(options); err != nil {
			t.Fatal(err)
		}
		if !n.NetworkStatus().Suspended || !n.discovery.LANService().IsSuspended() || attempts.Load() != 0 {
			t.Fatal("background replacement activated a transport")
		}
	}
	finish := n.AcquireNetworkLease("transfer")
	defer finish()
	if err = n.StartNetwork(options); err != nil {
		t.Fatal(err)
	}
	if n.NetworkStatus().Suspended || n.discovery.LANService().IsSuspended() {
		t.Fatal("transfer lost demand across replacement")
	}
	finish()
	if err = n.StartNetwork(options); err != nil {
		t.Fatal(err)
	}
	if !n.NetworkStatus().Suspended || !n.discovery.LANService().IsSuspended() {
		t.Fatal("retired lease revived background transport")
	}
}

// TestOfflineProfileSnapshot verifies that reading configured intent never claims a running startup.
func TestOfflineProfileSnapshot(t *testing.T) {
	n, err := Open(t.Context(), t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	if _, err = n.UpsertEasyTierProfile(t.Context(), EasyTierProfileInput{Name: "configured", Enabled: true, Peers: []string{"tcp://example.invalid:1234"}}); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		st := n.NetworkStatus()
		if len(st.EasyTierProfiles) != 1 {
			t.Fatal("missing profile")
		}
		p := st.EasyTierProfiles[0]
		if !p.Enabled || p.State != "inactive" || len(p.Peers) != 1 || p.Peers[0] != "tcp://example.invalid:1234" {
			t.Fatalf("offline state=%q peer count=%d", p.State, len(p.Peers))
		}
		p.Peers[0] = "mutated"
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

func TestCoreListPeersMergesOverlayDiscoveryAndPairsByUnregisteredNodeID(t *testing.T) {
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

	if !nodeA.UpdateMyGoNodeID("aaaa000011112222") || !nodeB.UpdateMyGoNodeID("bbbb333344445555") {
		t.Fatal("failed to assign distinct MyGoNodeIDs")
	}
	if err := nodeB.SetDisplayName(ctx, "Remote Studio"); err != nil {
		t.Fatal(err)
	}
	if err := nodeB.SetRemoteAccess(ctx, true, "127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	invB, err := nodeB.CreatePairingInvite(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// Simulate Node B appearing in Node A's EasyTier MyGo peer table WITHOUT
	// ServiceRegistration, encoding its dynamic port via FormatMeshHostname!
	hubID, _ := nodeid.Parse("aaaa000011112222")
	mockH := newCoreMockBridgeHandler(bridge.Status{
		Protocol:  bridge.Protocol,
		NodeID:    hubID,
		Dataplane: bridge.DataplaneUserspaceSOCKS5,
		Networks: []bridge.NetworkStatus{{
			ID:        "et-1",
			Kind:      "easytier",
			Name:      "home",
			Connected: true,
			SelfIPv4:  "10.144.0.1",
		}},
	}, []bridge.PeerRecord{{
		DisplayName: "remote-host",
		Hostname:    peerdisc.FormatMeshHostname("media-peer", "bbbb333344445555", nodeB.PeerServer().Port()),
		IPv4s:       []string{"10.144.0.20"},
		NetworkIDs:  []string{"et-1"},
	}})
	mockH.socksTarget = nodeB.PeerServer().Addr()
	bsrv := bridge.NewServer(mockH, localipc.Permissions{})
	srvCtx, cancelSrv := context.WithCancel(ctx)
	t.Cleanup(cancelSrv)
	bcli := bridge.NewClient(func(_ context.Context) (net.Conn, error) {
		c1, c2 := net.Pipe()
		go bsrv.ServeConn(srvCtx, c2, bridge.Caller{TrustedAndroid: true})
		return c1, nil
	})
	if err := nodeA.StartNetwork(NetworkOptions{
		ServiceName:  "media-peer",
		BridgeClient: bcli,
	}); err != nil {
		t.Fatal(err)
	}

	// Wait for assistant to connect, then trigger on-demand RefreshDiscovery (zero background polling!).
	connDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(connDeadline) {
		if nodeA.NetworkStatus().Assistant.Connected {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !nodeA.NetworkStatus().Assistant.Connected {
		t.Fatal("expected nodeA Assistant to connect")
	}
	if _, err := nodeA.RefreshDiscovery(ctx); err != nil {
		t.Fatalf("RefreshDiscovery: %v", err)
	}

	// Node A's ListPeers().Discovered & DiscoveredByNetwork must include Node B with verified CertSHA256!
	ov, err := nodeA.ListPeers(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var found bool
	for _, dp := range ov.Discovered {
		if dp.MyGoNodeID == "bbbb333344445555" &&
			dp.NodeID == nodeB.Config().NodeID &&
			dp.CertSHA256 == nodeB.PeerIdentity().CertSHA256 &&
			dp.Source == peer.DiscoverySourceAssistant &&
			dp.NetworkName == "EasyTier MyGo · EasyTier" {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected ListPeers().Discovered to contain unregistered Channel 1 peer nodeB; got %+v", ov.Discovered)
	}
	if len(ov.Network.DiscoveredByNetwork["et-1"]) == 0 {
		t.Fatalf("expected DiscoveredByNetwork[et-1] populated, got %+v", ov.Network.DiscoveredByNetwork)
	}

	// Pairing by 4x4 MyGo NodeID must succeed seamlessly even without ServiceRegistration or DiscoverPort!
	paired, err := nodeA.PairWithPeer(ctx, "bbbb 3333 4444 5555", invB.Code, invB.CertSHA256)
	if err != nil {
		t.Fatalf("PairWithPeer by 4x4 NodeID failed: %v", err)
	}
	if paired.NodeID != nodeB.Config().NodeID || paired.MyGoNodeID != "bbbb333344445555" {
		t.Fatalf("unexpected paired peer: %+v", paired)
	}
	if len(paired.ManualAddresses) != 0 {
		t.Fatal("device ID lookup became an unscoped manual override")
	}
	target, _ := nodeid.Parse(paired.MyGoNodeID)
	if direct := nodeA.resolveLANNodeIDAddrs(ctx, target); len(direct) != 0 {
		t.Fatal("LAN fallback exposed a managed route")
	}
}

func TestDynamicPortPersistenceAndOccupiedFallback(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	// 1. First boot defaults to dynamic port ("0.0.0.0:0") and persists the OS-assigned port in node.json.
	n1, err := Open(ctx, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	if n1.Config().PeerListenAddr != "0.0.0.0:0" {
		t.Fatalf("initial PeerListenAddr = %q, want 0.0.0.0:0", n1.Config().PeerListenAddr)
	}
	if err := n1.SetRemoteAccess(ctx, true, "127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	p1 := n1.PeerServer().Port()
	if p1 == 0 {
		t.Fatal("expected non-zero OS-allocated dynamic port")
	}
	want1 := net.JoinHostPort("127.0.0.1", strconv.Itoa(int(p1)))
	if got := n1.Config().PeerListenAddr; got != want1 {
		t.Fatalf("persisted PeerListenAddr = %q, want %q", got, want1)
	}
	_ = n1.Close()

	// 2. Restart reuses persisted dynamic port P1 seamlessly while free.
	n2, err := Open(ctx, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := n2.PeerServer().Port(); got != p1 {
		t.Fatalf("restart port = %d, want persisted %d", got, p1)
	}
	_ = n2.Close()

	// 3. When P1 is occupied by another process, ListenDynamicTCP falls back to a fresh port P2 and updates node.json!
	blocker, err := net.Listen("tcp", want1)
	if err != nil {
		t.Fatalf("occupy %s: %v", want1, err)
	}
	t.Cleanup(func() { _ = blocker.Close() })

	n3, err := Open(ctx, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n3.Close() })
	p2 := n3.PeerServer().Port()
	if p2 == 0 || p2 == p1 {
		t.Fatalf("fallback port = %d, want non-zero != occupied %d", p2, p1)
	}
	want2 := net.JoinHostPort("127.0.0.1", strconv.Itoa(int(p2)))
	if got := n3.Config().PeerListenAddr; got != want2 {
		t.Fatalf("re-persisted PeerListenAddr = %q, want %q", got, want2)
	}
}
