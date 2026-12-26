package peer

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-Helper/localipc"
	"github.com/YuanZhe-99/MyGo-MediaCore/config"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/YuanZhe-99/MyGo-Network/bridge"
	"github.com/YuanZhe-99/MyGo-Network/netaddr"
	"github.com/YuanZhe-99/MyGo-Network/netkey"
	"github.com/YuanZhe-99/MyGo-Network/nodeid"
)

func TestBuildStandaloneEasyTierCommandIsolatesSecretAndNoTunFlags(t *testing.T) {
	prof := config.EasyTierProfile{
		ID:      "p1",
		Name:    "studio-mesh",
		Peers:   []string{"tcp://relay.example.com:11010"},
		Enabled: true,
	}
	cmd := BuildStandaloneEasyTierCommand(context.Background(), "/opt/easytier-core", prof, "super-secret-passphrase", StandaloneRunOptions{
		Hostname:      "mg-e4a91c087b3d2f10",
		Socks5Port:    29101,
		RPCPort:       29102,
		LocalPeerPort: 42891,
	})
	joinedArgs := strings.Join(cmd.Args, " ")
	if strings.Contains(joinedArgs, "super-secret-passphrase") {
		t.Fatalf("network secret leaked into CLI args: %s", joinedArgs)
	}
	for _, want := range []string{"--no-tun", "-d", "--network-name studio-mesh", "--hostname mg-e4a91c087b3d2f10", "--socks5 29101", "--rpc-portal 127.0.0.1:29102", "--tcp-whitelist 42891", "-p tcp://relay.example.com:11010"} {
		if !strings.Contains(joinedArgs, want) {
			t.Fatalf("missing expected arg %q in %q", want, joinedArgs)
		}
	}
	if !slices.Contains(cmd.Env, "ET_NETWORK_SECRET=super-secret-passphrase") {
		t.Fatalf("expected ET_NETWORK_SECRET in cmd.Env")
	}
}

func TestParseEasyTierNodeInfoAndStandaloneAdvertisedEndpoints(t *testing.T) {
	ip, dom := parseEasyTierNodeInfo(map[string]any{
		"ipv4_addr":    "10.126.126.8/24",
		"hostname":     "Studio_PC",
		"tld_dns_zone": "et.net.",
	})
	if ip != "10.126.126.8" || dom != "studio-pc.et.net" {
		t.Fatalf("parseEasyTierNodeInfo = (%q, %q)", ip, dom)
	}
	// Bare zone or Fusion sentinel must be dropped.
	ipBad, domBad := parseEasyTierNodeInfo(map[string]any{
		"ipv4_addr":    "100.100.100.2/32",
		"hostname":     "",
		"tld_dns_zone": "et.net",
	})
	if ipBad != "" || domBad != "" {
		t.Fatalf("expected sentinel & bare zone dropped, got (%q, %q)", ipBad, domBad)
	}

	nm := NewNetworkManager(NetworkConfig{UseAppAssistant: false})
	nm.runners["p1"] = &standaloneRunner{
		profileID: "p1",
		proc: &fakeStandaloneProc{snap: standaloneSnapshot{
			State:         "running",
			VirtualIPv4:   "10.126.126.8",
			VirtualDomain: "studio-pc.et.net",
		}},
	}
	eps := nm.StandaloneAdvertisedEndpoints("42891")
	if len(eps) != 2 || eps[0].Addr != "10.126.126.8:42891" || eps[1].Addr != "studio-pc.et.net:42891" {
		t.Fatalf("StandaloneAdvertisedEndpoints = %+v", eps)
	}
}

type mockBridgeHandler struct {
	mu            sync.Mutex
	status        bridge.Status
	peers         []bridge.PeerRecord
	services      map[string]bridge.ServiceRegistration
	leases        map[string]bridge.LeaseRequest
	watchChs      map[int]chan bridge.WatchEvent
	watchDrops    map[int]chan struct{}
	watchSeq      int
	socksTarget   string
	socksTargets  map[string]string
	inboundBridge chan func(net.Conn)
}

func newMockBridgeHandler(st bridge.Status, peers []bridge.PeerRecord) *mockBridgeHandler {
	return &mockBridgeHandler{
		status:        st,
		peers:         peers,
		services:      map[string]bridge.ServiceRegistration{},
		leases:        map[string]bridge.LeaseRequest{},
		watchChs:      map[int]chan bridge.WatchEvent{},
		watchDrops:    map[int]chan struct{}{},
		inboundBridge: make(chan func(net.Conn), 4),
	}
}

func (h *mockBridgeHandler) disconnectAll() {
	h.mu.Lock()
	for id, ch := range h.watchDrops {
		close(ch)
		delete(h.watchDrops, id)
	}
	h.mu.Unlock()
}

func (h *mockBridgeHandler) pushUpdate(st bridge.Status, peers []bridge.PeerRecord) {
	h.mu.Lock()
	h.status = st
	h.peers = peers
	ev := bridge.WatchEvent{Kind: "update", Status: &st, Peers: peers}
	for _, ch := range h.watchChs {
		select {
		case ch <- ev:
		default:
		}
	}
	h.mu.Unlock()
}

func (h *mockBridgeHandler) Status(_ context.Context, _ bridge.Caller) (bridge.Status, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.status, nil
}

func (h *mockBridgeHandler) Peers(_ context.Context, _ bridge.Caller) ([]bridge.PeerRecord, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]bridge.PeerRecord(nil), h.peers...), nil
}

func (h *mockBridgeHandler) Resolve(_ context.Context, _ bridge.Caller, q bridge.ResolveQuery) ([]bridge.PeerRecord, error) {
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

func (h *mockBridgeHandler) Watch(ctx context.Context, _ bridge.Caller, send func(bridge.WatchEvent) error) error {
	ch := make(chan bridge.WatchEvent, 8)
	drop := make(chan struct{})
	h.mu.Lock()
	h.watchSeq++
	id := h.watchSeq
	h.watchChs[id] = ch
	h.watchDrops[id] = drop
	st := h.status
	peers := append([]bridge.PeerRecord(nil), h.peers...)
	h.mu.Unlock()
	defer func() {
		h.mu.Lock()
		delete(h.watchChs, id)
		delete(h.watchDrops, id)
		h.mu.Unlock()
	}()
	if err := send(bridge.WatchEvent{Kind: "snapshot", Status: &st, Peers: peers}); err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-drop:
			return bridge.ErrUnavailable
		case ev := <-ch:
			if err := send(ev); err != nil {
				return err
			}
		}
	}
}

func (h *mockBridgeHandler) RegisterService(_ context.Context, _ bridge.Caller, connID string, reg bridge.ServiceRegistration) error {
	h.mu.Lock()
	h.services[connID] = reg
	h.mu.Unlock()
	return nil
}

func (h *mockBridgeHandler) UnregisterService(_ context.Context, _ bridge.Caller, connID string, _ bridge.ServiceRegistration) error {
	h.mu.Lock()
	delete(h.services, connID)
	h.mu.Unlock()
	return nil
}

func (h *mockBridgeHandler) AcquireLease(_ context.Context, _ bridge.Caller, connID string, req bridge.LeaseRequest) error {
	h.mu.Lock()
	h.leases[connID] = req
	h.mu.Unlock()
	return nil
}

func (h *mockBridgeHandler) ReleaseLease(_ context.Context, _ bridge.Caller, connID string, _ string) error {
	h.mu.Lock()
	delete(h.leases, connID)
	h.mu.Unlock()
	return nil
}

// HandleSOCKS5 implements minimal RFC 1928 NO-AUTH + CONNECT redirecting
// overlay dials to h.socksTarget so outbound mTLS tunneling can be verified.
func (h *mockBridgeHandler) HandleSOCKS5(ctx context.Context, _ bridge.Caller, conn net.Conn) error {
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
	var dstHost string
	switch req[3] {
	case 0x01:
		var ip [4]byte
		if _, err := io.ReadFull(conn, ip[:]); err != nil {
			return err
		}
		dstHost = net.IP(ip[:]).String()
	case 0x03:
		var l [1]byte
		if _, err := io.ReadFull(conn, l[:]); err != nil {
			return err
		}
		dom := make([]byte, int(l[0]))
		if _, err := io.ReadFull(conn, dom); err != nil {
			return err
		}
		dstHost = string(dom)
	case 0x04:
		var ip [16]byte
		if _, err := io.ReadFull(conn, ip[:]); err != nil {
			return err
		}
		dstHost = net.IP(ip[:]).String()
	}
	var pbuf [2]byte
	if _, err := io.ReadFull(conn, pbuf[:]); err != nil {
		return err
	}
	_ = binary.BigEndian.Uint16(pbuf[:])

	h.mu.Lock()
	target := h.socksTargets[dstHost]
	if target == "" {
		target = h.socksTarget
	}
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
	go func() {
		defer wg.Done()
		_, _ = io.Copy(up, conn)
	}()
	go func() {
		defer wg.Done()
		_, _ = io.Copy(conn, up)
	}()
	wg.Wait()
	return nil
}

func (h *mockBridgeHandler) HandleListenAccept(ctx context.Context, _ bridge.Caller, _ string, req bridge.ListenRequest, conn net.Conn) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case fn := <-h.inboundBridge:
		if err := bridge.WriteForwardAck(conn, bridge.ForwardHeader{
			Service:    req.Service,
			Proto:      "tcp",
			LocalPort:  req.Port,
			RemoteAddr: "100.88.77.66:51234",
		}); err != nil {
			return err
		}
		fn(conn)
		return nil
	}
}

func (h *mockBridgeHandler) HandleForward(_ context.Context, _ bridge.Caller, _ bridge.ForwardHeader, _ net.Conn) error {
	return nil
}

func (h *mockBridgeHandler) OnDisconnect(connID string) {
	h.mu.Lock()
	delete(h.services, connID)
	delete(h.leases, connID)
	h.mu.Unlock()
}

type fakeStandaloneProc struct {
	mu      sync.Mutex
	stopped bool
	snap    standaloneSnapshot
}

func (f *fakeStandaloneProc) Stop() {
	f.mu.Lock()
	f.stopped = true
	f.mu.Unlock()
}

func (f *fakeStandaloneProc) Snapshot() standaloneSnapshot {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.snap
}

func waitUntil(t *testing.T, timeout time.Duration, pred func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if pred() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("condition not met before timeout")
}

func TestNetworkManagerAssistantUserspaceSOCKS5InboundAndArbitrator(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Spin up two real mTLS peer nodes (A = local node, B = remote paired node).
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	idA, err := LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	idA.MyGoNodeID = "1111222233334444"
	idB, err := LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	idB.MyGoNodeID = "aaaabbbbccccdddd"

	stA, err := storage.Open(ctx, t.TempDir(), idA.NodeID, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stA.Close() })
	stB, err := storage.Open(ctx, t.TempDir(), idB.NodeID, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stB.Close() })

	// Pair A <-> B WITHOUT pre-populating mygo_node_id so we also prove
	// HeaderMyGoNodeID auto-populates on first connect!
	if err := stA.UpsertPairedPeer(ctx, storage.PairedPeer{
		NodeID: idB.NodeID, DisplayName: "Node-B", CertSHA256: idB.CertSHA256,
	}); err != nil {
		t.Fatal(err)
	}
	if err := stB.UpsertPairedPeer(ctx, storage.PairedPeer{
		NodeID: idA.NodeID, DisplayName: "Node-A", CertSHA256: idA.CertSHA256,
	}); err != nil {
		t.Fatal(err)
	}

	srvA := NewServer(idA, "Node-A", stA, nil)
	if err := srvA.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srvA.Stop(context.Background()) })

	srvB := NewServer(idB, "Node-B", stB, nil)
	if err := srvB.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srvB.Stop(context.Background()) })

	peerBNodeID, _ := nodeid.Parse(idB.MyGoNodeID)
	hubNodeID, _ := nodeid.Parse(idA.MyGoNodeID)
	sharedPubID := netkey.EasyTierKey("shared-home", "shared-secret").PublicID()

	handler := newMockBridgeHandler(bridge.Status{
		Protocol:     bridge.Protocol,
		NodeID:       hubNodeID,
		Dataplane:    bridge.DataplaneAndroidUserspace,
		Capabilities: []string{bridge.CapabilityListenTCP},
		NetworkMode:  "android_userspace",
		Networks: []bridge.NetworkStatus{
			{
				ID:           "et-net-1",
				Kind:         "easytier",
				Name:         "shared-home",
				PublicNetID:  sharedPubID,
				Connected:    true,
				SelfIPv4:     "10.126.126.10",
				ScopedDomain: "phone.home.mygo.internal",
				PeerCount:    1,
			},
			{
				ID:             "ts-net-1",
				Kind:           "tailscale",
				Name:           "tailnet",
				PublicNetID:    netkey.TailscaleKey("tailnet").PublicID(),
				Connected:      true,
				SelfIPv4:       "100.88.1.2",
				MagicDNSDomain: "phone.tail123.ts.net",
				PeerCount:      1,
			},
		},
	}, []bridge.PeerRecord{
		{
			NodeID:       peerBNodeID,
			DisplayName:  "Node-B",
			IPv4s:        []string{"10.126.126.20", "100.100.100.2"}, // sentinel must be stripped!
			ScopedDomain: "nodeb.home.mygo.internal",
			NetworkIDs:   []string{"et-net-1"},
			RTTMs:        12,
			Services: []bridge.ServiceRegistration{{
				AppID:   "org.example.host",
				Service: "media-peer",
				Port:    srvB.Port(),
				Protos:  []string{"tcp"},
				Meta:    map[string]string{"cert_fp": idB.CertSHA256[:16]},
			}},
		},
	})
	handler.socksTarget = srvB.Addr()

	bridgeSrv := bridge.NewServer(handler, localipc.Permissions{})
	var bridgeDown atomic.Bool
	bridgeClient := bridge.NewClient(func(dctx context.Context) (net.Conn, error) {
		if bridgeDown.Load() {
			return nil, bridge.ErrUnavailable
		}
		c1, c2 := net.Pipe()
		go bridgeSrv.ServeConn(ctx, c2, bridge.Caller{TrustedAndroid: true})
		return c1, nil
	})

	var clockMu sync.Mutex
	curTime := now
	nowFn := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return curTime
	}

	var standaloneStarts atomic.Int32
	var standaloneStops atomic.Int32
	nm := NewNetworkManager(NetworkConfig{
		AppID:             "org.example.host",
		AppName:           "Media Host",
		ServiceName:       "media-peer",
		UseAppAssistant:   true,
		LocalMyGoNodeID:   idA.MyGoNodeID,
		CertSHA256:        idA.CertSHA256,
		LocalPortFunc:     srvA.Port,
		InjectInboundConn: srvA.InjectRawConn,
		BridgeClient:      bridgeClient,
		Debounce:          120 * time.Millisecond,
		Now:               nowFn,
		standaloneFactory: func(_ context.Context, prof config.EasyTierProfile, _ string, _ uint16, _ func()) standaloneProcess {
			standaloneStarts.Add(1)
			fp := &fakeStandaloneProc{snap: standaloneSnapshot{State: "running", VirtualIPv4: "10.144.0.9", Socks5Addr: "127.0.0.1:19999"}}
			return &countingStandaloneProc{fakeStandaloneProc: fp, onStop: func() { standaloneStops.Add(1) }}
		},
	})
	nm.SetProfiles([]config.EasyTierProfile{
		{
			ID:          "prof-shared",
			Name:        "shared-home",
			HasSecret:   true,
			PublicNetID: sharedPubID,
			Enabled:     true,
		},
	})
	nm.Start(ctx)
	t.Cleanup(nm.Close)

	// 1. Assistant connects, registers service carrying mygo_node_id & cert_fp, and delegates matching standalone profile!
	waitUntil(t, 3*time.Second, func() bool {
		st := nm.Status()
		return st.Assistant.Connected && st.Assistant.ServiceRegistered && st.Assistant.AndroidUserspaceMode &&
			len(st.EasyTierProfiles) == 1 && st.EasyTierProfiles[0].DelegatedToAssistant
	})
	if standaloneStarts.Load() != 0 {
		t.Fatalf("delegated EasyTier profile must NOT start standalone engine, starts=%d", standaloneStarts.Load())
	}
	handler.mu.Lock()
	var regSeen bridge.ServiceRegistration
	for _, r := range handler.services {
		regSeen = r
	}
	handler.mu.Unlock()
	if regSeen.Meta["mygo_node_id"] != idA.MyGoNodeID || regSeen.Meta["cert_fp"] != idA.CertSHA256[:16] {
		t.Fatalf("unexpected service registration meta: %+v", regSeen)
	}

	// 2. Live runtime NodeID convergence re-registers service with updated mygo_node_id!
	nm.SetLocalMyGoNodeID("9999888877776666")
	waitUntil(t, 2*time.Second, func() bool {
		handler.mu.Lock()
		defer handler.mu.Unlock()
		for _, r := range handler.services {
			if r.Meta["mygo_node_id"] == "9999888877776666" {
				return true
			}
		}
		return false
	})

	// 3. Peer resolution across EasyTier MyGo strips sentinels and extracts service port!
	resolved := nm.ResolvePeerEndpoints(ctx, idB.MyGoNodeID, idB.CertSHA256, 42891)
	if len(resolved) != 2 {
		t.Fatalf("expected 2 clean bridge endpoints (domain + ipv4, sentinel stripped), got %+v", resolved)
	}
	for _, ep := range resolved {
		if ep.Source != storage.EndpointSourceBridge || strings.Contains(ep.Addr, "100.100.100.2") {
			t.Fatalf("unexpected bridge endpoint: %+v", ep)
		}
	}

	// 4. Outbound mTLS PingPeerInfo to virtual overlay IP 10.126.126.20 tunnels through bridge OpenSOCKS5!
	pingInfo, err := PingPeerInfoWithName(ctx, idA, "Node-A", storage.PairedPeer{
		NodeID:     idB.NodeID,
		Address:    resolved[0].Addr, // nodeb.home.mygo.internal:<srvB.Port>
		CertSHA256: idB.CertSHA256,
	})
	if err != nil {
		t.Fatalf("PingPeerInfo over Android userspace SOCKS5 failed: %v", err)
	}
	if pingInfo.MyGoNodeID != idB.MyGoNodeID {
		t.Fatalf("PingInfo.MyGoNodeID = %q, want %q", pingInfo.MyGoNodeID, idB.MyGoNodeID)
	}
	// Verify server B auto-populated A's mygo_node_id via HeaderMyGoNodeID!
	peerAOnB, err := stB.GetPairedPeer(ctx, idA.NodeID)
	if err != nil || peerAOnB.MyGoNodeID != idA.MyGoNodeID {
		t.Fatalf("expected server B to auto-populate peer A mygo_node_id=%q, got %+v err=%v", idA.MyGoNodeID, peerAOnB, err)
	}

	// 5. Inbound forwarding in DataplaneAndroidUserspace delivers raw TLS stream to srvA via ListenInbound -> InjectRawConn!
	clientConn, serverSide := net.Pipe()
	handler.inboundBridge <- func(bridgeStream net.Conn) {
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); _, _ = io.Copy(bridgeStream, serverSide); _ = bridgeStream.Close() }()
		go func() { defer wg.Done(); _, _ = io.Copy(serverSide, bridgeStream); _ = serverSide.Close() }()
		wg.Wait()
	}
	inCli := &http.Client{
		Timeout: 4 * time.Second,
		Transport: &http.Transport{
			DialContext: func(context.Context, string, string) (net.Conn, error) { return clientConn, nil },
			TLSClientConfig: &tls.Config{
				MinVersion:         tls.VersionTLS13,
				Certificates:       []tls.Certificate{idB.Certificate},
				InsecureSkipVerify: true,
			},
		},
	}
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "https://virtual-peer/peer/v1/ping", nil)
	setMyGoNodeIDHeader(req.Header, idB.MyGoNodeID)
	resp, err := inCli.Do(req)
	if err != nil {
		t.Fatalf("inbound forwarded mTLS ping failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("inbound forwarded ping HTTP %d", resp.StatusCode)
	}
	peerBOnA, err := stA.GetPairedPeer(ctx, idB.NodeID)
	if err != nil || peerBOnA.MyGoNodeID != idB.MyGoNodeID {
		t.Fatalf("expected server A to auto-populate peer B mygo_node_id=%q via inbound forward, got %+v err=%v", idB.MyGoNodeID, peerBOnA, err)
	}

	// 6. Transfer-scoped Lease: idle has 0 leases; AcquireTransferLease acquires 1; release drops to 0!
	if nm.Status().Assistant.ActiveLease {
		t.Fatal("idle node must not hold a bridge lease")
	}
	rel1 := nm.AcquireTransferLease("sync-transfer")
	rel2 := nm.AcquireTransferLease("remote-stream")
	waitUntil(t, 2*time.Second, func() bool { return nm.Status().Assistant.ActiveLease })
	rel1()
	time.Sleep(50 * time.Millisecond)
	if !nm.Status().Assistant.ActiveLease {
		t.Fatal("lease released prematurely while second transfer still active")
	}
	rel2()
	waitUntil(t, 2*time.Second, func() bool { return !nm.Status().Assistant.ActiveLease })

	// 7. Assistant disconnect triggers debounce, then resumes standalone no_tun EasyTier!
	bridgeDown.Store(true)
	handler.disconnectAll()
	waitUntil(t, 2*time.Second, func() bool {
		return !nm.Status().Assistant.Connected
	})
	if standaloneStarts.Load() != 0 {
		t.Fatalf("standalone must wait for disconnect debounce before starting, starts=%d", standaloneStarts.Load())
	}
	clockMu.Lock()
	curTime = curTime.Add(200 * time.Millisecond)
	clockMu.Unlock()
	waitUntil(t, 2*time.Second, func() bool {
		return standaloneStarts.Load() == 1 && !nm.Status().EasyTierProfiles[0].DelegatedToAssistant && nm.Status().EasyTierProfiles[0].State == "running"
	})
}

func TestNetworkManagerBackgroundSuspendIdleUnbindAndWake(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	hubID, _ := nodeid.Parse("1111222233334444")
	handler := newMockBridgeHandler(bridge.Status{
		Protocol:  bridge.Protocol,
		NodeID:    hubID,
		Dataplane: bridge.DataplaneAndroidUserspace,
		Networks: []bridge.NetworkStatus{{
			ID:        "et-1",
			Kind:      "easytier",
			Name:      "office",
			Connected: true,
			SelfIPv4:  "10.126.0.10",
		}},
	}, nil)
	bsrv := bridge.NewServer(handler, localipc.Permissions{})
	bcli := bridge.NewClient(func(dctx context.Context) (net.Conn, error) {
		c1, c2 := net.Pipe()
		go bsrv.ServeConn(ctx, c2, bridge.Caller{TrustedAndroid: true})
		return c1, nil
	})

	var suspendCalls, wakeCalls, standaloneStarts, standaloneStops atomic.Int32
	nm := NewNetworkManager(NetworkConfig{
		AppID:            "org.example.host",
		AppName:          "Media Host",
		ServiceName:      "media-peer",
		UseAppAssistant:  true,
		BackgroundPolicy: bridge.BackgroundSuspend,
		IdleGrace:        50 * time.Millisecond,
		LocalMyGoNodeID:  "1111222233334444",
		LocalPortFunc:    func() uint16 { return 54321 },
		BridgeClient:     bcli,
		OnIdleSuspend:    func() { suspendCalls.Add(1) },
		OnWake:           func() { wakeCalls.Add(1) },
		standaloneFactory: func(_ context.Context, _ config.EasyTierProfile, _ string, _ uint16, _ func()) standaloneProcess {
			standaloneStarts.Add(1)
			fp := &fakeStandaloneProc{snap: standaloneSnapshot{State: "running", VirtualIPv4: "10.144.0.9", Socks5Addr: "127.0.0.1:19998"}}
			return &countingStandaloneProc{fakeStandaloneProc: fp, onStop: func() { standaloneStops.Add(1) }}
		},
	})
	nm.SetProfiles([]config.EasyTierProfile{{ID: "prof-own", Name: "my-own-mesh", Enabled: true}})
	nm.Start(ctx)
	t.Cleanup(nm.Close)

	waitUntil(t, 3*time.Second, func() bool {
		st := nm.Status()
		return st.Assistant.Connected && st.Assistant.ServiceRegistered && standaloneStarts.Load() == 1
	})

	// 1. Holding an active transfer lease prevents idle suspend while backgrounded.
	rel := nm.AcquireTransferLease("remote-stream")
	waitUntil(t, 2*time.Second, func() bool { return nm.Status().Assistant.ActiveLease })
	nm.SetForeground(false)
	time.Sleep(120 * time.Millisecond)
	if nm.Status().Suspended || suspendCalls.Load() != 0 {
		t.Fatalf("must NOT idle-suspend while active transfer lease is held (suspended=%v calls=%d)", nm.Status().Suspended, suspendCalls.Load())
	}

	// 2. Releasing transfer lease while backgrounded triggers idle suspend after IdleGrace:
	// closes OpWatch, stops standalone EasyTier (0% idle CPU), and fires OnIdleSuspend (CloseBridge).
	rel()
	waitUntil(t, 2*time.Second, func() bool {
		st := nm.Status()
		return st.Suspended && !st.Assistant.Connected && suspendCalls.Load() >= 1 && standaloneStops.Load() >= 1 && nm.disc.IsSuspended()
	})

	// 3. Returning to foreground wakes cleanly: OnWake fires, assistant reconnects, standalone resumes!
	nm.SetForeground(true)
	waitUntil(t, 3*time.Second, func() bool {
		st := nm.Status()
		return !st.Suspended && st.Assistant.Connected && wakeCalls.Load() >= 1 && standaloneStarts.Load() >= 2 && !nm.disc.IsSuspended()
	})
}

type countingStandaloneProc struct {
	*fakeStandaloneProc
	onStop func()
}

func (c *countingStandaloneProc) Stop() {
	c.fakeStandaloneProc.Stop()
	if c.onStop != nil {
		c.onStop()
	}
}

// TestChannel1ActiveStillBroadcastsChannel3OverlayIPsAndDomains checks passive projection and interface cache reuse.
func TestChannel1ActiveStillBroadcastsChannel3OverlayIPsAndDomains(t *testing.T) {
	var snapshots, dnsDials atomic.Int32
	netaddr.RegisterInterfaceProvider(func() ([]netaddr.InterfaceSnapshot, error) {
		snapshots.Add(1)
		return []netaddr.InterfaceSnapshot{
			{
				Name:      "en0",
				Flags:     net.FlagUp | net.FlagBroadcast,
				HasHWAddr: true,
				Addrs: []net.IPNet{
					{IP: net.ParseIP("192.168.1.50"), Mask: net.CIDRMask(24, 32)},
				},
			},
			{
				Name:  "Clash",
				Flags: net.FlagUp | net.FlagPointToPoint,
				Addrs: []net.IPNet{
					{IP: net.ParseIP("198.18.0.1"), Mask: net.CIDRMask(15, 32)},
				},
			},
			{
				Name:  "easytier0",
				Flags: net.FlagUp | net.FlagPointToPoint,
				Addrs: []net.IPNet{
					{IP: net.ParseIP("100.100.100.2"), Mask: net.CIDRMask(32, 32)},
				},
			},
		}, nil
	})
	t.Cleanup(func() { netaddr.RegisterInterfaceProvider(nil) })
	resolver := net.DefaultResolver
	net.DefaultResolver = &net.Resolver{PreferGo: true, Dial: func(context.Context, string, string) (net.Conn, error) {
		dnsDials.Add(1)
		return nil, net.ErrClosed
	}}
	defer func() { net.DefaultResolver = resolver }()

	hubStatus := &bridge.Status{
		Protocol:  bridge.Protocol,
		Dataplane: bridge.DataplaneUserspaceSOCKS5,
		Networks: []bridge.NetworkStatus{
			{
				ID:             "ts-1",
				Kind:           "tailscale",
				Name:           "tailnet",
				Connected:      true,
				SelfIPv4:       "100.88.1.2",
				MagicDNSDomain: "host-a.tailnet.ts.net",
				ScopedDomain:   "host-a.ts.mygo.internal",
			},
			{
				ID:             "et-1",
				Kind:           "easytier",
				Name:           "home-mesh",
				Connected:      true,
				SelfIPv4:       "10.126.126.10",
				MagicDNSDomain: "host-a.et.net",
				ScopedDomain:   "host-a.home.mygo.internal",
			},
		},
	}

	eps := detectAdvertiseEndpointsWithBridge("42891", hubStatus)
	if again := detectAdvertiseEndpointsWithBridge("42891", hubStatus); !slices.Equal(again, eps) {
		t.Fatalf("repeat projection changed: %v vs %v", again, eps)
	}
	lan := detectAdvertiseEndpoints("42892")
	if len(lan) != 1 || lan[0].Addr != "192.168.1.50:42892" || lan[0].Kind != storage.EndpointKindLAN || snapshots.Load() != 1 {
		t.Fatalf("cross-port projection = %v, interface reads = %d, want LAN only and one read", lan, snapshots.Load())
	}
	InvalidateLocalEndpointCache()
	if fresh := detectAdvertiseEndpointsWithBridge("42891", hubStatus); !slices.Equal(fresh, eps) || snapshots.Load() != 2 {
		t.Fatalf("after invalidation = %v, interface reads = %d, want original endpoints and two reads", fresh, snapshots.Load())
	}
	if n := dnsDials.Load(); n != 0 {
		t.Fatalf("passive advertisement attempted %d DNS dials", n)
	}
	addrs := make([]string, 0, len(eps))
	for _, ep := range eps {
		host, _, err := net.SplitHostPort(ep.Addr)
		if err != nil || ep.Kind == storage.EndpointKindMDNS || strings.HasSuffix(strings.TrimSuffix(strings.ToLower(host), "."), ".local") {
			t.Fatalf("unexpected passive endpoint without mDNS evidence: %+v", ep)
		}
		addrs = append(addrs, ep.Addr)
	}
	// LAN addresses coexist with the supplied overlay addresses and concrete names.
	for _, want := range []string{
		"192.168.1.50:42891",
		"100.88.1.2:42891",
		"host-a.tailnet.ts.net:42891",
		"10.126.126.10:42891",
		"host-a.et.net:42891",
	} {
		if !slices.Contains(addrs, want) {
			t.Fatalf("Channel 3 missing %q while Channel 1 active; got %v", want, addrs)
		}
	}
	// Invalid proxy Fake-IP and Fusion sentinel must still be excluded.
	for _, forbidden := range []string{"198.18.0.1:42891", "100.100.100.2:42891"} {
		if slices.Contains(addrs, forbidden) {
			t.Fatalf("forbidden address %q leaked into Channel 3 endpoints: %v", forbidden, addrs)
		}
	}

	// QR URI ordering must prioritize universal *.ts.net / *.et.net strictly ahead of *.mygo.internal.
	ordered := qrEndpointOrder(eps)
	idxTS := slices.Index(ordered, "host-a.tailnet.ts.net:42891")
	idxET := slices.Index(ordered, "host-a.et.net:42891")
	idxMyGo := slices.Index(ordered, "host-a.home.mygo.internal:42891")
	if idxTS < 0 || idxET < 0 || idxMyGo < 0 || idxTS >= idxMyGo || idxET >= idxMyGo {
		t.Fatalf("expected *.ts.net and *.et.net ranked ahead of *.mygo.internal in QR order: %v", ordered)
	}
}

func TestDataplaneInboundForwardVPNExclusionAndIPv6OverlayMatching(t *testing.T) {
	// Android Mode A per-app VPN exclusion (!CallerRouted) must require BOTH proxy and inbound forward.
	excludedVPN := &bridge.Status{
		Dataplane:    bridge.DataplaneAndroidVPN,
		CallerRouted: false,
		Networks: []bridge.NetworkStatus{
			{
				ID:        "et-v6",
				Kind:      "easytier",
				Connected: true,
				SelfIPv4:  "10.144.0.2",
				SelfIPv6:  "fd12:3456:789a:0001::2",
			},
		},
	}
	if !DataplaneNeedsProxy(excludedVPN) {
		t.Fatal("DataplaneNeedsProxy must be true when Android VPN excludes caller")
	}
	if !DataplaneNeedsInboundForward(excludedVPN) {
		t.Fatal("DataplaneNeedsInboundForward must be true when Android VPN excludes caller (!CallerRouted)")
	}

	routedVPN := &bridge.Status{
		Dataplane:    bridge.DataplaneAndroidVPN,
		CallerRouted: true,
	}
	if DataplaneNeedsProxy(routedVPN) || DataplaneNeedsInboundForward(routedVPN) {
		t.Fatal("routed Android VPN must not force userspace proxy or inbound forward")
	}

	// Tailscale IPv6 ULA (fd7a:115c:a1e0::/48) and connected SelfIPv6 /64 must match even before peers sync.
	for _, host := range []string{
		"fd7a:115c:a1e0::1234",
		"fd12:3456:789a:0001::99",
		"10.144.0.99",
		"100.88.1.2",
	} {
		if !matchesAssistantOverlayHost(host, excludedVPN, nil) {
			t.Fatalf("expected matchesAssistantOverlayHost(%q) = true", host)
		}
	}
	for _, nonOverlay := range []string{
		"192.168.1.50",
		"fd99:8888:7777:6666::1",
		"2001:4860:4860::8888",
	} {
		if matchesAssistantOverlayHost(nonOverlay, excludedVPN, nil) {
			t.Fatalf("expected matchesAssistantOverlayHost(%q) = false", nonOverlay)
		}
	}
}

func TestNetworkManagerSettersBeforeStartNeverNotify(t *testing.T) {
	var notified atomic.Int32
	nm := NewNetworkManager(NetworkConfig{
		UseAppAssistant: true,
		OnStatusChanged: func() { notified.Add(1) },
	})
	nm.SetProfiles([]config.EasyTierProfile{{ID: "p1", Name: "mesh", Enabled: true}})
	nm.SetUseAppAssistant(false)
	nm.SetLocalMyGoNodeID("e4a91c087b3d2f10")
	st := nm.Status()
	if st.MyGoNodeID != "e4a91c087b3d2f10" || len(st.EasyTierProfiles) != 1 {
		t.Fatalf("unexpected pre-start status: %+v", st)
	}
	if notified.Load() != 0 {
		t.Fatalf("pre-start setters/Status must not fire OnStatusChanged, got %d calls", notified.Load())
	}
}
