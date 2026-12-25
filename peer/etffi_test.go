package peer

import (
	"context"
	"encoding/json"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-Helper/localipc"
	"github.com/YuanZhe-99/MyGo-MediaCore/config"
	"github.com/YuanZhe-99/MyGo-Network/bridge"
	"github.com/YuanZhe-99/MyGo-Network/etcores"
	"github.com/YuanZhe-99/MyGo-Network/netkey"
	"github.com/YuanZhe-99/MyGo-Network/nodeid"
	"github.com/YuanZhe-99/MyGo-Network/peerdisc"
)

func ipv4Uint32(a, b, c, d byte) uint32 {
	return uint32(a)<<24 | uint32(b)<<16 | uint32(c)<<8 | uint32(d)
}

func TestBuildStandaloneEasyTierTOMLAndEscaping(t *testing.T) {
	prof := config.EasyTierProfile{
		ID:      "et-home-1",
		Name:    `home "mesh"\v2`,
		Enabled: true,
	}
	doc := BuildStandaloneEasyTierTOML("mygo-et-home-1", prof, "sec\"ret\\line\n1", StandaloneRunOptions{
		Hostname:      "mg-e4a91c087b3d2f10",
		Socks5Port:    31234,
		LocalPeerPort: 42891,
	})
	for _, want := range []string{
		`instance_name = "mygo-et-home-1"`,
		`hostname = "mg-e4a91c087b3d2f10"`,
		`dhcp = true`,
		`listeners = ["tcp://0.0.0.0:0", "udp://0.0.0.0:0"]`,
		`socks5_proxy = "socks5://127.0.0.1:31234"`,
		`tcp_whitelist = ["42891"]`,
		`[network_identity]`,
		`network_name = "home \"mesh\"\\v2"`,
		`network_secret = "sec\"ret\\line\n1"`,
		`[[peer]]`,
		`uri = "` + config.DefaultEasyTierPeer + `"`,
		`[flags]`,
		`no_tun = true`,
		`use_smoltcp = true`,
		`accept_dns = false`,
	} {
		if !strings.Contains(doc, want) {
			t.Fatalf("missing %q in generated TOML:\n%s", want, doc)
		}
	}

	// When LocalPeerPort == 0 (remote access disabled), tcp_whitelist must be empty.
	docNoListen := BuildStandaloneEasyTierTOML("", config.EasyTierProfile{
		ID:    "p2",
		Name:  "net2",
		Peers: []string{"tcp://relay.example.com:11010"},
	}, "", StandaloneRunOptions{Hostname: "phone", Socks5Port: 22222, LocalPeerPort: 0})
	if !strings.Contains(docNoListen, `tcp_whitelist = []`) || !strings.Contains(docNoListen, `uri = "tcp://relay.example.com:11010"`) {
		t.Fatalf("unexpected TOML without local port:\n%s", docNoListen)
	}
}

func TestParseEasyTierFFIInfoDecodesIPv4FiltersSentinelsAndPublicServers(t *testing.T) {
	payload := map[string]any{
		"running":   true,
		"error_msg": nil,
		"my_node_info": map[string]any{
			"virtual_ipv4": map[string]any{
				"address":        map[string]any{"addr": ipv4Uint32(10, 126, 126, 10)},
				"network_length": 24,
			},
			"hostname": "Phone_01",
			"version":  "2.7.2",
		},
		"peer_route_pairs": []map[string]any{
			{ // Valid remote peer
				"route": map[string]any{
					"peer_id":      11,
					"ipv4_addr":    map[string]any{"address": map[string]any{"addr": ipv4Uint32(10, 126, 126, 20)}, "network_length": 24},
					"hostname":     "Studio_PC",
					"feature_flag": map[string]any{"is_public_server": false},
				},
			},
			{ // Public relay server -> excluded
				"route": map[string]any{
					"peer_id":      12,
					"ipv4_addr":    map[string]any{"address": map[string]any{"addr": ipv4Uint32(10, 126, 126, 1)}, "network_length": 24},
					"hostname":     "PublicServer",
					"feature_flag": map[string]any{"is_public_server": true},
				},
			},
			{ // Fusion sentinel -> excluded
				"route": map[string]any{
					"peer_id":   13,
					"ipv4_addr": map[string]any{"address": map[string]any{"addr": ipv4Uint32(100, 100, 100, 2)}, "network_length": 32},
					"hostname":  "sentinel",
				},
			},
			{ // Fake-IP -> excluded
				"route": map[string]any{
					"peer_id":   14,
					"ipv4_addr": map[string]any{"address": map[string]any{"addr": ipv4Uint32(198, 18, 0, 5)}, "network_length": 16},
					"hostname":  "fake",
				},
			},
		},
	}
	raw, _ := json.Marshal(payload)
	selfIP, selfDom, peers, running, errMsg, ok := parseEasyTierFFIInfo(string(raw))
	if !ok || !running || errMsg != "" {
		t.Fatalf("parseEasyTierFFIInfo meta = ok:%v running:%v err:%q", ok, running, errMsg)
	}
	if selfIP != "10.126.126.10" || selfDom != "phone-01.et.net" {
		t.Fatalf("self = (%q, %q)", selfIP, selfDom)
	}
	if len(peers) != 1 || peers[0].IPv4 != "10.126.126.20" || peers[0].Hostname != "Studio_PC" {
		t.Fatalf("peers = %+v", peers)
	}
}

type mockEasyTierFFILib struct {
	mu          sync.Mutex
	parsedDocs  []string
	runningDocs map[string]string
	collectJSON map[string]string
	retainCalls [][]string
}

func newMockEasyTierFFILib() *mockEasyTierFFILib {
	return &mockEasyTierFFILib{
		runningDocs: map[string]string{},
		collectJSON: map[string]string{},
	}
}

func (m *mockEasyTierFFILib) Parse(doc string) error {
	m.mu.Lock()
	m.parsedDocs = append(m.parsedDocs, doc)
	m.mu.Unlock()
	return nil
}

func (m *mockEasyTierFFILib) Run(doc string) error {
	inst := ""
	for _, line := range strings.Split(doc, "\n") {
		if strings.HasPrefix(line, "instance_name = ") {
			inst = strings.Trim(strings.TrimPrefix(line, "instance_name = "), "\"")
			break
		}
	}
	m.mu.Lock()
	m.runningDocs[inst] = doc
	m.mu.Unlock()
	return nil
}

func (m *mockEasyTierFFILib) Retain(names ...string) error {
	m.mu.Lock()
	cp := append([]string(nil), names...)
	m.retainCalls = append(m.retainCalls, cp)
	keep := map[string]bool{}
	for _, n := range names {
		keep[n] = true
	}
	for k := range m.runningDocs {
		if !keep[k] {
			delete(m.runningDocs, k)
		}
	}
	m.mu.Unlock()
	return nil
}

func (m *mockEasyTierFFILib) Collect() (map[string]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]string, len(m.runningDocs))
	for name := range m.runningDocs {
		if js, ok := m.collectJSON[name]; ok {
			out[name] = js
		}
	}
	return out, nil
}

func TestNetworkManagerAndroidFFILifecycleMultiProfileRetainArbitratorAndSOCKS5HostRewrite(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	mockLib := newMockEasyTierFFILib()
	makeInfoJSON := func(selfB, peerB byte, selfHost, peerHost string) string {
		b, _ := json.Marshal(map[string]any{
			"running": true,
			"my_node_info": map[string]any{
				"virtual_ipv4": map[string]any{
					"address":        map[string]any{"addr": ipv4Uint32(10, 144, selfB, 10)},
					"network_length": 24,
				},
				"hostname": selfHost,
				"version":  "2.7.2",
			},
			"peer_route_pairs": []map[string]any{{
				"route": map[string]any{
					"peer_id":   99,
					"ipv4_addr": map[string]any{"address": map[string]any{"addr": ipv4Uint32(10, 144, peerB, 20)}, "network_length": 24},
					"hostname":  peerHost,
				},
			}},
		})
		return string(b)
	}
	wantMeshHost := peerdisc.FormatMeshHostname("media-peer", "e4a91c087b3d2f10", 54321)
	mockLib.collectJSON["mygo-et-prof-a"] = makeInfoJSON(1, 1, wantMeshHost, "studio-pc")
	mockLib.collectJSON["mygo-et-prof-b"] = makeInfoJSON(2, 2, wantMeshHost, "nas-box")

	pubA := netkey.EasyTierKey("home-net", "sec-a").PublicID()
	pubB := netkey.EasyTierKey("work-net", "sec-b").PublicID()

	hubID, _ := nodeid.Parse("e4a91c087b3d2f10")
	handler := newMockBridgeHandler(bridge.Status{
		Protocol:  bridge.Protocol,
		NodeID:    hubID,
		Dataplane: bridge.DataplaneAndroidUserspace,
		Networks: []bridge.NetworkStatus{{
			ID:          "hub-home",
			Kind:        "easytier",
			Name:        "home-net",
			PublicNetID: pubA,
			Connected:   true,
			SelfIPv4:    "10.144.1.10",
		}},
	}, nil)
	bsrv := bridge.NewServer(handler, localipc.Permissions{})
	var bridgeOnline sync.Mutex
	online := false
	bcli := bridge.NewClient(func(dctx context.Context) (net.Conn, error) {
		bridgeOnline.Lock()
		ok := online
		bridgeOnline.Unlock()
		if !ok {
			return nil, bridge.ErrUnavailable
		}
		c1, c2 := net.Pipe()
		go bsrv.ServeConn(ctx, c2, bridge.Caller{TrustedAndroid: true})
		return c1, nil
	})

	var clkMu sync.Mutex
	now := time.Date(2026, 12, 25, 16, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		clkMu.Lock()
		defer clkMu.Unlock()
		return now
	}

	nm := NewNetworkManager(NetworkConfig{
		AppID:           "org.example.host",
		AppName:         "Media Host",
		ServiceName:     "media-peer",
		UseAppAssistant: true,
		LocalMyGoNodeID: "e4a91c087b3d2f10",
		LocalPortFunc:   func() uint16 { return 54321 },
		BridgeClient:    bcli,
		Debounce:        120 * time.Millisecond,
		Now:             nowFn,
		ffiLib:          mockLib,
		ffiPollInterval: 25 * time.Millisecond,
	})
	nm.SetProfiles([]config.EasyTierProfile{
		{ID: "prof-a", Name: "home-net", HasSecret: false, PublicNetID: pubA, Enabled: true},
		{ID: "prof-b", Name: "work-net", HasSecret: false, PublicNetID: pubB, Enabled: true},
	})
	nm.Start(ctx)
	t.Cleanup(nm.Close)

	// 1. Core status reports bundled FFI runtime ready with zero download needed.
	st0 := nm.Status()
	if !st0.EasyTierCore.Supported || !st0.EasyTierCore.Installed || !st0.EasyTierCore.Bundled || st0.EasyTierCore.Version != etcores.PinnedTag {
		t.Fatalf("unexpected Android FFI EasyTierCoreStatus: %+v", st0.EasyTierCore)
	}

	// 2. Both profiles start in-process with FormatMeshHostname encoding dynamic port,
	// populate VirtualIPv4/VirtualDomain/PeerCount, and advertise Channel 3 endpoints.
	wantDomain := wantMeshHost + ".et.net"
	waitUntil(t, 3*time.Second, func() bool {
		st := nm.Status()
		if len(st.EasyTierProfiles) != 2 {
			return false
		}
		return st.EasyTierProfiles[0].VirtualIPv4 == "10.144.1.10" &&
			st.EasyTierProfiles[0].VirtualDomain == wantDomain &&
			st.EasyTierProfiles[0].PeerCount == 1 &&
			st.EasyTierProfiles[1].VirtualIPv4 == "10.144.2.10" &&
			st.EasyTierProfiles[1].PeerCount == 1
	})
	mockLib.mu.Lock()
	docA := mockLib.runningDocs["mygo-et-prof-a"]
	mockLib.mu.Unlock()
	if !strings.Contains(docA, `hostname = "`+wantMeshHost+`"`) || !strings.Contains(docA, `tcp_whitelist = ["54321"]`) {
		t.Fatalf("expected TOML to encode FormatMeshHostname %q & dynamic port 54321:\n%s", wantMeshHost, docA)
	}

	eps := nm.StandaloneAdvertisedEndpoints("54321")
	addrs := make([]string, 0, len(eps))
	for _, ep := range eps {
		addrs = append(addrs, ep.Addr)
	}
	for _, want := range []string{"10.144.1.10:54321", "10.144.2.10:54321", wantDomain + ":54321"} {
		if !slices.Contains(addrs, want) {
			t.Fatalf("StandaloneAdvertisedEndpoints missing %q: %v", want, addrs)
		}
	}

	// 3. Dial matcher rewrites known standalone <peer>.et.net directly to peer VirtualIPv4 over loopback SOCKS5!
	match, ok := nm.matchOverlayDial("studio-pc.et.net")
	if !ok || !match.forceProxy || match.resolvedIP != "10.144.1.20" {
		t.Fatalf("expected studio-pc.et.net -> resolvedIP 10.144.1.20 via SOCKS5, got ok=%v match=%+v", ok, match)
	}

	// 4. EasyTier MyGo connects covering ONLY prof-a -> arbitrator delegates prof-a and calls Retain(["mygo-et-prof-b"])!
	bridgeOnline.Lock()
	online = true
	bridgeOnline.Unlock()

	waitUntil(t, 4*time.Second, func() bool {
		st := nm.Status()
		return st.EasyTierProfiles[0].DelegatedToAssistant &&
			!st.EasyTierProfiles[1].DelegatedToAssistant &&
			st.EasyTierProfiles[1].State == "running"
	})
	mockLib.mu.Lock()
	_, aRunning := mockLib.runningDocs["mygo-et-prof-a"]
	_, bRunning := mockLib.runningDocs["mygo-et-prof-b"]
	mockLib.mu.Unlock()
	if aRunning || !bRunning {
		t.Fatalf("expected prof-a stopped via Retain while prof-b keeps running; a=%v b=%v", aRunning, bRunning)
	}

	// 5. EasyTier MyGo disconnects -> after 3s/120ms debounce, prof-a restarts cleanly in-process!
	bridgeOnline.Lock()
	online = false
	bridgeOnline.Unlock()
	handler.disconnectAll()
	waitUntil(t, 2*time.Second, func() bool { return !nm.Status().Assistant.Connected })
	clkMu.Lock()
	now = now.Add(200 * time.Millisecond)
	clkMu.Unlock()
	waitUntil(t, 3*time.Second, func() bool {
		st := nm.Status()
		return !st.EasyTierProfiles[0].DelegatedToAssistant && st.EasyTierProfiles[0].VirtualIPv4 == "10.144.1.10"
	})

	// 6. Close stops ALL in-process FFI instances via Retain().
	nm.Close()
	mockLib.mu.Lock()
	rem := len(mockLib.runningDocs)
	mockLib.mu.Unlock()
	if rem != 0 {
		t.Fatalf("expected 0 running FFI instances after Close, got %d", rem)
	}
}
