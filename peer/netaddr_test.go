package peer

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/YuanZhe-99/MyGo-Network/bridge"
	"github.com/YuanZhe-99/MyGo-Network/netaddr"
)

func mustIPNet(t *testing.T, cidr string) net.IPNet {
	t.Helper()
	ip, n, err := net.ParseCIDR(cidr)
	if err != nil {
		t.Fatalf("ParseCIDR(%q): %v", cidr, err)
	}
	return net.IPNet{IP: ip, Mask: n.Mask}
}

func TestClassifyInterfacesFiltersProxyTUNAndVMsPreservesMeshAndLAN(t *testing.T) {
	upBroadcast := net.FlagUp | net.FlagBroadcast
	upP2P := net.FlagUp | net.FlagPointToPoint

	ifaces := []netaddr.InterfaceSnapshot{
		// Real physical LAN adapters.
		{Name: "en0", Flags: upBroadcast, HasHWAddr: true, Addrs: []net.IPNet{mustIPNet(t, "192.168.1.50/24")}},
		{Name: "br0", Flags: upBroadcast, HasHWAddr: true, Addrs: []net.IPNet{mustIPNet(t, "192.168.10.20/24")}},
		// Proxy TUN adapters (must be dropped).
		{Name: "Meta", Flags: upP2P, Addrs: []net.IPNet{mustIPNet(t, "198.18.0.1/16")}},
		{Name: "Mihomo", Flags: upP2P, Addrs: []net.IPNet{mustIPNet(t, "198.19.0.1/16")}},
		{Name: "sing-box", Flags: upP2P, Addrs: []net.IPNet{mustIPNet(t, "172.19.0.1/30")}},
		{Name: "utun4", Flags: upP2P, Addrs: []net.IPNet{mustIPNet(t, "198.18.0.2/16")}}, // Surge/Clash on macOS utun
		{Name: "utun5", Flags: upP2P, Addrs: []net.IPNet{mustIPNet(t, "172.19.0.1/30")}}, // Sing-box /30 on macOS utun
		{Name: "utun9", Flags: upP2P, Addrs: []net.IPNet{mustIPNet(t, "172.19.0.1/28")}}, // Hiddify /28 on macOS utun
		// Container / VM bridges (must be dropped).
		{Name: "docker0", Flags: upBroadcast, HasHWAddr: true, Addrs: []net.IPNet{mustIPNet(t, "172.17.0.1/16")}},
		{Name: "br-a1b2c3d4e5f6", Flags: upBroadcast, HasHWAddr: true, Addrs: []net.IPNet{mustIPNet(t, "172.20.0.1/16")}},
		{Name: "veth9a1b2c", Flags: upBroadcast, HasHWAddr: true, Addrs: []net.IPNet{mustIPNet(t, "172.21.0.2/16")}},
		{Name: "vEthernet (WSL (Hyper-V firewall))", Flags: upBroadcast, HasHWAddr: true, Addrs: []net.IPNet{mustIPNet(t, "172.28.16.1/20")}},
		{Name: "vEthernet (Default Switch)", Flags: upBroadcast, HasHWAddr: true, Addrs: []net.IPNet{mustIPNet(t, "172.29.0.1/20")}},
		{Name: "vEthernet (默认交换机)", Flags: upBroadcast, HasHWAddr: true, Addrs: []net.IPNet{mustIPNet(t, "172.30.0.1/20")}},
		{Name: "vSwitch (WSL)", Flags: upBroadcast, HasHWAddr: true, Addrs: []net.IPNet{mustIPNet(t, "172.31.0.1/20")}},
		{Name: "isatap.localdomain", Flags: upBroadcast, HasHWAddr: true, Addrs: []net.IPNet{mustIPNet(t, "192.168.250.1/24")}},
		{Name: "Teredo Tunneling Pseudo-Interface", Flags: upBroadcast, HasHWAddr: true, Addrs: []net.IPNet{mustIPNet(t, "192.168.251.1/24")}},
		{Name: "WAN Miniport (IP)", Flags: upBroadcast, HasHWAddr: true, Addrs: []net.IPNet{mustIPNet(t, "192.168.252.1/24")}},
		{Name: "VMware Network Adapter VMnet8", Flags: upBroadcast, HasHWAddr: true, Addrs: []net.IPNet{mustIPNet(t, "192.168.220.1/24")}},
		{Name: "bridge100", Flags: upBroadcast, HasHWAddr: true, Addrs: []net.IPNet{mustIPNet(t, "192.168.64.1/24")}},
		{Name: "vmenet0", Flags: upBroadcast, HasHWAddr: true, Addrs: []net.IPNet{mustIPNet(t, "192.168.65.1/24")}},
		// Overlay service IPs, EasyTier MyGo Fusion sentinels & reserved ranges (must be dropped).
		{Name: "utun1", Flags: upP2P, Addrs: []net.IPNet{
			mustIPNet(t, "100.100.100.100/32"),
			mustIPNet(t, "100.100.100.101/32"),
			mustIPNet(t, "100.100.100.1/32"),
			mustIPNet(t, "100.100.100.2/32"),
			mustIPNet(t, "100.100.100.53/32"),
			mustIPNet(t, "169.254.53.53/32"),
			mustIPNet(t, "127.0.0.153/32"),
			mustIPNet(t, "fd4d:7947:6f00::1/128"),
			mustIPNet(t, "fd4d:7947:6f00::2/128"),
		}},
		{Name: "eth9", Flags: upBroadcast, HasHWAddr: true, Addrs: []net.IPNet{mustIPNet(t, "192.0.2.5/24"), mustIPNet(t, "169.254.1.2/16")}},
		// Android / mobile cellular carrier CGNAT interfaces (must be dropped).
		{Name: "rmnet_data0", Flags: upP2P, Addrs: []net.IPNet{mustIPNet(t, "100.77.88.99/32")}},
		{Name: "v4-rmnet_data1", Flags: upP2P, Addrs: []net.IPNet{mustIPNet(t, "10.12.34.56/32")}},
		{Name: "ccmni0", Flags: upP2P, Addrs: []net.IPNet{mustIPNet(t, "100.65.43.21/32")}},
		{Name: "pdp_ip0", Flags: upP2P, Addrs: []net.IPNet{mustIPNet(t, "100.66.1.2/32")}},
		{Name: "clat4", Flags: upP2P, Addrs: []net.IPNet{mustIPNet(t, "192.0.0.4/32")}},
		{Name: "wwan0", Flags: upBroadcast, Cellular: true, Addrs: []net.IPNet{mustIPNet(t, "100.70.1.2/24")}},
		{Name: "cell-custom0", Flags: upBroadcast, Cellular: true, Addrs: []net.IPNet{mustIPNet(t, "10.99.99.9/24")}},
		// Valid overlay mesh interfaces (must be kept and accurately classified!).
		{Name: "utun3", Flags: upP2P, Addrs: []net.IPNet{mustIPNet(t, "100.88.12.34/32")}},   // macOS Tailscale
		{Name: "utun6", Flags: upP2P, Addrs: []net.IPNet{mustIPNet(t, "192.168.156.62/24")}}, // macOS EasyTier custom /24
		{Name: "easytier-tun", Flags: upP2P, Addrs: []net.IPNet{mustIPNet(t, "10.126.126.2/24")}},
	}

	mesh := MeshProbeResult{
		TailscaleIPs:     map[string]bool{"100.88.12.34": true},
		EasyTierIPs:      map[string]bool{"192.168.156.62": true},
		TailscaleDomains: []string{"mac-mini.tail1234.ts.net"},
		EasyTierDomains:  []string{"mac-mini.et.net"},
		MDNSHostname:     "mac-mini.local",
	}

	got := fromNetAddrAdvertised(netaddr.ClassifyInterfaces(ifaces, "42891", netaddr.MeshProbeResult(mesh)))
	byAddr := map[string]string{}
	for _, ep := range got {
		byAddr[ep.Addr] = ep.Kind
	}

	// Must NOT contain any proxy TUN, Fake-IP, Fusion sentinel, cellular CGNAT, VM bridge, or service IP.
	for _, banned := range []string{
		"198.18.0.1:42891", "198.19.0.1:42891", "198.18.0.2:42891",
		"172.19.0.1:42891", "172.17.0.1:42891", "172.20.0.1:42891",
		"172.21.0.2:42891", "172.28.16.1:42891", "172.29.0.1:42891",
		"172.30.0.1:42891", "172.31.0.1:42891",
		"192.168.250.1:42891", "192.168.251.1:42891", "192.168.252.1:42891",
		"192.168.220.1:42891", "192.168.64.1:42891", "192.168.65.1:42891",
		"100.100.100.100:42891", "100.100.100.101:42891",
		"100.100.100.1:42891", "100.100.100.2:42891", "100.100.100.53:42891",
		"169.254.53.53:42891", "127.0.0.153:42891", "[fd4d:7947:6f00::1]:42891", "[fd4d:7947:6f00::2]:42891",
		"100.77.88.99:42891", "10.12.34.56:42891", "100.65.43.21:42891",
		"100.66.1.2:42891", "192.0.0.4:42891", "100.70.1.2:42891", "10.99.99.9:42891",
		"192.0.2.5:42891", "169.254.1.2:42891",
	} {
		if _, ok := byAddr[banned]; ok {
			t.Fatalf("expected invalid/TUN/VM address %s to be dropped, got %+v", banned, got)
		}
	}

	// Must keep all valid LAN, mDNS, Tailscale, and EasyTier endpoints with accurate kinds.
	wantKinds := map[string]string{
		"192.168.1.50:42891":             storage.EndpointKindLAN,
		"192.168.10.20:42891":            storage.EndpointKindLAN,
		"mac-mini.local:42891":           storage.EndpointKindMDNS,
		"mac-mini.tail1234.ts.net:42891": storage.EndpointKindTailscale,
		"100.88.12.34:42891":             storage.EndpointKindTailscale,
		"mac-mini.et.net:42891":          storage.EndpointKindEasyTier,
		"192.168.156.62:42891":           storage.EndpointKindEasyTier,
		"10.126.126.2:42891":             storage.EndpointKindEasyTier,
	}
	for addr, wantKind := range wantKinds {
		if gotKind := byAddr[addr]; gotKind != wantKind {
			t.Fatalf("addr %s kind = %q, want %q (all=%+v)", addr, gotKind, wantKind, got)
		}
	}
	// LAN must lead ahead of domains/mesh.
	if got[0].Kind != storage.EndpointKindLAN {
		t.Fatalf("expected LAN first in auto endpoints, got %+v", got)
	}
}

// startMockDNSServer launches a minimal RFC 1035 UDP DNS responder on loopback
// supporting A (type 1) and PTR (type 12) queries for deterministic tests.
func startMockDNSServer(t *testing.T, aRecords map[string]string, ptrRecords map[string]string) string {
	t.Helper()
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("ListenPacket mock DNS: %v", err)
	}
	t.Cleanup(func() { _ = pc.Close() })

	go func() {
		buf := make([]byte, 1024)
		for {
			n, addr, err := pc.ReadFrom(buf)
			if err != nil {
				return
			}
			if n < 12 {
				continue
			}
			qname, qend, ok := parseDNSName(buf[:n], 12)
			if !ok || qend+4 > n {
				continue
			}
			qtype := binary.BigEndian.Uint16(buf[qend : qend+2])
			qclass := binary.BigEndian.Uint16(buf[qend+2 : qend+4])
			lname := strings.ToLower(strings.TrimSuffix(qname, "."))

			resp := make([]byte, 0, 256)
			resp = append(resp, buf[0], buf[1]) // tx ID
			flags := uint16(0x8180)             // QR=1, RD=1, RA=1, RCODE=0
			var rdata []byte
			var rtype uint16
			switch qtype {
			case 1: // A
				if ipStr, found := aRecords[lname]; found {
					if ip := net.ParseIP(ipStr).To4(); ip != nil {
						rtype = 1
						rdata = append([]byte(nil), ip...)
					}
				}
			case 12: // PTR
				if target, found := ptrRecords[lname]; found {
					rtype = 12
					rdata = encodeDNSName(target)
				}
			}
			if len(rdata) == 0 {
				flags = 0x8183 // NXDOMAIN
			}
			var hdr [10]byte
			binary.BigEndian.PutUint16(hdr[0:2], flags)
			binary.BigEndian.PutUint16(hdr[2:4], 1) // QDCOUNT
			if len(rdata) > 0 {
				binary.BigEndian.PutUint16(hdr[4:6], 1) // ANCOUNT
			}
			resp = append(resp, hdr[:]...)
			resp = append(resp, buf[12:qend+4]...) // Echo Question
			if len(rdata) > 0 {
				// Answer: pointer to name at offset 12 (0xC00C)
				var ans [12]byte
				binary.BigEndian.PutUint16(ans[0:2], 0xC00C)
				binary.BigEndian.PutUint16(ans[2:4], rtype)
				binary.BigEndian.PutUint16(ans[4:6], qclass)
				binary.BigEndian.PutUint32(ans[6:10], 60)
				binary.BigEndian.PutUint16(ans[10:12], uint16(len(rdata)))
				resp = append(resp, ans[:]...)
				resp = append(resp, rdata...)
			}
			_, _ = pc.WriteTo(resp, addr)
		}
	}()
	return pc.LocalAddr().String()
}

func parseDNSName(msg []byte, off int) (string, int, bool) {
	var labels []string
	for off < len(msg) {
		l := int(msg[off])
		off++
		if l == 0 {
			return strings.Join(labels, "."), off, true
		}
		if off+l > len(msg) {
			return "", 0, false
		}
		labels = append(labels, string(msg[off:off+l]))
		off += l
	}
	return "", 0, false
}

func encodeDNSName(name string) []byte {
	name = strings.TrimSuffix(strings.TrimSpace(name), ".")
	var out []byte
	for _, lbl := range strings.Split(name, ".") {
		if len(lbl) == 0 || len(lbl) > 63 {
			continue
		}
		out = append(out, byte(len(lbl)))
		out = append(out, lbl...)
	}
	out = append(out, 0)
	return out
}

func TestMagicDNSDomainDiscoveryPTRAndFakeIPBypassDialer(t *testing.T) {
	ctx := context.Background()

	// Spin up a local TCP listener to prove peerDialContext bypasses Fake-IP and connects!
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()
	_, port, _ := net.SplitHostPort(ln.Addr().String())

	tsMock := startMockDNSServer(t,
		map[string]string{"mac-mini.tail999.ts.net": "100.88.12.34", "listener.tail999.ts.net": "127.0.0.1"},
		map[string]string{"34.12.88.100.in-addr.arpa": "mac-mini.tail999.ts.net"},
	)
	etMock := startMockDNSServer(t,
		map[string]string{
			"mac-mini.et.net":  "127.0.0.1",
			"studio-pc.et.net": "192.168.156.62",
		},
		map[string]string{
			"62.156.168.192.in-addr.arpa": "studio-pc.et.net",
			"34.12.88.100.in-addr.arpa":   "studio-pc.et.net", // Forward record points elsewhere.
		},
	)

	// Supply the diagnostic resolver through the active manager's bridge snapshot.
	for _, tc := range []struct{ dns, ip, name, kind string }{
		{tsMock, "100.88.12.34", "mac-mini.tail999.ts.net", storage.EndpointKindTailscale},
		{etMock, "192.168.156.62", "studio-pc.et.net", storage.EndpointKindEasyTier},
		{etMock, "100.88.12.34", "", storage.EndpointKindMesh},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			m := &NetworkManager{started: true, foreground: true, useAppAssistant: true, bridgeConnected: true,
				bridgeStatus: &bridge.Status{DNSAddr: tc.dns}}
			registerOverlayMatcher(m)
			defer unregisterOverlayMatcher(m)
			if onlyNetworkManager() != m {
				t.Fatal("diagnostic requires one active manager")
			}
			ipAddr := net.JoinHostPort(tc.ip, port)
			enriched := EnrichPeerEndpointsByLocalPTR(ctx, []storage.PeerEndpoint{
				{Addr: ipAddr, Kind: storage.EndpointKindMesh, Source: storage.EndpointSourcePeerAuto},
			})
			if tc.name == "" {
				if len(enriched) != 1 || enriched[0].Addr != ipAddr || enriched[0].Kind != tc.kind || enriched[0].Source != storage.EndpointSourcePeerAuto {
					t.Fatalf("unconfirmed PTR changed the original endpoint: %+v", enriched)
				}
				return
			}
			var foundIP, foundPTR bool
			for _, ep := range enriched {
				if ep.Kind != tc.kind {
					t.Fatalf("unexpected overlay kind: %+v", ep)
				}
				foundIP = foundIP || ep.Addr == ipAddr
				foundPTR = foundPTR || ep.Addr == net.JoinHostPort(tc.name, port) && ep.Source == storage.EndpointSourceLocalPTR
			}
			if len(enriched) != 2 || !foundIP || !foundPTR {
				t.Fatalf("expected original IP and forward-confirmed name, got %+v", enriched)
			}
		})
	}

	// Inject only the dialer's DNS inputs for Fake-IP recovery.
	netProbeMu.Lock()
	origTS, origET, origSys := tailscaleDNSServer, easyTierDNSServer, systemLookupIPFn
	tailscaleDNSServer = tsMock
	easyTierDNSServer = etMock
	systemLookupIPFn = func(_ context.Context, host string) ([]net.IP, error) {
		switch strings.ToLower(strings.TrimSuffix(host, ".")) {
		case "mac-mini.et.net", "mac-mini.tail999.ts.net", "listener.tail999.ts.net", "hijacked.example.com":
			// Simulate Clash/Sing-box Fake-IP hijacking all domains!
			return []net.IP{net.ParseIP("198.18.0.45")}, nil
		default:
			return nil, errors.New("not found")
		}
	}
	netProbeMu.Unlock()
	t.Cleanup(func() {
		netProbeMu.Lock()
		tailscaleDNSServer, easyTierDNSServer, systemLookupIPFn = origTS, origET, origSys
		netProbeMu.Unlock()
		InvalidateLocalEndpointCache()
	})

	// Both overlays can recover from a system Fake-IP answer via MagicDNS.
	dialFn := peerDialContext(&net.Dialer{Timeout: 2 * time.Second})
	for _, host := range []string{"mac-mini.et.net", "listener.tail999.ts.net"} {
		conn, derr := dialFn(ctx, "tcp", net.JoinHostPort(host, port))
		if derr != nil {
			t.Fatalf("peerDialContext(%s) should bypass Fake-IP via MagicDNS, got err=%v", host, derr)
		}
		_ = conn.Close()
	}

	// A non-mesh domain with only a Fake-IP answer must fail with ErrFakeIPBlocked.
	if _, derr := dialFn(ctx, "tcp", net.JoinHostPort("hijacked.example.com", port)); !errors.Is(derr, ErrFakeIPBlocked) {
		t.Fatalf("expected ErrFakeIPBlocked for hijacked domain, got %v", derr)
	}
	// Direct Fake-IP literal must also be blocked!
	if _, derr := dialFn(ctx, "tcp", "198.18.0.45:42891"); !errors.Is(derr, ErrFakeIPBlocked) {
		t.Fatalf("expected ErrFakeIPBlocked for Fake-IP literal, got %v", derr)
	}
}

func TestFilterRemoteEndpointsDropsSelfCollisionFakeIPAndRemoteLoopback(t *testing.T) {
	in := []AdvertisedEndpoint{
		{Addr: "home.ddns.example.com:42891", Kind: storage.EndpointKindManual, Manual: true},
		{Addr: "198.18.0.1:42891", Kind: storage.EndpointKindWAN},         // proxy Fake-IP -> dropped
		{Addr: "100.100.100.100:42891", Kind: storage.EndpointKindMesh},   // service IP -> dropped
		{Addr: "100.100.100.1:42891", Kind: storage.EndpointKindEasyTier}, // Fusion gateway sentinel -> dropped
		{Addr: "100.100.100.2:42891", Kind: storage.EndpointKindEasyTier}, // Fusion TUN sentinel -> dropped
		{Addr: "100.100.100.53:42891", Kind: storage.EndpointKindMesh},    // Fusion DNS sentinel -> dropped
		{Addr: "[fd4d:7947:6f00::1]:42891", Kind: storage.EndpointKindMesh},
		{Addr: "[fd4d:7947:6f00::2]:42891", Kind: storage.EndpointKindMesh},
		{Addr: "et.net:42891", Kind: storage.EndpointKindEasyTier},           // bare overlay zone -> dropped
		{Addr: "tail1234.ts.net:42891", Kind: storage.EndpointKindTailscale}, // bare tailnet zone -> dropped
		{Addr: "mygo.internal:42891", Kind: storage.EndpointKindEasyTier},    // bare mygo zone -> dropped
		{Addr: "127.0.0.1:42891", Kind: storage.EndpointKindLAN},             // loopback -> dropped when remote
		{Addr: "192.168.1.99:42891", Kind: storage.EndpointKindLAN},          // self collision -> dropped
		{Addr: "192.168.1.50:42891", Kind: storage.EndpointKindLAN},          // valid remote LAN -> kept
		{Addr: "mac-mini.et.net:42891", Kind: storage.EndpointKindEasyTier},
	}
	local := mustIPNet(t, "192.168.1.99/24")
	netaddr.RegisterInterfaceProvider(func() ([]netaddr.InterfaceSnapshot, error) {
		return []netaddr.InterfaceSnapshot{{Name: "en0", Flags: net.FlagUp | net.FlagBroadcast, HasHWAddr: true, Addrs: []net.IPNet{local}}}, nil
	})
	t.Cleanup(func() { netaddr.RegisterInterfaceProvider(nil) })
	got := FilterRemoteEndpoints(in, false)
	if len(got) != 3 {
		t.Fatalf("expected 3 surviving endpoints, got %+v", got)
	}
	if got[0].Addr != "home.ddns.example.com:42891" || got[0].Source != storage.EndpointSourcePeerManual {
		t.Fatalf("expected peer_manual Tier 2 first, got %+v", got[0])
	}
	if got[1].Addr != "192.168.1.50:42891" || got[2].Addr != "mac-mini.et.net:42891" {
		t.Fatalf("unexpected surviving auto endpoints: %+v", got)
	}
}

func TestPairingURIBudgetCapKeepsQRBelow367Bytes(t *testing.T) {
	pm := &pairingManager{}
	nid := identity.NewNodeID()
	fp := strings.Repeat("a", 64)
	eps := []AdvertisedEndpoint{
		{Addr: "very-long-custom-ddns-hostname-01.my-private-domain.example.com:42891", Kind: storage.EndpointKindManual, Manual: true},
		{Addr: "192.168.1.50:42891", Kind: storage.EndpointKindLAN},
		{Addr: "100.88.12.34:42891", Kind: storage.EndpointKindTailscale},
		{Addr: "10.126.126.2:42891", Kind: storage.EndpointKindEasyTier},
		{Addr: "mac-mini-living-room.local:42891", Kind: storage.EndpointKindMDNS},
		{Addr: "mac-mini-living-room.tailnet-abcde12345.ts.net:42891", Kind: storage.EndpointKindTailscale},
		{Addr: "mac-mini-living-room.et.net:42891", Kind: storage.EndpointKindEasyTier},
	}
	inv, err := pm.issue(nid, "e4a91c087b3d2f10", eps, fp, 5*time.Minute)
	if err != nil {
		t.Fatalf("issue: %v", err)
	}
	if inv.MyGoNodeID != "e4a91c087b3d2f10" || inv.MyGoNodeIDFormatted != "e4a9 1c08 7b3d 2f10" {
		t.Fatalf("unexpected pairing MyGoNodeID: %+v", inv)
	}
	if len(inv.URI) > maxPairingURIBytes {
		t.Fatalf("pairing URI length %d exceeded cap %d: %s", len(inv.URI), maxPairingURIBytes, inv.URI)
	}
	if len(inv.PeerEndpoints) != len(eps) {
		t.Fatalf("PeerEndpoints lost entries: got %d want %d", len(inv.PeerEndpoints), len(eps))
	}
	addrs, gotFP, gotCode, ok := ParsePairingURIAll(inv.URI)
	if !ok || gotFP != fp || gotCode != inv.Code || len(addrs) == 0 {
		t.Fatalf("ParsePairingURIAll failed: addrs=%v ok=%v", addrs, ok)
	}
}

func TestPingPeerTierPrecedenceAndCertMismatchDetection(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)

	idA, _ := LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	idB, _ := LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	idRogue, _ := LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())

	stA, _ := storage.Open(ctx, t.TempDir(), idA.NodeID, func() time.Time { return now })
	t.Cleanup(func() { _ = stA.Close() })
	stRogue, _ := storage.Open(ctx, t.TempDir(), idRogue.NodeID, func() time.Time { return now })
	t.Cleanup(func() { _ = stRogue.Close() })

	// Pair B on A.
	if err := stA.UpsertPairedPeer(ctx, storage.PairedPeer{
		NodeID: idB.NodeID, DisplayName: "Node-B", CertSHA256: idB.CertSHA256,
	}); err != nil {
		t.Fatal(err)
	}

	// Start fast Tier 3 server (0ms) and slower Tier 1 server (60ms) sharing Node A's identity!
	srvFast := NewServer(idA, "Node-A", stA, nil)
	if err := srvFast.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srvFast.Stop(context.Background()) })

	srvSlow := NewServer(idA, "Node-A", stA, nil)
	// Wrap /peer/v1/ping on srvSlow with a 60ms delay so Tier 3 always answers first!
	origHandler := srvSlow.mux
	srvSlow.mux = http.NewServeMux()
	srvSlow.mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(60 * time.Millisecond)
		origHandler.ServeHTTP(w, r)
	})
	if err := srvSlow.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srvSlow.Stop(context.Background()) })

	// Start rogue server with a DIFFERENT TLS certificate simulating a TUN/IP collision!
	srvRogue := NewServer(idRogue, "Rogue", stRogue, nil)
	if err := srvRogue.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srvRogue.Stop(context.Background()) })

	// Case 1: Tier 1 (slower 60ms) MUST beat Tier 3 (0ms), AND rogue cert is captured in CertMismatchAddrs!
	peerRec := storage.PairedPeer{
		NodeID:          idA.NodeID,
		CertSHA256:      idA.CertSHA256,
		ManualAddresses: []string{srvSlow.Addr()},
		RemoteEndpoints: []storage.PeerEndpoint{
			{Addr: srvFast.Addr(), Kind: storage.EndpointKindLAN, Source: storage.EndpointSourcePeerAuto},
			{Addr: srvRogue.Addr(), Kind: storage.EndpointKindLAN, Source: storage.EndpointSourcePeerAuto},
		},
	}
	info, err := PingPeerInfo(ctx, idB, peerRec)
	if err != nil {
		t.Fatalf("PingPeerInfo Tier 1 vs Tier 3: %v", err)
	}
	if info.MatchedAddr != srvSlow.Addr() {
		t.Fatalf("Tier 1 manual addr %s must beat faster Tier 3 %s, got %s", srvSlow.Addr(), srvFast.Addr(), info.MatchedAddr)
	}
	foundMismatch := false
	for _, m := range info.CertMismatchAddrs {
		if m == srvRogue.Addr() {
			foundMismatch = true
		}
	}
	if !foundMismatch {
		t.Fatalf("expected rogue addr %s in CertMismatchAddrs, got %v", srvRogue.Addr(), info.CertMismatchAddrs)
	}

	// Case 2: Tier 2 (peer_manual, 60ms) MUST beat Tier 3 (peer_auto, 0ms)!
	peerTier2 := storage.PairedPeer{
		NodeID:     idA.NodeID,
		CertSHA256: idA.CertSHA256,
		RemoteEndpoints: []storage.PeerEndpoint{
			{Addr: srvSlow.Addr(), Kind: storage.EndpointKindManual, Source: storage.EndpointSourcePeerManual},
			{Addr: srvFast.Addr(), Kind: storage.EndpointKindLAN, Source: storage.EndpointSourcePeerAuto},
		},
	}
	info2, err := PingPeerInfo(ctx, idB, peerTier2)
	if err != nil {
		t.Fatalf("PingPeerInfo Tier 2 vs Tier 3: %v", err)
	}
	if info2.MatchedAddr != srvSlow.Addr() {
		t.Fatalf("Tier 2 peer_manual %s must beat faster Tier 3 %s, got %s", srvSlow.Addr(), srvFast.Addr(), info2.MatchedAddr)
	}

	// Case 3: When Tier 1 is dead, falls back seamlessly to Tier 3!
	deadLn, _ := net.Listen("tcp", "127.0.0.1:0")
	deadAddr := deadLn.Addr().String()
	_ = deadLn.Close()
	peerFallback := storage.PairedPeer{
		NodeID:          idA.NodeID,
		CertSHA256:      idA.CertSHA256,
		ManualAddresses: []string{deadAddr},
		RemoteEndpoints: []storage.PeerEndpoint{
			{Addr: srvFast.Addr(), Kind: storage.EndpointKindLAN, Source: storage.EndpointSourcePeerAuto},
		},
	}
	info3, err := PingPeerInfo(ctx, idB, peerFallback)
	if err != nil {
		t.Fatalf("PingPeerInfo fallback: %v", err)
	}
	if info3.MatchedAddr != srvFast.Addr() {
		t.Fatalf("expected fallback to Tier 3 %s, got %s", srvFast.Addr(), info3.MatchedAddr)
	}
}
