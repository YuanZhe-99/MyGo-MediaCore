package peer

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-Helper/localipc"
	"github.com/YuanZhe-99/MyGo-MediaCore/config"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/YuanZhe-99/MyGo-Network/bridge"
	"github.com/YuanZhe-99/MyGo-Network/nodeid"
	"github.com/YuanZhe-99/MyGo-Network/peerdisc"
)

func startMockTCPSOCKS5(t *testing.T, targetByIP map[string]string) string {
	t.Helper()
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
			go func(conn net.Conn) {
				defer conn.Close()
				var hdr [2]byte
				if _, err := io.ReadFull(conn, hdr[:]); err != nil {
					return
				}
				methods := make([]byte, int(hdr[1]))
				if _, err := io.ReadFull(conn, methods); err != nil {
					return
				}
				_, _ = conn.Write([]byte{0x05, 0x00})
				var req [4]byte
				if _, err := io.ReadFull(conn, req[:]); err != nil {
					return
				}
				var dstHost string
				switch req[3] {
				case 0x01:
					var ip [4]byte
					if _, err := io.ReadFull(conn, ip[:]); err != nil {
						return
					}
					dstHost = net.IP(ip[:]).String()
				case 0x03:
					var l [1]byte
					if _, err := io.ReadFull(conn, l[:]); err != nil {
						return
					}
					dom := make([]byte, int(l[0]))
					if _, err := io.ReadFull(conn, dom); err != nil {
						return
					}
					dstHost = string(dom)
				default:
					return
				}
				var pbuf [2]byte
				if _, err := io.ReadFull(conn, pbuf[:]); err != nil {
					return
				}
				_ = binary.BigEndian.Uint16(pbuf[:])
				target := targetByIP[dstHost]
				if target == "" {
					_, _ = conn.Write([]byte{0x05, 0x05, 0x00, 0x01, 0, 0, 0, 0, 0, 0})
					return
				}
				up, err := (&net.Dialer{Timeout: 2 * time.Second}).Dial("tcp", target)
				if err != nil {
					_, _ = conn.Write([]byte{0x05, 0x05, 0x00, 0x01, 0, 0, 0, 0, 0, 0})
					return
				}
				defer up.Close()
				_, _ = conn.Write([]byte{0x05, 0x00, 0x00, 0x01, 127, 0, 0, 1, 0, 0})
				var wg sync.WaitGroup
				wg.Add(2)
				go func() { defer wg.Done(); _, _ = io.Copy(up, conn) }()
				go func() { defer wg.Done(); _, _ = io.Copy(conn, up) }()
				wg.Wait()
			}(c)
		}
	}()
	return ln.Addr().String()
}

func TestPeerDiscoverEndpointPublicSafeAndCertBound(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 25, 16, 0, 0, 0, time.UTC)

	id, err := LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	id.MyGoNodeID = "e4a91c087b3d2f10"
	st, err := storage.Open(ctx, t.TempDir(), id.NodeID, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	srv := NewServer(id, "Living Room PC", st, nil)
	if err := srv.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.Stop(context.Background()) })

	info, err := ProbeDiscover(ctx, nil, srv.Addr())
	if err != nil {
		t.Fatalf("ProbeDiscover: %v", err)
	}
	if info.ProtocolVersion != PeerProtocolVersion ||
		info.NodeID != id.NodeID ||
		info.MyGoNodeID != "e4a91c087b3d2f10" ||
		info.DisplayName != "Living Room PC" ||
		info.CertSHA256 != id.CertSHA256 ||
		info.Platform == "" {
		t.Fatalf("unexpected DiscoverInfo: %+v", info)
	}

	// Rate limiter must reject bursts beyond 120/min cleanly.
	srv.discoverRateMu.Lock()
	srv.discoverWindowAt = time.Now()
	srv.discoverWindowHits = 120
	srv.discoverRateMu.Unlock()
	if _, err := ProbeDiscover(ctx, nil, srv.Addr()); err == nil {
		t.Fatal("expected HTTP 429 error when discover rate limit exceeded")
	}
}

func TestChannel1AndChannel2NodeIDDiscoveryDeduplicationAndLiveSweep(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	newPeerNode := func(name, mygoHex string) (Identity, *Server) {
		id, err := LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
		if err != nil {
			t.Fatal(err)
		}
		id.MyGoNodeID = mygoHex
		// Only the public TLS discovery handler is used. It must be store-independent.
		srv := NewServer(id, name, nil, nil)
		if err := srv.Start("127.0.0.1:0"); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = srv.Stop(context.Background()) })
		return id, srv
	}

	localID, srvLocal := newPeerNode("Local Host", "1111222233334444")
	idSvc, srvSvc := newPeerNode("Studio Tailscale", "aaaa1111bbbb2222")
	idFallback, srvFallback := newPeerNode("Office Direct", "cccc3333dddd4444")
	idCh2, srvCh2 := newPeerNode("NAS Box", "eeee5555ffff6666")

	// SOCKS5 proxy for Channel 2 standalone EasyTier routing 10.144.9.20 -> srvCh2.
	ch2Socks := startMockTCPSOCKS5(t, map[string]string{
		"10.144.9.20": srvCh2.Addr(),
	})

	// Mock bridge SOCKS5 redirects virtual overlay IPs to srvSvc / srvFallback.
	hubID, _ := nodeid.Parse(localID.MyGoNodeID)
	svcNodeID, _ := nodeid.Parse(idSvc.MyGoNodeID)
	ch1Socks := startMockTCPSOCKS5(t, map[string]string{
		"100.88.1.20": srvSvc.Addr(),
		"10.126.1.30": srvFallback.Addr(),
	})
	handler := newMockBridgeHandler(bridge.Status{
		Protocol:   bridge.Protocol,
		NodeID:     hubID,
		Dataplane:  bridge.DataplaneUserspaceSOCKS5,
		Socks5Addr: ch1Socks,
		Networks: []bridge.NetworkStatus{
			{ID: "ts-1", Kind: "tailscale", Name: "tailnet", Connected: true, SelfIPv4: "100.88.1.10"},
			{ID: "et-1", Kind: "easytier", Name: "office", Connected: true, SelfIPv4: "10.126.1.10"},
		},
	}, []bridge.PeerRecord{
		{
			// Channel 1 peer WITH ServiceRegistration
			NodeID:      svcNodeID,
			DisplayName: "Studio Tailscale",
			IPv4s:       []string{"100.88.1.20"},
			NetworkIDs:  []string{"ts-1"},
			Services: []bridge.ServiceRegistration{{
				AppID:   "org.example.host",
				Service: "media-peer",
				Port:    srvSvc.Port(),
				Protos:  []string{"tcp"},
				Meta: map[string]string{
					"mygo_node_id": idSvc.MyGoNodeID,
					"node_id":      string(idSvc.NodeID),
					"display_name": "Studio Tailscale",
					"platform":     "darwin/arm64",
					"cert_fp":      idSvc.CertSHA256[:16],
				},
			}},
		},
		{
			// Channel 1 peer WITHOUT ServiceRegistration: advertises dynamic port via FormatMeshHostname!
			DisplayName: "office-box",
			Hostname:    peerdisc.FormatMeshHostname("media-peer", idFallback.MyGoNodeID, srvFallback.Port()),
			IPv4s:       []string{"10.126.1.30"},
			NetworkIDs:  []string{"et-1"},
		},
	})
	handler.socksTargets = map[string]string{
		"100.88.1.20": srvSvc.Addr(),
		"10.126.1.30": srvFallback.Addr(),
	}
	bsrv := bridge.NewServer(handler, localipc.Permissions{})
	bcli := bridge.NewClient(func(dctx context.Context) (net.Conn, error) {
		c1, c2 := net.Pipe()
		go bsrv.ServeConn(ctx, c2, bridge.Caller{TrustedAndroid: true})
		return c1, nil
	})
	_ = ch1Socks

	// Zero DiscoverPort fallback: prove dynamic ports work end-to-end across Channel 1 & Channel 2!
	ch2Hostname := peerdisc.FormatMeshHostname("media-peer", idCh2.MyGoNodeID, srvCh2.Port())
	routeReady := make(chan struct{})
	published := sync.OnceFunc(func() { close(routeReady) })
	nm := NewNetworkManager(NetworkConfig{
		OnStandalonePeers: func(ids []string) {
			if slices.Contains(ids, idCh2.MyGoNodeID) {
				published()
			}
		},
		AppID:           "org.example.host",
		AppName:         "Media Host",
		ServiceName:     "media-peer",
		UseAppAssistant: true,
		LocalNodeID:     localID.NodeID,
		LocalMyGoNodeID: localID.MyGoNodeID,
		DisplayName:     "Local Host",
		CertSHA256:      localID.CertSHA256,
		LocalPortFunc:   srvLocal.Port,
		BridgeClient:    bcli,
		standaloneFactory: func(_ context.Context, _ config.EasyTierProfile, _ string, _ uint16, _ func()) standaloneProcess {
			return &fakeStandaloneProc{snap: standaloneSnapshot{
				State:       "running",
				VirtualIPv4: "10.144.9.10",
				Socks5Addr:  ch2Socks,
				PeerCount:   1,
				Peers:       []standalonePeerInfo{{Hostname: ch2Hostname, IPv4: "10.144.9.20"}},
			}}
		},
	})
	nm.SetProfiles([]config.EasyTierProfile{{ID: "p-ch2", Name: "studio-mesh", Enabled: true}})
	nm.Start(ctx)
	t.Cleanup(nm.Close)

	// 1. Verify richer ServiceRegistration Meta fields & live SetDisplayName refresh!
	waitUntil(t, 3*time.Second, func() bool {
		handler.mu.Lock()
		defer handler.mu.Unlock()
		for _, r := range handler.services {
			if r.Meta["node_id"] == string(localID.NodeID) &&
				r.Meta["mygo_node_id"] == localID.MyGoNodeID &&
				r.Meta["display_name"] == "Local Host" &&
				r.Meta["platform"] != "" &&
				r.Meta["cert_fp"] == localID.CertSHA256[:16] &&
				r.Meta["cert_sha256"] == localID.CertSHA256 {
				return true
			}
		}
		return false
	})
	nm.SetDisplayName("Renamed Host")
	waitUntil(t, 3*time.Second, func() bool {
		handler.mu.Lock()
		defer handler.mu.Unlock()
		for _, r := range handler.services {
			if r.Meta["display_name"] == "Renamed Host" {
				return true
			}
		}
		return false
	})

	// The process can report running before its first route generation is published.
	select {
	case <-routeReady:
	case <-time.After(3 * time.Second):
		t.Fatal("missing standalone route publication")
	}
	// 2. Passive zero-polling DiscoveredPeers & DiscoveredByNetwork immediately discover all 3 dynamic-port peers!
	waitUntil(t, 3*time.Second, func() bool {
		st := nm.Status()
		return st.Assistant.Connected && len(st.EasyTierProfiles) == 1 && st.EasyTierProfiles[0].State == "running"
	})
	passive := nm.DiscoveredPeers()
	if len(passive) != 3 {
		t.Fatalf("expected 3 passive discovered peers across Ch1/Ch2, got %+v", passive)
	}
	byNet := nm.Status().DiscoveredByNetwork
	if len(byNet["ts-1"]) != 1 || len(byNet["et-1"]) != 1 || len(byNet["p-ch2"]) != 1 {
		t.Fatalf("expected per-network DiscoveredByNetwork entries for ts-1, et-1, p-ch2; got %+v", byNet)
	}

	// 3. On-demand RefreshDiscovery probes unverified Channel 1 & Channel 2 peers over SOCKS5 & verifies CertSHA256!
	refreshed := nm.RefreshDiscovery(ctx)
	var gotSvc, gotFallback, gotCh2 bool
	for _, dp := range refreshed {
		switch dp.MyGoNodeID {
		case idSvc.MyGoNodeID:
			if dp.Source == DiscoverySourceAssistant && dp.NetworkName == "EasyTier MyGo · Tailscale" && dp.PeerAddr != "" {
				gotSvc = true
			}
		case idFallback.MyGoNodeID:
			if dp.Source == DiscoverySourceAssistant && dp.NetworkName == "EasyTier MyGo · EasyTier" && dp.CertSHA256 == idFallback.CertSHA256 {
				gotFallback = true
			}
		case idCh2.MyGoNodeID:
			if dp.Source == DiscoverySourceEasyTier && dp.NetworkName == "studio-mesh" && dp.CertSHA256 == idCh2.CertSHA256 {
				gotCh2 = true
			}
		}
	}
	if !gotSvc || !gotFallback || !gotCh2 {
		t.Fatalf("RefreshDiscovery missing verified peers (svc=%v fallback=%v ch2=%v): %+v", gotSvc, gotFallback, gotCh2, refreshed)
	}

	// 4. Clear peerdisc cache and prove ResolveTargetAddrs with fallbackPort=0 resolves Channel 2 peer's dynamic port!
	nm.disc.InvalidateCache()
	targetCh2, _ := nodeid.Parse(idCh2.MyGoNodeID)
	resolved := nm.ResolveTargetAddrs(ctx, targetCh2, 0)
	if len(resolved) == 0 {
		t.Fatalf("expected dynamic-port ResolveTargetAddrs(fallbackPort=0) to resolve Channel 2 peer %s, got empty", idCh2.MyGoNodeID)
	}

	// 4. Verify MergeDiscoveredPeers deduplicates LAN + Assistant + EasyTier and excludes self.
	merged := MergeDiscoveredPeers(localID.NodeID, localID.MyGoNodeID,
		[]DiscoveredPeer{
			{NodeID: localID.NodeID, MyGoNodeID: localID.MyGoNodeID, PeerAddr: "192.168.1.1:42891", Source: DiscoverySourceLAN},
			{NodeID: idSvc.NodeID, MyGoNodeID: idSvc.MyGoNodeID, DisplayName: "Studio LAN", PeerAddr: "192.168.1.20:42891", CertSHA256: idSvc.CertSHA256, Source: DiscoverySourceLAN},
		},
		nm.DiscoveredPeers(),
	)
	seenSvc := 0
	for _, dp := range merged {
		if dp.NodeID == localID.NodeID || dp.MyGoNodeID == localID.MyGoNodeID {
			t.Fatalf("self leaked into MergeDiscoveredPeers: %+v", dp)
		}
		if dp.MyGoNodeID == idSvc.MyGoNodeID {
			seenSvc++
			if dp.Source != DiscoverySourceLAN || dp.PeerAddr != "192.168.1.20:42891" {
				t.Fatalf("expected LAN to win deduplication for idSvc, got %+v", dp)
			}
		}
	}
	if seenSvc != 1 {
		t.Fatalf("expected idSvc deduplicated to 1 entry, got %d (all=%+v)", seenSvc, merged)
	}
}
