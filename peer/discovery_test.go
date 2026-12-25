package peer

import (
	"context"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/YuanZhe-99/MyGo-Network/bridge"
	"github.com/YuanZhe-99/MyGo-Network/landisc"
	"github.com/YuanZhe-99/MyGo-Network/netaddr"
	"github.com/YuanZhe-99/MyGo-Network/nodeid"
)

func allocateLoopbackUDPAddr(t *testing.T) string {
	t.Helper()
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	addr := conn.LocalAddr().String()
	_ = conn.Close()
	return addr
}

func TestLandiscMDNSDynamicPortDiscoveryResolveAndIdleSuspend(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	now := time.Date(2026, 12, 25, 17, 0, 0, 0, time.UTC)

	idA, err := LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	idA.MyGoNodeID = "1111aaaa2222bbbb"
	idB, err := LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	idB.MyGoNodeID = "3333cccc4444dddd"

	stB, err := storage.Open(ctx, t.TempDir(), idB.NodeID, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stB.Close() })
	srvB := NewServer(idB, "Living Room NAS", stB, nil)
	if err := srvB.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srvB.Stop(context.Background()) })

	mcastAddr := allocateLoopbackUDPAddr(t)
	loopSnaps := func() ([]netaddr.InterfaceSnapshot, error) {
		return []netaddr.InterfaceSnapshot{{
			Name:  "lo0",
			Flags: net.FlagUp | net.FlagLoopback,
			Addrs: []net.IPNet{{IP: net.IPv4(127, 0, 0, 1), Mask: net.CIDRMask(8, 32)}},
		}}, nil
	}

	// Node B advertises its OS-allocated dynamic TCP port over _mygo._tcp.local. (zero fixed ports!).
	discB := NewDiscoveryWithConfig(idB, "Living Room NAS", "media-peer", "org.example.mediacore", srvB.Addr, &landisc.Config{
		MulticastAddr:      mcastAddr,
		AllowLoopback:      true,
		InterfaceSnapshots: loopSnaps,
		QueryWindow:        150 * time.Millisecond,
	})
	t.Cleanup(discB.Close)
	if err := discB.Start(ctx); err != nil {
		t.Fatalf("discB.Start: %v", err)
	}
	if !discB.LANService().IsAdvertising() {
		t.Fatal("expected discB mDNS responder active")
	}

	// Node A has UseAppAssistant=false and zero EasyTier profiles — pure Channel 3 LAN mDNS only!
	discA := NewDiscoveryWithConfig(idA, "Laptop", "media-peer", "org.example.mediacore", func() string { return "" }, &landisc.Config{
		MulticastAddr:      mcastAddr,
		AllowLoopback:      true,
		InterfaceSnapshots: loopSnaps,
		QueryWindow:        200 * time.Millisecond,
	})
	t.Cleanup(discA.Close)

	nmA := NewNetworkManager(NetworkConfig{
		AppID:            "org.example.mediacore",
		AppName:          "Media Core",
		ServiceName:      "media-peer",
		UseAppAssistant:  false,
		BackgroundPolicy: bridge.BackgroundSuspend,
		IdleGrace:        40 * time.Millisecond,
		LocalNodeID:      idA.NodeID,
		LocalMyGoNodeID:  idA.MyGoNodeID,
		LANService:       discA.LANService(),
	})
	nmA.Start(ctx)
	t.Cleanup(nmA.Close)

	// 1. On-demand RefreshDiscovery discovers Node B with exact dynamic port, CertSHA256, and NodeID!
	wantAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(int(srvB.Port())))
	found := nmA.RefreshDiscovery(ctx)
	var gotB *DiscoveredPeer
	for i := range found {
		if found[i].MyGoNodeID == idB.MyGoNodeID {
			gotB = &found[i]
			break
		}
	}
	if gotB == nil {
		t.Fatalf("expected Channel 3 LAN mDNS to discover Node B (%s), got %+v", idB.MyGoNodeID, found)
	}
	if gotB.Source != DiscoverySourceLAN || gotB.NetworkName != "LAN" || gotB.PeerAddr != wantAddr ||
		gotB.NodeID != idB.NodeID || gotB.CertSHA256 != idB.CertSHA256 || gotB.DisplayName != "Living Room NAS" {
		t.Fatalf("unexpected LAN discovered peer: %+v (want addr %q)", *gotB, wantAddr)
	}
	if byNet := nmA.Status().DiscoveredByNetwork; len(byNet["lan"]) != 1 {
		t.Fatalf("expected DiscoveredByNetwork[lan] to contain Node B, got %+v", byNet)
	}

	// 2. Clear cache and prove ResolveTargetAddrs(fallbackPort=0) resolves 4x4 NodeID purely over LAN mDNS!
	nmA.disc.InvalidateCache()
	targetBID, _ := nodeid.Parse(idB.MyGoNodeID)
	addrs := nmA.ResolveTargetAddrs(ctx, targetBID, 0)
	if len(addrs) == 0 || addrs[0] != wantAddr {
		t.Fatalf("ResolveTargetAddrs over pure LAN mDNS = %v, want [%s]", addrs, wantAddr)
	}

	// 3. BackgroundSuspend tears down mDNS responder on idle suspend and resumes on SetForeground(true)!
	nmB := NewNetworkManager(NetworkConfig{
		AppID:            "org.example.mediacore",
		AppName:          "Media Core",
		ServiceName:      "media-peer",
		UseAppAssistant:  false,
		BackgroundPolicy: bridge.BackgroundSuspend,
		IdleGrace:        40 * time.Millisecond,
		LocalNodeID:      idB.NodeID,
		LocalMyGoNodeID:  idB.MyGoNodeID,
		LANService:       discB.LANService(),
	})
	nmB.Start(ctx)
	t.Cleanup(nmB.Close)

	nmB.SetForeground(false)
	waitUntil(t, 2*time.Second, func() bool {
		return nmB.Status().Suspended && !discB.LANService().IsAdvertising()
	})
	nmB.SetForeground(true)
	waitUntil(t, 2*time.Second, func() bool {
		return !nmB.Status().Suspended && discB.LANService().IsAdvertising()
	})
}
