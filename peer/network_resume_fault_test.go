package peer

import (
	"context"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/config"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/YuanZhe-99/MyGo-Network/bridge"
	"github.com/YuanZhe-99/MyGo-Network/netkey"
	"github.com/YuanZhe-99/MyGo-Network/peerdisc"
)

// TestResumeWhenOnlyRemoteRouteAppears separates recovery capability from its host trigger.
func TestResumeWhenOnlyRemoteRouteAppears(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	client := newStreamNode(t, ctx, "client", net.IPv4(10, 0, 0, 1).String())
	server := newStreamNode(t, ctx, "server", net.IPv4(10, 0, 0, 2).String())
	if server.db.UpsertPairedPeer(ctx, storage.PairedPeer{NodeID: client.id.NodeID, CertSHA256: client.id.CertSHA256}) != nil {
		t.Fatal("seed pairing")
	}
	_, local := scopedStreamProxy(t, ctx, server, server)
	proc := &fakeStandaloneProc{snap: standaloneSnapshot{State: "running", VirtualIPv4: client.ip, Socks5Addr: local}}
	changes := make(chan func(), 1)
	updates := make(chan struct{}, 1)
	remote := make(chan []string, 1)
	fg := false
	m := NewNetworkManager(NetworkConfig{
		ServiceName: "media", LocalMyGoNodeID: client.id.MyGoNodeID, InitialForeground: &fg, BackgroundPolicy: bridge.BackgroundSuspend,
		OnStandaloneUpdate: func([]AdvertisedEndpoint) { signalNetwork(updates) },
		OnStandalonePeers:  func(ids []string) { remote <- ids },
		standaloneFactory: func(_ context.Context, _ config.EasyTierProfile, _ string, _ uint16, changed func()) standaloneProcess {
			select {
			case changes <- changed:
			case <-ctx.Done():
			}
			return proc
		},
	})
	scope := netkey.EasyTierKey(t.Name(), "").PublicID()
	m.SetProfiles([]config.EasyTierProfile{{ID: "local", Name: t.Name(), PublicNetID: scope, Enabled: true}})
	m.Start(ctx)
	defer m.Close()
	m.SetForeground(true)
	var changed func()
	select {
	case changed = <-changes:
	case <-ctx.Done():
		t.Fatal("resume did not start the runner")
	}
	waitUntil(t, 3*time.Second, func() bool { return m.Status().EasyTierProfiles[0].State == "running" })
	// Drain the initial local snapshot before introducing a remote-only change.
	select {
	case <-updates:
	case <-ctx.Done():
		t.Fatal("missing initial standalone snapshot")
	}
	rec := storage.PairedPeer{NodeID: server.id.NodeID, MyGoNodeID: server.id.MyGoNodeID, CertSHA256: server.id.CertSHA256}
	request := WithPeerEndpoint(ctx, m, storage.PeerEndpoint{})
	if _, err := PingPeerInfo(request, client.id, rec); err == nil {
		t.Fatal("peer reachable before first route")
	}
	stale := m.RouteContext()
	proc.mu.Lock()
	proc.snap.Peers = []standalonePeerInfo{{Hostname: peerdisc.FormatMeshHostname("media", server.id.MyGoNodeID, server.srv.Port()), IPv4: server.ip}}
	proc.mu.Unlock()
	changed()
	select {
	case <-stale.Done():
	case <-ctx.Done():
		t.Fatal("new remote path did not retire the failed route")
	}
	// Observe the trigger before an explicit request can cause any further events.
	select {
	case ids := <-remote:
		if !slices.Equal(ids, []string{server.id.MyGoNodeID}) {
			t.Fatal("wrong recovery target")
		}
	case <-updates:
		t.Fatal("remote change republished local endpoints")
	case <-time.After(2 * time.Second):
		t.Error("remote route became available without notifying the host to retry")
	}
	info, err := PingPeerInfo(request, client.id, rec)
	if err != nil || !info.OK || !info.Recovered || info.MatchedEndpoint.NetworkID != scope {
		t.Fatal("fresh route did not recover a pinned request without address history")
	}
}

// ownsOverlayRegistration checks only the specified manager, preserving unrelated registrations.
func ownsOverlayRegistration(m *NetworkManager) bool {
	overlayRoutersMu.RLock()
	defer overlayRoutersMu.RUnlock()
	return slices.Contains(overlayRouters, m)
}

// TestManagerCloseAtRegistration checks both sides of the global matcher lifetime.
func TestManagerCloseAtRegistration(t *testing.T) {
	for _, phase := range []string{"before", "after"} {
		t.Run(phase, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			parent, stop := context.WithCancel(ctx)
			defer stop()
			entered, resume := make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(resume) })
			barrier := sync.OnceFunc(func() {
				close(entered)
				select {
				case <-resume:
				case <-ctx.Done():
				}
			})
			cfg := NetworkConfig{}
			if phase == "before" {
				cfg.DisplayNameFunc = func() string { barrier(); return "" }
			} else {
				cfg.Now = func() time.Time { barrier(); return time.Now() }
			}
			m := NewNetworkManager(cfg)
			defer m.Close()
			defer release()
			started := make(chan struct{})
			go func() { m.Start(parent); close(started) }()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("start missed registration barrier")
			}
			if ownsOverlayRegistration(m) != (phase == "after") {
				t.Fatal("unexpected matcher ownership at barrier")
			}
			if phase == "before" {
				m.Close()
			} else {
				stop()
			}
			release()
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal("start did not return")
			}
			select {
			case <-m.closedDone:
			case <-ctx.Done():
				t.Fatal("manager cleanup did not finish")
			}
			m.Start(ctx)
			if ownsOverlayRegistration(m) || m.RouteContext().Err() == nil || m.allowActive() {
				t.Fatal("closed manager retained admission or global matcher")
			}
		})
	}
}

// TestLeaseDuringManagerStart verifies actual bridge references across pre-registration and close.
func TestLeaseDuringManagerStart(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	entered, resume := make(chan struct{}), make(chan struct{})
	fg := false
	m := NewNetworkManager(NetworkConfig{InitialForeground: &fg, BackgroundPolicy: bridge.BackgroundSuspend, DisplayNameFunc: func() string {
		close(entered)
		select {
		case <-resume:
		case <-ctx.Done():
		}
		return ""
	}})
	defer m.Close()
	started := make(chan struct{})
	go func() { m.Start(ctx); close(started) }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("start missed service lookup")
	}
	finish := m.AcquireTransferLease("transfer")
	defer finish()
	close(resume)
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("start stalled")
	}
	m.mu.RLock()
	mgr := m.mgr
	m.mu.RUnlock()
	if mgr == nil || mgr.Snapshot().ActiveLeases != 1 || !m.allowActive() || !ownsOverlayRegistration(m) {
		t.Fatal("startup lost the first transfer")
	}
	m.Close()
	finish()
	finish()
	if mgr.Snapshot().ActiveLeases != 0 || ownsOverlayRegistration(m) || m.allowActive() {
		t.Fatal("late release retained network ownership")
	}
}
