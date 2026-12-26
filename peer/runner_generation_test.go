package peer

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/config"
	"github.com/YuanZhe-99/MyGo-Network/nodeid"
	"github.com/YuanZhe-99/MyGo-Network/peerdisc"
)

// TestRunnerFailureRetiresRoutes checks a runtime crash, delayed recovery and disable during backoff.
func TestRunnerFailureRetiresRoutes(t *testing.T) {
	var starts, stops atomic.Int32
	type process struct {
		p      *fakeStandaloneProc
		update func()
	}
	created := make(chan process, 4)
	factory := func(_ context.Context, _ config.EasyTierProfile, _ string, _ uint16, update func()) standaloneProcess {
		starts.Add(1)
		p := &fakeStandaloneProc{snap: standaloneSnapshot{State: "running", VirtualIPv4: net.IPv4(10, 3, 1, 2).String(), Socks5Addr: "127.0.0.1:1234", Peers: []standalonePeerInfo{{Hostname: peerdisc.FormatMeshHostname("media", nodeid.NodeID{12}.Hex(), 443), IPv4: net.IPv4(10, 3, 1, 3).String()}}}}
		created <- process{p, update}
		return &countingStandaloneProc{fakeStandaloneProc: p, onStop: func() { stops.Add(1) }}
	}
	m := NewNetworkManager(NetworkConfig{ServiceName: "media", LocalPortFunc: func() uint16 { return 443 }, standaloneFactory: factory})
	m.SetProfiles([]config.EasyTierProfile{{ID: "one", Name: "one", Enabled: true}})
	m.Start(t.Context())
	defer m.Close()
	for i := int32(1); i <= 2; i++ {
		var current process
		select {
		case current = <-created:
		case <-time.After(3 * time.Second):
			t.Fatal("no replacement runner")
		}
		waitUntil(t, time.Second, func() bool { return len(m.StandaloneAdvertisedEndpoints("443")) == 1 })
		generation := m.RouteContext()
		current.p.mu.Lock()
		current.p.snap = standaloneSnapshot{State: "error"}
		current.p.mu.Unlock()
		current.update()
		waitUntil(t, time.Second, func() bool { return stops.Load() == i && len(m.StandaloneAdvertisedEndpoints("443")) == 0 })
		if generation.Err() == nil {
			t.Error("old route survived runner failure")
		}
	}
	m.SetProfiles(nil)
	for range 10 {
		m.Reconcile()
	}
	if starts.Load() != 2 || stops.Load() != 2 {
		t.Fatal("unexpected restart after disable")
	}
}

// TestPassiveDesktopObservation checks that a ready listener sleeps through multiple poll periods.
func TestPassiveDesktopObservation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		p := &realEasyTierProcess{snap: standaloneSnapshot{State: "running", PeerCount: 2}}
		p.setPassive(true)
		done := make(chan struct{})
		go func() { defer close(done); p.pollLoop(ctx) }()
		synctest.Wait()
		time.Sleep(time.Minute)
		synctest.Wait()
		if got := p.Snapshot(); got.State != "running" || got.PeerCount != 2 {
			t.Fatal("passive listener was polled")
		}
		p.setPassive(false)
		synctest.Wait()
		// This fixture has no CLI. A resumed sample immediately drops readiness.
		if got := p.Snapshot(); got.State != "starting" {
			t.Fatal("foreground did not resume observation", got.State)
		}
		cancel()
		<-done
	})
}

// TestNativeReadinessExpires ensures empty native snapshots cannot keep a dead proxy advertised.
func TestNativeReadinessExpires(t *testing.T) {
	for _, reply := range []string{"", `{"running":false}`, `{"running":true}`} {
		synctest.Test(t, func(t *testing.T) {
			lib := newMockEasyTierFFILib()
			lib.runningDocs["instance"] = ""
			lib.collectJSON["instance"] = reply
			p := &ffiEasyTierProcess{lib: lib, reg: newFFIInstanceRegistry(), instanceName: "instance", pollInterval: time.Second, snap: standaloneSnapshot{State: "running", VirtualIPv4: "10.1.1.2", Socks5Addr: "127.0.0.1:1234"}}
			done := make(chan struct{})
			go func() { defer close(done); p.pollLoop(t.Context()) }()
			synctest.Wait()
			time.Sleep(4 * time.Second)
			synctest.Wait()
			select {
			case <-done:
			default:
				t.Fatal("stale native polling did not stop")
			}
			if snap := p.Snapshot(); snap.State != "error" || snap.VirtualIPv4 != "" || snap.Socks5Addr != "" {
				t.Fatal("stale readiness published")
			}
		})
	}
}
