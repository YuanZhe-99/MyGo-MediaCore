package peer

import (
	"bufio"
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/YuanZhe-99/MyGo-Network/nodeid"
)

// TestExplicitScopeBeatsRecentRoute keeps a prior authenticated path from redirecting a selected network.
func TestExplicitScopeBeatsRecentRoute(t *testing.T) {
	var m NetworkManager
	m.started, m.foreground = true, true
	m.routeCtx, m.revoke = context.WithCancel(t.Context())
	defer m.revoke()
	a := storage.PeerEndpoint{Addr: net.JoinHostPort(net.IPv4(10, 1, 2, 3).String(), "443"), NetworkID: "a", Source: storage.EndpointSourcePeerAuto}
	b := a
	b.NetworkID = "b"
	rec := storage.PairedPeer{MyGoNodeID: nodeid.NodeID{1}.Hex(), CertSHA256: strings.Repeat("a", 64), RemoteEndpoints: []storage.PeerEndpoint{a, b}}
	m.rememberRoute(newRecoveryKey(m.routeCtx, rec.MyGoNodeID, rec.CertSHA256), a)
	seen := make(chan string, 2)
	tr := &http.Transport{DialTLSContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		seen <- ctx.Value(peerRouteKey{}).(peerRoute).endpoint.NetworkID
		client, server := net.Pipe()
		go func() {
			defer server.Close()
			if _, err := http.ReadRequest(bufio.NewReader(server)); err == nil {
				_, _ = io.WriteString(server, "HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
			}
		}()
		return client, nil
	}}
	cli := pairedClient(&http.Client{Transport: tr, Timeout: 3 * time.Second}, rec, &m)
	defer cli.CloseIdleConnections()
	req, _ := http.NewRequestWithContext(WithPeerEndpoint(t.Context(), &m, b), http.MethodGet, "https://"+a.Addr, nil)
	resp, err := cli.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if got := <-seen; got != "b" {
		t.Fatalf("selected b, dialed %q", got)
	}
}

// TestRouteRecoveryAmbiguousWrite drops a submitted POST before headers and forbids recovery.
func TestRouteRecoveryAmbiguousWrite(t *testing.T) {
	var m NetworkManager
	m.started, m.foreground = true, true
	m.routeCtx, m.revoke = context.WithCancel(t.Context())
	defer m.revoke()
	rec := storage.PairedPeer{MyGoNodeID: nodeid.NodeID{1}.Hex(), CertSHA256: strings.Repeat("a", 64), ManualAddresses: []string{"first.invalid:443", "second.invalid:443"}}
	var dials atomic.Int32
	read := make(chan string, 2)
	tr := &http.Transport{DialTLSContext: func(context.Context, string, string) (net.Conn, error) {
		dials.Add(1)
		client, server := net.Pipe()
		go func() {
			defer server.Close()
			req, err := http.ReadRequest(bufio.NewReader(server))
			if err != nil {
				read <- ""
				return
			}
			defer req.Body.Close()
			body, _ := io.ReadAll(req.Body)
			read <- string(body)
		}()
		return client, nil
	}}
	cli := pairedClient(&http.Client{Transport: tr, Timeout: 3 * time.Second}, rec, &m)
	defer cli.CloseIdleConnections()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "https://first.invalid:443/", strings.NewReader("payload"))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := cli.Do(req)
	if resp != nil {
		resp.Body.Close()
	}
	if err == nil || dials.Load() != 1 {
		t.Fatal("ambiguous request was replayed")
	}
	select {
	case body := <-read:
		if body != "payload" {
			t.Fatal("request was not submitted")
		}
	default:
		t.Fatal("missing submission")
	}
	m.recovery.mu.Lock()
	defer m.recovery.mu.Unlock()
	if len(m.recovery.entries) != 0 {
		t.Fatal("ambiguous write initiated recovery")
	}
}

// TestRouteRecoveryWaiters checks cancellation, per-caller exclusions and detached results.
func TestRouteRecoveryWaiters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var m NetworkManager
		gen, revoke := context.WithCancel(t.Context())
		defer revoke()
		key := recoveryKey{gen, nodeid.NodeID{1}, strings.Repeat("a", 64)}
		a := storage.PeerEndpoint{Addr: "example.invalid:443", NetworkID: "a"}
		b := a
		b.NetworkID = "b"
		var calls atomic.Int32
		release := make(chan struct{})
		lookup := func(ctx context.Context, failed []storage.PeerEndpoint) []storage.PeerEndpoint {
			calls.Add(1)
			select {
			case <-ctx.Done():
				return nil
			case <-release:
			}
			return []storage.PeerEndpoint{a, b}
		}
		first, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan []storage.PeerEndpoint, 2)
		go func() { done <- m.recoverPaths(first, key, nil, lookup) }()
		synctest.Wait()
		go func() { done <- m.recoverPaths(t.Context(), key, []storage.PeerEndpoint{a}, lookup) }()
		synctest.Wait()
		cancel()
		if got := <-done; len(got) != 0 {
			t.Fatal("canceled waiter received paths")
		}
		close(release)
		got := <-done
		if len(got) != 1 || got[0] != b || calls.Load() != 1 {
			t.Fatal("lookup was duplicated or lost scope")
		}
		got[0] = a
		got = m.recoverPaths(t.Context(), key, []storage.PeerEndpoint{a}, lookup)
		if len(got) != 1 || got[0] != b || calls.Load() != 1 {
			t.Fatal("shared result was mutated")
		}
	})
}

// TestRouteRecoveryBackoff checks independent device, pin and network lifetimes.
func TestRouteRecoveryBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var m NetworkManager
		gen, revoke := context.WithCancel(t.Context())
		defer revoke()
		key := recoveryKey{gen, nodeid.NodeID{1}, strings.Repeat("b", 64)}
		var calls atomic.Int32
		lookup := func(context.Context, []storage.PeerEndpoint) []storage.PeerEndpoint { calls.Add(1); return nil }
		run := func(k recoveryKey) { m.recoverPaths(t.Context(), k, nil, lookup) }
		run(key)
		run(key)
		time.Sleep(5 * time.Second)
		run(key)
		time.Sleep(5 * time.Second)
		run(key)
		if calls.Load() != 2 {
			t.Fatal("missing exponential backoff")
		}
		other := key
		other.pin = strings.Repeat("c", 64)
		run(other)
		other = key
		other.device = nodeid.NodeID{2}
		run(other)
		revoke()
		run(key)
		key.generation = t.Context()
		run(key)
		if calls.Load() != 5 {
			t.Fatal("recovery crossed a device, pin or route boundary")
		}
	})
}

// TestRouteRecoveryPreference keeps both manual tiers ahead of a verified automatic route.
func TestRouteRecoveryPreference(t *testing.T) {
	var m NetworkManager
	key := recoveryKey{t.Context(), nodeid.NodeID{1}, strings.Repeat("a", 64)}
	paths := []storage.PeerEndpoint{
		{Addr: "manual.invalid:443", Source: storage.EndpointSourceLocalManual},
		{Addr: "shared.invalid:443", Source: storage.EndpointSourcePeerManual},
		{Addr: "auto.invalid:443", Source: storage.EndpointSourcePeerAuto},
		{Addr: "192.0.2.1:443", NetworkID: "one", Source: storage.EndpointSourcePeerAuto},
	}
	m.rememberRoute(key, paths[3])
	got := preferPath(paths, m.recentRoute(key, paths))
	if got[0] != paths[0] || got[1] != paths[1] || got[2] != paths[3] {
		t.Fatal("automatic route displaced a manual address or was not reused")
	}
	if m.recentRoute(key, paths[:3]).Addr != "" {
		t.Fatal("removed route reintroduced")
	}
	key.pin = strings.Repeat("b", 64)
	if m.recentRoute(key, paths).Addr != "" {
		t.Fatal("route crossed a pairing boundary")
	}
}

// TestRouteRecoveryAcrossClients checks that discovery alone cannot promote a new authority.
func TestRouteRecoveryAcrossClients(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var m NetworkManager
		m.started, m.foreground = true, true
		m.routeCtx, m.revoke = context.WithCancel(t.Context())
		defer func() { m.revoke() }()
		device := nodeid.NodeID{1}
		pin := strings.Repeat("ab", 32)
		key := newRecoveryKey(m.routeCtx, device.Hex(), pin)
		old := []storage.PeerEndpoint{{Addr: "old.invalid:443", Source: storage.EndpointSourcePeerAuto}}
		fresh := storage.PeerEndpoint{Addr: "192.0.2.2:443", NetworkID: "one", Source: storage.EndpointSourceBridge}
		m.recoverPaths(t.Context(), key, old, func(context.Context, []storage.PeerEndpoint) []storage.PeerEndpoint {
			return []storage.PeerEndpoint{fresh}
		})
		if m.recentRoute(key, old).Addr != "" {
			t.Fatal("unverified discovery promoted")
		}
		if paths := m.ResolveAfterFailure(t.Context(), device.Hex(), strings.ToUpper(pin), old); len(paths) != 1 || paths[0] != fresh {
			t.Fatal("paired recovery did not share the cached answer")
		}
		m.rememberRoute(key, fresh)
		time.Sleep(6 * time.Second)
		if m.recentRoute(key, old) != fresh {
			t.Fatal("recovered route lost between requests")
		}
		m.mu.Lock()
		m.resetRoutesLocked()
		m.mu.Unlock()
		if m.recentRoute(key, old).Addr != "" || m.resolveAfterFailure(t.Context(), key, old) != nil {
			t.Fatal("retired network reused")
		}
	})
}

// TestRouteRecoveryRetirement rejects late results and stops work with no remaining consumers.
func TestRouteRecoveryRetirement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var m NetworkManager
		for _, retire := range []bool{false, true} {
			gen, revoke := context.WithCancel(t.Context())
			ctx, cancel := context.WithCancel(t.Context())
			key := recoveryKey{gen, nodeid.NodeID{1}, strings.Repeat("a", 64)}
			stopped := make(chan struct{})
			done := make(chan []storage.PeerEndpoint, 1)
			go func() {
				done <- m.recoverPaths(ctx, key, nil, func(job context.Context, _ []storage.PeerEndpoint) []storage.PeerEndpoint {
					<-job.Done()
					close(stopped)
					return []storage.PeerEndpoint{{Addr: "example.invalid:443"}}
				})
			}()
			synctest.Wait()
			if retire {
				revoke()
			} else {
				cancel()
			}
			if got := <-done; len(got) != 0 {
				t.Fatal("late discovery escaped cancellation")
			}
			<-stopped
			cancel()
			revoke()
		}
	})
}
