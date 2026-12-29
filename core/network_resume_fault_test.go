package core

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-Helper/localipc"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/YuanZhe-99/MyGo-Network/bridge"
	"github.com/YuanZhe-99/MyGo-Network/netkey"
	"github.com/YuanZhe-99/MyGo-Network/nodeid"
)

// delayedResumeBridge withholds the initial view until the first sync has failed.
type delayedResumeBridge struct {
	*coreMockBridgeHandler
	ready chan struct{}
}

// Watch holds the snapshot while other bridge requests see an empty table.
func (h *delayedResumeBridge) Watch(ctx context.Context, caller bridge.Caller, send func(bridge.WatchEvent) error) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-h.ready:
		return h.coreMockBridgeHandler.Watch(ctx, caller, send)
	}
}

// TestResumeAfterDelayedWatch requires automatic catalog sync after the initial failed round.
func TestResumeAfterDelayedWatch(t *testing.T) {
	for _, mode := range []string{"empty", "obsolete-port", "mobile-outbound"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			id := identity.NewNodeID()
			remote := nodeid.Derive("test", string(id))
			manifest := make(chan struct{}, 1)
			srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Connection", "close")
				if r.URL.Path == "/peer/v1/catalog/manifest" {
					signalWork(manifest)
					_ = json.NewEncoder(w).Encode(peer.CatalogManifestResponse{NodeID: id})
					return
				}
				_, _ = w.Write([]byte("{}"))
			}))
			srv.TLS = &tls.Config{MinVersion: tls.VersionTLS13, ClientAuth: tls.RequireAnyClientCert}
			srv.StartTLS()
			defer srv.Close()
			n, err := OpenWithForeground(ctx, t.TempDir(), nil, false)
			if err != nil {
				t.Fatal("open hidden node")
			}
			defer n.Close()
			// Exercise the resume policy without advertising or querying on host interfaces.
			n.discovery.Close()
			n.discovery = nil
			n.mu.Lock()
			n.cfg.RemoteAccessEnabled = mode != "mobile-outbound"
			enabled := true
			n.cfg.UseAppAssistant = &enabled
			n.mu.Unlock()
			rec := storage.PairedPeer{NodeID: id, MyGoNodeID: remote.Hex(), CertSHA256: peer.CertFingerprintHex(srv.Certificate().Raw)}
			if mode != "empty" {
				// Keep the old port occupied by a service incapable of completing TLS.
				old := httptest.NewServer(http.NotFoundHandler())
				defer old.Close()
				rec.Address = old.Listener.Addr().String()
			}
			if n.store.UpsertPairedPeer(ctx, rec) != nil || n.store.SetPeerOnline(ctx, id, true) != nil {
				t.Fatal("seed pairing")
			}
			initial, err := n.store.GetPairedPeer(ctx, id)
			if err != nil || !initial.Online || (len(initial.EffectiveAddresses()) == 0) != (mode == "empty") {
				t.Fatal("unexpected initial pairing state")
			}
			scope := netkey.EasyTierKey(t.Name(), "").PublicID()
			st := bridge.Status{
				Protocol:  bridge.Protocol,
				NodeID:    nodeid.Derive("test", string(n.Config().NodeID)),
				Dataplane: bridge.DataplaneUserspaceSOCKS5,
				Networks: []bridge.NetworkStatus{{
					ID: "mesh", Kind: "easytier", PublicNetID: scope,
					Connected: true, SelfIPv4: net.IPv4(10, 0, 0, 1).String(),
				}},
			}
			h := &delayedResumeBridge{newCoreMockBridgeHandler(st, nil), make(chan struct{})}
			h.socksTarget = srv.Listener.Addr().String()
			server := bridge.NewServer(h, localipc.Permissions{})
			client := bridge.NewClient(func(context.Context) (net.Conn, error) {
				a, b := net.Pipe()
				go server.ServeConn(ctx, b, bridge.Caller{TrustedAndroid: true})
				return a, nil
			})
			if n.StartNetwork(NetworkOptions{ServiceName: "media", BridgeClient: client, BackgroundPolicy: bridge.BackgroundSuspend, MobileClient: mode == "mobile-outbound"}) != nil {
				t.Fatal("start hidden manager")
			}
			n.SetForeground(true)
			// Observe the failed round through persisted outbound evidence. Never drive
			// discovery, resolution or synchronization from the assertion loop.
			waitOnline := func(want bool) storage.PairedPeer {
				t.Helper()
				tick := time.NewTicker(10 * time.Millisecond)
				defer tick.Stop()
				for {
					p, err := n.store.GetPairedPeer(ctx, id)
					if err == nil && p.Online == want {
						return p
					}
					select {
					case <-ctx.Done():
						t.Fatalf("missing outbound transition to online=%t", want)
					case <-tick.C:
					}
				}
			}
			waitOnline(false)
			port := uint16(srv.Listener.Addr().(*net.TCPAddr).Port)
			h.mu.Lock()
			h.peers = []bridge.PeerRecord{{
				NodeID: remote, NetworkIDs: []string{"mesh"},
				IPv4s: []string{net.IPv4(10, 0, 0, 2).String()},
				Services: []bridge.ServiceRegistration{{
					Service: "media", Port: port,
					Meta: map[string]string{"cert_sha256": rec.CertSHA256},
				}},
			}}
			h.mu.Unlock()
			close(h.ready)
			select {
			case <-manifest:
			case <-ctx.Done():
				t.Fatal("watch readiness did not trigger catalog sync")
			}
			got := waitOnline(true)
			if _, listening := n.PeerServer().ListenerTCP(); mode == "mobile-outbound" && (listening || n.Config().RemoteAccessEnabled) {
				t.Fatal("outbound recovery enabled a listener")
			}
			if !slices.ContainsFunc(got.RemoteEndpoints, func(ep storage.PeerEndpoint) bool {
				return ep.NetworkID == scope && ep.Source == storage.EndpointSourceBridge
			}) {
				t.Fatal("recovered route was not persisted in its network")
			}
		})
	}
}

// TestResumeDuringCatalogRequest checks cancellation and a late identity change during the next round.
func TestResumeDuringCatalogRequest(t *testing.T) {
	t.Run("inbound", func(t *testing.T) { testCatalogRequestResume(t, false) })
	t.Run("mobile-outbound", func(t *testing.T) { testCatalogRequestResume(t, true) })
}

// testCatalogRequestResume runs the same transition with and without inbound access.
func testCatalogRequestResume(t *testing.T, mobile bool) {
	// The handler can run during setup. Stop it on test exit without charging
	// database migrations to the foreground transition's deadline.
	fixture, stop := context.WithCancel(t.Context())
	defer stop()
	oldCanceled := make(chan struct{})
	next := make(chan struct{})
	requests := make(chan string, 4)
	id := identity.NewNodeID()
	converged := nodeid.Derive("test", string(id)).Hex()
	var first sync.Once
	n, _ := faultPeerWithID(t, id, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/peer/v1/catalog/manifest" {
			_, _ = w.Write([]byte("{}"))
			return
		}
		initial := false
		first.Do(func() { initial = true })
		device := peer.DecodeMyGoNodeIDHeader(r.Header.Get(peer.HeaderMyGoNodeID()))
		select {
		case requests <- device:
		case <-fixture.Done():
			return
		}
		if initial {
			select {
			case <-r.Context().Done():
				close(oldCanceled)
			case <-fixture.Done():
			}
			return
		}
		if device != converged {
			select {
			case <-next:
			case <-fixture.Done():
				return
			}
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		_ = json.NewEncoder(w).Encode(peer.CatalogManifestResponse{NodeID: id})
	})
	n.SetForeground(false)
	n.mu.Lock()
	n.cfg.RemoteAccessEnabled = !mobile
	n.mu.Unlock()
	if mobile {
		if err := n.StartNetwork(NetworkOptions{MobileClient: true, BackgroundPolicy: bridge.BackgroundSuspend}); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(fixture, 10*time.Second)
	defer cancel()
	receive := func() string {
		t.Helper()
		select {
		case got := <-requests:
			return got
		case <-ctx.Done():
			t.Fatal("missing automatic catalog round")
			return ""
		}
	}
	n.SetForeground(true)
	before := receive()
	n.SetForeground(false)
	n.SetForeground(true)
	select {
	case <-oldCanceled:
	case <-ctx.Done():
		t.Fatal("obsolete request survived visibility change")
	}
	if receive() != before {
		t.Fatal("identity changed before convergence")
	}
	if !n.UpdateMyGoNodeID(converged) {
		t.Fatal("identity update failed")
	}
	close(next)
	if receive() != converged {
		t.Fatal("retry did not use the converged identity")
	}
}

// TestCloseDuringNetworkRebuild interrupts replacement while its initial arbitration is blocked.
func TestCloseDuringNetworkRebuild(t *testing.T) {
	n, err := OpenWithForeground(t.Context(), t.TempDir(), nil, false)
	if err != nil {
		t.Fatal("open hidden node")
	}
	closeNode := sync.OnceValue(n.Close)
	defer closeNode()
	opts := NetworkOptions{BackgroundPolicy: bridge.BackgroundSuspend, BridgeClient: bridge.NewClient(func(context.Context) (net.Conn, error) { return nil, bridge.ErrUnavailable })}
	if n.StartNetwork(opts) != nil {
		t.Fatal("start initial manager")
	}
	task, finish, ok := n.BeginNetworkTask(t.Context(), "transfer")
	defer finish()
	if !ok {
		t.Fatal("transfer denied")
	}
	old := n.networkManager().RouteContext()
	// Measure replacement and shutdown after the initial node is ready.
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	entered, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	block := sync.OnceFunc(func() {
		close(entered)
		select {
		case <-resume:
		case <-ctx.Done():
		}
	})
	opts.Now = func() time.Time { block(); return time.Now() }
	rebuilt := make(chan error, 1)
	go func() { rebuilt <- n.StartNetwork(opts) }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("replacement missed arbitration barrier")
	}
	if old.Err() == nil || n.networkManager() != nil || task.Err() != nil {
		t.Fatal("incorrect ownership during replacement")
	}
	closed := make(chan error, 1)
	go func() { closed <- closeNode() }()
	select {
	case <-task.Done():
	case <-ctx.Done():
		t.Fatal("shutdown failed to cancel transfer")
	}
	release()
	select {
	case err := <-rebuilt:
		if !errors.Is(err, context.Canceled) {
			t.Fatal("replacement committed during shutdown")
		}
	case <-ctx.Done():
		t.Fatal("replacement stalled")
	}
	select {
	case <-closed:
		t.Fatal("shutdown skipped unfinished transfer")
	default:
	}
	finish()
	finish()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal("shutdown failed")
		}
	case <-ctx.Done():
		t.Fatal("shutdown stalled")
	}
	if n.StartNetwork(opts) == nil || n.networkManager() != nil || len(n.leases) != 0 {
		t.Fatal("shutdown retained network ownership")
	}
}
