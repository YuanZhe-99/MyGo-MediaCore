package peer

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-Helper/localipc"
	"github.com/YuanZhe-99/MyGo-MediaCore/config"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/YuanZhe-99/MyGo-Network/bridge"
	"github.com/YuanZhe-99/MyGo-Network/netkey"
	"github.com/YuanZhe-99/MyGo-Network/nodeid"
)

// streamNode owns an independent certificate, library and authenticated listener.
type streamNode struct {
	id   Identity
	srv  *Server
	db   *storage.Store
	file identity.MediaFile
	body string
	ip   string
}

// newStreamNode mounts the production manifest and range handlers on a temporary server.
func newStreamNode(t *testing.T, ctx context.Context, name, ip string) *streamNode {
	t.Helper()
	id, err := LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	id.MyGoNodeID = nodeid.Derive("test", name).Hex()
	db, err := storage.Open(ctx, t.TempDir(), id.NodeID, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	root := t.TempDir()
	lib, err := db.CreateLibrary(ctx, storage.Library{Name: name, Roots: []string{root}})
	if err != nil {
		t.Fatal(err)
	}
	w, err := db.UpsertWork(ctx, storage.WorkMetadataUpdate{MediaID: identity.NewLocalMediaID(), Title: name, Source: storage.SourceUser})
	if err != nil {
		t.Fatal(err)
	}
	ed, err := db.AddEdition(ctx, identity.Edition{MediaID: w.MediaID})
	if err != nil {
		t.Fatal(err)
	}
	body := "[" + name + "] sample bytes"
	path := filepath.Join(root, "sample.mp4")
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	f, err := db.AddMediaFile(ctx, identity.MediaFile{MediaID: w.MediaID, EditionID: ed.EditionID, LibraryID: lib.LibraryID, RootPath: root, RelPath: filepath.Base(path), SizeBytes: int64(len(body)), Available: true})
	if err != nil {
		t.Fatal(err)
	}
	srv := NewServer(id, name, db, nil)
	srv.RegisterCatalogRoutes(nil)
	srv.RegisterStreamRoute(func(context.Context, identity.FileID) (string, string, error) { return path, "video/mp4", nil })
	if err := srv.Start(net.JoinHostPort(net.IPv4(127, 0, 0, 1).String(), "0")); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stop, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Stop(stop)
	})
	return &streamNode{id, srv, db, f, body, ip}
}

// streamProxy accepts only the expected IPv4 SOCKS5 CONNECT destination.
type streamProxy struct {
	*mockBridgeHandler
	target      *streamNode
	connections atomic.Int32
	blocked     atomic.Bool
	viaInbound  bool
}

// HandleSOCKS5 forwards to a standalone TCP listener or the assistant's inbound channel.
func (p *streamProxy) HandleSOCKS5(ctx context.Context, _ bridge.Caller, c net.Conn) error {
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(10 * time.Second))
	var greeting [3]byte
	if _, err := io.ReadFull(c, greeting[:]); err != nil || greeting != [3]byte{5, 1, 0} {
		return io.ErrUnexpectedEOF
	}
	if _, err := c.Write([]byte{5, 0}); err != nil {
		return err
	}
	var req [10]byte
	if _, err := io.ReadFull(c, req[:]); err != nil {
		return err
	}
	if [4]byte(req[:4]) != [4]byte{5, 1, 0, 1} || net.IP(req[4:8]).String() != p.target.ip || binary.BigEndian.Uint16(req[8:]) != p.target.srv.Port() {
		return net.ErrClosed
	}
	p.connections.Add(1)
	if p.blocked.Load() {
		return net.ErrClosed
	}
	if _, err := c.Write([]byte{5, 0, 0, 1, 0, 0, 0, 0, 0, 0}); err != nil {
		return err
	}
	relay := func(up net.Conn) {
		defer up.Close()
		done := make(chan struct{})
		go func() { defer close(done); _, _ = io.Copy(up, c); _ = up.Close() }()
		_, _ = io.Copy(c, up)
		_ = c.Close()
		<-done
	}
	if p.viaInbound {
		done := make(chan struct{})
		select {
		case p.inboundBridge <- func(up net.Conn) { defer close(done); relay(up) }:
		case <-ctx.Done():
			return ctx.Err()
		}
		select {
		case <-done:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	up, err := (&net.Dialer{}).DialContext(ctx, "tcp", p.target.srv.Addr())
	if err != nil {
		return err
	}
	relay(up)
	return nil
}

// advertisedStreamPeer keeps only the current shared path and the pin saved by pairing.
func advertisedStreamPeer(t *testing.T, ctx context.Context, src, dst *streamNode, scope string) (storage.PairedPeer, storage.PeerEndpoint) {
	t.Helper()
	stored, err := src.db.GetPairedPeer(ctx, dst.id.NodeID)
	if err != nil || stored.CertSHA256 != dst.id.CertSHA256 {
		t.Fatalf("missing paired identity: %v", err)
	}
	addr := net.JoinHostPort(dst.ip, strconv.Itoa(int(dst.srv.Port())))
	for _, ad := range dst.srv.AdvertisedEndpoints() {
		if ad.Addr == addr && ad.NetworkID == scope {
			ep := storage.PeerEndpoint{Addr: ad.Addr, Kind: ad.Kind, NetworkID: ad.NetworkID, Source: storage.EndpointSourcePeerAuto}
			return storage.PairedPeer{NodeID: stored.NodeID, CertSHA256: stored.CertSHA256, Address: ep.Addr, RemoteEndpoints: []storage.PeerEndpoint{ep}}, ep
		}
	}
	t.Fatal("missing scoped advertisement for current listener")
	return storage.PairedPeer{}, storage.PeerEndpoint{}
}

// checkStreamPath exercises a single scoped candidate without any bootstrap addresses.
func checkStreamPath(t *testing.T, ctx context.Context, src *streamNode, manager *NetworkManager, proxy *streamProxy, scope string) {
	t.Helper()
	dst := proxy.target
	rec, ep := advertisedStreamPeer(t, ctx, src, dst, scope)
	ctx = WithPeerEndpoint(ctx, manager, ep)
	before := proxy.connections.Load()
	check := func(path storage.PeerEndpoint) {
		t.Helper()
		if path.Addr != ep.Addr || path.NetworkID != scope || proxy.connections.Load() != before+1 {
			t.Fatal("request missed its dedicated proxy or network")
		}
		before++
	}
	ping, err := PingPeerInfo(ctx, src.id, rec)
	if err != nil || !ping.OK || ping.NodeID != dst.id.NodeID || ping.MatchedAddr != ep.Addr {
		t.Fatalf("scoped handshake failed: %v", err)
	}
	check(ping.MatchedEndpoint)
	manifest, err := FetchCatalogManifest(ctx, src.id, rec)
	if err != nil || manifest.NodeID != dst.id.NodeID || !slices.Contains(manifest.AllowedLibraries, dst.file.LibraryID) {
		t.Fatalf("authorized manifest failed: %v", err)
	}
	check(manifest.MatchedEndpoint)
	cli := NewPeerStreamingHTTPClient(src.id, rec, manager, 5*time.Second)
	defer cli.CloseIdleConnections()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+ep.Addr+"/peer/v1/files/"+string(dst.file.FileID)+"/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Range", "bytes=1-5")
	resp, err := cli.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	check(PeerResponseEndpoint(resp))
	if resp.TLS == nil || resp.TLS.Version != tls.VersionTLS13 || len(resp.TLS.PeerCertificates) == 0 {
		t.Fatal("missing authenticated TLS session")
	}
	if CertFingerprintHex(resp.TLS.PeerCertificates[0].Raw) != dst.id.CertSHA256 {
		t.Fatal("unexpected server certificate")
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != http.StatusPartialContent || string(data) != dst.body[1:6] || resp.Header.Get("Content-Range") != "bytes 1-5/"+strconv.Itoa(len(dst.body)) {
		t.Fatalf("unexpected range response: %d, %v", resp.StatusCode, err)
	}
}

// TestAsymmetricPeerStreaming forces independent assistant and standalone paths after pairing.
func TestAsymmetricPeerStreaming(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	t.Cleanup(cancel)
	// Synthetic shared-space addresses never leave the two SOCKS handlers.
	a := newStreamNode(t, ctx, "alpha", net.IPv4(100, 64, 0, 1).String())
	b := newStreamNode(t, ctx, "bravo", net.IPv4(100, 64, 0, 2).String())
	inv, err := a.srv.IssuePairingInvite(time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	paired, err := PairWithPeer(ctx, b.id, "bravo", "", a.srv.Addr(), inv.Code, a.id.CertSHA256)
	if err != nil || paired.NodeID != a.id.NodeID || paired.CertSHA256 != a.id.CertSHA256 {
		t.Fatalf("pairing failed: %v", err)
	}
	if err := b.db.UpsertPairedPeer(ctx, paired); err != nil {
		t.Fatal(err)
	}
	for src, dst := range map[*streamNode]*streamNode{a: b, b: a} {
		if _, err := src.db.SetPeerLibrarySyncMode(ctx, dst.id.NodeID, src.file.LibraryID, storage.SyncModeStream, "", "", false); err != nil {
			t.Fatal(err)
		}
	}
	scope := netkey.EasyTierKey("test", "").PublicID()
	id, _ := nodeid.Parse(a.id.MyGoNodeID)
	h := newMockBridgeHandler(bridge.Status{
		Protocol: bridge.Protocol, NodeID: id, Dataplane: bridge.DataplaneAndroidUserspace,
		Capabilities: []string{bridge.CapabilityListenTCP},
		Networks:     []bridge.NetworkStatus{{ID: "mesh", Kind: "easytier", Name: "test", PublicNetID: scope, Connected: true, SelfIPv4: a.ip}},
	}, nil)
	forward := &streamProxy{mockBridgeHandler: h, target: b}
	reverse := &streamProxy{mockBridgeHandler: h, target: a, viaInbound: true}
	server := bridge.NewServer(forward, localipc.Permissions{})
	client := bridge.NewClient(func(context.Context) (net.Conn, error) {
		c, s := net.Pipe()
		go server.ServeConn(ctx, s, bridge.Caller{TrustedAndroid: true})
		return c, nil
	})
	var injected atomic.Int32
	assistant := NewNetworkManager(NetworkConfig{
		UseAppAssistant: true, LocalNodeID: a.id.NodeID, LocalMyGoNodeID: a.id.MyGoNodeID,
		CertSHA256: a.id.CertSHA256, LocalPortFunc: a.srv.Port, BridgeClient: client,
		InjectInboundConn: func(c net.Conn) error { injected.Add(1); return a.srv.InjectRawConn(c) },
	})
	assistant.Start(ctx)
	t.Cleanup(assistant.Close)
	a.srv.SetBridgeStatusFunc(assistant.AdvertisedBridgeStatus)
	ln, err := net.Listen("tcp4", net.JoinHostPort(net.IPv4(127, 0, 0, 1).String(), "0"))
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
			go reverse.HandleSOCKS5(ctx, bridge.Caller{}, c)
		}
	}()
	standalone := NewNetworkManager(NetworkConfig{
		LocalNodeID: b.id.NodeID, LocalMyGoNodeID: b.id.MyGoNodeID, CertSHA256: b.id.CertSHA256, LocalPortFunc: b.srv.Port,
		standaloneFactory: func(context.Context, config.EasyTierProfile, string, uint16, func()) standaloneProcess {
			return &fakeStandaloneProc{snap: standaloneSnapshot{State: "running", VirtualIPv4: b.ip, Socks5Addr: ln.Addr().String()}}
		},
	})
	standalone.SetProfiles([]config.EasyTierProfile{{ID: "mesh", Name: "test", PublicNetID: scope, Enabled: true}})
	standalone.Start(ctx)
	t.Cleanup(standalone.Close)
	b.srv.SetExtraEndpointsFunc(standalone.StandaloneAdvertisedEndpoints)
	waitUntil(t, 5*time.Second, func() bool {
		route, ok := standalone.selectRoute(a.ip, scope, "")
		assistant.mu.RLock()
		defer assistant.mu.RUnlock()
		return ok && route.runner != nil && assistant.bridgeReady
	})
	checkStreamPath(t, ctx, a, assistant, forward, scope)
	checkStreamPath(t, ctx, b, standalone, reverse, scope)
	if st := assistant.BridgeStatus(); st == nil || len(st.Networks) != 1 || st.Networks[0].ID != "mesh" {
		t.Fatal("advertising changed the local network ID")
	}
	if injected.Load() != 3 {
		t.Fatal("reverse requests bypassed assistant injection")
	}
	// Keep outbound service working while denying the return path. No bootstrap
	// connection may rescue the failed inbound probe.
	reverse.blocked.Store(true)
	rec, ep := advertisedStreamPeer(t, ctx, b, a, scope)
	if ping, err := PingPeerInfo(WithPeerEndpoint(ctx, standalone, ep), b.id, rec); err == nil || ping.OK || reverse.connections.Load() != 4 || injected.Load() != 3 {
		t.Fatal("blocked inbound route appeared reachable or used a fallback")
	}
	checkStreamPath(t, ctx, a, assistant, forward, scope)
	reverse.blocked.Store(false)
	// Rebind the standalone service while the previous port is still occupied.
	next, err := net.Listen("tcp4", net.JoinHostPort(net.IPv4(127, 0, 0, 1).String(), "0"))
	if err != nil {
		t.Fatal(err)
	}
	b.srv.ReplaceListener(next)
	standalone.NotifyLocalListenerChanged()
	waitUntil(t, 5*time.Second, func() bool {
		route, ok := standalone.selectRoute(a.ip, scope, "")
		return ok && route.runner != nil
	})
	checkStreamPath(t, ctx, a, assistant, forward, scope)
	checkStreamPath(t, ctx, b, standalone, reverse, scope)
	if injected.Load() != 6 {
		t.Fatal("reverse stream did not recover after rebinding")
	}
	// Exercise a split VPN through the same proxy. When the caller is routed
	// by the OS, inspect the decision without opening an external connection.
	status := *assistant.BridgeStatus()
	status.Dataplane = bridge.DataplaneAndroidVPN
	for _, routed := range []bool{false, true} {
		status.CallerRouted = routed
		h.pushUpdate(status, nil)
		waitUntil(t, 5*time.Second, func() bool {
			current := assistant.BridgeStatus()
			return current != nil && current.Dataplane == status.Dataplane && current.CallerRouted == routed
		})
		route, ok := assistant.selectRoute(b.ip, scope, storage.EndpointSourcePeerAuto)
		if !ok || route.forceProxy == routed || (route.opener != nil) == routed {
			t.Fatal("unexpected VPN route")
		}
		if !routed {
			checkStreamPath(t, ctx, a, assistant, forward, scope)
		}
	}
}
