package core

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-Network/landisc"
	"github.com/YuanZhe-99/MyGo-Network/netaddr"
)

// TestRemoteAccessRequestLifetime queries the LAN responder after two HTTP request contexts have expired.
func TestRemoteAccessRequestLifetime(t *testing.T) {
	ctx := t.Context()
	n, err := Open(ctx, t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	sock, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	target := sock.LocalAddr().String()
	_ = sock.Close()
	cfg := landisc.Config{MulticastAddr: target, AllowLoopback: true, QueryWindow: 200 * time.Millisecond, InterfaceSnapshots: func() ([]netaddr.InterfaceSnapshot, error) {
		return []netaddr.InterfaceSnapshot{{Name: "lo", Flags: net.FlagUp | net.FlagLoopback, Addrs: []net.IPNet{{IP: net.IPv4(127, 0, 0, 1), Mask: net.CIDRMask(8, 32)}}}}, nil
	}}
	n.discovery.Close()
	id := n.PeerIdentity()
	id.MyGoNodeID = "1234567890abcdef"
	n.discovery = peer.NewDiscoveryWithConfig(id, "node", "media-peer", "org.example.node", n.PeerListenAddr, &cfg)
	finished := make(chan context.Context, 1)
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		finished <- r.Context()
		if err := n.SetRemoteAccess(r.Context(), true, "127.0.0.1:0"); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer api.Close()
	for range 2 {
		res, err := api.Client().Get(api.URL)
		if err != nil {
			t.Fatal(err)
		}
		_ = res.Body.Close()
		select {
		case <-(<-finished).Done():
		case <-time.After(time.Second):
			t.Fatal("request still active")
		}
		client := landisc.New(cfg)
		peers, err := client.Query(ctx, "media-peer")
		client.Close()
		if err != nil || len(peers) != 1 || peers[0].Port != n.peerSrv.Port() {
			t.Fatalf("advertisement after response: %v %v", peers, err)
		}
	}
	if err := n.SetRemoteAccess(ctx, false, ""); err != nil || n.discovery.LANService().IsAdvertising() {
		t.Fatal("responder survived disable", err)
	}
}

// TestRemoteAccessAtomicSwitch protects an active endpoint against invalid and canceled reconfiguration.
func TestRemoteAccessAtomicSwitch(t *testing.T) {
	ctx := t.Context()
	n, err := Open(ctx, t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	if err = n.SetRemoteAccess(ctx, true, "invalid"); err == nil || n.Config().RemoteAccessEnabled || n.PeerListenAddr() != "" {
		t.Fatal("failed bind published")
	}
	request, cancel := context.WithCancel(ctx)
	if err = n.SetRemoteAccess(request, true, "127.0.0.1:0"); err != nil {
		cancel()
		t.Fatal(err)
	}
	cancel()
	previous := n.PeerListenAddr()
	if previous == "" {
		t.Fatal("missing listener")
	}
	if err = n.SetRemoteAccess(ctx, true, "bad:port"); err == nil || n.PeerListenAddr() != previous || n.Config().PeerListenAddr != previous {
		t.Fatal("failed rebind retired the working address")
	}
	if err = n.SetRemoteAccess(request, false, ""); err == nil || n.PeerListenAddr() != previous {
		t.Fatal("canceled operation changed listener")
	}
	if err = n.SetRemoteAccess(ctx, false, ""); err != nil || n.PeerListenAddr() != "" || n.Config().RemoteAccessEnabled {
		t.Fatal("disable", err)
	}
}
