package androidhost

import (
	"context"
	"io"
	"sync"
	"testing"

	"github.com/YuanZhe-99/MyGo-Network/androidbridge"
	"github.com/YuanZhe-99/MyGo-Network/netaddr"
)

type fakeAndroidHost struct {
	mu           sync.Mutex
	nodeID       string
	snapshots    string
	onConverged  func(string)
	closedWatch  bool
	closeBridges int
	fdErr        error
}

func (f *fakeAndroidHost) Info() (DeviceInfo, error) { return DeviceInfo{}, nil }
func (f *fakeAndroidHost) DynamicPalette() MaterialPalette {
	return MaterialPalette{}
}
func (f *fakeAndroidHost) Decoders() []DecoderCap               { return nil }
func (f *fakeAndroidHost) WatchPosture(func(Posture)) io.Closer { return closerFunc(nil) }
func (f *fakeAndroidHost) MasterKey(string, string) string      { return "" }
func (f *fakeAndroidHost) AuthenticateDevice(context.Context, string, string) (bool, error) {
	return false, nil
}
func (f *fakeAndroidHost) ScanQRCode(context.Context, string) (string, error) { return "", nil }
func (f *fakeAndroidHost) SetOrientation(string)                              {}
func (f *fakeAndroidHost) SetImmersive(bool)                                  {}
func (f *fakeAndroidHost) SystemBrightness() int                              { return 50 }
func (f *fakeAndroidHost) SetWindowBrightness(int)                            {}
func (f *fakeAndroidHost) ResolveNodeID() (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.nodeID, nil
}
func (f *fakeAndroidHost) WatchNodeID(fn func(string)) io.Closer {
	f.mu.Lock()
	f.onConverged = fn
	f.mu.Unlock()
	return closerFunc(func() error {
		f.mu.Lock()
		f.closedWatch = true
		f.onConverged = nil
		f.mu.Unlock()
		return nil
	})
}
func (f *fakeAndroidHost) OpenBridgeFD(int) (int, error) {
	return -1, f.fdErr
}
func (f *fakeAndroidHost) CloseBridge() {
	f.mu.Lock()
	f.closeBridges++
	f.mu.Unlock()
}
func (f *fakeAndroidHost) LinkSnapshotsJSON() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.snapshots
}

func TestRegisterNetworkBridgeWiresSnapshotsAndConvergence(t *testing.T) {
	fh := &fakeAndroidHost{
		nodeID: "1111222233334444",
		snapshots: `[
			{"name":"wlan0","up":true,"loopback":false,"point_to_point":false,"has_hw_addr":true,"cellular":false,"cidrs":["192.168.1.88/24"]},
			{"name":"rmnet_data0","up":true,"loopback":false,"point_to_point":true,"has_hw_addr":false,"cellular":true,"cidrs":["100.77.88.99/32"]},
			{"name":"tun0","up":true,"loopback":false,"point_to_point":true,"has_hw_addr":false,"cellular":false,"cidrs":["100.100.100.2/32"]}
		]`,
		fdErr: errBridgeUnsupported,
	}
	var converged []string
	closer := RegisterNetworkBridge(fh, func(id string) {
		converged = append(converged, id)
	})
	t.Cleanup(func() { _ = closer.Close() })

	// 1. ConnectivityManager snapshot filters out cellular CGNAT and Fusion sentinel, keeping Wi-Fi LAN IP!
	eps := netaddr.DetectLocalEndpoints(context.Background(), "42891", nil)
	if len(eps) != 1 || eps[0].Addr != "192.168.1.88:42891" || eps[0].Kind != netaddr.KindLAN {
		t.Fatalf("DetectLocalEndpoints via Android snapshot = %+v, want only 192.168.1.88:42891", eps)
	}

	// 2. Live convergence fires onConverged with canonical 16-hex ID!
	fh.mu.Lock()
	fh.nodeID = "e4a91c087b3d2f10"
	cb := fh.onConverged
	fh.mu.Unlock()
	if cb == nil {
		t.Fatal("WatchNodeID callback not registered")
	}
	cb("E4A9 1C08 7B3D 2F10")
	if len(converged) != 1 || converged[0] != "e4a91c087b3d2f10" {
		t.Fatalf("converged = %v, want [e4a91c087b3d2f10]", converged)
	}

	// 3. IdleSuspendHook invokes CloseBridge() on registered Host (unbinding Android BridgeService).
	androidbridge.IdleSuspendHook()()
	fh.mu.Lock()
	closes := fh.closeBridges
	fh.mu.Unlock()
	if closes != 1 {
		t.Fatalf("expected IdleSuspendHook to invoke CloseBridge once, got %d", closes)
	}

	// 4. Closing tears down watcher and clears idle suspender hook cleanly.
	if err := closer.Close(); err != nil {
		t.Fatalf("closer.Close: %v", err)
	}
	androidbridge.IdleSuspendHook()()
	fh.mu.Lock()
	closed := fh.closedWatch
	closesAfter := fh.closeBridges
	fh.mu.Unlock()
	if !closed {
		t.Fatal("expected WatchNodeID closer to be invoked")
	}
	if closesAfter != 1 {
		t.Fatalf("expected IdleSuspendHook to be no-op after closer.Close, got %d", closesAfter)
	}
}
