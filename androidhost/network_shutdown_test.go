package androidhost

import (
	"context"
	"errors"
	"testing"

	"github.com/YuanZhe-99/MyGo-Network/androidbridge"
	"github.com/YuanZhe-99/MyGo-Network/bridge"
)

// TestBridgeShutdownWithoutIdle checks direct teardown and expired dial rejection.
func TestBridgeShutdownWithoutIdle(t *testing.T) {
	h := &fakeAndroidHost{}
	c := RegisterNetworkBridge(h, nil)
	_ = c.Close()
	_ = c.Close()
	if h.closeBridges != 1 {
		t.Fatal("unexpected bridge close count")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := (&hostBridgeProvider{h: h}).OpenBridgeFD(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal("canceled open reached native host")
	}
}

// TestBridgeIdleAdmission checks stale closers and the explicit wake boundary.
func TestBridgeIdleAdmission(t *testing.T) {
	old := RegisterNetworkBridge(&fakeAndroidHost{}, nil)
	next := RegisterNetworkBridge(&fakeAndroidHost{fdErr: errBridgeUnsupported}, nil)
	defer next.Close()
	_ = old.Close()
	p, ok := androidbridge.CurrentProvider().(*hostBridgeProvider)
	if !ok {
		t.Fatal("old closer unregistered current owner")
	}
	p.CloseBridge()
	if _, err := p.OpenBridgeFD(t.Context()); !errors.Is(err, bridge.ErrUnavailable) {
		t.Fatal("idle dial reached host")
	}
	p.WakeBridge()
	if _, err := p.OpenBridgeFD(t.Context()); !errors.Is(err, errBridgeUnsupported) {
		t.Fatal("wake did not restore host admission")
	}
}
