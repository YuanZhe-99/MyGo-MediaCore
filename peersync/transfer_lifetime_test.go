package peersync

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// TestTransferLifetime checks that range requests end independently of retained progress.
func TestTransferLifetime(t *testing.T) {
	ctx := t.Context()
	clk := newTestClock()
	a := newTestNode(t, "Sender", clk, storage.DeviceKindDesktop, 16<<10, "")
	b := newTestNode(t, "Receiver", clk, storage.DeviceKindDesktop, 16<<10, "")
	pairNodes(t, a, b, "", "")
	la, lb := createLib(t, a, "Main"), createLib(t, b, "Main")
	if _, err := a.eng.SetPeerLibraryMode(ctx, la.LibraryID, b.id.NodeID, storage.SyncModeSync, lb.LibraryID, false); err != nil {
		t.Fatal(err)
	}
	if _, err := b.eng.SetPeerLibraryMode(ctx, lb.LibraryID, a.id.NodeID, storage.SyncModeSync, la.LibraryID, false); err != nil {
		t.Fatal(err)
	}
	seedFile(t, a, la.LibraryID, seedFileOpts{Code: "LIB-001", RelPath: "LIB-001.mp4", Content: makePayload(8192, 42)})
	var receiving, sending atomic.Int32
	sent := make(chan struct{}, 1)
	a.eng.opts.BeginTransfer = func(ctx context.Context, reason string) (context.Context, context.CancelFunc, bool) {
		a.eng.ActiveTransfers()
		if receiving.Load() != 1 {
			t.Error("sender started outside receiver lifetime")
		}
		sending.Add(1)
		return ctx, func() {
			sending.Add(-1)
			select {
			case sent <- struct{}{}:
			default:
			}
		}, true
	}
	b.eng.opts.BeginTransfer = func(ctx context.Context, reason string) (context.Context, context.CancelFunc, bool) {
		receiving.Add(1)
		return ctx, func() { receiving.Add(-1) }, true
	}
	if err := b.eng.SyncPeerLibrary(ctx, lb.LibraryID, a.id.NodeID); err != nil {
		t.Fatal(err)
	}
	select {
	case <-sent:
	case <-time.After(3 * time.Second):
		t.Fatal("missing send completion")
	}
	if sending.Load() != 0 || receiving.Load() != 0 || len(a.eng.ActiveTransfers()) == 0 {
		t.Fatal("transfer lifetime followed display retention")
	}
	var starts, ends int
	b.eng.opts.BeginTransfer = func(ctx context.Context, reason string) (context.Context, context.CancelFunc, bool) {
		starts++
		b.eng.CancelPeerLibrary(a.id.NodeID, lb.LibraryID)
		return ctx, func() { ends++ }, false
	}
	for range 2 {
		if err := b.eng.SyncPeerLibrary(ctx, lb.LibraryID, a.id.NodeID); err == nil {
			t.Fatal("rejected transfer proceeded")
		}
	}
	if starts != 2 || ends != 2 {
		t.Fatalf("starts=%d ends=%d", starts, ends)
	}
}
