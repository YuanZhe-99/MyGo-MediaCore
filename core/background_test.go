package core

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/YuanZhe-99/MyGo-Network/bridge"
	"github.com/YuanZhe-99/MyGo-Network/nodeid"
)

// TestRetiredSchedulePreservesWake verifies that a returning sync cannot take its successor's signal.
func TestRetiredSchedulePreservesWake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for range 100 {
			gen, cancel := context.WithCancel(t.Context())
			n := &Node{resumeUpdates: make(chan struct{}, 1), pathUpdates: make(chan struct{}, 1)}
			signalWork(n.resumeUpdates)
			n.scheduleSync(gen, func(bool, bool, map[string]bool) bool {
				cancel()
				signalWork(n.resumeUpdates)
				return true
			})
			if len(n.resumeUpdates) != 1 {
				t.Fatal("canceled scheduler consumed next resume")
			}
		}
	})
}

// TestRoutineSchedule verifies delayed processing, coalescing and the next periodic deadline.
func TestRoutineSchedule(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		n := &Node{resumeUpdates: make(chan struct{}, 1), pathUpdates: make(chan struct{}, 1)}
		entered := make(chan bool, 10)
		release := make(chan struct{})
		go n.scheduleSync(ctx, func(resume, periodic bool, devices map[string]bool) bool {
			entered <- periodic
			if len(entered) == 1 && resume {
				select {
				case <-release:
				case <-ctx.Done():
				}
			}
			return true
		})
		signalWork(n.resumeUpdates)
		synctest.Wait()
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		if len(entered) != 1 || <-entered {
			t.Fatal("periodic maintenance overlapped resume")
		}
		for range 1000 {
			signalWork(n.resumeUpdates)
			signalWork(n.pathUpdates)
		}
		close(release)
		synctest.Wait()
		time.Sleep(time.Second)
		synctest.Wait()
		if len(entered) != 1 || <-entered {
			t.Fatal("missing or repeated trailing refresh")
		}
		time.Sleep(time.Minute)
		synctest.Wait()
		if len(entered) != 1 || !<-entered {
			t.Fatal("periodic maintenance failed to restart")
		}
		cancel()
		synctest.Wait()
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		if len(entered) != 0 {
			t.Fatal("hidden generation kept working")
		}
	})
}

// TestBackgroundGeneration checks cancellation and admission across a rapid resume.
func TestBackgroundGeneration(t *testing.T) {
	ctx, closeNode := context.WithCancel(t.Context())
	defer closeNode()
	n := &Node{bgCtx: ctx}
	n.SetForeground(true)
	first, cancel, ok := n.BackgroundWorkContext(ctx)
	defer cancel()
	if !ok {
		t.Fatal("foreground work denied")
	}
	n.SetForeground(false)
	if n.BackgroundWorkAllowed() || n.RunBackgroundWork(func(context.Context) {}) {
		t.Fatal("hidden node admitted routine work")
	}
	n.SetForeground(true)
	select {
	case <-first.Done():
	case <-time.After(time.Second):
		t.Fatal("old generation survived resume")
	}
	if !n.BackgroundWorkAllowed() {
		t.Fatal("resume failed")
	}
	closeNode()
	if n.BackgroundWorkAllowed() {
		t.Fatal("closed node admitted routine work")
	}
}

// TestNetworkTaskLifetime checks pre-start ownership, cancellation and idempotent release.
func TestNetworkTaskLifetime(t *testing.T) {
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	n := &Node{bgCtx: ctx}
	task, finish, ok := n.BeginNetworkTask(ctx, "transfer")
	defer finish()
	n.SetForeground(false)
	if !ok || task.Err() != nil || len(n.leases) != 1 || n.BackgroundWorkAllowed() {
		t.Fatal("incorrect transfer or routine admission")
	}
	stop()
	select {
	case <-task.Done():
	case <-time.After(time.Second):
		t.Fatal("transfer outlived node")
	}
	finish()
	finish()
	n.syncWakeWg.Wait()
	if len(n.leases) != 0 {
		t.Fatal("lease retained")
	}
}

// TestBridgeIndexIsolation retains multiple paths per device and ignores anonymous rows.
func TestBridgeIndexIsolation(t *testing.T) {
	a, b := nodeid.NodeID{1}, nodeid.NodeID{2}
	index := bridgeIndex([]bridge.PeerRecord{{NodeID: a}, {NodeID: b}, {}, {NodeID: a}})
	if len(index) != 2 || len(index[a.Hex()]) != 2 || len(index[b.Hex()]) != 1 {
		t.Fatal("incorrect device grouping")
	}
}
