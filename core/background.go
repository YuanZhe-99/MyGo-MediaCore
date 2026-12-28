package core

import (
	"context"
	"sync"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// workGeneration returns the current routine-work lifetime and its replacement signal.
func (n *Node) workGeneration() (context.Context, <-chan struct{}) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.workChanged == nil {
		n.workChanged = make(chan struct{})
	}
	if n.bgCtx == nil || n.bgCtx.Err() != nil || n.appForeground != nil && !*n.appForeground {
		return nil, n.workChanged
	}
	if n.workCtx == nil {
		n.workCtx, n.workCancel = context.WithCancel(n.bgCtx)
	}
	return n.workCtx, n.workChanged
}

// setVisibilityLocked cancels ordinary work immediately, independently of transfer grace.
func (n *Node) setVisibilityLocked(fg bool) bool {
	changed := (n.appForeground == nil || *n.appForeground) != fg
	n.appForeground = &fg
	if changed {
		n.recoveries = nil
		if n.workCancel != nil {
			n.workCancel()
			n.workCtx, n.workCancel = nil, nil
		}
		if n.workChanged != nil {
			close(n.workChanged)
			n.workChanged = nil
		}
	}
	return changed
}

// BackgroundWorkAllowed reports whether routine network and filesystem work may start.
func (n *Node) BackgroundWorkAllowed() bool {
	ctx, _ := n.workGeneration()
	return ctx != nil
}

// BackgroundWorkContext binds a caller to the current foreground generation.
// Call cancel on return. A denied request receives a canceled context and false.
func (n *Node) BackgroundWorkContext(parent context.Context) (context.Context, context.CancelFunc, bool) {
	gen, _ := n.workGeneration()
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithCancel(parent)
	if gen == nil || parent.Err() != nil {
		cancel()
		return ctx, cancel, false
	}
	stop := context.AfterFunc(gen, cancel)
	return ctx, func() { stop(); cancel() }, true
}

// RunNodeTask tracks a lifecycle operation such as network replacement through Close.
// The callback must return on cancellation and must never wait for Close itself.
func (n *Node) RunNodeTask(fn func(context.Context)) bool {
	n.syncWakeMu.Lock()
	defer n.syncWakeMu.Unlock()
	if fn == nil || n.syncWakeClosed || n.bgCtx == nil || n.bgCtx.Err() != nil {
		return false
	}
	n.syncWakeWg.Add(1)
	go func() {
		defer n.syncWakeWg.Done()
		fn(n.bgCtx)
	}()
	return true
}

// RunBackgroundWork tracks one ordinary task until completion or node shutdown.
func (n *Node) RunBackgroundWork(fn func(context.Context)) bool {
	gen, _ := n.workGeneration()
	if gen == nil || fn == nil {
		return false
	}
	return n.RunNodeTask(func(context.Context) {
		if gen.Err() == nil {
			fn(gen)
		}
	})
}

// runRoutineLoop waits without polling while hidden. Each loop has one owner across resumes.
func (n *Node) runRoutineLoop(fn func(context.Context)) {
	n.RunNodeTask(func(bg context.Context) {
		for bg.Err() == nil {
			gen, changed := n.workGeneration()
			if gen != nil {
				fn(gen)
			}
			select {
			case <-bg.Done():
				return
			case <-changed:
			}
		}
	})
}

// networkLease retains logical ownership across network manager replacements.
type networkLease struct {
	reason  string
	release func()
}

// BeginNetworkTask tracks an explicitly authorized transfer, including across
// manager replacement. Always defer finish, even after cancellation. Close
// cancels the context and waits for finish before releasing database handles.
func (n *Node) BeginNetworkTask(parent context.Context, reason string) (context.Context, context.CancelFunc, bool) {
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithCancel(parent)
	n.syncWakeMu.Lock()
	if n.syncWakeClosed || n.bgCtx == nil || n.bgCtx.Err() != nil || ctx.Err() != nil {
		n.syncWakeMu.Unlock()
		cancel()
		return ctx, cancel, false
	}
	n.syncWakeWg.Add(1)
	n.syncWakeMu.Unlock()
	stop := context.AfterFunc(n.bgCtx, cancel)
	release := n.AcquireNetworkLease(reason)
	finish := sync.OnceFunc(func() {
		stop()
		cancel()
		release()
		n.syncWakeWg.Done()
	})
	if n.bgCtx.Err() != nil || ctx.Err() != nil {
		finish()
		return ctx, finish, false
	}
	return ctx, finish, true
}

// releaseManagerLeases detaches the physical leases while networkMu is held.
func (n *Node) releaseManagerLeases() {
	for l := range n.leases {
		if l.release != nil {
			l.release()
			l.release = nil
		}
	}
}

// acquireLease registers a task before the manager is started or replaced.
func (n *Node) acquireLease(reason string) func() {
	n.networkMu.Lock()
	defer n.networkMu.Unlock()
	if n.bgCtx == nil || n.bgCtx.Err() != nil {
		return func() {}
	}
	if n.leases == nil {
		n.leases = make(map[*networkLease]struct{})
	}
	l := &networkLease{reason: reason}
	n.leases[l] = struct{}{}
	if nm := n.networkManager(); nm != nil {
		wakeNativeBridge()
		l.release = nm.AcquireTransferLease(reason)
	}
	return sync.OnceFunc(func() {
		n.networkMu.Lock()
		defer n.networkMu.Unlock()
		delete(n.leases, l)
		if l.release != nil {
			l.release()
		}
	})
}

// signalWork folds repeated state callbacks into one pending refresh.
func signalWork(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// needsResumeDiscovery reserves broad discovery for peers without a usable candidate.
// Transport failures on known paths use the paired client's targeted recovery.
func needsResumeDiscovery(peers []storage.PairedPeer) bool {
	for _, p := range peers {
		if len(p.EffectiveAddresses()) == 0 {
			return true
		}
	}
	return false
}

// scheduleSync owns automatic sync for one foreground lifetime. A completed
// maintenance round replaces any elapsed timer, but retains new route evidence.
func (n *Node) scheduleSync(gen context.Context, run func(bool, bool, map[string]bool) bool) {
	timer := time.NewTimer(time.Minute)
	defer timer.Stop()
	for gen.Err() == nil {
		resume, periodic := false, false
		select {
		case <-gen.Done():
			return
		case <-n.resumeUpdates:
			resume = true
		case <-n.pathUpdates:
		case <-timer.C:
			periodic = true
		}
		// The wake channels outlive this generation. If cancellation raced
		// with the receive, the signal may already belong to its successor.
		restore := func() {
			if resume {
				signalWork(n.resumeUpdates)
			} else if !periodic {
				signalWork(n.pathUpdates)
			}
		}
		select {
		case <-gen.Done():
			restore()
			return
		case <-time.After(150 * time.Millisecond):
		}
		n.mu.Lock()
		if gen.Err() != nil {
			n.mu.Unlock()
			restore()
			return
		}
		select {
		case <-n.resumeUpdates:
			resume = true
		default:
		}
		select {
		case <-timer.C:
			periodic = true
		default:
		}
		select {
		case <-n.pathUpdates:
		default:
		}
		targets := n.pathDevices
		n.pathDevices = nil
		n.mu.Unlock()
		if run(resume, periodic, targets) || periodic {
			timer.Reset(time.Minute)
		}
	}
}

// resumeLoop merges foreground, wake, identity and route readiness signals.
func (n *Node) resumeLoop(gen context.Context) {
	var retryAt time.Time
	n.scheduleSync(gen, func(resume, periodic bool, targets map[string]bool) bool {
		n.mu.RLock()
		mobile := n.mobileClient
		n.mu.RUnlock()
		if mobile {
			// Inbound policy gates listeners and advertisements only. Known routes
			// can start immediately while a missing route is being discovered.
			n.RefreshPeerAddresses(gen)
			peers, err := n.store.ListPeerBindings(gen)
			if err != nil {
				return false
			}
			for _, p := range peers {
				if resume || periodic || targets[p.MyGoNodeID] {
					n.startRecovery(gen, p.NodeID, false, !periodic)
				}
			}
			if resume && needsResumeDiscovery(peers) && !n.clock().Before(retryAt) {
				retryAt = n.clock().Add(30 * time.Second)
				n.RunNodeTask(func(context.Context) {
					ctx, cancel := context.WithTimeout(gen, 5*time.Second)
					defer cancel()
					_, _ = n.RefreshDiscovery(ctx)
					if n.RefreshPeerAddresses(ctx) > 0 {
						signalWork(n.resumeUpdates)
					}
				})
			}
			if periodic {
				n.maintainStorage(gen)
				if len(peers) > 0 {
					n.announceEndpointsAsync()
					_ = n.runPeerSyncCycle(gen)
					n.RunScheduledBackups(gen)
				}
			}
			return periodic
		}
		if !resume && len(targets) == 0 || !n.Config().RemoteAccessEnabled {
			if periodic {
				n.SyncCycle(gen)
			}
			return periodic
		}
		ctx, cancel := context.WithTimeout(gen, 5*time.Second)
		peers, err := n.store.ListPeerBindings(ctx)
		if err != nil || len(peers) == 0 {
			cancel()
			if periodic {
				n.SyncCycle(gen)
			}
			return periodic
		}
		if !resume && !periodic {
			cancel()
			for _, p := range peers {
				if gen.Err() != nil {
					break
				}
				if targets[p.MyGoNodeID] {
					_, _ = n.SyncPeer(gen, p.NodeID)
				}
			}
			return false
		}
		if resume && needsResumeDiscovery(peers) && !time.Now().Before(retryAt) {
			retryAt = time.Now().Add(30 * time.Second)
			_, _ = n.RefreshDiscovery(ctx)
		}
		cancel()
		// SyncCycle refreshes stored addresses before selecting sync targets.
		if gen.Err() == nil {
			n.SyncCycle(gen)
		}
		return true
	})
}
