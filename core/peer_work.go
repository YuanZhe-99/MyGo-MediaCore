package core

import (
	"context"
	"sync"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
)

// peerBatch acquires a node-wide slot before launching each network request.
type peerBatch struct{ wg sync.WaitGroup }

// start waits for capacity without allocating a goroutine for every queued peer.
func (b *peerBatch) start(ctx context.Context, n *Node, fn func()) bool {
	if ctx.Err() != nil {
		return false
	}
	select {
	case n.peerSlots <- struct{}{}:
	case <-ctx.Done():
		return false
	}
	b.wg.Go(func() {
		defer func() { <-n.peerSlots }()
		if ctx.Err() == nil {
			fn()
		}
	})
	return true
}

// wait joins all dispatched work before publishing the change summary.
func (b *peerBatch) wait() { b.wg.Wait() }

// announcementReceipt belongs to one pairing and local endpoint digest.
type announcementReceipt struct {
	digest string
	retry  time.Time
	delay  time.Duration
}

// announcementDue skips acknowledged peers and retries failures only on a later event.
func (n *Node) announcementDue(id identity.NodeID, digest string, now time.Time) bool {
	n.epSyncMu.Lock()
	defer n.epSyncMu.Unlock()
	r, ok := n.epReceipts[id]
	return !ok || r.digest != digest || !r.retry.IsZero() && !now.Before(r.retry)
}

// announcementPending retains retry demand during cooldown.
func (n *Node) announcementPending(id identity.NodeID) bool {
	n.epSyncMu.Lock()
	defer n.epSyncMu.Unlock()
	return !n.epReceipts[id].retry.IsZero()
}

// recordAnnouncement limits repeated failures without arming a maintenance timer.
func (n *Node) recordAnnouncement(id identity.NodeID, digest string, now time.Time, success bool) {
	n.epSyncMu.Lock()
	defer n.epSyncMu.Unlock()
	if n.epReceipts == nil {
		n.epReceipts = make(map[identity.NodeID]announcementReceipt)
	}
	r := announcementReceipt{digest: digest}
	if !success {
		if prev := n.epReceipts[id]; prev.digest == digest {
			r.delay = prev.delay
		}
		r.delay = min(time.Minute, max(5*time.Second, 2*r.delay))
		r.retry = now.Add(r.delay)
	}
	n.epReceipts[id] = r
}

// probeGroup shares work only within one foreground and network-manager generation.
type probeGroup struct {
	mu      sync.Mutex
	pending map[identity.NodeID]*probeCall
}

// probeCall publishes immutable results by closing done. The last waiter cancels I/O.
type probeCall struct {
	gen          context.Context
	manager      *peer.NetworkManager
	done         chan struct{}
	cancel       context.CancelFunc
	waiters, rtt int
	err          error
}

// ProbePeer joins an in-flight probe without allowing the first caller to own other waiters' deadlines.
func (n *Node) ProbePeer(ctx context.Context, id identity.NodeID) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	gen, _ := n.workGeneration()
	if gen == nil {
		return 0, context.Canceled
	}
	manager := n.networkManager()
	g := &n.peerProbes
	g.mu.Lock()
	if g.pending == nil {
		g.pending = make(map[identity.NodeID]*probeCall)
	}
	c := g.pending[id]
	if c == nil || c.gen != gen || c.manager != manager {
		if c != nil {
			c.cancel()
		}
		work, cancel := context.WithTimeout(gen, 12*time.Second)
		c = &probeCall{gen: gen, manager: manager, cancel: cancel, done: make(chan struct{})}
		g.pending[id] = c
		if !n.RunNodeTask(func(context.Context) {
			defer cancel()
			select {
			case n.peerSlots <- struct{}{}:
				c.rtt, c.err = n.probePeerOnce(work, id)
				<-n.peerSlots
			case <-work.Done():
				c.err = work.Err()
			}
			g.mu.Lock()
			if g.pending[id] == c {
				delete(g.pending, id)
			}
			close(c.done)
			g.mu.Unlock()
		}) {
			delete(g.pending, id)
			cancel()
			g.mu.Unlock()
			return 0, context.Canceled
		}
	}
	c.waiters++
	g.mu.Unlock()
	select {
	case <-c.done:
		return c.rtt, c.err
	case <-ctx.Done():
		g.mu.Lock()
		c.waiters--
		if c.waiters == 0 {
			c.cancel()
			if g.pending[id] == c {
				delete(g.pending, id)
			}
		}
		g.mu.Unlock()
		return 0, ctx.Err()
	}
}
