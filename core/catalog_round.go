package core

import (
	"context"
	"errors"
	"sync"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
)

// catalogKey isolates independent nodes sharing one process.
type catalogKey struct {
	node *Node
	id   identity.NodeID
}

// catalogRound publishes a single result to callers queued during the
// preceding pass. A burst can schedule at most one trailing pass.
type catalogRound struct {
	done  chan struct{}
	next  *catalogRound
	count int
	err   error
}

var catalogRounds = struct {
	sync.Mutex
	running map[catalogKey]*catalogRound
}{running: make(map[catalogKey]*catalogRound)}

// runCatalogRound runs the first caller immediately. The first waiter owns
// the next pass and other waiters share it. A canceled owner frees its slot
// and live waiters re-enter with their own deadlines.
func (n *Node) runCatalogRound(ctx context.Context, id identity.NodeID) (int, error) {
	key := catalogKey{n, id}
	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		catalogRounds.Lock()
		previous := catalogRounds.running[key]
		if previous != nil && previous.next != nil {
			round := previous.next
			catalogRounds.Unlock()
			select {
			case <-ctx.Done():
				return 0, ctx.Err()
			case <-round.done:
				if errors.Is(round.err, context.Canceled) || errors.Is(round.err, context.DeadlineExceeded) {
					continue
				}
				return round.count, round.err
			}
		}
		round := &catalogRound{done: make(chan struct{})}
		if previous == nil {
			catalogRounds.running[key] = round
		} else {
			previous.next = round
		}
		catalogRounds.Unlock()
		if previous != nil {
			select {
			case <-previous.done:
			case <-ctx.Done():
				catalogRounds.Lock()
				if catalogRounds.running[key] == previous {
					previous.next = nil
					round.err = ctx.Err()
					close(round.done)
					catalogRounds.Unlock()
					return 0, round.err
				}
				catalogRounds.Unlock()
			}
		}
		round.count, round.err = n.syncPeerCatalog(ctx, id)
		catalogRounds.Lock()
		if round.next == nil {
			delete(catalogRounds.running, key)
		} else {
			catalogRounds.running[key] = round.next
		}
		close(round.done)
		catalogRounds.Unlock()
		return round.count, round.err
	}
}
