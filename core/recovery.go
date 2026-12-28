package core

import (
	"context"
	"database/sql"
	"errors"
	"net/http"
	"net/url"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
)

// CatalogRecovery reports foreground progress without querying the database.
type CatalogRecovery struct {
	Connecting, Updating, Unavailable, Ready int
}

// catalogRecovery belongs to one pairing and foreground. Node.mu protects phase
// changes. Closing done publishes the result before any personal data exchange.
type catalogRecovery struct {
	id                         identity.NodeID
	ctx                        context.Context
	cancel                     context.CancelFunc
	done, wake                 chan struct{}
	paired, updating, finished bool
	count                      int
	err                        error
	retryAfter                 time.Time
}

// CatalogRecovery returns activity for the current visible generation only.
func (n *Node) CatalogRecovery() CatalogRecovery {
	n.mu.RLock()
	defer n.mu.RUnlock()
	var s CatalogRecovery
	for _, job := range n.recoveries {
		switch {
		case job.finished && job.err != nil:
			s.Unavailable++
		case job.finished:
			s.Ready++
		case job.updating:
			s.Updating++
		default:
			s.Connecting++
		}
	}
	return s
}

// RefreshPairedCatalogs joins in-flight catalog requests and wakes local backoff.
// Canceling the caller detaches its wait. Hiding the app cancels the work itself.
func (n *Node) RefreshPairedCatalogs(ctx context.Context) (PeerSyncSummary, error) {
	gen, _ := n.workGeneration()
	if gen == nil {
		return PeerSyncSummary{}, context.Canceled
	}
	n.RefreshPeerAddresses(ctx)
	peers, err := n.store.ListPeerBindings(ctx)
	if err != nil {
		return PeerSyncSummary{}, err
	}
	jobs := make([]*catalogRecovery, 0, len(peers))
	for _, p := range peers {
		if err := ctx.Err(); err != nil {
			return PeerSyncSummary{}, err
		}
		job := n.startRecovery(gen, p.NodeID, false, true)
		if job == nil {
			return PeerSyncSummary{}, context.Canceled
		}
		jobs = append(jobs, job)
	}
	var sum PeerSyncSummary
	for _, job := range jobs {
		select {
		case <-ctx.Done():
			return sum, ctx.Err()
		case <-gen.Done():
			return sum, gen.Err()
		case <-job.done:
		}
		n.mu.RLock()
		current := n.recoveries[job.id] == job
		n.mu.RUnlock()
		if !current || errors.Is(job.err, context.Canceled) {
			return sum, context.Canceled
		}
		if job.err != nil {
			sum.PeersOffline++
		} else {
			sum.PeersSynced++
			sum.EntriesAdded += job.count
		}
	}
	return sum, nil
}

// startRecovery admits one worker per device. A new pairing always replaces
// the previous job, even when the certificate and device ID are unchanged.
func (n *Node) startRecovery(gen context.Context, id identity.NodeID, paired, wake bool) *catalogRecovery {
	n.mu.Lock()
	if gen.Err() != nil || n.workCtx != gen {
		n.mu.Unlock()
		return nil
	}
	if old := n.recoveries[id]; old != nil {
		if !paired && (!old.finished || n.clock().Before(old.retryAfter)) {
			if wake {
				signalWork(old.wake)
			}
			n.mu.Unlock()
			return old
		}
		old.cancel()
	}
	ctx, cancel := context.WithCancel(gen)
	job := &catalogRecovery{id: id, paired: paired, ctx: ctx, cancel: cancel, done: make(chan struct{}), wake: make(chan struct{}, 1)}
	if n.recoveries == nil {
		n.recoveries = make(map[identity.NodeID]*catalogRecovery)
	}
	n.recoveries[id] = job
	n.mu.Unlock()
	if !n.RunNodeTask(func(context.Context) { n.runRecovery(job) }) {
		cancel()
		n.mu.Lock()
		job.err, job.finished = context.Canceled, true
		close(job.done)
		n.mu.Unlock()
		return nil
	}
	n.publishChange(RecoveryChanged)
	return job
}

// recoveryKey links the validated manifest to the active foreground job.
type recoveryKey struct{}

// recoveryPhase publishes a phase change only for the still-current pairing.
func (n *Node) recoveryPhase(job *catalogRecovery, updating bool) {
	n.mu.Lock()
	changed := n.recoveries[job.id] == job && job.updating != updating && job.ctx.Err() == nil
	if changed {
		job.updating = updating
	}
	n.mu.Unlock()
	if changed {
		n.publishChange(RecoveryChanged)
	}
}

// recoverCatalog bounds one attempt and binds network reads to the active route.
func (n *Node) recoverCatalog(job *catalogRecovery) (int, error) {
	select {
	case n.peerSlots <- struct{}{}:
		defer func() { <-n.peerSlots }()
	case <-job.ctx.Done():
		return 0, job.ctx.Err()
	}
	ctx, cancel := context.WithTimeout(job.ctx, 15*time.Second)
	defer cancel()
	if route := n.networkManager().RouteContext(); route != nil {
		stop := context.AfterFunc(route, cancel)
		defer stop()
	}
	if job.paired {
		ctx = withSkipAutoRevoke(ctx)
	}
	return n.SyncPeer(context.WithValue(ctx, recoveryKey{}, job), job.id)
}

// recoveryDelay permits two transient retries. A server deadline takes priority
// over local acceleration. Only the initial handshake tolerates a late peer commit.
func recoveryDelay(err error, paired bool, attempt int) (delay, minimum time.Duration) {
	var status *peer.HTTPError
	var transport *url.Error
	switch {
	case errors.Is(err, errCatalogAdvanced):
		// A grant or scan can change between pairing and the first snapshot.
		// Never publish the mismatched page or mark its owner unreachable.
		if attempt < 2 {
			return 150 * time.Millisecond << attempt, 0
		}
		return 0, 0
	case errors.Is(err, peer.ErrPeerRevoked):
		if paired && attempt == 0 {
			return 250 * time.Millisecond, 0
		}
		return 0, 0
	case errors.Is(err, peer.ErrPeerForbidden), errors.Is(err, peer.ErrCertPinMismatch), errors.Is(err, peer.ErrPairIdentityMismatch):
		return 0, 0
	case errors.As(err, &status):
		if status.StatusCode != http.StatusServiceUnavailable && status.StatusCode != http.StatusTooManyRequests {
			return 0, 0
		}
		minimum = status.RetryAfter
	case !errors.As(err, &transport) && !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled):
		return 0, 0
	}
	if attempt >= 2 || minimum > 15*time.Second {
		return 0, minimum
	}
	return max(minimum, time.Second<<attempt), minimum
}

// runRecovery releases network slots during backoff and publishes the catalog
// before scheduling lower priority personal data and first-pair download targets.
func (n *Node) runRecovery(job *catalogRecovery) {
	defer job.cancel()
	if job.paired {
		defer n.pairSyncDone.Add(1)
	}
	var count int
	var err error
	var retryAfter time.Time
	for attempt := 0; ; attempt++ {
		count, err = n.recoverCatalog(job)
		if err == nil || job.ctx.Err() != nil {
			break
		}
		delay, minimum := recoveryDelay(err, job.paired, attempt)
		if delay == 0 {
			retryAfter = n.clock().Add(minimum)
			break
		}
		n.recoveryPhase(job, false)
		var wake <-chan struct{} = job.wake
		if minimum > 0 {
			wake = nil
		}
		select {
		case <-job.ctx.Done():
		case <-wake:
		case <-time.After(delay):
		}
		if job.ctx.Err() != nil {
			break
		}
	}
	n.mu.Lock()
	current := n.recoveries[job.id] == job && job.ctx.Err() == nil
	if current && errors.Is(err, sql.ErrNoRows) {
		// The pairing disappeared between taking the binding list and starting
		// the worker. Do not leave an unreachable entry for a removed device.
		delete(n.recoveries, job.id)
		current = false
	}
	job.count, job.err, job.finished, job.retryAfter = count, err, true, retryAfter
	close(job.done)
	n.mu.Unlock()
	if !current {
		if job.ctx.Err() == nil {
			n.publishChange(RecoveryChanged)
		}
		return
	}
	n.publishChange(RecoveryChanged | PeerCatalogChanged)
	if err != nil {
		return
	}
	select {
	case n.recoveryExtras <- struct{}{}:
		defer func() { <-n.recoveryExtras }()
	case <-job.ctx.Done():
		return
	}
	_ = n.syncUserdataForPeer(job.ctx, job.id)
	if job.paired && n.Downloads != nil {
		ctx, cancel := context.WithTimeout(job.ctx, 15*time.Second)
		defer cancel()
		_, _ = n.Downloads.Queue.Refresh(ctx, string(job.id))
		n.notify()
	}
}
