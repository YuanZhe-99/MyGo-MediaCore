package storage

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
)

// peerKey scopes a pairing to one open store, including in multi-node hosts.
type peerKey struct {
	store *Store
	id    identity.NodeID
}

// peerPlayback scopes an active response to a single peer and a single library.
type peerPlayback struct {
	peer    identity.NodeID
	library identity.LibraryID
}

// BeginPeerPlayback checks the caller's current pin and play grant, registering
// cancellation before the checks so a concurrent removal cannot miss a stream.
// Always defer the returned finish function, including on denial.
func (s *Store) BeginPeerPlayback(parent context.Context, caller PairedPeer, library identity.LibraryID) (context.Context, context.CancelFunc, bool) {
	ctx, cancel := context.WithCancel(parent)
	key := &peerPlayback{caller.NodeID, library}
	s.playbacks.Store(key, cancel)
	finish := func() {
		s.playbacks.Delete(key)
		cancel()
	}
	current, err := s.GetPairedPeerByCert(ctx, caller.CertSHA256)
	if err != nil || current.NodeID != caller.NodeID || !current.PairedAt.Equal(caller.PairedAt) || current.GrantedPermVersion != caller.GrantedPermVersion {
		return ctx, finish, false
	}
	perm, err := s.GetPeerLibraryPermission(ctx, caller.NodeID, library)
	return ctx, finish, err == nil && perm.CanPlay && ctx.Err() == nil
}

// stopPlaybacks interrupts affected responses after a trust or library change commits.
// Empty selectors match all peers or libraries, respectively.
func (s *Store) stopPlaybacks(id identity.NodeID, library identity.LibraryID) {
	s.playbacks.Range(func(k, v any) bool {
		p := k.(*peerPlayback)
		if (id == "" || p.peer == id) && (library == "" || p.library == library) {
			v.(context.CancelFunc)()
		}
		return true
	})
}

// peerGate serializes local commits with pairing changes. Network I/O never
// owns this lock. Generations need only outlive outstanding operations.
type peerGate struct {
	started, observed uint64
	mu                sync.Mutex
	generation        uint64
	refs              int
}

var peerGates = struct {
	sync.Mutex
	active map[peerKey]*peerGate
}{active: make(map[peerKey]*peerGate)}

// PeerSession guards delayed results, including same-certificate re-pairing
// within one clock tick. Call Close once after the last Apply.
type PeerSession struct {
	order      uint64
	key        peerKey
	gate       *peerGate
	generation uint64
	closed     atomic.Bool
}

// retainPeerGate retains a per-peer lock only while work is outstanding.
func (s *Store) retainPeerGate(id identity.NodeID) *PeerSession {
	key := peerKey{s, id}
	peerGates.Lock()
	defer peerGates.Unlock()
	gate := peerGates.active[key]
	if gate == nil {
		gate = &peerGate{}
		peerGates.active[key] = gate
	}
	gate.refs++
	return &PeerSession{key: key, gate: gate}
}

// Close releases the operation's reference to the pairing generation.
func (p *PeerSession) Close() {
	if p.closed.Swap(true) {
		return
	}
	peerGates.Lock()
	defer peerGates.Unlock()
	p.gate.refs--
	if p.gate.refs == 0 {
		delete(peerGates.active, p.key)
	}
}

// BeginPeerSession reads the pin and captures its generation atomically.
func (s *Store) BeginPeerSession(ctx context.Context, id identity.NodeID) (PairedPeer, *PeerSession, error) {
	p := s.retainPeerGate(id)
	p.gate.mu.Lock()
	defer p.gate.mu.Unlock()
	// Trust checks need current reachability, but never the catalog's distinct work count.
	rec, err := scanPairedPeer(s.mediaDB.QueryRowContext(ctx, `SELECT `+pairedPeerCols+` FROM paired_peers WHERE node_id=?`, string(id)).Scan)
	if err == nil {
		var online bool
		err = s.catalogDB.QueryRowContext(ctx, `SELECT COALESCE((SELECT online FROM peer_cursors WHERE node_id=?),0),COALESCE((SELECT last_seq FROM peer_cursors WHERE node_id=?),0)`, string(id), string(id)).Scan(&online, &rec.LastSeq)
		rec.Online = online
	}
	if err != nil {
		p.Close()
		return PairedPeer{}, nil, err
	}
	p.generation = p.gate.generation
	p.gate.started++
	p.order = p.gate.started
	return rec, p, nil
}

// ObserveOutbound commits reachability and optional path evidence in observation order.
// Incoming traffic only updates last_seen_at. A canceled operation adds no evidence.
func (p *PeerSession) ObserveOutbound(ctx context.Context, online bool, update func() error) error {
	return p.Apply(ctx, func() error {
		if p.order < p.gate.observed {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if update != nil {
			if err := update(); err != nil {
				return err
			}
		}
		if err := p.key.store.SetPeerOnline(ctx, p.key.id, online); err != nil {
			return err
		}
		p.gate.observed = p.order
		return nil
	})
}

// Apply executes a local mutation only while the original pairing exists.
// The callback must not start another session or pair the same peer.
func (p *PeerSession) Apply(ctx context.Context, fn func() error) error {
	p.gate.mu.Lock()
	defer p.gate.mu.Unlock()
	if p.closed.Load() || p.generation != p.gate.generation {
		return errors.New("storage: peer session changed")
	}
	var exists int
	if err := p.key.store.mediaDB.QueryRowContext(ctx, `SELECT 1 FROM paired_peers WHERE node_id = ?`, string(p.key.id)).Scan(&exists); err != nil {
		return err
	}
	return fn()
}

// RetryUnpairedCleanup resumes an explicit removal after a partial failure.
// Never run cleanup if a new binding was installed after the missing-row read.
func (s *Store) RetryUnpairedCleanup(ctx context.Context, id identity.NodeID, fn func() error) error {
	p := s.retainPeerGate(id)
	defer p.Close()
	p.gate.mu.Lock()
	defer p.gate.mu.Unlock()
	paired, err := s.isPairedPeer(ctx, id)
	if err != nil {
		return err
	}
	if paired {
		return errors.New("storage: peer session changed")
	}
	return fn()
}

// replacePeerSession invalidates outstanding operations before any reset step.
func (s *Store) replacePeerSession(id identity.NodeID, fn func() error) error {
	p := s.retainPeerGate(id)
	defer p.Close()
	p.gate.mu.Lock()
	defer p.gate.mu.Unlock()
	p.gate.generation++
	return fn()
}
