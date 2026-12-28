package download

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"strings"
)

// requestScope follows the originating client's opaque request across outbox delivery.
type requestScope struct{ peer, library, request string }

// ReviewMagnets checks authorized targets and matches current queue entries without submitting anything.
// Returns a private map keyed by MagnetKey. Do not log or serialize this map.
func (c *Center) ReviewMagnets(ctx context.Context) (Snapshot, map[string]Item, error) {
	c.reviewMu.Lock()
	defer c.reviewMu.Unlock()
	return c.reviewMagnets(ctx)
}

// reviewMagnets reads only this device's own live payloads. Once delivered, peers
// report just request IDs, so retain those associations only while the task is visible.
func (c *Center) reviewMagnets(ctx context.Context) (Snapshot, map[string]Item, error) {
	snap, err := c.Snapshot(ctx)
	if err != nil {
		return Snapshot{}, nil, err
	}
	keys := make(map[requestScope]string)
	for _, item := range snap.Tasks {
		if item.State == Cancelled {
			continue
		}
		id := requestScope{item.Peer, item.LibraryID, item.RequestID}
		if key := c.magnetKeys[id]; key != "" {
			keys[id] = key
		}
	}
	// Fetch active local and unsent requests in one read, including ones added by
	// another surface or before this process started. Never read incoming peer links.
	rows, err := c.Queue.db.QueryContext(ctx, `SELECT '',library,request,payload FROM download_tasks WHERE owner='' AND payload IS NOT NULL
 UNION ALL SELECT peer,library,request,payload FROM download_outbox`)
	if err != nil {
		return Snapshot{}, nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id requestScope
		var raw []byte
		if err = rows.Scan(&id.peer, &id.library, &id.request, &raw); err != nil {
			return Snapshot{}, nil, err
		}
		if keys[id] != "" {
			continue
		}
		scope := "task/"
		if id.peer != "" {
			scope = "out/" + id.peer
		}
		req, e := c.Queue.decode(scope, id.library, id.request, raw)
		if e != nil {
			return Snapshot{}, nil, e
		}
		if len(req.Torrent) > 0 {
			if t, e := parseTorrent(req.Torrent); e == nil {
				hash := sha1.Sum(t.info)
				keys[id] = hex.EncodeToString(hash[:])
			}
		} else if strings.HasPrefix(strings.ToLower(req.URI), "magnet:") {
			if key, e := MagnetKey(req.URI); e == nil {
				keys[id] = key
			}
		}
	}
	if err = rows.Err(); err != nil {
		return Snapshot{}, nil, err
	}
	matches := make(map[string]Item)
	for _, item := range snap.Tasks {
		if key := keys[requestScope{item.Peer, item.LibraryID, item.RequestID}]; key != "" && item.State != Cancelled {
			matches[key] = item
		}
	}
	// A missing task on an unreachable peer is inconclusive. Keep only the private
	// association for its next live response, never project stale task state.
	if len(snap.Unavailable) > 0 {
		for _, d := range snap.Targets {
			if d.Offline {
				for id, key := range c.magnetKeys {
					if id.peer == d.Peer && id.library == d.LibraryID {
						keys[id] = key
					}
				}
			}
		}
	}
	c.magnetKeys = keys
	return snap, matches, nil
}

// ConfirmMagnet rechecks a user-approved candidate, then submits through the normal queue.
// Reuse the same request ID and payload for retries. A duplicate returns the existing item and ErrConflict.
func (c *Center) ConfirmMagnet(ctx context.Context, peer string, r Request) (Item, error) {
	key, err := MagnetKey(r.URI)
	if err != nil || len(r.Torrent) > 0 || !validID(r.RequestID) || !validID(r.LibraryID) {
		return Item{}, ErrInvalid
	}
	if peer == "" && c.Engine.Mobile && c.Engine.NativeBinary == nil {
		return Item{}, ErrEngine
	}
	c.reviewMu.Lock()
	defer c.reviewMu.Unlock()
	snap, matches, err := c.reviewMagnets(ctx)
	if err != nil {
		return Item{}, err
	}
	var chosen Destination
	for _, d := range snap.Targets {
		if d.Peer == peer && d.LibraryID == r.LibraryID {
			chosen = d
			break
		}
	}
	if chosen.LibraryID == "" {
		return Item{}, ErrForbidden
	}
	if chosen.Guarded {
		return Item{}, ErrGuarded
	}
	if existing, ok := matches[key]; ok {
		return existing, ErrConflict
	}
	for _, known := range c.magnetKeys {
		if known == key {
			return Item{}, ErrOffline
		}
	}
	task, err := c.Queue.Dispatch(ctx, peer, r)
	if err != nil {
		return Item{}, err
	}
	c.magnetKeys[requestScope{peer, r.LibraryID, r.RequestID}] = key
	return Item{Task: task, Peer: peer, Library: chosen.Name, Device: chosen.Device, Pending: task.State == Waiting || task.State == Confirming}, nil
}
