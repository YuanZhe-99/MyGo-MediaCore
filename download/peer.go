package download

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"
)

const base = "/peer/v1/downloads/"
const maxWire = 8 << 20

// Register attaches only authenticated handlers. Caller must derive the identity from the pinned session.
func (q *Queue) Register(handle func(string, http.HandlerFunc), caller func(context.Context) string) {
	for _, pattern := range []string{"GET " + base + "targets", "GET " + base + "tasks", "POST " + base + "tasks", "POST " + base + "tasks/{id}/{action}", "DELETE " + base + "tasks/{id}"} {
		handle(pattern, func(w http.ResponseWriter, r *http.Request) {
			owner := caller(r.Context())
			if !validID(owner) {
				http.Error(w, "forbidden", 403)
				return
			}
			out, e := q.serve(r, owner)
			w.Header().Set("Cache-Control", "no-store")
			if e != nil {
				status := http.StatusInternalServerError
				switch {
				case errors.Is(e, ErrInvalid):
					status = 400
				case errors.Is(e, ErrForbidden):
					status = 403
				case errors.Is(e, ErrGuarded):
					status = 423
				case errors.Is(e, ErrConflict):
					status = 409
				}
				http.Error(w, http.StatusText(status), status)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(out)
		})
	}
}

// serve restricts each operation to the authenticated owner, regardless of the request body.
func (q *Queue) serve(r *http.Request, owner string) (any, error) {
	ctx := r.Context()
	if r.URL.RawQuery != "" {
		return nil, ErrInvalid
	}
	if r.Method == http.MethodGet {
		if r.URL.Path == base+"targets" {
			return q.Targets(ctx, owner)
		}
		return q.List(ctx, owner)
	}
	if id := r.PathValue("id"); id != "" {
		if !validID(id) {
			return nil, ErrInvalid
		}
		action := r.PathValue("action")
		if r.Method == http.MethodDelete {
			action = "delete"
		} else if action == "delete" {
			return nil, ErrInvalid
		}
		return q.Control(ctx, owner, id, action)
	}
	var src Request
	if decodeBody(r.Body, &src) != nil {
		return nil, ErrInvalid
	}
	return q.Submit(ctx, owner, src)
}

// decodeBody bounds inputs and requires exactly one object or array of the requested type.
func decodeBody(body io.Reader, dst any) error {
	raw, e := io.ReadAll(io.LimitReader(body, maxWire+1))
	if e != nil || len(raw) > maxWire || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return ErrInvalid
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(dst) != nil || d.Decode(new(any)) != io.EOF {
		return ErrInvalid
	}
	return nil
}

// Remote uses the host's authenticated transport. Address seeds the request URL.
// The transport owns path selection and must never replay a submitted operation.
type Remote struct {
	Client  *http.Client
	Address string
}

// call never forwards a request to a redirected endpoint or reflects transport errors to users.
func (p Remote) call(ctx context.Context, method, path string, src *Request, out any) error {
	if p.Client == nil || p.Address == "" || strings.ContainsAny(p.Address, "/?#@\\") {
		return ErrOffline
	}
	c := *p.Client
	c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	defer c.CloseIdleConnections()
	var body io.Reader
	if src != nil {
		b, e := json.Marshal(src)
		if e != nil || len(b) > maxWire {
			return ErrInvalid
		}
		body = bytes.NewReader(b)
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	r, e := http.NewRequestWithContext(ctx, method, "https://"+p.Address+base+path, body)
	if e != nil {
		return ErrOffline
	}
	if src != nil {
		r.Header.Set("Content-Type", "application/json")
	}
	resp, e := c.Do(r)
	if e != nil {
		return ErrOffline
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case 400:
		return ErrInvalid
	case 401, 403:
		return ErrForbidden
	case 409:
		return ErrConflict
	case 423:
		return ErrGuarded
	case 200:
		if decodeBody(resp.Body, out) == nil {
			return nil
		}
	}
	return ErrOffline
}

// List retrieves this caller's tasks only.
func (p Remote) List(ctx context.Context) ([]Task, error) {
	var ts []Task
	e := p.call(ctx, "GET", "tasks", nil, &ts)
	return ts, e
}

// Control applies a single operation using a task ID, never a file path.
func (p Remote) Control(ctx context.Context, id, action string) (Task, error) {
	if !validID(id) {
		return Task{}, ErrInvalid
	}
	method, path := "POST", "tasks/"+id
	switch action {
	case "pause", "resume", "retry", "cancel":
		path += "/" + action
	case "delete":
		method = "DELETE"
	default:
		return Task{}, ErrInvalid
	}
	var t Task
	e := p.call(ctx, method, path, nil, &t)
	return t, e
}

// Destination adds routing and display metadata known only on the originating device.
type Destination struct {
	Target
	Peer     string `json:"peer,omitempty"`
	Device   string `json:"device,omitempty"`
	Platform string `json:"platform,omitempty"`
	Offline  bool   `json:"offline"`
}

// DefaultTarget prefers a single authorized Mac, then an unambiguous remote or local destination.
// Returns: false when the user must choose among several equally suitable targets.
func DefaultTarget(all []Destination) (Destination, bool) {
	var best Destination
	rank, count := 0, 0
	for _, d := range all {
		if d.Guarded {
			continue
		}
		r := 1
		if d.Peer != "" {
			r = 2
			platform, _, _ := strings.Cut(strings.ToLower(d.Platform), "/")
			switch platform {
			case "macos", "darwin":
				r = 3
			}
		}
		if r > rank {
			best, rank, count = d, r, 1
		} else if r == rank {
			count++
		}
	}
	return best, count == 1
}

// Cached returns the last authorized set for offline selection. It cannot authorize a transfer.
func (q *Queue) Cached(ctx context.Context, peer string) ([]Target, error) {
	var raw []byte
	var ts []Target
	e := q.db.QueryRowContext(ctx, `SELECT targets FROM download_targets WHERE peer=?`, peer).Scan(&raw)
	if errors.Is(e, sql.ErrNoRows) {
		return nil, nil
	}
	if e != nil {
		return nil, e
	}
	if json.Unmarshal(raw, &ts) != nil {
		return nil, ErrStorage
	}
	return ts, nil
}

// Refresh updates a peer's offers and drops outbox entries for explicitly withdrawn grants.
// Notes: a failed connection leaves the last known offers intact. Revoke cancels in-flight refreshes.
func (q *Queue) Refresh(ctx context.Context, peer string) ([]Target, error) {
	if !validID(peer) || q.host.Peer == nil {
		return nil, ErrForbidden
	}
	ctx, cancel := context.WithCancel(ctx)
	key := peer + "/targets/" + NewID()
	q.deliveryMu.Lock()
	q.sending[key] = cancel
	q.deliveryMu.Unlock()
	defer func() { cancel(); q.deliveryMu.Lock(); delete(q.sending, key); q.deliveryMu.Unlock() }()
	p, e := q.host.Peer(ctx, peer)
	var list []Target
	if e == nil {
		e = p.call(ctx, "GET", "targets", nil, &list)
	}
	if e != nil && !errors.Is(e, ErrForbidden) {
		return nil, e
	}
	if e != nil {
		list = []Target{}
	}
	seen := make(map[string]bool)
	for _, t := range list {
		if seen[t.LibraryID] || !validID(t.LibraryID) || len(t.Name) > 1024 {
			return nil, ErrInvalid
		}
		seen[t.LibraryID] = true
	}
	if err := q.cacheOffers(ctx, peer, list); err != nil {
		return nil, err
	}
	return list, e
}

// cacheOffers replaces the last good offers and forgets undelivered sources whose grant was withdrawn.
func (q *Queue) cacheOffers(ctx context.Context, peer string, list []Target) error {
	raw, _ := json.Marshal(list)
	q.deliveryMu.Lock()
	defer q.deliveryMu.Unlock()
	tx, err := q.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `INSERT INTO download_targets(peer,targets) VALUES(?,?) ON CONFLICT(peer) DO UPDATE SET targets=excluded.targets WHERE download_targets.targets<>excluded.targets`, peer, raw); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM download_outbox WHERE peer=? AND library NOT IN (SELECT json_extract(value,'$.libraryId') FROM json_each(?))`, peer, string(raw)); err != nil {
		return err
	}
	return tx.Commit()
}

// offered checks the exact grant including a possible library hold.
func offered(targets []Target, lib string) error {
	for _, t := range targets {
		if t.LibraryID == lib {
			if t.Guarded {
				return ErrGuarded
			}
			return nil
		}
	}
	return ErrForbidden
}

// Dispatch durably queues before sending. An offline target returns a visible pending task.
func (q *Queue) Dispatch(ctx context.Context, peer string, r Request) (Task, error) {
	if peer == "" {
		return q.Submit(ctx, "", r)
	}
	if !validID(peer) || r.validate() != nil {
		return Task{}, ErrInvalid
	}
	targets, e := q.Cached(ctx, peer)
	if e != nil {
		return Task{}, e
	}
	if offered(targets, r.LibraryID) != nil {
		targets, e = q.refreshForDispatch(ctx, peer)
		if e != nil {
			return Task{}, e
		}
	}
	if e = offered(targets, r.LibraryID); e != nil {
		return Task{}, e
	}
	payload, digest, e := q.encode("out/"+peer, r)
	if e != nil {
		return Task{}, e
	}
	q.deliveryMu.Lock()
	res, e := q.db.ExecContext(ctx, `INSERT INTO download_outbox(request,peer,library,payload,state,digest)
 SELECT ?,?,?,?,?,? WHERE EXISTS (SELECT 1 FROM download_targets,json_each(targets) WHERE peer=? AND json_extract(value,'$.libraryId')=?)
 ON CONFLICT(request) DO UPDATE SET request=excluded.request WHERE download_outbox.peer=excluded.peer AND download_outbox.digest=excluded.digest`, r.RequestID, peer, r.LibraryID, payload, Waiting, digest, peer, r.LibraryID)
	q.deliveryMu.Unlock()
	if e != nil {
		return Task{}, e
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return Task{}, ErrConflict
	}
	return q.deliver(ctx, peer, r.RequestID)
}

// refreshForDispatch protects explicit target discovery without waking for UI refreshes.
func (q *Queue) refreshForDispatch(ctx context.Context, peer string) ([]Target, error) {
	ctx, finish, err := q.beginTransfer(ctx, "download-delegation")
	if err != nil {
		return nil, err
	}
	defer finish()
	return q.Refresh(ctx, peer)
}

// Pending identifies the destination of an undelivered task without revealing its contents.
type Pending struct {
	Task
	Peer string `json:"peer"`
}

// Outbox lists both never-sent and unconfirmed requests in submission order.
func (q *Queue) Outbox(ctx context.Context, peer string) ([]Pending, error) {
	rows, e := q.db.QueryContext(ctx, `SELECT request,peer,library,state FROM download_outbox WHERE (?='' OR peer=?) ORDER BY rowid`, peer, peer)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	out := []Pending{}
	for rows.Next() {
		var t Pending
		if e = rows.Scan(&t.RequestID, &t.Peer, &t.LibraryID, &t.State); e != nil {
			return nil, e
		}
		t.ID = t.RequestID
		out = append(out, t)
	}
	return out, rows.Err()
}

// deliver persists uncertainty before the POST. Lost acknowledgments always replay the same key.
func (q *Queue) deliver(ctx context.Context, peer, id string) (Task, error) {
	key := peer + "/task/" + id
	q.deliveryMu.Lock()
	if q.sending[key] != nil {
		q.deliveryMu.Unlock()
		return Task{}, ErrConflict
	}
	ctx, cancel := context.WithCancel(ctx)
	q.sending[key] = cancel
	q.deliveryMu.Unlock()
	defer func() { cancel(); q.deliveryMu.Lock(); delete(q.sending, key); q.deliveryMu.Unlock() }()
	t := Task{ID: id, RequestID: id}
	var raw []byte
	e := q.db.QueryRowContext(ctx, `SELECT library,payload,state FROM download_outbox WHERE peer=? AND request=?`, peer, id).Scan(&t.LibraryID, &raw, &t.State)
	if e != nil {
		return Task{}, e
	}
	ctx, finish, e := q.beginTransfer(ctx, "download-delegation")
	if e != nil {
		return t, e
	}
	defer finish()
	targets, e := q.Refresh(ctx, peer)
	if errors.Is(e, ErrOffline) {
		return t, nil
	}
	if e != nil {
		return t, e
	}
	if e = offered(targets, t.LibraryID); e != nil {
		return t, e
	}
	src, e := q.decode("out/"+peer, t.LibraryID, id, raw)
	if e != nil {
		return t, e
	}
	p, e := q.host.Peer(ctx, peer)
	if e != nil {
		return t, e
	}
	res, e := q.db.ExecContext(ctx, `UPDATE download_outbox SET state=? WHERE peer=? AND request=? AND payload=?`, Confirming, peer, id, raw)
	if e != nil {
		return t, e
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return Task{}, ErrConflict
	}
	prev := t.State
	t.State = Confirming
	var accepted Task
	e = p.call(ctx, "POST", "tasks", &src, &accepted)
	if errors.Is(e, ErrOffline) {
		return t, nil
	}
	if e != nil {
		if errors.Is(e, ErrForbidden) {
			_, _ = q.Refresh(ctx, peer)
		} else if prev == Waiting {
			_, _ = q.db.ExecContext(ctx, `UPDATE download_outbox SET state=? WHERE peer=? AND request=? AND payload=?`, Waiting, peer, id, raw)
			t.State = Waiting
		}
		return t, e
	}
	if !validID(accepted.ID) || accepted.LibraryID != src.LibraryID || accepted.RequestID != id {
		return t, ErrConflict
	}
	_, e = q.db.ExecContext(ctx, `DELETE FROM download_outbox WHERE peer=? AND request=? AND payload=?`, peer, id, raw)
	return accepted, e
}

// Replay resends pending requests after a successful discovery or probe.
func (q *Queue) Replay(ctx context.Context, peer string) error {
	if !validID(peer) {
		return ErrInvalid
	}
	pending, e := q.Outbox(ctx, peer)
	if e != nil {
		return e
	}
	var result error
	for _, t := range pending {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		state, e := q.deliver(ctx, peer, t.ID)
		result = errors.Join(result, e)
		if e == nil && (state.State == Waiting || state.State == Confirming) {
			break
		}
	}
	return result
}

// TakeLocal atomically converts an unsent request to a local task. An empty library discards it.
func (q *Queue) TakeLocal(ctx context.Context, id, library string) (Task, error) {
	return q.takeLocal(ctx, id, library, false)
}

// takeLocal checks the actual encrypted source in the same transaction as the transfer of ownership.
// A direct-only client must leave unsupported work queued for the original peer.
func (q *Queue) takeLocal(ctx context.Context, id, library string, directOnly bool) (Task, error) {
	if library != "" {
		if _, e := q.library(ctx, "", library); e != nil {
			return Task{}, e
		}
	}
	q.deliveryMu.Lock()
	defer q.deliveryMu.Unlock()
	tx, e := q.db.BeginTx(ctx, nil)
	if e != nil {
		return Task{}, e
	}
	defer tx.Rollback()
	var peer, lib string
	var raw []byte
	e = tx.QueryRowContext(ctx, `DELETE FROM download_outbox WHERE request=? AND state=? RETURNING peer,library,payload`, id, Waiting).Scan(&peer, &lib, &raw)
	if errors.Is(e, sql.ErrNoRows) {
		return Task{}, ErrConflict
	}
	if e != nil {
		return Task{}, e
	}
	var t Task
	if library != "" {
		r, e := q.decode("out/"+peer, lib, id, raw)
		if e != nil {
			return Task{}, e
		}
		if directOnly && (len(r.Torrent) > 0 || strings.HasPrefix(strings.ToLower(r.URI), "magnet:")) {
			return Task{}, ErrEngine
		}
		r.LibraryID = library
		t, e = q.insertTask(ctx, tx, "", r)
		if e != nil {
			return Task{}, e
		}
	}
	if e = tx.Commit(); e == nil {
		q.Wake()
	}
	return t, e
}
