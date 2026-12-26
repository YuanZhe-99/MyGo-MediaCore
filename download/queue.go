// Package download runs device-local transfers and delivers requests to paired devices.
// Only the host resolves library IDs, verifies live grants and chooses destinations.
package download

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

// Schema is appended by the host's versioned migration after a checked backup.
const Schema = `
CREATE TABLE download_tasks(
 id TEXT PRIMARY KEY, owner TEXT NOT NULL, request TEXT NOT NULL, library TEXT NOT NULL,
 digest BLOB NOT NULL, payload BLOB, state TEXT NOT NULL, done INTEGER NOT NULL DEFAULT 0,
 total INTEGER NOT NULL DEFAULT 0, reason TEXT NOT NULL DEFAULT '', UNIQUE(owner,request));
CREATE INDEX download_pending ON download_tasks(state);
CREATE TABLE download_outbox(
 request TEXT PRIMARY KEY, peer TEXT NOT NULL, library TEXT NOT NULL, payload BLOB NOT NULL,
 state TEXT NOT NULL, digest BLOB NOT NULL);
CREATE TABLE download_targets(peer TEXT PRIMARY KEY, targets BLOB NOT NULL);
`

// Transfer states are also the public protocol vocabulary.
const (
	Queued       = "queued"
	Running      = "running"
	Paused       = "paused"
	Failed       = "failed"
	Cancelled    = "cancelled"
	Completed    = "completed"
	Seeding      = "seeding"
	Publishing   = "publishing"
	ImportFailed = "import_failed"
	Waiting      = "queued_for_peer"
	Confirming   = "confirming"
	WaitingWiFi  = "waiting_wifi"
	cleared      = "cleared"
)

// Public errors omit paths, source URLs and engine responses.
var (
	ErrInvalid   = errors.New("invalid download request")
	ErrForbidden = errors.New("download permission required")
	ErrGuarded   = errors.New("library is paused")
	ErrConflict  = errors.New("download request conflict")
	ErrOffline   = errors.New("download target unavailable")
	ErrEngine    = errors.New("download engine unavailable")
	ErrTransfer  = errors.New("download failed")
	ErrStorage   = errors.New("download storage unavailable")
	ErrWiFi      = errors.New("waiting for Wi-Fi")
)

// Request has no fields for output paths, headers, arguments or credentials.
type Request struct {
	RequestID string `json:"clientRequestId"`
	LibraryID string `json:"libraryId"`
	URI       string `json:"uri,omitempty"`
	Torrent   []byte `json:"torrent,omitempty"`
}

// Target is the entire public description of a permitted destination.
type Target struct {
	LibraryID string `json:"libraryId"`
	Name      string `json:"name"`
	Guarded   bool   `json:"guarded"`
}

// Library includes a local root that must never cross a peer boundary.
type Library struct {
	Target
	Root string `json:"-"`
}

// Task is a redacted record for the UI and the authenticated wire protocol.
type Task struct {
	ID        string `json:"id"`
	RequestID string `json:"clientRequestId"`
	LibraryID string `json:"libraryId"`
	State     string `json:"state"`
	Done      int64  `json:"completedBytes"`
	Total     int64  `json:"totalBytes"`
	Reason    string `json:"reason,omitempty"`
}

// Host provides current authorization and device-local capabilities.
// Notes: Libraries must return only the caller's permitted libraries. Empty caller means local.
type Host struct {
	StateDir  string
	Staging   string
	Libraries func(context.Context, string) ([]Library, error)
	Peer      func(context.Context, string) (Remote, error)
	// BeginTransfer optionally admits a download or delegation attempt. The queue
	// invokes the returned completion function once, including after refusal.
	BeginTransfer func(context.Context, string) (context.Context, context.CancelFunc, bool)
	Imported      func(ctx context.Context, library string, paths []string) error
	// Indexed records the stable file IDs associated with completed imports for local actions.
	Indexed func(ctx context.Context, task, library string, paths []string) error
	// ValidatePath applies the host's safefs conventions to final, relative paths.
	ValidatePath func(rel string) error
	// CopyVerified provides the host's exclusive, verified copy fallback for volumes without hard links.
	CopyVerified func(ctx context.Context, src, dst string) error
}

// beginTransfer leaves queue inspection and local publication outside network activity.
func (q *Queue) beginTransfer(ctx context.Context, reason string) (context.Context, context.CancelFunc, error) {
	if ctx.Err() != nil || q.host.BeginTransfer == nil {
		return ctx, func() {}, ctx.Err()
	}
	task, finish, ok := q.host.BeginTransfer(ctx, reason)
	if err := task.Err(); err != nil || !ok {
		finish()
		if err == nil {
			err = context.Canceled
		}
		return ctx, func() {}, err
	}
	return task, finish, nil
}

// Queue owns one device's durable task state. The caller owns the database.
type Queue struct {
	db         *sql.DB
	host       Host
	keyMu      sync.Mutex
	aead       cipher.AEAD
	deliveryMu sync.Mutex
	sending    map[string]context.CancelFunc
	activeMu   sync.Mutex
	active     map[string]context.CancelFunc
	wake       chan struct{}
	// timeoutPending is protected by activeMu and blocks new claims until the timeout is durable.
	timeoutPending bool
}

// NewQueue binds a host to the migrated database. Launch Run once to execute tasks.
func NewQueue(db *sql.DB, h Host) *Queue {
	return &Queue{db: db, host: h, sending: map[string]context.CancelFunc{}, active: map[string]context.CancelFunc{}, wake: make(chan struct{}, 1)}
}

// NewID returns an opaque identifier. A retry must retain the original ID.
func NewID() string { var b [16]byte; rand.Read(b[:]); return hex.EncodeToString(b[:]) }

// validID bounds identifiers accepted in path components and database keys.
func validID(id string) bool {
	if len(id) == 0 || len(id) > 80 {
		return false
	}
	for _, c := range id {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_') {
			return false
		}
	}
	return true
}

// payloadCipher keeps the per-device key outside the databases and exported snapshots.
// Side effects: creates the key exclusively on the first write, never on decryption.
func (q *Queue) payloadCipher(create bool) (cipher.AEAD, error) {
	q.keyMu.Lock()
	defer q.keyMu.Unlock()
	if q.aead != nil {
		return q.aead, nil
	}
	if !filepath.IsAbs(q.host.StateDir) {
		return nil, ErrStorage
	}
	root, err := os.OpenRoot(q.host.StateDir)
	if err != nil {
		return nil, ErrStorage
	}
	defer root.Close()
	const keyName = "download.key"
	fi, err := root.Lstat(keyName)
	if create && errors.Is(err, os.ErrNotExist) {
		f, e := root.OpenFile(keyName, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0600)
		if e != nil {
			return nil, ErrStorage
		}
		_, e = io.CopyN(f, rand.Reader, 32)
		if errors.Join(e, f.Sync(), f.Close()) != nil {
			_ = root.Remove(keyName)
			return nil, ErrStorage
		}
		fi, err = root.Lstat(keyName)
	}
	if err != nil || !fi.Mode().IsRegular() || fi.Size() != 32 {
		return nil, ErrStorage
	}
	key, err := root.ReadFile(keyName)
	if err != nil || len(key) != 32 {
		return nil, ErrStorage
	}
	defer clear(key)
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, ErrStorage
	}
	q.aead, err = cipher.NewGCMWithRandomNonce(block)
	return q.aead, err
}

// encode binds the encrypted request to its direction, owner and library.
func (q *Queue) encode(scope string, r Request) ([]byte, []byte, error) {
	a, err := q.payloadCipher(true)
	if err != nil {
		return nil, nil, err
	}
	data, err := json.Marshal(r)
	if err != nil {
		return nil, nil, ErrInvalid
	}
	digest := sha256.Sum256(data)
	return a.Seal(nil, nil, data, []byte(scope+"/"+r.LibraryID+"/"+r.RequestID)), digest[:], nil
}

// decode verifies the database binding before parsing a private source.
func (q *Queue) decode(scope, lib, id string, raw []byte) (Request, error) {
	var r Request
	a, e := q.payloadCipher(false)
	if e != nil {
		return r, e
	}
	data, e := a.Open(nil, nil, raw, []byte(scope+"/"+lib+"/"+id))
	if e != nil || json.Unmarshal(data, &r) != nil || r.RequestID != id || r.LibraryID != lib {
		return Request{}, ErrStorage
	}
	return r, nil
}

// library rechecks both the grant and the guard without exposing unknown libraries.
func (q *Queue) library(ctx context.Context, caller, id string) (Library, error) {
	if q.host.Libraries == nil || !validID(id) {
		return Library{}, ErrForbidden
	}
	libs, e := q.host.Libraries(ctx, caller)
	if e != nil {
		return Library{}, e
	}
	for _, l := range libs {
		if l.LibraryID == id {
			if l.Guarded || !filepath.IsAbs(l.Root) {
				return Library{}, ErrGuarded
			}
			return l, nil
		}
	}
	return Library{}, ErrForbidden
}

// Targets exposes only currently authorized destinations, including their hold status.
func (q *Queue) Targets(ctx context.Context, caller string) ([]Target, error) {
	if q.host.Libraries == nil {
		return nil, ErrForbidden
	}
	libs, e := q.host.Libraries(ctx, caller)
	if e != nil {
		return nil, e
	}
	out := make([]Target, 0, len(libs))
	for _, l := range libs {
		l.Guarded = l.Guarded || !filepath.IsAbs(l.Root)
		out = append(out, l.Target)
	}
	return out, nil
}

// Wake requests an immediate scheduling pass without blocking the caller.
func (q *Queue) Wake() {
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

const fields = `id,request,library,state,done,total,reason`

// readTask decodes a public task without ever fetching its source.
func readTask(row interface{ Scan(...any) error }) (Task, error) {
	var t Task
	e := row.Scan(&t.ID, &t.RequestID, &t.LibraryID, &t.State, &t.Done, &t.Total, &t.Reason)
	return t, e
}

// insertTask implements caller-scoped idempotency, including after a completed row was cleared.
func (q *Queue) insertTask(ctx context.Context, tx *sql.Tx, caller string, r Request) (Task, error) {
	payload, digest, e := q.encode("task/"+caller, r)
	if e != nil {
		return Task{}, e
	}
	_, e = tx.ExecContext(ctx, `INSERT INTO download_tasks(id,owner,request,library,digest,payload,state) VALUES(?,?,?,?,?,?,?) ON CONFLICT(owner,request) DO NOTHING`, NewID(), caller, r.RequestID, r.LibraryID, digest, payload, Queued)
	if e != nil {
		return Task{}, e
	}
	t, e := readTask(tx.QueryRowContext(ctx, `SELECT `+fields+` FROM download_tasks WHERE owner=? AND request=? AND digest=?`, caller, r.RequestID, digest))
	if errors.Is(e, sql.ErrNoRows) {
		return Task{}, ErrConflict
	}
	return t, e
}

// Submit validates authority before reading or replaying a task.
func (q *Queue) Submit(ctx context.Context, caller string, r Request) (Task, error) {
	if _, e := q.library(ctx, caller, r.LibraryID); e != nil {
		return Task{}, e
	}
	if e := r.validate(); e != nil {
		return Task{}, e
	}
	tx, e := q.db.BeginTx(ctx, nil)
	if e != nil {
		return Task{}, e
	}
	defer tx.Rollback()
	t, e := q.insertTask(ctx, tx, caller, r)
	if e != nil {
		return Task{}, e
	}
	if e = tx.Commit(); e == nil {
		q.Wake()
	}
	return t, e
}

// List scopes peer queries to the calling node. The local operator can manage incoming tasks.
func (q *Queue) List(ctx context.Context, caller string) ([]Task, error) {
	permitted := map[string]bool{}
	if caller != "" {
		targets, e := q.Targets(ctx, caller)
		if e != nil {
			return nil, e
		}
		for _, t := range targets {
			permitted[t.LibraryID] = true
		}
	}
	rows, e := q.db.QueryContext(ctx, `SELECT `+fields+` FROM download_tasks WHERE (?='' OR owner=?) AND state<>? ORDER BY rowid DESC`, caller, caller, cleared)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	out := []Task{}
	for rows.Next() {
		t, e := readTask(rows)
		if e != nil {
			return nil, e
		}
		if caller == "" || permitted[t.LibraryID] {
			out = append(out, t)
		}
	}
	return out, rows.Err()
}

// changeState defines the only allowed user transitions. Published tasks never restart a writer.
func changeState(from, action string) string {
	switch action {
	case "pause":
		if from == Queued || from == Running || from == WaitingWiFi {
			return Paused
		}
	case "resume":
		if from == Paused {
			return Queued
		}
	case "retry":
		if from == ImportFailed {
			return Publishing
		}
		if from == Failed {
			return Queued
		}
	case "cancel":
		if from == Publishing {
			return ""
		}
		if from == Seeding {
			return Completed
		}
		if from != Completed && from != cleared {
			return Cancelled
		}
	case "delete":
		if from == Completed || from == Cancelled || from == Failed {
			return cleared
		}
	}
	return ""
}

// Control atomically changes a task and interrupts its owned transfer. No library file is removed.
func (q *Queue) Control(ctx context.Context, caller, id, action string) (Task, error) {
	if action == "resume" {
		if err := q.persistMobilePause(ctx); err != nil {
			return Task{}, err
		}
	}
	t, e := readTask(q.db.QueryRowContext(ctx, `SELECT `+fields+` FROM download_tasks WHERE id=? AND (?='' OR owner=?) AND state<>?`, id, caller, caller, cleared))
	if errors.Is(e, sql.ErrNoRows) {
		return Task{}, ErrForbidden
	}
	if e != nil {
		return Task{}, e
	}
	if _, e = q.library(ctx, caller, t.LibraryID); e != nil {
		return Task{}, e
	}
	next := changeState(t.State, action)
	if next == "" {
		return Task{}, ErrConflict
	}
	if next == Cancelled || next == Completed || next == cleared {
		defer q.cleanupTask(ctx, t.LibraryID, id)
	}
	e = retryBusy(ctx, func() error {
		q.activeMu.Lock()
		defer q.activeMu.Unlock()
		res, err := q.db.ExecContext(ctx, `UPDATE download_tasks SET state=?,reason='',payload=CASE WHEN ? IN ('cancelled','completed','cleared') THEN NULL ELSE payload END WHERE id=? AND state=?`, next, next, id, t.State)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n != 1 {
			return ErrConflict
		}
		if stop := q.active[id]; stop != nil {
			stop()
		}
		return nil
	})
	if e != nil {
		return Task{}, e
	}
	q.Wake()
	t.State, t.Reason = next, ""
	return t, nil
}

// Revoke forgets a removed peer's pending sources and stops its active tasks.
func (q *Queue) Revoke(ctx context.Context, peer string) error {
	if !validID(peer) {
		return ErrInvalid
	}
	// Pair removal can already have deleted these rows through a database trigger.
	// Reconcile after both locks are released, including when DELETE returns no IDs.
	defer q.Cleanup(ctx)
	q.deliveryMu.Lock()
	defer q.deliveryMu.Unlock()
	for k, stop := range q.sending {
		if strings.HasPrefix(k, peer+"/") {
			stop()
		}
	}
	q.activeMu.Lock()
	defer q.activeMu.Unlock()
	tx, e := q.db.BeginTx(ctx, nil)
	if e != nil {
		return e
	}
	defer tx.Rollback()
	for _, s := range []string{`DELETE FROM download_targets WHERE peer=?`, `DELETE FROM download_outbox WHERE peer=?`} {
		if _, e = tx.ExecContext(ctx, s, peer); e != nil {
			return e
		}
	}
	rows, e := tx.QueryContext(ctx, `DELETE FROM download_tasks WHERE owner=? RETURNING id`, peer)
	if e != nil {
		return e
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		if e = rows.Scan(&id); e != nil {
			return e
		}
		if cancel := q.active[id]; cancel != nil {
			cancel()
		}
	}
	if e = rows.Err(); e != nil {
		return e
	}
	return tx.Commit()
}
