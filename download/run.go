package download

import (
	"context"
	"crypto/sha1" // BitTorrent v1 fixes the wire identifier to SHA-1.
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/YuanZhe-99/MyGo-MediaCore/safefs"
)

// pauseMobile stops active transfers immediately, even if the database writer is busy.
// Notes: the scheduler retains the hold beyond the callback deadline until persistence succeeds.
func (q *Queue) pauseMobile() {
	q.activeMu.Lock()
	q.timeoutPending = true
	for _, stop := range q.active {
		stop()
	}
	q.activeMu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	if err := q.persistMobilePause(ctx); err != nil {
		q.Wake()
	}
}

// persistMobilePause serializes the timeout write with dispatch and explicit resume.
// Notes: release activeMu during backoff and recheck the flag so late retries cannot re-pause a resumed task.
func (q *Queue) persistMobilePause(ctx context.Context) error {
	return retryBusy(ctx, func() error {
		q.activeMu.Lock()
		defer q.activeMu.Unlock()
		if !q.timeoutPending {
			return nil
		}
		_, err := q.db.ExecContext(ctx, `UPDATE download_tasks SET state='paused',reason='timeout' WHERE state IN ('queued','running','waiting_wifi')`)
		if err == nil {
			q.timeoutPending = false
		}
		return err
	})
}

// retryBusy backs off only on transient SQLite writer contention. Shutdown interrupts the wait.
func retryBusy(ctx context.Context, work func() error) error {
	for pause := 25 * time.Millisecond; ; pause = min(time.Second, pause*2) {
		err := work()
		var sqliteErr interface{ Code() int }
		if !errors.As(err, &sqliteErr) || (sqliteErr.Code()&255 != 5 && sqliteErr.Code()&255 != 6) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pause):
		}
	}
}

// writeState keeps a temporary busy writer from abandoning a startup or final transition.
func (q *Queue) writeState(ctx context.Context, stmt string, args ...any) error {
	return retryBusy(ctx, func() error { _, e := q.db.ExecContext(ctx, stmt, args...); return e })
}

// Run owns the scheduler until cancellation. It sleeps without a timer when idle.
// Notes: launch once after the host opens its store, then join before closing the database.
func (q *Queue) Run(ctx context.Context, engine *Engine) error {
	if e := q.writeState(ctx, `UPDATE download_tasks SET state=CASE state WHEN 'running' THEN 'queued' ELSE 'completed' END,payload=CASE WHEN state='seeding' THEN NULL ELSE payload END WHERE state IN ('running','seeding')`); e != nil {
		return e
	}
	q.Cleanup(ctx)
	ctx, stop := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer stop()
	q.Wake()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-q.wake:
		}
		if ctx.Err() != nil {
			return nil
		}
		if err := q.persistMobilePause(ctx); err != nil {
			return err
		}
		available := engine.available()
		settings := engine.settings()
		limit := min(8, max(1, settings.Concurrency))
		if !available {
			q.activeMu.Lock()
			for _, cancel := range q.active {
				cancel()
			}
			q.activeMu.Unlock()
			if e := q.writeState(ctx, `UPDATE download_tasks SET state='waiting_wifi' WHERE state='queued'`); e != nil {
				return e
			}
			continue
		}
		if e := q.writeState(ctx, `UPDATE download_tasks SET state='queued' WHERE state='waiting_wifi'`); e != nil {
			return e
		}
		var pending []Task
		e := retryBusy(ctx, func() error {
			rows, e := q.db.QueryContext(ctx, `SELECT id,library FROM download_tasks WHERE state IN ('queued','publishing') ORDER BY rowid LIMIT 16`)
			if e != nil {
				return e
			}
			defer rows.Close()
			pending = pending[:0]
			for rows.Next() {
				var task Task
				if e = rows.Scan(&task.ID, &task.LibraryID); e != nil {
					return e
				}
				pending = append(pending, task)
			}
			return rows.Err()
		})
		if e != nil {
			return e
		}
		for _, task := range pending {
			id := task.ID
			q.activeMu.Lock()
			if q.timeoutPending || len(q.active) >= limit {
				q.activeMu.Unlock()
				break
			}
			if q.active[id] != nil {
				q.activeMu.Unlock()
				continue
			}
			child, cancel := context.WithCancel(ctx)
			q.active[id] = cancel
			q.activeMu.Unlock()
			wg.Go(func() {
				q.runOne(child, engine, id)
				cancel()
				q.activeMu.Lock()
				delete(q.active, id)
				q.activeMu.Unlock()
				q.Wake()
				// A cancellation may have won before the claim returned any row.
				finish, done := context.WithTimeout(context.Background(), 8*time.Second)
				defer done()
				q.cleanupTask(finish, task.LibraryID, id)
			})
		}
	}
}

// job is private to a worker. Only the task projection is used in API responses.
type job struct {
	Task
	owner   string
	source  Request
	lib     Library
	stage   *os.Root
	rel     string
	seeding bool
	link    func(*os.Root, string, string) error // Per-job filesystem fault injection.
}

// runOne claims a task once, observes cancellation and keeps publication retries read-only.
func (q *Queue) runOne(ctx context.Context, engine *Engine, id string) {
	var j job
	var payload []byte
	j.ID = id
	e := retryBusy(ctx, func() error {
		return q.db.QueryRowContext(ctx, `UPDATE download_tasks SET state=CASE WHEN state='queued' THEN 'running' ELSE state END,reason='' WHERE id=? AND state IN ('queued','publishing') RETURNING owner,request,library,state,payload`, id).Scan(&j.owner, &j.RequestID, &j.LibraryID, &j.State, &payload)
	})
	if e != nil {
		return
	}
	j.lib, e = q.library(ctx, j.owner, j.LibraryID)
	if e == nil && j.State == Running {
		j.source, e = q.decode("task/"+j.owner, j.LibraryID, j.RequestID, payload)
	}
	if e == nil {
		e = q.execute(ctx, engine, &j)
	}
	if j.stage != nil {
		_ = j.stage.Close()
	}
	finish, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	state, reason := Completed, ""
	if e != nil && j.State != Seeding && j.State != Completed {
		state, reason = Failed, sourceError(e)
		switch {
		case j.State == Publishing:
			state = ImportFailed
		case errors.Is(e, ErrForbidden):
			state = Cancelled
		case errors.Is(e, ErrGuarded):
			state = Paused
		case errors.Is(e, ErrWiFi) || !engine.available():
			state = WaitingWiFi
		case ctx.Err() != nil:
			state = Queued
		}
	}
	_ = q.writeState(finish, `UPDATE download_tasks SET state=?,reason=?,payload=CASE WHEN ? IN ('completed','cancelled') THEN NULL ELSE payload END WHERE id=? AND state=?`, state, reason, state, id, j.State)
}

// current prevents a worker from committing into a remounted, moved or revoked library.
func (q *Queue) current(ctx context.Context, j *job) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	lib, e := q.library(ctx, j.owner, j.LibraryID)
	if e != nil {
		return e
	}
	if lib.Root != j.lib.Root {
		return ErrGuarded
	}
	var present int
	if e := q.db.QueryRowContext(ctx, `SELECT 1 FROM download_tasks WHERE id=? AND owner=? AND library=? AND state IN ('running','publishing','seeding')`, j.ID, j.owner, j.LibraryID).Scan(&present); e != nil {
		if errors.Is(e, sql.ErrNoRows) {
			return ErrForbidden
		}
		return e
	}
	return nil
}

// execute keeps authorization and network checks live even when the remote transfer stalls.
func (q *Queue) execute(ctx context.Context, engine *Engine, j *job) error {
	if !validID(j.ID) || len(j.ID) != 32 {
		return ErrInvalid
	}
	ctx, stop := context.WithCancelCause(ctx)
	var watcher sync.WaitGroup
	defer watcher.Wait()
	defer stop(nil)
	snapshot := *j
	watcher.Go(func() {
		tick := time.NewTicker(2 * time.Second)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				if !engine.available() {
					stop(ErrWiFi)
					return
				}
				if e := q.current(ctx, &snapshot); e != nil {
					stop(e)
					return
				}
			}
		}
	})
	if j.State == Publishing {
		return q.publish(ctx, j)
	}
	if err := j.source.validate(); err != nil {
		return err
	}
	link := len(j.source.Torrent) == 0 && !strings.HasPrefix(strings.ToLower(j.source.URI), "magnet:")
	c, e := engine.acquire(ctx, q.host.StateDir, link, j.owner == "")
	if e != nil {
		return e
	}
	defer engine.release(c)
	if e = q.current(ctx, j); e != nil {
		return e
	}
	if c == nil || !c.external {
		if e = q.openStage(j, true); e != nil {
			return e
		}
	}
	report := func(done, total int64) error {
		if done == j.Done && total == j.Total {
			return ctx.Err()
		}
		j.Done, j.Total = done, total
		result, err := q.db.ExecContext(ctx, `UPDATE download_tasks SET done=?,total=? WHERE id=? AND state=?`, done, total, j.ID, j.State)
		if err != nil {
			return err
		}
		if n, _ := result.RowsAffected(); n != 1 {
			return ErrConflict
		}
		return nil
	}
	finished := func(seeding bool) error {
		if c != nil && c.external {
			return nil
		}
		if e := q.current(ctx, j); e != nil {
			return e
		}
		update, err := q.db.ExecContext(ctx, `UPDATE download_tasks SET state='publishing' WHERE id=? AND state='running'`, j.ID)
		if err != nil {
			return err
		}
		if n, _ := update.RowsAffected(); n != 1 {
			return ErrConflict
		}
		j.State = Publishing
		j.seeding = seeding
		return q.publish(ctx, j)
	}
	client := engine.http
	if client == nil {
		client = publicClient()
		defer client.CloseIdleConnections()
	}
	e = func() error {
		task, finish, err := q.beginTransfer(ctx, "download")
		if err != nil {
			return err
		}
		end := sync.OnceFunc(finish)
		defer end()
		if c == nil {
			return direct(task, client, j.stage, j.source.URI, engine.settings().DownloadBPS, report)
		}
		return engine.transfer(task, client, c, j, report, func(seeding bool) error {
			// A seeding job still serves data while its local copy is published.
			if !seeding {
				end()
			}
			return finished(seeding)
		})
	}()
	if c == nil && e == nil {
		e = finished(false)
	}
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	return e
}

// stageParent opens only the private downloads subtree of an existing, healthy library.
// Notes: all deletion is relative to this handle and limited to a single validated task ID.
func (q *Queue) stageParent(lib Library, create bool) (*os.Root, error) {
	folder := q.host.Staging
	if folder == "" || folder == "." || folder == ".." || strings.ContainsAny(folder, "/\\:\x00") || !filepath.IsLocal(folder) {
		return nil, ErrStorage
	}
	fi, e := os.Lstat(lib.Root)
	if lib.Guarded || !filepath.IsAbs(lib.Root) || e != nil || !fi.IsDir() {
		return nil, ErrGuarded
	}
	r, e := os.OpenRoot(lib.Root)
	if e != nil {
		return nil, ErrGuarded
	}
	defer r.Close()
	rel := ""
	for _, part := range []string{folder, "downloads"} {
		rel = filepath.Join(rel, part)
		if create {
			if e = r.Mkdir(rel, 0700); e != nil && !errors.Is(e, os.ErrExist) {
				return nil, ErrStorage
			}
		}
		fi, e = r.Lstat(rel)
		if e != nil || !fi.IsDir() {
			return nil, ErrStorage
		}
	}
	return r.OpenRoot(rel)
}

// stageRecord authenticates private receipts against the device, root, library, task and record name.
// Notes: even a directory with a plausible task ID cannot authorize its own deletion or import.
func (q *Queue) stageRecord(j *job, name string, data []byte) ([]byte, error) {
	a, err := q.payloadCipher(false)
	if err != nil {
		return nil, err
	}
	key := []byte("stage/" + j.LibraryID + "/" + j.ID + "/" + name + "\x00" + j.lib.Root)
	if data == nil {
		fi, err := j.stage.Lstat(name)
		if err != nil {
			return nil, err
		}
		if !fi.Mode().IsRegular() || fi.Size() > 2048 {
			return nil, ErrStorage
		}
		b, err := j.stage.ReadFile(name)
		if err != nil {
			return nil, ErrStorage
		}
		return a.Open(nil, nil, b, key)
	}
	tmp := ".receipt-" + NewID()
	f, err := j.stage.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return nil, ErrStorage
	}
	_, err = f.Write(a.Seal(nil, nil, data, key))
	if errors.Join(err, f.Sync(), f.Close()) != nil || j.stage.Rename(tmp, name) != nil {
		_ = j.stage.Remove(tmp)
		return nil, ErrStorage
	}
	return data, nil
}

// openStage validates each ancestor and authenticates an existing stage before any writer starts.
func (q *Queue) openStage(j *job, create bool) error {
	if !validID(j.ID) || len(j.ID) != 32 || j.LibraryID != j.lib.LibraryID {
		return ErrInvalid
	}
	parent, e := q.stageParent(j.lib, create)
	if e != nil {
		return e
	}
	defer parent.Close()
	fresh := false
	if create {
		e = parent.Mkdir(j.ID, 0700)
		fresh = e == nil
		if e != nil && !errors.Is(e, os.ErrExist) {
			return ErrStorage
		}
	}
	fi, e := parent.Lstat(j.ID)
	if e != nil || !fi.IsDir() {
		return ErrStorage
	}
	stage, e := parent.OpenRoot(j.ID)
	if e != nil {
		return ErrStorage
	}
	j.stage = stage
	var owner []byte
	if fresh {
		owner = []byte(j.ID)
	}
	if b, err := q.stageRecord(j, ".owner", owner); err != nil || string(b) != j.ID {
		stage.Close()
		j.stage = nil
		if fresh {
			_ = parent.Remove(j.ID)
		}
		return ErrStorage
	}
	e = fs.WalkDir(stage.FS(), ".", func(p string, d fs.DirEntry, e error) error {
		if e != nil || d.Type()&os.ModeSymlink != 0 || !d.IsDir() && !d.Type().IsRegular() {
			return ErrStorage
		}
		return nil
	})
	if e != nil {
		stage.Close()
		j.stage = nil
		return e
	}
	j.rel = filepath.Join(q.host.Staging, "downloads", j.ID)
	return nil
}

// Cleanup reconciles interrupted seeding and grants removed by SQL triggers, even without Wi-Fi.
// Side effects: cancels workers whose records vanished and reclaims only authenticated, idle stages.
func (q *Queue) Cleanup(ctx context.Context) {
	if q.host.Libraries == nil {
		return
	}
	libs, err := q.host.Libraries(ctx, "")
	if err != nil {
		return
	}
	for _, lib := range libs {
		if ctx.Err() != nil {
			return
		}
		parent, err := q.stageParent(lib, false)
		if err != nil {
			continue
		}
		entries, err := fs.ReadDir(parent.FS(), ".")
		parent.Close()
		if err != nil {
			continue
		}
		for _, entry := range entries {
			if entry.IsDir() {
				q.cleanupTask(ctx, lib.LibraryID, entry.Name())
			}
		}
	}
}

// cleanupTask leaves resumable data, active handles, unknown directories and all library files alone.
func (q *Queue) cleanupTask(ctx context.Context, library, id string) {
	if !validID(id) || len(id) != 32 {
		return
	}
	var state, libID string
	err := q.db.QueryRowContext(ctx, `SELECT state,library FROM download_tasks WHERE id=?`, id).Scan(&state, &libID)
	if !errors.Is(err, sql.ErrNoRows) && (err != nil || libID != library || state != Completed && state != Cancelled && state != cleared) {
		return
	}
	q.activeMu.Lock()
	stop := q.active[id]
	q.activeMu.Unlock()
	if stop != nil {
		if errors.Is(err, sql.ErrNoRows) {
			stop()
		}
		return
	}
	lib, err := q.library(ctx, "", library)
	if err != nil {
		return
	}
	parent, err := q.stageParent(lib, false)
	if err != nil {
		return
	}
	defer parent.Close()
	fi, err := parent.Lstat(id)
	if err != nil || !fi.IsDir() {
		return
	}
	stage, err := parent.OpenRoot(id)
	if err != nil {
		return
	}
	j := job{Task: Task{ID: id, LibraryID: library}, lib: lib, stage: stage}
	defer stage.Close()
	owner, err := q.stageRecord(&j, ".owner", nil)
	if err != nil || string(owner) != id {
		return
	}
	// Keep proof until the last entry is gone so an interrupted cleanup can resume.
	entries, err := fs.ReadDir(stage.FS(), ".")
	if err != nil {
		return
	}
	for _, entry := range entries {
		if ctx.Err() != nil || entry.Name() != ".owner" && stage.RemoveAll(entry.Name()) != nil {
			return
		}
	}
	if current, err := parent.Lstat(id); err == nil && current.IsDir() && os.SameFile(fi, current) {
		if stage.Remove(".owner") == nil {
			stage.Close()
			_ = parent.Remove(id)
		}
	}
}

// linkFile uses the confined filesystem unless a job emulates a volume without links.
func (j *job) linkFile(root *os.Root, src, dst string) error {
	if j.link != nil {
		return j.link(root, src, dst)
	}
	return root.Link(src, dst)
}

// checkStage revalidates both open directory identities before passing paths to the host.
func (q *Queue) checkStage(ctx context.Context, j *job, root *os.Root) error {
	if err := q.current(ctx, j); err != nil {
		return err
	}
	for _, dir := range []*os.Root{root, j.stage} {
		pinned, e1 := dir.Stat(".")
		current, e2 := os.Lstat(dir.Name())
		if e1 != nil || e2 != nil || !current.IsDir() || !os.SameFile(pinned, current) {
			return ErrGuarded
		}
	}
	return nil
}

// publicationReceipt remembers alternate hard-link names and verified copies across interrupted scans.
type publicationReceipt struct {
	Destination, Temporary, Digest string
	Size, Modified                 int64
	Identity                       string
}

// samePublication checks that the observed regular file has not been replaced or changed.
func samePublication(prior, current os.FileInfo) bool {
	return prior.Mode().IsRegular() && current.Mode().IsRegular() && os.SameFile(prior, current) &&
		prior.Size() == current.Size() && prior.ModTime().Equal(current.ModTime())
}

// inspectCopy reads the identity and optional digest from the same confined handle.
// A missing file number always requires a digest for the private copy.
// Notes: check the directory entry on both sides of the read, including replay after a restart.
func inspectCopy(ctx context.Context, dir *os.Root, name string, prior os.FileInfo, hash bool) (string, string, error) {
	f, err := dir.Open(name)
	if err != nil {
		return "", "", ErrStorage
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil || !samePublication(prior, fi) {
		return "", "", ErrConflict
	}
	id := nativeFileIdentity(f, fi)
	var digest string
	if hash || id == "" {
		h := sha256.New()
		buf := make([]byte, 1<<20)
		for {
			if err := ctx.Err(); err != nil {
				return "", "", err
			}
			n, err := f.Read(buf)
			_, _ = h.Write(buf[:n])
			if err == io.EOF {
				break
			}
			if err != nil {
				return "", "", ErrStorage
			}
		}
		digest = hex.EncodeToString(h.Sum(nil))
	}
	if current, err := dir.Lstat(name); err != nil || !samePublication(fi, current) {
		return "", "", ErrConflict
	}
	return id, digest, nil
}

// sameIdentity also recognizes earlier authenticated receipts that recorded only the file number.
func (c publicationReceipt) sameIdentity(id string) bool {
	_, number, ok := strings.Cut(id, ":")
	return id != "" && (c.Identity == id || ok && c.Identity == number)
}

// matches verifies a prior copy. A private random temporary can rely on the authenticated digest.
// An ambiguous public file must remain untouched until its identity can be established.
func (c *publicationReceipt) matches(ctx context.Context, dir *os.Root, name string) (bool, error) {
	fi, err := dir.Lstat(name)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, ErrStorage
	}
	if !fi.Mode().IsRegular() || fi.Size() != c.Size || fi.ModTime().UnixNano() != c.Modified {
		return false, nil
	}
	id, digest, err := inspectCopy(ctx, dir, name, fi, true)
	if err != nil || digest != c.Digest {
		return false, err
	}
	if id == "" || c.Identity == "" {
		if name == ".copy-"+c.Temporary {
			// Recover a newly available ID only while the authenticated copy is still private.
			if c.Identity == "" {
				c.Identity = id
			}
			return true, nil
		}
		return false, ErrConflict
	}
	return c.sameIdentity(id), nil
}

// rememberPublication saves only validated relative names and file metadata under the task key.
func (q *Queue) rememberPublication(j *job, record string, receipt publicationReceipt) error {
	b, err := json.Marshal(receipt)
	if err != nil {
		return ErrStorage
	}
	_, err = q.stageRecord(j, record, b)
	return err
}

// publicationName preserves the original name when free and disambiguates repeated torrent basenames.
func publicationName(name, id, token string, attempt int) string {
	base := filepath.Base(name)
	if attempt == 0 {
		return base
	}
	ext := filepath.Ext(base)
	stem := strings.TrimSuffix(base, ext)
	suffix := id[:8]
	if attempt > 1 {
		suffix += "-" + token[:8]
	}
	if attempt > 2 {
		suffix += "-" + strconv.Itoa(attempt)
	}
	tail := " (" + suffix + ")" + ext
	for len(stem)+len(tail) > 245 {
		_, n := utf8.DecodeLastRuneInString(stem)
		stem = stem[:len(stem)-n]
	}
	return stem + tail
}

// publishFile links a regular file or publishes a verified copy without ever replacing a destination.
// Side effects: a copy is prepared in private staging, then journaled before the no-replace move.
func (q *Queue) publishFile(ctx context.Context, j *job, root *os.Root, name string) (string, error) {
	old := filepath.Join(j.rel, name)
	src, err := j.stage.Lstat(name)
	if err != nil || !src.Mode().IsRegular() {
		return "", ErrStorage
	}
	h := sha256.Sum256([]byte(name))
	token := hex.EncodeToString(h[:])
	record := ".published-" + token
	var receipt publicationReceipt
	if b, err := q.stageRecord(j, record, nil); err == nil {
		if json.Unmarshal(b, &receipt) != nil || !component(receipt.Destination) || !mediaName(receipt.Destination) {
			return "", ErrStorage
		}
		if q.host.ValidatePath != nil && q.host.ValidatePath(receipt.Destination) != nil {
			return "", ErrInvalid
		}
		if err := q.checkStage(ctx, j, root); err != nil {
			return "", err
		}
		tmp := ".copy-" + receipt.Temporary
		if receipt.Temporary == "" {
			if fi, err := root.Lstat(receipt.Destination); err == nil && fi.Mode().IsRegular() && os.SameFile(src, fi) {
				return receipt.Destination, nil
			}
		} else if !validID(receipt.Temporary) || len(receipt.Temporary) != 32 {
			return "", ErrStorage
		} else if _, err := j.stage.Lstat(tmp); errors.Is(err, os.ErrNotExist) {
			if match, err := receipt.matches(ctx, root, receipt.Destination); err != nil {
				return "", err
			} else if match {
				return receipt.Destination, nil
			}
			// The old destination was removed or replaced. Leave the new occupant alone.
			receipt = publicationReceipt{}
		} else if err != nil {
			return "", ErrStorage
		} else if match, err := receipt.matches(ctx, j.stage, tmp); err != nil || !match {
			return "", ErrStorage
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", ErrStorage
	}
	for attempt := 0; attempt < 64; attempt++ {
		dst := publicationName(name, j.ID, token, attempt)
		if !component(dst) || q.host.ValidatePath != nil && q.host.ValidatePath(dst) != nil {
			return "", ErrInvalid
		}
		if fi, err := root.Lstat(dst); err == nil {
			if fi.Mode().IsRegular() && os.SameFile(src, fi) {
				return dst, nil
			}
			continue
		} else if !errors.Is(err, os.ErrNotExist) {
			return "", ErrStorage
		}
		if err := q.checkStage(ctx, j, root); err != nil {
			return "", err
		}
		if current, err := root.Lstat(old); err != nil || !current.Mode().IsRegular() || !os.SameFile(src, current) {
			return "", ErrStorage
		}
		if receipt.Temporary == "" {
			if attempt > 0 {
				if err := q.rememberPublication(j, record, publicationReceipt{Destination: dst}); err != nil {
					return "", ErrStorage
				}
			}
			if err := j.linkFile(root, old, dst); err == nil {
				return dst, nil
			} else if errors.Is(err, os.ErrExist) {
				continue
			} else if q.host.CopyVerified == nil {
				return "", ErrStorage
			}
			if err := q.checkStage(ctx, j, root); err != nil {
				return "", err
			}
			receipt.Temporary = NewID()
			tmp := ".copy-" + receipt.Temporary
			tmpPath := filepath.Join(j.stage.Name(), tmp)
			if err := q.host.CopyVerified(ctx, filepath.Join(j.stage.Name(), name), tmpPath); err != nil {
				return "", ErrStorage
			}
			fi, err := j.stage.Lstat(tmp)
			if err != nil || !fi.Mode().IsRegular() || fi.Size() != src.Size() {
				return "", ErrStorage
			}
			receipt.Size, receipt.Modified = fi.Size(), fi.ModTime().UnixNano()
			receipt.Identity, receipt.Digest, err = inspectCopy(ctx, j.stage, tmp, fi, true)
			if err != nil {
				return "", err
			}
		}
		receipt.Destination = dst
		if err := q.rememberPublication(j, record, receipt); err != nil {
			return "", ErrStorage
		}
		if err := q.checkStage(ctx, j, root); err != nil {
			return "", err
		}
		tmp := ".copy-" + receipt.Temporary
		fi, err := j.stage.Lstat(tmp)
		if err != nil || !fi.Mode().IsRegular() || fi.Size() != receipt.Size || fi.ModTime().UnixNano() != receipt.Modified {
			return "", ErrStorage
		}
		id, digest, err := inspectCopy(ctx, j.stage, tmp, fi, receipt.Identity == "")
		if err != nil {
			return "", err
		}
		if id == "" || receipt.Identity == "" {
			if digest != receipt.Digest {
				return "", ErrStorage
			}
		} else if !receipt.sameIdentity(id) {
			return "", ErrStorage
		}
		if err := safefs.LinkOrMoveNoOverwrite(filepath.Join(j.stage.Name(), tmp), filepath.Join(root.Name(), dst)); errors.Is(err, os.ErrExist) {
			continue
		} else if err != nil {
			return "", ErrStorage
		}
		// A filesystem without exclusive rename or links may perform a verified exclusive copy.
		published, err := root.Lstat(dst)
		if err != nil || !published.Mode().IsRegular() || published.Size() != receipt.Size {
			return "", ErrStorage
		}
		if !os.SameFile(fi, published) || published.ModTime().UnixNano() != receipt.Modified {
			id, digest, err := inspectCopy(ctx, root, dst, published, true)
			if err != nil || digest != receipt.Digest {
				return "", ErrConflict
			}
			receipt.Identity, receipt.Modified = id, published.ModTime().UnixNano()
			if err := q.rememberPublication(j, record, receipt); err != nil {
				return "", ErrStorage
			}
		}
		return dst, nil
	}
	return "", ErrConflict
}

// publish links only finished media and never opens a published inode for further writes.
// Notes: failed indexing leaves the task in import_failed. Retry replays only this step.
func (q *Queue) publish(ctx context.Context, j *job) error {
	if j.stage == nil {
		if e := q.openStage(j, false); e != nil {
			return e
		}
	}
	var names []string
	e := fs.WalkDir(j.stage.FS(), ".", func(p string, d fs.DirEntry, e error) error {
		if e != nil || d.Type()&os.ModeSymlink != 0 {
			return ErrStorage
		}
		if p == "." {
			return nil
		}
		if d.IsDir() {
			if !component(d.Name()) {
				return ErrInvalid
			}
			return nil
		}
		if !mediaName(p) {
			return nil
		}
		fi, e := d.Info()
		if e != nil || !fi.Mode().IsRegular() || !component(d.Name()) {
			return ErrStorage
		}
		if fi.Size() > 0 {
			names = append(names, filepath.FromSlash(p))
		}
		return nil
	})
	if e != nil {
		return e
	}
	if len(names) == 0 {
		return ErrInvalid
	}
	r, e := os.OpenRoot(j.lib.Root)
	if e != nil {
		return ErrGuarded
	}
	defer r.Close()
	paths := make([]string, 0, len(names))
	files := make([]os.FileInfo, 0, len(names))
	for _, name := range names {
		dst, err := q.publishFile(ctx, j, r, name)
		if err != nil {
			return err
		}
		fi, err := r.Lstat(dst)
		if err != nil || !fi.Mode().IsRegular() {
			return ErrStorage
		}
		paths = append(paths, filepath.Join(j.lib.Root, dst))
		files = append(files, fi)
	}
	// Scanning can take minutes. Recheck identities before binding local file IDs.
	checkFiles := func() error {
		if err := q.checkStage(ctx, j, r); err != nil {
			return err
		}
		for i, prior := range files {
			fi, err := r.Lstat(filepath.Base(paths[i]))
			if err != nil || !samePublication(prior, fi) {
				return ErrConflict
			}
		}
		return nil
	}
	if e = checkFiles(); e != nil {
		return e
	}
	if q.host.Imported != nil {
		if e = q.host.Imported(ctx, j.LibraryID, paths); e != nil {
			return e
		}
		if e = checkFiles(); e != nil {
			return e
		}
	}
	if q.host.Indexed != nil {
		if e = q.host.Indexed(ctx, j.ID, j.LibraryID, paths); e != nil {
			return e
		}
		if e = checkFiles(); e != nil {
			return e
		}
	}
	next := Completed
	if j.seeding {
		next = Seeding
	}
	res, e := q.db.ExecContext(ctx, `UPDATE download_tasks SET state=?,payload=NULL WHERE id=? AND state='publishing'`, next, j.ID)
	if e != nil {
		return e
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return ErrConflict
	}
	j.State = next
	return nil
}

// transfer uses a loopback broker for managed downloads. NAS jobs stay on the explicitly selected NAS.
func (e *Engine) transfer(ctx context.Context, client *http.Client, c *rpc, j *job, report progress, finished func(bool) error) error {
	s := e.settings()
	if s.Validate() != nil {
		return ErrInvalid
	}
	opts := s.taskOptions()
	if !c.external {
		opts["dir"] = j.stage.Name()
	} else {
		opts["max-download-limit"] = strconv.FormatInt(s.DownloadBPS, 10)
		opts["max-upload-limit"] = strconv.FormatInt(s.UploadBPS, 10)
	}
	uri := j.source.URI
	mag := strings.HasPrefix(strings.ToLower(uri), "magnet:")
	if !mag && len(j.source.Torrent) == 0 {
		if !c.external {
			addr, close, e := directBridge(ctx, client, uri, j.stage)
			if e != nil {
				return e
			}
			defer close()
			opts["out"] = directName(uri)
			opts["split"] = "1"
			opts["max-tries"] = "2"
			uri = addr
		}
		return c.monitor(ctx, j.ID[:16], "addUri", []any{[]string{uri}}, opts, report, finished)
	}
	var info torrentInfo
	var hash string
	var err error
	if mag {
		hash, info.trackers, err = magnet(uri)
	} else {
		info, err = parseTorrent(j.source.Torrent)
	}
	if err != nil {
		return err
	}
	if c.external {
		if mag {
			return c.monitor(ctx, j.ID[:16], "addUri", []any{[]string{uri}}, opts, report, finished)
		}
		opts["bt-tracker"] = strings.Join(info.trackers, ",")
	} else {
		opts["bt-exclude-tracker"] = "*"
		if mag {
			name := hash + ".torrent"
			if _, err := j.stage.Lstat(name); errors.Is(err, os.ErrNotExist) {
				announce, close, err := e.trackerBridge(ctx, client, info.trackers, len(info.trackers) > 0)
				if err != nil {
					return err
				}
				opts["bt-tracker"] = announce
				opts["bt-metadata-only"] = "true"
				opts["bt-save-metadata"] = "true"
				err = c.monitor(ctx, j.ID[16:], "addUri", []any{[]string{"magnet:?xt=urn:btih:" + hash}}, opts, report, nil)
				close()
				if err != nil {
					return err
				}
				delete(opts, "bt-metadata-only")
				delete(opts, "bt-save-metadata")
			}
			file, err := j.stage.Open(name)
			if err != nil {
				return ErrTransfer
			}
			data, err := readBounded(file, 4<<20)
			file.Close()
			if err != nil {
				return err
			}
			parsed, err := parseMetainfo(data, false)
			if err != nil {
				return err
			}
			sum := sha1.Sum(parsed.info)
			if hex.EncodeToString(sum[:]) != hash {
				return ErrInvalid
			}
			info.info = parsed.info
			info.private = parsed.private
		}
		announce, close, err := e.trackerBridge(ctx, client, info.trackers, info.private)
		if err != nil {
			return err
		}
		defer close()
		opts["bt-tracker"] = announce
	}
	clean := append([]byte("d4:info"), info.info...)
	clean = append(clean, 'e')
	return c.monitor(ctx, j.ID[:16], "addTorrent", []any{base64.StdEncoding.EncodeToString(clean), []string{}}, opts, report, finished)
}

// monitor follows a single GID until completion, including magnet metadata handoff and seeding.
func (c *rpc) monitor(ctx context.Context, gid, method string, args []any, opts map[string]string, report progress, finished func(bool) error) error {
	opts["gid"] = gid
	var actual string
	if e := c.call(ctx, method, &actual, append(args, opts)...); e != nil {
		return e
	}
	if actual != gid {
		return ErrEngine
	}
	terminal := false
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		if !terminal {
			_ = c.call(cleanup, "forceRemove", nil, gid)
		}
		_ = c.call(cleanup, "removeDownloadResult", nil, gid)
	}()
	poll := time.NewTicker(400 * time.Millisecond)
	defer poll.Stop()
	for {
		var status struct {
			Status, CompletedLength, TotalLength, Seeder string
			FollowedBy                                   []string
		}
		if err := c.call(ctx, "tellStatus", &status, gid, []string{"status", "totalLength", "completedLength", "seeder", "followedBy"}); err != nil {
			return err
		}
		done, _ := strconv.ParseInt(status.CompletedLength, 10, 64)
		total, _ := strconv.ParseInt(status.TotalLength, 10, 64)
		if err := report(done, total); err != nil {
			return err
		}
		if status.Status == "complete" && c.external && len(status.FollowedBy) > 0 {
			gid = status.FollowedBy[0]
			continue
		}
		if status.Status == "complete" || status.Status == "active" && status.Seeder == "true" && total > 0 && done == total {
			if finished != nil {
				if err := finished(status.Status == "active" && status.Seeder == "true"); err != nil {
					return err
				}
				finished = nil
			}
			if status.Status == "complete" {
				terminal = true
				return nil
			}
		}
		switch status.Status {
		case "active", "waiting", "paused":
		default:
			terminal = true
			return ErrTransfer
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-poll.C:
		}
	}
}
