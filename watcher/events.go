package watcher

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/safefs"
	"github.com/fsnotify/fsnotify"
)

const (
	reviewInterval = time.Hour
	retryInterval  = 15 * time.Minute
	maxDirty       = 4096
	maxWatches     = 8192
)

// RootsChanged requests reconciliation after a library root is attached or detached.
func (w *Watcher) RootsChanged() {
	if w != nil {
		select {
		case w.rootsChanged <- struct{}{}:
		default:
		}
	}
}

// watchRoot binds filesystem events to the library that registered the root.
type watchRoot struct {
	id   identity.LibraryID
	path string
}

// eventLoop owns all native handles for one uninterrupted Run invocation.
type eventLoop struct {
	*Watcher
	fs      *fsnotify.Watcher
	dirs    map[string]bool
	roots   map[watchRoot]bool
	dirty   map[string]bool
	partial bool
	events  <-chan fsnotify.Event
	failure <-chan struct{}
	stop    context.CancelFunc
	done    chan struct{}
}

// closeSource joins the event reader before replacing the native watcher.
func (e *eventLoop) closeSource() {
	if e.fs != nil {
		e.stop()
		_ = e.fs.Close()
		<-e.done
		e.fs, e.events, e.failure = nil, nil, nil
	}
}

// openSource drains both native channels even while Add, Remove or a scan is
// blocked. Dropping excess events always requests a rate-limited repair.
func (e *eventLoop) openSource(parent context.Context) {
	e.closeSource()
	watch, err := fsnotify.NewWatcher()
	e.partial = err != nil
	if err != nil {
		return
	}
	// Keep draining during a synchronous Add even if the caller cancels.
	ctx, stop := context.WithCancel(context.WithoutCancel(parent))
	events := make(chan fsnotify.Event, maxDirty)
	failure := make(chan struct{}, 1)
	done := make(chan struct{})
	e.fs, e.events, e.failure, e.stop, e.done = watch, events, failure, stop, done
	go func() {
		defer close(done)
		defer close(events)
		for {
			select {
			case <-ctx.Done():
				return
			case ev, ok := <-watch.Events:
				if !ok {
					return
				}
				select {
				case events <- ev:
					continue
				default:
				}
			case _, ok := <-watch.Errors:
				if !ok {
					return
				}
			}
			select {
			case failure <- struct{}{}:
			default:
			}
		}
	}()
}

// Run watches directories until cancellation. Only changed paths receive quiet
// samples. A slow reconciliation repairs lost events and silent network mounts.
func (w *Watcher) Run(ctx context.Context) {
	// A rapid hide/show sequence must not repeatedly walk a network mount.
	w.mu.Lock()
	delay := time.Until(w.lastReview.Add(30 * time.Second))
	w.mu.Unlock()
	if delay > 0 {
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
	if ctx.Err() != nil {
		return
	}
	w.mu.Lock()
	clear(w.pending)
	clear(w.missing)
	w.mu.Unlock()
	e := eventLoop{Watcher: w, dirty: make(map[string]bool)}
	defer e.closeSource()
	e.listen(ctx, e.reload)
}

// listen schedules root reviews independently of quiet samples for changed files.
func (e *eventLoop) listen(ctx context.Context, reload func(context.Context, bool)) {
	reload(ctx, true)
	review := time.NewTimer(reviewInterval)
	defer review.Stop()
	var quiet, repair <-chan time.Time
	for ctx.Err() == nil {
		if quiet == nil && len(e.dirty) > 0 {
			quiet = time.After(e.pollInterval)
		}
		if e.partial && repair == nil {
			repair = time.After(retryInterval)
		}
		select {
		case <-ctx.Done():
			return
		case <-e.rootsChanged:
			reload(ctx, false)
		case <-review.C:
			reload(ctx, true)
			review.Reset(reviewInterval)
			repair = nil
		case <-repair:
			reload(ctx, true)
			review.Reset(reviewInterval)
			repair = nil
		case <-e.failure:
			e.partial = true
		case ev, ok := <-e.events:
			if !ok {
				e.closeSource()
				e.partial = true
				continue
			}
			if ev.Op&(fsnotify.Create|fsnotify.Write|fsnotify.Rename|fsnotify.Remove) != 0 {
				path := filepath.Clean(ev.Name)
				if e.dirs[path] && ev.Op&(fsnotify.Rename|fsnotify.Remove|fsnotify.Create) == 0 {
					continue
				}
				if e.dirs[path] || isWatchedExt(path) || ev.Has(fsnotify.Create) && !shouldSkipDir(filepath.Base(path)) {
					e.mark(path)
				}
			}
		case <-quiet:
			quiet = nil
			e.flush(ctx)
		}
	}
}

// flush samples the paths accumulated during one quiet interval.
func (e *eventLoop) flush(ctx context.Context) {
	batch := e.dirty
	e.dirty = make(map[string]bool)
	for r := range e.roots {
		var files []string
	paths:
		for p := range batch {
			if ctx.Err() != nil {
				return
			}
			if p == r.path {
				e.partial = true
				continue
			}
			if !isUnderRoot(p, r.path) {
				continue
			}
			// A parent review already samples its subtree, including removals.
			// Counting a child event again would bypass the stability interval.
			for dir := filepath.Dir(p); isUnderRoot(dir, r.path) && dir != r.path; dir = filepath.Dir(dir) {
				if batch[dir] {
					continue paths
				}
			}
			info, err := os.Lstat(p)
			if e.dirs[p] || err == nil && info.IsDir() && !shouldSkipDir(info.Name()) {
				e.review(ctx, r, p, false)
			} else if isWatchedExt(p) {
				files = append(files, p)
			}
		}
		if len(files) != 0 {
			if !e.observePaths(ctx, r.id, r.path, files) {
				e.partial = true
			} else {
				e.mu.Lock()
				for _, p := range files {
					if _, ok := e.pending[p]; ok || e.missing[p] > 0 {
						e.mark(p)
					}
				}
				e.mu.Unlock()
			}
		}
	}
}

// mark bounds event storms. Excess paths are recovered by the next review.
func (e *eventLoop) mark(path string) {
	if e.dirty[path] {
		return
	}
	if len(e.dirty) >= maxDirty {
		e.partial = true
		return
	}
	e.dirty[path] = true
}

// queuePending schedules the next quiet sample without a permanent ticker.
func (e *eventLoop) queuePending(root string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for p := range e.pending {
		if isUnderRoot(p, root) {
			e.mark(p)
		}
	}
	for p := range e.missing {
		if isUnderRoot(p, root) {
			e.mark(p)
		}
	}
}

// reload registers new roots and periodically replaces stale OS handles.
func (e *eventLoop) reload(ctx context.Context, full bool) {
	libs, err := e.store.ListLibraries(ctx)
	if err != nil {
		e.partial = true
		return
	}
	if full || e.dirs == nil {
		e.mu.Lock()
		e.lastReview = time.Now()
		e.mu.Unlock()
		e.openSource(ctx)
		e.dirs = make(map[string]bool)
		clear(e.dirty)
	}
	e.mu.Lock()
	baseline := !e.initialized
	e.mu.Unlock()
	roots := make(map[watchRoot]bool)
	for _, lib := range libs {
		if ctx.Err() != nil {
			return
		}
		for _, path := range lib.Roots {
			r := watchRoot{lib.LibraryID, filepath.Clean(path)}
			roots[r] = true
			if full || !e.roots[r] {
				e.review(ctx, r, r.path, baseline)
			}
		}
	}
	for r := range e.roots {
		if !roots[r] {
			e.detach(r.path)
		}
	}
	e.roots = roots
	if ctx.Err() == nil {
		e.mu.Lock()
		e.initialized = true
		e.mu.Unlock()
	}
}

// detach releases watches for a removed directory tree.
func (e *eventLoop) detach(path string) {
	for dir := range e.dirs {
		if dir == path || isUnderRoot(dir, path) {
			if e.fs != nil {
				_ = e.fs.Remove(dir)
			}
			delete(e.dirs, dir)
		}
	}
}

// healthy verifies current membership and the persisted marker before using evidence.
func (w *Watcher) healthy(ctx context.Context, r watchRoot, prior int) bool {
	meta, err := w.store.ListLibraryRoots(ctx, r.id)
	if err == nil {
		for _, m := range meta {
			if safefs.SamePath(m.RootPath, r.path) {
				return ctx.Err() == nil && safefs.CheckRootHealth(r.path, m.RootToken, prior).Healthy
			}
		}
	}
	return false
}

// observePaths accepts only explicit absence as negative evidence.
func (w *Watcher) observePaths(ctx context.Context, id identity.LibraryID, root string, paths []string) bool {
	w.mu.Lock()
	gen := w.gen
	w.mu.Unlock()
	rs := rootSnapshot{libID: id, cleanRoot: root, healthy: true, cur: make(map[string]fileSig), paths: make([]string, 0, len(paths))}
	prior := 0
	for _, path := range paths {
		if ctx.Err() != nil || !isUnderRoot(path, root) {
			return false
		}
		st, err := os.Lstat(path)
		if errors.Is(err, os.ErrNotExist) {
			prior = 1
		} else if err != nil || !st.Mode().IsRegular() {
			return false
		} else {
			rs.cur[path] = fileSig{st.Size(), st.ModTime().UnixNano()}
		}
		rs.paths = append(rs.paths, path)
	}
	if !w.healthy(ctx, watchRoot{id, root}, prior) || ctx.Err() != nil {
		return false
	}
	w.apply(ctx, []rootSnapshot{rs}, gen, false)
	return true
}

// review reconciles one subtree at a time. Failed walks cannot establish absence.
func (e *eventLoop) review(ctx context.Context, r watchRoot, path string, baseline bool) {
	if !e.healthy(ctx, r, 0) {
		e.partial = true
		return
	}
	e.mu.Lock()
	gen := e.gen
	e.mu.Unlock()
	rs := rootSnapshot{libID: r.id, cleanRoot: path, healthy: true, cur: make(map[string]fileSig)}
	st, err := os.Lstat(path)
	if path != r.path && errors.Is(err, os.ErrNotExist) {
		e.detach(path)
	} else if err != nil || !st.IsDir() || !e.collect(ctx, path, rs.cur) {
		e.partial = true
		return
	}
	prior := 0
	if len(rs.cur) == 0 && !baseline {
		e.mu.Lock()
		for p := range e.known {
			if isUnderRoot(p, r.path) {
				prior = 1
				break
			}
		}
		e.mu.Unlock()
	}
	if ctx.Err() != nil || !e.healthy(ctx, r, prior) {
		e.partial = true
		return
	}
	e.apply(ctx, []rootSnapshot{rs}, gen, baseline)
	e.queuePending(path)
	if ctx.Err() == nil && path == r.path && e.onReady != nil {
		e.mu.Lock()
		retry := e.interrupted[r.id]
		e.mu.Unlock()
		if retry {
			e.onReady(ctx, r.id)
			if ctx.Err() == nil {
				e.mu.Lock()
				delete(e.interrupted, r.id)
				e.mu.Unlock()
			}
		}
	}
}

// collect reads bounded directory batches and installs each watch before listing.
func (e *eventLoop) collect(ctx context.Context, root string, out map[string]fileSig) bool {
	stack := []string{root}
	remaining := 256
	for len(stack) > 0 && ctx.Err() == nil {
		dir := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if !e.dirs[dir] {
			if e.fs == nil || len(e.dirs) >= maxWatches || e.fs.Add(dir) != nil {
				e.partial = true
			} else {
				e.dirs[dir] = true
			}
		}
		f, err := os.Open(dir)
		if err != nil {
			return false
		}
		for ctx.Err() == nil {
			entries, err := f.ReadDir(256)
			if err == io.EOF {
				break
			}
			if err != nil {
				_ = f.Close()
				return false
			}
			for _, entry := range entries {
				if remaining == 0 {
					select {
					case <-ctx.Done():
						_ = f.Close()
						return false
					case <-time.After(20 * time.Millisecond):
						remaining = 256
					}
				}
				remaining--
				path := filepath.Join(dir, entry.Name())
				if entry.IsDir() {
					if !shouldSkipDir(entry.Name()) {
						stack = append(stack, path)
					}
				} else if entry.Type().IsRegular() && isWatchedExt(entry.Name()) {
					info, err := entry.Info()
					if err != nil || ctx.Err() != nil {
						_ = f.Close()
						return false
					}
					out[path] = fileSig{info.Size(), info.ModTime().UnixNano()}
				}
			}
		}
		_ = f.Close()
	}
	return ctx.Err() == nil
}
