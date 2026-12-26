// Package watcher monitors registered library roots with a debounced file
// stability check so newly copied, modified, or vanished local and NAS media
// files trigger rescans only after settling across quietPolls observations.
package watcher

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/safefs"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// Test seam mirroring probe so tests can inject transient walk errors.
var walkDirFn = filepath.WalkDir

type fileSig struct {
	size    int64
	mtimeNs int64
}

type pendingState struct {
	sig        fileSig
	quietPolls int
}

// Watcher polls configured library roots and fires onReady only after newly
// added, modified, or vanished video/NFO files settle across quietPolls
// consecutive observations on healthy roots.
type Watcher struct {
	mu           sync.Mutex
	store        *storage.Store
	quietPolls   int
	onReady      func(context.Context, identity.LibraryID)
	known        map[string]fileSig
	knownGen     map[string]uint64
	forgottenGen map[string]uint64
	pending      map[string]pendingState
	missing      map[string]int
	gen          uint64
	initialized  bool
	pollInterval time.Duration
	rootsChanged chan struct{}
	lastReview   time.Time
	interrupted  map[identity.LibraryID]bool
}

// New creates a Watcher for store that invokes onReady whenever a library has
// newly stabilized additions, edits, or removals.
// Inputs: store, pollInterval (defaults to 5s), quietPolls (defaults to 2), onReady callback.
func New(store *storage.Store, pollInterval time.Duration, quietPolls int, onReady func(context.Context, identity.LibraryID)) *Watcher {
	if pollInterval <= 0 {
		pollInterval = 5 * time.Second
	}
	if quietPolls <= 0 {
		quietPolls = 2
	}
	return &Watcher{
		store:        store,
		quietPolls:   quietPolls,
		onReady:      onReady,
		known:        map[string]fileSig{},
		knownGen:     map[string]uint64{},
		forgottenGen: map[string]uint64{},
		pending:      map[string]pendingState{},
		missing:      map[string]int{},
		pollInterval: pollInterval,
		rootsChanged: make(chan struct{}, 1),
		interrupted:  make(map[identity.LibraryID]bool),
	}
}

// RecordKnown registers path's current on-disk signature as already observed so
// a subsequent Poll does not re-trigger onReady (suppressing sync feedback loops).
// Inputs: path to a file just written or moved into place by sync or organize.
// Side effects: updates internal watcher tracking under mutex.
func (w *Watcher) RecordKnown(path string) {
	clean := filepath.Clean(path)
	st, err := os.Stat(clean)
	if err != nil || st.IsDir() {
		return
	}
	sig := fileSig{size: st.Size(), mtimeNs: st.ModTime().UnixNano()}
	w.mu.Lock()
	w.gen++
	w.known[clean] = sig
	w.knownGen[clean] = w.gen
	delete(w.forgottenGen, clean)
	delete(w.pending, clean)
	delete(w.missing, clean)
	w.mu.Unlock()
}

// Forget removes path from the watcher's known, pending, and missing maps so a
// subsequent Poll does not report its intentional removal as a vanishing file
// (suppressing sync feedback loops).
// Inputs: path just removed or moved away by sync or organize.
// Side effects: updates internal watcher tracking under mutex.
func (w *Watcher) Forget(path string) {
	clean := filepath.Clean(path)
	w.mu.Lock()
	w.gen++
	delete(w.known, clean)
	delete(w.knownGen, clean)
	delete(w.pending, clean)
	delete(w.missing, clean)
	w.forgottenGen[clean] = w.gen
	w.mu.Unlock()
}

type walkErrors struct {
	rootErr bool
	paths   map[string]bool
	dirs    []string
}

func (e *walkErrors) covers(cleanPath string) bool {
	if e.rootErr {
		return true
	}
	if e.paths[cleanPath] {
		return true
	}
	for _, d := range e.dirs {
		if isUnderRoot(cleanPath, d) || cleanPath == d {
			return true
		}
	}
	return false
}

type rootSnapshot struct {
	libID     identity.LibraryID
	cleanRoot string
	healthy   bool
	cur       map[string]fileSig
	errored   walkErrors
	paths     []string // Non-nil limits negative evidence to these exact files.
}

// Poll performs one stability observation pass across all library roots and
// returns the LibraryIDs that became ready and triggered onReady.
// Notes: filesystem walks and onReady callbacks execute strictly outside w.mu
// so RecordKnown, Forget, and synchronous scans invoked from onReady never
// deadlock.
func (w *Watcher) Poll(ctx context.Context) ([]identity.LibraryID, error) {
	libs, err := w.store.ListLibraries(ctx)
	if err != nil {
		return nil, err
	}

	w.mu.Lock()
	snapGen := w.gen
	initialized := w.initialized
	knownPaths := make([]string, 0, len(w.known))
	for p := range w.known {
		knownPaths = append(knownPaths, p)
	}
	w.mu.Unlock()

	snaps := make([]rootSnapshot, 0, len(libs))
	for _, lib := range libs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		rootsMeta, err := w.store.ListLibraryRoots(ctx, lib.LibraryID)
		if err != nil {
			return nil, err
		}
		for _, root := range lib.Roots {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			cleanRoot := filepath.Clean(root)
			expectedToken := ""
			for _, rm := range rootsMeta {
				if safefs.SamePath(rm.RootPath, cleanRoot) {
					expectedToken = rm.RootToken
					break
				}
			}
			priorKnown := 0
			for _, p := range knownPaths {
				if isUnderRoot(p, cleanRoot) {
					priorKnown++
				}
			}
			health := safefs.CheckRootHealth(cleanRoot, expectedToken, priorKnown)
			if !health.Healthy {
				snaps = append(snaps, rootSnapshot{libID: lib.LibraryID, cleanRoot: cleanRoot, healthy: false})
				continue
			}
			cur, werrState, werr := snapshotRoot(ctx, cleanRoot)
			if werr != nil {
				return nil, werr
			}
			if initialized && priorKnown > 0 && len(cur) == 0 && !werrState.rootErr {
				// Re-verify health in case the mount disappeared right as WalkDir started.
				if !safefs.CheckRootHealth(cleanRoot, expectedToken, priorKnown).Healthy {
					snaps = append(snaps, rootSnapshot{libID: lib.LibraryID, cleanRoot: cleanRoot, healthy: false})
					continue
				}
			}
			snaps = append(snaps, rootSnapshot{
				libID:     lib.LibraryID,
				cleanRoot: cleanRoot,
				healthy:   true,
				cur:       cur,
				errored:   werrState,
			})
		}
	}

	return w.apply(ctx, snaps, snapGen, !initialized), nil
}

// apply merges complete or path-limited observations and dispatches outside the lock.
func (w *Watcher) apply(ctx context.Context, snaps []rootSnapshot, snapGen uint64, baseline bool) []identity.LibraryID {
	w.mu.Lock()
	if baseline {
		for _, rs := range snaps {
			if !rs.healthy {
				continue
			}
			for p, sig := range rs.cur {
				if w.knownGen[p] > snapGen || w.forgottenGen[p] > snapGen {
					continue
				}
				w.known[p] = sig
			}
		}
		w.initialized = true
		w.pruneForgottenLocked(snapGen)
		w.mu.Unlock()
		return nil
	}

	readyLibs := map[identity.LibraryID]bool{}
	for _, rs := range snaps {
		if !rs.healthy {
			// Root offline or unhealthy (missing, empty mount, marker mismatch, I/O error):
			// retain known/pending safely and never report vanishing files.
			continue
		}
		for p := range w.pending {
			if rs.paths != nil {
				break
			}
			if !isUnderRoot(p, rs.cleanRoot) || rs.errored.covers(p) || w.knownGen[p] > snapGen {
				continue
			}
			if _, stillThere := rs.cur[p]; !stillThere {
				delete(w.pending, p)
			}
		}
		for p, sig := range rs.cur {
			if w.forgottenGen[p] > snapGen || w.knownGen[p] > snapGen {
				continue
			}
			delete(w.missing, p)
			if prev, ok := w.known[p]; ok && prev == sig {
				// A return to the baseline breaks any run of identical changed samples.
				delete(w.pending, p)
				continue
			}
			ps, exists := w.pending[p]
			if !exists || ps.sig != sig {
				w.pending[p] = pendingState{sig: sig, quietPolls: 1}
				continue
			}
			ps.quietPolls++
			if ps.quietPolls >= w.quietPolls {
				w.known[p] = sig
				delete(w.pending, p)
				readyLibs[rs.libID] = true
			} else {
				w.pending[p] = ps
			}
		}
		if !rs.errored.rootErr {
			missing := func(p string) {
				if !isUnderRoot(p, rs.cleanRoot) {
					return
				}
				if _, stillThere := rs.cur[p]; stillThere {
					return
				}
				if w.knownGen[p] > snapGen || rs.errored.covers(p) {
					return
				}
				delete(w.pending, p)
				if _, ok := w.known[p]; !ok {
					return
				}
				w.missing[p]++
				if w.missing[p] >= w.quietPolls {
					delete(w.known, p)
					delete(w.knownGen, p)
					delete(w.missing, p)
					readyLibs[rs.libID] = true
				}
			}
			if rs.paths != nil {
				for _, p := range rs.paths {
					missing(p)
				}
			} else {
				for p := range w.known {
					missing(p)
				}
			}
		}
	}
	w.pruneForgottenLocked(snapGen)

	triggered := make([]identity.LibraryID, 0, len(readyLibs))
	for lid := range readyLibs {
		triggered = append(triggered, lid)
	}
	sort.Slice(triggered, func(i, j int) bool { return triggered[i] < triggered[j] })
	onReady := w.onReady
	w.mu.Unlock()

	for _, lid := range triggered {
		if onReady != nil {
			onReady(ctx, lid)
			if ctx.Err() != nil {
				w.mu.Lock()
				w.interrupted[lid] = true
				w.mu.Unlock()
			}
		}
	}
	return triggered
}

func (w *Watcher) pruneForgottenLocked(snapGen uint64) {
	for p, g := range w.forgottenGen {
		if g <= snapGen {
			delete(w.forgottenGen, p)
		}
	}
}

func isUnderRoot(cleanPath, cleanRoot string) bool {
	prefix := cleanRoot
	if !strings.HasSuffix(prefix, string(filepath.Separator)) {
		prefix += string(filepath.Separator)
	}
	if runtime.GOOS == "windows" || runtime.GOOS == "darwin" {
		return strings.HasPrefix(strings.ToLower(cleanPath), strings.ToLower(prefix))
	}
	return strings.HasPrefix(cleanPath, prefix)
}

func snapshotRoot(ctx context.Context, root string) (map[string]fileSig, walkErrors, error) {
	out := map[string]fileSig{}
	we := walkErrors{paths: map[string]bool{}}
	cleanRoot := filepath.Clean(root)
	st, err := os.Stat(cleanRoot)
	if err != nil || !st.IsDir() {
		we.rootErr = true
		return out, we, nil
	}
	walkErr := walkDirFn(cleanRoot, func(path string, d fs.DirEntry, err error) error {
		if cerr := ctx.Err(); cerr != nil {
			return cerr
		}
		cleanPath := filepath.Clean(path)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return err
			}
			if cleanPath == cleanRoot {
				we.rootErr = true
			} else {
				we.paths[cleanPath] = true
				if d == nil || d.IsDir() {
					we.dirs = append(we.dirs, cleanPath)
				}
			}
			return nil
		}
		if d == nil {
			return nil
		}
		if d.IsDir() {
			if shouldSkipDir(d.Name()) && cleanPath != cleanRoot {
				return filepath.SkipDir
			}
			return nil
		}
		if !isWatchedExt(d.Name()) {
			return nil
		}
		fi, infoErr := d.Info()
		if infoErr != nil {
			we.paths[cleanPath] = true
			return nil
		}
		out[cleanPath] = fileSig{size: fi.Size(), mtimeNs: fi.ModTime().UnixNano()}
		return nil
	})
	if walkErr != nil {
		return nil, we, walkErr
	}
	return out, we, nil
}

func shouldSkipDir(name string) bool {
	if strings.HasPrefix(name, ".") || strings.HasPrefix(name, "@") {
		return true
	}
	switch strings.ToUpper(name) {
	case "$RECYCLE.BIN", "SYSTEM VOLUME INFORMATION":
		return true
	default:
		return false
	}
}

func isWatchedExt(name string) bool {
	if strings.HasSuffix(strings.ToLower(name), domain.Hidden("part")) {
		return false
	}
	switch strings.ToLower(filepath.Ext(name)) {
	case ".mp4", ".mkv", ".mov", ".m4v", ".webm", ".avi", ".wmv", ".ts", ".m2ts", ".nfo":
		return true
	default:
		return false
	}
}
