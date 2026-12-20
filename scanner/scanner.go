// Package scanner walks local and mounted NAS library roots incrementally,
// extracting catalog codes, media specs, NFO metadata, and companion posters
// without moving or renaming any files.
package scanner

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"
	"unicode"

	"golang.org/x/text/unicode/norm"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/nfo"
	"github.com/YuanZhe-99/MyGo-MediaCore/probe"
	"github.com/YuanZhe-99/MyGo-MediaCore/safefs"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

const (
	// PhaseDiscover indicates the fast first pass counting video files.
	PhaseDiscover = "discover"
	// PhaseScan indicates the per-file indexing pass with known Total.
	PhaseScan = "scan"
	// PhaseReconcile indicates the post-walk missing-file reconciliation pass.
	PhaseReconcile = "reconcile"
	// PhaseDone indicates scan completion.
	PhaseDone = "done"

	maxCoverAssetBytes      int64 = 20 << 20
	maxRecordedScanErrors         = 200
	defaultProgressInterval       = 250 * time.Millisecond
)

// Test seam overrides mirroring probe so tests can inject transient
// walk/probe failures deterministically across Windows, macOS, and Linux.
var (
	walkDirFn  = filepath.WalkDir
	fastHashFn = probe.FastHash
	analyzeFn  = probe.Analyze
)

// ScanProgress reports incremental library scan progress to callers such as
// Task Center or GUI views.
type ScanProgress struct {
	Phase       string `json:"phase"`
	Done        int    `json:"done"`
	Total       int    `json:"total"`
	Percent     int    `json:"percent"`
	CurrentName string `json:"currentName,omitempty"`
}

// ProgressFunc receives throttled scan progress updates along with phase
// boundary transitions (discover start/end, scan 0/total, reconcile, done).
type ProgressFunc func(ScanProgress)

// RootGuardFunc is invoked when a library root fails safefs.CheckRootHealth or
// trips safefs.ShouldTripMassDeleteGuard after a clean walk. Callers (such as
// core) use this to persist sync_library_guards pause warnings and notify peers.
type RootGuardFunc func(root string, h safefs.RootHealth, expected, missing int)

// ScanError records a non-fatal per-file or per-directory error encountered
// while scanning a root, with redacted message text.
type ScanError struct {
	RelPath string `json:"relPath,omitempty"`
	Message string `json:"message"`
}

// ScanOptions configures optional behavior for ScanLibraryWithOptions.
type ScanOptions struct {
	// OnProgress receives throttled ScanProgress updates when non-nil.
	OnProgress ProgressFunc
	// ProgressInterval is the minimum delay between consecutive throttled
	// progress callbacks inside a phase (defaults to 250ms).
	ProgressInterval time.Duration
	// OnRootGuard is called whenever a root is unhealthy or trips the
	// mass-delete guard; zero sync_file_tombstones are emitted for that root.
	OnRootGuard RootGuardFunc
	// ComputeFullHash computes a full streaming SHA-256 content hash for new,
	// changed, or unhashed files. When false (fast-hash-first default for
	// ScanLibraryWithOptions), only probe.FastHash is computed during the scan.
	// ScanLibrary passes ComputeFullHash: true to preserve legacy behavior.
	ComputeFullHash bool
	// Now overrides wall-clock reads for marker timestamps and throttling.
	Now func() time.Time
}

// ScanReport summarizes the outcome of scanning one or more libraries.
type ScanReport struct {
	ScannedFiles      int         `json:"scannedFiles"`
	AddedWorks        int         `json:"addedWorks"`
	UpdatedWorks      int         `json:"updatedWorks"`
	RelinkedFiles     int         `json:"relinkedFiles"`
	OfflineRoots      int         `json:"offlineRoots"`
	UnavailableFiles  int         `json:"unavailableFiles"`
	ReviewPending     int         `json:"reviewPending"`
	SkippedErrors     int         `json:"skippedErrors,omitempty"`
	GuardedRoots      int         `json:"guardedRoots,omitempty"`
	TombstonesEmitted int         `json:"tombstonesEmitted,omitempty"`
	Errors            []ScanError `json:"errors,omitempty"`
}

// Add merges another ScanReport into r.
func (r *ScanReport) Add(other ScanReport) {
	r.ScannedFiles += other.ScannedFiles
	r.AddedWorks += other.AddedWorks
	r.UpdatedWorks += other.UpdatedWorks
	r.RelinkedFiles += other.RelinkedFiles
	r.OfflineRoots += other.OfflineRoots
	r.UnavailableFiles += other.UnavailableFiles
	r.ReviewPending += other.ReviewPending
	r.SkippedErrors += other.SkippedErrors
	r.GuardedRoots += other.GuardedRoots
	r.TombstonesEmitted += other.TombstonesEmitted
	for _, e := range other.Errors {
		if len(r.Errors) >= maxRecordedScanErrors {
			break
		}
		r.Errors = append(r.Errors, e)
	}
}

func (r *ScanReport) recordError(relPath string, err error) {
	r.SkippedErrors++
	if err == nil || len(r.Errors) >= maxRecordedScanErrors {
		return
	}
	r.Errors = append(r.Errors, ScanError{
		RelPath: relPath,
		Message: storage.RedactLog(err.Error()),
	})
}

// ScanLibrary incrementally scans every root directory of lib with full SHA-256
// hashing enabled for new or changed files, committing metadata to media.db
// first and then updating catalog.db availability.
// Inputs: ctx, store, and lib.
// Returns: ScanReport or an error if ctx is cancelled or DB writes fail.
// Side effects: ensures .media-root-id on healthy writable roots, caches
// companion covers in store.AssetsDir(), updates media.db and catalog.db; never
// modifies, moves, or deletes source media files.
func ScanLibrary(ctx context.Context, store *storage.Store, lib storage.Library) (ScanReport, error) {
	return ScanLibraryWithOptions(ctx, store, lib, ScanOptions{ComputeFullHash: true})
}

type rootScanState struct {
	cleanRoot       string
	storedRootPath  string
	caseInsensitive bool
	markerPresent   bool
	expectedToken   string
	priorAvailable  int
	existing        []storage.SyncMediaFile
	existingByRel   map[string]storage.SyncMediaFile
	existingByNorm  map[string][]storage.SyncMediaFile
	erroredPaths    map[string]bool
	erroredDirs     map[string]bool
	dirHasSidecar   map[string]bool
	rootHadWalkErr  bool
	hadDirErr       bool
}

func (rs *rootScanState) normKey(relSlash string) string {
	n := norm.NFC.String(relSlash)
	if rs.caseInsensitive {
		return strings.ToLower(n)
	}
	return n
}

func (rs *rootScanState) isPathErrored(rel string) bool {
	if rs.rootHadWalkErr {
		return true
	}
	key := rs.normKey(filepath.ToSlash(filepath.Clean(rel)))
	if rs.erroredPaths[key] {
		return true
	}
	for dir := range rs.erroredDirs {
		if key == dir || strings.HasPrefix(key, dir+"/") {
			return true
		}
	}
	return false
}

func (rs *rootScanState) matchExisting(relSlash string, fi fs.FileInfo, seen map[identity.FileID]bool) (storage.SyncMediaFile, bool) {
	if ef, ok := rs.existingByRel[relSlash]; ok && !seen[ef.FileID] {
		return ef, true
	}
	cands := rs.existingByNorm[rs.normKey(relSlash)]
	if len(cands) == 0 {
		return storage.SyncMediaFile{}, false
	}
	for _, ef := range cands {
		if seen[ef.FileID] {
			continue
		}
		oldFull := filepath.Join(ef.RootPath, filepath.FromSlash(ef.RelPath))
		oldInfo, statErr := os.Stat(oldFull)
		if statErr == nil && fi != nil && os.SameFile(oldInfo, fi) {
			return ef, true
		}
		// On normalization-preserving filesystems (e.g. NTFS/ext4) a DB row
		// migrated with NFC/NFD differing from disk cannot be opened under the
		// old byte form; match it when the old form is absent and NFC matches.
		if errors.Is(statErr, os.ErrNotExist) && rs.normKey(ef.RelPath) == rs.normKey(relSlash) {
			return ef, true
		}
	}
	return storage.SyncMediaFile{}, false
}

type discoveredFile struct {
	rootIdx  int
	path     string
	relSlash string
	name     string
	size     int64
	mtimeNs  int64
	info     fs.FileInfo
}

type progressEmitter struct {
	fn        ProgressFunc
	interval  time.Duration
	now       func() time.Time
	lastPhase string
	lastEmit  time.Time
}

func newProgressEmitter(opts ScanOptions, now func() time.Time) *progressEmitter {
	iv := opts.ProgressInterval
	if iv <= 0 {
		iv = defaultProgressInterval
	}
	return &progressEmitter{fn: opts.OnProgress, interval: iv, now: now}
}

func (p *progressEmitter) emit(phase string, done, total, percent int, name string, force bool) {
	if p.fn == nil {
		return
	}
	t := p.now()
	if !force && phase == p.lastPhase && !p.lastEmit.IsZero() && t.Sub(p.lastEmit) < p.interval {
		return
	}
	p.lastPhase = phase
	p.lastEmit = t
	p.fn(ScanProgress{
		Phase:       phase,
		Done:        done,
		Total:       total,
		Percent:     percent,
		CurrentName: name,
	})
}

// ScanLibraryWithOptions incrementally scans every root directory of lib using
// a fast discovery pass followed by throttled progress updates, root health
// checks, mass-delete protection, and per-file error resilience.
// Inputs: ctx, store, lib, and opts.
// Returns: ScanReport or an error if ctx is cancelled or DB writes fail.
// Side effects: checks/creates .media-root-id on healthy writable roots, caches
// companion covers (capped at 20 MiB) in store.AssetsDir(), updates media.db
// (including fast_hash and missing_streak) and catalog.db, and emits
// sync_file_tombstones only after missing_streak >= 2 on healthy unguarded
// roots. Never modifies, moves, or deletes source media files.
// Notes: existing files on healthy roots are never marked unavailable before
// walking; missing-file reconciliation runs only after a complete,
// non-cancelled walk across all roots, and paths under errored subtrees are
// never penalized.
func ScanLibraryWithOptions(ctx context.Context, store *storage.Store, lib storage.Library, opts ScanOptions) (ScanReport, error) {
	var report ScanReport
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	prog := newProgressEmitter(opts, nowFn)

	if err := ctx.Err(); err != nil {
		return report, err
	}

	rootsMeta, err := store.ListLibraryRoots(ctx, lib.LibraryID)
	if err != nil {
		return report, err
	}
	allSyncFiles, err := store.ListLibrarySyncFiles(ctx, lib.LibraryID)
	if err != nil {
		return report, err
	}
	allSyncByID := make(map[identity.FileID]storage.SyncMediaFile, len(allSyncFiles))
	for _, sf := range allSyncFiles {
		allSyncByID[sf.FileID] = sf
	}

	if len(lib.Roots) == 0 {
		prior := 0
		for _, sf := range allSyncFiles {
			if sf.Available {
				prior++
			}
		}
		if prior > 0 {
			h := safefs.CheckRootHealth("", "", prior)
			report.GuardedRoots++
			if opts.OnRootGuard != nil {
				opts.OnRootGuard("", h, prior, prior)
			}
		}
		prog.emit(PhaseDone, 0, 0, 100, "", true)
		return report, nil
	}

	// Phase 1: check root health and discover video files across healthy roots.
	prog.emit(PhaseDiscover, 0, 0, 0, "", true)
	var healthyRoots []*rootScanState
	var discovered []discoveredFile

	for _, root := range lib.Roots {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		cleanRoot := filepath.Clean(root)
		storedRoot := cleanRoot
		expectedToken := ""
		rootWasAvailable := true
		for _, rm := range rootsMeta {
			if sameRootPath(rm.RootPath, cleanRoot) {
				storedRoot = rm.RootPath
				expectedToken = rm.RootToken
				rootWasAvailable = rm.Available
				break
			}
		}

		var rootFiles []storage.SyncMediaFile
		priorAvailable := 0
		for _, sf := range allSyncFiles {
			if sameRootPath(sf.RootPath, cleanRoot) {
				rootFiles = append(rootFiles, sf)
				if sf.Available {
					priorAvailable++
				}
			}
		}
		healthPrior := priorAvailable
		if healthPrior == 0 && len(rootFiles) > 0 && !rootWasAvailable {
			// Guard repeated scans of an already-offline empty read-only mountpoint
			// where no .media-root-id marker could be persisted.
			healthPrior = len(rootFiles)
		}

		health := safefs.CheckRootHealth(cleanRoot, expectedToken, healthPrior)
		if !health.Healthy {
			// Unhealthy root (missing, empty mount, marker mismatch, I/O or permission):
			// mark locally unavailable for UI accuracy, emit zero tombstones, and
			// notify the guard callback without incrementing missing_streak.
			if err := store.SetLibraryRootAvailable(ctx, lib.LibraryID, storedRoot, false); err != nil {
				return report, err
			}
			for _, sf := range rootFiles {
				if sf.RootPath != storedRoot && sf.Available {
					if err := store.SetMediaFileAvailable(ctx, sf.FileID, false); err != nil {
						return report, err
					}
				}
			}
			report.OfflineRoots++
			report.GuardedRoots++
			if opts.OnRootGuard != nil {
				opts.OnRootGuard(cleanRoot, health, healthPrior, healthPrior)
			}
			continue
		}

		markerPresent := health.MarkerPresent
		if tok, present, merr := safefs.EnsureRootMarker(cleanRoot); merr == nil {
			markerPresent = present
			if err := store.UpdateLibraryRootMarker(ctx, lib.LibraryID, storedRoot, tok, present, nowFn()); err != nil && !errors.Is(err, sql.ErrNoRows) {
				return report, err
			}
		} else {
			report.recordError(safefs.RootMarkerFilename(), merr)
		}

		if err := store.SetLibraryRootOnlineFlag(ctx, lib.LibraryID, storedRoot); err != nil {
			return report, err
		}

		rs := &rootScanState{
			cleanRoot:       cleanRoot,
			storedRootPath:  storedRoot,
			caseInsensitive: isRootCaseInsensitive(cleanRoot),
			markerPresent:   markerPresent,
			expectedToken:   expectedToken,
			priorAvailable:  priorAvailable,
			existing:        rootFiles,
			existingByRel:   make(map[string]storage.SyncMediaFile, len(rootFiles)),
			existingByNorm:  make(map[string][]storage.SyncMediaFile, len(rootFiles)),
			erroredPaths:    map[string]bool{},
			erroredDirs:     map[string]bool{},
			dirHasSidecar:   map[string]bool{},
		}
		for _, ef := range rootFiles {
			relNorm := filepath.ToSlash(filepath.Clean(ef.RelPath))
			rs.existingByRel[relNorm] = ef
			k := rs.normKey(relNorm)
			rs.existingByNorm[k] = append(rs.existingByNorm[k], ef)
		}
		rootIdx := len(healthyRoots)
		healthyRoots = append(healthyRoots, rs)

		walkErr := walkDirFn(cleanRoot, func(path string, d fs.DirEntry, werr error) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if werr != nil {
				if errors.Is(werr, context.Canceled) || errors.Is(werr, context.DeadlineExceeded) {
					return werr
				}
				if filepath.Clean(path) == cleanRoot {
					rs.rootHadWalkErr = true
					rs.hadDirErr = true
					report.recordError("", werr)
					return nil
				}
				rel, relErr := filepath.Rel(cleanRoot, path)
				relSlash := ""
				if relErr == nil {
					relSlash = filepath.ToSlash(filepath.Clean(rel))
					key := rs.normKey(relSlash)
					rs.erroredPaths[key] = true
					if d == nil || d.IsDir() {
						rs.erroredDirs[key] = true
						rs.hadDirErr = true
					}
				} else {
					rs.rootHadWalkErr = true
					rs.hadDirErr = true
				}
				report.recordError(relSlash, werr)
				return nil
			}
			if d == nil {
				return nil
			}
			name := d.Name()
			if d.IsDir() {
				if shouldSkipDir(name) && filepath.Clean(path) != cleanRoot {
					return filepath.SkipDir
				}
				return nil
			}
			if isSidecarHintFile(name) {
				rs.dirHasSidecar[filepath.Dir(path)] = true
			}
			if !isVideoFile(name) || shouldSkipFile(name) {
				return nil
			}
			rel, err := filepath.Rel(cleanRoot, path)
			if err != nil {
				report.recordError(name, err)
				return nil
			}
			relSlash := filepath.ToSlash(filepath.Clean(rel))
			fi, err := d.Info()
			if err != nil {
				rs.erroredPaths[rs.normKey(relSlash)] = true
				report.recordError(relSlash, err)
				return nil
			}
			discovered = append(discovered, discoveredFile{
				rootIdx:  rootIdx,
				path:     path,
				relSlash: relSlash,
				name:     name,
				size:     fi.Size(),
				mtimeNs:  fi.ModTime().UnixNano(),
				info:     fi,
			})
			prog.emit(PhaseDiscover, len(discovered), len(discovered), 0, name, false)
			return nil
		})
		if walkErr != nil {
			return report, walkErr
		}
	}

	total := len(discovered)
	prog.emit(PhaseScan, 0, total, 0, "", true)

	// Load active local catalog entries once so the fast path can repair missing
	// or stale rows without bumping catalog sequence numbers when already clean.
	catalogByMedia := map[identity.MediaID]storage.CatalogEntry{}
	if catEntries, _, cerr := store.ActiveCatalogSnapshot(ctx, store.LocalNode(), []identity.LibraryID{lib.LibraryID}); cerr == nil {
		for _, ce := range catEntries {
			catalogByMedia[ce.MediaID] = ce
		}
	}
	workCache := map[identity.MediaID]identity.Work{}
	codeLockedCache := map[identity.MediaID]bool{}
	localByStem := map[string][]identity.FileIdentity{}
	localByStemLoaded := false
	ensureLocalIndex := func() {
		if localByStemLoaded {
			return
		}
		localByStemLoaded = true
		edCache := map[identity.MediaID][]identity.Edition{}
		for _, sf := range allSyncFiles {
			if sf.DurationMs <= 0 {
				continue
			}
			w, ok := workCache[sf.MediaID]
			if !ok {
				var gerr error
				w, gerr = store.GetWork(ctx, sf.MediaID)
				if gerr != nil {
					continue
				}
				workCache[sf.MediaID] = w
			}
			if w.Namespace != identity.NamespaceLocal {
				continue
			}
			stem := stripVideoExt(filepath.Base(sf.RelPath))
			normStem := identity.NormalizeLocalStem(stem)
			if normStem == "" {
				continue
			}
			eds, ok := edCache[sf.MediaID]
			if !ok {
				eds, _ = store.ListEditions(ctx, sf.MediaID)
				edCache[sf.MediaID] = eds
			}
			cutKind, partCount := "", 1
			for _, ed := range eds {
				if ed.EditionID == sf.EditionID {
					cutKind = ed.CutKind
					partCount = ed.PartCount
					break
				}
			}
			localByStem[normStem] = append(localByStem[normStem], identity.FileIdentity{
				MediaID:    sf.MediaID,
				Namespace:  identity.NamespaceLocal,
				FileName:   stem,
				CutKind:    cutKind,
				PartNumber: sf.PartNumber,
				PartCount:  partCount,
				DurationMs: sf.DurationMs,
			})
		}
	}

	seenFileID := map[identity.FileID]bool{}
	relinkedIDs := map[identity.FileID]bool{}
	touchedMultiPart := map[identity.MediaID]bool{}

	// Phase 2: index each discovered file; per-file read/probe errors are
	// recorded and skipped without aborting the rest of the library.
	for idx, df := range discovered {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		rs := healthyRoots[df.rootIdx]
		pct := 0
		if total > 0 {
			pct = (idx * 98) / total
		}
		prog.emit(PhaseScan, idx, total, pct, df.name, false)
		if err := ctx.Err(); err != nil {
			return report, err
		}

		ef, existsAtPath := rs.matchExisting(df.relSlash, df.info, seenFileID)
		var nfoPath, coverPath string
		if rs.dirHasSidecar[filepath.Dir(df.path)] {
			nfoPath = nfo.FindCompanionNFO(df.path, rs.cleanRoot)
			coverPath = nfo.FindCompanionCover(df.path, rs.cleanRoot)
		}

		sidecarNewer := false
		if existsAtPath {
			if nfoPath != "" {
				if nfi, err := os.Stat(nfoPath); err == nil && nfi.ModTime().UTC().After(ef.UpdatedAt) {
					sidecarNewer = true
				}
			}
			if coverPath != "" {
				if cfi, err := os.Stat(coverPath); err == nil && cfi.ModTime().UTC().After(ef.UpdatedAt) {
					sidecarNewer = true
				}
			}
		}

		// Incremental fast-path: unchanged size/mtime and unchanged sidecars.
		// Bypass when a file belongs to an uncoded work (without a "code" lock)
		// whose path or companion NFO now resolves a canonical catalog code.
		stem := stripVideoExt(df.name)
		parentBase := ""
		if parentDir := filepath.Dir(df.path); filepath.Clean(parentDir) != rs.cleanRoot {
			parentBase = filepath.Base(parentDir)
		}
		reidentifyLocal := false
		if existsAtPath {
			ce, inCat := catalogByMedia[ef.MediaID]
			nonCanonical := inCat && isNonCanonicalCatalogEntry(ce)
			if (!inCat || strings.TrimSpace(ce.Code) == "" || nonCanonical) && !isCodeLocked(ctx, store, ef.MediaID, codeLockedCache) {
				if parsed, ok := identity.ParseCodeFromRelPath(df.relSlash); ok && parsed.Namespace != identity.NamespaceLocal && parsed.Code != "" {
					reidentifyLocal = true
				} else if nonCanonical {
					reidentifyLocal = true
				} else if nfoPath != "" && !sidecarNewer {
					if parsedNFO, nerr := nfo.ReadFile(nfoPath); nerr == nil && parsedNFO.Code != "" {
						reidentifyLocal = true
					}
				}
			} else if ef.PartNumber == 0 {
				if parsed, ok := identity.ParseCodeFromRelPath(df.relSlash); ok && parsed.Part > 0 {
					reidentifyLocal = true
				}
			}
		}
		if existsAtPath && !reidentifyLocal && ef.SizeBytes == df.size && ef.MtimeNs == df.mtimeNs && !sidecarNewer {
			seenFileID[ef.FileID] = true
			report.ScannedFiles++

			if ef.RootPath != rs.cleanRoot || ef.RelPath != df.relSlash {
				_ = store.UpdateMediaFileLocation(ctx, ef.FileID, rs.cleanRoot, df.relSlash)
			}
			if ef.MissingStreak > 0 || ef.MissingReason != "" {
				if err := store.UpdateMediaFileMissingState(ctx, ef.FileID, 0, ""); err != nil {
					return report, err
				}
			}
			if ef.FastHash == "" {
				fh, _, fhErr := fastHashFn(ctx, df.path)
				if fhErr != nil {
					if ctx.Err() != nil {
						return report, ctx.Err()
					}
					report.recordError(df.relSlash, fhErr)
					continue
				}
				if fh != "" {
					if err := store.UpdateMediaFileFastHash(ctx, ef.FileID, fh); err != nil {
						return report, err
					}
				}
			}
			if opts.ComputeFullHash && ef.ContentHash == "" {
				ch, chErr := probe.HashFile(ctx, df.path)
				if chErr != nil {
					if ctx.Err() != nil {
						return report, ctx.Err()
					}
					report.recordError(df.relSlash, chErr)
					continue
				}
				if ch != "" {
					if err := store.UpdateMediaFileContentHash(ctx, ef.FileID, ch); err != nil {
						return report, err
					}
				}
			}
			if !ef.Available {
				if err := clearTombstoneOnResurrect(ctx, store, lib.LibraryID, ef); err != nil {
					return report, err
				}
				if err := store.SetMediaFileAvailable(ctx, ef.FileID, true); err != nil {
					return report, err
				}
				delete(catalogByMedia, ef.MediaID)
			}
			if ef.PartNumber > 0 {
				touchedMultiPart[ef.MediaID] = true
			}
			if err := ensureCatalogEntry(ctx, store, lib, ef.MediaID, catalogByMedia, workCache); err != nil {
				return report, err
			}
			continue
		}

		// Compute fast fingerprint and probe container metadata; keep going on
		// per-file read/probe errors while preserving any existing DB record.
		fastHash, _, fhErr := fastHashFn(ctx, df.path)
		if fhErr != nil {
			if ctx.Err() != nil {
				return report, ctx.Err()
			}
			rs.erroredPaths[rs.normKey(df.relSlash)] = true
			if existsAtPath {
				seenFileID[ef.FileID] = true
			}
			report.recordError(df.relSlash, fhErr)
			continue
		}
		pinfo, err := analyzeFn(ctx, df.path, opts.ComputeFullHash)
		if err != nil {
			if ctx.Err() != nil {
				return report, ctx.Err()
			}
			rs.erroredPaths[rs.normKey(df.relSlash)] = true
			if existsAtPath {
				seenFileID[ef.FileID] = true
			}
			report.recordError(df.relSlash, err)
			continue
		}
		report.ScannedFiles++

		if !opts.ComputeFullHash && existsAtPath && ef.ContentHash != "" &&
			ef.SizeBytes == pinfo.SizeBytes && ef.MtimeNs == pinfo.MtimeNs &&
			(ef.FastHash == "" || ef.FastHash == fastHash) {
			pinfo.ContentHash = ef.ContentHash
		}

		// Check for moved/renamed file relinking before creating a new Work.
		// Only relink when the candidate's old path is gone from disk so
		// intentional duplicate copies remain separate MediaFiles.
		if !existsAtPath {
			relinkedCand, relinked, rerr := tryRelinkMovedFile(ctx, store, lib, rs.cleanRoot, df, pinfo, fastHash, allSyncByID, seenFileID, relinkedIDs, catalogByMedia, workCache)
			if rerr != nil {
				return report, rerr
			}
			if relinked {
				if parsed, ok := identity.ParseCodeFromRelPath(df.relSlash); ok &&
					parsed.Namespace != identity.NamespaceLocal && parsed.Code != "" &&
					!isCodeLocked(ctx, store, relinkedCand.MediaID, codeLockedCache) {
					if prevW, perr := store.GetWork(ctx, relinkedCand.MediaID); perr == nil && shouldReassignWork(prevW, parsed.Namespace, parsed.Code) {
						if siblings, _ := store.ListMediaFiles(ctx, relinkedCand.MediaID); len(siblings) <= 1 {
							if newMID, merr := store.ReassignWorkIdentity(ctx, relinkedCand.MediaID, parsed.Namespace, parsed.Code, false); merr == nil {
								delete(catalogByMedia, relinkedCand.MediaID)
								delete(workCache, relinkedCand.MediaID)
								delete(catalogByMedia, newMID)
								delete(workCache, newMID)
								_ = ensureCatalogEntry(ctx, store, lib, newMID, catalogByMedia, workCache)
								if parsed.Part > 0 || relinkedCand.PartNumber > 0 {
									touchedMultiPart[newMID] = true
								}
							}
						}
					}
				}
				report.RelinkedFiles++
				continue
			}
		}

		// Parse optional companion NFO and cache companion cover (capped at 20 MiB).
		var nfoMeta nfo.Metadata
		hasNFO := false
		if nfoPath != "" {
			if parsedNFO, nerr := nfo.ReadFile(nfoPath); nerr == nil {
				nfoMeta = parsedNFO
				hasNFO = true
			}
		}
		coverAsset := ""
		if coverPath != "" {
			if cached, cerr := hashOrCacheAsset(coverPath, store.AssetsDir(), !lib.SidecarsInLibrary()); cerr == nil {
				coverAsset = cached
			}
		}

		// Determine whether bytes at an already-indexed path were replaced in place.
		contentChanged := false
		if existsAtPath {
			if ef.ContentHash != "" && pinfo.ContentHash != "" && !strings.EqualFold(ef.ContentHash, pinfo.ContentHash) {
				contentChanged = true
			} else if ef.FastHash != "" && fastHash != "" && ef.FastHash != fastHash {
				contentChanged = true
			} else if ef.SizeBytes > 0 && ef.SizeBytes != pinfo.SizeBytes {
				contentChanged = true
			}
		}

		// Resolve catalog code with ancestor-folder fallback (stopping at cleanRoot).
		fileParsed, matchedRel := identity.ParseCodeFromRelPath(df.relSlash)
		if !matchedRel {
			fileParsed = identity.ParseCode(stem)
		}
		ns, code, part := fileParsed.Namespace, fileParsed.Code, fileParsed.Part
		if part == 0 && existsAtPath && !contentChanged && ef.PartNumber > 0 {
			part = ef.PartNumber
		}
		reviewState := ""
		if hasNFO {
			if len(nfoMeta.ConflictingCodes) > 0 {
				reviewState = "pending"
			} else if nfoMeta.Code != "" {
				if fileParsed.Matched && (fileParsed.Namespace != nfoMeta.Namespace || fileParsed.Code != nfoMeta.Code) {
					reviewState = "pending"
				}
				ns, code = nfoMeta.Namespace, nfoMeta.Code
			}
		}
		if reviewState == "pending" {
			report.ReviewPending++
		}

		timelineProfile := identity.ExtractTimelineProfile(stem)
		releaseTraits := identity.ExtractReleaseTraits(stem)
		if parentBase != "" {
			pp := identity.ExtractTimelineProfile(parentBase)
			if timelineProfile.Variant == "" {
				timelineProfile.Variant = pp.Variant
			}
			if timelineProfile.Cut == "" {
				timelineProfile.Cut = pp.Cut
			}
			if timelineProfile.Projection == "" {
				timelineProfile.Projection = pp.Projection
			}
			pt := identity.ExtractReleaseTraits(parentBase)
			releaseTraits.Special = releaseTraits.Special || pt.Special
			releaseTraits.ChineseSub = releaseTraits.ChineseSub || pt.ChineseSub
		}
		cutKind := identity.CutKindForProfile(timelineProfile)
		if part > 0 {
			cutKind = identity.CutSegmented
		}

		var mid identity.MediaID
		var wantMID identity.MediaID
		if ns != "" && ns != identity.NamespaceLocal && code != "" {
			wantMID, _ = identity.MediaIDForCode(ns, code)
		}
		reidentifiedSplit := false
		if existsAtPath && !contentChanged {
			mid = ef.MediaID
			nfoAmbiguous := hasNFO && len(nfoMeta.ConflictingCodes) > 0 && nfoMeta.Code == ""
			if !nfoAmbiguous && wantMID != "" && ef.MediaID != wantMID && !isCodeLocked(ctx, store, ef.MediaID, codeLockedCache) {
				if prevW, perr := store.GetWork(ctx, ef.MediaID); perr == nil && shouldReassignWork(prevW, ns, code) {
					siblings, _ := store.ListMediaFiles(ctx, ef.MediaID)
					if len(siblings) <= 1 {
						if newMID, merr := store.ReassignWorkIdentity(ctx, ef.MediaID, ns, code, false); merr == nil {
							oldMID := ef.MediaID
							delete(catalogByMedia, oldMID)
							delete(workCache, oldMID)
							delete(catalogByMedia, newMID)
							delete(workCache, newMID)
							ef.MediaID = newMID
							mid = newMID
							if newLabel := editionProfileLabelWithTraits(timelineProfile, releaseTraits); newLabel != "" {
								if eds, eerr := store.ListEditions(ctx, newMID); eerr == nil {
									for _, ed := range eds {
										if ed.EditionID == ef.EditionID && strings.EqualFold(strings.TrimSpace(ed.Label), "Original") {
											ed.Label = newLabel
											ed.CutKind = cutKind
											_, _ = store.AddEdition(ctx, ed)
											break
										}
									}
								}
							}
						}
					} else if wantMID != ef.MediaID {
						mid = wantMID
						reidentifiedSplit = true
					}
				}
			}
		} else if wantMID != "" {
			mid = wantMID
		} else if existsAtPath && !fileParsed.Matched && !hasNFO {
			mid = ef.MediaID
			ns = identity.NamespaceLocal
		} else {
			ns = identity.NamespaceLocal
			if pinfo.DurationMs > 0 && part == 0 {
				if normStem := identity.NormalizeLocalStem(stem); normStem != "" {
					ensureLocalIndex()
					curID := identity.FileIdentity{
						Namespace:  identity.NamespaceLocal,
						FileName:   stem,
						CutKind:    cutKind,
						PartNumber: part,
						PartCount:  1,
						DurationMs: pinfo.DurationMs,
					}
					for _, cand := range localByStem[normStem] {
						if identity.SameReencode(cand, curID) {
							mid = cand.MediaID
							break
						}
					}
				}
			}
			if mid == "" {
				mid = identity.NewLocalMediaID()
			}
		}

		existingWork, existedErr := store.GetWork(ctx, mid)
		existedBefore := existedErr == nil
		title := ""
		if !existedBefore || strings.TrimSpace(existingWork.Title) == "" {
			title = stem
		}
		var performers []string
		var tags []string
		if hasNFO {
			if nfoMeta.Title != "" {
				title = nfoMeta.Title
			}
			for _, perf := range nfoMeta.Performers {
				performers = append(performers, perf.Name)
			}
			tags = nfoMeta.Tags
		}

		// Never stamp a canonical catalog code onto a non-canonical MediaID when
		// identity reassignment was skipped (locked/ambiguous) or failed; doing
		// so would leave duplicate coded rows under separate MediaIDs.
		upsertNS, upsertCode := ns, code
		if existsAtPath && !contentChanged && mid == ef.MediaID && wantMID != "" && mid != wantMID {
			upsertNS, upsertCode = "", ""
		}
		w, err := store.UpsertWork(ctx, storage.WorkMetadataUpdate{
			MediaID:         mid,
			Namespace:       upsertNS,
			Code:            upsertCode,
			RawCodes:        []string{df.name},
			Title:           title,
			TranslatedTitle: nfoMeta.OriginalTitle,
			StudioName:      nfoMeta.Studio,
			PublisherID:     nfoMeta.Publisher,
			SeriesName:      nfoMeta.Series,
			ReleaseDate:     nfoMeta.ReleaseDate,
			Synopsis:        nfoMeta.Synopsis,
			CoverAsset:      coverAsset,
			Performers:      performers,
			ReplacePerfs:    hasNFO && len(performers) > 0,
			Tags:            tags,
			ReplaceTags:     hasNFO && len(tags) > 0,
			ReviewState:     reviewState,
			Source:          storage.SourceImport,
		})
		if err != nil {
			return report, err
		}
		workCache[mid] = w
		if !existedBefore {
			report.AddedWorks++
		} else {
			report.UpdatedWorks++
		}

		// Select or create distinct Edition based on verified timeline and cut compatibility.
		var edID identity.EditionID
		var fileID identity.FileID
		var originFileID, derivedFromID identity.FileID
		var originNodeID identity.NodeID
		var derivedFromSHA string
		var derivedFromSyncID identity.FileID
		fileRole := identity.FileRoleOriginal

		if existsAtPath && !contentChanged && ef.MediaID == mid {
			// Same file bytes (e.g. sidecar or mtime touch): preserve FileID, EditionID, and lineage.
			edID = ef.EditionID
			fileID = ef.FileID
			originFileID = ef.OriginFileID
			originNodeID = ef.OriginNodeID
			derivedFromID = ef.DerivedFromFileID
			derivedFromSHA = ef.DerivedFromSHA256
			derivedFromSyncID = identity.FileID(ef.DerivedFromSyncFileID)
			fileRole = ef.FileRole
			if fileRole == "" {
				fileRole = identity.FileRoleOriginal
			}
			if pinfo.DurationMs == 0 {
				pinfo.DurationMs = ef.DurationMs
			}
			if pinfo.VideoCodec == "" {
				pinfo.VideoCodec = ef.VideoCodec
			}
			if pinfo.AudioCodec == "" {
				pinfo.AudioCodec = ef.AudioCodec
			}
			if pinfo.Container == "" {
				pinfo.Container = ef.Container
			}
			if pinfo.Width == 0 {
				pinfo.Width = ef.Width
			}
			if pinfo.Height == 0 {
				pinfo.Height = ef.Height
			}
		} else {
			var needsReview bool
			edID, needsReview, err = selectOrCreateEdition(ctx, store, mid, ns, code, stem, timelineProfile, releaseTraits, pinfo.DurationMs, pinfo.ContentHash, part)
			if err != nil {
				return report, err
			}
			if needsReview {
				report.ReviewPending++
				_, _ = store.UpsertReviewItem(ctx, storage.ReviewItem{
					ReviewID:  "edunk-" + string(mid) + "-" + string(edID),
					MediaID:   mid,
					LibraryID: lib.LibraryID,
					Kind:      "edition_unknown",
					Summary:   fmt.Sprintf("File %s has unknown or distinct timeline duration; assigned a separate edition", df.name),
					Status:    "pending",
				})
			}
			if reidentifiedSplit {
				oldMID, oldEdID := ef.MediaID, ef.EditionID
				if err := store.RelinkMediaFileIdentity(ctx, ef.FileID, "", mid, edID); err != nil {
					return report, err
				}
				_ = store.RemapUserdataIDs(ctx, "", "", oldEdID, edID)
				remainInLib := 0
				if remFiles, rerr := store.ListMediaFiles(ctx, oldMID); rerr == nil {
					for _, rf := range remFiles {
						if rf.LibraryID == lib.LibraryID {
							remainInLib++
						}
					}
				}
				if remainInLib == 0 {
					_, _ = store.MarkLocalCatalogDeleted(ctx, oldMID, lib.LibraryID)
				} else {
					_ = store.SyncLocalCatalogAvailability(ctx, oldMID, lib.LibraryID)
				}
				delete(catalogByMedia, oldMID)
				fileID = ef.FileID
			} else if existsAtPath && contentChanged {
				// Content at relSlash was replaced in place. Retire the old FileID if
				// timeline/work/edition changed so peers never stream the new cut under
				// the old FileID and the old edition's progress stays isolated.
				if ef.EditionID != edID || ef.MediaID != mid {
					if err := store.DeleteMediaFile(ctx, ef.FileID); err != nil {
						return report, err
					}
					fileID = identity.NewFileID()
				} else {
					fileID = ef.FileID
				}
				// Clear backup/derivative lineage because bytes were replaced externally.
				fileRole = identity.FileRoleOriginal
			}
		}

		saved, err := store.AddMediaFile(ctx, identity.MediaFile{
			FileID:                fileID,
			MediaID:               mid,
			EditionID:             edID,
			LibraryID:             lib.LibraryID,
			RootPath:              rs.cleanRoot,
			RelPath:               df.relSlash,
			ContentHash:           pinfo.ContentHash,
			SizeBytes:             pinfo.SizeBytes,
			MtimeNs:               pinfo.MtimeNs,
			DurationMs:            pinfo.DurationMs,
			VideoCodec:            pinfo.VideoCodec,
			AudioCodec:            pinfo.AudioCodec,
			Container:             pinfo.Container,
			Width:                 pinfo.Width,
			Height:                pinfo.Height,
			OriginFileID:          originFileID,
			OriginNodeID:          originNodeID,
			DerivedFromFileID:     derivedFromID,
			DerivedFromSHA256:     derivedFromSHA,
			DerivedFromSyncFileID: derivedFromSyncID,
			FileRole:              fileRole,
			PartNumber:            part,
			Available:             true,
		})
		if err != nil {
			return report, err
		}

		if existsAtPath {
			seenFileID[ef.FileID] = true
		}
		seenFileID[saved.FileID] = true

		// Persist fast hash, lineage invariants, and sync revision metadata.
		if !existsAtPath || contentChanged {
			contentRev := int64(1)
			pathRev := int64(0)
			var pathNode identity.NodeID
			if existsAtPath && contentChanged && ef.FileID == saved.FileID {
				pathRev = ef.PathRev
				pathNode = ef.PathNode
				if r, rerr := store.NextLamport(ctx, ef.ContentRev); rerr == nil {
					contentRev = r
				}
			}
			if _, serr := store.UpdateMediaFileSyncMeta(ctx, saved.FileID, "", fastHash, pathRev, pathNode, contentRev, store.LocalNode(), true); serr != nil {
				return report, serr
			}
		} else if fastHash != "" && ef.FastHash != fastHash {
			if err := store.UpdateMediaFileFastHash(ctx, saved.FileID, fastHash); err != nil {
				return report, err
			}
		}

		if existsAtPath && contentChanged && ef.FileID == saved.FileID && (ef.DerivedFromSHA256 != "" || ef.DerivedFromSyncFileID != "") {
			if err := store.SetMediaFileDerivedLineage(ctx, saved.FileID, "", ""); err != nil && !errors.Is(err, sql.ErrNoRows) {
				return report, err
			}
		} else if existsAtPath && !contentChanged && ef.FileID != saved.FileID && (derivedFromSHA != "" || derivedFromSyncID != "") {
			if err := store.SetMediaFileDerivedLineage(ctx, saved.FileID, derivedFromSHA, string(derivedFromSyncID)); err != nil && !errors.Is(err, sql.ErrNoRows) {
				return report, err
			}
		}

		if existsAtPath && (ef.MissingStreak > 0 || ef.MissingReason != "") {
			if err := store.UpdateMediaFileMissingState(ctx, saved.FileID, 0, ""); err != nil {
				return report, err
			}
		}
		if existsAtPath && !ef.Available && !contentChanged {
			if err := clearTombstoneOnResurrect(ctx, store, lib.LibraryID, ef); err != nil {
				return report, err
			}
		}

		if ns == identity.NamespaceLocal && pinfo.DurationMs > 0 && !existsAtPath {
			if normStem := identity.NormalizeLocalStem(stem); normStem != "" {
				localByStem[normStem] = append(localByStem[normStem], identity.FileIdentity{
					MediaID:    mid,
					Namespace:  identity.NamespaceLocal,
					FileName:   stem,
					CutKind:    cutKind,
					PartNumber: part,
					PartCount:  1,
					DurationMs: pinfo.DurationMs,
				})
			}
		}

		if part > 0 || (existsAtPath && ef.PartNumber > 0) {
			touchedMultiPart[mid] = true
		}
		if err := ensureCatalogEntry(ctx, store, lib, mid, catalogByMedia, workCache); err != nil {
			return report, err
		}
	}

	// Consolidate split multi-part editions (e.g. after re-identifying legacy
	// parts or backfilling part_number on existing files).
	for mid := range touchedMultiPart {
		if ctx.Err() != nil {
			break
		}
		_, _ = store.ConsolidateMultiPartEditions(ctx, mid)
	}

	// Phase 3: reconcile vanished files on healthy roots after the full,
	// non-cancelled walk completes.
	if err := ctx.Err(); err != nil {
		return report, err
	}
	prog.emit(PhaseReconcile, total, total, 99, "", true)

	for _, rs := range healthyRoots {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		var vanished []storage.SyncMediaFile
		vanishedAvail := 0
		for _, ef := range rs.existing {
			if seenFileID[ef.FileID] || relinkedIDs[ef.FileID] {
				continue
			}
			if rs.isPathErrored(ef.RelPath) {
				continue
			}
			vanished = append(vanished, ef)
			if ef.Available {
				vanishedAvail++
			}
		}
		if len(vanished) == 0 {
			continue
		}

		// Mass-deletion safeguard applies only when the walk had zero skipped
		// subdirectory errors (subtrees with walk errors were excluded above).
		if !rs.hadDirErr && safefs.ShouldTripMassDeleteGuard(rs.priorAvailable, vanishedAvail) {
			report.GuardedRoots++
			if opts.OnRootGuard != nil {
				opts.OnRootGuard(rs.cleanRoot, safefs.RootHealth{
					Healthy:       false,
					Status:        safefs.RootStatusUnhealthy,
					Reason:        safefs.ReasonMassDeleteGuard,
					RootHash:      safefs.HashRootPath(rs.cleanRoot),
					MarkerPresent: rs.markerPresent,
				}, rs.priorAvailable, vanishedAvail)
			}
			continue
		}

		for _, ef := range vanished {
			newStreak := ef.MissingStreak + 1
			if err := store.UpdateMediaFileMissingState(ctx, ef.FileID, newStreak, "missing_on_scan"); err != nil {
				return report, err
			}
			if ef.Available {
				if err := store.SetMediaFileAvailable(ctx, ef.FileID, false); err != nil {
					return report, err
				}
				report.UnavailableFiles++
			}
			if newStreak >= 2 && ef.SyncFileID != "" {
				existingTomb, hasTomb, terr := store.GetSyncFileTombstone(ctx, lib.LibraryID, ef.SyncFileID)
				if terr != nil {
					return report, terr
				}
				if !hasTomb || ef.ContentRev >= existingTomb.DeletedRev {
					minRev := ef.ContentRev
					if hasTomb && existingTomb.DeletedRev > minRev {
						minRev = existingTomb.DeletedRev
					}
					delRev, lerr := store.NextLamport(ctx, minRev)
					if lerr != nil {
						return report, lerr
					}
					if _, uerr := store.UpsertSyncFileTombstone(ctx, storage.SyncFileTombstone{
						LibraryID:       lib.LibraryID,
						SyncFileID:      ef.SyncFileID,
						MediaID:         ef.MediaID,
						EditionID:       ef.EditionID,
						LastRelPath:     ef.RelPath,
						LastContentHash: ef.ContentHash,
						DeletedRev:      delRev,
						DeletedNode:     store.LocalNode(),
						DeletedAt:       nowFn().UTC(),
					}, true); uerr != nil {
						return report, uerr
					}
					report.TombstonesEmitted++
				}
			}
		}
	}

	prog.emit(PhaseDone, total, total, 100, "", true)
	return report, nil
}

func clearTombstoneOnResurrect(ctx context.Context, store *storage.Store, libID identity.LibraryID, ef storage.SyncMediaFile) error {
	if ef.SyncFileID == "" {
		return nil
	}
	tomb, ok, err := store.GetSyncFileTombstone(ctx, libID, ef.SyncFileID)
	if err != nil || !ok {
		return err
	}
	if err := store.DeleteSyncFileTombstone(ctx, libID, ef.SyncFileID); err != nil {
		return err
	}
	minRev := tomb.DeletedRev
	if ef.ContentRev > minRev {
		minRev = ef.ContentRev
	}
	newRev, err := store.NextLamport(ctx, minRev)
	if err != nil {
		return err
	}
	_, err = store.UpdateMediaFileSyncMeta(ctx, ef.FileID, "", ef.FastHash, ef.PathRev, ef.PathNode, newRev, store.LocalNode(), true)
	return err
}

func ensureCatalogEntry(
	ctx context.Context,
	store *storage.Store,
	lib storage.Library,
	mid identity.MediaID,
	catalogByMedia map[identity.MediaID]storage.CatalogEntry,
	workCache map[identity.MediaID]identity.Work,
) error {
	w, ok := workCache[mid]
	if !ok {
		var err error
		w, err = store.GetWork(ctx, mid)
		if err != nil {
			return err
		}
		workCache[mid] = w
	}
	if ce, exists := catalogByMedia[mid]; exists &&
		ce.Availability == storage.AvailabilityAvailable &&
		ce.Namespace == w.Namespace &&
		ce.Code == w.Code &&
		ce.MetadataRevision == w.MetadataRevision &&
		ce.SyncGroupID == lib.SyncGroupID {
		return nil
	}
	seq, err := store.UpsertLocalCatalogEntryWithGroup(ctx, mid, lib.LibraryID, lib.SyncGroupID, w.Namespace, w.Code, storage.AvailabilityAvailable, w.MetadataRevision)
	if err != nil {
		return err
	}
	catalogByMedia[mid] = storage.CatalogEntry{
		MediaID:          mid,
		NodeID:           store.LocalNode(),
		LibraryID:        lib.LibraryID,
		SyncGroupID:      lib.SyncGroupID,
		Namespace:        w.Namespace,
		Code:             w.Code,
		Availability:     storage.AvailabilityAvailable,
		MetadataRevision: w.MetadataRevision,
		Seq:              seq,
	}
	return nil
}

func isNonCanonicalCatalogEntry(ce storage.CatalogEntry) bool {
	code := strings.TrimSpace(ce.Code)
	if code == "" {
		return false
	}
	ns := strings.ToLower(strings.TrimSpace(ce.Namespace))
	if ns == "" || ns == identity.NamespaceLocal {
		return true
	}
	want, err := identity.MediaIDForCode(ns, code)
	return err == nil && want != ce.MediaID
}

func shouldReassignWork(prev identity.Work, ns, code string) bool {
	prevCode := strings.TrimSpace(prev.Code)
	if prevCode == "" {
		return true
	}
	prevNS := strings.ToLower(strings.TrimSpace(prev.Namespace))
	if prevNS == "" || prevNS == identity.NamespaceLocal {
		return true
	}
	return strings.EqualFold(prevCode, strings.TrimSpace(code)) && strings.EqualFold(prevNS, strings.TrimSpace(ns))
}

func isCodeLocked(ctx context.Context, store *storage.Store, mid identity.MediaID, cache map[identity.MediaID]bool) bool {
	if mid == "" {
		return false
	}
	if locked, ok := cache[mid]; ok {
		return locked
	}
	locked := false
	if locks, err := store.ListFieldLocks(ctx, mid); err == nil {
		for _, f := range locks {
			if storage.CanonicalFieldLockName(f) == "code" {
				locked = true
				break
			}
		}
	}
	cache[mid] = locked
	return locked
}

func tryRelinkMovedFile(
	ctx context.Context,
	store *storage.Store,
	lib storage.Library,
	cleanRoot string,
	df discoveredFile,
	pinfo probe.Info,
	fastHash string,
	allSyncByID map[identity.FileID]storage.SyncMediaFile,
	seenFileID map[identity.FileID]bool,
	relinkedIDs map[identity.FileID]bool,
	catalogByMedia map[identity.MediaID]storage.CatalogEntry,
	workCache map[identity.MediaID]identity.Work,
) (identity.MediaFile, bool, error) {
	commitRelink := func(cand identity.MediaFile) (identity.MediaFile, bool, error) {
		cand.RootPath = cleanRoot
		cand.RelPath = df.relSlash
		cand.MtimeNs = pinfo.MtimeNs
		cand.Available = true
		if pinfo.ContentHash != "" {
			cand.ContentHash = pinfo.ContentHash
		}
		if _, err := store.AddMediaFile(ctx, cand); err != nil {
			return identity.MediaFile{}, false, err
		}
		syncMeta := allSyncByID[cand.FileID]
		if newPathRev, err := store.NextLamport(ctx, syncMeta.PathRev); err == nil {
			contentRev := syncMeta.ContentRev
			if contentRev <= 0 {
				contentRev = 1
			}
			_, _ = store.UpdateMediaFileSyncMeta(ctx, cand.FileID, "", fastHash, newPathRev, store.LocalNode(), contentRev, syncMeta.ContentNode, true)
		} else if fastHash != "" {
			_ = store.UpdateMediaFileFastHash(ctx, cand.FileID, fastHash)
		}
		if syncMeta.MissingStreak > 0 || syncMeta.MissingReason != "" {
			_ = store.UpdateMediaFileMissingState(ctx, cand.FileID, 0, "")
		}
		seenFileID[cand.FileID] = true
		relinkedIDs[cand.FileID] = true
		if err := store.SyncLocalCatalogAvailability(ctx, cand.MediaID, lib.LibraryID); err != nil {
			return identity.MediaFile{}, false, err
		}
		delete(catalogByMedia, cand.MediaID)
		_ = ensureCatalogEntry(ctx, store, lib, cand.MediaID, catalogByMedia, workCache)
		return cand, true, nil
	}

	if pinfo.ContentHash != "" {
		if cands, err := store.FindRelinkCandidates(ctx, lib.LibraryID, pinfo.ContentHash, pinfo.SizeBytes); err == nil {
			for _, cand := range cands {
				if relinkedIDs[cand.FileID] || seenFileID[cand.FileID] {
					continue
				}
				oldFull := filepath.Join(cand.RootPath, filepath.FromSlash(cand.RelPath))
				if _, statErr := os.Stat(oldFull); os.IsNotExist(statErr) {
					return commitRelink(cand)
				}
			}
		}
	}

	if fastHash != "" {
		if cands, err := store.FindFilesBySizeAndFastHash(ctx, lib.LibraryID, pinfo.SizeBytes, fastHash); err == nil {
			for _, cand := range cands {
				if relinkedIDs[cand.FileID] || seenFileID[cand.FileID] {
					continue
				}
				oldFull := filepath.Join(cand.RootPath, filepath.FromSlash(cand.RelPath))
				if _, statErr := os.Stat(oldFull); !os.IsNotExist(statErr) {
					continue
				}
				// Verify full SHA-256 when the candidate already carries one so
				// files sharing only head/tail bytes are never falsely relinked.
				if cand.ContentHash != "" {
					if pinfo.ContentHash == "" {
						h, herr := probe.HashFile(ctx, df.path)
						if herr != nil {
							if ctx.Err() != nil {
								return identity.MediaFile{}, false, ctx.Err()
							}
							continue
						}
						pinfo.ContentHash = h
					}
					if !strings.EqualFold(pinfo.ContentHash, cand.ContentHash) {
						continue
					}
				}
				return commitRelink(cand.MediaFile)
			}
		}
	}
	return identity.MediaFile{}, false, nil
}

// selectOrCreateEdition returns an existing EditionID ONLY when there is
// verifiable timeline and cut compatibility:
//   - exact byte-identical copy (matching contentHash) in an existing edition, OR
//   - multi-part segment (part > 0) joining a CutSegmented edition matching its
//     cut profile (either an unoccupied part slot, or the same slot via
//     identity.SameReencode), OR
//   - both durations are known (> 0) and identity.SameReencode matches a file in
//     an existing edition (or identity.SameTimeline matches an empty edition of
//     the same CutKind).
//
// Files with unknown duration (durationMs == 0) are NEVER blindly grouped onto
// another edition; when the work already has an edition, needsReview is true.
func selectOrCreateEdition(
	ctx context.Context,
	store *storage.Store,
	mid identity.MediaID,
	ns, code, stem string,
	timelineProfile identity.TimelineProfile,
	traits identity.ReleaseTraits,
	durationMs int64,
	contentHash string,
	part int,
) (identity.EditionID, bool, error) {
	existing, err := store.ListEditions(ctx, mid)
	if err != nil {
		return "", false, err
	}
	files, _ := store.ListMediaFiles(ctx, mid)

	// 1. Exact duplicate copy (identical SHA-256) shares the same Edition timeline.
	if contentHash != "" {
		for _, f := range files {
			if strings.EqualFold(f.ContentHash, contentHash) {
				return f.EditionID, false, nil
			}
		}
	}

	filesByEd := make(map[identity.EditionID][]identity.MediaFile, len(existing))
	for _, f := range files {
		filesByEd[f.EditionID] = append(filesByEd[f.EditionID], f)
	}

	cutKind := identity.CutKindForProfile(timelineProfile)
	partCount := 1
	if part > 0 {
		cutKind = identity.CutSegmented
		partCount = part
		curPartID := identity.FileIdentity{
			MediaID:    mid,
			Namespace:  ns,
			Code:       code,
			FileName:   stem,
			CutKind:    cutKind,
			PartNumber: part,
			PartCount:  1,
			DurationMs: durationMs,
		}
		for _, ed := range existing {
			if ed.CutKind != identity.CutSegmented {
				continue
			}
			edFiles := filesByEd[ed.EditionID]
			profileCompatible := true
			slotTaken := false
			reencodeMatch := false
			for _, f := range edFiles {
				fStem := stripVideoExt(filepath.Base(f.RelPath))
				if identity.ExtractTimelineProfile(fStem) != timelineProfile {
					profileCompatible = false
					break
				}
				if f.PartNumber == part {
					slotTaken = true
					fID := identity.FileIdentity{
						MediaID:    mid,
						Namespace:  ns,
						Code:       code,
						FileName:   fStem,
						CutKind:    cutKind,
						PartNumber: f.PartNumber,
						PartCount:  1,
						DurationMs: f.DurationMs,
					}
					if durationMs > 0 && identity.SameReencode(fID, curPartID) {
						reencodeMatch = true
					}
				}
			}
			if !profileCompatible {
				continue
			}
			if !slotTaken || reencodeMatch {
				if part > ed.PartCount {
					ed.PartCount = part
					_, _ = store.AddEdition(ctx, ed)
				}
				return ed.EditionID, false, nil
			}
		}
	} else if durationMs > 0 {
		curID := identity.FileIdentity{
			MediaID:    mid,
			Namespace:  ns,
			Code:       code,
			FileName:   stem,
			CutKind:    cutKind,
			PartNumber: 0,
			PartCount:  1,
			DurationMs: durationMs,
		}
		probeEd := identity.Edition{
			MediaID:    mid,
			Label:      editionProfileLabel(timelineProfile),
			CutKind:    cutKind,
			DurationMs: durationMs,
			PartCount:  1,
		}
		for _, ed := range existing {
			if ed.CutKind == identity.CutSegmented {
				continue
			}
			edFiles := filesByEd[ed.EditionID]
			if len(edFiles) > 0 {
				for _, f := range edFiles {
					fDur := f.DurationMs
					if fDur <= 0 {
						fDur = ed.DurationMs
					}
					fID := identity.FileIdentity{
						MediaID:    mid,
						Namespace:  ns,
						Code:       code,
						FileName:   stripVideoExt(filepath.Base(f.RelPath)),
						CutKind:    ed.CutKind,
						PartNumber: f.PartNumber,
						PartCount:  ed.PartCount,
						DurationMs: fDur,
					}
					if identity.SameReencode(fID, curID) {
						return ed.EditionID, false, nil
					}
				}
				continue
			}
			if ed.CutKind == cutKind && identity.SameTimeline(ed, probeEd) {
				return ed.EditionID, false, nil
			}
		}
	}

	label := editionProfileLabelWithTraits(timelineProfile, traits)
	if part > 0 {
		if label != "" {
			label = label + " (Multi-part)"
		} else {
			label = "Multi-part"
		}
		if len(existing) > 0 {
			label = fmt.Sprintf("%s %d", label, len(existing)+1)
		}
	} else if label == "" {
		if len(existing) > 0 {
			if durationMs > 0 {
				label = fmt.Sprintf("Edition %d (%ds)", len(existing)+1, durationMs/1000)
			} else {
				label = fmt.Sprintf("Edition %d (unknown duration)", len(existing)+1)
			}
		} else {
			label = "Original"
		}
	}

	ed, err := store.AddEdition(ctx, identity.Edition{
		MediaID:    mid,
		Label:      label,
		CutKind:    cutKind,
		DurationMs: durationMs,
		PartCount:  partCount,
	})
	if err != nil {
		return "", false, err
	}
	needsReview := durationMs == 0 && len(existing) > 0
	return ed.EditionID, needsReview, nil
}

// editionProfileLabelWithTraits gives the host the final say over supplemental markers.
func editionProfileLabelWithTraits(p identity.TimelineProfile, tr identity.ReleaseTraits) string {
	return domain.Current().Label(p, tr)
}

// editionProfileLabel formats the timeline without supplementary traits.
func editionProfileLabel(p identity.TimelineProfile) string {
	return domain.Current().Label(p, identity.ReleaseTraits{})
}

func hashOrCacheAsset(srcPath, assetsDir string, writeCache bool) (string, error) {
	f, err := os.Open(srcPath)
	if err != nil {
		return "", err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return "", err
	}
	if !st.Mode().IsRegular() {
		return "", errors.New("scanner: cover asset is not a regular file")
	}
	if st.Size() > maxCoverAssetBytes {
		return "", fmt.Errorf("scanner: cover asset exceeds %d byte cap", maxCoverAssetBytes)
	}
	data, err := io.ReadAll(io.LimitReader(f, maxCoverAssetBytes+1))
	if err != nil {
		return "", err
	}
	if int64(len(data)) > maxCoverAssetBytes {
		return "", fmt.Errorf("scanner: cover asset exceeds %d byte cap", maxCoverAssetBytes)
	}
	sum := sha256.Sum256(data)
	ext := strings.ToLower(filepath.Ext(srcPath))
	if ext == "" {
		ext = ".img"
	}
	name := hex.EncodeToString(sum[:16]) + ext
	if !writeCache {
		return name, nil
	}
	dest := filepath.Join(assetsDir, name)
	if _, err := os.Stat(dest); err == nil {
		return name, nil
	}
	tmp := dest + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return "", err
	}
	if err := os.Rename(tmp, dest); err != nil {
		_ = os.Remove(tmp)
		return "", err
	}
	return name, nil
}

func sameRootPath(a, b string) bool {
	na := norm.NFC.String(filepath.ToSlash(filepath.Clean(a)))
	nb := norm.NFC.String(filepath.ToSlash(filepath.Clean(b)))
	if na == nb {
		return true
	}
	if runtime.GOOS == "windows" || runtime.GOOS == "darwin" {
		return strings.EqualFold(na, nb)
	}
	return false
}

func isRootCaseInsensitive(cleanRoot string) bool {
	fallback := runtime.GOOS == "windows" || runtime.GOOS == "darwin"
	f, err := os.Open(cleanRoot)
	if err != nil {
		return fallback
	}
	entries, _ := f.ReadDir(32)
	_ = f.Close()
	for _, e := range entries {
		name := e.Name()
		alt := toggleASCIICase(name)
		if alt == name {
			continue
		}
		st1, err1 := os.Lstat(filepath.Join(cleanRoot, name))
		if err1 != nil {
			continue
		}
		st2, err2 := os.Lstat(filepath.Join(cleanRoot, alt))
		if err2 != nil {
			return false
		}
		return os.SameFile(st1, st2)
	}
	return fallback
}

func toggleASCIICase(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	changed := false
	for _, r := range s {
		if r >= 'a' && r <= 'z' {
			b.WriteRune(unicode.ToUpper(r))
			changed = true
		} else if r >= 'A' && r <= 'Z' {
			b.WriteRune(unicode.ToLower(r))
			changed = true
		} else {
			b.WriteRune(r)
		}
	}
	if !changed {
		return s
	}
	return b.String()
}

func stripVideoExt(name string) string {
	ext := filepath.Ext(name)
	if ext != "" && isVideoFile(name) {
		return strings.TrimSuffix(name, ext)
	}
	return name
}

func isVideoFile(name string) bool {
	switch strings.ToLower(filepath.Ext(name)) {
	case ".mp4", ".mkv", ".mov", ".avi", ".wmv", ".webm", ".m4v", ".ts", ".m2ts",
		".flv", ".rmvb", ".vob", ".mpg", ".mpeg", ".3gp", ".iso":
		return true
	default:
		return false
	}
}

func isSidecarHintFile(name string) bool {
	if strings.HasPrefix(name, ".") {
		return false
	}
	switch strings.ToLower(filepath.Ext(name)) {
	case ".nfo", ".jpg", ".jpeg", ".png", ".webp":
		return true
	default:
		return false
	}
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

func shouldSkipFile(name string) bool {
	if strings.HasPrefix(name, ".") {
		return true
	}
	low := strings.ToLower(name)
	return strings.HasSuffix(low, ".tmp") || strings.HasSuffix(low, ".part") || strings.HasSuffix(low, ".crdownload")
}
