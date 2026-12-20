package safefs

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"unicode/utf8"

	"golang.org/x/text/unicode/norm"
)

// RootMarkerFilename is the hidden per-root identity marker file stored in
// writable library roots to detect unmounted or swapped volumes.
func RootMarkerFilename() string { return domain.Hidden("root-id") }

// Root guard reason constants shared across scanner, watcher, and peer sync.
const (
	ReasonRootMissing     = "root_missing"
	ReasonRootIOError     = "root_io_error"
	ReasonRootPermission  = "root_permission"
	ReasonRootEmptyMount  = "root_empty_mount"
	ReasonMassDeleteGuard = "mass_delete_guard"
	ReasonLibraryRemoved  = "library_removed"
)

// Root guard detail_code constants qualifying a root health failure.
const (
	DetailNotDirectory       = "not_directory"
	DetailNoRoots            = "no_roots"
	DetailRootMarkerMismatch = "root_marker_mismatch"
	DetailWalkError          = "walk_error"
)

// RootStatus summarizes whether a library root is healthy for scanning and sync.
type RootStatus string

// RootStatus values for RootHealth.Status.
const (
	RootStatusHealthy   RootStatus = "healthy"
	RootStatusUnhealthy RootStatus = "unhealthy"
)

// ErrInvalidRelPath reports that a canonical relative path is invalid or unsafe
// for the target operating system.
var ErrInvalidRelPath = errors.New("safefs: invalid relative path")

// RootHealth describes the read-only health check result for one library root.
// Notes: MarkerToken and Err are excluded from JSON serialization so raw host
// paths and marker tokens are never leaked accidentally over APIs.
type RootHealth struct {
	Healthy       bool       `json:"healthy"`
	Status        RootStatus `json:"status"`
	Reason        string     `json:"reason,omitempty"`
	DetailCode    string     `json:"detailCode,omitempty"`
	RootHash      string     `json:"rootHash,omitempty"`
	MarkerPresent bool       `json:"markerPresent"`
	MarkerToken   string     `json:"-"`
	Err           error      `json:"-"`
}

const (
	rootProbeReadDirLimit = 16
	maxRootMarkerBytes    = 256
)

var winReservedDeviceNames = map[string]bool{
	"CON": true, "PRN": true, "AUX": true, "NUL": true,
	"COM1": true, "COM2": true, "COM3": true, "COM4": true, "COM5": true,
	"COM6": true, "COM7": true, "COM8": true, "COM9": true,
	"LPT1": true, "LPT2": true, "LPT3": true, "LPT4": true, "LPT5": true,
	"LPT6": true, "LPT7": true, "LPT8": true, "LPT9": true,
}

// IsIgnoredRootEntry reports whether name is an OS junk entry or Media's own
// root identity marker that does not count as user content during empty-mount
// detection.
func IsIgnoredRootEntry(name string) bool {
	switch strings.ToLower(name) {
	case ".ds_store", "thumbs.db", "desktop.ini", "$recycle.bin", "system volume information", RootMarkerFilename():
		return true
	default:
		return false
	}
}

// HashRootPath returns a deterministic, non-reversible SHA-256 hex identifier
// for root suitable for affected_root_hash fields without exposing raw paths.
// Returns: a 64-character lowercase hex digest, or "" when root is empty.
func HashRootPath(root string) string {
	trimmed := strings.TrimSpace(root)
	if trimmed == "" {
		return ""
	}
	clean := filepath.Clean(trimmed)
	if runtime.GOOS == "windows" || runtime.GOOS == "darwin" {
		clean = strings.ToLower(clean)
	}
	sum := sha256.Sum256([]byte(domain.Current().RootHashPrefix + filepath.ToSlash(clean)))
	return hex.EncodeToString(sum[:])
}

// CheckRootHealth performs a read-only O(1) health check on root before
// scanning or emitting deletions:
//  1. Verifies root exists, is accessible, and is a directory.
//  2. Opens root and reads up to 16 entries to catch stale or unreadable mounts.
//  3. Reads .media-root-id and verifies it against expectedToken when non-empty.
//  4. Flags an empty mount when priorAvailable >= 1 and no entry exists outside
//     IsIgnoredRootEntry.
//
// Inputs: root path, expectedToken (from library_roots, or "" if none recorded),
// and priorAvailable (previously observed live file count on this root).
// Returns: RootHealth describing whether the root is safe to scan.
func CheckRootHealth(root, expectedToken string, priorAvailable int) RootHealth {
	rootHash := HashRootPath(root)
	unhealthy := func(reason, detail string, markerPresent bool, markerToken string, err error) RootHealth {
		return RootHealth{
			Healthy:       false,
			Status:        RootStatusUnhealthy,
			Reason:        reason,
			DetailCode:    detail,
			RootHash:      rootHash,
			MarkerPresent: markerPresent,
			MarkerToken:   markerToken,
			Err:           err,
		}
	}

	if strings.TrimSpace(root) == "" {
		return unhealthy(ReasonRootMissing, DetailNoRoots, false, "", nil)
	}

	st, err := os.Stat(root)
	if err != nil {
		return unhealthy(classifyRootErr(err), "", false, "", err)
	}
	if !st.IsDir() {
		return unhealthy(ReasonRootMissing, DetailNotDirectory, false, "", nil)
	}

	f, err := os.Open(root)
	if err != nil {
		return unhealthy(classifyRootErr(err), "", false, "", err)
	}
	entries, readErr := f.ReadDir(rootProbeReadDirLimit)
	_ = f.Close()
	if readErr != nil && !errors.Is(readErr, io.EOF) {
		return unhealthy(classifyRootErr(readErr), "", false, "", readErr)
	}

	expected := strings.TrimSpace(expectedToken)
	markerToken, markerPresent, markerErr := readRootMarker(root)
	if markerErr != nil {
		if errors.Is(markerErr, os.ErrNotExist) {
			if expected != "" {
				return unhealthy(ReasonRootEmptyMount, "", false, "", markerErr)
			}
		} else {
			detail := ""
			if errors.Is(markerErr, errMarkerIsDir) && expected != "" {
				detail = DetailRootMarkerMismatch
			}
			return unhealthy(classifyRootErr(markerErr), detail, false, "", markerErr)
		}
	} else if expected != "" && markerToken != expected {
		return unhealthy(ReasonRootIOError, DetailRootMarkerMismatch, markerPresent, markerToken, nil)
	}

	if priorAvailable >= 1 {
		hasContent := false
		for _, entry := range entries {
			if !IsIgnoredRootEntry(entry.Name()) {
				hasContent = true
				break
			}
		}
		if !hasContent {
			return unhealthy(ReasonRootEmptyMount, "", markerPresent, markerToken, nil)
		}
	}

	return RootHealth{
		Healthy:       true,
		Status:        RootStatusHealthy,
		RootHash:      rootHash,
		MarkerPresent: markerPresent,
		MarkerToken:   markerToken,
	}
}

// EnsureRootMarker ensures <root>/.media-root-id exists, creating it once with
// O_CREATE|O_EXCL (mode 0600) and a random 128-bit lowercase hex token.
// Inputs: root, an existing library root directory.
// Returns: (token, true, nil) when present or newly created; ("", false, nil)
// when the filesystem is mounted read-only; or an error on other I/O failures.
// Side effects: creates <root>/.media-root-id when absent on writable storage.
func EnsureRootMarker(root string) (string, bool, error) {
	if strings.TrimSpace(root) == "" {
		return "", false, errors.New("safefs: empty root path")
	}
	if tok, present, err := readRootMarker(root); err == nil {
		if present && tok != "" {
			return tok, true, nil
		}
		return "", false, errors.New("safefs: existing root marker is empty")
	} else if !errors.Is(err, os.ErrNotExist) {
		if isReadOnlyFSErr(err) {
			return "", false, nil
		}
		return "", false, err
	}

	var rnd [16]byte
	if _, err := rand.Read(rnd[:]); err != nil {
		return "", false, fmt.Errorf("safefs: generate root marker: %w", err)
	}
	token := hex.EncodeToString(rnd[:])
	markerPath := filepath.Join(root, RootMarkerFilename())

	f, err := os.OpenFile(markerPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		if errors.Is(err, os.ErrExist) {
			tok, present, rerr := readRootMarker(root)
			if rerr != nil {
				return "", false, rerr
			}
			if !present || tok == "" {
				return "", false, errors.New("safefs: existing root marker is empty")
			}
			return tok, true, nil
		}
		if isReadOnlyFSErr(err) {
			return "", false, nil
		}
		return "", false, err
	}
	_, werr := io.WriteString(f, token+"\n")
	serr := f.Sync()
	cerr := f.Close()
	if err := errors.Join(werr, serr, cerr); err != nil {
		_ = os.Remove(markerPath)
		if isReadOnlyFSErr(err) {
			return "", false, nil
		}
		return "", false, err
	}
	return token, true, nil
}

// ShouldTripMassDeleteGuard reports whether vanishing file counts should trip
// ReasonMassDeleteGuard instead of emitting deletion tombstones.
// Notes: trips when at least half of >= 10 prior files vanished, or when all
// >= 3 prior files vanished. Callers must only invoke this after a walk with
// zero skipped subdirectory errors.
func ShouldTripMassDeleteGuard(priorAvailable, vanished int) bool {
	if priorAvailable <= 0 || vanished <= 0 {
		return false
	}
	return (priorAvailable >= 10 && vanished*2 >= priorAvailable) ||
		(priorAvailable >= 3 && vanished >= priorAvailable)
}

// ValidateRelPathForOS validates a canonical slash-separated relative path
// (such as media_files.rel_path) for the current runtime.GOOS.
// Returns: nil when valid, or an error wrapping ErrInvalidRelPath without
// embedding raw path contents.
func ValidateRelPathForOS(rel string) error {
	return ValidateRelPathForTargetOS(rel, runtime.GOOS)
}

// ValidateRelPathForTargetOS validates a canonical slash-separated relative
// path for the specified target OS ("windows", "darwin", "linux", etc.).
// Always enforces: non-empty, valid UTF-8, NFC normalization, no backslashes,
// no leading/trailing/empty segments, no "." or ".." segments, and no ASCII
// control characters (0x00-0x1F, 0x7F). When goos == "windows", also rejects
// reserved characters (<>:"|?*), trailing dots or spaces, and reserved DOS
// device names (CON, PRN, AUX, NUL, COM1-COM9, LPT1-LPT9, with or without
// extensions).
func ValidateRelPathForTargetOS(rel, goos string) error {
	if rel == "" {
		return fmt.Errorf("%w: empty path", ErrInvalidRelPath)
	}
	if !utf8.ValidString(rel) {
		return fmt.Errorf("%w: invalid UTF-8", ErrInvalidRelPath)
	}
	if !norm.NFC.IsNormalString(rel) {
		return fmt.Errorf("%w: not NFC normalized", ErrInvalidRelPath)
	}
	if strings.ContainsRune(rel, '\\') {
		return fmt.Errorf("%w: contains backslash", ErrInvalidRelPath)
	}
	if strings.HasPrefix(rel, "/") || strings.HasSuffix(rel, "/") {
		return fmt.Errorf("%w: leading or trailing slash", ErrInvalidRelPath)
	}

	isWindows := strings.EqualFold(goos, "windows")
	for _, seg := range strings.Split(rel, "/") {
		if seg == "" {
			return fmt.Errorf("%w: empty path segment", ErrInvalidRelPath)
		}
		if seg == "." || seg == ".." {
			return fmt.Errorf("%w: traversal segment", ErrInvalidRelPath)
		}
		for _, r := range seg {
			if r < 0x20 || r == 0x7f {
				return fmt.Errorf("%w: control character", ErrInvalidRelPath)
			}
			if isWindows && strings.ContainsRune(`<>:"|?*`, r) {
				return fmt.Errorf("%w: reserved Windows character", ErrInvalidRelPath)
			}
		}
		if isWindows {
			last := seg[len(seg)-1]
			if last == '.' || last == ' ' {
				return fmt.Errorf("%w: trailing dot or space", ErrInvalidRelPath)
			}
			stem := seg
			if dot := strings.IndexByte(stem, '.'); dot >= 0 {
				stem = stem[:dot]
			}
			stem = strings.TrimRight(stem, " ")
			if winReservedDeviceNames[strings.ToUpper(stem)] {
				return fmt.Errorf("%w: reserved Windows device name", ErrInvalidRelPath)
			}
		}
	}
	return nil
}

var errMarkerIsDir = errors.New("safefs: root marker path is a directory")

func readRootMarker(root string) (token string, present bool, err error) {
	markerPath := filepath.Join(root, RootMarkerFilename())
	f, err := os.Open(markerPath)
	if err != nil {
		return "", false, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return "", false, err
	}
	if st.IsDir() {
		return "", false, errMarkerIsDir
	}
	b, err := io.ReadAll(io.LimitReader(f, maxRootMarkerBytes))
	if err != nil {
		return "", false, err
	}
	return strings.TrimSpace(string(b)), true, nil
}

func classifyRootErr(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, os.ErrNotExist) || isRootMissingErr(err):
		return ReasonRootMissing
	case errors.Is(err, os.ErrPermission) || isRootPermissionErr(err):
		return ReasonRootPermission
	default:
		return ReasonRootIOError
	}
}
