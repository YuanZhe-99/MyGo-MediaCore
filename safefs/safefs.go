// Package safefs provides cross-platform, zero-overwrite filesystem primitives
// shared by the AV1 optimizer, library organizer, backup receiver, offline
// cache, and upgrade rollback paths.
//
// Invariants:
//   - Existing files are never overwritten by default (hard-link atomic commit
//     or O_CREATE|O_EXCL exclusive allocation).
//   - Cross-volume moves can stage and verify a SHA-256 copy while leaving the
//     source untouched until the caller commits its database transaction.
//   - Containment helpers validate paths against symlink escapes.
package safefs

import (
	"context"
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
	"sync/atomic"
)

// ErrPathEscape reports that a candidate path resolves outside its allowed root.
var ErrPathEscape = errors.New("safefs: path escapes allowed root")

var (
	errRenameNoReplaceUnsupported = errors.New("safefs: atomic rename-no-replace unsupported")
	testForceNoLinkFallback       atomic.Bool
)

func setTestForceNoLinkFallback(on bool) func() {
	prev := testForceNoLinkFallback.Swap(on)
	return func() { testForceNoLinkFallback.Store(prev) }
}

// SamePath reports whether a and b refer to the same cleaned filesystem path,
// accounting for case-insensitive defaults on Windows and macOS.
func SamePath(a, b string) bool {
	ca := filepath.Clean(a)
	cb := filepath.Clean(b)
	if runtime.GOOS == "windows" || runtime.GOOS == "darwin" {
		return strings.EqualFold(ca, cb)
	}
	return ca == cb
}

// PathWithinRoot validates that candidate resolves strictly inside root (after
// cleaning and resolving symlinks on existing path components).
// Inputs: root (must be an existing directory or cleanable path) and candidate.
// Returns: the cleaned absolute candidate path or ErrPathEscape.
func PathWithinRoot(root, candidate string) (string, error) {
	absRoot, err := filepath.Abs(filepath.Clean(root))
	if err != nil {
		return "", err
	}
	realRoot, err := resolveExistingPrefix(absRoot)
	if err != nil {
		realRoot = absRoot
	}
	absCand, err := filepath.Abs(filepath.Clean(candidate))
	if err != nil {
		return "", err
	}
	// Resolve symlinks on the deepest existing ancestor of absCand so a newly
	// created destination file inside a symlinked subdirectory is caught too.
	realCand, err := resolveExistingPrefix(absCand)
	if err != nil {
		return "", err
	}
	rel, err := filepath.Rel(realRoot, realCand)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return "", fmt.Errorf("%w: %s", ErrPathEscape, filepath.Base(candidate))
	}
	return absCand, nil
}

func resolveExistingPrefix(p string) (string, error) {
	if resolved, err := filepath.EvalSymlinks(p); err == nil {
		return resolved, nil
	}
	var tail []string
	cur := p
	for {
		parent := filepath.Dir(cur)
		if parent == cur {
			return p, nil
		}
		tail = append([]string{filepath.Base(cur)}, tail...)
		cur = parent
		if resolved, err := filepath.EvalSymlinks(cur); err == nil {
			parts := append([]string{resolved}, tail...)
			return filepath.Join(parts...), nil
		}
	}
}

// HashFile computes the streaming lowercase hex SHA-256 digest of path.
func HashFile(ctx context.Context, path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	buf := make([]byte, 1<<20)
	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		n, err := f.Read(buf)
		if n > 0 {
			_, _ = h.Write(buf[:n])
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return "", err
		}
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// LinkOrMoveNoOverwrite publishes src at dst without ever overwriting an
// existing file at dst, even under concurrent writers or on filesystems that
// do not support hard links (FAT32, exFAT, SMB/NAS). When src and dst refer to
// the same file in the same directory and differ only in basename letter case
// (e.g. domain.Current().Scheme+"-104.mkv" -> "MEDIA-104.mkv" on Windows/macOS), it performs a safe
// two-hop rename through a random sibling temporary name (".media-case-<rand>").
// Strategy:
//  1. Native atomic no-overwrite rename (macOS renameatx_np RENAME_EXCL,
//     Linux renameat2 RENAME_NOREPLACE, Windows MoveFileExW flags=0).
//  2. Atomic os.Link(src, dst) + os.Remove(src) where hard links are supported.
//  3. Exclusive O_CREATE|O_EXCL copy + fsync + SHA-256 verification + source
//     removal when neither atomic rename-no-replace nor hard links exist (never
//     falling back to racy Lstat+os.Rename).
func LinkOrMoveNoOverwrite(src, dst string) error {
	cleanSrc := filepath.Clean(src)
	cleanDst := filepath.Clean(dst)
	if cleanSrc == cleanDst {
		return nil
	}
	srcInfo, srcErr := os.Lstat(cleanSrc)
	if srcErr != nil {
		return srcErr
	}
	if dstInfo, dstErr := os.Lstat(cleanDst); dstErr == nil {
		if os.SameFile(srcInfo, dstInfo) {
			if isCaseOnlySameFile(cleanSrc, cleanDst, srcInfo, dstInfo) {
				return renameCaseOnly(cleanSrc, cleanDst)
			}
			return nil
		}
		return os.ErrExist
	} else if !errors.Is(dstErr, os.ErrNotExist) {
		return dstErr
	}

	if !testForceNoLinkFallback.Load() {
		if err := renameNoReplace(src, dst); err == nil {
			return nil
		} else if errors.Is(err, os.ErrExist) {
			return os.ErrExist
		} else if !errors.Is(err, errRenameNoReplaceUnsupported) {
			return err
		}

		if err := os.Link(src, dst); err == nil {
			if rmErr := os.Remove(src); rmErr != nil {
				return rmErr
			}
			return nil
		} else if errors.Is(err, os.ErrExist) {
			return os.ErrExist
		} else if isCrossDeviceErr(err) {
			return err
		}
	}

	// Filesystem supports neither RENAME_EXCL/RENAME_NOREPLACE nor hard links
	// (e.g. exFAT/FAT32/legacy SMB on macOS/Linux). Allocate dst exclusively via
	// O_CREATE|O_EXCL, stream-copy + fsync + verify SHA-256, and remove src only
	// after dst is verified on disk so a concurrent creator is never overwritten.
	return copyExclusiveAndRemove(src, dst, srcInfo.Mode().Perm())
}

func isCaseOnlySameFile(cleanSrc, cleanDst string, srcInfo, dstInfo os.FileInfo) bool {
	if !os.SameFile(srcInfo, dstInfo) {
		return false
	}
	baseSrc := filepath.Base(cleanSrc)
	baseDst := filepath.Base(cleanDst)
	if baseSrc == baseDst || !strings.EqualFold(baseSrc, baseDst) {
		return false
	}
	dirSrc := filepath.Dir(cleanSrc)
	dirDst := filepath.Dir(cleanDst)
	if SamePath(dirSrc, dirDst) {
		return true
	}
	ds, errS := os.Lstat(dirSrc)
	dd, errD := os.Lstat(dirDst)
	return errS == nil && errD == nil && os.SameFile(ds, dd)
}

func renameCaseOnly(src, dst string) error {
	dir := filepath.Dir(src)
	var tmp string
	for attempt := 0; attempt < 16; attempt++ {
		var rnd [8]byte
		if _, err := rand.Read(rnd[:]); err != nil {
			return fmt.Errorf("safefs: generate temp case-rename name: %w", err)
		}
		cand := filepath.Join(dir, domain.Hidden("case-")+hex.EncodeToString(rnd[:]))
		err := renameStepNoOverwrite(src, cand)
		if err == nil {
			tmp = cand
			break
		}
		if errors.Is(err, os.ErrExist) {
			continue
		}
		return err
	}
	if tmp == "" {
		return errors.New("safefs: could not allocate temporary name for case-only rename")
	}
	if err := renameStepNoOverwrite(tmp, dst); err != nil {
		if rbErr := renameStepNoOverwrite(tmp, src); rbErr != nil {
			return errors.Join(err, fmt.Errorf("safefs: rollback case-only rename failed: %w", rbErr))
		}
		return err
	}
	return nil
}

func renameStepNoOverwrite(src, dst string) error {
	if !testForceNoLinkFallback.Load() {
		err := renameNoReplace(src, dst)
		if err == nil || !errors.Is(err, errRenameNoReplaceUnsupported) {
			return err
		}
	}
	// On filesystems without atomic rename-no-replace (e.g. exFAT/FAT32),
	// verify dst is absent before renaming because O_CREATE|O_EXCL cannot
	// allocate a case-only target without duplicating the whole video file.
	if _, err := os.Lstat(dst); err == nil {
		return os.ErrExist
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return os.Rename(src, dst)
}

func isCrossDeviceErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "cross-device") || strings.Contains(msg, "different disk drive")
}

func copyExclusiveAndRemove(src, dst string, perm os.FileMode) error {
	if perm == 0 {
		perm = 0o600
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, perm)
	if err != nil {
		_ = in.Close()
		return err
	}
	cleanupDst := true
	defer func() {
		if cleanupDst {
			_ = os.Remove(dst)
		}
	}()

	srcHash := sha256.New()
	buf := make([]byte, 1<<20)
	for {
		n, rerr := in.Read(buf)
		if n > 0 {
			if _, werr := out.Write(buf[:n]); werr != nil {
				_ = out.Close()
				_ = in.Close()
				return werr
			}
			_, _ = srcHash.Write(buf[:n])
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			_ = out.Close()
			_ = in.Close()
			return rerr
		}
	}
	syncErr := out.Sync()
	closeOutErr := out.Close()
	_ = in.Close()
	if syncErr != nil || closeOutErr != nil {
		return errors.Join(syncErr, closeOutErr)
	}
	want := hex.EncodeToString(srcHash.Sum(nil))
	got, err := HashFile(context.Background(), dst)
	if err != nil {
		return err
	}
	if !strings.EqualFold(got, want) {
		return fmt.Errorf("safefs: exclusive copy verification mismatch (got %s, want %s)", got, want)
	}
	cleanupDst = false
	if err := os.Remove(src); err != nil {
		return err
	}
	return nil
}

// StageCopyNoOverwrite copies src into an exclusive temp file next to dst,
// fsyncs it, verifies its SHA-256 digest matches expectedHash (or the computed
// digest of src when expectedHash is empty), and atomically publishes it to dst
// without overwriting any existing file and WITHOUT removing src.
// Returns the verified SHA-256 hex digest.
func StageCopyNoOverwrite(ctx context.Context, src, dst, expectedHash string) (string, error) {
	if _, err := os.Lstat(dst); err == nil {
		return "", os.ErrExist
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return "", err
	}
	in, err := os.Open(src)
	if err != nil {
		return "", err
	}
	tmp, tmpPath, err := CreateTempExclusive(filepath.Dir(dst), filepath.Base(dst)+domain.Hidden("part-"))
	if err != nil {
		_ = in.Close()
		return "", err
	}
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()

	srcHash := sha256.New()
	buf := make([]byte, 1<<20)
	for {
		if err := ctx.Err(); err != nil {
			_ = tmp.Close()
			_ = in.Close()
			return "", err
		}
		n, rerr := in.Read(buf)
		if n > 0 {
			if _, werr := tmp.Write(buf[:n]); werr != nil {
				_ = tmp.Close()
				_ = in.Close()
				return "", werr
			}
			_, _ = srcHash.Write(buf[:n])
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			_ = tmp.Close()
			_ = in.Close()
			return "", rerr
		}
	}
	syncErr := tmp.Sync()
	closeTmpErr := tmp.Close()
	_ = in.Close()
	if syncErr != nil || closeTmpErr != nil {
		return "", errors.Join(syncErr, closeTmpErr)
	}
	want := hex.EncodeToString(srcHash.Sum(nil))
	if expectedHash != "" && !strings.EqualFold(want, expectedHash) {
		return "", fmt.Errorf("safefs: source hash mismatch (got %s, want %s)", want, expectedHash)
	}
	// Re-read the synced temp file from disk to verify persistence against storage corruption.
	got, err := HashFile(ctx, tmpPath)
	if err != nil {
		return "", err
	}
	if !strings.EqualFold(got, want) {
		return "", fmt.Errorf("safefs: staged copy verification mismatch (got %s, want %s)", got, want)
	}
	if err := LinkOrMoveNoOverwrite(tmpPath, dst); err != nil {
		return "", err
	}
	cleanupTmp = false
	return got, nil
}

// MoveNoOverwrite moves src to dst without ever overwriting an existing file.
// When crossVolume is false it first attempts a same-filesystem no-overwrite
// link+unlink (falling back to copy-verify-publish-remove across devices).
// Returns (usedCopy, verifiedHash, error).
// Note: when callers must keep src alive until a database transaction commits,
// call StageCopyNoOverwrite directly and remove src after commit.
func MoveNoOverwrite(ctx context.Context, src, dst, expectedHash string, crossVolume bool) (bool, string, error) {
	if dstInfo, err := os.Lstat(dst); err == nil {
		srcInfo, serr := os.Lstat(src)
		if crossVolume || serr != nil || !isCaseOnlySameFile(filepath.Clean(src), filepath.Clean(dst), srcInfo, dstInfo) {
			return false, "", os.ErrExist
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return false, "", err
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return false, "", err
	}
	if !crossVolume {
		if err := LinkOrMoveNoOverwrite(src, dst); err == nil {
			return false, expectedHash, nil
		} else if errors.Is(err, os.ErrExist) {
			return false, "", os.ErrExist
		}
		// Fall through to cross-volume copy-verify-publish-remove.
	}
	hash, err := StageCopyNoOverwrite(ctx, src, dst, expectedHash)
	if err != nil {
		return true, "", err
	}
	if err := os.Remove(src); err != nil {
		return true, hash, err
	}
	return true, hash, nil
}

// CreateTempExclusive creates a new file inside dir with O_CREATE|O_EXCL|O_RDWR.
func CreateTempExclusive(dir, prefix string) (*os.File, string, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, "", err
	}
	f, err := os.CreateTemp(dir, prefix+"*")
	if err != nil {
		return nil, "", err
	}
	return f, f.Name(), nil
}

// MoveToUniqueNoOverwrite moves src into dir under baseName, appending
// -<suffix> (and -1, -2, ...) if a file already exists, never overwriting any
// existing path. Returns the final destination path.
func MoveToUniqueNoOverwrite(ctx context.Context, src, dir, baseName, suffix string) (string, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	ext := filepath.Ext(baseName)
	stem := strings.TrimSuffix(baseName, ext)
	candidates := []string{baseName}
	if suffix != "" {
		candidates = append(candidates, stem+"-"+suffix+ext)
	}
	for i := 1; i <= 1000; i++ {
		if suffix != "" {
			candidates = append(candidates, fmt.Sprintf("%s-%s-%d%s", stem, suffix, i, ext))
		} else {
			candidates = append(candidates, fmt.Sprintf("%s-%d%s", stem, i, ext))
		}
	}
	for _, name := range candidates {
		dst := filepath.Join(dir, name)
		_, _, err := MoveNoOverwrite(ctx, src, dst, "", false)
		if err == nil {
			return dst, nil
		}
		if errors.Is(err, os.ErrExist) {
			continue
		}
		return "", err
	}
	return "", fmt.Errorf("safefs: could not allocate unique filename for %s", baseName)
}
