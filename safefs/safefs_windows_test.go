//go:build windows

package safefs

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestWindowsRenameNoReplaceAndPathSemantics(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	// 1. Direct renameNoReplace moves when dst is absent.
	src := filepath.Join(dir, "clip.tmp")
	dst := filepath.Join(dir, "MEDIA-501.mkv")
	if err := os.WriteFile(src, []byte("new-av1"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := renameNoReplace(src, dst); err != nil {
		t.Fatalf("renameNoReplace absent dst: %v", err)
	}
	if _, err := os.Stat(src); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected src moved away, err=%v", err)
	}

	// 2. Direct renameNoReplace refuses to overwrite existing dst (including different case on NTFS).
	src2 := filepath.Join(dir, "clip2.tmp")
	if err := os.WriteFile(src2, []byte("attacker-bytes"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := renameNoReplace(src2, filepath.Join(dir, "media-501.mkv")); !errors.Is(err, os.ErrExist) {
		t.Fatalf("renameNoReplace expected os.ErrExist on case-colliding NTFS file, got %v", err)
	}
	gotDst, err := os.ReadFile(dst)
	if err != nil || string(gotDst) != "new-av1" {
		t.Fatalf("existing dst was altered: err=%v got=%q", err, gotDst)
	}
	gotSrc2, err := os.ReadFile(src2)
	if err != nil || string(gotSrc2) != "attacker-bytes" {
		t.Fatalf("rejected src was altered: err=%v got=%q", err, gotSrc2)
	}

	// 3. SamePath & PathWithinRoot handle mixed case and forward/backslash separators.
	upperDir := strings.ToUpper(dir[:1]) + dir[1:]
	lowerDir := strings.ToLower(dir[:1]) + dir[1:]
	if !SamePath(filepath.ToSlash(upperDir)+"/Sub/A.MP4", lowerDir+`\sub\a.mp4`) {
		t.Fatal("SamePath should match mixed-case drive/path and slash styles on Windows")
	}
	if _, err := PathWithinRoot(upperDir, filepath.ToSlash(lowerDir)+"/nested/new.mp4"); err != nil {
		t.Fatalf("PathWithinRoot rejected valid mixed-case slash candidate: %v", err)
	}
	if _, err := PathWithinRoot(upperDir, filepath.ToSlash(lowerDir)+"/nested/../../escape.mp4"); !errors.Is(err, ErrPathEscape) {
		t.Fatalf("PathWithinRoot allowed traversal with forward slashes: %v", err)
	}

	// 4. StageCopyNoOverwrite with verified SHA-256 preserves source on NTFS and rejects collision.
	stageDst := filepath.Join(dir, "staged", "MEDIA-502.mp4")
	hash, err := StageCopyNoOverwrite(ctx, dst, stageDst, "")
	if err != nil || hash == "" {
		t.Fatalf("StageCopyNoOverwrite failed: hash=%q err=%v", hash, err)
	}
	if _, err := StageCopyNoOverwrite(ctx, src2, stageDst, ""); !errors.Is(err, os.ErrExist) {
		t.Fatalf("StageCopyNoOverwrite overwrote existing dst: %v", err)
	}
}
