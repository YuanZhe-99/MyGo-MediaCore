package safefs

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestMoveNoOverwriteProtectsExistingFile(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "src.mp4")
	dst := filepath.Join(dir, "dst.mp4")
	if err := os.WriteFile(src, []byte("new-data"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dst, []byte("keep-me"), 0o600); err != nil {
		t.Fatal(err)
	}

	if _, _, err := MoveNoOverwrite(context.Background(), src, dst, "", false); !errors.Is(err, os.ErrExist) {
		t.Fatalf("same-volume MoveNoOverwrite expected os.ErrExist, got %v", err)
	}
	if _, _, err := MoveNoOverwrite(context.Background(), src, dst, "", true); !errors.Is(err, os.ErrExist) {
		t.Fatalf("cross-volume MoveNoOverwrite expected os.ErrExist, got %v", err)
	}
	gotDst, _ := os.ReadFile(dst)
	gotSrc, _ := os.ReadFile(src)
	if string(gotDst) != "keep-me" || string(gotSrc) != "new-data" {
		t.Fatalf("files modified on collision: dst=%q src=%q", gotDst, gotSrc)
	}
}

func TestStageCopyNoOverwriteKeepsSourceAndVerifiesHash(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "a.bin")
	dst := filepath.Join(dir, "sub", "b.bin")
	if err := os.WriteFile(src, []byte("payload-12345"), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	want, err := HashFile(ctx, src)
	if err != nil {
		t.Fatal(err)
	}
	// Wrong expected hash must fail and leave dst absent.
	if _, err := StageCopyNoOverwrite(ctx, src, dst, "0000000000000000000000000000000000000000000000000000000000000000"); err == nil {
		t.Fatal("expected mismatch error")
	}
	if _, err := os.Stat(dst); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected dst absent on mismatch, got %v", err)
	}
	got, err := StageCopyNoOverwrite(ctx, src, dst, want)
	if err != nil || got != want {
		t.Fatalf("StageCopyNoOverwrite got=%s err=%v", got, err)
	}
	if _, err := os.Stat(src); err != nil {
		t.Fatalf("source must remain intact after StageCopyNoOverwrite: %v", err)
	}
}

func TestPathWithinRootBlocksTraversal(t *testing.T) {
	root := t.TempDir()
	if _, err := PathWithinRoot(root, filepath.Join(root, "ok", "file.mp4")); err != nil {
		t.Fatalf("expected inside path to succeed, got %v", err)
	}
	if _, err := PathWithinRoot(root, filepath.Join(root, "..", "escape.mp4")); !errors.Is(err, ErrPathEscape) {
		t.Fatalf("expected ErrPathEscape, got %v", err)
	}
}
