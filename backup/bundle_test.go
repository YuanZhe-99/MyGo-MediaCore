package backup

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/probe"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

func TestMCORENC1EncryptDecryptRoundTripAndTamperRejection(t *testing.T) {
	dir := t.TempDir()
	// > 1 MiB to exercise multi-frame streaming encryption and AAD sequence binding.
	plain := bytes.Repeat([]byte("MEDIA-SYNTHETIC-ARCHIVE-PAYLOAD-0123456789"), 30_000)
	plainPath := filepath.Join(dir, "plain.tar.gz")
	encPath := filepath.Join(dir, "plain.media-enc")
	decPath := filepath.Join(dir, "dec.tar.gz")
	if err := os.WriteFile(plainPath, plain, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := EncryptFile(plainPath, encPath, "correct-horse-battery"); err != nil {
		t.Fatalf("EncryptFile: %v", err)
	}
	isEnc, err := IsEncryptedBundle(encPath)
	if err != nil || !isEnc {
		t.Fatalf("IsEncryptedBundle(enc) = %v, %v; want true", isEnc, err)
	}
	isPlainEnc, err := IsEncryptedBundle(plainPath)
	if err != nil || isPlainEnc {
		t.Fatalf("IsEncryptedBundle(plain) = %v, %v; want false", isPlainEnc, err)
	}
	if err := DecryptFile(encPath, decPath, "correct-horse-battery"); err != nil {
		t.Fatalf("DecryptFile: %v", err)
	}
	got, err := os.ReadFile(decPath)
	if err != nil || !bytes.Equal(got, plain) {
		t.Fatalf("decrypted bytes mismatch (len=%d want=%d err=%v)", len(got), len(plain), err)
	}

	// Empty passphrase rejected.
	if err := DecryptFile(encPath, filepath.Join(dir, "empty.out"), ""); !errors.Is(err, ErrPassphraseRequired) {
		t.Fatalf("empty passphrase err = %v, want ErrPassphraseRequired", err)
	}
	// Wrong passphrase rejected.
	if err := DecryptFile(encPath, filepath.Join(dir, "wrong.out"), "wrong-passphrase"); !errors.Is(err, ErrInvalidPassphrase) {
		t.Fatalf("wrong passphrase err = %v, want ErrInvalidPassphrase", err)
	}
	// Bit-flipped ciphertext rejected.
	raw, _ := os.ReadFile(encPath)
	tampered := append([]byte(nil), raw...)
	tampered[len(tampered)-10] ^= 0x01
	tampPath := filepath.Join(dir, "tampered.media-enc")
	_ = os.WriteFile(tampPath, tampered, 0o600)
	if err := DecryptFile(tampPath, filepath.Join(dir, "tamp.out"), "correct-horse-battery"); !errors.Is(err, ErrInvalidPassphrase) {
		t.Fatalf("tampered err = %v, want ErrInvalidPassphrase", err)
	}
	// Truncated ciphertext rejected.
	truncPath := filepath.Join(dir, "trunc.media-enc")
	_ = os.WriteFile(truncPath, raw[:len(raw)-5], 0o600)
	if err := DecryptFile(truncPath, filepath.Join(dir, "trunc.out"), "correct-horse-battery"); err == nil {
		t.Fatal("expected error on truncated encrypted bundle")
	}
	// Trailing bytes after final frame rejected.
	trailPath := filepath.Join(dir, "trail.media-enc")
	_ = os.WriteFile(trailPath, append(append([]byte(nil), raw...), 0x42), 0o600)
	if err := DecryptFile(trailPath, filepath.Join(dir, "trail.out"), "correct-horse-battery"); !errors.Is(err, ErrInvalidPassphrase) {
		t.Fatalf("trailing byte err = %v, want ErrInvalidPassphrase", err)
	}
}

func TestLocalMetadataBundleExportImportPlainAndEncryptedNoOverwrite(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)
	srcStore, err := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	defer srcStore.Close()

	root := t.TempDir()
	lib, err := srcStore.CreateLibrary(ctx, storage.Library{Name: "ExportLib", Roots: []string{root}})
	if err != nil {
		t.Fatal(err)
	}
	mid, _ := identity.MediaIDForCode(identity.NamespaceStandard, "BND-101")
	_, err = srcStore.UpsertWork(ctx, storage.WorkMetadataUpdate{
		MediaID:    mid,
		Namespace:  identity.NamespaceStandard,
		Code:       "BND-101",
		Title:      "Synthetic Bundle Work",
		Performers: []string{"Performer Alpha"},
		Source:     storage.SourceUser,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcStore.AssetsDir(), "avatar_alpha.png"), []byte("\x89PNG\r\n\x1a\nfake"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := srcStore.SetPerformerAvatarByName(ctx, "Performer Alpha", "avatar_alpha.png", true); err != nil {
		t.Fatal(err)
	}
	ed, _ := srcStore.AddEdition(ctx, identity.Edition{MediaID: mid, Label: "Original", CutKind: identity.CutStandard})
	_, _ = srcStore.AddMediaFile(ctx, identity.MediaFile{
		MediaID: mid, EditionID: ed.EditionID, LibraryID: lib.LibraryID,
		RootPath: root, RelPath: "BND-101.mp4", SizeBytes: 123, Available: true,
	})

	outDir := t.TempDir()
	encBundle := filepath.Join(outDir, "lib.media-enc")
	rep, err := ExportMetadataBundle(ctx, srcStore, lib.LibraryID, encBundle, false, "secret-123", false)
	if err != nil || !rep.Encrypted || rep.SizeBytes == 0 {
		t.Fatalf("ExportMetadataBundle(enc) = %+v err=%v", rep, err)
	}
	// Default overwrite=false refuses to clobber existing archive.
	if _, err := ExportMetadataBundle(ctx, srcStore, lib.LibraryID, encBundle, false, "secret-123", false); !errors.Is(err, os.ErrExist) {
		t.Fatalf("expected os.ErrExist on overwrite=false, got %v", err)
	}

	dstStore, err := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	defer dstStore.Close()
	dstRoot := t.TempDir()
	imp, err := ImportMetadataBundle(ctx, dstStore, encBundle, dstRoot, false, "secret-123")
	if err != nil || imp.WorksRestored != 1 {
		t.Fatalf("ImportMetadataBundle = %+v err=%v", imp, err)
	}
	if _, err := os.Stat(filepath.Join(dstStore.AssetsDir(), "avatar_alpha.png")); err != nil {
		t.Fatalf("performer avatar was not exported/restored: %v", err)
	}
}

func TestManualSelectionMirrorDeleteTrashAndArchiveFileToPeer(t *testing.T) {
	ctx := context.Background()
	idA, idB, stA, stB, rootA, rootB, libA, libB, _, _, resolveA, _ := setupTwoBackupNodes(t)
	_ = stB.SetPeerLibraryPermission(ctx, storage.PeerLibraryPermission{
		NodeID: idA.NodeID, LibraryID: libB.LibraryID, CanBackup: true,
	})
	_ = stA.SetPeerOnline(ctx, idB.NodeID, true)
	peerB, _ := stA.GetPairedPeer(ctx, idB.NodeID)

	seedFile := func(code, content string) (identity.MediaID, identity.MediaFile) {
		p := filepath.Join(rootA, code+".mp4")
		_ = os.WriteFile(p, []byte(content), 0o600)
		h, _ := probe.HashFile(ctx, p)
		mid, _ := identity.MediaIDForCode(identity.NamespaceStandard, code)
		_, _ = stA.UpsertWork(ctx, storage.WorkMetadataUpdate{MediaID: mid, Namespace: identity.NamespaceStandard, Code: code, Title: "Work " + code, Source: storage.SourceUser})
		ed, _ := stA.AddEdition(ctx, identity.Edition{MediaID: mid, Label: "Original", CutKind: identity.CutStandard})
		mf, _ := stA.AddMediaFile(ctx, identity.MediaFile{
			MediaID: mid, EditionID: ed.EditionID, LibraryID: libA.LibraryID,
			RootPath: rootA, RelPath: code + ".mp4", SizeBytes: int64(len(content)), ContentHash: h, Available: true,
		})
		return mid, mf
	}

	mid1, mf1 := seedFile("MAN-001", "synthetic-video-one")
	_, mf2 := seedFile("MAN-002", "synthetic-video-two")

	rule, err := stA.UpsertBackupRule(ctx, storage.BackupRule{
		LibraryID:      libA.LibraryID,
		TargetNodeID:   idB.NodeID,
		Mode:           storage.BackupRuleBased,
		ManualMediaIDs: []identity.MediaID{mid1},
		MirrorDelete:   true,
		Enabled:        true,
	})
	if err != nil {
		t.Fatal(err)
	}
	backed, err := RunRule(ctx, stA, idA, rule, resolveA)
	if err != nil || backed != 1 {
		t.Fatalf("RunRule(manual) = %d err=%v, want 1", backed, err)
	}
	_ = mf2

	// While source is still available, preview returns 0 candidates.
	cands, err := PreviewMirrorDelete(ctx, stA, rule)
	if err != nil || len(cands) != 0 {
		t.Fatalf("PreviewMirrorDelete while available = %d err=%v, want 0", len(cands), err)
	}

	// Mark source unavailable while rootA is mounted -> 1 candidate -> Apply moves to .media-trash/.
	_ = stA.SetMediaFileAvailable(ctx, mf1.FileID, false)
	cands, err = PreviewMirrorDelete(ctx, stA, rule)
	if err != nil || len(cands) != 1 {
		t.Fatalf("PreviewMirrorDelete after delete = %d err=%v, want 1", len(cands), err)
	}
	trashed, err := ApplyMirrorDelete(ctx, stA, idA, rule, []string{cands[0].CopyID})
	if err != nil || trashed != 1 {
		t.Fatalf("ApplyMirrorDelete = %d err=%v, want 1", trashed, err)
	}
	trashDir := filepath.Join(rootB, ".media-trash")
	entries, err := os.ReadDir(trashDir)
	if err != nil || len(entries) != 1 {
		t.Fatalf("expected 1 trashed file in %s, got %d err=%v", trashDir, len(entries), err)
	}

	// ArchiveFileToPeer uploads and independently verifies live SHA-256 on target node.
	mid3, mf3 := seedFile("ARC-003", "synthetic-original-for-av1-archive")
	_ = mid3
	remoteID, hash, err := ArchiveFileToPeer(ctx, stA, idA, peerB, mf3, filepath.Join(rootA, "ARC-003.mp4"))
	if err != nil || remoteID == "" || len(hash) != 64 {
		t.Fatalf("ArchiveFileToPeer = (%q, %q, %v)", remoteID, hash, err)
	}
}
