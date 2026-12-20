package updater

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

func TestSignedManifestAndSafeUpgradeRollback(t *testing.T) {
	ctx := context.Background()

	// 1. Ed25519 manifest signature & artifact SHA-256 verification.
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	artPath := filepath.Join(t.TempDir(), "media-v0.1.0.exe")
	artData := []byte("signed-release-binary-payload")
	if err := os.WriteFile(artPath, artData, 0o600); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(artData)
	m := ReleaseManifest{
		Version:  "0.1.0",
		Platform: "windows/arm64",
		SHA256:   hex.EncodeToString(sum[:]),
		Download: "https://example.invalid/media-v0.1.0.exe",
	}
	SignManifest(&m, priv)
	if err := VerifyManifest(m, pub); err != nil {
		t.Fatalf("VerifyManifest valid: %v", err)
	}
	if err := VerifyArtifactSHA256(artPath, m.SHA256); err != nil {
		t.Fatalf("VerifyArtifactSHA256 valid: %v", err)
	}
	tampered := m
	tampered.Version = "0.9.9"
	if err := VerifyManifest(tampered, pub); err == nil {
		t.Fatal("expected tampered manifest signature to fail")
	}

	// 2. Pre-upgrade VACUUM INTO snapshot + simulated corruption + RollbackUpgrade.
	dataDir := t.TempDir()
	nodeID := identity.NewNodeID()
	st, err := storage.Open(ctx, dataDir, nodeID, nil)
	if err != nil {
		t.Fatal(err)
	}
	lib, err := st.CreateLibrary(ctx, storage.Library{Name: "BeforeUpgrade", Roots: []string{t.TempDir()}})
	if err != nil {
		t.Fatal(err)
	}
	backupDir, err := PrepareSafeUpgrade(ctx, st, dataDir, "0.0.9")
	if err != nil {
		t.Fatalf("PrepareSafeUpgrade: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	// Simulate failed migration corrupting the real db/media.db and adding a bad library.
	realMediaDB := filepath.Join(dataDir, "db", "media.db")
	if err := os.WriteFile(realMediaDB, []byte("corrupted-by-failed-migration"), 0o600); err != nil {
		t.Fatal(err)
	}
	_ = os.Remove(realMediaDB + "-wal")
	_ = os.Remove(realMediaDB + "-shm")

	if err := RollbackUpgrade(backupDir, dataDir); err != nil {
		t.Fatalf("RollbackUpgrade: %v", err)
	}
	st2, err := storage.Open(ctx, dataDir, nodeID, nil)
	if err != nil {
		t.Fatalf("reopen after rollback: %v", err)
	}
	defer st2.Close()
	libs, err := st2.ListLibraries(ctx)
	if err != nil || len(libs) != 1 || libs[0].LibraryID != lib.LibraryID {
		t.Fatalf("expected restored library BeforeUpgrade, got %+v err=%v", libs, err)
	}
}

func TestRollbackUpgradeRejectsCorruptBackupAndPreservesLiveDBs(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name    string
		corrupt func(t *testing.T, backupDir string)
	}{
		{
			name: "non-sqlite payload",
			corrupt: func(t *testing.T, backupDir string) {
				t.Helper()
				if err := os.WriteFile(filepath.Join(backupDir, "media.db"), []byte("not-a-valid-sqlite-file"), 0o600); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "corrupted sqlite header and page bytes",
			corrupt: func(t *testing.T, backupDir string) {
				t.Helper()
				p := filepath.Join(backupDir, "userdata.db")
				b, err := os.ReadFile(p)
				if err != nil {
					t.Fatal(err)
				}
				// Corrupt bytes past the 100-byte header inside the first B-tree page.
				if len(b) < 256 {
					t.Fatalf("unexpectedly small backup DB: %d bytes", len(b))
				}
				for i := 100; i < 200; i++ {
					b[i] ^= 0xFF
				}
				if err := os.WriteFile(p, b, 0o600); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "empty backup file",
			corrupt: func(t *testing.T, backupDir string) {
				t.Helper()
				if err := os.WriteFile(filepath.Join(backupDir, "catalog.db"), nil, 0o600); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "missing backup file",
			corrupt: func(t *testing.T, backupDir string) {
				t.Helper()
				if err := os.Remove(filepath.Join(backupDir, "media.db")); err != nil {
					t.Fatal(err)
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dataDir := t.TempDir()
			nodeID := identity.NewNodeID()
			st, err := storage.Open(ctx, dataDir, nodeID, nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := st.CreateLibrary(ctx, storage.Library{Name: "SnapshotLib", Roots: []string{t.TempDir()}}); err != nil {
				t.Fatal(err)
			}
			backupDir, err := PrepareSafeUpgrade(ctx, st, dataDir, "0.0.13")
			if err != nil {
				t.Fatalf("PrepareSafeUpgrade: %v", err)
			}
			liveLib, err := st.CreateLibrary(ctx, storage.Library{Name: "LiveOnlyLib", Roots: []string{t.TempDir()}})
			if err != nil {
				t.Fatal(err)
			}
			if err := st.Close(); err != nil {
				t.Fatal(err)
			}

			tc.corrupt(t, backupDir)

			// Write a sentinel sidecar to confirm live WAL/SHM files are untouched on failed rollback.
			walSentinel := filepath.Join(dataDir, "db", "catalog.db-wal")
			if err := os.WriteFile(walSentinel, []byte("keep-me"), 0o600); err != nil {
				t.Fatal(err)
			}

			err = RollbackUpgrade(backupDir, dataDir)
			if err == nil {
				t.Fatal("expected RollbackUpgrade to fail for corrupt/invalid backup")
			}
			if strings.Contains(err.Error(), "%!w") {
				t.Fatalf("unexpected malformed format verb in error: %v", err)
			}
			if _, serr := os.Stat(filepath.Join(dataDir, "db", ".rollback.tmp")); !os.IsNotExist(serr) {
				t.Fatalf("expected rollback staging dir cleaned up, stat err=%v", serr)
			}
			if got, rerr := os.ReadFile(walSentinel); rerr != nil || string(got) != "keep-me" {
				t.Fatalf("expected live WAL sidecar untouched on rejected rollback, got %q err=%v", got, rerr)
			}
			_ = os.Remove(walSentinel)

			stAfter, err := storage.Open(ctx, dataDir, nodeID, nil)
			if err != nil {
				t.Fatalf("reopen live DBs after rejected rollback: %v", err)
			}
			defer stAfter.Close()
			libs, err := stAfter.ListLibraries(ctx)
			if err != nil {
				t.Fatalf("ListLibraries: %v", err)
			}
			foundLive := false
			for _, l := range libs {
				if l.LibraryID == liveLib.LibraryID {
					foundLive = true
				}
			}
			if !foundLive {
				t.Fatalf("live database was altered by rejected rollback: got %+v", libs)
			}
		})
	}
}
