package download

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/YuanZhe-99/MyGo-MediaCore/safefs"
)

// TestPublishReceiptNativeIdentity verifies that a durable copy receipt also identifies the volume.
func TestPublishReceiptNativeIdentity(t *testing.T) {
	q := testQueue(t)
	j := stagedJob(t, q, Publishing, map[string]string{"clip.mp4": "data"})
	j.link = func(*os.Root, string, string) error { return errors.ErrUnsupported }
	q.host.CopyVerified = func(ctx context.Context, src, dst string) error {
		_, err := safefs.StageCopyNoOverwrite(ctx, src, dst, "")
		return err
	}
	q.host.Indexed = func(context.Context, string, string, []string) error { return ErrOffline }
	if err := q.publish(t.Context(), &j); !errors.Is(err, ErrOffline) {
		t.Fatal(err)
	}
	h := sha256.Sum256([]byte("clip.mp4"))
	b, err := q.stageRecord(&j, ".published-"+hex.EncodeToString(h[:]), nil)
	if err != nil {
		t.Fatal(err)
	}
	var receipt publicationReceipt
	if err := json.Unmarshal(b, &receipt); err != nil {
		t.Fatal(err)
	}
	vol, number, ok := strings.Cut(receipt.Identity, ":")
	if !ok || vol == "" || number == "" {
		t.Fatal("receipt lacks a volume/file identity", receipt.Identity)
	}
	if receipt.sameIdentity("different:" + number) {
		t.Fatal("mistook identical file numbers on different volumes")
	}
	// Older receipts have no volume prefix but are authenticated to the same library root.
	receipt.Identity = number
	if err := q.rememberPublication(&j, ".published-"+hex.EncodeToString(h[:]), receipt); err != nil {
		t.Fatal(err)
	}
	q.host.CopyVerified = nil
	q.host.Indexed = nil
	if err := q.publish(t.Context(), &j); err != nil {
		t.Fatal("legacy receipt could not replay", err)
	}
}

// TestPublishIdentityRace rejects a file swapped between the directory lookup and handle open.
func TestPublishIdentityRace(t *testing.T) {
	dir, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	if err := dir.WriteFile("clip.mp4", []byte("data"), 0600); err != nil {
		t.Fatal(err)
	}
	prior, err := dir.Lstat("clip.mp4")
	if err != nil {
		t.Fatal(err)
	}
	if err := dir.Rename("clip.mp4", "moved.mp4"); err != nil {
		t.Fatal(err)
	}
	if err := dir.WriteFile("clip.mp4", []byte("data"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := dir.Chtimes("clip.mp4", prior.ModTime(), prior.ModTime()); err != nil {
		t.Fatal(err)
	}
	if _, _, err := inspectCopy(t.Context(), dir, "clip.mp4", prior, true); !errors.Is(err, ErrConflict) {
		t.Fatal("used replacement handle", err)
	}
}

// TestPublishMissingFileNumber recovers a private copy, but never claims an ambiguous public file.
func TestPublishMissingFileNumber(t *testing.T) {
	q := testQueue(t)
	j := stagedJob(t, q, Publishing, map[string]string{"clip.mp4": "data"})
	j.link = func(*os.Root, string, string) error { return errors.ErrUnsupported }
	tmp := NewID()
	if err := j.stage.WriteFile(".copy-"+tmp, []byte("data"), 0600); err != nil {
		t.Fatal(err)
	}
	fi, err := j.stage.Lstat(".copy-" + tmp)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte("data"))
	name := sha256.Sum256([]byte("clip.mp4"))
	record := ".published-" + hex.EncodeToString(name[:])
	receipt := publicationReceipt{Destination: "clip.mp4", Temporary: tmp, Digest: hex.EncodeToString(sum[:]), Size: fi.Size(), Modified: fi.ModTime().UnixNano()}
	if err := q.rememberPublication(&j, record, receipt); err != nil {
		t.Fatal(err)
	}
	q.host.Indexed = func(context.Context, string, string, []string) error { return ErrOffline }
	if err := q.publish(t.Context(), &j); !errors.Is(err, ErrOffline) {
		t.Fatal("missing ID prevented initial publication", err)
	}
	data, err := q.stageRecord(&j, record, nil)
	if err != nil {
		t.Fatal(err)
	}
	var stored publicationReceipt
	if err := json.Unmarshal(data, &stored); err != nil || stored.Identity == "" {
		t.Error("failed to refresh available identity before publication", err)
	}
	stored.Identity = ""
	if err := q.rememberPublication(&j, record, stored); err != nil {
		t.Fatal(err)
	}
	q.host.Indexed = nil
	if err := q.publish(t.Context(), &j); !errors.Is(err, ErrConflict) {
		t.Fatal("claimed an existing file without proof", err)
	}
	if b, err := os.ReadFile(filepath.Join(j.lib.Root, "clip.mp4")); err != nil || string(b) != "data" {
		t.Fatal("ambiguous destination changed", err)
	}
}
