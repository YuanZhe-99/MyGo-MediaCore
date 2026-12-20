package scanner

import (
	"bytes"
	"encoding/binary"
	"github.com/YuanZhe-99/MyGo-MediaCore/probe"
	"io/fs"

	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

func openScannerTestStore(t *testing.T) (*storage.Store, storage.Library, string, func(time.Duration)) {
	t.Helper()
	ctx := context.Background()
	now := time.Date(2026, 12, 16, 15, 0, 0, 0, time.UTC)
	st, err := storage.Open(ctx, t.TempDir(), identity.NewNodeID(), func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	root := filepath.Join(t.TempDir(), "lib")
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	lib, err := st.CreateLibrary(ctx, storage.Library{Name: "TestLib", Roots: []string{root}})
	if err != nil {
		t.Fatal(err)
	}
	return st, lib, root, func(d time.Duration) { now = now.Add(d) }
}

func syntheticMP4(fourcc string, width, height, durSec uint32, salt byte) []byte {
	box := func(typ string, payload []byte) []byte {
		var b bytes.Buffer
		_ = binary.Write(&b, binary.BigEndian, uint32(8+len(payload)))
		b.WriteString(typ)
		b.Write(payload)
		return b.Bytes()
	}
	ftyp := box("ftyp", []byte{'i', 's', 'o', 'm', 0, 0, 2, salt})
	mvhdPayload := make([]byte, 100)
	binary.BigEndian.PutUint32(mvhdPayload[12:16], 1000)
	binary.BigEndian.PutUint32(mvhdPayload[16:20], durSec*1000)
	tkhdPayload := make([]byte, 84)
	binary.BigEndian.PutUint32(tkhdPayload[76:80], width<<16)
	binary.BigEndian.PutUint32(tkhdPayload[80:84], height<<16)
	entry := box(fourcc, make([]byte, 8))
	var stsdPayload bytes.Buffer
	stsdPayload.Write([]byte{0, 0, 0, 0})
	_ = binary.Write(&stsdPayload, binary.BigEndian, uint32(1))
	stsdPayload.Write(entry)
	trak := box("trak", append(box("tkhd", tkhdPayload), box("mdia", box("minf", box("stbl", box("stsd", stsdPayload.Bytes()))))...))
	moov := box("moov", append(box("mvhd", mvhdPayload), trak...))
	return append(ftyp, moov...)
}

func TestSingleFileProbeErrorAndErroredSubdirResilience(t *testing.T) {
	ctx := context.Background()
	st, lib, root, _ := openScannerTestStore(t)

	goodA := filepath.Join(root, "GOOD-001.mp4")
	badFile := filepath.Join(root, "BAD-002.mp4")
	subDir := filepath.Join(root, "sub-err")
	subFile := filepath.Join(subDir, "SDIR-003.mp4")
	if err := os.MkdirAll(subDir, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(goodA, syntheticMP4("avc1", 1280, 720, 300, 1), 0o600)
	_ = os.WriteFile(badFile, syntheticMP4("avc1", 1280, 720, 300, 2), 0o600)
	_ = os.WriteFile(subFile, syntheticMP4("avc1", 1280, 720, 300, 3), 0o600)

	// Inject probe error for BAD-002 on initial scan -> GOOD-001 & SUB-003 still succeed!
	origAnalyze := analyzeFn
	analyzeFn = func(ctx context.Context, path string, computeHash bool) (probe.Info, error) {
		if filepath.Base(path) == "BAD-002.mp4" {
			return probe.Info{}, fs.ErrPermission
		}
		return origAnalyze(ctx, path, computeHash)
	}
	t.Cleanup(func() { analyzeFn = origAnalyze })

	rep, err := ScanLibrary(ctx, st, lib)
	if err != nil {
		t.Fatalf("single-file error aborted scan: %v", err)
	}
	if rep.ScannedFiles != 2 || rep.AddedWorks != 2 || rep.SkippedErrors != 1 {
		t.Fatalf("report = %+v, want scanned=2 added=2 skipped=1", rep)
	}

	// Restore probe so BAD-002 is indexed, then inject a WalkDir error on sub-err.
	analyzeFn = origAnalyze
	if _, err := ScanLibrary(ctx, st, lib); err != nil {
		t.Fatalf("second scan: %v", err)
	}

	origWalk := walkDirFn
	walkDirFn = func(r string, fn fs.WalkDirFunc) error {
		return origWalk(r, func(p string, d fs.DirEntry, err error) error {
			if filepath.Clean(p) == filepath.Clean(subDir) {
				if cerr := fn(p, d, fs.ErrPermission); cerr != nil {
					return cerr
				}
				return filepath.SkipDir
			}
			return fn(p, d, err)
		})
	}
	t.Cleanup(func() { walkDirFn = origWalk })

	for i := 0; i < 3; i++ {
		if _, err := ScanLibrary(ctx, st, lib); err != nil {
			t.Fatalf("scan %d with errored subdir: %v", i, err)
		}
	}
	files, err := st.ListLibrarySyncFiles(ctx, lib.LibraryID)
	if err != nil {
		t.Fatal(err)
	}
	var subFiles []storage.SyncMediaFile
	for _, file := range files {
		if file.RelPath == "sub-err/SDIR-003.mp4" {
			subFiles = append(subFiles, file)
		}
	}
	if len(subFiles) != 1 || !subFiles[0].Available {
		t.Fatalf("file under errored subdir was marked offline: %+v", subFiles)
	}
	sf, _ := st.GetSyncMediaFile(ctx, subFiles[0].FileID)
	if sf.MissingStreak != 0 {
		t.Fatalf("file under errored subdir incremented missing_streak=%d, want 0", sf.MissingStreak)
	}
	if tombs, _ := st.ListSyncFileTombstoneChanges(ctx, lib.LibraryID, 0, 50); len(tombs) != 0 {
		t.Fatalf("errored subdir emitted tombstones: %+v", tombs)
	}
}
