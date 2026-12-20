package probe

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// buildSyntheticMP4 creates a valid minimal ISO BMFF container with ftyp, moov,
// mvhd (duration), tkhd (width/height), and stsd (video fourcc).
func buildSyntheticMP4(fourcc string, width, height uint32, durationSec uint32) []byte {
	box := func(typ string, payload []byte) []byte {
		var b bytes.Buffer
		_ = binary.Write(&b, binary.BigEndian, uint32(8+len(payload)))
		b.WriteString(typ)
		b.Write(payload)
		return b.Bytes()
	}

	ftyp := box("ftyp", []byte("isom\x00\x00\x02\x00isom"))

	mvhdPayload := make([]byte, 100)
	binary.BigEndian.PutUint32(mvhdPayload[12:16], 1000)
	binary.BigEndian.PutUint32(mvhdPayload[16:20], durationSec*1000)
	mvhd := box("mvhd", mvhdPayload)

	tkhdPayload := make([]byte, 84)
	binary.BigEndian.PutUint32(tkhdPayload[76:80], width<<16)
	binary.BigEndian.PutUint32(tkhdPayload[80:84], height<<16)
	tkhd := box("tkhd", tkhdPayload)

	entry := box(fourcc, make([]byte, 8))
	var stsdPayload bytes.Buffer
	stsdPayload.Write([]byte{0, 0, 0, 0})
	_ = binary.Write(&stsdPayload, binary.BigEndian, uint32(1))
	stsdPayload.Write(entry)
	stsd := box("stsd", stsdPayload.Bytes())
	stbl := box("stbl", stsd)
	minf := box("minf", stbl)
	mdia := box("mdia", minf)
	trak := box("trak", append(tkhd, mdia...))
	moov := box("moov", append(mvhd, trak...))

	return append(ftyp, moov...)
}

func TestAnalyzeSyntheticMP4AndCorruptSafety(t *testing.T) {
	dir := t.TempDir()
	mp4Path := filepath.Join(dir, "MEDIA-104.mp4")
	if err := os.WriteFile(mp4Path, buildSyntheticMP4("av01", 3840, 2160, 7200), 0o600); err != nil {
		t.Fatal(err)
	}

	info, err := Analyze(context.Background(), mp4Path, true)
	if err != nil {
		t.Fatalf("Analyze: %v", err)
	}
	if info.Container != "mp4" || info.VideoCodec != "av1" || info.Width != 3840 || info.Height != 2160 || info.DurationMs != 7200_000 {
		t.Fatalf("unexpected MP4 info: %+v", info)
	}
	if len(info.ContentHash) != 64 {
		t.Fatalf("expected 64-hex SHA-256 content hash, got %q", info.ContentHash)
	}

	// Corrupt box length must never panic or OOM.
	corruptPath := filepath.Join(dir, "corrupt.mp4")
	if err := os.WriteFile(corruptPath, []byte{0, 0, 0, 12, 'f', 't', 'y', 'p', 'i', 's', 'o', 'm', 0xFF, 0xFF, 0xFF, 0xFF, 'm', 'o', 'o', 'v'}, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Analyze(context.Background(), corruptPath, true); err != nil {
		t.Fatalf("corrupt MP4 should not error fatally: %v", err)
	}
}

func expectedFastHash(data []byte) string {
	h := sha256.New()
	var sz [8]byte
	binary.LittleEndian.PutUint64(sz[:], uint64(len(data)))
	_, _ = h.Write(sz[:])
	if len(data) > 0 {
		n := len(data)
		if n > FastHashChunkSize {
			n = FastHashChunkSize
		}
		_, _ = h.Write(data[:n])
		_, _ = h.Write(data[len(data)-n:])
	}
	return "fh1:" + hex.EncodeToString(h.Sum(nil))
}

func TestFastHashSizesAndEdgeCases(t *testing.T) {
	dir := t.TempDir()
	sizes := []int{0, 1, 127, FastHashChunkSize - 1, FastHashChunkSize, FastHashChunkSize + 1, 2*FastHashChunkSize - 1, 2 * FastHashChunkSize, 3 * FastHashChunkSize}
	for _, n := range sizes {
		data := make([]byte, n)
		for i := range data {
			data[i] = byte((i*31 + 17) & 0xFF)
		}
		p := filepath.Join(dir, "sample.bin")
		if err := os.WriteFile(p, data, 0o600); err != nil {
			t.Fatal(err)
		}
		got, gotSize, err := FastHash(context.Background(), p)
		if err != nil {
			t.Fatalf("FastHash(size=%d): %v", n, err)
		}
		if gotSize != int64(n) {
			t.Fatalf("FastHash(size=%d) size=%d", n, gotSize)
		}
		want := expectedFastHash(data)
		if got != want {
			t.Fatalf("FastHash(size=%d) = %q, want %q", n, got, want)
		}
		if !strings.HasPrefix(got, "fh1:") || len(got) != 4+64 {
			t.Fatalf("unexpected format %q", got)
		}
	}

	// Head or tail mutation changes FastHash; middle-only mutation leaves it equal.
	big := make([]byte, 3*FastHashChunkSize)
	for i := range big {
		big[i] = byte(i % 251)
	}
	pBig := filepath.Join(dir, "big.bin")
	if err := os.WriteFile(pBig, big, 0o600); err != nil {
		t.Fatal(err)
	}
	baseHash, _, err := FastHash(context.Background(), pBig)
	if err != nil {
		t.Fatal(err)
	}

	mid := append([]byte(nil), big...)
	mid[FastHashChunkSize+1024] ^= 0xFF
	_ = os.WriteFile(pBig, mid, 0o600)
	midHash, _, _ := FastHash(context.Background(), pBig)
	if midHash != baseHash {
		t.Fatal("middle-only mutation should not change FastHash")
	}

	head := append([]byte(nil), big...)
	head[100] ^= 0xFF
	_ = os.WriteFile(pBig, head, 0o600)
	headHash, _, _ := FastHash(context.Background(), pBig)
	if headHash == baseHash {
		t.Fatal("head mutation must change FastHash")
	}

	tail := append([]byte(nil), big...)
	tail[len(tail)-100] ^= 0xFF
	_ = os.WriteFile(pBig, tail, 0o600)
	tailHash, _, _ := FastHash(context.Background(), pBig)
	if tailHash == baseHash {
		t.Fatal("tail mutation must change FastHash")
	}

	// Directory and cancelled context return errors.
	if _, _, err := FastHash(context.Background(), dir); err == nil {
		t.Fatal("expected error for directory")
	}
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := FastHash(cctx, pBig); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestFFprobeHelperProcess(t *testing.T) {
	if os.Getenv("MEDIA_TEST_FFPROBE_SLEEP") != "1" {
		return
	}
	time.Sleep(10 * time.Second)
	os.Exit(0)
}

func TestEnrichWithFFprobeRespectsBoundedTimeout(t *testing.T) {
	prevTimeout := ffprobeTimeout
	prevWait := ffprobeWaitDelay
	prevCmd := newFFprobeCmd
	t.Cleanup(func() {
		ffprobeTimeout = prevTimeout
		ffprobeWaitDelay = prevWait
		newFFprobeCmd = prevCmd
	})

	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ffprobeTimeout = 150 * time.Millisecond
	ffprobeWaitDelay = 150 * time.Millisecond
	newFFprobeCmd = func(ctx context.Context, _ string, _ ...string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, exe, "-test.run=TestFFprobeHelperProcess")
		cmd.Env = append(os.Environ(), "MEDIA_TEST_FFPROBE_SLEEP=1")
		return cmd
	}

	start := time.Now()
	var info Info
	enrichWithFFprobe(context.Background(), "ffprobe", "stalled.mkv", &info)
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("enrichWithFFprobe hung for %v, expected bounded timeout", elapsed)
	}
}

func TestWalkBoxesStopsOnStepBudgetAndCancel(t *testing.T) {
	// Build a file with more than maxISOBMFFBoxes empty 8-byte "free" boxes.
	const count = maxISOBMFFBoxes + 500
	data := make([]byte, count*8)
	for i := 0; i < count; i++ {
		binary.BigEndian.PutUint32(data[i*8:i*8+4], 8)
		copy(data[i*8+4:i*8+8], "free")
	}
	steps := 0
	var info Info
	walkBoxes(context.Background(), bytes.NewReader(data), 0, int64(len(data)), 0, &steps, &info)
	if steps != maxISOBMFFBoxes {
		t.Fatalf("steps = %d, want %d", steps, maxISOBMFFBoxes)
	}

	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	steps = 0
	walkBoxes(cctx, bytes.NewReader(data), 0, int64(len(data)), 0, &steps, &info)
	if steps != 0 {
		t.Fatalf("cancelled walkBoxes executed %d steps, want 0", steps)
	}
}
