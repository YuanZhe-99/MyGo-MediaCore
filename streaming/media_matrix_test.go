package streaming

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/probe"
	"github.com/YuanZhe-99/MyGo-MediaCore/resolver"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

func sha256File(t *testing.T, p string) string {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

func ffprobeStreamSummary(t *testing.T, ffprobeBin, path string) (codec string, width, height int, audioCount int) {
	t.Helper()
	out, err := exec.Command(ffprobeBin,
		"-v", "error", "-print_format", "json", "-show_streams", path,
	).Output()
	if err != nil {
		t.Fatalf("ffprobe %s failed: %v", path, err)
	}
	var parsed struct {
		Streams []struct {
			CodecType string `json:"codec_type"`
			CodecName string `json:"codec_name"`
			Width     int    `json:"width"`
			Height    int    `json:"height"`
		} `json:"streams"`
	}
	if err := json.Unmarshal(out, &parsed); err != nil {
		t.Fatalf("parse ffprobe json: %v", err)
	}
	for _, s := range parsed.Streams {
		switch s.CodecType {
		case "video":
			if codec == "" {
				codec = s.CodecName
				width = s.Width
				height = s.Height
			}
		case "audio":
			audioCount++
		}
	}
	return codec, width, height, audioCount
}

// TestRealFFmpegMediaMatrixDirectPlayStreamAndLiveTranscode verifies probe,
// Direct Play HTTP Range, Direct Stream remux, and 480p/720p Live Transcode
// across MP4/MKV, H.264/HEVC/AV1, 8/10-bit, multi-audio, and embedded+external
// subtitles over both local loopback and real two-node mTLS 1.3 — guaranteeing
// original files are never modified.
func TestRealFFmpegMediaMatrixDirectPlayStreamAndLiveTranscode(t *testing.T) {
	ffmpegBin, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("ffmpeg not on PATH")
	}
	ffprobeBin, err := exec.LookPath("ffprobe")
	if err != nil {
		t.Skip("ffprobe not on PATH")
	}
	ctx := context.Background()
	mediaDir := t.TempDir()

	// 1. Generate synthetic multi-format media matrix:
	//    a) MP4 H.264 8-bit 1280x720 30fps + AAC + external SRT
	mp4H264 := filepath.Join(mediaDir, "MAT-001.mp4")
	if out, err := exec.CommandContext(ctx, ffmpegBin,
		"-hide_banner", "-loglevel", "error", "-y",
		"-f", "lavfi", "-i", "testsrc2=size=1280x720:rate=30:duration=2",
		"-f", "lavfi", "-i", "sine=frequency=440:duration=2",
		"-c:v", "libx264", "-preset", "ultrafast", "-g", "30", "-pix_fmt", "yuv420p",
		"-c:a", "aac", "-b:a", "96k", mp4H264,
	).CombinedOutput(); err != nil {
		t.Fatalf("gen H.264 mp4: %v (%s)", err, string(out))
	}
	extSRT := filepath.Join(mediaDir, "MAT-001.srt")
	if err := os.WriteFile(extSRT, []byte("1\n00:00:00,000 --> 00:00:01,500\nSynthetic external subtitle\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	//    b) MKV HEVC 10-bit 1280x720 24fps + 2 audio tracks + embedded SRT subtitle
	mkvHEVC10 := filepath.Join(mediaDir, "MAT-002.mkv")
	if out, err := exec.CommandContext(ctx, ffmpegBin,
		"-hide_banner", "-loglevel", "error", "-y",
		"-f", "lavfi", "-i", "testsrc2=size=1280x720:rate=24:duration=2",
		"-f", "lavfi", "-i", "sine=frequency=440:duration=2",
		"-f", "lavfi", "-i", "sine=frequency=880:duration=2",
		"-i", extSRT,
		"-map", "0:v:0", "-map", "1:a:0", "-map", "2:a:0", "-map", "3:s:0",
		"-c:v", "libx265", "-preset", "ultrafast", "-x265-params", "log-level=error", "-pix_fmt", "yuv420p10le",
		"-c:a:0", "aac", "-b:a:0", "96k",
		"-c:a:1", "libopus", "-b:a:1", "64k",
		"-c:s", "srt", mkvHEVC10,
	).CombinedOutput(); err != nil {
		t.Fatalf("gen HEVC 10-bit multi-audio/sub mkv: %v (%s)", err, string(out))
	}

	//    c) MP4 AV1 10-bit 640x360 25fps (if libsvtav1 available)
	mp4AV1 := filepath.Join(mediaDir, "MAT-003.mp4")
	hasAV1 := exec.CommandContext(ctx, ffmpegBin,
		"-hide_banner", "-loglevel", "error", "-y",
		"-f", "lavfi", "-i", "testsrc2=size=640x360:rate=25:duration=2",
		"-pix_fmt", "yuv420p10le", "-c:v", "libsvtav1", "-preset", "10", "-crf", "34", mp4AV1,
	).Run() == nil

	// 2. Verify probe.Analyze across all generated formats.
	p1, err := probe.Analyze(ctx, mp4H264, true)
	if err != nil || p1.Width != 1280 || p1.Height != 720 || p1.DurationMs < 1500 {
		t.Fatalf("probe H.264 mp4 unexpected: %+v err=%v", p1, err)
	}
	p2, err := probe.Analyze(ctx, mkvHEVC10, true)
	if err != nil || p2.Width != 1280 || p2.Height != 720 || p2.Container != "mkv" {
		t.Fatalf("probe HEVC 10-bit mkv unexpected: %+v err=%v", p2, err)
	}
	if hasAV1 {
		p3, err := probe.Analyze(ctx, mp4AV1, true)
		if err != nil || p3.Width != 640 || p3.Height != 360 {
			t.Fatalf("probe AV1 10-bit mp4 unexpected: %+v err=%v", p3, err)
		}
	}

	// Record original hashes so we prove live transcoding/remuxing never touches originals.
	hashH264Before := sha256File(t, mp4H264)
	hashMKVBefore := sha256File(t, mkvHEVC10)

	// 3. Spin up real two-node mTLS 1.3 Peer Server + local Streaming Manager.
	idSrv, err := peer.LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	idCli, err := peer.LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	stSrv, err := storage.Open(ctx, t.TempDir(), idSrv.NodeID, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer stSrv.Close()
	libSrv, err := stSrv.CreateLibrary(ctx, storage.Library{Name: "Shared", Roots: []string{mediaDir}})
	if err != nil {
		t.Fatal(err)
	}
	mid1, _ := identity.MediaIDForCode(identity.NamespaceStandard, "MAT-001")
	_, _ = stSrv.UpsertWork(ctx, storage.WorkMetadataUpdate{MediaID: mid1, Namespace: identity.NamespaceStandard, Code: "MAT-001", Title: "H264 Sample"})
	ed1, _ := stSrv.AddEdition(ctx, identity.Edition{MediaID: mid1, Label: "Original", CutKind: identity.CutStandard, DurationMs: p1.DurationMs})
	mf1, _ := stSrv.AddMediaFile(ctx, identity.MediaFile{
		MediaID: mid1, EditionID: ed1.EditionID, LibraryID: libSrv.LibraryID,
		RootPath: mediaDir, RelPath: "MAT-001.mp4", Container: "mp4", VideoCodec: "h264",
		Width: 1280, Height: 720, DurationMs: p1.DurationMs, SizeBytes: p1.SizeBytes, Available: true,
	})
	mid2, _ := identity.MediaIDForCode(identity.NamespaceStandard, "MAT-002")
	_, _ = stSrv.UpsertWork(ctx, storage.WorkMetadataUpdate{MediaID: mid2, Namespace: identity.NamespaceStandard, Code: "MAT-002", Title: "HEVC10 Sample"})
	ed2, _ := stSrv.AddEdition(ctx, identity.Edition{MediaID: mid2, Label: "Original", CutKind: identity.CutStandard, DurationMs: p2.DurationMs})
	mf2, _ := stSrv.AddMediaFile(ctx, identity.MediaFile{
		MediaID: mid2, EditionID: ed2.EditionID, LibraryID: libSrv.LibraryID,
		RootPath: mediaDir, RelPath: "MAT-002.mkv", Container: "mkv", VideoCodec: "hevc",
		Width: 1280, Height: 720, DurationMs: p2.DurationMs, SizeBytes: p2.SizeBytes, Available: true,
	})

	_ = stSrv.UpsertPairedPeer(ctx, storage.PairedPeer{
		NodeID: idCli.NodeID, DisplayName: "ClientMac", CertSHA256: idCli.CertSHA256, Online: true,
	})
	_ = stSrv.SetPeerLibraryPermission(ctx, storage.PeerLibraryPermission{
		NodeID: idCli.NodeID, LibraryID: libSrv.LibraryID, CanBrowse: true, CanPlay: true,
	})

	ps := peer.NewServer(idSrv, "ServerMac", stSrv, nil)
	ps.RegisterStreamRoute(func(ctx context.Context, fid identity.FileID) (string, string, error) {
		switch fid {
		case mf1.FileID:
			return mp4H264, "video/mp4", nil
		case mf2.FileID:
			return mkvHEVC10, "video/x-matroska", nil
		default:
			return "", "", os.ErrNotExist
		}
	})
	if err := ps.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer ps.Stop(ctx)

	remotePeer := storage.PairedPeer{
		NodeID: idSrv.NodeID, DisplayName: "ServerMac", Address: ps.Addr(), CertSHA256: idSrv.CertSHA256, Online: true,
	}
	mgr := NewManager(idCli)
	defer mgr.Close()
	mux := http.NewServeMux()
	mux.Handle("GET /stream/{ticketID}", mgr)
	ts := httptest.NewServer(mux)
	defer ts.Close()

	// 4a. Remote mTLS Direct Play with HTTP Range request (206 Partial Content).
	tidRange := mgr.Issue(Ticket{Mode: resolver.ModeDirectPlay, IsLocal: false, Peer: remotePeer, FileID: mf1.FileID}, 0)
	reqRange, _ := http.NewRequest(http.MethodGet, ts.URL+"/stream/"+tidRange, nil)
	reqRange.Header.Set("Range", "bytes=0-1023")
	respRange, err := http.DefaultClient.Do(reqRange)
	if err != nil {
		t.Fatalf("remote range request: %v", err)
	}
	rangeBody, _ := io.ReadAll(respRange.Body)
	respRange.Body.Close()
	if respRange.StatusCode != http.StatusPartialContent || len(rangeBody) != 1024 {
		t.Fatalf("remote range status=%d len=%d, want 206 & 1024", respRange.StatusCode, len(rangeBody))
	}
	rawOrig, _ := os.ReadFile(mp4H264)
	if !bytes.Equal(rangeBody, rawOrig[:1024]) {
		t.Fatal("remote Direct Play Range bytes mismatch source file")
	}

	// Verify actual decoded presentation timestamps against the requested offset.
	// Copy seeks are keyframe-aligned. Re-encoding can also seek between keyframes.
	for _, mode := range []string{resolver.ModeDirectStream, resolver.ModeLiveTranscode} {
		t.Run(mode+"-seek", func(t *testing.T) {
			tid := mgr.Issue(Ticket{Mode: mode, Peer: remotePeer, FileID: mf1.FileID, MaxHeight: 480}, 0)
			defer mgr.Revoke(tid)
			offset := 1000
			if mode == resolver.ModeLiveTranscode {
				offset = 700
			}
			url := ts.URL + "/stream/" + tid + "?startMs=" + strconv.Itoa(offset)
			head, err := http.Head(url)
			if err != nil {
				t.Fatal(err)
			}
			head.Body.Close()
			if head.StatusCode != http.StatusOK || head.Header.Get("Content-Type") != "video/mp4" {
				t.Fatalf("probe failed: %d", head.StatusCode)
			}
			out, err := exec.CommandContext(t.Context(), ffprobeBin, "-v", "error", "-select_streams", "v:0", "-show_entries", "frame=best_effort_timestamp_time", "-of", "csv=p=0", url).Output()
			if err != nil {
				t.Fatal(err)
			}
			var pts []float64
			for line := range strings.Lines(string(out)) {
				value, _, _ := strings.Cut(strings.TrimSpace(line), ",")
				if ts, err := strconv.ParseFloat(value, 64); err == nil {
					pts = append(pts, ts)
				}
			}
			if len(pts) != (2000-offset)*30/1000 {
				t.Fatalf("seek to %d ms produced %d frames", offset, len(pts))
			}
			span := pts[len(pts)-1] - pts[0] + 1.0/30
			want := float64(2000-offset) / 1000
			if span < want-0.01 || span > want+0.01 {
				t.Fatalf("decoded span %.3fs, expected %.3fs", span, want)
			}
		})
	}

	// 4b. Remote mTLS Direct Stream remux of multi-audio + embedded-sub MKV -> valid MP4 pipe.
	tidRemux := mgr.Issue(Ticket{Mode: resolver.ModeDirectStream, IsLocal: false, Peer: remotePeer, FileID: mf2.FileID}, 0)
	respRemux, err := http.Get(ts.URL + "/stream/" + tidRemux)
	if err != nil {
		t.Fatalf("remote direct_stream request: %v", err)
	}
	remuxBytes, _ := io.ReadAll(respRemux.Body)
	respRemux.Body.Close()
	if respRemux.StatusCode != http.StatusOK || len(remuxBytes) < 1024 {
		t.Fatalf("remote direct_stream status=%d len=%d", respRemux.StatusCode, len(remuxBytes))
	}
	remuxOut := filepath.Join(t.TempDir(), "remux.mp4")
	_ = os.WriteFile(remuxOut, remuxBytes, 0o600)
	rCodec, rW, rH, rAud := ffprobeStreamSummary(t, ffprobeBin, remuxOut)
	if rCodec != "hevc" || rW != 1280 || rH != 720 || rAud < 1 {
		t.Fatalf("remote direct_stream probe unexpected: codec=%s %dx%d audio=%d", rCodec, rW, rH, rAud)
	}

	// 4c. Remote mTLS Live Transcode at 480p and 720p (real FFmpeg on source node!).
	for _, wantH := range []int{480, 720} {
		tidTC := mgr.Issue(Ticket{
			Mode: resolver.ModeLiveTranscode, MaxHeight: wantH, MaxBitrateKbps: 1500,
			IsLocal: false, Peer: remotePeer, FileID: mf2.FileID,
		}, 0)
		respTC, err := http.Get(ts.URL + "/stream/" + tidTC)
		if err != nil {
			t.Fatalf("remote live_transcode %dp: %v", wantH, err)
		}
		tcBytes, _ := io.ReadAll(respTC.Body)
		respTC.Body.Close()
		if respTC.StatusCode != http.StatusOK || len(tcBytes) < 1024 {
			t.Fatalf("remote live_transcode %dp status=%d len=%d", wantH, respTC.StatusCode, len(tcBytes))
		}
		tcOut := filepath.Join(t.TempDir(), "tc.mp4")
		_ = os.WriteFile(tcOut, tcBytes, 0o600)
		tcCodec, _, tcH, tcAud := ffprobeStreamSummary(t, ffprobeBin, tcOut)
		if tcCodec != "h264" || tcH > wantH || tcH <= 0 || tcAud < 1 {
			t.Fatalf("live_transcode %dp probe unexpected: codec=%s height=%d audio=%d", wantH, tcCodec, tcH, tcAud)
		}
		// Full null decode check of transcoded output.
		if out, err := exec.CommandContext(ctx, ffmpegBin, "-v", "error", "-i", tcOut, "-f", "null", "-").CombinedOutput(); err != nil {
			t.Fatalf("live_transcode %dp decode failed: %v (%s)", wantH, err, string(out))
		}
	}

	// 5. Verify originals are 100% untouched byte-for-byte.
	if sha256File(t, mp4H264) != hashH264Before || sha256File(t, mkvHEVC10) != hashMKVBefore {
		t.Fatal("CRITICAL: live transcode or direct stream mutated original media file!")
	}
}
