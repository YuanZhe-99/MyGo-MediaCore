package peer

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"github.com/YuanZhe-99/MyGo-MediaCore/ffmpegbin"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/resolver"
)

// NormalizeTranscodeProfile clamps a requested live transcode height and picks
// a matching default video/audio bitrate (distinct for 480p, 720p, and 1080p+).
func NormalizeTranscodeProfile(maxHeight, maxBitrateKbps int) (height, videoKbps, audioKbps int) {
	height = maxHeight
	if height <= 0 {
		height = 720
	}
	if height < 240 {
		height = 240
	}
	if height > 2160 {
		height = 2160
	}
	videoKbps = maxBitrateKbps
	switch {
	case height <= 480:
		if videoKbps <= 0 {
			videoKbps = 1200
		}
		audioKbps = 96
	case height <= 720:
		if videoKbps <= 0 {
			videoKbps = 2800
		}
		audioKbps = 128
	default:
		if videoKbps <= 0 {
			videoKbps = 6000
		}
		audioKbps = 160
	}
	return height, videoKbps, audioKbps
}

// BuildFFmpegLiveArgs returns the FFmpeg CLI arguments for streaming inputPath
// from the beginning as a temporary fragmented MP4 pipe without ever modifying
// inputPath.
func BuildFFmpegLiveArgs(inputPath, mode string, maxHeight, maxBitrateKbps int) []string {
	return BuildFFmpegLiveArgsAt(inputPath, mode, maxHeight, maxBitrateKbps, 0)
}

// BuildFFmpegLiveArgsAt returns the FFmpeg CLI arguments for streaming
// inputPath starting at startMs (fast input keyframe seek when startMs > 0) as
// a temporary fragmented MP4 pipe without ever modifying inputPath.
// Inputs: inputPath local media path, delivery mode, maxHeight, maxBitrateKbps,
// and startMs initial offset in milliseconds (clamped to >= 0).
// Returns: complete FFmpeg argument slice writing fragmented MP4 to stdout.
func BuildFFmpegLiveArgsAt(inputPath, mode string, maxHeight, maxBitrateKbps int, startMs int64) []string {
	args := []string{"-hide_banner", "-loglevel", "error"}
	if startMs > 0 {
		args = append(args, "-ss", fmt.Sprintf("%.3f", float64(startMs)/1000.0))
	}
	if mode == resolver.ModeDirectStream {
		return append(args,
			"-i", inputPath,
			"-map", "0:v:0", "-map", "0:a?", "-sn",
			"-c", "copy",
			"-f", "mp4", "-movflags", "frag_keyframe+empty_moov",
			"pipe:1",
		)
	}
	h, vbps, abps := NormalizeTranscodeProfile(maxHeight, maxBitrateKbps)
	return append(args,
		"-i", inputPath,
		"-map", "0:v:0", "-map", "0:a:0?", "-sn",
		"-vf", fmt.Sprintf("scale=-2:min(ih\\,%d)", h),
		"-c:v", "libx264", "-preset", "veryfast", "-crf", "23",
		"-maxrate", fmt.Sprintf("%dk", vbps),
		"-bufsize", fmt.Sprintf("%dk", vbps*2),
		"-pix_fmt", "yuv420p",
		"-c:a", "aac", "-b:a", fmt.Sprintf("%dk", abps),
		// Deliver media before the next keyframe without forcing more keyframes or reducing quality.
		"-f", "mp4", "-movflags", "frag_keyframe+empty_moov", "-frag_duration", "500000",
		"pipe:1",
	)
}

// RegisterStreamRoute mounts GET /peer/v1/files/{fileID}/stream on s, strictly
// requiring mTLS 1.3 authentication and per-library can_play = 1 authorization.
// Inputs: resolveFileFn maps a validated FileID to a root-bounded local path
// and content type (never accepting paths from remote peers).
func (s *Server) RegisterStreamRoute(resolveFileFn func(context.Context, identity.FileID) (string, string, error)) {
	s.RegisterStreamRouteWithTransfer(resolveFileFn, nil)
}

// RegisterStreamRouteWithTransfer registers the authenticated playback route with
// optional task admission after the grant and file path have been verified.
// The returned completion function runs once, including when admission is denied.
func (s *Server) RegisterStreamRouteWithTransfer(resolveFileFn func(context.Context, identity.FileID) (string, string, error), begin func(context.Context, string) (context.Context, context.CancelFunc, bool)) {
	s.HandleAuthenticated("GET /peer/v1/files/{fileID}/stream", s.handlePeerFileStream(resolveFileFn, begin))
}

// handlePeerFileStream checks authorization before allowing a request to wake the network.
func (s *Server) handlePeerFileStream(resolveFileFn func(context.Context, identity.FileID) (string, string, error), begin func(context.Context, string) (context.Context, context.CancelFunc, bool)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		caller, ok := CallerFromContext(r.Context())
		if !ok || resolveFileFn == nil {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		fid := identity.FileID(r.PathValue("fileID"))
		if !identity.ValidID(string(fid)) {
			http.Error(w, "invalid fileId", http.StatusBadRequest)
			return
		}
		mf, err := s.store.GetMediaFile(r.Context(), fid)
		if err != nil {
			http.Error(w, "file not found", http.StatusNotFound)
			return
		}
		ctx, finish, allowed := s.store.BeginPeerPlayback(r.Context(), caller, mf.LibraryID)
		defer finish()
		if !allowed {
			http.Error(w, "play permission denied", http.StatusForbidden)
			return
		}

		absPath, ct, err := resolveFileFn(ctx, fid)
		if err != nil || ctx.Err() != nil {
			http.Error(w, "file unavailable", http.StatusForbidden)
			return
		}
		serveAuthorizedStream(w, r.WithContext(ctx), mf, absPath, ct, begin)
	}
}

// serveAuthorizedStream owns the transfer until the file closes or the transcoder exits.
func serveAuthorizedStream(w http.ResponseWriter, r *http.Request, mf identity.MediaFile, absPath, ct string, begin func(context.Context, string) (context.Context, context.CancelFunc, bool)) {
	if begin != nil {
		ctx, finish, ok := begin(r.Context(), "peer-stream")
		defer finish()
		if !ok || ctx.Err() != nil {
			http.Error(w, "stream unavailable", http.StatusServiceUnavailable)
			return
		}
		r = r.WithContext(ctx)
	}
	w, release := BindStreamResponse(r.Context(), w)
	defer release()
	mode := strings.TrimSpace(r.URL.Query().Get("mode"))
	if mode == resolver.ModeDirectStream || mode == resolver.ModeLiveTranscode {
		height, _ := strconv.Atoi(r.URL.Query().Get("height"))
		bitrate, _ := strconv.Atoi(r.URL.Query().Get("bitrate"))
		if r.Method == http.MethodHead {
			ServeLiveStreamHead(w, absPath, mode, height, bitrate)
			return
		}
		startMs, _ := strconv.ParseInt(r.URL.Query().Get("startMs"), 10, 64)
		ServeLiveStreamAt(r.Context(), w, absPath, mode, height, bitrate, startMs)
		return
	}

	f, err := os.Open(absPath)
	if err != nil {
		http.Error(w, "file unavailable", http.StatusNotFound)
		return
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil || st.IsDir() {
		http.Error(w, "file unavailable", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", ct)
	if mf.ContentHash != "" {
		w.Header().Set(domain.Header("SHA256"), mf.ContentHash)
	}
	if mf.Container != "" {
		w.Header().Set(domain.Header("Container"), mf.Container)
	}
	http.ServeContent(w, r, filepath.Base(absPath), st.ModTime(), f)
}

// BindStreamResponse interrupts stalled writes when a peer grant or loopback ticket ends.
// Defer release before returning from the HTTP handler to retire the deadline callback.
func BindStreamResponse(ctx context.Context, w http.ResponseWriter) (http.ResponseWriter, func()) {
	controller := http.NewResponseController(w)
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(done)
		_ = controller.SetWriteDeadline(time.Now())
	})
	return &streamTaskWriter{ResponseWriter: w, ctx: ctx, controller: controller}, func() {
		if !stop() {
			<-done
		}
		_ = controller.SetWriteDeadline(time.Time{})
	}
}

// streamTaskWriter interrupts stalled direct and transcoded responses.
type streamTaskWriter struct {
	http.ResponseWriter
	ctx        context.Context
	controller *http.ResponseController
}

// Write refreshes the stall deadline for each block without limiting total duration.
func (w *streamTaskWriter) Write(p []byte) (int, error) {
	_ = w.controller.SetWriteDeadline(time.Now().Add(30 * time.Second))
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	return w.ResponseWriter.Write(p)
}

// ServeLiveStreamHead checks an already authorized input and executable without starting FFmpeg.
// A successful probe does not guarantee the container and codecs will decode.
func ServeLiveStreamHead(w http.ResponseWriter, absPath, mode string, height, bitrate int) {
	f, err := os.Open(absPath)
	if err != nil {
		http.Error(w, "file unavailable", http.StatusNotFound)
		return
	}
	defer f.Close()
	if st, err := f.Stat(); err != nil || !st.Mode().IsRegular() {
		http.Error(w, "file unavailable", http.StatusNotFound)
		return
	}
	if _, _, ok := ffmpegbin.ResolveFFmpeg(); !ok {
		http.Error(w, "ffmpeg not installed on source node for live transcoding", http.StatusServiceUnavailable)
		return
	}
	writeLiveHeaders(w, mode, height, bitrate)
}

// writeLiveHeaders describes fragmented MP4 output without promising a byte length.
func writeLiveHeaders(w http.ResponseWriter, mode string, height, bitrate int) {
	w.Header().Set("Content-Type", "video/mp4")
	w.Header().Set(domain.Header("Delivery-Mode"), mode)
	if mode == resolver.ModeLiveTranscode {
		nh, _, _ := NormalizeTranscodeProfile(height, bitrate)
		w.Header().Set(domain.Header("Transcode-Height"), strconv.Itoa(nh))
	}
	w.WriteHeader(http.StatusOK)
}

// ServeLiveStream streams a previously authorized local file from the start
// through the requested FFmpeg profile.
// Side effects: starts a child process and waits for its exit on completion, disconnection or cancellation.
func ServeLiveStream(ctx context.Context, w http.ResponseWriter, absPath, mode string, height, bitrate int) {
	ServeLiveStreamAt(ctx, w, absPath, mode, height, bitrate, 0)
}

// ServeLiveStreamAt streams a previously authorized local file starting at
// startMs through the requested FFmpeg profile.
// Side effects: starts a child process and waits for its exit on completion, disconnection or cancellation.
func ServeLiveStreamAt(ctx context.Context, w http.ResponseWriter, absPath, mode string, height, bitrate int, startMs int64) {
	if startMs < 0 {
		startMs = 0
	}
	ffmpegPath, _, ok := ffmpegbin.ResolveFFmpeg()
	if !ok {
		http.Error(w, "ffmpeg not installed on source node for live transcoding", http.StatusServiceUnavailable)
		return
	}
	args := BuildFFmpegLiveArgsAt(absPath, mode, height, bitrate, startMs)
	child, stop := context.WithCancel(ctx)
	defer stop()
	cmd := exec.CommandContext(child, ffmpegPath, args...)
	ffmpegbin.HideWindow(cmd)
	stdout, pipeErr := cmd.StdoutPipe()
	if pipeErr != nil {
		http.Error(w, "failed to open transcode pipe", http.StatusInternalServerError)
		return
	}
	if startErr := cmd.Start(); startErr != nil {
		http.Error(w, "failed to start ffmpeg", http.StatusInternalServerError)
		return
	}
	// Reap the child on write errors and on an aborted HTTP handler even when the
	// request context remains live. A producer cannot finish writing an unread pipe.
	defer func() { stop(); _ = stdout.Close(); _ = cmd.Wait() }()
	writeLiveHeaders(w, mode, height, bitrate)
	_, _ = io.Copy(w, stdout)
}
