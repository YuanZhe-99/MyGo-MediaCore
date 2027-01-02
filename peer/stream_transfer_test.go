package peer

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/resolver"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// TestLiveTranscodeFragmentBudget requires a bounded first fragment without altering keyframe cadence or remuxing.
func TestLiveTranscodeFragmentBudget(t *testing.T) {
	for _, mode := range []string{resolver.ModeDirectStream, resolver.ModeLiveTranscode} {
		args := BuildFFmpegLiveArgsAt("clip.mp4", mode, 720, 0, 1750)
		if !slices.Contains(args, "1.750") || args[len(args)-1] != "pipe:1" {
			t.Fatal("lost seek or output pipe")
		}
		i := slices.Index(args, "-frag_duration")
		if mode == resolver.ModeDirectStream {
			if i >= 0 || !slices.Contains(args, "copy") {
				t.Fatal("remux should retain source keyframes")
			}
		} else if i < 0 || args[i+1] != "500000" || slices.Contains(args, "-g") {
			t.Fatal("encoder output waits for an entire group of pictures")
		}
	}
}

// observedStream checks task ownership while writing a range response.
type observedStream struct {
	*httptest.ResponseRecorder
	onWrite func()
}

// Write records each write before forwarding the bytes.
func (w observedStream) Write(p []byte) (int, error) { w.onWrite(); return w.ResponseRecorder.Write(p) }

// TestAuthorizedStreamLifetime checks range delivery, rejection and cleanup after a failed open.
func TestAuthorizedStreamLifetime(t *testing.T) {
	path := filepath.Join(t.TempDir(), "clip.mp4")
	if err := os.WriteFile(path, []byte("abcdef"), 0600); err != nil {
		t.Fatal(err)
	}
	var starts, ends int
	admit := true
	begin := func(ctx context.Context, reason string) (context.Context, context.CancelFunc, bool) {
		starts++
		child, cancel := context.WithCancel(ctx)
		return child, func() { ends++; cancel() }, admit
	}
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("Range", "bytes=1-3")
	w := observedStream{httptest.NewRecorder(), func() {
		if starts != 1 || ends != 0 {
			t.Error("range write outside task")
		}
	}}
	serveAuthorizedStream(w, req, identity.MediaFile{}, path, "video/mp4", begin)
	if w.Code != http.StatusPartialContent || w.Body.String() != "bcd" || starts != 1 || ends != 1 {
		t.Fatal(w.Code, starts, ends)
	}
	missing := httptest.NewRecorder()
	serveAuthorizedStream(missing, req, identity.MediaFile{}, path+".missing", "video/mp4", begin)
	if missing.Code != http.StatusNotFound || starts != ends {
		t.Fatal(missing.Code, starts, ends)
	}
	admit = false
	for _, mode := range []string{"", resolver.ModeDirectStream, resolver.ModeLiveTranscode} {
		before := starts
		denied := httptest.NewRecorder()
		req.URL.RawQuery = "mode=" + mode
		serveAuthorizedStream(denied, req, identity.MediaFile{}, path, "video/mp4", begin)
		if denied.Code != http.StatusServiceUnavailable || starts != before+1 || ends != starts {
			t.Fatal(mode, denied.Code, starts, ends)
		}
	}
	req.URL.RawQuery = ""
	legacy := httptest.NewRecorder()
	serveAuthorizedStream(legacy, req, identity.MediaFile{}, path, "video/mp4", nil)
	if legacy.Body.String() != "bcd" {
		t.Fatal("legacy range delivery failed")
	}
}

// TestStreamTaskCancellation prevents another write after the owner cancels a large response.
func TestStreamTaskCancellation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "clip.mp4")
	if err := os.WriteFile(path, make([]byte, 256<<10), 0600); err != nil {
		t.Fatal(err)
	}
	child, cancel := context.WithCancel(t.Context())
	defer cancel()
	writes, ends := 0, 0
	w := observedStream{httptest.NewRecorder(), func() { writes++; cancel() }}
	serveAuthorizedStream(w, httptest.NewRequest(http.MethodGet, "/", nil), identity.MediaFile{}, path, "video/mp4", func(context.Context, string) (context.Context, context.CancelFunc, bool) {
		return child, func() { ends++ }, true
	})
	if writes != 1 || ends != 1 || w.Body.Len() >= 256<<10 {
		t.Fatal(writes, ends, w.Body.Len())
	}
}

// TestStreamRequiresCaller ensures an unauthenticated request cannot begin a task.
func TestStreamRequiresCaller(t *testing.T) {
	s := &Server{mux: http.NewServeMux()}
	begin := func(ctx context.Context, reason string) (context.Context, context.CancelFunc, bool) {
		t.Fatal("unauthorized transfer")
		return ctx, func() {}, false
	}
	s.RegisterStreamRouteWithTransfer(nil, begin)
	w := httptest.NewRecorder()
	s.mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/peer/v1/files/file/stream", nil))
	if w.Code != http.StatusForbidden && w.Code != http.StatusUnauthorized {
		t.Fatal(w.Code)
	}
}

// TestSenderPlaybackWithdrawal changes trust in the middle of a local file write.
func TestSenderPlaybackWithdrawal(t *testing.T) {
	for _, action := range []string{"remove", "replace", "deleteLibrary", "guardLibrary"} {
		t.Run(action, func(t *testing.T) {
			ctx := t.Context()
			n := newStreamNode(t, ctx, "sample", "127.0.0.1")
			path := filepath.Join(n.file.RootPath, n.file.RelPath)
			if err := os.WriteFile(path, make([]byte, 256<<10), 0600); err != nil {
				t.Fatal(err)
			}
			caller := storage.PairedPeer{NodeID: identity.NewNodeID(), CertSHA256: string(identity.NewNodeID())}
			if err := n.db.UpsertPairedPeer(ctx, caller); err != nil {
				t.Fatal(err)
			}
			caller, err := n.db.GetPairedPeer(ctx, caller.NodeID)
			if err != nil {
				t.Fatal(err)
			}
			r := httptest.NewRequestWithContext(context.WithValue(ctx, peerCtxKey{}, caller), http.MethodGet, "/", nil)
			r.SetPathValue("fileID", string(n.file.FileID))
			writes := 0
			w := observedStream{httptest.NewRecorder(), func() {
				writes++
				if writes > 1 {
					return
				}
				switch action {
				case "remove":
					err = n.db.RemovePairedPeer(ctx, caller.NodeID)
				case "replace":
					err = n.db.ResetPeerSessionOnPair(ctx, caller)
				case "deleteLibrary":
					err = n.db.DeleteLibrary(ctx, n.file.LibraryID)
				case "guardLibrary":
					_, err = n.db.DeleteLibraryWithGuard(ctx, n.file.LibraryID, "", "")
				}
			}}
			n.srv.handlePeerFileStream(func(context.Context, identity.FileID) (string, string, error) {
				return path, "video/mp4", nil
			}, nil)(w, r)
			if err != nil || writes != 1 || w.Code != http.StatusOK {
				t.Fatalf("%d writes, status %d, withdrawal error %v", writes, w.Code, err)
			}
		})
	}
}
