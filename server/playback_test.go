package server

import (
	"context"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/core"
	"github.com/YuanZhe-99/MyGo-MediaCore/resolver"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

func TestTwoNodeRemoteDirectPlayRangeProxyAndPermissionGuard(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	nodeA, err := core.Open(ctx, t.TempDir(), clock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = nodeA.Close() })

	srvA := New(nodeA)
	if err := srvA.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srvA.Shutdown(context.Background()) })

	nodeB, err := core.Open(ctx, t.TempDir(), clock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = nodeB.Close() })

	// Put synthetic video strictly on Node B.
	rootB := t.TempDir()
	payload := []byte("MEDIA-REMOTE-RANGE-STREAM-PAYLOAD-0123456789")
	if err := os.WriteFile(filepath.Join(rootB, "SORA-042.mp4"), payload, 0o600); err != nil {
		t.Fatal(err)
	}
	libB, err := nodeB.CreateLibrary(ctx, core.CreateLibraryInput{Name: "B-Lib", Roots: []string{rootB}})
	if err != nil {
		t.Fatal(err)
	}
	wSora, _, _, err := nodeB.RegisterWork(ctx, core.RegisterWorkInput{
		LibraryID: libB.LibraryID, RawCode: "SORA-042.mp4", Title: "Remote Observatory",
		RootPath: rootB, RelPath: "SORA-042.mp4", VideoCodec: "av1", Container: "mp4", Width: 3840, Height: 2160,
		SizeBytes: int64(len(payload)),
	})
	if err != nil {
		t.Fatal(err)
	}

	// Pair Node A -> Node B and grant Browse + Play.
	if err := nodeB.SetRemoteAccess(ctx, true, "127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	inv, err := nodeB.CreatePairingInvite(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := nodeA.PairWithPeer(ctx, inv.URI, "", ""); err != nil {
		t.Fatal(err)
	}
	if err := nodeB.SetPeerLibraryPermission(ctx, storage.PeerLibraryPermission{
		NodeID: nodeA.Config().NodeID, LibraryID: libB.LibraryID, CanBrowse: true, CanPlay: true,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := nodeA.SyncAllPeers(ctx); err != nil {
		t.Fatal(err)
	}

	// Node A resolves playback sources -> picks Node B Direct Play.
	sources, err := nodeA.ResolvePlaybackSources(ctx, wSora.MediaID, "", resolver.PolicyBestOverall)
	if err != nil || len(sources) != 1 || sources[0].IsLocal || sources[0].Mode != resolver.ModeDirectPlay {
		t.Fatalf("ResolvePlaybackSources = %+v err=%v", sources, err)
	}

	sess, err := nodeA.OpenPlaybackSession(ctx, sources[0], srvA.Addr())
	if err != nil || sess.StreamURL == "" {
		t.Fatalf("OpenPlaybackSession = %+v err=%v", sess, err)
	}

	// Fetch byte range via Node A's loopback ticket URL (proxied over mTLS 1.3 to Node B!).
	req, _ := http.NewRequest(http.MethodGet, sess.StreamURL, nil)
	req.Header.Set("Range", "bytes=0-15")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	chunk, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusPartialContent || string(chunk) != string(payload[:16]) {
		t.Fatalf("remote Range stream = %d %q, want 206 %q", resp.StatusCode, string(chunk), string(payload[:16]))
	}

	// Revoke can_play on Node B -> immediate HTTP 403!
	if err := nodeB.SetPeerLibraryPermission(ctx, storage.PeerLibraryPermission{
		NodeID: nodeA.Config().NodeID, LibraryID: libB.LibraryID, CanBrowse: true, CanPlay: false,
	}); err != nil {
		t.Fatal(err)
	}
	resp2, err := http.Get(sess.StreamURL)
	if err != nil {
		t.Fatal(err)
	}
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusForbidden {
		t.Fatalf("after revoking can_play, status = %d, want 403", resp2.StatusCode)
	}
}
