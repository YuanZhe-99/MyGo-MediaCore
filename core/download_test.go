package core

import (
	"bytes"
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"github.com/YuanZhe-99/MyGo-MediaCore/download"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// pairedDownloads opens two independent nodes and pairs their real TLS listeners on loopback.
func pairedDownloads(t *testing.T) (*Node, *Node, storage.Library) {
	t.Helper()
	ctx := t.Context()
	open := func() *Node {
		n, e := Open(ctx, t.TempDir(), nil)
		if e != nil {
			t.Fatal(e)
		}
		t.Cleanup(func() {
			if e := n.Close(); e != nil {
				t.Error(e)
			}
		})
		if e = n.peerSrv.Start("127.0.0.1:0"); e != nil {
			t.Fatal(e)
		}
		return n
	}
	source, target := open(), open()
	inv, e := target.CreatePairingInvite(ctx)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = source.PairWithPeer(ctx, target.PeerListenAddr(), inv.Code, inv.CertSHA256); e != nil {
		t.Fatal(e)
	}
	lib, e := target.CreateLibrary(ctx, CreateLibraryInput{Name: "Video", Roots: []string{t.TempDir()}})
	if e != nil {
		t.Fatal(e)
	}
	return source, target, lib
}

// TestPairedDownloads covers default denial, independent grants, locked roots, offline replay and revocation.
func TestPairedDownloads(t *testing.T) {
	ctx := t.Context()
	a, b, lib := pairedDownloads(t)
	aid, bid := a.Config().NodeID, b.Config().NodeID
	q := a.Downloads.Queue
	dest := string(bid)
	r := download.Request{RequestID: download.NewID(), LibraryID: string(lib.LibraryID), URI: "https://example.org/sample.mp4"}
	if _, e := q.Dispatch(ctx, dest, r); !errors.Is(e, download.ErrForbidden) {
		t.Fatal("default grant", e)
	}
	if e := b.SetDownloadGrant(ctx, aid, lib.LibraryID, true); e != nil {
		t.Fatal(e)
	}
	p, e := b.store.GetPeerLibraryPermission(ctx, aid, lib.LibraryID)
	if e != nil || !p.CanDownload || p.CanPlay || p.CanBrowse || p.CanSync {
		t.Fatal("grant leaked", p, e)
	}
	if p, e = b.store.SetPeerLibrarySyncMode(ctx, aid, lib.LibraryID, storage.SyncModeStream, "", "", false); e != nil || !p.CanDownload || !p.CanPlay {
		t.Fatal("stream changed grant", p, e)
	}
	if p, e = b.store.SetPeerLibrarySyncMode(ctx, aid, lib.LibraryID, storage.SyncModeOff, "", "", false); e != nil || !p.CanDownload || p.CanPlay {
		t.Fatal("mode off changed grant", p, e)
	}
	if e = b.store.UpsertSyncLibraryGuard(ctx, storage.SyncLibraryGuard{LibraryID: lib.LibraryID, Paused: true}); e != nil {
		t.Fatal(e)
	}
	ts, e := q.Refresh(ctx, dest)
	if e != nil || len(ts) != 1 || !ts[0].Guarded {
		t.Fatal("missing guard", ts, e)
	}
	if _, e = q.Dispatch(ctx, dest, r); !errors.Is(e, download.ErrGuarded) {
		t.Fatal("guard ignored", e)
	}
	if e = b.store.DeleteSyncLibraryGuard(ctx, lib.LibraryID); e != nil {
		t.Fatal(e)
	}
	first, e := q.Dispatch(ctx, dest, r)
	if e != nil || first.State != download.Queued {
		t.Fatal("online", first, e)
	}
	again, e := q.Dispatch(ctx, dest, r)
	if e != nil || again.ID != first.ID {
		t.Fatal("duplicate submit", again, e)
	}
	if e = a.Downloads.Control(ctx, download.Item{Peer: dest, Task: first}, "pause", ""); e != nil {
		t.Fatal(e)
	}
	addr := b.PeerListenAddr()
	if e = b.peerSrv.Stop(ctx); e != nil {
		t.Fatal(e)
	}
	r.RequestID = download.NewID()
	waiting, e := q.Dispatch(ctx, dest, r)
	if e != nil || waiting.State != download.Waiting {
		t.Fatal("not pending", waiting, e)
	}
	if e = b.peerSrv.Start(addr); e != nil {
		t.Fatal(e)
	}
	if _, e = a.ProbePeer(ctx, bid); e != nil {
		t.Fatal(e)
	}
	deadline := time.NewTimer(6 * time.Second)
	defer deadline.Stop()
	for {
		out, e := q.Outbox(ctx, dest)
		if e != nil {
			t.Fatal(e)
		}
		if len(out) == 0 {
			break
		}
		select {
		case <-deadline.C:
			t.Fatal("probe did not deliver")
		case <-time.After(20 * time.Millisecond):
		}
	}
	records, e := b.Downloads.Queue.List(ctx, string(aid))
	if e != nil || len(records) != 2 || records[0].RequestID != r.RequestID || records[1].State != download.Paused {
		t.Fatal("replay", records, e)
	}
	if e = b.SetDownloadGrant(ctx, aid, lib.LibraryID, false); e != nil {
		t.Fatal(e)
	}
	if all, e := q.Refresh(ctx, dest); e != nil || len(all) != 0 {
		t.Fatal("revoked offer", all, e)
	}
	if tasks, e := b.Downloads.Queue.List(ctx, ""); e != nil || len(tasks) != 0 {
		t.Fatal("revoked jobs", tasks, e)
	}
	if e = a.RevokePeer(ctx, bid); e != nil {
		t.Fatal(e)
	}
	if _, e = q.Dispatch(ctx, dest, r); !errors.Is(e, download.ErrForbidden) {
		t.Fatal("removed peer", e)
	}
}

// TestLivePairedDownloads runs the real engine and scanner, then verifies independent remote playback permission.
// Inputs: MEDIA_TEST_ARIA, MEDIA_TEST_SOURCE and the expected MEDIA_TEST_SHA256 for the licensed test clip.
func TestLivePairedDownloads(t *testing.T) {
	exe, src, expected := os.Getenv("MEDIA_TEST_ARIA"), os.Getenv("MEDIA_TEST_SOURCE"), os.Getenv("MEDIA_TEST_SHA256")
	if exe == "" || src == "" || len(expected) != 64 {
		t.Skip("supply a verified test clip and aria2")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 95*time.Second)
	defer cancel()
	a, b, lib := pairedDownloads(t)
	aid, bid := a.Config().NodeID, b.Config().NodeID
	dest := string(bid)
	if e := b.SetDownloadGrant(ctx, aid, lib.LibraryID, true); e != nil {
		t.Fatal(e)
	}
	prefs := b.Downloads.Settings()
	prefs.CustomPath = exe
	prefs.Seed = 1
	if e := b.Downloads.Save(ctx, prefs, ""); e != nil {
		t.Fatal(e)
	}
	req := download.Request{RequestID: download.NewID(), LibraryID: string(lib.LibraryID), URI: src}
	task, e := a.Downloads.Queue.Dispatch(ctx, dest, req)
	if e != nil {
		t.Fatal(e)
	}
	if e = b.Downloads.Start(ctx, "", nil); e != nil {
		t.Fatal(e)
	}
	wait := func(id, state string) {
		t.Helper()
		for {
			ts, e := b.Downloads.Queue.List(ctx, "")
			if e != nil {
				t.Fatal(e)
			}
			for _, job := range ts {
				if job.ID != id {
					continue
				}
				if job.State == state {
					return
				}
				if job.State == download.Failed || job.State == download.ImportFailed || job.State == download.Cancelled {
					t.Fatal("transfer", job)
				}
			}
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(75 * time.Millisecond):
			}
		}
	}
	wait(task.ID, download.Completed)
	files, e := b.store.DownloadFileIDs(ctx, task.ID)
	if e != nil || len(files) != 1 {
		t.Fatal("index", files, e)
	}
	path, _, e := b.ResolveLocalStreamFile(ctx, files[0])
	if e != nil {
		t.Fatal(e)
	}
	data, e := os.ReadFile(path)
	if e != nil {
		t.Fatal(e)
	}
	sum := sha256.Sum256(data)
	if len(data) < 5120 || hex.EncodeToString(sum[:]) != expected {
		t.Fatal("unexpected content")
	}
	t.Log("verified indexed download", len(data), "bytes")
	read := func(fid identity.FileID, code int) {
		t.Helper()
		rec, e := a.store.GetPairedPeer(ctx, bid)
		if e != nil {
			t.Fatal(e)
		}
		cli := peer.NewPinnedHTTPClient(a.peerID, rec.CertSHA256, 6*time.Second)
		defer cli.CloseIdleConnections()
		req, e := http.NewRequestWithContext(ctx, "GET", "https://"+rec.Address+"/peer/v1/files/"+string(fid)+"/stream", nil)
		if e != nil {
			t.Fatal(e)
		}
		req.Header.Set("Range", "bytes=1024-5119")
		resp, e := cli.Do(req)
		if e != nil {
			t.Fatal(e)
		}
		defer resp.Body.Close()
		buf, e := io.ReadAll(io.LimitReader(resp.Body, 4097))
		if e != nil || resp.StatusCode != code || code == 206 && !bytes.Equal(buf, data[1024:5120]) {
			t.Fatal("range", resp.StatusCode, e)
		}
		t.Log("mTLS Range", resp.StatusCode, len(buf))
	}
	read(files[0], 403)
	if _, e = b.store.SetPeerLibrarySyncMode(ctx, aid, lib.LibraryID, storage.SyncModeStream, "", "", false); e != nil {
		t.Fatal(e)
	}
	read(files[0], 206)
	// The fully staged torrent exercises verification and seeding without contacting a public swarm.
	var pieces []byte
	for chunk := range slices.Chunk(data, 16384) {
		hash := sha1.Sum(chunk)
		pieces = append(pieces, hash[:]...)
	}
	info := fmt.Sprintf("d6:lengthi%de4:name8:clip.mp412:piece lengthi16384e6:pieces%d:%s7:privatei1ee", len(data), len(pieces), pieces)
	torrent := download.Request{RequestID: download.NewID(), LibraryID: string(lib.LibraryID), Torrent: []byte("d4:info" + info + "e")}
	// Use an independent target so publication cannot reuse the first library file.
	c, d, second := pairedDownloads(t)
	if e = d.SetDownloadGrant(ctx, c.Config().NodeID, second.LibraryID, true); e != nil {
		t.Fatal(e)
	}
	if _, e = d.store.SetPeerLibrarySyncMode(ctx, c.Config().NodeID, second.LibraryID, storage.SyncModeStream, "", "", false); e != nil {
		t.Fatal(e)
	}
	torrent.LibraryID = string(second.LibraryID)
	seed, e := c.Downloads.Queue.Dispatch(ctx, string(d.Config().NodeID), torrent)
	if e != nil {
		t.Fatal("torrent submit", e)
	}
	stage := filepath.Join(second.Roots[0], domain.Hidden("staging"), "downloads", seed.ID)
	if e = d.Downloads.Save(ctx, prefs, ""); e != nil {
		t.Fatal(e)
	}
	// Let the scheduler create and authenticate its own directory. Join the
	// worker before supplying verified pieces for the interrupted transfer.
	firstRun, interrupt := context.WithCancel(ctx)
	ended := make(chan error, 1)
	go func() { ended <- d.Downloads.Queue.Run(firstRun, d.Downloads.Engine) }()
	for {
		_, err := os.Stat(filepath.Join(stage, ".owner"))
		if err == nil || !errors.Is(err, os.ErrNotExist) || ctx.Err() != nil {
			interrupt()
			if runErr := <-ended; runErr != nil || err != nil {
				t.Fatal("preparing owned stage", err, runErr)
			}
			break
		}
		select {
		case err := <-ended:
			interrupt()
			t.Fatal("scheduler ended before creating staging", err)
		case <-time.After(25 * time.Millisecond):
		}
	}
	if e = os.WriteFile(filepath.Join(stage, "clip.mp4"), data, 0600); e != nil {
		t.Fatal(e)
	}
	if e = d.Downloads.Start(ctx, "", nil); e != nil {
		t.Fatal(e)
	}
	a, b, bid = c, d, d.Config().NodeID
	wait(seed.ID, download.Seeding)
	ids, e := d.store.DownloadFileIDs(ctx, seed.ID)
	if e != nil || len(ids) != 1 {
		t.Fatal("seed index", ids, e)
	}
	dst, _, e := d.ResolveLocalStreamFile(ctx, ids[0])
	if e != nil {
		t.Fatal(e)
	}
	f1, e1 := os.Stat(dst)
	f2, e2 := os.Stat(filepath.Join(stage, "clip.mp4"))
	if e1 != nil || e2 != nil || !os.SameFile(f1, f2) {
		t.Fatal("missing staging link", e1, e2)
	}
	read(ids[0], 206)
	if e = c.Downloads.Control(ctx, download.Item{Task: seed, Peer: string(bid)}, "cancel", ""); e != nil {
		t.Fatal(e)
	}
	wait(seed.ID, download.Completed)
	if e = c.Downloads.Control(ctx, download.Item{Task: seed, Peer: string(bid)}, "delete", ""); e != nil {
		t.Fatal(e)
	}
	read(ids[0], 206)
}
