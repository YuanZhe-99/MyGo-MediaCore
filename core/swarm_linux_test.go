package core

import (
	"bytes"
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"github.com/YuanZhe-99/MyGo-MediaCore/download"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// TestIsolatedMagnet pairs two nodes, delegates a magnet and streams the indexed file while seeding.
// Inputs: MEDIA_TEST_ARIA and a local route in MEDIA_TEST_SWARM_ADDR in a loopback-only namespace.
// An optional MEDIA_TEST_CLIP must have the supplied MEDIA_TEST_SHA256 digest.
func TestIsolatedMagnet(t *testing.T) {
	exe, addr := os.Getenv("MEDIA_TEST_ARIA"), os.Getenv("MEDIA_TEST_SWARM_ADDR")
	if exe == "" || addr == "" {
		t.Skip("requires isolated namespace fixture")
	}
	ifs, e := net.Interfaces()
	if e != nil || len(ifs) != 1 || ifs[0].Flags&net.FlagLoopback == 0 {
		t.Fatal("requires a loopback-only namespace")
	}
	ip, e := netip.ParseAddr(addr)
	if e != nil || !ip.Is4() || !ip.IsGlobalUnicast() || ip.IsPrivate() {
		t.Fatal("requires a local route separate from interface addresses")
	}
	ln, e := net.Listen("tcp4", net.JoinHostPort(addr, "0"))
	if e != nil {
		t.Fatal(e)
	}
	defer ln.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 48*time.Second)
	defer cancel()
	data := bytes.Repeat([]byte("synthetic media for metadata exchange\n"), 9201)
	if clip := os.Getenv("MEDIA_TEST_CLIP"); clip != "" {
		data, e = os.ReadFile(clip)
		sum := sha256.Sum256(data)
		if e != nil || len(data) < 5120 || hex.EncodeToString(sum[:]) != os.Getenv("MEDIA_TEST_SHA256") {
			t.Fatal("unexpected media fixture", e)
		}
	}
	var pieces []byte
	for chunk := range slices.Chunk(data, 16384) {
		h := sha1.Sum(chunk)
		pieces = append(pieces, h[:]...)
	}
	info := fmt.Sprintf("d6:lengthi%de4:name8:clip.mp412:piece lengthi16384e6:pieces%d:%se", len(data), len(pieces), pieces)
	hash := sha1.Sum([]byte(info))
	announce := "http://" + ln.Addr().String() + "/announce"
	seed := t.TempDir()
	if e = os.WriteFile(filepath.Join(seed, "clip.mp4"), data, 0600); e != nil {
		t.Fatal(e)
	}
	src := filepath.Join(seed, "fixture.torrent")
	if e = os.WriteFile(src, []byte(fmt.Sprintf("d8:announce%d:%s4:info%se", len(announce), announce, info)), 0600); e != nil {
		t.Fatal(e)
	}
	socket, e := net.Listen("tcp4", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	port := socket.Addr().(*net.TCPAddr).Port
	socket.Close()
	compact := binary.BigEndian.AppendUint16(ip.AsSlice(), uint16(port))
	ready := make(chan struct{})
	var once sync.Once
	var requests atomic.Int32
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		values := r.URL.Query()
		if values.Get("info_hash") != string(hash[:]) {
			http.Error(w, "unexpected hash", 400)
			return
		}
		var peers []byte
		if values.Get("port") == strconv.Itoa(port) {
			once.Do(func() { close(ready) })
		} else {
			requests.Add(1)
			peers = compact
		}
		fmt.Fprintf(w, "d8:intervali15e5:peers%d:%se", len(peers), peers)
	})}
	go server.Serve(ln)
	defer server.Close()
	child := exec.CommandContext(ctx, exe, "--no-conf=true", "--dir="+seed, "--listen-port="+strconv.Itoa(port), "--enable-dht=false", "--enable-dht6=false", "--disable-ipv6=true", "--enable-peer-exchange=false", "--seed-time=2", "--seed-ratio=0", "--check-integrity=true", "--summary-interval=0", src)
	child.Dir = seed
	child.Env = []string{"HOME=" + seed}
	var logs bytes.Buffer
	child.Stdout = &logs
	child.Stderr = &logs
	if e = child.Start(); e != nil {
		t.Fatal(e)
	}
	defer func() {
		cancel()
		_ = child.Wait()
		if t.Failed() {
			t.Log(logs.String())
		}
	}()
	select {
	case <-ready:
	case <-time.After(6 * time.Second):
		t.Fatal("seeder did not announce")
	}
	a, b, lib := pairedDownloads(t)
	caller, target := a.Config().NodeID, b.Config().NodeID
	if e = b.SetDownloadGrant(ctx, caller, lib.LibraryID, true); e != nil {
		t.Fatal(e)
	}
	if _, e = b.store.SetPeerLibrarySyncMode(ctx, caller, lib.LibraryID, storage.SyncModeStream, "", "", false); e != nil {
		t.Fatal(e)
	}
	prefs := b.Downloads.Settings()
	prefs.CustomPath = exe
	prefs.Seed = 1
	if e = b.Downloads.Save(ctx, prefs, ""); e != nil {
		t.Fatal(e)
	}
	if e = b.Downloads.Start(ctx, "", nil); e != nil {
		t.Fatal(e)
	}
	req := download.Request{RequestID: download.NewID(), LibraryID: string(lib.LibraryID)}
	req.URI = fmt.Sprintf("magnet:?xt=urn:btih:%x&tr=%s", hash, url.QueryEscape(announce))
	job, e := a.Downloads.Queue.Dispatch(ctx, string(target), req)
	if e != nil || job.State != download.Queued {
		t.Fatal("delegation", job, e)
	}
	defer func() { t.Log("downloader announces", requests.Load()) }()
	for {
		tasks, err := b.Downloads.Queue.List(ctx, string(caller))
		if err != nil || len(tasks) != 1 || tasks[0].ID != job.ID {
			t.Fatal("remote task", tasks, err)
		}
		switch tasks[0].State {
		case download.Queued, download.Running, download.Publishing:
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(100 * time.Millisecond):
			}
			continue
		case download.Seeding:
		default:
			t.Fatal("unexpected transfer state", tasks[0])
		}
		break
	}
	ids, e := b.store.DownloadFileIDs(ctx, job.ID)
	if e != nil || len(ids) != 1 {
		t.Fatal("index", ids, e)
	}
	name, _, e := b.ResolveLocalStreamFile(ctx, ids[0])
	if e != nil {
		t.Fatal(e)
	}
	stage := filepath.Join(lib.Roots[0], domain.Hidden("staging"), "downloads", job.ID, "clip.mp4")
	one, e1 := os.Stat(name)
	two, e2 := os.Stat(stage)
	if e1 != nil || e2 != nil || !os.SameFile(one, two) {
		t.Fatal("missing hard link", e1, e2)
	}
	got, e := os.ReadFile(name)
	if e != nil || !bytes.Equal(got, data) || requests.Load() == 0 {
		t.Fatal("metadata or body mismatch", len(got), e)
	}
	rec, e := a.store.GetPairedPeer(ctx, target)
	if e != nil {
		t.Fatal(e)
	}
	cli := peer.NewPinnedHTTPClient(a.peerID, rec.CertSHA256, 6*time.Second)
	defer cli.CloseIdleConnections()
	r, e := http.NewRequestWithContext(ctx, "GET", "https://"+rec.Address+"/peer/v1/files/"+string(ids[0])+"/stream", nil)
	if e != nil {
		t.Fatal(e)
	}
	r.Header.Set("Range", "bytes=1024-5119")
	resp, e := cli.Do(r)
	if e != nil {
		t.Fatal(e)
	}
	defer resp.Body.Close()
	chunk, e := io.ReadAll(io.LimitReader(resp.Body, 4097))
	if e != nil || resp.StatusCode != 206 || !bytes.Equal(chunk, data[1024:5120]) {
		t.Fatal("remote read", resp.StatusCode, e)
	}
	t.Log("paired magnet, hard-linked", len(got), "bytes, mTLS Range while seeding", resp.StatusCode, len(chunk))
	if e = a.Downloads.Control(ctx, download.Item{Task: job, Peer: string(target)}, "cancel", ""); e != nil {
		t.Fatal(e)
	}
}
