package streaming

import (
	"context"
	"crypto/tls"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/resolver"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

func newMockMTLSPeer(t testing.TB, handler http.HandlerFunc) (peer.Identity, storage.PairedPeer, *httptest.Server) {
	t.Helper()
	srvID, err := peer.LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatalf("LoadOrCreateIdentity server: %v", err)
	}
	srv := httptest.NewUnstartedServer(handler)
	srv.TLS = &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{srvID.Certificate},
		ClientAuth:   tls.RequireAnyClientCert,
	}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	rec := storage.PairedPeer{
		NodeID:      srvID.NodeID,
		DisplayName: "MockPeer",
		Address:     srv.Listener.Addr().String(),
		CertSHA256:  srvID.CertSHA256,
		Online:      true,
	}
	return srvID, rec, srv
}

func newLocalStreamServer(t testing.TB, mgr *Manager) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.Handle("GET /stream/{ticketID}", mgr)
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)
	return ts
}

func activeStreamCount(m *Manager, peerID identity.NodeID) int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.activeStreams[peerID])
}

func totalActivePeerKeys(m *Manager) int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.activeStreams)
}

func waitForZeroStreams(t *testing.T, m *Manager) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if totalActivePeerKeys(m) == 0 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("totalActivePeerKeys = %d, want 0 (map entry leaked)", totalActivePeerKeys(m))
}

func TestClientForPeerSetsResponseHeaderTimeoutWithoutShortWholeTimeout(t *testing.T) {
	cliID, err := peer.LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	srvID, err := peer.LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	mgr := NewManager(cliID)
	defer mgr.Close()

	cli := mgr.clientForPeer(context.Background(), storage.PairedPeer{
		NodeID:     srvID.NodeID,
		CertSHA256: srvID.CertSHA256,
	})
	if cli == nil {
		t.Fatal("expected non-nil http.Client")
	}
	if cli.Timeout != 0 {
		t.Fatalf("cli.Timeout = %v, want 0 so long streams are not aborted mid-body", cli.Timeout)
	}
	tr, ok := cli.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("expected *http.Transport, got %T", cli.Transport)
	}
	if tr.ResponseHeaderTimeout != defaultResponseHeaderTimeout {
		t.Fatalf("ResponseHeaderTimeout = %v, want %v", tr.ResponseHeaderTimeout, defaultResponseHeaderTimeout)
	}
	if tr.TLSHandshakeTimeout != defaultTLSHandshakeTimeout {
		t.Fatalf("TLSHandshakeTimeout = %v, want %v", tr.TLSHandshakeTimeout, defaultTLSHandshakeTimeout)
	}
}

func TestProxyRemoteRangeResponseHeaderTimeoutAllowsLongBody(t *testing.T) {
	cliID, err := peer.LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	mgr := NewManager(cliID)
	mgr.responseHeaderTimeout = 100 * time.Millisecond
	defer mgr.Close()
	ts := newLocalStreamServer(t, mgr)

	t.Run("stalled headers return 502", func(t *testing.T) {
		release := make(chan struct{})
		defer close(release)
		_, peerRec, _ := newMockMTLSPeer(t, func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-r.Context().Done():
			case <-release:
			case <-time.After(2 * time.Second):
			}
		})
		tid := mgr.Issue(Ticket{Mode: resolver.ModeDirectPlay, IsLocal: false, Peer: peerRec, FileID: identity.NewFileID()}, 0)
		resp, err := http.Get(ts.URL + "/stream/" + tid)
		if err != nil {
			t.Fatalf("GET stream: %v", err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadGateway {
			t.Fatalf("status = %d, want 502", resp.StatusCode)
		}
		waitForZeroStreams(t, mgr)
	})

	t.Run("body longer than ResponseHeaderTimeout succeeds", func(t *testing.T) {
		_, peerRec, _ := newMockMTLSPeer(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/octet-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("part1-"))
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			time.Sleep(220 * time.Millisecond)
			_, _ = w.Write([]byte("part2"))
		})
		tid := mgr.Issue(Ticket{Mode: resolver.ModeDirectPlay, IsLocal: false, Peer: peerRec, FileID: identity.NewFileID()}, 0)
		resp, err := http.Get(ts.URL + "/stream/" + tid)
		if err != nil {
			t.Fatalf("GET stream: %v", err)
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			t.Fatalf("read body: %v", err)
		}
		if resp.StatusCode != http.StatusOK || string(body) != "part1-part2" {
			t.Fatalf("got status=%d body=%q, want 200 part1-part2", resp.StatusCode, string(body))
		}
		waitForZeroStreams(t, mgr)
	})
}

func TestRevokePeerCancelsInFlightStreamAndCleansUp(t *testing.T) {
	cliID, err := peer.LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	mgr := NewManager(cliID)
	defer mgr.Close()
	ts := newLocalStreamServer(t, mgr)

	started := make(chan struct{})
	upstreamCanceled := make(chan struct{})
	_, peerA, _ := newMockMTLSPeer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", strconv.Itoa(1<<20))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("0123456789abcdef"))
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		close(started)
		<-r.Context().Done()
		close(upstreamCanceled)
	})
	otherPeerID := identity.NewNodeID()
	tidA := mgr.Issue(Ticket{Mode: resolver.ModeDirectPlay, IsLocal: false, Peer: peerA, FileID: identity.NewFileID()}, 0)
	_ = mgr.Issue(Ticket{Mode: resolver.ModeDirectPlay, IsLocal: false, Peer: storage.PairedPeer{NodeID: otherPeerID}, FileID: identity.NewFileID()}, 0)

	// Guard against empty NodeID revoking unrelated entries.
	mgr.RevokePeer("")
	if mgr.TicketCount() != 2 {
		t.Fatalf("RevokePeer(\"\") should not drop tickets, got %d", mgr.TicketCount())
	}

	clientDone := make(chan error, 1)
	go func() {
		resp, err := http.Get(ts.URL + "/stream/" + tidA)
		if err != nil {
			clientDone <- err
			return
		}
		_, rerr := io.ReadAll(resp.Body)
		resp.Body.Close()
		clientDone <- rerr
	}()

	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for in-flight stream to start")
	}

	if got := activeStreamCount(mgr, peerA.NodeID); got != 1 {
		t.Fatalf("active stream count while streaming = %d, want 1", got)
	}

	mgr.RevokePeer(peerA.NodeID)

	select {
	case <-upstreamCanceled:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for RevokePeer to cancel upstream stream")
	}
	select {
	case <-clientDone:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for client stream request to terminate")
	}

	if mgr.TicketCount() != 1 {
		t.Fatalf("TicketCount after RevokePeer(peerA) = %d, want 1 (otherPeer kept)", mgr.TicketCount())
	}
	waitForZeroStreams(t, mgr)
	mgr.mu.RLock()
	_, hasClient := mgr.clients[peerA.NodeID]
	mgr.mu.RUnlock()
	if hasClient {
		t.Fatal("expected cached HTTP client for revoked peerA to be removed")
	}

	// Subsequent requests using the revoked ticket must be rejected.
	respAfter, err := http.Get(ts.URL + "/stream/" + tidA)
	if err != nil {
		t.Fatalf("GET revoked ticket: %v", err)
	}
	respAfter.Body.Close()
	if respAfter.StatusCode != http.StatusUnauthorized {
		t.Fatalf("revoked ticket status = %d, want 401", respAfter.StatusCode)
	}
}

func TestRevokePeerDuringHeaderWaitCancelsImmediately(t *testing.T) {
	cliID, err := peer.LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	mgr := NewManager(cliID)
	defer mgr.Close()
	ts := newLocalStreamServer(t, mgr)

	arrived := make(chan struct{})
	upstreamCanceled := make(chan struct{})
	_, peerRec, _ := newMockMTLSPeer(t, func(w http.ResponseWriter, r *http.Request) {
		close(arrived)
		<-r.Context().Done()
		close(upstreamCanceled)
	})
	tid := mgr.Issue(Ticket{Mode: resolver.ModeDirectPlay, IsLocal: false, Peer: peerRec, FileID: identity.NewFileID()}, 0)

	statusCh := make(chan int, 1)
	go func() {
		resp, err := http.Get(ts.URL + "/stream/" + tid)
		if err != nil {
			statusCh <- -1
			return
		}
		resp.Body.Close()
		statusCh <- resp.StatusCode
	}()

	select {
	case <-arrived:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for upstream request arrival")
	}

	mgr.RevokePeer(peerRec.NodeID)

	select {
	case <-upstreamCanceled:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for upstream request cancellation during header wait")
	}
	select {
	case code := <-statusCh:
		if code != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401", code)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for handler response after RevokePeer")
	}
	waitForZeroStreams(t, mgr)
}

func TestProxyRemoteRangeMultiAddressFailoverDynamicLookupAndStartMs(t *testing.T) {
	cliID, err := peer.LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	mgr := NewManager(cliID)
	mgr.responseHeaderTimeout = 400 * time.Millisecond
	defer mgr.Close()
	ts := newLocalStreamServer(t, mgr)

	var gotStartMs string
	var gotRange string
	_, healthyPeer, healthySrv := newMockMTLSPeer(t, func(w http.ResponseWriter, r *http.Request) {
		gotStartMs = r.URL.Query().Get("startMs")
		gotRange = r.Header.Get("Range")
		w.Header().Set("Content-Type", "video/mp4")
		w.Header().Set("Content-Range", "bytes 1024-1045/1046")
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write([]byte("recovered-stream-bytes"))
	})
	healthyAddr := healthySrv.Listener.Addr().String()

	// Create a closed listener address to simulate a stale/dead primary IP.
	deadSrv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	deadAddr := deadSrv.Listener.Addr().String()
	deadSrv.Close()

	stalePeer := healthyPeer
	stalePeer.Address = deadAddr

	var matched string
	mgr.SetPeerLookup(func(_ context.Context, id identity.NodeID) (storage.PairedPeer, bool) {
		if id != stalePeer.NodeID {
			return storage.PairedPeer{}, false
		}
		fresh := stalePeer
		fresh.ManualAddresses = []string{healthyAddr}
		return fresh, true
	})
	mgr.SetOnPeerAddrMatched(func(_ context.Context, _ identity.NodeID, addr string) {
		matched = addr
	})

	fid := identity.NewFileID()
	tid := mgr.Issue(Ticket{
		Mode:    resolver.ModeDirectPlay,
		IsLocal: false,
		Peer:    stalePeer,
		FileID:  fid,
	}, 0)

	req, err := http.NewRequest(http.MethodGet, ts.URL+"/stream/"+tid, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Range", "bytes=1024-2047")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET failover stream: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatalf("read failover body: %v", err)
	}
	if resp.StatusCode != http.StatusPartialContent || string(body) != "recovered-stream-bytes" {
		t.Fatalf("got status=%d body=%q, want 206 recovered-stream-bytes", resp.StatusCode, string(body))
	}
	if gotRange != "bytes=1024-2047" {
		t.Fatalf("forwarded Range = %q, want bytes=1024-2047", gotRange)
	}
	if matched != healthyAddr {
		t.Fatalf("matched callback addr = %q, want %q", matched, healthyAddr)
	}

	// Verify live transcode forwards ?startMs= override cleanly.
	ltTid := mgr.Issue(Ticket{
		Mode:      resolver.ModeLiveTranscode,
		MaxHeight: 720,
		StartMs:   15000,
		IsLocal:   false,
		Peer:      healthyPeer,
		FileID:    fid,
	}, 0)
	resp2, err := http.Get(ts.URL + "/stream/" + ltTid + "?startMs=48500")
	if err != nil {
		t.Fatalf("GET live transcode with startMs: %v", err)
	}
	_, _ = io.ReadAll(resp2.Body)
	resp2.Body.Close()
	if gotStartMs != "48500" {
		t.Fatalf("upstream startMs = %q, want 48500", gotStartMs)
	}
	waitForZeroStreams(t, mgr)
}

func TestProxyRemoteRangeIdleBodyTimeoutAbortsStalledStream(t *testing.T) {
	cliID, err := peer.LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	mgr := NewManager(cliID)
	mgr.bodyIdleTimeout = 150 * time.Millisecond
	defer mgr.Close()
	ts := newLocalStreamServer(t, mgr)

	_, peerRec, _ := newMockMTLSPeer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "video/mp4")
		w.Header().Set("Content-Length", strconv.Itoa(1<<20))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("head-bytes"))
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		<-r.Context().Done()
	})
	tid := mgr.Issue(Ticket{
		Mode:    resolver.ModeDirectPlay,
		IsLocal: false,
		Peer:    peerRec,
		FileID:  identity.NewFileID(),
	}, 0)

	start := time.Now()
	resp, err := http.Get(ts.URL + "/stream/" + tid)
	if err != nil {
		t.Fatalf("GET stalled stream: %v", err)
	}
	_, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("stalled body hung for %v, expected prompt abort via bodyIdleTimeout", elapsed)
	}
	waitForZeroStreams(t, mgr)
}
