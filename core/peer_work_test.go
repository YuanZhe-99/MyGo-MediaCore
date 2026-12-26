package core

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// TestResumeDiscoveryDemand separates a missing path from ordinary readiness signals.
func TestResumeDiscoveryDemand(t *testing.T) {
	known := storage.PairedPeer{Address: "example.invalid:443"}
	missing := storage.PairedPeer{NodeID: identity.NewNodeID()}
	if needsResumeDiscovery(nil) || needsResumeDiscovery([]storage.PairedPeer{known}) || !needsResumeDiscovery([]storage.PairedPeer{known, missing}) {
		t.Fatal("resume discovery did not track missing paths")
	}
}

// TestLANAddressAfterRepair rejects discovery evidence retained across a pin replacement.
func TestLANAddressAfterRepair(t *testing.T) {
	n, old := faultPeer(t, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) })
	fresh := old
	fresh.CertSHA256 = peer.CertFingerprintHex([]byte("replacement fixture"))
	if err := n.store.ResetPeerSessionOnPair(t.Context(), fresh); err != nil {
		t.Fatal(err)
	}
	before, err := n.store.GetPairedPeer(t.Context(), old.NodeID)
	if err != nil {
		t.Fatal(err)
	}
	if changed, err := n.commitLANAddress(t.Context(), old, "stale.local:443"); changed || !errors.Is(err, peer.ErrPairIdentityMismatch) {
		t.Fatal("stale pairing accepted")
	}
	got, err := n.store.GetPairedPeer(t.Context(), old.NodeID)
	if err != nil || got.CertSHA256 != fresh.CertSHA256 || !slices.Equal(got.RemoteEndpoints, before.RemoteEndpoints) {
		t.Fatal("new pairing changed")
	}
}

// TestIdentityChangeReannounces checks that an unchanged address never hides identity convergence.
func TestIdentityChangeReannounces(t *testing.T) {
	received := make(chan string, 8)
	n, _ := faultPeer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/peer/v1/device/endpoints" {
			received <- r.Header.Get(peer.HeaderMyGoNodeID())
			_, _ = w.Write([]byte("{}"))
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	if err := n.peerSrv.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	check := func() {
		t.Helper()
		for deadline := time.Now().Add(2 * time.Second); ; {
			n.epSyncMu.Lock()
			running := n.epAnnounceRunning
			n.epSyncMu.Unlock()
			if !running {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("announcement did not finish")
			}
			time.Sleep(time.Millisecond)
		}
		select {
		case got := <-received:
			if got != n.MyGoNodeID() {
				t.Error("wrong device identity")
			}
		default:
			t.Fatal("missing identity announcement")
		}
	}
	n.announceEndpointsAsync()
	check()
	if !n.UpdateMyGoNodeID(string(identity.NewNodeID())[:16]) {
		t.Fatal("missing update")
	}
	check()
}

// TestEmptyAnnouncement avoids local interface projection without a recipient.
func TestEmptyAnnouncement(t *testing.T) {
	n, err := Open(t.Context(), t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	if err = n.peerSrv.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	var reads atomic.Int32
	n.peerSrv.SetExtraEndpointsFunc(func(string) []peer.AdvertisedEndpoint { reads.Add(1); return nil })
	n.announceEndpointsAsync()
	for deadline := time.Now().Add(2 * time.Second); ; {
		n.epSyncMu.Lock()
		running := n.epAnnounceRunning
		n.epSyncMu.Unlock()
		if !running {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("announcement did not retire")
		}
		time.Sleep(time.Millisecond)
	}
	if reads.Load() != 0 {
		t.Fatalf("empty announcement projected addresses %d times", reads.Load())
	}
}

// TestListenerWithdrawal sends an explicit empty snapshot on an intentional stop.
func TestListenerWithdrawal(t *testing.T) {
	withdrawn := make(chan bool, 1)
	n, _ := faultPeer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/peer/v1/device/endpoints" {
			var data struct {
				Endpoints []peer.AdvertisedEndpoint `json:"endpoints"`
			}
			if err := json.NewDecoder(r.Body).Decode(&data); err == nil && data.Endpoints != nil && len(data.Endpoints) == 0 {
				select {
				case withdrawn <- true:
				default:
				}
			}
		}
		_, _ = w.Write([]byte(`{}`))
	})
	if err := n.peerSrv.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	if err := n.SetRemoteAccess(t.Context(), false, ""); err != nil {
		t.Fatal(err)
	}
	select {
	case <-withdrawn:
	case <-time.After(2 * time.Second):
		t.Fatal("missing withdrawal after explicit stop")
	}
}

// TestSharedPeerProbe confirms that canceling one waiter leaves the shared TLS request alive.
func TestSharedPeerProbe(t *testing.T) {
	started := make(chan struct{}, 2)
	release := make(chan struct{})
	var calls, names atomic.Int32
	n, rec := faultPeer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/peer/v1/device/name" {
			names.Add(1)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if r.Method != http.MethodGet || r.URL.Path != "/peer/v1/ping" {
			t.Errorf("unexpected operation %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		calls.Add(1)
		select {
		case started <- struct{}{}:
		default:
		}
		select {
		case <-release:
			w.WriteHeader(http.StatusForbidden)
		case <-r.Context().Done():
			return
		}
	})
	ctx, stop := context.WithTimeout(t.Context(), 4*time.Second)
	defer stop()
	first, cancel := context.WithCancel(ctx)
	defer cancel()
	a, b := make(chan error, 1), make(chan error, 1)
	go func() { _, err := n.ProbePeer(first, rec.NodeID); a <- err }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	go func() { _, err := n.ProbePeer(ctx, rec.NodeID); b <- err }()
	for {
		n.peerProbes.mu.Lock()
		c := n.peerProbes.pending[rec.NodeID]
		joined := c != nil && c.waiters == 2
		n.peerProbes.mu.Unlock()
		if joined {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("probe did not coalesce")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	if !errors.Is(<-a, context.Canceled) {
		t.Fatal("canceled caller waited")
	}
	close(release)
	t.Logf("ping=%d name=%d", calls.Load(), names.Load())
	if err := <-b; !errors.Is(err, peer.ErrPeerForbidden) || calls.Load() != 1 {
		t.Fatalf("shared result %v, calls %d", err, calls.Load())
	}
}

// TestPeerWorkLimit verifies admission before dispatch, including competing producers.
func TestPeerWorkLimit(t *testing.T) {
	n := &Node{peerSlots: make(chan struct{}, 4)}
	var active, peak atomic.Int32
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var group peerBatch
	for range 4 {
		group.start(ctx, n, func() {
			i := active.Add(1)
			defer active.Add(-1)
			for prev := peak.Load(); prev < i && !peak.CompareAndSwap(prev, i); prev = peak.Load() {
			}
			<-ctx.Done()
		})
	}
	cancel()
	group.wait()
	if group.start(ctx, n, func() { t.Error("canceled dispatch") }) {
		t.Fatal("accepted canceled request")
	}
	if peak.Load() > 4 || active.Load() != 0 || len(n.peerSlots) != 0 {
		t.Fatal("work still active")
	}
}

// TestAnnouncementRetry checks independent success, failure cooldown and route replacement.
func TestAnnouncementRetry(t *testing.T) {
	now := time.Now()
	a, b := identity.NewNodeID(), identity.NewNodeID()
	n := &Node{}
	n.recordAnnouncement(a, "one", now, true)
	n.recordAnnouncement(b, "one", now, false)
	if n.announcementDue(a, "one", now.Add(time.Hour)) || n.announcementDue(b, "one", now) {
		t.Fatal("premature retry")
	}
	if !n.announcementDue(b, "one", now.Add(time.Minute)) || !n.announcementDue(a, "new", now) {
		t.Fatal("blocked recovery")
	}
}
