package core

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/resolver"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// TestCancelledPlaybackNeverIssuesTicket covers a superseded source during the resume pull.
func TestCancelledPlaybackNeverIssuesTicket(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	n, source := playbackPeers(t, 1, nil, func(*http.Request) { cancel() })
	s, err := n.OpenPlaybackSession(ctx, source, "")
	if err == nil || s.TicketID != "" || n.StreamManager().TicketCount() != 0 {
		t.Fatalf("cancelled load published %d tickets, error %v", n.StreamManager().TicketCount(), err)
	}
}

// TestReopenKeepsLivePosition protects a user's latest seek from a stale cross-device resume lookup.
func TestReopenKeepsLivePosition(t *testing.T) {
	var calls atomic.Int32
	n, source := playbackPeers(t, 2, nil, func(*http.Request) { calls.Add(1) })
	s, err := n.ReopenPlaybackSession(t.Context(), source, "127.0.0.1:1")
	if err != nil || s.StreamURL == "" {
		t.Fatalf("reopen failed: %v", err)
	}
	defer n.StreamManager().Revoke(s.TicketID)
	if calls.Load() != 0 {
		t.Fatalf("reopening at an explicit position triggered %d progress requests", calls.Load())
	}
}

// playbackPeers advertises one synthetic edition from several independent pinned listeners.
func playbackPeers(t testing.TB, count int, clock func() time.Time, onRequest func(*http.Request)) (*Node, resolver.Candidate) {
	t.Helper()
	n, err := OpenWithForeground(t.Context(), t.TempDir(), clock, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { n.Close() })
	mid, eid := identity.NewLocalMediaID(), identity.NewEditionID()
	var source resolver.Candidate
	for range count {
		id, fid := identity.NewNodeID(), identity.NewFileID()
		source = resolver.Candidate{MediaID: mid, EditionID: eid, FileID: fid, NodeID: id, AuthorizedPlay: true}
		srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			onRequest(r)
			if r.URL.Path == "/peer/v1/userdata/ops" {
				_, _ = w.Write([]byte(`{}`))
				return
			}
			_ = json.NewEncoder(w).Encode(peer.RemoteWorkDetail{NodeID: id, Work: identity.Work{MediaID: mid}, Files: []peer.RemoteFileSpec{
				{FileID: fid, EditionID: eid, NodeID: id, Available: true, CanPlay: true, VideoCodec: "h264", Container: "mp4"},
				{FileID: identity.NewFileID(), EditionID: eid, NodeID: id, Available: true, CanPlay: false},
			}})
		}))
		serverID, err := peer.LoadOrCreateIdentity(t.TempDir(), id)
		if err != nil {
			t.Fatal(err)
		}
		srv.TLS = &tls.Config{MinVersion: tls.VersionTLS13, ClientAuth: tls.RequireAnyClientCert, Certificates: []tls.Certificate{serverID.Certificate}}
		srv.StartTLS()
		t.Cleanup(srv.Close)
		rec := storage.PairedPeer{NodeID: id, Address: srv.Listener.Addr().String(), CertSHA256: peer.CertFingerprintHex(srv.Certificate().Raw)}
		if err := n.store.UpsertPairedPeer(t.Context(), rec); err != nil {
			t.Fatal(err)
		}
		entry := storage.CatalogEntry{MediaID: mid, NodeID: id, LibraryID: identity.NewLibraryID(), Availability: 1, Seq: 1}
		if _, err := n.store.ApplyPeerCatalogBatch(t.Context(), id, []storage.CatalogEntry{entry}, true); err != nil {
			t.Fatal(err)
		}
	}
	return n, source
}

// TestPlaybackPeerOverlap requires each phase to reach another peer before the first replies.
func TestPlaybackPeerOverlap(t *testing.T) {
	for _, phase := range []string{"detail", "resume"} {
		t.Run(phase, func(t *testing.T) {
			var calls atomic.Int32
			second := make(chan struct{})
			n, source := playbackPeers(t, 3, nil, func(r *http.Request) {
				switch calls.Add(1) {
				case 1:
					select {
					case <-second:
					case <-r.Context().Done():
						t.Error("first peer expired before another was contacted")
					}
				case 2:
					close(second)
				}
			})
			if phase == "detail" {
				candidates, err := n.ResolvePlaybackSources(t.Context(), source.MediaID, source.EditionID, resolver.PolicyBestOverall)
				if err != nil || len(candidates) != 3 {
					t.Fatalf("got %d playable sources, want 3: %v", len(candidates), err)
				}
			} else {
				session, err := n.OpenPlaybackSession(t.Context(), source, "")
				if err != nil || session.TicketID == "" {
					t.Fatalf("session unavailable: %v", err)
				}
				n.StreamManager().Revoke(session.TicketID)
			}
			if calls.Load() != 3 {
				t.Fatalf("%d requests, want one per peer", calls.Load())
			}
		})
	}
}

// BenchmarkPlaybackPeers measures both phases with the same synthetic network delay.
func BenchmarkPlaybackPeers(b *testing.B) {
	for _, phase := range []string{"detail", "resume"} {
		b.Run(phase, func(b *testing.B) {
			var elapsed atomic.Int64
			now := time.Now()
			n, source := playbackPeers(b, 4, func() time.Time { return now.Add(time.Duration(elapsed.Load())) }, func(*http.Request) { time.Sleep(25 * time.Millisecond) })
			var samples []time.Duration
			for b.Loop() {
				elapsed.Add(int64(3 * time.Second))
				start := time.Now()
				if phase == "detail" {
					if got, err := n.ResolvePlaybackSources(b.Context(), source.MediaID, source.EditionID, resolver.PolicyBestOverall); err != nil || len(got) != 4 {
						b.Fatalf("sources %d: %v", len(got), err)
					}
				} else {
					s, err := n.OpenPlaybackSession(b.Context(), source, "")
					if err != nil {
						b.Fatal(err)
					}
					n.StreamManager().Revoke(s.TicketID)
				}
				samples = append(samples, time.Since(start))
			}
			slices.Sort(samples)
			b.ReportMetric(float64(samples[(len(samples)-1)/2].Microseconds())/1000, "ms/p50")
			b.ReportMetric(float64(samples[(95*len(samples)-1)/100].Microseconds())/1000, "ms/p95")
		})
	}
}
