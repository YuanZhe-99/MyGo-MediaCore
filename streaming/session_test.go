package streaming

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/resolver"
)

// TestLiveHeadForwarding requires authorization on the source without requesting media.
func TestLiveHeadForwarding(t *testing.T) {
	for _, mode := range []string{resolver.ModeLiveTranscode, resolver.ModeDirectStream} {
		t.Run(mode, func(t *testing.T) {
			id, rec, _ := newMockMTLSPeer(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodHead || r.URL.Query().Get("mode") != mode || r.URL.Query().Get("startMs") != "18000" {
					t.Errorf("unexpected upstream probe: %s %s", r.Method, r.URL.RequestURI())
				}
				w.WriteHeader(http.StatusForbidden)
			})
			m := NewManager(id)
			defer m.Close()
			tid := m.Issue(Ticket{Mode: mode, Peer: rec, FileID: identity.NewFileID()}, 0)
			r := httptest.NewRequest(http.MethodHead, "/stream/"+tid+"?startMs=18000", nil)
			r.SetPathValue("ticketID", tid)
			w := httptest.NewRecorder()
			m.ServeHTTP(w, r)
			if w.Code != http.StatusForbidden || w.Body.Len() != 0 {
				t.Fatalf("probe returned %d with %d bytes", w.Code, w.Body.Len())
			}
		})
	}
}

// TestTicketIsolation exercises multiple readers on the same file and peer.
func TestTicketIsolation(t *testing.T) {
	m := NewManager(peer.Identity{})
	defer m.Close()
	ticket := Ticket{FileID: identity.NewFileID()}
	ticket.Peer.NodeID = identity.NewNodeID()
	first, other := m.Issue(ticket, 0), m.Issue(ticket, 0)
	_, a, finishA, _ := m.beginStream(t.Context(), first)
	defer finishA()
	_, b, finishB, _ := m.beginStream(t.Context(), first)
	defer finishB()
	_, c, finishC, _ := m.beginStream(t.Context(), other)
	defer finishC()
	m.Revoke(first)
	if a.Err() == nil || b.Err() == nil || c.Err() != nil {
		t.Fatalf("after closing the first session: %v, %v, other %v", a.Err(), b.Err(), c.Err())
	}
	m.RevokePeer(ticket.Peer.NodeID)
	if c.Err() == nil {
		t.Fatal("remaining session survived unpairing")
	}
}

// blockedPlayer simulates a player which has stopped draining its socket.
type blockedPlayer struct {
	*httptest.ResponseRecorder
	started chan struct{}
	stop    chan struct{}
}

// Write waits until the response is interrupted or the test releases it.
func (w *blockedPlayer) Write([]byte) (int, error) {
	close(w.started)
	<-w.stop
	return 0, io.ErrClosedPipe
}

// SetWriteDeadline releases a stalled write when cancellation sets an immediate deadline.
func (w *blockedPlayer) SetWriteDeadline(d time.Time) error {
	if !d.IsZero() && !d.After(time.Now()) {
		select {
		case w.stop <- struct{}{}:
		default:
		}
	}
	return nil
}

// TestTicketRevokeInterruptsWrite ensures a blocked local response cannot outlive the closed player.
func TestTicketRevokeInterruptsWrite(t *testing.T) {
	m := NewManager(peer.Identity{})
	defer m.Close()
	path := filepath.Join(t.TempDir(), "clip.mp4")
	if err := os.WriteFile(path, []byte("synthetic"), 0600); err != nil {
		t.Fatal(err)
	}
	tid := m.Issue(Ticket{IsLocal: true, LocalPath: path}, 0)
	r := httptest.NewRequest(http.MethodGet, "/stream/"+tid, nil)
	r.SetPathValue("ticketID", tid)
	w := &blockedPlayer{httptest.NewRecorder(), make(chan struct{}), make(chan struct{}, 1)}
	done := make(chan struct{})
	go func() {
		defer close(done)
		m.ServeHTTP(w, r)
	}()
	select {
	case <-w.started:
	case <-done:
		t.Fatal("file response did not start")
	}
	m.Revoke(tid)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		w.stop <- struct{}{}
		<-done
		t.Fatal("withdrawn ticket left a blocked player write")
	}
}

// BenchmarkBodyWatchdog isolates per-read work for a fixed synthetic transfer.
func BenchmarkBodyWatchdog(b *testing.B) {
	data := make([]byte, 4<<20)
	buf := make([]byte, 32<<10)
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	for b.Loop() {
		r := idleWatchdogReader{r: bytes.NewReader(data), timeout: time.Minute, onIdle: func() {}}
		for {
			if _, err := r.Read(buf); err != nil {
				if err != io.EOF {
					b.Fatal(err)
				}
				break
			}
		}
	}
}

// BenchmarkDirectPlayRanges drives separate tickets through loopback and pinned TLS.
// Each iteration waits for all viewers and reports their slowest first byte.
func BenchmarkDirectPlayRanges(b *testing.B) {
	data := make([]byte, 4<<20)
	clientID, err := peer.LoadOrCreateIdentity(b.TempDir(), identity.NewNodeID())
	if err != nil {
		b.Fatal(err)
	}
	for _, tc := range []struct {
		name          string
		size, viewers int
		scatter       bool
	}{
		{"head", 0, 1, false}, {"probe", 1024, 1, false},
		{"sequential", 1 << 20, 1, false}, {"seek", 64 << 10, 1, true},
		{"same-2", 1 << 20, 2, false}, {"same-4", 1 << 20, 4, false},
		{"distinct-2", 1 << 20, 2, true}, {"distinct-4", 1 << 20, 4, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			_, rec, _ := newMockMTLSPeer(b, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "video/mp4")
				http.ServeContent(w, r, "sample.mp4", time.Time{}, bytes.NewReader(data))
			})
			m := NewManager(clientID)
			defer m.Close()
			s := newLocalStreamServer(b, m)
			file := identity.NewFileID()
			urls := make([]string, tc.viewers)
			for i := range urls {
				urls[i] = s.URL + "/stream/" + m.Issue(Ticket{Mode: resolver.ModeDirectPlay, Peer: rec, FileID: file}, 0)
			}
			var samples []time.Duration
			first := make([]time.Duration, tc.viewers)
			b.SetBytes(int64(tc.viewers * tc.size))
			b.ReportAllocs()
			for b.Loop() {
				var wg sync.WaitGroup
				for i, url := range urls {
					wg.Go(func() {
						method, status := http.MethodGet, http.StatusPartialContent
						if tc.size == 0 {
							method, status = http.MethodHead, http.StatusOK
						}
						r, _ := http.NewRequestWithContext(b.Context(), method, url, nil)
						if tc.size > 0 {
							pos := 0
							if tc.scatter {
								pos = (len(samples)*104729 + i*(1<<20)) % (len(data) - tc.size + 1)
							}
							r.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", pos, pos+tc.size-1))
						}
						start := time.Now()
						resp, err := s.Client().Do(r)
						if err != nil {
							b.Error(err)
							return
						}
						defer resp.Body.Close()
						n, _ := resp.Body.Read(make([]byte, 1))
						first[i] = time.Since(start)
						rest, err := io.Copy(io.Discard, resp.Body)
						if err != nil || resp.StatusCode != status || int(rest)+n != tc.size {
							b.Errorf("%d response, %d bytes, %v", resp.StatusCode, int(rest)+n, err)
						}
					})
				}
				wg.Wait()
				samples = append(samples, slices.Max(first))
			}
			b.ReportMetric(float64(samples[0].Microseconds())/1000, "ms/cold")
			slices.Sort(samples)
			b.ReportMetric(float64(samples[(95*len(samples)-1)/100].Microseconds())/1000, "ms/p95")
		})
	}
}
