package peer

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// TestRetiredRequestBarrier keeps a timed-out request visible to the final shutdown barrier.
func TestRetiredRequestBarrier(t *testing.T) {
	id, err := LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	s := NewServer(id, "node", nil, nil)
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	s.mux.HandleFunc("GET /hold", func(w http.ResponseWriter, r *http.Request) { close(entered); <-r.Context().Done(); <-release })
	if err = s.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	cli := NewPinnedHTTPClient(id, id.CertSHA256, 5*time.Second)
	defer cli.CloseIdleConnections()
	addr := s.Addr()
	go func() {
		if resp, err := cli.Get("https://" + addr + "/hold"); err == nil {
			resp.Body.Close()
		}
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("request not admitted")
	}
	stop, cancel := context.WithCancel(t.Context())
	cancel()
	if err = s.Stop(stop); !errors.Is(err, context.Canceled) {
		t.Fatal("expected forced shutdown", err)
	}
	if err = s.Stop(stop); !errors.Is(err, context.Canceled) {
		t.Error("shutdown lost a handler still using the store")
	}
	unblock()
	ctx, end := context.WithTimeout(t.Context(), time.Second)
	defer end()
	if err = s.Stop(ctx); err != nil {
		t.Fatal(err)
	}
}

// TestFullInjectionShutdown covers saturation, concurrent shutdown and a failed base listener.
func TestFullInjectionShutdown(t *testing.T) {
	raw, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ml := newMuxListener(raw)
	defer ml.Close()
	var ends []net.Conn
	for i := 0; i <= cap(ml.conns); i++ {
		a, b := net.Pipe()
		defer b.Close()
		ends = append(ends, b)
		if err := ml.Inject(a); (err != nil) != (i == cap(ml.conns)) {
			t.Fatalf("admission %d: %v", i, err)
		}
	}
	var wg sync.WaitGroup
	wg.Go(func() { _ = ml.Close() })
	for range 24 {
		a, b := net.Pipe()
		defer b.Close()
		ends = append(ends, b)
		wg.Go(func() { _ = ml.Inject(a) })
	}
	wg.Wait()
	for _, c := range ends {
		_ = c.SetReadDeadline(time.Now().Add(time.Second))
		if _, err := c.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
			t.Fatal("orphaned injected connection", err)
		}
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := NewServer(Identity{}, "node", nil, nil)
	s.ReplaceListener(ln)
	defer s.Stop(t.Context())
	_ = ln.Close()
	waitUntil(t, time.Second, func() bool { return !s.Running() })
}

// TestServerImmediateStartStopNoRace verifies the port is immediately reusable.
func TestServerImmediateStartStopNoRace(t *testing.T) {
	ctx := context.Background()
	nid := identity.NewNodeID()
	st, err := storage.Open(ctx, t.TempDir(), nid, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	id, err := LoadOrCreateIdentity(t.TempDir(), nid)
	if err != nil {
		t.Fatal(err)
	}
	srv := NewServer(id, "RaceTest", st, nil)

	for i := 0; i < 20; i++ {
		if err := srv.Start("127.0.0.1:0"); err != nil {
			t.Fatalf("iter %d Start: %v", i, err)
		}
		addr := srv.Addr()
		stopCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		if err := srv.Stop(stopCtx); err != nil {
			cancel()
			t.Fatalf("iter %d Stop: %v", i, err)
		}
		cancel()
		ln, err := net.Listen("tcp", addr)
		if err != nil {
			t.Fatalf("iter %d rebind %s after Stop: %v", i, addr, err)
		}
		_ = ln.Close()
	}
}
