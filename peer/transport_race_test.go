package peer

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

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
