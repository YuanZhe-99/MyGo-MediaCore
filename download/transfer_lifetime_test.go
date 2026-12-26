package download

import (
	"context"
	"errors"
	"testing"
)

// TestDelegationLifetime covers empty replay, failed discovery and reentrant replay.
func TestDelegationLifetime(t *testing.T) {
	q := testQueue(t)
	ctx := t.Context()
	var starts, active int
	q.host.BeginTransfer = func(ctx context.Context, reason string) (context.Context, context.CancelFunc, bool) {
		starts++
		active++
		return ctx, func() { active-- }, true
	}
	if err := q.Replay(ctx, "other"); err != nil || starts != 0 {
		t.Fatal(err, starts)
	}
	q.host.Peer = func(ctx context.Context, id string) (Remote, error) {
		if active != 1 {
			t.Fatalf("active=%d", active)
		}
		if starts == 2 {
			if err := q.Replay(ctx, id); !errors.Is(err, ErrConflict) {
				t.Fatal(err)
			}
		}
		return Remote{}, ErrOffline
	}
	req := testSource()
	if _, err := q.Dispatch(ctx, "other", req); !errors.Is(err, ErrOffline) {
		t.Fatal(err)
	}
	if _, err := q.db.Exec(`INSERT INTO download_outbox(request,peer,library,payload,state,digest) VALUES(?,?,?,?,?,?)`, req.RequestID, "other", req.LibraryID, []byte{1}, Waiting, []byte{1}); err != nil {
		t.Fatal(err)
	}
	if err := q.Replay(ctx, "other"); err != nil || starts != 2 || active != 0 {
		t.Fatal(err, starts, active)
	}
}
