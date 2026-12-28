package core

import (
	"errors"
	"strings"
	"testing"

	"github.com/YuanZhe-99/MyGo-MediaCore/download"
)

// TestPairedMagnetReview checks one approved request over real paired listeners and rejection after revocation.
func TestPairedMagnetReview(t *testing.T) {
	ctx := t.Context()
	a, b, lib := pairedDownloads(t)
	peer := string(b.Config().NodeID)
	c := a.Downloads.Center
	r := download.Request{RequestID: download.NewID(), LibraryID: string(lib.LibraryID), URI: "magnet:?xt=urn:btih:" + strings.Repeat("0", 40)}
	if snap, found, e := c.ReviewMagnets(ctx); e != nil || len(snap.Targets) != 1 || len(found) != 0 {
		t.Fatal("review", e)
	}
	got, e := c.ConfirmMagnet(ctx, peer, r)
	if e != nil || got.Pending || got.State != download.Queued {
		t.Fatal("online", e)
	}
	r.RequestID = download.NewID()
	r.URI = "magnet:?xt=urn:btih:" + strings.Repeat("A", 32)
	if existing, e := c.ConfirmMagnet(ctx, peer, r); !errors.Is(e, download.ErrConflict) || existing.ID != got.ID {
		t.Fatal("duplicate", e)
	}
	if tasks, e := b.Downloads.Queue.List(ctx, string(a.Config().NodeID)); e != nil || len(tasks) != 1 {
		t.Fatal("delegation count", e)
	}
	if e := b.peerSrv.Stop(ctx); e != nil {
		t.Fatal(e)
	}
	r.URI = "magnet:?xt=urn:btih:" + strings.Repeat("1", 40)
	if pending, e := c.ConfirmMagnet(ctx, peer, r); e != nil || !pending.Pending {
		t.Fatal("offline", e)
	}
	r.RequestID = download.NewID()
	if _, e := c.ConfirmMagnet(ctx, peer, r); !errors.Is(e, download.ErrConflict) {
		t.Fatal("pending duplicate", e)
	}
	if e := a.RevokePeer(ctx, b.Config().NodeID); e != nil {
		t.Fatal(e)
	}
	if _, e := c.ConfirmMagnet(ctx, peer, r); !errors.Is(e, download.ErrForbidden) {
		t.Fatal("revoked", e)
	}
	if out, e := a.Downloads.Queue.Outbox(ctx, peer); e != nil || len(out) != 0 {
		t.Fatal("revoked request remained", e)
	}
}
