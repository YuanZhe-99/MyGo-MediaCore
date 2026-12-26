package core

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
)

// TestCatalogDeniedKeepsOutboundStatus checks that denied access leaves reachability untouched.
func TestCatalogDeniedKeepsOutboundStatus(t *testing.T) {
	n, p := faultPeer(t, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusForbidden) })
	ctx := t.Context()
	if err := n.store.SetPeerOnline(ctx, p.NodeID, true); err != nil {
		t.Fatal(err)
	}
	if _, err := n.syncPeerCatalog(ctx, p.NodeID); !errors.Is(err, peer.ErrPeerForbidden) {
		t.Fatalf("denial: %v", err)
	}
	cursor, err := n.store.GetPeerSyncCursor(ctx, p.NodeID)
	if err != nil || !cursor.Online {
		t.Fatalf("denial changed status: %v", err)
	}
}

// TestCatalogLateFailure checks that a delayed failure cannot erase a newer successful observation.
func TestCatalogLateFailure(t *testing.T) {
	started, release := make(chan struct{}, 1), make(chan struct{})
	n, p := faultPeer(t, func(w http.ResponseWriter, r *http.Request) {
		select {
		case started <- struct{}{}:
		case <-r.Context().Done():
			return
		}
		select {
		case <-release:
			w.WriteHeader(http.StatusServiceUnavailable)
		case <-r.Context().Done():
		}
	})
	// The deadline measures the request and ordering barrier, not database setup.
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := n.syncPeerCatalog(ctx, p.NodeID); done <- err }()
	select {
	case <-started:
	case err := <-done:
		t.Fatalf("request ended before reaching the ordering barrier: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	_, session, err := n.store.BeginPeerSession(ctx, p.NodeID)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	if err := session.ObserveOutbound(ctx, true, nil); err != nil {
		t.Fatal(err)
	}
	close(release)
	if err := <-done; err == nil || ctx.Err() != nil {
		t.Fatalf("late request: %v", err)
	}
	cursor, err := n.store.GetPeerSyncCursor(ctx, p.NodeID)
	if err != nil || !cursor.Online {
		t.Fatalf("stale failure changed status: %v", err)
	}
}
