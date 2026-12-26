package core

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// coverTransport records whether the response was released before its pool.
type coverTransport struct {
	io.Reader
	closed, drained bool
}

// RoundTrip supplies a synthetic response without a listener.
func (c *coverTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: http.StatusOK, Body: c}, nil
}

// Close marks the response complete.
func (c *coverTransport) Close() error { c.closed = true; return nil }

// CloseIdleConnections records the order of resource release.
func (c *coverTransport) CloseIdleConnections() { c.drained = c.closed }

// TestCoverResponseCleanup rejects oversized images and drains even failed responses.
func TestCoverResponseCleanup(t *testing.T) {
	for _, size := range []int{0, 1, 8<<20 + 1} {
		tr := &coverTransport{Reader: bytes.NewReader(make([]byte, size))}
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://example.invalid/", nil)
		if err != nil {
			t.Fatal(err)
		}
		data, err := readCoverResponse(&http.Client{Transport: tr}, req)
		if (err == nil) != (size == 1) || !tr.drained || len(data) > 1 {
			t.Fatalf("size %d: %v, drained %v", size, err, tr.drained)
		}
	}
}

// TestCoverPublishCleanup exercises a failed rename, a retired owner and cancellation.
func TestCoverPublishCleanup(t *testing.T) {
	dir := t.TempDir()
	dst := filepath.Join(dir, "cover.img")
	if err := os.Mkdir(dst, 0700); err != nil {
		t.Fatal(err)
	}
	commit := func(rename func() error) error { return rename() }
	if err := publishCover(t.Context(), dst, []byte{1}, commit); err == nil {
		t.Fatal("rename succeeded over directory")
	}
	if err := os.Remove(dst); err != nil {
		t.Fatal(err)
	}
	if err := publishCover(t.Context(), dst, []byte{1}, func(func() error) error { return os.ErrPermission }); !errors.Is(err, os.ErrPermission) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	if err := publishCover(ctx, dst, []byte{1}, func(rename func() error) error { cancel(); return rename() }); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
		t.Fatalf("leftovers: %v %v", entries, err)
	}
	if err := publishCover(t.Context(), dst, []byte{2}, commit); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(dst); err != nil || !bytes.Equal(data, []byte{2}) {
		t.Fatal("missing published file", err)
	}
}

// TestCoverOwnership isolates cached data across bindings and rejects changed routes.
func TestCoverOwnership(t *testing.T) {
	p := storage.PairedPeer{NodeID: identity.NewNodeID(), CertSHA256: "first", RemoteEndpoints: []storage.PeerEndpoint{{Addr: "example.invalid:443", NetworkID: "a"}}}
	mid := identity.NewLocalMediaID()
	q := p
	q.CertSHA256 = "second"
	if coverFileName(p, mid) == coverFileName(q, mid) || sameCoverRoute(p, q) {
		t.Fatal("pin changed")
	}
	q = p
	q.PairedAt = q.PairedAt.Add(1)
	if coverFileName(p, mid) == coverFileName(q, mid) || sameCoverRoute(p, q) {
		t.Fatal("binding changed")
	}
	q = p
	q.RemoteEndpoints = []storage.PeerEndpoint{{Addr: "example.invalid:443", NetworkID: "b"}}
	if !sameCoverRoute(p, p) || sameCoverRoute(p, q) {
		t.Fatal("network scope lost")
	}
}

// TestPeerCoverCacheScope checks offline hits, hidden reads, replacement and selective eviction.
func TestPeerCoverCacheScope(t *testing.T) {
	ctx := t.Context()
	n, err := Open(ctx, t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	id := identity.NewNodeID()
	p := storage.PairedPeer{NodeID: id, CertSHA256: string(id), DisplayName: "Peer"}
	if err = n.store.UpsertPairedPeer(ctx, p); err != nil {
		t.Fatal(err)
	}
	p, err = n.store.GetPairedPeer(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	mid, other := identity.NewLocalMediaID(), identity.NewLocalMediaID()
	if _, err = n.store.ApplyPeerCatalogBatch(ctx, id, []storage.CatalogEntry{{NodeID: id, MediaID: mid, LibraryID: identity.NewLibraryID(), Seq: 1, Availability: 1}}, false); err != nil {
		t.Fatal(err)
	}
	write := func(mid identity.MediaID) string {
		path := filepath.Join(n.dir, "cache", "covers", coverFileName(p, mid))
		if err := publishCover(ctx, path, []byte{1}, func(rename func() error) error { return rename() }); err != nil {
			t.Fatal(err)
		}
		return path
	}
	path, keep := write(mid), write(other)
	if got, err := n.CoverOrRemoteCachePath(ctx, mid, ""); err != nil || got != path {
		t.Fatal("offline hit missing", err)
	}
	n.SetForeground(false)
	if got, err := n.CoverOrRemoteCachePath(ctx, mid, ""); !errors.Is(err, context.Canceled) || got != "" {
		t.Fatal("hidden hit", err)
	}
	n.SetForeground(true)
	p.CertSHA256 = string(identity.NewNodeID())
	if err = n.store.UpsertPairedPeer(ctx, p); err != nil {
		t.Fatal(err)
	}
	if got, err := n.CoverOrRemoteCachePath(ctx, mid, ""); err == nil || got != "" {
		t.Fatal("inherited another binding")
	}
	n.purgePeerCoverCache(id, []identity.MediaID{mid})
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("stale file", err)
	}
	if _, err := os.Stat(keep); err != nil {
		t.Fatal("unrelated file removed", err)
	}
	n.purgePeerCoverCache(id, nil)
	if _, err := os.Stat(keep); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("revoked file", err)
	}
}
