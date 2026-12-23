package core

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// TestLibraryOrderAcrossPeers exercises paired-peer filters, internal offline-cache isolation, and ordering across page boundaries.
func TestLibraryOrderAcrossPeers(t *testing.T) {
	ctx := t.Context()
	a, b, lib := pairedDownloads(t)
	offlineDir := filepath.Join(b.DataDir(), "cache", "offline")
	if err := os.MkdirAll(offlineDir, 0o700); err != nil {
		t.Fatal(err)
	}
	other, err := b.EnsureOfflineLibrary(ctx, offlineDir)
	if err != nil {
		t.Fatal(err)
	}
	local, err := a.CreateLibrary(ctx, CreateLibraryInput{Name: "Local", Roots: []string{t.TempDir()}})
	if err != nil {
		t.Fatal(err)
	}
	add := func(n *Node, lid identity.LibraryID, name, year, studio, codec string) {
		t.Helper()
		w, _, _, err := n.RegisterWork(ctx, RegisterWorkInput{LibraryID: lid, Title: name, RawCode: name + ".mp4", RootPath: t.TempDir(), RelPath: name + ".mp4", VideoCodec: codec})
		if err != nil {
			t.Fatal(err)
		}
		if _, err = n.EditWorkMetadata(ctx, w.MediaID, EditWorkInput{Title: name, ReleaseDate: year, StudioName: studio}); err != nil {
			t.Fatal(err)
		}
	}
	add(b, other.LibraryID, "Away", "1995", "Private", "av1")
	add(a, local.LibraryID, "Bravo", "2019", "First", "h264")
	add(b, lib.LibraryID, "Charlie", "2001-03-09", "Second", "av01")
	add(b, lib.LibraryID, "alpha", "2025", "Second", "h264")
	add(b, lib.LibraryID, "Delta", "", "Third", "av1")
	// Paired peer A automatically has browse+play access to B's regular library lib (excluding B's internal Offline Cache).
	if _, err = a.SyncPeer(ctx, b.Config().NodeID); err != nil {
		t.Fatal(err)
	}
	q := LibraryQuery{PageSize: 2, Sort: "name"}
	read := func() []string {
		t.Helper()
		var out []string
		for q.Page = 1; q.Page <= 4; q.Page++ {
			p, err := a.QueryLibrary(ctx, q)
			if err != nil {
				t.Fatal(err)
			}
			if p.Page != q.Page || p.Size != 2 || len(p.Items) > 2 {
				t.Fatalf("invalid page %+v", p)
			}
			for _, item := range p.Items {
				out = append(out, item.Title)
			}
			if len(out) == p.Total {
				return out
			}
		}
		t.Fatal("incorrect total")
		return nil
	}
	want := func(names ...string) {
		t.Helper()
		if got := read(); !slices.Equal(got, names) {
			t.Fatalf("%+v returned %v, want %v", q, got, names)
		}
	}
	want("alpha", "Bravo", "Charlie", "Delta")
	// A still-fresh summary from an older release has no releaseDate field.
	page, err := a.QueryLibrary(ctx, LibraryQuery{Sort: "name", PageSize: 1})
	if err != nil || len(page.Items) != 1 {
		t.Fatal(page, err)
	}
	alpha := page.Items[0]
	if err = a.store.CachePeerMetadata(ctx, b.Config().NodeID, alpha.MediaID, alpha.MetadataRevision, `{"title":"alpha"}`, time.Hour); err != nil {
		t.Fatal(err)
	}
	page, err = a.QueryLibrary(ctx, LibraryQuery{Sort: "year", Descending: true, PageSize: 1})
	if err != nil || len(page.Items) != 1 || page.Items[0].ReleaseDate != "2025" {
		t.Errorf("year lost with a legacy summary: %+v %v", page, err)
	}
	q.Sort = "year"
	want("Charlie", "Bravo", "alpha", "Delta")
	q.Descending = true
	want("alpha", "Bravo", "Charlie", "Delta")
	q.Sort, q.Seed = "random", 5
	first := read()
	if !slices.Equal(first, read()) || len(first) != 4 {
		t.Fatal("unstable shuffle", first)
	}
	q.Descending = false
	slices.Reverse(first)
	want(first...)
	q.Sort, q.AV1Only = "name", true
	want("Charlie", "Delta")
	q.NodeID, q.LibraryID = b.Config().NodeID, lib.LibraryID
	choices, err := a.LibraryFacets(ctx, q.NodeID, "", storage.EntityStudio, "")
	if err != nil || len(choices) != 2 || choices[0].Name != "Second" {
		t.Fatal("unexpected facet choices", choices, err)
	}
	q.Filter.StudioID = choices[0].ID
	want("Charlie")
	q.Query = "alpha"
	want()
	q.AV1Only = false
	want("alpha")
	if _, err = a.LibraryFacets(ctx, q.NodeID, other.LibraryID, storage.EntityStudio, ""); err == nil {
		t.Fatal("private library was accessible")
	}
	for i := range 25 {
		add(a, local.LibraryID, fmt.Sprintf("Local %02d", i), "2000", "First", "h264")
	}
	q = LibraryQuery{Scope: "local", Sort: "name", Page: 2, PageSize: 24}
	p, err := a.QueryLibrary(ctx, q)
	if err != nil || p.Total != 26 || len(p.Items) != 2 || p.Items[1].Title != "Local 24" {
		t.Fatal("local page", p, err)
	}
}
