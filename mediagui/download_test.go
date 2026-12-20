package mediagui

import (
	"context"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/download"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/egoist/mygo/ui"
)

// TestDownloadPanelResume verifies task controls and refocusing a backgrounded transfer window.
func TestDownloadPanelResume(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	s, e := storage.Open(ctx, dir, identity.NewNodeID(), nil)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	q := s.NewDownloadQueue(download.Host{StateDir: dir, Libraries: func(context.Context, string) ([]download.Library, error) {
		return []download.Library{{Target: download.Target{LibraryID: "primary", Name: "Video"}, Root: dir}}, nil
	}})
	center := download.NewCenter(q, &download.Engine{})
	v := DownloadPanel{Center: center, Lifetime: ctx, Text: func(key string) string { return key }}
	win := ui.NewTester(v.View, 380, 900)
	defer win.Close()
	wait := func(text string) {
		t.Helper()
		for end := time.Now().Add(2 * time.Second); time.Now().Before(end); {
			win.Frame()
			if _, ok := win.Find(text); ok {
				return
			}
			time.Sleep(3 * time.Millisecond)
		}
		t.Fatal("missing action", text)
	}
	wait("localDevice · Video")
	win.SetWindowActive(false)
	win.Advance(3 * time.Second)
	task, e := q.Submit(ctx, "", download.Request{RequestID: download.NewID(), LibraryID: "primary", URI: "https://example.org/sample.mp4"})
	if e != nil {
		t.Fatal(e)
	}
	if _, e = q.Control(ctx, "", task.ID, "pause"); e != nil {
		t.Fatal(e)
	}
	win.SetWindowActive(true)
	wait("resume")
	if e = win.Click("resume"); e != nil {
		t.Fatal(e)
	}
	wait("pause")
	if e = win.Click("cancel"); e != nil {
		t.Fatal(e)
	}
	wait("delete")
	if e = win.Click("delete"); e != nil {
		t.Fatal(e)
	}
	wait("empty")
}
