package mediagui

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/download"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/egoist/mygo/ui"
)

// TestDownloadPrefill exercises the public handoff across initial mount and replacement.
func TestDownloadPrefill(t *testing.T) {
	var draft DownloadDraft
	first := "magnet:?xt=urn:btih:" + strings.Repeat("1", 40)
	second := "magnet:?xt=urn:btih:" + strings.Repeat("2", 40)
	if err := draft.Prefill(first, false); err != nil || !draft.HasSource() {
		t.Fatal(err)
	}
	if err := draft.Prefill(second, false); !errors.Is(err, download.ErrConflict) {
		t.Fatal("draft overwritten", err)
	}
	if err := draft.Prefill("invalid", true); !errors.Is(err, download.ErrInvalid) {
		t.Fatal(err)
	}
	if err := draft.Prefill(second, true); err != nil {
		t.Fatal(err)
	}
	draft.ClearPrefill(first)
	if !draft.HasSource() {
		t.Fatal("late cancellation lost replacement")
	}
	draft.ClearPrefill(second)
	if draft.HasSource() {
		t.Fatal("sensitive source retained")
	}
}

// TestSeparateDownloads exercises a draft across settings and filtering without mutating the queue.
func TestSeparateDownloads(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	s, err := storage.Open(ctx, dir, identity.NewNodeID(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	q := s.NewDownloadQueue(download.Host{StateDir: dir, Libraries: func(context.Context, string) ([]download.Library, error) {
		return []download.Library{{Target: download.Target{LibraryID: "one", Name: "Video"}, Root: dir}}, nil
	}})
	p := DownloadPanel{Center: download.NewCenter(q, &download.Engine{}), Lifetime: ctx, Text: func(key string) string { return key }}
	settings := ui.NewSignal(false)
	var draft DownloadDraft
	win := ui.NewTester(func() {
		ui.DynamicOn(settings.Get, func(edit bool) {
			if edit {
				p.Preferences()
				return
			}
			p.Transfers(&draft)
		})
	}, 390, 1300)
	defer win.Close()
	wait := func(label string) {
		t.Helper()
		for end := time.Now().Add(3 * time.Second); time.Now().Before(end); {
			win.Frame()
			if _, ok := win.Find(label); ok {
				return
			}
			time.Sleep(4 * time.Millisecond)
		}
		t.Fatalf("missing %q in %v", label, win.Texts())
	}
	click := func(label string) {
		t.Helper()
		if err := win.Click(label); err != nil {
			t.Fatal(err)
		}
		win.Frame()
	}
	wait("localDevice · Video")
	if _, found := win.Find("settings"); found {
		t.Fatal("queue still contains an inline settings switch")
	}
	if err := win.Focus("link"); err != nil {
		t.Fatal(err)
	}
	win.Type("https://media.example/sample.mp4")
	settings.Set(true)
	wait("concurrency")
	if _, found := win.Find("link"); found {
		t.Fatal("settings also mounted the queue")
	}
	click("save")
	wait("done")
	settings.Set(false)
	wait("localDevice · Video")
	click("add")
	wait("pause")
	if _, found := win.Find("link"); found {
		t.Fatal("submission did not return to the queue")
	}
	click("new")
	if err := win.Focus("link"); err != nil {
		t.Fatal(err)
	}
	const next = "https://media.example/next.mp4"
	win.Type(next)
	click("new")
	if !win.HasText("localDevice · Video") {
		t.Fatal("collapsed form omitted destination")
	}
	click("pause")
	wait("resume")
	click("finished")
	wait("noMatches")
	click("attention")
	wait("resume")
	click("new")
	if field, ok := win.AccessByRole(ui.RoleTextField, "link"); !ok || field.Value != next {
		t.Fatal("filtering or collapsing discarded the next link")
	}
	rows, err := q.List(ctx, "")
	if err != nil || len(rows) != 1 || rows[0].State != download.Paused || rows[0].LibraryID != "one" {
		t.Fatal("filter or draft changed the stored task", err)
	}
	if len(win.Untracked())+len(win.StaticEffects()) != 0 {
		t.Fatal(win.Untracked(), win.StaticEffects())
	}
}

// TestDownloadSnapshotFailure ensures an unavailable snapshot cannot look like an empty queue.
func TestDownloadSnapshotFailure(t *testing.T) {
	c := &download.Center{Engine: &download.Engine{}, Devices: func(context.Context) ([]download.Device, error) {
		return nil, download.ErrOffline
	}}
	p := DownloadPanel{Center: c, Lifetime: t.Context(), Text: func(key string) string { return key }}
	w := ui.NewTester(func() { p.Transfers(nil) }, 420, 850)
	defer w.Close()
	for end := time.Now().Add(3 * time.Second); time.Now().Before(end); {
		w.Frame()
		if w.HasExactText("failed") {
			if w.HasExactText("empty") || w.HasExactText("noTarget") {
				t.Fatal("read failure presented as no tasks or no destinations")
			}
			return
		}
		time.Sleep(4 * time.Millisecond)
	}
	t.Fatal("missing read failure feedback")
}

// TestMobilePreferences saves a device preference without starting a queue or presenting desktop controls.
func TestMobilePreferences(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	s, err := storage.Open(ctx, dir, identity.NewNodeID(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	q := s.NewDownloadQueue(download.Host{StateDir: dir})
	c := download.NewCenter(q, &download.Engine{Mobile: true})
	p := DownloadPanel{Center: c, Lifetime: ctx, Text: func(key string) string { return key }}
	w := ui.NewTester(p.Preferences, 340, 850)
	defer w.Close()
	w.Frame()
	for _, key := range []string{"link", "rpc", "secret", "install", "maxPeers", "updateTrackers"} {
		if _, found := w.Find(key); found {
			t.Errorf("unexpected control %q on a direct-only device", key)
		}
	}
	for _, label := range []string{"wifiOnly", "save"} {
		if err := w.Click(label); err != nil {
			t.Fatal(err)
		}
		w.Frame()
	}
	for end := time.Now().Add(3 * time.Second); time.Now().Before(end); {
		w.Frame()
		if w.HasText("done") {
			if c.Settings().MobileWifiOnly || download.NewCenter(q, &download.Engine{Mobile: true}).Settings().MobileWifiOnly {
				t.Fatal("Wi-Fi preference did not survive reopening")
			}
			return
		}
		time.Sleep(4 * time.Millisecond)
	}
	t.Fatal("missing save feedback", w.Texts())
}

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
