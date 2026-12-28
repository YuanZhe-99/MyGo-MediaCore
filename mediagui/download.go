package mediagui

import (
	"context"
	"errors"
	"io"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/egoist/mygo"
	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"github.com/YuanZhe-99/MyGo-MediaCore/download"
	"github.com/YuanZhe-99/MyGo-UI/forms"
)

// DownloadPanel is a window-local native view. The host supplies its language and app lifetime.
type DownloadPanel struct {
	Center   *download.Center
	Text     func(string) string
	Window   *mygo.Window
	Lifetime context.Context
	Open     func(task string)
}

// DownloadDraft retains one window's unfinished submission across view changes.
// Notes: the zero value is ready to use. Keep it in memory and discard it on lock.
type DownloadDraft struct {
	compose                       *ui.Signal[bool]
	chosenVisibility              bool
	selected, uri, filter, notice *ui.Signal[string]
	busy                          *ui.Signal[bool]
	defaultChosen                 bool
	torrent                       *ui.Signal[string]
	torrentData                   []byte
}

// init prepares the window's signals before either prefill or first mount.
func (d *DownloadDraft) init() {
	if d.uri == nil {
		d.compose = ui.NewSignal(true)
		d.uri, d.selected, d.torrent = ui.NewSignal(""), ui.NewSignal(""), ui.NewSignal("")
		d.filter, d.notice = ui.NewSignal("all"), ui.NewSignal("")
		d.busy = ui.NewSignal(false)
	}
}

// HasSource reports whether this window has an unsubmitted link or torrent.
func (d *DownloadDraft) HasSource() bool {
	return d != nil && d.uri != nil && (strings.TrimSpace(d.uri.Peek()) != "" || len(d.torrentData) != 0)
}

// Prefill stages a compatible magnet in memory, preserving the target and filter.
// Call on the window thread, with replace set only after approval to discard existing input.
func (d *DownloadDraft) Prefill(raw string, replace bool) error {
	if _, e := download.MagnetKey(raw); e != nil {
		return e
	}
	d.init()
	if d.busy.Peek() || d.HasSource() && !replace {
		return download.ErrConflict
	}
	d.torrentData = nil
	d.torrent.Set("")
	d.uri.Set(raw)
	d.notice.Set("")
	d.chosenVisibility = true
	d.compose.Set(true)
	return nil
}

// ClearPrefill discards a reviewed candidate without overwriting a subsequent edit.
func (d *DownloadDraft) ClearPrefill(raw string) {
	if d != nil && d.uri != nil && d.uri.Peek() == raw {
		d.uri.Set("")
	}
}

// transferView keeps edits independent of refreshes and owns timers until the view unmounts.
type transferView struct {
	DownloadPanel
	*DownloadDraft
	ctx           context.Context
	window        *ui.Context
	targets       *ui.Signal[[]download.Destination]
	tasks         *ui.Signal[[]download.Item]
	readNotice    *ui.Signal[string]
	unavailable   *ui.Signal[string]
	advanced      *ui.Signal[bool]
	refreshID     uint64
	cancelRefresh context.CancelFunc
	timer         func()
	focus         download.Item
}

// mount attaches a draft to the current window and retires outstanding reads on unmount.
func (p DownloadPanel) mount(draft *DownloadDraft) *transferView {
	if p.Center == nil || p.Text == nil {
		return nil
	}
	if p.Lifetime == nil {
		p.Lifetime = context.Background()
	}
	if draft == nil {
		draft = &DownloadDraft{}
	}
	draft.init()
	ctx, cancel := context.WithCancel(p.Lifetime)
	v := &transferView{DownloadPanel: p, DownloadDraft: draft, ctx: ctx, window: ui.Current(),
		targets:    ui.NewSignalFunc([]download.Destination{}, slices.Equal[[]download.Destination]),
		tasks:      ui.NewSignalFunc([]download.Item{}, slices.Equal[[]download.Item]),
		readNotice: ui.NewSignal("working"), unavailable: ui.NewSignal(""), advanced: ui.NewSignal(false)}
	ui.OnCleanup(func() {
		cancel()
		if v.timer != nil {
			v.timer()
		}
	})
	return v
}

// View retains the combined download and options panel for existing hosts.
func (p DownloadPanel) View() {
	v := p.mount(nil)
	if v == nil {
		return
	}
	ui.Column().Key("downloads").Style(s.Width(s.Fill), s.Gap(12), s.Padding(16), s.Radius(16), s.Background(s.Palette.Surface), s.BorderWidth(1), s.BorderColor(s.Palette.Border)).Children(func() {
		ui.Row().Style(s.Width(s.Fill), s.Align(s.Center), s.Gap(8), s.Wrap(true)).Children(func() {
			ui.Text(p.Text("title")).Style(s.FontSize(17), s.FontWeight(600), s.Grow(1))
			ui.Button(p.Text("refresh")).Key("downloads-refresh").Disabled(v.busy).OnClick(v.refresh)
			ui.Button(p.Text("settings")).Key("downloads-settings").OnClick(func() { v.advanced.Set(!v.advanced.Peek()) })
		})
		ui.Dynamic(func() {
			if v.advanced.Get() {
				v.settings(false)
			}
		})
		v.form(false)
		v.rows(false)
	})
	v.watchTransfers()
}

// Transfers mounts the new download form and filterable queue inside a host scroll view.
// Inputs: reuse draft only for the same device and window. Nil starts with a fresh form.
func (p DownloadPanel) Transfers(draft *DownloadDraft) {
	p.transfers(draft, "", nil, download.Item{})
}

// TransfersWithSearch adds a host-owned discovery action to the new transfer form.
func (p DownloadPanel) TransfersWithSearch(draft *DownloadDraft, label string, start func()) {
	p.transfers(draft, label, start, download.Item{})
}

// Queue opens an independent queue focused on a just-approved request, including after delivery.
// Supply a separate draft so the window's original filter and compose state survive Back.
func (p DownloadPanel) Queue(draft *DownloadDraft, focus download.Item) {
	if draft == nil {
		draft = &DownloadDraft{}
	}
	if draft.uri == nil {
		draft.init()
		draft.compose = ui.NewSignal(false)
		draft.chosenVisibility = true
	}
	p.transfers(draft, "", nil, focus)
}

// transfers shares the native editor and queue across ordinary and focused mounts.
func (p DownloadPanel) transfers(draft *DownloadDraft, label string, start func(), focus download.Item) {
	v := p.mount(draft)
	if v == nil {
		return
	}
	v.focus = focus
	ui.Column().Key("downloads").Style(s.Width(s.Fill), s.Gap(18)).Children(func() {
		ui.Row().Style(s.Width(s.Fill), s.Gap(8), s.Align(s.Center), s.Wrap(true)).Children(func() {
			ui.Button(p.Text("new")).Key("compose").Expanded(v.compose).OnClick(func() {
				v.chosenVisibility = true
				v.compose.Set(!v.compose.Peek())
			})
			ui.Show(func() bool { return !v.compose.Get() }, func() {
				ui.Text(func() string {
					for _, d := range v.targets.Get() {
						if targetKey(d) == v.selected.Get() && !d.Guarded {
							return v.targetLabel(d)
						}
					}
					return p.Text("choose")
				}).Style(s.Grow(1), s.MinWidth(0))
			})
		})
		ui.Show(v.compose, func() {
			downloadCard("new-transfer").Children(func() {
				if start != nil {
					ui.Button(label).Key("downloads-search").Disabled(v.busy).OnClick(start)
				}
				v.form(true)
			})
		})
		v.feedback()
		ui.Column().Key("queue").Style(s.Width(s.Fill), s.Gap(10)).Children(func() {
			ui.Row().Style(s.Width(s.Fill), s.Align(s.Center), s.Gap(8)).Children(func() {
				ui.Text(p.Text("queue")).Style(s.FontSize(16), s.FontWeight(600), s.Grow(1)).Role(ui.RoleHeading).Level(2)
				ui.Button(p.Text("refresh")).Key("downloads-refresh").Disabled(v.busy).OnClick(v.refresh)
			})
			ui.Show(func() bool { return v.readNotice.Get() == "" && len(v.tasks.Get()) > 0 }, v.filters)
			v.rows(true)
		})
	})
	v.watchTransfers()
}

// downloadCard groups related fields inside the available content width.
func downloadCard(key string) ui.Element {
	return ui.Column().Key(key).Style(s.Width(s.Fill), s.MinWidth(0), s.Gap(12), s.Padding(16), s.Radius(12), s.Background(s.Palette.Surface), s.BorderWidth(1), s.BorderColor(s.Palette.Border))
}

// form builds the editor once so a task update cannot replace the focused link field.
func (v *transferView) form(separate bool) {
	p := v.DownloadPanel
	ui.Column().Style(s.Width(s.Fill), s.Gap(7)).Children(func() {
		ui.Text(p.Text("destination")).Style(s.FontWeight(600), s.FontSize(13))
		ui.SelectNamed(v.selected, func() []string {
			var out []string
			for _, d := range v.targets.Get() {
				if !d.Guarded {
					out = append(out, targetKey(d))
				}
			}
			return out
		}, func(key string) string {
			for _, d := range v.targets.Get() {
				if targetKey(d) == key {
					return v.targetLabel(d)
				}
			}
			return p.Text("choose")
		}).Key("downloads-target").Label(p.Text("destination")).Style(s.Width(s.Fill))
		ui.Dynamic(func() {
			all := v.targets.Get()
			if len(all) == 0 && v.readNotice.Get() == "" {
				ui.Text(p.Text("noTarget")).Style(s.TextColor(s.Palette.TextMuted))
			}
			for _, d := range all {
				if d.Guarded {
					ui.Text(v.targetLabel(d) + " · " + p.Text("guarded")).Style(s.TextColor(s.Palette.TextMuted))
				}
			}
			if msg := v.unavailable.Get(); msg != "" {
				ui.Text(msg).Style(s.TextColor(s.Palette.TextMuted))
			}
		})
	})
	ui.Column().Style(s.Width(s.Fill), s.Gap(7)).Children(func() {
		if separate {
			ui.Text(p.Text("source")).Style(s.FontWeight(600), s.FontSize(13))
		}
		ui.TextInput(v.uri).Placeholder(p.Text("link")).OnSubmit(func() { v.submit(false) }).Key("downloads-uri").Label(p.Text("link")).Style(s.Width(s.Fill), s.MinWidth(0))
		directOnly := func() bool {
			return v.Center.Engine.Mobile && v.Center.Engine.NativeBinary == nil && strings.HasPrefix(v.selected.Get(), "/")
		}
		if v.Center.Engine.Mobile && v.Center.Engine.NativeBinary == nil {
			ui.Dynamic(func() {
				if directOnly() {
					ui.Text(p.Text("directOnly")).Style(s.TextColor(s.Palette.TextMuted))
				}
			})
		}
		ui.Row().Style(s.Gap(8), s.Width(s.Fill), s.Wrap(true), s.Align(s.Center), s.PaddingTop(5)).Children(func() {
			blocked := func() bool { return v.busy.Get() || len(v.targets.Get()) == 0 || v.selected.Get() == "" }
			ui.PrimaryButton(p.Text("add")).Key("downloads-add").Disabled(func() bool { return blocked() || strings.TrimSpace(v.uri.Get()) == "" }).OnClick(func() { v.submit(false) })
			ui.Button(p.Text("torrent")).Key("downloads-torrent").Disabled(func() bool { return v.busy.Get() || directOnly() || v.torrent.Get() != "" }).OnClick(v.pickTorrent)
		})
		ui.Show(func() bool { return v.torrent.Get() != "" }, func() {
			ui.Row().Style(s.Width(s.Fill), s.Gap(8), s.Wrap(true), s.Align(s.Center)).Children(func() {
				ui.Text(v.torrent).Style(s.Grow(1), s.MinWidth(0), s.SingleLine(true), s.Ellipsis("…"))
				ui.Button(p.Text("add") + " · .torrent").Key("downloads-file-add").Disabled(func() bool { return v.busy.Get() || directOnly() || v.selected.Get() == "" }).OnClick(func() { v.submit(true) })
				ui.Button(p.Text("cancel")).Key("downloads-file-remove").Disabled(v.busy).OnClick(func() { v.torrent.Set(""); v.torrentData = nil })
			})
		})
		if !separate {
			v.feedback()
		}
	})
}

// feedback presents only the current operation's localized outcome.
func (v *transferView) feedback() {
	ui.Dynamic(func() {
		if text := v.notice.Get(); text != "" {
			ui.Text(text).Key("downloads-notice").Style(s.FontSize(13), s.TextColor(s.Palette.TextMuted))
		}
	})
}

// transferGroup assigns every visible state to one queue filter.
func transferGroup(state string) string {
	switch state {
	case download.Completed, download.Cancelled:
		return "finished"
	case download.Queued, download.Running, download.Publishing, download.Seeding, download.Waiting, download.WaitingWiFi:
		return "active"
	default:
		return "attention"
	}
}

// filters keeps the buttons mounted when progress changes and counts each task once.
func (v *transferView) filters() {
	counts := ui.NewMemo(func() [4]int {
		var n [4]int
		for _, t := range v.tasks.Get() {
			n[0]++
			switch transferGroup(t.State) {
			case "active":
				n[1]++
			case "attention":
				n[2]++
			case "finished":
				n[3]++
			}
		}
		return n
	})
	ui.Row().Style(s.Width(s.Fill), s.Gap(6), s.Wrap(true)).Children(func() {
		for i, key := range []string{"all", "active", "attention", "finished"} {
			label := v.Text(key)
			active := func() bool { return v.filter.Get() == key }
			ui.ButtonBase().Key("filter-"+key).Label(label).Checked(active).Style(
				s.Align(s.Center), s.Gap(6), s.Padding(7, 11), s.Radius(16), s.NoShrink(true),
				s.Background(s.Palette.Surface), s.BorderWidth(1), s.BorderColor(s.Palette.Border),
				s.When(active, s.Background(s.Palette.Accent), s.TextColor(s.Palette.AccentText), s.BorderColor(s.Palette.Accent)),
				s.Hover(s.BorderColor(s.Palette.Accent)),
			).OnClick(func() { v.filter.Set(key) }).Children(func() {
				ui.Text(label).Style(s.FontSize(12.5), s.FontWeight(500), s.NoWrap(true))
				ui.Text(func() string { return strconv.Itoa(counts.Get()[i]) }).Style(s.FontSize(12), s.FontFeatures("tnum"))
			})
		}
	})
}

// rows limits the rendered tasks without changing the queue or the action targets.
func (v *transferView) rows(separate bool) {
	ui.Dynamic(func() {
		if key := v.readNotice.Get(); key != "" {
			ui.Text(v.Text(key)).Style(s.TextColor(s.Palette.TextMuted))
			return
		}
		rows, filter := v.tasks.Get(), v.filter.Get()
		if v.focus.RequestID != "" && filter == "all" {
			if i := slices.IndexFunc(rows, v.focused); i > 0 {
				rows = slices.Clone(rows)
				item := rows[i]
				copy(rows[1:], rows[:i])
				rows[0] = item
			}
		}
		visible := false
		for _, row := range rows {
			if filter == "all" || transferGroup(row.State) == filter {
				v.task(row)
				visible = true
			}
		}
		if visible {
			return
		}
		key := "empty"
		if filter != "all" {
			key = "noMatches"
		}
		if !separate {
			ui.Text(v.Text(key)).Style(s.TextColor(s.Palette.TextMuted))
			return
		}
		downloadCard("empty-queue").Style(s.Align(s.Center), s.Padding(30, 16), s.Gap(6)).Children(func() {
			ui.Text(v.Text(key)).Style(s.FontWeight(600))
			if filter == "all" {
				ui.Text(v.Text("emptyHint")).Style(s.FontSize(13), s.TextColor(s.Palette.TextMuted), s.TextAlign(s.Center))
			}
		})
	})
}

// watchTransfers refreshes when the foreground queue becomes idle, including after a remount.
func (v *transferView) watchTransfers() {
	ui.Watch(func() bool { return v.window.WindowActive().Get() && !v.busy.Get() }, func(active, _ bool) {
		if active {
			v.refresh()
			return
		}
		v.refreshID++
		if v.cancelRefresh != nil {
			v.cancelRefresh()
		}
		if v.timer != nil {
			v.timer()
			v.timer = nil
		}
	})
}

// targetKey keeps identically named destinations on different peers distinct.
func targetKey(d download.Destination) string { return d.Peer + "/" + d.LibraryID }

// targetLabel displays names and reachability, never IDs, addresses or paths.
func (v *transferView) targetLabel(d download.Destination) string {
	name := d.Device
	if d.Peer == "" {
		name = v.Text("localDevice")
	}
	label := name + " · " + d.Name
	if d.Offline {
		label += " · " + v.Text("offline")
	}
	return label
}

// refresh rejects stale responses and never replaces an explicit choice with a different device.
func (v *transferView) refresh() {
	if v.ctx.Err() != nil || !ui.Untrack(v.window.WindowActive().Get) {
		return
	}
	if v.timer != nil {
		v.timer()
		v.timer = nil
	}
	if v.cancelRefresh != nil {
		v.cancelRefresh()
	}
	ctx, stop := context.WithCancel(v.ctx)
	v.cancelRefresh = stop
	if v.readNotice.Peek() != "" {
		v.readNotice.Set("working")
	}
	v.refreshID++
	id := v.refreshID
	go func() {
		snap, err := v.Center.Snapshot(ctx)
		if ctx.Err() != nil {
			return
		}
		v.window.Post(func() {
			if v.ctx.Err() != nil || id != v.refreshID {
				return
			}
			if err != nil {
				v.readNotice.Set("failed")
				v.targets.Set(nil)
				v.tasks.Set(nil)
				v.unavailable.Set("")
				return
			}
			v.readNotice.Set("")
			prev := v.selected.Peek()
			v.targets.Set(snap.Targets)
			v.tasks.Set(snap.Tasks)
			if len(snap.Tasks) == 0 && v.filter.Peek() != "all" {
				v.filter.Set("all")
			}
			if !v.chosenVisibility && !v.HasSource() {
				v.compose.Set(len(snap.Tasks) == 0)
				v.chosenVisibility = true
			}
			if prev == "" && !v.defaultChosen {
				if d, ok := download.DefaultTarget(snap.Targets); ok {
					v.selected.Set(targetKey(d))
					v.defaultChosen = true
				}
			} else if prev != "" && !slices.ContainsFunc(snap.Targets, func(d download.Destination) bool { return targetKey(d) == prev && !d.Guarded }) {
				v.defaultChosen = true
				v.selected.Set("")
				v.compose.Set(true)
				v.notice.Set(v.Text("choose"))
			}
			unavailable := ""
			if len(snap.Unavailable) > 0 {
				unavailable = v.Text("offline") + " · " + strings.Join(snap.Unavailable, ", ")
			}
			v.unavailable.Set(unavailable)
			for _, t := range snap.Tasks {
				switch t.State {
				case download.Running, download.Queued, download.Seeding, download.Publishing, download.WaitingWiFi, download.Waiting, download.Confirming:
					v.timer = v.window.After(2*time.Second, func() {
						if ui.Untrack(v.window.WindowActive().Get) {
							v.refresh()
						}
					})
					return
				}
			}
		})
	}()
}

// perform runs actions off the UI thread and reports the outcome to the initiating window's draft.
func (v *transferView) perform(work func(context.Context) error, success func()) {
	if v.busy.Peek() {
		return
	}
	v.busy.Set(true)
	v.notice.Set(v.Text("working"))
	go func() {
		err := work(v.Lifetime)
		if v.Lifetime.Err() != nil {
			return
		}
		v.window.Post(func() {
			// A host may have remounted the same draft while this action ran.
			if v.Lifetime.Err() != nil {
				return
			}
			v.busy.Set(false)
			key := "done"
			switch {
			case err == nil:
				if success != nil {
					success()
				}
			case errors.Is(err, context.Canceled):
				v.notice.Set("")
				return
			case errors.Is(err, download.ErrGuarded):
				key = "guarded"
			case errors.Is(err, download.ErrForbidden):
				key = "denied"
			case errors.Is(err, download.ErrInvalid):
				key = "invalid"
			case errors.Is(err, download.ErrEngine):
				key = "engine"
				if v.Center.Engine.Mobile && v.Center.Engine.NativeBinary == nil {
					key = "directOnly"
				}
			case errors.Is(err, download.ErrOffline):
				key = "offline"
			case errors.Is(err, download.ErrConflict):
				key = "conflict"
			case errors.Is(err, download.ErrStorage):
				key = "storage"
				if v.Center.Engine.Mobile {
					key = "archiveHint"
				}
			default:
				key = "failed"
			}
			v.notice.Set(v.Text(key))
		})
	}()
}

// pickTorrent reads only a bounded draft. The user must still choose a destination and submit.
func (v *transferView) pickTorrent() {
	title := v.Text("torrent")
	var data []byte
	v.perform(func(ctx context.Context) error {
		files, e := mygo.Dialog.Open(mygo.OpenDialogOptions{Parent: v.Window, Title: title, Filters: []mygo.FileFilter{{Name: title, Extensions: []string{"torrent"}}}})
		if e != nil {
			return e
		}
		if len(files) == 0 || ctx.Err() != nil {
			return context.Canceled
		}
		f, e := os.Open(files[0])
		if e != nil {
			return e
		}
		defer f.Close()
		data, e = io.ReadAll(io.LimitReader(f, (4<<20)+1))
		if e != nil {
			return e
		}
		if len(data) == 0 || len(data) > 4<<20 {
			return download.ErrInvalid
		}
		return nil
	}, func() {
		v.torrentData = data
		v.torrent.Set(".torrent · " + strconv.Itoa(len(data)) + " B")
		v.chosenVisibility = true
		v.compose.Set(true)
	})
}

// submit dispatches only the approved draft and leaves the other kind intact.
func (v *transferView) submit(torrent bool) {
	if v.busy.Peek() {
		return
	}
	selected := v.selected.Peek()
	all := v.targets.Peek()
	idx := slices.IndexFunc(all, func(t download.Destination) bool { return targetKey(t) == selected && !t.Guarded })
	if idx < 0 {
		return
	}
	d := all[idx]
	uri := v.uri.Peek()
	if d.Peer == "" && v.Center.Engine.Mobile && v.Center.Engine.NativeBinary == nil && (torrent || strings.HasPrefix(strings.ToLower(strings.TrimSpace(uri)), "magnet:")) {
		v.notice.Set(v.Text("directOnly"))
		return
	}
	if !torrent && strings.TrimSpace(uri) == "" {
		return
	}
	data := v.torrentData
	v.perform(func(ctx context.Context) error {
		r := download.Request{LibraryID: d.LibraryID, RequestID: download.NewID()}
		if torrent {
			r.Torrent = data
		} else {
			r.URI = strings.TrimSpace(uri)
		}
		_, e := v.Center.Queue.Dispatch(ctx, d.Peer, r)
		return e
	}, func() {
		v.filter.Set("all")
		if !torrent && v.uri.Peek() == uri {
			v.uri.Set("")
		}
		if torrent {
			v.torrentData = nil
			v.torrent.Set("")
		}
		if !v.HasSource() {
			v.compose.Set(false)
			v.chosenVisibility = true
		}
	})
}

// focused matches by request across the transition from outbox to accepted task.
func (v *transferView) focused(t download.Item) bool {
	return v.focus.RequestID != "" && v.focus.RequestID == t.RequestID && v.focus.Peer == t.Peer && v.focus.LibraryID == t.LibraryID
}

// task presents scoped actions for the current transition, including the safe local fallback.
func (v *transferView) task(t download.Item) {
	card := ui.Column().Key("transfer-"+t.Peer+"-"+t.ID).Style(s.Width(s.Fill), s.Gap(9), s.Padding(14, 16), s.Radius(12), s.BorderWidth(1), s.BorderColor(s.Palette.Border))
	if v.focused(t) {
		card.Style(s.BorderColor(s.Palette.Accent), s.BorderWidth(2))
	}
	card.Children(func() {
		device := t.Device
		if t.Peer == "" {
			device = v.Text("localDevice")
		}
		ui.Row().Style(s.Width(s.Fill), s.Gap(10), s.Align(s.Center), s.Wrap(true)).Children(func() {
			ui.Text(device+" · "+t.Library).Style(s.Grow(1), s.MinWidth(100), s.FontWeight(600), s.SingleLine(true), s.Ellipsis("…"))
			tone := s.Palette.Accent
			switch transferGroup(t.State) {
			case "finished":
				tone = s.Palette.TextMuted
			case "attention":
				tone = s.Palette.Warning
			}
			ui.Row().Style(s.Align(s.Center), s.Gap(6), s.NoShrink(true)).Children(func() {
				ui.Box().Style(s.Width(7), s.Height(7), s.Radius(4), s.Background(tone))
				ui.Text(v.Text(t.State)).Style(s.FontSize(13), s.TextColor(s.Palette.TextMuted))
			})
		})
		if t.Reason != "" {
			ui.Text(v.Text(t.Reason)).Style(s.FontSize(13), s.TextColor(s.Palette.TextMuted))
		}
		if t.Total > 0 {
			frac := min(1, max(0, float64(t.Done)/float64(t.Total)))
			ui.ProgressBar(frac).Style(s.Width(s.Fill))
			ui.Textf("%.1f%% · %.1f / %.1f MiB", frac*100, float64(t.Done)/(1<<20), float64(t.Total)/(1<<20)).Style(s.FontSize(12), s.FontFeatures("tnum"), s.TextColor(s.Palette.TextMuted))
		}
		var actions []string
		switch t.State {
		case download.Waiting:
			actions = []string{"local", "retry", "cancel"}
		case download.Confirming:
			actions = []string{"retry"}
		case download.Queued, download.Running, download.WaitingWiFi:
			actions = []string{"pause", "cancel"}
		case download.Paused:
			actions = []string{"resume", "cancel"}
		case download.Failed, download.ImportFailed:
			actions = []string{"retry", "cancel"}
		case download.Completed, download.Cancelled:
			actions = []string{"delete"}
		case download.Seeding:
			actions = []string{"cancel"}
		}
		ui.Row().Style(s.Gap(8), s.Width(s.Fill), s.Wrap(true)).Children(func() {
			if t.Indexed && t.Peer == "" && (t.State == download.Completed || t.State == download.Seeding) {
				if v.Open != nil {
					ui.Button(v.Text("open")).Key("action-open").Disabled(v.busy).OnClick(func() { v.Open(t.ID) })
				}
				if archive := v.Center.Archive; archive != nil {
					ui.Button(v.Text("export")).Key("action-export").Disabled(v.busy).OnClick(func() { v.perform(func(ctx context.Context) error { return archive(ctx, t.ID) }, nil) })
				}
			}
			for _, action := range actions {
				label := v.Text(action)
				if action == "cancel" && t.State == download.Seeding {
					label = v.Text("stopSeed")
				}
				ui.Button(label).Key("action-" + action).Disabled(v.busy).OnClick(func() {
					lib := ""
					if action == "local" {
						var local []download.Destination
						for _, d := range v.targets.Peek() {
							if d.Peer == "" && !d.Guarded {
								local = append(local, d)
								if targetKey(d) == v.selected.Peek() {
									lib = d.LibraryID
								}
							}
						}
						if len(local) == 1 {
							lib = local[0].LibraryID
						}
						if lib == "" {
							v.compose.Set(true)
							v.notice.Set(v.Text("chooseLocal"))
							return
						}
					}
					v.perform(func(ctx context.Context) error { return v.Center.Control(ctx, t, action, lib) }, nil)
				})
			}
		})
	})
}

// Preferences mounts the device editor without starting a queue refresh or reading any credentials.
func (p DownloadPanel) Preferences() {
	if v := p.mount(nil); v != nil {
		v.settings(true)
	}
}

// settings keeps the credential in a masked, short-lived field. Blank preserves the stored credential.
func (v *transferView) settings(separate bool) {
	init := v.Center.Settings()
	custom, endpoint, secret := ui.NewSignal(init.CustomPath), ui.NewSignal(init.ExternalRPC), ui.NewSignal("")
	wifi := ui.NewSignal(init.MobileWifiOnly)
	seed := ui.NewSignal(strconv.Itoa(init.Seed))
	count := ui.NewSignal(strconv.Itoa(init.Concurrency))
	maxPeers := ui.NewSignal(strconv.Itoa(init.BTMaxPeers))
	down, up := ui.NewSignal(strconv.FormatInt(init.DownloadBPS, 10)), ui.NewSignal(strconv.FormatInt(init.UploadBPS, 10))
	input := func(key string, value *ui.Signal[string]) {
		label := v.Text(key)
		ui.Column().Style(s.Width(s.Fill), s.MinWidth(0), s.Gap(5)).Children(func() {
			ui.Text(label).Style(s.FontSize(13))
			ui.TextInput(value).Key("transfer-"+key).Label(label).Style(s.Width(s.Fill), s.MinWidth(0))
		})
	}
	group := func(key string, body func()) {
		if !separate {
			body()
			return
		}
		rows := forms.Rows{}
		rows.Section(key, v.Text(key), nil, func(r *forms.Rows) {
			ui.Column().Style(s.Width(s.Fill), s.MinWidth(0), s.Padding(12, 16), s.Gap(12)).Children(body)
		})
	}
	ui.Column().Key("download-preferences").Style(s.Width(s.Fill), s.Gap(14)).Children(func() {
		group("limits", func() {
			if v.Center.Engine.Mobile {
				ui.Checkbox(wifi, v.Text("wifiOnly"))
			}
			ui.Column().Style(s.Width(s.Fill), s.Gap(5)).Children(func() {
				ui.Text(v.Text("concurrency")).Style(s.FontWeight(500))
				ui.Select(count, []string{"1", "2", "3", "4", "5", "6", "7", "8"}).Label(v.Text("concurrency")).Style(s.Width(s.Fill), s.MaxWidth(224))
			})
			ui.Box().Style(s.Width(s.Fill), s.Columns(s.RepeatAutoFill(s.Fr(1).Min(220))), s.Gap(12)).Children(func() {
				input("downloadLimit", down)
				input("uploadLimit", up)
			})
		})
		if v.Center.Engine.Mobile {
			if choose := v.Center.ChooseTree; choose != nil {
				group("storageSettings", func() {
					ui.Text(v.Text("archiveHint")).Style(s.TextColor(s.Palette.TextMuted))
					ui.Button(v.Text("archive")).Disabled(v.busy).OnClick(func() {
						v.perform(func(ctx context.Context) error {
							ok, e := choose(ctx)
							if e == nil && !ok {
								return context.Canceled
							}
							return e
						}, nil)
					})
				})
			}
		} else {
			group("engineSettings", func() {
				ui.Row().Style(s.Gap(8), s.Wrap(true), s.Width(s.Fill)).Children(func() {
					ui.Button(v.Text("install")).Disabled(v.busy).OnClick(func() { v.perform(v.Center.Install, nil) })
					ui.Button(v.Text("remove")).Disabled(v.busy).OnClick(func() { v.perform(func(context.Context) error { return v.Center.Remove() }, nil) })
				})
				input("custom", custom)
			})
			group("rpcSettings", func() {
				input("rpc", endpoint)
				ui.Text(v.Text("remoteHint")).Style(s.FontSize(12), s.TextColor(s.Palette.TextMuted))
				ui.TextInput(secret).Password(true).Placeholder(v.Text("secret")).Label(v.Text("secret")).Style(s.Width(s.Fill))
			})
		}
		if !separate || !v.Center.Engine.Mobile || v.Center.Engine.NativeBinary != nil {
			group("peerSettings", func() {
				input("maxPeers", maxPeers)
				ui.Text(v.Text("seed"))
				ui.SelectNamed(seed, []string{"0", "1", "2", "3"}, func(s string) string { return v.Text("seed" + s) }).Label(v.Text("seed")).Style(s.Width(s.Fill))
				ui.Button(v.Text("updateTrackers")).Disabled(v.busy).OnClick(func() { v.perform(v.Center.UpdateTrackers, nil) })
			})
		}
		ui.Row().Style(s.Gap(10), s.Wrap(true), s.Width(s.Fill), s.Align(s.Center)).Children(func() {
			ui.PrimaryButton(v.Text("save")).Key("transfer-save").Disabled(v.busy).OnClick(func() {
				next := v.Center.Settings()
				next.CustomPath, next.ExternalRPC = strings.TrimSpace(custom.Peek()), strings.TrimSpace(endpoint.Peek())
				next.MobileWifiOnly = wifi.Peek()
				next.Seed, _ = strconv.Atoi(seed.Peek())
				next.Concurrency, _ = strconv.Atoi(count.Peek())
				next.BTMaxPeers, _ = strconv.Atoi(maxPeers.Peek())
				var e1, e2 error
				next.DownloadBPS, e1 = strconv.ParseInt(strings.TrimSpace(down.Peek()), 10, 64)
				next.UploadBPS, e2 = strconv.ParseInt(strings.TrimSpace(up.Peek()), 10, 64)
				if e1 != nil || e2 != nil || next.Validate() != nil {
					v.notice.Set(v.Text("invalid"))
					return
				}
				key := secret.Peek()
				secret.Set("")
				v.perform(func(ctx context.Context) error { return v.Center.Save(ctx, next, key) }, func() { v.advanced.Set(false) })
			})
			if separate {
				v.feedback()
			}
		})
	})
}
