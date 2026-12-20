package mediagui

import (
	"context"
	"errors"
	"fmt"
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
)

// DownloadPanel is a window-local native view. The host supplies its language and app lifetime.
type DownloadPanel struct {
	Center   *download.Center
	Text     func(string) string
	Window   *mygo.Window
	Lifetime context.Context
	Open     func(task string)
}

// transferView keeps edits independent of refreshes and owns timers until the view unmounts.
type transferView struct {
	DownloadPanel
	ctx                                context.Context
	window                             *ui.Context
	targets                            *ui.Signal[[]download.Destination]
	tasks                              *ui.Signal[[]download.Item]
	selected, uri, notice, unavailable *ui.Signal[string]
	busy, advanced                     *ui.Signal[bool]
	refreshID                          uint64
	cancelRefresh                      context.CancelFunc
	timer                              func()
	defaultChosen                      bool
}

// View mounts the controls inside a host-provided scrolling region, on desktop or mobile.
func (p DownloadPanel) View() {
	if p.Center == nil || p.Text == nil {
		return
	}
	if p.Lifetime == nil {
		p.Lifetime = context.Background()
	}
	ctx, cancel := context.WithCancel(p.Lifetime)
	v := &transferView{DownloadPanel: p, ctx: ctx, window: ui.Current(), targets: ui.NewSignalFunc([]download.Destination{}, slices.Equal[[]download.Destination]), tasks: ui.NewSignalFunc([]download.Item{}, slices.Equal[[]download.Item]), selected: ui.NewSignal(""), uri: ui.NewSignal(""), notice: ui.NewSignal(""), unavailable: ui.NewSignal(""), busy: ui.NewSignal(false), advanced: ui.NewSignal(false)}
	ui.OnCleanup(func() {
		cancel()
		if v.timer != nil {
			v.timer()
		}
	})
	ui.Column().Key("downloads").Style(s.Width(s.Fill), s.Gap(12), s.Padding(16), s.Radius(16), s.Background(s.Palette.Surface), s.BorderWidth(1), s.BorderColor(s.Palette.Border)).Children(func() {
		ui.Row().Style(s.Width(s.Fill), s.Align(s.Center), s.Gap(8), s.Wrap(true)).Children(func() {
			ui.Text(p.Text("title")).Style(s.FontSize(17), s.FontWeight(600), s.Grow(1))
			ui.Button(p.Text("refresh")).Key("downloads-refresh").Disabled(v.busy).OnClick(v.refresh)
			ui.Button(p.Text("settings")).Key("downloads-settings").OnClick(func() { v.advanced.Set(!v.advanced.Peek()) })
		})
		ui.Dynamic(func() {
			if v.advanced.Get() {
				v.settings()
			}
		})
		ui.Text(p.Text("destination")).Style(s.FontWeight(600))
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
			if len(all) == 0 {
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
		ui.TextInput(v.uri).Placeholder(p.Text("link")).OnSubmit(func() { v.submit(false) }).Key("downloads-uri").Label(p.Text("link")).Style(s.Width(s.Fill))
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
		ui.Row().Style(s.Gap(10), s.Width(s.Fill), s.Wrap(true)).Children(func() {
			ui.Button(p.Text("add")).Key("downloads-add").Disabled(func() bool { return v.busy.Get() || v.selected.Get() == "" || strings.TrimSpace(v.uri.Get()) == "" }).OnClick(func() { v.submit(false) })
			ui.Button(p.Text("torrent")).Key("downloads-torrent").Disabled(func() bool { return v.busy.Get() || v.selected.Get() == "" || directOnly() }).OnClick(func() { v.submit(true) })
		})
		ui.Dynamic(func() {
			if text := v.notice.Get(); text != "" {
				ui.Text(text).Key("downloads-notice")
			}
		})
		ui.Dynamic(func() {
			rows := v.tasks.Get()
			if len(rows) == 0 {
				ui.Text(p.Text("empty")).Style(s.TextColor(s.Palette.TextMuted))
				return
			}
			for _, row := range rows {
				v.task(row)
			}
		})
	})
	ui.Watch(v.window.WindowActive().Get, func(active, _ bool) {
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
				v.notice.Set(v.Text("failed"))
				return
			}
			prev := v.selected.Peek()
			v.targets.Set(snap.Targets)
			v.tasks.Set(snap.Tasks)
			if prev == "" && !v.defaultChosen {
				if d, ok := download.DefaultTarget(snap.Targets); ok {
					v.selected.Set(targetKey(d))
					v.defaultChosen = true
				}
			} else if prev != "" && !slices.ContainsFunc(snap.Targets, func(d download.Destination) bool { return targetKey(d) == prev && !d.Guarded }) {
				v.defaultChosen = true
				v.selected.Set("")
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

// perform runs UI actions off the main thread, returning only localized outcomes to this mount.
func (v *transferView) perform(work func(context.Context) error, success func()) {
	if v.busy.Peek() {
		return
	}
	v.busy.Set(true)
	v.notice.Set(v.Text("working"))
	go func() {
		err := work(v.Lifetime)
		if v.ctx.Err() != nil {
			return
		}
		v.window.Post(func() {
			if v.ctx.Err() != nil {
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
			v.refresh()
		})
	}()
}

// submit takes a fresh snapshot before opening a native picker or sending a request.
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
	title := v.Text("torrent")
	v.perform(func(ctx context.Context) error {
		r := download.Request{LibraryID: d.LibraryID, RequestID: download.NewID()}
		if torrent {
			files, e := mygo.Dialog.Open(mygo.OpenDialogOptions{Parent: v.Window, Title: title, Filters: []mygo.FileFilter{{Name: title, Extensions: []string{"torrent"}}}})
			if e != nil {
				return e
			}
			if len(files) == 0 {
				return context.Canceled
			}
			f, e := os.Open(files[0])
			if e != nil {
				return e
			}
			defer f.Close()
			r.Torrent, e = io.ReadAll(io.LimitReader(f, (4<<20)+1))
			if e != nil {
				return e
			}
		} else {
			r.URI = strings.TrimSpace(uri)
		}
		_, e := v.Center.Queue.Dispatch(ctx, d.Peer, r)
		return e
	}, func() {
		if !torrent && v.uri.Peek() == uri {
			v.uri.Set("")
		}
	})
}

// task presents scoped actions for the current transition, including the safe local fallback.
func (v *transferView) task(t download.Item) {
	ui.Column().Key("transfer-"+t.Peer+"-"+t.ID).Style(s.Width(s.Fill), s.Gap(6), s.Padding(10), s.Radius(10), s.BorderWidth(1), s.BorderColor(s.Palette.Border)).Children(func() {
		device := t.Device
		if t.Peer == "" {
			device = v.Text("localDevice")
		}
		ui.Text(device+" · "+t.Library).Style(s.FontWeight(600), s.SingleLine(true), s.Ellipsis("…"))
		label := v.Text(t.State)
		if t.Reason != "" {
			label += " · " + v.Text(t.Reason)
		}
		if t.Total > 0 {
			frac := min(1, max(0, float64(t.Done)/float64(t.Total)))
			label += fmt.Sprintf(" · %.1f%% · %.1f / %.1f MiB", frac*100, float64(t.Done)/(1<<20), float64(t.Total)/(1<<20))
			ui.ProgressBar(frac).Style(s.Width(s.Fill))
		}
		ui.Text(label).Style(s.TextColor(s.Palette.TextMuted))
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

// settings keeps the credential in a masked, short-lived field. Blank preserves the stored credential.
func (v *transferView) settings() {
	init := v.Center.Settings()
	custom, endpoint, secret := ui.NewSignal(init.CustomPath), ui.NewSignal(init.ExternalRPC), ui.NewSignal("")
	wifi := ui.NewSignal(init.MobileWifiOnly)
	seed := ui.NewSignal(strconv.Itoa(init.Seed))
	count := ui.NewSignal(strconv.Itoa(init.Concurrency))
	maxPeers := ui.NewSignal(strconv.Itoa(init.BTMaxPeers))
	down, up := ui.NewSignal(strconv.FormatInt(init.DownloadBPS, 10)), ui.NewSignal(strconv.FormatInt(init.UploadBPS, 10))
	input := func(key string, value *ui.Signal[string]) {
		label := v.Text(key)
		ui.Text(label)
		ui.TextInput(value).Placeholder(label).Key("transfer-" + key).Label(label).Style(s.Width(s.Fill))
	}
	ui.Column().Style(s.Width(s.Fill), s.Gap(8)).Children(func() {
		if v.Center.Engine.Mobile {
			ui.Checkbox(wifi, v.Text("wifiOnly"))
			if choose := v.Center.ChooseTree; choose != nil {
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
			}
		} else {
			ui.Row().Style(s.Gap(8), s.Wrap(true), s.Width(s.Fill)).Children(func() {
				ui.Button(v.Text("install")).Disabled(v.busy).OnClick(func() { v.perform(v.Center.Install, nil) })
				ui.Button(v.Text("remove")).Disabled(v.busy).OnClick(func() { v.perform(func(context.Context) error { return v.Center.Remove() }, nil) })
			})
			input("custom", custom)
			input("rpc", endpoint)
			ui.Text(v.Text("remoteHint")).Style(s.TextColor(s.Palette.TextMuted))
			ui.TextInput(secret).Password(true).Placeholder(v.Text("secret")).Label(v.Text("secret")).Style(s.Width(s.Fill))
		}
		ui.Text(v.Text("concurrency"))
		ui.Select(count, []string{"1", "2", "3", "4", "5", "6", "7", "8"}).Label(v.Text("concurrency"))
		input("downloadLimit", down)
		input("uploadLimit", up)
		input("maxPeers", maxPeers)
		ui.Text(v.Text("seed"))
		ui.SelectNamed(seed, []string{"0", "1", "2", "3"}, func(s string) string { return v.Text("seed" + s) }).Label(v.Text("seed"))
		ui.Row().Style(s.Gap(8), s.Wrap(true), s.Width(s.Fill)).Children(func() {
			ui.Button(v.Text("updateTrackers")).Disabled(v.busy).OnClick(func() { v.perform(v.Center.UpdateTrackers, nil) })
			ui.Button(v.Text("save")).Key("transfer-save").Disabled(v.busy).OnClick(func() {
				next := v.Center.Settings()
				next.CustomPath, next.ExternalRPC = strings.TrimSpace(custom.Peek()), strings.TrimSpace(endpoint.Peek())
				next.MobileWifiOnly = wifi.Peek()
				next.Seed, _ = strconv.Atoi(seed.Peek())
				next.Concurrency, _ = strconv.Atoi(count.Peek())
				next.BTMaxPeers, _ = strconv.Atoi(maxPeers.Peek())
				var e1, e2 error
				next.DownloadBPS, e1 = strconv.ParseInt(down.Peek(), 10, 64)
				next.UploadBPS, e2 = strconv.ParseInt(up.Peek(), 10, 64)
				if e1 != nil || e2 != nil || next.Validate() != nil {
					v.notice.Set(v.Text("invalid"))
					return
				}
				key := secret.Peek()
				secret.Set("")
				v.perform(func(ctx context.Context) error { return v.Center.Save(ctx, next, key) }, func() { v.advanced.Set(false) })
			})
		})
	})
}
