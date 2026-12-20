// Package mediagui draws media workflow components using host-supplied colors, text and actions.
package mediagui

import (
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/YuanZhe-99/MyGo-UI/reactive"
	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"
	"strings"
)

// TaskGroups preserves input ordering within each task center section.
type TaskGroups struct{ Running, Paused, Attention, Finished []storage.TaskRecord }

// GroupTasks partitions a refresh snapshot for the task filters and bulk actions.
func GroupTasks(tasks []storage.TaskRecord) TaskGroups {
	var running, paused, attention, finished []storage.TaskRecord
	for _, t := range tasks {
		switch strings.ToLower(strings.TrimSpace(t.Status)) {
		case "running":
			running = append(running, t)
		case "paused":
			paused = append(paused, t)
		case "needs_attention", "failed", "error", "warning":
			attention = append(attention, t)
		default:
			finished = append(finished, t)
		}
	}
	return TaskGroups{running, paused, attention, finished}
}

// TaskColors supplies the host's appearance tokens for progress and log surfaces.
type TaskColors struct{ Text, Muted, Pane, Border, Accent, Tint, TintBorder, Track s.Color }

// TaskLog draws a height-limited, redacted disclosure with per-window scroll retention.
func TaskLog(scrolls reactive.ScrollRegistry, p TaskColors, tid, rawLog string, maxH float32) {
	redacted := strings.TrimSpace(storage.RedactLog(rawLog))
	if redacted == "" {
		return
	}
	key := "task-log-scroll-" + tid
	scrolls.Track(ui.ScrollView().Key(key), key).Style(
		s.Width(s.Fill), s.MaxHeight(maxH), s.Radius(8),
		s.Background(p.Pane), s.BorderWidth(1), s.BorderColor(p.Border),
		s.Padding(8, 10),
	).Children(func() {
		ui.Text(redacted).Style(s.Width(s.Fill), s.FontSize(11.5), s.TextColor(p.Muted))
	})
}

// ProgressBar renders an inline scan or import with optional meter, count and actions.
// Inputs: a negative percentage displays indeterminate progress until the total is known.
func ProgressBar(p TaskColors, key, title, subtitle, countText string, pct float64, actions func()) {
	ui.Row().Key(key).Style(
		s.Width(s.Fill), s.Padding(10, 14), s.Gap(12), s.Align(s.Center),
		s.Radius(12), s.Background(p.Tint), s.BorderWidth(1), s.BorderColor(p.TintBorder),
	).Children(func() {
		ui.Spinner().Style(s.Width(15), s.Height(15), s.TextColor(p.Accent), s.NoShrink(true))
		ui.Column().Style(s.Grow(1), s.MinWidth(0), s.Gap(1)).Children(func() {
			ui.Text(title).Style(
				s.FontSize(12.5), s.FontWeight(600), s.TextColor(p.Text),
				s.SingleLine(true), s.Ellipsis("…"),
			)
			if subtitle != "" {
				ui.Text(subtitle).Style(
					s.FontSize(12), s.TextColor(p.Muted),
					s.SingleLine(true), s.Ellipsis("…"),
				)
			}
		})
		if pct >= 0 {
			clamped := max(0, min(100, pct))
			ui.Meter(clamped, 0, 100, &ui.MeterLevels{NormalColor: p.Accent}).Label(title).Style(
				s.Width(160), s.Height(5), s.Radius(3), s.Background(p.Track), s.NoShrink(true),
			)
		}
		if countText != "" {
			ui.Text(countText).Style(
				s.FontSize(12), s.FontWeight(600), s.FontFeatures("tnum"),
				s.TextColor(p.Text), s.NoWrap(true), s.NoShrink(true),
			)
		}
		if actions != nil {
			actions()
		}
	})
}
