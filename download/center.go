package download

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"
)

// Device is a paired peer's public label and routing identity. It contains no transport credentials.
type Device struct{ ID, Name, Platform string }

// Item attaches a display label and the appropriate action scope to a redacted task.
type Item struct {
	Task
	Device  string `json:"device"`
	Library string `json:"library"`
	Peer    string `json:"peer,omitempty"`
	Pending bool   `json:"pending,omitempty"`
	Indexed bool   `json:"indexed,omitempty"`
}

// Snapshot is read-only after publication on the UI thread.
type Snapshot struct {
	Targets     []Destination
	Tasks       []Item
	Unavailable []string
}

// Center connects a device's scheduler and durable queue to the host UI and API.
// Notes: configure device and credential callbacks before first use.
type Center struct {
	Queue      *Queue
	Engine     *Engine
	Devices    func(context.Context) ([]Device, error)
	Indexed    func(context.Context) (map[string]bool, error)
	SaveSecret func(endpoint, secret string) error
	ChooseTree func(context.Context) (bool, error)
	Archive    func(context.Context, string) error
	mu         sync.RWMutex
	settings   Settings
	reviewMu   sync.Mutex
	magnetKeys map[requestScope]string
}

// NewCenter reads small local preferences. Malformed values never enable an external server.
func NewCenter(q *Queue, engine *Engine) *Center {
	c := &Center{Queue: q, Engine: engine, settings: Defaults()}
	path := filepath.Join(q.host.StateDir, "downloads.json")
	if fi, e := os.Lstat(path); e == nil && fi.Mode().IsRegular() && fi.Size() < 1<<20 {
		if b, e := os.ReadFile(path); e == nil {
			s := Defaults()
			if json.Unmarshal(b, &s) == nil && s.Validate() == nil {
				c.settings = s
			}
		}
	}
	engine.Preferences = c.Settings
	return c
}

// Settings snapshots the current preferences without exposing a shared slice to editors.
func (c *Center) Settings() Settings {
	c.mu.RLock()
	defer c.mu.RUnlock()
	s := c.settings
	s.Trackers = slices.Clone(s.Trackers)
	return s
}

// Save writes the secret only to the endpoint-specific OS credential slot. Empty input retains it.
func (c *Center) Save(ctx context.Context, s Settings, secret string) error {
	if e := s.Validate(); e != nil {
		return e
	}
	if s.ExternalRPC != "" {
		if c.Engine.Mobile || c.Engine.Secret == nil {
			return ErrEngine
		}
		if secret != "" {
			if c.SaveSecret == nil || c.SaveSecret(s.ExternalRPC, secret) != nil {
				return ErrEngine
			}
		}
		if value, e := c.Engine.Secret(s.ExternalRPC); e != nil || value == "" {
			return ErrEngine
		}
	}
	if e := c.persist(s); e != nil {
		return e
	}
	c.Queue.Wake()
	return c.Engine.ApplyLimits(ctx)
}

// persist commits a complete settings file before switching the running engine's configuration.
func (c *Center) persist(s Settings) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	s.Trackers = slices.Clone(s.Trackers)
	b, e := json.MarshalIndent(s, "", "  ")
	if e != nil || len(b) >= 1<<20 {
		return ErrInvalid
	}
	dir := c.Queue.host.StateDir
	f, e := os.CreateTemp(dir, ".prefs-*")
	if e != nil {
		return ErrStorage
	}
	defer os.Remove(f.Name())
	_, e = f.Write(b)
	if errors.Join(e, f.Sync(), f.Close()) != nil || os.Rename(f.Name(), filepath.Join(dir, "downloads.json")) != nil {
		return ErrStorage
	}
	c.settings = s
	return nil
}

// UpdateTrackers replaces the public list only after a successful fetch. Active bridges read it on announce.
func (c *Center) UpdateTrackers(ctx context.Context) error {
	tr, e := RefreshTrackers(ctx)
	if e != nil {
		return e
	}
	s := c.Settings()
	s.Trackers = tr
	return c.persist(s)
}

// Install adds the private binary, leaving a custom path and any running engine untouched.
func (c *Center) Install(ctx context.Context) error {
	_, e := Install(ctx, c.Queue.host.StateDir)
	return e
}

// Remove uninstalls only the idle app-private binary.
func (c *Center) Remove() error {
	c.Engine.mu.Lock()
	defer c.Engine.mu.Unlock()
	if c.Engine.users > 0 {
		return ErrConflict
	}
	return RemovePrivate(c.Queue.host.StateDir)
}

// Control routes a user action to the selected device or the still-local outbox.
func (c *Center) Control(ctx context.Context, t Item, action, localLibrary string) error {
	if t.Pending {
		switch action {
		case "local":
			if localLibrary == "" {
				return ErrInvalid
			}
			_, e := c.Queue.takeLocal(ctx, t.ID, localLibrary, c.Engine.Mobile && c.Engine.NativeBinary == nil)
			return e
		case "cancel":
			_, e := c.Queue.TakeLocal(ctx, t.ID, "")
			return e
		case "retry":
			_, e := c.Queue.deliver(ctx, t.Peer, t.ID)
			return e
		}
		return ErrInvalid
	}
	if t.Peer == "" {
		_, e := c.Queue.Control(ctx, "", t.ID, action)
		return e
	}
	if c.Queue.host.Peer == nil {
		return ErrForbidden
	}
	p, e := c.Queue.host.Peer(ctx, t.Peer)
	if e != nil {
		return e
	}
	_, e = p.Control(ctx, t.ID, action)
	return e
}

// Snapshot groups authorized targets, caller-scoped remote tasks and offline requests.
// Notes: cached targets are marked offline. An unavailable remote task is never presented as current.
func (c *Center) Snapshot(ctx context.Context) (Snapshot, error) {
	var snap Snapshot
	var devices []Device
	var e error
	if c.Devices != nil {
		devices, e = c.Devices(ctx)
		if e != nil {
			return snap, e
		}
	}
	q := c.Queue
	local, e := q.Targets(ctx, "")
	if e != nil {
		return snap, e
	}
	tasks, e := q.List(ctx, "")
	if e != nil {
		return snap, e
	}
	names := map[[2]string]string{}
	labels := map[string]string{}
	add := func(device Device, targets []Target, tasks []Task, offline bool) {
		labels[device.ID] = device.Name
		for _, d := range targets {
			names[[2]string{device.ID, d.LibraryID}] = d.Name
			snap.Targets = append(snap.Targets, Destination{Target: d, Peer: device.ID, Device: device.Name, Platform: device.Platform, Offline: offline})
		}
		for _, t := range tasks {
			snap.Tasks = append(snap.Tasks, Item{Task: t, Device: device.Name, Library: names[[2]string{device.ID, t.LibraryID}], Peer: device.ID})
		}
	}
	add(Device{}, local, tasks, false)
	if c.Indexed != nil && len(tasks) > 0 {
		indexed, err := c.Indexed(ctx)
		if err != nil {
			return Snapshot{}, err
		}
		for i := range snap.Tasks {
			snap.Tasks[i].Indexed = indexed[snap.Tasks[i].ID]
		}
	}
	type result struct {
		targets []Target
		tasks   []Task
		offline bool
		err     error
	}
	results := make([]result, len(devices))
	slots := make(chan struct{}, 6)
	var wg sync.WaitGroup
	for i, dev := range devices {
		if !validID(dev.ID) {
			continue
		}
		wg.Go(func() {
			select {
			case slots <- struct{}{}:
			case <-ctx.Done():
				return
			}
			defer func() { <-slots }()
			call, stop := context.WithTimeout(ctx, 2500*time.Millisecond)
			defer stop()
			ts, err := q.Refresh(call, dev.ID)
			if err != nil {
				if !errors.Is(err, ErrForbidden) {
					cached, _ := q.Cached(ctx, dev.ID)
					results[i] = result{targets: cached, offline: true}
				}
				return
			}
			results[i].targets = ts
			if len(ts) == 0 {
				return
			}
			p, err := q.host.Peer(call, dev.ID)
			if err == nil {
				results[i].tasks, err = p.List(call)
			}
			if errors.Is(err, ErrForbidden) {
				// A live refusal supersedes an offer obtained earlier in this read.
				results[i] = result{err: q.cacheOffers(ctx, dev.ID, []Target{})}
				return
			}
			if err != nil {
				results[i].offline = true
				results[i].tasks = nil
			}
		})
	}
	wg.Wait()
	if ctx.Err() != nil {
		return Snapshot{}, ctx.Err()
	}
	for i, d := range devices {
		r := results[i]
		if r.err != nil {
			return Snapshot{}, r.err
		}
		if r.offline {
			snap.Unavailable = append(snap.Unavailable, d.Name)
		}
		add(d, r.targets, r.tasks, r.offline)
	}
	pending, e := q.Outbox(ctx, "")
	if e != nil {
		return Snapshot{}, e
	}
	for _, p := range pending {
		snap.Tasks = append(snap.Tasks, Item{Task: p.Task, Peer: p.Peer, Device: labels[p.Peer], Library: names[[2]string{p.Peer, p.LibraryID}], Pending: true})
	}
	return snap, nil
}
