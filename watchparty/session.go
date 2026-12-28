package watchparty

import (
	"crypto/rand"
	"errors"
	"net/http"
	"strconv"
	"sync"
	"time"
)

const Version = 1

var (
	ErrDenied  = errors.New("watchparty: unavailable or unauthorized")
	ErrStale   = errors.New("watchparty: outdated command")
	ErrOffline = errors.New("watchparty: disconnected")
)

// Action is an absolute intent, a local readiness report, or a reference sample.
type Action string

const (
	Select      Action = "select"
	Ready       Action = "ready"
	Unavailable Action = "unavailable"
	Play        Action = "play"
	Pause       Action = "pause"
	Seek        Action = "seek"
	Buffer      Action = "buffer"
	State       Action = "state"
)

// Item optionally locates an episode in a mutually authorized numeric namespace.
// The zero value asks each viewer to choose their own source.
type Item struct{ Namespace, Work, Episode uint64 }

// Command binds an explicit action to the item visible when the user chose it.
// For Seek set Sample.Position. For State supply both position and playback rate.
type Command struct {
	Action    Action
	ItemToken string `json:"itemToken"`
	Item      Item
	Binding   Binding
	Buffering bool
	Sample    Sample
}

// Permissions declares available operations at join and limits grants thereafter.
// Control covers play and pause. Seek allows issuing an explicit seek.
type Permissions struct{ Control, Seek bool }

// Member exposes session-local status without a device identity or media source.
type Member struct {
	Capabilities, Granted Permissions
	Ready, Buffering      bool
}

// Snapshot is the latest absolute state. It cannot itself trigger a seek.
type Snapshot struct {
	Version   int    `json:"version"`
	SessionID string `json:"sessionID"`
	Epoch     uint64 `json:"epoch"`
	Seq       uint64 `json:"seq"`
	CommandID string `json:"commandID"`
	ItemToken string `json:"itemToken"`
	Item      Item
	Playing   bool
	Members   map[string]Member
}

// Update distinguishes an authorized one-time seek from optional drift advice.
// Only apply playback effects to a confirmed LocalReady player.
type Update struct {
	Snapshot
	LocalReady        bool
	SeekTo, Reference *time.Duration
}

// participant holds only session-local authentication, permissions and playback state.
type participant struct {
	Member
	pin      [32]byte
	serial   uint64
	binding  Binding
	seek     *time.Duration
	seekFrom Binding
}

// Host owns the temporary event order, membership and encrypted listener.
// Owner is the initiating player and follows the same ordering as every guest.
type Host struct {
	Owner   *Client
	mu      sync.Mutex
	started time.Time
	closed  bool
	server  *http.Server
	done    chan struct{}
	expiry  *time.Timer
	base    Invitation
	invites map[string]time.Time
	members map[string]*participant
	state   Snapshot
	sample  Sample
	sampled time.Duration
}

// Invite issues a private, one-use invitation lasting at most five minutes.
func (h *Host) Invite(ttl time.Duration) (Invitation, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	now := time.Now()
	for key, end := range h.invites {
		if !now.Before(end) {
			delete(h.invites, key)
		}
	}
	if h.closed || ttl <= 0 || ttl > 5*time.Minute || len(h.invites) >= 32 {
		return Invitation{}, ErrDenied
	}
	v := h.base
	v.Secret = rand.Text()
	h.invites[v.Secret] = now.Add(ttl)
	return v, nil
}

// Revoke invalidates a pending invitation without changing accepted memberships.
func (h *Host) Revoke(inv Invitation) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.invites, inv.Secret)
}

// Grant changes control rights within the recipient's advertised capabilities.
func (h *Host) Grant(id string, p Permissions) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	m := h.members[id]
	if h.closed || m == nil || id == h.Owner.id || p.Control && !m.Capabilities.Control || p.Seek && !m.Capabilities.Seek {
		return ErrDenied
	}
	if p != m.Granted {
		m.Granted = p
		h.advance(rand.Text(), true)
	}
	return nil
}

// Remove revokes a membership and invalidates in-flight control requests.
func (h *Host) Remove(id string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || h.members[id] == nil || id == h.Owner.id {
		return ErrDenied
	}
	delete(h.members, id)
	h.advance(rand.Text(), true)
	return nil
}

// advance consumes exactly one ordered control and clears outstanding seek effects.
// Call with h.mu held. Reports and timing samples do not advance the control order.
func (h *Host) advance(id string, epoch bool) {
	h.state.Seq++
	h.state.CommandID = id
	if epoch {
		h.state.Epoch++
	}
	h.sample = Sample{}
	for _, m := range h.members {
		m.seek = nil
	}
}

// apply validates one current command from an authenticated participant.
func (h *Host) apply(r request, m *participant) bool {
	c := r.Command
	owner := r.ID == h.Owner.id
	if c.Action != Select && h.state.ItemToken == "" {
		return false
	}
	switch c.Action {
	case Select:
		if !owner || c.Item != (Item{}) && (c.Item.Namespace == 0 || c.Item.Work == 0) {
			return false
		}
		h.advance(r.CommandID, true)
		h.state.ItemToken, h.state.Item, h.state.Playing = rand.Text(), c.Item, false
		for _, guest := range h.members {
			guest.Ready, guest.Buffering, guest.binding = false, false, Binding{}
		}
	case Ready, Unavailable:
		m.Ready, m.Buffering, m.binding, m.seek = c.Action == Ready, false, Binding{}, nil
		if m.Ready {
			m.binding = c.Binding
		}
		if owner {
			h.sample = Sample{}
		}
	case Buffer:
		if !m.Ready {
			return false
		}
		m.Buffering = c.Buffering
		if owner {
			h.sample = Sample{}
		}
	case Play, Pause:
		if !m.Ready || !m.Granted.Control {
			return false
		}
		h.advance(r.CommandID, false)
		h.state.Playing = c.Action == Play
	case Seek:
		if !m.Ready || !m.Granted.Seek || c.Sample.Position < 0 || c.Sample.Position > 7*24*time.Hour {
			return false
		}
		h.advance(r.CommandID, false)
		for _, guest := range h.members {
			if guest == m || guest.Ready && guest.binding.Follow && m.binding.matches(guest.binding) {
				guest.seek = &c.Sample.Position
				guest.seekFrom = Binding{Timeline: m.binding.Timeline, Segment: m.binding.Segment}
			}
		}
	case State:
		if !owner || !h.state.Playing || !m.Ready || m.Buffering || !c.Sample.valid() {
			return false
		}
		h.sample, h.sampled = c.Sample, time.Since(h.started)
	default:
		return false
	}
	return true
}

// exchange authenticates the session and serializes requests with revocation.
// A member's monotone serial is also part of its unique command ID.
func (h *Host) exchange(r request, pin [32]byte) (reply, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || r.Version != Version || r.SessionID != h.state.SessionID {
		return reply{}, ErrDenied
	}
	m := h.members[r.ID]
	var err error
	switch r.Op {
	case "join", "decline":
		if !time.Now().Before(h.invites[r.Secret]) || pin == ([32]byte{}) {
			return reply{}, ErrDenied
		}
		delete(h.invites, r.Secret)
		if r.Op == "decline" {
			return reply{}, nil
		}
		if len(h.members) >= 16 {
			return reply{}, ErrDenied
		}
		r.ID = rand.Text()
		m = &participant{pin: pin, Member: Member{Capabilities: r.Capabilities}}
		h.members[r.ID] = m
	case "next", "send", "resume", "leave":
		if m == nil || m.pin != pin || r.Serial <= m.serial || r.CommandID != r.ID+"-"+strconv.FormatUint(r.Serial, 10) {
			return reply{}, ErrDenied
		}
		m.serial = r.Serial
		if r.Op == "leave" {
			if r.ID == h.Owner.id {
				return reply{}, ErrDenied
			}
			delete(h.members, r.ID)
			h.advance(r.CommandID, true)
			return reply{}, nil
		}
		if r.Op == "send" {
			if r.Epoch != h.state.Epoch || r.Seq != h.state.Seq || r.Command.ItemToken != h.state.ItemToken {
				err = ErrStale
			} else if !h.apply(r, m) {
				err = ErrDenied
			}
		}
	default:
		return reply{}, ErrDenied
	}
	out := reply{Snapshot: h.state, ID: r.ID, Elapsed: time.Since(h.started)}
	out.Members = make(map[string]Member, len(h.members))
	for id, guest := range h.members {
		out.Members[id] = guest.Member
	}
	if (r.Op == "next" || r.Op == "send") && r.Epoch == h.state.Epoch && r.Seq+1 == h.state.Seq && m.seek != nil {
		pos := *m.seek
		out.SeekTo = &pos
		out.SeekFrom = m.seekFrom
	}
	reference := h.members[h.Owner.id].binding
	if m.Ready && !m.Buffering && h.sample.valid() && m.binding.matches(reference) {
		out.Sample, out.Sampled = h.sample, h.sampled
		out.SampleFrom = Binding{Timeline: reference.Timeline, Segment: reference.Segment}
	}
	return out, err
}
