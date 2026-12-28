package watchparty

import (
	"context"
	"maps"
	"net/http"
	"strconv"
	"time"
)

// Client belongs to one serialized player loop. It creates no polling worker.
// Cancel the current operation through its context before leaving or locking.
type Client struct {
	host          *Host
	http          *http.Client
	endpoint, id  string
	started       time.Time
	clock         Clock
	serial        uint64
	current       Snapshot
	binding       Binding
	ready         bool
	offline, left bool
}

// Join consumes an invitation after recipient confirmation. Control defaults off.
func Join(ctx context.Context, v Invitation, caps Permissions) (*Client, error) {
	return connect(ctx, v, caps, "join")
}

// Decline consumes the invitation without granting access.
func Decline(ctx context.Context, v Invitation) error {
	_, err := connect(ctx, v, Permissions{}, "decline")
	return err
}

// ID returns a random identifier meaningful only within this session.
func (c *Client) ID() string { return c.id }

// Current returns a copy of the last accepted snapshot, including on initial join.
func (c *Client) Current() Snapshot {
	s := c.current
	s.Members = maps.Clone(s.Members)
	return s
}

// Send requests one explicit action against the currently observed control order.
func (c *Client) Send(ctx context.Context, cmd Command) (Update, error) {
	if cmd.ItemToken == c.current.ItemToken {
		switch cmd.Action {
		case Ready, Unavailable:
			// The local source may have changed even if the request is lost or stale.
			c.binding, c.ready = Binding{}, false
		case Seek, State:
			if !c.ready {
				return Update{}, ErrDenied
			}
		}
	}
	return c.call(ctx, request{Op: "send", Command: cmd})
}

// Next fetches the latest snapshot, skipping missed intermediate controls.
func (c *Client) Next(ctx context.Context) (Update, error) {
	return c.call(ctx, request{Op: "next"})
}

// Disconnect closes idle connections without affecting local playback or membership.
func (c *Client) Disconnect() {
	c.offline = true
	if c.http != nil {
		c.http.CloseIdleConnections()
	}
}

// Reconnect retrieves a fresh snapshot without applying any missed seek.
func (c *Client) Reconnect(ctx context.Context) (Update, error) {
	c.clock = Clock{}
	return c.call(ctx, request{Op: "resume"})
}

// Leave permanently drops this client's access, even if the endpoint is down.
// The initiating player ends the session for everyone.
func (c *Client) Leave(ctx context.Context) error {
	if c.left {
		return nil
	}
	var err error
	if c.host != nil {
		c.host.Close()
	} else {
		_, err = c.call(ctx, request{Op: "leave"})
	}
	c.Disconnect()
	c.left, c.http = true, nil
	return err
}

// call assigns a monotone request ID and accepts only matching, non-regressing replies.
func (c *Client) call(ctx context.Context, r request) (Update, error) {
	if c.left {
		return Update{}, ErrDenied
	}
	if c.offline && r.Op != "resume" && r.Op != "leave" {
		return Update{}, ErrOffline
	}
	if err := ctx.Err(); err != nil {
		return Update{}, err
	}
	c.serial++
	r.Version, r.SessionID, r.ID = Version, c.current.SessionID, c.id
	r.Serial, r.Seq, r.Epoch = c.serial, c.current.Seq, c.current.Epoch
	if r.Op != "send" {
		r.Command.ItemToken = c.current.ItemToken
	}
	r.CommandID = c.id + "-" + strconv.FormatUint(r.Serial, 10)
	var out reply
	var err error
	sent := time.Since(c.started)
	if c.host != nil {
		out, err = c.host.exchange(r, [32]byte{})
	} else {
		out, err = c.remote(ctx, r)
	}
	received := time.Since(c.started)
	if err != nil && err != ErrStale && err != ErrDenied {
		c.Disconnect()
		return Update{}, err
	}
	if r.Op == "leave" || r.Op == "decline" {
		return Update{}, err
	}
	if out.Version != Version || out.SessionID != r.SessionID || out.ID == "" || c.id != "" && c.id != out.ID || out.Seq < r.Seq || out.Epoch < r.Epoch {
		return Update{}, ErrDenied
	}
	c.clock.Observe(sent, received, out.Elapsed)
	if out.ItemToken != c.current.ItemToken {
		c.binding, c.ready = Binding{}, false
	}
	if err == nil && r.Op == "send" && r.Command.Action == Ready {
		c.binding, c.ready = r.Command.Binding, true
	}
	if r.Op == "join" {
		c.id = out.ID
	}
	c.current, c.offline = out.Snapshot, false
	u := Update{Snapshot: c.Current(), LocalReady: c.ready && out.Members[c.id].Ready}
	own := r.Op == "send" && r.Command.Action == Seek && out.CommandID == r.CommandID && out.SeekTo != nil && *out.SeekTo == r.Command.Sample.Position
	follow := r.Op == "next" && c.binding.Follow && c.binding.matches(out.SeekFrom)
	if err == nil && (own || follow) && out.Epoch == r.Epoch && out.Seq == r.Seq+1 && out.ItemToken == r.Command.ItemToken && out.SeekTo != nil && *out.SeekTo >= 0 && *out.SeekTo <= 7*24*time.Hour {
		u.SeekTo = out.SeekTo
	}
	if pos, ok := c.clock.Project(out.Sample, out.Sampled, received); ok && out.Playing && c.binding.matches(out.SampleFrom) {
		u.Reference = &pos
	}
	return u, err
}
