package watchparty

import (
	"context"
	"io"
	"net"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// openSession opens a test-owned loopback session.
func openSession(t *testing.T) *Host {
	t.Helper()
	h, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Close)
	return h
}

// invite issues one invitation with a bounded lifetime.
func invite(t *testing.T, h *Host) Invitation {
	t.Helper()
	v, err := h.Invite(time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// guest joins through the real TLS listener and retires the connection after use.
func guest(t *testing.T, h *Host, caps Permissions) *Client {
	t.Helper()
	c, err := Join(t.Context(), invite(t, h), caps)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Disconnect)
	return c
}

// next obtains the latest absolute state or fails the test.
func next(t *testing.T, c *Client) Update {
	t.Helper()
	u, err := c.Next(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return u
}

// send issues a current command from a serialized player loop.
func send(t *testing.T, c *Client, cmd Command) Update {
	t.Helper()
	cmd.ItemToken = c.Current().ItemToken
	u, err := c.Send(t.Context(), cmd)
	if err != nil {
		t.Fatalf("%s: %v", cmd.Action, err)
	}
	return u
}

// TestInvitationAndIdentity exercises consent, one-use redemption and pinning.
func TestInvitationAndIdentity(t *testing.T) {
	h := openSession(t)
	ctx := t.Context()
	for _, kind := range []string{"declined", "revoked", "version", "wrong server", "wrong session"} {
		v := invite(t, h)
		switch kind {
		case "declined":
			if err := Decline(ctx, v); err != nil {
				t.Fatal(err)
			}
		case "revoked":
			h.Revoke(v)
		case "version":
			v.Version++
		case "wrong server":
			v.Certificate = invite(t, openSession(t)).Certificate
		case "wrong session":
			v.SessionID = invite(t, openSession(t)).SessionID
		}
		if _, err := Join(ctx, v, Permissions{}); err == nil {
			t.Fatal(kind)
		}
	}
	v := invite(t, h)
	var wg sync.WaitGroup
	winners := make(chan *Client, 4)
	for range 4 {
		wg.Go(func() {
			if c, err := Join(ctx, v, Permissions{}); err == nil {
				winners <- c
			}
		})
	}
	wg.Wait()
	if len(winners) != 1 {
		t.Fatalf("accepted %d copies", len(winners))
	}
	first := <-winners
	defer first.Disconnect()
	second := guest(t, h, Permissions{})
	if err := h.Grant(first.ID(), Permissions{Seek: true}); err != ErrDenied {
		t.Fatal("capabilities ignored")
	}
	if _, err := second.remote(ctx, request{Op: "next", SessionID: v.SessionID, Version: Version, ID: first.ID(), Serial: 1, CommandID: first.ID() + "-1"}); err != ErrDenied {
		t.Fatal("client certificate not bound")
	}
	if err := h.Remove(first.ID()); err != nil {
		t.Fatal(err)
	}
	if _, err := first.Reconnect(ctx); err != ErrDenied {
		t.Fatal("removed participant returned")
	}
	if err := second.Leave(ctx); err != nil {
		t.Fatal(err)
	}
	if len(next(t, h.Owner).Members) != 1 {
		t.Fatal("membership leaked")
	}
	h.Close()
	if conn, err := net.DialTimeout("tcp", v.Address, time.Second); err == nil {
		conn.Close()
		t.Fatal("listener survived close")
	}
}

// TestExpiry uses a virtual clock to verify the exact expiration boundary.
func TestExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &Host{invites: map[string]time.Time{}, state: Snapshot{SessionID: "test"}}
		if _, err := h.Invite(6 * time.Minute); err != ErrDenied {
			t.Fatal("unbounded invite")
		}
		v := invite(t, h)
		time.Sleep(time.Minute)
		if _, err := h.exchange(request{SessionID: "test", Version: Version, Op: "decline", Secret: v.Secret}, [32]byte{1}); err != ErrDenied {
			t.Fatal("expired invitation accepted")
		}
	})
}

// TestIndependentPlayers checks opt-in seek, local buffering, guest control,
// incompatible cuts, unavailable viewers, late arrival and segment changes.
func TestIndependentPlayers(t *testing.T) {
	h := openSession(t)
	a := h.Owner
	b := guest(t, h, Permissions{Control: true})
	same := Binding{Timeline: 1, Segment: 1, Follow: true}
	send(t, a, Command{Action: Select, Item: Item{Namespace: 1, Work: 2, Episode: 3}})
	send(t, a, Command{Action: Ready, Binding: same})
	next(t, b)
	send(t, b, Command{Action: Unavailable})
	send(t, a, Command{Action: Play})
	c := guest(t, h, Permissions{})
	if !c.Current().Playing || c.Current().Members[c.ID()].Ready {
		t.Fatal("late arrival")
	}
	next(t, b)
	send(t, b, Command{Action: Ready, Binding: same})
	if _, err := b.Send(t.Context(), Command{Action: Pause, ItemToken: b.Current().ItemToken}); err != ErrDenied {
		t.Fatal("ungranted pause")
	}
	if err := h.Grant(b.ID(), Permissions{Control: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Send(t.Context(), Command{Action: Pause, ItemToken: b.Current().ItemToken}); err != ErrStale {
		t.Fatal("old epoch accepted")
	}
	send(t, b, Command{Action: Pause})
	if next(t, a).Playing {
		t.Fatal("pause not applied")
	}
	send(t, a, Command{Action: Play})
	next(t, b)
	send(t, b, Command{Action: Buffer, Buffering: true})
	if u := next(t, a); !u.Playing || !u.Members[b.ID()].Buffering {
		t.Fatal("buffering paused session")
	}
	send(t, b, Command{Action: Buffer})
	for _, cut := range []Binding{{Timeline: 2, Segment: 1, Follow: true}, {Timeline: 1, Segment: 2, Follow: true}, {Timeline: 1, Segment: 1}, {Follow: true}} {
		next(t, c)
		send(t, c, Command{Action: Ready, Binding: cut})
		send(t, a, Command{Action: State, Sample: Sample{Position: 10 * time.Minute, Rate: 1}})
		if u := next(t, b); u.Reference == nil || *u.Reference < 10*time.Minute || u.SeekTo != nil {
			t.Fatal("missing reference or automatic seek")
		}
		if u := next(t, c); u.SeekTo != nil || (u.Reference != nil) != cut.matches(same) {
			t.Fatal("incompatible reference")
		}
		send(t, a, Command{Action: Seek, Sample: Sample{Position: time.Minute}})
		if u := next(t, b); u.SeekTo == nil || *u.SeekTo != time.Minute || next(t, b).SeekTo != nil {
			t.Fatal("seek must apply once")
		}
		if next(t, c).SeekTo != nil {
			t.Fatal("incompatible or unwanted rewind")
		}
	}
}

// TestReplayAndRecovery submits duplicate, delayed and out-of-order requests over TLS.
func TestReplayAndRecovery(t *testing.T) {
	h := openSession(t)
	a := h.Owner
	b := guest(t, h, Permissions{Control: true, Seek: true})
	if err := h.Grant(b.ID(), Permissions{Control: true, Seek: true}); err != nil {
		t.Fatal(err)
	}
	next(t, a)
	send(t, a, Command{Action: Select})
	ready := Command{Action: Ready, Binding: Binding{Timeline: 1, Segment: 2, Follow: true}}
	send(t, a, ready)
	next(t, b)
	send(t, b, ready)
	u := send(t, b, Command{Action: Play})
	old := request{ID: b.ID(), Version: Version, SessionID: u.SessionID, Epoch: u.Epoch, Seq: u.Seq, Serial: b.serial, CommandID: u.CommandID, Op: "send", Command: Command{Action: Pause, ItemToken: u.ItemToken}}
	if _, err := b.remote(t.Context(), old); err != ErrDenied {
		t.Fatal("duplicate serial accepted")
	}
	if !next(t, a).Playing {
		t.Fatal("duplicate changed state")
	}
	b.Disconnect()
	send(t, a, Command{Action: Seek})
	if u, err := b.Reconnect(t.Context()); err != nil || u.SeekTo != nil || !u.Playing {
		t.Fatal("replayed on reconnect")
	}
	if _, err := b.remote(t.Context(), old); err != ErrDenied {
		t.Fatal("old request accepted after reconnect")
	}
	send(t, a, Command{Action: Play})
	send(t, a, Command{Action: Seek})
	if next(t, b).SeekTo != nil {
		t.Fatal("gap replayed")
	}
	send(t, a, Command{Action: Select})
	next(t, b)
	if _, err := b.Send(t.Context(), old.Command); err != ErrStale {
		t.Fatal("obsolete item accepted")
	}
	send(t, b, ready)
	if err := h.Grant(b.ID(), Permissions{}); err != nil {
		t.Fatal(err)
	}
	next(t, b)
	if _, err := b.Send(t.Context(), Command{Action: Play, ItemToken: b.Current().ItemToken}); err != ErrDenied {
		t.Fatal("locked control")
	}
	old.Serial = b.serial + 1
	old.CommandID = b.ID() + "-" + strconv.FormatUint(old.Serial, 10)
	if _, err := b.remote(t.Context(), old); err != ErrStale {
		t.Fatal("obsolete epoch accepted with new serial")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := b.Next(ctx); err != context.Canceled {
		t.Fatal("canceled call")
	}
}

// stalledConn drops one encrypted response after its bytes have reached the client.
type stalledConn struct {
	net.Conn
	drop             *atomic.Bool
	blocked, release chan struct{}
}

// Read lets the test continue on a healthy peer while one viewer is stalled.
func (s stalledConn) Read(p []byte) (int, error) {
	n, err := s.Conn.Read(p)
	if n > 0 && s.drop.CompareAndSwap(true, false) {
		close(s.blocked)
		<-s.release
		s.Conn.Close()
		return 0, io.ErrUnexpectedEOF
	}
	return n, err
}

// TestLostAcknowledgment disconnects a guest after its seek is committed but
// before it receives the confirmation. Other players can still act independently.
func TestLostAcknowledgment(t *testing.T) {
	h := openSession(t)
	a := h.Owner
	b := guest(t, h, Permissions{Seek: true})
	if err := h.Grant(b.ID(), Permissions{Seek: true}); err != nil {
		t.Fatal(err)
	}
	next(t, a)
	send(t, a, Command{Action: Select})
	ready := Command{Action: Ready, Binding: Binding{Timeline: 1, Segment: 1, Follow: true}}
	send(t, a, ready)
	b.Disconnect()
	var drop atomic.Bool
	blocked, release := make(chan struct{}), make(chan struct{})
	resume := sync.OnceFunc(func() { close(release) })
	defer resume()
	tr := b.http.Transport.(*http.Transport).Clone()
	dial := tr.DialContext
	tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := dial(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		return stalledConn{conn, &drop, blocked, release}, nil
	}
	b.http.Transport = tr
	ctx := t.Context()
	if _, err := b.Reconnect(ctx); err != nil {
		t.Fatal(err)
	}
	u := send(t, b, ready)
	drop.Store(true)
	result := make(chan error, 1)
	go func() {
		_, err := b.Send(ctx, Command{Action: Seek, ItemToken: u.ItemToken, Sample: Sample{Position: time.Second}})
		result <- err
	}()
	select {
	case <-blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("no response to stall")
	}
	if update := next(t, a); update.SeekTo == nil || *update.SeekTo != time.Second {
		t.Fatal("lost original seek")
	}
	latest := send(t, a, Command{Action: Seek, Sample: Sample{Position: 2 * time.Second}})
	resume()
	if err := <-result; err != ErrOffline {
		t.Fatal("expected interruption", err)
	}
	if _, err := b.Next(ctx); err != ErrOffline {
		t.Fatal("implicitly resumed")
	}
	if update, err := b.Reconnect(ctx); err != nil || update.SeekTo != nil || update.Seq != latest.Seq {
		t.Fatal("old seek applied on recovery", err)
	}
	if update := next(t, a); update.Seq != latest.Seq || update.SeekTo != nil {
		t.Fatal("duplicate rewind")
	}
}

// TestClockAndDrift simulates skew, asymmetric delays, stalls and recovery.
func TestClockAndDrift(t *testing.T) {
	var clock Clock
	clock.Observe(0, 20*time.Millisecond, 5*time.Minute+10*time.Millisecond)
	clock.Observe(time.Second, 3*time.Second, 6*time.Minute)
	sample := Sample{Position: 10 * time.Minute, Rate: 1}
	pos, ok := clock.Project(sample, 5*time.Minute+3*time.Second, 3*time.Second)
	if !ok || pos != sample.Position {
		t.Fatal(pos, ok)
	}
	if _, ok := clock.Project(sample, 5*time.Minute, 30*time.Second); ok {
		t.Fatal("stale clock")
	}
	var d Drift
	now := time.Unix(1, 0)
	local := Sample{Position: pos + 2*time.Second, Rate: 1}
	for _, row := range []struct {
		after time.Duration
		rate  float64
	}{{0, 1}, {time.Second, 0.97}, {5 * time.Second, 1}} {
		if rate, manual := d.Adjust(now.Add(row.after), local, &pos, true); manual || rate != row.rate {
			t.Fatal(rate, manual)
		}
	}
	if rate, manual := d.Adjust(now, local, &pos, false); !manual || rate != 1 {
		t.Fatal(rate, manual)
	}
	local.Position += 30 * time.Second
	if rate, manual := d.Adjust(now, local, &pos, true); !manual || rate != 1 {
		t.Fatal(rate, manual)
	}
	local.Position = pos + time.Millisecond
	if rate, manual := d.Adjust(now, local, &pos, true); manual || rate != 1 {
		t.Fatal(rate, manual)
	}
}

// TestUnconfirmedLocalSwitch stops following the old cut as soon as a new local
// selection is submitted, even when a racing play command makes readiness stale.
func TestUnconfirmedLocalSwitch(t *testing.T) {
	h := openSession(t)
	a := h.Owner
	b := guest(t, h, Permissions{})
	item := send(t, a, Command{Action: Select})
	ready := Command{Action: Ready, Binding: Binding{Timeline: 1, Segment: 1, Follow: true}}
	send(t, a, ready)
	next(t, b)
	send(t, b, ready)
	send(t, a, Command{Action: Play})
	ready.Binding.Segment++
	ready.ItemToken = item.ItemToken
	if _, err := b.Send(t.Context(), ready); err != ErrStale {
		t.Fatal(err)
	}
	send(t, a, Command{Action: State, Sample: Sample{Position: time.Minute, Rate: 1}})
	if u := next(t, b); u.Reference != nil || u.LocalReady {
		t.Error("old segment still influences drift")
	}
	send(t, a, Command{Action: Seek})
	if u := next(t, b); u.SeekTo != nil {
		t.Error("old segment rewind leaked to new source")
	}
}
