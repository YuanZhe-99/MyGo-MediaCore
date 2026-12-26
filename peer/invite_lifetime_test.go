package peer

import (
	"net"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
)

// TestListenerInviteRetirement prevents a retired invitation from returning on another listener.
func TestListenerInviteRetirement(t *testing.T) {
	id, err := LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	s := NewServer(id, "local", nil, nil)
	if err = s.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer s.Stop(t.Context())
	issue := func() PairingInvite {
		t.Helper()
		inv, err := s.IssuePairingInvite(time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		return inv
	}
	old := issue()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s.ReplaceListener(ln)
	if s.InviteActive(old) {
		t.Error("old listener invitation was accepted")
	}
	old = issue()
	s.SetAdvertiseAddrs([]string{"host.example:443"})
	if s.InviteActive(old) {
		t.Error("address change retained old invitation")
	}
	old = issue()
	if err = s.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err = s.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	if s.InviteActive(old) {
		t.Error("listener restart revived invitation")
	}
	entered, release := make(chan struct{}), make(chan struct{})
	s.SetExtraEndpointsFunc(func(string) []AdvertisedEndpoint { close(entered); <-release; return nil })
	done := make(chan error, 1)
	go func() { _, err := s.IssuePairingInvite(time.Minute); done <- err }()
	<-entered
	s.SetAdvertiseAddrs(nil)
	close(release)
	if <-done == nil {
		t.Error("stale address snapshot issued a new invitation")
	}
}

// TestInviteLifetime invalidates superseded codes even with identical endpoints.
func TestInviteLifetime(t *testing.T) {
	id, err := LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	s := NewServer(id, "node", nil, nil)
	if err = s.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer s.Stop(t.Context())
	a, err := s.IssuePairingInvite(time.Minute)
	if err != nil || !s.InviteActive(a) {
		t.Fatal("missing invite", err)
	}
	b, err := s.IssuePairingInvite(time.Minute)
	if err != nil || s.InviteActive(a) || !s.InviteActive(b) {
		t.Fatal("old code retained", err)
	}
	done := make(chan struct{})
	defer b.OnInvalidated(func() { close(done) })()
	s.InvalidateInvite()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("missing withdrawal")
	}
	if s.InviteActive(b) {
		t.Fatal("invalidated code still active")
	}
}
