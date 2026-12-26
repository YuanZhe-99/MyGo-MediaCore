package core

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
)

// downloadWaiter exposes when the caller has reached the shared attempt's select.
type downloadWaiter struct {
	context.Context
	once   sync.Once
	joined chan struct{}
}

// Done signals the test before returning the ordinary cancellation channel.
func (w *downloadWaiter) Done() <-chan struct{} {
	w.once.Do(func() { close(w.joined) })
	return w.Context.Done()
}

// startCloser reports the number of releases for a simulated device subscription.
type startCloser int

// Close records a single device release.
func (c *startCloser) Close() error { (*c)++; return nil }

// TestDownloadCanceledBinding releases a subscription returned after cancellation before retrying.
func TestDownloadCanceledBinding(t *testing.T) {
	n, err := Open(t.Context(), t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var released startCloser
	err = n.Downloads.start(ctx, func(context.Context) (io.Closer, error) { cancel(); return &released, nil })
	if !errors.Is(err, context.Canceled) || released != 1 {
		t.Fatalf("result %v, releases %d", err, released)
	}
	if err := n.Downloads.start(t.Context(), func(context.Context) (io.Closer, error) { return nil, nil }); err != nil {
		t.Fatal(err)
	}
}

// TestDownloadStartJoinAndRetry holds device setup open while another caller cancels.
func TestDownloadStartJoinAndRetry(t *testing.T) {
	n, err := Open(t.Context(), t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	d := n.Downloads
	entered, release := make(chan struct{}), make(chan struct{})
	result := make(chan error, 1)
	failed := errors.New("device unavailable")
	go func() {
		result <- d.start(t.Context(), func(context.Context) (io.Closer, error) {
			close(entered)
			<-release
			return nil, failed
		})
	}()
	<-entered
	unlocked := d.mu.TryLock()
	if unlocked {
		d.mu.Unlock()
	}
	if unlocked {
		ctx, cancel := context.WithCancel(t.Context())
		waiter := &downloadWaiter{Context: ctx, joined: make(chan struct{})}
		waited := make(chan error, 1)
		go func() { waited <- d.Start(waiter, "", nil) }()
		select {
		case <-waiter.joined:
			cancel()
			if err := <-waited; !errors.Is(err, context.Canceled) {
				t.Error("canceled waiter did not leave", err)
			}
		case err := <-waited:
			cancel()
			t.Error("waiter returned before setup", err)
		}
	}
	close(release)
	if !unlocked {
		t.Error("device setup blocked service state")
	}
	if err := <-result; !errors.Is(err, failed) {
		t.Fatal(err)
	}
	if err := d.start(t.Context(), func(context.Context) (io.Closer, error) { return nil, nil }); err != nil {
		t.Fatal(err)
	}
	if err := d.start(t.Context(), func(context.Context) (io.Closer, error) { return nil, failed }); err != nil {
		t.Fatal("started twice", err)
	}
}
