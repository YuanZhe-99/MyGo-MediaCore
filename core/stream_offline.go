package core

import (
	"context"
	"io"
	"net/http"
	"sync"
	"time"
)

// openOfflineStream holds one task from the first request through EOF or early close.
// The original request context remains usable for local verification and publication.
func (n *Node) openOfflineStream(req *http.Request, client *http.Client) (*http.Response, error) {
	ctx, finish, ok := n.BeginNetworkTask(req.Context(), "offline-download")
	if !ok {
		finish()
		return nil, ctx.Err()
	}
	ctx, cancel := context.WithCancel(ctx)
	resp, err := client.Do(req.WithContext(ctx))
	if err != nil {
		cancel()
		finish()
		return nil, err
	}
	body := resp.Body
	resp.Body = &offlineStreamBody{body: body, cancel: cancel, close: sync.OnceValue(func() error {
		defer finish()
		cancel()
		return body.Close()
	})}
	return resp, nil
}

// offlineStreamBody bounds stalled network reads independently of disk write time.
type offlineStreamBody struct {
	body   io.ReadCloser
	cancel context.CancelFunc
	close  func() error
}

// Read cancels a stalled request and releases ownership on EOF or read failure.
func (b *offlineStreamBody) Read(p []byte) (int, error) {
	timer := time.AfterFunc(30*time.Second, b.cancel)
	n, err := b.body.Read(p)
	if !timer.Stop() {
		err = context.DeadlineExceeded
	}
	if err != nil {
		_ = b.Close()
	}
	return n, err
}

// Close releases the response and task once, including after a terminal Read.
func (b *offlineStreamBody) Close() error { return b.close() }
