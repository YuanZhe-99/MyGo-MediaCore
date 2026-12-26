package core

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
)

// TestOfflineDownloadCanceledBeforeLookup checks cancellation before source discovery.
func TestOfflineDownloadCanceledBeforeLookup(t *testing.T) {
	n := &Node{bgCtx: t.Context()}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := n.SaveEditionOffline(ctx, "", ""); err != context.Canceled || len(n.leases) != 0 {
		t.Fatal(err, len(n.leases))
	}
}

// offlineTransport supplies response bodies without opening sockets.
type offlineTransport func(*http.Request) (*http.Response, error)

// RoundTrip invokes the in-memory response fixture.
func (f offlineTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// TestOfflineStreamLifetime checks overlapping bodies, early close, EOF and stalled reads.
func TestOfflineStreamLifetime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := &Node{bgCtx: t.Context()}
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.RequestURI = ""
		req.URL.Scheme = "https"
		req.URL.Host = req.Host
		client := &http.Client{Transport: offlineTransport(func(r *http.Request) (*http.Response, error) {
			if len(n.leases) == 0 {
				t.Fatal("request started without a lease")
			}
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("payload"))}, nil
		})}
		a, err := n.openOfflineStream(req, client)
		if err != nil {
			t.Fatal(err)
		}
		b, err := n.openOfflineStream(req, client)
		if err != nil {
			t.Fatal(err)
		}
		if len(n.leases) != 2 {
			t.Fatal("overlapping requests shared ownership")
		}
		a.Body.Close()
		a.Body.Close()
		if len(n.leases) != 1 {
			t.Fatal("duplicate close affected another request")
		}
		if _, err = io.ReadAll(b.Body); err != nil || len(n.leases) != 0 {
			t.Fatal(err, len(n.leases))
		}
		b.Body.Close()
		client.Transport = offlineTransport(func(r *http.Request) (*http.Response, error) { return nil, context.Canceled })
		if _, err = n.openOfflineStream(req, client); err == nil || len(n.leases) != 0 {
			t.Fatal("failed open retained a lease")
		}
		client.Transport = offlineTransport(func(r *http.Request) (*http.Response, error) {
			reader, writer := io.Pipe()
			context.AfterFunc(r.Context(), func() { writer.CloseWithError(r.Context().Err()) })
			return &http.Response{StatusCode: http.StatusOK, Body: reader}, nil
		})
		stalled, err := n.openOfflineStream(req, client)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = io.ReadAll(stalled.Body); err == nil || len(n.leases) != 0 {
			t.Fatal("idle body retained a lease")
		}
		stalled.Body.Close()
		ctx, cancel := context.WithCancel(t.Context())
		interrupted, err := n.openOfflineStream(req.WithContext(ctx), client)
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		cancel()
		if _, err = io.ReadAll(interrupted.Body); err != context.Canceled || len(n.leases) != 0 {
			t.Fatal(err, len(n.leases))
		}
		interrupted.Body.Close()
		n.syncWakeWg.Wait()
	})
}
