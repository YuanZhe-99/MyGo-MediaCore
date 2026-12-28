package web

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/online"
)

// TestRelayRevocation prevents a URL from reopening after the same source is enabled again.
func TestRelayRevocation(t *testing.T) {
	c := testClient()
	c.SetEnabled("video", true)
	contact := make(chan bool, 1)
	c.Transport = transportFunc(func(req *http.Request) (*http.Response, error) { contact <- true; return nil, ErrNetwork })
	addr, err := c.ServeStream(t.Context(), "video", online.Stream{URL: online.NewLink("https://film.example.com/a.mp4"), Format: online.Progressive}, nil)
	if err != nil {
		t.Fatal(err)
	}
	c.SetEnabled("video", false)
	c.SetEnabled("video", true)
	res, _ := http.Get(addr)
	if res != nil {
		res.Body.Close()
	}
	select {
	case <-contact:
		t.Fatal("retired relay used the new session")
	default:
	}
}

// transportFunc supplies isolated synthetic HTTP responses.
type transportFunc func(*http.Request) (*http.Response, error)

// RoundTrip services one test request without DNS or a network connection.
func (f transportFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

// TestWebPlayRelay checks expiry, isolated Range requests, untrusted redirect
// targets, website-only fallback and revocation during an active read.
func TestWebPlayRelay(t *testing.T) {
	const remote = "https://cdn.film.example.com/test.mp4?token=secret"
	stream := online.Stream{Format: online.Progressive, URL: online.NewLink(remote), ExpiresAt: time.Unix(1, 0)}
	if _, err := serveWebStream(t.Context(), testClient(), "video", stream, nil, nil); !errors.Is(err, online.ErrExpired) {
		t.Fatal("expired candidate reached the decoder")
	}
	stream.ExpiresAt = time.Time{}
	if _, err := serveWebStream(t.Context(), testClient(), "other", stream, nil, nil); !errors.Is(err, ErrRestricted) {
		t.Fatal("cross-site stream was accepted")
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	reading := make(chan struct{})
	done := make(chan struct{})
	failure := make(chan error, 1)
	addr, err := serveWebStream(ctx, testClient(), "video", stream, func(ctx context.Context, source, raw, br string) (*http.Response, error) {
		if source != "video" || raw != remote {
			return nil, ErrRestricted
		}
		req, _ := http.NewRequestWithContext(ctx, "GET", raw, nil)
		switch br {
		case "bytes=0-7":
			return &http.Response{Request: req, StatusCode: 206, Body: io.NopCloser(strings.NewReader("0000ftyp")), ContentLength: 8, Header: http.Header{"Content-Range": {"bytes 0-7/24"}, "Set-Cookie": {"secret"}, "Location": {remote}}}, nil
		case "bytes=8-":
			req.URL, _ = url.Parse("https://other.invalid/video.mp4")
			return &http.Response{Request: req, StatusCode: 200, Body: http.NoBody}, nil
		case "bytes=0-":
			return &http.Response{Request: req, StatusCode: 200, Body: io.NopCloser(strings.NewReader("#EXTM3U\nhttps://other.invalid/video.mp4"))}, nil
		default:
			close(reading)
			<-ctx.Done()
			close(done)
			return nil, ctx.Err()
		}
	}, func(err error) { failure <- err })
	if err != nil || strings.Contains(addr, "secret") || !strings.HasPrefix(addr, "http://127.0.0.1:") {
		t.Fatal("bad loopback address")
	}
	for _, test := range []struct {
		suffix, br string
		code       int
	}{{"?url=untrusted", "bytes=0-7", 404}, {"", "bytes=0-7", 206}, {"", "bytes=8-", 502}, {"", "bytes=0-", 502}} {
		req, _ := http.NewRequestWithContext(ctx, "GET", addr+test.suffix, nil)
		req.Header.Set("Range", test.br)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal("loopback request failed")
		}
		b, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil || resp.StatusCode != test.code || resp.Header.Get("Set-Cookie") != "" || resp.Header.Get("Location") != "" || test.code == 206 && string(b) != "0000ftyp" {
			t.Fatalf("range %s failed, status %d", test.br, resp.StatusCode)
		}
	}
	if len(failure) != 1 || !errors.Is(<-failure, ErrRestricted) {
		t.Fatal("redirect denial was not surfaced")
	}
	go func() {
		req, _ := http.NewRequestWithContext(t.Context(), "GET", addr, nil)
		if r, err := http.DefaultClient.Do(req); err == nil {
			r.Body.Close()
		}
	}()
	select {
	case <-reading:
		cancel()
	case <-time.After(3 * time.Second):
		t.Fatal("decoder did not start reading")
	}
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("active reader survived revocation")
	}
}

// TestWebPlayHLS checks child routing and rejects unsupported sources before
// returning any portion of an untrusted manifest to the native engine.
func TestWebPlayHLS(t *testing.T) {
	p := &webRelay{client: testClient(), source: "video", prefix: "/ephemeral/", links: make(map[string]online.Link)}
	base, _ := url.Parse("https://cdn.film.example.com/fixture/index.m3u8")
	const header = "#EXTM3U\n"
	const body = "#EXTINF:2.5,private\nclip.ts?token=secret\n#EXT-X-ENDLIST\n"
	for _, bad := range []string{
		"#EXT-X-KEY:METHOD=AES-128,URI=\"key\"\n" + body,
		"#EXT-X-MAP:URI=\"init.mp4\"\n" + body,
		strings.Replace(body, "clip.ts", "https://other.invalid/v.ts", 1),
		strings.Replace(body, "clip.ts", "http://127.0.0.1/v.ts", 1),
		strings.Replace(body, "clip.ts", "clip.m3u8", 1),
		strings.Replace(body, "#EXT-X-ENDLIST", "", 1),
		"#EXT-X-STREAM-INF:BANDWIDTH=1000\nhttps://other.invalid/test.m3u8\n",
		"#EXT-X-MEDIA:TYPE=AUDIO,URI=\"audio.m3u8\"\n" + body,
	} {
		if b, err := p.playlist(base, []byte(header+bad), true); err == nil || len(b) > 0 {
			t.Fatal("unsafe manifest returned to decoder")
		}
	}
	for _, good := range []string{body, "#EXT-X-STREAM-INF:BANDWIDTH=1000,RESOLUTION=320x180\nchild.m3u8?token=secret"} {
		b, err := p.playlist(base, []byte(header+good), true)
		if err != nil || !bytes.Contains(b, []byte("/ephemeral/")) || bytes.Contains(b, []byte("secret")) || bytes.Contains(b, []byte("private")) {
			t.Fatal("unsafe playlist rewrite")
		}
	}
}

// TestWebPlayFFmpeg decodes a synthetic two-variant HLS selection entirely
// through the loopback relay. The origin reads only the test's temporary files.
func TestWebPlayFFmpeg(t *testing.T) {
	ffmpeg, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("ffmpeg unavailable")
	}
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, ffmpeg, "-v", "error", "-f", "lavfi", "-i", "testsrc2=size=160x96:rate=10", "-t", "3", "-c:v", "mpeg2video", "-g", "10", "-f", "hls", "-hls_time", "1", "-hls_playlist_type", "vod", "variant.m3u8")
	cmd.Dir = dir
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("synthetic encoding failed: %s", b)
	}
	stream := online.Stream{Format: online.HLS, URL: online.NewLink("https://cdn.film.example.com/fixture/master.m3u8")}
	addr, err := serveWebStream(ctx, testClient(), "video", stream, func(ctx context.Context, source, raw, br string) (*http.Response, error) {
		req, _ := http.NewRequestWithContext(ctx, "GET", raw, nil)
		name := path.Base(req.URL.Path)
		var data []byte
		if name == "master.m3u8" {
			data = []byte("#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=100000\nvariant.m3u8?a=1\n#EXT-X-STREAM-INF:BANDWIDTH=200000\nvariant.m3u8?a=2\n")
		} else {
			var err error
			data, err = os.ReadFile(filepath.Join(dir, name))
			if err != nil {
				return nil, err
			}
		}
		return &http.Response{Request: req, StatusCode: 200, Body: io.NopCloser(bytes.NewReader(data)), ContentLength: int64(len(data))}, nil
	}, func(error) { t.Error("local fixture refused") })
	if err != nil {
		t.Fatal("cannot start local fixture")
	}
	output, err := exec.CommandContext(ctx, ffmpeg, "-v", "error", "-i", addr, "-map", "0:v:0", "-f", "framecrc", "-").Output()
	if err != nil || bytes.Count(output, []byte("\n0,")) != 30 {
		t.Fatalf("decoded %d of 30 expected frames", bytes.Count(output, []byte("\n0,")))
	}
}

// testClient grants a synthetic media CDN only to the video adapter.
func testClient() *Client {
	return New(map[string]Site{"video": {Domain: "film.example.com", Media: true, AllowAsset: func(origin, host string, _ Purpose) bool { return host == "cdn."+origin }}, "other": {Domain: "other.example.com", Media: true}})
}
