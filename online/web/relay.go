package web

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"path"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/online"
)

// webRelay owns a single decoder's loopback capability. Only the resolver and
// a checked playlist can add destinations. Decoder input never selects a URL.
type webRelay struct {
	source, host, prefix string
	client               *Client
	open                 func(context.Context, string, string, string) (*http.Response, error)
	fail                 func(error)
	once                 sync.Once
	mu                   sync.Mutex
	links                map[string]online.Link
	root                 string
	expires              time.Time
}

// ServeStream gives a native decoder a scoped loopback URL until ctx is canceled.
// The failure callback may run on a relay goroutine.
func (c *Client) ServeStream(ctx context.Context, source string, choice online.Stream, fail func(error)) (string, error) {
	c.mu.Lock()
	s := c.sites[source]
	c.mu.Unlock()
	if s == nil || !s.Enabled {
		return "", ErrDisabled
	}
	if fail == nil {
		fail = func(error) {}
	}
	// Bind every playlist child and media request to this exact session even
	// when the source is re-enabled before the cancellation callback runs.
	ctx, cancel := context.WithCancel(context.WithValue(ctx, sessionKey{}, s))
	stop := context.AfterFunc(s.ctx, cancel)
	context.AfterFunc(ctx, func() { stop() })
	addr, err := serveWebStream(ctx, c, source, choice, c.OpenStream, fail)
	if err != nil {
		cancel()
	}
	return addr, err
}

// serveWebStream binds only to IPv4 loopback and retires all reads on cancellation.
func serveWebStream(ctx context.Context, client *Client, source string, stream online.Stream, open func(context.Context, string, string, string) (*http.Response, error), fail func(error)) (string, error) {
	if err := stream.Validate(time.Now()); err != nil {
		return "", err
	}
	u, err := url.Parse(stream.URL.Raw())
	if err != nil || !client.AllowedStream(source, stream.URL.Raw()) {
		return "", ErrRestricted
	}
	ext := path.Ext(u.Path)
	if !(stream.Format == online.HLS && ext == ".m3u8" || stream.Format == online.Progressive && (ext == ".mp4" || ext == ".webm")) {
		return "", ErrWebsite
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp4", "127.0.0.1:0")
	if err != nil {
		return "", ErrNetwork
	}
	prefix := "/" + rand.Text() + "/"
	root := prefix + "video" + ext
	p := &webRelay{client: client, source: source, host: ln.Addr().String(), prefix: prefix, root: root, links: map[string]online.Link{root: stream.URL}, expires: stream.ExpiresAt, open: open, fail: fail}
	srv := &http.Server{Handler: p, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16 << 10, ErrorLog: log.New(io.Discard, "", 0), BaseContext: func(net.Listener) context.Context { return ctx }}
	context.AfterFunc(ctx, func() { _ = srv.Close() })
	go srv.Serve(ln)
	return "http://" + p.host + root, nil
}

// ServeHTTP forwards one Range and a small set of response headers. Decoder
// errors, remote headers and original addresses never enter diagnostics.
func (p *webRelay) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	link, ok := p.links[r.RequestURI]
	p.mu.Unlock()
	if !ok || r.Host != p.host || r.Method != "GET" && r.Method != "HEAD" || r.Header.Get("Origin") != "" || len(r.Header.Values("Range")) > 1 {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	failed := func(err error) {
		if r.Context().Err() == nil {
			p.once.Do(func() { p.fail(err) })
		}
	}
	if !p.expires.IsZero() && !time.Now().Before(p.expires) {
		failed(online.ErrExpired)
		w.WriteHeader(http.StatusGone)
		return
	}
	ext := path.Ext(r.RequestURI)
	br := r.Header.Get("Range")
	if ext == ".m3u8" {
		br = ""
	}
	idle := time.AfterFunc(30*time.Second, cancel)
	defer idle.Stop()
	resp, err := p.open(ctx, p.source, link.Raw(), br)
	if err != nil {
		failed(err)
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	base := resp.Request.URL
	if path.Ext(base.Path) != ext || !p.client.AllowedStream(p.source, base.String()) {
		failed(ErrRestricted)
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if ext == ".m3u8" {
		const limit = 1 << 20
		data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
		if err != nil || len(data) > limit {
			failed(ErrWebsite)
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		list, err := p.playlist(base, data, r.RequestURI == p.root)
		if err != nil {
			failed(err)
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", "application/vnd.apple.mpegurl")
		http.ServeContent(w, r, "video.m3u8", time.Time{}, bytes.NewReader(list))
		return
	}
	mime := map[string]string{".mp4": "video/mp4", ".webm": "video/webm", ".ts": "video/mp2t"}[ext]
	reader := bufio.NewReader(resp.Body)
	cr := resp.Header.Get("Content-Range")
	if resp.StatusCode == 206 && !webByteRange.MatchString(cr) {
		failed(ErrWebsite)
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	if resp.StatusCode == 200 || strings.HasPrefix(cr, "bytes 0-") {
		// Reject a playlist or HTML disguised with a media filename. Very small
		// range probes (e.g. bytes=0-1 on AVFoundation) cannot carry a playlist.
		b, _ := reader.Peek(8)
		if len(b) >= 8 && !(ext == ".mp4" && string(b[4:8]) == "ftyp" || ext == ".webm" && string(b[:4]) == "\x1aE\xdf\xa3" || ext == ".ts" && b[0] == 0x47) {
			failed(ErrWebsite)
			w.WriteHeader(http.StatusBadGateway)
			return
		}
	}
	w.Header().Set("Content-Type", mime)
	if resp.ContentLength >= 0 {
		w.Header().Set("Content-Length", strconv.FormatInt(resp.ContentLength, 10))
	}
	if resp.StatusCode == 206 {
		w.Header().Set("Content-Range", cr)
	}
	if resp.StatusCode == 206 || resp.Header.Get("Accept-Ranges") == "bytes" {
		w.Header().Set("Accept-Ranges", "bytes")
	}
	w.WriteHeader(resp.StatusCode)
	if r.Method == "HEAD" {
		return
	}
	buf := make([]byte, 64<<10)
	for {
		n, err := reader.Read(buf)
		if n > 0 {
			idle.Reset(30 * time.Second)
			if _, writeErr := w.Write(buf[:n]); writeErr != nil {
				return
			}
		}
		if err != nil {
			if err != io.EOF {
				failed(ErrNetwork)
			}
			return
		}
	}
}

var (
	webByteRange    = regexp.MustCompile(`^bytes [0-9]+-[0-9]+/(?:[0-9]+|\*)$`)
	webHLSTag       = regexp.MustCompile(`^#EXT-X-(?:(?:VERSION|TARGETDURATION|MEDIA-SEQUENCE|DISCONTINUITY-SEQUENCE):[0-9]+|PLAYLIST-TYPE:VOD|INDEPENDENT-SEGMENTS|DISCONTINUITY|ENDLIST)$`)
	webHLSTime      = regexp.MustCompile(`^#EXTINF:[0-9]+(?:\.[0-9]+)?,`)
	webHLSBandwidth = regexp.MustCompile(`(?:^|,)BANDWIDTH=([1-9][0-9]{0,9})(?:,|$)`)
)

// playlist rebuilds a bounded master or MPEG-TS VOD playlist. Only numeric
// variant bandwidth and durations survive. Reject keys, alternate renditions,
// variables, live reloads and unknown directives rather than following them.
func (p *webRelay) playlist(base *url.URL, data []byte, root bool) ([]byte, error) {
	s := bufio.NewScanner(bytes.NewReader(data))
	if !s.Scan() || s.Text() != "#EXTM3U" {
		return nil, ErrWebsite
	}
	var out bytes.Buffer
	out.WriteString("#EXTM3U\n")
	links := make(map[string]online.Link)
	var want string
	var master, media, end bool
	for s.Scan() {
		line := strings.TrimSpace(s.Text())
		if line == "" {
			continue
		}
		if end {
			return nil, ErrWebsite
		}
		switch {
		case want != "":
			u, err := base.Parse(line)
			if err != nil || strings.HasPrefix(line, "#") || path.Ext(u.Path) != want || !p.client.AllowedStream(p.source, u.String()) {
				return nil, ErrRestricted
			}
			key := fmt.Sprintf("%s%x%s", p.prefix, sha256.Sum256([]byte(u.String())), want)
			links[key] = online.NewLink(u.String())
			out.WriteString(key + "\n")
			want = ""
		case root && !media && strings.HasPrefix(line, "#EXT-X-STREAM-INF:"):
			bw := webHLSBandwidth.FindStringSubmatch(strings.TrimPrefix(line, "#EXT-X-STREAM-INF:"))
			if bw == nil || strings.Contains(line, "URI=") {
				return nil, ErrWebsite
			}
			master, want = true, ".m3u8"
			out.WriteString("#EXT-X-STREAM-INF:BANDWIDTH=" + bw[1] + "\n")
		case !master && webHLSTime.MatchString(line):
			media, want = true, ".ts"
			out.WriteString(webHLSTime.FindString(line) + "\n")
		case webHLSTag.MatchString(line):
			end = line == "#EXT-X-ENDLIST"
			out.WriteString(line + "\n")
		default:
			return nil, ErrWebsite
		}
	}
	if s.Err() != nil || want != "" || len(links) == 0 || media != end || master && len(links) > 24 {
		return nil, ErrWebsite
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for k, v := range links {
		if len(p.links) >= 16384 {
			return nil, ErrWebsite
		}
		p.links[k] = v
	}
	return out.Bytes(), nil
}
