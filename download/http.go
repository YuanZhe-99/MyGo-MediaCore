package download

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"
)

// progress reports durable bytes and an optional total without an upstream URL.
type progress func(int64, int64) error

// directName uses only a safe final segment. The server cannot set a filesystem path via headers.
func directName(raw string) string {
	u, _ := url.Parse(raw)
	n := path.Base(u.Path)
	if !component(n) || !mediaName(n) {
		return "download.mp4"
	}
	return n
}

// mediaName restricts publication to media and subtitle files.
func mediaName(n string) bool {
	switch strings.ToLower(path.Ext(n)) {
	case ".mp4", ".m4v", ".mkv", ".avi", ".mov", ".wmv", ".webm", ".ts", ".m2ts", ".mpg", ".mpeg", ".flv", ".m2v", ".3gp", ".vob", ".ogv", ".rmvb", ".srt", ".vtt", ".ass", ".ssa", ".flac", ".mp3", ".wav", ".m4a", ".opus", ".ogg":
		return true
	}
	return false
}

// strongTag returns a strong entity validator suitable for resuming a partial transfer.
func strongTag(s string) string {
	if len(s) >= 2 && len(s) < 1024 && s[0] == '"' && s[len(s)-1] == '"' && !strings.ContainsAny(s[1:len(s)-1], "\"\n\r") {
		return s
	}
	return ""
}

// rangeTotal requires the exact remaining suffix, never an unrelated partial response.
func rangeTotal(header string, offset, size int64) (int64, error) {
	var start, end, total int64
	if _, e := fmt.Sscanf(header, "bytes %d-%d/%d", &start, &end, &total); e != nil || start != offset || end < start || total <= 0 || end != total-1 || size >= 0 && size != total-start || header != fmt.Sprintf("bytes %d-%d/%d", start, end, total) {
		return 0, ErrTransfer
	}
	return total, nil
}

// direct resumes a private partial file only with a strong validator and a verified Content-Range.
// Side effects: a complete response replaces the partial content only after HTTP validation.
func direct(ctx context.Context, client *http.Client, root *os.Root, raw string, limit int64, report progress) error {
	if _, e := endpoint(raw, false); e != nil {
		return e
	}
	name := directName(raw)
	var offset int64
	var tag string
	if fi, e := root.Lstat(name); e == nil {
		if !fi.Mode().IsRegular() {
			return ErrStorage
		}
		offset = fi.Size()
	} else if !errors.Is(e, os.ErrNotExist) {
		return ErrStorage
	}
	if b, e := root.ReadFile(".validator"); e == nil {
		tag = strongTag(string(b))
	}
	req, e := http.NewRequestWithContext(ctx, "GET", raw, nil)
	if e != nil {
		return ErrInvalid
	}
	req.Header.Set("Accept-Encoding", "identity")
	if offset > 0 && tag != "" {
		req.Header.Set("Range", "bytes="+strconv.FormatInt(offset, 10)+"-")
		req.Header.Set("If-Range", tag)
	}
	resp, e := client.Do(req)
	if e != nil {
		return ErrOffline
	}
	defer resp.Body.Close()
	total := resp.ContentLength
	newTag := strongTag(resp.Header.Get("ETag"))
	switch resp.StatusCode {
	case 206:
		if offset <= 0 || tag == "" || tag != newTag {
			return ErrTransfer
		}
		total, e = rangeTotal(resp.Header.Get("Content-Range"), offset, total)
		if e != nil {
			return e
		}
	case 200:
		offset = 0
	case 416:
		if offset > 0 && newTag != "" && newTag == tag && resp.Header.Get("Content-Range") == fmt.Sprintf("bytes */%d", offset) {
			return report(offset, offset)
		}
		return ErrTransfer
	default:
		return ErrTransfer
	}
	if ce := resp.Header.Get("Content-Encoding"); ce != "" && ce != "identity" {
		return ErrTransfer
	}
	f, e := root.OpenFile(name, os.O_CREATE|os.O_WRONLY, 0600)
	if e != nil {
		return ErrStorage
	}
	defer f.Close()
	if offset == 0 {
		if e = f.Truncate(0); e != nil {
			return ErrStorage
		}
		if e = root.WriteFile(".validator", []byte(newTag), 0600); e != nil {
			return ErrStorage
		}
	} else if _, e = f.Seek(offset, 0); e != nil {
		return ErrStorage
	}
	began, last := time.Now(), time.Time{}
	done := offset
	buf := make([]byte, 128<<10)
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		n, readErr := resp.Body.Read(buf)
		if n > 0 {
			if total >= 0 && int64(n) > total-done {
				return ErrTransfer
			}
			if _, e = f.Write(buf[:n]); e != nil {
				return ErrStorage
			}
			done += int64(n)
			if time.Since(last) >= 300*time.Millisecond {
				if e = report(done, max(total, 0)); e != nil {
					return e
				}
				last = time.Now()
			}
			if limit > 0 {
				delay := time.Duration(float64(done-offset)/float64(limit)*float64(time.Second)) - time.Since(began)
				if delay > 0 {
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-time.After(delay):
					}
				}
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return ErrTransfer
		}
	}
	if done == 0 || total >= 0 && done != total {
		return ErrTransfer
	}
	if e = f.Sync(); e != nil {
		return ErrStorage
	}
	return report(done, done)
}

// localBridge allows an owned engine to fetch exactly one prevalidated source through Go.
// Notes: no generic proxy, caller-selected upstream, forwarded credentials or redirects.
func localBridge(ctx context.Context, handler http.HandlerFunc) (string, func(), error) {
	l, e := net.Listen("tcp4", "127.0.0.1:0")
	if e != nil {
		return "", nil, ErrEngine
	}
	token := "/" + NewID()
	addr := l.Addr().String()
	srv := &http.Server{BaseContext: func(net.Listener) context.Context { return ctx }, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 15 * time.Second, MaxHeaderBytes: 16 << 10, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host != addr || r.URL.Path != token || r.Method != "GET" && r.Method != "HEAD" {
			http.NotFound(w, r)
			return
		}
		handler(w, r)
	})}
	go func() { _ = srv.Serve(l) }()
	return "http://" + addr + token, func() { _ = srv.Close(); _ = l.Close() }, nil
}

// directBridge streams a public source to the private engine with strict range and identity checks.
func directBridge(ctx context.Context, client *http.Client, source string, root *os.Root) (string, func(), error) {
	if _, e := endpoint(source, false); e != nil {
		return "", nil, e
	}
	var mu sync.Mutex
	var tag string
	if b, e := root.ReadFile(".validator"); e == nil {
		tag = strongTag(string(b))
	}
	if tag == "" {
		// An interrupted task has no trustworthy resume point without a strong validator.
		// Clear both files only before handing this private directory to a new worker.
		name := directName(source)
		for _, partial := range []string{name + ".aria2", name} {
			if e := root.Remove(partial); e != nil && !errors.Is(e, os.ErrNotExist) {
				return "", nil, ErrStorage
			}
		}
	}
	return localBridge(ctx, func(w http.ResponseWriter, r *http.Request) {
		req, e := http.NewRequestWithContext(r.Context(), r.Method, source, nil)
		if e != nil {
			w.WriteHeader(400)
			return
		}
		req.Header.Set("Accept-Encoding", "identity")
		rng := r.Header.Get("Range")
		mu.Lock()
		saved := tag
		mu.Unlock()
		if rng != "" {
			req.Header.Set("Range", rng)
			if saved != "" {
				req.Header.Set("If-Range", saved)
			}
		}
		resp, e := client.Do(req)
		if e != nil {
			w.WriteHeader(502)
			return
		}
		defer resp.Body.Close()
		if resp.StatusCode != 200 && resp.StatusCode != 206 {
			w.WriteHeader(502)
			return
		}
		et := strongTag(resp.Header.Get("ETag"))
		mu.Lock()
		if tag != "" && et != tag {
			// Reject the current range and invalidate the resume point for an explicit retry.
			// Keep tag in memory so concurrent requests cannot splice the new entity into this one.
			_ = root.Remove(".validator")
			mu.Unlock()
			w.WriteHeader(412)
			return
		}
		if tag == "" && et != "" {
			if e = root.WriteFile(".validator", []byte(et), 0600); e != nil {
				mu.Unlock()
				w.WriteHeader(500)
				return
			}
			tag = et
		}
		mu.Unlock()
		for _, h := range []string{"Content-Range", "Accept-Ranges", "Content-Length", "ETag", "Last-Modified"} {
			if v := resp.Header.Get(h); v != "" {
				w.Header().Set(h, v)
			}
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.WriteHeader(resp.StatusCode)
		if r.Method == "GET" {
			if _, e = io.Copy(w, resp.Body); e != nil {
				panic(http.ErrAbortHandler)
			}
		}
	})
}
