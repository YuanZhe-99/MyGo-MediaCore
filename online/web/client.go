// Package web provides optional HTTPS sessions and playback relays for host-defined sources.
package web

import (
	"bytes"
	"context"
	"errors"
	"image"
	_ "image/jpeg"
	_ "image/png"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/netip"
	"net/url"
	"path"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/online"
	_ "golang.org/x/image/webp"
	"golang.org/x/net/html"
	"golang.org/x/net/publicsuffix"
)

// Errors identify recoverable states without retaining URLs or site responses.
var (
	ErrDisabled     = errors.New("web: source disabled")
	ErrVerification = errors.New("web: verification required")
	ErrRestricted   = errors.New("web: restricted access")
	ErrWebsite      = errors.New("web: website playback only")
	ErrLayout       = errors.New("web: page format changed")
	ErrNetwork      = errors.New("web: connection failed")
	// ErrNoRenderer permits direct reads only when no browser request was started.
	ErrNoRenderer = errors.New("web: isolated browser unavailable")
)

// readySelectorKey scopes a host's optional card selector to one document read.
type readySelectorKey struct{}

// WithReadySelector asks a browser renderer to wait briefly for asynchronously inserted content.
func WithReadySelector(ctx context.Context, selector string) context.Context {
	return context.WithValue(ctx, readySelectorKey{}, selector)
}

// ReadySelector returns the host's CSS selector, or an empty string for immediate reads.
func ReadySelector(ctx context.Context) string {
	s, _ := ctx.Value(readySelectorKey{}).(string)
	return s
}

// Status records only a completed page request and its sanitized result.
type Status struct {
	Enabled bool
	Checked time.Time
	Err     error
}

// Client synchronizes per-source opt-in and session replacement across UI workers.
type Client struct {
	// RenderPage is installed by the graphical host before the first request.
	// It loads one film document with the system browser's native user agent.
	RenderPage func(context.Context, string, []*http.Cookie) (string, string, int, error)
	mu         sync.Mutex
	domains    map[string]string
	sites      map[string]*session
	Transport  http.RoundTripper
	Now        func() time.Time
	policies   map[string]Site
	pageGuard  func(string, *url.URL, *url.URL, string) error
	UserAgent  string
}

// Site describes one application-defined origin. Asset hosts must be explicitly
// approved. PathKey maps site-specific routing prefixes to stable logical paths.
type Site struct {
	Domain                                  string
	Editable, Render, AllowRedirects, Media bool
	AllowAsset                              func(origin, host string, role Purpose) bool
	PathKey                                 func(path string) string
}

// New copies the host policy and creates no active sessions. Configure RenderPage,
// UserAgent and Now before use. Transport defaults to checked public HTTPS and
// should only be replaced with a trusted, isolated test transport.
func New(policies map[string]Site) *Client {
	return &Client{policies: maps.Clone(policies), sites: make(map[string]*session), domains: make(map[string]string), Transport: safeTransport(), Now: time.Now, UserAgent: "MediaCore"}
}

// SetPageGuard installs optional host-specific navigation and language checks before the first request.
// The callback reads immutable addresses, is safe for concurrent use and returns only sanitized errors.
func (c *Client) SetPageGuard(guard func(source string, requested, actual *url.URL, language string) error) {
	c.pageGuard = guard
}

// CheckPage checks both addresses against the active origin before applying the host page policy.
func (c *Client) CheckPage(source, requested, actual, language string) error {
	from, err := url.Parse(requested)
	to, parseErr := url.Parse(actual)
	origin := c.Name(source)
	site := c.policies[source]
	if err != nil || parseErr != nil || !site.Allows(origin, from, Page) || !site.Allows(origin, to, Page) {
		return ErrRestricted
	}
	if c.pageGuard != nil {
		return c.pageGuard(source, from, to, language)
	}
	return nil
}

var domainLabel = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$`)

// DomainName normalizes a bare public DNS name or HTTPS origin. An empty setting
// restores the default. Every connection also checks the resolved addresses.
func (site Site) DomainName(value string) (string, bool) {
	if !site.Editable {
		return "", false
	}
	host := strings.ToLower(strings.TrimSpace(value))
	if host == "" {
		return site.Domain, true
	}
	host = strings.TrimSuffix(strings.TrimPrefix(host, "https://"), "/")
	labels := strings.Split(host, ".")
	if len(host) > 253 || len(labels) < 2 {
		return "", false
	}
	for _, label := range labels {
		if !domainLabel.MatchString(label) {
			return "", false
		}
	}
	suffix, icann := publicsuffix.PublicSuffix(host)
	return host, icann && suffix != host
}

// Name returns the active origin host for this profile.
func (c *Client) Name(source string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if h := c.domains[source]; h != "" {
		return h
	}
	return c.policies[source].Domain
}

// Website returns the configured HTTPS landing page.
func (c *Client) Website(source string) string {
	if host := c.Name(source); host != "" {
		return "https://" + host + "/"
	}
	return ""
}

// SetDomain retires the old site's requests, cookies and learned paths before
// replacing its origin. The caller explicitly starts a fresh session if enabled.
func (c *Client) SetDomain(source, value string) bool {
	host, ok := c.policies[source].DomainName(value)
	if !ok {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.domains[source] == host || c.domains[source] == "" && host == c.policies[source].Domain {
		return true
	}
	if s := c.sites[source]; s != nil && s.cancel != nil {
		s.cancel()
	}
	delete(c.sites, source)
	c.domains[source] = host
	return true
}

// session owns one source's in-memory cookies, cancellation and request ordering.
type session struct {
	Status
	paths      map[string]string
	ctx        context.Context
	cancel     context.CancelFunc
	jar        http.CookieJar
	generation uint64
	sequence   uint64
}

// nextSession prevents reuse of a previous client's cursor after a profile change.
var nextSession atomic.Uint64

// sessionKey binds page reads to the exact session that authorized the operation.
type sessionKey struct{}

// SetEnabled starts an empty session on opt-in. Revocation cancels even in-flight
// transfers. A subsequent opt-in cannot inherit cookies or pending results.
func (c *Client) SetEnabled(source string, enabled bool) {
	if c.policies[source].Domain == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.sites[source]
	if s != nil && s.Enabled == enabled {
		return
	}
	if s != nil && s.cancel != nil {
		s.cancel()
	}
	s = &session{Status: Status{Enabled: enabled}, generation: nextSession.Add(1)}
	if enabled {
		s.ctx, s.cancel = context.WithCancel(context.Background())
		s.jar, _ = cookiejar.New(&cookiejar.Options{PublicSuffixList: publicsuffix.List})
	}
	c.sites[source] = s
}

// Status returns a snapshot without making a probe or disclosing credentials.
func (c *Client) Status(source string) Status {
	c.mu.Lock()
	defer c.mu.Unlock()
	if s := c.sites[source]; s != nil {
		return s.Status
	}
	return Status{}
}

// Enabled reports the local permission for this source and profile.
func (c *Client) Enabled(source string) bool { return c.Status(source).Enabled }

// pageChallenge retains only a redacted link to the original page and its opt-in
// generation. Status and diagnostics receive just the public failure category.
type pageChallenge struct {
	reason     error
	source     string
	target     online.Link
	generation uint64
	used       bool // protected by the owning client's mutex
}

// Error excludes the requested page, which may contain a private search.
func (p *pageChallenge) Error() string { return p.reason.Error() }

// Unwrap preserves the login and human-verification categories for the host.
func (p *pageChallenge) Unwrap() error { return p.reason }

// Verification returns the interrupted page and a one-use callback for cookies
// from an isolated, visible window. Applying cookies never marks a page as read.
// The caller retries the original operation only while its view is still active.
func (c *Client) Verification(err error) (online.Link, func([]*http.Cookie) bool) {
	var p *pageChallenge
	if !errors.As(err, &p) {
		return online.Link{}, nil
	}
	u, err := url.Parse(p.target.Raw())
	if err != nil || !c.policies[p.source].Allows(c.Name(p.source), u, Page) {
		return online.Link{}, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.sites[p.source]
	if s == nil || !s.Enabled || s.generation != p.generation || p.used {
		return online.Link{}, nil
	}
	return p.target, func(values []*http.Cookie) bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.sites[p.source] != s || p.used {
			return false
		}
		p.used = true
		var accepted []*http.Cookie
		now := c.Now()
		for _, v := range values {
			if v == nil || !strings.EqualFold(strings.TrimPrefix(v.Domain, "."), u.Hostname()) || !v.Expires.IsZero() && !v.Expires.After(now) || v.Valid() != nil {
				continue
			}
			// Narrow domain cookies to the one approved page host. Keep the path
			// and expiry. Artwork, playback reads and Fetch never use this jar.
			cookie := *v
			cookie.Domain, cookie.Secure = "", true
			if cookie.Path == "" {
				cookie.Path = "/"
			}
			accepted = append(accepted, &cookie)
		}
		s.jar.SetCookies(u, accepted)
		return true
	}
}

// Special-use ranges that are nominally global unicast include documentation,
// shared, benchmarking, transition and protocol assignment addresses.
var special = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"), netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("192.0.0.0/24"), netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("192.88.99.0/24"), netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"), netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("240.0.0.0/4"), netip.MustParsePrefix("2001::/23"),
	netip.MustParsePrefix("2001:db8::/32"), netip.MustParsePrefix("2002::/16"),
	netip.MustParsePrefix("3fff::/20"),
}

// publicIP restricts actual dial targets, including IPv4-mapped addresses.
func publicIP(ip netip.Addr) bool {
	ip = ip.Unmap()
	if !ip.IsGlobalUnicast() || ip.IsPrivate() || ip.Zone() != "" || ip.Is6() && ip.As16()[0]&0xe0 != 0x20 {
		return false
	}
	for _, prefix := range special {
		if prefix.Contains(ip) {
			return false
		}
	}
	return true
}

// safeTransport dials the checked numeric answer directly. TLS still verifies
// the original hostname. Environment proxies cannot replace the destination.
func safeTransport() *http.Transport {
	return &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			host, port, err := net.SplitHostPort(addr)
			if err != nil || port != "443" {
				return nil, ErrRestricted
			}
			ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
			if err != nil || len(ips) == 0 {
				return nil, ErrNetwork
			}
			for _, ip := range ips {
				if !publicIP(ip) {
					return nil, ErrRestricted
				}
			}
			dialer := net.Dialer{Timeout: 6 * time.Second}
			for _, ip := range ips {
				conn, err := dialer.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
				if err == nil {
					return conn, nil
				}
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
			}
			return nil, ErrNetwork
		},
		TLSHandshakeTimeout: 8 * time.Second, ResponseHeaderTimeout: 15 * time.Second,
		IdleConnTimeout: 30 * time.Second, MaxConnsPerHost: 6, MaxResponseHeaderBytes: 64 << 10,
	}
}

// Purpose distinguishes HTML from credential-free image and playback requests.
type Purpose int

const (
	Page Purpose = iota
	Cover
	Stream
)

// Allows checks a URL against the profile origin and role-specific asset hosts.
func (site Site) Allows(origin string, u *url.URL, role Purpose) bool {
	if u == nil || site.Domain == "" || origin == "" || u.Scheme != "https" || u.User != nil || u.Fragment != "" || u.Opaque != "" || u.Host == "" || u.Host != u.Hostname() || len(u.String()) > 8192 || strings.ContainsAny(u.Path, "\\\r\n\x00") {
		return false
	}
	for _, part := range strings.Split(u.Path, "/") {
		if part == ".." || part == "." {
			return false
		}
	}
	host := u.Host
	if role == Page {
		return host == origin
	}
	if !site.Media {
		return false
	}
	if role == Cover {
		switch strings.ToLower(path.Ext(u.Path)) {
		case ".jpg", ".jpeg", ".png", ".webp":
		default:
			return false
		}
	} else if role != Stream {
		return false
	}
	if host != origin && (site.AllowAsset == nil || !site.AllowAsset(origin, host, role)) {
		return false
	}
	if role == Cover {
		return true
	}
	switch strings.ToLower(path.Ext(u.Path)) {
	case ".mp4", ".webm", ".m3u8", ".ts", ".m4s":
		return true
	}
	return false
}

// AllowedPage checks an initial website address against the configured HTTPS origin.
func (c *Client) AllowedPage(source, raw string) bool {
	u, err := url.Parse(raw)
	return err == nil && c.policies[source].Allows(c.Name(source), u, Page)
}

// AllowedStream applies the current origin policy to relay and playlist URLs.
func (c *Client) AllowedStream(source, raw string) bool {
	u, err := url.Parse(raw)
	return err == nil && c.policies[source].Allows(c.Name(source), u, Stream)
}

// responseBody ends the revocation subscription when the caller closes a stream.
type responseBody struct {
	io.ReadCloser
	done func()
}

// Close releases the underlying body and cancels its request context.
func (b responseBody) Close() error { b.done(); return b.ReadCloser.Close() }

var singleRange = regexp.MustCompile(`^bytes=([0-9]{1,19}-[0-9]{0,19}|-[0-9]{1,19})$`)

// OpenStream opens an explicitly selected stream or its range for playback.
// The caller closes Body and must never pass remote manifests directly to a decoder.
func (c *Client) OpenStream(ctx context.Context, source, raw, byteRange string) (*http.Response, error) {
	if byteRange != "" && !singleRange.MatchString(byteRange) {
		return nil, online.ErrInvalid
	}
	return c.get(ctx, source, raw, Stream, byteRange)
}

// get allows no referrers, client-supplied headers or cross-role redirects.
func (c *Client) get(ctx context.Context, source, raw string, role Purpose, byteRange string) (*http.Response, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	u, err := url.Parse(raw)
	c.mu.Lock()
	s := c.sites[source]
	c.mu.Unlock()
	origin := c.Name(source)
	if err != nil || !c.policies[source].Allows(origin, u, role) {
		return nil, ErrRestricted
	}
	if expected, ok := ctx.Value(sessionKey{}).(*session); ok && s != expected {
		return nil, context.Canceled
	}
	if s == nil || !s.Enabled {
		return nil, ErrDisabled
	}
	var rejected error
	client := http.Client{Transport: c.Transport, CheckRedirect: func(req *http.Request, via []*http.Request) error {
		if len(via) > 4 || !c.policies[source].Allows(origin, req.URL, role) {
			return ErrRestricted
		}
		req.Header.Del("Referer")
		if role == Page && (strings.HasPrefix(req.URL.Path, "/login") || strings.HasPrefix(req.URL.Path, "/signin")) {
			return online.ErrUnauthorized
		}
		if role == Page && c.pageGuard != nil {
			rejected = c.pageGuard(source, u, req.URL, "")
			if rejected != nil {
				return rejected
			}
		}
		if role == Page && !c.policies[source].AllowRedirects && (strings.TrimRight(req.URL.Path, "/") != strings.TrimRight(u.Path, "/") || req.URL.Query().Encode() != u.Query().Encode()) {
			return ErrRestricted
		}
		return nil
	}}
	if role == Page {
		client.Jar = s.jar
	}
	if role != Stream {
		client.Timeout = 18 * time.Second
	}
	requestCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(s.ctx, cancel)
	done := func() { stop(); cancel() }
	req, err := http.NewRequestWithContext(requestCtx, http.MethodGet, raw, nil)
	if err != nil {
		done()
		return nil, online.ErrInvalid
	}
	req.Header.Set("User-Agent", c.UserAgent)
	if byteRange != "" {
		req.Header.Set("Range", byteRange)
	}
	resp, err := client.Do(req)
	if err != nil {
		done()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if s.ctx.Err() != nil {
			return nil, context.Canceled
		}
		if rejected != nil {
			return nil, rejected
		}
		if errors.Is(err, ErrRestricted) {
			return nil, ErrRestricted
		}
		if errors.Is(err, online.ErrUnauthorized) {
			return nil, online.ErrUnauthorized
		}
		return nil, ErrNetwork
	}
	resp.Body = responseBody{resp.Body, done}
	switch {
	case strings.EqualFold(resp.Header.Get("Cf-Mitigated"), "challenge"):
		err = ErrVerification
	case resp.StatusCode == http.StatusUnauthorized:
		err = online.ErrUnauthorized
	case resp.StatusCode == http.StatusTooManyRequests:
		err = online.ErrRateLimited
	case resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusGone:
		err = online.ErrNotFound
	case resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusUnavailableForLegalReasons:
		err = ErrRestricted
	case resp.StatusCode == http.StatusOK || role == Stream && resp.StatusCode == http.StatusPartialContent:
		return resp, nil
	default:
		err = ErrNetwork
	}
	if role == Page && (resp.StatusCode == 403 || resp.StatusCode == 503) {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		if verification(b) {
			err = ErrVerification
		}
	}
	resp.Body.Close()
	return nil, err
}

// verification recognizes challenge pages without invoking any scripts.
func verification(b []byte) bool {
	text := strings.ToLower(string(b))
	for _, marker := range []string{"_cf_chl_opt", "cf-chl-", "<title>just a moment", "<title>attention required", "verify you are human", "<title>captcha", "<title>security verification"} {
		if strings.Contains(text, marker) {
			return true
		}
	}
	return false
}

// read bounds decoded bytes and strips errors from the remote connection.
func (c *Client) read(ctx context.Context, source, raw string, role Purpose, limit int64) ([]byte, *url.URL, error) {
	r, err := c.get(ctx, source, raw, role, "")
	if err != nil {
		return nil, nil, err
	}
	defer r.Body.Close()
	if r.ContentLength > limit {
		return nil, nil, ErrLayout
	}
	contentType := strings.ToLower(r.Header.Get("Content-Type"))
	if strings.HasPrefix(contentType, "video/") || strings.HasPrefix(contentType, "audio/") || strings.Contains(contentType, "bittorrent") {
		return nil, nil, ErrRestricted
	}
	b, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
	if ctx.Err() != nil {
		return nil, nil, ctx.Err()
	}
	if err != nil {
		return nil, nil, ErrNetwork
	}
	if int64(len(b)) > limit {
		return nil, nil, ErrLayout
	}
	return b, r.Request.URL, nil
}

// Cover returns bounded image data after validating the actual format and dimensions.
func (c *Client) Cover(ctx context.Context, source string, link online.Link) ([]byte, error) {
	b, _, err := c.read(ctx, source, link.Raw(), Cover, 5<<20)
	if err != nil {
		return nil, err
	}
	cfg, format, err := image.DecodeConfig(bytes.NewReader(b))
	if err != nil || format != "jpeg" && format != "png" && format != "webp" || cfg.Width <= 0 || cfg.Height <= 0 || cfg.Width > 8192 || cfg.Height > 8192 || cfg.Width*cfg.Height > 12_000_000 {
		return nil, ErrLayout
	}
	return b, nil
}

// filmDocument bounds the browser engine's result before parsing it. Browser
// failures do not silently resubmit a search through another network client.
func (c *Client) filmDocument(ctx context.Context, source, raw string) ([]byte, *url.URL, error) {
	u, err := url.Parse(raw)
	origin := c.Name(source)
	if err != nil || !c.policies[source].Allows(origin, u, Page) {
		return nil, nil, ErrRestricted
	}
	ctx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip", origin)
	if err != nil || len(ips) == 0 {
		return nil, nil, ErrNetwork
	}
	for _, ip := range ips {
		if !publicIP(ip) {
			return nil, nil, ErrRestricted
		}
	}
	s := ctx.Value(sessionKey{}).(*session)
	body, final, status, err := c.RenderPage(ctx, raw, s.jar.Cookies(u))
	if err != nil {
		return nil, nil, err
	}
	return browserDocument(c.policies[source], origin, body, final, status)
}

// browserDocument validates the destination and maps browser navigation errors
// before any page is allowed to contribute film or playback links.
func browserDocument(site Site, origin, body, final string, status int) ([]byte, *url.URL, error) {
	base, err := url.Parse(final)
	if err != nil || !site.Allows(origin, base, Page) {
		return nil, nil, ErrRestricted
	}
	if len(body) > 4<<20 {
		return nil, nil, ErrLayout
	}
	b := []byte(body)
	switch {
	case verification(b):
		return nil, nil, ErrVerification
	case status == 401 || strings.HasPrefix(base.Path, "/login") || strings.HasPrefix(base.Path, "/signin"):
		return nil, nil, online.ErrUnauthorized
	case status == 403 || status == 451:
		return nil, nil, ErrRestricted
	case status == 429:
		return nil, nil, online.ErrRateLimited
	case status == 404 || status == 410:
		return nil, nil, online.ErrNotFound
	case status >= 400:
		return nil, nil, ErrNetwork
	}
	return b, base, nil
}

// Document parses one browser-rendered film page or a direct HTML response.
func (c *Client) Document(ctx context.Context, source, raw string) (*html.Node, *url.URL, error) {
	s, _ := ctx.Value(sessionKey{}).(*session)
	c.mu.Lock()
	active := s != nil && c.sites[source] == s && s.Enabled
	c.mu.Unlock()
	if !active {
		return nil, nil, ErrDisabled
	}
	var b []byte
	var u *url.URL
	var err error
	render := c.RenderPage != nil && c.policies[source].Render
	if render {
		b, u, err = c.filmDocument(ctx, source, raw)
	}
	if !render || err == ErrNoRenderer {
		b, u, err = c.read(ctx, source, raw, Page, 4<<20)
		if err == nil && verification(b) {
			err = ErrVerification
		}
	}
	if err == ErrVerification || err == online.ErrUnauthorized {
		s := ctx.Value(sessionKey{}).(*session)
		return nil, nil, &pageChallenge{reason: err, source: source, target: online.NewLink(raw), generation: s.generation}
	}
	if err != nil {
		return nil, nil, err
	}
	root, err := html.Parse(bytes.NewReader(b))
	if err != nil {
		return nil, nil, ErrLayout
	}
	if ctx.Err() != nil {
		return nil, nil, ctx.Err()
	}
	if c.pageGuard != nil {
		var lang string
		for child := root.FirstChild; child != nil; child = child.NextSibling {
			if child.Type == html.ElementNode && child.Data == "html" {
				lang = Attr(child, "lang")
				break
			}
		}
		if err := c.CheckPage(source, raw, u.String(), lang); err != nil {
			return nil, nil, err
		}
	}
	c.rememberPaths(ctx, source, u, root)
	return root, u, nil
}

// Request scopes a page read and result to one opt-in and one caller context.
// An older completion cannot replace the status of a newer operation.
func Request[T any](ctx context.Context, c *Client, source string, load func(context.Context, uint64) (T, error)) (T, error) {
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if c.policies[source].Domain == "" {
		return zero, online.ErrUnsupported
	}
	c.mu.Lock()
	s := c.sites[source]
	if s == nil || !s.Enabled {
		c.mu.Unlock()
		return zero, ErrDisabled
	}
	s.sequence++
	seq := s.sequence
	c.mu.Unlock()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(s.ctx, cancel)
	defer stop()
	value, err := load(context.WithValue(ctx, sessionKey{}, s), s.generation)
	c.mu.Lock()
	defer c.mu.Unlock()
	if ctx.Err() != nil {
		return zero, ctx.Err()
	}
	if c.sites[source] != s {
		return zero, context.Canceled
	}
	if seq == s.sequence && err != online.ErrInvalid && err != online.ErrUnsupported {
		s.Checked = c.Now()
		s.Err = err
		if challenge, ok := err.(*pageChallenge); ok {
			s.Err = challenge.reason
		}
	}
	if err != nil {
		return zero, err
	}
	return value, nil
}

// PageAddress uses the path advertised by this session, keeping the requested
// query and configured host independent of the links in the document.
func (c *Client) PageAddress(source string, address *url.URL) string {
	value := *address
	u := &value
	u.Host = c.Name(source)
	c.mu.Lock()
	var learned string
	if s := c.sites[source]; s != nil && c.policies[source].PathKey != nil {
		learned = s.paths[c.policies[source].PathKey(u.Path)]
	}
	c.mu.Unlock()
	if learned != "" {
		next := *u
		next.Path, next.RawPath = learned, ""
		if c.pageGuard == nil || c.pageGuard(source, u, &next, "") == nil {
			return next.String()
		}
	}
	return u.String()
}

// navigableLink excludes document metadata, alternate locales and inactive markup from route learning.
func navigableLink(el *html.Node) bool {
	if el.Type != html.ElementNode || el.Data != "a" && el.Data != "link" || Attr(el, "hreflang") != "" {
		return false
	}
	rels := strings.Fields(strings.ToLower(Attr(el, "rel")))
	if slices.Contains(rels, "alternate") || slices.Contains(rels, "canonical") || el.Data == "link" && !slices.Contains(rels, "next") {
		return false
	}
	for n := el; n != nil; n = n.Parent {
		switch n.Data {
		case "template", "noscript", "script", "style":
			return false
		}
		for _, a := range n.Attr {
			if a.Key == "hidden" || a.Key == "inert" || a.Key == "aria-hidden" && a.Val == "true" {
				return false
			}
		}
	}
	return true
}

// rememberPaths stores only same-origin routing paths, never query values,
// cookies or arbitrary redirect targets. Revocation discards the entire map.
func (c *Client) rememberPaths(ctx context.Context, source string, base *url.URL, root *html.Node) {
	s, _ := ctx.Value(sessionKey{}).(*session)
	if s == nil || c.policies[source].PathKey == nil {
		return
	}
	paths := make(map[string]string)
	for el := range root.Descendants() {
		if !navigableLink(el) {
			continue
		}
		u := Resolve(base, Attr(el, "href"))
		if !c.policies[source].Allows(base.Host, u, Page) || len(u.Path) > 1024 || c.pageGuard != nil && c.pageGuard(source, base, u, "") != nil {
			continue
		}
		key := c.policies[source].PathKey(u.Path)
		if key != "" && key != strings.TrimRight(u.Path, "/") && paths[key] == "" {
			paths[key] = u.Path
		}
		if len(paths) >= 1024 {
			break
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.sites[source] != s {
		return
	}
	if s.paths == nil || len(s.paths)+len(paths) > 4096 {
		s.paths = make(map[string]string)
	}
	for k, v := range paths {
		s.paths[k] = v
	}
}

// Resolve joins a site-relative link without trusting its result.
func Resolve(base *url.URL, raw string) *url.URL {
	if raw == "" || len(raw) > 8192 {
		return nil
	}
	u, err := base.Parse(raw)
	if err != nil {
		return nil
	}
	return u
}

// Attr returns the first nonempty attribute in preference order.
func Attr(node *html.Node, keys ...string) string {
	for _, key := range keys {
		for _, a := range node.Attr {
			if a.Key == key && a.Val != "" {
				return strings.TrimSpace(a.Val)
			}
		}
	}
	return ""
}
