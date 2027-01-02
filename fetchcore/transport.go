package fetchcore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"

	"errors"
	"fmt"

	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"

	"strings"
	"sync"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"golang.org/x/net/html"
)

// NewSafeHTTPClient returns an HTTP client configured for compliant metadata
// requests: bounded timeout, at most 3 redirects, and an honest User-Agent.
func NewSafeHTTPClient(timeout time.Duration) *http.Client {
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	return &http.Client{
		Timeout: timeout,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 3 {
				return errors.New("fetch: too many redirects")
			}
			if len(via) != 0 && !strings.EqualFold(origin(req.URL), origin(via[0].URL)) {
				for _, name := range []string{"Cookie", "Authorization", "ApiKey", "X-Api-Key"} {
					if via[0].Header.Get(name) != "" {
						return http.ErrUseLastResponse
					}
				}
			}
			return nil
		},
	}
}

// HostRateLimiter enforces a minimum interval between outbound requests to the
// same host without global contention.
type HostRateLimiter struct {
	mu       sync.Mutex
	minGap   time.Duration
	lastSeen map[string]time.Time
}

// NewHostRateLimiter returns a limiter spacing requests per host by minGap.
func NewHostRateLimiter(minGap time.Duration) *HostRateLimiter {
	if minGap <= 0 {
		minGap = 500 * time.Millisecond
	}
	return &HostRateLimiter{minGap: minGap, lastSeen: map[string]time.Time{}}
}

// SetMinGap updates the minimum per-host interval applied to subsequent requests.
// Inputs: d, minimum interval (> 0; non-positive values keep the existing gap).
func (l *HostRateLimiter) SetMinGap(d time.Duration) {
	if l == nil || d <= 0 {
		return
	}
	l.mu.Lock()
	l.minGap = d
	l.mu.Unlock()
}

// MinGap returns the current minimum per-host request interval.
func (l *HostRateLimiter) MinGap() time.Duration {
	if l == nil {
		return 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.minGap
}

// ChallengeError wraps ErrAccessBlocked with the blocked site identifier,
// target URL, HTTP status, and whether the response presented an interactive
// human-verification or CAPTCHA challenge that the user may choose to complete
// in their own browser.
type ChallengeError struct {
	SiteID      string
	URL         string
	Status      int
	IsChallenge bool
}

func (e *ChallengeError) Error() string {
	if e == nil {
		return ErrAccessBlocked.Error()
	}
	if e.IsChallenge {
		return ErrAccessBlocked.Error() + " (challenge)"
	}
	return ErrAccessBlocked.Error()
}

func (e *ChallengeError) Unwrap() error { return ErrAccessBlocked }

// Wait blocks until host may be contacted again or ctx is cancelled.
func (l *HostRateLimiter) Wait(ctx context.Context, host string) error {
	if l == nil || host == "" {
		return nil
	}
	l.mu.Lock()
	now := time.Now()
	wait := time.Duration(0)
	if prev, ok := l.lastSeen[host]; ok {
		if gap := l.minGap - now.Sub(prev); gap > 0 {
			wait = gap
		}
	}
	l.lastSeen[host] = now.Add(wait)
	l.mu.Unlock()
	if wait <= 0 {
		return nil
	}
	t := time.NewTimer(wait)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

const (
	defaultMetadataMaxBytes = 2 << 20
)

func DoMetadataGET(ctx context.Context, cli *http.Client, lim *HostRateLimiter, rawURL string, headers map[string]string) ([]byte, error) {
	return DoMetadataGETWithLimit(ctx, cli, lim, rawURL, headers, defaultMetadataMaxBytes)
}

// DoMetadataGETWithLimit fetches rawURL over HTTP(S) with per-host rate limiting,
// honest error classification, and an upper cap of maxBytes on the response body.
// Inputs: ctx, optional cli and lim, rawURL, optional headers, and maxBytes (>0).
// Returns: response bytes (up to maxBytes) or a classified fetch error.
func DoMetadataGETWithLimit(ctx context.Context, cli *http.Client, lim *HostRateLimiter, rawURL string, headers map[string]string, maxBytes int64) ([]byte, error) {
	if cli == nil {
		cli = NewSafeHTTPClient(10 * time.Second)
	}
	if maxBytes <= 0 {
		maxBytes = defaultMetadataMaxBytes
	}
	u, err := url.Parse(rawURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil {
		return nil, ErrLayoutChanged
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := lim.Wait(ctx, strings.ToLower(u.Host)); err != nil {
		return nil, err
	}
	auth, temporary := ctx.Value(sessionKey{}).(retrySession)
	if temporary && auth.read != nil {
		if !strings.EqualFold(origin(u), auth.origin) || u.Fragment != "" {
			return nil, ErrAccessBlocked
		}
		maxBytes = min(maxBytes, defaultMetadataMaxBytes)
		readCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		text, status, err := auth.read(readCtx, rawURL, maxBytes)
		if readCtx.Err() != nil {
			return nil, readCtx.Err()
		}
		if err != nil {
			return nil, err
		}
		if int64(len(text)) > maxBytes {
			return nil, ErrLayoutChanged
		}
		if status == 0 {
			status = http.StatusOK
		}
		return classifyMetadata(rawURL, status, []byte(text))
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", domain.Current().RegistryName+"/"+domain.Current().Version)
	req.Header.Set("Accept", "application/json, text/html;q=0.9")
	for k, v := range headers {
		if v != "" {
			req.Header.Set(k, v)
		}
	}
	if temporary && strings.EqualFold(origin(u), auth.origin) {
		req.Header.Set("Cookie", auth.cookie)
		// A host-supplied client may have a less restrictive redirect policy.
		copy := *cli
		copy.Jar = nil
		copy.CheckRedirect = func(next *http.Request, via []*http.Request) error {
			if !strings.EqualFold(origin(next.URL), auth.origin) {
				return http.ErrUseLastResponse
			}
			if cli.CheckRedirect != nil {
				return cli.CheckRedirect(next, via)
			}
			if len(via) >= 3 {
				return http.ErrUseLastResponse
			}
			return nil
		}
		return readMetadata(&copy, req, rawURL, maxBytes)
	}
	return readMetadata(cli, req, rawURL, maxBytes)
}

// readMetadata classifies access gates before returning a bounded response body.
func readMetadata(cli *http.Client, req *http.Request, rawURL string, maxBytes int64) ([]byte, error) {
	resp, err := cli.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if strings.EqualFold(resp.Header.Get("Cf-Mitigated"), "challenge") {
		return nil, &ChallengeError{URL: rawURL, Status: resp.StatusCode, IsChallenge: true}
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		maxBytes = min(maxBytes, 64<<10)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		if err != nil {
			return nil, err
		}
		if int64(len(data)) > maxBytes {
			return nil, ErrLayoutChanged
		}
	}
	return classifyMetadata(rawURL, resp.StatusCode, data)
}

// classifyMetadata applies the same access rules to the HTTP client and a user-approved browser.
func classifyMetadata(rawURL string, status int, data []byte) ([]byte, error) {
	switch status {
	case http.StatusUnauthorized:
		return nil, ErrUnauthorized
	case http.StatusForbidden, http.StatusServiceUnavailable:
		challenge := IsChallengePage(string(data))
		if !challenge && status == http.StatusServiceUnavailable {
			return nil, ErrRateLimited
		}
		return nil, &ChallengeError{URL: rawURL, Status: status, IsChallenge: challenge}
	case http.StatusUnavailableForLegalReasons:
		return nil, &ChallengeError{URL: rawURL, Status: status, IsChallenge: false}
	case http.StatusNotFound, http.StatusGone:
		return nil, ErrNotFound
	case http.StatusTooManyRequests:
		return nil, ErrRateLimited
	}
	if status < 200 || status >= 300 {
		return nil, fmt.Errorf("fetch: http %d", status)
	}
	if len(data) > 0 && strings.HasPrefix(strings.TrimSpace(string(data[:min(len(data), 256)])), "<") {
		challenge, login := metadataGate(string(data))
		if challenge {
			return nil, &ChallengeError{URL: rawURL, Status: status, IsChallenge: true}
		}
		if login {
			return nil, ErrUnauthorized
		}
	}
	return data, nil
}

// IsChallengePage recognizes an interactive page independently of passive script references.
func IsChallengePage(body string) bool {
	challenge, _ := metadataGate(body)
	return challenge
}

// metadataGate ignores hidden templates, scripts and incidental widgets on an otherwise usable page.
func metadataGate(body string) (challenge, login bool) {
	root, err := html.Parse(strings.NewReader(body))
	if err != nil {
		return false, false
	}
	var content, widget, password, interstitial bool
	var walk func(*html.Node)
	walk = func(n *html.Node) {
		if challenge {
			return
		}
		if n.Type == html.TextNode {
			text := strings.ToLower(strings.Join(strings.Fields(n.Data), " "))
			switch strings.TrimRight(text, ". …。") {
			case "安全验证", "安全驗證", "人机验证", "人機驗證", "人間であることを確認してください", "security verification", "human verification", "captcha":
				interstitial = true
			}
			if strings.Contains(text, "verify you are human") || strings.Contains(text, "verify you are a human") || strings.HasPrefix(text, "checking your browser") || strings.HasPrefix(text, "attention required! | cloudflare") || strings.TrimRight(text, ". …") == "just a moment" {
				challenge = true
			}
			if n.Parent != nil && n.Parent.Data == "h1" && text != "" && text != "sign in" && text != "login" && text != "log in" && text != "ログイン" && text != "登录" && text != "登入" {
				content = true
			}
			return
		}
		if n.Type == html.ElementNode {
			switch n.Data {
			case "template", "style", "footer", "nav", "noscript":
				return
			}
			for _, a := range n.Attr {
				if a.Key == "hidden" || a.Key == "aria-hidden" && a.Val == "true" {
					return
				}
				switch a.Key {
				case "id", "class":
					for _, name := range strings.Fields(strings.ToLower(a.Val)) {
						switch name {
						case "challenge-form", "cf-browser-verification", "cf-challenge-running":
							challenge = true
						case "cf-turnstile", "g-recaptcha", "h-captcha":
							widget = true
						}
					}
				case "type":
					if n.Data == "input" && strings.EqualFold(a.Val, "password") {
						password = true
					}
				case "src":
					if n.Data == "iframe" && (strings.Contains(a.Val, "captcha-delivery") || strings.Contains(a.Val, "/challenge-platform/") || strings.Contains(a.Val, "/recaptcha/api2/anchor")) {
						widget = true
					}
				}
			}
			if n.Data == "script" {
				// The challenge bootstrap also appears on localized interstitials.
				// A passive script URL on a normal page is insufficient evidence.
				if n.FirstChild != nil && strings.Contains(n.FirstChild.Data, "window._cf_chl_opt") {
					widget = true
				}
				return
			}
		}
		for c := n.FirstChild; c != nil; c = c.NextSibling {
			walk(c)
		}
	}
	walk(root)
	return challenge || widget && (!content || interstitial) && !password, password && !content
}

// ChainProvider returns the first valid candidate unless the host requests enrichment.
type ChainProvider struct {
	ProviderID string
	Ver        string
	Namespaces map[string]bool
	Members    []Provider
	OnMember   func(memberID string, latencyMs int, err error)
	ShouldSkip func(memberID string) bool
	// MergeMember accumulates a match and returns true to try additional eligible members.
	MergeMember func(accumulated *Candidate, member Candidate) bool
}

func (c *ChainProvider) ID() string      { return c.ProviderID }
func (c *ChainProvider) Version() string { return c.Ver }
func (c *ChainProvider) SupportsNamespace(ns string) bool {
	if len(c.Namespaces) == 0 {
		return true
	}
	return c.Namespaces[catalog().Normalize(ns)]
}

// Lookup returns the first match, giving interactive gates precedence over partial misses.
func (c *ChainProvider) Lookup(ctx context.Context, q LookupQuery) (Candidate, error) {
	return c.lookup(ctx, q, nil)
}

// lookup tracks only the members visited for this particular operation.
func (c *ChainProvider) lookup(ctx context.Context, q LookupQuery, work *Continuation) (Candidate, error) {
	if !c.SupportsNamespace(q.Namespace) {
		return Candidate{}, ErrNamespaceSkip
	}
	var (
		merged         Candidate
		found          bool
		matchedAny     bool
		sawNotFound    bool
		missingCreds   int
		firstBlocked   error
		challenge      *ChallengeError
		firstRateLimit error
		firstUnauth    error
		firstOther     error
	)
	for _, m := range c.Members {
		if ctx.Err() != nil {
			return Candidate{}, ctx.Err()
		}
		if !m.SupportsNamespace(q.Namespace) {
			continue
		}
		// A narrower host rule must run before joining an unrelated interactive wait.
		if filter, ok := m.(interface{ SupportsQuery(LookupQuery) bool }); ok && !filter.SupportsQuery(q) {
			continue
		}
		if work != nil && work.blocked(c, m, q) {
			if work.requests[m.ID()] != nil {
				challenge = &ChallengeError{SiteID: m.ID(), IsChallenge: true}
			}
			continue
		}
		if c.ShouldSkip != nil && c.ShouldSkip(m.ID()) {
			if work != nil {
				work.incomplete = true
			}
			continue
		}
		matchedAny = true
		start := time.Now()
		cand, err := m.Lookup(ctx, q)
		latMs := int(time.Since(start).Milliseconds())
		if err != nil {
			var ce *ChallengeError
			if errors.As(err, &ce) && ce.SiteID == "" {
				cp := *ce
				cp.SiteID = m.ID()
				err = &cp
			}
		}
		if work != nil {
			work.outcome(c, m, q, latMs, err)
		} else if c.OnMember != nil {
			c.OnMember(m.ID(), latMs, err)
		}
		var gate *ChallengeError
		if errors.As(err, &gate) && gate.IsChallenge {
			challenge = gate
		}
		if err == nil {
			if c.MergeMember != nil {
				found = true
				more := c.MergeMember(&merged, cand)
				merged.ProviderID = c.ProviderID
				if more {
					continue
				}
				return merged, nil
			}
			cand.ProviderID = c.ProviderID
			return cand, nil
		}
		if ctx.Err() != nil {
			return Candidate{}, ctx.Err()
		}
		switch {
		case errors.Is(err, ErrNamespaceSkip):
			continue
		case errors.Is(err, ErrNotFound):
			sawNotFound = true
		case errors.Is(err, ErrMissingCredential):
			missingCreds++
		case errors.Is(err, ErrUnauthorized):
			if firstUnauth == nil {
				firstUnauth = err
			}
		case errors.Is(err, ErrRateLimited):
			if firstRateLimit == nil {
				firstRateLimit = err
			}
		case errors.Is(err, ErrAccessBlocked):
			if firstBlocked == nil {
				firstBlocked = err
			}
		default:
			if firstOther == nil {
				firstOther = err
			}
		}
	}
	if found {
		if work != nil && (challenge != nil || work.waitingForLogin(c.ProviderID)) {
			if work.partial == nil {
				work.partial = map[string]bool{}
			}
			work.partial[c.ProviderID] = true
		}
		return merged, nil
	}
	if challenge != nil {
		return Candidate{}, challenge
	}
	if !matchedAny {
		return Candidate{}, ErrNamespaceSkip
	}
	// If at least one member answered cleanly with ErrNotFound, do not let an
	// unrelated geo-blocked/unconfigured sibling poison the whole group.
	if sawNotFound {
		return Candidate{}, ErrNotFound
	}
	if firstUnauth != nil {
		return Candidate{}, firstUnauth
	}
	if firstRateLimit != nil {
		return Candidate{}, firstRateLimit
	}
	if firstBlocked != nil {
		return Candidate{}, firstBlocked
	}
	if firstOther != nil {
		return Candidate{}, firstOther
	}
	if missingCreds > 0 {
		return Candidate{}, ErrMissingCredential
	}
	return Candidate{}, ErrNotFound
}

// DownloadImageAsset downloads an http/https image (max 10 MiB, verified by
// http.DetectContentType) into assetsDir under a deterministic SHA-256-based
// filename (<prefix>-<hash16>.<ext>) without overwriting distinct existing files.
// Returns the safe basename (no directory separators) or an error.
func DownloadImageAsset(ctx context.Context, cli *http.Client, lim *HostRateLimiter, assetsDir, rawURL, prefix string) (string, error) {
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" || assetsDir == "" {
		return "", errors.New("fetch: empty image URL or assets dir")
	}
	u, err := url.Parse(rawURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") {
		return "", errors.New("fetch: unsupported image URL scheme")
	}
	if cli == nil {
		cli = NewSafeHTTPClient(10 * time.Second)
	}
	if lim != nil {
		if err := lim.Wait(ctx, strings.ToLower(u.Host)); err != nil {
			return "", err
		}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("User-Agent", domain.Current().RegistryName+"/"+domain.Current().Version)
	req.Header.Set("Accept", "image/webp,image/png,image/jpeg,image/*;q=0.8")
	resp, err := cli.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("fetch: image http %d", resp.StatusCode)
	}
	const maxImageBytes = 10 << 20
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxImageBytes+1))
	if err != nil {
		return "", err
	}
	if len(data) == 0 || len(data) > maxImageBytes {
		return "", errors.New("fetch: image empty or exceeds 10 MiB limit")
	}
	ct := http.DetectContentType(data)
	var ext string
	switch ct {
	case "image/jpeg":
		ext = ".jpg"
	case "image/png":
		ext = ".png"
	case "image/webp":
		ext = ".webp"
	case "image/gif":
		ext = ".gif"
	default:
		return "", fmt.Errorf("fetch: rejected non-image content type %s", ct)
	}
	sum := sha256.Sum256(data)
	cleanPrefix := strings.TrimSpace(prefix)
	if cleanPrefix == "" {
		cleanPrefix = "cover"
	}
	name := cleanPrefix + "-" + hex.EncodeToString(sum[:8]) + ext
	if err := os.MkdirAll(assetsDir, 0o700); err != nil {
		return "", err
	}
	dst := filepath.Join(assetsDir, name)
	if st, err := os.Stat(dst); err == nil && !st.IsDir() {
		return name, nil
	}
	tmp, err := os.CreateTemp(assetsDir, ".media-img-*.tmp")
	if err != nil {
		return "", err
	}
	tmpPath := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return "", err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return "", err
	}
	if err := os.Rename(tmpPath, dst); err != nil {
		_ = os.Remove(tmpPath)
		if st, serr := os.Stat(dst); serr == nil && !st.IsDir() {
			return name, nil
		}
		return "", err
	}
	return name, nil
}
