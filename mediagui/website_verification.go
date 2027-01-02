package mediagui

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/androidhost"
	"github.com/YuanZhe-99/MyGo-MediaCore/online/web"
	"github.com/egoist/mygo"
)

// verificationSnapshot reads public metadata from the current document without exporting form values.
// A password field is represented only by its type so a login response remains recognizable.
const verificationSnapshot = `(force => {
const doc=document.documentElement.cloneNode(true);
doc.querySelectorAll('script:not([type="application/ld+json"]):not([type="application/json"]),style,textarea,select,button,iframe,object,embed,video,audio').forEach(n=>n.remove());
doc.querySelectorAll('input').forEach(n=>{if(n.type==='password'){const field=document.createElement('input');field.type='password';n.replaceWith(field)}else n.remove()});
const html=doc.outerHTML;
return {html:html.length<=2097152?html:null,status:performance.getEntriesByType('navigation')[0]?.responseStatus||0};
})`

// documentCookies narrows the jar's matching cookies to the requested path in an empty profile.
func documentCookies(path string, cookies []*http.Cookie) []string {
	if path == "" {
		path = "/"
	}
	var lines []string
	for _, v := range cookies {
		cookie := http.Cookie{Name: v.Name, Value: v.Value, Path: path, Secure: true, HttpOnly: true}
		if cookie.Valid() == nil {
			lines = append(lines, cookie.String())
		}
	}
	return lines
}

// privateCookies preserves only records for the exact host of the interrupted request.
func privateCookies(host string, lines []string) []mygo.Cookie {
	var result []mygo.Cookie
	for _, line := range lines {
		c, err := http.ParseSetCookie(line)
		if err != nil || c.Valid() != nil || c.MaxAge < 0 || c.Domain != "" && !strings.EqualFold(strings.TrimPrefix(c.Domain, "."), host) {
			continue
		}
		result = append(result, mygo.Cookie{Name: c.Name, Value: c.Value, Domain: host, Path: c.Path, Secure: true, HTTPOnly: true, Expires: c.Expires})
	}
	return result
}

// VerificationSessions holds idle, isolated browser views for one host profile.
// Call its methods on the UI thread. Only retain successful item checks. A
// connection probe, manual cookie or API key must never populate this store.
type VerificationSessions[T io.Closer] struct {
	idle map[string]*idleVerification[T]
}

// idleVerification identifies a single idle period, including when a view is
// reused and returned before the previous timer's UI callback runs.
type idleVerification[T io.Closer] struct {
	host     string
	view     T
	deadline time.Time
	timer    *time.Timer
}

// verificationHost returns only the authorized HTTPS host, without an item's
// query or path. Login domains never expand the scope of a subsequent lookup.
func verificationHost(target string) string {
	u, err := url.Parse(target)
	if err != nil || u.Scheme != "https" || u.User != nil || u.Host != u.Hostname() || u.Fragment != "" || strings.Contains(target, `\`) {
		return ""
	}
	return strings.ToLower(u.Host)
}

// Keep takes ownership of an unloaded view for up to fifteen idle minutes.
// The UI dispatcher must remain valid until Clear runs on lock or shutdown.
func (s *VerificationSessions[T]) Keep(site, target string, view T, post func(func())) {
	host := verificationHost(target)
	if site == "" || host == "" {
		_ = view.Close()
		return
	}
	s.Forget(site)
	if s.idle == nil {
		s.idle = make(map[string]*idleVerification[T])
	}
	const timeout = 15 * time.Minute
	entry := &idleVerification[T]{host: host, view: view, deadline: time.Now().Add(timeout)}
	s.idle[site] = entry
	entry.timer = time.AfterFunc(timeout, func() {
		post(func() {
			if s.idle[site] == entry {
				s.Forget(site)
			}
		})
	})
}

// Take transfers exclusive ownership of the matching view, or returns zero.
// The caller supplies a new work request, independent of the previous item.
func (s *VerificationSessions[T]) Take(site, target string) (view T) {
	entry := s.idle[site]
	if entry == nil {
		return view
	}
	if !time.Now().Before(entry.deadline) || verificationHost(target) != entry.host {
		s.Forget(site)
		return view
	}
	delete(s.idle, site)
	entry.timer.Stop()
	return entry.view
}

// Forget retires a site's idle profile on skip or changes to credentials or access.
func (s *VerificationSessions[T]) Forget(site string) {
	if entry := s.idle[site]; entry != nil {
		delete(s.idle, site)
		entry.timer.Stop()
		_ = entry.view.Close()
	}
}

// Clear disposes of all idle profiles, including any whose timers have fired.
func (s *VerificationSessions[T]) Clear() {
	for site := range s.idle {
		s.Forget(site)
	}
}

// SiteVerification owns an isolated Android check until its host closes it.
type SiteVerification struct {
	view androidhost.SiteView
	sub  io.Closer
	host string
}

// NewSiteVerification opens a caller-authorized HTTPS page without any player layout or script bridge.
// The caller supplies its UI dispatcher and must close the view on lock, navigation or suspension.
func NewSiteVerification(target string, post func(func()), failed func()) (*SiteVerification, error) {
	check := new(SiteVerification)
	if err := check.Open(target, nil, post, failed); err != nil {
		return nil, err
	}
	return check, nil
}

// validVerificationDomain requires a bare public DNS root. Host adapters supply
// these values from their own registry, never from an upstream response.
func validVerificationDomain(value string) bool {
	name, ok := (web.Site{Editable: true}).DomainName(value)
	return value != "" && ok && name == value
}

// Open initializes a fresh Android verification view. The host may allow its
// provider's sign-in domains for navigation only. Document reads and cookie
// handoff remain bound to the original HTTPS host. Close on lock or dismissal.
func (check *SiteVerification) Open(target string, domains []string, post func(func()), failed func()) error {
	host := verificationHost(target)
	if check.view != nil || host == "" {
		return web.ErrRestricted
	}
	for _, domain := range domains {
		if !validVerificationDomain(domain) {
			return web.ErrRestricted
		}
	}
	v, err := androidhost.NewSiteView()
	if err != nil {
		return web.ErrNoRenderer
	}
	check.view, check.host = v, host
	check.sub = v.WatchPage(func(d androidhost.SiteDocument) {
		if d.Failed {
			post(func() {
				if check.view == v {
					failed()
				}
			})
		}
	})
	if v.LoadVerification(target, domains) != nil {
		check.Close()
		return web.ErrNetwork
	}
	return nil
}

// View returns the Android view for the host's verification surface.
func (v *SiteVerification) View() androidhost.SiteView { return v.view }

// verificationDestination accepts only the requested document. A completed
// same-origin redirect can be another interactive check. Never pass its markup
// to a metadata parser. A fragment changes only the position in the document.
func verificationDestination(requested *url.URL, landed string) error {
	address, _, _ := strings.Cut(landed, "#")
	actual, err := url.Parse(address)
	if err != nil || actual.Scheme != "https" || !strings.EqualFold(actual.Host, requested.Host) || actual.User != nil || strings.Contains(address, `\`) {
		return web.ErrRestricted
	}
	if actual.EscapedPath() != requested.EscapedPath() || actual.RawQuery != requested.RawQuery || actual.ForceQuery != requested.ForceQuery {
		return web.ErrVerification
	}
	return nil
}

// MetadataReader captures the current private surface on the UI thread for sequential rechecks.
// Supply the visible desktop page or use the verification's own Android view. The host cancels
// the reader's context before closing the surface; neither cookies nor page scripts are returned.
func (v *SiteVerification) MetadataReader(page *mygo.Page, target string) func(context.Context, string, int64) (string, int, error) {
	view := v.view
	base, err := url.Parse(target)
	if err != nil || base.Scheme != "https" || base.User != nil || base.Host == "" || base.Hostname() != base.Host || base.Fragment != "" || page == nil && (view == nil || !strings.EqualFold(v.host, base.Host)) {
		return nil
	}
	return func(ctx context.Context, raw string, limit int64) (string, int, error) {
		if err := ctx.Err(); err != nil {
			return "", 0, err
		}
		u, err := url.Parse(raw)
		if err != nil || u.Scheme != "https" || u.Host != base.Host || u.User != nil || u.Fragment != "" || strings.Contains(raw, `\`) || limit <= 0 {
			return "", 0, web.ErrRestricted
		}
		var result androidhost.SiteDocument
		if view != nil {
			ready := make(chan androidhost.SiteDocument, 1)
			sub := view.ReadVerification(raw, verificationSnapshot, func(d androidhost.SiteDocument) {
				select {
				case ready <- d:
				default:
				}
			})
			if sub == nil {
				return "", 0, web.ErrNetwork
			}
			defer sub.Close()
			select {
			case <-ctx.Done():
				return "", 0, ctx.Err()
			case result = <-ready:
			}
			if result.Failed {
				return "", 0, web.ErrNetwork
			}
			if result.Address == "" && result.HTML == "" {
				return "", 0, web.ErrVerification
			}
		} else {
			// A user may still be on the provider's account page. Navigate back to
			// the approved request in this profile before reading any document.
			if verificationDestination(u, page.URL()) != nil || page.IsLoading() {
				ready := make(chan error, 1)
				finish := func(err error) {
					select {
					case ready <- err:
					default:
					}
				}
				off := page.OnDidFinishLoad(func() {
					if landed := page.URL(); landed != "about:blank" {
						finish(verificationDestination(u, landed))
					}
				})
				defer off()
				failed := page.OnDidFailLoad(func(*mygo.LoadError) { finish(web.ErrNetwork) })
				defer failed()
				if ctx.Err() != nil {
					return "", 0, ctx.Err()
				}
				if page.LoadURL(raw) != nil {
					return "", 0, web.ErrNetwork
				}
				select {
				case <-ctx.Done():
					return "", 0, ctx.Err()
				case err := <-ready:
					if err != nil {
						return "", 0, err
					}
				}
			}
			if err := ctx.Err(); err != nil {
				return "", 0, err
			}
			if err := verificationDestination(u, page.URL()); err != nil {
				return "", 0, err
			}
			// Navigation may race the main-thread evaluation. Check again inside
			// the page before making a copy, including the path and query.
			address, _ := json.Marshal(raw)
			value, err := page.EvalContext(ctx, `location.href.split("#")[0] === `+string(address)+` ? `+verificationSnapshot+`(true) : null`)
			if err != nil {
				return "", 0, web.ErrNetwork
			}
			fields, _ := value.(map[string]any)
			result.HTML, _ = fields["html"].(string)
			status, _ := fields["status"].(float64)
			result.Status, result.Address = int(status), page.URL()
		}
		if err := verificationDestination(u, result.Address); err != nil {
			return "", 0, err
		}
		if result.HTML == "" || int64(len(result.HTML)) > min(limit, 2<<20) {
			return "", 0, web.ErrLayout
		}
		return result.HTML, result.Status, nil
	}
}

// Cookies returns the original host's cookie records for a user-initiated recheck.
func (v *SiteVerification) Cookies() ([]mygo.Cookie, error) {
	if v.view == nil {
		return nil, web.ErrDisabled
	}
	lines, err := v.view.VerificationCookies()
	if err != nil {
		return nil, web.ErrVerification
	}
	return privateCookies(v.host, lines), nil
}

// Close invalidates pending callbacks and disposes of the temporary profile.
func (v *SiteVerification) Close() {
	if view := v.view; view != nil {
		v.view = nil
		_ = v.sub.Close()
		_ = view.Close()
	}
}
