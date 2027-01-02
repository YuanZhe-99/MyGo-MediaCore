package mediagui

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/androidhost"
	"github.com/YuanZhe-99/MyGo-MediaCore/online/web"
	"github.com/egoist/mygo"
)

//go:embed website_player.js
var playerLayout string

// playerScript passes only the trusted host selector as a JSON string to the layout code.
func playerScript(selector string) string {
	if strings.TrimSpace(selector) == "" {
		return ""
	}
	quoted, _ := json.Marshal(selector)
	return strings.Replace(playerLayout, "/*selector*/", string(quoted), 1)
}

// documentScript returns a synchronous reader for both desktop and Android engines.
// A false result requests another DOM check. The final attempt always takes a snapshot.
func documentScript(ctx context.Context) string {
	selector, _ := json.Marshal(web.ReadySelector(ctx))
	return `(force => {
const selector=` + string(selector) + `;
if (!force && selector && !document.querySelector(selector)) return false;
const doc=document.documentElement.cloneNode(true);
doc.querySelectorAll('script,style,input,textarea').forEach(node=>node.remove());
const html=doc.outerHTML;
return {html:html.length<=4194304?html:null,status:performance.getEntriesByType('navigation')[0]?.responseStatus||0};
})`
}

// siteView pins the allowed origin before the first document commits. MyGo's
// default untrusted origin is still empty during an initial HTTP redirect.
func siteView(w *mygo.Window, target string, session *mygo.Session, script string, filters ...*mygo.ContentRules) (*mygo.WebView, error) {
	origin, err := url.Parse(target)
	if err != nil || origin.Scheme != "https" || origin.Host == "" || origin.User != nil {
		return nil, web.ErrRestricted
	}
	// The system engine supplies its installed user agent and isolates the page from Go.
	v, err := w.NewWebView(mygo.WebViewOptions{URL: target, Page: mygo.PageOptions{Untrusted: true, Session: session, ContentRules: filters, PreloadScript: script}})
	if err != nil {
		return nil, err
	}
	v.Page().OnWillNavigate(func(e *mygo.NavigateEvent) {
		u, err := url.Parse(e.URL)
		if err != nil || u.Scheme != "https" || u.Host != origin.Host || u.User != nil {
			e.PreventDefault()
		}
	})
	return v, nil
}

// NewPageRenderer bounds concurrent browser work for one profile. Desktop returns nil without an
// isolated engine. Android checks availability before navigation. Each page has a fresh untrusted
// session. No page can call app methods or open popups.
func NewPageRenderer(w *mygo.Window) func(context.Context, string, []*http.Cookie) (string, string, int, error) {
	if runtime.GOOS != "android" && !browserAvailable(w) {
		return nil
	}
	slots := make(chan struct{}, 2)
	// The native grid loads only visible covers. Avoid downloading every image,
	// preview and font in the page used to populate it. Playback has its own view.
	rules := sync.OnceValues(func() (*mygo.ContentRules, error) {
		return mygo.CompileContentRules("mediacore-catalog", `[{"trigger":{"url-filter":".*","resource-type":["image","media","font"]},"action":{"type":"block"}}]`)
	})
	return func(ctx context.Context, raw string, cookies []*http.Cookie) (string, string, int, error) {
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		case <-ctx.Done():
			return "", "", 0, ctx.Err()
		}
		u, err := url.Parse(raw)
		if err != nil {
			return "", "", 0, web.ErrRestricted
		}
		if runtime.GOOS == "android" {
			return androidDocument(ctx, u, cookies)
		}
		filter, err := rules()
		if err != nil {
			return "", "", 0, web.ErrNetwork
		}
		session := mygo.NewEphemeralSession()
		for _, cookie := range cookies {
			if err := session.Cookies.Set(mygo.Cookie{Name: cookie.Name, Value: cookie.Value, Domain: u.Hostname(), Path: u.Path, Secure: true, HTTPOnly: true}); err != nil {
				return "", "", 0, web.ErrVerification
			}
		}
		var view *mygo.WebView
		loaded := make(chan bool, 1)
		finish := func(ok bool) {
			select {
			case loaded <- ok:
			default:
			}
		}
		mygo.RunOnMain(func() {
			if ctx.Err() != nil {
				return
			}
			view, err = siteView(w, raw, session, "", filter)
			if err != nil || view == nil {
				return
			}
			// Listings need the DOM, not the completion of every image or frame.
			view.Page().OnDOMReady(func() { finish(true) })
			view.Page().OnDidFinishLoad(func() { finish(true) })
			view.Page().OnDidFailLoad(func(*mygo.LoadError) { finish(false) })
		})
		if view == nil {
			return "", "", 0, web.ErrNetwork
		}
		defer view.Destroy()
		select {
		case ok := <-loaded:
			if !ok {
				return "", "", 0, web.ErrNetwork
			}
		case <-ctx.Done():
			return "", "", 0, ctx.Err()
		}
		page := view.Page()
		final := page.URL()
		base, err := url.Parse(final)
		if err != nil || base.Scheme != "https" || base.Host != u.Host || base.User != nil {
			return "", "", 0, web.ErrRestricted
		}
		// Ordinary reads take a single snapshot. Dynamic cards get at most 2.5 s.
		data, err := desktopDocument(ctx, page.EvalContext)
		if err != nil || page.URL() != final {
			return "", "", 0, web.ErrNetwork
		}
		result, _ := data.(map[string]any)
		text, ok := result["html"].(string)
		if !ok {
			return "", "", 0, web.ErrLayout
		}
		status, _ := result["status"].(float64)
		return text, final, int(status), nil
	}
}

// desktopDocument uses the host clock because browsers throttle JavaScript
// timers in offscreen views. Wait only for the requested elements, on the same
// page and within the caller's deadline. A missing selector still yields HTML.
func desktopDocument(ctx context.Context, eval func(context.Context, string) (any, error)) (any, error) {
	script := documentScript(ctx)
	if web.ReadySelector(ctx) == "" {
		return eval(ctx, script+"(true)")
	}
	const interval = 100 * time.Millisecond
	deadline := time.Now().Add(2500 * time.Millisecond)
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !time.Now().Before(deadline) {
			return eval(ctx, script+"(true)")
		}
		result, err := eval(ctx, script+"(false)")
		if err != nil || result != false {
			return result, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(min(interval, time.Until(deadline))):
		}
	}
}

// androidDocument owns a detached native view until one snapshot, load failure or cancellation.
func androidDocument(ctx context.Context, u *url.URL, cookies []*http.Cookie) (string, string, int, error) {
	v, err := androidhost.NewSiteView()
	if err != nil {
		return "", "", 0, web.ErrNoRenderer
	}
	defer v.Close()
	ready := make(chan androidhost.SiteDocument, 1)
	sub := v.WatchPage(func(d androidhost.SiteDocument) {
		select {
		case ready <- d:
		default:
		}
	})
	defer sub.Close()
	if ctx.Err() != nil {
		return "", "", 0, ctx.Err()
	}
	if err := v.Load(u.String(), documentScript(ctx), true, documentCookies(u.EscapedPath(), cookies)); err != nil {
		return "", "", 0, web.ErrNetwork
	}
	select {
	case d := <-ready:
		if d.Failed {
			return "", "", 0, web.ErrNetwork
		}
		return d.HTML, d.Address, d.Status, nil
	case <-ctx.Done():
		return "", "", 0, ctx.Err()
	}
}

// browserAvailable reports whether the native host can isolate a website from app storage.
func browserAvailable(w *mygo.Window) bool {
	return w != nil && (runtime.GOOS == "windows" || runtime.GOOS == "darwin" || runtime.GOOS == "linux") && mygo.WebViewAvailable()
}

// WebsitePlayer owns one UI-thread-only untrusted view. Its zero value is ready for use.
type WebsitePlayer struct {
	// Selector identifies the unique player container to expand in place. Empty shows the whole page.
	Selector string
	view     *mygo.WebView
	android  androidhost.SiteView
	sub      io.Closer
}

// View returns the current surface for ui.WebView, or nil after Close or external handoff.
func (p *WebsitePlayer) View() *mygo.WebView { return p.view }

// AndroidView returns the isolated Android surface for ui.NativeView, or nil when inactive.
func (p *WebsitePlayer) AndroidView() androidhost.SiteView { return p.android }

// Close releases the view and its temporary store, invalidating late callbacks.
func (p *WebsitePlayer) Close() {
	if v := p.android; v != nil {
		p.android = nil
		_ = p.sub.Close()
		p.sub = nil
		_ = v.Close()
	}
	if v := p.view; v != nil {
		p.view = nil
		v.Destroy()
	}
}

// NeedsWebsite limits automatic handoff to a website-only player or browser check.
func NeedsWebsite(reason error) bool {
	return errors.Is(reason, web.ErrWebsite) || errors.Is(reason, web.ErrVerification)
}

// Open hands a selected page to an isolated browser or, if unavailable, the system browser.
// Call on the UI thread. If both views are nil after success playback is external. The host owns
// playback intent, authorization and cancellation. post schedules a callback on the UI thread.
func (p *WebsitePlayer) Open(w *mygo.Window, client *web.Client, source, target string, open func(string) error, post func(func()), failed func(error)) error {
	if !client.Enabled(source) || !client.AllowedPage(source, target) {
		return web.ErrRestricted
	}
	if err := client.CheckPage(source, target, target, ""); err != nil {
		return err
	}
	p.Close()
	script := playerScript(p.Selector)
	if runtime.GOOS == "android" {
		if v, err := androidhost.NewSiteView(); err == nil {
			p.android = v
			p.sub = v.WatchPage(func(d androidhost.SiteDocument) {
				var reason error
				if d.Failed {
					reason = web.ErrNetwork
				} else if d.Address != "" {
					reason = client.CheckPage(source, target, d.Address, d.Language)
				}
				if reason != nil {
					post(func() {
						if p.android == v {
							p.Close()
							failed(reason)
						}
					})
				}
			})
			if err := v.Load(target, script, false, nil); err != nil {
				p.Close()
				return web.ErrNetwork
			}
			return nil
		}
	}
	if browserAvailable(w) {
		v, err := siteView(w, target, mygo.NewEphemeralSession(), script)
		if err == nil && v != nil {
			p.view = v
			page := v.Page()
			check := func(actual, lang string) bool {
				actual, _, _ = strings.Cut(actual, "#")
				if err := client.CheckPage(source, target, actual, lang); err != nil {
					post(func() {
						if p.view == v {
							p.Close()
							failed(err)
						}
					})
					return false
				}
				return true
			}
			page.OnWillNavigate(func(e *mygo.NavigateEvent) {
				if !check(e.URL, "") {
					e.PreventDefault()
				}
			})
			page.OnDidNavigate(func(raw string) { check(raw, "") })
			page.OnDOMReady(func() {
				raw := page.URL()
				if !check(raw, "") {
					return
				}
				go func() {
					ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
					defer cancel()
					if value, err := page.EvalContext(ctx, `document.documentElement.lang`); err == nil && page.URL() == raw {
						lang, _ := value.(string)
						check(raw, lang)
					}
				}()
			})
			v.Page().OnDidFailLoad(func(*mygo.LoadError) {
				post(func() {
					if p.view == v {
						p.Close()
						failed(web.ErrNetwork)
					}
				})
			})
			return nil
		}
	}
	if open == nil {
		open = mygo.Shell.OpenExternal
	}
	if open(target) != nil {
		return web.ErrNetwork
	}
	return nil
}
