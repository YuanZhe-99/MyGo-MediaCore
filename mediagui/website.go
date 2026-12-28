package mediagui

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"runtime"
	"sync"

	"github.com/YuanZhe-99/MyGo-MediaCore/online/web"
	"github.com/egoist/mygo"
)

// siteView pins the allowed origin before the first document commits. MyGo's
// default untrusted origin is still empty during an initial HTTP redirect.
func siteView(w *mygo.Window, target string, session *mygo.Session, filters ...*mygo.ContentRules) (*mygo.WebView, error) {
	origin, err := url.Parse(target)
	if err != nil || origin.Scheme != "https" || origin.Host == "" || origin.User != nil {
		return nil, web.ErrRestricted
	}
	// The system engine supplies its installed user agent and isolates the page from Go.
	v, err := w.NewWebView(mygo.WebViewOptions{URL: target, Page: mygo.PageOptions{Untrusted: true, Session: session, ContentRules: filters}})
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

// NewPageRenderer bounds concurrent browser work for one profile. Returns nil without an isolated engine. Each page
// has a fresh untrusted session. No page can call app methods or open popups.
func NewPageRenderer(w *mygo.Window) func(context.Context, string, []*http.Cookie) (string, string, int, error) {
	if !browserAvailable(w) {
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
			view, err = siteView(w, raw, session, filter)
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
		// Read the rendered markup only. Exclude executable code and form values.
		data, err := page.EvalContext(ctx, `const doc=document.documentElement.cloneNode(true);
doc.querySelectorAll('script,style,input,textarea').forEach(node=>node.remove());
const html=doc.outerHTML;
return {html:html.length<=4194304?html:null,status:performance.getEntriesByType('navigation')[0]?.responseStatus||0}`)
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

// browserAvailable reports whether the native host can isolate a website from app storage.
func browserAvailable(w *mygo.Window) bool {
	return w != nil && (runtime.GOOS == "windows" || runtime.GOOS == "darwin") && mygo.WebViewAvailable()
}

// WebsitePlayer owns one UI-thread-only untrusted view. Its zero value is ready for use.
type WebsitePlayer struct{ view *mygo.WebView }

// View returns the current surface for ui.WebView, or nil after Close or external handoff.
func (p *WebsitePlayer) View() *mygo.WebView { return p.view }

// Close releases the view and its temporary store, invalidating late callbacks.
func (p *WebsitePlayer) Close() {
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
// Call on the UI thread. A nil View after success means external playback. The host owns
// playback intent, authorization and cancellation. post schedules a callback on the UI thread.
func (p *WebsitePlayer) Open(w *mygo.Window, client *web.Client, source, target string, open func(string) error, post func(func()), failed func(error)) error {
	if !client.Enabled(source) || !client.AllowedPage(source, target) {
		return web.ErrRestricted
	}
	p.Close()
	if browserAvailable(w) {
		v, err := siteView(w, target, mygo.NewEphemeralSession())
		if err == nil && v != nil {
			p.view = v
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
