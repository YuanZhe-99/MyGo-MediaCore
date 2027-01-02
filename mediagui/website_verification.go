package mediagui

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"strings"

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

// SiteVerification owns a visible, isolated Android check until the user rechecks or cancels.
type SiteVerification struct {
	view androidhost.SiteView
	sub  io.Closer
	host string
}

// NewSiteVerification opens a caller-authorized HTTPS page without any player layout or script bridge.
// The caller supplies its UI dispatcher and must close the view on lock, navigation or suspension.
func NewSiteVerification(target string, post func(func()), failed func()) (*SiteVerification, error) {
	u, err := url.Parse(target)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.Host != u.Hostname() || u.Fragment != "" {
		return nil, web.ErrRestricted
	}
	v, err := androidhost.NewSiteView()
	if err != nil {
		return nil, web.ErrNoRenderer
	}
	check := &SiteVerification{view: v, host: u.Host}
	check.sub = v.WatchPage(func(d androidhost.SiteDocument) {
		if d.Failed {
			post(func() {
				if check.view == v {
					failed()
				}
			})
		}
	})
	if v.Load(target, "", false, nil) != nil {
		check.Close()
		return nil, web.ErrNetwork
	}
	return check, nil
}

// View returns the Android view for the host's verification surface.
func (v *SiteVerification) View() androidhost.SiteView { return v.view }

// MetadataReader captures the current private surface on the UI thread for sequential rechecks.
// Supply the visible desktop page or use the verification's own Android view. The host cancels
// the reader's context before closing the surface; neither cookies nor page scripts are returned.
func (v *SiteVerification) MetadataReader(page *mygo.Page, target string) func(context.Context, string, int64) (string, int, error) {
	view := v.view
	base, err := url.Parse(target)
	if err != nil || base.Scheme != "https" || base.User != nil || base.Host == "" || base.Hostname() != base.Host || base.Fragment != "" || page == nil && (view == nil || v.host != base.Host) {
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
		} else {
			current, err := url.Parse(page.URL())
			if err != nil || current.Scheme != "https" || current.Host != base.Host || current.User != nil {
				return "", 0, web.ErrRestricted
			}
			if current.String() != raw || page.IsLoading() {
				ready := make(chan bool, 1)
				finish := func(ok bool) {
					select {
					case ready <- ok:
					default:
					}
				}
				off := page.OnDidFinishLoad(func() {
					if page.URL() == raw {
						finish(true)
					}
				})
				defer off()
				failed := page.OnDidFailLoad(func(*mygo.LoadError) { finish(false) })
				defer failed()
				if ctx.Err() != nil || page.LoadURL(raw) != nil {
					return "", 0, web.ErrNetwork
				}
				select {
				case <-ctx.Done():
					return "", 0, ctx.Err()
				case ok := <-ready:
					if !ok {
						return "", 0, web.ErrNetwork
					}
				}
			}
			if page.URL() != raw || ctx.Err() != nil {
				return "", 0, web.ErrRestricted
			}
			value, err := page.EvalContext(ctx, verificationSnapshot+"(true)")
			if err != nil {
				return "", 0, web.ErrNetwork
			}
			fields, _ := value.(map[string]any)
			result.HTML, _ = fields["html"].(string)
			status, _ := fields["status"].(float64)
			result.Status, result.Address = int(status), page.URL()
		}
		if result.Failed || result.Address != raw || result.HTML == "" || int64(len(result.HTML)) > min(limit, 2<<20) {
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
