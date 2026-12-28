package mediagui

import (
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/YuanZhe-99/MyGo-MediaCore/androidhost"
	"github.com/YuanZhe-99/MyGo-MediaCore/online/web"
	"github.com/egoist/mygo"
)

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
