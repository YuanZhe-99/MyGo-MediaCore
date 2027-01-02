package mediagui

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/androidhost"
	"github.com/YuanZhe-99/MyGo-MediaCore/online/web"
)

// fixtureView returns controlled metadata from an already verified isolated surface.
type fixtureView struct {
	androidhost.SiteView
	calls  int
	result androidhost.SiteDocument
}

// ReadVerification records a native read and supplies the document to its own callback.
func (v *fixtureView) ReadVerification(address, script string, onRead func(androidhost.SiteDocument)) io.Closer {
	v.calls++
	onRead(v.result)
	return io.NopCloser(nil)
}

// TestPrivateMetadataReader restricts the browser to the active origin and checks the actual returned page.
func TestPrivateMetadataReader(t *testing.T) {
	const target = "https://site.example.org/search?q=one"
	const item = "https://site.example.org/items/1"
	v := &fixtureView{result: androidhost.SiteDocument{Address: item, HTML: "Fixture", Status: 200}}
	check := &SiteVerification{view: v, host: "site.example.org"}
	read := check.MetadataReader(nil, target)
	for _, bad := range []string{"http://site.example.org/", "https://other.example.org/", "https://a@site.example.org/", item + "#x", "https://site.example.org:444/"} {
		if _, _, err := read(t.Context(), bad, 1024); err == nil || v.calls != 0 {
			t.Fatal("unauthorized navigation")
		}
	}
	b, status, err := read(t.Context(), item, 1024)
	if err != nil || b != "Fixture" || status != 200 || v.calls != 1 {
		t.Fatal("lost the verified page", err)
	}
	if _, _, err := read(t.Context(), item, 2); err == nil {
		t.Fatal("oversized body")
	}
	for _, tc := range []struct {
		result androidhost.SiteDocument
		want   error
	}{
		{androidhost.SiteDocument{}, web.ErrVerification},
		{androidhost.SiteDocument{Failed: true}, web.ErrNetwork},
	} {
		v.result = tc.result
		if body, _, err := read(t.Context(), item, 1024); body != "" || !errors.Is(err, tc.want) {
			t.Errorf("redirect or load failure returned %v, want %v", err, tc.want)
		}
	}
	v.result = androidhost.SiteDocument{HTML: "Fixture", Status: 200}
	v.result.Address = "https://other.example.org/items/1"
	if _, _, err := read(t.Context(), item, 1024); err == nil {
		t.Fatal("cross-origin final page accepted")
	}
	for _, tc := range []struct {
		landed string
		want   error
	}{
		{item + "#overview", nil},
		{"https://site.example.org/confirm?back=1", web.ErrVerification},
		{"https://site.example.org/items/2", web.ErrVerification},
		{item + "?item=other", web.ErrVerification},
		{"https://other.example.org/confirm", web.ErrRestricted},
		{"http://site.example.org/confirm", web.ErrRestricted},
		{"https://site.example.org:444/confirm", web.ErrRestricted},
		{"https://name@site.example.org/confirm", web.ErrRestricted},
	} {
		v.result.Address = tc.landed
		body, _, err := read(t.Context(), item, 1024)
		if !errors.Is(err, tc.want) || tc.want != nil && body != "" || tc.want == nil && body != "Fixture" {
			t.Errorf("unexpected response for %s, body present=%t, err=%v", tc.landed, body != "", err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	before := v.calls
	if _, _, err := read(ctx, item, 1024); err == nil || v.calls != before {
		t.Fatal("cancelled read")
	}
}

// TestVerificationSessions exercises reuse by another item, origin isolation,
// lock, idle expiry and a delayed callback from a previous idle period.
func TestVerificationSessions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var sessions VerificationSessions[*fixtureView]
		const first = "https://site.example.org/items/a"
		const second = "https://site.example.org/items/b"
		posts := make(chan func(), 8)
		post := func(fn func()) { posts <- fn }
		v := new(fixtureView)
		sessions.Keep("one", first, v, post)
		if other := sessions.Take("two", first); other != nil {
			t.Fatal("different site reused a profile")
		}
		if got := sessions.Take("one", second); got != v || sessions.Take("one", first) != nil {
			t.Fatal("another item could not get exclusive access")
		}
		sessions.Keep("one", second, v, post)
		if sessions.Take("one", "https://account.example.org/") != nil || v.calls != 1 {
			t.Fatal("cross-host handoff")
		}
		for _, bad := range []string{"http://site.example.org/", "https://user@site.example.org/", "https://site.example.org:8443/", "https://site.example.org/a#b"} {
			v = new(fixtureView)
			sessions.Keep("one", bad, v, post)
			if sessions.Take("one", first) != nil || v.calls != 1 {
				t.Fatal("invalid origin kept")
			}
		}
		v = new(fixtureView)
		sessions.Keep("one", first, v, post)
		time.Sleep(15 * time.Minute)
		synctest.Wait()
		if sessions.Take("one", second) != nil || v.calls != 1 {
			t.Fatal("late timer allowed expired reuse")
		}
		fresh := new(fixtureView)
		sessions.Keep("one", first, fresh, post)
		(<-posts)()
		if sessions.Take("one", second) != fresh || fresh.calls != 0 {
			t.Fatal("late timer closed another session")
		}
		sessions.Keep("one", second, fresh, post)
		time.Sleep(15 * time.Minute)
		(<-posts)()
		if fresh.calls != 1 || sessions.Take("one", second) != nil {
			t.Fatal("unused profile survived idle timeout")
		}
		v, fresh = new(fixtureView), new(fixtureView)
		sessions.Keep("one", first, v, post)
		sessions.Keep("two", second, fresh, post)
		sessions.Clear()
		sessions.Clear()
		if v.calls != 1 || fresh.calls != 1 || sessions.Take("one", second) != nil {
			t.Fatal("lock left a profile open")
		}
	})
}

// Close records disposal of a fixture without opening a platform view.
func (v *fixtureView) Close() error { v.calls++; return nil }

// TestVerificationDomains limits additional interactive navigation to host-approved public DNS roots.
func TestVerificationDomains(t *testing.T) {
	for _, domain := range []string{"example.org", "login.example.org"} {
		if !validVerificationDomain(domain) {
			t.Errorf("rejected %q", domain)
		}
	}
	for _, domain := range []string{"", "org", "co.jp", "localhost", "127.0.0.1", "example.org:443", "https://example.org", "a@example.org", "*.example.org", "foo..example.org", "blogspot.com"} {
		if validVerificationDomain(domain) {
			t.Errorf("accepted %q", domain)
		}
	}
}

// TestPrivateCookieScope narrows host-only verification cookies and rejects foreign scopes.
func TestPrivateCookieScope(t *testing.T) {
	values := privateCookies("video.example.org", []string{
		"good=1; Path=/watch; Secure; HttpOnly", "broad=1; Domain=.example.org; Path=/",
		"foreign=1; Domain=other.example.org", "deleted=1; Max-Age=0", "bad name=value",
	})
	if len(values) != 1 || values[0].Domain != "video.example.org" || values[0].Path != "/watch" || values[0].Name != "good" {
		t.Fatal("unexpected verification scope")
	}
	lines := documentCookies("/watch/1", []*http.Cookie{{Name: "valid", Value: "1"}, {Name: "a\nb", Value: "2"}})
	if len(lines) != 1 || lines[0] != "valid=1; Path=/watch/1; HttpOnly; Secure" {
		t.Fatal("browser seed widened path or failed to protect the value")
	}
}

// TestBrowserPresentation keeps optional selectors scoped to one document and quoted as data.
func TestBrowserPresentation(t *testing.T) {
	selector := `video[data-name="</script>"]` + "\n"
	ctx := web.WithReadySelector(t.Context(), selector)
	if web.ReadySelector(t.Context()) != "" || web.ReadySelector(context.WithoutCancel(ctx)) != selector {
		t.Fatal("readiness leaked into another document or was dropped")
	}
	quoted, _ := json.Marshal(selector)
	for _, script := range []string{playerScript(selector), documentScript(ctx)} {
		if strings.Contains(script, "</script>") || !strings.Contains(script, string(quoted)) {
			t.Fatal("selector interpreted as executable code")
		}
	}
	if playerScript("") != "" || playerScript("  ") != "" {
		t.Fatal("unconfigured site had its document modified")
	}
}

// TestDocumentReadyDeadline exercises an offscreen engine that suspends JavaScript timers.
func TestDocumentReadyDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			ready int
			wait  time.Duration
		}{{"ready", 1, 0}, {"dynamic", 3, 200 * time.Millisecond}, {"absent", 0, 2500 * time.Millisecond}} {
			ctx, cancel := context.WithTimeout(web.WithReadySelector(t.Context(), ".item"), 25*time.Second)
			start := time.Now()
			calls := 0
			doc, err := desktopDocument(ctx, func(ctx context.Context, script string) (any, error) {
				calls++
				if strings.Contains(script, "setTimeout") {
					<-ctx.Done()
					return nil, ctx.Err()
				}
				if !strings.HasSuffix(script, "(true)") && calls != tc.ready {
					return false, nil
				}
				return "snapshot", nil
			})
			if err != nil || doc != "snapshot" || time.Since(start) != tc.wait {
				t.Errorf("%s: snapshot=%v after %s, err=%v", tc.name, doc, time.Since(start), err)
			}
			cancel()
		}
		ctx, cancel := context.WithCancel(web.WithReadySelector(t.Context(), ".missing"))
		calls := 0
		_, err := desktopDocument(ctx, func(context.Context, string) (any, error) { calls++; cancel(); return false, nil })
		if err != context.Canceled || calls != 1 {
			t.Fatal("read after cancellation", calls, err)
		}
	})
}

// TestWebsitePlayer verifies a headless handoff respects the host policy and revocation.
func TestWebsitePlayer(t *testing.T) {
	c := web.New(map[string]web.Site{"catalog": {Domain: "video.example.com", Editable: true, Media: true}})
	c.SetEnabled("catalog", true)
	var p WebsitePlayer
	defer p.Close()
	calls := 0
	open := func(target string) error { calls++; return nil }
	if !NeedsWebsite(web.ErrWebsite) || !NeedsWebsite(web.ErrVerification) || NeedsWebsite(web.ErrRestricted) {
		t.Fatal("fallback scope")
	}
	target := "https://video.example.com/watch/1"
	if err := p.Open(nil, c, "catalog", target, open, nil, nil); err != nil || p.View() != nil || calls != 1 {
		t.Fatal("external handoff", err)
	}
	c.SetPageGuard(func(_ string, from, to *url.URL, lang string) error {
		if strings.HasPrefix(to.Path, "/foreign/") {
			return web.ErrLayout
		}
		return nil
	})
	if err := p.Open(nil, c, "catalog", "https://video.example.com/foreign/watch/1", open, nil, nil); err != web.ErrLayout || calls != 1 {
		t.Fatal("website handoff ignored page policy")
	}
	c.SetDomain("catalog", "new.example.com")
	c.SetEnabled("catalog", true)
	if err := p.Open(nil, c, "catalog", target, open, nil, nil); err != web.ErrRestricted || calls != 1 {
		t.Fatal("previous host authorized")
	}
	c.SetEnabled("catalog", false)
	if err := p.Open(nil, c, "catalog", "https://new.example.com/watch/1", open, nil, nil); err != web.ErrRestricted || calls != 1 {
		t.Fatal("disabled site authorized")
	}
}
