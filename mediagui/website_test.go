package mediagui

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"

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
	v.result.Address = "https://other.example.org/items/1"
	if _, _, err := read(t.Context(), item, 1024); err == nil {
		t.Fatal("cross-origin final page accepted")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	before := v.calls
	if _, _, err := read(ctx, item, 1024); err == nil || v.calls != before {
		t.Fatal("cancelled read")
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
