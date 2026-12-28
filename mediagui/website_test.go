package mediagui

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/YuanZhe-99/MyGo-MediaCore/online/web"
)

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
