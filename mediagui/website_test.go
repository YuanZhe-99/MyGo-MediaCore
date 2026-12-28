package mediagui

import (
	"testing"

	"github.com/YuanZhe-99/MyGo-MediaCore/online/web"
)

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
