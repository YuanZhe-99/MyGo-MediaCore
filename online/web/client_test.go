package web

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"testing"

	"github.com/YuanZhe-99/MyGo-MediaCore/online"
)

// TestPageGuard rejects a different language before following redirects or learning its links.
func TestPageGuard(t *testing.T) {
	c := New(map[string]Site{"catalog": {Domain: "catalog.example.com", AllowRedirects: true, PathKey: func(path string) string { return strings.TrimPrefix(path, "/other") }}})
	c.SetEnabled("catalog", true)
	declined := errors.New("language unavailable")
	c.SetPageGuard(func(source string, from, to *url.URL, lang string) error {
		if strings.HasPrefix(to.Path, "/ko/") || lang == "ko" {
			return declined
		}
		return nil
	})
	c.Transport = transportFunc(func(r *http.Request) (*http.Response, error) {
		resp := &http.Response{StatusCode: 200, Request: r, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`<html lang="ko"><a href="/other/item">Fixture</a></html>`))}
		switch r.URL.Path {
		case "/start":
			resp.StatusCode = 302
			resp.Header.Set("Location", "/ko/next")
		case "/ko/next":
			t.Fatal("followed declined redirect")
		}
		return resp, nil
	})
	for _, page := range []string{"start", "page"} {
		_, err := Request(t.Context(), c, "catalog", func(ctx context.Context, _ uint64) (bool, error) {
			_, _, err := c.Document(ctx, "catalog", c.Website("catalog")+page)
			return true, err
		})
		if !errors.Is(err, declined) {
			t.Errorf("%s: %v", page, err)
		}
	}
	item, _ := url.Parse(c.Website("catalog") + "item")
	if c.PageAddress("catalog", item) != item.String() {
		t.Fatal("rejected page influenced the session")
	}
}

// TestBrowserDocument distinguishes denied pages from interactive checks and
// ensures a new origin cannot supply links even after a successful navigation.
func TestBrowserDocument(t *testing.T) {
	for _, tc := range []struct {
		final  string
		status int
		body   string
		want   error
	}{
		{"https://film.example.com/route/en", 200, "<article>Fixture</article>", nil},
		{"https://other.example.com/", 200, "", ErrRestricted},
		{"http://film.example.com/", 200, "", ErrRestricted},
		{"https://film.example.com/", 403, "", ErrRestricted},
		{"https://film.example.com/", 403, "<title>Just a moment</title>", ErrVerification},
		{"https://film.example.com/login/", 200, "", online.ErrUnauthorized},
		{"https://film.example.com/", 429, "", online.ErrRateLimited},
		{"https://film.example.com/", 404, "", online.ErrNotFound},
	} {
		body, base, err := browserDocument(Site{Domain: "film.example.com"}, "film.example.com", tc.body, tc.final, tc.status)
		if !errors.Is(err, tc.want) || err == nil && (string(body) != tc.body || base.String() != tc.final) {
			t.Errorf("status %d: %v", tc.status, err)
		}
	}
}

// TestDestinations covers DNS rebinding targets and confused URL forms.
func TestDestinations(t *testing.T) {
	for _, ip := range strings.Fields("127.0.0.1 127.7.8.9 ::1 ::ffff:10.1.1.1 169.254.169.254 fc00::1 100.64.0.7 192.168.1.1 2001:db8::1 64:ff9b::7f00:1 0.0.0.0 192.0.2.1 198.18.1.4 2002:7f00:1::1") {
		if publicIP(netip.MustParseAddr(ip)) {
			t.Errorf("non-public destination %s", ip)
		}
	}
	for _, raw := range []string{"http://film.example.com/a.mp4", "https://other.invalid/a.mp4", "https://film.example.com:444/a.mp4", "https://film.example.com.evil.invalid/a.mp4", "https://user@film.example.com/a.mp4", "https://film.example.com/a.mp4#secret", "https://film.example.com/key.bin", "https://media.example.com/item.mp4", "https://film.example.com/%2e%2e/a.mp4"} {
		if testClient().AllowedStream("video", raw) {
			t.Error("untrusted stream accepted")
		}
	}
}
