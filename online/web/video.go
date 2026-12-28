package web

import (
	"cmp"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/online"
	"golang.org/x/net/html"
)

var resolution = regexp.MustCompile(`(?i)\b(2160p|1080p|720p|480p|4k|8k)\b`)

// DirectStreams reads direct video sources after the adapter verifies the item
// and removes unrelated previews. Multiple players and script-only pages use the website.
func (c *Client) DirectStreams(source string, root *html.Node, base *url.URL) ([]online.Stream, error) {
	if !c.Enabled(source) {
		return nil, ErrDisabled
	}
	if root == nil || !c.policies[source].Allows(c.Name(source), base, Page) {
		return nil, ErrRestricted
	}
	var streams []online.Stream
	seen := map[string]bool{}
	expired := false
	var player *html.Node
	for el := range root.Descendants() {
		if el.Data != "video" && !(el.Data == "source" && el.Parent != nil && el.Parent.Data == "video") {
			continue
		}
		video := el
		if el.Data == "source" {
			video = el.Parent
		}
		if player != nil && player != video {
			return nil, ErrWebsite
		}
		player = video
		if Attr(el, "data-drm") != "" || Attr(video, "data-drm") != "" || strings.HasPrefix(Attr(el, "type"), "audio/") {
			continue
		}
		u := Resolve(base, Attr(el, "src"))
		if !c.policies[source].Allows(base.Host, u, Stream) || seen[u.String()] {
			continue
		}
		choice := online.Stream{Format: online.Progressive, URL: online.NewLink(u.String())}
		if strings.HasSuffix(u.Path, ".m3u8") {
			choice.Format = online.HLS
		} else if !strings.HasSuffix(u.Path, ".mp4") && !strings.HasSuffix(u.Path, ".webm") {
			continue
		}
		if label := resolution.FindString(Attr(el, "label", "data-quality")); label != "" {
			choice.Label = label
		}
		if epoch, err := strconv.ParseInt(cmp.Or(u.Query().Get("expires"), u.Query().Get("exp")), 10, 64); err == nil {
			choice.ExpiresAt = time.Unix(epoch, 0)
		}
		if err := choice.Validate(c.Now()); err != nil {
			expired = expired || err == online.ErrExpired
			continue
		}
		streams = append(streams, choice)
		seen[u.String()] = true
		if len(streams) >= 12 {
			break
		}
	}
	if len(streams) == 0 {
		if expired {
			return nil, online.ErrExpired
		}
		return nil, ErrWebsite
	}
	return streams, nil
}
