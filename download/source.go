package download

import (
	"bytes"
	"context"
	"encoding/base32"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

var special = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"), netip.MustParsePrefix("100.64.0.0/10"), netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("192.0.2.0/24"), netip.MustParsePrefix("192.88.99.0/24"), netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"), netip.MustParsePrefix("203.0.113.0/24"), netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("2001::/23"), netip.MustParsePrefix("2001:db8::/32"), netip.MustParsePrefix("2002::/16"), netip.MustParsePrefix("3fff::/20"),
}

// publicIP filters actual connect addresses, including mapped IPv4, tunnel and special-use ranges.
func publicIP(ip netip.Addr) bool {
	ip = ip.Unmap()
	if !ip.IsGlobalUnicast() || ip.IsPrivate() || ip.Zone() != "" || ip.Is6() && ip.As16()[0]>>5 != 1 {
		return false
	}
	for _, prefix := range special {
		if prefix.Contains(ip) {
			return false
		}
	}
	return true
}

// endpoint validates syntax without DNS so users can queue a request while offline.
func endpoint(raw string, tracker bool) (*url.URL, error) {
	if len(raw) > 16384 || strings.ContainsAny(raw, "\\\x00\r\n\t ") {
		return nil, ErrInvalid
	}
	u, e := url.Parse(raw)
	if e != nil || u.User != nil || u.Opaque != "" || u.Scheme != "https" && u.Scheme != "http" && !(tracker && u.Scheme == "udp") {
		return nil, ErrInvalid
	}
	host := strings.TrimSuffix(strings.ToLower(u.Hostname()), ".")
	if host == "" || strings.Contains(host, "%") || strings.HasSuffix(u.Host, ":") {
		return nil, ErrInvalid
	}
	if port := u.Port(); port != "" || u.Scheme == "udp" {
		p, e := strconv.ParseUint(port, 10, 16)
		if e != nil || p == 0 {
			return nil, ErrInvalid
		}
	}
	if ip, e := netip.ParseAddr(host); e == nil {
		if !publicIP(ip) {
			return nil, ErrInvalid
		}
	} else {
		if !strings.Contains(host, ".") || strings.HasSuffix(host, ".localhost") || strings.HasSuffix(host, ".local") || strings.ContainsAny(host, ":[]") {
			return nil, ErrInvalid
		}
		if _, e := strconv.ParseUint(host[strings.LastIndexByte(host, '.')+1:], 0, 64); e == nil {
			return nil, ErrInvalid
		}
	}
	if _, e := http.NewRequest("GET", raw, nil); e != nil {
		return nil, ErrInvalid
	}
	return u, nil
}

// publicDial resolves once per connection and dials only vetted numeric addresses.
// Notes: an address assigned to this device is never a download target.
func publicDial(ctx context.Context, network, address string) (net.Conn, error) {
	host, port, e := net.SplitHostPort(address)
	if e != nil {
		return nil, ErrInvalid
	}
	ips, e := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
	if e != nil {
		return nil, ErrOffline
	}
	self := localAddresses()
	var dialer = net.Dialer{Timeout: 10 * time.Second}
	for _, ip := range ips {
		ip = ip.Unmap()
		if !publicIP(ip) || self[ip] {
			continue
		}
		c, e := dialer.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
		if e == nil {
			return c, nil
		}
	}
	return nil, ErrOffline
}

// localAddresses collects assigned addresses for both outbound HTTP and compact peer filtering.
func localAddresses() map[netip.Addr]bool {
	self := map[netip.Addr]bool{}
	addrs, _ := net.InterfaceAddrs()
	for _, addr := range addrs {
		if prefix, e := netip.ParsePrefix(addr.String()); e == nil {
			self[prefix.Addr().Unmap()] = true
		}
	}
	return self
}

// publicClient has no ambient proxy, cookies, authentication or arbitrary redirects.
func publicClient() *http.Client {
	return &http.Client{Transport: &http.Transport{DialContext: publicDial, TLSHandshakeTimeout: 15 * time.Second, ResponseHeaderTimeout: 30 * time.Second, IdleConnTimeout: 30 * time.Second, DisableCompression: true}, CheckRedirect: func(req *http.Request, via []*http.Request) error {
		if len(via) >= 8 || len(via) > 0 && via[len(via)-1].URL.Scheme == "https" && req.URL.Scheme != "https" {
			return ErrInvalid
		}
		req.Header.Del("Referer")
		_, e := endpoint(req.URL.String(), false)
		return e
	}}
}

// component accepts portable leaf names, excluding hidden paths, alternate streams and devices.
func component(name string) bool {
	if len(name) == 0 || len(name) > 245 || !utf8.ValidString(name) || strings.HasPrefix(name, ".") || strings.TrimSpace(name) != name || strings.HasSuffix(name, ".") || !filepath.IsLocal(name) || strings.ContainsAny(name, "/\\:*?\"<>|") || strings.IndexFunc(name, unicode.IsControl) >= 0 {
		return false
	}
	stem, _, _ := strings.Cut(strings.ToUpper(name), ".")
	switch strings.TrimSpace(stem) {
	case "CON", "PRN", "AUX", "NUL", "CONIN$", "CONOUT$":
		return false
	}
	return !(len(stem) == 4 && (strings.HasPrefix(stem, "COM") || strings.HasPrefix(stem, "LPT")) && stem[3] >= '0' && stem[3] <= '9')
}

// validate checks all caller-controlled fields before accepting a request into durable storage.
func (r Request) validate() error {
	if !validID(r.RequestID) || !validID(r.LibraryID) || (len(r.Torrent) > 0) == (r.URI != "") || !utf8.ValidString(r.URI) {
		return ErrInvalid
	}
	if len(r.Torrent) > 0 {
		_, e := parseTorrent(r.Torrent)
		return e
	}
	if strings.HasPrefix(strings.ToLower(r.URI), "magnet:") {
		_, _, e := magnet(r.URI)
		return e
	}
	_, e := endpoint(r.URI, false)
	return e
}

// MagnetKey returns the engine's canonical v1 comparison key without DNS, tracker or engine activity.
// Keep this private key in memory and out of user-visible diagnostics.
func MagnetKey(raw string) (string, error) {
	key, _, err := magnet(raw)
	return key, err
}

// magnet extracts only a v1 infohash and vetted trackers. Additional sources never reach the engine.
func magnet(raw string) (string, []string, error) {
	if len(raw) > 32768 || !utf8.ValidString(raw) {
		return "", nil, ErrInvalid
	}
	u, e := url.Parse(raw)
	if e != nil || u.Scheme != "magnet" || u.Opaque != "" || u.Host != "" || u.User != nil || u.Path != "" || u.Fragment != "" {
		return "", nil, ErrInvalid
	}
	values, e := url.ParseQuery(u.RawQuery)
	if e != nil {
		return "", nil, ErrInvalid
	}
	var hash string
	for _, xt := range values["xt"] {
		if v, ok := strings.CutPrefix(strings.ToLower(xt), "urn:btih:"); ok {
			if hash != "" {
				return "", nil, ErrInvalid
			}
			hash = v
		}
	}
	if len(hash) == 32 {
		b, e := base32.StdEncoding.DecodeString(strings.ToUpper(hash))
		if e != nil {
			return "", nil, ErrInvalid
		}
		hash = hex.EncodeToString(b)
	}
	if _, e = hex.DecodeString(hash); e != nil || len(hash) != 40 {
		return "", nil, ErrInvalid
	}
	for _, key := range []string{"ws", "as", "xs", "x.pe"} {
		if values.Has(key) {
			return "", nil, ErrInvalid
		}
	}
	trackers := values["tr"]
	if len(trackers) > 128 {
		return "", nil, ErrInvalid
	}
	for _, t := range trackers {
		if _, e := endpoint(t, true); e != nil {
			return "", nil, ErrInvalid
		}
	}
	return hash, trackers, nil
}

// bvalue indexes a bounded bencoded value. Its original bytes preserve the exact torrent identity.
type bvalue struct {
	raw  []byte
	text string
	num  int64
	dict map[string]bvalue
	list []bvalue
}

// parseBencode rejects duplicate keys, invalid lengths, deep nesting and trailing bytes.
func parseBencode(data []byte) (bvalue, error) {
	budget := 100000
	var parse func(int) (bvalue, error)
	parse = func(depth int) (bvalue, error) {
		var v bvalue
		budget--
		if len(data) == 0 || depth > 20 || budget < 0 {
			return v, ErrInvalid
		}
		start := data
		switch data[0] {
		case 'd', 'l':
			dict := data[0] == 'd'
			data = data[1:]
			if dict {
				v.dict = make(map[string]bvalue)
			} else {
				v.list = []bvalue{}
			}
			for {
				if len(data) == 0 {
					return v, ErrInvalid
				}
				if data[0] == 'e' {
					data = data[1:]
					break
				}
				item, e := parse(depth + 1)
				if e != nil {
					return v, e
				}
				if dict {
					if item.raw[0] < '0' || item.raw[0] > '9' {
						return v, ErrInvalid
					}
					if _, ok := v.dict[item.text]; ok {
						return v, ErrInvalid
					}
					value, e := parse(depth + 1)
					if e != nil {
						return v, e
					}
					v.dict[item.text] = value
				} else {
					v.list = append(v.list, item)
				}
			}
		case 'i':
			i := bytes.IndexByte(data, 'e')
			if i < 2 || i > 21 {
				return v, ErrInvalid
			}
			s := string(data[1:i])
			n, e := strconv.ParseInt(s, 10, 64)
			if e != nil || strconv.FormatInt(n, 10) != s {
				return v, ErrInvalid
			}
			v.num = n
			data = data[i+1:]
		default:
			i := bytes.IndexByte(data, ':')
			if i < 1 || i > 8 {
				return v, ErrInvalid
			}
			s := string(data[:i])
			n, e := strconv.Atoi(s)
			if e != nil || n < 0 || n > len(data)-i-1 || strconv.Itoa(n) != s {
				return v, ErrInvalid
			}
			v.text = string(data[i+1 : i+1+n])
			data = data[i+1+n:]
		}
		v.raw = start[:len(start)-len(data)]
		return v, nil
	}
	v, e := parse(0)
	if e != nil || len(data) != 0 {
		return bvalue{}, ErrInvalid
	}
	return v, nil
}

// torrentInfo retains only identity bytes and announce URLs. Web seeds and embedded DHT nodes are stripped.
type torrentInfo struct {
	info     []byte
	trackers []string
	private  bool
}

// parseTorrent validates both legacy and UTF-8 path alternatives before launching a file writer.
func parseTorrent(data []byte) (torrentInfo, error) {
	return parseMetainfo(data, true)
}

// parseMetainfo retains the validated info dictionary. Metadata created by aria2 contains
// an expired broker address in announce-list. Only user-selected torrent files supply trackers.
func parseMetainfo(data []byte, userTrackers bool) (torrentInfo, error) {
	var result torrentInfo
	if len(data) == 0 || len(data) > 4<<20 {
		return result, ErrInvalid
	}
	top, e := parseBencode(data)
	if e != nil {
		return result, e
	}
	info := top.dict["info"]
	d := info.dict
	if !component(d["name"].text) || len(d["pieces"].text) == 0 || len(d["pieces"].text)%20 != 0 || d["piece length"].num <= 0 {
		return result, ErrInvalid
	}
	if n, ok := d["name.utf-8"]; ok && !component(n.text) {
		return result, ErrInvalid
	}
	if files, ok := d["files"]; ok {
		if len(files.list) == 0 || len(files.list) > 8192 {
			return result, ErrInvalid
		}
		for _, file := range files.list {
			if len(file.dict["path"].list) == 0 || file.dict["length"].num < 0 || strings.Contains(file.dict["attr"].text, "l") {
				return result, ErrInvalid
			}
			for _, key := range []string{"path", "path.utf-8"} {
				if p, ok := file.dict[key]; ok {
					if len(p.list) == 0 || len(p.list) > 32 {
						return result, ErrInvalid
					}
					for _, c := range p.list {
						if !component(c.text) {
							return result, ErrInvalid
						}
					}
				}
			}
		}
	} else if d["length"].num <= 0 {
		return result, ErrInvalid
	}
	result.info = info.raw
	result.private = d["private"].num != 0
	if !userTrackers {
		return result, nil
	}
	if t := top.dict["announce"].text; t != "" {
		result.trackers = append(result.trackers, t)
	}
	for _, tier := range top.dict["announce-list"].list {
		for _, t := range tier.list {
			result.trackers = append(result.trackers, t.text)
		}
	}
	if len(result.trackers) > 256 {
		return result, ErrInvalid
	}
	for _, t := range result.trackers {
		if _, e := endpoint(t, true); e != nil {
			return result, ErrInvalid
		}
	}
	return result, nil
}

// readBounded never treats a truncated prefix as a complete response.
func readBounded(r io.Reader, limit int64) ([]byte, error) {
	b, e := io.ReadAll(io.LimitReader(r, limit+1))
	if e != nil || int64(len(b)) > limit {
		return nil, ErrTransfer
	}
	return b, nil
}

// sourceError translates errors without propagating URLs or paths.
func sourceError(err error) string {
	for code, target := range map[string]error{"guarded": ErrGuarded, "denied": ErrForbidden, "invalid": ErrInvalid, "storage": ErrStorage, "engine": ErrEngine, "offline": ErrOffline, "wifi": ErrWiFi, "conflict": ErrConflict} {
		if errors.Is(err, target) {
			return code
		}
	}
	return "transfer"
}
