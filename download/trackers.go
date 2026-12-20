package download

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
)

const trackerList = "https://raw.githubusercontent.com/ngosang/trackerslist/master/trackers_best.txt"

// RefreshTrackers fetches the public list only on explicit request. The caller saves it on success.
func RefreshTrackers(ctx context.Context) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	c := publicClient()
	defer c.CloseIdleConnections()
	req, _ := http.NewRequestWithContext(ctx, "GET", trackerList, nil)
	resp, e := c.Do(req)
	if e != nil {
		return nil, ErrOffline
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return nil, ErrOffline
	}
	raw, e := readBounded(resp.Body, 256<<10)
	if e != nil {
		return nil, e
	}
	return parseTrackers(string(raw))
}

// parseTrackers deduplicates vetted HTTP and UDP announce URLs and caps work per update.
func parseTrackers(body string) ([]string, error) {
	var out []string
	for line := range strings.Lines(body) {
		s := strings.TrimSpace(line)
		if _, e := endpoint(s, true); e != nil || slices.Contains(out, s) {
			continue
		}
		out = append(out, s)
		if len(out) == 128 {
			break
		}
	}
	if len(out) == 0 {
		return nil, ErrInvalid
	}
	return out, nil
}

// announceHTTP returns only compact peer bytes. Other tracker fields never reach aria2.
func announceHTTP(ctx context.Context, client *http.Client, u *url.URL, query url.Values) []byte {
	q := u.Query()
	for _, k := range []string{"info_hash", "peer_id", "port", "uploaded", "downloaded", "left", "event", "key"} {
		if query.Has(k) {
			q.Set(k, query.Get(k))
		}
	}
	q.Set("compact", "1")
	q.Set("numwant", "100")
	u.RawQuery = q.Encode()
	req, e := http.NewRequestWithContext(ctx, "GET", u.String(), nil)
	if e != nil {
		return nil
	}
	resp, e := client.Do(req)
	if e != nil {
		return nil
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return nil
	}
	data, e := readBounded(resp.Body, 256<<10)
	if e != nil {
		return nil
	}
	entry, e := parseBencode(data)
	if e != nil {
		return nil
	}
	return []byte(entry.dict["peers"].text)
}

// announceUDP implements the IPv4 compact announce exchange with a connected, vetted UDP socket.
func announceUDP(ctx context.Context, u *url.URL, q url.Values) []byte {
	if len(q.Get("info_hash")) != 20 || len(q.Get("peer_id")) != 20 {
		return nil
	}
	conn, e := publicDial(ctx, "udp4", u.Host)
	if e != nil {
		return nil
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}
	order := binary.BigEndian
	var request [98]byte
	var answer [8192]byte
	exchange := func(action uint32, size int) int {
		order.PutUint32(request[8:], action)
		rand.Read(request[12:16])
		if _, e := conn.Write(request[:size]); e != nil {
			return 0
		}
		n, e := conn.Read(answer[:])
		if e != nil || n < 8 || order.Uint32(answer[:]) != action || order.Uint32(answer[4:]) != order.Uint32(request[12:]) {
			return 0
		}
		return n
	}
	order.PutUint64(request[:], 0x41727101980)
	if exchange(0, 16) < 16 {
		return nil
	}
	copy(request[:8], answer[8:16])
	copy(request[16:36], q.Get("info_hash"))
	copy(request[36:56], q.Get("peer_id"))
	for i, k := range []string{"downloaded", "left", "uploaded"} {
		v, _ := strconv.ParseUint(q.Get(k), 10, 64)
		order.PutUint64(request[56+i*8:], v)
	}
	order.PutUint32(request[80:], map[string]uint32{"completed": 1, "started": 2, "stopped": 3}[q.Get("event")])
	rand.Read(request[88:92])
	order.PutUint32(request[92:], 100)
	port, e := strconv.ParseUint(q.Get("port"), 10, 16)
	if e != nil || port == 0 {
		return nil
	}
	order.PutUint16(request[96:], uint16(port))
	n := exchange(1, 98)
	if n < 20 {
		return nil
	}
	return answer[20:n]
}

// filterPeers discards private, local and malformed tracker results before the engine can connect.
func filterPeers(peers []byte, self map[netip.Addr]bool) []byte {
	if len(peers)%6 != 0 {
		return nil
	}
	var filtered []byte
	for len(peers) > 0 && len(filtered) < 6*200 {
		ip := netip.AddrFrom4([4]byte(peers[:4]))
		if publicIP(ip) && !self[ip] && binary.BigEndian.Uint16(peers[4:]) != 0 {
			filtered = append(filtered, peers[:6]...)
		}
		peers = peers[6:]
	}
	return filtered
}

// trackerBridge gives aria2 a single local announce URL. The next announce reads updated preferences.
// Notes: private swarms use only the original list. No peer-supplied DHT, PEX or web seed is enabled.
func (e *Engine) trackerBridge(ctx context.Context, client *http.Client, original []string, private bool) (string, func(), error) {
	return localBridge(ctx, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if len(q.Get("info_hash")) != 20 || len(q.Get("peer_id")) != 20 {
			w.WriteHeader(400)
			return
		}
		trackers := slices.Clone(original)
		if !private {
			for _, s := range e.settings().Trackers {
				if !slices.Contains(trackers, s) {
					trackers = append(trackers, s)
				}
			}
			if len(trackers) == 0 {
				trackers = []string{"udp://tracker.opentrackr.org:1337/announce", "udp://open.stealth.si:80/announce", "udp://tracker.torrent.eu.org:451/announce"}
			}
		}
		ctx, cancel := context.WithTimeout(r.Context(), 8*time.Second)
		defer cancel()
		replies := make(chan []byte, len(trackers))
		slots := make(chan struct{}, 5)
		for _, s := range trackers {
			go func() {
				select {
				case slots <- struct{}{}:
				case <-ctx.Done():
					return
				}
				defer func() { <-slots }()
				u, err := endpoint(s, true)
				var peers []byte
				if err == nil {
					call, stop := context.WithTimeout(ctx, 3*time.Second)
					defer stop()
					if u.Scheme == "udp" {
						peers = announceUDP(call, u, q)
					} else {
						peers = announceHTTP(call, client, u, q)
					}
				}
				replies <- peers
			}()
		}
		var peers []byte
		self := localAddresses()
	collect:
		for range trackers {
			select {
			case <-ctx.Done():
				break collect
			case b := <-replies:
				peers = append(peers, filterPeers(b, self)...)
				if len(peers) >= 6*50 {
					break collect
				}
			}
		}
		w.Header().Set("Content-Type", "text/plain")
		_, _ = fmt.Fprintf(w, "d8:intervali180e5:peers%d:%se", len(peers), peers)
	})
}
