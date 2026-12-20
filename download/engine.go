package download

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Settings are strictly local preferences. Secrets are supplied by the platform credential store.
type Settings struct {
	CustomPath     string   `json:"customPath,omitempty"`
	ExternalRPC    string   `json:"externalRpc,omitempty"`
	Concurrency    int      `json:"concurrency"`
	DownloadBPS    int64    `json:"downloadBps"`
	UploadBPS      int64    `json:"uploadBps"`
	Seed           int      `json:"seed"`
	BTMaxPeers     int      `json:"btMaxPeers"`
	MobileWifiOnly bool     `json:"mobileWifiOnly"`
	Trackers       []string `json:"trackers,omitempty"`
}

// Defaults avoids cellular traffic and leaves seeding off until opted in.
func Defaults() Settings { return Settings{Concurrency: 3, BTMaxPeers: 55, MobileWifiOnly: true} }

// Validate prevents invalid limits and accepts only an explicit HTTP(S) JSON-RPC endpoint.
func (s Settings) Validate() error {
	if s.Concurrency < 1 || s.Concurrency > 8 || s.BTMaxPeers < 10 || s.BTMaxPeers > 200 || s.DownloadBPS < 0 || s.UploadBPS < 0 || s.Seed < 0 || s.Seed > 3 || len(s.Trackers) > 128 {
		return ErrInvalid
	}
	if s.CustomPath != "" && !filepath.IsAbs(s.CustomPath) {
		return ErrInvalid
	}
	if s.ExternalRPC != "" {
		u, e := url.Parse(s.ExternalRPC)
		if e != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path != "/jsonrpc" {
			return ErrInvalid
		}
		ip, _ := netip.ParseAddr(u.Hostname())
		if u.Scheme != "https" && !(u.Scheme == "http" && (ip.IsLoopback() || ip.IsPrivate() || strings.EqualFold(u.Hostname(), "localhost"))) {
			return ErrInvalid
		}
	}
	for _, tr := range s.Trackers {
		if _, e := endpoint(tr, true); e != nil {
			return ErrInvalid
		}
	}
	return nil
}

// limits are per-engine configuration options for the app-owned process.
func (s Settings) limits() map[string]string {
	return map[string]string{"max-concurrent-downloads": strconv.Itoa(s.Concurrency), "max-overall-download-limit": strconv.FormatInt(s.DownloadBPS, 10), "max-overall-upload-limit": strconv.FormatInt(s.UploadBPS, 10)}
}

// taskOptions keeps ratios, durations and peer limits scoped to jobs created here.
func (s Settings) taskOptions() map[string]string {
	seed := [4][2]string{{"0", "0"}, {"15", "0.5"}, {"60", "1.0"}, {"180", "2.0"}}[s.Seed]
	return map[string]string{"bt-max-peers": strconv.Itoa(s.BTMaxPeers), "seed-time": seed[0], "seed-ratio": seed[1], "follow-torrent": "false", "file-allocation": "none", "allow-overwrite": "false", "auto-file-renaming": "false", "continue": "true", "check-certificate": "true", "check-integrity": "true", "bt-enable-lpd": "false", "enable-peer-exchange": "false"}
}

// rpc is owned by one local process or an explicitly configured external appliance.
type rpc struct {
	url, token string
	client     *http.Client
	external   bool
}

// newRPC never forwards credentials through a system proxy, cookies or redirects.
func newRPC(address, secret string, external bool) *rpc {
	return &rpc{address, secret, &http.Client{Transport: &http.Transport{DialContext: (&net.Dialer{Timeout: 5 * time.Second}).DialContext, IdleConnTimeout: 15 * time.Second}, Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, external}
}

// call sends a single authenticated command and hides error text, paths and secrets from callers.
func (c *rpc) call(ctx context.Context, method string, out any, args ...any) error {
	id := NewID()
	params := append([]any{"token:" + c.token}, args...)
	data, e := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": id, "method": "aria2." + method, "params": params})
	if e != nil {
		return ErrInvalid
	}
	req, e := http.NewRequestWithContext(ctx, "POST", c.url, bytes.NewReader(data))
	if e != nil {
		return ErrEngine
	}
	req.Header.Set("Content-Type", "application/json")
	resp, e := c.client.Do(req)
	if e != nil {
		return ErrOffline
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return ErrEngine
	}
	var reply struct {
		ID      string          `json:"id"`
		Version string          `json:"jsonrpc"`
		Result  json.RawMessage `json:"result"`
		Error   json.RawMessage `json:"error"`
	}
	raw, e := readBounded(resp.Body, 8<<20)
	if e != nil || json.Unmarshal(raw, &reply) != nil || reply.ID != id || reply.Version != "2.0" || len(reply.Error) > 0 || len(reply.Result) == 0 {
		return ErrEngine
	}
	if out != nil && json.Unmarshal(reply.Result, out) != nil {
		return ErrEngine
	}
	return nil
}

// process retains the only Wait owner and a completion signal for bounded shutdown.
type process struct {
	*rpc
	cmd  *exec.Cmd
	done chan struct{}
}

// launch starts a single loopback RPC listener. Its secret is never a command-line argument.
// Side effects: writes an owner-only temporary configuration and removes it after startup.
func launch(ctx context.Context, exe, state, cert string, s Settings) (*process, error) {
	if e := s.Validate(); e != nil {
		return nil, e
	}
	if !filepath.IsAbs(exe) || !filepath.IsAbs(state) || strings.ContainsAny(cert, "\n\r") {
		return nil, ErrInvalid
	}
	l, e := net.Listen("tcp4", "127.0.0.1:0")
	if e != nil {
		return nil, ErrEngine
	}
	defer l.Close()
	port := l.Addr().(*net.TCPAddr).Port
	if port == 6800 {
		return nil, ErrEngine
	}
	var secret [24]byte
	rand.Read(secret[:])
	token := hex.EncodeToString(secret[:])
	conf := s.limits()
	conf["rpc-secret"] = token
	conf["rpc-listen-port"] = strconv.Itoa(port)
	conf["stop-with-process"] = strconv.Itoa(os.Getpid())
	if cert != "" {
		conf["ca-certificate"] = cert
	}
	var buf strings.Builder
	buf.WriteString(`enable-rpc=true
rpc-listen-all=false
rpc-allow-origin-all=false
rpc-save-upload-metadata=false
disable-ipv6=true
enable-dht=false
enable-dht6=false
enable-peer-exchange=false
bt-enable-lpd=false
bt-exclude-tracker=*
no-netrc=true
follow-torrent=false
check-certificate=true
auto-save-interval=5
summary-interval=0
console-log-level=error
quiet=true
disk-cache=0
`)
	for k, v := range conf {
		fmt.Fprintf(&buf, "%s=%s\n", k, v)
	}
	f, e := os.CreateTemp(state, ".rpc-*")
	if e != nil {
		return nil, ErrStorage
	}
	defer os.Remove(f.Name())
	_, e = f.WriteString(buf.String())
	if errors.Join(e, f.Close()) != nil {
		return nil, ErrStorage
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	cmd := exec.Command(exe, "--conf-path="+f.Name())
	cmd.Dir = state
	configureProcess(cmd)
	for _, v := range os.Environ() {
		key, _, _ := strings.Cut(v, "=")
		if !strings.HasSuffix(strings.ToLower(key), "_proxy") {
			cmd.Env = append(cmd.Env, v)
		}
	}
	c := newRPC("http://"+l.Addr().String()+"/jsonrpc", token, false)
	_ = l.Close()
	if e = cmd.Start(); e != nil {
		return nil, ErrEngine
	}
	p := &process{c, cmd, make(chan struct{})}
	go func() { _ = cmd.Wait(); close(p.done) }()
	ready, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	timer := time.NewTicker(60 * time.Millisecond)
	defer timer.Stop()
	for {
		select {
		case <-ready.Done():
			p.stop()
			return nil, ErrEngine
		case <-p.done:
			c.client.CloseIdleConnections()
			return nil, ErrEngine
		case <-timer.C:
			var version struct {
				Version string `json:"version"`
			}
			if c.call(ready, "getVersion", &version) == nil && version.Version != "" {
				return p, nil
			}
		}
	}
}

// stop waits for control files to flush before killing an unresponsive child. The encrypted queue is the session.
func (p *process) stop() {
	defer p.client.CloseIdleConnections()
	select {
	case <-p.done:
		return
	default:
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	_ = p.call(ctx, "shutdown", nil)
	select {
	case <-p.done:
	case <-ctx.Done():
		_ = p.cmd.Process.Kill()
		<-p.done
	}
}

// Engine binds the process to the current activity count. No process or service survives the last job.
type Engine struct {
	Bundle       string
	Mobile       bool
	NativeBinary func() (path, caFile string, err error)
	Foreground   func(bool) error
	WiFi         func() bool
	Secret       func(endpoint string) (string, error)
	Preferences  func() Settings
	mu           sync.Mutex
	users        int
	proc         *process
	http         *http.Client
}

// settings reads the current device-local limits.
func (e *Engine) settings() Settings {
	if e.Preferences != nil {
		return e.Preferences()
	}
	return Defaults()
}

// available checks the mobile transport immediately before starting or continuing work.
func (e *Engine) available() bool {
	return !e.Mobile || !e.settings().MobileWifiOnly || e.WiFi != nil && e.WiFi()
}

// acquire starts the requested engine on demand. Only direct links may fall back to Go.
// Notes: peer work never forwards untrusted requests to a separately administered NAS.
func (e *Engine) acquire(ctx context.Context, state string, direct, local bool) (*rpc, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	s := e.settings()
	if err := s.Validate(); err != nil {
		return nil, err
	}
	if !e.available() {
		return nil, ErrWiFi
	}
	if s.ExternalRPC != "" && local && !e.Mobile {
		if e.Secret == nil {
			return nil, ErrEngine
		}
		secret, err := e.Secret(s.ExternalRPC)
		if err != nil || secret == "" {
			return nil, ErrEngine
		}
		return newRPC(s.ExternalRPC, secret, true), nil
	}
	if e.users == 0 && e.Mobile {
		if e.Foreground == nil || e.Foreground(true) != nil {
			return nil, ErrEngine
		}
	}
	if e.proc != nil {
		select {
		case <-e.proc.done:
			e.proc.client.CloseIdleConnections()
			e.proc = nil
		default:
		}
	}
	if e.proc == nil {
		var path, cert string
		var err error
		if e.Mobile {
			if e.NativeBinary != nil {
				path, cert, err = e.NativeBinary()
			} else {
				err = ErrEngine
			}
		} else {
			path, err = FindEngine(s.CustomPath, state, e.Bundle)
		}
		if err == nil {
			e.proc, err = launch(ctx, path, state, cert, s)
		}
		if err != nil && !direct {
			if e.users == 0 && e.Mobile {
				_ = e.Foreground(false)
			}
			return nil, err
		}
	}
	e.users++
	if e.proc != nil {
		return e.proc.rpc, nil
	}
	return nil, nil
}

// release stops only the engine owned by this process. An external server is never shut down.
func (e *Engine) release(c *rpc) {
	if c != nil && c.external {
		c.client.CloseIdleConnections()
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.users--
	if e.users > 0 {
		return
	}
	if e.proc != nil {
		e.proc.stop()
		e.proc = nil
	}
	if e.Mobile {
		_ = e.Foreground(false)
	}
}

// ApplyLimits updates the running private engine without changing an external user's global settings.
func (e *Engine) ApplyLimits(ctx context.Context) error {
	s := e.settings()
	if err := s.Validate(); err != nil {
		return err
	}
	e.mu.Lock()
	p := e.proc
	e.mu.Unlock()
	if p == nil {
		return nil
	}
	return p.call(ctx, "changeGlobalOption", nil, s.limits())
}
