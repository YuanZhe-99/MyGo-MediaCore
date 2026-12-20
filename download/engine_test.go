package download

import (
	"context"
	"encoding/hex"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// TestEngineLimits covers all four seed policies and the edges of each adjustable limit.
func TestEngineLimits(t *testing.T) {
	s := Defaults()
	if !s.MobileWifiOnly {
		t.Error("cellular enabled")
	}
	for i, v := range []string{"0", "15", "60", "180"} {
		s.Seed = i
		if s.Validate() != nil || s.taskOptions()["seed-time"] != v {
			t.Error(i)
		}
	}
	for _, n := range []int{0, 1, 8, 9} {
		s.Concurrency = n
		if (s.Validate() == nil) != (n >= 1 && n <= 8) {
			t.Error(n)
		}
	}
	s = Defaults()
	for _, u := range []string{"https://nas.example/jsonrpc", "http://192.168.0.2:6800/jsonrpc"} {
		s.ExternalRPC = u
		if s.Validate() != nil {
			t.Error(u)
		}
	}
	for _, u := range []string{"http://external.example/jsonrpc", "file:///jsonrpc", "https://user:token@example.org/jsonrpc"} {
		s.ExternalRPC = u
		if s.Validate() == nil {
			t.Error(u)
		}
	}
}

// TestLiveEngine exercises authenticated RPC, the real executable, Wi-Fi gating and on-demand shutdown.
func TestLiveEngine(t *testing.T) {
	exe := os.Getenv("MEDIA_TEST_ARIA")
	if exe == "" {
		t.Skip("set MEDIA_TEST_ARIA to a verified executable")
	}
	dir := t.TempDir()
	var wifi atomic.Bool
	var service atomic.Int32
	engine := &Engine{Mobile: true, NativeBinary: func() (string, string, error) { return exe, "", nil }, WiFi: wifi.Load, Foreground: func(on bool) error {
		if on {
			service.Add(1)
		} else {
			service.Add(-1)
		}
		return nil
	}}
	if _, e := engine.acquire(t.Context(), dir, false, true); e != ErrWiFi || service.Load() != 0 {
		t.Fatal(e)
	}
	wifi.Store(true)
	c, e := engine.acquire(t.Context(), dir, false, true)
	if e != nil {
		t.Fatal(e)
	}
	p := engine.proc
	func() {
		defer engine.release(c)
		second, e := engine.acquire(t.Context(), dir, true, true)
		if e != nil {
			t.Fatal(e)
		}
		defer engine.release(second)
		if c != second || service.Load() != 1 {
			t.Fatal("extra instance")
		}
		ip, e := url.Parse(c.url)
		key, ke := hex.DecodeString(c.token)
		if e != nil || ip.Hostname() != "127.0.0.1" || ip.Port() == "6800" || ke != nil || len(key) != 24 {
			t.Fatal("invalid endpoint")
		}
		for _, arg := range p.cmd.Args {
			if strings.Contains(arg, c.token) {
				t.Fatal("secret in process arguments")
			}
		}
		if entries, e := os.ReadDir(dir); e != nil || len(entries) != 0 {
			t.Error("startup left a configuration file", e)
		}
		if e = engine.ApplyLimits(t.Context()); e != nil {
			t.Error(e)
		}
		bad := newRPC(c.url, "denied", false)
		defer bad.client.CloseIdleConnections()
		ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
		defer cancel()
		if e = bad.call(ctx, "getGlobalStat", nil); e == nil {
			t.Error("invalid secret accepted")
		}
	}()
	if service.Load() != 0 {
		t.Fatal("foreground leak")
	}
	select {
	case <-p.done:
	case <-time.After(time.Second):
		t.Fatal("child still running")
	}
}
