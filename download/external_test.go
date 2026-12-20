package download

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestExternalEngine exercises an independently owned aria2 instance in a different private directory.
// Inputs: MEDIA_TEST_ARIA and a licensed HTTPS clip with MEDIA_TEST_SOURCE and MEDIA_TEST_SHA256.
func TestExternalEngine(t *testing.T) {
	exe, uri, want := os.Getenv("MEDIA_TEST_ARIA"), os.Getenv("MEDIA_TEST_SOURCE"), os.Getenv("MEDIA_TEST_SHA256")
	if exe == "" || uri == "" || len(want) != 64 {
		t.Skip("provide the engine and a fixture with a known digest")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 55*time.Second)
	defer cancel()
	remote := t.TempDir()
	service, e := launch(ctx, exe, remote, "", Defaults())
	if e != nil {
		t.Fatal(e)
	}
	defer service.stop()
	var unrelated string
	if e = service.call(ctx, "addUri", &unrelated, []string{uri}, map[string]string{"pause": "true", "out": "unrelated.part"}); e != nil {
		t.Fatal(e)
	}
	defer service.call(ctx, "forceRemove", nil, unrelated)
	var original map[string]string
	if e = service.call(ctx, "getGlobalOption", &original); e != nil {
		t.Fatal(e)
	}
	q := testQueue(t)
	center := NewCenter(q, &Engine{})
	keys := map[string]string{}
	center.SaveSecret = func(k, v string) error { keys[k] = v; return nil }
	center.Engine.Secret = func(k string) (string, error) { return keys[k], nil }
	cfg := center.Settings()
	cfg.ExternalRPC = service.url
	cfg.UploadBPS = 3072
	if e = center.Save(ctx, cfg, ""); e == nil {
		t.Fatal("missing credentials")
	}
	if e = center.Save(ctx, cfg, service.token); e != nil {
		t.Fatal(e)
	}
	if e = center.Save(ctx, cfg, ""); e != nil {
		t.Fatal("stored credential not retained", e)
	}
	onDisk, e := os.ReadFile(filepath.Join(q.host.StateDir, "downloads.json"))
	if e != nil || bytes.Contains(onDisk, []byte(service.token)) {
		t.Fatal("unsafe preference file", e)
	}
	if NewCenter(q, &Engine{}).Settings().ExternalRPC != service.url {
		t.Fatal("lost external endpoint")
	}
	q.host.Imported = func(context.Context, string, []string) error {
		t.Error("local import on external engine")
		return ErrStorage
	}
	req := testSource()
	req.URI = uri
	job, e := q.Submit(ctx, "", req)
	if e != nil {
		t.Fatal(e)
	}
	func() { stop := startQueue(t, q, center.Engine); defer stop(); awaitTask(t, q, job.ID, Completed) }()
	if e = service.call(ctx, "getVersion", nil); e != nil {
		t.Fatal("external process stopped", e)
	}
	var other struct{ Status string }
	if e = service.call(ctx, "tellStatus", &other, unrelated, []string{"status"}); e != nil || other.Status != "paused" {
		t.Fatal("unrelated work affected", other.Status, e)
	}
	var current map[string]string
	if e = service.call(ctx, "getGlobalOption", &current); e != nil || current["max-overall-upload-limit"] != original["max-overall-upload-limit"] {
		t.Fatal("external limits changed", e)
	}
	var found bool
	entries, e := os.ReadDir(remote)
	if e != nil {
		t.Fatal(e)
	}
	for _, file := range entries {
		if !mediaName(file.Name()) {
			continue
		}
		b, e := os.ReadFile(filepath.Join(remote, file.Name()))
		if e != nil {
			t.Fatal(e)
		}
		sum := sha256.Sum256(b)
		if hex.EncodeToString(sum[:]) != want {
			t.Fatal("wrong external content")
		}
		found = true
		t.Log("remote contents verified", len(b))
	}
	if !found {
		t.Fatal("external file not found in remote working directory")
	}
	lib, e := q.library(ctx, "", "main")
	if e != nil {
		t.Fatal(e)
	}
	files, e := os.ReadDir(lib.Root)
	if e != nil || len(files) != 0 {
		t.Fatal("local writes", len(files), e)
	}
}

// TestExternalNeverReceivesPeerWork checks a local choice cannot delegate peer-supplied requests.
func TestExternalNeverReceivesPeerWork(t *testing.T) {
	s := Defaults()
	s.ExternalRPC = "https://nas.example.org/jsonrpc"
	s.CustomPath = filepath.Join(t.TempDir(), "missing")
	engine := &Engine{Preferences: func() Settings { return s }, Secret: func(string) (string, error) {
		t.Fatal("queried NAS credential for an incoming request")
		return "", nil
	}}
	c, e := engine.acquire(t.Context(), t.TempDir(), true, false)
	if e != nil {
		t.Fatal(e)
	}
	defer engine.release(c)
	if c != nil && c.external {
		t.Fatal("delegated incoming request")
	}
}
