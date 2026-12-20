package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/YuanZhe-99/MyGo-MediaCore/core"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

func TestSecurityBoundariesAuthTraversalAndRedaction(t *testing.T) {
	ctx := context.Background()
	node, err := core.Open(ctx, t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()

	// Seed a task with sensitive token and user path to verify diagnostics redaction.
	_, _ = node.Store().CreateTask(ctx, storage.TaskRecord{
		Kind:        "fetch",
		Title:       "Sync",
		Status:      "completed",
		RedactedLog: `Bearer supersecrettoken123 C:\Users\alice\private\secret.mp4`,
	})

	srv := New(node)
	if err := srv.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Shutdown(ctx)

	base := "http://" + srv.Addr()

	// 1. Unauthenticated request to protected endpoint must return 401.
	resp, err := http.Get(base + "/api/v1/diagnostics")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without bearer token, got %d", resp.StatusCode)
	}

	// 2. Path traversal attempt on /api/v1/assets/{name} must be rejected (400/403/404).
	for _, evil := range []string{"..%2fnode.json", "..%5cnode.json", "sub/../../node.json"} {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, base+"/api/v1/assets/"+evil, nil)
		req.Header.Set("Authorization", "Bearer "+srv.Token())
		r, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		r.Body.Close()
		if r.StatusCode == http.StatusOK {
			t.Fatalf("path traversal %q unexpectedly returned 200 OK!", evil)
		}
	}

	// 3. Symlink escape outside library root must be refused by ResolveLocalStreamFile.
	outside := filepath.Join(t.TempDir(), "secret.txt")
	_ = os.WriteFile(outside, []byte("top-secret"), 0o600)
	root := t.TempDir()
	lib, err := node.CreateLibrary(ctx, core.CreateLibraryInput{Name: "SecLib", Roots: []string{root}})
	if err != nil {
		t.Fatal(err)
	}
	w, _, _, err := node.RegisterWork(ctx, core.RegisterWorkInput{
		LibraryID: lib.LibraryID, RawCode: "SEC-001", Title: "Sec",
		RootPath: root, RelPath: "../secret.txt", SizeBytes: 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	det, err := node.GetWorkDetail(ctx, w.MediaID)
	if err != nil || len(det.Files) == 0 {
		t.Fatalf("expected file row, err=%v", err)
	}
	if _, _, err := node.ResolveLocalStreamFile(ctx, det.Files[0].FileID); err == nil {
		t.Fatal("expected ResolveLocalStreamFile to block ../ path traversal outside library root!")
	}

	// 4. Diagnostics endpoint must redact tokens and private user paths.
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, base+"/api/v1/diagnostics", nil)
	req.Header.Set("Authorization", "Bearer "+srv.Token())
	r, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	if r.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on authenticated diagnostics, got %d", r.StatusCode)
	}
	body, _ := io.ReadAll(r.Body)
	if strings.Contains(string(body), "supersecrettoken123") || strings.Contains(string(body), `C:\Users\alice`) {
		t.Fatalf("diagnostics leaked sensitive token or user path: %s", string(body))
	}
	var parsed core.DiagnosticsBundle
	if err := json.Unmarshal(body, &parsed); err != nil || parsed.Telemetry != "permanently_off" {
		t.Fatalf("unexpected diagnostics payload: %s", string(body))
	}
}

func TestNewWithTokenRejectsWeakAndHonorsStrongOperatorToken(t *testing.T) {
	ctx := context.Background()
	node, err := core.Open(ctx, t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()

	for _, bad := range []string{"short", "too-short-31-characters-1234567", "has space inside 32-char-token-xxxx"} {
		if _, err := NewWithToken(node, bad); !errors.Is(err, ErrWeakAPIToken) {
			t.Fatalf("NewWithToken(%q) = %v, want ErrWeakAPIToken", bad, err)
		}
	}

	opTok := "0123456789abcdef0123456789abcdef-headless-op"
	srv, err := NewWithToken(node, opTok)
	if err != nil {
		t.Fatalf("NewWithToken valid failed: %v", err)
	}
	if err := srv.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Shutdown(ctx)

	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+srv.Addr()+"/api/v1/status", nil)
	req.Header.Set("Authorization", "Bearer "+opTok)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status with operator token = %d, want 200", resp.StatusCode)
	}
}
