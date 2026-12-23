package server

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/YuanZhe-99/MyGo-MediaCore/core"
	"github.com/YuanZhe-99/MyGo-MediaCore/download"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// TestLegacyPermissionUpdate keeps queued peer jobs intact across changes from older clients.
func TestLegacyPermissionUpdate(t *testing.T) {
	ctx := t.Context()
	n, err := core.Open(ctx, t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	lib, err := n.CreateLibrary(ctx, core.CreateLibraryInput{Name: "Video", Roots: []string{t.TempDir()}})
	if err != nil {
		t.Fatal(err)
	}
	peer := identity.NewNodeID()
	if err = n.Store().UpsertPairedPeer(ctx, storage.PairedPeer{NodeID: peer, CertSHA256: strings.Repeat("b", 64)}); err != nil {
		t.Fatal(err)
	}
	s := New(n)
	if err = s.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer s.Shutdown(ctx)
	put := func(route, body string, want bool) {
		t.Helper()
		r, err := http.NewRequestWithContext(ctx, "PUT", "http://"+s.Addr()+"/api/v1/peers/"+string(peer)+"/"+route+"/"+string(lib.LibraryID), strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		r.Header.Set("Authorization", "Bearer "+s.Token())
		resp, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != 200 {
			t.Fatal(route, resp.StatusCode)
		}
		p, err := n.Store().GetPeerLibraryPermission(ctx, peer, lib.LibraryID)
		if err != nil || p.CanDownload != want {
			t.Fatalf("%s changed download grant to %v, want %v: %v", route, p.CanDownload, want, err)
		}
		if route == "permissions" {
			var out storage.PeerLibraryPermission
			if err = json.NewDecoder(resp.Body).Decode(&out); err != nil || out.CanDownload != want || !out.CanPlay {
				t.Fatal("inconsistent response", out, err)
			}
		}
	}
	put("permissions", `{"canPlay":true}`, true)
	put("permissions", `{"canPlay":true,"canDownload":false}`, true)
	put("downloads", `{"allowed":true}`, true)
	job, err := n.Downloads.Queue.Submit(ctx, string(peer), download.Request{RequestID: download.NewID(), LibraryID: string(lib.LibraryID), URI: "https://example.org/video.mp4"})
	if err != nil {
		t.Fatal(err)
	}
	put("permissions", `{"canBrowse":true,"canPlay":true}`, true)
	put("permissions", `{"canPlay":true,"canDownload":false}`, true)
	if rows, err := n.Downloads.Queue.List(ctx, string(peer)); err != nil || len(rows) != 1 || rows[0].ID != job.ID {
		t.Fatal("queued work lost", rows, err)
	}
	// Paired peer retains download access until the peer itself is revoked.
	put("downloads", `{"allowed":false}`, true)
	if err := n.RevokePeer(ctx, peer); err != nil {
		t.Fatal(err)
	}
	if rows, err := n.Downloads.Queue.List(ctx, ""); err != nil || len(rows) != 0 {
		t.Fatal("peer revocation did not clear queued jobs", rows, err)
	}
}

// TestDownloadAPI exercises the protected local routes, bounded input, action scope and redaction.
func TestDownloadAPI(t *testing.T) {
	ctx := t.Context()
	n, e := core.Open(ctx, t.TempDir(), nil)
	if e != nil {
		t.Fatal(e)
	}
	defer n.Close()
	root := t.TempDir()
	lib, e := n.CreateLibrary(ctx, core.CreateLibraryInput{Name: "Main", Roots: []string{root}})
	if e != nil {
		t.Fatal(e)
	}
	s := New(n)
	if e = s.Start("127.0.0.1:0"); e != nil {
		t.Fatal(e)
	}
	defer s.Shutdown(ctx)
	call := func(method, path, body string, auth bool, want int) string {
		t.Helper()
		r, e := http.NewRequestWithContext(ctx, method, "http://"+s.Addr()+"/api/v1/downloads/"+path, strings.NewReader(body))
		if e != nil {
			t.Fatal(e)
		}
		if auth {
			r.Header.Set("Authorization", "Bearer "+s.Token())
		}
		r.Header.Set("Content-Type", "application/json")
		res, e := http.DefaultClient.Do(r)
		if e != nil {
			t.Fatal(e)
		}
		defer res.Body.Close()
		data, e := io.ReadAll(res.Body)
		if e != nil || res.StatusCode != want || strings.Contains(string(data), "private-key") || strings.Contains(string(data), root) {
			t.Fatalf("%s %s received %d, expected %d, error %v", method, path, res.StatusCode, want, e)
		}
		return string(data)
	}
	call("GET", "targets", "", false, 401)
	if !strings.Contains(call("GET", "targets", "", true, 200), string(lib.LibraryID)) {
		t.Fatal("local destination missing")
	}
	req := download.Request{RequestID: download.NewID(), LibraryID: string(lib.LibraryID), URI: "https://example.org/sample.mp4?token=private-key"}
	raw, _ := json.Marshal(req)
	body := string(raw)
	call("POST", "tasks", body, false, 401)
	call("POST", "tasks", strings.TrimSuffix(body, "}")+`,"dir":"/tmp"}`, true, 400)
	call("POST", "tasks", body+body, true, 400)
	var job download.Task
	if e = json.Unmarshal([]byte(call("POST", "tasks", body, true, 200)), &job); e != nil || job.State != download.Queued {
		t.Fatal(e, job)
	}
	call("GET", "tasks", "", true, 200)
	call("GET", "outbox", "", true, 200)
	for _, action := range []string{"pause", "resume", "cancel"} {
		call("POST", "tasks/"+job.ID+"/"+action, "", true, 200)
	}
	call("DELETE", "tasks/"+job.ID, "", true, 200)
	if strings.Contains(call("GET", "tasks", "", true, 200), job.ID) {
		t.Fatal("cleared record returned")
	}
}
