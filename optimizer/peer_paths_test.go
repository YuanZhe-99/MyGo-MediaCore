package optimizer

import (
	"crypto/tls"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/probe"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// TestWorkerPairedPaths follows the pinned fallback through creation, upload, polling, output and cleanup.
func TestWorkerPairedPaths(t *testing.T) {
	ctx := t.Context()
	id, err := peer.LoadOrCreateIdentity(t.TempDir(), identity.NewNodeID())
	if err != nil {
		t.Fatal(err)
	}
	src := filepath.Join(t.TempDir(), "input")
	if err := os.WriteFile(src, []byte("sample"), 0600); err != nil {
		t.Fatal(err)
	}
	hash, err := probe.HashFile(ctx, src)
	if err != nil {
		t.Fatal(err)
	}
	var creates, uploads, deletes atomic.Int32
	var dropCreate atomic.Bool
	job := string(identity.NewFileID())
	const base = "/peer/v1/av1/jobs"
	s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /peer/v1/av1/capabilities":
			json.NewEncoder(w).Encode(ProbeReport{FFmpegFound: true})
		case "POST " + base:
			creates.Add(1)
			if dropCreate.Load() {
				panic(http.ErrAbortHandler)
			}
			json.NewEncoder(w).Encode(workerJobStatus{JobID: job, Status: "waiting_input"})
		case "PUT " + base + "/" + job + "/input":
			uploads.Add(1)
			b, _ := io.ReadAll(r.Body)
			if string(b) != "sample" {
				t.Error("lost upload body")
			}
		case "GET " + base + "/" + job:
			json.NewEncoder(w).Encode(workerJobStatus{JobID: job, Status: "completed", OutSHA256: hash})
		case "GET " + base + "/" + job + "/output":
			io.WriteString(w, "sample")
		case "DELETE " + base + "/" + job:
			deletes.Add(1)
		default:
			w.WriteHeader(404)
		}
	}))
	s.TLS = &tls.Config{Certificates: []tls.Certificate{id.Certificate}, ClientAuth: tls.RequireAnyClientCert}
	s.StartTLS()
	defer s.Close()
	wrong := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("sent to unpinned worker") }))
	defer wrong.Close()
	addr := s.Listener.Addr().String()
	rec := storage.PairedPeer{NodeID: id.NodeID, CertSHA256: id.CertSHA256, Address: addr, RemoteEndpoints: []storage.PeerEndpoint{{Addr: addr, NetworkID: "scoped"}}}
	if _, err := FetchPeerCapabilities(ctx, id, rec); err == nil {
		t.Fatal("bypassed scope")
	}
	rec.Address = wrong.Listener.Addr().String()
	rec.ManualAddresses = []string{rec.Address, addr}
	if rep, err := FetchPeerCapabilities(ctx, id, rec); err != nil || !rep.FFmpegFound {
		t.Fatalf("capabilities: %v", err)
	}
	rr := &RemoteRunner{LocalID: id, Remote: rec}
	if _, err := rr.TrialEncodeAndEvaluate(ctx, src, "test", "", 6); err != nil {
		t.Fatal(err)
	}
	if err := rr.FullEncode(ctx, src, filepath.Join(t.TempDir(), "output"), "", ""); err != nil {
		t.Fatal(err)
	}
	rr.Close()
	if creates.Load() != 1 || uploads.Load() != 1 || deletes.Load() != 1 {
		t.Fatal("worker operation repeated or lost")
	}
	// Both paths have the correct pin. A dropped response must not create a second job.
	second := httptest.NewUnstartedServer(s.Config.Handler)
	second.TLS = s.TLS.Clone()
	second.StartTLS()
	defer second.Close()
	dropCreate.Store(true)
	rr.Remote.ManualAddresses = []string{addr, second.Listener.Addr().String()}
	if _, err := rr.TrialEncodeAndEvaluate(ctx, src, "test", "", 6); err == nil || creates.Load() != 2 || uploads.Load() != 1 || deletes.Load() != 1 {
		t.Fatal("ambiguous create was replayed or cleaned up")
	}
}
