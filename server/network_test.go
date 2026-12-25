package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/YuanZhe-99/MyGo-MediaCore/core"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
)

func TestNetworkAPIRoutes(t *testing.T) {
	ctx := context.Background()
	node, err := core.Open(ctx, t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = node.Close() })

	srv := New(node)
	if err := srv.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.Shutdown(context.Background()) })

	doJSON := func(method, path string, body any) *http.Response {
		t.Helper()
		var r *bytes.Reader
		if body != nil {
			b, _ := json.Marshal(body)
			r = bytes.NewReader(b)
		} else {
			r = bytes.NewReader(nil)
		}
		req, err := http.NewRequestWithContext(ctx, method, "http://"+srv.Addr()+path, r)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+srv.Token())
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	// 1. GET /api/v1/network/status returns default assistant enabled & local 4x4 MyGo NodeID.
	resp := doJSON(http.MethodGet, "/api/v1/network/status", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/v1/network/status HTTP %d", resp.StatusCode)
	}
	var st peer.NetworkStatus
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if !st.Assistant.Enabled || st.MyGoNodeID == "" || st.MyGoNodeIDFormatted == "" {
		t.Fatalf("unexpected initial network status: %+v", st)
	}

	// 2. PUT /api/v1/network/assistant disables assistant cleanly.
	resp = doJSON(http.MethodPut, "/api/v1/network/assistant", map[string]bool{"enabled": false})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("PUT /api/v1/network/assistant HTTP %d", resp.StatusCode)
	}
	_ = json.NewDecoder(resp.Body).Decode(&st)
	_ = resp.Body.Close()
	if st.Assistant.Enabled {
		t.Fatalf("expected assistant disabled, got %+v", st.Assistant)
	}

	// 3. POST /api/v1/network/easytier/profiles creates profile without returning secret.
	resp = doJSON(http.MethodPost, "/api/v1/network/easytier/profiles", core.EasyTierProfileInput{
		Name:    "test-net",
		Secret:  "write-only-secret",
		Enabled: false,
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST profile HTTP %d", resp.StatusCode)
	}
	var prof peer.EasyTierProfileStatus
	if err := json.NewDecoder(resp.Body).Decode(&prof); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if prof.ID == "" || !prof.HasSecret || prof.PublicNetID == "" {
		t.Fatalf("unexpected created profile: %+v", prof)
	}

	// 4. DELETE /api/v1/network/easytier/profiles/{id} removes profile cleanly.
	resp = doJSON(http.MethodDelete, "/api/v1/network/easytier/profiles/"+prof.ID, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("DELETE profile HTTP %d", resp.StatusCode)
	}
	_ = resp.Body.Close()
}
