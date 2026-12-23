package server

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/YuanZhe-99/MyGo-MediaCore/core"
	"github.com/YuanZhe-99/MyGo-MediaCore/download"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
)

// mountDownloads registers local controls under the existing bearer guard. Only the native host sets engine paths and credentials.
func (s *Server) mountDownloads(mux *http.ServeMux, d *core.DownloadService) {
	const path = "/api/v1/downloads/"
	for _, pattern := range []string{"GET " + path + "targets", "GET " + path + "tasks", "GET " + path + "outbox", "POST " + path + "tasks", "POST " + path + "tasks/{id}/{action}", "DELETE " + path + "tasks/{id}", "POST " + path + "outbox/{id}/{action}", "PUT /api/v1/peers/{nodeID}/downloads/{libraryID}"} {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", "no-store")
			if d == nil {
				WriteJSONError(w, http.StatusServiceUnavailable, "downloads unavailable")
				return
			}
			out, e := s.downloadRequest(w, r, d)
			if e == nil {
				WriteJSON(w, http.StatusOK, out)
				return
			}
			code := http.StatusInternalServerError
			switch {
			case errors.Is(e, download.ErrInvalid):
				code = 400
			case errors.Is(e, download.ErrForbidden):
				code = 403
			case errors.Is(e, download.ErrConflict), errors.Is(e, download.ErrEngine):
				code = 409
			case errors.Is(e, download.ErrGuarded):
				code = 423
			case errors.Is(e, download.ErrOffline):
				code = 503
			}
			WriteJSONError(w, code, http.StatusText(code))
		})
	}
}

// downloadRequest parses a typed source or a single scoped action and never returns a raw transfer error.
func (s *Server) downloadRequest(w http.ResponseWriter, r *http.Request, d *core.DownloadService) (any, error) {
	ctx := r.Context()
	query := r.URL.Query()
	target := query.Get("peer")
	if target != "" && !identity.ValidID(target) {
		return nil, download.ErrInvalid
	}
	decode := func(v any, limit int64) bool {
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, limit))
		dec.DisallowUnknownFields()
		return dec.Decode(v) == nil && dec.Decode(new(any)) == io.EOF
	}
	if r.Method == http.MethodPut {
		var grant struct {
			Allowed *bool `json:"allowed"`
		}
		if !decode(&grant, 1024) || grant.Allowed == nil {
			return nil, download.ErrInvalid
		}
		if err := s.node.SetDownloadGrant(ctx, identity.NodeID(r.PathValue("nodeID")), identity.LibraryID(r.PathValue("libraryID")), true); err != nil {
			return nil, err
		}
		always := true
		return struct {
			Allowed *bool `json:"allowed"`
		}{Allowed: &always}, nil
	}
	if r.Method == http.MethodGet || r.Method == http.MethodHead {
		if r.URL.Path == "/api/v1/downloads/outbox" {
			return d.Queue.Outbox(ctx, target)
		}
		snap, e := d.Snapshot(ctx)
		if e != nil {
			return nil, e
		}
		if r.URL.Path == "/api/v1/downloads/targets" {
			return snap.Targets, nil
		}
		return snap.Tasks, nil
	}
	if id := r.PathValue("id"); id != "" {
		if !identity.ValidID(id) {
			return nil, download.ErrInvalid
		}
		pending := r.Pattern == "POST /api/v1/downloads/outbox/{id}/{action}"
		action := r.PathValue("action")
		if r.Method == http.MethodDelete {
			action = "delete"
		} else if action == "delete" {
			return nil, download.ErrInvalid
		}
		item := download.Item{Task: download.Task{ID: id}, Peer: target, Pending: pending}
		return map[string]bool{"ok": true}, d.Control(ctx, item, action, query.Get("library"))
	}
	var source download.Request
	if !decode(&source, 8<<20) {
		return nil, download.ErrInvalid
	}
	return d.Queue.Dispatch(ctx, target, source)
}
