package server

import (
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/YuanZhe-99/MyGo-MediaCore/core"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"

	"github.com/YuanZhe-99/MyGo-MediaCore/peersync"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

type deviceSyncSettingsView struct {
	DeleteRecoveryDays int   `json:"deleteRecoveryDays"`
	PauseWhilePlaying  bool  `json:"pauseWhilePlaying"`
	RateLimitBps       int64 `json:"rateLimitBps"`
}

func (s *Server) currentSyncSettings() deviceSyncSettingsView {
	cfg := s.node.Config()
	return deviceSyncSettingsView{
		DeleteRecoveryDays: cfg.EffectiveSyncDeleteRecoveryDays(),
		PauseWhilePlaying:  cfg.EffectiveSyncPauseWhilePlaying(),
		RateLimitBps:       cfg.EffectiveSyncRateLimitBps(),
	}
}

func (s *Server) handleSyncRequests(w http.ResponseWriter, r *http.Request) {
	status := strings.TrimSpace(r.URL.Query().Get("status"))
	requests, err := s.node.ListSyncLibraryRequests(r.Context(), status)
	if err != nil {
		writeSyncError(w, err)
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"requests": requests})
}

func (s *Server) handleSyncRequestAccept(w http.ResponseWriter, r *http.Request) {
	var body struct {
		LibraryID identity.LibraryID `json:"libraryId"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8<<10)).Decode(&body); err != nil || !identity.ValidID(string(body.LibraryID)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid sync request acceptance")
		return
	}
	req, err := s.node.AcceptSyncLibraryRequest(r.Context(), strings.TrimSpace(r.PathValue("requestID")), body.LibraryID)
	if err != nil {
		writeSyncError(w, err)
		return
	}
	WriteJSON(w, http.StatusOK, req)
}

func (s *Server) handleSyncRequestDecline(w http.ResponseWriter, r *http.Request) {
	req, err := s.node.DeclineSyncLibraryRequest(r.Context(), strings.TrimSpace(r.PathValue("requestID")))
	if err != nil {
		writeSyncError(w, err)
		return
	}
	WriteJSON(w, http.StatusOK, req)
}

func (s *Server) handleSyncRequestRetry(w http.ResponseWriter, r *http.Request) {
	req, err := s.node.RetrySyncLibraryRequest(r.Context(), strings.TrimSpace(r.PathValue("requestID")))
	if err != nil {
		writeSyncError(w, err)
		return
	}
	WriteJSON(w, http.StatusOK, req)
}

func (s *Server) handleSyncRequestCancel(w http.ResponseWriter, r *http.Request) {
	req, err := s.node.CancelSyncLibraryRequest(r.Context(), strings.TrimSpace(r.PathValue("requestID")))
	if err != nil {
		writeSyncError(w, err)
		return
	}
	WriteJSON(w, http.StatusOK, req)
}

func writeSyncError(w http.ResponseWriter, err error) {
	if err == nil {
		return
	}
	var ge *peersync.GuardLockedError
	if errors.As(err, &ge) {
		WriteJSON(w, http.StatusLocked, struct {
			Error string `json:"error"`
			peersync.GuardPayload
		}{
			Error:        "library_paused",
			GuardPayload: ge.Guard,
		})
		return
	}
	switch {
	case errors.Is(err, peersync.ErrLibraryPaused):
		WriteJSONError(w, http.StatusLocked, "library_paused")
	case errors.Is(err, peersync.ErrMobileSyncUnsupported),
		errors.Is(err, peersync.ErrInvalidMode),
		errors.Is(err, peersync.ErrInvalidPolicy),
		errors.Is(err, peersync.ErrInvalidResolveAction):
		WriteJSONError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, peersync.ErrSyncForbidden):
		WriteJSONError(w, http.StatusForbidden, "sync permission denied")
	case errors.Is(err, peersync.ErrSyncRequestNotFound), errors.Is(err, sql.ErrNoRows):
		WriteJSONError(w, http.StatusNotFound, "sync request not found")
	case errors.Is(err, peersync.ErrSyncRequestConflict):
		WriteJSONError(w, http.StatusConflict, "sync request is no longer pending")
	case errors.Is(err, peersync.ErrSyncRequestInvalid):
		WriteJSONError(w, http.StatusBadRequest, "invalid sync request")
	case errors.Is(err, peersync.ErrPlanNotFound):
		WriteJSONError(w, http.StatusNotFound, "not found")
	case errors.Is(err, peersync.ErrPlanStale):
		WriteJSON(w, http.StatusConflict, map[string]string{"error": "plan_stale", "code": "plan_stale"})
	case errors.Is(err, peersync.ErrPlanExpired),
		errors.Is(err, peersync.ErrRootStillUnhealthy),
		errors.Is(err, peersync.ErrRootOffline),
		errors.Is(err, peersync.ErrMassDeleteUnconfirmed),
		errors.Is(err, peersync.ErrGuardRequiresResolve),
		errors.Is(err, peersync.ErrFileModifiedSinceCheck):
		WriteJSONError(w, http.StatusConflict, err.Error())
	default:
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
	}
}

func (s *Server) registerSyncRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/v1/sync/overview", s.handleSyncOverview)
	mux.HandleFunc("GET /api/v1/sync/progress", s.handleSyncProgress)
	mux.HandleFunc("GET /api/v1/sync/requests", s.handleSyncRequests)
	mux.HandleFunc("POST /api/v1/sync/requests/{requestID}/accept", s.handleSyncRequestAccept)
	mux.HandleFunc("POST /api/v1/sync/requests/{requestID}/decline", s.handleSyncRequestDecline)
	mux.HandleFunc("POST /api/v1/sync/requests/{requestID}/retry", s.handleSyncRequestRetry)
	mux.HandleFunc("POST /api/v1/sync/requests/{requestID}/cancel", s.handleSyncRequestCancel)
	mux.HandleFunc("GET /api/v1/sync/states", s.handleSyncStates)
	mux.HandleFunc("GET /api/v1/sync/guards", s.handleSyncGuards)
	mux.HandleFunc("PUT /api/v1/sync/libraries/{libraryID}/peers/{nodeID}", s.handleSyncSetPeerMode)
	mux.HandleFunc("PUT /api/v1/sync/libraries/{libraryID}/peers/{nodeID}/encode-diff-policy", s.handleSyncSetEncodeDiffPolicy)
	mux.HandleFunc("POST /api/v1/sync/libraries/{libraryID}/peers/{nodeID}/plan", s.handleSyncPlanInitial)
	mux.HandleFunc("POST /api/v1/sync/libraries/{libraryID}/peers/{nodeID}/start", s.handleSyncStartInitial)
	mux.HandleFunc("POST /api/v1/sync/libraries/{libraryID}/peers/{nodeID}/unlink", s.handleSyncUnlinkPeer)
	mux.HandleFunc("POST /api/v1/sync/libraries/{libraryID}/peers/{nodeID}/sync", s.handleSyncPeerNow)
	mux.HandleFunc("POST /api/v1/sync/libraries/{libraryID}/peers/{nodeID}/cancel", s.handleSyncCancelPeer)
	mux.HandleFunc("POST /api/v1/sync/libraries/{libraryID}/peers/{nodeID}/clear-error", s.handleSyncClearPeerError)
	mux.HandleFunc("POST /api/v1/sync/libraries/{libraryID}/resume", s.handleSyncResumeLibrary)
	mux.HandleFunc("POST /api/v1/sync/libraries/{libraryID}/resolve-removed", s.handleSyncResolveRemoved)
	mux.HandleFunc("POST /api/v1/sync/libraries/{libraryID}/dismiss-guard", s.handleSyncDismissGuard)
	mux.HandleFunc("POST /api/v1/sync/now", s.handleSyncNow)
	mux.HandleFunc("GET /api/v1/sync/settings", s.handleSyncGetSettings)
	mux.HandleFunc("PUT /api/v1/sync/settings", s.handleSyncUpdateSettings)
	mux.HandleFunc("PUT /api/v1/sync/options", s.handleSyncUpdateSettings)
	mux.HandleFunc("GET /api/v1/sync/recoveries", s.handleSyncListRecoveries)
	mux.HandleFunc("POST /api/v1/sync/recoveries/{recoveryID}/restore", s.handleSyncRestoreRecovery)
	mux.HandleFunc("DELETE /api/v1/sync/recoveries/{recoveryID}", s.handleSyncDeleteRecovery)
	mux.HandleFunc("POST /api/v1/sync/recoveries/purge-expired", s.handleSyncPurgeRecoveries)
	mux.HandleFunc("POST /api/v1/sync/recoveries/delete-all", s.handleSyncDeleteAllRecoveries)
	mux.HandleFunc("GET /api/v1/sync/peers/{nodeID}/offers", s.handlePeerRemoteLibraries)
	mux.HandleFunc("GET /api/v1/peers/{nodeID}/remote-libraries", s.handlePeerRemoteLibraries)
	mux.HandleFunc("DELETE /api/v1/files/{fileID}", s.handleDeleteLocalFile)
}

func (s *Server) handleSyncOverview(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	states, err := s.node.ListSyncPeerLibraryStates(ctx, "")
	if err != nil {
		writeSyncError(w, err)
		return
	}
	guards, err := s.node.ListSyncLibraryGuards(ctx, false)
	if err != nil {
		writeSyncError(w, err)
		return
	}
	warnings := make([]storage.SyncLibraryGuard, 0)
	for _, g := range guards {
		if g.Paused {
			warnings = append(warnings, g)
		}
	}
	ov, err := s.node.ListPeers(ctx)
	if err != nil {
		writeSyncError(w, err)
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{
		"states":    states,
		"guards":    guards,
		"warnings":  warnings,
		"settings":  s.currentSyncSettings(),
		"paired":    ov.Paired,
		"transfers": s.node.SyncProgress(),
	})
}

func (s *Server) handleSyncProgress(w http.ResponseWriter, _ *http.Request) {
	transfers := s.node.SyncProgress()
	if transfers == nil {
		transfers = []peersync.TransferProgress{}
	}
	WriteJSON(w, http.StatusOK, map[string]any{"transfers": transfers})
}

func (s *Server) handleSyncCancelPeer(w http.ResponseWriter, r *http.Request) {
	lid := identity.LibraryID(r.PathValue("libraryID"))
	nid := identity.NodeID(r.PathValue("nodeID"))
	if !identity.ValidID(string(lid)) || !identity.ValidID(string(nid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid libraryId or nodeId")
		return
	}
	s.node.CancelPeerLibrarySync(lid, nid)
	WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleSyncStates(w http.ResponseWriter, r *http.Request) {
	lid := identity.LibraryID(strings.TrimSpace(r.URL.Query().Get("libraryId")))
	if lid != "" && !identity.ValidID(string(lid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid libraryId")
		return
	}
	states, err := s.node.ListSyncPeerLibraryStates(r.Context(), lid)
	if err != nil {
		writeSyncError(w, err)
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"states": states})
}

func (s *Server) handleSyncGuards(w http.ResponseWriter, r *http.Request) {
	q := strings.TrimSpace(r.URL.Query().Get("pausedOnly"))
	pausedOnly := q == "1" || strings.EqualFold(q, "true")
	guards, err := s.node.ListSyncLibraryGuards(r.Context(), pausedOnly)
	if err != nil {
		writeSyncError(w, err)
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"guards": guards})
}

func (s *Server) handleSyncSetPeerMode(w http.ResponseWriter, r *http.Request) {
	lid := identity.LibraryID(r.PathValue("libraryID"))
	nid := identity.NodeID(r.PathValue("nodeID"))
	if !identity.ValidID(string(lid)) || !identity.ValidID(string(nid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid libraryId or nodeId")
		return
	}
	var body struct {
		Mode            string             `json:"mode"`
		RemoteLibraryID identity.LibraryID `json:"remoteLibraryId"`
		CanAV1          bool               `json:"canAv1"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&body); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid sync mode payload")
		return
	}
	if body.RemoteLibraryID != "" && !identity.ValidID(string(body.RemoteLibraryID)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid remoteLibraryId")
		return
	}
	perm, err := s.node.SetPeerLibrarySyncMode(r.Context(), lid, nid, body.Mode, body.RemoteLibraryID, body.CanAV1)
	if err != nil {
		writeSyncError(w, err)
		return
	}
	WriteJSON(w, http.StatusOK, perm)
}

func (s *Server) handleSyncSetEncodeDiffPolicy(w http.ResponseWriter, r *http.Request) {
	lid := identity.LibraryID(r.PathValue("libraryID"))
	nid := identity.NodeID(r.PathValue("nodeID"))
	if !identity.ValidID(string(lid)) || !identity.ValidID(string(nid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid libraryId or nodeId")
		return
	}
	var body struct {
		Policy           string `json:"policy"`
		EncodeDiffPolicy string `json:"encodeDiffPolicy"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8<<10)).Decode(&body); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid encode diff policy payload")
		return
	}
	pol := strings.TrimSpace(body.Policy)
	if pol == "" {
		pol = strings.TrimSpace(body.EncodeDiffPolicy)
	}
	if err := s.node.SetPeerLibraryEncodeDiffPolicy(r.Context(), lid, nid, pol); err != nil {
		writeSyncError(w, err)
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"ok": true, "encodeDiffPolicy": pol})
}

func (s *Server) handleSyncPlanInitial(w http.ResponseWriter, r *http.Request) {
	lid := identity.LibraryID(r.PathValue("libraryID"))
	nid := identity.NodeID(r.PathValue("nodeID"))
	if !identity.ValidID(string(lid)) || !identity.ValidID(string(nid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid libraryId or nodeId")
		return
	}
	var body struct {
		Mode             string             `json:"mode"`
		EncodeDiffPolicy string             `json:"encodeDiffPolicy"`
		RemoteLibraryID  identity.LibraryID `json:"remoteLibraryId"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&body); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid plan payload")
		return
	}
	if body.RemoteLibraryID != "" && !identity.ValidID(string(body.RemoteLibraryID)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid remoteLibraryId")
		return
	}
	plan, err := s.node.PlanInitialSync(r.Context(), lid, nid, body.Mode, body.EncodeDiffPolicy, body.RemoteLibraryID)
	if err != nil {
		writeSyncError(w, err)
		return
	}
	WriteJSON(w, http.StatusOK, plan)
}

func (s *Server) handleSyncStartInitial(w http.ResponseWriter, r *http.Request) {
	lid := identity.LibraryID(r.PathValue("libraryID"))
	nid := identity.NodeID(r.PathValue("nodeID"))
	if !identity.ValidID(string(lid)) || !identity.ValidID(string(nid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid libraryId or nodeId")
		return
	}
	var body struct {
		PlanID string `json:"planId"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8<<10)).Decode(&body); err != nil || strings.TrimSpace(body.PlanID) == "" {
		WriteJSONError(w, http.StatusBadRequest, "planId is required")
		return
	}
	if err := s.node.StartInitialSync(r.Context(), lid, nid, strings.TrimSpace(body.PlanID)); err != nil {
		writeSyncError(w, err)
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleSyncUnlinkPeer(w http.ResponseWriter, r *http.Request) {
	lid := identity.LibraryID(r.PathValue("libraryID"))
	nid := identity.NodeID(r.PathValue("nodeID"))
	if !identity.ValidID(string(lid)) || !identity.ValidID(string(nid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid libraryId or nodeId")
		return
	}
	if err := s.node.UnlinkPeerLibrary(r.Context(), lid, nid); err != nil {
		writeSyncError(w, err)
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleSyncPeerNow(w http.ResponseWriter, r *http.Request) {
	lid := identity.LibraryID(r.PathValue("libraryID"))
	nid := identity.NodeID(r.PathValue("nodeID"))
	if !identity.ValidID(string(lid)) || !identity.ValidID(string(nid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid libraryId or nodeId")
		return
	}
	if err := s.node.SyncPeerLibraryNow(r.Context(), lid, nid); err != nil {
		writeSyncError(w, err)
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleSyncClearPeerError(w http.ResponseWriter, r *http.Request) {
	lid := identity.LibraryID(r.PathValue("libraryID"))
	nid := identity.NodeID(r.PathValue("nodeID"))
	if !identity.ValidID(string(lid)) || !identity.ValidID(string(nid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid libraryId or nodeId")
		return
	}
	if err := s.node.ClearSyncPeerLibraryError(r.Context(), lid, nid); err != nil {
		writeSyncError(w, err)
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleSyncDismissGuard(w http.ResponseWriter, r *http.Request) {
	lid := identity.LibraryID(r.PathValue("libraryID"))
	if !identity.ValidID(string(lid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid libraryId")
		return
	}
	if err := s.node.DismissOrphanedLibraryGuard(r.Context(), lid); err != nil {
		writeSyncError(w, err)
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleSyncResumeLibrary(w http.ResponseWriter, r *http.Request) {
	lid := identity.LibraryID(r.PathValue("libraryID"))
	if !identity.ValidID(string(lid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid libraryId")
		return
	}
	var opts peersync.ResumeOptions
	if r.ContentLength != 0 {
		_ = json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&opts)
	}
	if err := s.node.ResumeLibrarySync(r.Context(), lid, opts); err != nil {
		writeSyncError(w, err)
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleSyncResolveRemoved(w http.ResponseWriter, r *http.Request) {
	lid := identity.LibraryID(r.PathValue("libraryID"))
	if !identity.ValidID(string(lid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid libraryId")
		return
	}
	var opts peersync.ResolveRemovedOptions
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&opts); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid resolve payload")
		return
	}
	if err := s.node.ResolveRemovedLibrary(r.Context(), lid, opts); err != nil {
		writeSyncError(w, err)
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleSyncNow(w http.ResponseWriter, r *http.Request) {
	var body struct {
		LibraryID identity.LibraryID `json:"libraryId"`
		NodeID    identity.NodeID    `json:"nodeId"`
	}
	if r.ContentLength != 0 {
		_ = json.NewDecoder(http.MaxBytesReader(w, r.Body, 8<<10)).Decode(&body)
	}
	if body.LibraryID != "" && !identity.ValidID(string(body.LibraryID)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid libraryId")
		return
	}
	if body.NodeID != "" && !identity.ValidID(string(body.NodeID)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid nodeId")
		return
	}
	if err := s.node.SyncPeerLibraryNow(r.Context(), body.LibraryID, body.NodeID); err != nil {
		writeSyncError(w, err)
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleSyncGetSettings(w http.ResponseWriter, _ *http.Request) {
	WriteJSON(w, http.StatusOK, s.currentSyncSettings())
}

func (s *Server) handleSyncUpdateSettings(w http.ResponseWriter, r *http.Request) {
	var in core.DeviceSyncSettings
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8<<10)).Decode(&in); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid sync settings payload")
		return
	}
	if _, err := s.node.UpdateDeviceSyncSettings(in); err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, s.currentSyncSettings())
}

func (s *Server) handleSyncListRecoveries(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	lid := identity.LibraryID(strings.TrimSpace(q.Get("libraryId")))
	if lid != "" && !identity.ValidID(string(lid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid libraryId")
		return
	}
	state := strings.TrimSpace(q.Get("state"))
	limit, _ := strconv.Atoi(q.Get("limit"))
	if limit <= 0 || limit > 200 {
		limit = 100
	}
	items, err := s.node.ListSyncRecoveries(r.Context(), lid, state, limit)
	if err != nil {
		writeSyncError(w, err)
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (s *Server) handleSyncRestoreRecovery(w http.ResponseWriter, r *http.Request) {
	rid := strings.TrimSpace(r.PathValue("recoveryID"))
	if !identity.ValidID(rid) {
		WriteJSONError(w, http.StatusBadRequest, "invalid recoveryId")
		return
	}
	mf, err := s.node.RestoreSyncRecovery(r.Context(), rid)
	if err != nil {
		writeSyncError(w, err)
		return
	}
	WriteJSON(w, http.StatusOK, mf)
}

func (s *Server) handleSyncPurgeRecoveries(w http.ResponseWriter, r *http.Request) {
	purged, skipped, err := s.node.PurgeExpiredSyncRecoveries(r.Context())
	if err != nil {
		writeSyncError(w, err)
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"purged": purged, "skipped": skipped})
}

func (s *Server) handleSyncDeleteRecovery(w http.ResponseWriter, r *http.Request) {
	rid := strings.TrimSpace(r.PathValue("recoveryID"))
	if !identity.ValidID(rid) {
		WriteJSONError(w, http.StatusBadRequest, "invalid recoveryId")
		return
	}
	freed, err := s.node.DeleteSyncRecovery(r.Context(), rid)
	if err != nil {
		writeSyncError(w, err)
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"deleted": true, "freedBytes": freed})
}

func (s *Server) handleSyncDeleteAllRecoveries(w http.ResponseWriter, r *http.Request) {
	var body struct {
		LibraryID string `json:"libraryId"`
		Reason    string `json:"reason"`
	}
	if r.Body != nil && r.ContentLength != 0 {
		if err := json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&body); err != nil && !errors.Is(err, io.EOF) {
			WriteJSONError(w, http.StatusBadRequest, "invalid request body")
			return
		}
	}
	lid := identity.LibraryID(strings.TrimSpace(body.LibraryID))
	if lid != "" && !identity.ValidID(string(lid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid libraryId")
		return
	}
	deleted, skipped, freed, err := s.node.DeleteAllSyncRecoveries(r.Context(), lid, strings.TrimSpace(body.Reason))
	if err != nil {
		writeSyncError(w, err)
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"deleted": deleted, "skipped": skipped, "freedBytes": freed})
}

func (s *Server) handlePeerRemoteLibraries(w http.ResponseWriter, r *http.Request) {
	nid := identity.NodeID(r.PathValue("nodeID"))
	if !identity.ValidID(string(nid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid nodeId")
		return
	}
	resp, err := s.node.ListRemotePeerLibraries(r.Context(), nid)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			WriteJSONError(w, http.StatusNotFound, "peer not found")
			return
		}
		if errors.Is(err, peersync.ErrSyncForbidden) {
			WriteJSONError(w, http.StatusForbidden, "sync permission denied")
			return
		}
		WriteJSONError(w, http.StatusBadGateway, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, resp)
}

func (s *Server) handleDeleteLocalFile(w http.ResponseWriter, r *http.Request) {
	fid := identity.FileID(r.PathValue("fileID"))
	if !identity.ValidID(string(fid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid fileId")
		return
	}
	rec, err := s.node.DeleteLocalFile(r.Context(), fid)
	if err != nil {
		writeSyncError(w, err)
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"deleted": true, "recovery": rec})
}

func (s *Server) handleDeleteLibrary(w http.ResponseWriter, r *http.Request) {
	lid := identity.LibraryID(r.PathValue("libraryID"))
	if !identity.ValidID(string(lid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid libraryId")
		return
	}
	var body struct {
		Detail string `json:"detail"`
	}
	if r.ContentLength != 0 {
		_ = json.NewDecoder(http.MaxBytesReader(w, r.Body, 8<<10)).Decode(&body)
	}
	guard, err := s.node.DeleteLibrary(r.Context(), lid, body.Detail)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			WriteJSONError(w, http.StatusNotFound, "library not found")
			return
		}
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"deleted": true, "guard": guard})
}

func (s *Server) handleUpdateLibrary(w http.ResponseWriter, r *http.Request) {
	lid := identity.LibraryID(r.PathValue("libraryID"))
	if !identity.ValidID(string(lid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid libraryId")
		return
	}
	var body struct {
		Name                   *string `json:"name"`
		Mode                   *string `json:"mode"`
		PathTemplate           *string `json:"pathTemplate"`
		UnknownYearLabel       *string `json:"unknownYearLabel"`
		MissingCodeFolder      *string `json:"missingCodeFolder"`
		OrganizeConfirmChanges *bool   `json:"organizeConfirmChanges"`
		PartFormat             *string `json:"partFormat"`
		AutoFetch              *bool   `json:"autoFetch"`
		MoveSidecars           *bool   `json:"moveSidecars"`
		SanitizeFilenames      *bool   `json:"sanitizeFilenames"`
		FetchSourceScope       *string `json:"fetchSourceScope"`
		FetchMode              *string `json:"fetchMode"`
		AV1Enabled             *bool   `json:"av1Enabled"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&body); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid library payload")
		return
	}
	onlyName := body.Name != nil && body.Mode == nil && body.PathTemplate == nil &&
		body.UnknownYearLabel == nil && body.MissingCodeFolder == nil && body.OrganizeConfirmChanges == nil && body.PartFormat == nil &&
		body.AutoFetch == nil && body.MoveSidecars == nil && body.SanitizeFilenames == nil &&
		body.FetchSourceScope == nil && body.FetchMode == nil && body.AV1Enabled == nil
	if onlyName {
		lib, err := s.node.RenameLibrary(r.Context(), lid, *body.Name)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				WriteJSONError(w, http.StatusNotFound, "library not found")
				return
			}
			WriteJSONError(w, http.StatusBadRequest, err.Error())
			return
		}
		WriteJSON(w, http.StatusOK, lib)
		return
	}
	cur, err := s.node.Store().GetLibrary(r.Context(), lid)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			WriteJSONError(w, http.StatusNotFound, "library not found")
			return
		}
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if body.Name != nil {
		cur.Name = *body.Name
	}
	if body.Mode != nil {
		cur.Mode = *body.Mode
	}
	if body.PathTemplate != nil {
		cur.PathTemplate = *body.PathTemplate
	}
	if body.UnknownYearLabel != nil {
		cur.UnknownYearLabel = *body.UnknownYearLabel
	}
	if body.MissingCodeFolder != nil {
		cur.MissingCodeFolder = *body.MissingCodeFolder
	}
	if body.OrganizeConfirmChanges != nil {
		cur.OrganizeConfirmChanges = *body.OrganizeConfirmChanges
	}
	if body.PartFormat != nil {
		cur.PartFormat = *body.PartFormat
	}
	if body.AutoFetch != nil {
		cur.AutoFetch = *body.AutoFetch
	}
	if body.MoveSidecars != nil {
		cur.MoveSidecars = *body.MoveSidecars
	}
	if body.SanitizeFilenames != nil {
		cur.SanitizeFilenames = *body.SanitizeFilenames
	}
	if body.FetchSourceScope != nil {
		cur.FetchSourceScope = *body.FetchSourceScope
	}
	if body.FetchMode != nil {
		cur.FetchMode = *body.FetchMode
	}
	if body.AV1Enabled != nil {
		cur.AV1Enabled = *body.AV1Enabled
	}
	updated, err := s.node.UpdateLibrarySettings(r.Context(), cur)
	if err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, updated)
}

func (s *Server) handleSaveLibraryTemplate(w http.ResponseWriter, r *http.Request) {
	lid := identity.LibraryID(r.PathValue("libraryID"))
	if !identity.ValidID(string(lid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid libraryId")
		return
	}
	var body struct {
		Template     string `json:"template"`
		PathTemplate string `json:"pathTemplate"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&body); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid template payload")
		return
	}
	tpl := strings.TrimSpace(body.Template)
	if tpl == "" {
		tpl = strings.TrimSpace(body.PathTemplate)
	}
	lib, err := s.node.SaveLibraryTemplate(r.Context(), lid, tpl)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			WriteJSONError(w, http.StatusNotFound, "library not found")
			return
		}
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, lib)
}

func (s *Server) handleAddLibraryRoot(w http.ResponseWriter, r *http.Request) {
	lid := identity.LibraryID(r.PathValue("libraryID"))
	if !identity.ValidID(string(lid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid libraryId")
		return
	}
	var body struct {
		RootPath string `json:"rootPath"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&body); err != nil || strings.TrimSpace(body.RootPath) == "" {
		WriteJSONError(w, http.StatusBadRequest, "rootPath is required")
		return
	}
	lib, err := s.node.AddLibraryRoot(r.Context(), lid, body.RootPath)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			WriteJSONError(w, http.StatusNotFound, "library not found")
			return
		}
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, lib)
}

func (s *Server) handleRemoveLibraryRoot(w http.ResponseWriter, r *http.Request) {
	lid := identity.LibraryID(r.PathValue("libraryID"))
	if !identity.ValidID(string(lid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid libraryId")
		return
	}
	rootPath := strings.TrimSpace(r.URL.Query().Get("rootPath"))
	if rootPath == "" && r.ContentLength != 0 {
		var body struct {
			RootPath string `json:"rootPath"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&body); err == nil {
			rootPath = strings.TrimSpace(body.RootPath)
		}
	}
	if rootPath == "" {
		WriteJSONError(w, http.StatusBadRequest, "rootPath is required")
		return
	}
	if err := s.node.RemoveLibraryRoot(r.Context(), lid, rootPath); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			WriteJSONError(w, http.StatusNotFound, "library root not found")
			return
		}
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"removed": true})
}

func (s *Server) handleListHistory(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit, _ := strconv.Atoi(q.Get("limit"))
	offset, _ := strconv.Atoi(q.Get("offset"))
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	if offset < 0 {
		offset = 0
	}
	items, err := s.node.Store().ListWatchHistory(r.Context(), limit, offset)
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"items": items, "limit": limit, "offset": offset})
}

func (s *Server) handleDeleteHistory(w http.ResponseWriter, r *http.Request) {
	eventID := strings.TrimSpace(r.PathValue("eventID"))
	if eventID == "" {
		eventID = strings.TrimSpace(r.URL.Query().Get("eventId"))
	}
	if eventID != "" {
		if err := s.node.Store().DeleteWatchHistoryEntry(r.Context(), eventID); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				WriteJSONError(w, http.StatusNotFound, "history entry not found")
				return
			}
			WriteJSONError(w, http.StatusInternalServerError, err.Error())
			return
		}
		WriteJSON(w, http.StatusOK, map[string]any{"deleted": true})
		return
	}
	if err := s.node.Store().ClearWatchHistory(r.Context()); err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"cleared": true})
}

func (s *Server) handleListFavorites(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit, _ := strconv.Atoi(q.Get("limit"))
	offset, _ := strconv.Atoi(q.Get("offset"))
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	if offset < 0 {
		offset = 0
	}
	items, total, err := s.node.Store().ListFavorites(r.Context(), limit, offset)
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"items": items, "total": total, "limit": limit, "offset": offset})
}

func (s *Server) handleListCustomLists(w http.ResponseWriter, r *http.Request) {
	lists, err := s.node.Store().ListCustomLists(r.Context())
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"lists": lists})
}

func (s *Server) handleCreateCustomList(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Name string `json:"name"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&body); err != nil || strings.TrimSpace(body.Name) == "" {
		WriteJSONError(w, http.StatusBadRequest, "name is required")
		return
	}
	list, err := s.node.Store().CreateCustomList(r.Context(), strings.TrimSpace(body.Name))
	if err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusCreated, list)
}

func (s *Server) handleDeleteCustomList(w http.ResponseWriter, r *http.Request) {
	listID := strings.TrimSpace(r.PathValue("listID"))
	if listID == "" {
		listID = strings.TrimSpace(r.URL.Query().Get("listId"))
	}
	if listID == "" && r.ContentLength != 0 {
		var body struct {
			ListID string `json:"listId"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8<<10)).Decode(&body); err == nil {
			listID = strings.TrimSpace(body.ListID)
		}
	}
	if listID == "" {
		WriteJSONError(w, http.StatusBadRequest, "listId is required")
		return
	}
	if err := s.node.DeleteCustomList(r.Context(), listID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			WriteJSONError(w, http.StatusNotFound, "list not found")
			return
		}
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"deleted": true})
}

func (s *Server) handleAddCustomListItem(w http.ResponseWriter, r *http.Request) {
	listID := strings.TrimSpace(r.PathValue("listID"))
	if listID == "" {
		WriteJSONError(w, http.StatusBadRequest, "invalid listId")
		return
	}
	var body struct {
		MediaID identity.MediaID `json:"mediaId"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8<<10)).Decode(&body); err != nil || !identity.ValidID(string(body.MediaID)) {
		WriteJSONError(w, http.StatusBadRequest, "valid mediaId is required")
		return
	}
	if err := s.node.Store().SetCustomListItem(r.Context(), listID, body.MediaID, true); err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleRemoveCustomListItem(w http.ResponseWriter, r *http.Request) {
	listID := strings.TrimSpace(r.PathValue("listID"))
	mid := identity.MediaID(r.PathValue("mediaID"))
	if listID == "" || !identity.ValidID(string(mid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid listId or mediaId")
		return
	}
	if err := s.node.Store().SetCustomListItem(r.Context(), listID, mid, false); err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleAddEntityAlias(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Kind     string `json:"kind"`
		EntityID string `json:"entityId"`
		Name     string `json:"name"`
		Alias    string `json:"alias"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&body); err != nil ||
		strings.TrimSpace(body.Kind) == "" || strings.TrimSpace(body.Alias) == "" ||
		(strings.TrimSpace(body.EntityID) == "" && strings.TrimSpace(body.Name) == "") {
		WriteJSONError(w, http.StatusBadRequest, "kind, alias, and entityId or name are required")
		return
	}
	if err := s.node.AddEntityAlias(r.Context(), body.Kind, body.EntityID, body.Name, body.Alias); err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}
