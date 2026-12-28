package server

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"

	"github.com/YuanZhe-99/MyGo-MediaCore/core"
	fetch "github.com/YuanZhe-99/MyGo-MediaCore/fetchcore"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"

	"github.com/YuanZhe-99/MyGo-MediaCore/organize"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

func (s *Server) handleLibraryPolicy(w http.ResponseWriter, r *http.Request) {
	lid := identity.LibraryID(r.PathValue("libraryID"))
	if !identity.ValidID(string(lid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid libraryId")
		return
	}
	var body struct {
		Mode         string `json:"mode"`
		PathTemplate string `json:"pathTemplate"`
		AutoFetch    bool   `json:"autoFetch"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&body); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid policy payload")
		return
	}
	lib, err := s.node.UpdateLibraryPolicy(r.Context(), lid, body.Mode, body.PathTemplate, body.AutoFetch)
	if err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, lib)
}

func (s *Server) handleListSources(w http.ResponseWriter, r *http.Request) {
	items, err := s.node.ListFetchProviders(r.Context())
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"sources": items})
}

func (s *Server) handleCheckSources(w http.ResponseWriter, r *http.Request) {
	var body struct {
		LibraryID identity.LibraryID `json:"libraryId"`
	}
	_ = json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<10)).Decode(&body)
	if body.LibraryID != "" && !identity.ValidID(string(body.LibraryID)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid libraryId")
		return
	}
	results, err := s.node.CheckFetchProviders(r.Context(), body.LibraryID)
	if err != nil {
		WriteJSONError(w, http.StatusBadGateway, storage.RedactLog(err.Error()))
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"results": results})
}

func (s *Server) handleFetchDeviceSettings(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		cfg := s.node.Config()
		WriteJSON(w, http.StatusOK, map[string]any{
			"speed":             cfg.EffectiveFetchSpeed(),
			"backgroundEnabled": cfg.EffectiveFetchBackgroundEnabled(),
		})
		return
	}
	var body core.DeviceFetchSettings
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8<<10)).Decode(&body); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid fetch device settings payload")
		return
	}
	cfg, err := s.node.UpdateDeviceFetchSettings(body)
	if err != nil {
		WriteJSONError(w, http.StatusBadRequest, storage.RedactLog(err.Error()))
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{
		"speed":             cfg.EffectiveFetchSpeed(),
		"backgroundEnabled": cfg.EffectiveFetchBackgroundEnabled(),
	})
}

func (s *Server) handleListFetchChallenges(w http.ResponseWriter, _ *http.Request) {
	WriteJSON(w, http.StatusOK, map[string]any{"challenges": s.node.ListFetchChallenges()})
}

// handleResolveFetchChallenge accepts a generation-bound retry or a legacy current-site retry.
func (s *Server) handleResolveFetchChallenge(w http.ResponseWriter, r *http.Request) {
	sid := strings.TrimSpace(r.PathValue("siteID"))
	var body struct {
		Cookie     string `json:"cookie"`
		Generation string `json:"generation"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10))
	if err := dec.Decode(&body); err != io.EOF && (err != nil || dec.Decode(new(any)) != io.EOF) {
		WriteJSONError(w, http.StatusBadRequest, "invalid verification payload")
		return
	}
	if err := s.node.RecheckFetchChallenge(r.Context(), sid, body.Generation, body.Cookie); err != nil {
		WriteJSONError(w, http.StatusBadRequest, storage.RedactLog(err.Error()))
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleSkipFetchChallenge(w http.ResponseWriter, r *http.Request) {
	sid := strings.TrimSpace(r.PathValue("siteID"))
	if err := s.node.SkipFetchChallenge(r.Context(), sid); err != nil {
		WriteJSONError(w, http.StatusBadRequest, storage.RedactLog(err.Error()))
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleUpdateSource(w http.ResponseWriter, r *http.Request) {
	pid := r.PathValue("providerID")
	var body struct {
		Enabled  bool `json:"enabled"`
		Priority int  `json:"priority"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&body); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid source payload")
		return
	}
	if err := s.node.UpdateFetchProvider(r.Context(), pid, body.Enabled, body.Priority); err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleRunFetch(w http.ResponseWriter, r *http.Request) {
	var body struct {
		LibraryID identity.LibraryID `json:"libraryId"`
		Mode      string             `json:"mode"`
	}
	_ = json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&body)
	res, err := s.node.RunFetchMissing(r.Context(), body.LibraryID, body.Mode)
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, res)
}

func (s *Server) handleExportLibraryNFOs(w http.ResponseWriter, r *http.Request) {
	lid := identity.LibraryID(r.PathValue("libraryID"))
	if !identity.ValidID(string(lid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid libraryId")
		return
	}
	var body struct {
		Overwrite bool `json:"overwrite"`
	}
	_ = json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<10)).Decode(&body)
	exported, skipped, failed, err := s.node.ExportLibraryNFOs(r.Context(), lid, body.Overwrite)
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"exported": exported, "skipped": skipped, "failed": failed})
}

func (s *Server) handleSetSourceCredential(w http.ResponseWriter, r *http.Request) {
	pid := r.PathValue("providerID")
	var body struct {
		Secret string `json:"secret"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&body); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid credential payload")
		return
	}
	if err := s.node.SetFetchCredential(r.Context(), pid, body.Secret); err != nil {
		WriteJSONError(w, http.StatusBadRequest, storage.RedactLog(err.Error()))
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"ok": true, "hasCredential": s.node.HasFetchCredential(pid)})
}

func (s *Server) handleDeleteSourceCredential(w http.ResponseWriter, r *http.Request) {
	pid := r.PathValue("providerID")
	if err := s.node.DeleteFetchCredential(r.Context(), pid); err != nil {
		WriteJSONError(w, http.StatusBadRequest, storage.RedactLog(err.Error()))
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleSetSourceEndpoint(w http.ResponseWriter, r *http.Request) {
	pid := r.PathValue("providerID")
	var body struct {
		EndpointURL string `json:"endpointUrl"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8<<10)).Decode(&body); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid endpoint payload")
		return
	}
	if err := s.node.SetFetchProviderEndpoint(r.Context(), pid, body.EndpointURL); err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleUpsertCustomSource(w http.ResponseWriter, r *http.Request) {
	var body struct {
		ID          string `json:"id"`
		Name        string `json:"name"`
		EndpointURL string `json:"endpointUrl"`
		APIKey      string `json:"apiKey"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&body); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid custom source payload")
		return
	}
	rec, err := s.node.UpsertCustomFetchProvider(r.Context(), body.ID, body.Name, body.EndpointURL, body.APIKey)
	if err != nil {
		WriteJSONError(w, http.StatusBadRequest, storage.RedactLog(err.Error()))
		return
	}
	WriteJSON(w, http.StatusOK, rec)
}

func (s *Server) handleDeleteCustomSource(w http.ResponseWriter, r *http.Request) {
	pid := r.PathValue("providerID")
	if err := s.node.DeleteCustomFetchProvider(r.Context(), pid); err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"deleted": true})
}

func (s *Server) handleListFieldPriorities(w http.ResponseWriter, r *http.Request) {
	prios, err := s.node.ListFetchFieldPriorities(r.Context())
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"priorities": prios})
}

func (s *Server) handleSetFieldPriority(w http.ResponseWriter, r *http.Request) {
	field := r.PathValue("field")
	var body struct {
		Providers []string `json:"providers"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&body); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid field priority payload")
		return
	}
	if err := s.node.SetFetchFieldPriority(r.Context(), field, body.Providers); err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleUndoFetchBatch(w http.ResponseWriter, r *http.Request) {
	bid := strings.TrimSpace(r.PathValue("batchID"))
	if bid == "" {
		WriteJSONError(w, http.StatusBadRequest, "invalid batchId")
		return
	}
	if err := s.node.UndoFetchBatch(r.Context(), bid); err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleListLibraryFetchProviders(w http.ResponseWriter, r *http.Request) {
	lid := identity.LibraryID(r.PathValue("libraryID"))
	if !identity.ValidID(string(lid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid libraryId")
		return
	}
	items, err := s.node.ListLibraryFetchProviders(r.Context(), lid)
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"providers": items})
}

func (s *Server) handleReplaceLibraryFetchProviders(w http.ResponseWriter, r *http.Request) {
	lid := identity.LibraryID(r.PathValue("libraryID"))
	if !identity.ValidID(string(lid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid libraryId")
		return
	}
	var body struct {
		Providers []storage.LibraryFetchProvider `json:"providers"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 128<<10)).Decode(&body); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid library fetch providers payload")
		return
	}
	if err := s.node.ReplaceLibraryFetchProviders(r.Context(), lid, body.Providers); err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleListLibraryFetchFieldPriorities(w http.ResponseWriter, r *http.Request) {
	lid := identity.LibraryID(r.PathValue("libraryID"))
	if !identity.ValidID(string(lid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid libraryId")
		return
	}
	prios, err := s.node.ListLibraryFetchFieldPriorities(r.Context(), lid)
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"priorities": prios})
}

func (s *Server) handleSetLibraryFetchFieldPriority(w http.ResponseWriter, r *http.Request) {
	lid := identity.LibraryID(r.PathValue("libraryID"))
	field := strings.TrimSpace(r.PathValue("field"))
	if !identity.ValidID(string(lid)) || field == "" {
		WriteJSONError(w, http.StatusBadRequest, "invalid libraryId or field")
		return
	}
	var body struct {
		Providers []string `json:"providers"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&body); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid field priority payload")
		return
	}
	if err := s.node.SetLibraryFetchFieldPriority(r.Context(), lid, field, body.Providers); err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleRunFetchWork(w http.ResponseWriter, r *http.Request) {
	var body struct {
		LibraryID      identity.LibraryID `json:"libraryId"`
		MediaID        identity.MediaID   `json:"mediaId"`
		Mode           string             `json:"mode"`
		Fields         []string           `json:"fields"`
		OnlyProviderID string             `json:"onlyProviderId"`
		DownloadMedia  *bool              `json:"downloadMedia,omitempty"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 32<<10)).Decode(&body); err != nil || !identity.ValidID(string(body.MediaID)) {
		WriteJSONError(w, http.StatusBadRequest, "valid mediaId is required")
		return
	}
	dl := true
	if body.DownloadMedia != nil {
		dl = *body.DownloadMedia
	}
	res, err := s.node.RunFetchWorkWithOptions(r.Context(), body.LibraryID, body.MediaID, fetch.FetchOptions{
		Mode:           body.Mode,
		Fields:         body.Fields,
		OnlyProviderID: body.OnlyProviderID,
		DownloadMedia:  dl,
	})
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, storage.RedactLog(err.Error()))
		return
	}
	WriteJSON(w, http.StatusOK, res)
}

func (s *Server) handleListReview(w http.ResponseWriter, r *http.Request) {
	status := r.URL.Query().Get("status")
	if status == "" {
		status = "pending"
	}
	lid := identity.LibraryID(strings.TrimSpace(r.URL.Query().Get("libraryId")))
	if lid != "" && !identity.ValidID(string(lid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid libraryId")
		return
	}
	items, err := s.node.ListReviewItemsByLibrary(r.Context(), lid, status, 100)
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (s *Server) handleResolveReview(w http.ResponseWriter, r *http.Request) {
	rid := r.PathValue("reviewID")
	var body struct {
		Dismiss    bool              `json:"dismiss"`
		Chosen     map[string]string `json:"chosen"`
		LockChosen bool              `json:"lockChosen"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&body); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid review resolution payload")
		return
	}
	var err error
	if body.Dismiss {
		err = s.node.DismissReviewItem(r.Context(), rid)
	} else {
		err = s.node.ResolveReviewItem(r.Context(), rid, body.Chosen, body.LockChosen)
	}
	if err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleOrganizePlan(w http.ResponseWriter, r *http.Request) {
	var body struct {
		LibraryID identity.LibraryID `json:"libraryId"`
		Template  string             `json:"template"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 32<<10)).Decode(&body); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid organize plan payload")
		return
	}
	plan, err := s.node.PlanLibraryOrganize(r.Context(), body.LibraryID, body.Template)
	if err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, plan)
}

func (s *Server) handleOrganizeApply(w http.ResponseWriter, r *http.Request) {
	var body struct {
		LibraryID identity.LibraryID `json:"libraryId"`
		Template  string             `json:"template"`
		Plan      *organize.Plan     `json:"plan,omitempty"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20)).Decode(&body); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid organize apply payload")
		return
	}
	var batch storage.OrganizeBatch
	var err error
	if body.Plan != nil {
		batch, err = s.node.ApplyLibraryOrganizePlan(r.Context(), *body.Plan)
	} else {
		batch, err = s.node.ApplyLibraryOrganize(r.Context(), body.LibraryID, body.Template)
	}
	if err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, batch)
}

func (s *Server) handleOrganizeBatches(w http.ResponseWriter, r *http.Request) {
	lid := identity.LibraryID(r.URL.Query().Get("libraryId"))
	batches, err := s.node.ListOrganizeBatches(r.Context(), lid, 30)
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"batches": batches})
}

func (s *Server) handleOrganizeUndo(w http.ResponseWriter, r *http.Request) {
	bid := r.PathValue("batchID")
	if err := s.node.UndoOrganizeBatch(r.Context(), bid); err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleListTasks(w http.ResponseWriter, r *http.Request) {
	tasks, err := s.node.ListTasks(r.Context(), 100)
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"tasks": tasks})
}

func (s *Server) handlePauseTask(w http.ResponseWriter, r *http.Request) {
	tid := r.PathValue("taskID")
	if err := s.node.PauseTask(r.Context(), tid); err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleResumeTask(w http.ResponseWriter, r *http.Request) {
	tid := r.PathValue("taskID")
	if err := s.node.ResumeTask(r.Context(), tid); err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleCancelTask(w http.ResponseWriter, r *http.Request) {
	tid := r.PathValue("taskID")
	if err := s.node.CancelTask(r.Context(), tid); err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleClearTasks(w http.ResponseWriter, r *http.Request) {
	if err := s.node.ClearFinishedTasks(r.Context()); err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleDismissTask(w http.ResponseWriter, r *http.Request) {
	tid := r.PathValue("taskID")
	if err := s.node.DismissTask(r.Context(), tid); err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleClearAttentionTasks(w http.ResponseWriter, r *http.Request) {
	if err := s.node.ClearAttentionTasks(r.Context()); err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleImportBatches(w http.ResponseWriter, r *http.Request) {
	batches, err := s.node.ListImportBatches(r.Context(), 20)
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"batches": batches})
}
