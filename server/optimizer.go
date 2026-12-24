package server

import (
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/YuanZhe-99/MyGo-MediaCore/core"
	"github.com/YuanZhe-99/MyGo-MediaCore/ffmpegbin"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

func (s *Server) handleOptimizerEncoders(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	force := q.Get("force") == "1" || strings.EqualFold(q.Get("force"), "true") || q.Get("refresh") == "1" || strings.EqualFold(q.Get("refresh"), "true")
	if force {
		WriteJSON(w, http.StatusOK, s.node.ProbeAV1EncodersForce(r.Context()))
		return
	}
	WriteJSON(w, http.StatusOK, s.node.ProbeAV1Encoders(r.Context()))
}

func (s *Server) handleOptimizerWorkers(w http.ResponseWriter, r *http.Request) {
	workers, err := s.node.ListRemoteAV1Workers(r.Context())
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"workers": workers})
}

func (s *Server) handleOptimizerPolicy(w http.ResponseWriter, r *http.Request) {
	libID := identity.LibraryID(r.PathValue("libraryID"))
	if !identity.ValidID(string(libID)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid libraryId")
		return
	}
	if r.Method == http.MethodGet {
		pol, err := s.node.GetOptimizerPolicy(r.Context(), libID)
		if err != nil {
			WriteJSONError(w, http.StatusInternalServerError, err.Error())
			return
		}
		WriteJSON(w, http.StatusOK, pol)
		return
	}
	var pol storage.OptimizerPolicy
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&pol); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	pol.LibraryID = libID
	out, err := s.node.UpsertOptimizerPolicy(r.Context(), pol)
	if err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, out)
}

func (s *Server) handleOptimizerDeviceSettings(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		cfg := s.node.Config()
		WriteJSON(w, http.StatusOK, map[string]any{
			"maxThreads":   cfg.EffectiveAV1MaxThreads(),
			"onlyOnAc":     cfg.AV1OnlyOnAC,
			"onlyWhenIdle": cfg.AV1OnlyWhenIdle,
			"minFreeGb":    cfg.EffectiveAV1MinFreeGB(),
			"ffmpegPath":   cfg.FFmpegPath,
		})
		return
	}
	var in core.DeviceAV1Settings
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8<<10)).Decode(&in); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid device settings payload")
		return
	}
	cfg, err := s.node.UpdateDeviceAV1Settings(in)
	if err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{
		"maxThreads":   cfg.EffectiveAV1MaxThreads(),
		"onlyOnAc":     cfg.AV1OnlyOnAC,
		"onlyWhenIdle": cfg.AV1OnlyWhenIdle,
		"minFreeGb":    cfg.EffectiveAV1MinFreeGB(),
		"ffmpegPath":   cfg.FFmpegPath,
	})
}

func (s *Server) handleOptimizerFFmpegInstall(w http.ResponseWriter, r *http.Request) {
	rep, err := s.node.InstallManagedFFmpeg(r.Context(), nil)
	if err != nil {
		status := http.StatusInternalServerError
		switch {
		case errors.Is(err, core.ErrFFmpegInstallInProgress):
			status = http.StatusConflict
		case errors.Is(err, ffmpegbin.ErrUnsupportedPlatform):
			status = http.StatusNotImplemented
		}
		WriteJSONError(w, status, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, rep)
}

func (s *Server) handleOptimizerFFmpegRemove(w http.ResponseWriter, r *http.Request) {
	rep, err := s.node.RemoveManagedFFmpeg(r.Context())
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, core.ErrFFmpegInstallInProgress) {
			status = http.StatusConflict
		}
		WriteJSONError(w, status, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, rep)
}

func (s *Server) handleOptimizerJobs(w http.ResponseWriter, r *http.Request) {
	lid := identity.LibraryID(strings.TrimSpace(r.URL.Query().Get("libraryId")))
	if lid != "" && !identity.ValidID(string(lid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid libraryId")
		return
	}
	var (
		jobs []storage.OptimizerJob
		err  error
	)
	if lid != "" {
		jobs, err = s.node.Store().ListOptimizerJobsByLibrary(r.Context(), lid, 50)
	} else {
		jobs, err = s.node.ListOptimizerJobs(r.Context(), 50)
	}
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"items": jobs})
}

func (s *Server) handleOptimizerRecoveries(w http.ResponseWriter, r *http.Request) {
	lid := identity.LibraryID(strings.TrimSpace(r.URL.Query().Get("libraryId")))
	if lid != "" && !identity.ValidID(string(lid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid libraryId")
		return
	}
	var (
		recs []storage.OptimizerRecovery
		err  error
	)
	if lid != "" {
		recs, err = s.node.Store().ListActiveOptimizerRecoveriesByLibrary(r.Context(), lid)
	} else {
		recs, err = s.node.ListOptimizerRecoveries(r.Context())
	}
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"items": recs})
}

func (s *Server) handleOptimizerRun(w http.ResponseWriter, r *http.Request) {
	var body struct {
		LibraryID identity.LibraryID `json:"libraryId"`
		MaxFiles  int                `json:"maxFiles"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&body); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	if !identity.ValidID(string(body.LibraryID)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid libraryId")
		return
	}
	jobs, err := s.node.OptimizeLibraryEligible(r.Context(), body.LibraryID, body.MaxFiles)
	if err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"jobs": jobs})
}

func (s *Server) handleOptimizerRestore(w http.ResponseWriter, r *http.Request) {
	recID := strings.TrimSpace(r.PathValue("recoveryID"))
	if !identity.ValidID(recID) {
		WriteJSONError(w, http.StatusBadRequest, "invalid recoveryId")
		return
	}
	if err := s.node.RestoreOptimizedOriginal(r.Context(), recID); err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"restored": true})
}

func (s *Server) handleOptimizerPurgeExpired(w http.ResponseWriter, r *http.Request) {
	cnt, freed, err := s.node.PurgeExpiredOptimizerRecoveries(r.Context())
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"purged": cnt, "freedBytes": freed})
}

func (s *Server) handleOptimizerDeleteRecovery(w http.ResponseWriter, r *http.Request) {
	recID := strings.TrimSpace(r.PathValue("recoveryID"))
	if !identity.ValidID(recID) {
		WriteJSONError(w, http.StatusBadRequest, "invalid recoveryId")
		return
	}
	freed, err := s.node.DeleteOptimizerRecovery(r.Context(), recID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			WriteJSONError(w, http.StatusNotFound, "not found")
			return
		}
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"deleted": true, "freedBytes": freed})
}

func (s *Server) handleDiagnostics(w http.ResponseWriter, r *http.Request) {
	b, err := s.node.ExportDiagnosticsBundle(r.Context())
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, b)
}
