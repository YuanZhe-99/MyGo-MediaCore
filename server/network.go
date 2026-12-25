package server

import (
	"encoding/json"
	"net/http"

	"github.com/YuanZhe-99/MyGo-MediaCore/core"
)

func (s *Server) handleNetworkStatus(w http.ResponseWriter, _ *http.Request) {
	WriteJSON(w, http.StatusOK, s.node.NetworkStatus())
}

func (s *Server) handleNetworkAssistant(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Enabled bool `json:"enabled"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<10)).Decode(&body); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid assistant toggle payload")
		return
	}
	st, err := s.node.SetUseAppAssistant(r.Context(), body.Enabled)
	if err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, st)
}

func (s *Server) handleListEasyTierProfiles(w http.ResponseWriter, _ *http.Request) {
	st := s.node.NetworkStatus()
	WriteJSON(w, http.StatusOK, map[string]any{
		"core":     st.EasyTierCore,
		"profiles": st.EasyTierProfiles,
	})
}

func (s *Server) handleUpsertEasyTierProfile(w http.ResponseWriter, r *http.Request) {
	var in core.EasyTierProfileInput
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&in); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid EasyTier profile payload")
		return
	}
	prof, err := s.node.UpsertEasyTierProfile(r.Context(), in)
	if err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, prof)
}

func (s *Server) handleSetEasyTierProfileEnabled(w http.ResponseWriter, r *http.Request) {
	pid := r.PathValue("profileID")
	var body struct {
		Enabled bool `json:"enabled"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<10)).Decode(&body); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid enabled payload")
		return
	}
	prof, err := s.node.SetEasyTierProfileEnabled(r.Context(), pid, body.Enabled)
	if err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, prof)
}

func (s *Server) handleDeleteEasyTierProfile(w http.ResponseWriter, r *http.Request) {
	pid := r.PathValue("profileID")
	if err := s.node.DeleteEasyTierProfile(r.Context(), pid); err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"deleted": true})
}
