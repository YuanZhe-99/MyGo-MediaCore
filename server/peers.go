package server

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/resolver"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

func (s *Server) handlePeerAccess(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Enabled    bool   `json:"enabled"`
		ListenAddr string `json:"listenAddr"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&body); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid peer access payload")
		return
	}
	if err := s.node.SetRemoteAccess(r.Context(), body.Enabled, body.ListenAddr); err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{
		"enabled":        body.Enabled,
		"peerListenAddr": s.node.PeerListenAddr(),
	})
}

func (s *Server) handleListPeers(w http.ResponseWriter, r *http.Request) {
	ov, err := s.node.ListPeers(r.Context())
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, ov)
}

func (s *Server) handlePeerInvite(w http.ResponseWriter, r *http.Request) {
	inv, err := s.node.CreatePairingInvite(r.Context())
	if err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, inv)
}

// handlePeerPair accepts a legacy address or one explicit selection, never both.
func (s *Server) handlePeerPair(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Intent     *peer.PairingIntent `json:"intent"`
		Preview    bool                `json:"preview"`
		Address    string              `json:"address"`
		Addresses  []string            `json:"addresses"`
		Code       string              `json:"code"`
		CertSHA256 string              `json:"certSha256"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&body); err != nil || dec.Decode(new(any)) != io.EOF {
		WriteJSONError(w, http.StatusBadRequest, "invalid pair payload")
		return
	}
	var (
		rec storage.PairedPeer
		err error
	)
	if body.Preview && body.Intent == nil || body.Intent != nil && (body.Address != "" || len(body.Addresses) > 0 || body.CertSHA256 != "") {
		WriteJSONError(w, http.StatusBadRequest, "invalid pairing selection")
		return
	}
	if body.Preview {
		if body.Code != "" {
			WriteJSONError(w, http.StatusBadRequest, "preview does not accept a code")
			return
		}
		intent, err := s.node.PreviewPairing(r.Context(), *body.Intent)
		if err != nil {
			WriteJSONError(w, http.StatusBadRequest, err.Error())
			return
		}
		WriteJSON(w, http.StatusOK, intent)
		return
	}
	if body.Intent != nil {
		rec, err = s.node.PairWithIntent(r.Context(), *body.Intent, body.Code)
	} else if len(body.Addresses) > 0 && body.Address == "" {
		rec, err = s.node.PairWithPeerAddrs(r.Context(), body.Addresses, body.Code, body.CertSHA256)
	} else {
		rawAddr := body.Address
		if len(body.Addresses) > 0 {
			rawAddr = rawAddr + "\n" + strings.Join(body.Addresses, "\n")
		}
		rec, err = s.node.PairWithPeer(r.Context(), rawAddr, body.Code, body.CertSHA256)
	}
	if err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, rec)
}

// handlePeerAddresses preserves remote paths unless addresses and replaceAll are explicit.
func (s *Server) handlePeerAddresses(w http.ResponseWriter, r *http.Request) {
	nid := identity.NodeID(r.PathValue("nodeID"))
	if !identity.ValidID(string(nid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid nodeId")
		return
	}
	var body struct {
		Addresses       *[]string `json:"addresses"`
		ManualAddresses *[]string `json:"manualAddresses"`
		ReplaceAll      bool      `json:"replaceAll"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&body); err != nil || dec.Decode(new(any)) != io.EOF {
		WriteJSONError(w, http.StatusBadRequest, "invalid addresses payload")
		return
	}
	var (
		updated storage.PairedPeer
		err     error
	)
	if (body.Addresses == nil) == (body.ManualAddresses == nil) || body.ReplaceAll && body.Addresses == nil {
		WriteJSONError(w, http.StatusBadRequest, "provide exactly one address list. replaceAll requires addresses")
		return
	}
	if body.ReplaceAll {
		updated, err = s.node.SetPeerAddresses(r.Context(), nid, *body.Addresses)
	} else {
		manual := body.ManualAddresses
		if manual == nil {
			manual = body.Addresses
		}
		updated, err = s.node.SetPeerManualAddresses(r.Context(), nid, *manual)
	}
	if err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, updated)
}

func (s *Server) handlePeerRefreshEndpoints(w http.ResponseWriter, _ *http.Request) {
	eps := s.node.RefreshLocalEndpoints()
	WriteJSON(w, http.StatusOK, map[string]any{"endpoints": eps})
}

func (s *Server) handlePeerAdvertiseAddrs(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Addresses []string `json:"addresses"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&body); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid advertise addresses payload")
		return
	}
	saved, err := s.node.SetPeerAdvertiseAddrs(r.Context(), body.Addresses)
	if err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"addresses": saved})
}

// handlePeerPermissions updates the original sharing controls and echoes the effective download grant.
func (s *Server) handlePeerPermissions(w http.ResponseWriter, r *http.Request) {
	nid := identity.NodeID(r.PathValue("nodeID"))
	lid := identity.LibraryID(r.PathValue("libraryID"))
	if !identity.ValidID(string(nid)) || !identity.ValidID(string(lid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid nodeId or libraryId")
		return
	}
	var perm storage.PeerLibraryPermission
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&perm); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid permissions payload")
		return
	}
	perm.NodeID = nid
	perm.LibraryID = lid
	if perm.SyncMode != "" {
		saved, err := s.node.SetPeerLibrarySyncMode(r.Context(), lid, nid, perm.SyncMode, perm.RemoteLibraryID, perm.CanAV1)
		if err != nil {
			writeSyncError(w, err)
			return
		}
		WriteJSON(w, http.StatusOK, saved)
		return
	}
	if err := s.node.SetPeerLibraryPermission(r.Context(), perm); err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	saved, err := s.node.Store().GetPeerLibraryPermission(r.Context(), nid, lid)
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, "cannot read saved permissions")
		return
	}
	WriteJSON(w, http.StatusOK, saved)
}

func (s *Server) handlePeerUserdataPermission(w http.ResponseWriter, r *http.Request) {
	nid := identity.NodeID(r.PathValue("nodeID"))
	if !identity.ValidID(string(nid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid nodeId")
		return
	}
	var body struct {
		CanSyncUserdata bool `json:"canSyncUserdata"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<10)).Decode(&body); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid userdata permission payload")
		return
	}
	if err := s.node.SetPeerUserdataPermission(r.Context(), nid, true); err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"canSyncUserdata": true})
}

func (s *Server) handlePeerProbe(w http.ResponseWriter, r *http.Request) {
	nid := identity.NodeID(r.PathValue("nodeID"))
	if !identity.ValidID(string(nid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid nodeId")
		return
	}
	rtt, err := s.node.ProbePeer(r.Context(), nid)
	if err != nil {
		WriteJSONError(w, http.StatusBadGateway, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"online": true, "rttMs": rtt})
}

func (s *Server) handlePeerDowngradeStream(w http.ResponseWriter, r *http.Request) {
	nid := identity.NodeID(r.PathValue("nodeID"))
	if !identity.ValidID(string(nid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid nodeId")
		return
	}
	cnt, err := s.node.DowngradePeerAllSyncToStream(r.Context(), nid)
	if err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"downgraded": cnt})
}

func (s *Server) handlePeerRevoke(w http.ResponseWriter, r *http.Request) {
	nid := identity.NodeID(r.PathValue("nodeID"))
	if !identity.ValidID(string(nid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid nodeId")
		return
	}
	if err := s.node.RevokePeer(r.Context(), nid); err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"revoked": true})
}

func (s *Server) handlePeerSync(w http.ResponseWriter, r *http.Request) {
	sum, err := s.node.SyncAllPeers(r.Context())
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, sum)
}

func (s *Server) handleWorkSources(w http.ResponseWriter, r *http.Request) {
	mid := identity.MediaID(r.PathValue("mediaID"))
	if !identity.ValidID(string(mid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid mediaId")
		return
	}
	edID := identity.EditionID(r.URL.Query().Get("editionId"))
	policy := r.URL.Query().Get("policy")
	cands, err := s.node.ResolvePlaybackSources(r.Context(), mid, edID, policy)
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"sources": cands})
}

func (s *Server) handlePlaybackSession(w http.ResponseWriter, r *http.Request) {
	var cand resolver.Candidate
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 32<<10)).Decode(&cand); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid playback candidate")
		return
	}
	sess, err := s.node.OpenPlaybackSession(r.Context(), cand, s.Addr())
	if err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, sess)
}

func (s *Server) handleListBackupRules(w http.ResponseWriter, r *http.Request) {
	rules, err := s.node.ListBackupRules(r.Context())
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	drill, _ := s.node.LatestRestoreDrill(r.Context())
	WriteJSON(w, http.StatusOK, map[string]any{"rules": rules, "latestDrill": drill})
}

func (s *Server) handleUpsertBackupRule(w http.ResponseWriter, r *http.Request) {
	var rule storage.BackupRule
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 32<<10)).Decode(&rule); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid backup rule payload")
		return
	}
	saved, err := s.node.UpsertBackupRule(r.Context(), rule)
	if err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, saved)
}

func (s *Server) handleRunBackupRule(w http.ResponseWriter, r *http.Request) {
	rid := r.PathValue("ruleID")
	cnt, err := s.node.RunBackupRule(r.Context(), rid)
	if err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"verifiedCopies": cnt})
}

func (s *Server) handleDeleteBackupRule(w http.ResponseWriter, r *http.Request) {
	rid := r.PathValue("ruleID")
	if err := s.node.DeleteBackupRule(r.Context(), rid); err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"deleted": true})
}

func (s *Server) handlePreviewMirrorDelete(w http.ResponseWriter, r *http.Request) {
	rid := r.PathValue("ruleID")
	items, err := s.node.PreviewMirrorDelete(r.Context(), rid)
	if err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"candidates": items})
}

func (s *Server) handleApplyMirrorDelete(w http.ResponseWriter, r *http.Request) {
	rid := r.PathValue("ruleID")
	var body struct {
		CopyIDs []string `json:"copyIds"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 256<<10)).Decode(&body); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid mirror delete payload")
		return
	}
	cnt, err := s.node.ApplyMirrorDelete(r.Context(), rid, body.CopyIDs)
	if err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"trashed": cnt})
}

func (s *Server) handleListMetadataSnapshots(w http.ResponseWriter, r *http.Request) {
	items, err := s.node.ListBackupMetadataSnapshots(r.Context())
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"snapshots": items})
}

func (s *Server) handleRestoreMetadataSnapshot(w http.ResponseWriter, r *http.Request) {
	sid := r.PathValue("snapshotID")
	var body struct {
		TargetRoot      string `json:"targetRoot"`
		RestoreUserdata bool   `json:"restoreUserdata"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&body); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid restore payload")
		return
	}
	rep, err := s.node.RestoreBackupMetadataSnapshot(r.Context(), sid, body.TargetRoot, body.RestoreUserdata)
	if err != nil {
		WriteJSONError(w, http.StatusBadRequest, storage.RedactLog(err.Error()))
		return
	}
	WriteJSON(w, http.StatusOK, rep)
}

func (s *Server) handleExportMetadataBundle(w http.ResponseWriter, r *http.Request) {
	var body struct {
		LibraryID       identity.LibraryID `json:"libraryId"`
		DestPath        string             `json:"destPath"`
		IncludeUserdata bool               `json:"includeUserdata"`
		Passphrase      string             `json:"passphrase"`
		Overwrite       bool               `json:"overwrite"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 32<<10)).Decode(&body); err != nil || body.DestPath == "" {
		WriteJSONError(w, http.StatusBadRequest, "destPath is required")
		return
	}
	rep, err := s.node.ExportMetadataBundle(r.Context(), body.LibraryID, body.DestPath, body.IncludeUserdata, body.Passphrase, body.Overwrite)
	if err != nil {
		WriteJSONError(w, http.StatusBadRequest, storage.RedactLog(err.Error()))
		return
	}
	WriteJSON(w, http.StatusOK, rep)
}

func (s *Server) handleImportMetadataBundle(w http.ResponseWriter, r *http.Request) {
	var body struct {
		BundlePath      string `json:"bundlePath"`
		TargetRoot      string `json:"targetRoot"`
		RestoreUserdata bool   `json:"restoreUserdata"`
		Passphrase      string `json:"passphrase"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 32<<10)).Decode(&body); err != nil || body.BundlePath == "" {
		WriteJSONError(w, http.StatusBadRequest, "bundlePath is required")
		return
	}
	rep, err := s.node.ImportMetadataBundle(r.Context(), body.BundlePath, body.TargetRoot, body.RestoreUserdata, body.Passphrase)
	if err != nil {
		WriteJSONError(w, http.StatusBadRequest, storage.RedactLog(err.Error()))
		return
	}
	WriteJSON(w, http.StatusOK, rep)
}

func (s *Server) handleListLocalDBSnapshots(w http.ResponseWriter, _ *http.Request) {
	items, err := s.node.ListLocalDBSnapshots()
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"snapshots": items})
}

func (s *Server) handleDeleteLocalDBSnapshot(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if err := s.node.DeleteLocalDBSnapshot(name); err != nil {
		WriteJSONError(w, http.StatusBadRequest, storage.RedactLog(err.Error()))
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handlePruneLocalDBSnapshots(w http.ResponseWriter, r *http.Request) {
	body := struct {
		Keep int `json:"keep"`
	}{Keep: 1}
	_ = json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<10)).Decode(&body)
	deleted, freed, err := s.node.PruneLocalDBSnapshots(body.Keep)
	if err != nil {
		WriteJSONError(w, http.StatusBadRequest, storage.RedactLog(err.Error()))
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"deleted": deleted, "freedBytes": freed})
}

func (s *Server) handleExportLocalDBSnapshot(w http.ResponseWriter, r *http.Request) {
	var body struct {
		DestDir string `json:"destDir"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&body); err != nil || body.DestDir == "" {
		WriteJSONError(w, http.StatusBadRequest, "destDir is required")
		return
	}
	if err := s.node.ExportLocalDBSnapshot(r.Context(), body.DestDir); err != nil {
		WriteJSONError(w, http.StatusBadRequest, storage.RedactLog(err.Error()))
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleStageLocalDBRestore(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SnapshotDir string `json:"snapshotDir"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&body); err != nil || body.SnapshotDir == "" {
		WriteJSONError(w, http.StatusBadRequest, "snapshotDir is required")
		return
	}
	if err := s.node.StageLocalDBRestore(r.Context(), body.SnapshotDir); err != nil {
		WriteJSONError(w, http.StatusBadRequest, storage.RedactLog(err.Error()))
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"staged": true, "restartRequired": true})
}

func (s *Server) handleRestoreDrill(w http.ResponseWriter, r *http.Request) {
	rec, err := s.node.RunRestoreDrill(r.Context())
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, rec)
}

func (s *Server) handleListBackupCopies(w http.ResponseWriter, r *http.Request) {
	copies, err := s.node.ListVerifiedBackupCopies(r.Context(), r.URL.Query().Get("ruleId"))
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"copies": copies})
}

func (s *Server) handleRestoreBackupCopy(w http.ResponseWriter, r *http.Request) {
	cid := r.PathValue("copyID")
	var body struct {
		DestPath string `json:"destPath"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&body); err != nil || body.DestPath == "" {
		WriteJSONError(w, http.StatusBadRequest, "destPath is required")
		return
	}
	if err := s.node.RestoreBackupCopy(r.Context(), cid, body.DestPath); err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"restored": true})
}

func (s *Server) handleUserdataSync(w http.ResponseWriter, r *http.Request) {
	applied, err := s.node.SyncUserdataAllPeers(r.Context())
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"appliedOps": applied})
}
