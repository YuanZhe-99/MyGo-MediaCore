package peer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// ErrManageForbidden reports that the calling peer lacks the per-library
// permission required to trigger a remote management task.
var ErrManageForbidden = errors.New("peer: remote management action forbidden by library permissions")

// ManageTriggerRequest asks a paired PC node to execute an authorized
// management action ("fetch", "organize", "backup", "av1") on an explicit
// target library, work, or backup rule.
type ManageTriggerRequest struct {
	Action    string             `json:"action"` // "fetch", "organize", "backup", "av1"
	LibraryID identity.LibraryID `json:"libraryId,omitempty"`
	MediaID   identity.MediaID   `json:"mediaId,omitempty"`
	RuleID    string             `json:"ruleId,omitempty"`
	Mode      string             `json:"mode,omitempty"`
}

// PeerSelfPermissions reports the calling peer's own effective permissions on a
// remote node (returned by GET /peer/v1/permissions/me).
// Notes: Libraries stays typed as []storage.PeerLibraryPermission for caller
// compatibility; each wire item also carries libraryName (never root_path),
// which UnmarshalJSON records into LibraryNames.
type PeerSelfPermissions struct {
	NodeID             identity.NodeID                 `json:"nodeId"`
	ProtocolVersion    int                             `json:"protocolVersion,omitempty"`
	CanSyncUserdata    bool                            `json:"canSyncUserdata"`
	GrantedPermVersion int64                           `json:"grantedPermVersion"`
	Libraries          []storage.PeerLibraryPermission `json:"libraries"`
	LibraryNames       map[identity.LibraryID]string   `json:"libraryNames,omitempty"`
}

type peerSelfLibraryWire struct {
	storage.PeerLibraryPermission
	LibraryName string `json:"libraryName,omitempty"`
}

// MarshalJSON emits each library permission entry enriched with its display
// libraryName (never exposing filesystem root paths).
func (p PeerSelfPermissions) MarshalJSON() ([]byte, error) {
	libs := make([]peerSelfLibraryWire, 0, len(p.Libraries))
	for _, lp := range p.Libraries {
		libs = append(libs, peerSelfLibraryWire{
			PeerLibraryPermission: lp,
			LibraryName:           p.LibraryNames[lp.LibraryID],
		})
	}
	return json.Marshal(struct {
		NodeID             identity.NodeID               `json:"nodeId"`
		ProtocolVersion    int                           `json:"protocolVersion,omitempty"`
		CanSyncUserdata    bool                          `json:"canSyncUserdata"`
		GrantedPermVersion int64                         `json:"grantedPermVersion"`
		Libraries          []peerSelfLibraryWire         `json:"libraries"`
		LibraryNames       map[identity.LibraryID]string `json:"libraryNames,omitempty"`
	}{
		NodeID:             p.NodeID,
		ProtocolVersion:    p.ProtocolVersion,
		CanSyncUserdata:    p.CanSyncUserdata,
		GrantedPermVersion: p.GrantedPermVersion,
		Libraries:          libs,
		LibraryNames:       p.LibraryNames,
	})
}

// UnmarshalJSON parses a permissions/me payload, populating both Libraries and
// LibraryNames from either per-item libraryName fields or the top-level map.
func (p *PeerSelfPermissions) UnmarshalJSON(data []byte) error {
	var wire struct {
		NodeID             identity.NodeID               `json:"nodeId"`
		ProtocolVersion    int                           `json:"protocolVersion,omitempty"`
		CanSyncUserdata    bool                          `json:"canSyncUserdata"`
		GrantedPermVersion int64                         `json:"grantedPermVersion"`
		Libraries          []peerSelfLibraryWire         `json:"libraries"`
		LibraryNames       map[identity.LibraryID]string `json:"libraryNames,omitempty"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	p.NodeID = wire.NodeID
	p.ProtocolVersion = wire.ProtocolVersion
	p.CanSyncUserdata = wire.CanSyncUserdata
	p.GrantedPermVersion = wire.GrantedPermVersion
	p.Libraries = make([]storage.PeerLibraryPermission, 0, len(wire.Libraries))
	p.LibraryNames = map[identity.LibraryID]string{}
	for k, v := range wire.LibraryNames {
		if v != "" {
			p.LibraryNames[k] = v
		}
	}
	for _, item := range wire.Libraries {
		p.Libraries = append(p.Libraries, item.PeerLibraryPermission)
		if item.LibraryName != "" {
			p.LibraryNames[item.LibraryID] = item.LibraryName
		}
	}
	if len(p.LibraryNames) == 0 {
		p.LibraryNames = nil
	}
	return nil
}

// ManageTriggerResponse reports the accepted task summary from the target PC.
type ManageTriggerResponse struct {
	Accepted bool   `json:"accepted"`
	Action   string `json:"action"`
	Summary  string `json:"summary"`
}

// RegisterManageRoute mounts POST /peer/v1/manage/trigger and
// GET /peer/v1/permissions/me on srv. Every trigger requires an explicit target
// (libraryId, mediaId, or ruleId) and is strictly checked against the target
// library's per-operation permission (can_edit for fetch/organize, can_backup
// for backup, can_av1 for av1) before invoking handler.
func (s *Server) RegisterManageRoute(handler func(ctx context.Context, req ManageTriggerRequest) (string, error)) {
	s.HandleAuthenticated("GET /peer/v1/permissions/me", func(w http.ResponseWriter, r *http.Request) {
		caller, ok := CallerFromContext(r.Context())
		if !ok {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		perms, err := s.store.ListPeerLibraryPermissions(r.Context(), caller.NodeID)
		if err != nil {
			http.Error(w, "permission lookup failed", http.StatusInternalServerError)
			return
		}
		names := map[identity.LibraryID]string{}
		if libs, lerr := s.store.ListLibraries(r.Context()); lerr == nil {
			byID := make(map[identity.LibraryID]string, len(libs))
			for _, lib := range libs {
				byID[lib.LibraryID] = lib.Name
			}
			for _, lp := range perms {
				if name, ok := byID[lp.LibraryID]; ok && name != "" {
					names[lp.LibraryID] = name
				}
			}
		}
		if len(names) == 0 {
			names = nil
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(PeerSelfPermissions{
			NodeID:             s.id.NodeID,
			ProtocolVersion:    PeerProtocolVersion,
			CanSyncUserdata:    caller.CanSyncUserdata,
			GrantedPermVersion: caller.GrantedPermVersion,
			Libraries:          perms,
			LibraryNames:       names,
		})
	})

	s.HandleAuthenticated("POST /peer/v1/manage/trigger", func(w http.ResponseWriter, r *http.Request) {
		caller, ok := CallerFromContext(r.Context())
		if !ok || handler == nil {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		var req ManageTriggerRequest
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&req); err != nil {
			http.Error(w, "invalid json", http.StatusBadRequest)
			return
		}
		if req.Action != "fetch" && req.Action != "organize" && req.Action != "backup" && req.Action != "av1" {
			http.Error(w, "unsupported action", http.StatusBadRequest)
			return
		}
		if req.LibraryID == "" && req.MediaID == "" && req.RuleID == "" {
			http.Error(w, "explicit libraryId, mediaId, or ruleId is required", http.StatusBadRequest)
			return
		}
		if req.LibraryID != "" && !identity.ValidID(string(req.LibraryID)) {
			http.Error(w, "invalid libraryId", http.StatusBadRequest)
			return
		}
		if req.MediaID != "" && !identity.ValidID(string(req.MediaID)) {
			http.Error(w, "invalid mediaId", http.StatusBadRequest)
			return
		}

		// Resolve exact target library and check the required per-library grant.
		targetLib := req.LibraryID
		if targetLib == "" && req.RuleID != "" && req.Action == "backup" {
			rules, err := s.store.ListBackupRules(r.Context())
			if err != nil {
				http.Error(w, "rule lookup failed", http.StatusInternalServerError)
				return
			}
			for _, rl := range rules {
				if rl.RuleID == req.RuleID {
					targetLib = rl.LibraryID
					break
				}
			}
			if targetLib == "" {
				http.Error(w, "backup rule not found", http.StatusNotFound)
				return
			}
		}
		if targetLib == "" && req.MediaID != "" {
			libs, err := s.store.MediaLibraryIDs(r.Context(), req.MediaID)
			if err != nil || len(libs) == 0 {
				http.Error(w, "work not found in any local library", http.StatusNotFound)
				return
			}
			for _, lid := range libs {
				perm, perr := s.store.GetPeerLibraryPermission(r.Context(), caller.NodeID, lid)
				if perr == nil && actionAllowed(perm, req.Action) {
					targetLib = lid
					break
				}
			}
			if targetLib == "" {
				http.Error(w, "forbidden: missing library permission for "+req.Action, http.StatusForbidden)
				return
			}
		}
		if targetLib == "" {
			http.Error(w, "forbidden: target library could not be authorized", http.StatusForbidden)
			return
		}
		perm, err := s.store.GetPeerLibraryPermission(r.Context(), caller.NodeID, targetLib)
		if err != nil || !actionAllowed(perm, req.Action) {
			http.Error(w, "forbidden: missing library permission for "+req.Action, http.StatusForbidden)
			return
		}
		// If both LibraryID and MediaID were supplied, verify the work actually
		// belongs to that authorized library.
		if req.MediaID != "" {
			libs, err := s.store.MediaLibraryIDs(r.Context(), req.MediaID)
			inLib := false
			if err == nil {
				for _, lid := range libs {
					if lid == targetLib {
						inLib = true
						break
					}
				}
			}
			if !inLib {
				http.Error(w, "forbidden: work does not belong to specified library", http.StatusForbidden)
				return
			}
		}
		// If both LibraryID and RuleID were supplied, verify the rule belongs to targetLib.
		if req.RuleID != "" && req.Action == "backup" {
			rules, _ := s.store.ListBackupRules(r.Context())
			matched := false
			for _, rl := range rules {
				if rl.RuleID == req.RuleID && rl.LibraryID == targetLib {
					matched = true
					break
				}
			}
			if !matched {
				http.Error(w, "forbidden: backup rule does not belong to authorized library", http.StatusForbidden)
				return
			}
		}
		req.LibraryID = targetLib
		summary, err := handler(r.Context(), req)
		if err != nil {
			if errors.Is(err, ErrManageForbidden) {
				http.Error(w, err.Error(), http.StatusForbidden)
				return
			}
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(ManageTriggerResponse{
			Accepted: true,
			Action:   req.Action,
			Summary:  summary,
		})
	})
}

func actionAllowed(p storage.PeerLibraryPermission, action string) bool {
	switch action {
	case "fetch", "organize":
		return p.CanEdit
	case "backup":
		return p.CanBackup
	case "av1":
		return p.CanAV1
	default:
		return false
	}
}

// FetchPeerSelfPermissions queries the remote node for the local node's own
// effective per-library and user-data permissions.
func FetchPeerSelfPermissions(ctx context.Context, localID Identity, remote storage.PairedPeer) (PeerSelfPermissions, error) {
	cli := NewPinnedHTTPClient(localID, remote.CertSHA256, 8*time.Second)
	defer cli.CloseIdleConnections()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+remote.Address+"/peer/v1/permissions/me", nil)
	if err != nil {
		return PeerSelfPermissions{}, err
	}
	resp, err := cli.Do(req)
	if err != nil {
		return PeerSelfPermissions{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusForbidden {
		return PeerSelfPermissions{}, ErrManageForbidden
	}
	if resp.StatusCode != http.StatusOK {
		return PeerSelfPermissions{}, fmt.Errorf("peer: permissions/me status %d", resp.StatusCode)
	}
	var out PeerSelfPermissions
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return PeerSelfPermissions{}, err
	}
	return out, nil
}

// TriggerRemoteManage sends an mTLS-authenticated management trigger to a paired PC.
func TriggerRemoteManage(ctx context.Context, localID Identity, remote storage.PairedPeer, req ManageTriggerRequest) (ManageTriggerResponse, error) {
	cli := NewPinnedHTTPClient(localID, remote.CertSHA256, 20*time.Second)
	defer cli.CloseIdleConnections()
	raw, _ := json.Marshal(req)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+remote.Address+"/peer/v1/manage/trigger", bytes.NewReader(raw))
	if err != nil {
		return ManageTriggerResponse{}, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	resp, err := cli.Do(httpReq)
	if err != nil {
		return ManageTriggerResponse{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusForbidden {
		return ManageTriggerResponse{}, ErrManageForbidden
	}
	if resp.StatusCode != http.StatusOK {
		return ManageTriggerResponse{}, fmt.Errorf("peer: remote trigger status %d", resp.StatusCode)
	}
	var out ManageTriggerResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return ManageTriggerResponse{}, err
	}
	return out, nil
}
