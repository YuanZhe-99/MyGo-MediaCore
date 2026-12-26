package peer

import (
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"runtime"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// PingInfo carries the authenticated capability payload returned by
// GET /peer/v1/ping along with the measured round-trip time, advertised
// endpoints, and per-address probe diagnostics.
type PingInfo struct {
	OK                  bool                   `json:"ok"`
	ProtocolVersion     int                    `json:"protocolVersion"`
	NodeID              identity.NodeID        `json:"nodeId"`
	MyGoNodeID          string                 `json:"mygoNodeId,omitempty"`
	DisplayName         string                 `json:"displayName"`
	Platform            string                 `json:"platform"`
	DeviceKind          string                 `json:"deviceKind,omitempty"`
	PreferredAV1Encoder string                 `json:"preferredAv1Encoder,omitempty"`
	CanTranscode        bool                   `json:"canTranscode"`
	ServerAddr          string                 `json:"serverAddr,omitempty"`
	AdvertisedEndpoints []AdvertisedEndpoint   `json:"advertisedEndpoints,omitempty"`
	MatchedAddr         string                 `json:"-"`
	MatchedEndpoint     storage.PeerEndpoint   `json:"-"`
	Recovered           bool                   `json:"-"` // MatchedEndpoint came from the single targeted refresh.
	RTTMs               int                    `json:"-"`
	NameHeaderSeen      bool                   `json:"-"`
	ProbeResults        []storage.PeerEndpoint `json:"-"`
	CertMismatchAddrs   []string               `json:"-"`
}

func (s *Server) handleSetDisplayName(w http.ResponseWriter, r *http.Request) {
	caller, ok := CallerFromContext(r.Context())
	session, _ := r.Context().Value(peerSessionKey{}).(*storage.PeerSession)
	if !ok || session == nil {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	var body struct {
		DisplayName string `json:"displayName"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<10)).Decode(&body); err != nil {
		http.Error(w, "invalid display name payload", http.StatusBadRequest)
		return
	}
	clean, ok := ValidateDisplayName(body.DisplayName)
	if !ok {
		http.Error(w, "invalid display name", http.StatusBadRequest)
		return
	}
	var changed bool
	if err := session.Apply(r.Context(), func() error {
		changed = s.applyCallerMetadata(r.Context(), &caller, clean, "")
		return nil
	}); err != nil {
		http.Error(w, "peer session unavailable", http.StatusServiceUnavailable)
		return
	}
	if changed {
		s.notifyPeerUpdated()
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"ok":          true,
		"displayName": s.DisplayName(),
	})
}

// handleSetPeerEndpoints commits only complete, authenticated observations from the admitted session.
func (s *Server) handleSetPeerEndpoints(w http.ResponseWriter, r *http.Request) {
	caller, ok := CallerFromContext(r.Context())
	session, _ := r.Context().Value(peerSessionKey{}).(*storage.PeerSession)
	if !ok || session == nil {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	var body struct {
		MyGoNodeID string               `json:"mygoNodeId,omitempty"`
		Endpoints  []AdvertisedEndpoint `json:"endpoints"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 32<<10)).Decode(&body); err != nil {
		http.Error(w, "invalid endpoints payload", http.StatusBadRequest)
		return
	}
	var filtered []storage.PeerEndpoint
	if len(body.Endpoints) > 0 {
		filtered = FilterRemoteEndpoints(body.Endpoints, isLoopbackRemoteAddr(r.RemoteAddr))
	}
	var changed bool
	err := session.Apply(r.Context(), func() error {
		if body.Endpoints != nil && (len(body.Endpoints) == 0 || len(filtered) != 0) {
			var err error
			_, changed, err = s.store.SyncPeerRemoteEndpointsChanged(r.Context(), caller.NodeID, filtered, true)
			if err != nil {
				return err
			}
		}
		changed = s.applyCallerMetadata(r.Context(), &caller, "", identity.NormalizeMyGoNodeID(body.MyGoNodeID)) || changed
		return nil
	})
	if err != nil {
		http.Error(w, "endpoint update unavailable", http.StatusServiceUnavailable)
		return
	}
	if changed {
		s.notifyPeerUpdated()
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"ok":                  true,
		"mygoNodeId":          s.MyGoNodeID(),
		"advertisedEndpoints": s.AdvertisedEndpoints(),
	})
}

// handleUnpair serializes authenticated removal against concurrent pairing.
func (s *Server) handleUnpair(w http.ResponseWriter, r *http.Request) {
	caller, ok := CallerFromContext(r.Context())
	session, _ := r.Context().Value(peerSessionKey{}).(*storage.PeerSession)
	if !ok || session == nil {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	s.mu.Lock()
	cb := s.onUnpaired
	s.mu.Unlock()
	err := session.Apply(r.Context(), func() error {
		if cb == nil {
			return s.store.RemovePairedPeer(r.Context(), caller.NodeID)
		}
		cb(caller.NodeID, caller.DisplayName)
		if _, err := s.store.GetPairedPeer(r.Context(), caller.NodeID); !errors.Is(err, sql.ErrNoRows) {
			return errors.New("peer: trust removal incomplete")
		}
		return nil
	})
	if err != nil {
		http.Error(w, "peer removal failed", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]bool{"ok": true})
}

func (s *Server) handlePing(w http.ResponseWriter, r *http.Request) {
	eps := s.AdvertisedEndpoints()
	primary := ""
	if len(eps) > 0 {
		primary = eps[0].Addr
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(PingInfo{
		OK:                  true,
		ProtocolVersion:     PeerProtocolVersion,
		NodeID:              s.id.NodeID,
		MyGoNodeID:          s.MyGoNodeID(),
		DisplayName:         s.DisplayName(),
		Platform:            runtime.GOOS + "/" + runtime.GOARCH,
		DeviceKind:          s.DeviceKind(),
		PreferredAV1Encoder: s.PreferredAV1Encoder(),
		CanTranscode:        s.CanTranscode(),
		ServerAddr:          primary,
		AdvertisedEndpoints: eps,
	})
}
