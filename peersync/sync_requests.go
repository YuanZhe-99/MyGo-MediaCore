package peersync

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// SyncRequestCreatePayload is the authenticated wire payload sent by the node
// that wants to share one of its libraries.
type SyncRequestCreatePayload struct {
	RequestID         string             `json:"requestId"`
	SourceLibraryID   identity.LibraryID `json:"sourceLibraryId"`
	SourceLibraryName string             `json:"sourceLibraryName"`
}

// SyncRequestAcceptPayload names the recipient's local library selected for a
// pending request.
type SyncRequestAcceptPayload struct {
	TargetLibraryID   identity.LibraryID `json:"targetLibraryId"`
	TargetLibraryName string             `json:"targetLibraryName"`
}

// SyncRequestResponse returns the durable request record after a mutation.
type SyncRequestResponse struct {
	Request storage.SyncLibraryRequest `json:"request"`
}

// RequestLibrarySync creates a pending outgoing request and delivers it over
// the pinned peer connection. It leaves both library permissions unchanged
// until the recipient explicitly chooses a local library and accepts.
// Inputs: local libraryID and paired desktop peerID.
// Returns: the durable outgoing request, including a delivery error when the
// peer is temporarily unreachable.
func (e *Engine) RequestLibrarySync(ctx context.Context, libraryID identity.LibraryID, peerID identity.NodeID) (storage.SyncLibraryRequest, error) {
	lib, err := e.store.GetLibrary(ctx, libraryID)
	if err != nil {
		return storage.SyncLibraryRequest{}, err
	}
	peerRec, err := e.store.GetPairedPeer(ctx, peerID)
	if err != nil {
		return storage.SyncLibraryRequest{}, err
	}
	if peerRec.DeviceKind == storage.DeviceKindMobile {
		return storage.SyncLibraryRequest{}, ErrMobileSyncUnsupported
	}
	if strings.TrimSpace(peerRec.Address) == "" {
		return storage.SyncLibraryRequest{}, errors.New("peersync: peer has no address")
	}

	requests, err := e.store.ListSyncLibraryRequests(ctx, storage.SyncRequestStatusPending)
	if err != nil {
		return storage.SyncLibraryRequest{}, err
	}
	var req storage.SyncLibraryRequest
	for _, candidate := range requests {
		if candidate.Direction == storage.SyncRequestDirectionOutgoing &&
			candidate.PeerNodeID == peerID && candidate.LocalLibraryID == libraryID &&
			candidate.SourceNodeID == e.localNode {
			req = candidate
			break
		}
	}
	if req.RequestID == "" {
		requestID, err := newSyncRequestID()
		if err != nil {
			return storage.SyncLibraryRequest{}, err
		}
		req = storage.SyncLibraryRequest{
			RequestID:         requestID,
			PeerNodeID:        peerID,
			SourceNodeID:      e.localNode,
			SourceLibraryID:   libraryID,
			SourceLibraryName: strings.TrimSpace(lib.Name),
			LocalLibraryID:    libraryID,
			LocalLibraryName:  strings.TrimSpace(lib.Name),
			Direction:         storage.SyncRequestDirectionOutgoing,
			Status:            storage.SyncRequestStatusPending,
		}
		if err := e.store.CreateSyncLibraryRequest(ctx, req); err != nil {
			return storage.SyncLibraryRequest{}, err
		}
	}

	cli := e.clientFor(peerRec)
	defer cli.CloseIdleConnections()
	var resp SyncRequestResponse
	err = cli.CreateSyncRequest(ctx, SyncRequestCreatePayload{
		RequestID:         req.RequestID,
		SourceLibraryID:   req.SourceLibraryID,
		SourceLibraryName: req.SourceLibraryName,
	}, &resp)
	if err != nil {
		req.LastError = storage.RedactLog(err.Error())
		req.UpdatedAt = e.now()
		_ = e.store.CreateSyncLibraryRequest(ctx, req)
		e.emitStateChanged()
		return req, err
	}
	req.LastError = ""
	req.UpdatedAt = e.now()
	_ = e.store.CreateSyncLibraryRequest(ctx, req)
	e.emitStateChanged()
	return req, nil
}

// AcceptSyncRequest chooses the local recipient library, confirms the choice
// with the requester, and then enables sync permissions on both nodes.
// Inputs: requestID and local target libraryID.
// Returns: the accepted durable request.
func (e *Engine) AcceptSyncRequest(ctx context.Context, requestID string, localLibraryID identity.LibraryID) (storage.SyncLibraryRequest, error) {
	req, err := e.store.GetSyncLibraryRequest(ctx, requestID)
	if errors.Is(err, sql.ErrNoRows) {
		return storage.SyncLibraryRequest{}, ErrSyncRequestNotFound
	}
	if err != nil {
		return storage.SyncLibraryRequest{}, err
	}
	if req.Direction != storage.SyncRequestDirectionIncoming || req.Status != storage.SyncRequestStatusPending {
		if req.Status == storage.SyncRequestStatusAccepted && req.LocalLibraryID == localLibraryID {
			return req, nil
		}
		return storage.SyncLibraryRequest{}, ErrSyncRequestConflict
	}
	lib, err := e.store.GetLibrary(ctx, localLibraryID)
	if err != nil {
		return storage.SyncLibraryRequest{}, err
	}
	peerRec, err := e.store.GetPairedPeer(ctx, req.PeerNodeID)
	if err != nil {
		return storage.SyncLibraryRequest{}, err
	}
	if peerRec.DeviceKind == storage.DeviceKindMobile {
		return storage.SyncLibraryRequest{}, ErrMobileSyncUnsupported
	}
	if strings.TrimSpace(peerRec.Address) == "" {
		return storage.SyncLibraryRequest{}, errors.New("peersync: peer has no address")
	}

	cli := e.clientFor(peerRec)
	defer cli.CloseIdleConnections()
	var remote SyncRequestResponse
	err = cli.AcceptSyncRequest(ctx, req.RequestID, SyncRequestAcceptPayload{
		TargetLibraryID:   localLibraryID,
		TargetLibraryName: strings.TrimSpace(lib.Name),
	}, &remote)
	if err != nil {
		return storage.SyncLibraryRequest{}, err
	}
	if _, err := e.SetPeerLibraryMode(ctx, localLibraryID, req.PeerNodeID, storage.SyncModeSync, req.SourceLibraryID, false); err != nil {
		return storage.SyncLibraryRequest{}, err
	}

	req.LocalLibraryID = localLibraryID
	req.LocalLibraryName = strings.TrimSpace(lib.Name)
	req.RemoteLibraryID = req.SourceLibraryID
	req.RemoteLibraryName = req.SourceLibraryName
	req.Status = storage.SyncRequestStatusAccepted
	req.LastError = ""
	req.RespondedAt = e.now()
	req.UpdatedAt = req.RespondedAt
	if err := e.store.CreateSyncLibraryRequest(ctx, req); err != nil {
		return storage.SyncLibraryRequest{}, err
	}
	e.emitStateChanged()
	return req, nil
}

// DeclineSyncRequest rejects an incoming request and best-effort informs the
// requester so its pending banner changes on both devices.
func (e *Engine) DeclineSyncRequest(ctx context.Context, requestID string) (storage.SyncLibraryRequest, error) {
	req, err := e.store.GetSyncLibraryRequest(ctx, requestID)
	if errors.Is(err, sql.ErrNoRows) {
		return storage.SyncLibraryRequest{}, ErrSyncRequestNotFound
	}
	if err != nil {
		return storage.SyncLibraryRequest{}, err
	}
	if req.Direction != storage.SyncRequestDirectionIncoming {
		return storage.SyncLibraryRequest{}, ErrSyncRequestConflict
	}
	if req.Status == storage.SyncRequestStatusDeclined {
		return req, nil
	}
	if req.Status != storage.SyncRequestStatusPending {
		return storage.SyncLibraryRequest{}, ErrSyncRequestConflict
	}

	req.Status = storage.SyncRequestStatusDeclined
	req.RespondedAt = e.now()
	req.UpdatedAt = req.RespondedAt
	if err := e.store.CreateSyncLibraryRequest(ctx, req); err != nil {
		return storage.SyncLibraryRequest{}, err
	}
	if peerRec, perr := e.store.GetPairedPeer(ctx, req.PeerNodeID); perr == nil && strings.TrimSpace(peerRec.Address) != "" {
		cli := e.clientFor(peerRec)
		_ = cli.DeclineSyncRequest(ctx, req.RequestID, nil)
		cli.CloseIdleConnections()
	}
	e.emitStateChanged()
	return req, nil
}

// handleCreateSyncRequest persists an authenticated incoming library-link request.
func (e *Engine) handleCreateSyncRequest(w http.ResponseWriter, r *http.Request) {
	caller, ok := peer.CallerFromContext(r.Context())
	if !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	var body SyncRequestCreatePayload
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&body); err != nil {
		http.Error(w, "invalid sync request", http.StatusBadRequest)
		return
	}
	if strings.TrimSpace(body.RequestID) == "" || !identity.ValidID(string(body.SourceLibraryID)) || strings.TrimSpace(body.SourceLibraryName) == "" {
		http.Error(w, "invalid sync request", http.StatusBadRequest)
		return
	}
	existing, err := e.store.GetSyncLibraryRequest(r.Context(), body.RequestID)
	if err == nil {
		if existing.SourceNodeID != caller.NodeID || existing.SourceLibraryID != body.SourceLibraryID {
			http.Error(w, "sync request conflict", http.StatusConflict)
			return
		}
		writeJSON(w, http.StatusOK, SyncRequestResponse{Request: existing})
		return
	}
	if !errors.Is(err, sql.ErrNoRows) {
		http.Error(w, "request lookup failed", http.StatusInternalServerError)
		return
	}
	req := storage.SyncLibraryRequest{
		RequestID:         strings.TrimSpace(body.RequestID),
		PeerNodeID:        caller.NodeID,
		SourceNodeID:      caller.NodeID,
		SourceLibraryID:   body.SourceLibraryID,
		SourceLibraryName: strings.TrimSpace(body.SourceLibraryName),
		Direction:         storage.SyncRequestDirectionIncoming,
		Status:            storage.SyncRequestStatusPending,
	}
	if err := e.store.CreateSyncLibraryRequest(r.Context(), req); err != nil {
		http.Error(w, "request save failed", http.StatusInternalServerError)
		return
	}
	e.emitStateChanged()
	writeJSON(w, http.StatusOK, SyncRequestResponse{Request: req})
}

// handleAcceptSyncRequest applies the requester's selected recipient library
// to the outgoing request and grants the requester-side sync permission.
func (e *Engine) handleAcceptSyncRequest(w http.ResponseWriter, r *http.Request) {
	caller, ok := peer.CallerFromContext(r.Context())
	if !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	requestID := strings.TrimSpace(r.PathValue("requestID"))
	var body SyncRequestAcceptPayload
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&body); err != nil || !identity.ValidID(string(body.TargetLibraryID)) {
		http.Error(w, "invalid sync request acceptance", http.StatusBadRequest)
		return
	}
	req, err := e.store.GetSyncLibraryRequest(r.Context(), requestID)
	if errors.Is(err, sql.ErrNoRows) {
		http.Error(w, "sync request not found", http.StatusNotFound)
		return
	}
	if err != nil || req.Direction != storage.SyncRequestDirectionOutgoing || req.PeerNodeID != caller.NodeID {
		http.Error(w, "sync request forbidden", http.StatusForbidden)
		return
	}
	if req.Status == storage.SyncRequestStatusAccepted {
		if req.RemoteLibraryID != body.TargetLibraryID {
			http.Error(w, "sync request conflict", http.StatusConflict)
			return
		}
		writeJSON(w, http.StatusOK, SyncRequestResponse{Request: req})
		return
	}
	if req.Status != storage.SyncRequestStatusPending {
		http.Error(w, "sync request conflict", http.StatusConflict)
		return
	}
	if _, err := e.store.GetLibrary(r.Context(), req.LocalLibraryID); err != nil {
		http.Error(w, "source library not found", http.StatusNotFound)
		return
	}
	if _, err := e.SetPeerLibraryMode(r.Context(), req.LocalLibraryID, caller.NodeID, storage.SyncModeSync, body.TargetLibraryID, false); err != nil {
		http.Error(w, "failed to enable sync", http.StatusInternalServerError)
		return
	}
	req.RemoteLibraryID = body.TargetLibraryID
	req.RemoteLibraryName = strings.TrimSpace(body.TargetLibraryName)
	req.Status = storage.SyncRequestStatusAccepted
	req.LastError = ""
	req.RespondedAt = e.now()
	req.UpdatedAt = req.RespondedAt
	if err := e.store.CreateSyncLibraryRequest(r.Context(), req); err != nil {
		http.Error(w, "request save failed", http.StatusInternalServerError)
		return
	}
	e.emitStateChanged()
	writeJSON(w, http.StatusOK, SyncRequestResponse{Request: req})
}

// handleDeclineSyncRequest records a recipient rejection on the requester node.
func (e *Engine) handleDeclineSyncRequest(w http.ResponseWriter, r *http.Request) {
	caller, ok := peer.CallerFromContext(r.Context())
	if !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	requestID := strings.TrimSpace(r.PathValue("requestID"))
	req, err := e.store.GetSyncLibraryRequest(r.Context(), requestID)
	if errors.Is(err, sql.ErrNoRows) {
		http.Error(w, "sync request not found", http.StatusNotFound)
		return
	}
	if err != nil || req.Direction != storage.SyncRequestDirectionOutgoing || req.PeerNodeID != caller.NodeID {
		http.Error(w, "sync request forbidden", http.StatusForbidden)
		return
	}
	if req.Status == storage.SyncRequestStatusDeclined {
		writeJSON(w, http.StatusOK, SyncRequestResponse{Request: req})
		return
	}
	if req.Status != storage.SyncRequestStatusPending {
		http.Error(w, "sync request conflict", http.StatusConflict)
		return
	}
	req.Status = storage.SyncRequestStatusDeclined
	req.RespondedAt = e.now()
	req.UpdatedAt = req.RespondedAt
	if err := e.store.CreateSyncLibraryRequest(r.Context(), req); err != nil {
		http.Error(w, "request save failed", http.StatusInternalServerError)
		return
	}
	e.emitStateChanged()
	writeJSON(w, http.StatusOK, SyncRequestResponse{Request: req})
}

// newSyncRequestID creates a random opaque identifier for a sync request.
func newSyncRequestID() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("peersync: create request ID: %w", err)
	}
	return hex.EncodeToString(raw[:]), nil
}
