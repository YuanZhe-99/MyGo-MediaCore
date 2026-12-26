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
	"time"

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
	creating := req.RequestID == ""
	if creating {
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
	} else if name := strings.TrimSpace(lib.Name); name != "" && name != req.SourceLibraryName {
		req.SourceLibraryName = name
		req.LocalLibraryName = name
		req.LastError = ""
	}
	// A deliberate withdrawal removes the route, not the user's pending choice.
	// Save the initial offline state in one write, without attempting a stale path.
	if len(peerRec.EffectiveAddresses()) == 0 {
		return e.queueWithoutAddress(ctx, req)
	}
	if creating {
		if err := e.store.CreateSyncLibraryRequest(ctx, req); err != nil {
			return storage.SyncLibraryRequest{}, err
		}
	}
	return e.deliverSyncRequest(ctx, peerRec, req)
}

// queueWithoutAddress keeps the request ID stable until an authenticated path returns.
func (e *Engine) queueWithoutAddress(ctx context.Context, req storage.SyncLibraryRequest) (storage.SyncLibraryRequest, error) {
	err := errors.New("peersync: peer has no address")
	if req.LastError != err.Error() {
		req.LastError = err.Error()
		req.UpdatedAt = e.now()
		if writeErr := e.store.CreateSyncLibraryRequest(ctx, req); writeErr != nil {
			return storage.SyncLibraryRequest{}, writeErr
		}
		e.emitStateChanged()
	}
	return req, err
}

// RetrySyncRequest re-delivers a pending outgoing sync request (for example
// after a transient network drop or peer offline failure) using the same
// idempotent request ID and multi-address failover.
// Inputs: ctx and requestID.
// Returns: the updated outgoing request and any delivery error.
func (e *Engine) RetrySyncRequest(ctx context.Context, requestID string) (storage.SyncLibraryRequest, error) {
	req, err := e.store.GetSyncLibraryRequest(ctx, requestID)
	if errors.Is(err, sql.ErrNoRows) {
		return storage.SyncLibraryRequest{}, ErrSyncRequestNotFound
	}
	if err != nil {
		return storage.SyncLibraryRequest{}, err
	}
	if req.Direction != storage.SyncRequestDirectionOutgoing || req.Status != storage.SyncRequestStatusPending {
		return storage.SyncLibraryRequest{}, ErrSyncRequestConflict
	}
	peerRec, err := e.store.GetPairedPeer(ctx, req.PeerNodeID)
	if err != nil {
		return storage.SyncLibraryRequest{}, err
	}
	if peerRec.DeviceKind == storage.DeviceKindMobile {
		return storage.SyncLibraryRequest{}, ErrMobileSyncUnsupported
	}
	if len(peerRec.EffectiveAddresses()) == 0 {
		return e.queueWithoutAddress(ctx, req)
	}
	if lib, lerr := e.store.GetLibrary(ctx, req.LocalLibraryID); lerr == nil && strings.TrimSpace(lib.Name) != "" {
		req.SourceLibraryName = strings.TrimSpace(lib.Name)
		req.LocalLibraryName = strings.TrimSpace(lib.Name)
	}
	return e.deliverSyncRequest(ctx, peerRec, req)
}

// CancelSyncRequest withdraws a pending outgoing sync request locally and
// best-effort notifies the paired recipient so both sides clear the pending card.
// Inputs: ctx and requestID.
// Returns: the cancelled request record or an error.
func (e *Engine) CancelSyncRequest(ctx context.Context, requestID string) (storage.SyncLibraryRequest, error) {
	req, err := e.store.GetSyncLibraryRequest(ctx, requestID)
	if errors.Is(err, sql.ErrNoRows) {
		return storage.SyncLibraryRequest{}, ErrSyncRequestNotFound
	}
	if err != nil {
		return storage.SyncLibraryRequest{}, err
	}
	if req.Direction != storage.SyncRequestDirectionOutgoing {
		return storage.SyncLibraryRequest{}, ErrSyncRequestConflict
	}
	if req.Status == storage.SyncRequestStatusCancelled {
		return req, nil
	}
	if req.Status != storage.SyncRequestStatusPending {
		return storage.SyncLibraryRequest{}, ErrSyncRequestConflict
	}

	req.Status = storage.SyncRequestStatusCancelled
	req.LastError = ""
	req.RespondedAt = e.now()
	req.UpdatedAt = req.RespondedAt
	if err := e.store.CreateSyncLibraryRequest(ctx, req); err != nil {
		return storage.SyncLibraryRequest{}, err
	}
	if peerRec, perr := e.store.GetPairedPeer(ctx, req.PeerNodeID); perr == nil && len(peerRec.EffectiveAddresses()) > 0 {
		cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		cli := e.clientFor(peerRec)
		_ = cli.CancelSyncRequest(cctx, req.RequestID, nil)
		cli.CloseIdleConnections()
		cancel()
	}
	e.emitStateChanged()
	return req, nil
}

// RetryPendingOutgoingRequests best-effort re-delivers outgoing pending sync
// requests that previously recorded a delivery error (optionally filtered to
// one peerNodeID, such as when that peer comes back online).
func (e *Engine) RetryPendingOutgoingRequests(ctx context.Context, peerNodeID identity.NodeID) int {
	requests, err := e.store.ListSyncLibraryRequests(ctx, storage.SyncRequestStatusPending)
	if err != nil || len(requests) == 0 {
		return 0
	}
	delivered := 0
	for _, req := range requests {
		if ctx.Err() != nil {
			break
		}
		if req.Direction != storage.SyncRequestDirectionOutgoing || strings.TrimSpace(req.LastError) == "" {
			continue
		}
		if peerNodeID != "" && req.PeerNodeID != peerNodeID {
			continue
		}
		peerRec, perr := e.store.GetPairedPeer(ctx, req.PeerNodeID)
		if perr != nil || len(peerRec.EffectiveAddresses()) == 0 {
			continue
		}
		rctx, cancel := context.WithTimeout(ctx, 8*time.Second)
		_, derr := e.deliverSyncRequest(rctx, peerRec, req)
		cancel()
		if derr == nil {
			delivered++
		}
	}
	return delivered
}

func (e *Engine) deliverSyncRequest(ctx context.Context, peerRec storage.PairedPeer, req storage.SyncLibraryRequest) (storage.SyncLibraryRequest, error) {
	cli := e.clientFor(peerRec)
	defer cli.CloseIdleConnections()
	var resp SyncRequestResponse
	err := cli.CreateSyncRequest(ctx, SyncRequestCreatePayload{
		RequestID:         req.RequestID,
		SourceLibraryID:   req.SourceLibraryID,
		SourceLibraryName: req.SourceLibraryName,
	}, &resp)
	if err != nil {
		if errors.Is(wrapPeerHTTPError(err), peer.ErrPeerRevoked) {
			e.notifyRemotePeerRevoked(ctx, peerRec.NodeID)
			return storage.SyncLibraryRequest{}, peer.ErrPeerRevoked
		}
		req.LastError = storage.RedactLog(err.Error())
		req.UpdatedAt = e.now()
		_ = e.store.CreateSyncLibraryRequest(ctx, req)
		e.emitStateChanged()
		return req, err
	}
	if resp.Request.Status == storage.SyncRequestStatusDeclined {
		req.Status = storage.SyncRequestStatusDeclined
		req.RespondedAt = e.now()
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
	if len(peerRec.EffectiveAddresses()) == 0 {
		err := errors.New("peersync: peer has no address")
		req.LastError = storage.RedactLog(err.Error())
		req.UpdatedAt = e.now()
		_ = e.store.CreateSyncLibraryRequest(ctx, req)
		e.emitStateChanged()
		return req, err
	}

	cli := e.clientFor(peerRec)
	defer cli.CloseIdleConnections()
	var remote SyncRequestResponse
	err = cli.AcceptSyncRequest(ctx, req.RequestID, SyncRequestAcceptPayload{
		TargetLibraryID:   localLibraryID,
		TargetLibraryName: strings.TrimSpace(lib.Name),
	}, &remote)
	if err != nil {
		if errors.Is(wrapPeerHTTPError(err), peer.ErrPeerRevoked) {
			e.notifyRemotePeerRevoked(ctx, peerRec.NodeID)
			return storage.SyncLibraryRequest{}, peer.ErrPeerRevoked
		}
		req.LastError = storage.RedactLog(err.Error())
		req.UpdatedAt = e.now()
		_ = e.store.CreateSyncLibraryRequest(ctx, req)
		e.emitStateChanged()
		return req, err
	}
	if _, err := e.SetPeerLibraryMode(ctx, localLibraryID, req.PeerNodeID, storage.SyncModeSync, req.SourceLibraryID, true); err != nil {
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
	if peerRec, perr := e.store.GetPairedPeer(ctx, req.PeerNodeID); perr == nil && len(peerRec.EffectiveAddresses()) > 0 {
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
	if _, err := e.SetPeerLibraryMode(r.Context(), req.LocalLibraryID, caller.NodeID, storage.SyncModeSync, body.TargetLibraryID, true); err != nil {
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

// handleCancelSyncRequest records a requester-initiated cancellation on the
// recipient node so stale incoming request cards disappear automatically.
func (e *Engine) handleCancelSyncRequest(w http.ResponseWriter, r *http.Request) {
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
	if err != nil || req.Direction != storage.SyncRequestDirectionIncoming || req.PeerNodeID != caller.NodeID {
		http.Error(w, "sync request forbidden", http.StatusForbidden)
		return
	}
	if req.Status == storage.SyncRequestStatusCancelled {
		writeJSON(w, http.StatusOK, SyncRequestResponse{Request: req})
		return
	}
	if req.Status != storage.SyncRequestStatusPending {
		http.Error(w, "sync request conflict", http.StatusConflict)
		return
	}
	req.Status = storage.SyncRequestStatusCancelled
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

// newSyncRequestID creates a random opaque identifier for a sync request.
func newSyncRequestID() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("peersync: create request ID: %w", err)
	}
	return hex.EncodeToString(raw[:]), nil
}
