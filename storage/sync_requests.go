package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
)

// Sync request directions identify which node created a persisted request.
const (
	SyncRequestDirectionIncoming = "incoming"
	SyncRequestDirectionOutgoing = "outgoing"
)

// Sync request statuses describe the lifecycle of a library-link request.
const (
	SyncRequestStatusPending   = "pending"
	SyncRequestStatusAccepted  = "accepted"
	SyncRequestStatusDeclined  = "declined"
	SyncRequestStatusCancelled = "cancelled"
)

// SyncLibraryRequest records a user-visible request to link two local
// libraries for symmetric peer synchronization.
//
// The source library belongs to the node that initiated the request. The local
// library is empty for an incoming pending request until the recipient chooses
// one. The remote library is filled on both sides after acceptance.
type SyncLibraryRequest struct {
	RequestID         string             `json:"requestId"`
	PeerNodeID        identity.NodeID    `json:"peerNodeId"`
	SourceNodeID      identity.NodeID    `json:"sourceNodeId"`
	SourceLibraryID   identity.LibraryID `json:"sourceLibraryId"`
	SourceLibraryName string             `json:"sourceLibraryName"`
	LocalLibraryID    identity.LibraryID `json:"localLibraryId,omitempty"`
	LocalLibraryName  string             `json:"localLibraryName,omitempty"`
	RemoteLibraryID   identity.LibraryID `json:"remoteLibraryId,omitempty"`
	RemoteLibraryName string             `json:"remoteLibraryName,omitempty"`
	Direction         string             `json:"direction"`
	Status            string             `json:"status"`
	LastError         string             `json:"lastError,omitempty"`
	CreatedAt         time.Time          `json:"createdAt"`
	UpdatedAt         time.Time          `json:"updatedAt"`
	RespondedAt       time.Time          `json:"respondedAt,omitempty"`
}

// CreateSyncLibraryRequest inserts or replaces one idempotent sync request.
// Inputs: a fully identified request with a stable request ID.
// Side effects: writes the request to media.db.
func (s *Store) CreateSyncLibraryRequest(ctx context.Context, req SyncLibraryRequest) error {
	if err := validateSyncLibraryRequest(req); err != nil {
		return err
	}
	now := s.nowUnix()
	created := req.CreatedAt.Unix()
	if req.CreatedAt.IsZero() {
		created = now
	}
	updated := req.UpdatedAt.Unix()
	if req.UpdatedAt.IsZero() {
		updated = now
	}
	responded := req.RespondedAt.Unix()
	if req.RespondedAt.IsZero() {
		responded = 0
	}
	_, err := s.mediaDB.ExecContext(ctx, `
		INSERT INTO sync_requests (
			request_id, peer_node_id, source_node_id, source_library_id,
			source_library_name, local_library_id, local_library_name,
			remote_library_id, remote_library_name, direction, status,
			last_error, created_at, updated_at, responded_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (request_id) DO UPDATE SET
			peer_node_id        = excluded.peer_node_id,
			source_node_id      = excluded.source_node_id,
			source_library_id   = excluded.source_library_id,
			source_library_name = excluded.source_library_name,
			local_library_id    = excluded.local_library_id,
			local_library_name  = excluded.local_library_name,
			remote_library_id   = excluded.remote_library_id,
			remote_library_name = excluded.remote_library_name,
			direction           = excluded.direction,
			status              = excluded.status,
			last_error          = excluded.last_error,
			updated_at          = excluded.updated_at,
			responded_at        = excluded.responded_at`,
		req.RequestID,
		string(req.PeerNodeID), string(req.SourceNodeID), string(req.SourceLibraryID),
		req.SourceLibraryName, string(req.LocalLibraryID), req.LocalLibraryName,
		string(req.RemoteLibraryID), req.RemoteLibraryName, req.Direction, req.Status,
		req.LastError, created, updated, responded)
	return err
}

// GetSyncLibraryRequest loads one sync request by its stable request ID.
// Returns: sql.ErrNoRows when the request is unknown.
func (s *Store) GetSyncLibraryRequest(ctx context.Context, requestID string) (SyncLibraryRequest, error) {
	return scanSyncLibraryRequest(s.mediaDB.QueryRowContext(ctx, `
		SELECT request_id, peer_node_id, source_node_id, source_library_id,
		       source_library_name, local_library_id, local_library_name,
		       remote_library_id, remote_library_name, direction, status,
		       last_error, created_at, updated_at, responded_at
		FROM sync_requests WHERE request_id = ?`, strings.TrimSpace(requestID)).Scan)
}

// ListSyncLibraryRequests returns requests ordered newest first.
// Inputs: an optional status filter. An empty status returns all requests.
func (s *Store) ListSyncLibraryRequests(ctx context.Context, status string) ([]SyncLibraryRequest, error) {
	status = strings.ToLower(strings.TrimSpace(status))
	var (
		rows *sql.Rows
		err  error
	)
	const query = `
		SELECT request_id, peer_node_id, source_node_id, source_library_id,
		       source_library_name, local_library_id, local_library_name,
		       remote_library_id, remote_library_name, direction, status,
		       last_error, created_at, updated_at, responded_at
		FROM sync_requests`
	if status == "" {
		rows, err = s.mediaDB.QueryContext(ctx, query+` ORDER BY updated_at DESC, request_id ASC`)
	} else {
		rows, err = s.mediaDB.QueryContext(ctx, query+` WHERE status = ? ORDER BY updated_at DESC, request_id ASC`, status)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []SyncLibraryRequest
	for rows.Next() {
		req, err := scanSyncLibraryRequest(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, req)
	}
	return out, rows.Err()
}

// DeleteSyncLibraryRequestsForPeer removes request records when trust in a
// peer is revoked.
func (s *Store) DeleteSyncLibraryRequestsForPeer(ctx context.Context, peerID identity.NodeID) error {
	_, err := s.mediaDB.ExecContext(ctx, `DELETE FROM sync_requests WHERE peer_node_id = ? OR source_node_id = ?`, string(peerID), string(peerID))
	return err
}

// ResolvePendingSyncRequestsForPair closes any pending incoming or outgoing
// library-link requests for (peerID, localLibID / remoteLibID) with status
// ("accepted" or "cancelled") and clears their last_error so superseded or
// delivery-failed request cards do not linger once the pair is bound or unlinked.
func (s *Store) ResolvePendingSyncRequestsForPair(ctx context.Context, peerID identity.NodeID, localLibID, remoteLibID identity.LibraryID, status string) error {
	if peerID == "" {
		return nil
	}
	if status != SyncRequestStatusAccepted && status != SyncRequestStatusDeclined {
		status = SyncRequestStatusCancelled
	}
	now := s.nowUnix()
	if localLibID != "" && remoteLibID != "" {
		_, err := s.mediaDB.ExecContext(ctx, `
			UPDATE sync_requests
			SET status = ?, last_error = '', updated_at = ?, responded_at = ?
			WHERE status = 'pending'
			  AND peer_node_id = ?
			  AND (local_library_id = ? OR source_library_id = ? OR source_library_id = ?)`,
			status, now, now, string(peerID), string(localLibID), string(localLibID), string(remoteLibID))
		return err
	}
	if localLibID != "" {
		_, err := s.mediaDB.ExecContext(ctx, `
			UPDATE sync_requests
			SET status = ?, last_error = '', updated_at = ?, responded_at = ?
			WHERE status = 'pending'
			  AND peer_node_id = ?
			  AND (local_library_id = ? OR source_library_id = ?)`,
			status, now, now, string(peerID), string(localLibID), string(localLibID))
		return err
	}
	return nil
}

func validateSyncLibraryRequest(req SyncLibraryRequest) error {
	if strings.TrimSpace(req.RequestID) == "" {
		return errors.New("storage: sync request ID is required")
	}
	if !identity.ValidID(string(req.PeerNodeID)) || !identity.ValidID(string(req.SourceNodeID)) {
		return errors.New("storage: invalid sync request node ID")
	}
	if !identity.ValidID(string(req.SourceLibraryID)) {
		return errors.New("storage: invalid sync request source library ID")
	}
	if req.LocalLibraryID != "" && !identity.ValidID(string(req.LocalLibraryID)) {
		return errors.New("storage: invalid sync request local library ID")
	}
	if req.RemoteLibraryID != "" && !identity.ValidID(string(req.RemoteLibraryID)) {
		return errors.New("storage: invalid sync request remote library ID")
	}
	if req.Direction != SyncRequestDirectionIncoming && req.Direction != SyncRequestDirectionOutgoing {
		return fmt.Errorf("storage: invalid sync request direction %q", req.Direction)
	}
	switch req.Status {
	case SyncRequestStatusPending, SyncRequestStatusAccepted, SyncRequestStatusDeclined, SyncRequestStatusCancelled:
	default:
		return fmt.Errorf("storage: invalid sync request status %q", req.Status)
	}
	return nil
}

func scanSyncLibraryRequest(scan func(dest ...any) error) (SyncLibraryRequest, error) {
	var req SyncLibraryRequest
	var created, updated, responded int64
	if err := scan(
		&req.RequestID, &req.PeerNodeID, &req.SourceNodeID, &req.SourceLibraryID,
		&req.SourceLibraryName, &req.LocalLibraryID, &req.LocalLibraryName,
		&req.RemoteLibraryID, &req.RemoteLibraryName, &req.Direction, &req.Status,
		&req.LastError, &created, &updated, &responded,
	); err != nil {
		return SyncLibraryRequest{}, err
	}
	req.CreatedAt = time.Unix(created, 0).UTC()
	req.UpdatedAt = time.Unix(updated, 0).UTC()
	if responded > 0 {
		req.RespondedAt = time.Unix(responded, 0).UTC()
	}
	return req, nil
}
