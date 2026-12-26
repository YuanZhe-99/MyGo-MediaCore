package peer

import (
	"context"
	"database/sql"
	"errors"
	"net"
	"net/http"
	"strings"

	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

func isLoopbackRemoteAddr(remoteAddr string) bool {
	host, _, err := net.SplitHostPort(strings.TrimSpace(remoteAddr))
	if err != nil {
		host = strings.TrimSpace(remoteAddr)
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
		return true
	}
	return false
}

// peerSessionKey carries the pairing that admitted an incoming mutation.
type peerSessionKey struct{}

// requirePeer admits a pinned caller and binds delayed mutations to this pairing.
func (s *Server) requirePeer(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
			http.Error(w, "client certificate required", http.StatusForbidden)
			return
		}
		fp := CertFingerprintHex(r.TLS.PeerCertificates[0].Raw)
		// A reverse request can arrive after the other side commits but before
		// this side has received the pairing response. Never grant early access.
		pending := s.pairPending(fp)
		peerRec, err := s.store.GetPairedPeerByCert(r.Context(), fp)
		if err != nil {
			if !errors.Is(err, sql.ErrNoRows) || r.Context().Err() != nil || pending || s.pairPending(fp) {
				w.Header().Set("Retry-After", "1")
				http.Error(w, "peer lookup unavailable", http.StatusServiceUnavailable)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"error":"peer_revoked","confirmed":true,"message":"untrusted or revoked peer"}`))
			return
		}
		name, _ := DecodeDisplayNameHeader(r.Header.Get(HeaderDisplayName()))
		device := DecodeMyGoNodeIDHeader(r.Header.Get(HeaderMyGoNodeID()))
		metadataChanged := name != "" && name != peerRec.DisplayName || device != "" && device != peerRec.MyGoNodeID
		if metadataChanged || r.URL.Path == "/peer/v1/unpair" || r.URL.Path == "/peer/v1/device/endpoints" || r.URL.Path == "/peer/v1/device/name" {
			current, session, err := s.store.BeginPeerSession(r.Context(), peerRec.NodeID)
			if err != nil {
				http.Error(w, "peer lookup unavailable", http.StatusServiceUnavailable)
				return
			}
			defer session.Close()
			if current.CertSHA256 != fp || current.GrantedPermVersion != peerRec.GrantedPermVersion || !current.PairedAt.Equal(peerRec.PairedAt) {
				http.Error(w, "peer session changed", http.StatusConflict)
				return
			}
			r = r.WithContext(context.WithValue(r.Context(), peerSessionKey{}, session))
		}
		var changed bool
		touch := func() error {
			_ = s.store.TouchPeerSeen(r.Context(), peerRec.NodeID, "")
			changed = s.applyCallerMetadata(r.Context(), &peerRec, name, device)
			return nil
		}
		if session, ok := r.Context().Value(peerSessionKey{}).(*storage.PeerSession); ok {
			if err := session.Apply(r.Context(), touch); err != nil {
				http.Error(w, "peer session unavailable", http.StatusServiceUnavailable)
				return
			}
		} else {
			_ = touch()
		}
		if changed {
			s.notifyPeerUpdated()
		}
		setDisplayNameHeader(w.Header(), s.DisplayName())
		setMyGoNodeIDHeader(w.Header(), s.MyGoNodeID())
		ctx := context.WithValue(r.Context(), peerCtxKey{}, peerRec)
		next(w, r.WithContext(ctx))
	}
}

// applyCallerMetadata refreshes authenticated hints without invoking callbacks under a session lock.
func (s *Server) applyCallerMetadata(ctx context.Context, rec *storage.PairedPeer, name, device string) bool {
	changed := false
	if name != "" && name != rec.DisplayName && s.store.UpdatePeerDisplayName(ctx, rec.NodeID, name) == nil {
		rec.DisplayName = name
		changed = true
	}
	if device != "" && device != rec.MyGoNodeID {
		if updated, err := s.store.UpdatePeerMyGoNodeID(ctx, rec.NodeID, device); err == nil && updated {
			rec.MyGoNodeID = device
			changed = true
		}
	}
	return changed
}

// notifyPeerUpdated delivers a committed change outside the server and pairing locks.
func (s *Server) notifyPeerUpdated() {
	s.mu.Lock()
	cb := s.onPeerUpdated
	s.mu.Unlock()
	if cb != nil {
		cb()
	}
}
