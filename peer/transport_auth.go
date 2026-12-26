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
		if r.URL.Path == "/peer/v1/unpair" {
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
			r = r.WithContext(context.WithValue(r.Context(), unpairSessionKey{}, session))
		}
		_ = s.store.TouchPeerSeen(r.Context(), peerRec.NodeID, "")
		if hdr := r.Header.Get(HeaderDisplayName()); hdr != "" {
			if clean, ok := DecodeDisplayNameHeader(hdr); ok {
				s.applyCallerDisplayName(r.Context(), &peerRec, clean)
			}
		}
		if mgHdr := r.Header.Get(HeaderMyGoNodeID()); mgHdr != "" {
			if norm := DecodeMyGoNodeIDHeader(mgHdr); norm != "" {
				s.applyCallerMyGoNodeID(r.Context(), &peerRec, norm)
			}
		}
		setDisplayNameHeader(w.Header(), s.DisplayName())
		setMyGoNodeIDHeader(w.Header(), s.MyGoNodeID())
		ctx := context.WithValue(r.Context(), peerCtxKey{}, peerRec)
		next(w, r.WithContext(ctx))
	}
}

func (s *Server) applyCallerMyGoNodeID(ctx context.Context, peerRec *storage.PairedPeer, norm string) {
	if peerRec == nil || norm == "" || norm == peerRec.MyGoNodeID {
		return
	}
	changed, err := s.store.UpdatePeerMyGoNodeID(ctx, peerRec.NodeID, norm)
	if err != nil || !changed {
		return
	}
	peerRec.MyGoNodeID = norm
	s.mu.Lock()
	cb := s.onPeerUpdated
	s.mu.Unlock()
	if cb != nil {
		cb()
	}
}

func (s *Server) applyCallerDisplayName(ctx context.Context, peerRec *storage.PairedPeer, clean string) {
	if peerRec == nil || clean == "" || clean == peerRec.DisplayName {
		return
	}
	if err := s.store.UpdatePeerDisplayName(ctx, peerRec.NodeID, clean); err != nil {
		return
	}
	peerRec.DisplayName = clean
	s.mu.Lock()
	cb := s.onPeerUpdated
	s.mu.Unlock()
	if cb != nil {
		cb()
	}
}
