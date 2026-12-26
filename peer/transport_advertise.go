package peer

import (
	"errors"
	"net"
	"slices"
	"strings"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/YuanZhe-99/MyGo-Network/bridge"
	"github.com/YuanZhe-99/MyGo-Network/netaddr"
)

// SetAdvertiseAddrs configures optional explicit host:port addresses (such as
// Tailscale, EasyTier, or DDNS endpoints) to include first as host-shared
// manual endpoints (Tier 2 on peers) in pairing invites and sync handshakes.
func (s *Server) SetAdvertiseAddrs(addrs []string) {
	norm := storage.MergePeerAddresses(addrs)
	s.mu.Lock()
	if !slices.Equal(s.advertiseAddrs, norm) {
		s.invalidateInviteLocked()
		s.advertiseAddrs = norm
	}
	s.mu.Unlock()
}

// AdvertisedEndpoints returns all client-connectable endpoints for this server:
// host-configured manual advertise addresses first (Manual == true, Tier 2 on
// peers), followed by filtered auto-detected LAN, verified mDNS (.local),
// Tailscale, EasyTier, bridge overlay, standalone no_tun EasyTier, mesh, and
// WAN endpoints when bound to 0.0.0.0 or ::, or the explicit bind address (such
// as 127.0.0.1 in tests) when bound specifically.
func (s *Server) AdvertisedEndpoints() []AdvertisedEndpoint {
	s.mu.Lock()
	custom := append([]string(nil), s.advertiseAddrs...)
	ln := s.ln
	bridgeFn := s.bridgeStatusFn
	extraFn := s.extraEndpointsFn
	s.mu.Unlock()
	if ln == nil {
		return nil
	}
	seen := map[[2]string]bool{}
	out := make([]AdvertisedEndpoint, 0, len(custom)+4)
	add := func(ep AdvertisedEndpoint) {
		norm := storage.NormalizePeerAddress(ep.Addr)
		if norm == "" {
			return
		}
		key := [2]string{ep.NetworkID, strings.ToLower(norm)}
		if seen[key] {
			return
		}
		seen[key] = true
		ep.Addr = norm
		ep.Kind = storage.NormalizeEndpointKind(ep.Kind, norm)
		out = append(out, ep)
	}
	for _, a := range custom {
		add(AdvertisedEndpoint{
			Addr:   a,
			Kind:   storage.InferEndpointKind(a),
			Manual: true,
		})
	}
	addr := ln.Addr().String()
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		add(AdvertisedEndpoint{Addr: addr, Kind: storage.InferEndpointKind(addr)})
		return out
	}
	var hubStatus *bridge.Status
	if bridgeFn != nil {
		hubStatus = bridgeFn()
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		for _, ep := range detectAdvertiseEndpointsWithBridge(port, hubStatus) {
			add(ep)
		}
		if extraFn != nil {
			for _, ep := range extraFn(port) {
				add(ep)
			}
		}
		if len(out) == 0 {
			add(AdvertisedEndpoint{
				Addr: net.JoinHostPort("127.0.0.1", port),
				Kind: storage.EndpointKindLAN,
			})
		}
		return out
	}
	add(AdvertisedEndpoint{Addr: addr, Kind: storage.InferEndpointKind(addr)})
	if hubStatus != nil {
		for _, ep := range fromNetAddrAdvertised(netaddr.MergeBridgeStatus(nil, port, hubStatus)) {
			add(ep)
		}
	}
	if extraFn != nil {
		for _, ep := range extraFn(port) {
			add(ep)
		}
	}
	return out
}

// AdvertisedAddrs returns all client-connectable host:port addresses for this
// server in advertisement priority order.
func (s *Server) AdvertisedAddrs() []string {
	eps := s.AdvertisedEndpoints()
	if len(eps) == 0 {
		return nil
	}
	out := make([]string, 0, len(eps))
	for _, ep := range eps {
		out = append(out, ep.Addr)
	}
	return out
}

// AdvertisedAddr returns the primary client-connectable host:port for this server.
func (s *Server) AdvertisedAddr() string {
	addrs := s.AdvertisedAddrs()
	if len(addrs) == 0 {
		return ""
	}
	return addrs[0]
}

// IssuePairingInvite generates a single-use 6-digit code and QR URI embedding
// prioritized advertised addresses within the QR byte budget alongside the full
// AdvertisedEndpoints list and this node's unified 4x4 MyGo NodeID.
func (s *Server) IssuePairingInvite(ttl time.Duration) (PairingInvite, error) {
	s.mu.Lock()
	generation := s.inviteGeneration
	s.mu.Unlock()
	eps := s.AdvertisedEndpoints()
	if len(eps) == 0 {
		return PairingInvite{}, errors.New("peer: remote access must be enabled before creating a pairing code")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if generation != s.inviteGeneration || s.ln == nil {
		return PairingInvite{}, errors.New("peer: pairing address changed")
	}
	return s.pairing.issue(s.id.NodeID, s.mygoNodeID, eps, s.id.CertSHA256, ttl)
}
