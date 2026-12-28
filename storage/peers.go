package storage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/safefs"
	"github.com/YuanZhe-99/MyGo-Network/netaddr"
)

// Peer device kinds and per-library sync modes.
const (
	DeviceKindDesktop = "desktop"
	DeviceKindMobile  = "mobile"

	SyncModeOff    = "off"
	SyncModeStream = "stream"
	SyncModeSync   = "sync"

	// DefaultPeerPort is appended when a peer address omits an explicit port.
	DefaultPeerPort = "42891"

	// Endpoint network kinds used for address classification and UI badges.
	EndpointKindManual    = "manual"
	EndpointKindLAN       = "lan"
	EndpointKindMDNS      = "mdns"
	EndpointKindTailscale = "tailscale"
	EndpointKindEasyTier  = "easytier"
	EndpointKindMesh      = "mesh"
	EndpointKindWAN       = "wan"

	// Endpoint provenance sources distinguishing Tier 1 (local_manual),
	// Tier 2 (peer_manual), and Tier 3 (bridge / lan_discovery / local_ptr / peer_auto).
	EndpointSourceLocalManual  = "local_manual"
	EndpointSourcePeerManual   = "peer_manual"
	EndpointSourceBridge       = "bridge"
	EndpointSourcePeerAuto     = "peer_auto"
	EndpointSourceLANDiscovery = "lan_discovery"
	EndpointSourceLocalPTR     = "local_ptr"

	maxPeerAddresses = 16
)

// PeerEndpoint represents one normalized remote peer endpoint learned from the
// peer's own advertised list (Tier 2 peer_manual or Tier 3 peer_auto), LAN
// discovery, or receiver-side MagicDNS PTR enrichment, along with its last
// verified reachability and round-trip latency.
type PeerEndpoint struct {
	NetworkID      string `json:"networkId,omitempty"`
	Addr           string `json:"addr"`
	Kind           string `json:"kind,omitempty"`
	Source         string `json:"source,omitempty"`
	Reachable      bool   `json:"reachable,omitempty"`
	RTTMs          int    `json:"rttMs,omitempty"`
	LastVerifiedAt int64  `json:"lastVerifiedAt,omitempty"`
}

// IsFakeIP reports whether ip falls within RFC 2544 benchmark space
// (198.18.0.0/15), commonly allocated to local proxy TUN adapters and Fake-IP
// DNS pools (Clash, Mihomo, Surge, Sing-box).
func IsFakeIP(ip net.IP) bool {
	return netaddr.IsFakeIP(ip)
}

// IsCGNATIP reports whether ip falls within RFC 6598 shared address space
// (100.64.0.0/10), used by Tailscale and other overlay mesh networks.
func IsCGNATIP(ip net.IP) bool {
	return netaddr.IsCGNATIP(ip)
}

// IsMagicDNSServiceIP reports whether ip is a device-local overlay DNS service
// address (Tailscale 100.100.100.100 or EasyTier 100.100.100.101).
func IsMagicDNSServiceIP(ip net.IP) bool {
	return netaddr.IsMagicDNSServiceIP(ip)
}

// IsInvalidProxyOrReservedIP reports whether ip is non-routable, proxy
// Fake-IP/TUN, an EasyTier MyGo Fusion/DNS sentinel (100.100.100.1,
// 100.100.100.2, 100.100.100.53, 100.100.100.100, 100.100.100.101,
// fd4d:7947:6f00::/48, 169.254.53.53, 127.0.0.153), link-local, documentation,
// or reserved space that must never be auto-advertised or stored as an
// automatic peer IP.
// Notes: Loopback (127.0.0.1, ::1) is checked separately via ip.IsLoopback()
// (while 127.0.0.153 is rejected as an internal DNS sentinel).
func IsInvalidProxyOrReservedIP(ip net.IP) bool {
	return netaddr.IsInvalidProxyOrReservedIP(ip)
}

// IsBareOverlayZone reports whether host is a bare DNS zone suffix (such as
// "et.net", "ts.net", "mygo.internal", "local", or a 3-label "<tailnet>.ts.net"
// suffix) rather than a connectable host FQDN.
func IsBareOverlayZone(host string) bool {
	return netaddr.IsBareOverlayZone(host)
}

// IsPeerHostname reports whether addr's host portion is a DNS/mDNS hostname
// rather than a raw IP literal.
func IsPeerHostname(addr string) bool {
	norm := NormalizePeerAddress(addr)
	if norm == "" {
		return false
	}
	host, _, err := net.SplitHostPort(norm)
	if err != nil || host == "" {
		return false
	}
	return net.ParseIP(host) == nil
}

// IsLoopbackPeerAddress reports whether addr targets localhost or a loopback IP.
func IsLoopbackPeerAddress(addr string) bool {
	norm := NormalizePeerAddress(addr)
	if norm == "" {
		return false
	}
	host, _, err := net.SplitHostPort(norm)
	if err != nil || host == "" {
		return false
	}
	lh := strings.ToLower(strings.TrimSuffix(host, "."))
	if lh == "localhost" || strings.HasSuffix(lh, ".localhost") {
		return true
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
		return true
	}
	return false
}

// IsInvalidProxyOrReservedAddress reports whether addr is a literal IP in a
// proxy Fake-IP, EasyTier MyGo Fusion sentinel, link-local, or reserved range,
// or a bare overlay DNS zone suffix rather than a connectable host FQDN.
func IsInvalidProxyOrReservedAddress(addr string) bool {
	norm := NormalizePeerAddress(addr)
	if norm == "" {
		return true
	}
	host, _, err := net.SplitHostPort(norm)
	if err != nil || host == "" {
		return true
	}
	if ip := net.ParseIP(host); ip != nil {
		return IsInvalidProxyOrReservedIP(ip)
	}
	return IsBareOverlayZone(host)
}

// InferEndpointKind classifies a normalized peer address into one of the
// EndpointKind* values based on its hostname suffix or IP range.
func InferEndpointKind(addr string) string {
	norm := NormalizePeerAddress(addr)
	if norm == "" {
		return EndpointKindManual
	}
	host, _, err := net.SplitHostPort(norm)
	if err != nil || host == "" {
		return EndpointKindManual
	}
	lh := strings.ToLower(strings.TrimSuffix(host, "."))
	switch {
	case strings.HasSuffix(lh, ".local"):
		return EndpointKindMDNS
	case strings.HasSuffix(lh, ".ts.net"):
		return EndpointKindTailscale
	case strings.HasSuffix(lh, ".et.net"), strings.HasSuffix(lh, ".mygo.internal"):
		return EndpointKindEasyTier
	}
	if ip := net.ParseIP(host); ip != nil {
		switch {
		case IsCGNATIP(ip):
			return EndpointKindMesh
		case ip.IsPrivate() || ip.IsLoopback():
			return EndpointKindLAN
		default:
			return EndpointKindWAN
		}
	}
	return EndpointKindManual
}

// NormalizeEndpointKind validates kind or falls back to InferEndpointKind(addr).
func NormalizeEndpointKind(kind, addr string) string {
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case EndpointKindManual:
		return EndpointKindManual
	case EndpointKindLAN:
		return EndpointKindLAN
	case EndpointKindMDNS:
		return EndpointKindMDNS
	case EndpointKindTailscale:
		return EndpointKindTailscale
	case EndpointKindEasyTier:
		return EndpointKindEasyTier
	case EndpointKindMesh:
		return EndpointKindMesh
	case EndpointKindWAN:
		return EndpointKindWAN
	default:
		return InferEndpointKind(addr)
	}
}

// NormalizeEndpointSource validates source or defaults to EndpointSourcePeerAuto.
func NormalizeEndpointSource(source string) string {
	switch strings.ToLower(strings.TrimSpace(source)) {
	case EndpointSourceLocalManual:
		return EndpointSourceLocalManual
	case EndpointSourcePeerManual:
		return EndpointSourcePeerManual
	case EndpointSourceBridge:
		return EndpointSourceBridge
	case EndpointSourcePeerAuto:
		return EndpointSourcePeerAuto
	case EndpointSourceLANDiscovery:
		return EndpointSourceLANDiscovery
	case EndpointSourceLocalPTR:
		return EndpointSourceLocalPTR
	default:
		return EndpointSourcePeerAuto
	}
}

func endpointKindRank(kind string) int {
	switch kind {
	case EndpointKindManual:
		return 0
	case EndpointKindLAN:
		return 1
	case EndpointKindMDNS:
		return 2
	case EndpointKindTailscale:
		return 3
	case EndpointKindEasyTier:
		return 4
	case EndpointKindMesh:
		return 5
	case EndpointKindWAN:
		return 6
	default:
		return 7
	}
}

func endpointSourceRank(source string) int {
	switch source {
	case EndpointSourceLocalManual:
		return 0
	case EndpointSourcePeerManual:
		return 1
	case EndpointSourceBridge:
		return 2
	case EndpointSourceLANDiscovery:
		return 3
	case EndpointSourceLocalPTR:
		return 4
	case EndpointSourcePeerAuto:
		return 5
	default:
		return 6
	}
}

// lockAddresses serializes local read-modify-write operations after any pairing lock.
func (s *Store) lockAddresses(id identity.NodeID) func() {
	hash := sha256.Sum256([]byte(id))
	mu := &s.addressLocks[int(hash[0])%len(s.addressLocks)]
	mu.Lock()
	return mu.Unlock
}

// endpointPath identifies the path on which a probe was actually made.
type endpointPath struct{ network, addr string }

// pathKey isolates overlapping address spaces without folding opaque network IDs.
func (ep PeerEndpoint) pathKey() endpointPath {
	return endpointPath{strings.TrimSpace(ep.NetworkID), strings.ToLower(ep.Addr)}
}

// selectPrimary keeps only references to live candidates, including the empty set.
func selectPrimary(preferred string, ranked []string) string {
	for _, a := range ranked {
		if strings.EqualFold(a, preferred) {
			return a
		}
	}
	if len(ranked) > 0 {
		return ranked[0]
	}
	return ""
}

// NormalizePeerEndpoints limits distinct paths and retains every source of each selected path.
func NormalizePeerEndpoints(in []PeerEndpoint) []PeerEndpoint {
	type sourceKey struct {
		path   endpointPath
		source string
	}
	byKey := map[sourceKey]int{}
	paths := make(map[endpointPath]bool)
	out := make([]PeerEndpoint, 0, len(in))
	for _, ep := range in {
		norm := NormalizePeerAddress(ep.Addr)
		if norm == "" || IsInvalidProxyOrReservedAddress(norm) {
			continue
		}
		ep.Addr = norm
		ep.NetworkID = strings.TrimSpace(ep.NetworkID)
		ep.Source = NormalizeEndpointSource(ep.Source)
		ep.Kind = NormalizeEndpointKind(ep.Kind, norm)
		if ep.RTTMs < 0 {
			ep.RTTMs = 0
		}
		key := sourceKey{ep.pathKey(), ep.Source}
		if idx, exists := byKey[key]; exists {
			prev := out[idx]
			if ep.LastVerifiedAt > prev.LastVerifiedAt {
				prev.Reachable = ep.Reachable
				prev.RTTMs = ep.RTTMs
				prev.LastVerifiedAt = ep.LastVerifiedAt
			}
			if (prev.Kind == EndpointKindLAN || prev.Kind == EndpointKindMesh) &&
				(ep.Kind == EndpointKindTailscale || ep.Kind == EndpointKindEasyTier) {
				prev.Kind = ep.Kind
			}
			out[idx] = prev
			continue
		}
		byKey[key] = len(out)
		paths[key.path] = true
		out = append(out, ep)
	}
	if len(paths) > maxPeerAddresses {
		sort.SliceStable(out, func(i, j int) bool {
			a, b := out[i], out[j]
			ra, rb := endpointSourceRank(a.Source), endpointSourceRank(b.Source)
			if ra != rb && min(ra, rb) < 2 {
				return ra < rb
			}
			if a.Reachable != b.Reachable {
				return a.Reachable
			}
			if !a.Reachable && (a.LastVerifiedAt == 0) != (b.LastVerifiedAt == 0) {
				return a.LastVerifiedAt == 0
			}
			if a.LastVerifiedAt != b.LastVerifiedAt {
				return a.LastVerifiedAt > b.LastVerifiedAt
			}
			if ra != rb {
				return ra < rb
			}
			if a.NetworkID != b.NetworkID {
				return a.NetworkID < b.NetworkID
			}
			return a.Addr < b.Addr
		})
		// Keep all owners of a selected path. Reserve manual choices first, then
		// one path per network before filling the remaining slots by quality.
		clear(paths)
		seenNetwork := make(map[string]bool)
		for _, ep := range out {
			if endpointSourceRank(ep.Source) <= 1 || !seenNetwork[ep.NetworkID] {
				paths[ep.pathKey()] = true
				seenNetwork[ep.NetworkID] = true
				if len(paths) == maxPeerAddresses {
					break
				}
			}
		}
		kept := out[:0]
		for _, ep := range out {
			path := ep.pathKey()
			if len(paths) < maxPeerAddresses || paths[path] {
				paths[path] = true
				kept = append(kept, ep)
			}
		}
		out = kept
	}
	return out
}

// decodePeerSources rejects unreadable source lists before a read-modify-write operation.
func decodePeerSources(manualJSON, remoteJSON string) ([]string, []PeerEndpoint, error) {
	var manual []string
	var remote []PeerEndpoint
	if err := json.Unmarshal([]byte(manualJSON), &manual); err != nil {
		return nil, nil, errors.New("storage: invalid manual address list")
	}
	if err := json.Unmarshal([]byte(remoteJSON), &remote); err != nil {
		return nil, nil, errors.New("storage: invalid remote endpoint list")
	}
	return MergePeerAddresses(manual), NormalizePeerEndpoints(remote), nil
}

func encodePeerEndpointsJSON(eps []PeerEndpoint) string {
	norm := NormalizePeerEndpoints(eps)
	if len(norm) == 0 {
		return "[]"
	}
	b, err := json.Marshal(norm)
	if err != nil {
		return "[]"
	}
	return string(b)
}

// NormalizePeerAddress cleans one peer endpoint string into a normalized
// host:port (or [ipv6]:port), stripping optional http(s):// scheme and trailing
// path, rejecting wildcard bind addresses (0.0.0.0 / ::) and whitespace/control
// characters, and appending DefaultPeerPort when no port is given.
func NormalizePeerAddress(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	ls := strings.ToLower(s)
	if strings.HasPrefix(ls, "https://") {
		s = s[8:]
	} else if strings.HasPrefix(ls, "http://") {
		s = s[7:]
	} else if strings.HasPrefix(ls, "tcp://") {
		s = s[6:]
	}
	if slash := strings.IndexByte(s, '/'); slash >= 0 {
		s = s[:slash]
	}
	s = strings.TrimSpace(s)
	if s == "" || len(s) > 255 {
		return ""
	}
	for _, r := range s {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return ""
		}
	}
	var host, port string
	if h, p, err := net.SplitHostPort(s); err == nil {
		host, port = strings.TrimSpace(h), strings.TrimSpace(p)
	} else {
		trimmed := strings.TrimSuffix(strings.TrimPrefix(s, "["), "]")
		if strings.Contains(trimmed, ":") && net.ParseIP(trimmed) == nil {
			return ""
		}
		host, port = trimmed, DefaultPeerPort
	}
	if host == "" || host == "*" || host == "0.0.0.0" || host == "::" {
		return ""
	}
	pn, err := strconv.Atoi(port)
	if err != nil || pn < 1 || pn > 65535 {
		return ""
	}
	return net.JoinHostPort(host, strconv.Itoa(pn))
}

// ParsePeerAddresses splits raw on commas (ASCII/full-width), semicolons, or
// newlines, returning normalized, deduplicated peer addresses in order.
func ParsePeerAddresses(raw string) []string {
	parts := strings.FieldsFunc(raw, func(r rune) bool {
		return r == ',' || r == '，' || r == ';' || r == '；' || r == '\n' || r == '\r'
	})
	return MergePeerAddresses(parts)
}

// MergePeerAddresses normalizes and deduplicates peer addresses across groups
// (case-insensitively), preserving first-seen order up to maxPeerAddresses.
func MergePeerAddresses(groups ...[]string) []string {
	seen := map[string]bool{}
	var out []string
	for _, g := range groups {
		for _, raw := range g {
			norm := NormalizePeerAddress(raw)
			if norm == "" {
				continue
			}
			key := strings.ToLower(norm)
			if seen[key] {
				continue
			}
			seen[key] = true
			out = append(out, norm)
			if len(out) >= maxPeerAddresses {
				return out
			}
		}
	}
	return out
}

func decodePeerAddressesJSON(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	var list []string
	if err := json.Unmarshal([]byte(raw), &list); err != nil {
		return nil
	}
	return MergePeerAddresses(list)
}

func encodePeerAddressesJSON(addrs []string) string {
	norm := MergePeerAddresses(addrs)
	if len(norm) == 0 {
		return "[]"
	}
	b, err := json.Marshal(norm)
	if err != nil {
		return "[]"
	}
	return string(b)
}

// PairedPeer represents one mutually trusted PC or mobile node authenticated
// via its pinned Ed25519 TLS 1.3 certificate SHA-256 fingerprint.
// Notes: no secret key or plaintext bearer token is stored here.
// ManualAddresses holds Tier 1 user-configured endpoints for reaching this peer
// from this device; RemoteEndpoints holds Tier 2 (peer-shared manual) and
// Tier 3 (auto-discovered/synced) endpoints.
type PairedPeer struct {
	NodeID             identity.NodeID `json:"nodeId"`
	MyGoNodeID         string          `json:"mygoNodeId,omitempty"`
	DisplayName        string          `json:"displayName"`
	Address            string          `json:"address"`
	Addresses          []string        `json:"addresses,omitempty"`
	ManualAddresses    []string        `json:"manualAddresses,omitempty"`
	RemoteEndpoints    []PeerEndpoint  `json:"remoteEndpoints,omitempty"`
	CertSHA256         string          `json:"certSha256"`
	Platform           string          `json:"platform"`
	DeviceKind         string          `json:"deviceKind"`
	CanSyncUserdata    bool            `json:"canSyncUserdata"`
	UserID             string          `json:"userId"`
	GrantedPermVersion int64           `json:"grantedPermVersion"`
	LastRTTMs          int             `json:"lastRttMs"`
	PairedAt           time.Time       `json:"pairedAt"`
	LastSeenAt         time.Time       `json:"lastSeenAt,omitempty"`
	Online             bool            `json:"online"`
	LastSeq            int64           `json:"lastSeq"`
	SyncedWorks        int             `json:"syncedWorks"`
}

// MyGoNodeIDFormatted returns the peer's unified 64-bit MyGo NodeID formatted
// as four space-separated 4-hex blocks ("xxxx xxxx xxxx xxxx"), or "" if unknown.
func (p PairedPeer) MyGoNodeIDFormatted() string {
	return identity.FormatMyGoNodeID(p.MyGoNodeID)
}

// EndpointTier returns the priority tier for addr on this peer:
// 1 = local manual override (ManualAddresses),
// 2 = peer-shared manual address (RemoteEndpoints with Source == peer_manual),
// 3 = auto-discovered/synced address.
func (p PairedPeer) EndpointTier(addr string) int {
	norm := NormalizePeerAddress(addr)
	if norm == "" {
		return 3
	}
	for _, m := range p.ManualAddresses {
		if strings.EqualFold(NormalizePeerAddress(m), norm) {
			return 1
		}
	}
	for _, ep := range p.RemoteEndpoints {
		if strings.EqualFold(NormalizePeerAddress(ep.Addr), norm) {
			if NormalizeEndpointSource(ep.Source) == EndpointSourcePeerManual {
				return 2
			}
		}
	}
	return 3
}

// EndpointInfo resolves the highest-priority tier, network kind, and provenance
// source for addr on this peer (useful for UI badges and diagnostics).
func (p PairedPeer) EndpointInfo(addr string) (tier int, kind string, source string) {
	norm := NormalizePeerAddress(addr)
	if norm == "" {
		return 3, EndpointKindManual, EndpointSourcePeerAuto
	}
	for _, m := range p.ManualAddresses {
		if strings.EqualFold(NormalizePeerAddress(m), norm) {
			return 1, InferEndpointKind(norm), EndpointSourceLocalManual
		}
	}
	for _, ep := range p.RemoteEndpoints {
		if strings.EqualFold(NormalizePeerAddress(ep.Addr), norm) {
			src := NormalizeEndpointSource(ep.Source)
			k := NormalizeEndpointKind(ep.Kind, norm)
			if src == EndpointSourcePeerManual {
				return 2, k, src
			}
			return 3, k, src
		}
	}
	return 3, InferEndpointKind(norm), EndpointSourcePeerAuto
}

// RankedEffectiveAddresses returns all valid candidate addresses ordered
// strictly by priority tier:
// Tier 1 (local manual) > Tier 2 (peer-shared manual) > Tier 3 (auto endpoints,
// sorted by verified reachability, lower RTT, and LAN-before-mesh preference).
func (p PairedPeer) RankedEffectiveAddresses() []string {
	if len(p.ManualAddresses) == 0 && len(p.RemoteEndpoints) == 0 {
		return MergePeerAddresses([]string{p.Address}, p.Addresses)
	}
	t1 := MergePeerAddresses(p.ManualAddresses)
	var t2, t3 []PeerEndpoint
	for _, ep := range NormalizePeerEndpoints(p.RemoteEndpoints) {
		if ep.Source == EndpointSourcePeerManual {
			t2 = append(t2, ep)
		} else {
			t3 = append(t3, ep)
		}
	}
	sortPeerTier := func(list []PeerEndpoint) {
		sort.SliceStable(list, func(i, j int) bool {
			a, b := list[i], list[j]
			// Verified reachable first, unprobed second, verified unreachable last.
			score := func(e PeerEndpoint) int {
				if e.Reachable {
					return 0
				}
				if e.LastVerifiedAt == 0 {
					return 1
				}
				return 2
			}
			sa, sb := score(a), score(b)
			if sa != sb {
				return sa < sb
			}
			if a.Reachable && b.Reachable && a.RTTMs != b.RTTMs {
				if a.RTTMs > 0 && b.RTTMs > 0 {
					return a.RTTMs < b.RTTMs
				}
			}
			ra, rb := endpointKindRank(a.Kind), endpointKindRank(b.Kind)
			if ra != rb {
				return ra < rb
			}
			return strings.ToLower(a.Addr) < strings.ToLower(b.Addr)
		})
	}
	sortPeerTier(t2)
	sortPeerTier(t3)

	t2Addrs := make([]string, 0, len(t2))
	for _, ep := range t2 {
		t2Addrs = append(t2Addrs, ep.Addr)
	}
	t3Addrs := make([]string, 0, len(t3))
	for _, ep := range t3 {
		t3Addrs = append(t3Addrs, ep.Addr)
	}
	return MergePeerAddresses(t1, t2Addrs, t3Addrs)
}

// EffectiveAddresses returns candidate endpoints for dialing and failover.
// When the peer is currently online on a verified Address, that Address leads
// so sequential RPC callers avoid stalling on unreachable higher-tier entries
// between probes; parallel probes (PingPeerInfo) still evaluate all tiers and
// strictly enforce Tier 1 > Tier 2 > Tier 3 when selecting the winner.
func (p PairedPeer) EffectiveAddresses() []string {
	ranked := p.RankedEffectiveAddresses()
	if len(ranked) <= 1 || !p.Online {
		return ranked
	}
	active := NormalizePeerAddress(p.Address)
	if active == "" {
		return ranked
	}
	for i, a := range ranked {
		if strings.EqualFold(a, active) {
			if i == 0 {
				return ranked
			}
			out := make([]string, 0, len(ranked))
			out = append(out, a)
			out = append(out, ranked[:i]...)
			out = append(out, ranked[i+1:]...)
			return out
		}
	}
	return ranked
}

// PeerLibraryPermission specifies per-library, per-operation authorization
// granted to one paired peer node.
type PeerLibraryPermission struct {
	CanDownload     bool               `json:"canDownload"`
	NodeID          identity.NodeID    `json:"nodeId"`
	LibraryID       identity.LibraryID `json:"libraryId"`
	CanBrowse       bool               `json:"canBrowse"`
	CanPlay         bool               `json:"canPlay"`
	CanEdit         bool               `json:"canEdit"`
	CanBackup       bool               `json:"canBackup"`
	CanAV1          bool               `json:"canAv1"`
	CanFiles        bool               `json:"canFiles"`
	SyncMode        string             `json:"syncMode"`
	RemoteLibraryID identity.LibraryID `json:"remoteLibraryId,omitempty"`
	SyncGroupID     string             `json:"syncGroupId,omitempty"`
	CanSync         bool               `json:"canSync"`
	UpdatedAt       time.Time          `json:"updatedAt,omitempty"`
}

func inferDeviceKind(deviceKind, platform string) string {
	switch strings.ToLower(strings.TrimSpace(deviceKind)) {
	case DeviceKindMobile:
		return DeviceKindMobile
	case DeviceKindDesktop:
		return DeviceKindDesktop
	}
	lp := strings.ToLower(strings.TrimSpace(platform))
	if strings.HasPrefix(lp, "android") || strings.HasPrefix(lp, "ios") {
		return DeviceKindMobile
	}
	return DeviceKindDesktop
}

const pairedPeerCols = `node_id, mygo_node_id, display_name, address, addresses_json, manual_addresses_json, remote_endpoints_json, cert_sha256, platform, device_kind, can_sync_userdata, user_id, granted_perm_version, last_rtt_ms, paired_at, last_seen_at`

func scanPairedPeer(scan func(dest ...any) error) (PairedPeer, error) {
	var p PairedPeer
	var addrsJSON, manualJSON, remoteJSON string
	var canUD int
	var pairedAt, lastSeen int64
	if err := scan(
		&p.NodeID, &p.MyGoNodeID, &p.DisplayName, &p.Address, &addrsJSON, &manualJSON, &remoteJSON, &p.CertSHA256, &p.Platform, &p.DeviceKind, &canUD, &p.UserID, &p.GrantedPermVersion, &p.LastRTTMs, &pairedAt, &lastSeen,
	); err != nil {
		return PairedPeer{}, err
	}
	p.MyGoNodeID = identity.NormalizeMyGoNodeID(p.MyGoNodeID)
	manual, remote, err := decodePeerSources(manualJSON, remoteJSON)
	if err != nil {
		return PairedPeer{}, err
	}
	p.ManualAddresses = sanitizeSavedManualAddresses(manual)
	p.RemoteEndpoints = remote
	p.Addresses = (PairedPeer{ManualAddresses: p.ManualAddresses, RemoteEndpoints: p.RemoteEndpoints}).RankedEffectiveAddresses()
	p.Address = selectPrimary(p.Address, p.Addresses)
	p.CanSyncUserdata = canUD != 0
	p.PairedAt = time.Unix(pairedAt, 0).UTC()
	if lastSeen > 0 {
		p.LastSeenAt = time.Unix(lastSeen, 0).UTC()
	}
	return p, nil
}

func sanitizeSavedManualAddresses(addrs []string) []string {
	if len(addrs) == 0 {
		return nil
	}
	out := make([]string, 0, len(addrs))
	for _, a := range addrs {
		norm := NormalizePeerAddress(a)
		if norm == "" || IsInvalidProxyOrReservedAddress(norm) {
			continue
		}
		out = append(out, norm)
	}
	return MergePeerAddresses(out)
}

// migratePairedPeerEndpointsV22Tx purges any legacy cached invalid endpoints
// (EasyTier MyGo Fusion sentinels 100.100.100.1/2/53 & fd4d:7947:6f00::/48,
// proxy Fake-IPs 198.18.0.0/15, link-local 169.254.x.x, and bare overlay DNS
// zone suffixes) from existing paired_peers rows on upgrade to schema v22.
func migratePairedPeerEndpointsV22Tx(ctx context.Context, tx *sql.Tx) error {
	type rowData struct {
		nodeID     string
		address    string
		addrsJSON  string
		manualJSON string
		remoteJSON string
	}
	rows, err := tx.QueryContext(ctx, `SELECT node_id, address, addresses_json, manual_addresses_json, remote_endpoints_json FROM paired_peers`)
	if err != nil {
		return err
	}
	var items []rowData
	for rows.Next() {
		var r rowData
		if err := rows.Scan(&r.nodeID, &r.address, &r.addrsJSON, &r.manualJSON, &r.remoteJSON); err != nil {
			_ = rows.Close()
			return err
		}
		items = append(items, r)
	}
	if err := rows.Close(); err != nil {
		return err
	}
	for _, it := range items {
		manual := sanitizeSavedManualAddresses(decodePeerAddressesJSON(it.manualJSON))
		var legacyRemote []PeerEndpoint
		if err := json.Unmarshal([]byte(it.remoteJSON), &legacyRemote); err != nil {
			legacyRemote = nil
		}
		remote := NormalizePeerEndpoints(legacyRemote)
		primary := NormalizePeerAddress(it.address)
		if IsInvalidProxyOrReservedAddress(primary) {
			primary = ""
		}
		tmp := PairedPeer{
			Address:         primary,
			ManualAddresses: manual,
			RemoteEndpoints: remote,
		}
		ranked := tmp.RankedEffectiveAddresses()
		if primary == "" && len(ranked) > 0 {
			primary = ranked[0]
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE paired_peers
			SET address = ?, addresses_json = ?, manual_addresses_json = ?, remote_endpoints_json = ?
			WHERE node_id = ?`,
			primary, encodePeerAddressesJSON(ranked), encodePeerAddressesJSON(manual), encodePeerEndpointsJSON(remote), it.nodeID,
		); err != nil {
			return err
		}
	}
	return nil
}

// migratePairedPeerEndpointsTx splits legacy flat paired_peers.addresses_json
// rows into manual_addresses_json (existing hostnames, which <= v0.2.7 never
// auto-generated) and remote_endpoints_json (valid IP literals as peer_auto),
// while directly dropping proxy Fake-IP / reserved ranges such as 198.18.0.0/15.
func migratePairedPeerEndpointsTx(ctx context.Context, tx *sql.Tx) error {
	type rowData struct {
		nodeID    string
		address   string
		addrsJSON string
	}
	rows, err := tx.QueryContext(ctx, `SELECT node_id, address, addresses_json FROM paired_peers`)
	if err != nil {
		return err
	}
	var items []rowData
	for rows.Next() {
		var r rowData
		if err := rows.Scan(&r.nodeID, &r.address, &r.addrsJSON); err != nil {
			_ = rows.Close()
			return err
		}
		items = append(items, r)
	}
	if err := rows.Close(); err != nil {
		return err
	}
	for _, it := range items {
		all := MergePeerAddresses([]string{it.address}, decodePeerAddressesJSON(it.addrsJSON))
		var manual []string
		var remote []PeerEndpoint
		for _, a := range all {
			if IsInvalidProxyOrReservedAddress(a) {
				continue
			}
			if IsPeerHostname(a) {
				manual = append(manual, a)
			} else {
				remote = append(remote, PeerEndpoint{
					Addr:   a,
					Kind:   InferEndpointKind(a),
					Source: EndpointSourcePeerAuto,
				})
			}
		}
		manual = MergePeerAddresses(manual)
		remote = NormalizePeerEndpoints(remote)
		tmp := PairedPeer{
			Address:         it.address,
			ManualAddresses: manual,
			RemoteEndpoints: remote,
		}
		ranked := tmp.RankedEffectiveAddresses()
		primary := NormalizePeerAddress(it.address)
		keepPrimary := false
		if primary != "" && !IsInvalidProxyOrReservedAddress(primary) {
			for _, r := range ranked {
				if strings.EqualFold(r, primary) {
					keepPrimary = true
					primary = r
					break
				}
			}
		}
		if !keepPrimary {
			primary = ""
			if len(ranked) > 0 {
				primary = ranked[0]
			}
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE paired_peers
			SET address = ?, addresses_json = ?, manual_addresses_json = ?, remote_endpoints_json = ?
			WHERE node_id = ?`,
			primary, encodePeerAddressesJSON(ranked), encodePeerAddressesJSON(manual), encodePeerEndpointsJSON(remote), it.nodeID,
		); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) isOfflineCacheLibraryRoots(roots []string) bool {
	if len(roots) == 0 || strings.TrimSpace(s.dir) == "" {
		return false
	}
	offline := filepath.Join(s.dir, "cache", "offline")
	for _, r := range roots {
		if !safefs.SamePath(r, offline) {
			return false
		}
	}
	return true
}

// offlineCacheLibraryIDs rejects incomplete root metadata before computing grants.
func (s *Store) offlineCacheLibraryIDs(ctx context.Context) (map[identity.LibraryID]bool, error) {
	out := map[identity.LibraryID]bool{}
	if strings.TrimSpace(s.dir) == "" {
		return out, nil
	}
	rows, err := s.mediaDB.QueryContext(ctx, `SELECT library_id, root_path FROM library_roots`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	byLib := map[identity.LibraryID][]string{}
	for rows.Next() {
		var lid, rp string
		if err := rows.Scan(&lid, &rp); err != nil {
			return nil, err
		}
		if lid != "" {
			byLib[identity.LibraryID(lid)] = append(byLib[identity.LibraryID(lid)], rp)
		}
	}
	for lid, roots := range byLib {
		if s.isOfflineCacheLibraryRoots(roots) {
			out[lid] = true
		}
	}
	return out, rows.Err()
}

func (s *Store) isPairedPeer(ctx context.Context, peerNode identity.NodeID) (bool, error) {
	var exists int
	err := s.mediaDB.QueryRowContext(ctx, `SELECT 1 FROM paired_peers WHERE node_id = ?`, string(peerNode)).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// ResetPeerSessionOnPair resets any leftover sync permissions, state cursors,
// pending requests, deferred operations, catalog cursors, and userdata cursors
// for p.NodeID before upserting p during a fresh pairing handshake.
// Notes: Preserves any user-configured Tier 1 manual addresses if a prior row
// existed, while guaranteeing both sides start symmetrically in clean "stream"
// mode with zero stale split-brain Sync bindings or cursors.
func (s *Store) ResetPeerSessionOnPair(ctx context.Context, p PairedPeer) error {
	return s.replacePeerSession(p.NodeID, func() error { return s.upsertPairedPeer(ctx, p, true) })
}

// resetPeerSessionOnPair clears prior session state after the pairing inputs have been read.
func (s *Store) resetPeerSessionOnPair(ctx context.Context, p PairedPeer) error {
	if !identity.ValidID(string(p.NodeID)) {
		return fmt.Errorf("storage: invalid nodeID %q", p.NodeID)
	}
	tx, err := s.mediaDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `DELETE FROM sync_deferred_ops WHERE peer_node_id = ?`, string(p.NodeID)); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM sync_requests WHERE peer_node_id = ? OR source_node_id = ?`, string(p.NodeID), string(p.NodeID)); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM sync_peer_library_state WHERE node_id = ?`, string(p.NodeID)); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM peer_library_permissions WHERE node_id = ?`, string(p.NodeID)); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE paired_peers SET granted_perm_version = granted_perm_version + 1 WHERE node_id = ?`, string(p.NodeID)); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.stopPlaybacks(p.NodeID, "")
	_ = s.PrunePeerFromSyncGuards(ctx, p.NodeID)
	if err := s.RevokePeer(ctx, p.NodeID); err != nil {
		return err
	}
	if _, err := s.userdataDB.ExecContext(ctx, `DELETE FROM userdata_peer_cursors WHERE node_id = ?`, string(p.NodeID)); err != nil {
		return err
	}
	return nil
}

// UpsertPairedPeer records or updates a paired peer node in media.db,
// enables personal-data sync automatically, seeds default stream/AV1/download
// permissions for all existing regular local libraries, and initializes its
// peer_cursors row in catalog.db while preserving manual_addresses_json and
// merging structured remote endpoints cleanly.
func (s *Store) UpsertPairedPeer(ctx context.Context, p PairedPeer) error {
	return s.replacePeerSession(p.NodeID, func() error { return s.upsertPairedPeer(ctx, p, false) })
}

// upsertPairedPeer reads sources before any reset and serializes the merge through commit.
func (s *Store) upsertPairedPeer(ctx context.Context, p PairedPeer, reset bool) error {
	defer s.lockAddresses(p.NodeID)()
	now := s.nowUnix()
	explicitKind := strings.TrimSpace(p.DeviceKind) != ""
	kind := inferDeviceKind(p.DeviceKind, p.Platform)
	primary := NormalizePeerAddress(p.Address)

	var existingManualJSON, existingRemoteJSON string
	err := s.mediaDB.QueryRowContext(ctx, `SELECT manual_addresses_json, remote_endpoints_json FROM paired_peers WHERE node_id = ?`, string(p.NodeID)).Scan(&existingManualJSON, &existingRemoteJSON)
	if errors.Is(err, sql.ErrNoRows) {
		existingManualJSON, existingRemoteJSON = "[]", "[]"
	} else if err != nil {
		return err
	}
	existingManual, existingRemote, err := decodePeerSources(existingManualJSON, existingRemoteJSON)
	if err != nil {
		return err
	}
	mergedManual := MergePeerAddresses(existingManual, p.ManualAddresses)

	var nextRemote []PeerEndpoint
	if len(p.RemoteEndpoints) > 0 {
		nextRemote = mergeRemoteEndpoints(existingRemote, p.RemoteEndpoints, true)
	} else {
		incomingAddrs := MergePeerAddresses([]string{primary}, p.Addresses)
		seed := make([]PeerEndpoint, 0, len(incomingAddrs))
		for _, a := range incomingAddrs {
			if IsInvalidProxyOrReservedAddress(a) || p.EndpointTier(a) == 1 {
				continue
			}
			seed = append(seed, PeerEndpoint{
				Addr:   a,
				Kind:   InferEndpointKind(a),
				Source: EndpointSourcePeerAuto,
			})
		}
		nextRemote = mergeRemoteEndpoints(existingRemote, seed, false)
	}

	tmp := PairedPeer{
		ManualAddresses: mergedManual,
		RemoteEndpoints: nextRemote,
	}
	ranked := tmp.RankedEffectiveAddresses()
	primary = selectPrimary(primary, ranked)
	addrsJSON := encodePeerAddressesJSON(ranked)
	manualJSON := encodePeerAddressesJSON(mergedManual)
	remoteJSON := encodePeerEndpointsJSON(nextRemote)

	offlineLibs, err := s.offlineCacheLibraryIDs(ctx)
	if err != nil {
		return err
	}

	mygoID := identity.NormalizeMyGoNodeID(p.MyGoNodeID)
	if reset {
		if err := s.resetPeerSessionOnPair(ctx, p); err != nil {
			return err
		}
	}

	tx, err := s.mediaDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO paired_peers (node_id, mygo_node_id, display_name, address, addresses_json, manual_addresses_json, remote_endpoints_json, cert_sha256, platform, device_kind, can_sync_userdata, paired_at, last_seen_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?)
		ON CONFLICT (node_id) DO UPDATE SET
			mygo_node_id          = CASE WHEN excluded.mygo_node_id != '' THEN excluded.mygo_node_id ELSE paired_peers.mygo_node_id END,
			display_name          = excluded.display_name,
			address               = excluded.address,
			addresses_json        = excluded.addresses_json,
			manual_addresses_json = excluded.manual_addresses_json,
			remote_endpoints_json = excluded.remote_endpoints_json,
			cert_sha256           = excluded.cert_sha256,
			platform              = CASE WHEN excluded.platform != '' THEN excluded.platform ELSE paired_peers.platform END,
			device_kind           = CASE WHEN ? = 1 OR excluded.platform != '' THEN excluded.device_kind ELSE paired_peers.device_kind END,
			can_sync_userdata     = 1,
			last_seen_at          = excluded.last_seen_at`,
		string(p.NodeID), mygoID, p.DisplayName, primary, addrsJSON, manualJSON, remoteJSON, strings.ToLower(p.CertSHA256), p.Platform, kind, now, now, boolInt(explicitKind),
	); err != nil {
		return err
	}

	rows, err := tx.QueryContext(ctx, `SELECT library_id FROM libraries`)
	if err != nil {
		return err
	}
	var libIDs []identity.LibraryID
	for rows.Next() {
		var lid string
		if rows.Scan(&lid) == nil && lid != "" {
			id := identity.LibraryID(lid)
			if !offlineLibs[id] {
				libIDs = append(libIDs, id)
			}
		}
	}
	_ = rows.Close()
	for _, lid := range libIDs {
		if _, err := tx.ExecContext(ctx, `
			INSERT OR IGNORE INTO peer_library_permissions (
				node_id, library_id, can_browse, can_play, can_edit, can_backup,
				can_av1, can_files, can_download, sync_mode, remote_library_id, sync_group_id, can_sync, updated_at
			) VALUES (?, ?, 1, 1, 0, 0, 1, 0, 1, 'stream', '', '', 0, ?)`,
			string(p.NodeID), string(lid), now,
		); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.stopPlaybacks(p.NodeID, "")
	return s.SetPeerOnline(ctx, p.NodeID, p.Online)
}

// GetPairedPeer loads one paired peer by NodeID.
func (s *Store) GetPairedPeer(ctx context.Context, nodeID identity.NodeID) (PairedPeer, error) {
	p, err := scanPairedPeer(s.mediaDB.QueryRowContext(ctx, `
		SELECT `+pairedPeerCols+`
		FROM paired_peers WHERE node_id = ?`, string(nodeID)).Scan)
	if err != nil {
		return PairedPeer{}, err
	}
	s.hydratePeerCatalogStats(ctx, &p)
	return p, nil
}

// GetPairedPeerByCert looks up a paired peer by its pinned TLS certificate
// SHA-256 fingerprint (used on every inbound mTLS peer request).
func (s *Store) GetPairedPeerByCert(ctx context.Context, certSHA256 string) (PairedPeer, error) {
	return scanPairedPeer(s.mediaDB.QueryRowContext(ctx, `
		SELECT `+pairedPeerCols+`
		FROM paired_peers WHERE cert_sha256 = ?`, strings.ToLower(strings.TrimSpace(certSHA256))).Scan)
}

// ListPairedPeers returns all paired peers hydrated with live online state and
// synced catalog work counts from catalog.db.
func (s *Store) ListPairedPeers(ctx context.Context) ([]PairedPeer, error) {
	out, err := s.ListPeerBindings(ctx)
	if err != nil || len(out) == 0 {
		return out, err
	}
	index := make(map[identity.NodeID]int, len(out))
	for i, p := range out {
		index[p.NodeID] = i
	}
	rows, err := s.catalogDB.QueryContext(ctx, `SELECT c.node_id,c.online,c.last_seq,COUNT(DISTINCT e.media_id)
 FROM peer_cursors c LEFT JOIN catalog_entries e ON e.node_id=c.node_id AND e.deleted=0 GROUP BY c.node_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id identity.NodeID
		var online, works int
		var seq int64
		if err = rows.Scan(&id, &online, &seq, &works); err != nil {
			return nil, err
		}
		if i, ok := index[id]; ok {
			out[i].Online = online != 0
			out[i].LastSeq = seq
			out[i].SyncedWorks = works
		}
	}
	return out, rows.Err()
}

// ListPeerBindings loads trust and endpoint data without requesting catalog statistics.
func (s *Store) ListPeerBindings(ctx context.Context) ([]PairedPeer, error) {
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT `+pairedPeerCols+`
		FROM paired_peers ORDER BY paired_at DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []PairedPeer
	for rows.Next() {
		p, err := scanPairedPeer(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// SetPeerUserdataPermission keeps personal-data sync enabled for every paired
// peer (paired devices always synchronize personal data without a toggle).
func (s *Store) SetPeerUserdataPermission(ctx context.Context, nodeID identity.NodeID, _ bool) error {
	_, err := s.mediaDB.ExecContext(ctx, `
		UPDATE paired_peers
		SET can_sync_userdata = 1, granted_perm_version = granted_perm_version + 1
		WHERE node_id = ?`, string(nodeID))
	return err
}

// SetPeerRTT updates the stored measurement only when its normalized value changes.
func (s *Store) SetPeerRTT(ctx context.Context, nodeID identity.NodeID, rttMs int) error {
	if rttMs < 0 {
		rttMs = 0
	}
	_, err := s.mediaDB.ExecContext(ctx, `UPDATE paired_peers SET last_rtt_ms = ? WHERE node_id = ? AND last_rtt_ms IS NOT ?`, rttMs, string(nodeID), rttMs)
	return err
}

func (s *Store) hydratePeerCatalogStats(ctx context.Context, p *PairedPeer) {
	var onlineInt int
	var lastSeq int64
	if err := s.catalogDB.QueryRowContext(ctx, `SELECT online, last_seq FROM peer_cursors WHERE node_id = ?`, string(p.NodeID)).Scan(&onlineInt, &lastSeq); err == nil {
		p.Online = onlineInt != 0
		p.LastSeq = lastSeq
	}
	_ = s.catalogDB.QueryRowContext(ctx, `SELECT COUNT(DISTINCT media_id) FROM catalog_entries WHERE node_id = ? AND deleted = 0`, string(p.NodeID)).Scan(&p.SyncedWorks)
}

// latestPathEvidence keeps the newest observation regardless of source order.
func latestPathEvidence(eps []PeerEndpoint) map[endpointPath]PeerEndpoint {
	byPath := make(map[endpointPath]PeerEndpoint, len(eps))
	for _, ep := range eps {
		key := ep.pathKey()
		if prev, ok := byPath[key]; !ok || ep.LastVerifiedAt >= prev.LastVerifiedAt {
			byPath[key] = ep
		}
	}
	return byPath
}

// mergeRemoteEndpoints combines existing and incoming remote PeerEndpoint
// lists. When replaceAdvertised is true, previous peer_manual and peer_auto
// entries (and any stale local_ptr entries when incoming also carries local_ptr
// or refreshes advertised IPs) are replaced cleanly so retired DHCP/TUN
// addresses disappear immediately while retaining Reachable/RTTMs for surviving
// addresses.
func mergeRemoteEndpoints(existing, incoming []PeerEndpoint, replaceAdvertised bool) []PeerEndpoint {
	existingNorm := NormalizePeerEndpoints(existing)
	prevByKey := latestPathEvidence(existingNorm)
	// Restore observations before ranking the combined candidates against the limit.
	enriched := make([]PeerEndpoint, 0, len(incoming))
	for _, ep := range incoming {
		ep.Addr = NormalizePeerAddress(ep.Addr)
		if prev, ok := prevByKey[ep.pathKey()]; ok && prev.LastVerifiedAt > ep.LastVerifiedAt {
			ep.Reachable = prev.Reachable
			ep.RTTMs = prev.RTTMs
			ep.LastVerifiedAt = prev.LastVerifiedAt
		}
		enriched = append(enriched, ep)
	}
	if !replaceAdvertised {
		return NormalizePeerEndpoints(append(existingNorm, enriched...))
	}
	kept := make([]PeerEndpoint, 0, len(existingNorm))
	for _, ep := range existingNorm {
		if ep.Source == EndpointSourceLANDiscovery || ep.Source == EndpointSourceBridge {
			kept = append(kept, ep)
		}
	}
	return NormalizePeerEndpoints(append(enriched, kept...))
}

// TouchPeerSeen updates a peer's last_seen_at timestamp and, when addr is valid,
// promotes addr as the active address while preserving manual_addresses_json
// and remote_endpoints_json.
func (s *Store) TouchPeerSeen(ctx context.Context, nodeID identity.NodeID, addr string) error {
	return s.touchPeerEndpoint(ctx, nodeID, "", PeerEndpoint{Addr: addr})
}

// TouchPeerEndpoint retains the network of an authenticated fallback and rejects a replaced pin.
func (s *Store) TouchPeerEndpoint(ctx context.Context, rec PairedPeer, ep PeerEndpoint) error {
	if rec.CertSHA256 == "" {
		return errors.New("storage: missing peer certificate")
	}
	return s.touchPeerEndpoint(ctx, rec.NodeID, rec.CertSHA256, ep)
}

// touchPeerEndpoint updates the last observation without turning a scoped path into a direct address.
func (s *Store) touchPeerEndpoint(ctx context.Context, nodeID identity.NodeID, pin string, worked PeerEndpoint) error {
	defer s.lockAddresses(nodeID)()
	now := s.nowUnix()
	clean := NormalizePeerAddress(worked.Addr)
	if clean == "" || IsInvalidProxyOrReservedAddress(clean) {
		_, err := s.mediaDB.ExecContext(ctx, `UPDATE paired_peers SET last_seen_at = ? WHERE node_id = ? AND last_seen_at < ? AND (?='' OR cert_sha256=?)`, now, string(nodeID), now, pin, strings.ToLower(pin))
		return err
	}
	var manualJSON, remoteJSON, currentPin string
	if err := s.mediaDB.QueryRowContext(ctx, `SELECT manual_addresses_json, remote_endpoints_json,cert_sha256 FROM paired_peers WHERE node_id = ?`, string(nodeID)).Scan(&manualJSON, &remoteJSON, &currentPin); err != nil {
		return err
	}
	if pin != "" && !strings.EqualFold(pin, currentPin) {
		return errors.New("storage: peer certificate changed")
	}
	manual, remote, err := decodePeerSources(manualJSON, remoteJSON)
	if err != nil {
		return err
	}

	known := false
	for _, m := range manual {
		if worked.NetworkID == "" && strings.EqualFold(m, clean) {
			known = true
			break
		}
	}
	for _, ep := range remote {
		if (worked.NetworkID == "" || ep.NetworkID == worked.NetworkID) && strings.EqualFold(ep.Addr, clean) {
			known = true
			break
		}
	}
	if !known {
		worked.Addr = clean
		if worked.Kind == "" {
			worked.Kind = InferEndpointKind(clean)
		}
		if worked.Source == "" {
			worked.Source = EndpointSourcePeerAuto
		}
		remote = mergeRemoteEndpoints(remote, []PeerEndpoint{worked}, false)
	}
	tmp := PairedPeer{Address: clean, ManualAddresses: manual, RemoteEndpoints: remote}
	ranked := tmp.RankedEffectiveAddresses()
	_, err = s.mediaDB.ExecContext(ctx, `
		UPDATE paired_peers
		SET last_seen_at = ?, address = ?, addresses_json = ?, remote_endpoints_json = ?
		WHERE node_id = ?`,
		now, selectPrimary(clean, ranked), encodePeerAddressesJSON(ranked), encodePeerEndpointsJSON(remote), string(nodeID),
	)
	return err
}

// SetPeerManualAddresses replaces only this device's Tier 1 manual override
// addresses for nodeID without modifying peer-shared or auto-discovered
// remote endpoints. Passing an empty slice clears all local manual overrides.
func (s *Store) SetPeerManualAddresses(ctx context.Context, nodeID identity.NodeID, manualAddresses []string) (PairedPeer, error) {
	defer s.lockAddresses(nodeID)()
	if !identity.ValidID(string(nodeID)) {
		return PairedPeer{}, fmt.Errorf("storage: invalid nodeID %q", nodeID)
	}
	cur, err := s.GetPairedPeer(ctx, nodeID)
	if err != nil {
		return PairedPeer{}, err
	}
	manual := sanitizeSavedManualAddresses(manualAddresses)
	tmp := PairedPeer{

		ManualAddresses: manual,
		RemoteEndpoints: cur.RemoteEndpoints,
	}
	ranked := tmp.RankedEffectiveAddresses()
	primary := selectPrimary(cur.Address, ranked)
	if len(manual) > 0 {
		primary = selectPrimary(cur.Address, manual)
	}
	if _, err := s.mediaDB.ExecContext(ctx, `
		UPDATE paired_peers SET address = ?, addresses_json = ?, manual_addresses_json = ? WHERE node_id = ?`,
		primary, encodePeerAddressesJSON(ranked), encodePeerAddressesJSON(manual), string(nodeID)); err != nil {
		return PairedPeer{}, err
	}
	return s.GetPairedPeer(ctx, nodeID)
}

// SetPeerAddresses replaces a paired peer's saved address list with the
// normalized, deduplicated addresses (legacy full-replacement helper; prefer
// SetPeerManualAddresses to edit Tier 1 manual overrides without disturbing
// synced endpoints).
func (s *Store) SetPeerAddresses(ctx context.Context, nodeID identity.NodeID, addresses []string) (PairedPeer, error) {
	defer s.lockAddresses(nodeID)()
	if !identity.ValidID(string(nodeID)) {
		return PairedPeer{}, fmt.Errorf("storage: invalid nodeID %q", nodeID)
	}
	cur, err := s.GetPairedPeer(ctx, nodeID)
	if err != nil {
		return PairedPeer{}, err
	}
	norm := MergePeerAddresses(addresses)
	primary := ""
	if len(norm) > 0 {
		curNorm := NormalizePeerAddress(cur.Address)
		for _, a := range norm {
			if strings.EqualFold(a, curNorm) {
				primary = a
				break
			}
		}
		if primary == "" {
			primary = norm[0]
		}
	}
	if _, err := s.mediaDB.ExecContext(ctx, `
		UPDATE paired_peers SET address = ?, addresses_json = ?, manual_addresses_json = ?, remote_endpoints_json = '[]' WHERE node_id = ?`,
		primary, encodePeerAddressesJSON(norm), encodePeerAddressesJSON(norm), string(nodeID)); err != nil {
		return PairedPeer{}, err
	}
	return s.GetPairedPeer(ctx, nodeID)
}

// SyncPeerRemoteEndpoints updates nodeID's remote_endpoints_json from
// authenticated peer advertisements (replaceAdvertised=true) or supplemental
// discovery/PTR sources (replaceAdvertised=false) without ever modifying
// manual_addresses_json.
func (s *Store) SyncPeerRemoteEndpoints(ctx context.Context, nodeID identity.NodeID, incoming []PeerEndpoint, replaceAdvertised bool) (PairedPeer, error) {
	p, _, err := s.SyncPeerRemoteEndpointsChanged(ctx, nodeID, incoming, replaceAdvertised)
	return p, err
}

// SyncPeerRemoteEndpointsChanged distinguishes committed changes from equivalent advertisements.
func (s *Store) SyncPeerRemoteEndpointsChanged(ctx context.Context, nodeID identity.NodeID, incoming []PeerEndpoint, replaceAdvertised bool) (PairedPeer, bool, error) {
	defer s.lockAddresses(nodeID)()
	if !identity.ValidID(string(nodeID)) {
		return PairedPeer{}, false, fmt.Errorf("storage: invalid nodeID %q", nodeID)
	}
	cur, err := s.GetPairedPeer(ctx, nodeID)
	if err != nil {
		return PairedPeer{}, false, err
	}
	nextRemote := mergeRemoteEndpoints(cur.RemoteEndpoints, incoming, replaceAdvertised)
	if slices.Equal(cur.RemoteEndpoints, nextRemote) {
		return cur, false, nil
	}
	tmp := PairedPeer{
		ManualAddresses: cur.ManualAddresses,
		RemoteEndpoints: nextRemote,
	}
	ranked := tmp.RankedEffectiveAddresses()
	primary := selectPrimary(cur.Address, ranked)
	if _, err := s.mediaDB.ExecContext(ctx, `
		UPDATE paired_peers SET address = ?, addresses_json = ?, remote_endpoints_json = ? WHERE node_id = ?`,
		primary, encodePeerAddressesJSON(ranked), encodePeerEndpointsJSON(nextRemote), string(nodeID)); err != nil {
		return PairedPeer{}, false, err
	}
	cur.Address, cur.Addresses, cur.RemoteEndpoints = primary, ranked, nextRemote
	return cur, true, nil
}

// RecordPeerEndpointProbes persists per-endpoint reachability/RTT probe
// results, promotes winningAddr as active Address when non-empty, and directly
// purges any auto-discovered endpoints listed in dropAutoConflictAddrs (such as
// addresses that failed pinned mTLS certificate verification). Tier 1 local
// manual and Tier 2 peer-shared manual endpoints are never silently deleted.
// Only changed columns are assigned, with a monotonic last-seen time on success.
func (s *Store) RecordPeerEndpointProbes(ctx context.Context, nodeID identity.NodeID, winningAddr string, probed []PeerEndpoint, dropAutoConflictAddrs []string) (PairedPeer, error) {
	defer s.lockAddresses(nodeID)()
	if !identity.ValidID(string(nodeID)) {
		return PairedPeer{}, fmt.Errorf("storage: invalid nodeID %q", nodeID)
	}
	cur, err := s.GetPairedPeer(ctx, nodeID)
	if err != nil {
		return PairedPeer{}, err
	}
	dropSet := make(map[string]bool, len(dropAutoConflictAddrs))
	for _, a := range dropAutoConflictAddrs {
		if norm := NormalizePeerAddress(a); norm != "" {
			dropSet[strings.ToLower(norm)] = true
		}
	}
	probes := make([]PeerEndpoint, 0, len(probed))
	for _, p := range probed {
		if norm := NormalizePeerAddress(p.Addr); norm != "" {
			p.Addr = norm
			probes = append(probes, p)
		}
	}
	probeByKey := latestPathEvidence(probes)
	nextRemote := make([]PeerEndpoint, 0, len(cur.RemoteEndpoints))
	for _, ep := range cur.RemoteEndpoints {
		key := strings.ToLower(ep.Addr)
		if dropSet[key] && ep.NetworkID == "" && ep.Source != EndpointSourcePeerManual && ep.Source != EndpointSourceLocalManual {
			continue
		}
		if res, ok := probeByKey[ep.pathKey()]; ok && res.LastVerifiedAt >= ep.LastVerifiedAt {
			ep.Reachable = res.Reachable
			ep.RTTMs = max(0, res.RTTMs)
			ep.LastVerifiedAt = res.LastVerifiedAt
		}
		nextRemote = append(nextRemote, ep)
	}
	var assignments []string
	var args []any
	ranked := cur.Addresses
	if !slices.Equal(cur.RemoteEndpoints, nextRemote) {
		assignments = append(assignments, "remote_endpoints_json = ?")
		args = append(args, encodePeerEndpointsJSON(nextRemote))
		ranked = (PairedPeer{ManualAddresses: cur.ManualAddresses, RemoteEndpoints: nextRemote}).RankedEffectiveAddresses()
		if !slices.Equal(cur.Addresses, ranked) {
			assignments = append(assignments, "addresses_json = ?")
			args = append(args, encodePeerAddressesJSON(ranked))
		}
	}
	preferred := cur.Address
	if winner := NormalizePeerAddress(winningAddr); winner != "" {
		preferred = winner
		if now := s.nowUnix(); now > cur.LastSeenAt.Unix() {
			assignments = append(assignments, "last_seen_at = ?")
			args = append(args, now)
		}
	}
	if primary := selectPrimary(preferred, ranked); primary != cur.Address {
		assignments = append(assignments, "address = ?")
		args = append(args, primary)
	}
	if len(assignments) == 0 {
		return cur, nil
	}
	query := `UPDATE paired_peers SET ` + strings.Join(assignments, ", ") + ` WHERE node_id = ?`
	if _, err := s.mediaDB.ExecContext(ctx, query, append(args, string(nodeID))...); err != nil {
		return PairedPeer{}, err
	}
	return s.GetPairedPeer(ctx, nodeID)
}

// UpdatePeerDisplayName updates a paired peer's cached display name when the
// authenticated or certificate-pinned peer advertises a non-empty new name.
func (s *Store) UpdatePeerDisplayName(ctx context.Context, nodeID identity.NodeID, displayName string) error {
	clean := strings.TrimSpace(displayName)
	if clean == "" {
		return nil
	}
	_, err := s.mediaDB.ExecContext(ctx, `
		UPDATE paired_peers SET display_name = ? WHERE node_id = ? AND display_name != ?`,
		clean, string(nodeID), clean)
	return err
}

// UpdatePeerMyGoNodeID persists a paired peer's verified unified 16-hex MyGo
// NodeID without modifying its primary identity.NodeID or Ed25519 certificate pin.
// Inputs: ctx, paired peer nodeID, and candidate mygoNodeID (16-hex or 4x4).
// Returns: true when the stored mygo_node_id changed, plus any database error.
func (s *Store) UpdatePeerMyGoNodeID(ctx context.Context, nodeID identity.NodeID, mygoNodeID string) (bool, error) {
	defer s.lockAddresses(nodeID)()
	norm := identity.NormalizeMyGoNodeID(mygoNodeID)
	if !identity.ValidID(string(nodeID)) || norm == "" {
		return false, nil
	}
	res, err := s.mediaDB.ExecContext(ctx, `
		UPDATE paired_peers SET mygo_node_id = ? WHERE node_id = ? AND mygo_node_id != ?`,
		norm, string(nodeID), norm)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// ListPairedPeersByMyGoNodeID returns all paired peers whose persisted unified
// MyGo NodeID matches mygoNodeID (accepting bare 16-hex or 4x4 formatted text).
func (s *Store) ListPairedPeersByMyGoNodeID(ctx context.Context, mygoNodeID string) ([]PairedPeer, error) {
	norm := identity.NormalizeMyGoNodeID(mygoNodeID)
	if norm == "" {
		return nil, nil
	}
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT `+pairedPeerCols+`
		FROM paired_peers WHERE mygo_node_id = ? ORDER BY paired_at DESC`, norm)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []PairedPeer
	for rows.Next() {
		p, err := scanPairedPeer(rows.Scan)
		if err != nil {
			return nil, err
		}
		s.hydratePeerCatalogStats(ctx, &p)
		out = append(out, p)
	}
	return out, rows.Err()
}

// SyncPeerBridgeEndpoints replaces only EndpointSourceBridge entries in nodeID's
// remote_endpoints_json while leaving Tier 1 manual overrides, Tier 2 peer-shared
// manual addresses, LAN discovery, local PTR, and peer-advertised auto endpoints intact.
func (s *Store) SyncPeerBridgeEndpoints(ctx context.Context, nodeID identity.NodeID, bridgeEndpoints []PeerEndpoint) (PairedPeer, bool, error) {
	return s.syncPeerBridgeEndpoints(ctx, nodeID, "", bridgeEndpoints)
}

// SyncBridgeEndpoints commits a bridge projection only to the pairing and device that produced it.
func (p *PeerSession) SyncBridgeEndpoints(ctx context.Context, device string, eps []PeerEndpoint) (bool, error) {
	device = identity.NormalizeMyGoNodeID(device)
	if device == "" {
		return false, errors.New("storage: missing bridge device")
	}
	var changed bool
	err := p.Apply(ctx, func() error {
		var err error
		_, changed, err = p.key.store.syncPeerBridgeEndpoints(ctx, p.key.id, device, eps)
		return err
	})
	return changed, err
}

// syncPeerBridgeEndpoints checks the mapping under the same lock as identity updates.
func (s *Store) syncPeerBridgeEndpoints(ctx context.Context, nodeID identity.NodeID, device string, bridgeEndpoints []PeerEndpoint) (PairedPeer, bool, error) {
	defer s.lockAddresses(nodeID)()
	if !identity.ValidID(string(nodeID)) {
		return PairedPeer{}, false, fmt.Errorf("storage: invalid nodeID %q", nodeID)
	}
	cur, err := s.GetPairedPeer(ctx, nodeID)
	if err != nil {
		return PairedPeer{}, false, err
	}
	if device != "" && cur.MyGoNodeID != device {
		return PairedPeer{}, false, errors.New("storage: bridge device changed")
	}
	prevByKey := latestPathEvidence(cur.RemoteEndpoints)
	kept := make([]PeerEndpoint, 0, len(cur.RemoteEndpoints))
	for _, ep := range cur.RemoteEndpoints {
		if ep.Source != EndpointSourceBridge {
			kept = append(kept, ep)
		}
	}
	incoming := make([]PeerEndpoint, 0, len(bridgeEndpoints))
	for _, ep := range bridgeEndpoints {
		ep.Source = EndpointSourceBridge
		ep.Addr = NormalizePeerAddress(ep.Addr)
		if prev, ok := prevByKey[ep.pathKey()]; ok && prev.LastVerifiedAt > ep.LastVerifiedAt {
			ep.Reachable = prev.Reachable
			ep.RTTMs = prev.RTTMs
			ep.LastVerifiedAt = prev.LastVerifiedAt
		}
		incoming = append(incoming, ep)
	}
	nextRemote := NormalizePeerEndpoints(append(incoming, kept...))
	if encodePeerEndpointsJSON(cur.RemoteEndpoints) == encodePeerEndpointsJSON(nextRemote) {
		return cur, false, nil
	}
	tmp := PairedPeer{

		ManualAddresses: cur.ManualAddresses,
		RemoteEndpoints: nextRemote,
	}
	ranked := tmp.RankedEffectiveAddresses()
	primary := selectPrimary(cur.Address, ranked)
	if _, err := s.mediaDB.ExecContext(ctx, `
		UPDATE paired_peers SET address = ?, addresses_json = ?, remote_endpoints_json = ? WHERE node_id = ?`,
		primary, encodePeerAddressesJSON(ranked), encodePeerEndpointsJSON(nextRemote), string(nodeID)); err != nil {
		return PairedPeer{}, false, err
	}
	updated, err := s.GetPairedPeer(ctx, nodeID)
	return updated, true, err
}

// RemovePairedPeer deletes a peer's trust record, its per-library permissions,
// prunes any orphaned sync library guard bindings referencing peerNode,
// and purges all its cached catalog entries, cursors, metadata cache, and
// orphaned peer-originated user data for works no longer held locally or by
// another remaining peer.
func (s *Store) RemovePairedPeer(ctx context.Context, peerNode identity.NodeID) error {
	defer s.lockAddresses(peerNode)()
	tx, err := s.mediaDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `DELETE FROM sync_deferred_ops WHERE peer_node_id = ?`, string(peerNode)); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM sync_requests WHERE peer_node_id = ? OR source_node_id = ?`, string(peerNode), string(peerNode)); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM paired_peers WHERE node_id = ?`, string(peerNode)); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.stopPlaybacks(peerNode, "")
	guardErr := s.PrunePeerFromSyncGuards(ctx, peerNode)
	if err := s.RevokePeer(ctx, peerNode); err != nil {
		return errors.Join(guardErr, err)
	}
	return errors.Join(guardErr, s.PurgeRevokedPeerUserdata(ctx, peerNode))
}

// PurgeRevokedPeerUserdata removes userdata_peer_cursors for peerNode and
// deletes favorites, edition_progress, watch_history, and custom_list_items
// written by device_id = peerNode whose media_id is neither owned in any local
// non-cache library nor present in any remaining paired peer's active catalog.
func (s *Store) PurgeRevokedPeerUserdata(ctx context.Context, peerNode identity.NodeID) error {
	if _, err := s.userdataDB.ExecContext(ctx, `DELETE FROM userdata_peer_cursors WHERE node_id = ?`, string(peerNode)); err != nil {
		return err
	}
	candMids := map[identity.MediaID]bool{}
	for _, q := range []string{
		`SELECT DISTINCT media_id FROM favorites WHERE device_id = ?`,
		`SELECT DISTINCT media_id FROM edition_progress WHERE device_id = ?`,
		`SELECT DISTINCT media_id FROM watch_history WHERE device_id = ?`,
		`SELECT DISTINCT media_id FROM custom_list_items WHERE device_id = ?`,
	} {
		rows, err := s.userdataDB.QueryContext(ctx, q, string(peerNode))
		if err != nil {
			return err
		}
		for rows.Next() {
			var mid string
			if err := rows.Scan(&mid); err != nil {
				_ = rows.Close()
				return err
			}
			if mid != "" {
				candMids[identity.MediaID(mid)] = true
			}
		}
		_ = rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
	}
	if len(candMids) == 0 {
		return nil
	}
	var purge []identity.MediaID
	for mid := range candMids {
		owned, err := s.OwnedMediaLibraryIDs(ctx, mid)
		if err != nil {
			return err
		}
		if len(owned) > 0 {
			continue
		}
		var otherPeerCnt int
		if err := s.catalogDB.QueryRowContext(ctx, `
			SELECT COUNT(*) FROM catalog_entries
			WHERE media_id = ? AND node_id != ? AND deleted = 0`,
			string(mid), string(s.localNode)).Scan(&otherPeerCnt); err != nil {
			return err
		}
		if otherPeerCnt > 0 {
			continue
		}
		purge = append(purge, mid)
	}
	if len(purge) == 0 {
		return nil
	}
	tx, err := s.userdataDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, mid := range purge {
		for _, q := range []string{
			`DELETE FROM favorites WHERE media_id = ? AND device_id = ?`,
			`DELETE FROM edition_progress WHERE media_id = ? AND device_id = ?`,
			`DELETE FROM watch_history WHERE media_id = ? AND device_id = ?`,
			`DELETE FROM custom_list_items WHERE media_id = ? AND device_id = ?`,
		} {
			if _, err := tx.ExecContext(ctx, q, string(mid), string(peerNode)); err != nil {
				return err
			}
		}
	}
	return tx.Commit()
}

// DeleteOfflineCacheFilesForOrigin deletes offline_cache media_files rows
// originating from peerNode, marks their Offline Cache catalog entries deleted
// when no cached files remain for that (media_id, library_id), and returns
// their on-disk paths so callers can unlink the cached files during peer revocation.
func (s *Store) DeleteOfflineCacheFilesForOrigin(ctx context.Context, peerNode identity.NodeID) ([]string, error) {
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT file_id, media_id, library_id, root_path, rel_path
		FROM media_files
		WHERE file_role = ? AND origin_node_id = ?`,
		identity.FileRoleOfflineCache, string(peerNode))
	if err != nil {
		return nil, err
	}
	type item struct {
		fid  identity.FileID
		mid  identity.MediaID
		lid  identity.LibraryID
		root string
		rel  string
	}
	var items []item
	for rows.Next() {
		var it item
		var fid, mid, lid string
		if err := rows.Scan(&fid, &mid, &lid, &it.root, &it.rel); err != nil {
			_ = rows.Close()
			return nil, err
		}
		it.fid = identity.FileID(fid)
		it.mid = identity.MediaID(mid)
		it.lid = identity.LibraryID(lid)
		items = append(items, it)
	}
	_ = rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	var paths []string
	for _, it := range items {
		result, err := s.mediaDB.ExecContext(ctx, `DELETE FROM media_files WHERE file_id = ? AND file_role = ? AND origin_node_id = ? AND root_path = ? AND rel_path = ?`,
			string(it.fid), identity.FileRoleOfflineCache, string(peerNode), it.root, it.rel)
		if err != nil {
			return paths, err
		}
		if count, err := result.RowsAffected(); err != nil {
			return paths, err
		} else if count == 0 {
			continue
		}
		paths = append(paths, it.root+"\x00"+it.rel)
		var remain int
		if err := s.mediaDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM media_files WHERE media_id = ? AND library_id = ?`, string(it.mid), string(it.lid)).Scan(&remain); err != nil {
			return paths, err
		}
		if remain == 0 {
			_, err = s.MarkLocalCatalogDeleted(ctx, it.mid, it.lid)
		} else {
			err = s.SyncLocalCatalogAvailability(ctx, it.mid, it.lid)
		}
		if err != nil {
			return paths, err
		}
	}
	return paths, nil
}

// SetPeerLibraryPermission upserts per-library permissions for a paired peer
// node and bumps granted_perm_version.
// Notes: Paired devices always retain stream (browse + play), AV1 assist, and
// download access on regular libraries; only symmetric file sync ("sync") is
// opt-in per (library, computer).
func (s *Store) SetPeerLibraryPermission(ctx context.Context, perm PeerLibraryPermission) error {
	mode := strings.TrimSpace(strings.ToLower(perm.SyncMode))
	if mode == SyncModeSync || perm.CanSync {
		mode = SyncModeSync
	} else {
		mode = SyncModeStream
	}
	now := s.nowUnix()
	tx, err := s.mediaDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO peer_library_permissions (node_id, library_id, can_browse, can_play, can_edit, can_backup, can_av1, can_files, can_download, sync_mode, remote_library_id, sync_group_id, can_sync, updated_at)
		VALUES (?, ?, 1, 1, ?, ?, 1, ?, 1, ?, ?, ?, ?, ?)
		ON CONFLICT (node_id, library_id) DO UPDATE SET
			can_browse        = 1,
			can_play          = 1,
			can_edit          = excluded.can_edit,
			can_backup        = excluded.can_backup,
			can_av1           = 1,
			can_files         = excluded.can_files,
			can_download      = 1,
			sync_mode         = excluded.sync_mode,
			remote_library_id = excluded.remote_library_id,
			sync_group_id     = excluded.sync_group_id,
			can_sync          = excluded.can_sync,
			updated_at        = excluded.updated_at`,
		string(perm.NodeID), string(perm.LibraryID),
		boolInt(perm.CanEdit),
		boolInt(perm.CanBackup), boolInt(perm.CanFiles),
		mode, string(perm.RemoteLibraryID), perm.SyncGroupID, boolInt(perm.CanSync), now,
	); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE paired_peers SET can_sync_userdata = 1, granted_perm_version = granted_perm_version + 1 WHERE node_id = ?`, string(perm.NodeID)); err != nil {
		return err
	}
	return tx.Commit()
}

// GetPeerLibraryPermission returns the effective permission row for
// (peerNode, libraryID). Unpaired/revoked nodes receive all-false / SyncModeOff;
// paired nodes automatically receive at least stream (CanBrowse, CanPlay, CanAV1,
// CanDownload) on every regular local library (excluding internal offline cache).
func (s *Store) GetPeerLibraryPermission(ctx context.Context, peerNode identity.NodeID, libraryID identity.LibraryID) (PeerLibraryPermission, error) {
	p := PeerLibraryPermission{NodeID: peerNode, LibraryID: libraryID, SyncMode: SyncModeOff}
	paired, err := s.isPairedPeer(ctx, peerNode)
	if err != nil || !paired {
		return p, err
	}
	offline, err := s.offlineCacheLibraryIDs(ctx)
	if err != nil {
		return p, err
	}
	if offline[libraryID] {
		return p, nil
	}
	var libExists int
	if err := s.mediaDB.QueryRowContext(ctx, `SELECT 1 FROM libraries WHERE library_id = ?`, string(libraryID)).Scan(&libExists); errors.Is(err, sql.ErrNoRows) {
		return p, nil
	} else if err != nil {
		return p, err
	}

	p.SyncMode = SyncModeStream
	p.CanBrowse = true
	p.CanPlay = true
	p.CanAV1 = true
	p.CanDownload = true

	var b, pl, ed, bk, av, fl, sy int
	var dl bool
	var mode string
	var upd int64
	err = s.mediaDB.QueryRowContext(ctx, `
		SELECT can_browse, can_play, can_edit, can_backup, can_av1, can_files, can_download, sync_mode, remote_library_id, sync_group_id, can_sync, updated_at
		FROM peer_library_permissions WHERE node_id = ? AND library_id = ?`,
		string(peerNode), string(libraryID)).Scan(&b, &pl, &ed, &bk, &av, &fl, &dl, &mode, &p.RemoteLibraryID, &p.SyncGroupID, &sy, &upd)
	if errors.Is(err, sql.ErrNoRows) {
		return p, nil
	}
	if err != nil {
		return p, err
	}
	p.CanEdit = ed != 0
	p.CanBackup = bk != 0
	p.CanFiles = fl != 0
	p.CanSync = sy != 0
	if strings.EqualFold(strings.TrimSpace(mode), SyncModeSync) || p.CanSync {
		p.SyncMode = SyncModeSync
	} else {
		p.SyncMode = SyncModeStream
	}
	if upd > 0 {
		p.UpdatedAt = time.Unix(upd, 0).UTC()
	}
	return p, nil
}

// ListPeerLibraryPermissions returns effective permissions across all regular
// local libraries for peerNode (empty for unpaired/revoked peers).
func (s *Store) ListPeerLibraryPermissions(ctx context.Context, peerNode identity.NodeID) ([]PeerLibraryPermission, error) {
	if peerNode == "" {
		return nil, nil
	}
	all, err := s.peerPermissions(ctx, peerNode)
	return all[peerNode], err
}

// PeerPermissions returns one effective permission matrix without a root scan per peer.
func (s *Store) PeerPermissions(ctx context.Context) (map[identity.NodeID][]PeerLibraryPermission, error) {
	return s.peerPermissions(ctx, "")
}

// peerPermissions shares the same grant projection across single-peer and bulk reads.
func (s *Store) peerPermissions(ctx context.Context, peerNode identity.NodeID) (map[identity.NodeID][]PeerLibraryPermission, error) {
	offlineLibs, err := s.offlineCacheLibraryIDs(ctx)
	if err != nil {
		return nil, err
	}

	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT b.node_id,l.library_id,
		       COALESCE(p.can_edit, 0), COALESCE(p.can_backup, 0), COALESCE(p.can_files, 0),
		       COALESCE(p.sync_mode, 'stream'), COALESCE(p.remote_library_id, ''),
		       COALESCE(p.sync_group_id, ''), COALESCE(p.can_sync, 0), COALESCE(p.updated_at, 0)
		FROM paired_peers b CROSS JOIN libraries l
		LEFT JOIN peer_library_permissions p ON p.library_id = l.library_id AND p.node_id = b.node_id
		WHERE (?='' OR b.node_id=?) ORDER BY b.node_id,l.library_id ASC`, string(peerNode), string(peerNode))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[identity.NodeID][]PeerLibraryPermission)
	for rows.Next() {
		var p PeerLibraryPermission
		var ed, bk, fl, sy int
		var mode string
		var upd int64
		if err := rows.Scan(&p.NodeID, &p.LibraryID, &ed, &bk, &fl, &mode, &p.RemoteLibraryID, &p.SyncGroupID, &sy, &upd); err != nil {
			return nil, err
		}
		if offlineLibs[p.LibraryID] {
			continue
		}
		p.CanBrowse = true
		p.CanPlay = true
		p.CanAV1 = true
		p.CanDownload = true
		p.CanEdit = ed != 0
		p.CanBackup = bk != 0
		p.CanFiles = fl != 0
		p.CanSync = sy != 0
		if strings.EqualFold(strings.TrimSpace(mode), SyncModeSync) || p.CanSync {
			p.SyncMode = SyncModeSync
		} else {
			p.SyncMode = SyncModeStream
		}
		if upd > 0 {
			p.UpdatedAt = time.Unix(upd, 0).UTC()
		}
		out[p.NodeID] = append(out[p.NodeID], p)
	}
	return out, rows.Err()
}

// AllowedBrowseLibraryIDs returns all regular local LibraryIDs when peerNode is
// a currently paired peer, and an empty map for unpaired or revoked nodes.
func (s *Store) AllowedBrowseLibraryIDs(ctx context.Context, peerNode identity.NodeID) (map[identity.LibraryID]bool, error) {
	paired, err := s.isPairedPeer(ctx, peerNode)
	if err != nil || !paired {
		return map[identity.LibraryID]bool{}, err
	}
	offlineLibs, err := s.offlineCacheLibraryIDs(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := s.mediaDB.QueryContext(ctx, `SELECT library_id FROM libraries`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	allowed := map[identity.LibraryID]bool{}
	for rows.Next() {
		var lid string
		if err := rows.Scan(&lid); err != nil {
			return nil, err
		}
		id := identity.LibraryID(lid)
		if !offlineLibs[id] {
			allowed[id] = true
		}
	}
	return allowed, rows.Err()
}

// AllowedLibraryIDSlice converts an allowed library map into a sorted slice.
func AllowedLibraryIDSlice(m map[identity.LibraryID]bool) []identity.LibraryID {
	out := make([]identity.LibraryID, 0, len(m))
	for id, ok := range m {
		if ok {
			out = append(out, id)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// AllowedPlayLibraryIDs returns all regular local LibraryIDs when peerNode is a
// currently paired peer, and an empty map for unpaired or revoked nodes.
func (s *Store) AllowedPlayLibraryIDs(ctx context.Context, peerNode identity.NodeID) (map[identity.LibraryID]bool, error) {
	return s.AllowedBrowseLibraryIDs(ctx, peerNode)
}

// OwnedMediaLibraryIDs returns the distinct local non-cache library IDs that
// own mediaID (excluding offline_cache copies downloaded from remote peers so
// mobile offline caches are not misclassified as unshared local libraries).
func (s *Store) OwnedMediaLibraryIDs(ctx context.Context, mediaID identity.MediaID) ([]identity.LibraryID, error) {
	seen := map[identity.LibraryID]bool{}
	offlineOnlyLibs := map[identity.LibraryID]bool{}
	rows, err := s.mediaDB.QueryContext(ctx, `SELECT DISTINCT library_id, file_role FROM media_files WHERE media_id = ?`, string(mediaID))
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var lid, role string
		if err := rows.Scan(&lid, &role); err != nil {
			_ = rows.Close()
			return nil, err
		}
		if lid != "" {
			if role == identity.FileRoleOfflineCache {
				offlineOnlyLibs[identity.LibraryID(lid)] = true
			} else {
				seen[identity.LibraryID(lid)] = true
			}
		}
	}
	_ = rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	crows, err := s.catalogDB.QueryContext(ctx, `
		SELECT DISTINCT library_id FROM catalog_entries
		WHERE node_id = ? AND media_id = ? AND deleted = 0 AND library_id != ''`,
		string(s.localNode), string(mediaID))
	if err != nil {
		return nil, err
	}
	defer crows.Close()
	for crows.Next() {
		var lid identity.LibraryID
		if err := crows.Scan(&lid); err != nil {
			return nil, err
		}
		if lid != "" && !offlineOnlyLibs[lid] {
			seen[lid] = true
		}
	}
	return AllowedLibraryIDSlice(seen), crows.Err()
}

// HasActivePeerCatalogEntry reports whether peerNode currently advertises
// mediaID in this store's catalog_entries (deleted = 0).
func (s *Store) HasActivePeerCatalogEntry(ctx context.Context, peerNode identity.NodeID, mediaID identity.MediaID) (bool, error) {
	var exists int
	err := s.catalogDB.QueryRowContext(ctx, `
		SELECT 1 FROM catalog_entries
		WHERE node_id = ? AND media_id = ? AND deleted = 0
		LIMIT 1`, string(peerNode), string(mediaID)).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// HasAnyActivePeerCatalogEntry reports whether peerNode currently advertises at
// least one active work in this store's catalog_entries.
func (s *Store) HasAnyActivePeerCatalogEntry(ctx context.Context, peerNode identity.NodeID) (bool, error) {
	var exists int
	err := s.catalogDB.QueryRowContext(ctx, `
		SELECT 1 FROM catalog_entries
		WHERE node_id = ? AND deleted = 0
		LIMIT 1`, string(peerNode)).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// PeerCatalogScopeDigest returns a deterministic SHA-256 fingerprint of the
// active MediaIDs currently advertised by peerNode in catalog_entries so
// userdata sync detects catalog scope changes cleanly.
func (s *Store) PeerCatalogScopeDigest(ctx context.Context, peerNode identity.NodeID) (string, error) {
	rows, err := s.catalogDB.QueryContext(ctx, `
		SELECT DISTINCT media_id FROM catalog_entries
		WHERE node_id = ? AND deleted = 0
		ORDER BY media_id ASC`, string(peerNode))
	if err != nil {
		return "", err
	}
	defer rows.Close()
	h := sha256.New()
	cnt := 0
	for rows.Next() {
		var mid string
		if err := rows.Scan(&mid); err != nil {
			return "", err
		}
		_, _ = fmt.Fprintf(h, "%s\n", mid)
		cnt++
	}
	if err := rows.Err(); err != nil {
		return "", err
	}
	return fmt.Sprintf("%d:%s", cnt, hex.EncodeToString(h.Sum(nil))[:16]), nil
}

// MediaLibraryIDs returns the distinct local library IDs containing mediaID
// (from media_files, falling back to active local catalog_entries for fileless works).
func (s *Store) MediaLibraryIDs(ctx context.Context, mediaID identity.MediaID) ([]identity.LibraryID, error) {
	seen := map[identity.LibraryID]bool{}
	rows, err := s.mediaDB.QueryContext(ctx, `SELECT DISTINCT library_id FROM media_files WHERE media_id = ?`, string(mediaID))
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var lid string
		if rows.Scan(&lid) == nil && lid != "" {
			seen[identity.LibraryID(lid)] = true
		}
	}
	_ = rows.Close()
	if len(seen) == 0 {
		crows, err := s.catalogDB.QueryContext(ctx, `SELECT DISTINCT library_id FROM catalog_entries WHERE node_id = ? AND media_id = ? AND deleted = 0 AND library_id != ''`, string(s.localNode), string(mediaID))
		if err == nil {
			for crows.Next() {
				var lid string
				if crows.Scan(&lid) == nil && lid != "" {
					seen[identity.LibraryID(lid)] = true
				}
			}
			_ = crows.Close()
		}
	}
	return AllowedLibraryIDSlice(seen), nil
}

// GetCachedPeerMetadata returns a fresh (unexpired, revision >= minRev) cached
// remote metadata summary JSON for (peerNode, mediaID) from media.db.
func (s *Store) GetCachedPeerMetadata(ctx context.Context, peerNode identity.NodeID, mediaID identity.MediaID, minRevision int64) (string, bool, error) {
	var summaryJSON string
	err := s.mediaDB.QueryRowContext(ctx, `
		SELECT summary_json FROM peer_metadata_cache
		WHERE node_id = ? AND media_id = ? AND metadata_revision >= ? AND expires_at > ?`,
		string(peerNode), string(mediaID), minRevision, s.nowUnix(),
	).Scan(&summaryJSON)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return summaryJSON, true, nil
}

// ListPeerNodesForMedia returns the remote NodeIDs (online first) that
// currently advertise mediaID in catalog.db.
func (s *Store) ListPeerNodesForMedia(ctx context.Context, mediaID identity.MediaID) ([]identity.NodeID, error) {
	rows, err := s.catalogDB.QueryContext(ctx, `
		SELECT DISTINCT ce.node_id
		FROM catalog_entries ce
		LEFT JOIN peer_cursors pc ON pc.node_id = ce.node_id
		WHERE ce.media_id = ? AND ce.node_id != ? AND ce.deleted = 0 AND ce.availability = 1
		ORDER BY COALESCE(pc.online, 0) DESC, ce.updated_at DESC`,
		string(mediaID), string(s.localNode),
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []identity.NodeID
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, identity.NodeID(id))
	}
	return out, rows.Err()
}

// PeerCursor returns the last synced sequence number for peerNode in catalog.db.
func (s *Store) PeerCursor(ctx context.Context, peerNode identity.NodeID) (int64, error) {
	var seq int64
	err := s.catalogDB.QueryRowContext(ctx, `SELECT last_seq FROM peer_cursors WHERE node_id = ?`, string(peerNode)).Scan(&seq)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return seq, err
}
