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
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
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

	maxPeerAddresses = 16
)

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
type PairedPeer struct {
	NodeID             identity.NodeID `json:"nodeId"`
	DisplayName        string          `json:"displayName"`
	Address            string          `json:"address"`
	Addresses          []string        `json:"addresses,omitempty"`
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

// EffectiveAddresses returns the peer's active Address first followed by all
// stored fallback addresses (such as Tailscale or EasyTier endpoints), normalized
// and deduplicated.
func (p PairedPeer) EffectiveAddresses() []string {
	return MergePeerAddresses([]string{p.Address}, p.Addresses)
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

const pairedPeerCols = `node_id, display_name, address, addresses_json, cert_sha256, platform, device_kind, can_sync_userdata, user_id, granted_perm_version, last_rtt_ms, paired_at, last_seen_at`

func scanPairedPeer(scan func(dest ...any) error) (PairedPeer, error) {
	var p PairedPeer
	var addrsJSON string
	var canUD int
	var pairedAt, lastSeen int64
	if err := scan(
		&p.NodeID, &p.DisplayName, &p.Address, &addrsJSON, &p.CertSHA256, &p.Platform, &p.DeviceKind, &canUD, &p.UserID, &p.GrantedPermVersion, &p.LastRTTMs, &pairedAt, &lastSeen,
	); err != nil {
		return PairedPeer{}, err
	}
	p.Addresses = MergePeerAddresses(decodePeerAddressesJSON(addrsJSON), []string{p.Address})
	p.CanSyncUserdata = canUD != 0
	p.PairedAt = time.Unix(pairedAt, 0).UTC()
	if lastSeen > 0 {
		p.LastSeenAt = time.Unix(lastSeen, 0).UTC()
	}
	return p, nil
}

// UpsertPairedPeer records or updates a paired peer node in media.db and
// initializes its peer_cursors row in catalog.db, preserving and merging any
// previously saved fallback addresses on conflict.
func (s *Store) UpsertPairedPeer(ctx context.Context, p PairedPeer) error {
	now := s.nowUnix()
	explicitKind := strings.TrimSpace(p.DeviceKind) != ""
	kind := inferDeviceKind(p.DeviceKind, p.Platform)
	primary := NormalizePeerAddress(p.Address)
	incoming := MergePeerAddresses([]string{primary}, p.Addresses)
	if primary == "" && len(incoming) > 0 {
		primary = incoming[0]
	}
	var existingJSON string
	_ = s.mediaDB.QueryRowContext(ctx, `SELECT addresses_json FROM paired_peers WHERE node_id = ?`, string(p.NodeID)).Scan(&existingJSON)
	mergedAddrs := MergePeerAddresses(decodePeerAddressesJSON(existingJSON), incoming)
	addrsJSON := encodePeerAddressesJSON(mergedAddrs)

	_, err := s.mediaDB.ExecContext(ctx, `
		INSERT INTO paired_peers (node_id, display_name, address, addresses_json, cert_sha256, platform, device_kind, paired_at, last_seen_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (node_id) DO UPDATE SET
			display_name   = excluded.display_name,
			address        = CASE WHEN excluded.address != '' THEN excluded.address ELSE paired_peers.address END,
			addresses_json = excluded.addresses_json,
			cert_sha256    = excluded.cert_sha256,
			platform       = CASE WHEN excluded.platform != '' THEN excluded.platform ELSE paired_peers.platform END,
			device_kind    = CASE WHEN ? = 1 OR excluded.platform != '' THEN excluded.device_kind ELSE paired_peers.device_kind END,
			last_seen_at   = excluded.last_seen_at`,
		string(p.NodeID), p.DisplayName, primary, addrsJSON, strings.ToLower(p.CertSHA256), p.Platform, kind, now, now, boolInt(explicitKind),
	)
	if err != nil {
		return err
	}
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
		s.hydratePeerCatalogStats(ctx, &p)
		out = append(out, p)
	}
	return out, rows.Err()
}

// SetPeerUserdataPermission toggles the independent user-data sync grant for
// peerNode (deny-by-default).
func (s *Store) SetPeerUserdataPermission(ctx context.Context, nodeID identity.NodeID, allowed bool) error {
	_, err := s.mediaDB.ExecContext(ctx, `
		UPDATE paired_peers
		SET can_sync_userdata = ?, granted_perm_version = granted_perm_version + 1
		WHERE node_id = ?`, boolInt(allowed), string(nodeID))
	return err
}

// SetPeerRTT stores the most recent measured round-trip time in milliseconds.
func (s *Store) SetPeerRTT(ctx context.Context, nodeID identity.NodeID, rttMs int) error {
	if rttMs < 0 {
		rttMs = 0
	}
	_, err := s.mediaDB.ExecContext(ctx, `UPDATE paired_peers SET last_rtt_ms = ? WHERE node_id = ?`, rttMs, string(nodeID))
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

// TouchPeerSeen updates a peer's last_seen_at timestamp and, when addr is valid,
// promotes addr as the active address while keeping all previously stored
// addresses (such as Tailscale or EasyTier endpoints) in addresses_json.
func (s *Store) TouchPeerSeen(ctx context.Context, nodeID identity.NodeID, addr string) error {
	now := s.nowUnix()
	clean := NormalizePeerAddress(addr)
	if clean == "" {
		_, err := s.mediaDB.ExecContext(ctx, `UPDATE paired_peers SET last_seen_at = ? WHERE node_id = ?`, now, string(nodeID))
		return err
	}
	var curAddr, curJSON string
	_ = s.mediaDB.QueryRowContext(ctx, `SELECT address, addresses_json FROM paired_peers WHERE node_id = ?`, string(nodeID)).Scan(&curAddr, &curJSON)
	merged := MergePeerAddresses(decodePeerAddressesJSON(curJSON), []string{curAddr, clean})
	_, err := s.mediaDB.ExecContext(ctx, `
		UPDATE paired_peers
		SET last_seen_at = ?, address = ?, addresses_json = ?
		WHERE node_id = ?`, now, clean, encodePeerAddressesJSON(merged), string(nodeID))
	return err
}

// SetPeerAddresses replaces a paired peer's saved address list with the
// normalized, deduplicated addresses (keeping the current active address when
// still present, otherwise promoting addresses[0], or clearing when empty).
func (s *Store) SetPeerAddresses(ctx context.Context, nodeID identity.NodeID, addresses []string) (PairedPeer, error) {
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
		UPDATE paired_peers SET address = ?, addresses_json = ? WHERE node_id = ?`,
		primary, encodePeerAddressesJSON(norm), string(nodeID)); err != nil {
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

// RemovePairedPeer deletes a peer's trust record, its per-library permissions,
// and purges all its cached catalog entries, cursors, metadata cache, and
// orphaned peer-originated user data for works no longer held locally or by
// another remaining peer.
func (s *Store) RemovePairedPeer(ctx context.Context, peerNode identity.NodeID) error {
	if _, err := s.mediaDB.ExecContext(ctx, `DELETE FROM sync_deferred_ops WHERE peer_node_id = ?`, string(peerNode)); err != nil {
		return err
	}
	if err := s.DeleteSyncLibraryRequestsForPeer(ctx, peerNode); err != nil {
		return err
	}
	if _, err := s.mediaDB.ExecContext(ctx, `DELETE FROM paired_peers WHERE node_id = ?`, string(peerNode)); err != nil {
		return err
	}
	if err := s.RevokePeer(ctx, peerNode); err != nil {
		return err
	}
	return s.PurgeRevokedPeerUserdata(ctx, peerNode)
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
			continue
		}
		for rows.Next() {
			var mid string
			if rows.Scan(&mid) == nil && mid != "" {
				candMids[identity.MediaID(mid)] = true
			}
		}
		_ = rows.Close()
	}
	if len(candMids) == 0 {
		return nil
	}
	var purge []identity.MediaID
	for mid := range candMids {
		owned, err := s.OwnedMediaLibraryIDs(ctx, mid)
		if err != nil || len(owned) > 0 {
			continue
		}
		var otherPeerCnt int
		_ = s.catalogDB.QueryRowContext(ctx, `
			SELECT COUNT(*) FROM catalog_entries
			WHERE media_id = ? AND node_id != ? AND deleted = 0`,
			string(mid), string(s.localNode)).Scan(&otherPeerCnt)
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
		_, _ = tx.ExecContext(ctx, `DELETE FROM favorites WHERE media_id = ? AND device_id = ?`, string(mid), string(peerNode))
		_, _ = tx.ExecContext(ctx, `DELETE FROM edition_progress WHERE media_id = ? AND device_id = ?`, string(mid), string(peerNode))
		_, _ = tx.ExecContext(ctx, `DELETE FROM watch_history WHERE media_id = ? AND device_id = ?`, string(mid), string(peerNode))
		_, _ = tx.ExecContext(ctx, `DELETE FROM custom_list_items WHERE media_id = ? AND device_id = ?`, string(mid), string(peerNode))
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
		if rows.Scan(&fid, &mid, &lid, &it.root, &it.rel) == nil {
			it.fid = identity.FileID(fid)
			it.mid = identity.MediaID(mid)
			it.lid = identity.LibraryID(lid)
			items = append(items, it)
		}
	}
	_ = rows.Close()
	var paths []string
	for _, it := range items {
		if _, err := s.mediaDB.ExecContext(ctx, `DELETE FROM media_files WHERE file_id = ?`, string(it.fid)); err != nil {
			continue
		}
		var remain int
		_ = s.mediaDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM media_files WHERE media_id = ? AND library_id = ?`, string(it.mid), string(it.lid)).Scan(&remain)
		if remain == 0 {
			_, _ = s.MarkLocalCatalogDeleted(ctx, it.mid, it.lid)
		} else {
			_ = s.SyncLocalCatalogAvailability(ctx, it.mid, it.lid)
		}
		paths = append(paths, it.root+"\x00"+it.rel)
	}
	return paths, nil
}

// SetPeerLibraryPermission upserts per-library, per-operation permissions for a
// paired peer node and bumps granted_perm_version so peers detect additions or
// revocations immediately on their next sync.
// Notes: When SyncMode is omitted by legacy callers, it derives from CanSync or
// CanBrowse/CanPlay (never auto-promoting browse/play into sync). Use
// SetPeerLibrarySyncMode to change the 3-state sync mode and derive
// can_sync_userdata automatically. SetDownloadGrant exclusively controls downloads.
// Omitting that column also preserves concurrent changes from the download switch.
func (s *Store) SetPeerLibraryPermission(ctx context.Context, perm PeerLibraryPermission) error {
	mode := strings.TrimSpace(strings.ToLower(perm.SyncMode))
	if mode == "" {
		switch {
		case perm.CanSync:
			mode = SyncModeSync
		case perm.CanBrowse || perm.CanPlay:
			mode = SyncModeStream
		default:
			mode = SyncModeOff
		}
	}
	now := s.nowUnix()
	tx, err := s.mediaDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO peer_library_permissions (node_id, library_id, can_browse, can_play, can_edit, can_backup, can_av1, can_files, sync_mode, remote_library_id, sync_group_id, can_sync, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (node_id, library_id) DO UPDATE SET
			can_browse        = excluded.can_browse,
			can_play          = excluded.can_play,
			can_edit          = excluded.can_edit,
			can_backup        = excluded.can_backup,
			can_av1           = excluded.can_av1,
			can_files         = excluded.can_files,
			sync_mode         = excluded.sync_mode,
			remote_library_id = excluded.remote_library_id,
			sync_group_id     = excluded.sync_group_id,
			can_sync          = excluded.can_sync,
			updated_at        = excluded.updated_at`,
		string(perm.NodeID), string(perm.LibraryID),
		boolInt(perm.CanBrowse), boolInt(perm.CanPlay), boolInt(perm.CanEdit),
		boolInt(perm.CanBackup), boolInt(perm.CanAV1), boolInt(perm.CanFiles),
		mode, string(perm.RemoteLibraryID), perm.SyncGroupID, boolInt(perm.CanSync), now,
	); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE paired_peers SET granted_perm_version = granted_perm_version + 1 WHERE node_id = ?`, string(perm.NodeID)); err != nil {
		return err
	}
	return tx.Commit()
}

// GetPeerLibraryPermission returns the permission row for (peerNode, libraryID),
// defaulting to all false / SyncModeOff (deny-by-default) when no row exists.
func (s *Store) GetPeerLibraryPermission(ctx context.Context, peerNode identity.NodeID, libraryID identity.LibraryID) (PeerLibraryPermission, error) {
	p := PeerLibraryPermission{NodeID: peerNode, LibraryID: libraryID, SyncMode: SyncModeOff}
	var b, pl, ed, bk, av, fl, sy int
	var upd int64
	err := s.mediaDB.QueryRowContext(ctx, `
		SELECT can_browse, can_play, can_edit, can_backup, can_av1, can_files, can_download, sync_mode, remote_library_id, sync_group_id, can_sync, updated_at
		FROM peer_library_permissions WHERE node_id = ? AND library_id = ?`,
		string(peerNode), string(libraryID)).Scan(&b, &pl, &ed, &bk, &av, &fl, &p.CanDownload, &p.SyncMode, &p.RemoteLibraryID, &p.SyncGroupID, &sy, &upd)
	if errors.Is(err, sql.ErrNoRows) {
		return p, nil
	}
	if err != nil {
		return p, err
	}
	p.CanBrowse = b != 0
	p.CanPlay = pl != 0
	p.CanEdit = ed != 0
	p.CanBackup = bk != 0
	p.CanAV1 = av != 0
	p.CanFiles = fl != 0
	p.CanSync = sy != 0
	if p.SyncMode == "" {
		p.SyncMode = SyncModeOff
	}
	if upd > 0 {
		p.UpdatedAt = time.Unix(upd, 0).UTC()
	}
	return p, nil
}

// ListPeerLibraryPermissions returns all configured library permissions for peerNode.
func (s *Store) ListPeerLibraryPermissions(ctx context.Context, peerNode identity.NodeID) ([]PeerLibraryPermission, error) {
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT node_id, library_id, can_browse, can_play, can_edit, can_backup, can_av1, can_files, can_download, sync_mode, remote_library_id, sync_group_id, can_sync, updated_at
		FROM peer_library_permissions WHERE node_id = ? ORDER BY library_id ASC`, string(peerNode))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []PeerLibraryPermission
	for rows.Next() {
		var p PeerLibraryPermission
		var b, pl, ed, bk, av, fl, sy int
		var upd int64
		if err := rows.Scan(&p.NodeID, &p.LibraryID, &b, &pl, &ed, &bk, &av, &fl, &p.CanDownload, &p.SyncMode, &p.RemoteLibraryID, &p.SyncGroupID, &sy, &upd); err != nil {
			return nil, err
		}
		p.CanBrowse = b != 0
		p.CanPlay = pl != 0
		p.CanEdit = ed != 0
		p.CanBackup = bk != 0
		p.CanAV1 = av != 0
		p.CanFiles = fl != 0
		p.CanSync = sy != 0
		if p.SyncMode == "" {
			p.SyncMode = SyncModeOff
		}
		if upd > 0 {
			p.UpdatedAt = time.Unix(upd, 0).UTC()
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// AllowedBrowseLibraryIDs returns the set of local LibraryIDs that peerNode is
// explicitly authorized to browse.
func (s *Store) AllowedBrowseLibraryIDs(ctx context.Context, peerNode identity.NodeID) (map[identity.LibraryID]bool, error) {
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT library_id FROM peer_library_permissions
		WHERE node_id = ? AND can_browse = 1`, string(peerNode))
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
		allowed[identity.LibraryID(lid)] = true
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

// AllowedPlayLibraryIDs returns the set of local LibraryIDs that peerNode is
// explicitly authorized to play (stream).
func (s *Store) AllowedPlayLibraryIDs(ctx context.Context, peerNode identity.NodeID) (map[identity.LibraryID]bool, error) {
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT library_id FROM peer_library_permissions
		WHERE node_id = ? AND can_play = 1`, string(peerNode))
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
		allowed[identity.LibraryID(lid)] = true
	}
	return allowed, rows.Err()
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
		if rows.Scan(&lid, &role) == nil && lid != "" {
			if role == identity.FileRoleOfflineCache {
				offlineOnlyLibs[identity.LibraryID(lid)] = true
			} else {
				seen[identity.LibraryID(lid)] = true
			}
		}
	}
	_ = rows.Close()
	crows, err := s.catalogDB.QueryContext(ctx, `
		SELECT DISTINCT library_id FROM catalog_entries
		WHERE node_id = ? AND media_id = ? AND deleted = 0 AND library_id != ''`,
		string(s.localNode), string(mediaID))
	if err == nil {
		for crows.Next() {
			var lid string
			if crows.Scan(&lid) == nil && lid != "" {
				id := identity.LibraryID(lid)
				if !offlineOnlyLibs[id] {
					seen[id] = true
				}
			}
		}
		_ = crows.Close()
	}
	return AllowedLibraryIDSlice(seen), nil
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
