package storage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
)

// Availability states stored in catalog.db.
const (
	AvailabilityUnavailable = 0
	AvailabilityAvailable   = 1
)

// CatalogEntry is the minimal per-node availability record exchanged between
// paired peers.
// Notes: titles, covers, synopses, and file paths are strictly excluded.
type CatalogEntry struct {
	MediaID          identity.MediaID
	NodeID           identity.NodeID
	LibraryID        identity.LibraryID
	SyncGroupID      string
	Namespace        string
	Code             string
	Availability     int
	MetadataRevision int64
	Seq              int64
	Deleted          bool
	UpdatedAt        time.Time
}

// GlobalCatalogItem is one deduplicated work row returned by paginated global
// catalog queries.
type GlobalCatalogItem struct {
	MediaID          identity.MediaID
	Namespace        string
	Code             string
	LocalAvailable   bool
	OnlinePeerCount  int
	OfflinePeerCount int
	MetadataRevision int64
	UpdatedAt        time.Time
}

// CatalogQuery configures a paginated global catalog lookup.
type CatalogQuery struct {
	Scope        string             // "", "all", "local", "remote"
	NodeID       identity.NodeID    // optional filter for a specific node
	LibraryID    identity.LibraryID // optional filter for a specific library
	Query        string             // normalized code or prefix filter
	Page         int                // 1-based
	PageSize     int                // capped at 100
	PlayableOnly bool
	Sort         string // empty for the usual newest-first catalog, or updated, name, year, random
	Descending   bool
	Seed         uint64
	Keys         map[identity.MediaID]string `json:"-"` // transient matching IDs and sort values
	RequireMatch bool                        `json:"-"`
}

// CatalogPage holds one page of deduplicated works and the total matching count.
type CatalogPage struct {
	Items []GlobalCatalogItem
	Total int
	Page  int
	Size  int
}

// PeerStats summarizes known peer nodes recorded in catalog.db.
type PeerStats struct {
	TotalPeers  int
	OnlinePeers int
}

var catalogMigrations = []migration{
	{
		version: 1,
		sql: `
CREATE TABLE catalog_entries (
	media_id          TEXT NOT NULL,
	node_id           TEXT NOT NULL,
	library_id        TEXT NOT NULL DEFAULT '',
	namespace         TEXT NOT NULL,
	code              TEXT NOT NULL DEFAULT '',
	availability      INTEGER NOT NULL DEFAULT 1,
	metadata_revision INTEGER NOT NULL DEFAULT 1,
	seq               INTEGER NOT NULL DEFAULT 0,
	deleted           INTEGER NOT NULL DEFAULT 0,
	updated_at        INTEGER NOT NULL,
	PRIMARY KEY (media_id, node_id, library_id)
) WITHOUT ROWID;

CREATE INDEX idx_catalog_node_seq ON catalog_entries (node_id, seq);
CREATE INDEX idx_catalog_code ON catalog_entries (namespace, code);

CREATE TABLE peer_cursors (
	node_id      TEXT PRIMARY KEY,
	last_seq     INTEGER NOT NULL DEFAULT 0,
	last_sync_at INTEGER NOT NULL DEFAULT 0,
	online       INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE node_seq (
	node_id TEXT PRIMARY KEY,
	seq     INTEGER NOT NULL DEFAULT 0
);

CREATE VIRTUAL TABLE catalog_fts USING fts5(
	media_id UNINDEXED,
	namespace,
	code,
	tokenize = 'unicode61 remove_diacritics 0'
);
`,
	},
	{
		version: 2,
		sql: `
ALTER TABLE peer_cursors ADD COLUMN perm_version INTEGER NOT NULL DEFAULT 0;
ALTER TABLE peer_cursors ADD COLUMN last_snapshot_hash TEXT NOT NULL DEFAULT '';
ALTER TABLE peer_cursors ADD COLUMN allowed_libs_json TEXT NOT NULL DEFAULT '[]';
`,
	},
	{
		version: 3,
		sql: `
ALTER TABLE catalog_entries ADD COLUMN sync_group_id TEXT NOT NULL DEFAULT '';
CREATE INDEX IF NOT EXISTS idx_catalog_node_lib ON catalog_entries (node_id, library_id, deleted, updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_catalog_sync_group ON catalog_entries (sync_group_id, deleted);
`,
	},
}

// UpsertLocalCatalogEntry writes or updates a local work's lightweight catalog
// record and assigns the next monotonic local sequence number, preserving any
// existing sync_group_id on update.
// Inputs: ctx, mediaID, libraryID, namespace, normalized code, availability,
// and metadataRevision already committed in media.db.
// Returns: the assigned monotonic sequence number or an error.
func (s *Store) UpsertLocalCatalogEntry(ctx context.Context, mediaID identity.MediaID, libraryID identity.LibraryID, namespace, code string, availability int, metadataRevision int64) (int64, error) {
	return s.upsertLocalCatalogEntry(ctx, mediaID, libraryID, "", false, namespace, code, availability, metadataRevision)
}

// UpsertLocalCatalogEntryWithGroup writes or updates a local work's lightweight
// catalog record including its sync_group_id and assigns the next monotonic
// local sequence number.
func (s *Store) UpsertLocalCatalogEntryWithGroup(ctx context.Context, mediaID identity.MediaID, libraryID identity.LibraryID, syncGroupID, namespace, code string, availability int, metadataRevision int64) (int64, error) {
	return s.upsertLocalCatalogEntry(ctx, mediaID, libraryID, syncGroupID, true, namespace, code, availability, metadataRevision)
}

func (s *Store) upsertLocalCatalogEntry(ctx context.Context, mediaID identity.MediaID, libraryID identity.LibraryID, syncGroupID string, setGroup bool, namespace, code string, availability int, metadataRevision int64) (int64, error) {
	if !identity.ValidID(string(mediaID)) {
		return 0, fmt.Errorf("storage: invalid mediaID %q", mediaID)
	}
	tx, err := s.catalogDB.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	seq, err := nextNodeSeqTx(ctx, tx, s.localNode)
	if err != nil {
		return 0, err
	}
	now := s.nowUnix()
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO catalog_entries (media_id, node_id, library_id, sync_group_id, namespace, code, availability, metadata_revision, seq, deleted, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?)
		ON CONFLICT (media_id, node_id, library_id) DO UPDATE SET
			sync_group_id     = CASE WHEN ? = 1 THEN excluded.sync_group_id ELSE catalog_entries.sync_group_id END,
			namespace         = excluded.namespace,
			code              = excluded.code,
			availability      = excluded.availability,
			metadata_revision = excluded.metadata_revision,
			seq               = excluded.seq,
			deleted           = 0,
			updated_at        = excluded.updated_at`,
		string(mediaID), string(s.localNode), string(libraryID), syncGroupID, namespace, code, availability, metadataRevision, seq, now, boolInt(setGroup),
	); err != nil {
		return 0, err
	}
	if err := syncCatalogFTSTx(ctx, tx, string(mediaID), namespace, code); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return seq, nil
}

// MarkLocalCatalogLibraryDeleted marks every active local catalog entry for
// libraryID as deleted with fresh monotonic sequence numbers and prunes FTS5
// rows for works with no remaining active entries.
func (s *Store) MarkLocalCatalogLibraryDeleted(ctx context.Context, libraryID identity.LibraryID) (int, error) {
	tx, err := s.catalogDB.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	rows, err := tx.QueryContext(ctx, `
		SELECT media_id FROM catalog_entries
		WHERE node_id = ? AND library_id = ? AND deleted = 0`,
		string(s.localNode), string(libraryID))
	if err != nil {
		return 0, err
	}
	var mids []string
	for rows.Next() {
		var mid string
		if err := rows.Scan(&mid); err != nil {
			_ = rows.Close()
			return 0, err
		}
		mids = append(mids, mid)
	}
	if err := rows.Close(); err != nil {
		return 0, err
	}
	if len(mids) == 0 {
		return 0, nil
	}
	now := s.nowUnix()
	for _, mid := range mids {
		seq, err := nextNodeSeqTx(ctx, tx, s.localNode)
		if err != nil {
			return 0, err
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE catalog_entries
			SET deleted = 1, availability = 0, seq = ?, updated_at = ?
			WHERE media_id = ? AND node_id = ? AND library_id = ?`,
			seq, now, mid, string(s.localNode), string(libraryID)); err != nil {
			return 0, err
		}
		if err := pruneCatalogFTSTx(ctx, tx, mid); err != nil {
			return 0, err
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return len(mids), nil
}

// MarkLocalCatalogDeleted records a deletion tombstone in catalog.db with a new
// monotonic sequence number so peers observe the removal on incremental sync.
func (s *Store) MarkLocalCatalogDeleted(ctx context.Context, mediaID identity.MediaID, libraryID identity.LibraryID) (int64, error) {
	tx, err := s.catalogDB.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	seq, err := nextNodeSeqTx(ctx, tx, s.localNode)
	if err != nil {
		return 0, err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE catalog_entries
		SET deleted = 1, availability = 0, seq = ?, updated_at = ?
		WHERE media_id = ? AND node_id = ? AND library_id = ?`,
		seq, s.nowUnix(), string(mediaID), string(s.localNode), string(libraryID),
	); err != nil {
		return 0, err
	}
	if err := pruneCatalogFTSTx(ctx, tx, string(mediaID)); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return seq, nil
}

// ApplyPeerCatalogBatch applies a batch of incremental catalog entries from a
// remote peer idempotently and replay-safely.
func (s *Store) ApplyPeerCatalogBatch(ctx context.Context, peerNode identity.NodeID, entries []CatalogEntry, online bool) (int64, error) {
	return s.ApplyPeerCatalogBatchWithCursor(ctx, peerNode, entries, 0, -1, nil, "", online)
}

// PeerSyncCursor captures the saved incremental sync state for a peer node.
type PeerSyncCursor struct {
	LastSeq          int64
	PermVersion      int64
	LastSnapshotHash string
	AllowedLibraries []identity.LibraryID
	Online           bool
}

// GetPeerSyncCursor returns the full sync cursor state for peerNode.
func (s *Store) GetPeerSyncCursor(ctx context.Context, peerNode identity.NodeID) (PeerSyncCursor, error) {
	var c PeerSyncCursor
	var online int
	var libsJSON string
	err := s.catalogDB.QueryRowContext(ctx, `
		SELECT last_seq, perm_version, last_snapshot_hash, allowed_libs_json, online
		FROM peer_cursors WHERE node_id = ?`, string(peerNode),
	).Scan(&c.LastSeq, &c.PermVersion, &c.LastSnapshotHash, &libsJSON, &online)
	if errors.Is(err, sql.ErrNoRows) {
		return PeerSyncCursor{}, nil
	}
	if err != nil {
		return PeerSyncCursor{}, err
	}
	c.Online = online != 0
	var raw []string
	if json.Unmarshal([]byte(libsJSON), &raw) == nil {
		for _, id := range raw {
			c.AllowedLibraries = append(c.AllowedLibraries, identity.LibraryID(id))
		}
	}
	return c, nil
}

// ResetPeerCursor resets a peer's last_seq cursor to 0 for a full resync while
// keeping its existing cached rows until replaced or pruned.
func (s *Store) ResetPeerCursor(ctx context.Context, peerNode identity.NodeID) error {
	_, err := s.catalogDB.ExecContext(ctx, `
		INSERT INTO peer_cursors (node_id, last_seq, last_sync_at, online)
		VALUES (?, 0, ?, 1)
		ON CONFLICT (node_id) DO UPDATE SET last_seq = 0`,
		string(peerNode), s.nowUnix())
	return err
}

// ApplyPeerCatalogBatchWithCursor applies peer catalog entries idempotently and
// replay-safely, advancing peer_cursors.last_seq to at least advanceSeq even
// when all rows in a page were filtered out by library permissions.
// Notes: catalog_fts is rebuilt strictly from the surviving winning row in
// catalog_entries so replaying an older entry can never regress FTS search.
func (s *Store) ApplyPeerCatalogBatchWithCursor(ctx context.Context, peerNode identity.NodeID, entries []CatalogEntry, advanceSeq int64, permVersion int64, allowedLibs []identity.LibraryID, snapshotHash string, online bool) (int64, error) {
	if !identity.ValidID(string(peerNode)) || peerNode == s.localNode {
		return 0, fmt.Errorf("storage: invalid remote peerNode %q", peerNode)
	}
	tx, err := s.catalogDB.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	var maxSeq int64
	var curPerm int64
	var curHash, curLibsJSON string
	_ = tx.QueryRowContext(ctx, `SELECT last_seq, perm_version, last_snapshot_hash, allowed_libs_json FROM peer_cursors WHERE node_id = ?`, string(peerNode)).Scan(&maxSeq, &curPerm, &curHash, &curLibsJSON)
	if curLibsJSON == "" {
		curLibsJSON = "[]"
	}
	now := s.nowUnix()

	for _, e := range entries {
		if !identity.ValidID(string(e.MediaID)) {
			return 0, fmt.Errorf("storage: invalid peer entry mediaID %q", e.MediaID)
		}
		delInt := 0
		avail := e.Availability
		if e.Deleted {
			delInt = 1
			avail = AvailabilityUnavailable
		}
		upd := e.UpdatedAt.UTC().Unix()
		if e.UpdatedAt.IsZero() {
			upd = now
		}
		res, err := tx.ExecContext(ctx, `
			INSERT INTO catalog_entries (media_id, node_id, library_id, sync_group_id, namespace, code, availability, metadata_revision, seq, deleted, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT (media_id, node_id, library_id) DO UPDATE SET
				sync_group_id     = excluded.sync_group_id,
				namespace         = excluded.namespace,
				code              = excluded.code,
				availability      = excluded.availability,
				metadata_revision = excluded.metadata_revision,
				seq               = excluded.seq,
				deleted           = excluded.deleted,
				updated_at        = excluded.updated_at
			WHERE excluded.seq >= catalog_entries.seq`,
			string(e.MediaID), string(peerNode), string(e.LibraryID), e.SyncGroupID, e.Namespace, e.Code, avail, e.MetadataRevision, e.Seq, delInt, upd,
		)
		if err != nil {
			return 0, err
		}
		if affected, _ := res.RowsAffected(); affected > 0 {
			if err := s.rebuildCatalogFTSTx(ctx, tx, string(e.MediaID)); err != nil {
				return 0, err
			}
		}
		if e.Seq > maxSeq {
			maxSeq = e.Seq
		}
	}
	if advanceSeq > maxSeq {
		maxSeq = advanceSeq
	}
	if permVersion >= 0 {
		curPerm = permVersion
	}
	if snapshotHash != "" {
		curHash = snapshotHash
	}
	if allowedLibs != nil {
		raw := make([]string, len(allowedLibs))
		for i, id := range allowedLibs {
			raw[i] = string(id)
		}
		sort.Strings(raw)
		if b, err := json.Marshal(raw); err == nil {
			curLibsJSON = string(b)
		}
	}

	onlineInt := boolInt(online)
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO peer_cursors (node_id, last_seq, last_sync_at, online, perm_version, last_snapshot_hash, allowed_libs_json)
		VALUES (?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (node_id) DO UPDATE SET
			last_seq           = MAX(peer_cursors.last_seq, excluded.last_seq),
			last_sync_at       = excluded.last_sync_at,
			online             = excluded.online,
			perm_version       = excluded.perm_version,
			last_snapshot_hash = excluded.last_snapshot_hash,
			allowed_libs_json  = excluded.allowed_libs_json`,
		string(peerNode), maxSeq, now, onlineInt, curPerm, curHash, curLibsJSON,
	); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return maxSeq, nil
}

// PrunePeerCatalogLibraries removes all cached catalog_entries belonging to
// peerNode whose library_id is not in allowedLibs, rebuilds catalog_fts, and
// purges peer_metadata_cache for works no longer present from peerNode.
// Returns the list of MediaIDs completely removed for peerNode so callers can
// also delete cached remote covers.
func (s *Store) PrunePeerCatalogLibraries(ctx context.Context, peerNode identity.NodeID, allowedLibs map[identity.LibraryID]bool) ([]identity.MediaID, error) {
	tx, err := s.catalogDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	rows, err := tx.QueryContext(ctx, `SELECT media_id, library_id FROM catalog_entries WHERE node_id = ?`, string(peerNode))
	if err != nil {
		return nil, err
	}
	type pair struct {
		mid string
		lid string
	}
	var toDelete []pair
	touched := map[string]bool{}
	for rows.Next() {
		var p pair
		if err := rows.Scan(&p.mid, &p.lid); err != nil {
			_ = rows.Close()
			return nil, err
		}
		if !allowedLibs[identity.LibraryID(p.lid)] {
			toDelete = append(toDelete, p)
			touched[p.mid] = true
		}
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	for _, p := range toDelete {
		if _, err := tx.ExecContext(ctx, `DELETE FROM catalog_entries WHERE node_id = ? AND media_id = ? AND library_id = ?`, string(peerNode), p.mid, p.lid); err != nil {
			return nil, err
		}
	}
	var removedForPeer []identity.MediaID
	for mid := range touched {
		if err := s.rebuildCatalogFTSTx(ctx, tx, mid); err != nil {
			return nil, err
		}
		var remain int
		_ = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM catalog_entries WHERE node_id = ? AND media_id = ? AND deleted = 0`, string(peerNode), mid).Scan(&remain)
		if remain == 0 {
			removedForPeer = append(removedForPeer, identity.MediaID(mid))
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	if len(removedForPeer) > 0 {
		_ = s.PurgePeerMetadataCacheForMedia(ctx, peerNode, removedForPeer)
	}
	return removedForPeer, nil
}

// ReplacePeerCatalogFromSnapshot reconciles peerNode's cached catalog_entries
// against a complete set of active entries (pruning any stale entries absent
// from the snapshot) and updates its cursor atomically.
func (s *Store) ReplacePeerCatalogFromSnapshot(ctx context.Context, peerNode identity.NodeID, entries []CatalogEntry, maxSeq, permVersion int64, allowedLibs []identity.LibraryID, snapshotHash string) ([]identity.MediaID, error) {
	tx, err := s.catalogDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	prevMids := map[string]bool{}
	if rows, err := tx.QueryContext(ctx, `SELECT DISTINCT media_id FROM catalog_entries WHERE node_id = ?`, string(peerNode)); err == nil {
		for rows.Next() {
			var mid string
			if rows.Scan(&mid) == nil {
				prevMids[mid] = true
			}
		}
		_ = rows.Close()
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM catalog_entries WHERE node_id = ?`, string(peerNode)); err != nil {
		return nil, err
	}
	now := s.nowUnix()
	nextMids := map[string]bool{}
	for _, e := range entries {
		if e.Deleted || !identity.ValidID(string(e.MediaID)) {
			continue
		}
		upd := e.UpdatedAt.UTC().Unix()
		if e.UpdatedAt.IsZero() {
			upd = now
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO catalog_entries (media_id, node_id, library_id, sync_group_id, namespace, code, availability, metadata_revision, seq, deleted, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?)`,
			string(e.MediaID), string(peerNode), string(e.LibraryID), e.SyncGroupID, e.Namespace, e.Code, e.Availability, e.MetadataRevision, e.Seq, upd,
		); err != nil {
			return nil, err
		}
		nextMids[string(e.MediaID)] = true
		if e.Seq > maxSeq {
			maxSeq = e.Seq
		}
	}
	allMids := map[string]bool{}
	var removed []identity.MediaID
	for m := range prevMids {
		allMids[m] = true
		if !nextMids[m] {
			removed = append(removed, identity.MediaID(m))
		}
	}
	for m := range nextMids {
		allMids[m] = true
	}
	for m := range allMids {
		if err := s.rebuildCatalogFTSTx(ctx, tx, m); err != nil {
			return nil, err
		}
	}
	rawLibs := make([]string, len(allowedLibs))
	for i, id := range allowedLibs {
		rawLibs[i] = string(id)
	}
	sort.Strings(rawLibs)
	libsJSON, _ := json.Marshal(rawLibs)
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO peer_cursors (node_id, last_seq, last_sync_at, online, perm_version, last_snapshot_hash, allowed_libs_json)
		VALUES (?, ?, ?, 1, ?, ?, ?)
		ON CONFLICT (node_id) DO UPDATE SET
			last_seq           = excluded.last_seq,
			last_sync_at       = excluded.last_sync_at,
			online             = 1,
			perm_version       = excluded.perm_version,
			last_snapshot_hash = excluded.last_snapshot_hash,
			allowed_libs_json  = excluded.allowed_libs_json`,
		string(peerNode), maxSeq, now, permVersion, snapshotHash, string(libsJSON),
	); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	if len(removed) > 0 {
		_ = s.PurgePeerMetadataCacheForMedia(ctx, peerNode, removed)
	}
	return removed, nil
}

// SetPeerOnline updates a peer node's live online flag without deleting its
// cached catalog entries (offline nodes remain browsable but marked offline).
func (s *Store) SetPeerOnline(ctx context.Context, peerNode identity.NodeID, online bool) error {
	onlineInt := 0
	if online {
		onlineInt = 1
	}
	_, err := s.catalogDB.ExecContext(ctx, `
		INSERT INTO peer_cursors (node_id, last_seq, last_sync_at, online)
		VALUES (?, 0, ?, ?)
		ON CONFLICT (node_id) DO UPDATE SET online = excluded.online WHERE peer_cursors.online <> excluded.online`,
		string(peerNode), s.nowUnix(), onlineInt,
	)
	return err
}

// RevokePeer removes all catalog entries, cursors, and cached remote metadata
// belonging to a revoked peer node.
// Side effects: purges rows for peerNode from both catalog.db and media.db.
func (s *Store) RevokePeer(ctx context.Context, peerNode identity.NodeID) error {
	tx, err := s.catalogDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	rows, err := tx.QueryContext(ctx, `SELECT DISTINCT media_id FROM catalog_entries WHERE node_id = ?`, string(peerNode))
	if err != nil {
		return err
	}
	var affected []string
	for rows.Next() {
		var mid string
		if err := rows.Scan(&mid); err != nil {
			_ = rows.Close()
			return err
		}
		affected = append(affected, mid)
	}
	if err := rows.Close(); err != nil {
		return err
	}

	if _, err := tx.ExecContext(ctx, `DELETE FROM catalog_entries WHERE node_id = ?`, string(peerNode)); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM peer_cursors WHERE node_id = ?`, string(peerNode)); err != nil {
		return err
	}
	for _, mid := range affected {
		if err := s.rebuildCatalogFTSTx(ctx, tx, mid); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	return s.PurgePeerMetadataCache(ctx, peerNode)
}

// ChangesSince returns incremental catalog entries for nodeID with seq > afterSeq
// ordered by seq ascending, capped by limit.
func (s *Store) ChangesSince(ctx context.Context, nodeID identity.NodeID, afterSeq int64, limit int) ([]CatalogEntry, error) {
	if limit <= 0 || limit > 1000 {
		limit = 200
	}
	rows, err := s.catalogDB.QueryContext(ctx, `
		SELECT media_id, node_id, library_id, sync_group_id, namespace, code, availability, metadata_revision, seq, deleted, updated_at
		FROM catalog_entries
		WHERE node_id = ? AND seq > ?
		ORDER BY seq ASC
		LIMIT ?`,
		string(nodeID), afterSeq, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []CatalogEntry
	for rows.Next() {
		var e CatalogEntry
		var delInt int
		var upd int64
		if err := rows.Scan(&e.MediaID, &e.NodeID, &e.LibraryID, &e.SyncGroupID, &e.Namespace, &e.Code, &e.Availability, &e.MetadataRevision, &e.Seq, &delInt, &upd); err != nil {
			return nil, err
		}
		e.Deleted = delInt != 0
		e.UpdatedAt = time.Unix(upd, 0).UTC()
		out = append(out, e)
	}
	return out, rows.Err()
}

// ChangesSinceForLibraries filters nodeID's catalog_entries in SQL to
// allowedLibs BEFORE applying LIMIT so unshared entries between shared works
// can never starve or stall incremental sync pagination.
// Returns matching entries, nextSeq (the highest seq scanned or overall node
// maxSeq when hasMore is false), hasMore, and any error.
func (s *Store) ChangesSinceForLibraries(ctx context.Context, nodeID identity.NodeID, afterSeq int64, limit int, allowedLibs []identity.LibraryID) ([]CatalogEntry, int64, bool, error) {
	if limit <= 0 || limit > 1000 {
		limit = 500
	}
	var headSeq int64
	_ = s.catalogDB.QueryRowContext(ctx, `SELECT COALESCE(MAX(seq), 0) FROM catalog_entries WHERE node_id = ?`, string(nodeID)).Scan(&headSeq)
	if len(allowedLibs) == 0 {
		if headSeq < afterSeq {
			headSeq = afterSeq
		}
		return []CatalogEntry{}, headSeq, false, nil
	}
	placeholders := make([]string, len(allowedLibs))
	args := make([]any, 0, len(allowedLibs)+3)
	args = append(args, string(nodeID), afterSeq)
	for i, lid := range allowedLibs {
		placeholders[i] = "?"
		args = append(args, string(lid))
	}
	args = append(args, limit+1)
	rows, err := s.catalogDB.QueryContext(ctx, `
		SELECT media_id, node_id, library_id, sync_group_id, namespace, code, availability, metadata_revision, seq, deleted, updated_at
		FROM catalog_entries
		WHERE node_id = ? AND seq > ? AND library_id IN (`+strings.Join(placeholders, ",")+`)
		ORDER BY seq ASC
		LIMIT ?`, args...)
	if err != nil {
		return nil, afterSeq, false, err
	}
	defer rows.Close()
	out := make([]CatalogEntry, 0, limit)
	for rows.Next() {
		var e CatalogEntry
		var delInt int
		var upd int64
		if err := rows.Scan(&e.MediaID, &e.NodeID, &e.LibraryID, &e.SyncGroupID, &e.Namespace, &e.Code, &e.Availability, &e.MetadataRevision, &e.Seq, &delInt, &upd); err != nil {
			return nil, afterSeq, false, err
		}
		e.Deleted = delInt != 0
		e.UpdatedAt = time.Unix(upd, 0).UTC()
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, afterSeq, false, err
	}
	hasMore := false
	if len(out) > limit {
		hasMore = true
		out = out[:limit]
	}
	nextSeq := afterSeq
	if len(out) > 0 && out[len(out)-1].Seq > nextSeq {
		nextSeq = out[len(out)-1].Seq
	}
	if !hasMore && headSeq > nextSeq {
		nextSeq = headSeq
	}
	return out, nextSeq, hasMore, nil
}

// ActiveCatalogSnapshot returns all non-deleted catalog entries for nodeID
// inside allowedLibs, ordered deterministically by (library_id, media_id).
func (s *Store) ActiveCatalogSnapshot(ctx context.Context, nodeID identity.NodeID, allowedLibs []identity.LibraryID) ([]CatalogEntry, int64, error) {
	var headSeq int64
	_ = s.catalogDB.QueryRowContext(ctx, `SELECT COALESCE(MAX(seq), 0) FROM catalog_entries WHERE node_id = ?`, string(nodeID)).Scan(&headSeq)
	if len(allowedLibs) == 0 {
		return []CatalogEntry{}, headSeq, nil
	}
	placeholders := make([]string, len(allowedLibs))
	args := make([]any, 0, len(allowedLibs)+1)
	args = append(args, string(nodeID))
	for i, lid := range allowedLibs {
		placeholders[i] = "?"
		args = append(args, string(lid))
	}
	rows, err := s.catalogDB.QueryContext(ctx, `
		SELECT media_id, node_id, library_id, sync_group_id, namespace, code, availability, metadata_revision, seq, deleted, updated_at
		FROM catalog_entries
		WHERE node_id = ? AND deleted = 0 AND library_id IN (`+strings.Join(placeholders, ",")+`)
		ORDER BY library_id ASC, media_id ASC`, args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	var out []CatalogEntry
	for rows.Next() {
		var e CatalogEntry
		var delInt int
		var upd int64
		if err := rows.Scan(&e.MediaID, &e.NodeID, &e.LibraryID, &e.SyncGroupID, &e.Namespace, &e.Code, &e.Availability, &e.MetadataRevision, &e.Seq, &delInt, &upd); err != nil {
			return nil, 0, err
		}
		e.Deleted = delInt != 0
		e.UpdatedAt = time.Unix(upd, 0).UTC()
		out = append(out, e)
	}
	return out, headSeq, rows.Err()
}

// CatalogManifestHash computes a deterministic SHA-256 digest over all active
// catalog_entries for nodeID in allowedLibs so peers can verify snapshot
// consistency without exchanging titles, covers, or paths.
func (s *Store) CatalogManifestHash(ctx context.Context, nodeID identity.NodeID, allowedLibs []identity.LibraryID) (string, int, int64, error) {
	entries, headSeq, err := s.ActiveCatalogSnapshot(ctx, nodeID, allowedLibs)
	if err != nil {
		return "", 0, 0, err
	}
	h := sha256.New()
	for _, e := range entries {
		fmt.Fprintf(h, "%s|%s|%s|%s|%d|%d\n", e.LibraryID, e.MediaID, e.Namespace, e.Code, e.Availability, e.MetadataRevision)
	}
	return hex.EncodeToString(h.Sum(nil)), len(entries), headSeq, nil
}

// LocalCatalogHashForPeer computes the deterministic SHA-256 digest of all
// active entries currently cached for peerNode across allowedLibs.
func (s *Store) LocalCatalogHashForPeer(ctx context.Context, peerNode identity.NodeID, allowedLibs []identity.LibraryID) (string, int, error) {
	hash, cnt, _, err := s.CatalogManifestHash(ctx, peerNode, allowedLibs)
	return hash, cnt, err
}

// QueryGlobalCatalog returns one deduplicated page of works from catalog.db,
// loading only the requested page slice.
func (s *Store) QueryGlobalCatalog(ctx context.Context, q CatalogQuery) (CatalogPage, error) {
	page := q.Page
	if page < 1 {
		page = 1
	}
	size := q.PageSize
	if size <= 0 {
		size = 48
	}
	if size > 100 {
		size = 100
	}
	offset := (page - 1) * size

	where := []string{"ce.deleted = 0"}
	var args []any

	if q.NodeID != "" {
		where = append(where, `ce.node_id = ?`)
		args = append(args, string(q.NodeID))
	}
	if q.LibraryID != "" {
		where = append(where, `ce.library_id = ?`)
		args = append(args, string(q.LibraryID))
	}
	if trimmed := strings.TrimSpace(q.Query); trimmed != "" {
		like := "%" + strings.ToUpper(trimmed) + "%"
		where = append(where, `(UPPER(ce.code) LIKE ? OR ce.media_id IN (SELECT media_id FROM catalog_fts WHERE catalog_fts MATCH ?))`)
		args = append(args, like, ftsQuote(trimmed))
	}

	having := ""
	switch q.Scope {
	case "local":
		having = "HAVING local_avail > 0"
	case "remote":
		having = "HAVING local_avail = 0 AND (online_peers > 0 OR offline_peers > 0)"
	}
	if q.PlayableOnly {
		if having == "" {
			having = "HAVING 1"
		}
		having += " AND (local_avail > 0 OR online_peers > 0)"
	}

	baseCTE := fmt.Sprintf(`
		WITH agg AS (
			SELECT
				ce.media_id,
				MAX(ce.namespace) AS namespace,
				MAX(ce.code) AS code,
				MAX(CASE WHEN ce.node_id = ? AND ce.availability = 1 THEN 1 ELSE 0 END) AS local_avail,
				COUNT(DISTINCT CASE WHEN ce.node_id != ? AND ce.availability = 1 AND COALESCE(pc.online, 0) = 1 THEN ce.node_id END) AS online_peers,
				COUNT(DISTINCT CASE WHEN ce.node_id != ? AND COALESCE(pc.online, 0) = 0 THEN ce.node_id END) AS offline_peers,
				MAX(ce.metadata_revision) AS metadata_revision,
				MAX(ce.updated_at) AS updated_at
			FROM catalog_entries ce
			LEFT JOIN peer_cursors pc ON pc.node_id = ce.node_id
			WHERE %s
			GROUP BY ce.media_id
			%s
		)`, strings.Join(where, " AND "), having)

	fullArgs := append([]any{string(s.localNode), string(s.localNode), string(s.localNode)}, args...)

	var total int
	order := ` ORDER BY updated_at DESC, code ASC, media_id ASC LIMIT ? OFFSET ?`
	pageArgs := append(append([]any{}, fullArgs...), size, offset)
	if q.RequireMatch || q.Sort != "" {
		ids, count, err := s.libraryWindow(ctx, baseCTE, fullArgs, q, offset, size)
		if err != nil {
			return CatalogPage{}, err
		}
		total = count
		if len(ids) == 0 {
			return CatalogPage{Page: page, Size: size, Total: total}, nil
		}
		window, _ := json.Marshal(ids)
		order = ` JOIN json_each(?) AS page ON page.value=agg.media_id ORDER BY page.key`
		pageArgs = append(fullArgs, string(window))
	} else if err := s.catalogDB.QueryRowContext(ctx, baseCTE+` SELECT COUNT(*) FROM agg`, fullArgs...).Scan(&total); err != nil {
		return CatalogPage{}, err
	}

	rows, err := s.catalogDB.QueryContext(ctx, baseCTE+`
		SELECT media_id, namespace, code, local_avail, online_peers, offline_peers, metadata_revision, updated_at
		FROM agg`+order, pageArgs...)
	if err != nil {
		return CatalogPage{}, err
	}
	defer rows.Close()

	items := make([]GlobalCatalogItem, 0, size)
	for rows.Next() {
		var it GlobalCatalogItem
		var localAvail int
		var upd int64
		if err := rows.Scan(&it.MediaID, &it.Namespace, &it.Code, &localAvail, &it.OnlinePeerCount, &it.OfflinePeerCount, &it.MetadataRevision, &upd); err != nil {
			return CatalogPage{}, err
		}
		it.LocalAvailable = localAvail != 0
		it.UpdatedAt = time.Unix(upd, 0).UTC()
		items = append(items, it)
	}
	if err := rows.Err(); err != nil {
		return CatalogPage{}, err
	}
	return CatalogPage{Items: items, Total: total, Page: page, Size: size}, nil
}

// QueryGlobalCatalogByIDs returns deduplicated availability summaries from
// catalog.db for the requested MediaIDs, optionally restricted to entries on
// nodeID.
// Inputs: ctx, candidate ids, and optional nodeID filter (empty for all nodes).
// Returns: map keyed by MediaID and any database error.
func (s *Store) QueryGlobalCatalogByIDs(ctx context.Context, ids []identity.MediaID, nodeID identity.NodeID) (map[identity.MediaID]GlobalCatalogItem, error) {
	out := map[identity.MediaID]GlobalCatalogItem{}
	if len(ids) == 0 {
		return out, nil
	}
	seen := make(map[identity.MediaID]bool, len(ids))
	uniq := make([]identity.MediaID, 0, len(ids))
	for _, id := range ids {
		if id == "" || seen[id] {
			continue
		}
		seen[id] = true
		uniq = append(uniq, id)
	}
	if len(uniq) == 0 {
		return out, nil
	}

	const chunkSize = 400
	for start := 0; start < len(uniq); start += chunkSize {
		end := min(start+chunkSize, len(uniq))
		chunk := uniq[start:end]
		placeholders := make([]string, len(chunk))
		args := make([]any, 0, 3+len(chunk)+1)
		args = append(args, string(s.localNode), string(s.localNode), string(s.localNode))
		for i, id := range chunk {
			placeholders[i] = "?"
			args = append(args, string(id))
		}
		nodeCond := ""
		if nodeID != "" {
			nodeCond = " AND ce.node_id = ?"
			args = append(args, string(nodeID))
		}
		rows, err := s.catalogDB.QueryContext(ctx, `
			SELECT
				ce.media_id,
				MAX(ce.namespace) AS namespace,
				MAX(ce.code) AS code,
				MAX(CASE WHEN ce.node_id = ? AND ce.availability = 1 THEN 1 ELSE 0 END) AS local_avail,
				COUNT(DISTINCT CASE WHEN ce.node_id != ? AND ce.availability = 1 AND COALESCE(pc.online, 0) = 1 THEN ce.node_id END) AS online_peers,
				COUNT(DISTINCT CASE WHEN ce.node_id != ? AND COALESCE(pc.online, 0) = 0 THEN ce.node_id END) AS offline_peers,
				MAX(ce.metadata_revision) AS metadata_revision,
				MAX(ce.updated_at) AS updated_at
			FROM catalog_entries ce
			LEFT JOIN peer_cursors pc ON pc.node_id = ce.node_id
			WHERE ce.deleted = 0 AND ce.media_id IN (`+strings.Join(placeholders, ",")+`)`+nodeCond+`
			GROUP BY ce.media_id`, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var it GlobalCatalogItem
			var localAvail int
			var upd int64
			if err := rows.Scan(&it.MediaID, &it.Namespace, &it.Code, &localAvail, &it.OnlinePeerCount, &it.OfflinePeerCount, &it.MetadataRevision, &upd); err != nil {
				_ = rows.Close()
				return nil, err
			}
			it.LocalAvailable = localAvail != 0
			it.UpdatedAt = time.Unix(upd, 0).UTC()
			out[it.MediaID] = it
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		_ = rows.Close()
	}
	return out, nil
}

// PeerStats returns total and online remote peer counts from catalog.db.
func (s *Store) PeerStats(ctx context.Context) (PeerStats, error) {
	var st PeerStats
	err := s.catalogDB.QueryRowContext(ctx, `
		SELECT COUNT(*), COALESCE(SUM(CASE WHEN online = 1 THEN 1 ELSE 0 END), 0)
		FROM peer_cursors`).Scan(&st.TotalPeers, &st.OnlinePeers)
	return st, err
}

// CatalogCounts returns deduplicated global work count and local work count.
func (s *Store) CatalogCounts(ctx context.Context) (globalWorks, localWorks int, err error) {
	if err = s.catalogDB.QueryRowContext(ctx, `SELECT COUNT(DISTINCT media_id) FROM catalog_entries WHERE deleted = 0`).Scan(&globalWorks); err != nil {
		return 0, 0, err
	}
	if err = s.catalogDB.QueryRowContext(ctx, `SELECT COUNT(DISTINCT media_id) FROM catalog_entries WHERE deleted = 0 AND node_id = ?`, string(s.localNode)).Scan(&localWorks); err != nil {
		return 0, 0, err
	}
	return globalWorks, localWorks, nil
}

func nextNodeSeqTx(ctx context.Context, tx *sql.Tx, nodeID identity.NodeID) (int64, error) {
	var seq int64
	err := tx.QueryRowContext(ctx, `
		INSERT INTO node_seq (node_id, seq) VALUES (?, 1)
		ON CONFLICT (node_id) DO UPDATE SET seq = node_seq.seq + 1
		RETURNING seq`, string(nodeID)).Scan(&seq)
	return seq, err
}

func syncCatalogFTSTx(ctx context.Context, tx *sql.Tx, mediaID, namespace, code string) error {
	if _, err := tx.ExecContext(ctx, `DELETE FROM catalog_fts WHERE media_id = ?`, mediaID); err != nil {
		return err
	}
	if code == "" {
		return nil
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO catalog_fts (media_id, namespace, code) VALUES (?, ?, ?)`, mediaID, namespace, code)
	return err
}

func pruneCatalogFTSTx(ctx context.Context, tx *sql.Tx, mediaID string) error {
	var active int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM catalog_entries WHERE media_id = ? AND deleted = 0`, mediaID).Scan(&active); err != nil {
		return err
	}
	if active == 0 {
		_, err := tx.ExecContext(ctx, `DELETE FROM catalog_fts WHERE media_id = ?`, mediaID)
		return err
	}
	return nil
}

func (s *Store) rebuildCatalogFTSTx(ctx context.Context, tx *sql.Tx, mediaID string) error {
	if _, err := tx.ExecContext(ctx, `DELETE FROM catalog_fts WHERE media_id = ?`, mediaID); err != nil {
		return err
	}
	// Pick the canonical surviving row: prefer local node, then highest metadata_revision, then highest seq.
	var ns, code string
	err := tx.QueryRowContext(ctx, `
		SELECT namespace, code FROM catalog_entries
		WHERE media_id = ? AND deleted = 0 AND code != ''
		ORDER BY CASE WHEN node_id = ? THEN 1 ELSE 0 END DESC, metadata_revision DESC, seq DESC
		LIMIT 1`, mediaID, string(s.localNode)).Scan(&ns, &code)
	if errors.Is(err, sql.ErrNoRows) || code == "" {
		return nil
	}
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO catalog_fts (media_id, namespace, code) VALUES (?, ?, ?)`, mediaID, ns, code)
	return err
}

func ftsQuote(s string) string {
	return `"` + strings.ReplaceAll(strings.TrimSpace(s), `"`, `""`) + `"`
}
