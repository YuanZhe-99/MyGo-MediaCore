package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
)

// FavoriteRecord holds a user's favorite flag (with explicit tombstone), star
// rating, and note for a Work in userdata.db.
type FavoriteRecord struct {
	MediaID    identity.MediaID
	Favored    bool
	Rating     int
	Note       string
	LogicalRev int64
	DeviceID   identity.NodeID
	UpdatedAt  time.Time
}

// EditionProgress holds playback progress strictly scoped to one EditionID.
// Notes: RewatchEpoch and LogicalRev allow deterministic sync without blindly
// taking max(position_ms) across rewatches or different cuts.
type EditionProgress struct {
	EditionID    identity.EditionID
	MediaID      identity.MediaID
	PositionMs   int64
	DurationMs   int64
	Completed    bool
	PlayCount    int
	RewatchEpoch int
	LogicalRev   int64
	DeviceID     identity.NodeID
	LastPlayedAt time.Time
}

// WatchHistoryEntry is one timestamped playback event in userdata.db.
type WatchHistoryEntry struct {
	EventID    string
	MediaID    identity.MediaID
	EditionID  identity.EditionID
	PositionMs int64
	PlayedAt   time.Time
	DeviceID   identity.NodeID
	LogicalRev int64
	UpdatedAt  time.Time
	Deleted    bool
}

// EditionProgressOptions configures optional behavior of
// RecordEditionProgressWithOpts.
type EditionProgressOptions struct {
	// ForceFlush bypasses the early no-op check and userdata_oplog throttle so
	// callers (e.g. pause, close, complete) immediately persist and enqueue an op.
	ForceFlush bool
}

var userdataMigrations = []migration{
	{
		version: 1,
		sql: `
CREATE TABLE favorites (
	media_id    TEXT PRIMARY KEY,
	favored     INTEGER NOT NULL DEFAULT 0,
	rating      INTEGER NOT NULL DEFAULT 0,
	note        TEXT NOT NULL DEFAULT '',
	logical_rev INTEGER NOT NULL DEFAULT 1,
	device_id   TEXT NOT NULL,
	updated_at  INTEGER NOT NULL
);

CREATE TABLE edition_progress (
	edition_id     TEXT PRIMARY KEY,
	media_id       TEXT NOT NULL,
	position_ms    INTEGER NOT NULL DEFAULT 0,
	duration_ms    INTEGER NOT NULL DEFAULT 0,
	completed      INTEGER NOT NULL DEFAULT 0,
	play_count     INTEGER NOT NULL DEFAULT 0,
	rewatch_epoch  INTEGER NOT NULL DEFAULT 0,
	logical_rev    INTEGER NOT NULL DEFAULT 1,
	device_id      TEXT NOT NULL,
	last_played_at INTEGER NOT NULL
);

CREATE INDEX idx_edition_progress_media ON edition_progress (media_id);
CREATE INDEX idx_edition_progress_last ON edition_progress (last_played_at DESC);

CREATE TABLE watch_history (
	event_id    TEXT PRIMARY KEY,
	media_id    TEXT NOT NULL,
	edition_id  TEXT NOT NULL,
	position_ms INTEGER NOT NULL,
	played_at   INTEGER NOT NULL,
	device_id   TEXT NOT NULL
);

CREATE INDEX idx_watch_history_played ON watch_history (played_at DESC);

CREATE TABLE custom_lists (
	list_id    TEXT PRIMARY KEY,
	name       TEXT NOT NULL,
	created_at INTEGER NOT NULL,
	updated_at INTEGER NOT NULL
);

CREATE TABLE custom_list_items (
	list_id  TEXT NOT NULL REFERENCES custom_lists(list_id) ON DELETE CASCADE,
	media_id TEXT NOT NULL,
	added_at INTEGER NOT NULL,
	PRIMARY KEY (list_id, media_id)
);

CREATE TABLE userdata_oplog (
	seq         INTEGER PRIMARY KEY AUTOINCREMENT,
	entity_kind TEXT NOT NULL,
	entity_id   TEXT NOT NULL,
	op_json     TEXT NOT NULL,
	device_id   TEXT NOT NULL,
	logical_rev INTEGER NOT NULL,
	created_at  INTEGER NOT NULL
);
`,
	},
	{
		version: 2,
		sql: `
CREATE TABLE userdata_peer_cursors (
	node_id      TEXT PRIMARY KEY,
	last_seq     INTEGER NOT NULL DEFAULT 0,
	last_sync_at INTEGER NOT NULL DEFAULT 0
);
`,
	},
	{
		version: 3,
		sql: `
ALTER TABLE userdata_peer_cursors ADD COLUMN last_push_seq INTEGER NOT NULL DEFAULT 0;

CREATE TABLE IF NOT EXISTS imported_progress_state (
	source_type     TEXT NOT NULL,
	source_instance TEXT NOT NULL,
	external_id     TEXT NOT NULL,
	edition_id      TEXT NOT NULL,
	position_ms     INTEGER NOT NULL DEFAULT 0,
	duration_ms     INTEGER NOT NULL DEFAULT 0,
	completed       INTEGER NOT NULL DEFAULT 0,
	play_count      INTEGER NOT NULL DEFAULT 0,
	imported_at     INTEGER NOT NULL,
	PRIMARY KEY (source_type, source_instance, external_id)
);

ALTER TABLE custom_lists ADD COLUMN logical_rev INTEGER NOT NULL DEFAULT 1;
ALTER TABLE custom_lists ADD COLUMN device_id TEXT NOT NULL DEFAULT '';
ALTER TABLE custom_lists ADD COLUMN deleted INTEGER NOT NULL DEFAULT 0;
ALTER TABLE custom_list_items ADD COLUMN logical_rev INTEGER NOT NULL DEFAULT 1;
ALTER TABLE custom_list_items ADD COLUMN device_id TEXT NOT NULL DEFAULT '';
ALTER TABLE custom_list_items ADD COLUMN deleted INTEGER NOT NULL DEFAULT 0;
`,
	},
	{
		version: 4,
		sql: `
ALTER TABLE userdata_peer_cursors ADD COLUMN pull_perm_version INTEGER NOT NULL DEFAULT 0;
ALTER TABLE userdata_peer_cursors ADD COLUMN pull_scope_hash TEXT NOT NULL DEFAULT '';
ALTER TABLE userdata_peer_cursors ADD COLUMN push_scope_hash TEXT NOT NULL DEFAULT '';
`,
	},
	{
		version: 5,
		sql: `
CREATE INDEX IF NOT EXISTS idx_watch_history_dev_played ON watch_history (device_id, played_at DESC);

DELETE FROM watch_history
WHERE event_id NOT LIKE 'imp:%'
  AND event_id IN (
      SELECT event_id FROM (
          SELECT event_id, media_id, edition_id, played_at,
                 LEAD(media_id) OVER w AS nm,
                 LEAD(edition_id) OVER w AS ne,
                 LEAD(played_at) OVER w AS np
          FROM watch_history
          WHERE event_id NOT LIKE 'imp:%'
          WINDOW w AS (PARTITION BY device_id ORDER BY played_at ASC, event_id ASC)
      )
      WHERE nm = media_id AND ne = edition_id AND np - played_at <= 1800
  );

ALTER TABLE watch_history ADD COLUMN deleted INTEGER NOT NULL DEFAULT 0;
ALTER TABLE watch_history ADD COLUMN logical_rev INTEGER NOT NULL DEFAULT 1;
ALTER TABLE watch_history ADD COLUMN updated_at INTEGER NOT NULL DEFAULT 0;
UPDATE watch_history SET updated_at = played_at WHERE updated_at = 0;
`,
	},
}

// SetFavorite updates a work's favorite flag (preserving explicit unfavorite
// tombstones), star rating (0–5), and note in userdata.db and appends to the
// operation log.
func (s *Store) SetFavorite(ctx context.Context, mediaID identity.MediaID, favored bool, rating int, note string) (FavoriteRecord, error) {
	if !identity.ValidID(string(mediaID)) {
		return FavoriteRecord{}, fmt.Errorf("storage: invalid mediaID %q", mediaID)
	}
	if rating < 0 {
		rating = 0
	}
	if rating > 5 {
		rating = 5
	}
	tx, err := s.userdataDB.BeginTx(ctx, nil)
	if err != nil {
		return FavoriteRecord{}, err
	}
	defer tx.Rollback()

	var rev int64
	_ = tx.QueryRowContext(ctx, `SELECT logical_rev FROM favorites WHERE media_id = ?`, string(mediaID)).Scan(&rev)
	rev++
	now := s.nowUnix()

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO favorites (media_id, favored, rating, note, logical_rev, device_id, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (media_id) DO UPDATE SET
			favored     = excluded.favored,
			rating      = excluded.rating,
			note        = excluded.note,
			logical_rev = excluded.logical_rev,
			device_id   = excluded.device_id,
			updated_at  = excluded.updated_at`,
		string(mediaID), boolInt(favored), rating, note, rev, string(s.localNode), now,
	); err != nil {
		return FavoriteRecord{}, err
	}

	op, _ := json.Marshal(map[string]any{
		"favored": favored,
		"rating":  rating,
		"note":    note,
	})
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO userdata_oplog (entity_kind, entity_id, op_json, device_id, logical_rev, created_at)
		VALUES ('favorite', ?, ?, ?, ?, ?)`,
		string(mediaID), string(op), string(s.localNode), rev, now,
	); err != nil {
		return FavoriteRecord{}, err
	}
	if err := tx.Commit(); err != nil {
		return FavoriteRecord{}, err
	}
	return FavoriteRecord{
		MediaID:    mediaID,
		Favored:    favored,
		Rating:     rating,
		Note:       note,
		LogicalRev: rev,
		DeviceID:   s.localNode,
		UpdatedAt:  time.Unix(now, 0).UTC(),
	}, nil
}

// GetFavorite returns the favorite record for mediaID, or a zero record with
// Favored=false if not yet recorded.
func (s *Store) GetFavorite(ctx context.Context, mediaID identity.MediaID) (FavoriteRecord, error) {
	var r FavoriteRecord
	var fav int
	var upd int64
	err := s.userdataDB.QueryRowContext(ctx, `
		SELECT media_id, favored, rating, note, logical_rev, device_id, updated_at
		FROM favorites WHERE media_id = ?`, string(mediaID)).Scan(
		&r.MediaID, &fav, &r.Rating, &r.Note, &r.LogicalRev, &r.DeviceID, &upd,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return FavoriteRecord{MediaID: mediaID}, nil
	}
	if err != nil {
		return FavoriteRecord{}, err
	}
	r.Favored = fav != 0
	r.UpdatedAt = time.Unix(upd, 0).UTC()
	return r, nil
}

// ListFavorites returns active favored records paginated by limit and offset.
func (s *Store) ListFavorites(ctx context.Context, limit, offset int) ([]FavoriteRecord, int, error) {
	if limit <= 0 || limit > 100 {
		limit = 48
	}
	if offset < 0 {
		offset = 0
	}
	var total int
	if err := s.userdataDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM favorites WHERE favored = 1`).Scan(&total); err != nil {
		return nil, 0, err
	}
	rows, err := s.userdataDB.QueryContext(ctx, `
		SELECT media_id, favored, rating, note, logical_rev, device_id, updated_at
		FROM favorites WHERE favored = 1
		ORDER BY updated_at DESC, media_id ASC
		LIMIT ? OFFSET ?`, limit, offset)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	var out []FavoriteRecord
	for rows.Next() {
		var r FavoriteRecord
		var fav int
		var upd int64
		if err := rows.Scan(&r.MediaID, &fav, &r.Rating, &r.Note, &r.LogicalRev, &r.DeviceID, &upd); err != nil {
			return nil, 0, err
		}
		r.Favored = fav != 0
		r.UpdatedAt = time.Unix(upd, 0).UTC()
		out = append(out, r)
	}
	return out, total, rows.Err()
}

// ListAllFavorites returns all active favored records ordered newest-first for
// cross-DB filtering and pagination in core.
func (s *Store) ListAllFavorites(ctx context.Context) ([]FavoriteRecord, error) {
	rows, err := s.userdataDB.QueryContext(ctx, `
		SELECT media_id, favored, rating, note, logical_rev, device_id, updated_at
		FROM favorites WHERE favored = 1
		ORDER BY updated_at DESC, media_id ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []FavoriteRecord
	for rows.Next() {
		var r FavoriteRecord
		var fav int
		var upd int64
		if err := rows.Scan(&r.MediaID, &fav, &r.Rating, &r.Note, &r.LogicalRev, &r.DeviceID, &upd); err != nil {
			return nil, err
		}
		r.Favored = fav != 0
		r.UpdatedAt = time.Unix(upd, 0).UTC()
		out = append(out, r)
	}
	return out, rows.Err()
}

const (
	watchHistoryCoalesceWindowSec = 1800   // 30 minutes
	progressOplogMinDeltaMs       = 15_000 // 15 seconds
	progressOplogMinIntervalSec   = 30     // 30 seconds
)

// RecordEditionProgress saves playback progress for one specific EditionID
// without affecting any other edition of the same work.
// Notes: Delegates to RecordEditionProgressWithOpts with default options
// (no-op skip when unchanged, 30-minute same-session watch_history coalescing,
// and throttled userdata_oplog emission).
func (s *Store) RecordEditionProgress(ctx context.Context, mediaID identity.MediaID, editionID identity.EditionID, positionMs, durationMs int64, completed bool) (EditionProgress, error) {
	return s.RecordEditionProgressWithOpts(ctx, mediaID, editionID, positionMs, durationMs, completed, EditionProgressOptions{})
}

// RecordEditionProgressWithOpts saves playback progress for one specific
// EditionID with optional forced oplog flushing.
// Notes:
//   - Returns immediately without writing or bumping revisions when position,
//     duration, and completed are unchanged (unless opts.ForceFlush is true).
//   - Reuses the latest non-deleted, non-imported local watch_history event_id
//     when it matches (mediaID, editionID) within 30 minutes, bumping its
//     logical_rev and updated_at.
//   - Prevents rapid back-and-forth scrubbing inside the same session from
//     incrementing rewatch_epoch or play_count more than once.
//   - Emits userdata_oplog unconditionally on first record, completion/rewatch/
//     play-count transitions, new session, or opts.ForceFlush; otherwise
//     throttles to |delta| >= 15s or dt >= 30s since the last emitted op.
func (s *Store) RecordEditionProgressWithOpts(ctx context.Context, mediaID identity.MediaID, editionID identity.EditionID, positionMs, durationMs int64, completed bool, opts EditionProgressOptions) (EditionProgress, error) {
	if !identity.ValidID(string(mediaID)) || !identity.ValidID(string(editionID)) {
		return EditionProgress{}, errors.New("storage: invalid mediaID or editionID")
	}
	if positionMs < 0 {
		positionMs = 0
	}
	tx, err := s.userdataDB.BeginTx(ctx, nil)
	if err != nil {
		return EditionProgress{}, err
	}
	defer tx.Rollback()

	var curPos, curDur, curRev, curLastPlayed int64
	var playCount, rewatchEpoch, prevCompleted int
	var curDev string
	err = tx.QueryRowContext(ctx, `
		SELECT position_ms, duration_ms, logical_rev, play_count, rewatch_epoch, completed, device_id, last_played_at
		FROM edition_progress WHERE edition_id = ?`, string(editionID)).Scan(
		&curPos, &curDur, &curRev, &playCount, &rewatchEpoch, &prevCompleted, &curDev, &curLastPlayed,
	)
	hasCur := err == nil
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return EditionProgress{}, err
	}
	if hasCur && curPos == positionMs && curDur == durationMs && (prevCompleted != 0) == completed && !opts.ForceFlush {
		return EditionProgress{
			EditionID:    editionID,
			MediaID:      mediaID,
			PositionMs:   curPos,
			DurationMs:   curDur,
			Completed:    prevCompleted != 0,
			PlayCount:    playCount,
			RewatchEpoch: rewatchEpoch,
			LogicalRev:   curRev,
			DeviceID:     identity.NodeID(curDev),
			LastPlayedAt: time.Unix(curLastPlayed, 0).UTC(),
		}, nil
	}

	now := s.nowUnix()
	var lastEvID, lastMediaID, lastEditionID string
	var lastPlayedAt, lastEvRev int64
	evErr := tx.QueryRowContext(ctx, `
		SELECT event_id, media_id, edition_id, played_at, logical_rev
		FROM watch_history
		WHERE device_id = ? AND deleted = 0
		ORDER BY played_at DESC, rowid DESC
		LIMIT 1`, string(s.localNode),
	).Scan(&lastEvID, &lastMediaID, &lastEditionID, &lastPlayedAt, &lastEvRev)
	if evErr != nil && !errors.Is(evErr, sql.ErrNoRows) {
		return EditionProgress{}, evErr
	}
	sameSession := evErr == nil &&
		!strings.HasPrefix(lastEvID, "imp:") &&
		lastMediaID == string(mediaID) &&
		lastEditionID == string(editionID) &&
		now-lastPlayedAt >= 0 &&
		now-lastPlayedAt <= watchHistoryCoalesceWindowSec

	prevPlayCount := playCount
	prevRewatchEpoch := rewatchEpoch
	curRev++
	if completed && prevCompleted == 0 {
		alreadyCompletedInSession := false
		if sameSession {
			var dummy int
			if qerr := tx.QueryRowContext(ctx, `
				SELECT 1 FROM userdata_oplog
				WHERE entity_kind = 'edition_progress' AND entity_id = ? AND device_id = ?
				  AND op_json LIKE ? AND op_json LIKE '%"completed":true%'
				LIMIT 1`,
				string(editionID), string(s.localNode), `%"eventId":"`+lastEvID+`"%`,
			).Scan(&dummy); qerr == nil {
				alreadyCompletedInSession = true
			}
		}
		if !alreadyCompletedInSession {
			playCount++
		}
	} else if !completed && prevCompleted == 1 && durationMs > 0 && positionMs < durationMs/4 && !sameSession {
		rewatchEpoch++
	}

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO edition_progress (edition_id, media_id, position_ms, duration_ms, completed, play_count, rewatch_epoch, logical_rev, device_id, last_played_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (edition_id) DO UPDATE SET
			position_ms    = excluded.position_ms,
			duration_ms    = excluded.duration_ms,
			completed      = excluded.completed,
			play_count     = excluded.play_count,
			rewatch_epoch  = excluded.rewatch_epoch,
			logical_rev    = excluded.logical_rev,
			device_id      = excluded.device_id,
			last_played_at = excluded.last_played_at`,
		string(editionID), string(mediaID), positionMs, durationMs, boolInt(completed), playCount, rewatchEpoch, curRev, string(s.localNode), now,
	); err != nil {
		return EditionProgress{}, err
	}

	var evID string
	var evRev int64
	if sameSession {
		evID = lastEvID
		evRev = lastEvRev + 1
		if _, err := tx.ExecContext(ctx, `
			UPDATE watch_history
			SET position_ms = ?, played_at = ?, logical_rev = logical_rev + 1, updated_at = ?
			WHERE event_id = ?`,
			positionMs, now, now, evID,
		); err != nil {
			return EditionProgress{}, err
		}
	} else {
		evID = string(identity.NewFileID())
		evRev = 1
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO watch_history (event_id, media_id, edition_id, position_ms, played_at, device_id, deleted, logical_rev, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, 0, 1, ?)`,
			evID, string(mediaID), string(editionID), positionMs, now, string(s.localNode), now,
		); err != nil {
			return EditionProgress{}, err
		}
	}

	emitOplog := !hasCur || opts.ForceFlush || !sameSession ||
		completed != (prevCompleted != 0) ||
		rewatchEpoch != prevRewatchEpoch ||
		playCount != prevPlayCount
	if !emitOplog {
		var lastOpJSON string
		var lastOpAt int64
		lerr := tx.QueryRowContext(ctx, `
			SELECT op_json, created_at FROM userdata_oplog
			WHERE entity_kind = 'edition_progress' AND entity_id = ? AND device_id = ?
			ORDER BY seq DESC LIMIT 1`,
			string(editionID), string(s.localNode),
		).Scan(&lastOpJSON, &lastOpAt)
		if errors.Is(lerr, sql.ErrNoRows) {
			emitOplog = true
		} else if lerr != nil {
			return EditionProgress{}, lerr
		} else {
			var prev struct {
				PositionMs int64 `json:"positionMs"`
			}
			_ = json.Unmarshal([]byte(lastOpJSON), &prev)
			delta := positionMs - prev.PositionMs
			if delta < 0 {
				delta = -delta
			}
			if delta >= progressOplogMinDeltaMs || now-lastOpAt >= progressOplogMinIntervalSec {
				emitOplog = true
			}
		}
	}

	if emitOplog {
		op, _ := json.Marshal(map[string]any{
			"mediaId":      string(mediaID),
			"positionMs":   positionMs,
			"durationMs":   durationMs,
			"completed":    completed,
			"playCount":    playCount,
			"rewatchEpoch": rewatchEpoch,
			"eventId":      evID,
			"eventRev":     evRev,
		})
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO userdata_oplog (entity_kind, entity_id, op_json, device_id, logical_rev, created_at)
			VALUES ('edition_progress', ?, ?, ?, ?, ?)`,
			string(editionID), string(op), string(s.localNode), curRev, now,
		); err != nil {
			return EditionProgress{}, err
		}
	}

	if err := tx.Commit(); err != nil {
		return EditionProgress{}, err
	}
	return EditionProgress{
		EditionID:    editionID,
		MediaID:      mediaID,
		PositionMs:   positionMs,
		DurationMs:   durationMs,
		Completed:    completed,
		PlayCount:    playCount,
		RewatchEpoch: rewatchEpoch,
		LogicalRev:   curRev,
		DeviceID:     s.localNode,
		LastPlayedAt: time.Unix(now, 0).UTC(),
	}, nil
}

// GetEditionProgress returns playback progress for one EditionID, or a zero
// record if that edition has never been played.
func (s *Store) GetEditionProgress(ctx context.Context, editionID identity.EditionID) (EditionProgress, error) {
	var p EditionProgress
	var comp int
	var last int64
	err := s.userdataDB.QueryRowContext(ctx, `
		SELECT edition_id, media_id, position_ms, duration_ms, completed, play_count, rewatch_epoch, logical_rev, device_id, last_played_at
		FROM edition_progress WHERE edition_id = ?`, string(editionID)).Scan(
		&p.EditionID, &p.MediaID, &p.PositionMs, &p.DurationMs, &comp, &p.PlayCount, &p.RewatchEpoch, &p.LogicalRev, &p.DeviceID, &last,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return EditionProgress{EditionID: editionID}, nil
	}
	if err != nil {
		return EditionProgress{}, err
	}
	p.Completed = comp != 0
	p.LastPlayedAt = time.Unix(last, 0).UTC()
	return p, nil
}

// ListMediaProgress returns all saved edition playback progress rows for
// mediaID ordered by most recently played first.
func (s *Store) ListMediaProgress(ctx context.Context, mediaID identity.MediaID) ([]EditionProgress, error) {
	if mediaID == "" {
		return nil, nil
	}
	rows, err := s.userdataDB.QueryContext(ctx, `
		SELECT edition_id, media_id, position_ms, duration_ms, completed, play_count, rewatch_epoch, logical_rev, device_id, last_played_at
		FROM edition_progress
		WHERE media_id = ?
		ORDER BY last_played_at DESC, logical_rev DESC`, string(mediaID))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []EditionProgress
	for rows.Next() {
		var p EditionProgress
		var comp int
		var last int64
		if err := rows.Scan(&p.EditionID, &p.MediaID, &p.PositionMs, &p.DurationMs, &comp, &p.PlayCount, &p.RewatchEpoch, &p.LogicalRev, &p.DeviceID, &last); err != nil {
			return nil, err
		}
		p.Completed = comp != 0
		p.LastPlayedAt = time.Unix(last, 0).UTC()
		out = append(out, p)
	}
	return out, rows.Err()
}

// ListContinueWatching returns the most recently played incomplete editions.
func (s *Store) ListContinueWatching(ctx context.Context, limit int) ([]EditionProgress, error) {
	if limit <= 0 || limit > 50 {
		limit = 8
	}
	rows, err := s.userdataDB.QueryContext(ctx, `
		SELECT edition_id, media_id, position_ms, duration_ms, completed, play_count, rewatch_epoch, logical_rev, device_id, last_played_at
		FROM edition_progress
		WHERE completed = 0 AND position_ms > 0
		ORDER BY last_played_at DESC
		LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []EditionProgress
	for rows.Next() {
		var p EditionProgress
		var comp int
		var last int64
		if err := rows.Scan(&p.EditionID, &p.MediaID, &p.PositionMs, &p.DurationMs, &comp, &p.PlayCount, &p.RewatchEpoch, &p.LogicalRev, &p.DeviceID, &last); err != nil {
			return nil, err
		}
		p.Completed = comp != 0
		p.LastPlayedAt = time.Unix(last, 0).UTC()
		out = append(out, p)
	}
	return out, rows.Err()
}

// ListEditionProgressByIDs returns playback progress records for editionIDs
// keyed by EditionID, chunked to respect SQLite bind parameter limits.
func (s *Store) ListEditionProgressByIDs(ctx context.Context, editionIDs []identity.EditionID) (map[identity.EditionID]EditionProgress, error) {
	out := map[identity.EditionID]EditionProgress{}
	if len(editionIDs) == 0 {
		return out, nil
	}
	seen := make(map[identity.EditionID]bool, len(editionIDs))
	uniq := make([]identity.EditionID, 0, len(editionIDs))
	for _, id := range editionIDs {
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
		args := make([]any, len(chunk))
		for i, id := range chunk {
			placeholders[i] = "?"
			args[i] = string(id)
		}
		rows, err := s.userdataDB.QueryContext(ctx, `
			SELECT edition_id, media_id, position_ms, duration_ms, completed, play_count, rewatch_epoch, logical_rev, device_id, last_played_at
			FROM edition_progress
			WHERE edition_id IN (`+strings.Join(placeholders, ",")+`)`, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var p EditionProgress
			var comp int
			var last int64
			if err := rows.Scan(&p.EditionID, &p.MediaID, &p.PositionMs, &p.DurationMs, &comp, &p.PlayCount, &p.RewatchEpoch, &p.LogicalRev, &p.DeviceID, &last); err != nil {
				_ = rows.Close()
				return nil, err
			}
			p.Completed = comp != 0
			p.LastPlayedAt = time.Unix(last, 0).UTC()
			out[p.EditionID] = p
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		_ = rows.Close()
	}
	return out, nil
}

// ImportEditionProgress imports playback progress from an external system
// (external catalog) idempotently without regressing newer local progress or
// fabricating duplicate watch history / oplog entries on repeated imports.
// Returns (changed, error).
func (s *Store) ImportEditionProgress(ctx context.Context, sourceType, sourceInstance, externalID string, mediaID identity.MediaID, editionID identity.EditionID, positionMs, durationMs int64, completed bool, playCount int) (bool, error) {
	return s.ImportEditionProgressAt(ctx, sourceType, sourceInstance, externalID, mediaID, editionID, positionMs, durationMs, completed, playCount, time.Time{})
}

// ImportEditionProgressAt imports playback progress from an external system
// while preserving lastPlayedAt when non-zero (never regressing a newer local
// last_played_at timestamp).
// Returns: (changed, error).
func (s *Store) ImportEditionProgressAt(ctx context.Context, sourceType, sourceInstance, externalID string, mediaID identity.MediaID, editionID identity.EditionID, positionMs, durationMs int64, completed bool, playCount int, lastPlayedAt time.Time) (bool, error) {
	if !identity.ValidID(string(mediaID)) || !identity.ValidID(string(editionID)) {
		return false, errors.New("storage: invalid mediaID or editionID")
	}
	if positionMs < 0 {
		positionMs = 0
	}
	if playCount < 0 {
		playCount = 0
	}
	tx, err := s.userdataDB.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	var prevEd string
	var prevPos, prevDur int64
	var prevComp, prevPC int
	err = tx.QueryRowContext(ctx, `
		SELECT edition_id, position_ms, duration_ms, completed, play_count
		FROM imported_progress_state
		WHERE source_type = ? AND source_instance = ? AND external_id = ?`,
		sourceType, sourceInstance, externalID,
	).Scan(&prevEd, &prevPos, &prevDur, &prevComp, &prevPC)
	hasWatermark := err == nil
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	// Identical replay from the same external item: strict no-op (no rollback, no duplicate history/oplog).
	if hasWatermark && prevEd == string(editionID) && prevPos == positionMs && prevDur == durationMs && (prevComp != 0) == completed && prevPC == playCount {
		return false, nil
	}

	var curRev, curLastPlayed int64
	var curPos, curDur int64
	var curPC, curEpoch, curComp int
	curErr := tx.QueryRowContext(ctx, `
		SELECT position_ms, duration_ms, completed, play_count, rewatch_epoch, logical_rev, last_played_at
		FROM edition_progress WHERE edition_id = ?`, string(editionID),
	).Scan(&curPos, &curDur, &curComp, &curPC, &curEpoch, &curRev, &curLastPlayed)
	hasCur := curErr == nil
	if curErr != nil && !errors.Is(curErr, sql.ErrNoRows) {
		return false, curErr
	}

	nextPos := curPos
	nextDur := curDur
	nextComp := curComp != 0
	nextPC := curPC
	if !hasCur {
		nextPos = positionMs
		nextDur = durationMs
		nextComp = completed
		nextPC = playCount
		if nextComp && nextPC == 0 {
			nextPC = 1
		}
	} else {
		// Never regress local progress or completed flag on import replay.
		if positionMs > nextPos && !nextComp {
			nextPos = positionMs
		}
		if durationMs > 0 && nextDur == 0 {
			nextDur = durationMs
		}
		if completed {
			nextComp = true
		}
		if playCount > nextPC {
			nextPC = playCount
		}
		if nextComp && nextPC == 0 {
			nextPC = 1
		}
	}

	now := s.nowUnix()
	playedAt := now
	if !lastPlayedAt.IsZero() && lastPlayedAt.UTC().Unix() > 0 {
		playedAt = lastPlayedAt.UTC().Unix()
	}
	nextLastPlayed := playedAt
	if hasCur && curLastPlayed > nextLastPlayed {
		nextLastPlayed = curLastPlayed
	}
	changed := !hasCur || nextPos != curPos || nextDur != curDur || nextComp != (curComp != 0) || nextPC != curPC
	if changed {
		curRev++
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO edition_progress (edition_id, media_id, position_ms, duration_ms, completed, play_count, rewatch_epoch, logical_rev, device_id, last_played_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT (edition_id) DO UPDATE SET
				position_ms    = excluded.position_ms,
				duration_ms    = excluded.duration_ms,
				completed      = excluded.completed,
				play_count     = excluded.play_count,
				logical_rev    = excluded.logical_rev,
				device_id      = excluded.device_id,
				last_played_at = excluded.last_played_at`,
			string(editionID), string(mediaID), nextPos, nextDur, boolInt(nextComp), nextPC, curEpoch, curRev, string(s.localNode), nextLastPlayed,
		); err != nil {
			return false, err
		}
		// Record a single deterministic history event only on first import of this external item
		// when no history event already exists for it.
		evID := fmt.Sprintf("imp:%s:%s", sourceType, externalID)
		if _, err := tx.ExecContext(ctx, `
			INSERT OR IGNORE INTO watch_history (event_id, media_id, edition_id, position_ms, played_at, device_id, deleted, logical_rev, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, 0, 1, ?)`,
			evID, string(mediaID), string(editionID), nextPos, playedAt, string(s.localNode), playedAt,
		); err != nil {
			return false, err
		}
		op, _ := json.Marshal(map[string]any{
			"mediaId":      string(mediaID),
			"positionMs":   nextPos,
			"durationMs":   nextDur,
			"completed":    nextComp,
			"playCount":    nextPC,
			"rewatchEpoch": curEpoch,
		})
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO userdata_oplog (entity_kind, entity_id, op_json, device_id, logical_rev, created_at)
			VALUES ('edition_progress', ?, ?, ?, ?, ?)`,
			string(editionID), string(op), string(s.localNode), curRev, now,
		); err != nil {
			return false, err
		}
	}

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO imported_progress_state (source_type, source_instance, external_id, edition_id, position_ms, duration_ms, completed, play_count, imported_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (source_type, source_instance, external_id) DO UPDATE SET
			edition_id  = excluded.edition_id,
			position_ms = excluded.position_ms,
			duration_ms = excluded.duration_ms,
			completed   = excluded.completed,
			play_count  = excluded.play_count,
			imported_at = excluded.imported_at`,
		sourceType, sourceInstance, externalID, string(editionID), positionMs, durationMs, boolInt(completed), playCount, now,
	); err != nil {
		return false, err
	}
	return changed, tx.Commit()
}

// CustomList represents a user-defined collection/category in userdata.db.
type CustomList struct {
	ListID    string    `json:"listId"`
	Name      string    `json:"name"`
	ItemCount int       `json:"itemCount"`
	CreatedAt time.Time `json:"createdAt"`
	UpdatedAt time.Time `json:"updatedAt"`
}

// CreateCustomList creates a user-defined custom list and logs it for sync.
func (s *Store) CreateCustomList(ctx context.Context, name string) (CustomList, error) {
	listID := string(identity.NewFileID())
	now := s.nowUnix()
	tx, err := s.userdataDB.BeginTx(ctx, nil)
	if err != nil {
		return CustomList{}, err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO custom_lists (list_id, name, created_at, updated_at, logical_rev, device_id, deleted)
		VALUES (?, ?, ?, ?, 1, ?, 0)`,
		listID, name, now, now, string(s.localNode)); err != nil {
		return CustomList{}, err
	}
	op, _ := json.Marshal(map[string]any{"name": name, "deleted": false})
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO userdata_oplog (entity_kind, entity_id, op_json, device_id, logical_rev, created_at)
		VALUES ('custom_list', ?, ?, ?, 1, ?)`, listID, string(op), string(s.localNode), now); err != nil {
		return CustomList{}, err
	}
	if err := tx.Commit(); err != nil {
		return CustomList{}, err
	}
	return CustomList{ListID: listID, Name: name, CreatedAt: time.Unix(now, 0).UTC(), UpdatedAt: time.Unix(now, 0).UTC()}, nil
}

// ListCustomLists returns all non-deleted custom lists with active item counts.
func (s *Store) ListCustomLists(ctx context.Context) ([]CustomList, error) {
	rows, err := s.userdataDB.QueryContext(ctx, `
		SELECT cl.list_id, cl.name,
		       (SELECT COUNT(*) FROM custom_list_items cli WHERE cli.list_id = cl.list_id AND cli.deleted = 0),
		       cl.created_at, cl.updated_at
		FROM custom_lists cl
		WHERE cl.deleted = 0
		ORDER BY cl.name ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []CustomList
	for rows.Next() {
		var l CustomList
		var cr, up int64
		if err := rows.Scan(&l.ListID, &l.Name, &l.ItemCount, &cr, &up); err != nil {
			return nil, err
		}
		l.CreatedAt = time.Unix(cr, 0).UTC()
		l.UpdatedAt = time.Unix(up, 0).UTC()
		out = append(out, l)
	}
	return out, rows.Err()
}

// SetCustomListItem adds (member=true) or removes (member=false) mediaID from
// listID with a logical tombstone and sync oplog entry.
func (s *Store) SetCustomListItem(ctx context.Context, listID string, mediaID identity.MediaID, member bool) error {
	now := s.nowUnix()
	tx, err := s.userdataDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var rev int64
	_ = tx.QueryRowContext(ctx, `SELECT logical_rev FROM custom_list_items WHERE list_id = ? AND media_id = ?`, listID, string(mediaID)).Scan(&rev)
	rev++
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO custom_list_items (list_id, media_id, added_at, logical_rev, device_id, deleted)
		VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT (list_id, media_id) DO UPDATE SET
			added_at    = excluded.added_at,
			logical_rev = excluded.logical_rev,
			device_id   = excluded.device_id,
			deleted     = excluded.deleted`,
		listID, string(mediaID), now, rev, string(s.localNode), boolInt(!member)); err != nil {
		return err
	}
	var listName string
	_ = tx.QueryRowContext(ctx, `SELECT name FROM custom_lists WHERE list_id = ?`, listID).Scan(&listName)
	op, _ := json.Marshal(map[string]any{"listId": listID, "listName": listName, "mediaId": string(mediaID), "deleted": !member})
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO userdata_oplog (entity_kind, entity_id, op_json, device_id, logical_rev, created_at)
		VALUES ('custom_list_item', ?, ?, ?, ?, ?)`,
		listID+":"+string(mediaID), string(op), string(s.localNode), rev, now); err != nil {
		return err
	}
	return tx.Commit()
}

// ListCustomListMediaIDs returns all active MediaIDs inside listID.
func (s *Store) ListCustomListMediaIDs(ctx context.Context, listID string) ([]identity.MediaID, error) {
	rows, err := s.userdataDB.QueryContext(ctx, `SELECT media_id FROM custom_list_items WHERE list_id = ? AND deleted = 0 ORDER BY added_at DESC`, listID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []identity.MediaID
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, identity.MediaID(id))
	}
	return out, rows.Err()
}

// ListCustomListAllMediaIDs returns all MediaIDs (active or tombstoned) ever
// referenced by listID so peer authorization can decide whether a custom_list
// header is within scope for a peer.
func (s *Store) ListCustomListAllMediaIDs(ctx context.Context, listID string) ([]identity.MediaID, error) {
	rows, err := s.userdataDB.QueryContext(ctx, `SELECT media_id FROM custom_list_items WHERE list_id = ?`, listID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []identity.MediaID
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, identity.MediaID(id))
	}
	return out, rows.Err()
}

// EnsureCustomListByName finds an active custom list matching name
// (trimmed, case-insensitive) or creates it if absent inside one transaction.
// Returns: the list, created (true only when newly inserted), or an error.
func (s *Store) EnsureCustomListByName(ctx context.Context, name string) (CustomList, bool, error) {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return CustomList{}, false, errors.New("storage: empty custom list name")
	}
	tx, err := s.userdataDB.BeginTx(ctx, nil)
	if err != nil {
		return CustomList{}, false, err
	}
	defer tx.Rollback()

	var l CustomList
	var cr, up int64
	err = tx.QueryRowContext(ctx, `
		SELECT cl.list_id, cl.name,
		       (SELECT COUNT(*) FROM custom_list_items cli WHERE cli.list_id = cl.list_id AND cli.deleted = 0),
		       cl.created_at, cl.updated_at
		FROM custom_lists cl
		WHERE cl.deleted = 0 AND LOWER(TRIM(cl.name)) = LOWER(?)
		ORDER BY cl.created_at ASC, cl.list_id ASC
		LIMIT 1`, trimmed).Scan(&l.ListID, &l.Name, &l.ItemCount, &cr, &up)
	if err == nil {
		l.CreatedAt = time.Unix(cr, 0).UTC()
		l.UpdatedAt = time.Unix(up, 0).UTC()
		return l, false, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return CustomList{}, false, err
	}
	listID := string(identity.NewFileID())
	now := s.nowUnix()
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO custom_lists (list_id, name, created_at, updated_at, logical_rev, device_id, deleted)
		VALUES (?, ?, ?, ?, 1, ?, 0)`,
		listID, trimmed, now, now, string(s.localNode)); err != nil {
		return CustomList{}, false, err
	}
	op, _ := json.Marshal(map[string]any{"name": trimmed, "deleted": false})
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO userdata_oplog (entity_kind, entity_id, op_json, device_id, logical_rev, created_at)
		VALUES ('custom_list', ?, ?, ?, 1, ?)`, listID, string(op), string(s.localNode), now); err != nil {
		return CustomList{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return CustomList{}, false, err
	}
	return CustomList{ListID: listID, Name: trimmed, CreatedAt: time.Unix(now, 0).UTC(), UpdatedAt: time.Unix(now, 0).UTC()}, true, nil
}

// AddCustomListItemIfAbsent inserts mediaID into listID only when it is not
// already an active member (deleted = 0).
// Returns: added (false with zero userdata_oplog writes when already present), or an error.
func (s *Store) AddCustomListItemIfAbsent(ctx context.Context, listID string, mediaID identity.MediaID) (bool, error) {
	tx, err := s.userdataDB.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var deleted int
	var rev int64
	err = tx.QueryRowContext(ctx, `SELECT deleted, logical_rev FROM custom_list_items WHERE list_id = ? AND media_id = ?`, listID, string(mediaID)).Scan(&deleted, &rev)
	if err == nil && deleted == 0 {
		return false, nil
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	rev++
	now := s.nowUnix()
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO custom_list_items (list_id, media_id, added_at, logical_rev, device_id, deleted)
		VALUES (?, ?, ?, ?, ?, 0)
		ON CONFLICT (list_id, media_id) DO UPDATE SET
			added_at    = excluded.added_at,
			logical_rev = excluded.logical_rev,
			device_id   = excluded.device_id,
			deleted     = 0`,
		listID, string(mediaID), now, rev, string(s.localNode)); err != nil {
		return false, err
	}
	var listName string
	_ = tx.QueryRowContext(ctx, `SELECT name FROM custom_lists WHERE list_id = ?`, listID).Scan(&listName)
	op, _ := json.Marshal(map[string]any{"listId": listID, "listName": listName, "mediaId": string(mediaID), "deleted": false})
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO userdata_oplog (entity_kind, entity_id, op_json, device_id, logical_rev, created_at)
		VALUES ('custom_list_item', ?, ?, ?, ?, ?)`,
		listID+":"+string(mediaID), string(op), string(s.localNode), rev, now); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

// ListWatchHistory returns paginated active (non-deleted) watch history events, newest first.
func (s *Store) ListWatchHistory(ctx context.Context, limit, offset int) ([]WatchHistoryEntry, error) {
	if limit <= 0 || limit > 100 {
		limit = 50
	}
	if offset < 0 {
		offset = 0
	}
	rows, err := s.userdataDB.QueryContext(ctx, `
		SELECT event_id, media_id, edition_id, position_ms, played_at, device_id, logical_rev, updated_at
		FROM watch_history
		WHERE deleted = 0
		ORDER BY played_at DESC, event_id ASC
		LIMIT ? OFFSET ?`, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []WatchHistoryEntry
	for rows.Next() {
		var e WatchHistoryEntry
		var ts, upd int64
		if err := rows.Scan(&e.EventID, &e.MediaID, &e.EditionID, &e.PositionMs, &ts, &e.DeviceID, &e.LogicalRev, &upd); err != nil {
			return nil, err
		}
		e.PlayedAt = time.Unix(ts, 0).UTC()
		if upd > 0 {
			e.UpdatedAt = time.Unix(upd, 0).UTC()
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// ListAllWatchHistory returns up to maxRows active (non-deleted) watch history
// events ordered newest-first for cross-DB filtering and pagination in core.
func (s *Store) ListAllWatchHistory(ctx context.Context, maxRows int) ([]WatchHistoryEntry, error) {
	if maxRows <= 0 {
		maxRows = 2000
	}
	rows, err := s.userdataDB.QueryContext(ctx, `
		SELECT event_id, media_id, edition_id, position_ms, played_at, device_id, logical_rev, updated_at
		FROM watch_history
		WHERE deleted = 0
		ORDER BY played_at DESC, event_id ASC
		LIMIT ?`, maxRows)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []WatchHistoryEntry
	for rows.Next() {
		var e WatchHistoryEntry
		var ts, upd int64
		if err := rows.Scan(&e.EventID, &e.MediaID, &e.EditionID, &e.PositionMs, &ts, &e.DeviceID, &e.LogicalRev, &upd); err != nil {
			return nil, err
		}
		e.PlayedAt = time.Unix(ts, 0).UTC()
		if upd > 0 {
			e.UpdatedAt = time.Unix(upd, 0).UTC()
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// DeleteWatchHistoryEntry tombstones one watch history event by eventID and
// appends a watch_history tombstone entry to userdata_oplog so peers do not
// resurrect it during sync.
func (s *Store) DeleteWatchHistoryEntry(ctx context.Context, eventID string) error {
	eventID = strings.TrimSpace(eventID)
	if eventID == "" {
		return nil
	}
	tx, err := s.userdataDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var mediaID, editionID string
	var posMs, playedAt, curRev int64
	var deleted int
	err = tx.QueryRowContext(ctx, `
		SELECT media_id, edition_id, position_ms, played_at, logical_rev, deleted
		FROM watch_history WHERE event_id = ?`, eventID).Scan(&mediaID, &editionID, &posMs, &playedAt, &curRev, &deleted)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && deleted != 0) {
		return nil
	}
	if err != nil {
		return err
	}
	nextRev := curRev + 1
	now := s.nowUnix()
	if _, err := tx.ExecContext(ctx, `
		UPDATE watch_history
		SET deleted = 1, logical_rev = ?, device_id = ?, updated_at = ?
		WHERE event_id = ?`, nextRev, string(s.localNode), now, eventID); err != nil {
		return err
	}
	op, _ := json.Marshal(map[string]any{
		"mediaId":    mediaID,
		"editionId":  editionID,
		"positionMs": posMs,
		"playedAt":   playedAt,
		"deleted":    true,
	})
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO userdata_oplog (entity_kind, entity_id, op_json, device_id, logical_rev, created_at)
		VALUES ('watch_history', ?, ?, ?, ?, ?)`,
		eventID, string(op), string(s.localNode), nextRev, now); err != nil {
		return err
	}
	return tx.Commit()
}

// ClearWatchHistory tombstones all active local watch history rows in
// userdata.db and emits tombstone oplog entries while preserving favorites,
// custom lists, and edition playback bookmarks.
func (s *Store) ClearWatchHistory(ctx context.Context) error {
	tx, err := s.userdataDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	type row struct {
		eventID, mediaID, editionID string
		posMs, playedAt, rev        int64
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT event_id, media_id, edition_id, position_ms, played_at, logical_rev
		FROM watch_history WHERE deleted = 0`)
	if err != nil {
		return err
	}
	var items []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.eventID, &r.mediaID, &r.editionID, &r.posMs, &r.playedAt, &r.rev); err != nil {
			_ = rows.Close()
			return err
		}
		items = append(items, r)
	}
	if err := rows.Close(); err != nil {
		return err
	}
	if len(items) == 0 {
		return nil
	}
	now := s.nowUnix()
	for _, r := range items {
		nextRev := r.rev + 1
		if _, err := tx.ExecContext(ctx, `
			UPDATE watch_history
			SET deleted = 1, logical_rev = ?, device_id = ?, updated_at = ?
			WHERE event_id = ?`, nextRev, string(s.localNode), now, r.eventID); err != nil {
			return err
		}
		op, _ := json.Marshal(map[string]any{
			"mediaId":    r.mediaID,
			"editionId":  r.editionID,
			"positionMs": r.posMs,
			"playedAt":   r.playedAt,
			"deleted":    true,
		})
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO userdata_oplog (entity_kind, entity_id, op_json, device_id, logical_rev, created_at)
			VALUES ('watch_history', ?, ?, ?, ?, ?)`,
			r.eventID, string(op), string(s.localNode), nextRev, now); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// RemapUserdataIDs remaps private user data in userdata.db when #20 initial
// deduplication unifies an edition or local work ID into its canonical ID.
// Inputs: ctx, optional oldMediaID/newMediaID (skipped when empty or equal),
// and optional oldEditionID/newEditionID (skipped when empty or equal).
// Side effects: merges favorites, custom_list_items, edition_progress,
// watch_history, and imported_progress_state using LWW conflict resolution
// without losing higher-revision rows.
func (s *Store) RemapUserdataIDs(ctx context.Context, oldMediaID, newMediaID identity.MediaID, oldEditionID, newEditionID identity.EditionID) error {
	remapMedia := oldMediaID != "" && newMediaID != "" && oldMediaID != newMediaID
	remapEd := oldEditionID != "" && newEditionID != "" && oldEditionID != newEditionID
	if !remapMedia && !remapEd {
		return nil
	}
	tx, err := s.userdataDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if remapMedia {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO favorites (media_id, favored, rating, note, logical_rev, device_id, updated_at)
			SELECT ?, favored, rating, note, logical_rev, device_id, updated_at FROM favorites WHERE media_id = ?
			ON CONFLICT (media_id) DO UPDATE SET
				favored     = excluded.favored,
				rating      = excluded.rating,
				note        = excluded.note,
				logical_rev = excluded.logical_rev,
				device_id   = excluded.device_id,
				updated_at  = excluded.updated_at
			WHERE excluded.logical_rev > favorites.logical_rev
			   OR (excluded.logical_rev = favorites.logical_rev AND excluded.device_id > favorites.device_id)`,
			string(newMediaID), string(oldMediaID)); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM favorites WHERE media_id = ?`, string(oldMediaID)); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO custom_list_items (list_id, media_id, added_at, logical_rev, device_id, deleted)
			SELECT list_id, ?, added_at, logical_rev, device_id, deleted FROM custom_list_items WHERE media_id = ?
			ON CONFLICT (list_id, media_id) DO UPDATE SET
				added_at    = excluded.added_at,
				logical_rev = excluded.logical_rev,
				device_id   = excluded.device_id,
				deleted     = excluded.deleted
			WHERE excluded.logical_rev > custom_list_items.logical_rev
			   OR (excluded.logical_rev = custom_list_items.logical_rev AND excluded.device_id > custom_list_items.device_id)`,
			string(newMediaID), string(oldMediaID)); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM custom_list_items WHERE media_id = ?`, string(oldMediaID)); err != nil {
			return err
		}
	}

	if remapEd {
		targetMediaExpr := `media_id`
		var edArgs []any
		edArgs = append(edArgs, string(newEditionID))
		if remapMedia {
			targetMediaExpr = `CASE WHEN media_id = ? THEN ? ELSE media_id END`
			edArgs = append(edArgs, string(oldMediaID), string(newMediaID))
		}
		edArgs = append(edArgs, string(oldEditionID))
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO edition_progress (edition_id, media_id, position_ms, duration_ms, completed, play_count, rewatch_epoch, logical_rev, device_id, last_played_at)
			SELECT ?, `+targetMediaExpr+`, position_ms, duration_ms, completed, play_count, rewatch_epoch, logical_rev, device_id, last_played_at
			FROM edition_progress WHERE edition_id = ?
			ON CONFLICT (edition_id) DO UPDATE SET
				media_id       = excluded.media_id,
				position_ms    = excluded.position_ms,
				duration_ms    = excluded.duration_ms,
				completed      = excluded.completed,
				play_count     = MAX(edition_progress.play_count, excluded.play_count),
				rewatch_epoch  = excluded.rewatch_epoch,
				logical_rev    = excluded.logical_rev,
				device_id      = excluded.device_id,
				last_played_at = excluded.last_played_at
			WHERE excluded.rewatch_epoch > edition_progress.rewatch_epoch
			   OR (excluded.rewatch_epoch = edition_progress.rewatch_epoch
			       AND (excluded.logical_rev > edition_progress.logical_rev
			            OR (excluded.logical_rev = edition_progress.logical_rev AND excluded.device_id > edition_progress.device_id)))`,
			edArgs...); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM edition_progress WHERE edition_id = ?`, string(oldEditionID)); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE watch_history SET edition_id = ? WHERE edition_id = ?`, string(newEditionID), string(oldEditionID)); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE imported_progress_state SET edition_id = ? WHERE edition_id = ?`, string(newEditionID), string(oldEditionID)); err != nil {
			return err
		}
	}

	if remapMedia {
		if _, err := tx.ExecContext(ctx, `UPDATE edition_progress SET media_id = ? WHERE media_id = ?`, string(newMediaID), string(oldMediaID)); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE watch_history SET media_id = ? WHERE media_id = ?`, string(newMediaID), string(oldMediaID)); err != nil {
			return err
		}
	}

	return tx.Commit()
}
