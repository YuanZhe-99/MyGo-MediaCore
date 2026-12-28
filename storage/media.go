package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
)

// Library modes. ModeIndexOnly is always the default so files are never moved
// unless the user explicitly enables ModeOrganize.
const (
	ModeIndexOnly = "index_only"
	ModeOrganize  = "organize"
)

// MetadataSource distinguishes user edits from automated Fetch/Import updates.
const (
	SourceUser   = "user"
	SourceFetch  = "fetch"
	SourceImport = "import"
)

// Library represents a local media library configuration and its root folders.
type Library struct {
	LibraryID              identity.LibraryID
	Name                   string
	Mode                   string
	OrganizeConfirmed      bool
	OrganizeConfirmChanges bool
	PathTemplate           string
	UnknownYearLabel       string
	MissingCodeFolder      string
	PartFormat             string
	AutoFetch              bool
	BackupMode             string
	AV1Enabled             bool
	SyncGroupID            string
	OrganizeTemplateRev    int64
	OrganizeTemplateNode   identity.NodeID
	MoveSidecars           bool
	SanitizeFilenames      bool
	FetchSourceScope       string
	FetchMode              string
	PolicyRev              int64
	PolicyNode             identity.NodeID
	Roots                  []string
	CreatedAt              time.Time
	UpdatedAt              time.Time
}

// SidecarsInLibrary reports whether the library has formally entered Organize
// mode (via an explicit successful Apply), so NFO and cover sidecars live next
// to video files rather than solely inside <dataDir>/assets/.
func (l Library) SidecarsInLibrary() bool {
	return l.Mode == ModeOrganize && l.OrganizeConfirmed
}

// WorkMetadataUpdate carries metadata fields proposed by a user, Fetch, or
// migration source. Locked fields are never overwritten unless Source == SourceUser.
type WorkMetadataUpdate struct {
	MediaID   identity.MediaID
	Namespace string
	Code      string
	RawCodes  []string
	// DomainMetaJSON optionally supplies a JSON object. An empty string leaves it untouched.
	DomainMetaJSON  string `json:"-"`
	Title           string
	TranslatedTitle string
	StudioID        string
	StudioName      string
	PublisherID     string
	SeriesID        string
	SeriesName      string
	ReleaseDate     string
	Synopsis        string
	CoverAsset      string
	Performers      []string
	ReplacePerfs    bool
	Tags            []string
	ReplaceTags     bool
	ReviewState     string
	Source          string
	ClearFields     []string
}

var mediaMigrations = []migration{
	{
		version: 1,
		sql: `
CREATE TABLE libraries (
	library_id    TEXT PRIMARY KEY,
	name          TEXT NOT NULL,
	mode          TEXT NOT NULL DEFAULT 'index_only',
	path_template TEXT NOT NULL DEFAULT '{Studio}/{Code}/{Code}.{Ext}',
	auto_fetch    INTEGER NOT NULL DEFAULT 0,
	backup_mode   TEXT NOT NULL DEFAULT 'index_only',
	av1_enabled   INTEGER NOT NULL DEFAULT 0,
	created_at    INTEGER NOT NULL,
	updated_at    INTEGER NOT NULL
);

CREATE TABLE library_roots (
	library_id TEXT NOT NULL REFERENCES libraries(library_id) ON DELETE CASCADE,
	root_path  TEXT NOT NULL,
	available  INTEGER NOT NULL DEFAULT 1,
	PRIMARY KEY (library_id, root_path)
);

CREATE TABLE works (
	media_id          TEXT PRIMARY KEY,
	namespace         TEXT NOT NULL,
	code              TEXT NOT NULL DEFAULT '',
	raw_codes_json    TEXT NOT NULL DEFAULT '[]',
	title             TEXT NOT NULL DEFAULT '',
	translated_title  TEXT NOT NULL DEFAULT '',
	studio_id         TEXT NOT NULL DEFAULT '',
	publisher_id      TEXT NOT NULL DEFAULT '',
	series_id         TEXT NOT NULL DEFAULT '',
	release_date      TEXT NOT NULL DEFAULT '',
	synopsis          TEXT NOT NULL DEFAULT '',
	cover_asset       TEXT NOT NULL DEFAULT '',
	review_state      TEXT NOT NULL DEFAULT 'unreviewed',
	metadata_revision INTEGER NOT NULL DEFAULT 1,
	updated_at        INTEGER NOT NULL
);

CREATE INDEX idx_works_code ON works (namespace, code);

CREATE TABLE field_locks (
	media_id   TEXT NOT NULL REFERENCES works(media_id) ON DELETE CASCADE,
	field_name TEXT NOT NULL,
	locked_by  TEXT NOT NULL DEFAULT 'user',
	locked_at  INTEGER NOT NULL,
	PRIMARY KEY (media_id, field_name)
);

CREATE TABLE editions (
	edition_id  TEXT PRIMARY KEY,
	media_id    TEXT NOT NULL REFERENCES works(media_id) ON DELETE CASCADE,
	label       TEXT NOT NULL,
	cut_kind    TEXT NOT NULL DEFAULT 'standard',
	duration_ms INTEGER NOT NULL DEFAULT 0,
	part_count  INTEGER NOT NULL DEFAULT 1,
	created_at  INTEGER NOT NULL
);

CREATE INDEX idx_editions_media ON editions (media_id);

CREATE TABLE media_files (
	file_id        TEXT PRIMARY KEY,
	media_id       TEXT NOT NULL REFERENCES works(media_id) ON DELETE CASCADE,
	edition_id     TEXT NOT NULL REFERENCES editions(edition_id) ON DELETE CASCADE,
	library_id     TEXT NOT NULL REFERENCES libraries(library_id) ON DELETE CASCADE,
	root_path      TEXT NOT NULL,
	rel_path       TEXT NOT NULL,
	content_hash   TEXT NOT NULL DEFAULT '',
	size_bytes     INTEGER NOT NULL DEFAULT 0,
	duration_ms    INTEGER NOT NULL DEFAULT 0,
	video_codec    TEXT NOT NULL DEFAULT '',
	audio_codec    TEXT NOT NULL DEFAULT '',
	container      TEXT NOT NULL DEFAULT '',
	width          INTEGER NOT NULL DEFAULT 0,
	height         INTEGER NOT NULL DEFAULT 0,
	origin_file_id TEXT NOT NULL DEFAULT '',
	available      INTEGER NOT NULL DEFAULT 1,
	updated_at     INTEGER NOT NULL
);

CREATE INDEX idx_media_files_media ON media_files (media_id);
CREATE INDEX idx_media_files_edition ON media_files (edition_id);

CREATE TABLE studios (
	studio_id TEXT PRIMARY KEY,
	name      TEXT NOT NULL
);

CREATE TABLE performers (
	performer_id TEXT PRIMARY KEY,
	name         TEXT NOT NULL
);

CREATE TABLE series (
	series_id TEXT PRIMARY KEY,
	name      TEXT NOT NULL
);

CREATE TABLE tags (
	tag_id TEXT PRIMARY KEY,
	name   TEXT NOT NULL
);

CREATE TABLE entity_aliases (
	entity_kind TEXT NOT NULL,
	entity_id   TEXT NOT NULL,
	alias       TEXT NOT NULL,
	PRIMARY KEY (entity_kind, entity_id, alias)
);

CREATE TABLE work_performers (
	media_id     TEXT NOT NULL REFERENCES works(media_id) ON DELETE CASCADE,
	performer_id TEXT NOT NULL REFERENCES performers(performer_id) ON DELETE CASCADE,
	PRIMARY KEY (media_id, performer_id)
);

CREATE TABLE work_tags (
	media_id TEXT NOT NULL REFERENCES works(media_id) ON DELETE CASCADE,
	tag_id   TEXT NOT NULL REFERENCES tags(tag_id) ON DELETE CASCADE,
	PRIMARY KEY (media_id, tag_id)
);

CREATE TABLE external_identities (
	source_type     TEXT NOT NULL,
	source_instance TEXT NOT NULL,
	external_id     TEXT NOT NULL,
	media_id        TEXT NOT NULL REFERENCES works(media_id) ON DELETE CASCADE,
	edition_id      TEXT NOT NULL DEFAULT '',
	confidence      REAL NOT NULL DEFAULT 1.0,
	evidence_json   TEXT NOT NULL DEFAULT '{}',
	import_revision INTEGER NOT NULL DEFAULT 1,
	updated_at      INTEGER NOT NULL,
	PRIMARY KEY (source_type, source_instance, external_id)
);

CREATE TABLE peer_metadata_cache (
	node_id           TEXT NOT NULL,
	media_id          TEXT NOT NULL,
	metadata_revision INTEGER NOT NULL,
	summary_json      TEXT NOT NULL,
	fetched_at        INTEGER NOT NULL,
	expires_at        INTEGER NOT NULL,
	PRIMARY KEY (node_id, media_id)
);

CREATE VIRTUAL TABLE works_fts USING fts5(
	media_id UNINDEXED,
	code,
	title,
	translated_title,
	synopsis,
	tokenize = 'unicode61 remove_diacritics 0'
);
`,
	},
	{
		version: 2,
		sql: `
ALTER TABLE media_files ADD COLUMN mtime_ns INTEGER NOT NULL DEFAULT 0;
CREATE INDEX IF NOT EXISTS idx_media_files_lib_path ON media_files (library_id, root_path, rel_path);
CREATE INDEX IF NOT EXISTS idx_media_files_hash ON media_files (library_id, content_hash);

DROP TABLE IF EXISTS works_fts;
CREATE VIRTUAL TABLE works_fts USING fts5(
	media_id UNINDEXED,
	code,
	title,
	translated_title,
	studio_name,
	series_name,
	performers_text,
	tags_text,
	synopsis,
	tokenize = 'unicode61 remove_diacritics 0'
);

INSERT INTO works_fts (media_id, code, title, translated_title, studio_name, series_name, performers_text, tags_text, synopsis)
SELECT media_id, code, title, translated_title, '', '', '', '', synopsis FROM works;
`,
	},
	{
		version: 3,
		sql: `
CREATE TABLE fetch_providers (
	provider_id       TEXT PRIMARY KEY,
	category          TEXT NOT NULL,
	name              TEXT NOT NULL,
	sources_desc      TEXT NOT NULL,
	capabilities_json TEXT NOT NULL DEFAULT '[]',
	access_mode       TEXT NOT NULL DEFAULT 'public',
	enabled           INTEGER NOT NULL DEFAULT 0,
	priority          INTEGER NOT NULL DEFAULT 100,
	health_status     TEXT NOT NULL DEFAULT 'ready',
	last_latency_ms   INTEGER NOT NULL DEFAULT 0,
	last_error        TEXT NOT NULL DEFAULT '',
	updated_at        INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE fetch_cache (
	cache_key        TEXT PRIMARY KEY,
	media_id         TEXT NOT NULL,
	provider_id      TEXT NOT NULL,
	provider_version TEXT NOT NULL,
	status           TEXT NOT NULL,
	payload_json     TEXT NOT NULL,
	fetched_at       INTEGER NOT NULL,
	expires_at       INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_fetch_cache_media ON fetch_cache (media_id, provider_id);

CREATE TABLE fetch_provenance (
	batch_id           TEXT NOT NULL,
	media_id           TEXT NOT NULL REFERENCES works(media_id) ON DELETE CASCADE,
	provider_id        TEXT NOT NULL,
	prev_snapshot_json TEXT NOT NULL,
	applied_fields_json TEXT NOT NULL,
	created_at         INTEGER NOT NULL,
	undone_at          INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (batch_id, media_id)
);

CREATE TABLE review_items (
	review_id       TEXT PRIMARY KEY,
	media_id        TEXT NOT NULL REFERENCES works(media_id) ON DELETE CASCADE,
	kind            TEXT NOT NULL,
	summary         TEXT NOT NULL,
	candidates_json TEXT NOT NULL DEFAULT '[]',
	status          TEXT NOT NULL DEFAULT 'pending',
	created_at      INTEGER NOT NULL,
	resolved_at     INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_review_items_status ON review_items (status, created_at DESC);

CREATE TABLE organize_batches (
	batch_id       TEXT PRIMARY KEY,
	library_id     TEXT NOT NULL,
	library_name   TEXT NOT NULL,
	template       TEXT NOT NULL,
	status         TEXT NOT NULL DEFAULT 'planned',
	moved_count    INTEGER NOT NULL DEFAULT 0,
	conflict_count INTEGER NOT NULL DEFAULT 0,
	created_at     INTEGER NOT NULL,
	undone_at      INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE organize_ops (
	op_id           TEXT PRIMARY KEY,
	batch_id        TEXT NOT NULL REFERENCES organize_batches(batch_id) ON DELETE CASCADE,
	file_id         TEXT NOT NULL,
	src_root        TEXT NOT NULL,
	src_rel         TEXT NOT NULL,
	dst_root        TEXT NOT NULL,
	dst_rel         TEXT NOT NULL,
	cross_volume    INTEGER NOT NULL DEFAULT 0,
	companions_json TEXT NOT NULL DEFAULT '[]',
	content_hash    TEXT NOT NULL DEFAULT '',
	status          TEXT NOT NULL DEFAULT 'pending',
	reason          TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_organize_ops_batch ON organize_ops (batch_id);

CREATE TABLE tasks (
	task_id      TEXT PRIMARY KEY,
	kind         TEXT NOT NULL,
	title        TEXT NOT NULL,
	detail       TEXT NOT NULL DEFAULT '',
	status       TEXT NOT NULL DEFAULT 'queued',
	library_id   TEXT NOT NULL DEFAULT '',
	progress_pct INTEGER NOT NULL DEFAULT 0,
	redacted_log TEXT NOT NULL DEFAULT '',
	created_at   INTEGER NOT NULL,
	updated_at   INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_tasks_status ON tasks (status, updated_at DESC);
`,
	},
	{
		version: 4,
		sql: `
CREATE TABLE import_batches (
	batch_id        TEXT PRIMARY KEY,
	sources_summary TEXT NOT NULL,
	matched_count   INTEGER NOT NULL DEFAULT 0,
	conflict_count  INTEGER NOT NULL DEFAULT 0,
	unmatched_count INTEGER NOT NULL DEFAULT 0,
	created_at      INTEGER NOT NULL
);
`,
	},
	{
		version: 5,
		sql: `
CREATE TABLE paired_peers (
	node_id      TEXT PRIMARY KEY,
	display_name TEXT NOT NULL,
	address      TEXT NOT NULL,
	cert_sha256  TEXT NOT NULL UNIQUE,
	platform     TEXT NOT NULL DEFAULT '',
	paired_at    INTEGER NOT NULL,
	last_seen_at INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE peer_library_permissions (
	node_id    TEXT NOT NULL REFERENCES paired_peers(node_id) ON DELETE CASCADE,
	library_id TEXT NOT NULL REFERENCES libraries(library_id) ON DELETE CASCADE,
	can_browse INTEGER NOT NULL DEFAULT 0,
	can_play   INTEGER NOT NULL DEFAULT 0,
	can_edit   INTEGER NOT NULL DEFAULT 0,
	can_backup INTEGER NOT NULL DEFAULT 0,
	can_av1    INTEGER NOT NULL DEFAULT 0,
	can_files  INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (node_id, library_id)
);
`,
	},
	{
		version: 6,
		sql: `
CREATE TABLE backup_rules (
	rule_id        TEXT PRIMARY KEY,
	library_id     TEXT NOT NULL,
	target_node_id TEXT NOT NULL,
	mode           TEXT NOT NULL DEFAULT 'favorites',
	filter_studio  TEXT NOT NULL DEFAULT '',
	filter_tag     TEXT NOT NULL DEFAULT '',
	quota_bytes    INTEGER NOT NULL DEFAULT 0,
	rate_limit_bps INTEGER NOT NULL DEFAULT 0,
	enabled        INTEGER NOT NULL DEFAULT 1,
	last_run_at    INTEGER NOT NULL DEFAULT 0,
	verified_files INTEGER NOT NULL DEFAULT 0,
	verified_bytes INTEGER NOT NULL DEFAULT 0,
	updated_at     INTEGER NOT NULL
);

CREATE TABLE backup_copies (
	copy_id        TEXT PRIMARY KEY,
	rule_id        TEXT NOT NULL REFERENCES backup_rules(rule_id) ON DELETE CASCADE,
	media_id       TEXT NOT NULL,
	edition_id     TEXT NOT NULL,
	src_file_id    TEXT NOT NULL,
	target_node_id TEXT NOT NULL,
	remote_file_id TEXT NOT NULL,
	size_bytes     INTEGER NOT NULL DEFAULT 0,
	content_hash   TEXT NOT NULL DEFAULT '',
	verified       INTEGER NOT NULL DEFAULT 0,
	verified_at    INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_backup_copies_rule ON backup_copies (rule_id, verified);

CREATE TABLE restore_drills (
	drill_id      TEXT PRIMARY KEY,
	checked_files INTEGER NOT NULL DEFAULT 0,
	passed_files  INTEGER NOT NULL DEFAULT 0,
	snapshot_ok   INTEGER NOT NULL DEFAULT 0,
	status        TEXT NOT NULL,
	summary       TEXT NOT NULL,
	created_at    INTEGER NOT NULL
);
`,
	},
	{
		version: 7,
		sql: `
CREATE TABLE optimizer_policies (
	library_id           TEXT PRIMARY KEY REFERENCES libraries(library_id) ON DELETE CASCADE,
	enabled              INTEGER NOT NULL DEFAULT 0,
	profile              TEXT NOT NULL DEFAULT 'visual_first',
	replace_mode         TEXT NOT NULL DEFAULT 'replace',
	min_savings_pct      INTEGER NOT NULL DEFAULT 20,
	retention_days       INTEGER NOT NULL DEFAULT 14,
	allow_remote_workers INTEGER NOT NULL DEFAULT 0,
	updated_at           INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE optimizer_jobs (
	job_id          TEXT PRIMARY KEY,
	library_id      TEXT NOT NULL,
	media_id        TEXT NOT NULL,
	src_edition_id  TEXT NOT NULL,
	src_file_id     TEXT NOT NULL,
	worker_node_id  TEXT NOT NULL DEFAULT '',
	encoder         TEXT NOT NULL DEFAULT '',
	stage           TEXT NOT NULL DEFAULT 'queued',
	quality_metric  TEXT NOT NULL DEFAULT '',
	quality_score   REAL NOT NULL DEFAULT 0,
	est_savings_pct REAL NOT NULL DEFAULT 0,
	orig_bytes      INTEGER NOT NULL DEFAULT 0,
	out_bytes       INTEGER NOT NULL DEFAULT 0,
	out_file_id     TEXT NOT NULL DEFAULT '',
	recovery_id     TEXT NOT NULL DEFAULT '',
	detail          TEXT NOT NULL DEFAULT '',
	created_at      INTEGER NOT NULL,
	updated_at      INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_optimizer_jobs_stage ON optimizer_jobs (stage, updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_optimizer_jobs_file ON optimizer_jobs (src_file_id, stage);

CREATE TABLE optimizer_recovery (
	recovery_id         TEXT PRIMARY KEY,
	job_id              TEXT NOT NULL,
	library_id          TEXT NOT NULL,
	media_id            TEXT NOT NULL,
	orig_file_id        TEXT NOT NULL,
	replaced_by_file_id TEXT NOT NULL DEFAULT '',
	orig_root_path      TEXT NOT NULL,
	orig_rel_path       TEXT NOT NULL,
	recovery_path       TEXT NOT NULL,
	orig_sha256         TEXT NOT NULL,
	orig_bytes          INTEGER NOT NULL DEFAULT 0,
	orig_codec          TEXT NOT NULL DEFAULT '',
	expires_at          INTEGER NOT NULL DEFAULT 0,
	restored_at         INTEGER NOT NULL DEFAULT 0,
	created_at          INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_optimizer_recovery_active ON optimizer_recovery (restored_at, created_at DESC);
`,
	},
	{
		version: 8,
		noFK:    true,
		sql: `
CREATE UNIQUE INDEX IF NOT EXISTS idx_editions_id_media ON editions (edition_id, media_id);

CREATE TABLE media_files_v8 (
	file_id              TEXT PRIMARY KEY,
	media_id             TEXT NOT NULL REFERENCES works(media_id) ON DELETE CASCADE,
	edition_id           TEXT NOT NULL,
	library_id           TEXT NOT NULL REFERENCES libraries(library_id) ON DELETE CASCADE,
	root_path            TEXT NOT NULL,
	rel_path             TEXT NOT NULL,
	content_hash         TEXT NOT NULL DEFAULT '',
	size_bytes           INTEGER NOT NULL DEFAULT 0,
	mtime_ns             INTEGER NOT NULL DEFAULT 0,
	duration_ms          INTEGER NOT NULL DEFAULT 0,
	video_codec          TEXT NOT NULL DEFAULT '',
	audio_codec          TEXT NOT NULL DEFAULT '',
	container            TEXT NOT NULL DEFAULT '',
	width                INTEGER NOT NULL DEFAULT 0,
	height               INTEGER NOT NULL DEFAULT 0,
	origin_file_id       TEXT NOT NULL DEFAULT '',
	origin_node_id       TEXT NOT NULL DEFAULT '',
	derived_from_file_id TEXT NOT NULL DEFAULT '',
	file_role            TEXT NOT NULL DEFAULT 'original',
	part_number          INTEGER NOT NULL DEFAULT 0,
	available            INTEGER NOT NULL DEFAULT 1,
	updated_at           INTEGER NOT NULL,
	FOREIGN KEY (edition_id, media_id) REFERENCES editions(edition_id, media_id) ON DELETE CASCADE,
	UNIQUE (library_id, root_path, rel_path)
);

INSERT INTO media_files_v8 (
	file_id, media_id, edition_id, library_id, root_path, rel_path,
	content_hash, size_bytes, mtime_ns, duration_ms, video_codec, audio_codec,
	container, width, height, origin_file_id, origin_node_id, derived_from_file_id,
	file_role, part_number, available, updated_at
)
SELECT
	file_id, media_id, edition_id, library_id, root_path, rel_path,
	content_hash, size_bytes, mtime_ns, duration_ms, video_codec, audio_codec,
	container, width, height, origin_file_id, '', '',
	CASE WHEN origin_file_id != '' THEN 'backup_copy' ELSE 'original' END,
	0, available, updated_at
FROM (
	SELECT mf.*,
	       ROW_NUMBER() OVER (
	           PARTITION BY mf.library_id, mf.root_path, mf.rel_path
	           ORDER BY CASE WHEN mf.origin_file_id != '' THEN 1 ELSE 0 END DESC,
	                    mf.available DESC, mf.updated_at DESC, mf.file_id ASC
	       ) AS rn
	FROM media_files mf
)
WHERE rn = 1;

DROP TABLE media_files;
ALTER TABLE media_files_v8 RENAME TO media_files;

CREATE INDEX idx_media_files_media ON media_files (media_id);
CREATE INDEX idx_media_files_edition ON media_files (edition_id);
CREATE INDEX idx_media_files_lib_path ON media_files (library_id, root_path, rel_path);
CREATE INDEX idx_media_files_hash ON media_files (library_id, content_hash);
CREATE INDEX idx_media_files_origin ON media_files (origin_file_id);
CREATE INDEX idx_media_files_derived ON media_files (derived_from_file_id);

CREATE TRIGGER trg_ext_id_edition_ins
BEFORE INSERT ON external_identities
WHEN NEW.edition_id != ''
BEGIN
	SELECT RAISE(ABORT, 'external_identities.edition_id must belong to media_id')
	WHERE NOT EXISTS (SELECT 1 FROM editions WHERE edition_id = NEW.edition_id AND media_id = NEW.media_id);
END;

CREATE TRIGGER trg_ext_id_edition_upd
BEFORE UPDATE ON external_identities
WHEN NEW.edition_id != ''
BEGIN
	SELECT RAISE(ABORT, 'external_identities.edition_id must belong to media_id')
	WHERE NOT EXISTS (SELECT 1 FROM editions WHERE edition_id = NEW.edition_id AND media_id = NEW.media_id);
END;

INSERT OR IGNORE INTO field_locks (media_id, field_name, locked_by, locked_at)
SELECT media_id, 'studio', locked_by, locked_at FROM field_locks WHERE field_name = 'studio_id';
DELETE FROM field_locks WHERE field_name = 'studio_id';

INSERT OR IGNORE INTO field_locks (media_id, field_name, locked_by, locked_at)
SELECT media_id, 'series', locked_by, locked_at FROM field_locks WHERE field_name = 'series_id';
DELETE FROM field_locks WHERE field_name = 'series_id';

INSERT OR IGNORE INTO field_locks (media_id, field_name, locked_by, locked_at)
SELECT media_id, 'publisher', locked_by, locked_at FROM field_locks WHERE field_name = 'publisher_id';
DELETE FROM field_locks WHERE field_name = 'publisher_id';

INSERT OR IGNORE INTO field_locks (media_id, field_name, locked_by, locked_at)
SELECT media_id, 'cover', locked_by, locked_at FROM field_locks WHERE field_name = 'cover_asset';
DELETE FROM field_locks WHERE field_name = 'cover_asset';

ALTER TABLE paired_peers ADD COLUMN can_sync_userdata INTEGER NOT NULL DEFAULT 0;
ALTER TABLE paired_peers ADD COLUMN user_id TEXT NOT NULL DEFAULT 'local-default';
ALTER TABLE paired_peers ADD COLUMN granted_perm_version INTEGER NOT NULL DEFAULT 1;
ALTER TABLE paired_peers ADD COLUMN last_rtt_ms INTEGER NOT NULL DEFAULT 0;

ALTER TABLE peer_metadata_cache ADD COLUMN library_id TEXT NOT NULL DEFAULT '';

ALTER TABLE optimizer_recovery ADD COLUMN orig_container TEXT NOT NULL DEFAULT '';
ALTER TABLE optimizer_recovery ADD COLUMN orig_mtime_ns INTEGER NOT NULL DEFAULT 0;
ALTER TABLE optimizer_recovery ADD COLUMN replaced_rel_path TEXT NOT NULL DEFAULT '';
ALTER TABLE optimizer_recovery ADD COLUMN replaced_sha256 TEXT NOT NULL DEFAULT '';
ALTER TABLE optimizer_recovery ADD COLUMN replaced_bytes INTEGER NOT NULL DEFAULT 0;
ALTER TABLE optimizer_recovery ADD COLUMN state TEXT NOT NULL DEFAULT 'committed';

ALTER TABLE optimizer_jobs ADD COLUMN actual_savings_pct REAL NOT NULL DEFAULT 0;
ALTER TABLE optimizer_jobs ADD COLUMN out_quality_metric TEXT NOT NULL DEFAULT '';
ALTER TABLE optimizer_jobs ADD COLUMN out_quality_score REAL NOT NULL DEFAULT 0;
ALTER TABLE optimizer_jobs ADD COLUMN tmp_path TEXT NOT NULL DEFAULT '';
ALTER TABLE optimizer_jobs ADD COLUMN final_path TEXT NOT NULL DEFAULT '';
ALTER TABLE optimizer_jobs ADD COLUMN recovery_path TEXT NOT NULL DEFAULT '';

CREATE UNIQUE INDEX IF NOT EXISTS idx_optimizer_jobs_active_file
ON optimizer_jobs (src_file_id)
WHERE stage NOT IN ('completed', 'skipped', 'failed', 'restored', 'rolled_back', 'cancelled');

ALTER TABLE organize_batches ADD COLUMN failed_count INTEGER NOT NULL DEFAULT 0;
ALTER TABLE organize_ops ADD COLUMN stage TEXT NOT NULL DEFAULT 'pending';
ALTER TABLE organize_ops ADD COLUMN companions_moved_json TEXT NOT NULL DEFAULT '[]';

ALTER TABLE backup_rules ADD COLUMN filter_category TEXT NOT NULL DEFAULT '';
ALTER TABLE backup_rules ADD COLUMN filter_edition TEXT NOT NULL DEFAULT '';
ALTER TABLE backup_rules ADD COLUMN include_userdata INTEGER NOT NULL DEFAULT 0;
ALTER TABLE backup_rules ADD COLUMN target_library_id TEXT NOT NULL DEFAULT '';
ALTER TABLE backup_copies ADD COLUMN target_library_id TEXT NOT NULL DEFAULT '';

CREATE TABLE IF NOT EXISTS backup_metadata_snapshots (
	snapshot_id       TEXT PRIMARY KEY,
	source_node_id    TEXT NOT NULL,
	source_library_id TEXT NOT NULL,
	target_library_id TEXT NOT NULL,
	payload_sha256    TEXT NOT NULL,
	size_bytes        INTEGER NOT NULL,
	file_path         TEXT NOT NULL,
	created_at        INTEGER NOT NULL
);
`,
	},
	{
		version: 9,
		sql: `
ALTER TABLE performers ADD COLUMN avatar_asset TEXT NOT NULL DEFAULT '';
ALTER TABLE fetch_providers ADD COLUMN endpoint_url TEXT NOT NULL DEFAULT '';
ALTER TABLE backup_rules ADD COLUMN schedule_hours INTEGER NOT NULL DEFAULT 0;
ALTER TABLE backup_rules ADD COLUMN mirror_delete INTEGER NOT NULL DEFAULT 0;
ALTER TABLE backup_rules ADD COLUMN manual_media_ids_json TEXT NOT NULL DEFAULT '[]';
ALTER TABLE optimizer_policies ADD COLUMN archive_node_id TEXT NOT NULL DEFAULT '';
ALTER TABLE optimizer_policies ADD COLUMN max_threads INTEGER NOT NULL DEFAULT 0;
ALTER TABLE optimizer_policies ADD COLUMN only_on_ac INTEGER NOT NULL DEFAULT 0;
ALTER TABLE optimizer_policies ADD COLUMN only_when_idle INTEGER NOT NULL DEFAULT 0;
ALTER TABLE optimizer_policies ADD COLUMN min_free_gb INTEGER NOT NULL DEFAULT 2;

CREATE TABLE IF NOT EXISTS fetch_field_priorities (
	field_name     TEXT PRIMARY KEY,
	providers_json TEXT NOT NULL DEFAULT '[]',
	updated_at     INTEGER NOT NULL DEFAULT 0
);
`,
	},
	{
		version: 10,
		sql: `
ALTER TABLE libraries ADD COLUMN sync_group_id TEXT NOT NULL DEFAULT '';
ALTER TABLE libraries ADD COLUMN organize_template_rev INTEGER NOT NULL DEFAULT 0;
ALTER TABLE libraries ADD COLUMN organize_template_node TEXT NOT NULL DEFAULT '';
ALTER TABLE libraries ADD COLUMN move_sidecars INTEGER NOT NULL DEFAULT 1;
ALTER TABLE libraries ADD COLUMN sanitize_filenames INTEGER NOT NULL DEFAULT 1;
ALTER TABLE libraries ADD COLUMN fetch_source_scope TEXT NOT NULL DEFAULT 'default';
ALTER TABLE libraries ADD COLUMN fetch_mode TEXT NOT NULL DEFAULT 'missing';
ALTER TABLE libraries ADD COLUMN policy_rev INTEGER NOT NULL DEFAULT 0;
ALTER TABLE libraries ADD COLUMN policy_node TEXT NOT NULL DEFAULT '';
UPDATE libraries
SET organize_template_rev = 1
WHERE mode = 'organize'
   OR (TRIM(path_template) != ''
       AND path_template != '{Studio}/{Code}/{Code}.{Ext}'
       AND path_template != '{Year}/{Studio}/{Code} - {Title}/{Code}.{Ext}');

ALTER TABLE library_roots ADD COLUMN root_token TEXT NOT NULL DEFAULT '';
ALTER TABLE library_roots ADD COLUMN marker_present INTEGER NOT NULL DEFAULT 0;
ALTER TABLE library_roots ADD COLUMN last_healthy_at INTEGER NOT NULL DEFAULT 0;

ALTER TABLE media_files ADD COLUMN sync_file_id TEXT NOT NULL DEFAULT '';
ALTER TABLE media_files ADD COLUMN fast_hash TEXT NOT NULL DEFAULT '';
ALTER TABLE media_files ADD COLUMN path_rev INTEGER NOT NULL DEFAULT 0;
ALTER TABLE media_files ADD COLUMN path_node TEXT NOT NULL DEFAULT '';
ALTER TABLE media_files ADD COLUMN content_rev INTEGER NOT NULL DEFAULT 0;
ALTER TABLE media_files ADD COLUMN content_node TEXT NOT NULL DEFAULT '';
ALTER TABLE media_files ADD COLUMN missing_streak INTEGER NOT NULL DEFAULT 0;
ALTER TABLE media_files ADD COLUMN missing_reason TEXT NOT NULL DEFAULT '';
ALTER TABLE media_files ADD COLUMN sync_seq INTEGER NOT NULL DEFAULT 0;
ALTER TABLE media_files ADD COLUMN derived_from_sha256 TEXT NOT NULL DEFAULT '';
ALTER TABLE media_files ADD COLUMN derived_from_sync_file_id TEXT NOT NULL DEFAULT '';
UPDATE media_files SET sync_file_id = file_id WHERE file_role != 'offline_cache' AND sync_file_id = '';
UPDATE media_files SET content_rev = 1 WHERE available = 1 AND content_rev = 0;
CREATE UNIQUE INDEX IF NOT EXISTS idx_media_files_sync_id ON media_files (library_id, sync_file_id) WHERE sync_file_id != '';
CREATE INDEX IF NOT EXISTS idx_media_files_size_fast ON media_files (library_id, size_bytes, fast_hash);
CREATE INDEX IF NOT EXISTS idx_media_files_lib_seq ON media_files (library_id, sync_seq);
CREATE INDEX IF NOT EXISTS idx_media_files_derived_sha ON media_files (library_id, derived_from_sha256) WHERE derived_from_sha256 != '';

CREATE TABLE IF NOT EXISTS sync_file_tombstones (
	library_id        TEXT NOT NULL REFERENCES libraries(library_id) ON DELETE CASCADE,
	sync_file_id      TEXT NOT NULL,
	media_id          TEXT NOT NULL DEFAULT '',
	edition_id        TEXT NOT NULL DEFAULT '',
	last_rel_path     TEXT NOT NULL DEFAULT '',
	last_content_hash TEXT NOT NULL DEFAULT '',
	deleted_rev       INTEGER NOT NULL DEFAULT 0,
	deleted_node      TEXT NOT NULL DEFAULT '',
	deleted_at        INTEGER NOT NULL DEFAULT 0,
	sync_seq          INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (library_id, sync_file_id)
);
CREATE INDEX IF NOT EXISTS idx_sync_file_tombstones_lib_seq ON sync_file_tombstones (library_id, sync_seq);

CREATE TABLE IF NOT EXISTS media_sidecars (
	library_id   TEXT NOT NULL REFERENCES libraries(library_id) ON DELETE CASCADE,
	sync_file_id TEXT NOT NULL,
	kind         TEXT NOT NULL,
	rel_path     TEXT NOT NULL,
	content_hash TEXT NOT NULL DEFAULT '',
	size_bytes   INTEGER NOT NULL DEFAULT 0,
	mtime_ns     INTEGER NOT NULL DEFAULT 0,
	rev          INTEGER NOT NULL DEFAULT 0,
	node_id      TEXT NOT NULL DEFAULT '',
	deleted      INTEGER NOT NULL DEFAULT 0,
	sync_seq     INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (library_id, sync_file_id, rel_path)
);
CREATE INDEX IF NOT EXISTS idx_media_sidecars_lib_seq ON media_sidecars (library_id, sync_seq);

CREATE TABLE IF NOT EXISTS sync_seq_counters (
	scope TEXT PRIMARY KEY,
	seq   INTEGER NOT NULL DEFAULT 0
);

ALTER TABLE works ADD COLUMN metadata_node TEXT NOT NULL DEFAULT '';
ALTER TABLE works ADD COLUMN sync_seq INTEGER NOT NULL DEFAULT 0;
CREATE INDEX IF NOT EXISTS idx_works_sync_seq ON works (sync_seq);

CREATE TABLE IF NOT EXISTS work_field_revs (
	media_id    TEXT NOT NULL REFERENCES works(media_id) ON DELETE CASCADE,
	field_name  TEXT NOT NULL,
	logical_rev INTEGER NOT NULL DEFAULT 0,
	node_id     TEXT NOT NULL DEFAULT '',
	source      TEXT NOT NULL DEFAULT 'user',
	updated_at  INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (media_id, field_name)
);

ALTER TABLE field_locks ADD COLUMN logical_rev INTEGER NOT NULL DEFAULT 1;
ALTER TABLE field_locks ADD COLUMN node_id TEXT NOT NULL DEFAULT '';
ALTER TABLE field_locks ADD COLUMN deleted INTEGER NOT NULL DEFAULT 0;

ALTER TABLE editions ADD COLUMN logical_rev INTEGER NOT NULL DEFAULT 1;
ALTER TABLE editions ADD COLUMN node_id TEXT NOT NULL DEFAULT '';
ALTER TABLE editions ADD COLUMN deleted INTEGER NOT NULL DEFAULT 0;
ALTER TABLE editions ADD COLUMN updated_at INTEGER NOT NULL DEFAULT 0;
UPDATE editions SET updated_at = created_at WHERE updated_at = 0;

ALTER TABLE review_items ADD COLUMN library_id TEXT NOT NULL DEFAULT '';
ALTER TABLE review_items ADD COLUMN logical_rev INTEGER NOT NULL DEFAULT 1;
ALTER TABLE review_items ADD COLUMN node_id TEXT NOT NULL DEFAULT '';
ALTER TABLE review_items ADD COLUMN conflict_key TEXT NOT NULL DEFAULT '';
CREATE INDEX IF NOT EXISTS idx_review_items_lib_status ON review_items (library_id, status);

ALTER TABLE performers ADD COLUMN avatar_rev INTEGER NOT NULL DEFAULT 0;
ALTER TABLE performers ADD COLUMN avatar_node TEXT NOT NULL DEFAULT '';

ALTER TABLE paired_peers ADD COLUMN device_kind TEXT NOT NULL DEFAULT 'desktop';
UPDATE paired_peers SET device_kind = 'mobile' WHERE LOWER(platform) LIKE 'android%' OR LOWER(platform) LIKE 'ios%';

ALTER TABLE peer_library_permissions ADD COLUMN sync_mode TEXT NOT NULL DEFAULT 'off';
ALTER TABLE peer_library_permissions ADD COLUMN remote_library_id TEXT NOT NULL DEFAULT '';
ALTER TABLE peer_library_permissions ADD COLUMN sync_group_id TEXT NOT NULL DEFAULT '';
ALTER TABLE peer_library_permissions ADD COLUMN can_sync INTEGER NOT NULL DEFAULT 0;
ALTER TABLE peer_library_permissions ADD COLUMN updated_at INTEGER NOT NULL DEFAULT 0;
UPDATE peer_library_permissions SET sync_mode = 'stream' WHERE (can_browse = 1 OR can_play = 1) AND sync_mode = 'off';

CREATE TABLE IF NOT EXISTS sync_peer_library_state (
	node_id                  TEXT NOT NULL REFERENCES paired_peers(node_id) ON DELETE CASCADE,
	library_id               TEXT NOT NULL REFERENCES libraries(library_id) ON DELETE CASCADE,
	remote_library_id        TEXT NOT NULL DEFAULT '',
	state                    TEXT NOT NULL DEFAULT 'off',
	last_file_seq            INTEGER NOT NULL DEFAULT 0,
	last_meta_seq            INTEGER NOT NULL DEFAULT 0,
	last_remote_perm_ver     INTEGER NOT NULL DEFAULT 0,
	last_policy_rev_seen     INTEGER NOT NULL DEFAULT 0,
	initial_dedup_done       INTEGER NOT NULL DEFAULT 0,
	pending_files            INTEGER NOT NULL DEFAULT 0,
	pending_bytes            INTEGER NOT NULL DEFAULT 0,
	transferred_bytes        INTEGER NOT NULL DEFAULT 0,
	dedup_linked_files       INTEGER NOT NULL DEFAULT 0,
	conflict_count           INTEGER NOT NULL DEFAULT 0,
	last_error               TEXT NOT NULL DEFAULT '',
	last_sync_at             INTEGER NOT NULL DEFAULT 0,
	updated_at               INTEGER NOT NULL DEFAULT 0,
	pause_reason             TEXT NOT NULL DEFAULT '',
	pause_origin_node_id     TEXT NOT NULL DEFAULT '',
	pause_guard_rev          INTEGER NOT NULL DEFAULT 0,
	initial_mode             TEXT NOT NULL DEFAULT 'merge',
	initial_baseline_node_id TEXT NOT NULL DEFAULT '',
	initial_plan_id          TEXT NOT NULL DEFAULT '',
	initial_plan_hash        TEXT NOT NULL DEFAULT '',
	initial_plan_json        TEXT NOT NULL DEFAULT '',
	initial_plan_expires_at  INTEGER NOT NULL DEFAULT 0,
	encode_diff_policy       TEXT NOT NULL DEFAULT 'keep_each_local',
	PRIMARY KEY (node_id, library_id)
);

CREATE TABLE IF NOT EXISTS sync_deferred_ops (
	library_id    TEXT NOT NULL REFERENCES libraries(library_id) ON DELETE CASCADE,
	sync_file_id  TEXT NOT NULL,
	peer_node_id  TEXT NOT NULL DEFAULT '',
	op_kind       TEXT NOT NULL,
	payload_json  TEXT NOT NULL DEFAULT '{}',
	reason        TEXT NOT NULL DEFAULT '',
	attempts      INTEGER NOT NULL DEFAULT 0,
	next_retry_at INTEGER NOT NULL DEFAULT 0,
	created_at    INTEGER NOT NULL DEFAULT 0,
	updated_at    INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (library_id, sync_file_id, op_kind)
);

CREATE TABLE IF NOT EXISTS sync_recovery (
	recovery_id    TEXT PRIMARY KEY,
	library_id     TEXT NOT NULL,
	sync_file_id   TEXT NOT NULL DEFAULT '',
	media_id       TEXT NOT NULL DEFAULT '',
	edition_id     TEXT NOT NULL DEFAULT '',
	reason         TEXT NOT NULL,
	source_node_id TEXT NOT NULL DEFAULT '',
	orig_root_path TEXT NOT NULL DEFAULT '',
	orig_rel_path  TEXT NOT NULL DEFAULT '',
	recovery_path  TEXT NOT NULL DEFAULT '',
	orig_sha256    TEXT NOT NULL DEFAULT '',
	orig_bytes     INTEGER NOT NULL DEFAULT 0,
	orig_meta_json TEXT NOT NULL DEFAULT '{}',
	state          TEXT NOT NULL DEFAULT 'committed',
	expires_at     INTEGER NOT NULL DEFAULT 0,
	restored_at    INTEGER NOT NULL DEFAULT 0,
	created_at     INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_sync_recovery_lib_state ON sync_recovery (library_id, state, created_at DESC);

CREATE TABLE IF NOT EXISTS sync_move_journal (
	op_id        TEXT PRIMARY KEY,
	library_id   TEXT NOT NULL,
	sync_file_id TEXT NOT NULL DEFAULT '',
	root_path    TEXT NOT NULL,
	src_rel      TEXT NOT NULL,
	tmp_rel      TEXT NOT NULL DEFAULT '',
	dst_rel      TEXT NOT NULL,
	content_hash TEXT NOT NULL DEFAULT '',
	stage        TEXT NOT NULL DEFAULT 'to_tmp',
	created_at   INTEGER NOT NULL DEFAULT 0
);

-- Deliberately has NO foreign key to libraries so removed-library guards
-- survive DELETE FROM libraries and offline peers learn of the removal on reconnect.
CREATE TABLE IF NOT EXISTS sync_library_guards (
	library_id         TEXT PRIMARY KEY,
	sync_group_id      TEXT NOT NULL DEFAULT '',
	library_name       TEXT NOT NULL DEFAULT '',
	paused             INTEGER NOT NULL DEFAULT 0,
	reason             TEXT NOT NULL DEFAULT '',
	detail_code        TEXT NOT NULL DEFAULT '',
	origin_node_id     TEXT NOT NULL DEFAULT '',
	detail             TEXT NOT NULL DEFAULT '',
	affected_root_hash TEXT NOT NULL DEFAULT '',
	expected_files     INTEGER NOT NULL DEFAULT 0,
	observed_missing   INTEGER NOT NULL DEFAULT 0,
	tripped_at         INTEGER NOT NULL DEFAULT 0,
	resumed_at         INTEGER NOT NULL DEFAULT 0,
	guard_rev          INTEGER NOT NULL DEFAULT 0,
	peer_bindings_json TEXT NOT NULL DEFAULT '[]'
);

CREATE TABLE IF NOT EXISTS library_fetch_providers (
	library_id  TEXT NOT NULL REFERENCES libraries(library_id) ON DELETE CASCADE,
	provider_id TEXT NOT NULL REFERENCES fetch_providers(provider_id) ON DELETE CASCADE,
	enabled     INTEGER NOT NULL DEFAULT 0,
	priority    INTEGER NOT NULL DEFAULT 100,
	updated_at  INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (library_id, provider_id)
);

CREATE TABLE IF NOT EXISTS library_fetch_field_priorities (
	library_id     TEXT NOT NULL REFERENCES libraries(library_id) ON DELETE CASCADE,
	field_name     TEXT NOT NULL,
	providers_json TEXT NOT NULL DEFAULT '[]',
	updated_at     INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (library_id, field_name)
);

ALTER TABLE optimizer_policies ADD COLUMN encode_locally INTEGER NOT NULL DEFAULT 1;
ALTER TABLE optimizer_policies ADD COLUMN worker_node_ids_json TEXT NOT NULL DEFAULT '[]';
ALTER TABLE optimizer_policies ADD COLUMN policy_rev INTEGER NOT NULL DEFAULT 0;
ALTER TABLE optimizer_policies ADD COLUMN policy_node TEXT NOT NULL DEFAULT '';
`,
	},
	{
		version: 11,
		sql: `
ALTER TABLE studios ADD COLUMN logo_asset TEXT NOT NULL DEFAULT '';
`,
	},
	{
		version: 12,
		sql: `
ALTER TABLE libraries ADD COLUMN organize_confirmed INTEGER NOT NULL DEFAULT 0;
CREATE INDEX IF NOT EXISTS idx_works_cover_asset ON works(cover_asset) WHERE cover_asset != '';
`,
	},
	{
		version: 13,
		sql: `
ALTER TABLE libraries ADD COLUMN unknown_year_label TEXT NOT NULL DEFAULT '';
ALTER TABLE libraries ADD COLUMN part_format TEXT NOT NULL DEFAULT '';
`,
	},
	{
		version: 14,
		sql: `
ALTER TABLE paired_peers ADD COLUMN addresses_json TEXT NOT NULL DEFAULT '[]';
`,
	},
	{
		version: 15,
		sql: `
ALTER TABLE libraries ADD COLUMN missing_code_folder TEXT NOT NULL DEFAULT '';
`,
	},
	{
		version: 16,
		sql: `
ALTER TABLE libraries ADD COLUMN organize_confirm_changes INTEGER NOT NULL DEFAULT 0;
`,
	},
	{version: 17, sql: `
ALTER TABLE works ADD COLUMN domain_meta_json TEXT NOT NULL DEFAULT '{}';
ALTER TABLE editions ADD COLUMN unit_kind TEXT NOT NULL DEFAULT 'feature';
ALTER TABLE editions ADD COLUMN unit_index INTEGER NOT NULL DEFAULT 0;
ALTER TABLE media_files ADD COLUMN unit_kind TEXT NOT NULL DEFAULT 'feature';
ALTER TABLE media_files ADD COLUMN unit_index INTEGER NOT NULL DEFAULT 0;
`},
	{version: 18, sql: downloadMigration},
	{
		version: 19,
		sql: `
CREATE TABLE IF NOT EXISTS sync_requests (
	request_id          TEXT PRIMARY KEY,
	peer_node_id        TEXT NOT NULL,
	source_node_id      TEXT NOT NULL,
	source_library_id   TEXT NOT NULL,
	source_library_name TEXT NOT NULL DEFAULT '',
	local_library_id    TEXT NOT NULL DEFAULT '',
	local_library_name  TEXT NOT NULL DEFAULT '',
	remote_library_id   TEXT NOT NULL DEFAULT '',
	remote_library_name TEXT NOT NULL DEFAULT '',
	direction           TEXT NOT NULL,
	status              TEXT NOT NULL DEFAULT 'pending',
	last_error          TEXT NOT NULL DEFAULT '',
	created_at          INTEGER NOT NULL DEFAULT 0,
	updated_at          INTEGER NOT NULL DEFAULT 0,
	responded_at        INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_sync_requests_peer_status
	ON sync_requests (peer_node_id, status, updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_sync_requests_local_status
	ON sync_requests (local_library_id, status, updated_at DESC);
`,
	},
	{
		version: 20,
		sql: `
UPDATE paired_peers
SET can_sync_userdata = 1,
    granted_perm_version = granted_perm_version + 1;

INSERT OR IGNORE INTO peer_library_permissions (
	node_id, library_id, can_browse, can_play, can_edit, can_backup,
	can_av1, can_files, can_download, sync_mode, remote_library_id, sync_group_id, can_sync, updated_at
)
SELECT pp.node_id, l.library_id, 1, 1, 0, 0, 1, 0, 1, 'stream', '', '', 0, 0
FROM paired_peers pp
CROSS JOIN libraries l
WHERE NOT EXISTS (
	SELECT 1 FROM library_roots lr
	WHERE lr.library_id = l.library_id
	  AND LOWER(REPLACE(lr.root_path, '\', '/')) LIKE '%/cache/offline'
);

UPDATE peer_library_permissions
SET can_browse   = 1,
    can_play     = 1,
    can_av1      = 1,
    can_download = 1,
    sync_mode    = CASE WHEN sync_mode = 'sync' THEN 'sync' ELSE 'stream' END;
`,
	},
	{
		version: 21,
		sql: `
ALTER TABLE paired_peers ADD COLUMN manual_addresses_json TEXT NOT NULL DEFAULT '[]';
ALTER TABLE paired_peers ADD COLUMN remote_endpoints_json TEXT NOT NULL DEFAULT '[]';
`,
		post: migratePairedPeerEndpointsTx,
	},
	{
		version: 22,
		sql: `
ALTER TABLE paired_peers ADD COLUMN mygo_node_id TEXT NOT NULL DEFAULT '';
CREATE INDEX IF NOT EXISTS idx_paired_peers_mygo_node_id ON paired_peers (mygo_node_id) WHERE mygo_node_id != '';
`,
		post: migratePairedPeerEndpointsV22Tx,
	},
}

const libraryCols = `library_id, name, mode, organize_confirmed, organize_confirm_changes, path_template, unknown_year_label, missing_code_folder, part_format, auto_fetch, backup_mode, av1_enabled, sync_group_id, organize_template_rev, organize_template_node, move_sidecars, sanitize_filenames, fetch_source_scope, fetch_mode, policy_rev, policy_node, created_at, updated_at`

func scanLibrary(scan func(dest ...any) error) (Library, error) {
	var l Library
	var orgConf, orgConfirmChg, af, av1, moveSidecars, sanitize int
	var orgNode, polNode string
	var created, updated int64
	if err := scan(
		&l.LibraryID, &l.Name, &l.Mode, &orgConf, &orgConfirmChg, &l.PathTemplate, &l.UnknownYearLabel, &l.MissingCodeFolder, &l.PartFormat, &af, &l.BackupMode, &av1,
		&l.SyncGroupID, &l.OrganizeTemplateRev, &orgNode, &moveSidecars, &sanitize,
		&l.FetchSourceScope, &l.FetchMode, &l.PolicyRev, &polNode, &created, &updated,
	); err != nil {
		return Library{}, err
	}
	l.OrganizeConfirmed = orgConf != 0
	l.OrganizeConfirmChanges = orgConfirmChg != 0
	l.AutoFetch = af != 0
	l.AV1Enabled = av1 != 0
	l.OrganizeTemplateNode = identity.NodeID(orgNode)
	l.MoveSidecars = moveSidecars != 0
	l.SanitizeFilenames = sanitize != 0
	l.PolicyNode = identity.NodeID(polNode)
	if l.FetchSourceScope == "" {
		l.FetchSourceScope = "default"
	}
	if l.FetchMode == "" {
		l.FetchMode = "missing"
	}
	l.CreatedAt = time.Unix(created, 0).UTC()
	l.UpdatedAt = time.Unix(updated, 0).UTC()
	return l, nil
}

// CreateLibrary inserts a new local library and its root folders into media.db.
// Notes: Mode defaults to ModeIndexOnly, AV1Enabled defaults to false, and
// MoveSidecars / SanitizeFilenames initialize to true (the schema default) so
// callers supplying a partial Library struct preserve safe defaults; use
// UpdateLibrarySettings to disable them explicitly.
func (s *Store) CreateLibrary(ctx context.Context, lib Library) (Library, error) {
	if lib.LibraryID == "" {
		lib.LibraryID = identity.NewLibraryID()
	}
	if !identity.ValidID(string(lib.LibraryID)) {
		return Library{}, fmt.Errorf("storage: invalid libraryID %q", lib.LibraryID)
	}
	if lib.Mode == "" {
		lib.Mode = ModeIndexOnly
	}
	if lib.PathTemplate == "" {
		lib.PathTemplate = "{Studio}/{Code}/{Code}.{Ext}"
	}
	if lib.BackupMode == "" {
		lib.BackupMode = "index_only"
	}
	if lib.FetchSourceScope == "" {
		lib.FetchSourceScope = "default"
	}
	if lib.FetchMode == "" {
		lib.FetchMode = "missing"
	}
	lib.UnknownYearLabel = strings.TrimSpace(lib.UnknownYearLabel)
	lib.MissingCodeFolder = strings.TrimSpace(lib.MissingCodeFolder)
	lib.PartFormat = strings.TrimSpace(lib.PartFormat)
	lib.MoveSidecars = true
	lib.SanitizeFilenames = true
	now := s.nowUnix()
	lib.CreatedAt = time.Unix(now, 0).UTC()
	lib.UpdatedAt = lib.CreatedAt

	tx, err := s.mediaDB.BeginTx(ctx, nil)
	if err != nil {
		return Library{}, err
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO libraries (
			library_id, name, mode, organize_confirmed, organize_confirm_changes, path_template, unknown_year_label, missing_code_folder, part_format, auto_fetch, backup_mode, av1_enabled,
			sync_group_id, organize_template_rev, organize_template_node,
			move_sidecars, sanitize_filenames, fetch_source_scope, fetch_mode,
			policy_rev, policy_node, created_at, updated_at
		)
		VALUES (?, ?, ?, 0, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, 1, ?, ?, ?, ?, ?, ?)`,
		string(lib.LibraryID), lib.Name, lib.Mode, boolInt(lib.OrganizeConfirmChanges), lib.PathTemplate, lib.UnknownYearLabel, lib.MissingCodeFolder, lib.PartFormat, boolInt(lib.AutoFetch), lib.BackupMode, boolInt(lib.AV1Enabled),
		lib.SyncGroupID, lib.OrganizeTemplateRev, string(lib.OrganizeTemplateNode),
		lib.FetchSourceScope, lib.FetchMode, lib.PolicyRev, string(lib.PolicyNode), now, now,
	); err != nil {
		return Library{}, err
	}
	cleanRoots := make([]string, 0, len(lib.Roots))
	for _, r := range lib.Roots {
		abs, err := filepath.Abs(r)
		if err != nil {
			return Library{}, err
		}
		clean := filepath.Clean(abs)
		if _, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO library_roots (library_id, root_path, available) VALUES (?, ?, 1)`, string(lib.LibraryID), clean); err != nil {
			return Library{}, err
		}
		cleanRoots = append(cleanRoots, clean)
	}
	lib.Roots = cleanRoots
	if !s.isOfflineCacheLibraryRoots(cleanRoots) {
		if _, err := tx.ExecContext(ctx, `
			INSERT OR IGNORE INTO peer_library_permissions (
				node_id, library_id, can_browse, can_play, can_edit, can_backup,
				can_av1, can_files, can_download, sync_mode, remote_library_id, sync_group_id, can_sync, updated_at
			)
			SELECT node_id, ?, 1, 1, 0, 0, 1, 0, 1, 'stream', '', '', 0, ?
			FROM paired_peers`, string(lib.LibraryID), now); err != nil {
			return Library{}, err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE paired_peers SET granted_perm_version = granted_perm_version + 1`); err != nil {
			return Library{}, err
		}
	}
	if err := tx.Commit(); err != nil {
		return Library{}, err
	}
	return lib, nil
}

// GetLibrary loads one configured local library and its root paths, or returns
// sql.ErrNoRows if libraryID does not exist.
func (s *Store) GetLibrary(ctx context.Context, libraryID identity.LibraryID) (Library, error) {
	l, err := scanLibrary(s.mediaDB.QueryRowContext(ctx, `SELECT `+libraryCols+` FROM libraries WHERE library_id = ?`, string(libraryID)).Scan)
	if err != nil {
		return Library{}, err
	}
	rrows, err := s.mediaDB.QueryContext(ctx, `SELECT root_path FROM library_roots WHERE library_id = ? ORDER BY root_path ASC`, string(l.LibraryID))
	if err != nil {
		return Library{}, err
	}
	defer rrows.Close()
	for rrows.Next() {
		var rp string
		if err := rrows.Scan(&rp); err != nil {
			return Library{}, err
		}
		l.Roots = append(l.Roots, rp)
	}
	return l, rrows.Err()
}

// RenameLibrary changes the display name of an existing local library.
func (s *Store) RenameLibrary(ctx context.Context, libraryID identity.LibraryID, name string) (Library, error) {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return Library{}, errors.New("storage: empty library name")
	}
	res, err := s.mediaDB.ExecContext(ctx, `UPDATE libraries SET name = ?, updated_at = ? WHERE library_id = ?`, trimmed, s.nowUnix(), string(libraryID))
	if err != nil {
		return Library{}, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return Library{}, sql.ErrNoRows
	}
	return s.GetLibrary(ctx, libraryID)
}

// AddLibraryRoot attaches a cleaned absolute root folder to libraryID.
func (s *Store) AddLibraryRoot(ctx context.Context, libraryID identity.LibraryID, rootPath string) (Library, error) {
	if strings.TrimSpace(rootPath) == "" {
		return Library{}, errors.New("storage: empty root path")
	}
	abs, err := filepath.Abs(rootPath)
	if err != nil {
		return Library{}, err
	}
	clean := filepath.Clean(abs)
	tx, err := s.mediaDB.BeginTx(ctx, nil)
	if err != nil {
		return Library{}, err
	}
	defer tx.Rollback()
	var exists int
	if err := tx.QueryRowContext(ctx, `SELECT 1 FROM libraries WHERE library_id = ?`, string(libraryID)).Scan(&exists); err != nil {
		return Library{}, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO library_roots (library_id, root_path, available) VALUES (?, ?, 1)`, string(libraryID), clean); err != nil {
		return Library{}, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE libraries SET updated_at = ? WHERE library_id = ?`, s.nowUnix(), string(libraryID)); err != nil {
		return Library{}, err
	}
	if err := tx.Commit(); err != nil {
		return Library{}, err
	}
	return s.GetLibrary(ctx, libraryID)
}

// RemoveLibraryRoot detaches rootPath from libraryID, removes its indexed
// media_files rows without touching files on disk or emitting sync tombstones,
// and reconciles affected local catalog entries.
func (s *Store) RemoveLibraryRoot(ctx context.Context, libraryID identity.LibraryID, rootPath string) error {
	clean := filepath.Clean(rootPath)
	if abs, err := filepath.Abs(rootPath); err == nil {
		clean = filepath.Clean(abs)
	}
	rows, err := s.mediaDB.QueryContext(ctx, `SELECT DISTINCT media_id FROM media_files WHERE library_id = ? AND root_path = ?`, string(libraryID), clean)
	if err != nil {
		return err
	}
	var affected []identity.MediaID
	for rows.Next() {
		var mid string
		if rows.Scan(&mid) == nil && mid != "" {
			affected = append(affected, identity.MediaID(mid))
		}
	}
	_ = rows.Close()

	tx, err := s.mediaDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `DELETE FROM media_files WHERE library_id = ? AND root_path = ?`, string(libraryID), clean); err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, `DELETE FROM library_roots WHERE library_id = ? AND root_path = ?`, string(libraryID), clean)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return sql.ErrNoRows
	}
	if _, err := tx.ExecContext(ctx, `UPDATE libraries SET updated_at = ? WHERE library_id = ?`, s.nowUnix(), string(libraryID)); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	for _, mid := range affected {
		var remain int
		if err := s.mediaDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM media_files WHERE media_id = ? AND library_id = ?`, string(mid), string(libraryID)).Scan(&remain); err != nil {
			return err
		}
		if remain == 0 {
			if _, err := s.MarkLocalCatalogDeleted(ctx, mid, libraryID); err != nil {
				return err
			}
		} else if err := s.SyncLocalCatalogAvailability(ctx, mid, libraryID); err != nil {
			return err
		}
	}
	return nil
}

// DeleteLibrary deletes a local library row (cascading its roots, indexed
// media_files, and per-library peer permissions) and marks its local
// catalog_entries deleted without deleting files on disk or emitting
// sync_file_tombstones.
// Notes: Use DeleteLibraryWithGuard when removing a library that may have
// active sync peers so offline peers receive a library_removed guard.
func (s *Store) DeleteLibrary(ctx context.Context, libraryID identity.LibraryID) error {
	res, err := s.mediaDB.ExecContext(ctx, `DELETE FROM libraries WHERE library_id = ?`, string(libraryID))
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return sql.ErrNoRows
	}
	s.stopPlaybacks("", libraryID)
	_, err = s.MarkLocalCatalogLibraryDeleted(ctx, libraryID)
	return err
}

// ListLibraries returns all configured local libraries with their root paths.
func (s *Store) ListLibraries(ctx context.Context) ([]Library, error) {
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT `+libraryCols+`
		FROM libraries
		ORDER BY created_at ASC, name ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var libs []Library
	for rows.Next() {
		l, err := scanLibrary(rows.Scan)
		if err != nil {
			return nil, err
		}
		libs = append(libs, l)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(libs) == 0 {
		return libs, nil
	}
	index := make(map[identity.LibraryID]int, len(libs))
	for i, l := range libs {
		index[l.LibraryID] = i
	}
	roots, err := s.mediaDB.QueryContext(ctx, `SELECT library_id,root_path FROM library_roots ORDER BY library_id,root_path`)
	if err != nil {
		return nil, err
	}
	defer roots.Close()
	for roots.Next() {
		var id identity.LibraryID
		var path string
		if err := roots.Scan(&id, &path); err != nil {
			return nil, err
		}
		if i, ok := index[id]; ok {
			libs[i].Roots = append(libs[i].Roots, path)
		}
	}
	return libs, roots.Err()
}

// UpsertWork inserts or updates a work in media.db while preserving any field
// locked by the user when update.Source != SourceUser.
// Returns: the committed Work (with updated MetadataRevision) or an error.
func (s *Store) UpsertWork(ctx context.Context, u WorkMetadataUpdate) (identity.Work, error) {
	if !identity.ValidID(string(u.MediaID)) {
		return identity.Work{}, fmt.Errorf("storage: invalid mediaID %q", u.MediaID)
	}
	if u.Source == "" {
		u.Source = SourceUser
	}
	tx, err := s.mediaDB.BeginTx(ctx, nil)
	if err != nil {
		return identity.Work{}, err
	}
	defer tx.Rollback()

	existing, found, err := getWorkTx(ctx, tx, u.MediaID)
	if err != nil {
		return identity.Work{}, err
	}

	locks := map[string]bool{}
	if found && u.Source != SourceUser {
		lrows, err := tx.QueryContext(ctx, `SELECT field_name FROM field_locks WHERE media_id = ? AND deleted = 0`, string(u.MediaID))
		if err != nil {
			return identity.Work{}, err
		}
		for lrows.Next() {
			var f string
			if err := lrows.Scan(&f); err != nil {
				_ = lrows.Close()
				return identity.Work{}, err
			}
			locks[CanonicalFieldLockName(f)] = true
		}
		if err := lrows.Close(); err != nil {
			return identity.Work{}, err
		}
	}

	next := existing
	changed := !found
	if !found {
		next = identity.Work{
			MediaID:          u.MediaID,
			Namespace:        u.Namespace,
			Code:             u.Code,
			ReviewState:      "unreviewed",
			MetadataRevision: 1,
			DomainMetaJSON:   "{}",
		}
	}
	if u.Namespace != "" && u.Namespace != next.Namespace && !locks["code"] {
		next.Namespace = u.Namespace
		changed = true
	}
	if u.Code != "" && u.Code != next.Code && !locks["code"] {
		next.Code = u.Code
		changed = true
	}
	if len(u.RawCodes) > 0 {
		prevJSON, _ := json.Marshal(next.RawCodes)
		nextJSON, _ := json.Marshal(u.RawCodes)
		if string(prevJSON) != string(nextJSON) {
			next.RawCodes = append([]string(nil), u.RawCodes...)
			changed = true
		}
	}
	reviewedProtected := found && existing.ReviewState == "reviewed" && u.Source != SourceUser
	clearSet := map[string]bool{}
	for _, cf := range u.ClearFields {
		if c := CanonicalFieldLockName(cf); c != "" {
			clearSet[c] = true
		}
	}
	applyField := func(name, incoming string, dst *string) {
		if incoming == "" {
			if clearSet[name] && !locks[name] && *dst != "" {
				*dst = ""
				changed = true
			}
			return
		}
		if locks[name] {
			return
		}
		// Manual review wins over Fetch, imports, and sync: automated sources
		// may fill empty fields on a reviewed work, never overwrite populated ones.
		if reviewedProtected && strings.TrimSpace(*dst) != "" {
			return
		}
		if *dst != incoming {
			*dst = incoming
			changed = true
		}
	}
	if u.StudioName != "" && !locks["studio"] && !(reviewedProtected && next.StudioID != "") {
		if sid, err := resolveEntityTx(ctx, tx, EntityStudio, u.StudioName); err != nil {
			return identity.Work{}, err
		} else if sid != "" && sid != next.StudioID {
			next.StudioID = sid
			changed = true
		}
	}
	if u.SeriesName != "" && !locks["series"] && !(reviewedProtected && next.SeriesID != "") {
		if sid, err := resolveEntityTx(ctx, tx, EntitySeries, u.SeriesName); err != nil {
			return identity.Work{}, err
		} else if sid != "" && sid != next.SeriesID {
			next.SeriesID = sid
			changed = true
		}
	}
	if raw := strings.TrimSpace(u.DomainMetaJSON); raw != "" {
		if !json.Valid([]byte(raw)) || raw[0] != '{' {
			return identity.Work{}, errors.New("storage: expected metadata object")
		}
		if !locks["domain_meta_json"] && (!reviewedProtected || next.DomainMetaJSON == "{}") && next.DomainMetaJSON != raw {
			next.DomainMetaJSON = raw
			changed = true
		}
	}
	applyField("title", u.Title, &next.Title)
	applyField("translated_title", u.TranslatedTitle, &next.TranslatedTitle)
	applyField("studio", u.StudioID, &next.StudioID)
	applyField("publisher", u.PublisherID, &next.PublisherID)
	applyField("series", u.SeriesID, &next.SeriesID)
	applyField("release_date", u.ReleaseDate, &next.ReleaseDate)
	applyField("synopsis", u.Synopsis, &next.Synopsis)
	applyField("cover", u.CoverAsset, &next.CoverAsset)
	if u.ReviewState != "" && (u.Source == SourceUser || next.ReviewState != "reviewed") && u.ReviewState != next.ReviewState {
		next.ReviewState = u.ReviewState
		changed = true
	}

	now := s.nowUnix()
	next.UpdatedAt = time.Unix(now, 0).UTC()
	rawJSON, _ := json.Marshal(next.RawCodes)
	if len(next.RawCodes) == 0 {
		rawJSON = []byte("[]")
	}

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO works (media_id, namespace, code, raw_codes_json, title, translated_title, studio_id, publisher_id, series_id, release_date, synopsis, cover_asset, review_state, metadata_revision, updated_at, domain_meta_json)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (media_id) DO UPDATE SET
			namespace         = excluded.namespace,
			code              = excluded.code,
			raw_codes_json    = excluded.raw_codes_json,
 domain_meta_json = excluded.domain_meta_json,
			title             = excluded.title,
			translated_title  = excluded.translated_title,
			studio_id         = excluded.studio_id,
			publisher_id      = excluded.publisher_id,
			series_id         = excluded.series_id,
			release_date      = excluded.release_date,
			synopsis          = excluded.synopsis,
			cover_asset       = excluded.cover_asset,
			review_state      = excluded.review_state,
			metadata_revision = excluded.metadata_revision,
			updated_at        = excluded.updated_at`,
		string(next.MediaID), next.Namespace, next.Code, string(rawJSON), next.Title, next.TranslatedTitle,
		next.StudioID, next.PublisherID, next.SeriesID, next.ReleaseDate, next.Synopsis, next.CoverAsset,
		next.ReviewState, next.MetadataRevision, now, next.DomainMetaJSON,
	); err != nil {
		return identity.Work{}, err
	}

	if !locks["performers"] && (u.ReplacePerfs || len(u.Performers) > 0) {
		var curPerfCount int
		if reviewedProtected {
			_ = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM work_performers WHERE media_id = ?`, string(next.MediaID)).Scan(&curPerfCount)
		}
		if !(reviewedProtected && curPerfCount > 0) {
			if u.ReplacePerfs {
				res, err := tx.ExecContext(ctx, `DELETE FROM work_performers WHERE media_id = ?`, string(next.MediaID))
				if err != nil {
					return identity.Work{}, err
				}
				if n, _ := res.RowsAffected(); n > 0 {
					changed = true
				}
			}
			for _, pname := range u.Performers {
				pid, err := resolveEntityTx(ctx, tx, EntityPerformer, pname)
				if err != nil {
					return identity.Work{}, err
				}
				if pid != "" {
					res, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO work_performers (media_id, performer_id) VALUES (?, ?)`, string(next.MediaID), pid)
					if err != nil {
						return identity.Work{}, err
					}
					if n, _ := res.RowsAffected(); n > 0 {
						changed = true
					}
				}
			}
		}
	}

	if !locks["tags"] && (u.ReplaceTags || len(u.Tags) > 0) {
		var curTagCount int
		if reviewedProtected {
			_ = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM work_tags WHERE media_id = ?`, string(next.MediaID)).Scan(&curTagCount)
		}
		if !(reviewedProtected && curTagCount > 0) {
			if u.ReplaceTags {
				res, err := tx.ExecContext(ctx, `DELETE FROM work_tags WHERE media_id = ?`, string(next.MediaID))
				if err != nil {
					return identity.Work{}, err
				}
				if n, _ := res.RowsAffected(); n > 0 {
					changed = true
				}
			}
			for _, tname := range u.Tags {
				tid, err := resolveEntityTx(ctx, tx, EntityTag, tname)
				if err != nil {
					return identity.Work{}, err
				}
				if tid != "" {
					res, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO work_tags (media_id, tag_id) VALUES (?, ?)`, string(next.MediaID), tid)
					if err != nil {
						return identity.Work{}, err
					}
					if n, _ := res.RowsAffected(); n > 0 {
						changed = true
					}
				}
			}
		}
	}

	if changed {
		if found {
			next.MetadataRevision++
		}
		metaSeq, err := nextSyncSeqTx(ctx, tx, SyncScopeMeta)
		if err != nil {
			return identity.Work{}, err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE works SET metadata_revision = ?, metadata_node = ?, sync_seq = ?, updated_at = ? WHERE media_id = ?`,
			next.MetadataRevision, string(s.localNode), metaSeq, now, string(next.MediaID)); err != nil {
			return identity.Work{}, err
		}
		if err := refreshWorkFTSTx(ctx, tx, string(next.MediaID)); err != nil {
			return identity.Work{}, err
		}
	}

	if err := tx.Commit(); err != nil {
		return identity.Work{}, err
	}
	return next, nil
}

// UpdateWorkFields explicitly updates named metadata fields on an existing work,
// allowing empty string values to clear fields that were previously populated
// (unlike UpsertWork, which ignores empty strings unless listed in ClearFields).
// Inputs: ctx, mediaID, map of canonical field names to values (title,
// translated_title, studio, publisher, series, release_date, synopsis, cover,
// review_state), and source (SourceUser overrides locks).
// Returns: the updated Work (sql.ErrNoRows if absent) or an error.
func (s *Store) UpdateWorkFields(ctx context.Context, mediaID identity.MediaID, fields map[string]string, source string) (identity.Work, error) {
	if !identity.ValidID(string(mediaID)) {
		return identity.Work{}, fmt.Errorf("storage: invalid mediaID %q", mediaID)
	}
	if source == "" {
		source = SourceUser
	}
	if len(fields) == 0 {
		return s.GetWork(ctx, mediaID)
	}
	tx, err := s.mediaDB.BeginTx(ctx, nil)
	if err != nil {
		return identity.Work{}, err
	}
	defer tx.Rollback()

	next, found, err := getWorkTx(ctx, tx, mediaID)
	if err != nil {
		return identity.Work{}, err
	}
	if !found {
		return identity.Work{}, sql.ErrNoRows
	}
	locks := map[string]bool{}
	if source != SourceUser {
		lrows, err := tx.QueryContext(ctx, `SELECT field_name FROM field_locks WHERE media_id = ? AND deleted = 0`, string(mediaID))
		if err != nil {
			return identity.Work{}, err
		}
		for lrows.Next() {
			var f string
			if err := lrows.Scan(&f); err != nil {
				_ = lrows.Close()
				return identity.Work{}, err
			}
			locks[CanonicalFieldLockName(f)] = true
		}
		if err := lrows.Close(); err != nil {
			return identity.Work{}, err
		}
	}
	changed := false
	setStr := func(name, val string, dst *string) {
		if locks[name] {
			return
		}
		if *dst != val {
			*dst = val
			changed = true
		}
	}
	for k, val := range fields {
		switch CanonicalFieldLockName(k) {
		case "title":
			setStr("title", val, &next.Title)
		case "translated_title":
			setStr("translated_title", val, &next.TranslatedTitle)
		case "studio":
			setStr("studio", val, &next.StudioID)
		case "publisher":
			setStr("publisher", val, &next.PublisherID)
		case "series":
			setStr("series", val, &next.SeriesID)
		case "release_date":
			setStr("release_date", val, &next.ReleaseDate)
		case "synopsis":
			setStr("synopsis", val, &next.Synopsis)
		case "cover":
			setStr("cover", val, &next.CoverAsset)
		case "review_state":
			if val != "" && (source == SourceUser || next.ReviewState != "reviewed") && next.ReviewState != val {
				next.ReviewState = val
				changed = true
			}
		}
	}
	if !changed {
		return next, nil
	}
	now := s.nowUnix()
	next.MetadataRevision++
	next.UpdatedAt = time.Unix(now, 0).UTC()
	metaSeq, err := nextSyncSeqTx(ctx, tx, SyncScopeMeta)
	if err != nil {
		return identity.Work{}, err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE works
		SET title = ?, translated_title = ?, studio_id = ?, publisher_id = ?, series_id = ?,
		    release_date = ?, synopsis = ?, cover_asset = ?, review_state = ?,
		    metadata_revision = ?, metadata_node = ?, sync_seq = ?, updated_at = ?
		WHERE media_id = ?`,
		next.Title, next.TranslatedTitle, next.StudioID, next.PublisherID, next.SeriesID,
		next.ReleaseDate, next.Synopsis, next.CoverAsset, next.ReviewState,
		next.MetadataRevision, string(s.localNode), metaSeq, now, string(mediaID),
	); err != nil {
		return identity.Work{}, err
	}
	if err := refreshWorkFTSTx(ctx, tx, string(mediaID)); err != nil {
		return identity.Work{}, err
	}
	if err := tx.Commit(); err != nil {
		return identity.Work{}, err
	}
	return next, nil
}

// GetWork returns a work's full metadata from media.db, or sql.ErrNoRows if absent.
func (s *Store) GetWork(ctx context.Context, mediaID identity.MediaID) (identity.Work, error) {
	tx, err := s.mediaDB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return identity.Work{}, err
	}
	defer tx.Rollback()
	w, found, err := getWorkTx(ctx, tx, mediaID)
	if err != nil {
		return identity.Work{}, err
	}
	if !found {
		return identity.Work{}, sql.ErrNoRows
	}
	return w, nil
}

func getWorkTx(ctx context.Context, tx *sql.Tx, mediaID identity.MediaID) (identity.Work, bool, error) {
	var w identity.Work
	var rawJSON string
	var upd int64
	err := tx.QueryRowContext(ctx, `
		SELECT media_id, namespace, code, raw_codes_json, title, translated_title, studio_id, publisher_id, series_id, release_date, synopsis, cover_asset, review_state, metadata_revision, updated_at, domain_meta_json
		FROM works WHERE media_id = ?`, string(mediaID)).Scan(
		&w.MediaID, &w.Namespace, &w.Code, &rawJSON, &w.Title, &w.TranslatedTitle,
		&w.StudioID, &w.PublisherID, &w.SeriesID, &w.ReleaseDate, &w.Synopsis, &w.CoverAsset,
		&w.ReviewState, &w.MetadataRevision, &upd, &w.DomainMetaJSON,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return identity.Work{}, false, nil
	}
	if err != nil {
		return identity.Work{}, false, err
	}
	_ = json.Unmarshal([]byte(rawJSON), &w.RawCodes)
	w.UpdatedAt = time.Unix(upd, 0).UTC()
	return w, true, nil
}

// CanonicalFieldLockName normalizes metadata field lock names so editors,
// Fetch, imports, and storage always agree on the same key.
func CanonicalFieldLockName(field string) string {
	switch strings.TrimSpace(strings.ToLower(field)) {
	case "code", "num":
		return "code"
	case "studio_id", "studio":
		return "studio"
	case "series_id", "series":
		return "series"
	case "publisher_id", "publisher":
		return "publisher"
	case "cover_asset", "cover":
		return "cover"
	case "performer", "performers":
		return "performers"
	case "tag", "tags":
		return "tags"
	default:
		return strings.TrimSpace(strings.ToLower(field))
	}
}

// SetFieldLock sets or clears (tombstones) a user lock on a metadata field of
// mediaID, advancing logical_rev so unlock tombstones propagate to sync peers.
func (s *Store) SetFieldLock(ctx context.Context, mediaID identity.MediaID, field string, locked bool) error {
	if !identity.ValidID(string(mediaID)) {
		return fmt.Errorf("storage: invalid mediaID %q", mediaID)
	}
	canon := CanonicalFieldLockName(field)
	if canon == "" {
		return errors.New("storage: empty field lock name")
	}
	now := s.nowUnix()
	if locked {
		_, err := s.mediaDB.ExecContext(ctx, `
			INSERT INTO field_locks (media_id, field_name, locked_by, locked_at, logical_rev, node_id, deleted)
			VALUES (?, ?, 'user', ?, 1, ?, 0)
			ON CONFLICT (media_id, field_name) DO UPDATE SET
				locked_by   = 'user',
				locked_at   = excluded.locked_at,
				logical_rev = CASE WHEN field_locks.deleted = 1 THEN field_locks.logical_rev + 1 ELSE field_locks.logical_rev END,
				node_id     = excluded.node_id,
				deleted     = 0`,
			string(mediaID), canon, now, string(s.localNode),
		)
		return err
	}
	_, err := s.mediaDB.ExecContext(ctx, `
		UPDATE field_locks
		SET deleted = 1, logical_rev = logical_rev + 1, node_id = ?, locked_at = ?
		WHERE media_id = ? AND field_name = ? AND deleted = 0`,
		string(s.localNode), now, string(mediaID), canon,
	)
	return err
}

// ListFieldLocks returns all active (non-deleted) locked field names for mediaID.
func (s *Store) ListFieldLocks(ctx context.Context, mediaID identity.MediaID) ([]string, error) {
	rows, err := s.mediaDB.QueryContext(ctx, `SELECT field_name FROM field_locks WHERE media_id = ? AND deleted = 0 ORDER BY field_name ASC`, string(mediaID))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var f string
		if err := rows.Scan(&f); err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	return out, rows.Err()
}

// AddEdition creates or updates an edition row belonging to a Work.
func (s *Store) AddEdition(ctx context.Context, ed identity.Edition) (identity.Edition, error) {
	if ed.EditionID == "" {
		ed.EditionID = identity.NewEditionID()
	}
	if !identity.ValidID(string(ed.EditionID)) || !identity.ValidID(string(ed.MediaID)) {
		return identity.Edition{}, errors.New("storage: invalid edition or media ID")
	}
	if ed.CutKind == "" {
		ed.CutKind = identity.CutStandard
	}
	if ed.PartCount <= 0 {
		ed.PartCount = 1
	}
	now := s.nowUnix()
	ed.CreatedAt = time.Unix(now, 0).UTC()
	var existingMedia, kind string
	var index int
	lookupErr := s.mediaDB.QueryRowContext(ctx, `SELECT media_id,unit_kind,unit_index FROM editions WHERE edition_id = ?`, string(ed.EditionID)).Scan(&existingMedia, &kind, &index)
	if lookupErr != nil && !errors.Is(lookupErr, sql.ErrNoRows) {
		return identity.Edition{}, lookupErr
	}
	if ed.UnitKind == "" {
		ed.UnitKind, ed.UnitIndex = kind, index
		if ed.UnitKind == "" {
			ed.UnitKind = "feature"
		}
	}
	if lookupErr == nil && existingMedia != string(ed.MediaID) {
		return identity.Edition{}, fmt.Errorf("storage: edition %s already belongs to media %s, cannot bind to %s", ed.EditionID, existingMedia, ed.MediaID)
	}
	_, err := s.mediaDB.ExecContext(ctx, `
		INSERT INTO editions (edition_id, media_id, label, cut_kind, duration_ms, part_count, created_at, logical_rev, node_id, deleted, updated_at, unit_kind, unit_index)
		VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?, 0, ?, ?, ?)
		ON CONFLICT (edition_id) DO UPDATE SET
			label       = CASE WHEN excluded.label != '' THEN excluded.label ELSE editions.label END,
			cut_kind    = excluded.cut_kind,
			duration_ms = CASE WHEN excluded.duration_ms > 0 THEN excluded.duration_ms ELSE editions.duration_ms END,
			part_count  = excluded.part_count,
 unit_kind=excluded.unit_kind,unit_index=excluded.unit_index,
			logical_rev = CASE WHEN editions.deleted = 1 THEN editions.logical_rev + 1 ELSE editions.logical_rev END,
			node_id     = excluded.node_id,
			deleted     = 0,
			updated_at  = excluded.updated_at
		WHERE editions.media_id = excluded.media_id`,
		string(ed.EditionID), string(ed.MediaID), ed.Label, ed.CutKind, ed.DurationMs, ed.PartCount, now, string(s.localNode), now, ed.UnitKind, ed.UnitIndex,
	)
	return ed, err
}

// SoftDeleteEdition marks an edition row as deleted with an incremented
// logical_rev so peers observe the edition tombstone during metadata sync.
func (s *Store) SoftDeleteEdition(ctx context.Context, editionID identity.EditionID) error {
	_, err := s.mediaDB.ExecContext(ctx, `
		UPDATE editions
		SET deleted = 1, logical_rev = logical_rev + 1, node_id = ?, updated_at = ?
		WHERE edition_id = ? AND deleted = 0`,
		string(s.localNode), s.nowUnix(), string(editionID),
	)
	return err
}

// ListEditions returns all active (non-deleted) editions of mediaID ordered by creation time.
func (s *Store) ListEditions(ctx context.Context, mediaID identity.MediaID) ([]identity.Edition, error) {
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT edition_id, media_id, label, cut_kind, duration_ms, part_count, created_at, unit_kind, unit_index
		FROM editions WHERE media_id = ? AND deleted = 0 ORDER BY created_at ASC, edition_id ASC`, string(mediaID))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []identity.Edition
	for rows.Next() {
		var e identity.Edition
		var created int64
		if err := rows.Scan(&e.EditionID, &e.MediaID, &e.Label, &e.CutKind, &e.DurationMs, &e.PartCount, &created, &e.UnitKind, &e.UnitIndex); err != nil {
			return nil, err
		}
		e.CreatedAt = time.Unix(created, 0).UTC()
		out = append(out, e)
	}
	return out, rows.Err()
}

const mediaFileCols = `file_id, media_id, edition_id, library_id, root_path, rel_path, content_hash, size_bytes, mtime_ns, duration_ms, video_codec, audio_codec, container, width, height, origin_file_id, origin_node_id, derived_from_file_id, file_role, part_number, available, updated_at, unit_kind, unit_index`

func (s *Store) scanMediaFile(scan func(dest ...any) error) (identity.MediaFile, error) {
	var f identity.MediaFile
	var avail int
	var upd int64
	if err := scan(
		&f.FileID, &f.MediaID, &f.EditionID, &f.LibraryID, &f.RootPath, &f.RelPath,
		&f.ContentHash, &f.SizeBytes, &f.MtimeNs, &f.DurationMs, &f.VideoCodec, &f.AudioCodec,
		&f.Container, &f.Width, &f.Height, &f.OriginFileID, &f.OriginNodeID,
		&f.DerivedFromFileID, &f.FileRole, &f.PartNumber, &avail, &upd, &f.UnitKind, &f.UnitIndex,
	); err != nil {
		return identity.MediaFile{}, err
	}
	if f.FileRole == "" {
		f.FileRole = identity.FileRoleOriginal
	}
	f.NodeID = s.localNode
	f.Available = avail != 0
	if upd > 0 {
		f.UpdatedAt = time.Unix(upd, 0).UTC()
	}
	return f, nil
}

// AddMediaFile registers a concrete local media file under an Edition and Library.
// Notes: enforces (edition_id, media_id) composite FK integrity and unique
// (library_id, root_path, rel_path) identity; when FileID is omitted for an
// already-registered path, the existing FileID is reused cleanly.
func (s *Store) AddMediaFile(ctx context.Context, f identity.MediaFile) (identity.MediaFile, error) {
	tx, err := s.mediaDB.BeginTx(ctx, nil)
	if err != nil {
		return identity.MediaFile{}, err
	}
	defer tx.Rollback()
	fileID, err := s.upsertMediaFileTx(ctx, tx, f, "")
	if err != nil {
		return identity.MediaFile{}, err
	}
	if err := tx.Commit(); err != nil {
		return identity.MediaFile{}, err
	}
	return s.GetMediaFile(ctx, fileID)
}

func (s *Store) upsertMediaFileTx(ctx context.Context, tx *sql.Tx, f identity.MediaFile, initialSyncFileID string) (identity.FileID, error) {
	cleanRoot := filepath.Clean(f.RootPath)
	cleanRel := filepath.ToSlash(filepath.Clean(f.RelPath))
	if !identity.ValidID(string(f.MediaID)) || !identity.ValidID(string(f.EditionID)) || !identity.ValidID(string(f.LibraryID)) {
		return "", errors.New("storage: invalid IDs for media file")
	}
	explicitRole := strings.TrimSpace(f.FileRole) != ""
	if !explicitRole {
		if f.OriginFileID != "" {
			f.FileRole = identity.FileRoleBackupCopy
		} else if f.DerivedFromFileID != "" {
			f.FileRole = identity.FileRoleAV1Derivative
		} else {
			f.FileRole = identity.FileRoleOriginal
		}
	}

	if f.FileID == "" {
		var existingID string
		err := tx.QueryRowContext(ctx, `SELECT file_id FROM media_files WHERE library_id = ? AND root_path = ? AND rel_path = ?`,
			string(f.LibraryID), cleanRoot, cleanRel).Scan(&existingID)
		if err == nil && existingID != "" {
			f.FileID = identity.FileID(existingID)
		} else if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return "", err
		} else {
			f.FileID = identity.NewFileID()
		}
	}
	if !identity.ValidID(string(f.FileID)) {
		return "", errors.New("storage: invalid fileID for media file")
	}
	now := s.nowUnix()
	f.NodeID = s.localNode
	f.RootPath = cleanRoot
	f.RelPath = cleanRel
	f.UpdatedAt = time.Unix(now, 0).UTC()
	syncFileID := ""
	if f.FileRole != identity.FileRoleOfflineCache {
		syncFileID = strings.TrimSpace(initialSyncFileID)
		if syncFileID == "" {
			syncFileID = string(f.FileID)
		}
	}
	initContentRev := int64(0)
	if f.Available {
		initContentRev = 1
	}
	_, err := tx.ExecContext(ctx, `
		INSERT INTO media_files (
			file_id, media_id, edition_id, library_id, root_path, rel_path,
			content_hash, size_bytes, mtime_ns, duration_ms, video_codec, audio_codec,
			container, width, height, origin_file_id, origin_node_id,
			derived_from_file_id, file_role, part_number, available, updated_at,
			sync_file_id, content_rev, unit_kind, unit_index
 )
 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,COALESCE(NULLIF(?,''),'feature'),?)
		ON CONFLICT (file_id) DO UPDATE SET
			media_id             = excluded.media_id,
			edition_id           = excluded.edition_id,
			library_id           = excluded.library_id,
			root_path            = excluded.root_path,
			rel_path             = excluded.rel_path,
			content_hash         = excluded.content_hash,
			size_bytes           = excluded.size_bytes,
			mtime_ns             = excluded.mtime_ns,
			duration_ms          = excluded.duration_ms,
			video_codec          = excluded.video_codec,
			audio_codec          = excluded.audio_codec,
			container            = excluded.container,
			width                = excluded.width,
			height               = excluded.height,
			origin_file_id       = CASE
				WHEN excluded.origin_file_id != '' THEN excluded.origin_file_id
				WHEN excluded.content_hash = '' OR media_files.content_hash = '' OR excluded.content_hash = media_files.content_hash THEN media_files.origin_file_id
				ELSE ''
			END,
			origin_node_id       = CASE
				WHEN excluded.origin_node_id != '' THEN excluded.origin_node_id
				WHEN excluded.content_hash = '' OR media_files.content_hash = '' OR excluded.content_hash = media_files.content_hash THEN media_files.origin_node_id
				ELSE ''
			END,
			derived_from_file_id = CASE
				WHEN excluded.derived_from_file_id != '' THEN excluded.derived_from_file_id
				WHEN excluded.content_hash = '' OR media_files.content_hash = '' OR excluded.content_hash = media_files.content_hash THEN media_files.derived_from_file_id
				ELSE ''
			END,
			file_role            = CASE
				WHEN ? = 1 THEN excluded.file_role
				WHEN excluded.origin_file_id != '' THEN excluded.file_role
				WHEN excluded.derived_from_file_id != '' THEN excluded.file_role
				WHEN (excluded.content_hash = '' OR media_files.content_hash = '' OR excluded.content_hash = media_files.content_hash) AND media_files.file_role != 'original' THEN media_files.file_role
				ELSE excluded.file_role
			END,
			sync_file_id         = CASE
				WHEN media_files.sync_file_id != '' THEN media_files.sync_file_id
				ELSE excluded.sync_file_id
			END,
			content_rev          = CASE
				WHEN media_files.content_rev > 0 THEN media_files.content_rev
				ELSE excluded.content_rev
			END,
			part_number          = excluded.part_number,
 unit_kind = CASE WHEN ? THEN excluded.unit_kind ELSE media_files.unit_kind END,
 unit_index = CASE WHEN ? THEN excluded.unit_index ELSE media_files.unit_index END,
			available            = excluded.available,
			updated_at           = excluded.updated_at`,
		string(f.FileID), string(f.MediaID), string(f.EditionID), string(f.LibraryID),
		cleanRoot, cleanRel,
		f.ContentHash, f.SizeBytes, f.MtimeNs, f.DurationMs, f.VideoCodec, f.AudioCodec, f.Container,
		f.Width, f.Height, string(f.OriginFileID), string(f.OriginNodeID),
		string(f.DerivedFromFileID), f.FileRole, f.PartNumber, boolInt(f.Available), now,
		syncFileID, initContentRev, f.UnitKind, f.UnitIndex, boolInt(explicitRole), f.UnitKind != "", f.UnitKind != "",
	)
	if err != nil {
		return "", err
	}
	return f.FileID, nil
}

// GetMediaFile looks up one local MediaFile by its validated FileID.
func (s *Store) GetMediaFile(ctx context.Context, fileID identity.FileID) (identity.MediaFile, error) {
	if !identity.ValidID(string(fileID)) {
		return identity.MediaFile{}, fmt.Errorf("storage: invalid fileID %q", fileID)
	}
	return s.scanMediaFile(s.mediaDB.QueryRowContext(ctx, `SELECT `+mediaFileCols+` FROM media_files WHERE file_id = ?`, string(fileID)).Scan)
}

// ListMediaFiles returns all local media files associated with mediaID.
func (s *Store) ListMediaFiles(ctx context.Context, mediaID identity.MediaID) ([]identity.MediaFile, error) {
	rows, err := s.mediaDB.QueryContext(ctx, `SELECT `+mediaFileCols+` FROM media_files WHERE media_id = ? ORDER BY updated_at DESC, file_id ASC`, string(mediaID))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []identity.MediaFile
	for rows.Next() {
		f, err := s.scanMediaFile(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	return out, rows.Err()
}

// ListLibraryAvailableFiles returns all available (available = 1) media_files
// rows inside libraryID ordered deterministically by rel_path and file_id.
func (s *Store) ListLibraryAvailableFiles(ctx context.Context, libraryID identity.LibraryID) ([]identity.MediaFile, error) {
	rows, err := s.mediaDB.QueryContext(ctx, `SELECT `+mediaFileCols+` FROM media_files WHERE library_id = ? AND available = 1 ORDER BY rel_path ASC, file_id ASC`, string(libraryID))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []identity.MediaFile
	for rows.Next() {
		f, err := s.scanMediaFile(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	return out, rows.Err()
}

// DeleteMediaFile removes a single media_files row and either marks its local
// catalog entry deleted when zero files remain for (media_id, library_id) or
// recalculates availability when other files still exist.
func (s *Store) DeleteMediaFile(ctx context.Context, fileID identity.FileID) error {
	var mediaID, libID string
	err := s.mediaDB.QueryRowContext(ctx, `SELECT media_id, library_id FROM media_files WHERE file_id = ?`, string(fileID)).Scan(&mediaID, &libID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if _, err := s.mediaDB.ExecContext(ctx, `DELETE FROM media_files WHERE file_id = ?`, string(fileID)); err != nil {
		return err
	}
	var totalCount int
	if err := s.mediaDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM media_files WHERE media_id = ? AND library_id = ?`, mediaID, libID).Scan(&totalCount); err != nil {
		return err
	}
	if totalCount == 0 {
		_, err = s.MarkLocalCatalogDeleted(ctx, identity.MediaID(mediaID), identity.LibraryID(libID))
		return err
	}
	return s.SyncLocalCatalogAvailability(ctx, identity.MediaID(mediaID), identity.LibraryID(libID))
}

// DeleteMediaFilesInLibrary removes every media_files row in libraryID and
// marks its local catalog entries deleted in catalog.db (used when clearing
// the Android offline media cache).
func (s *Store) DeleteMediaFilesInLibrary(ctx context.Context, libraryID identity.LibraryID) ([]identity.MediaID, error) {
	rows, err := s.mediaDB.QueryContext(ctx, `SELECT DISTINCT media_id FROM media_files WHERE library_id = ?`, string(libraryID))
	if err != nil {
		return nil, err
	}
	var affected []identity.MediaID
	for rows.Next() {
		var mid string
		if err := rows.Scan(&mid); err != nil {
			_ = rows.Close()
			return nil, err
		}
		affected = append(affected, identity.MediaID(mid))
	}
	_ = rows.Close()
	if _, err := s.mediaDB.ExecContext(ctx, `DELETE FROM media_files WHERE library_id = ?`, string(libraryID)); err != nil {
		return nil, err
	}
	for _, mid := range affected {
		if _, err := s.MarkLocalCatalogDeleted(ctx, mid, libraryID); err != nil {
			return affected, err
		}
	}
	return affected, nil
}

// CachePeerMetadata stores a TTL-bounded remote metadata summary in media.db.
func (s *Store) CachePeerMetadata(ctx context.Context, peerNode identity.NodeID, mediaID identity.MediaID, revision int64, summaryJSON string, ttl time.Duration) error {
	now := s.nowUnix()
	exp := now + int64(ttl.Seconds())
	_, err := s.mediaDB.ExecContext(ctx, `
		INSERT INTO peer_metadata_cache (node_id, media_id, metadata_revision, summary_json, fetched_at, expires_at)
		VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT (node_id, media_id) DO UPDATE SET
			metadata_revision = excluded.metadata_revision,
			summary_json      = excluded.summary_json,
			fetched_at        = excluded.fetched_at,
			expires_at        = excluded.expires_at`,
		string(peerNode), string(mediaID), revision, summaryJSON, now, exp,
	)
	return err
}

// PurgePeerMetadataCache deletes all cached remote metadata rows for peerNode.
func (s *Store) PurgePeerMetadataCache(ctx context.Context, peerNode identity.NodeID) error {
	_, err := s.mediaDB.ExecContext(ctx, `DELETE FROM peer_metadata_cache WHERE node_id = ?`, string(peerNode))
	return err
}

// PurgePeerMetadataCacheForMedia deletes cached remote metadata rows for
// peerNode limited to the specified mediaIDs.
func (s *Store) PurgePeerMetadataCacheForMedia(ctx context.Context, peerNode identity.NodeID, mediaIDs []identity.MediaID) error {
	for _, mid := range mediaIDs {
		if _, err := s.mediaDB.ExecContext(ctx, `DELETE FROM peer_metadata_cache WHERE node_id = ? AND media_id = ?`, string(peerNode), string(mid)); err != nil {
			return err
		}
	}
	return nil
}

// PurgeExpiredCaches deletes expired peer_metadata_cache and fetch_cache rows
// from media.db so long-running nodes reclaim cache space deterministically.
func (s *Store) PurgeExpiredCaches(ctx context.Context) (int64, error) {
	now := s.nowUnix()
	var total int64
	res1, err := s.mediaDB.ExecContext(ctx, `DELETE FROM peer_metadata_cache WHERE expires_at <= ?`, now)
	if err != nil {
		return 0, err
	}
	if n, _ := res1.RowsAffected(); n > 0 {
		total += n
	}
	res2, err := s.mediaDB.ExecContext(ctx, `DELETE FROM fetch_cache WHERE expires_at <= ?`, now)
	if err != nil {
		return total, err
	}
	if n, _ := res2.RowsAffected(); n > 0 {
		total += n
	}
	return total, nil
}

// PublishWorkCatalogRevision bumps catalog.db entries for every local library
// holding mediaID (or existing active local catalog rows) so peers observe the
// updated MetadataRevision, namespace, and code on their next incremental sync.
func (s *Store) PublishWorkCatalogRevision(ctx context.Context, mediaID identity.MediaID) error {
	w, err := s.GetWork(ctx, mediaID)
	if err != nil {
		return err
	}
	libs := map[identity.LibraryID]bool{}
	files, err := s.ListMediaFiles(ctx, mediaID)
	if err == nil {
		for _, f := range files {
			if f.Available {
				libs[f.LibraryID] = true
			} else if _, exists := libs[f.LibraryID]; !exists {
				libs[f.LibraryID] = false
			}
		}
	}
	// Also cover works registered directly without media_files.
	rows, err := s.catalogDB.QueryContext(ctx, `SELECT library_id, availability FROM catalog_entries WHERE node_id = ? AND media_id = ? AND deleted = 0`, string(s.localNode), string(mediaID))
	if err == nil {
		for rows.Next() {
			var lid string
			var av int
			if rows.Scan(&lid, &av) == nil {
				if _, exists := libs[identity.LibraryID(lid)]; !exists {
					libs[identity.LibraryID(lid)] = av == AvailabilityAvailable
				}
			}
		}
		_ = rows.Close()
	}
	for lid, avail := range libs {
		a := AvailabilityUnavailable
		if avail {
			a = AvailabilityAvailable
		}
		if _, err := s.UpsertLocalCatalogEntry(ctx, mediaID, lid, w.Namespace, w.Code, a, w.MetadataRevision); err != nil {
			return err
		}
	}
	return nil
}

// ReconcileCatalog repairs drift between media.db and local entries in
// catalog.db (e.g. after a crash between committing media.db and catalog.db).
// Uses single bulk reads from each DB and diffs in memory so startup
// reconciliation stays O(N) with zero N+1 SQLite queries at 50k+ scale.
// Returns the number of local catalog rows created, updated, or marked deleted.
func (s *Store) ReconcileCatalog(ctx context.Context) (int, error) {
	type key struct {
		mid identity.MediaID
		lid identity.LibraryID
	}
	type entryState struct {
		ns          string
		code        string
		syncGroupID string
		avail       int
		rev         int64
		del         int
	}
	expected := map[key]entryState{}
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT mf.media_id, mf.library_id, l.sync_group_id, w.namespace, w.code, MAX(mf.available), w.metadata_revision
		FROM media_files mf
		JOIN works w ON w.media_id = mf.media_id
		JOIN libraries l ON l.library_id = mf.library_id
		GROUP BY mf.media_id, mf.library_id`)
	if err != nil {
		return 0, err
	}
	for rows.Next() {
		var mid, lid, sg, ns, code string
		var av int
		var rev int64
		if err := rows.Scan(&mid, &lid, &sg, &ns, &code, &av, &rev); err != nil {
			_ = rows.Close()
			return 0, err
		}
		expected[key{identity.MediaID(mid), identity.LibraryID(lid)}] = entryState{ns: ns, code: code, syncGroupID: sg, avail: av, rev: rev}
	}
	if err := rows.Close(); err != nil {
		return 0, err
	}

	// Load all local catalog_entries in ONE bulk scan instead of N+1 queries.
	existing := make(map[key]entryState, len(expected))
	crows, err := s.catalogDB.QueryContext(ctx, `
		SELECT media_id, library_id, sync_group_id, namespace, code, availability, metadata_revision, deleted
		FROM catalog_entries WHERE node_id = ?`, string(s.localNode))
	if err != nil {
		return 0, err
	}
	for crows.Next() {
		var mid, lid, sg, ns, code string
		var av, del int
		var rev int64
		if err := crows.Scan(&mid, &lid, &sg, &ns, &code, &av, &rev, &del); err != nil {
			_ = crows.Close()
			return 0, err
		}
		existing[key{identity.MediaID(mid), identity.LibraryID(lid)}] = entryState{ns: ns, code: code, syncGroupID: sg, avail: av, rev: rev, del: del}
	}
	if err := crows.Close(); err != nil {
		return 0, err
	}

	repaired := 0
	for k, want := range expected {
		cur, ok := existing[k]
		if !ok || cur.del != 0 || cur.ns != want.ns || cur.code != want.code || cur.syncGroupID != want.syncGroupID || cur.avail != want.avail || cur.rev != want.rev {
			if _, err := s.UpsertLocalCatalogEntryWithGroup(ctx, k.mid, k.lid, want.syncGroupID, want.ns, want.code, want.avail, want.rev); err != nil {
				return repaired, err
			}
			repaired++
		}
	}

	// Mark any active local catalog entry with zero remaining media_files as
	// deleted (even if its works metadata row still exists in media.db) so
	// offline/unavailable ghost rows never persist after file deletion.
	for k, cur := range existing {
		if cur.del != 0 {
			continue
		}
		if _, ok := expected[k]; ok {
			continue
		}
		if _, err := s.MarkLocalCatalogDeleted(ctx, k.mid, k.lid); err != nil {
			return repaired, err
		}
		repaired++
	}
	return repaired, nil
}

// CountReviewPending returns the number of pending review items plus any works
// flagged review_state = 'pending' without an open review_items row.
func (s *Store) CountReviewPending(ctx context.Context) (int, error) {
	var openItems int
	if err := s.mediaDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM review_items WHERE status = 'pending'`).Scan(&openItems); err != nil {
		return 0, err
	}
	var legacyWorks int
	err := s.mediaDB.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM works w
		WHERE w.review_state = 'pending'
		  AND NOT EXISTS (SELECT 1 FROM review_items r WHERE r.media_id = w.media_id AND r.status = 'pending')`).Scan(&legacyWorks)
	return openItems + legacyWorks, err
}

// ListWorksByIDs fetches full work metadata for a batch of MediaIDs (for page
// hydration after QueryGlobalCatalog).
func (s *Store) ListWorksByIDs(ctx context.Context, ids []identity.MediaID) (map[identity.MediaID]identity.Work, error) {
	out := make(map[identity.MediaID]identity.Work, len(ids))
	for _, id := range ids {
		w, err := s.GetWork(ctx, id)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return nil, err
		}
		out[id] = w
	}
	return out, nil
}

// ReassignWorkIdentity updates oldMediaID's canonical (namespace, code),
// migrating or merging its metadata, editions, media files, relations, locks,
// field revisions, external identities, review items, and user data into the
// target deterministic (or fresh local) MediaID whenever the ID changes.
// Inputs: ctx, oldMediaID, newNamespace, newCode (empty clears to local), and
// lockCode (when true, locks the "code" field on the resulting work).
// Returns: the resulting MediaID and any error.
// Side effects: updates media.db (preserving edition_id and file_id via
// deferred foreign keys), userdata.db (via RemapUserdataIDs), and catalog.db
// (marking old empty catalog entries deleted and publishing the target entry).
// Never modifies or deletes source media files on disk.
func (s *Store) ReassignWorkIdentity(ctx context.Context, oldMediaID identity.MediaID, newNamespace, newCode string, lockCode bool) (identity.MediaID, error) {
	return s.reassignWorkToID(ctx, oldMediaID, "", newNamespace, newCode, lockCode)
}

func (s *Store) reassignWorkToID(ctx context.Context, oldMediaID, explicitTarget identity.MediaID, newNamespace, newCode string, lockCode bool) (identity.MediaID, error) {
	if !identity.ValidID(string(oldMediaID)) {
		return "", fmt.Errorf("storage: invalid mediaID %q", oldMediaID)
	}
	if explicitTarget != "" && !identity.ValidID(string(explicitTarget)) {
		return "", fmt.Errorf("storage: invalid target mediaID %q", explicitTarget)
	}
	cleanCode := strings.ToUpper(strings.TrimSpace(newCode))
	cleanNS := strings.ToLower(strings.TrimSpace(newNamespace))
	if cleanCode == "" {
		cleanNS = identity.NamespaceLocal
	} else if cleanNS == "" || cleanNS == identity.NamespaceLocal {
		cleanNS = identity.NamespaceStandard
	}

	oldFiles, _ := s.ListMediaFiles(ctx, oldMediaID)
	affectedLibs := map[identity.LibraryID]bool{}
	for _, f := range oldFiles {
		if f.LibraryID != "" {
			affectedLibs[f.LibraryID] = true
		}
	}
	if crows, cerr := s.catalogDB.QueryContext(ctx, `SELECT library_id FROM catalog_entries WHERE node_id = ? AND media_id = ? AND deleted = 0`, string(s.localNode), string(oldMediaID)); cerr == nil {
		for crows.Next() {
			var lid string
			if crows.Scan(&lid) == nil && lid != "" {
				affectedLibs[identity.LibraryID(lid)] = true
			}
		}
		_ = crows.Close()
	}

	tx, err := s.mediaDB.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()

	oldW, found, err := getWorkTx(ctx, tx, oldMediaID)
	if err != nil {
		return "", err
	}
	if !found {
		return "", sql.ErrNoRows
	}

	var targetMID identity.MediaID
	if explicitTarget != "" {
		targetMID = explicitTarget
	} else if cleanCode == "" {
		if oldW.Namespace == identity.NamespaceLocal && oldW.Code == "" {
			targetMID = oldMediaID
		} else {
			targetMID = identity.NewLocalMediaID()
		}
	} else {
		targetMID, err = identity.MediaIDForCode(cleanNS, cleanCode)
		if err != nil {
			return "", err
		}
	}

	now := s.nowUnix()
	if targetMID == oldMediaID {
		if oldW.Namespace != cleanNS || oldW.Code != cleanCode {
			metaSeq, err := nextSyncSeqTx(ctx, tx, SyncScopeMeta)
			if err != nil {
				return "", err
			}
			if _, err := tx.ExecContext(ctx, `
				UPDATE works
				SET namespace = ?, code = ?, metadata_revision = metadata_revision + 1,
				    metadata_node = ?, sync_seq = ?, updated_at = ?
				WHERE media_id = ?`,
				cleanNS, cleanCode, string(s.localNode), metaSeq, now, string(oldMediaID)); err != nil {
				return "", err
			}
			if _, err := tx.ExecContext(ctx, `DELETE FROM fetch_cache WHERE media_id = ?`, string(oldMediaID)); err != nil {
				return "", err
			}
			if err := refreshWorkFTSTx(ctx, tx, string(oldMediaID)); err != nil {
				return "", err
			}
		}
	} else {
		if _, err := tx.ExecContext(ctx, `PRAGMA defer_foreign_keys = ON`); err != nil {
			return "", err
		}
		targetW, targetFound, err := getWorkTx(ctx, tx, targetMID)
		if err != nil {
			return "", err
		}
		next := oldW
		next.MediaID = targetMID
		next.Namespace = cleanNS
		next.Code = cleanCode
		next.MetadataRevision = oldW.MetadataRevision + 1
		if targetFound {
			next = targetW
			if next.DomainMetaJSON == "{}" {
				next.DomainMetaJSON = oldW.DomainMetaJSON
			}
			next.Namespace = cleanNS
			next.Code = cleanCode
			if strings.TrimSpace(next.Title) == "" {
				next.Title = oldW.Title
			}
			if strings.TrimSpace(next.TranslatedTitle) == "" {
				next.TranslatedTitle = oldW.TranslatedTitle
			}
			if next.StudioID == "" {
				next.StudioID = oldW.StudioID
			}
			if next.PublisherID == "" {
				next.PublisherID = oldW.PublisherID
			}
			if next.SeriesID == "" {
				next.SeriesID = oldW.SeriesID
			}
			if strings.TrimSpace(next.ReleaseDate) == "" {
				next.ReleaseDate = oldW.ReleaseDate
			}
			if strings.TrimSpace(next.Synopsis) == "" {
				next.Synopsis = oldW.Synopsis
			}
			if next.CoverAsset == "" {
				next.CoverAsset = oldW.CoverAsset
			}
			if oldW.ReviewState == "reviewed" || next.ReviewState == "" {
				next.ReviewState = oldW.ReviewState
			}
			seenRaw := map[string]bool{}
			mergedRaw := make([]string, 0, len(targetW.RawCodes)+len(oldW.RawCodes))
			for _, rc := range append(append([]string(nil), targetW.RawCodes...), oldW.RawCodes...) {
				rc = strings.TrimSpace(rc)
				if rc != "" && !seenRaw[rc] {
					seenRaw[rc] = true
					mergedRaw = append(mergedRaw, rc)
				}
			}
			next.RawCodes = mergedRaw
			if oldW.MetadataRevision > next.MetadataRevision {
				next.MetadataRevision = oldW.MetadataRevision
			}
			next.MetadataRevision++
		}
		if next.ReviewState == "" {
			next.ReviewState = "unreviewed"
		}
		if next.MetadataRevision <= 0 {
			next.MetadataRevision = 1
		}
		rawJSON, _ := json.Marshal(next.RawCodes)
		if len(next.RawCodes) == 0 {
			rawJSON = []byte("[]")
		}
		metaSeq, err := nextSyncSeqTx(ctx, tx, SyncScopeMeta)
		if err != nil {
			return "", err
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO works (
				media_id, namespace, code, raw_codes_json, title, translated_title,
				studio_id, publisher_id, series_id, release_date, synopsis, cover_asset,
				review_state, metadata_revision, metadata_node, sync_seq, updated_at, domain_meta_json
			)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT (media_id) DO UPDATE SET
				namespace         = excluded.namespace,
				code              = excluded.code,
				raw_codes_json    = excluded.raw_codes_json,
 domain_meta_json = excluded.domain_meta_json,
				title             = excluded.title,
				translated_title  = excluded.translated_title,
				studio_id         = excluded.studio_id,
				publisher_id      = excluded.publisher_id,
				series_id         = excluded.series_id,
				release_date      = excluded.release_date,
				synopsis          = excluded.synopsis,
				cover_asset       = excluded.cover_asset,
				review_state      = excluded.review_state,
				metadata_revision = excluded.metadata_revision,
				metadata_node     = excluded.metadata_node,
				sync_seq          = excluded.sync_seq,
				updated_at        = excluded.updated_at`,
			string(next.MediaID), next.Namespace, next.Code, string(rawJSON), next.Title, next.TranslatedTitle,
			next.StudioID, next.PublisherID, next.SeriesID, next.ReleaseDate, next.Synopsis, next.CoverAsset,
			next.ReviewState, next.MetadataRevision, string(s.localNode), metaSeq, now, next.DomainMetaJSON,
		); err != nil {
			return "", err
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO field_locks (media_id, field_name, locked_by, locked_at, logical_rev, node_id, deleted)
			SELECT ?, field_name, locked_by, locked_at, logical_rev, node_id, deleted
			FROM field_locks WHERE media_id = ?
			ON CONFLICT (media_id, field_name) DO UPDATE SET
				locked_by   = excluded.locked_by,
				locked_at   = excluded.locked_at,
				logical_rev = excluded.logical_rev,
				node_id     = excluded.node_id,
				deleted     = excluded.deleted
			WHERE excluded.logical_rev > field_locks.logical_rev
			   OR (excluded.logical_rev = field_locks.logical_rev AND excluded.node_id > field_locks.node_id)`,
			string(targetMID), string(oldMediaID)); err != nil {
			return "", err
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO work_field_revs (media_id, field_name, logical_rev, node_id, source, updated_at)
			SELECT ?, field_name, logical_rev, node_id, source, updated_at
			FROM work_field_revs WHERE media_id = ?
			ON CONFLICT (media_id, field_name) DO UPDATE SET
				logical_rev = excluded.logical_rev,
				node_id     = excluded.node_id,
				source      = excluded.source,
				updated_at  = excluded.updated_at
			WHERE excluded.logical_rev > work_field_revs.logical_rev
			   OR (excluded.logical_rev = work_field_revs.logical_rev AND excluded.node_id > work_field_revs.node_id)`,
			string(targetMID), string(oldMediaID)); err != nil {
			return "", err
		}
		if _, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO work_performers (media_id, performer_id) SELECT ?, performer_id FROM work_performers WHERE media_id = ?`, string(targetMID), string(oldMediaID)); err != nil {
			return "", err
		}
		if _, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO work_tags (media_id, tag_id) SELECT ?, tag_id FROM work_tags WHERE media_id = ?`, string(targetMID), string(oldMediaID)); err != nil {
			return "", err
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT OR IGNORE INTO fetch_provenance (batch_id, media_id, provider_id, prev_snapshot_json, applied_fields_json, created_at, undone_at)
			SELECT batch_id, ?, provider_id, prev_snapshot_json, applied_fields_json, created_at, undone_at
			FROM fetch_provenance WHERE media_id = ?`,
			string(targetMID), string(oldMediaID)); err != nil {
			return "", err
		}
		// Update editions and media_files BEFORE external_identities so the
		// BEFORE UPDATE trigger trg_ext_id_edition_upd (which is NOT deferred
		// by PRAGMA defer_foreign_keys = ON) observes (edition_id, targetMID).
		if _, err := tx.ExecContext(ctx, `UPDATE editions SET media_id = ?, updated_at = ? WHERE media_id = ?`, string(targetMID), now, string(oldMediaID)); err != nil {
			return "", err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE media_files SET media_id = ?, updated_at = ? WHERE media_id = ?`, string(targetMID), now, string(oldMediaID)); err != nil {
			return "", err
		}
		for _, q := range []string{
			`UPDATE external_identities SET media_id = ? WHERE media_id = ?`,
			`UPDATE review_items SET media_id = ? WHERE media_id = ?`,
			`UPDATE backup_copies SET media_id = ? WHERE media_id = ?`,
			`UPDATE optimizer_jobs SET media_id = ? WHERE media_id = ?`,
			`UPDATE optimizer_recovery SET media_id = ? WHERE media_id = ?`,
			`UPDATE sync_file_tombstones SET media_id = ? WHERE media_id = ?`,
			`UPDATE sync_recovery SET media_id = ? WHERE media_id = ?`,
		} {
			if _, err := tx.ExecContext(ctx, q, string(targetMID), string(oldMediaID)); err != nil {
				return "", err
			}
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM fetch_cache WHERE media_id IN (?, ?)`, string(oldMediaID), string(targetMID)); err != nil {
			return "", err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM works_fts WHERE media_id = ?`, string(oldMediaID)); err != nil {
			return "", err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM works WHERE media_id = ?`, string(oldMediaID)); err != nil {
			return "", err
		}
		if err := refreshWorkFTSTx(ctx, tx, string(targetMID)); err != nil {
			return "", err
		}
	}

	if err := tx.Commit(); err != nil {
		return "", err
	}

	if targetMID != oldMediaID {
		if err := s.RemapUserdataIDs(ctx, oldMediaID, targetMID, "", ""); err != nil {
			return targetMID, err
		}
		for lid := range affectedLibs {
			_, _ = s.MarkLocalCatalogDeleted(ctx, oldMediaID, lid)
		}
	}
	if lockCode {
		if err := s.SetFieldLock(ctx, targetMID, "code", true); err != nil {
			return targetMID, err
		}
	}
	if err := s.PublishWorkCatalogRevision(ctx, targetMID); err != nil {
		return targetMID, err
	}
	// Ensure sync_group_id and availability reflect all files now on targetMID.
	if w, werr := s.GetWork(ctx, targetMID); werr == nil {
		curFiles, _ := s.ListMediaFiles(ctx, targetMID)
		availByLib := map[identity.LibraryID]bool{}
		for _, f := range curFiles {
			if f.LibraryID != "" && f.Available {
				availByLib[f.LibraryID] = true
			}
		}
		for lid := range affectedLibs {
			if lib, lerr := s.GetLibrary(ctx, lid); lerr == nil && lib.SyncGroupID != "" {
				avail := AvailabilityUnavailable
				if availByLib[lid] {
					avail = AvailabilityAvailable
				}
				_, _ = s.UpsertLocalCatalogEntryWithGroup(ctx, targetMID, lid, lib.SyncGroupID, w.Namespace, w.Code, avail, w.MetadataRevision)
			}
		}
	}
	return targetMID, nil
}

// ReidentifyUncodedWorks performs a fast, database-only pass over works with an
// empty catalog code (excluding pending review items and works whose "code"
// field is locked). When every parsed media_files.rel_path belonging to a work
// agrees on a single canonical (namespace, code), the work is migrated via
// ReassignWorkIdentity without touching disk or losing metadata/user data.
// Returns: the number of works reassigned and any fatal query error.
func (s *Store) ReidentifyUncodedWorks(ctx context.Context) (int, error) {
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT w.media_id, mf.rel_path
		FROM works w
		JOIN media_files mf ON mf.media_id = w.media_id
		WHERE TRIM(w.code) = ''
		  AND w.review_state != 'pending'
		  AND NOT EXISTS (
			  SELECT 1 FROM field_locks fl
			  WHERE fl.media_id = w.media_id AND fl.field_name = 'code' AND fl.deleted = 0
		  )
		ORDER BY w.media_id ASC, mf.available DESC, mf.updated_at DESC`)
	if err != nil {
		return 0, err
	}
	type candidate struct {
		ns       string
		code     string
		matched  bool
		conflict bool
	}
	var order []identity.MediaID
	byMedia := map[identity.MediaID]*candidate{}
	for rows.Next() {
		var rawMID, relPath string
		if err := rows.Scan(&rawMID, &relPath); err != nil {
			_ = rows.Close()
			return 0, err
		}
		mid := identity.MediaID(rawMID)
		c, ok := byMedia[mid]
		if !ok {
			c = &candidate{}
			byMedia[mid] = c
			order = append(order, mid)
		}
		if c.conflict {
			continue
		}
		parsed, ok := identity.ParseCodeFromRelPath(relPath)
		if !ok || parsed.Namespace == identity.NamespaceLocal || parsed.Code == "" {
			continue
		}
		if !c.matched {
			c.ns, c.code, c.matched = parsed.Namespace, parsed.Code, true
		} else if c.ns != parsed.Namespace || c.code != parsed.Code {
			c.conflict = true
		}
	}
	if err := rows.Close(); err != nil {
		return 0, err
	}
	reassigned := 0
	targets := map[identity.MediaID]bool{}
	for _, mid := range order {
		c := byMedia[mid]
		if !c.matched || c.conflict {
			continue
		}
		if newMID, err := s.ReassignWorkIdentity(ctx, mid, c.ns, c.code, false); err == nil {
			reassigned++
			targets[newMID] = true
		}
	}
	for mid := range targets {
		_, _ = s.ConsolidateMultiPartEditions(ctx, mid)
	}
	return reassigned, nil
}

// CanonicalizeCodedWorks repairs works whose non-empty catalog code sits on a
// non-canonical MediaID (for example drifted random local IDs or legacy
// namespace="local" rows), merging duplicates into their deterministic
// MediaIDForCode and consolidating split multi-part editions without touching
// files on disk.
// Returns: the number of works migrated/merged and any fatal query error.
func (s *Store) CanonicalizeCodedWorks(ctx context.Context) (int, error) {
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT w.media_id, w.namespace, w.code,
		       EXISTS (
		           SELECT 1 FROM field_locks fl
		           WHERE fl.media_id = w.media_id AND fl.field_name = 'code' AND fl.deleted = 0
		       ) AS code_locked
		FROM works w
		WHERE TRIM(w.code) != ''
		ORDER BY CASE WHEN w.review_state = 'reviewed' THEN 1 ELSE 0 END DESC,
		         CASE WHEN w.cover_asset != '' THEN 1 ELSE 0 END DESC,
		         w.updated_at DESC, w.media_id ASC`)
	if err != nil {
		return 0, err
	}
	type workRow struct {
		mid        identity.MediaID
		ns         string
		code       string
		codeLocked bool
	}
	var all []workRow
	presentNSCode := map[string]bool{}
	for rows.Next() {
		var rawMID, ns, code string
		var lockedInt int
		if err := rows.Scan(&rawMID, &ns, &code, &lockedInt); err != nil {
			_ = rows.Close()
			return 0, err
		}
		r := workRow{
			mid:        identity.MediaID(rawMID),
			ns:         strings.ToLower(strings.TrimSpace(ns)),
			code:       strings.ToUpper(strings.TrimSpace(code)),
			codeLocked: lockedInt != 0,
		}
		if r.code == "" {
			continue
		}
		all = append(all, r)
		presentNSCode[r.ns+":"+r.code] = true
	}
	if err := rows.Close(); err != nil {
		return 0, err
	}

	merged := 0
	targets := map[identity.MediaID]bool{}
	for _, r := range all {
		wantNS, wantCode := r.ns, r.code
		if wantNS == "" || wantNS == identity.NamespaceLocal {
			if p := identity.ParseCode(r.code); p.Matched && p.Namespace != identity.NamespaceLocal && p.Code != "" {
				wantNS, wantCode = p.Namespace, p.Code
			} else {
				wantNS = identity.NamespaceStandard
			}
		} else if !r.codeLocked {
			if p := identity.ParseCode(r.code); p.Matched && p.Namespace != identity.NamespaceLocal && p.Code == r.code && p.Namespace != wantNS {
				if presentNSCode[p.Namespace+":"+p.Code] {
					wantNS = p.Namespace
				}
			}
		}
		wantMID, err := identity.MediaIDForCode(wantNS, wantCode)
		if err != nil || (wantMID == r.mid && wantNS == r.ns && wantCode == r.code) {
			continue
		}
		if newMID, rerr := s.ReassignWorkIdentity(ctx, r.mid, wantNS, wantCode, false); rerr == nil {
			merged++
			targets[newMID] = true
		}
	}
	for mid := range targets {
		_, _ = s.ConsolidateMultiPartEditions(ctx, mid)
	}
	return merged, nil
}

// MergeWorks merges every work in sourceIDs into targetID, preserving all
// editions, media files, metadata (filling empty fields), locks, external
// identities, and user data without modifying files on disk, then consolidates
// compatible multi-part editions.
// Returns: the surviving canonical MediaID and any error.
func (s *Store) MergeWorks(ctx context.Context, targetID identity.MediaID, sourceIDs []identity.MediaID) (identity.MediaID, error) {
	if !identity.ValidID(string(targetID)) {
		return "", fmt.Errorf("storage: invalid target mediaID %q", targetID)
	}
	targetW, err := s.GetWork(ctx, targetID)
	if err != nil {
		return "", err
	}
	finalTarget := targetID
	cleanCode := strings.ToUpper(strings.TrimSpace(targetW.Code))
	cleanNS := strings.ToLower(strings.TrimSpace(targetW.Namespace))
	if cleanCode != "" {
		if cleanNS == "" || cleanNS == identity.NamespaceLocal {
			if p := identity.ParseCode(cleanCode); p.Matched && p.Namespace != identity.NamespaceLocal && p.Code != "" {
				cleanNS, cleanCode = p.Namespace, p.Code
			} else {
				cleanNS = identity.NamespaceStandard
			}
		}
		if wantMID, merr := identity.MediaIDForCode(cleanNS, cleanCode); merr == nil && wantMID != targetID {
			if reassigned, rerr := s.ReassignWorkIdentity(ctx, targetID, cleanNS, cleanCode, false); rerr == nil {
				finalTarget = reassigned
			}
		}
	}
	seen := map[identity.MediaID]bool{targetID: true, finalTarget: true}
	for _, srcID := range sourceIDs {
		if srcID == "" || seen[srcID] {
			continue
		}
		seen[srcID] = true
		if cleanCode != "" {
			if _, rerr := s.ReassignWorkIdentity(ctx, srcID, cleanNS, cleanCode, false); rerr != nil {
				return finalTarget, rerr
			}
		} else {
			if _, rerr := s.reassignWorkToID(ctx, srcID, finalTarget, identity.NamespaceLocal, "", false); rerr != nil {
				return finalTarget, rerr
			}
		}
	}
	_, _ = s.ConsolidateMultiPartEditions(ctx, finalTarget)
	return finalTarget, nil
}

// ConsolidateAllMultiPartWorks scans media.db for works whose multi-part files
// are split across multiple editions or carry a stale non-segmented edition and
// runs ConsolidateMultiPartEditions on each.
// Returns: the number of works updated and any fatal query error.
func (s *Store) ConsolidateAllMultiPartWorks(ctx context.Context) (int, error) {
	rows, err := s.mediaDB.QueryContext(ctx, `
		SELECT mf.media_id
		FROM media_files mf
		JOIN editions e ON e.edition_id = mf.edition_id AND e.deleted = 0
		GROUP BY mf.media_id
		HAVING COUNT(DISTINCT mf.edition_id) >= 2
		    OR (COUNT(DISTINCT CASE WHEN mf.part_number > 0 THEN mf.part_number END) >= 2 AND (
		            MAX(CASE WHEN mf.part_number > 0 AND e.cut_kind != 'segmented' THEN 1 ELSE 0 END) = 1
		            OR MIN(CASE WHEN mf.part_number > 0 THEN e.part_count END) < MAX(mf.part_number)
		       ))`)
	if err != nil {
		return 0, err
	}
	var mids []identity.MediaID
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			_ = rows.Close()
			return 0, err
		}
		mids = append(mids, identity.MediaID(raw))
	}
	if err := rows.Close(); err != nil {
		return 0, err
	}
	updated := 0
	for _, mid := range mids {
		if ok, cerr := s.ConsolidateMultiPartEditions(ctx, mid); cerr == nil && ok {
			updated++
		}
	}
	return updated, nil
}

// ConsolidateMultiPartEditions backfills missing part_number values from file
// paths and merges single-profile, multi-part-only editions of mediaID into one
// CutSegmented edition when part slots are disjoint or match via ContentHash /
// SameReencode. Emptied source editions have their external identities and user
// progress remapped before being soft-deleted.
// Returns: true if any row was modified, plus any error.
func (s *Store) ConsolidateMultiPartEditions(ctx context.Context, mediaID identity.MediaID) (bool, error) {
	w, err := s.GetWork(ctx, mediaID)
	if err != nil {
		return false, err
	}
	eds, err := s.ListEditions(ctx, mediaID)
	if err != nil {
		return false, err
	}
	files, err := s.ListMediaFiles(ctx, mediaID)
	if err != nil {
		return false, err
	}
	if len(files) == 0 {
		return false, nil
	}

	changed := false
	now := s.nowUnix()
	for i := range files {
		if files[i].PartNumber > 0 || strings.TrimSpace(files[i].RelPath) == "" {
			continue
		}
		p, ok := identity.ParseCodeFromRelPath(files[i].RelPath)
		if !ok || p.Part <= 0 {
			continue
		}
		if w.Code != "" && !strings.EqualFold(p.Code, w.Code) {
			continue
		}
		if _, uerr := s.mediaDB.ExecContext(ctx, `UPDATE media_files SET part_number = ?, updated_at = ? WHERE file_id = ?`, p.Part, now, string(files[i].FileID)); uerr == nil {
			files[i].PartNumber = p.Part
			changed = true
		}
	}

	edByID := make(map[identity.EditionID]identity.Edition, len(eds))
	for _, ed := range eds {
		edByID[ed.EditionID] = ed
	}
	filesByEd := map[identity.EditionID][]identity.MediaFile{}
	for _, f := range files {
		filesByEd[f.EditionID] = append(filesByEd[f.EditionID], f)
	}

	type profileGroup struct {
		profile identity.TimelineProfile
		traits  identity.ReleaseTraits
		edIDs   []identity.EditionID
	}
	groups := map[identity.TimelineProfile]*profileGroup{}
	var groupOrder []identity.TimelineProfile

	for _, ed := range eds {
		efList := filesByEd[ed.EditionID]
		if len(efList) == 0 {
			continue
		}
		pure := true
		var prof identity.TimelineProfile
		var traits identity.ReleaseTraits
		for i, f := range efList {
			if f.PartNumber <= 0 {
				pure = false
				break
			}
			fp, ft := timelineProfileForRelPath(f.RelPath)
			if i == 0 {
				prof = fp
			} else if fp != prof {
				pure = false
				break
			}
			traits.Special = traits.Special || ft.Special
			traits.ChineseSub = traits.ChineseSub || ft.ChineseSub
		}
		if !pure {
			continue
		}
		g, ok := groups[prof]
		if !ok {
			g = &profileGroup{profile: prof}
			groups[prof] = g
			groupOrder = append(groupOrder, prof)
		}
		g.traits.Special = g.traits.Special || traits.Special
		g.traits.ChineseSub = g.traits.ChineseSub || traits.ChineseSub
		g.edIDs = append(g.edIDs, ed.EditionID)
	}

	minPartOf := func(edID identity.EditionID) int {
		best := 0
		for _, f := range filesByEd[edID] {
			if f.PartNumber > 0 && (best == 0 || f.PartNumber < best) {
				best = f.PartNumber
			}
		}
		return best
	}

	for _, prof := range groupOrder {
		g := groups[prof]
		distinctParts := map[int]bool{}
		for _, edID := range g.edIDs {
			for _, f := range filesByEd[edID] {
				if f.PartNumber > 0 {
					distinctParts[f.PartNumber] = true
				}
			}
		}
		if len(g.edIDs) < 2 && len(distinctParts) < 2 {
			continue
		}
		sort.SliceStable(g.edIDs, func(i, j int) bool {
			ei, ej := edByID[g.edIDs[i]], edByID[g.edIDs[j]]
			si, sj := ei.CutKind == identity.CutSegmented, ej.CutKind == identity.CutSegmented
			if si != sj {
				return si
			}
			pi, pj := minPartOf(ei.EditionID), minPartOf(ej.EditionID)
			if pi != pj {
				return pi < pj
			}
			if !ei.CreatedAt.Equal(ej.CreatedAt) {
				return ei.CreatedAt.Before(ej.CreatedAt)
			}
			return ei.EditionID < ej.EditionID
		})

		targetID := g.edIDs[0]
		targetEd := edByID[targetID]
		slots := map[int][]identity.MediaFile{}
		for _, f := range filesByEd[targetID] {
			slots[f.PartNumber] = append(slots[f.PartNumber], f)
		}

		fitsTarget := func(f identity.MediaFile) bool {
			existing := slots[f.PartNumber]
			if len(existing) == 0 {
				return true
			}
			curID := identity.FileIdentity{
				MediaID:    mediaID,
				Namespace:  w.Namespace,
				Code:       w.Code,
				FileName:   strings.TrimSuffix(filepath.Base(f.RelPath), filepath.Ext(f.RelPath)),
				CutKind:    identity.CutSegmented,
				PartNumber: f.PartNumber,
				PartCount:  1,
				DurationMs: f.DurationMs,
			}
			for _, ef := range existing {
				if f.ContentHash != "" && strings.EqualFold(f.ContentHash, ef.ContentHash) {
					return true
				}
				efID := identity.FileIdentity{
					MediaID:    mediaID,
					Namespace:  w.Namespace,
					Code:       w.Code,
					FileName:   strings.TrimSuffix(filepath.Base(ef.RelPath), filepath.Ext(ef.RelPath)),
					CutKind:    identity.CutSegmented,
					PartNumber: ef.PartNumber,
					PartCount:  1,
					DurationMs: ef.DurationMs,
				}
				if f.DurationMs > 0 && identity.SameReencode(efID, curID) {
					return true
				}
			}
			return false
		}

		for _, srcID := range g.edIDs[1:] {
			srcFiles := filesByEd[srcID]
			allFit := true
			for _, f := range srcFiles {
				if !fitsTarget(f) {
					allFit = false
					break
				}
			}
			if !allFit {
				continue
			}
			tx, err := s.mediaDB.BeginTx(ctx, nil)
			if err != nil {
				return changed, err
			}
			ok := true
			for _, f := range srcFiles {
				if _, err := tx.ExecContext(ctx, `UPDATE media_files SET edition_id = ?, updated_at = ? WHERE file_id = ?`, string(targetID), now, string(f.FileID)); err != nil {
					ok = false
					break
				}
			}
			if ok {
				if _, err := tx.ExecContext(ctx, `UPDATE external_identities SET edition_id = ? WHERE media_id = ? AND edition_id = ?`, string(targetID), string(mediaID), string(srcID)); err != nil {
					ok = false
				}
			}
			if ok {
				if _, err := tx.ExecContext(ctx, `UPDATE editions SET deleted = 1, logical_rev = logical_rev + 1, node_id = ?, updated_at = ? WHERE edition_id = ? AND deleted = 0`, string(s.localNode), now, string(srcID)); err != nil {
					ok = false
				}
			}
			if !ok {
				_ = tx.Rollback()
				continue
			}
			if err := tx.Commit(); err != nil {
				return changed, err
			}
			_ = s.RemapUserdataIDs(ctx, "", "", srcID, targetID)
			for _, f := range srcFiles {
				f.EditionID = targetID
				slots[f.PartNumber] = append(slots[f.PartNumber], f)
				filesByEd[targetID] = append(filesByEd[targetID], f)
			}
			delete(filesByEd, srcID)
			changed = true
		}

		maxPart := 0
		targetParts := map[int]bool{}
		for p := range slots {
			if p > 0 {
				targetParts[p] = true
				if p > maxPart {
					maxPart = p
				}
			}
		}
		if len(targetParts) >= 2 && (targetEd.CutKind != identity.CutSegmented || targetEd.PartCount < maxPart || isGenericEditionLabel(targetEd.Label)) {
			targetEd.CutKind = identity.CutSegmented
			if maxPart > targetEd.PartCount {
				targetEd.PartCount = maxPart
			}
			if isGenericEditionLabel(targetEd.Label) {
				targetEd.Label = multiPartEditionLabel(g.profile, g.traits)
			}
			if _, aerr := s.AddEdition(ctx, targetEd); aerr == nil {
				changed = true
			}
		}
	}
	return changed, nil
}

func timelineProfileForRelPath(relPath string) (identity.TimelineProfile, identity.ReleaseTraits) {
	norm := strings.Trim(strings.ReplaceAll(strings.TrimSpace(relPath), `\`, "/"), "/")
	if norm == "" {
		return identity.TimelineProfile{}, identity.ReleaseTraits{}
	}
	parts := strings.Split(norm, "/")
	base := parts[len(parts)-1]
	stem := strings.TrimSuffix(base, filepath.Ext(base))
	cp := identity.ExtractTimelineProfile(stem)
	tr := identity.ExtractReleaseTraits(stem)
	if len(parts) >= 2 {
		parent := parts[len(parts)-2]
		pp := identity.ExtractTimelineProfile(parent)
		if cp.Variant == "" {
			cp.Variant = pp.Variant
		}
		if cp.Cut == "" {
			cp.Cut = pp.Cut
		}
		if cp.Projection == "" {
			cp.Projection = pp.Projection
		}
		pt := identity.ExtractReleaseTraits(parent)
		tr.Special = tr.Special || pt.Special
		tr.ChineseSub = tr.ChineseSub || pt.ChineseSub
	}
	return cp, tr
}

func isGenericEditionLabel(label string) bool {
	s := strings.TrimSpace(label)
	return s == "" || strings.EqualFold(s, "Original") || strings.HasPrefix(s, "Edition ")
}

func multiPartEditionLabel(p identity.TimelineProfile, tr identity.ReleaseTraits) string {
	base := domain.Current().Label(p, tr)
	if base != "" {
		return base + " (Multi-part)"
	}
	return "Multi-part"
}

// SetMediaFilePartNumbers atomically updates persisted part_number values (0..99)
// for the specified media files inside a single transaction.
// Inputs: ctx and assignments mapping FileID to part index (0 clears the slot).
// Returns: number of updated rows or an error.
func (s *Store) SetMediaFilePartNumbers(ctx context.Context, assignments map[identity.FileID]int) (int, error) {
	if len(assignments) == 0 {
		return 0, nil
	}
	for fid, part := range assignments {
		if !identity.ValidID(string(fid)) {
			return 0, fmt.Errorf("storage: invalid fileID %q", fid)
		}
		if part < 0 || part > 99 {
			return 0, fmt.Errorf("storage: invalid part number %d for %s", part, fid)
		}
	}
	tx, err := s.mediaDB.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	now := s.nowUnix()
	updated := 0
	for fid, part := range assignments {
		res, err := tx.ExecContext(ctx, `UPDATE media_files SET part_number = ?, updated_at = ? WHERE file_id = ?`, part, now, string(fid))
		if err != nil {
			return 0, err
		}
		n, _ := res.RowsAffected()
		updated += int(n)
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return updated, nil
}

// NormalizePartFormat returns the canonical persisted multi-part format token:
// "" for the default ("cd" -> cd1, cd2), or "num", "num2", "part".
func NormalizePartFormat(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "num", "num2", "part":
		return strings.ToLower(strings.TrimSpace(raw))
	default:
		return ""
	}
}

func boolInt(v bool) int {
	if v {
		return 1
	}
	return 0
}
