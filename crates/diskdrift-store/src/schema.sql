PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS app_meta (
    key                 TEXT PRIMARY KEY,
    value               INTEGER NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS volumes (
    volume_id           INTEGER PRIMARY KEY,
    volume_guid         TEXT NOT NULL UNIQUE,
    mount_point         TEXT NOT NULL,
    fs_type             TEXT NOT NULL,
    volume_serial       INTEGER NOT NULL,
    cluster_size        INTEGER NOT NULL,
    total_bytes         INTEGER NOT NULL,
    created_at          INTEGER NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS snapshots (
    snap_id             INTEGER PRIMARY KEY AUTOINCREMENT,
    volume_id           INTEGER NOT NULL REFERENCES volumes(volume_id),
    snap_seq            INTEGER NOT NULL,
    parent_snap_id      INTEGER REFERENCES snapshots(snap_id),
    scan_mode           TEXT NOT NULL CHECK (scan_mode IN ('FULL', 'INCREMENTAL_USN')),
    status              TEXT NOT NULL CHECK (status IN ('IN_PROGRESS', 'RECONCILING', 'COMPLETED', 'ABORTED')),
    started_at          INTEGER NOT NULL,
    completed_at        INTEGER,
    total_files         INTEGER NOT NULL DEFAULT 0,
    total_dirs          INTEGER NOT NULL DEFAULT 0,
    total_logical_bytes INTEGER NOT NULL DEFAULT 0,
    total_alloc_bytes   INTEGER NOT NULL DEFAULT 0,
    volume_used_bytes   INTEGER NOT NULL DEFAULT 0,
    access_denied_count INTEGER NOT NULL DEFAULT 0,
    usn_journal_id      INTEGER,
    next_usn            INTEGER,
    error_summary       TEXT,
    diff_config_json    TEXT,
    UNIQUE (volume_id, snap_seq)
) STRICT;

CREATE TABLE IF NOT EXISTS entities (
    entity_id           INTEGER PRIMARY KEY,
    volume_id           INTEGER NOT NULL REFERENCES volumes(volume_id),
    file_id_hi          INTEGER NOT NULL,
    file_id_lo          INTEGER NOT NULL,
    is_dir              INTEGER NOT NULL CHECK (is_dir IN (0, 1)),
    first_seen_seq      INTEGER NOT NULL
) STRICT;

CREATE INDEX IF NOT EXISTS idx_entities_vol_fid
    ON entities(volume_id, file_id_hi, file_id_lo);

CREATE TABLE IF NOT EXISTS extensions (
    ext_id              INTEGER PRIMARY KEY,
    ext                 TEXT NOT NULL UNIQUE,
    category            TEXT NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS entity_versions (
    version_id          INTEGER PRIMARY KEY,
    entity_id           INTEGER NOT NULL REFERENCES entities(entity_id),
    volume_id           INTEGER NOT NULL,
    parent_entity_id    INTEGER,
    name                TEXT NOT NULL,
    ext_id              INTEGER REFERENCES extensions(ext_id),
    logical_size        INTEGER NOT NULL,
    alloc_size          INTEGER NOT NULL,
    file_count          INTEGER NOT NULL DEFAULT 0,
    dir_count           INTEGER NOT NULL DEFAULT 0,
    mtime_ns            INTEGER NOT NULL,
    ctime_ns            INTEGER,
    attributes          INTEGER NOT NULL,
    reparse_tag         INTEGER NOT NULL DEFAULT 0,
    hard_link_count     INTEGER NOT NULL DEFAULT 1,
    is_partial          INTEGER NOT NULL DEFAULT 0,
    content_hash        BLOB,
    valid_from_seq      INTEGER NOT NULL,
    valid_to_seq        INTEGER
) STRICT;

CREATE TABLE IF NOT EXISTS change_events (
    event_id            INTEGER PRIMARY KEY,
    snap_id             INTEGER NOT NULL REFERENCES snapshots(snap_id),
    prev_snap_id        INTEGER NOT NULL REFERENCES snapshots(snap_id),
    entity_id           INTEGER NOT NULL REFERENCES entities(entity_id),
    change_type         TEXT NOT NULL CHECK (change_type IN (
        'ADDED','DELETED','SIZE_INCREASED','SIZE_DECREASED',
        'MODIFIED_META','RENAMED','MOVED','RENAMED_AND_MOVED'
    )),
    is_dir              INTEGER NOT NULL,
    old_parent_id       INTEGER,
    new_parent_id       INTEGER,
    old_name            TEXT,
    new_name            TEXT,
    old_logical_size    INTEGER NOT NULL DEFAULT 0,
    new_logical_size    INTEGER NOT NULL DEFAULT 0,
    old_alloc_size      INTEGER NOT NULL DEFAULT 0,
    new_alloc_size      INTEGER NOT NULL DEFAULT 0,
    delta_logical       INTEGER NOT NULL,
    delta_alloc         INTEGER NOT NULL,
    ext_id              INTEGER,
    confidence          TEXT NOT NULL DEFAULT 'EXACT' CHECK (confidence IN ('EXACT','HEURISTIC','HASH_VERIFIED'))
) STRICT;

CREATE TABLE IF NOT EXISTS scan_errors (
    error_id            INTEGER PRIMARY KEY,
    snap_id             INTEGER NOT NULL REFERENCES snapshots(snap_id),
    path                TEXT NOT NULL,
    os_error_code       INTEGER NOT NULL,
    message             TEXT NOT NULL
) STRICT;

-- Uncommitted staging table cleared automatically on startup crash recovery
CREATE TABLE IF NOT EXISTS scan_staging (
    snap_id             INTEGER NOT NULL,
    file_id_hi          INTEGER NOT NULL,
    file_id_lo          INTEGER NOT NULL,
    parent_file_id_hi   INTEGER,
    parent_file_id_lo   INTEGER,
    name                TEXT NOT NULL,
    is_dir              INTEGER NOT NULL,
    logical_size        INTEGER NOT NULL,
    alloc_size          INTEGER NOT NULL,
    mtime_ns            INTEGER NOT NULL,
    ctime_ns            INTEGER,
    attributes          INTEGER NOT NULL,
    reparse_tag         INTEGER NOT NULL DEFAULT 0
) STRICT;

-- Delta-only diff & temporal drill-down indexes
CREATE INDEX IF NOT EXISTS idx_ev_from
    ON entity_versions(volume_id, valid_from_seq, entity_id);

CREATE INDEX IF NOT EXISTS idx_ev_to
    ON entity_versions(volume_id, valid_to_seq, entity_id)
    WHERE valid_to_seq IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_ev_entity_seq
    ON entity_versions(entity_id, valid_from_seq DESC);

CREATE INDEX IF NOT EXISTS idx_ev_parent_temporal
    ON entity_versions(volume_id, parent_entity_id, valid_from_seq, valid_to_seq);

CREATE INDEX IF NOT EXISTS idx_ev_active_parent
    ON entity_versions(volume_id, parent_entity_id, valid_to_seq);

CREATE INDEX IF NOT EXISTS idx_ce_snap_delta
    ON change_events(snap_id, delta_alloc DESC);

CREATE INDEX IF NOT EXISTS idx_ce_snap_type
    ON change_events(snap_id, change_type, is_dir);

-- External-content FTS5 trigram index (zero duplicated name strings, instant substring search)
CREATE VIRTUAL TABLE IF NOT EXISTS entity_name_fts USING fts5(
    name,
    content='entity_versions',
    content_rowid='version_id',
    tokenize='trigram'
);

CREATE TRIGGER IF NOT EXISTS trg_ev_fts_ai AFTER INSERT ON entity_versions BEGIN
    INSERT INTO entity_name_fts(rowid, name) VALUES (new.version_id, new.name);
END;

CREATE TRIGGER IF NOT EXISTS trg_ev_fts_ad AFTER DELETE ON entity_versions BEGIN
    INSERT INTO entity_name_fts(entity_name_fts, rowid, name) VALUES('delete', old.version_id, old.name);
END;
