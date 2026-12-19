pub mod incremental;
pub mod queries;
use serde::Serialize;
use anyhow::{bail, Result};
use diskdrift_diff::{compute_partial_blake3, reconcile_snapshots, DiffConfig, EntitySnapshotState};
use diskdrift_platform::usn_incremental::UsnJournalCursor;
use diskdrift_platform::{FileId128, ScanErrorRecord, ScanOutput, ScannedEntry};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Clone)]
struct ActiveVersionMeta {
    entity_id: i64,
    version_id: i64,
    is_dir: bool,
    parent_eid: Option<i64>,
    name: String,
    logical_size: i64,
    alloc_size: i64,
    file_count: i64,
    dir_count: i64,
    mtime_ns: i64,
    ctime_ns: i64,
    attributes: u32,
    hl_count: u32,
    is_partial: bool,
    content_hash: Option<[u8; 32]>,
}

fn is_mft_reuse_entry(
    prev_is_dir: bool,
    prev_name: &str,
    prev_logical: i64,
    prev_ctime: i64,
    curr: &ScannedEntry,
    ctime_tol_ns: i64,
) -> bool {
    if prev_is_dir != curr.is_dir {
        return true;
    }
    if !curr.is_dir
        && prev_ctime > 0
        && curr.ctime_ns > prev_ctime.saturating_add(ctime_tol_ns)
        && prev_name != curr.name
        && prev_logical != curr.logical_size
    {
        return true;
    }
    false
}

fn build_entry_live_path(
    mount_point: &Path,
    entry_idx: usize,
    entries: &[ScannedEntry],
    fid_to_idx: &HashMap<FileId128, usize>,
) -> Option<PathBuf> {
    let mut parts: Vec<&str> = Vec::new();
    let mut curr = entry_idx;
    let mut depth = 0usize;
    loop {
        depth += 1;
        if depth > 1024 {
            return None;
        }
        let e = &entries[curr];
        let Some(pfid) = e.parent_file_id else {
            break;
        };
        parts.push(&e.name);
        curr = *fid_to_idx.get(&pfid)?;
    }
    let mut path = mount_point.to_path_buf();
    for part in parts.into_iter().rev() {
        path.push(part);
    }
    Some(path)
}

const SCHEMA_SQL: &str = include_str!("schema.sql");

pub struct FsStore {
    conn: Connection,
}

#[derive(Debug, Clone, Default)]
pub struct RecoveryReport {
    pub aborted_snapshots: usize,
    pub staging_rows_cleared: usize,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CommitSummary {
    pub snap_id: i64,
    pub snap_seq: i64,
    pub deduped_hardlink_files: usize,
    pub deduped_alloc_bytes_saved: i64,
    pub partial_dirs_marked: usize,
    pub change_events_materialized: usize,
    pub total_logical_bytes: i64,
    pub total_alloc_bytes: i64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DeleteSnapshotSummary {
    pub deleted_snap_id: i64,
    pub deleted_snap_seq: i64,
    pub volume_id: i64,
    pub versions_removed: usize,
    pub entities_pruned: usize,
    pub remaining_snapshots: usize,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DiffRow {
    pub entity_id: i64,
    pub is_dir: bool,
    pub change_type: String,
    pub old_name: Option<String>,
    pub new_name: Option<String>,
    pub old_alloc_size: i64,
    pub new_alloc_size: i64,
    pub delta_alloc: i64,
    pub confidence: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CategoryGrowthRow {
    pub category: String,
    pub event_count: i64,
    pub net_delta_alloc: i64,
    pub added_alloc: i64,
    pub removed_alloc: i64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TreemapNode {
    pub entity_id: i64,
    pub parent_entity_id: Option<i64>,
    pub name: String,
    pub is_dir: bool,
    pub logical_size: i64,
    pub alloc_size: i64,
    pub file_count: i64,
    pub is_partial: bool,
    pub depth: i64,
    pub is_other_bucket: bool,
}

pub(crate) fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

pub(crate) fn classify_extension(name: &str) -> (String, &'static str) {
    let ext = match name.rsplit_once('.') {
        Some((stem, e)) if !stem.is_empty() && !e.is_empty() && e.len() <= 16 => {
            e.to_ascii_lowercase()
        }
        _ => return (String::new(), "other"),
    };
    let cat = match ext.as_str() {
        "mp4" | "mkv" | "avi" | "mov" | "wmv" | "webm" | "flv" | "m4v" => "video",
        "jpg" | "jpeg" | "png" | "gif" | "webp" | "bmp" | "tiff" | "svg" | "heic" | "raw" | "psd" => "image",
        "zip" | "7z" | "rar" | "tar" | "gz" | "bz2" | "xz" | "zst" | "iso" | "cab" => "archive",
        "exe" | "dll" | "msi" | "sys" | "so" | "dylib" | "bin" | "appimage" => "exec",
        "rs" | "py" | "ts" | "tsx" | "js" | "jsx" | "c" | "cpp" | "h" | "hpp" | "cs" | "go" | "java" | "json" | "toml" | "yaml" | "yml" | "sql" | "html" | "css" => "code",
        "pdf" | "doc" | "docx" | "xls" | "xlsx" | "ppt" | "pptx" | "txt" | "md" | "csv" | "rtf" => "doc",
        "db" | "sqlite" | "sqlite3" | "mdb" | "parquet" | "ldb" | "wal" | "ibd" => "db",
        "tmp" | "temp" | "bak" | "log" | "dmp" | "cache" | "crdownload" | "part" => "temp",
        _ => "other",
    };
    (ext, cat)
}

struct RollupResult {
    agg_logical: Vec<i64>,
    agg_alloc: Vec<i64>,
    agg_files: Vec<i64>,
    agg_dirs: Vec<i64>,
    hard_link_counts: Vec<u32>,
    is_partial: Vec<bool>,
    deduped_hardlink_files: usize,
    deduped_alloc_bytes_saved: i64,
    partial_dirs_marked: usize,
    root_logical: i64,
    root_alloc: i64,
}

fn compute_directory_rollups(
    entries: &[ScannedEntry],
    errors: &[ScanErrorRecord],
) -> RollupResult {
    let n = entries.len();
    let mut children_map: HashMap<FileId128, Vec<usize>> = HashMap::new();
    let mut dir_id_to_idx: HashMap<FileId128, usize> = HashMap::new();
    let mut file_id_occurrences: HashMap<FileId128, Vec<usize>> = HashMap::new();

    for (i, e) in entries.iter().enumerate() {
        if e.is_dir {
            dir_id_to_idx.insert(e.file_id, i);
        } else {
            file_id_occurrences.entry(e.file_id).or_default().push(i);
        }
        if let Some(pid) = e.parent_file_id {
            children_map.entry(pid).or_default().push(i);
        }
    }

    let mut parent_idx: Vec<Option<usize>> = vec![None; n];
    for (i, e) in entries.iter().enumerate() {
        if let Some(pid) = e.parent_file_id {
            parent_idx[i] = dir_id_to_idx.get(&pid).copied();
        }
    }

    let mut hard_link_counts = vec![1u32; n];
    let mut deduped_hardlink_files = 0usize;
    let mut deduped_alloc_bytes_saved = 0i64;
    for idxs in file_id_occurrences.values() {
        let observed = idxs.len() as u32;
        if observed > 1 {
            deduped_hardlink_files += 1;
            let alloc_once = entries[idxs[0]].alloc_size.max(0);
            deduped_alloc_bytes_saved += alloc_once * ((observed - 1) as i64);
        }
        for &idx in idxs {
            hard_link_counts[idx] = observed.max(entries[idx].hard_link_count).max(1);
        }
    }

    let mut agg_logical = vec![0i64; n];
    let mut agg_alloc = vec![0i64; n];
    let mut agg_files = vec![0i64; n];
    let mut agg_dirs = vec![0i64; n];

    let mut post_order = Vec::with_capacity(n);
    let mut stack: Vec<usize> = entries
        .iter()
        .enumerate()
        .filter(|(_, e)| e.parent_file_id.is_none())
        .map(|(i, _)| i)
        .collect();
    while let Some(idx) = stack.pop() {
        post_order.push(idx);
        if entries[idx].is_dir {
            if let Some(kids) = children_map.get(&entries[idx].file_id) {
                for &k in kids {
                    stack.push(k);
                }
            }
        }
    }

    for &idx in post_order.iter().rev() {
        let e = &entries[idx];
        if !e.is_dir {
            agg_logical[idx] = e.logical_size.max(0);
            agg_alloc[idx] = e.alloc_size.max(0);
        } else if let Some(kids) = children_map.get(&e.file_id) {
            let mut l = 0i64;
            let mut a = 0i64;
            let mut f = 0i64;
            let mut d = 0i64;
            for &k in kids {
                l += agg_logical[k];
                if entries[k].is_dir {
                    a += agg_alloc[k];
                    d += 1 + agg_dirs[k];
                    f += agg_files[k];
                } else {
                    f += 1;
                    if file_id_occurrences
                        .get(&entries[k].file_id)
                        .map(|v| v.len())
                        .unwrap_or(1)
                        == 1
                    {
                        a += agg_alloc[k];
                    }
                }
            }
            agg_logical[idx] = l;
            agg_alloc[idx] = a;
            agg_files[idx] = f;
            agg_dirs[idx] = d;
        }
    }

    let mut credited_ancestors: HashSet<usize> = HashSet::with_capacity(32);
    for idxs in file_id_occurrences.values() {
        if idxs.len() <= 1 {
            continue;
        }
        let alloc_once = entries[idxs[0]].alloc_size.max(0);
        if alloc_once == 0 {
            continue;
        }
        credited_ancestors.clear();
        for &file_idx in idxs {
            let mut curr = parent_idx[file_idx];
            while let Some(anc) = curr {
                if !credited_ancestors.insert(anc) {
                    break;
                }
                agg_alloc[anc] += alloc_once;
                curr = parent_idx[anc];
            }
        }
    }

    let mut is_partial = vec![false; n];
    let mut partial_dirs_marked = 0usize;
    for err in errors {
        if let Some(failed_fid) = err.dir_file_id {
            if let Some(&start_idx) = dir_id_to_idx.get(&failed_fid) {
                let mut curr = Some(start_idx);
                while let Some(idx) = curr {
                    if is_partial[idx] {
                        break;
                    }
                    is_partial[idx] = true;
                    partial_dirs_marked += 1;
                    curr = parent_idx[idx];
                }
            }
        }
    }

    let mut root_logical = 0i64;
    let mut root_alloc = 0i64;
    for (i, e) in entries.iter().enumerate() {
        if e.parent_file_id.is_none() {
            root_logical += agg_logical[i];
            root_alloc += agg_alloc[i];
        }
    }

    RollupResult {
        agg_logical,
        agg_alloc,
        agg_files,
        agg_dirs,
        hard_link_counts,
        is_partial,
        deduped_hardlink_files,
        deduped_alloc_bytes_saved,
        partial_dirs_marked,
        root_logical,
        root_alloc,
    }
}

impl FsStore {
    pub fn connection(&self) -> &Connection {
        &self.conn
    }

    pub fn open(path: &Path) -> Result<(Self, RecoveryReport)> {
        let conn = Connection::open(path)?;
        conn.execute_batch(
            "
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = NORMAL;
            PRAGMA foreign_keys = ON;
            PRAGMA cache_size = -131072;
            PRAGMA mmap_size = 536870912;
            PRAGMA temp_store = MEMORY;
            ",
        )?;
        conn.execute_batch(SCHEMA_SQL)?;
        let _ = conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");
        let mut store = Self { conn };
        let report = store.recover_interrupted_snapshots()?;
        Ok((store, report))
    }

    /// Corrects a stored volume with what the current scan found out about it.
    /// An unknown file system or a total size of 0 (not measured) keeps the stored value.
    pub fn update_volume_metadata(&self, volume_id: i64, fs_type: &str, total_bytes: i64) -> Result<()> {
        Self::write_volume_metadata(&self.conn, volume_id, fs_type, total_bytes)
    }

    fn write_volume_metadata(
        conn: &Connection,
        volume_id: i64,
        fs_type: &str,
        total_bytes: i64,
    ) -> Result<()> {
        if fs_type != diskdrift_platform::UNKNOWN_FS_TYPE {
            conn.execute(
                "UPDATE volumes SET fs_type = ?1 WHERE volume_id = ?2",
                params![fs_type, volume_id],
            )?;
        }
        if total_bytes > 0 {
            conn.execute(
                "UPDATE volumes SET total_bytes = ?1 WHERE volume_id = ?2",
                params![total_bytes, volume_id],
            )?;
        }
        Ok(())
    }

    pub fn recover_interrupted_snapshots(&mut self) -> Result<RecoveryReport> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let staging_cleared = tx.execute("DELETE FROM scan_staging", [])?;
        let aborted = tx.execute(
            "UPDATE snapshots
             SET status = 'ABORTED',
                 completed_at = COALESCE(completed_at, ?1),
                 error_summary = COALESCE(error_summary, 'Interrupted scan recovered on startup')
             WHERE status IN ('IN_PROGRESS', 'RECONCILING')",
            params![unix_now()],
        )?;
        tx.commit()?;
        Ok(RecoveryReport {
            aborted_snapshots: aborted,
            staging_rows_cleared: staging_cleared,
        })
    }

    pub fn lookup_volume(&self, mount_point: &str) -> Result<Option<i64>> {
        let guid = format!("vol:{}", mount_point.to_ascii_uppercase());
        self.conn
            .query_row(
                "SELECT volume_id FROM volumes WHERE volume_guid = ?1",
                params![guid],
                |r| r.get(0),
            )
            .optional()
            .map_err(Into::into)
    }

    pub fn ensure_volume(&self, mount_point: &str, fs_type: &str) -> Result<i64> {
        let guid = format!("vol:{}", mount_point.to_ascii_uppercase());
        self.conn.execute(
            "INSERT OR IGNORE INTO volumes
             (volume_guid, mount_point, fs_type, volume_serial, cluster_size, total_bytes, created_at)
             VALUES (?1, ?2, ?3, 0, 0, 0, ?4)",
            params![guid, mount_point, fs_type, unix_now()],
        )?;
        let vol_id: i64 = self.conn.query_row(
            "SELECT volume_id FROM volumes WHERE volume_guid = ?1",
            params![guid],
            |r| r.get(0),
        )?;
        Ok(vol_id)
    }

    /// Atomically ensures the volume row, updates metadata, and commits a full snapshot
    /// inside a single SQLite transaction so a commit failure never leaves an orphan 0-snap volume.
    pub fn commit_full_snapshot_for_mount(
        &mut self,
        mount_point: &str,
        fs_type: &str,
        total_bytes: i64,
        scan: &ScanOutput,
        diff_config: &DiffConfig,
        usn_cursor: Option<UsnJournalCursor>,
    ) -> Result<(i64, CommitSummary)> {
        if scan.cancelled {
            bail!("Refusing to commit a cancelled scan as a completed snapshot.");
        }
        let guid = format!("vol:{}", mount_point.to_ascii_uppercase());
        let rollup = compute_directory_rollups(&scan.entries, &scan.errors);
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "INSERT OR IGNORE INTO volumes
             (volume_guid, mount_point, fs_type, volume_serial, cluster_size, total_bytes, created_at)
             VALUES (?1, ?2, ?3, 0, 0, 0, ?4)",
            params![guid, mount_point, fs_type, unix_now()],
        )?;
        let volume_id: i64 = tx.query_row(
            "SELECT volume_id FROM volumes WHERE volume_guid = ?1",
            params![guid],
            |r| r.get(0),
        )?;
        Self::write_volume_metadata(&tx, volume_id, fs_type, total_bytes)?;
        let summary = Self::commit_full_snapshot_tx(
            &tx,
            volume_id,
            scan,
            &rollup,
            diff_config,
            usn_cursor,
        )?;
        tx.commit()?;
        let _ = self.conn.execute_batch("PRAGMA wal_checkpoint(PASSIVE);");
        Ok((volume_id, summary))
    }

    /// Commits a completed full scan atomically into SCD2 `entity_versions` and
    /// materializes 4-tier `change_events` against the previous completed snapshot.
    pub fn commit_full_snapshot(
        &mut self,
        volume_id: i64,
        scan: &ScanOutput,
        diff_config: &DiffConfig,
        usn_cursor: Option<UsnJournalCursor>,
    ) -> Result<CommitSummary> {
        if scan.cancelled {
            bail!("Refusing to commit a cancelled scan as a completed snapshot.");
        }
        let rollup = compute_directory_rollups(&scan.entries, &scan.errors);
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let summary = Self::commit_full_snapshot_tx(
            &tx,
            volume_id,
            scan,
            &rollup,
            diff_config,
            usn_cursor,
        )?;
        tx.commit()?;
        let _ = self.conn.execute_batch("PRAGMA wal_checkpoint(PASSIVE);");
        Ok(summary)
    }

    fn commit_full_snapshot_tx(
        tx: &rusqlite::Transaction<'_>,
        volume_id: i64,
        scan: &ScanOutput,
        rollup: &RollupResult,
        diff_config: &DiffConfig,
        usn_cursor: Option<UsnJournalCursor>,
    ) -> Result<CommitSummary> {
        let entries = &scan.entries;
        let errors = &scan.errors;
        let stats = &scan.stats;
        let now = unix_now();

        let prev_snap: Option<(i64, i64)> = tx
            .query_row(
                "SELECT snap_id, snap_seq FROM snapshots
                 WHERE volume_id = ?1 AND status = 'COMPLETED'
                 ORDER BY snap_seq DESC LIMIT 1",
                params![volume_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;

        let next_seq: i64 = tx.query_row(
            "SELECT COALESCE(MAX(snap_seq), 0) + 1 FROM snapshots WHERE volume_id = ?1",
            params![volume_id],
            |r| r.get(0),
        )?;

        tx.execute(
            "INSERT INTO snapshots
             (volume_id, snap_seq, parent_snap_id, scan_mode, status, started_at, total_files, total_dirs,
              total_logical_bytes, total_alloc_bytes, access_denied_count, usn_journal_id, next_usn)
             VALUES (?1, ?2, ?3, 'FULL', 'RECONCILING', ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
            params![
                volume_id,
                next_seq,
                prev_snap.map(|(id, _)| id),
                now,
                stats.files_scanned as i64,
                stats.dirs_scanned as i64,
                rollup.root_logical,
                rollup.root_alloc,
                stats.access_denied as i64,
                usn_cursor.map(|c| c.journal_id as i64),
                usn_cursor.map(|c| c.next_usn)
            ],
        )?;
        let snap_id = tx.last_insert_rowid();

        let mut ext_cache: HashMap<String, i64> = HashMap::new();
        {
            let mut stmt = tx.prepare("SELECT ext, ext_id FROM extensions")?;
            let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))?;
            for r in rows {
                let (k, v) = r?;
                ext_cache.insert(k, v);
            }
        }

        // Load previous active snapshot states for both SCD2 updates and 4-tier diffing
        let mut prev_states: Vec<EntitySnapshotState> = Vec::new();
        let mut active: HashMap<FileId128, Vec<ActiveVersionMeta>> = HashMap::new();
        {
            let mut stmt = tx.prepare(
                "SELECT e.file_id_hi, e.file_id_lo, e.entity_id, e.is_dir, ev.version_id,
                        ev.parent_entity_id, ev.name, ev.ext_id, ev.logical_size, ev.alloc_size,
                        ev.file_count, ev.dir_count, ev.mtime_ns, ev.ctime_ns, ev.attributes,
                        ev.hard_link_count, ev.is_partial, ev.content_hash
                 FROM entity_versions ev
                 JOIN entities e ON e.entity_id = ev.entity_id
                 WHERE ev.volume_id = ?1 AND ev.valid_to_seq IS NULL",
            )?;
            let rows = stmt.query_map(params![volume_id], |r| {
                let fid = FileId128 {
                    hi: r.get(0)?,
                    lo: r.get(1)?,
                };
                let entity_id: i64 = r.get(2)?;
                let is_dir = r.get::<_, i64>(3)? != 0;
                let version_id: i64 = r.get(4)?;
                let parent_eid: Option<i64> = r.get(5)?;
                let name: String = r.get(6)?;
                let ext_id: Option<i64> = r.get(7)?;
                let logical_size: i64 = r.get(8)?;
                let alloc_size: i64 = r.get(9)?;
                let file_count: i64 = r.get(10)?;
                let dir_count: i64 = r.get(11)?;
                let mtime_ns: i64 = r.get(12)?;
                let ctime_ns: i64 = r.get::<_, Option<i64>>(13)?.unwrap_or(0);
                let attributes = r.get::<_, i64>(14)? as u32;
                let hl_count = r.get::<_, i64>(15)? as u32;
                let is_partial = r.get::<_, i64>(16)? != 0;
                let hash_blob: Option<Vec<u8>> = r.get(17)?;
                let content_hash = hash_blob
                    .and_then(|b| <[u8; 32]>::try_from(b.as_slice()).ok());

                Ok((
                    fid,
                    ActiveVersionMeta {
                        entity_id,
                        version_id,
                        is_dir,
                        parent_eid,
                        name: name.clone(),
                        logical_size,
                        alloc_size,
                        file_count,
                        dir_count,
                        mtime_ns,
                        ctime_ns,
                        attributes,
                        hl_count,
                        is_partial,
                        content_hash,
                    },
                    EntitySnapshotState {
                        entity_id,
                        file_id: fid,
                        parent_entity_id: parent_eid,
                        name,
                        is_dir,
                        logical_size,
                        alloc_size,
                        mtime_ns,
                        ctime_ns,
                        attributes,
                        ext_id,
                        content_hash,
                        live_path: None,
                    },
                ))
            })?;
            for row in rows {
                let (fid, act, state) = row?;
                active.entry(fid).or_default().push(act);
                prev_states.push(state);
            }
        }

        // Assign one entity_id per distinct link path so hard links never share an entity_id
        // (avoiding Cartesian-product joins in diff/heatmap/category queries while retaining
        // file_id_hi/file_id_lo for rollup deduplication). Guard against is_dir flips and
        // probable MFT slot reuse by retiring the old entity and inserting a fresh entity row.
        let mut fid_to_dir_entity: HashMap<FileId128, i64> = HashMap::new();
        let mut entry_entity_ids: Vec<i64> = vec![0; entries.len()];
        let mut matched_prev_per_entry: Vec<Option<ActiveVersionMeta>> = vec![None; entries.len()];
        {
            let mut ins_entity = tx.prepare_cached(
                "INSERT INTO entities (volume_id, file_id_hi, file_id_lo, is_dir, first_seen_seq)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
            )?;
            let ctime_tol_ns = diff_config.mft_reuse_ctime_tolerance_ns;

            // Step 1: Directories (no hard links on NTFS/ReFS; match only active is_dir == true).
            for (idx, e) in entries.iter().enumerate() {
                if !e.is_dir {
                    continue;
                }
                let matched = active.get_mut(&e.file_id).and_then(|vec| {
                    let pos = vec.iter().position(|item| item.is_dir);
                    pos.map(|i| vec.remove(i))
                });
                let eid = if let Some(prev) = matched {
                    let id = prev.entity_id;
                    matched_prev_per_entry[idx] = Some(prev);
                    id
                } else {
                    ins_entity.execute(params![
                        volume_id,
                        e.file_id.hi,
                        e.file_id.lo,
                        1i64,
                        next_seq
                    ])?;
                    tx.last_insert_rowid()
                };
                entry_entity_ids[idx] = eid;
                fid_to_dir_entity.insert(e.file_id, eid);
            }

            // Step 2a: Files with exact (parent_entity_id, name) match first so a moved/renamed
            // file never steals a sibling hard link's entity_id.
            for (idx, e) in entries.iter().enumerate() {
                if e.is_dir {
                    continue;
                }
                let parent_eid = e
                    .parent_file_id
                    .and_then(|pfid| fid_to_dir_entity.get(&pfid).copied());
                let matched = active.get_mut(&e.file_id).and_then(|vec| {
                    let pos = vec.iter().position(|item| {
                        item.parent_eid == parent_eid
                            && item.name == e.name
                            && !is_mft_reuse_entry(
                                item.is_dir,
                                &item.name,
                                item.logical_size,
                                item.ctime_ns,
                                e,
                                ctime_tol_ns,
                            )
                    });
                    pos.map(|i| vec.remove(i))
                });
                if let Some(prev) = matched {
                    entry_entity_ids[idx] = prev.entity_id;
                    matched_prev_per_entry[idx] = Some(prev);
                }
            }

            // Step 2b: Remaining files — match remaining same-kind non-reused active entity
            // (preserving entity_id across rename/move), else insert a new entity row.
            for (idx, e) in entries.iter().enumerate() {
                if e.is_dir || entry_entity_ids[idx] != 0 {
                    continue;
                }
                let matched = active.get_mut(&e.file_id).and_then(|vec| {
                    let pos = vec.iter().position(|item| {
                        !is_mft_reuse_entry(
                            item.is_dir,
                            &item.name,
                            item.logical_size,
                            item.ctime_ns,
                            e,
                            ctime_tol_ns,
                        )
                    });
                    pos.map(|i| vec.remove(i))
                });
                let eid = if let Some(prev) = matched {
                    let id = prev.entity_id;
                    matched_prev_per_entry[idx] = Some(prev);
                    id
                } else {
                    ins_entity.execute(params![
                        volume_id,
                        e.file_id.hi,
                        e.file_id.lo,
                        0i64,
                        next_seq
                    ])?;
                    tx.last_insert_rowid()
                };
                entry_entity_ids[idx] = eid;
            }
        }

        let volume_mount_point: Option<PathBuf> = if diff_config.enable_partial_blake3 {
            tx.query_row(
                "SELECT mount_point FROM volumes WHERE volume_id = ?1",
                params![volume_id],
                |r| r.get::<_, String>(0),
            )
            .optional()?
            .map(PathBuf::from)
        } else {
            None
        };
        let fid_to_entry_idx: HashMap<FileId128, usize> = if volume_mount_point.is_some() {
            entries
                .iter()
                .enumerate()
                .filter(|(_, e)| e.is_dir)
                .map(|(i, e)| (e.file_id, i))
                .collect()
        } else {
            HashMap::new()
        };

        // Build current snapshot states + persist SCD2 entity_versions
        let mut curr_states: Vec<EntitySnapshotState> = Vec::with_capacity(entries.len());
        {
            let mut ins_ext = tx.prepare_cached(
                "INSERT OR IGNORE INTO extensions (ext, category) VALUES (?1, ?2)",
            )?;
            let mut get_ext =
                tx.prepare_cached("SELECT ext_id FROM extensions WHERE ext = ?1")?;
            let mut close_ver = tx.prepare_cached(
                "UPDATE entity_versions SET valid_to_seq = ?1 WHERE version_id = ?2",
            )?;
            let mut ins_ver = tx.prepare_cached(
                "INSERT INTO entity_versions
                 (entity_id, volume_id, parent_entity_id, name, ext_id, logical_size, alloc_size,
                  file_count, dir_count, mtime_ns, ctime_ns, attributes, reparse_tag,
                  hard_link_count, is_partial, content_hash, valid_from_seq, valid_to_seq)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, NULL)",
            )?;

            for (idx, e) in entries.iter().enumerate() {
                let entity_id = entry_entity_ids[idx];
                let parent_eid = e
                    .parent_file_id
                    .and_then(|pfid| fid_to_dir_entity.get(&pfid).copied());
                let l_sz = rollup.agg_logical[idx];
                let a_sz = rollup.agg_alloc[idx];
                let hl_count = rollup.hard_link_counts[idx];
                let partial = rollup.is_partial[idx];

                let ext_id: Option<i64> = if e.is_dir {
                    None
                } else {
                    let (ext, cat) = classify_extension(&e.name);
                    if let Some(&id) = ext_cache.get(&ext) {
                        Some(id)
                    } else {
                        ins_ext.execute(params![ext, cat])?;
                        let id: i64 = get_ext.query_row(params![ext], |r| r.get(0))?;
                        ext_cache.insert(ext, id);
                        Some(id)
                    }
                };

                let matched_prev = matched_prev_per_entry[idx].take();

                let meta_unchanged = matched_prev.as_ref().is_some_and(|p| {
                    p.parent_eid == parent_eid
                        && p.name == e.name
                        && p.logical_size == l_sz
                        && p.alloc_size == a_sz
                        && p.file_count == rollup.agg_files[idx]
                        && p.dir_count == rollup.agg_dirs[idx]
                        && p.mtime_ns == e.mtime_ns
                        && p.attributes == e.attributes
                        && p.hl_count == hl_count
                        && p.is_partial == partial
                });
                let prev_hash = matched_prev.as_ref().and_then(|p| p.content_hash);

                let mut live_path: Option<PathBuf> = None;
                let content_hash: Option<[u8; 32]> = if diff_config.enable_partial_blake3
                    && !e.is_dir
                    && !e.is_cloud_placeholder
                    && l_sz >= diff_config.heuristic_min_bytes
                {
                    if meta_unchanged && prev_hash.is_some() {
                        prev_hash
                    } else {
                        live_path = volume_mount_point.as_deref().and_then(|mp| {
                            build_entry_live_path(mp, idx, entries, &fid_to_entry_idx)
                        });
                        live_path.as_deref().and_then(|p| {
                            compute_partial_blake3(p, diff_config.partial_hash_window_bytes).ok()
                        })
                    }
                } else if meta_unchanged {
                    prev_hash
                } else {
                    None
                };

                curr_states.push(EntitySnapshotState {
                    entity_id,
                    file_id: e.file_id,
                    parent_entity_id: parent_eid,
                    name: e.name.clone(),
                    is_dir: e.is_dir,
                    logical_size: l_sz,
                    alloc_size: a_sz,
                    mtime_ns: e.mtime_ns,
                    ctime_ns: e.ctime_ns,
                    attributes: e.attributes,
                    ext_id,
                    content_hash,
                    live_path,
                });

                if let Some(prev) = matched_prev {
                    let hash_newly_populated = prev_hash.is_none() && content_hash.is_some();
                    if meta_unchanged && !hash_newly_populated {
                        continue;
                    }
                    close_ver.execute(params![next_seq - 1, prev.version_id])?;
                }

                let hash_slice = content_hash.as_ref().map(|h| h.as_slice());
                ins_ver.execute(params![
                    entity_id,
                    volume_id,
                    parent_eid,
                    e.name,
                    ext_id,
                    l_sz,
                    a_sz,
                    rollup.agg_files[idx],
                    rollup.agg_dirs[idx],
                    e.mtime_ns,
                    e.ctime_ns,
                    e.attributes as i64,
                    e.reparse_tag as i64,
                    hl_count as i64,
                    if partial { 1i64 } else { 0i64 },
                    hash_slice,
                    next_seq
                ])?;
            }

            for remaining in active.into_values() {
                for prev in remaining {
                    close_ver.execute(params![next_seq - 1, prev.version_id])?;
                }
            }
        }

        // Materialize 4-tier change_events if a previous completed snapshot exists
        let mut change_events_count = 0usize;
        if let Some((prev_snap_id, _)) = prev_snap {
            let events = reconcile_snapshots(&prev_states, &curr_states, diff_config);
            change_events_count = events.len();
            let mut ins_ce = tx.prepare_cached(
                "INSERT INTO change_events
                 (snap_id, prev_snap_id, entity_id, change_type, is_dir,
                  old_parent_id, new_parent_id, old_name, new_name,
                  old_logical_size, new_logical_size, old_alloc_size, new_alloc_size,
                  delta_logical, delta_alloc, ext_id, confidence)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17)",
            )?;
            for ev in events {
                ins_ce.execute(params![
                    snap_id,
                    prev_snap_id,
                    ev.entity_id,
                    ev.change_type.as_str(),
                    if ev.is_dir { 1i64 } else { 0i64 },
                    ev.old_parent_id,
                    ev.new_parent_id,
                    ev.old_name,
                    ev.new_name,
                    ev.old_logical_size,
                    ev.new_logical_size,
                    ev.old_alloc_size,
                    ev.new_alloc_size,
                    ev.delta_logical,
                    ev.delta_alloc,
                    ev.ext_id,
                    ev.confidence.as_str()
                ])?;
            }
        }

        // Persist scan errors
        {
            let mut ins_err = tx.prepare_cached(
                "INSERT INTO scan_errors (snap_id, path, os_error_code, message)
                 VALUES (?1, ?2, ?3, ?4)",
            )?;
            for err in errors {
                ins_err.execute(params![snap_id, err.path, err.os_error_code, err.message])?;
            }
        }

        tx.execute(
            "UPDATE snapshots SET status = 'COMPLETED', completed_at = ?1 WHERE snap_id = ?2",
            params![unix_now(), snap_id],
        )?;

        Ok(CommitSummary {
            snap_id,
            snap_seq: next_seq,
            deduped_hardlink_files: rollup.deduped_hardlink_files,
            deduped_alloc_bytes_saved: rollup.deduped_alloc_bytes_saved,
            partial_dirs_marked: rollup.partial_dirs_marked,
            change_events_materialized: change_events_count,
            total_logical_bytes: rollup.root_logical,
            total_alloc_bytes: rollup.root_alloc,
        })
    }

    /// Queries materialized `change_events` for a snapshot, sorted by largest absolute delta.
    pub fn query_change_events(
        &self,
        snap_id: i64,
        change_type_filter: Option<&str>,
        min_abs_delta: i64,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<DiffRow>> {
        let mut stmt = self.conn.prepare(
            "SELECT entity_id, is_dir, change_type, old_name, new_name,
                    old_alloc_size, new_alloc_size, delta_alloc, confidence
             FROM change_events
             WHERE snap_id = ?1
               AND (?2 IS NULL OR change_type = ?2)
               AND ABS(delta_alloc) >= ?3
             ORDER BY ABS(delta_alloc) DESC
             LIMIT ?4 OFFSET ?5",
        )?;
        let rows = stmt.query_map(
            params![snap_id, change_type_filter, min_abs_delta, limit, offset],
            |r| {
                Ok(DiffRow {
                    entity_id: r.get(0)?,
                    is_dir: r.get::<_, i64>(1)? != 0,
                    change_type: r.get(2)?,
                    old_name: r.get(3)?,
                    new_name: r.get(4)?,
                    old_alloc_size: r.get(5)?,
                    new_alloc_size: r.get(6)?,
                    delta_alloc: r.get(7)?,
                    confidence: r.get(8)?,
                })
            },
        )?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    /// Aggregates **physical** storage growth by file category (`video`, `archive`, `code`, etc.)
    /// for a snapshot, deduplicating hard links by `(file_id_hi, file_id_lo)`.
    pub fn storage_growth_by_category(&self, snap_id: i64) -> Result<Vec<CategoryGrowthRow>> {
        let pair: Option<(i64, i64, i64)> = self
            .conn
            .query_row(
                "SELECT s.volume_id, p.snap_seq, s.snap_seq
                 FROM snapshots s
                 JOIN snapshots p ON p.snap_id = s.parent_snap_id
                 WHERE s.snap_id = ?1 AND s.status = 'COMPLETED' AND p.status = 'COMPLETED'",
                params![snap_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        let Some((volume_id, prev_seq, curr_seq)) = pair else {
            return Ok(Vec::new());
        };
        self.storage_growth_by_category_range(volume_id, prev_seq, curr_seq)
    }

    /// Aggregates **physical** storage growth by file category across `[seq_a, seq_b]`,
    /// deduplicating hard links by `(file_id_hi, file_id_lo)`.
    pub fn storage_growth_by_category_range(
        &self,
        volume_id: i64,
        seq_a: i64,
        seq_b: i64,
    ) -> Result<Vec<CategoryGrowthRow>> {
        let (a_seq, b_seq) = if seq_a <= seq_b {
            (seq_a, seq_b)
        } else {
            (seq_b, seq_a)
        };
        if a_seq == b_seq {
            return Ok(Vec::new());
        }
        let mut stmt = self.conn.prepare(
            "
            WITH touched_fids(file_id_hi, file_id_lo) AS (
                SELECT DISTINCT e.file_id_hi, e.file_id_lo
                FROM entity_versions ev
                JOIN entities e ON e.entity_id = ev.entity_id AND e.is_dir = 0
                WHERE ev.volume_id = ?1
                  AND (ev.valid_to_seq BETWEEN ?2 AND (?3 - 1)
                       OR ev.valid_from_seq BETWEEN (?2 + 1) AND ?3)
            ),
            fid_deltas AS (
                SELECT
                    tf.file_id_hi,
                    tf.file_id_lo,
                    COALESCE((
                        SELECT MAX(ev.alloc_size)
                        FROM entities e2
                        JOIN entity_versions ev ON ev.entity_id = e2.entity_id
                        WHERE e2.volume_id = ?1 AND e2.is_dir = 0
                          AND e2.file_id_hi = tf.file_id_hi AND e2.file_id_lo = tf.file_id_lo
                          AND ev.valid_from_seq <= ?2
                          AND (ev.valid_to_seq IS NULL OR ev.valid_to_seq >= ?2)
                    ), 0) AS prev_alloc,
                    COALESCE((
                        SELECT MAX(ev.alloc_size)
                        FROM entities e2
                        JOIN entity_versions ev ON ev.entity_id = e2.entity_id
                        WHERE e2.volume_id = ?1 AND e2.is_dir = 0
                          AND e2.file_id_hi = tf.file_id_hi AND e2.file_id_lo = tf.file_id_lo
                          AND ev.valid_from_seq <= ?3
                          AND (ev.valid_to_seq IS NULL OR ev.valid_to_seq >= ?3)
                    ), 0) AS curr_alloc,
                    COALESCE(
                        (SELECT ev.ext_id
                         FROM entities e2
                         JOIN entity_versions ev ON ev.entity_id = e2.entity_id
                         WHERE e2.volume_id = ?1 AND e2.is_dir = 0
                           AND e2.file_id_hi = tf.file_id_hi AND e2.file_id_lo = tf.file_id_lo
                           AND ev.valid_from_seq <= ?3
                           AND (ev.valid_to_seq IS NULL OR ev.valid_to_seq >= ?3)
                         ORDER BY ev.version_id DESC LIMIT 1),
                        (SELECT ev.ext_id
                         FROM entities e2
                         JOIN entity_versions ev ON ev.entity_id = e2.entity_id
                         WHERE e2.volume_id = ?1 AND e2.is_dir = 0
                           AND e2.file_id_hi = tf.file_id_hi AND e2.file_id_lo = tf.file_id_lo
                           AND ev.valid_from_seq <= ?2
                           AND (ev.valid_to_seq IS NULL OR ev.valid_to_seq >= ?2)
                         ORDER BY ev.version_id DESC LIMIT 1)
                    ) AS ext_id
                FROM touched_fids tf
            )
            SELECT COALESCE(ex.category, 'other') AS cat,
                   COUNT(*) AS cnt,
                   SUM(fd.curr_alloc - fd.prev_alloc) AS net_delta,
                   SUM(CASE WHEN fd.curr_alloc > fd.prev_alloc THEN fd.curr_alloc - fd.prev_alloc ELSE 0 END) AS added,
                   SUM(CASE WHEN fd.curr_alloc < fd.prev_alloc THEN fd.prev_alloc - fd.curr_alloc ELSE 0 END) AS removed
            FROM fid_deltas fd
            LEFT JOIN extensions ex ON ex.ext_id = fd.ext_id
            WHERE fd.curr_alloc != fd.prev_alloc
            GROUP BY cat
            ORDER BY ABS(net_delta) DESC
            ",
        )?;
        let rows = stmt.query_map(params![volume_id, a_seq, b_seq], |r| {
            Ok(CategoryGrowthRow {
                category: r.get(0)?,
                event_count: r.get(1)?,
                net_delta_alloc: r.get(2)?,
                added_alloc: r.get(3)?,
                removed_alloc: r.get(4)?,
            })
        })?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn diff_snapshots(
        &self,
        volume_id: i64,
        seq_a: i64,
        seq_b: i64,
        limit: i64,
    ) -> Result<Vec<DiffRow>> {
        let (a_seq, b_seq) = if seq_a <= seq_b {
            (seq_a, seq_b)
        } else {
            (seq_b, seq_a)
        };
        let mut stmt = self.conn.prepare(
            "
            WITH touched_entities(entity_id) AS (
                SELECT entity_id FROM entity_versions
                WHERE volume_id = ?1 AND valid_to_seq BETWEEN ?2 AND (?3 - 1)
                UNION
                SELECT entity_id FROM entity_versions
                WHERE volume_id = ?1 AND valid_from_seq BETWEEN (?2 + 1) AND ?3
            )
            SELECT
                t.entity_id,
                e.is_dir,
                CASE
                    WHEN a.version_id IS NULL THEN 'ADDED'
                    WHEN b.version_id IS NULL THEN 'DELETED'
                    WHEN a.parent_entity_id IS NOT b.parent_entity_id AND a.name != b.name THEN 'RENAMED_AND_MOVED'
                    WHEN a.parent_entity_id IS NOT b.parent_entity_id THEN 'MOVED'
                    WHEN a.name != b.name THEN 'RENAMED'
                    WHEN b.logical_size > a.logical_size OR b.alloc_size > a.alloc_size THEN 'SIZE_INCREASED'
                    WHEN b.logical_size < a.logical_size OR b.alloc_size < a.alloc_size THEN 'SIZE_DECREASED'
                    ELSE 'MODIFIED_META'
                END AS change_type,
                a.name,
                b.name,
                COALESCE(a.alloc_size, 0),
                COALESCE(b.alloc_size, 0),
                COALESCE(b.alloc_size, 0) - COALESCE(a.alloc_size, 0) AS delta_alloc
            FROM touched_entities t
            JOIN entities e ON e.entity_id = t.entity_id
            LEFT JOIN entity_versions a
              ON a.entity_id = t.entity_id
             AND a.valid_from_seq <= ?2
             AND (a.valid_to_seq IS NULL OR a.valid_to_seq >= ?2)
            LEFT JOIN entity_versions b
              ON b.entity_id = t.entity_id
             AND b.valid_from_seq <= ?3
             AND (b.valid_to_seq IS NULL OR b.valid_to_seq >= ?3)
            WHERE NOT (a.version_id IS NULL AND b.version_id IS NULL)
              AND (
                  a.version_id IS NULL OR b.version_id IS NULL
                  OR a.parent_entity_id IS NOT b.parent_entity_id
                  OR a.name != b.name
                  OR a.logical_size != b.logical_size
                  OR a.alloc_size != b.alloc_size
                  OR a.mtime_ns != b.mtime_ns
                  OR a.attributes != b.attributes
              )
            ORDER BY ABS(delta_alloc) DESC
            LIMIT ?4
            ",
        )?;

        let rows = stmt.query_map(params![volume_id, a_seq, b_seq, limit], |r| {
            Ok(DiffRow {
                entity_id: r.get(0)?,
                is_dir: r.get::<_, i64>(1)? != 0,
                change_type: r.get(2)?,
                old_name: r.get(3)?,
                new_name: r.get(4)?,
                old_alloc_size: r.get(5)?,
                new_alloc_size: r.get(6)?,
                delta_alloc: r.get(7)?,
                confidence: "EXACT".to_string(),
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    /// Multi-depth treemap drill-down with sub-pixel tail pruning and `is_partial` indicator.
    pub fn treemap_drilldown(
        &self,
        volume_id: i64,
        root_entity_id: i64,
        seq: i64,
        max_depth: i64,
        min_bytes: i64,
    ) -> Result<Vec<TreemapNode>> {
        let mut stmt = self.conn.prepare(
            "
            WITH RECURSIVE tree(
                entity_id, parent_entity_id, name, is_dir,
                logical_size, alloc_size, file_count, is_partial, depth
            ) AS (
                SELECT ev.entity_id, ev.parent_entity_id, ev.name, e.is_dir,
                       ev.logical_size, ev.alloc_size, ev.file_count, ev.is_partial, 1
                FROM entity_versions ev
                JOIN entities e ON e.entity_id = ev.entity_id
                WHERE ev.volume_id = ?1
                  AND ev.parent_entity_id = ?2
                  AND ev.valid_from_seq <= ?3
                  AND (ev.valid_to_seq IS NULL OR ev.valid_to_seq >= ?3)
                UNION ALL
                SELECT ev.entity_id, ev.parent_entity_id, ev.name, e.is_dir,
                       ev.logical_size, ev.alloc_size, ev.file_count, ev.is_partial, t.depth + 1
                FROM tree t
                JOIN entity_versions ev
                  ON ev.volume_id = ?1
                 AND ev.parent_entity_id = t.entity_id
                 AND ev.valid_from_seq <= ?3
                 AND (ev.valid_to_seq IS NULL OR ev.valid_to_seq >= ?3)
                JOIN entities e ON e.entity_id = ev.entity_id
                WHERE t.is_dir = 1 AND t.depth < ?4 AND t.alloc_size >= ?5
            ),
            visible AS (
                SELECT *, 0 AS is_other FROM tree
                WHERE alloc_size >= ?5 OR (depth = 1 AND alloc_size >= (?5 / 4))
            ),
            tail AS (
                SELECT
                    -parent_entity_id AS entity_id,
                    parent_entity_id,
                    'Other (' || COUNT(*) || ' small items)' AS name,
                    0 AS is_dir,
                    SUM(logical_size) AS logical_size,
                    SUM(alloc_size) AS alloc_size,
                    SUM(CASE WHEN is_dir = 0 THEN 1 ELSE file_count END) AS file_count,
                    MAX(is_partial) AS is_partial,
                    MIN(depth) AS depth,
                    1 AS is_other
                FROM tree
                WHERE alloc_size < ?5 AND NOT (depth = 1 AND alloc_size >= (?5 / 4))
                GROUP BY parent_entity_id
            )
            SELECT * FROM visible
            UNION ALL
            SELECT * FROM tail
            ORDER BY depth ASC, alloc_size DESC
            ",
        )?;

        let rows = stmt.query_map(
            params![volume_id, root_entity_id, seq, max_depth, min_bytes],
            |r| {
                Ok(TreemapNode {
                    entity_id: r.get(0)?,
                    parent_entity_id: r.get(1)?,
                    name: r.get(2)?,
                    is_dir: r.get::<_, i64>(3)? != 0,
                    logical_size: r.get(4)?,
                    alloc_size: r.get(5)?,
                    file_count: r.get(6)?,
                    is_partial: r.get::<_, i64>(7)? != 0,
                    depth: r.get(8)?,
                    is_other_bucket: r.get::<_, i64>(9)? != 0,
                })
            },
        )?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    pub fn delete_snapshot(&mut self, snap_id: i64) -> Result<DeleteSnapshotSummary> {
        let snap_row: Option<(i64, i64, Option<i64>, String)> = self
            .conn
            .query_row(
                "SELECT volume_id, snap_seq, parent_snap_id, status
                 FROM snapshots
                 WHERE snap_id = ?1",
                params![snap_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()?;

        let Some((volume_id, snap_seq, parent_snap_id, status)) = snap_row else {
            bail!("Snapshot {} not found.", snap_id);
        };
        let is_completed = status == "COMPLETED";

        let (prev_snap, next_snap) = if is_completed {
            let prev: Option<(i64, i64)> = self
                .conn
                .query_row(
                    "SELECT snap_id, snap_seq
                     FROM snapshots
                     WHERE volume_id = ?1 AND status = 'COMPLETED' AND snap_seq < ?2
                     ORDER BY snap_seq DESC LIMIT 1",
                    params![volume_id, snap_seq],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            let next: Option<(i64, i64)> = self
                .conn
                .query_row(
                    "SELECT snap_id, snap_seq
                     FROM snapshots
                     WHERE volume_id = ?1 AND status = 'COMPLETED' AND snap_seq > ?2
                     ORDER BY snap_seq ASC LIMIT 1",
                    params![volume_id, snap_seq],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            (prev, next)
        } else {
            (None, None)
        };

        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        let versions_removed: usize = if !is_completed {
            0
        } else {
            match (prev_snap, next_snap) {
            (None, None) => tx.execute(
                "DELETE FROM entity_versions WHERE volume_id = ?1",
                params![volume_id],
            )?,
            (Some((_, prev_seq)), None) => {
                let removed = tx.execute(
                    "DELETE FROM entity_versions
                     WHERE volume_id = ?1 AND valid_from_seq > ?2",
                    params![volume_id, prev_seq],
                )?;
                tx.execute(
                    "UPDATE entity_versions
                     SET valid_to_seq = NULL
                     WHERE volume_id = ?1
                       AND valid_from_seq <= ?2
                       AND valid_to_seq IS NOT NULL
                       AND valid_to_seq >= ?2",
                    params![volume_id, prev_seq],
                )?;
                removed
            }
            (None, Some((_, next_seq))) => {
                let removed = tx.execute(
                    "DELETE FROM entity_versions
                     WHERE volume_id = ?1
                       AND valid_to_seq IS NOT NULL
                       AND valid_to_seq < ?2",
                    params![volume_id, next_seq],
                )?;
                tx.execute(
                    "UPDATE entity_versions
                     SET valid_from_seq = ?2
                     WHERE volume_id = ?1
                       AND valid_from_seq < ?2
                       AND (valid_to_seq IS NULL OR valid_to_seq >= ?2)",
                    params![volume_id, next_seq],
                )?;
                removed
            }
            (Some((_, prev_seq)), Some((_, next_seq))) => {
                let removed = tx.execute(
                    "DELETE FROM entity_versions
                     WHERE volume_id = ?1
                       AND valid_from_seq > ?2
                       AND valid_to_seq IS NOT NULL
                       AND valid_to_seq < ?3",
                    params![volume_id, prev_seq, next_seq],
                )?;
                tx.execute(
                    "UPDATE entity_versions
                     SET valid_from_seq = ?3
                     WHERE volume_id = ?1
                       AND valid_from_seq > ?2
                       AND valid_from_seq < ?3
                       AND (valid_to_seq IS NULL OR valid_to_seq >= ?3)",
                    params![volume_id, prev_seq, next_seq],
                )?;
                removed
            }
            }
        };

        tx.execute(
            "DELETE FROM scan_errors WHERE snap_id = ?1",
            params![snap_id],
        )?;
        tx.execute(
            "DELETE FROM change_events WHERE snap_id = ?1 OR prev_snap_id = ?1",
            params![snap_id],
        )?;
        tx.execute(
            "UPDATE snapshots SET parent_snap_id = ?2 WHERE parent_snap_id = ?1",
            params![snap_id, parent_snap_id],
        )?;
        tx.execute(
            "DELETE FROM snapshots WHERE snap_id = ?1",
            params![snap_id],
        )?;

        if let (Some((prev_id, prev_seq)), Some((next_id, next_seq))) = (prev_snap, next_snap) {
            tx.execute(
                "DELETE FROM change_events WHERE snap_id = ?1",
                params![next_id],
            )?;
            tx.execute(
                "INSERT INTO change_events
                 (snap_id, prev_snap_id, entity_id, change_type, is_dir,
                  old_parent_id, new_parent_id, old_name, new_name,
                  old_logical_size, new_logical_size, old_alloc_size, new_alloc_size,
                  delta_logical, delta_alloc, ext_id, confidence)
                 WITH touched(entity_id) AS (
                     SELECT entity_id FROM entity_versions
                     WHERE volume_id = ?1 AND valid_to_seq BETWEEN ?2 AND (?3 - 1)
                     UNION
                     SELECT entity_id FROM entity_versions
                     WHERE volume_id = ?1 AND valid_from_seq BETWEEN (?2 + 1) AND ?3
                 )
                 SELECT
                     ?5,
                     ?4,
                     t.entity_id,
                     CASE
                         WHEN a.version_id IS NULL THEN 'ADDED'
                         WHEN b.version_id IS NULL THEN 'DELETED'
                         WHEN a.parent_entity_id IS NOT b.parent_entity_id AND a.name != b.name THEN 'RENAMED_AND_MOVED'
                         WHEN a.parent_entity_id IS NOT b.parent_entity_id THEN 'MOVED'
                         WHEN a.name != b.name THEN 'RENAMED'
                         WHEN b.logical_size > a.logical_size OR b.alloc_size > a.alloc_size THEN 'SIZE_INCREASED'
                         WHEN b.logical_size < a.logical_size OR b.alloc_size < a.alloc_size THEN 'SIZE_DECREASED'
                         ELSE 'MODIFIED_META'
                     END,
                     e.is_dir,
                     a.parent_entity_id,
                     b.parent_entity_id,
                     a.name,
                     b.name,
                     COALESCE(a.logical_size, 0),
                     COALESCE(b.logical_size, 0),
                     COALESCE(a.alloc_size, 0),
                     COALESCE(b.alloc_size, 0),
                     COALESCE(b.logical_size, 0) - COALESCE(a.logical_size, 0),
                     COALESCE(b.alloc_size, 0) - COALESCE(a.alloc_size, 0),
                     COALESCE(b.ext_id, a.ext_id),
                     'EXACT'
                 FROM touched t
                 JOIN entities e ON e.entity_id = t.entity_id
                 LEFT JOIN entity_versions a
                   ON a.entity_id = t.entity_id
                  AND a.valid_from_seq <= ?2
                  AND (a.valid_to_seq IS NULL OR a.valid_to_seq >= ?2)
                 LEFT JOIN entity_versions b
                   ON b.entity_id = t.entity_id
                  AND b.valid_from_seq <= ?3
                  AND (b.valid_to_seq IS NULL OR b.valid_to_seq >= ?3)
                 WHERE NOT (a.version_id IS NULL AND b.version_id IS NULL)
                   AND (
                       a.version_id IS NULL OR b.version_id IS NULL
                       OR a.parent_entity_id IS NOT b.parent_entity_id
                       OR a.name != b.name
                       OR a.logical_size != b.logical_size
                       OR a.alloc_size != b.alloc_size
                       OR a.mtime_ns != b.mtime_ns
                       OR a.attributes != b.attributes
                   )",
                params![volume_id, prev_seq, next_seq, prev_id, next_id],
            )?;
        }

        let entities_pruned = tx.execute(
            "DELETE FROM entities
             WHERE volume_id = ?1
               AND NOT EXISTS (
                   SELECT 1 FROM entity_versions ev WHERE ev.entity_id = entities.entity_id
               )
               AND NOT EXISTS (
                   SELECT 1 FROM change_events ce WHERE ce.entity_id = entities.entity_id
               )",
            params![volume_id],
        )?;

        let remaining_snapshots: i64 = tx.query_row(
            "SELECT COUNT(*) FROM snapshots WHERE volume_id = ?1",
            params![volume_id],
            |r| r.get(0),
        )?;

        if remaining_snapshots == 0 {
            tx.execute("DELETE FROM volumes WHERE volume_id = ?1", params![volume_id])?;
        }

        tx.commit()?;
        let _ = self.conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE); VACUUM;");

        Ok(DeleteSnapshotSummary {
            deleted_snap_id: snap_id,
            deleted_snap_seq: snap_seq,
            volume_id,
            versions_removed,
            entities_pruned,
            remaining_snapshots: remaining_snapshots as usize,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use diskdrift_platform::{ScanStats, ScannedEntry};
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    fn make_scan(entries: Vec<ScannedEntry>) -> ScanOutput {
        let files_scanned = entries.iter().filter(|e| !e.is_dir).count() as u64;
        let dirs_scanned = entries.iter().filter(|e| e.is_dir).count() as u64;
        ScanOutput {
            entries,
            errors: Vec::new(),
            stats: ScanStats {
                files_scanned,
                dirs_scanned,
                elapsed: Duration::from_millis(5),
                ..Default::default()
            },
            cancelled: false,
        }
    }

    fn dir_entry(fid: i64, parent: Option<i64>, name: &str) -> ScannedEntry {
        ScannedEntry {
            file_id: FileId128 { hi: 0, lo: fid },
            parent_file_id: parent.map(|p| FileId128 { hi: 0, lo: p }),
            name: name.to_string(),
            is_dir: true,
            logical_size: 0,
            alloc_size: 0,
            mtime_ns: 100,
            ctime_ns: 100,
            attributes: 0x10,
            reparse_tag: 0,
            hard_link_count: 1,
            is_cloud_placeholder: false,
        }
    }

    fn file_entry(fid: i64, parent: i64, name: &str, size: i64) -> ScannedEntry {
        ScannedEntry {
            file_id: FileId128 { hi: 0, lo: fid },
            parent_file_id: Some(FileId128 { hi: 0, lo: parent }),
            name: name.to_string(),
            is_dir: false,
            logical_size: size,
            alloc_size: size,
            mtime_ns: 100,
            ctime_ns: 100,
            attributes: 0x20,
            reparse_tag: 0,
            hard_link_count: 1,
            is_cloud_placeholder: false,
        }
    }

    #[cfg(windows)]
    #[test]
    fn rescan_corrects_stored_file_system_and_keeps_known_values() {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = std::env::temp_dir().join(format!("diskdrift_fs_fix_{}", stamp));
        let db_path = std::env::temp_dir().join(format!("diskdrift_fs_fix_{}.db", stamp));
        std::fs::create_dir(&root).unwrap();
        std::fs::write(root.join("a.txt"), b"hello").unwrap();
        let mount = root.to_string_lossy().into_owned();
        let (mut store, _) = FsStore::open(&db_path).unwrap();

        let mut scan_and_read_back = |fs_type: &str, total_bytes: i64| {
            let scan = diskdrift_platform::default_scanner()
                .scan_root(
                    &root,
                    &diskdrift_platform::ScanConfig::default(),
                    &diskdrift_platform::ScanControl::new(),
                )
                .unwrap();
            store
                .commit_full_snapshot_for_mount(
                    &mount,
                    fs_type,
                    total_bytes,
                    &scan,
                    &DiffConfig::default(),
                    None,
                )
                .unwrap();
            let volumes = store.list_volumes().unwrap();
            assert_eq!(volumes.len(), 1);
            (volumes[0].fs_type.clone(), volumes[0].total_bytes)
        };

        let real = diskdrift_platform::volume_fs_type(&root);
        // A row holding a wrong file system, as earlier versions stored for custom folders.
        assert_eq!(scan_and_read_back("WRONG", 0), ("WRONG".to_string(), 0));
        // The next scan corrects it although no total size was measured.
        assert_eq!(scan_and_read_back(&real, 0), (real.clone(), 0));
        assert_eq!(scan_and_read_back(&real, 5_000), (real.clone(), 5_000));
        // A failed lookup keeps both known values.
        let unknown = diskdrift_platform::UNKNOWN_FS_TYPE;
        assert_eq!(scan_and_read_back(unknown, 0), (real, 5_000));

        drop(store);
        let _ = std::fs::remove_dir_all(&root);
        for suffix in ["db", "db-wal", "db-shm"] {
            let _ = std::fs::remove_file(db_path.with_extension(suffix));
        }
    }

    #[test]
    fn multi_volume_roots_and_move_diff_work() {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db_path = std::env::temp_dir().join(format!("diskdrift_store_test_{}.db", stamp));
        let (mut store, _) = FsStore::open(&db_path).unwrap();

        let vol_c = store.ensure_volume("C:\\", "NTFS").unwrap();
        let vol_d = store.ensure_volume("D:\\", "NTFS").unwrap();

        let c_scan = make_scan(vec![
            dir_entry(10, None, "C:\\"),
            file_entry(11, 10, "a.txt", 1024),
        ]);
        let sum_c = store
            .commit_full_snapshot(vol_c, &c_scan, &DiffConfig::default(), None)
            .unwrap();

        let d_scan1 = make_scan(vec![
            dir_entry(100, None, "D:\\"),
            dir_entry(101, Some(100), "Downloads"),
            dir_entry(102, Some(100), "Archive"),
            file_entry(103, 101, "big.bin", 10_000_000),
        ]);
        let sum_d1 = store
            .commit_full_snapshot(vol_d, &d_scan1, &DiffConfig::default(), None)
            .unwrap();

        let c_root = store.get_volume_root_entity(vol_c, sum_c.snap_seq).unwrap().unwrap();
        let d_root = store.get_volume_root_entity(vol_d, sum_d1.snap_seq).unwrap().unwrap();
        assert_ne!(c_root.0, d_root.0);
        assert_eq!(d_root.1, "D:\\");

        let d_scan2 = make_scan(vec![
            dir_entry(100, None, "D:\\"),
            dir_entry(101, Some(100), "Downloads"),
            dir_entry(102, Some(100), "Archive"),
            file_entry(103, 102, "big.bin", 10_000_000),
        ]);
        let sum_d2 = store
            .commit_full_snapshot(vol_d, &d_scan2, &DiffConfig::default(), None)
            .unwrap();

        let diffs = store
            .diff_snapshots(vol_d, sum_d1.snap_seq, sum_d2.snap_seq, 50)
            .unwrap();
        assert!(diffs.iter().any(|d| d.change_type == "MOVED" && d.new_name.as_deref() == Some("big.bin")));

        let heat = store
            .heatmap_drilldown(vol_d, d_root.0, sum_d1.snap_seq, sum_d2.snap_seq)
            .unwrap();
        assert_eq!(heat.len(), 2);

        drop(store);
        let _ = std::fs::remove_file(&db_path);
        let _ = std::fs::remove_file(db_path.with_extension("db-wal"));
        let _ = std::fs::remove_file(db_path.with_extension("db-shm"));
    }

    #[test]
    fn delete_snapshot_preserves_scd2_integrity() {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db_path = std::env::temp_dir().join(format!("diskdrift_del_test_{}.db", stamp));
        let (mut store, _) = FsStore::open(&db_path).unwrap();
        let vol = store.ensure_volume("D:\\", "NTFS").unwrap();

        let s1 = store
            .commit_full_snapshot(
                vol,
                &make_scan(vec![
                    dir_entry(1, None, "D:\\"),
                    file_entry(2, 1, "keep.bin", 1000),
                    file_entry(3, 1, "vanish.bin", 2000),
                ]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();

        let s2 = store
            .commit_full_snapshot(
                vol,
                &make_scan(vec![
                    dir_entry(1, None, "D:\\"),
                    file_entry(2, 1, "keep.bin", 1500),
                    file_entry(4, 1, "temp_mid.bin", 3000),
                ]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();

        let s3 = store
            .commit_full_snapshot(
                vol,
                &make_scan(vec![
                    dir_entry(1, None, "D:\\"),
                    file_entry(2, 1, "keep.bin", 1500),
                    file_entry(5, 1, "final.bin", 4000),
                ]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();

        let del_mid = store.delete_snapshot(s2.snap_id).unwrap();
        assert_eq!(del_mid.remaining_snapshots, 2);

        let root_1 = store.get_volume_root_entity(vol, s1.snap_seq).unwrap().unwrap();
        let heat_1_3 = store
            .heatmap_drilldown(vol, root_1.0, s1.snap_seq, s3.snap_seq)
            .unwrap();
        let names_1_3: Vec<&str> = heat_1_3.iter().map(|n| n.name.as_str()).collect();
        assert!(names_1_3.contains(&"keep.bin"));
        assert!(names_1_3.contains(&"vanish.bin"));
        assert!(names_1_3.contains(&"final.bin"));
        assert!(!names_1_3.contains(&"temp_mid.bin"));

        let del_last = store.delete_snapshot(s3.snap_id).unwrap();
        assert_eq!(del_last.remaining_snapshots, 1);

        let s4 = store
            .commit_full_snapshot(
                vol,
                &make_scan(vec![
                    dir_entry(1, None, "D:\\"),
                    file_entry(2, 1, "keep.bin", 1000),
                    file_entry(3, 1, "vanish.bin", 2000),
                ]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();
        let diffs = store.diff_snapshots(vol, s1.snap_seq, s4.snap_seq, 50).unwrap();
        assert!(diffs.is_empty());

        store.delete_snapshot(s1.snap_id).unwrap();
        let final_del = store.delete_snapshot(s4.snap_id).unwrap();
        assert_eq!(final_del.remaining_snapshots, 0);
        assert!(store.list_volumes().unwrap().is_empty());

        drop(store);
        let _ = std::fs::remove_file(&db_path);
        let _ = std::fs::remove_file(db_path.with_extension("db-wal"));
        let _ = std::fs::remove_file(db_path.with_extension("db-shm"));
    }

    #[test]
    fn root_lookup_ignores_orphan_files_and_range_category_works() {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db_path = std::env::temp_dir().join(format!("diskdrift_root_test_{}.db", stamp));
        let (mut store, _) = FsStore::open(&db_path).unwrap();
        let vol = store.ensure_volume("C:\\", "NTFS").unwrap();

        let s1 = store
            .commit_full_snapshot(
                vol,
                &make_scan(vec![
                    dir_entry(1, None, "C:\\"),
                    file_entry(2, 1, "video.mp4", 10_000),
                ]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();
        let s2 = store
            .commit_full_snapshot(
                vol,
                &make_scan(vec![
                    dir_entry(1, None, "C:\\"),
                    file_entry(2, 1, "video.mp4", 25_000),
                ]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();

        store.conn.execute(
            "INSERT INTO entities (volume_id, file_id_hi, file_id_lo, is_dir, first_seen_seq)
             VALUES (?1, 0, 99999, 0, ?2)",
            params![vol, s2.snap_seq],
        ).unwrap();
        let orphan_eid = store.conn.last_insert_rowid();
        store.conn.execute(
            "INSERT INTO entity_versions
             (entity_id, volume_id, parent_entity_id, name, logical_size, alloc_size,
              file_count, dir_count, mtime_ns, ctime_ns, attributes, valid_from_seq, valid_to_seq)
             VALUES (?1, ?2, NULL, 'CURRENT', 16, 16, 0, 0, 0, 0, 32, ?3, NULL)",
            params![orphan_eid, vol, s2.snap_seq],
        ).unwrap();

        let root = store.get_volume_root_entity(vol, s2.snap_seq).unwrap().unwrap();
        assert_eq!(root.1, "C:\\");

        let cats = store
            .storage_growth_by_category_range(vol, s1.snap_seq, s2.snap_seq)
            .unwrap();
        let video = cats.iter().find(|c| c.category == "video").unwrap();
        assert_eq!(video.net_delta_alloc, 15_000);

        drop(store);
        let _ = std::fs::remove_file(&db_path);
        let _ = std::fs::remove_file(db_path.with_extension("db-wal"));
        let _ = std::fs::remove_file(db_path.with_extension("db-shm"));
    }

    #[test]
    fn diff_snapshots_classifies_alloc_size_only_changes() {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db_path = std::env::temp_dir().join(format!("diskdrift_alloc_diff_{}.db", stamp));
        let (mut store, _) = FsStore::open(&db_path).unwrap();
        let vol = store.ensure_volume("C:\\", "NTFS").unwrap();

        let mk = |inc_alloc: i64, dec_alloc: i64| {
            let mut inc = file_entry(2, 1, "grow_alloc.bin", 8192);
            inc.alloc_size = inc_alloc;
            let mut dec = file_entry(3, 1, "shrink_alloc.bin", 8192);
            dec.alloc_size = dec_alloc;
            make_scan(vec![dir_entry(1, None, "C:\\"), inc, dec])
        };

        let s1 = store
            .commit_full_snapshot(vol, &mk(4096, 16384), &DiffConfig::default(), None)
            .unwrap();
        let s2 = store
            .commit_full_snapshot(vol, &mk(16384, 4096), &DiffConfig::default(), None)
            .unwrap();

        let diffs = store.diff_snapshots(vol, s1.snap_seq, s2.snap_seq, 20).unwrap();
        let inc_ev = diffs
            .iter()
            .find(|d| d.new_name.as_deref() == Some("grow_alloc.bin"))
            .unwrap();
        let dec_ev = diffs
            .iter()
            .find(|d| d.new_name.as_deref() == Some("shrink_alloc.bin"))
            .unwrap();
        assert_eq!(inc_ev.change_type, "SIZE_INCREASED");
        assert_eq!(dec_ev.change_type, "SIZE_DECREASED");

        drop(store);
        let _ = std::fs::remove_file(&db_path);
        let _ = std::fs::remove_file(db_path.with_extension("db-wal"));
        let _ = std::fs::remove_file(db_path.with_extension("db-shm"));
    }

    #[test]
    fn partial_blake3_persists_hash_and_verifies_ambiguous_collision() {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root_dir = std::env::temp_dir().join(format!("diskdrift_hash_root_{}", stamp));
        let sub_dir = root_dir.join("sub");
        std::fs::create_dir_all(&sub_dir).unwrap();
        let file_a = root_dir.join("a.bin");
        let file_b = root_dir.join("b.bin");
        std::fs::write(&file_a, vec![0xAAu8; 4096]).unwrap();
        std::fs::write(&file_b, vec![0xBBu8; 4096]).unwrap();

        let db_path = std::env::temp_dir().join(format!("diskdrift_hash_db_{}.db", stamp));
        let (mut store, _) = FsStore::open(&db_path).unwrap();
        let vol = store
            .ensure_volume(&root_dir.to_string_lossy(), "NTFS")
            .unwrap();

        let cfg = DiffConfig {
            enable_partial_blake3: true,
            heuristic_min_bytes: 1024,
            partial_hash_window_bytes: 1024,
            ..Default::default()
        };

        let make_file = |fid: i64, parent: i64, name: &str| ScannedEntry {
            file_id: FileId128 { hi: 0, lo: fid },
            parent_file_id: Some(FileId128 { hi: 0, lo: parent }),
            name: name.to_string(),
            is_dir: false,
            logical_size: 4096,
            alloc_size: 4096,
            mtime_ns: 1_000,
            ctime_ns: 1_000,
            attributes: 0x20,
            reparse_tag: 0,
            hard_link_count: 1,
            is_cloud_placeholder: false,
        };

        store
            .commit_full_snapshot(
                vol,
                &make_scan(vec![
                    dir_entry(1, None, &root_dir.to_string_lossy()),
                    dir_entry(2, Some(1), "sub"),
                    make_file(10, 1, "a.bin"),
                    make_file(11, 1, "b.bin"),
                ]),
                &cfg,
                None,
            )
            .unwrap();

        let hashed_count: i64 = store
            .conn
            .query_row(
                "SELECT COUNT(*) FROM entity_versions WHERE valid_to_seq IS NULL AND content_hash IS NOT NULL",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(hashed_count, 2);

        // Replace both files with new FileIds in sub/ with identical size/mtime/ext (ambiguous Tier 4)
        let moved_a = sub_dir.join("moved_a.bin");
        let moved_b = sub_dir.join("moved_b.bin");
        std::fs::rename(&file_a, &moved_a).unwrap();
        std::fs::rename(&file_b, &moved_b).unwrap();

        let s2 = store
            .commit_full_snapshot(
                vol,
                &make_scan(vec![
                    dir_entry(1, None, &root_dir.to_string_lossy()),
                    dir_entry(2, Some(1), "sub"),
                    make_file(20, 2, "moved_a.bin"),
                    make_file(21, 2, "moved_b.bin"),
                ]),
                &cfg,
                None,
            )
            .unwrap();

        let verified: i64 = store
            .conn
            .query_row(
                "SELECT COUNT(*) FROM change_events WHERE snap_id = ?1 AND confidence = 'HASH_VERIFIED'",
                params![s2.snap_id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(verified, 2);

        drop(store);
        let _ = std::fs::remove_dir_all(&root_dir);
        let _ = std::fs::remove_file(&db_path);
        let _ = std::fs::remove_file(db_path.with_extension("db-wal"));
        let _ = std::fs::remove_file(db_path.with_extension("db-shm"));
    }

    #[test]
    fn delete_aborted_snapshot_does_not_duplicate_change_events() {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db_path = std::env::temp_dir().join(format!("diskdrift_aborted_del_{}.db", stamp));
        let (mut store, _) = FsStore::open(&db_path).unwrap();
        let vol = store.ensure_volume("C:\\", "NTFS").unwrap();

        let s1 = store
            .commit_full_snapshot(
                vol,
                &make_scan(vec![
                    dir_entry(1, None, "C:\\"),
                    file_entry(2, 1, "doc.txt", 1000),
                ]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();

        // Insert an ABORTED snapshot between s1 and s3
        store
            .conn
            .execute(
                "INSERT INTO snapshots (volume_id, snap_seq, parent_snap_id, scan_mode, status, started_at)
                 VALUES (?1, ?2, ?3, 'FULL', 'ABORTED', 1000)",
                params![vol, s1.snap_seq + 1, s1.snap_id],
            )
            .unwrap();
        let aborted_id = store.conn.last_insert_rowid();

        let s3 = store
            .commit_full_snapshot(
                vol,
                &make_scan(vec![
                    dir_entry(1, None, "C:\\"),
                    file_entry(2, 1, "doc.txt", 2000),
                    file_entry(3, 1, "new.txt", 500),
                ]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();

        let before_count: i64 = store
            .conn
            .query_row(
                "SELECT COUNT(*) FROM change_events WHERE snap_id = ?1",
                params![s3.snap_id],
                |r| r.get(0),
            )
            .unwrap();
        assert!(before_count > 0);

        store.delete_snapshot(aborted_id).unwrap();

        let after_count: i64 = store
            .conn
            .query_row(
                "SELECT COUNT(*) FROM change_events WHERE snap_id = ?1",
                params![s3.snap_id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(after_count, before_count);

        drop(store);
        let _ = std::fs::remove_file(&db_path);
        let _ = std::fs::remove_file(db_path.with_extension("db-wal"));
        let _ = std::fs::remove_file(db_path.with_extension("db-shm"));
    }

    #[test]
    fn commit_full_snapshot_retires_entity_on_is_dir_flip_and_mft_reuse() {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db_path = std::env::temp_dir().join(format!("diskdrift_full_mft_{}.db", stamp));
        let (mut store, _) = FsStore::open(&db_path).unwrap();
        let vol = store.ensure_volume("C:\\", "NTFS").unwrap();

        let mut reuse_old = file_entry(300, 1, "old_report.txt", 1000);
        reuse_old.ctime_ns = 1_000;
        let s1 = store
            .commit_full_snapshot(
                vol,
                &make_scan(vec![
                    dir_entry(1, None, "C:\\"),
                    file_entry(100, 1, "was_file.bin", 500),
                    dir_entry(200, Some(1), "was_dir"),
                    reuse_old,
                ]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();

        let old_100_eid: i64 = store
            .conn
            .query_row("SELECT entity_id FROM entities WHERE file_id_lo = 100", [], |r| r.get(0))
            .unwrap();
        let old_200_eid: i64 = store
            .conn
            .query_row("SELECT entity_id FROM entities WHERE file_id_lo = 200", [], |r| r.get(0))
            .unwrap();
        let old_300_eid: i64 = store
            .conn
            .query_row("SELECT entity_id FROM entities WHERE file_id_lo = 300", [], |r| r.get(0))
            .unwrap();

        let mut reuse_new = file_entry(300, 1, "brand_new.dat", 9000);
        reuse_new.ctime_ns = 1_000 + 10_000_000_000;
        let s2 = store
            .commit_full_snapshot(
                vol,
                &make_scan(vec![
                    dir_entry(1, None, "C:\\"),
                    dir_entry(100, Some(1), "now_dir"),
                    file_entry(200, 1, "now_file.bin", 777),
                    reuse_new,
                ]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();

        let active_100: (i64, i64) = store
            .conn
            .query_row(
                "SELECT e.entity_id, e.is_dir FROM entity_versions ev JOIN entities e ON e.entity_id = ev.entity_id
                 WHERE e.file_id_lo = 100 AND ev.valid_to_seq IS NULL",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_ne!(active_100.0, old_100_eid);
        assert_eq!(active_100.1, 1);

        let active_200: (i64, i64) = store
            .conn
            .query_row(
                "SELECT e.entity_id, e.is_dir FROM entity_versions ev JOIN entities e ON e.entity_id = ev.entity_id
                 WHERE e.file_id_lo = 200 AND ev.valid_to_seq IS NULL",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_ne!(active_200.0, old_200_eid);
        assert_eq!(active_200.1, 0);

        let active_300: i64 = store
            .conn
            .query_row(
                "SELECT e.entity_id FROM entity_versions ev JOIN entities e ON e.entity_id = ev.entity_id
                 WHERE e.file_id_lo = 300 AND ev.valid_to_seq IS NULL",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_ne!(active_300, old_300_eid);

        let del_count: i64 = store
            .conn
            .query_row(
                "SELECT COUNT(*) FROM change_events WHERE snap_id = ?1 AND change_type = 'DELETED'",
                params![s2.snap_id],
                |r| r.get(0),
            )
            .unwrap();
        let add_count: i64 = store
            .conn
            .query_row(
                "SELECT COUNT(*) FROM change_events WHERE snap_id = ?1 AND change_type = 'ADDED'",
                params![s2.snap_id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(del_count, 3);
        assert_eq!(add_count, 3);

        let diffs = store.diff_snapshots(vol, s1.snap_seq, s2.snap_seq, 50).unwrap();
        assert!(diffs.iter().any(|d| d.change_type == "ADDED" && d.new_name.as_deref() == Some("now_dir") && d.is_dir));
        assert!(diffs.iter().any(|d| d.change_type == "DELETED" && d.old_name.as_deref() == Some("was_file.bin") && !d.is_dir));

        drop(store);
        let _ = std::fs::remove_file(&db_path);
        let _ = std::fs::remove_file(db_path.with_extension("db-wal"));
        let _ = std::fs::remove_file(db_path.with_extension("db-shm"));
    }

    #[test]
    fn hardlinks_get_distinct_entity_ids_with_no_cartesian_duplicates() {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db_path = std::env::temp_dir().join(format!("diskdrift_hl_distinct_{}.db", stamp));
        let (mut store, _) = FsStore::open(&db_path).unwrap();
        let vol = store.ensure_volume("C:\\", "NTFS").unwrap();

        let make_hl = |fid: i64, parent: i64, name: &str, size: i64| {
            let mut e = file_entry(fid, parent, name, size);
            e.hard_link_count = 2;
            e
        };

        let s1 = store
            .commit_full_snapshot(
                vol,
                &make_scan(vec![
                    dir_entry(1, None, "C:\\"),
                    dir_entry(2, Some(1), "dir_a"),
                    dir_entry(3, Some(1), "dir_b"),
                    // Cross-dir hard link pair (fid 777)
                    make_hl(777, 2, "cross_1.bin", 4096),
                    make_hl(777, 3, "cross_2.bin", 4096),
                    // Same-dir hard link pair (fid 888)
                    make_hl(888, 2, "same_1.bin", 8192),
                    make_hl(888, 2, "same_2.bin", 8192),
                ]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();
        assert_eq!(s1.deduped_hardlink_files, 2);

        let distinct_777: i64 = store
            .conn
            .query_row("SELECT COUNT(DISTINCT entity_id) FROM entities WHERE file_id_lo = 777", [], |r| r.get(0))
            .unwrap();
        let distinct_888: i64 = store
            .conn
            .query_row("SELECT COUNT(DISTINCT entity_id) FROM entities WHERE file_id_lo = 888", [], |r| r.get(0))
            .unwrap();
        assert_eq!(distinct_777, 2);
        assert_eq!(distinct_888, 2);

        // Snapshot 2: add a 3rd link for 777 and grow 888
        let s2 = store
            .commit_full_snapshot(
                vol,
                &make_scan(vec![
                    dir_entry(1, None, "C:\\"),
                    dir_entry(2, Some(1), "dir_a"),
                    dir_entry(3, Some(1), "dir_b"),
                    make_hl(777, 2, "cross_1.bin", 4096),
                    make_hl(777, 3, "cross_2.bin", 4096),
                    make_hl(777, 3, "cross_3.bin", 4096),
                    make_hl(888, 2, "same_1.bin", 12288),
                    make_hl(888, 2, "same_2.bin", 12288),
                ]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();

        let diffs = store.diff_snapshots(vol, s1.snap_seq, s2.snap_seq, 50).unwrap();
        let added_cross: Vec<_> = diffs
            .iter()
            .filter(|d| d.change_type == "ADDED" && d.new_name.as_deref() == Some("cross_3.bin"))
            .collect();
        assert_eq!(added_cross.len(), 1);
        let grew_same: Vec<_> = diffs
            .iter()
            .filter(|d| !d.is_dir && d.change_type == "SIZE_INCREASED")
            .collect();
        assert_eq!(grew_same.len(), 2);

        // Same-dir heatmap tiles must NOT duplicate
        let dir_a_eid: i64 = store
            .conn
            .query_row("SELECT entity_id FROM entities WHERE file_id_lo = 2", [], |r| r.get(0))
            .unwrap();
        let heat = store
            .heatmap_drilldown(vol, dir_a_eid, s1.snap_seq, s2.snap_seq)
            .unwrap();
        let same_tiles: Vec<_> = heat
            .iter()
            .filter(|h| h.name == "same_1.bin" || h.name == "same_2.bin")
            .collect();
        assert_eq!(same_tiles.len(), 2);

        // Physical category range growth deduplicates by (file_id_hi, file_id_lo):
        // adding cross_3.bin to existing fid 777 is 0 physical bytes; growing fid 888 is +4096.
        let cats = store
            .storage_growth_by_category_range(vol, s1.snap_seq, s2.snap_seq)
            .unwrap();
        let total_cat_delta: i64 = cats.iter().map(|c| c.net_delta_alloc).sum();
        assert_eq!(total_cat_delta, 4096);

        let cats_snap = store.storage_growth_by_category(s2.snap_id).unwrap();
        let total_snap_cat_delta: i64 = cats_snap.iter().map(|c| c.net_delta_alloc).sum();
        assert_eq!(total_snap_cat_delta, 4096);

        let timeline = store.list_snapshot_timeline(vol).unwrap();
        assert_eq!(timeline[1].added_bytes, 4096);
        assert_eq!(timeline[1].removed_bytes, 0);

        drop(store);
        let _ = std::fs::remove_file(&db_path);
        let _ = std::fs::remove_file(db_path.with_extension("db-wal"));
        let _ = std::fs::remove_file(db_path.with_extension("db-shm"));
    }

    #[test]
    fn zero_byte_file_and_empty_dir_update_ancestor_counts() {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db_path = std::env::temp_dir().join(format!("diskdrift_zero_counts_{}.db", stamp));
        let (mut store, _) = FsStore::open(&db_path).unwrap();
        let vol = store.ensure_volume("C:\\", "NTFS").unwrap();

        let s1 = store
            .commit_full_snapshot(
                vol,
                &make_scan(vec![dir_entry(1, None, "C:\\")]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();

        let s2 = store
            .commit_full_snapshot(
                vol,
                &make_scan(vec![
                    dir_entry(1, None, "C:\\"),
                    dir_entry(2, Some(1), "empty_sub"),
                    file_entry(3, 1, "zero.txt", 0),
                ]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();

        let root_eid = store
            .get_volume_root_entity(vol, s2.snap_seq)
            .unwrap()
            .unwrap()
            .0;
        let (fc, dc): (i64, i64) = store
            .conn
            .query_row(
                "SELECT file_count, dir_count FROM entity_versions
                 WHERE entity_id = ?1 AND valid_to_seq IS NULL",
                params![root_eid],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!((fc, dc), (1, 1));
        assert!(s2.snap_seq > s1.snap_seq);

        drop(store);
        let _ = std::fs::remove_file(&db_path);
        let _ = std::fs::remove_file(db_path.with_extension("db-wal"));
        let _ = std::fs::remove_file(db_path.with_extension("db-shm"));
    }
}
