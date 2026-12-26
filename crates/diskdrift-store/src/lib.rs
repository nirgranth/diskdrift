pub mod incremental;
pub mod queries;
use serde::Serialize;
use anyhow::{bail, Result};
use diskdrift_diff::{
    compute_partial_blake3_verified, reconcile_snapshots, DiffConfig, EntitySnapshotState,
};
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
    ext_id: Option<i64>,
    logical_size: i64,
    alloc_size: i64,
    file_count: i64,
    dir_count: i64,
    mtime_ns: i64,
    ctime_ns: i64,
    attributes: u32,
    reparse_tag: u32,
    hl_count: u32,
    is_partial: bool,
    content_hash: Option<[u8; 32]>,
}

pub(crate) fn allocate_next_snap_id(tx: &rusqlite::Transaction<'_>) -> Result<i64> {
    let cur_max: i64 = tx.query_row(
        "SELECT COALESCE(MAX(snap_id), 0) FROM snapshots",
        [],
        |r| r.get(0),
    )?;
    let meta_max: i64 = tx
        .query_row(
            "SELECT value FROM app_meta WHERE key = 'max_snap_id'",
            [],
            |r| r.get(0),
        )
        .optional()?
        .unwrap_or(0);
    let next_id = cur_max.max(meta_max) + 1;
    tx.execute(
        "INSERT INTO app_meta (key, value) VALUES ('max_snap_id', ?1)
         ON CONFLICT(key) DO UPDATE SET value = MAX(value, excluded.value)",
        params![next_id],
    )?;
    Ok(next_id)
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
        && ctime_tol_ns != i64::MAX
        && prev_ctime > 0
        && curr.ctime_ns > prev_ctime.saturating_add(ctime_tol_ns)
        && prev_name != curr.name
        && prev_logical != curr.logical_size
    {
        return true;
    }
    false
}

pub(crate) fn unicode_fold(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        for u in c.to_uppercase() {
            for l in u.to_lowercase() {
                out.push(l);
            }
        }
    }
    out
}

pub(crate) fn slot_name_key(name: &str) -> String {
    #[cfg(windows)]
    {
        diskdrift_platform::unicode_fold_path(name)
    }
    #[cfg(not(windows))]
    {
        name.to_string()
    }
}

pub(crate) fn ensure_completed_seq(conn: &Connection, volume_id: i64, seq: i64) -> Result<()> {
    let exists: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM snapshots
             WHERE volume_id = ?1 AND snap_seq = ?2 AND status = 'COMPLETED'
             LIMIT 1",
            params![volume_id, seq],
            |r| r.get(0),
        )
        .optional()?;
    if exists.is_none() {
        bail!(
            "Snapshot sequence {} does not exist (or is not COMPLETED) for volume {}.",
            seq,
            volume_id
        );
    }
    Ok(())
}

fn validate_snapshot_tree(entries: &[ScannedEntry]) -> Result<()> {
    let mut root_idx: Option<usize> = None;
    let mut dir_fid_to_idx: HashMap<FileId128, usize> = HashMap::new();
    for (i, e) in entries.iter().enumerate() {
        if e.parent_file_id.is_none() {
            if !e.is_dir {
                bail!("Invalid snapshot tree: rootless non-directory entry '{}'.", e.name);
            }
            if root_idx.is_some() {
                bail!("Invalid snapshot tree: multiple root directories encountered.");
            }
            root_idx = Some(i);
        }
        if e.is_dir && dir_fid_to_idx.insert(e.file_id, i).is_some() {
            bail!(
                "Duplicate directory FileId128 ({}, {}) encountered in scan output.",
                e.file_id.hi,
                e.file_id.lo
            );
        }
    }
    let Some(r_idx) = root_idx else {
        bail!("Refusing to commit a full snapshot without a root directory entry.");
    };

    let mut children: Vec<Vec<usize>> = vec![Vec::new(); entries.len()];
    let mut sibling_slots: HashSet<(Option<usize>, String)> =
        HashSet::with_capacity(entries.len());
    for (i, e) in entries.iter().enumerate() {
        let p_idx_opt = match e.parent_file_id {
            Some(pfid) => {
                let Some(&p_idx) = dir_fid_to_idx.get(&pfid) else {
                    bail!(
                        "Invalid snapshot tree: entry '{}' references missing parent directory ({}, {}).",
                        e.name,
                        pfid.hi,
                        pfid.lo
                    );
                };
                children[p_idx].push(i);
                Some(p_idx)
            }
            None => None,
        };
        if !sibling_slots.insert((p_idx_opt, slot_name_key(&e.name))) {
            bail!(
                "Invalid snapshot tree: duplicate sibling path '{}' under the same parent.",
                e.name
            );
        }
    }

    let mut visited = vec![false; entries.len()];
    let mut stack = vec![r_idx];
    let mut visited_count = 0usize;
    while let Some(idx) = stack.pop() {
        if visited[idx] {
            continue;
        }
        visited[idx] = true;
        visited_count += 1;
        if entries[idx].is_dir {
            for &kid in &children[idx] {
                if !visited[kid] {
                    stack.push(kid);
                }
            }
        }
    }
    if visited_count != entries.len() {
        bail!(
            "Invalid snapshot tree: disconnected or cyclic directory entries ({} of {} reachable from root).",
            visited_count,
            entries.len()
        );
    }
    Ok(())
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
pub struct DiffPage {
    pub rows: Vec<DiffRow>,
    pub total_count: i64,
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

struct RollupNodeInput {
    file_id: FileId128,
    parent_idx: Option<usize>,
    is_dir: bool,
    logical_size: i64,
    alloc_size: i64,
    hard_link_count: u32,
    initially_partial: bool,
}

fn run_rollup_core(nodes: &[RollupNodeInput]) -> RollupResult {
    let n = nodes.len();
    let mut children_by_parent: Vec<Vec<usize>> = vec![Vec::new(); n];
    let mut roots: Vec<usize> = Vec::new();
    let mut file_id_occurrences: HashMap<FileId128, Vec<usize>> = HashMap::new();

    for (i, node) in nodes.iter().enumerate() {
        if !node.is_dir {
            file_id_occurrences.entry(node.file_id).or_default().push(i);
        }
        if let Some(p) = node.parent_idx {
            children_by_parent[p].push(i);
        } else {
            roots.push(i);
        }
    }

    let mut hard_link_counts = vec![1u32; n];
    let mut deduped_hardlink_files = 0usize;
    let mut deduped_alloc_bytes_saved = 0i64;
    let mut file_id_max_alloc: HashMap<FileId128, i64> =
        HashMap::with_capacity(file_id_occurrences.len());
    for (fid, idxs) in &file_id_occurrences {
        let observed = idxs.len() as u32;
        let alloc_once = idxs
            .iter()
            .map(|&i| nodes[i].alloc_size.max(0))
            .max()
            .unwrap_or(0);
        file_id_max_alloc.insert(*fid, alloc_once);
        if observed > 1 {
            deduped_hardlink_files += 1;
            let sum_alloc = idxs
                .iter()
                .fold(0i64, |acc, &i| acc.saturating_add(nodes[i].alloc_size.max(0)));
            deduped_alloc_bytes_saved =
                deduped_alloc_bytes_saved.saturating_add(sum_alloc.saturating_sub(alloc_once));
        }
        for &idx in idxs {
            hard_link_counts[idx] = observed.max(nodes[idx].hard_link_count).max(1);
        }
    }

    let mut agg_logical = vec![0i64; n];
    let mut agg_alloc = vec![0i64; n];
    let mut agg_files = vec![0i64; n];
    let mut agg_dirs = vec![0i64; n];

    let mut post_order = Vec::with_capacity(n);
    let mut visited = vec![false; n];
    let mut stack = roots.clone();
    while let Some(idx) = stack.pop() {
        if visited[idx] {
            continue;
        }
        visited[idx] = true;
        post_order.push(idx);
        if nodes[idx].is_dir {
            for &k in &children_by_parent[idx] {
                if !visited[k] {
                    stack.push(k);
                }
            }
        }
    }

    for &idx in post_order.iter().rev() {
        let node = &nodes[idx];
        if !node.is_dir {
            agg_logical[idx] = node.logical_size.max(0);
            agg_alloc[idx] = node.alloc_size.max(0);
        } else {
            let mut l = 0i64;
            let mut a = 0i64;
            let mut f = 0i64;
            let mut d = 0i64;
            for &k in &children_by_parent[idx] {
                l = l.saturating_add(agg_logical[k]);
                if nodes[k].is_dir {
                    a = a.saturating_add(agg_alloc[k]);
                    d = d.saturating_add(1i64.saturating_add(agg_dirs[k]));
                    f = f.saturating_add(agg_files[k]);
                } else {
                    f = f.saturating_add(1);
                    if file_id_occurrences
                        .get(&nodes[k].file_id)
                        .map(|v| v.len())
                        .unwrap_or(1)
                        == 1
                    {
                        a = a.saturating_add(agg_alloc[k]);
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
    for (fid, idxs) in &file_id_occurrences {
        if idxs.len() <= 1 {
            continue;
        }
        let alloc_once = file_id_max_alloc.get(fid).copied().unwrap_or(0);
        if alloc_once == 0 {
            continue;
        }
        credited_ancestors.clear();
        for &file_idx in idxs {
            let mut curr = nodes[file_idx].parent_idx;
            let mut steps = 0usize;
            while let Some(anc) = curr {
                steps += 1;
                if steps > n || !credited_ancestors.insert(anc) {
                    break;
                }
                agg_alloc[anc] = agg_alloc[anc].saturating_add(alloc_once);
                curr = nodes[anc].parent_idx;
            }
        }
    }

    let mut is_partial = vec![false; n];
    let mut partial_dirs_marked = 0usize;
    for (start_idx, node) in nodes.iter().enumerate() {
        if !node.initially_partial {
            continue;
        }
        let mut curr = Some(start_idx);
        let mut steps = 0usize;
        while let Some(idx) = curr {
            steps += 1;
            if steps > n || is_partial[idx] {
                break;
            }
            is_partial[idx] = true;
            partial_dirs_marked += 1;
            curr = nodes[idx].parent_idx;
        }
    }

    let mut root_logical = 0i64;
    let mut root_alloc = 0i64;
    for &i in &roots {
        root_logical = root_logical.saturating_add(agg_logical[i]);
        root_alloc = root_alloc.saturating_add(agg_alloc[i]);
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

fn compute_directory_rollups(
    entries: &[ScannedEntry],
    errors: &[ScanErrorRecord],
) -> RollupResult {
    let mut dir_id_to_idx: HashMap<FileId128, usize> = HashMap::new();
    for (i, e) in entries.iter().enumerate() {
        if e.is_dir {
            dir_id_to_idx.entry(e.file_id).or_insert(i);
        }
    }
    let failed_dir_fids: HashSet<FileId128> =
        errors.iter().filter_map(|e| e.dir_file_id).collect();
    let nodes: Vec<RollupNodeInput> = entries
        .iter()
        .map(|e| RollupNodeInput {
            file_id: e.file_id,
            parent_idx: e
                .parent_file_id
                .and_then(|pid| dir_id_to_idx.get(&pid).copied()),
            is_dir: e.is_dir,
            logical_size: e.logical_size,
            alloc_size: e.alloc_size,
            hard_link_count: e.hard_link_count,
            initially_partial: e.is_dir && failed_dir_fids.contains(&e.file_id),
        })
        .collect();
    run_rollup_core(&nodes)
}

impl FsStore {
    pub fn connection(&self) -> &Connection {
        &self.conn
    }

    pub fn open(path: &Path) -> Result<(Self, RecoveryReport)> {
        let conn = Connection::open(path)?;
        conn.create_scalar_function(
            "unicode_contains",
            2,
            rusqlite::functions::FunctionFlags::SQLITE_UTF8
                | rusqlite::functions::FunctionFlags::SQLITE_DETERMINISTIC,
            |ctx| {
                let hay = ctx.get::<Option<String>>(0)?;
                let needle = ctx.get::<Option<String>>(1)?;
                match (hay, needle) {
                    (Some(h), Some(n)) => Ok(unicode_fold(&h).contains(&unicode_fold(&n))),
                    _ => Ok(false),
                }
            },
        )?;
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
        {
            let mut has_diff_cfg = false;
            let mut stmt = conn.prepare("PRAGMA table_info(snapshots)")?;
            let cols = stmt.query_map([], |r| r.get::<_, String>(1))?;
            for c in cols {
                if c? == "diff_config_json" {
                    has_diff_cfg = true;
                    break;
                }
            }
            if !has_diff_cfg {
                conn.execute("ALTER TABLE snapshots ADD COLUMN diff_config_json TEXT", [])?;
            }
        }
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

    fn base_volume_guid(mount_point: &str) -> String {
        #[cfg(windows)]
        {
            format!("vol:{}", mount_point.to_ascii_uppercase())
        }
        #[cfg(not(windows))]
        {
            format!("vol:{}", mount_point)
        }
    }

    fn resolve_volume_guid_in_conn(
        conn: &Connection,
        mount_point: &str,
        serial: u32,
    ) -> Result<(String, Option<(i64, i64)>)> {
        let norm_mount = diskdrift_platform::normalize_root_path(mount_point);
        let base_guid = Self::base_volume_guid(&norm_mount);
        if serial != 0 {
            let serial_i64 = serial as i64;
            #[cfg(windows)]
            let by_serial_sql = "SELECT volume_id, volume_guid, volume_serial
                 FROM volumes
                 WHERE LOWER(mount_point) = LOWER(?1) AND volume_serial = ?2
                 ORDER BY volume_id ASC LIMIT 1";
            #[cfg(not(windows))]
            let by_serial_sql = "SELECT volume_id, volume_guid, volume_serial
                 FROM volumes
                 WHERE mount_point = ?1 AND volume_serial = ?2
                 ORDER BY volume_id ASC LIMIT 1";
            if let Some((vid, guid, vs)) = conn
                .query_row(by_serial_sql, params![&norm_mount, serial_i64], |r| {
                    Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?, r.get::<_, i64>(2)?))
                })
                .optional()?
            {
                return Ok((guid, Some((vid, vs))));
            }
        }

        let existing: Option<(i64, i64)> = conn
            .query_row(
                "SELECT volume_id, volume_serial FROM volumes WHERE volume_guid = ?1",
                params![base_guid],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        if serial == 0 {
            #[cfg(windows)]
            let has_known_serial_sql = "SELECT 1 FROM volumes WHERE LOWER(mount_point) = LOWER(?1) AND volume_serial != 0 LIMIT 1";
            #[cfg(not(windows))]
            let has_known_serial_sql =
                "SELECT 1 FROM volumes WHERE mount_point = ?1 AND volume_serial != 0 LIMIT 1";
            let has_serialized: Option<i64> = conn
                .query_row(has_known_serial_sql, params![&norm_mount], |r| r.get(0))
                .optional()?;
            if has_serialized.is_some() {
                bail!(
                    "Volume serial unavailable for '{}', refusing to match or overwrite existing serialized volume history.",
                    norm_mount
                );
            }
            return Ok((base_guid, existing));
        }
        let serial_i64 = serial as i64;
        match existing {
            Some((vid, existing_serial))
                if existing_serial == serial_i64 || existing_serial == 0 =>
            {
                Ok((base_guid, Some((vid, existing_serial))))
            }
            Some(_) => {
                let scoped_guid = format!("{}#{:08x}", base_guid, serial);
                let scoped_row: Option<(i64, i64)> = conn
                    .query_row(
                        "SELECT volume_id, volume_serial FROM volumes WHERE volume_guid = ?1",
                        params![scoped_guid],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .optional()?;
                Ok((scoped_guid, scoped_row))
            }
            None => Ok((base_guid, None)),
        }
    }

    pub fn lookup_volume(&self, mount_point: &str) -> Result<Option<i64>> {
        let norm_mount = diskdrift_platform::normalize_root_path(mount_point);
        let vol_id = diskdrift_platform::query_volume_identity(Path::new(&norm_mount));
        match Self::resolve_volume_guid_in_conn(&self.conn, &norm_mount, vol_id.serial) {
            Ok((_, existing)) => Ok(existing.map(|(id, _)| id)),
            Err(_) => Ok(None),
        }
    }

    pub fn backfill_volume_serial(&self, volume_id: i64, serial: u32) -> Result<()> {
        if serial != 0 {
            self.conn.execute(
                "UPDATE volumes SET volume_serial = ?1 WHERE volume_id = ?2 AND volume_serial = 0",
                params![serial as i64, volume_id],
            )?;
        }
        Ok(())
    }

    pub fn ensure_volume(&self, mount_point: &str, fs_type: &str) -> Result<i64> {
        let norm_mount = diskdrift_platform::normalize_root_path(mount_point);
        let guid = Self::base_volume_guid(&norm_mount);
        self.conn.execute(
            "INSERT OR IGNORE INTO volumes
             (volume_guid, mount_point, fs_type, volume_serial, cluster_size, total_bytes, created_at)
             VALUES (?1, ?2, ?3, 0, 0, 0, ?4)",
            params![guid, norm_mount, fs_type, unix_now()],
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
        let norm_mount = diskdrift_platform::normalize_root_path(mount_point);
        let vol_identity = diskdrift_platform::query_volume_identity(Path::new(&norm_mount));
        if let Some(scan_serial) = scan.stats.volume_serial {
            if vol_identity.serial != scan_serial {
                bail!(
                    "Volume identity changed before commit for '{}' (scan serial {:#x}, current serial {:#x}).",
                    norm_mount,
                    scan_serial,
                    vol_identity.serial
                );
            }
        }
        let rollup = compute_directory_rollups(&scan.entries, &scan.errors);
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (guid, existing) =
            Self::resolve_volume_guid_in_conn(&tx, &norm_mount, vol_identity.serial)?;
        let volume_id = match existing {
            Some((vid, existing_serial)) => {
                if existing_serial == 0 && vol_identity.serial != 0 {
                    tx.execute(
                        "UPDATE volumes SET volume_serial = ?1 WHERE volume_id = ?2",
                        params![vol_identity.serial as i64, vid],
                    )?;
                }
                vid
            }
            None => {
                tx.execute(
                    "INSERT INTO volumes
                     (volume_guid, mount_point, fs_type, volume_serial, cluster_size, total_bytes, created_at)
                     VALUES (?1, ?2, ?3, ?4, 0, 0, ?5)",
                    params![
                        guid,
                        norm_mount,
                        fs_type,
                        vol_identity.serial as i64,
                        unix_now()
                    ],
                )?;
                tx.last_insert_rowid()
            }
        };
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
        validate_snapshot_tree(entries)?;
        let now = unix_now();
        let vol_fs_type: String = tx
            .query_row(
                "SELECT fs_type FROM volumes WHERE volume_id = ?1",
                params![volume_id],
                |r| r.get(0),
            )
            .optional()?
            .unwrap_or_else(|| diskdrift_platform::UNKNOWN_FS_TYPE.to_string());
        let effective_diff_cfg = if vol_fs_type.eq_ignore_ascii_case("NTFS") {
            diff_config.clone()
        } else {
            let mut c = diff_config.clone();
            c.mft_reuse_ctime_tolerance_ns = i64::MAX;
            c
        };
        let effective_ctime_tol_ns = effective_diff_cfg.mft_reuse_ctime_tolerance_ns;
        let diff_config_json = serde_json::to_string(&effective_diff_cfg).ok();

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

        let snap_id = allocate_next_snap_id(tx)?;
        tx.execute(
            "INSERT INTO snapshots
             (snap_id, volume_id, snap_seq, parent_snap_id, scan_mode, status, started_at, total_files, total_dirs,
              total_logical_bytes, total_alloc_bytes, access_denied_count, usn_journal_id, next_usn, diff_config_json)
             VALUES (?1, ?2, ?3, ?4, 'FULL', 'RECONCILING', ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
            params![
                snap_id,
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
                usn_cursor.map(|c| c.next_usn),
                diff_config_json
            ],
        )?;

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
                        ev.reparse_tag, ev.hard_link_count, ev.is_partial, ev.content_hash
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
                let reparse_tag = r.get::<_, i64>(15)? as u32;
                let hl_count = r.get::<_, i64>(16)? as u32;
                let is_partial = r.get::<_, i64>(17)? != 0;
                let hash_blob: Option<Vec<u8>> = r.get(18)?;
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
                        ext_id,
                        logical_size,
                        alloc_size,
                        file_count,
                        dir_count,
                        mtime_ns,
                        ctime_ns,
                        attributes,
                        reparse_tag,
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
                        reparse_tag,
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
        let failed_dir_fids: HashSet<FileId128> =
            errors.iter().filter_map(|e| e.dir_file_id).collect();
        let partial_mount_point: Option<PathBuf> = if !failed_dir_fids.is_empty() {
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
        let partial_dir_idx_map: HashMap<FileId128, usize> = if partial_mount_point.is_some() {
            entries
                .iter()
                .enumerate()
                .filter(|(_, e)| e.is_dir)
                .map(|(i, e)| (e.file_id, i))
                .collect()
        } else {
            HashMap::new()
        };

        let mut fid_to_dir_entity: HashMap<FileId128, i64> = HashMap::new();
        let mut entry_entity_ids: Vec<i64> = vec![0; entries.len()];
        let mut matched_prev_per_entry: Vec<Option<ActiveVersionMeta>> = vec![None; entries.len()];
        let (preserved_items, extra_files, extra_dirs, obs_file_by_fid, observed_auth_links) = {
            let mut ins_entity = tx.prepare_cached(
                "INSERT INTO entities (volume_id, file_id_hi, file_id_lo, is_dir, first_seen_seq)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
            )?;
            let ctime_tol_ns = effective_ctime_tol_ns;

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
                if fid_to_dir_entity.contains_key(&e.file_id) {
                    bail!(
                        "Duplicate directory FileId128 ({}, {}) encountered in scan output.",
                        e.file_id.hi,
                        e.file_id.lo
                    );
                }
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
            // Protect entities beneath failed-enumeration directories from being consumed as
            // renames when the observed entry has additional surviving hard links on disk.
            let mut protected_failed_eids: HashSet<i64> = HashSet::new();
            let mut obs_file_counts: HashMap<FileId128, usize> = HashMap::new();
            for e in entries {
                if !e.is_dir {
                    *obs_file_counts.entry(e.file_id).or_default() += 1;
                }
            }
            let mut auth_link_cache: HashMap<FileId128, u32> = HashMap::new();
            let mut query_auth_links = |entry_idx: usize, e: &ScannedEntry| -> u32 {
                if let Some(&cached) = auth_link_cache.get(&e.file_id) {
                    return cached.max(e.hard_link_count);
                }
                let queried = partial_mount_point
                    .as_deref()
                    .and_then(|mp| build_entry_live_path(mp, entry_idx, entries, &partial_dir_idx_map))
                    .and_then(|p| diskdrift_platform::query_path_link_count(&p))
                    .unwrap_or(e.hard_link_count)
                    .max(1);
                auth_link_cache.insert(e.file_id, queried);
                queried.max(e.hard_link_count)
            };
            if !failed_dir_fids.is_empty() && !active.is_empty() {
                let mut by_parent_eid: HashMap<i64, Vec<(i64, bool)>> = HashMap::new();
                for list in active.values() {
                    for meta in list {
                        if let Some(peid) = meta.parent_eid {
                            by_parent_eid
                                .entry(peid)
                                .or_default()
                                .push((meta.entity_id, meta.is_dir));
                        }
                    }
                }
                let mut q: Vec<i64> = entries
                    .iter()
                    .enumerate()
                    .filter(|(_, e)| e.is_dir && failed_dir_fids.contains(&e.file_id))
                    .map(|(i, _)| entry_entity_ids[i])
                    .collect();
                let mut visited_dirs: HashSet<i64> = q.iter().copied().collect();
                while let Some(dir_eid) = q.pop() {
                    if let Some(kids) = by_parent_eid.get(&dir_eid) {
                        for &(kid_eid, kid_is_dir) in kids {
                            protected_failed_eids.insert(kid_eid);
                            if kid_is_dir && visited_dirs.insert(kid_eid) {
                                q.push(kid_eid);
                            }
                        }
                    }
                }
            }

            for (idx, e) in entries.iter().enumerate() {
                if e.is_dir || entry_entity_ids[idx] != 0 {
                    continue;
                }
                let obs_cnt = obs_file_counts.get(&e.file_id).copied().unwrap_or(1);
                let has_protected_candidate = active
                    .get(&e.file_id)
                    .is_some_and(|v| v.iter().any(|item| protected_failed_eids.contains(&item.entity_id)));
                let protect_preserved = if has_protected_candidate {
                    query_auth_links(idx, e) as usize > obs_cnt
                } else {
                    false
                };
                let matched = active.get_mut(&e.file_id).and_then(|vec| {
                    let pos = vec
                        .iter()
                        .position(|item| {
                            (!protect_preserved || !protected_failed_eids.contains(&item.entity_id))
                                && !is_mft_reuse_entry(
                                    item.is_dir,
                                    &item.name,
                                    item.logical_size,
                                    item.ctime_ns,
                                    e,
                                    ctime_tol_ns,
                                )
                        })
                        .or_else(|| {
                            if protect_preserved {
                                None
                            } else {
                                vec.iter().position(|item| {
                                    !is_mft_reuse_entry(
                                        item.is_dir,
                                        &item.name,
                                        item.logical_size,
                                        item.ctime_ns,
                                        e,
                                        ctime_tol_ns,
                                    )
                                })
                            }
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
        // End of Step 1/2 entity resolution scope — keep `auth_link_cache` & `obs_file_counts`
        // available for Bug #12 capacity check in preservation below.

        // Preserve unobserved previous descendants of directories that failed enumeration
        // (e.g. ERROR_ACCESS_DENIED) so transient read failures do not fabricate deletions,
        // while excluding replaced paths, kind-flipped/MFT-reused identities, demonstrably
        // deleted hard-link siblings, and recomputing rollups and hard-link counts across the
        // combined surviving tree.
        let mut preserved_items: Vec<(FileId128, ActiveVersionMeta)> = Vec::new();
        let mut extra_files = 0i64;
        let mut extra_dirs = 0i64;

        let mut obs_dir_fids: HashSet<FileId128> = HashSet::new();
        let mut obs_file_by_fid: HashMap<FileId128, usize> = HashMap::new();
        for (i, e) in entries.iter().enumerate() {
            if e.is_dir {
                obs_dir_fids.insert(e.file_id);
            } else {
                obs_file_by_fid
                    .entry(e.file_id)
                    .and_modify(|best_i| {
                        let best = &entries[*best_i];
                        if (e.alloc_size, e.mtime_ns) > (best.alloc_size, best.mtime_ns) {
                            *best_i = i;
                        }
                    })
                    .or_insert(i);
            }
        }

        if !failed_dir_fids.is_empty() && !active.is_empty() {
            let mut failed_dir_eids: HashSet<i64> = HashSet::new();
            let mut occupied_slots: HashSet<(Option<i64>, String)> =
                HashSet::with_capacity(entries.len());

            for (idx, e) in entries.iter().enumerate() {
                let peid = e
                    .parent_file_id
                    .and_then(|pfid| fid_to_dir_entity.get(&pfid).copied());
                occupied_slots.insert((peid, slot_name_key(&e.name)));
                if e.is_dir && failed_dir_fids.contains(&e.file_id) {
                    failed_dir_eids.insert(entry_entity_ids[idx]);
                }
            }

            if !failed_dir_eids.is_empty() {
                let mut unobserved: Vec<(FileId128, ActiveVersionMeta)> = Vec::new();
                for (fid, list) in active.drain() {
                    for meta in list {
                        unobserved.push((fid, meta));
                    }
                }
                let mut by_parent: HashMap<i64, Vec<usize>> = HashMap::new();
                for (u_idx, (_, meta)) in unobserved.iter().enumerate() {
                    if let Some(peid) = meta.parent_eid {
                        by_parent.entry(peid).or_default().push(u_idx);
                    }
                }

                let mut preserved_flags = vec![false; unobserved.len()];
                let mut preserved_count_by_fid: HashMap<FileId128, usize> = HashMap::new();
                let mut queue: Vec<i64> = failed_dir_eids.iter().copied().collect();
                let mut visited_dirs: HashSet<i64> = failed_dir_eids;
                while let Some(dir_eid) = queue.pop() {
                    if let Some(children) = by_parent.get(&dir_eid) {
                        for &u_idx in children {
                            if !preserved_flags[u_idx] {
                                let (fid, ref meta) = unobserved[u_idx];
                                if occupied_slots
                                    .contains(&(meta.parent_eid, slot_name_key(&meta.name)))
                                {
                                    continue;
                                }
                                let kind_flipped = if meta.is_dir {
                                    obs_file_by_fid.contains_key(&fid)
                                } else {
                                    obs_dir_fids.contains(&fid)
                                        || obs_file_by_fid.get(&fid).is_some_and(|&oi| {
                                            is_mft_reuse_entry(
                                                false,
                                                &meta.name,
                                                meta.logical_size,
                                                meta.ctime_ns,
                                                &entries[oi],
                                                effective_ctime_tol_ns,
                                            )
                                        })
                                };
                                if kind_flipped {
                                    continue;
                                }
                                // Bug #12: if at least one link of `fid` was observed outside the
                                // failed directory, verify the observed file's authoritative link
                                // count has remaining capacity before preserving an unobserved link.
                                if !meta.is_dir {
                                    if let Some(&obs_idx) = obs_file_by_fid.get(&fid) {
                                        let obs_cnt = obs_file_counts.get(&fid).copied().unwrap_or(1);
                                        let auth_links = query_auth_links(obs_idx, &entries[obs_idx]) as usize;
                                        let already_preserved =
                                            preserved_count_by_fid.get(&fid).copied().unwrap_or(0);
                                        if already_preserved >= auth_links.saturating_sub(obs_cnt) {
                                            continue;
                                        }
                                        *preserved_count_by_fid.entry(fid).or_default() += 1;
                                    }
                                }
                                preserved_flags[u_idx] = true;
                                if meta.is_dir && visited_dirs.insert(meta.entity_id) {
                                    queue.push(meta.entity_id);
                                }
                            }
                        }
                    }
                }

                for (u_idx, (fid, meta)) in unobserved.into_iter().enumerate() {
                    if !preserved_flags[u_idx] {
                        active.entry(fid).or_default().push(meta);
                        continue;
                    }
                    if meta.is_dir {
                        extra_dirs += 1;
                    } else {
                        extra_files += 1;
                    }
                    preserved_items.push((fid, meta));
                }
            }
        }
            (preserved_items, extra_files, extra_dirs, obs_file_by_fid, auth_link_cache)
        };

        let combined_rollup: Option<RollupResult> = if !preserved_items.is_empty() {
            let mut dir_eid_to_node: HashMap<i64, usize> =
                HashMap::with_capacity(entries.len() + preserved_items.len());
            for (i, e) in entries.iter().enumerate() {
                if e.is_dir {
                    dir_eid_to_node.insert(entry_entity_ids[i], i);
                }
            }
            for (p_i, (_, meta)) in preserved_items.iter().enumerate() {
                if meta.is_dir {
                    dir_eid_to_node.insert(meta.entity_id, entries.len() + p_i);
                }
            }

            let mut nodes: Vec<RollupNodeInput> =
                Vec::with_capacity(entries.len() + preserved_items.len());
            for e in entries {
                let parent_idx = e
                    .parent_file_id
                    .and_then(|pfid| fid_to_dir_entity.get(&pfid).copied())
                    .and_then(|peid| dir_eid_to_node.get(&peid).copied());
                let obs_hl = if !e.is_dir {
                    observed_auth_links
                        .get(&e.file_id)
                        .copied()
                        .unwrap_or(e.hard_link_count)
                        .max(e.hard_link_count)
                } else {
                    e.hard_link_count
                };
                nodes.push(RollupNodeInput {
                    file_id: e.file_id,
                    parent_idx,
                    is_dir: e.is_dir,
                    logical_size: e.logical_size,
                    alloc_size: e.alloc_size,
                    hard_link_count: obs_hl,
                    initially_partial: e.is_dir && failed_dir_fids.contains(&e.file_id),
                });
            }
            for (fid, meta) in &preserved_items {
                let parent_idx = meta
                    .parent_eid
                    .and_then(|peid| dir_eid_to_node.get(&peid).copied());
                let (logical_size, alloc_size, hard_link_count) = if !meta.is_dir {
                    if let Some(&obs_idx) = obs_file_by_fid.get(fid) {
                        let obs = &entries[obs_idx];
                        (obs.logical_size, obs.alloc_size, obs.hard_link_count)
                    } else {
                        (meta.logical_size, meta.alloc_size, meta.hl_count)
                    }
                } else {
                    (meta.logical_size, meta.alloc_size, meta.hl_count)
                };
                nodes.push(RollupNodeInput {
                    file_id: *fid,
                    parent_idx,
                    is_dir: meta.is_dir,
                    logical_size,
                    alloc_size,
                    hard_link_count,
                    initially_partial: meta.is_dir && meta.is_partial,
                });
            }
            Some(run_rollup_core(&nodes))
        } else {
            None
        };
        let effective_rollup: &RollupResult = combined_rollup.as_ref().unwrap_or(rollup);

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
        let mut curr_states: Vec<EntitySnapshotState> =
            Vec::with_capacity(entries.len() + preserved_items.len());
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
                let l_sz = effective_rollup.agg_logical[idx];
                let a_sz = effective_rollup.agg_alloc[idx];
                let f_cnt = effective_rollup.agg_files[idx];
                let d_cnt = effective_rollup.agg_dirs[idx];
                let hl_count = effective_rollup.hard_link_counts[idx];
                let partial = effective_rollup.is_partial[idx];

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
                        && p.file_count == f_cnt
                        && p.dir_count == d_cnt
                        && p.mtime_ns == e.mtime_ns
                        && p.ctime_ns == e.ctime_ns
                        && p.attributes == e.attributes
                        && p.reparse_tag == e.reparse_tag
                        && p.hl_count == hl_count
                        && p.is_partial == partial
                });
                let prev_hash = matched_prev.as_ref().and_then(|p| p.content_hash);

                let mut live_path: Option<PathBuf> = None;
                let content_hash: Option<[u8; 32]> = if diff_config.enable_partial_blake3
                    && !e.is_dir
                    && !e.is_cloud_placeholder
                    && e.reparse_tag == 0
                    && (e.attributes & 0x0400) == 0
                    && l_sz >= diff_config.heuristic_min_bytes
                {
                    if meta_unchanged && prev_hash.is_some() {
                        prev_hash
                    } else {
                        live_path = volume_mount_point.as_deref().and_then(|mp| {
                            build_entry_live_path(mp, idx, entries, &fid_to_entry_idx)
                        });
                        live_path.as_deref().and_then(|p| {
                            compute_partial_blake3_verified(
                                p,
                                diff_config.partial_hash_window_bytes,
                                e.file_id,
                                e.logical_size,
                                e.mtime_ns,
                            )
                            .ok()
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
                    reparse_tag: e.reparse_tag,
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
                    f_cnt,
                    d_cnt,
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

            for (p_i, (fid, meta)) in preserved_items.into_iter().enumerate() {
                let k = entries.len() + p_i;
                let (
                    l_sz,
                    a_sz,
                    f_cnt,
                    d_cnt,
                    mtime_ns,
                    ctime_ns,
                    attributes,
                    reparse_tag,
                    ext_id,
                    content_hash,
                ) = if !meta.is_dir {
                    if let Some(&obs_idx) = obs_file_by_fid.get(&fid) {
                        let obs = &entries[obs_idx];
                        let obs_state = &curr_states[obs_idx];
                        (
                            obs_state.logical_size,
                            obs_state.alloc_size,
                            meta.file_count,
                            meta.dir_count,
                            obs.mtime_ns,
                            obs.ctime_ns,
                            obs.attributes,
                            obs.reparse_tag,
                            meta.ext_id,
                            obs_state.content_hash,
                        )
                    } else {
                        (
                            meta.logical_size,
                            meta.alloc_size,
                            meta.file_count,
                            meta.dir_count,
                            meta.mtime_ns,
                            meta.ctime_ns,
                            meta.attributes,
                            meta.reparse_tag,
                            meta.ext_id,
                            meta.content_hash,
                        )
                    }
                } else {
                    (
                        effective_rollup.agg_logical[k],
                        effective_rollup.agg_alloc[k],
                        effective_rollup.agg_files[k],
                        effective_rollup.agg_dirs[k],
                        meta.mtime_ns,
                        meta.ctime_ns,
                        meta.attributes,
                        meta.reparse_tag,
                        meta.ext_id,
                        meta.content_hash,
                    )
                };
                let hl_count = effective_rollup.hard_link_counts[k];
                let partial = if meta.is_dir {
                    effective_rollup.is_partial[k]
                } else {
                    false
                };

                let unchanged = meta.logical_size == l_sz
                    && meta.alloc_size == a_sz
                    && meta.file_count == f_cnt
                    && meta.dir_count == d_cnt
                    && meta.mtime_ns == mtime_ns
                    && meta.ctime_ns == ctime_ns
                    && meta.attributes == attributes
                    && meta.reparse_tag == reparse_tag
                    && meta.hl_count == hl_count
                    && meta.is_partial == partial
                    && meta.ext_id == ext_id
                    && meta.content_hash == content_hash;

                if !unchanged {
                    close_ver.execute(params![next_seq - 1, meta.version_id])?;
                    let hash_slice = content_hash.as_ref().map(|h| h.as_slice());
                    ins_ver.execute(params![
                        meta.entity_id,
                        volume_id,
                        meta.parent_eid,
                        meta.name,
                        ext_id,
                        l_sz,
                        a_sz,
                        f_cnt,
                        d_cnt,
                        mtime_ns,
                        ctime_ns,
                        attributes as i64,
                        reparse_tag as i64,
                        hl_count as i64,
                        if partial { 1i64 } else { 0i64 },
                        hash_slice,
                        next_seq
                    ])?;
                }

                curr_states.push(EntitySnapshotState {
                    entity_id: meta.entity_id,
                    file_id: fid,
                    parent_entity_id: meta.parent_eid,
                    name: meta.name,
                    is_dir: meta.is_dir,
                    logical_size: l_sz,
                    alloc_size: a_sz,
                    mtime_ns,
                    ctime_ns,
                    attributes,
                    reparse_tag,
                    ext_id,
                    content_hash,
                    live_path: None,
                });
            }

            for remaining in active.into_values() {
                for prev in remaining {
                    close_ver.execute(params![next_seq - 1, prev.version_id])?;
                }
            }
        }

        let final_root_logical = effective_rollup.root_logical;
        let final_root_alloc = effective_rollup.root_alloc;
        if combined_rollup.is_some() || extra_files != 0 || extra_dirs != 0 {
            tx.execute(
                "UPDATE snapshots
                 SET total_files = ?1, total_dirs = ?2, total_logical_bytes = ?3, total_alloc_bytes = ?4
                 WHERE snap_id = ?5",
                params![
                    stats.files_scanned as i64 + extra_files,
                    stats.dirs_scanned as i64 + extra_dirs,
                    final_root_logical,
                    final_root_alloc,
                    snap_id
                ],
            )?;
        }

        // Materialize 4-tier change_events if a previous completed snapshot exists
        let mut change_events_count = 0usize;
        if let Some((prev_snap_id, _)) = prev_snap {
            let events = reconcile_snapshots(&prev_states, &curr_states, &effective_diff_cfg);
            change_events_count = events.len();
            Self::insert_change_events(tx, snap_id, prev_snap_id, &events)?;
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
            deduped_hardlink_files: effective_rollup.deduped_hardlink_files,
            deduped_alloc_bytes_saved: effective_rollup.deduped_alloc_bytes_saved,
            partial_dirs_marked: effective_rollup.partial_dirs_marked,
            change_events_materialized: change_events_count,
            total_logical_bytes: final_root_logical,
            total_alloc_bytes: final_root_alloc,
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
        let row: Option<(i64, Option<i64>, i64)> = self
            .conn
            .query_row(
                "SELECT s.volume_id, p.snap_seq, s.snap_seq
                 FROM snapshots s
                 LEFT JOIN snapshots p ON p.snap_id = s.parent_snap_id AND p.status = 'COMPLETED'
                 WHERE s.snap_id = ?1 AND s.status = 'COMPLETED'",
                params![snap_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        let Some((volume_id, prev_seq_opt, curr_seq)) = row else {
            bail!("Snapshot {} does not exist or is not COMPLETED.", snap_id);
        };
        let Some(prev_seq) = prev_seq_opt else {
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
        ensure_completed_seq(&self.conn, volume_id, a_seq)?;
        if a_seq == b_seq {
            return Ok(Vec::new());
        }
        ensure_completed_seq(&self.conn, volume_id, b_seq)?;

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
                         ORDER BY ev.alloc_size DESC, ev.name ASC, ev.entity_id ASC LIMIT 1),
                        (SELECT ev.ext_id
                         FROM entities e2
                         JOIN entity_versions ev ON ev.entity_id = e2.entity_id
                         WHERE e2.volume_id = ?1 AND e2.is_dir = 0
                           AND e2.file_id_hi = tf.file_id_hi AND e2.file_id_lo = tf.file_id_lo
                           AND ev.valid_from_seq <= ?2
                           AND (ev.valid_to_seq IS NULL OR ev.valid_to_seq >= ?2)
                         ORDER BY ev.alloc_size DESC, ev.name ASC, ev.entity_id ASC LIMIT 1)
                    ) AS ext_id
                FROM touched_fids tf
            )
            SELECT COALESCE(ex.category, 'other') AS cat,
                   fd.prev_alloc,
                   fd.curr_alloc
            FROM fid_deltas fd
            LEFT JOIN extensions ex ON ex.ext_id = fd.ext_id
            WHERE fd.curr_alloc != fd.prev_alloc
            ",
        )?;

        let mut agg: HashMap<String, (i64, i128, i128, i128)> = HashMap::new();
        let rows = stmt.query_map(params![volume_id, a_seq, b_seq], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, i64>(2)?,
            ))
        })?;
        for r in rows {
            let (cat, prev_a, curr_a) = r?;
            let diff = (curr_a as i128) - (prev_a as i128);
            let entry = agg.entry(cat).or_insert((0, 0, 0, 0));
            entry.0 += 1;
            entry.1 += diff;
            if diff > 0 {
                entry.2 += diff;
            } else {
                entry.3 += -diff;
            }
        }
        let clamp_i64 = |v: i128| v.clamp(i64::MIN as i128, i64::MAX as i128) as i64;
        let mut out: Vec<CategoryGrowthRow> = agg
            .into_iter()
            .map(|(category, (event_count, net, added, removed))| CategoryGrowthRow {
                category,
                event_count,
                net_delta_alloc: clamp_i64(net),
                added_alloc: clamp_i64(added),
                removed_alloc: clamp_i64(removed),
            })
            .collect();
        out.sort_by(|a, b| {
            b.net_delta_alloc
                .unsigned_abs()
                .cmp(&a.net_delta_alloc.unsigned_abs())
                .then_with(|| a.category.cmp(&b.category))
        });
        Ok(out)
    }

    pub fn diff_snapshots(
        &self,
        volume_id: i64,
        seq_a: i64,
        seq_b: i64,
        limit: i64,
    ) -> Result<Vec<DiffRow>> {
        let page = self.query_diff_events(volume_id, seq_a, seq_b, None, None, "absDelta", limit, 0)?;
        Ok(page.rows)
    }

    /// Queries diff events between `seq_a` and `seq_b` with server-side search, change-type filter,
    /// sorting, and pagination. Uses materialized 4-tier `change_events` (including `HEURISTIC` and
    /// `HASH_VERIFIED` renames/moves) when `(seq_a, seq_b)` is an adjacent parent->child pair.
    #[allow(clippy::too_many_arguments)]
    pub fn query_diff_events(
        &self,
        volume_id: i64,
        seq_a: i64,
        seq_b: i64,
        search: Option<&str>,
        change_type: Option<&str>,
        sort_by: &str,
        limit: i64,
        offset: i64,
    ) -> Result<DiffPage> {
        let (a_seq, b_seq) = if seq_a <= seq_b {
            (seq_a, seq_b)
        } else {
            (seq_b, seq_a)
        };
        if a_seq == b_seq {
            let exists: Option<i64> = self
                .conn
                .query_row(
                    "SELECT 1 FROM snapshots WHERE volume_id = ?1 AND snap_seq = ?2 AND status = 'COMPLETED' LIMIT 1",
                    params![volume_id, a_seq],
                    |r| r.get(0),
                )
                .optional()?;
            if exists.is_none() {
                bail!(
                    "Snapshot sequence {} does not exist (or is not COMPLETED) for volume {}.",
                    a_seq,
                    volume_id
                );
            }
            return Ok(DiffPage {
                rows: Vec::new(),
                total_count: 0,
            });
        }
        let endpoint_count: i64 = self.conn.query_row(
            "SELECT COUNT(*) FROM snapshots
             WHERE volume_id = ?1 AND status = 'COMPLETED' AND snap_seq IN (?2, ?3)",
            params![volume_id, a_seq, b_seq],
            |r| r.get(0),
        )?;
        if endpoint_count != 2 {
            bail!(
                "Snapshot sequence {} or {} does not exist (or is not COMPLETED) for volume {}.",
                a_seq,
                b_seq,
                volume_id
            );
        }

        let search_term = search.map(str::trim).filter(|s| !s.is_empty());
        let type_filter = change_type.filter(|t| !t.is_empty() && *t != "ALL");
        let order_clause = match sort_by {
            "largestAdd" => "delta_alloc DESC, entity_id ASC",
            "largestDel" => "delta_alloc ASC, entity_id ASC",
            _ => "ABS(delta_alloc) DESC, entity_id ASC",
        };

        let adjacent_snap_id: Option<i64> = self
            .conn
            .query_row(
                "SELECT b.snap_id
                 FROM snapshots b
                 JOIN snapshots a ON a.snap_id = b.parent_snap_id
                 WHERE b.volume_id = ?1 AND b.snap_seq = ?3 AND b.status = 'COMPLETED'
                   AND a.volume_id = ?1 AND a.snap_seq = ?2 AND a.status = 'COMPLETED'
                 LIMIT 1",
                params![volume_id, a_seq, b_seq],
                |r| r.get(0),
            )
            .optional()?;

        if let Some(snap_id) = adjacent_snap_id {
            let total_count: i64 = self.conn.query_row(
                "SELECT COUNT(*)
                 FROM change_events
                 WHERE snap_id = ?1
                   AND (?2 IS NULL OR change_type = ?2)
                   AND (?3 IS NULL OR unicode_contains(old_name, ?3) OR unicode_contains(new_name, ?3))",
                params![snap_id, type_filter, search_term],
                |r| r.get(0),
            )?;

            let sql = format!(
                "SELECT entity_id, is_dir, change_type, old_name, new_name,
                        old_alloc_size, new_alloc_size, delta_alloc, confidence
                 FROM change_events
                 WHERE snap_id = ?1
                   AND (?2 IS NULL OR change_type = ?2)
                   AND (?3 IS NULL OR unicode_contains(old_name, ?3) OR unicode_contains(new_name, ?3))
                 ORDER BY {}
                 LIMIT ?4 OFFSET ?5",
                order_clause
            );
            let mut stmt = self.conn.prepare(&sql)?;
            let mapped = stmt.query_map(
                params![snap_id, type_filter, search_term, limit, offset],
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
            let mut rows = Vec::new();
            for row in mapped {
                rows.push(row?);
            }
            return Ok(DiffPage { rows, total_count });
        }

        let base_cte = "
            WITH touched_entities(entity_id) AS (
                SELECT entity_id FROM entity_versions
                WHERE volume_id = ?1 AND valid_to_seq BETWEEN ?2 AND (?3 - 1)
                UNION
                SELECT entity_id FROM entity_versions
                WHERE volume_id = ?1 AND valid_from_seq BETWEEN (?2 + 1) AND ?3
            ),
            computed AS (
                SELECT
                    t.entity_id,
                    e.is_dir,
                    CASE
                        WHEN a.version_id IS NULL THEN 'ADDED'
                        WHEN b.version_id IS NULL THEN 'DELETED'
                        WHEN a.parent_entity_id IS NOT b.parent_entity_id AND a.name != b.name THEN 'RENAMED_AND_MOVED'
                        WHEN a.parent_entity_id IS NOT b.parent_entity_id THEN 'MOVED'
                        WHEN a.name != b.name THEN 'RENAMED'
                        WHEN b.alloc_size > a.alloc_size THEN 'SIZE_INCREASED'
                        WHEN b.alloc_size < a.alloc_size THEN 'SIZE_DECREASED'
                        WHEN b.logical_size > a.logical_size THEN 'SIZE_INCREASED'
                        WHEN b.logical_size < a.logical_size THEN 'SIZE_DECREASED'
                        ELSE 'MODIFIED_META'
                    END AS change_type,
                    a.name AS old_name,
                    b.name AS new_name,
                    COALESCE(a.alloc_size, 0) AS old_alloc_size,
                    COALESCE(b.alloc_size, 0) AS new_alloc_size,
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
                      OR a.ctime_ns != b.ctime_ns
                      OR a.attributes != b.attributes
                      OR a.reparse_tag != b.reparse_tag
                  )
            )";

        let count_sql = format!(
            "{}
             SELECT COUNT(*)
             FROM computed
             WHERE (?4 IS NULL OR change_type = ?4)
               AND (?5 IS NULL OR unicode_contains(old_name, ?5) OR unicode_contains(new_name, ?5))",
            base_cte
        );
        let total_count: i64 = self.conn.query_row(
            &count_sql,
            params![volume_id, a_seq, b_seq, type_filter, search_term],
            |r| r.get(0),
        )?;

        let rows_sql = format!(
            "{}
             SELECT entity_id, is_dir, change_type, old_name, new_name,
                    old_alloc_size, new_alloc_size, delta_alloc
             FROM computed
             WHERE (?4 IS NULL OR change_type = ?4)
               AND (?5 IS NULL OR unicode_contains(old_name, ?5) OR unicode_contains(new_name, ?5))
             ORDER BY {}
             LIMIT ?6 OFFSET ?7",
            base_cte, order_clause
        );
        let mut stmt = self.conn.prepare(&rows_sql)?;
        let mapped = stmt.query_map(
            params![volume_id, a_seq, b_seq, type_filter, search_term, limit, offset],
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
                    confidence: "EXACT".to_string(),
                })
            },
        )?;
        let mut rows = Vec::new();
        for row in mapped {
            rows.push(row?);
        }
        Ok(DiffPage { rows, total_count })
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
        ensure_completed_seq(&self.conn, volume_id, seq)?;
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
            )
            SELECT entity_id, parent_entity_id, name, is_dir,
                   logical_size, alloc_size, file_count, is_partial, depth
            FROM tree
            ORDER BY depth ASC, alloc_size DESC
            ",
        )?;

        let mut visible: Vec<TreemapNode> = Vec::new();
        struct TailBucket {
            count: i64,
            logical: i128,
            alloc: i128,
            file_count: i128,
            is_partial: bool,
            min_depth: i64,
        }
        let mut tails: HashMap<Option<i64>, TailBucket> = HashMap::new();
        let rows = stmt.query_map(params![volume_id, root_entity_id, seq, max_depth, min_bytes], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, Option<i64>>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, i64>(3)? != 0,
                r.get::<_, i64>(4)?,
                r.get::<_, i64>(5)?,
                r.get::<_, i64>(6)?,
                r.get::<_, i64>(7)? != 0,
                r.get::<_, i64>(8)?,
            ))
        })?;
        for row in rows {
            let (entity_id, parent_entity_id, name, is_dir, logical_size, alloc_size, file_count, is_partial, depth) = row?;
            let show = alloc_size >= min_bytes || (depth == 1 && alloc_size >= (min_bytes / 4));
            if show {
                visible.push(TreemapNode {
                    entity_id,
                    parent_entity_id,
                    name,
                    is_dir,
                    logical_size,
                    alloc_size,
                    file_count,
                    is_partial,
                    depth,
                    is_other_bucket: false,
                });
            } else {
                let entry = tails.entry(parent_entity_id).or_insert(TailBucket {
                    count: 0,
                    logical: 0,
                    alloc: 0,
                    file_count: 0,
                    is_partial: false,
                    min_depth: depth,
                });
                entry.count += 1;
                entry.logical += logical_size.max(0) as i128;
                entry.alloc += alloc_size.max(0) as i128;
                entry.file_count += if !is_dir { 1i128 } else { file_count.max(0) as i128 };
                entry.is_partial |= is_partial;
                entry.min_depth = entry.min_depth.min(depth);
            }
        }
        let clamp_i64 = |v: i128| v.clamp(0, i64::MAX as i128) as i64;
        for (peid, bucket) in tails {
            visible.push(TreemapNode {
                entity_id: -peid.unwrap_or(0),
                parent_entity_id: peid,
                name: format!("Other ({} small items)", bucket.count),
                is_dir: false,
                logical_size: clamp_i64(bucket.logical),
                alloc_size: clamp_i64(bucket.alloc),
                file_count: clamp_i64(bucket.file_count),
                is_partial: bucket.is_partial,
                depth: bucket.min_depth,
                is_other_bucket: true,
            });
        }
        visible.sort_by(|a, b| a.depth.cmp(&b.depth).then_with(|| b.alloc_size.cmp(&a.alloc_size)));
        Ok(visible)
    }

    fn insert_change_events(
        tx: &rusqlite::Transaction<'_>,
        snap_id: i64,
        prev_snap_id: i64,
        events: &[diskdrift_diff::ChangeEventRecord],
    ) -> Result<()> {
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
        Ok(())
    }

    fn load_snapshot_states_at_seq(
        tx: &rusqlite::Transaction<'_>,
        volume_id: i64,
        seq: i64,
    ) -> Result<Vec<EntitySnapshotState>> {
        let mut stmt = tx.prepare(
            "SELECT e.entity_id, e.file_id_hi, e.file_id_lo, e.is_dir,
                    ev.parent_entity_id, ev.name, ev.logical_size, ev.alloc_size,
                    ev.mtime_ns, ev.ctime_ns, ev.attributes, ev.reparse_tag,
                    ev.ext_id, ev.content_hash
             FROM entity_versions ev
             JOIN entities e ON e.entity_id = ev.entity_id
             WHERE ev.volume_id = ?1
               AND ev.valid_from_seq <= ?2
               AND (ev.valid_to_seq IS NULL OR ev.valid_to_seq >= ?2)",
        )?;
        let rows = stmt.query_map(params![volume_id, seq], |r| {
            let hash_blob: Option<Vec<u8>> = r.get(13)?;
            let content_hash =
                hash_blob.and_then(|b| <[u8; 32]>::try_from(b.as_slice()).ok());
            Ok(EntitySnapshotState {
                entity_id: r.get(0)?,
                file_id: FileId128 {
                    hi: r.get(1)?,
                    lo: r.get(2)?,
                },
                is_dir: r.get::<_, i64>(3)? != 0,
                parent_entity_id: r.get(4)?,
                name: r.get(5)?,
                logical_size: r.get(6)?,
                alloc_size: r.get(7)?,
                mtime_ns: r.get(8)?,
                ctime_ns: r.get::<_, Option<i64>>(9)?.unwrap_or(0),
                attributes: r.get::<_, i64>(10)? as u32,
                reparse_tag: r.get::<_, i64>(11)? as u32,
                ext_id: r.get(12)?,
                content_hash,
                live_path: None,
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    pub fn delete_snapshot(&mut self, snap_id: i64) -> Result<DeleteSnapshotSummary> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        let snap_row: Option<(i64, i64, Option<i64>, String)> = tx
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
        tx.execute(
            "INSERT INTO app_meta (key, value) VALUES ('max_snap_id', ?1)
             ON CONFLICT(key) DO UPDATE SET value = MAX(value, excluded.value)",
            params![snap_id],
        )?;
        let is_completed = status == "COMPLETED";

        let (prev_snap, next_snap) = if is_completed {
            let prev: Option<(i64, i64)> = tx
                .query_row(
                    "SELECT snap_id, snap_seq
                     FROM snapshots
                     WHERE volume_id = ?1 AND status = 'COMPLETED' AND snap_seq < ?2
                     ORDER BY snap_seq DESC LIMIT 1",
                    params![volume_id, snap_seq],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            let next: Option<(i64, i64)> = tx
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
                tx.execute(
                    "UPDATE entity_versions
                     SET valid_to_seq = ?2
                     WHERE volume_id = ?1
                       AND valid_from_seq <= ?2
                       AND valid_to_seq IS NOT NULL
                       AND valid_to_seq > ?2
                       AND valid_to_seq < ?3",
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
            let (stored_cfg_json, next_mode, vol_fs_type): (Option<String>, String, String) = tx
                .query_row(
                    "SELECT s.diff_config_json, s.scan_mode, v.fs_type
                     FROM snapshots s
                     JOIN volumes v ON v.volume_id = s.volume_id
                     WHERE s.snap_id = ?1",
                    params![next_id],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )?;
            tx.execute(
                "DELETE FROM change_events WHERE snap_id = ?1",
                params![next_id],
            )?;
            let prev_states = Self::load_snapshot_states_at_seq(&tx, volume_id, prev_seq)?;
            let curr_states = Self::load_snapshot_states_at_seq(&tx, volume_id, next_seq)?;
            let mut diff_cfg = stored_cfg_json
                .and_then(|j| serde_json::from_str::<DiffConfig>(&j).ok())
                .unwrap_or_else(|| {
                    if next_mode == "INCREMENTAL_USN" {
                        DiffConfig {
                            heuristic_min_bytes: i64::MAX,
                            enable_partial_blake3: false,
                            ..Default::default()
                        }
                    } else {
                        let has_hashes = prev_states.iter().any(|s| s.content_hash.is_some())
                            && curr_states.iter().any(|s| s.content_hash.is_some());
                        DiffConfig {
                            enable_partial_blake3: has_hashes,
                            ..Default::default()
                        }
                    }
                });
            if !vol_fs_type.eq_ignore_ascii_case("NTFS") {
                diff_cfg.mft_reuse_ctime_tolerance_ns = i64::MAX;
            }
            let events = reconcile_snapshots(&prev_states, &curr_states, &diff_cfg);
            Self::insert_change_events(&tx, next_id, prev_id, &events)?;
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
    fn zero_serial_volume_is_backfilled_not_duplicated_across_scans() {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = std::env::temp_dir().join(format!("diskdrift_vol_claim_{}", stamp));
        let db_path = std::env::temp_dir().join(format!("diskdrift_vol_claim_{}.db", stamp));
        std::fs::create_dir(&root).unwrap();
        std::fs::write(root.join("a.txt"), b"hello").unwrap();
        let mount = diskdrift_platform::normalize_root_path(&root.to_string_lossy());
        let (mut store, _) = FsStore::open(&db_path).unwrap();

        let real_fs = diskdrift_platform::volume_fs_type(&root);
        let vol_id_initial = store.ensure_volume(&mount, &real_fs).unwrap();
        let scan1 = diskdrift_platform::default_scanner()
            .scan_root(
                &root,
                &diskdrift_platform::ScanConfig::default(),
                &diskdrift_platform::ScanControl::new(),
            )
            .unwrap();
        store
            .commit_full_snapshot(vol_id_initial, &scan1, &DiffConfig::default(), None)
            .unwrap();
        store
            .commit_full_snapshot(vol_id_initial, &scan1, &DiffConfig::default(), None)
            .unwrap();

        // Subsequent commit_full_snapshot_for_mount must claim & backfill vol_id_initial
        // instead of creating a duplicate volume row.
        std::fs::write(root.join("b.txt"), b"world").unwrap();
        let scan3 = diskdrift_platform::default_scanner()
            .scan_root(
                &root,
                &diskdrift_platform::ScanConfig::default(),
                &diskdrift_platform::ScanControl::new(),
            )
            .unwrap();
        let (vol_id_3, sum_3) = store
            .commit_full_snapshot_for_mount(
                &mount,
                &real_fs,
                0,
                &scan3,
                &DiffConfig::default(),
                None,
            )
            .unwrap();
        assert_eq!(vol_id_3, vol_id_initial);
        assert_eq!(sum_3.snap_seq, 3);

        let (vol_id_4, sum_4) = store
            .commit_full_snapshot_for_mount(
                &format!("{}\\", mount),
                &real_fs,
                0,
                &scan3,
                &DiffConfig::default(),
                None,
            )
            .unwrap();
        assert_eq!(vol_id_4, vol_id_initial);
        assert_eq!(sum_4.snap_seq, 4);

        let volumes = store.list_volumes().unwrap();
        assert_eq!(volumes.len(), 1);
        assert_eq!(volumes[0].snapshot_count, 4);
        assert_eq!(store.lookup_volume(&mount).unwrap(), Some(vol_id_initial));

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
        let common_mtime = UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
        let write_with_mtime = |p: &Path, byte: u8| {
            let f = std::fs::File::create(p).unwrap();
            use std::io::Write;
            let mut f = f;
            f.write_all(&vec![byte; 4096]).unwrap();
            f.sync_all().unwrap();
            f.set_modified(common_mtime).unwrap();
            diskdrift_platform::query_open_file_identity(&f).unwrap()
        };
        let file_a = root_dir.join("a.bin");
        let file_b = root_dir.join("b.bin");
        let id_a = write_with_mtime(&file_a, 0xAA);
        let id_b = write_with_mtime(&file_b, 0xBB);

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

        let make_real_file =
            |id: diskdrift_platform::OpenFileIdentity, fallback_lo: i64, parent: i64, name: &str| {
                ScannedEntry {
                    file_id: id.file_id.unwrap_or(FileId128 { hi: 0, lo: fallback_lo }),
                    parent_file_id: Some(FileId128 { hi: 0, lo: parent }),
                    name: name.to_string(),
                    is_dir: false,
                    logical_size: id.len,
                    alloc_size: id.len,
                    mtime_ns: id.mtime_ns,
                    ctime_ns: id.ctime_ns,
                    attributes: 0x20,
                    reparse_tag: 0,
                    hard_link_count: 1,
                    is_cloud_placeholder: false,
                }
            };

        store
            .commit_full_snapshot(
                vol,
                &make_scan(vec![
                    dir_entry(1, None, &root_dir.to_string_lossy()),
                    dir_entry(2, Some(1), "sub"),
                    make_real_file(id_a, 10, 1, "a.bin"),
                    make_real_file(id_b, 11, 1, "b.bin"),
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

        // Replace both files with fresh files in sub/ with identical size/mtime/ext (ambiguous Tier 4)
        let moved_a = sub_dir.join("moved_a.bin");
        let moved_b = sub_dir.join("moved_b.bin");
        let id_ma = write_with_mtime(&moved_a, 0xAA);
        let id_mb = write_with_mtime(&moved_b, 0xBB);
        let _ = std::fs::remove_file(&file_a);
        let _ = std::fs::remove_file(&file_b);
        assert_ne!(id_a.file_id, id_ma.file_id);
        assert_ne!(id_b.file_id, id_mb.file_id);

        let s2 = store
            .commit_full_snapshot(
                vol,
                &make_scan(vec![
                    dir_entry(1, None, &root_dir.to_string_lossy()),
                    dir_entry(2, Some(1), "sub"),
                    make_real_file(id_ma, 20, 2, "moved_a.bin"),
                    make_real_file(id_mb, 21, 2, "moved_b.bin"),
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

    #[test]
    fn timeline_balances_added_and_removed_for_tier3_heuristic_rename() {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db_path = std::env::temp_dir().join(format!("diskdrift_tl_t3_{}.db", stamp));
        let (mut store, _) = FsStore::open(&db_path).unwrap();
        let vol = store.ensure_volume("C:\\", "NTFS").unwrap();

        let big_size = 2_000_000;
        let s1 = store
            .commit_full_snapshot(
                vol,
                &make_scan(vec![
                    dir_entry(1, None, "C:\\"),
                    file_entry(10, 1, "old_copy.iso", big_size),
                ]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();

        // Replace with a new FileId of identical size/mtime/ext -> Tier 3 HEURISTIC rename.
        let s2 = store
            .commit_full_snapshot(
                vol,
                &make_scan(vec![
                    dir_entry(1, None, "C:\\"),
                    file_entry(20, 1, "new_copy.iso", big_size),
                ]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();

        let timeline = store.list_snapshot_timeline(vol).unwrap();
        assert_eq!(timeline.len(), 2);
        assert_eq!(timeline[1].snap_id, s2.snap_id);
        assert_eq!(timeline[1].added_bytes, big_size);
        assert_eq!(timeline[1].removed_bytes, big_size);
        assert!(s2.snap_seq > s1.snap_seq);

        drop(store);
        let _ = std::fs::remove_file(&db_path);
        let _ = std::fs::remove_file(db_path.with_extension("db-wal"));
        let _ = std::fs::remove_file(db_path.with_extension("db-shm"));
    }

    #[test]
    fn failed_dir_enumeration_preserves_previous_descendants_and_totals() {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db_path = std::env::temp_dir().join(format!("diskdrift_failed_dir_{}.db", stamp));
        let (mut store, _) = FsStore::open(&db_path).unwrap();
        let vol = store.ensure_volume("C:\\", "NTFS").unwrap();

        let s1 = store
            .commit_full_snapshot(
                vol,
                &make_scan(vec![
                    dir_entry(1, None, "C:\\"),
                    dir_entry(2, Some(1), "Locked"),
                    file_entry(3, 2, "secret.bin", 10_000),
                    file_entry(4, 1, "open.bin", 2_000),
                ]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();
        assert_eq!(s1.total_alloc_bytes, 12_000);

        // Next scan fails to enumerate `Locked` (fid 2) -> reports it in `errors`.
        let mut scan2 = make_scan(vec![
            dir_entry(1, None, "C:\\"),
            dir_entry(2, Some(1), "Locked"),
            file_entry(4, 1, "open.bin", 2_000),
        ]);
        scan2.errors.push(ScanErrorRecord {
            dir_file_id: Some(FileId128 { hi: 0, lo: 2 }),
            path: "C:\\Locked".into(),
            os_error_code: 5,
            message: "Access denied".into(),
        });
        let s2 = store
            .commit_full_snapshot(vol, &scan2, &DiffConfig::default(), None)
            .unwrap();

        // Total allocation is preserved and `secret.bin` is NOT falsely emitted as DELETED.
        assert_eq!(s2.total_alloc_bytes, 12_000);
        let diffs = store.diff_snapshots(vol, s1.snap_seq, s2.snap_seq, 50).unwrap();
        assert!(!diffs.iter().any(|d| d.change_type == "DELETED"));

        drop(store);
        let _ = std::fs::remove_file(&db_path);
        let _ = std::fs::remove_file(db_path.with_extension("db-wal"));
        let _ = std::fs::remove_file(db_path.with_extension("db-shm"));
    }

    #[test]
    fn rootless_scan_is_rejected() {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db_path = std::env::temp_dir().join(format!("diskdrift_rootless_{}.db", stamp));
        let (mut store, _) = FsStore::open(&db_path).unwrap();
        let vol = store.ensure_volume("C:\\", "NTFS").unwrap();

        let err = store
            .commit_full_snapshot(vol, &make_scan(vec![]), &DiffConfig::default(), None)
            .unwrap_err();
        assert!(err.to_string().contains("root directory"));

        drop(store);
        let _ = std::fs::remove_file(&db_path);
        let _ = std::fs::remove_file(db_path.with_extension("db-wal"));
        let _ = std::fs::remove_file(db_path.with_extension("db-shm"));
    }

    #[test]
    fn delete_middle_snapshot_updates_valid_to_seq_endpoints() {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db_path = std::env::temp_dir().join(format!("diskdrift_mid_to_{}.db", stamp));
        let (mut store, _) = FsStore::open(&db_path).unwrap();
        let vol = store.ensure_volume("C:\\", "NTFS").unwrap();

        let s1 = store
            .commit_full_snapshot(
                vol,
                &make_scan(vec![
                    dir_entry(1, None, "C:\\"),
                    file_entry(2, 1, "vanished_at_3.bin", 1000),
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
                    file_entry(2, 1, "vanished_at_3.bin", 1000),
                ]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();
        let _s3 = store
            .commit_full_snapshot(
                vol,
                &make_scan(vec![dir_entry(1, None, "C:\\")]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();

        store.delete_snapshot(s2.snap_id).unwrap();
        let hits = store
            .search_inventory(vol, "vanished_at_3", None, None, 0, 10)
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].valid_to_seq, Some(s1.snap_seq));

        drop(store);
        let _ = std::fs::remove_file(&db_path);
        let _ = std::fs::remove_file(db_path.with_extension("db-wal"));
        let _ = std::fs::remove_file(db_path.with_extension("db-shm"));
    }

    #[test]
    fn diff_snapshots_uses_tier3_events_and_query_diff_events_filters_server_side() {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db_path = std::env::temp_dir().join(format!("diskdrift_qdiff_{}.db", stamp));
        let (mut store, _) = FsStore::open(&db_path).unwrap();
        let vol = store.ensure_volume("C:\\", "NTFS").unwrap();

        let s1 = store
            .commit_full_snapshot(
                vol,
                &make_scan(vec![
                    dir_entry(1, None, "C:\\"),
                    file_entry(10, 1, "big_old.iso", 2_000_000),
                    file_entry(11, 1, "huge.bin", 5_000_000),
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
                    file_entry(20, 1, "big_new.iso", 2_000_000),
                    file_entry(11, 1, "huge.bin", 10_000_000),
                ]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();

        let adj = store.diff_snapshots(vol, s1.snap_seq, s2.snap_seq, 50).unwrap();
        assert!(adj
            .iter()
            .any(|d| d.change_type == "RENAMED" && d.confidence == "HEURISTIC"));

        // Filtering with limit=1 still finds RENAMED even when SIZE_INCREASED has a larger delta.
        let filtered = store
            .query_diff_events(vol, s1.snap_seq, s2.snap_seq, None, Some("RENAMED"), "absDelta", 1, 0)
            .unwrap();
        assert_eq!(filtered.total_count, 1);
        assert_eq!(filtered.rows.len(), 1);
        assert_eq!(filtered.rows[0].new_name.as_deref(), Some("big_new.iso"));

        drop(store);
        let _ = std::fs::remove_file(&db_path);
        let _ = std::fs::remove_file(db_path.with_extension("db-wal"));
        let _ = std::fs::remove_file(db_path.with_extension("db-shm"));
    }

    #[test]
    fn partial_scan_excludes_occupied_replacements_recomputes_preserved_dirs_and_reconciles_hardlinks() {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db_path = std::env::temp_dir().join(format!("diskdrift_partial_bugs_{}.db", stamp));
        let (mut store, _) = FsStore::open(&db_path).unwrap();
        let vol = store.ensure_volume("C:\\", "NTFS").unwrap();

        // Snap 1:
        // - /failed (dir 2)
        //   - /failed/replaced.bin (fid 10, 100B)
        //   - /failed/sub_p (dir 3)
        //     - /failed/sub_p/moved.bin (fid 20, 100B)
        //   - /failed/hl_b (fid 30, 100B, hl=2)
        // - /healthy (dir 4)
        //   - /healthy/hl_a (fid 30, 100B, hl=2)
        let s1 = store
            .commit_full_snapshot(
                vol,
                &make_scan(vec![
                    dir_entry(1, None, "C:\\"),
                    dir_entry(2, Some(1), "failed"),
                    file_entry(10, 2, "replaced.bin", 100),
                    dir_entry(3, Some(2), "sub_p"),
                    file_entry(20, 3, "moved.bin", 100),
                    file_entry(30, 2, "hl_b", 100),
                    dir_entry(4, Some(1), "healthy"),
                    file_entry(30, 4, "hl_a", 100),
                ]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();
        assert_eq!(s1.total_alloc_bytes, 300);

        // Snap 2 (partial scan on /failed):
        // - /failed/replaced.bin was observed with a DIFFERENT file_id (fid 11, 200B) -> old fid 10 MUST NOT be preserved!
        // - /failed/sub_p was NOT observed (preserved), while /failed/sub_p/moved.bin MOVED OUT to /healthy/moved.bin!
        // - /healthy/hl_a was observed (with hard_link_count=2 and updated size 250B), while /failed/hl_b is preserved!
        let mut hl_a_mod = file_entry(30, 4, "hl_a", 250);
        hl_a_mod.hard_link_count = 2;
        let scan2 = ScanOutput {
            entries: vec![
                dir_entry(1, None, "C:\\"),
                dir_entry(2, Some(1), "failed"),
                file_entry(11, 2, "replaced.bin", 200),
                dir_entry(4, Some(1), "healthy"),
                file_entry(20, 4, "moved.bin", 100),
                hl_a_mod,
            ],
            errors: vec![ScanErrorRecord {
                path: "C:\\failed".to_string(),
                os_error_code: 5,
                message: "Access is denied".to_string(),
                dir_file_id: Some(FileId128 { hi: 0, lo: 2 }),
            }],
            stats: ScanStats {
                files_scanned: 3,
                dirs_scanned: 3,
                total_logical_bytes: 550,
                total_alloc_bytes: 550,
                access_denied: 1,
                ..Default::default()
            },
            cancelled: false,
        };
        let s2 = store
            .commit_full_snapshot(vol, &scan2, &DiffConfig::default(), None)
            .unwrap();
        // Surviving files: replaced.bin (200), moved.bin (100), hl_a + hl_b (fid 30, 250 once) => 550!
        assert_eq!(s2.total_alloc_bytes, 550);

        // Bug #1 check: old replaced.bin (fid 10) is NOT active!
        let active_replaced: i64 = store
            .connection()
            .query_row(
                "SELECT COUNT(*) FROM entity_versions WHERE volume_id = ?1 AND name = 'replaced.bin' AND valid_to_seq IS NULL",
                params![vol],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(active_replaced, 1);

        // Bug #2 check: preserved empty sub_p now reports 0 bytes and 0 files!
        let (sub_p_alloc, sub_p_files): (i64, i64) = store
            .connection()
            .query_row(
                "SELECT alloc_size, file_count FROM entity_versions WHERE volume_id = ?1 AND name = 'sub_p' AND valid_to_seq IS NULL",
                params![vol],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!((sub_p_alloc, sub_p_files), (0, 0));

        // Bug #3 check: BOTH hl_a and hl_b now report alloc=250 and hard_link_count=2!
        let mut stmt = store
            .connection()
            .prepare(
                "SELECT name, alloc_size, hard_link_count FROM entity_versions WHERE volume_id = ?1 AND name IN ('hl_a', 'hl_b') AND valid_to_seq IS NULL ORDER BY name",
            )
            .unwrap();
        let hl_rows: Vec<(String, i64, i64)> = stmt
            .query_map(params![vol], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(
            hl_rows,
            vec![
                ("hl_a".to_string(), 250, 2),
                ("hl_b".to_string(), 250, 2),
            ]
        );
        drop(stmt);

        drop(store);
        let _ = std::fs::remove_file(&db_path);
        let _ = std::fs::remove_file(db_path.with_extension("db-wal"));
        let _ = std::fs::remove_file(db_path.with_extension("db-shm"));
    }

    #[test]
    fn snap_id_not_reused_middle_delete_keeps_heuristic_and_unicode_search_works() {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db_path = std::env::temp_dir().join(format!("diskdrift_round2_store_{}.db", stamp));
        let (mut store, _) = FsStore::open(&db_path).unwrap();
        let vol = store.ensure_volume("C:\\", "NTFS").unwrap();

        let s1 = store
            .commit_full_snapshot(
                vol,
                &make_scan(vec![
                    dir_entry(1, None, "C:\\"),
                    file_entry(10, 1, "TÉST_old.iso", 2_000_000),
                ]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();

        // Snapshot 2 introduces an unrelated small file; Snapshot 3 renames TÉST_old.iso heuristically
        let s2 = store
            .commit_full_snapshot(
                vol,
                &make_scan(vec![
                    dir_entry(1, None, "C:\\"),
                    file_entry(10, 1, "TÉST_old.iso", 2_000_000),
                    file_entry(11, 1, "temp.txt", 500),
                ]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();

        // Bug #7: deleting the highest snapshot must NEVER allow snap_id reuse!
        store.delete_snapshot(s2.snap_id).unwrap();
        let s2b = store
            .commit_full_snapshot(
                vol,
                &make_scan(vec![
                    dir_entry(1, None, "C:\\"),
                    file_entry(10, 1, "TÉST_old.iso", 2_000_000),
                    file_entry(11, 1, "temp.txt", 500),
                ]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();
        assert!(s2b.snap_id > s2.snap_id, "snap_id must never be reused");

        let s3 = store
            .commit_full_snapshot(
                vol,
                &make_scan(vec![
                    dir_entry(1, None, "C:\\"),
                    file_entry(20, 1, "TÉST_new.iso", 2_000_000),
                ]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();

        // Bug #22: deleting middle snapshot s2b must re-run reconciliation so TÉST_old -> TÉST_new stays HEURISTIC
        store.delete_snapshot(s2b.snap_id).unwrap();
        let diff = store.diff_snapshots(vol, s1.snap_seq, s3.snap_seq, 50).unwrap();
        assert!(diff
            .iter()
            .any(|d| d.change_type == "RENAMED" && d.confidence == "HEURISTIC"));

        // Bug #24: Unicode case-insensitive search finds TÉST_new.iso when searching 'tést'
        let unicode_page = store
            .query_diff_events(vol, s1.snap_seq, s3.snap_seq, Some("tést"), None, "absDelta", 50, 0)
            .unwrap();
        assert_eq!(unicode_page.total_count, 1);
        assert_eq!(unicode_page.rows[0].new_name.as_deref(), Some("TÉST_new.iso"));

        drop(store);
        let _ = std::fs::remove_file(&db_path);
        let _ = std::fs::remove_file(db_path.with_extension("db-wal"));
        let _ = std::fs::remove_file(db_path.with_extension("db-shm"));
    }

    #[test]
    fn round3_store_hardlinks_tree_validation_diff_config_endpoints_and_unicode_fold() {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db_path = std::env::temp_dir().join(format!("diskdrift_r3_store_{}.db", stamp));
        let (mut store, _) = FsStore::open(&db_path).unwrap();
        let vol = store.ensure_volume("C:\\", "NTFS").unwrap();

        // Bug #10: disconnected cycle must be rejected
        let cyclic_err = store
            .commit_full_snapshot(
                vol,
                &make_scan(vec![
                    dir_entry(1, None, "C:\\"),
                    dir_entry(2, Some(3), "cyc_a"),
                    dir_entry(3, Some(2), "cyc_b"),
                ]),
                &DiffConfig::default(),
                None,
            )
            .unwrap_err();
        assert!(cyclic_err.to_string().contains("disconnected or cyclic"));

        // Snap 1: /locked/keep.jpg (fid 10, 10B) + /ok/other.bin (fid 11, 41B)
        let _s1 = store
            .commit_full_snapshot(
                vol,
                &make_scan(vec![
                    dir_entry(1, None, "C:\\"),
                    dir_entry(2, Some(1), "locked"),
                    file_entry(10, 2, "keep.jpg", 10),
                    dir_entry(3, Some(1), "ok"),
                    file_entry(11, 3, "other.bin", 41),
                ]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();

        // Snap 2 (/locked failed): new hardlink /ok/alias.log (fid 10, hl=2, 10B) created outside /locked.
        // Preserved keep.jpg must NOT be consumed as a rename AND must keep its 'image' category!
        let mut alias = file_entry(10, 3, "alias.log", 10);
        alias.hard_link_count = 2;
        let s2 = store
            .commit_full_snapshot(
                vol,
                &ScanOutput {
                    entries: vec![
                        dir_entry(1, None, "C:\\"),
                        dir_entry(2, Some(1), "locked"),
                        dir_entry(3, Some(1), "ok"),
                        file_entry(11, 3, "other.bin", 41),
                        alias,
                    ],
                    errors: vec![ScanErrorRecord {
                        path: "C:\\locked".to_string(),
                        os_error_code: 5,
                        message: "Access is denied".to_string(),
                        dir_file_id: Some(FileId128 { hi: 0, lo: 2 }),
                    }],
                    stats: ScanStats {
                        files_scanned: 2,
                        dirs_scanned: 3,
                        total_logical_bytes: 51,
                        total_alloc_bytes: 51,
                        access_denied: 1,
                        ..Default::default()
                    },
                    cancelled: false,
                },
                &DiffConfig::default(),
                None,
            )
            .unwrap();
        assert_eq!(s2.total_logical_bytes, 61);
        assert_eq!(s2.total_alloc_bytes, 51);
        let keep_cat: String = store
            .connection()
            .query_row(
                "SELECT ex.category FROM entity_versions ev JOIN extensions ex ON ex.ext_id = ev.ext_id
                 WHERE ev.volume_id = ?1 AND ev.name = 'keep.jpg' AND ev.valid_to_seq IS NULL",
                params![vol],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(keep_cat, "image");

        // Bug #8: order-independent hardlink MAX allocation
        let mut link1 = file_entry(20, 3, "hl1.bin", 10);
        link1.alloc_size = 10;
        let mut link2 = file_entry(20, 3, "hl2.bin", 50);
        link2.alloc_size = 50;
        let s3 = store
            .commit_full_snapshot(
                vol,
                &make_scan(vec![dir_entry(1, None, "C:\\"), dir_entry(3, Some(1), "ok"), link1, link2]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();
        assert_eq!(s3.total_alloc_bytes, 50);

        // Bug #15: nonexistent snapshot sequence rejects comparison
        assert!(store.query_diff_events(vol, 0, s3.snap_seq, None, None, "absDelta", 50, 0).is_err());

        // Bug #17 + #19: custom DiffConfig survives middle snapshot deletion, and Unicode sigma matches ΟΣ
        let custom_cfg = DiffConfig {
            heuristic_min_bytes: 100,
            ..Default::default()
        };
        let sa = store
            .commit_full_snapshot(
                vol,
                &make_scan(vec![
                    dir_entry(1, None, "C:\\"),
                    file_entry(30, 1, "ΟΣ.dat", 200),
                ]),
                &custom_cfg,
                None,
            )
            .unwrap();
        let sb = store
            .commit_full_snapshot(
                vol,
                &make_scan(vec![
                    dir_entry(1, None, "C:\\"),
                    file_entry(30, 1, "ΟΣ.dat", 200),
                    file_entry(31, 1, "small.txt", 10),
                ]),
                &custom_cfg,
                None,
            )
            .unwrap();
        let sc = store
            .commit_full_snapshot(
                vol,
                &make_scan(vec![
                    dir_entry(1, None, "C:\\"),
                    file_entry(40, 1, "ΟΣ_renamed.dat", 200),
                ]),
                &custom_cfg,
                None,
            )
            .unwrap();
        store.delete_snapshot(sb.snap_id).unwrap();
        let diff_ac = store
            .query_diff_events(vol, sa.snap_seq, sc.snap_seq, Some("σ"), None, "absDelta", 50, 0)
            .unwrap();
        assert_eq!(diff_ac.total_count, 1);
        assert_eq!(diff_ac.rows[0].change_type, "RENAMED");
        assert_eq!(diff_ac.rows[0].confidence, "HEURISTIC");

        drop(store);
        let _ = std::fs::remove_file(&db_path);
        let _ = std::fs::remove_file(db_path.with_extension("db-wal"));
        let _ = std::fs::remove_file(db_path.with_extension("db-shm"));
    }

    #[test]
    fn round4_store_integrity_search_heatmap_and_overflow_guards() {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db_path = std::env::temp_dir().join(format!("diskdrift_r4_store_{}.db", stamp));
        let (mut store, _) = FsStore::open(&db_path).unwrap();

        // Bug #3: duplicate sibling path is rejected on commit_full_snapshot
        let vol_ntfs = store.ensure_volume("C:\\", "NTFS").unwrap();
        assert!(store
            .commit_full_snapshot(
                vol_ntfs,
                &make_scan(vec![
                    dir_entry(1, None, "C:\\"),
                    file_entry(10, 1, "dup.txt", 10),
                    file_entry(11, 1, "DUP.TXT", 20),
                ]),
                &DiffConfig::default(),
                None,
            )
            .is_err());

        // Bug #14: deduped_alloc_bytes_saved equals raw_sum - max_alloc (never exceeds raw_sum - deduped)
        let mut hl_a = file_entry(20, 1, "a.bin", 3);
        hl_a.alloc_size = 3;
        let mut hl_b = file_entry(20, 1, "b.bin", 7);
        hl_b.alloc_size = 7;
        let s_hl = store
            .commit_full_snapshot(
                vol_ntfs,
                &make_scan(vec![dir_entry(1, None, "C:\\"), hl_a, hl_b]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();
        assert_eq!(s_hl.total_alloc_bytes, 7);
        assert_eq!(s_hl.deduped_alloc_bytes_saved, 3);

        // Bug #13: hardlink category attribution is deterministic regardless of observation order
        let vol_cat1 = store.ensure_volume("K:\\", "NTFS").unwrap();
        let vol_cat2 = store.ensure_volume("L:\\", "NTFS").unwrap();
        store
            .commit_full_snapshot(vol_cat1, &make_scan(vec![dir_entry(1, None, "K:\\")]), &DiffConfig::default(), None)
            .unwrap();
        store
            .commit_full_snapshot(vol_cat2, &make_scan(vec![dir_entry(1, None, "L:\\")]), &DiffConfig::default(), None)
            .unwrap();
        let mut hl_img = file_entry(30, 1, "x.jpg", 100);
        hl_img.alloc_size = 100;
        let mut hl_log = file_entry(30, 1, "y.log", 100);
        hl_log.alloc_size = 100;
        let s_cat1 = store
            .commit_full_snapshot(
                vol_cat1,
                &make_scan(vec![dir_entry(1, None, "K:\\"), hl_log.clone(), hl_img.clone()]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();
        let s_cat2 = store
            .commit_full_snapshot(
                vol_cat2,
                &make_scan(vec![dir_entry(1, None, "L:\\"), hl_img, hl_log]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();
        let cats1 = store.storage_growth_by_category(s_cat1.snap_id).unwrap();
        let cats2 = store.storage_growth_by_category(s_cat2.snap_id).unwrap();
        assert_eq!(cats1.len(), 1);
        assert_eq!(cats2.len(), 1);
        assert_eq!(cats1[0].category, cats2[0].category);
        assert_eq!(cats1[0].net_delta_alloc, 100);

        // Bug #18 + #19: ASCII query `strasse` finds `Straße.txt`, and nonexistent seq is rejected
        let s_str = store
            .commit_full_snapshot(
                vol_ntfs,
                &make_scan(vec![
                    dir_entry(1, None, "C:\\"),
                    file_entry(40, 1, "Straße.txt", 500),
                ]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();
        let hits = store
            .search_inventory(vol_ntfs, "strasse", Some(s_str.snap_seq), None, 0, 10)
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].name, "Straße.txt");
        assert!(store
            .search_inventory(vol_ntfs, "strasse", Some(9999), None, 0, 10)
            .is_err());

        // Bug #20 + #21: promoted subdir root-to-root heatmap compares old root and avoids duplicate entity_ids
        let vol_hm = store.ensure_volume("D:\\", "NTFS").unwrap();
        let hm1 = store
            .commit_full_snapshot(
                vol_hm,
                &make_scan(vec![
                    dir_entry(1, None, "D:\\"),
                    dir_entry(2, Some(1), "sub"),
                    file_entry(3, 1, "root_only.bin", 99),
                    file_entry(4, 2, "kept.bin", 42),
                ]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();
        let hm2 = store
            .commit_full_snapshot(
                vol_hm,
                &make_scan(vec![
                    dir_entry(2, None, "D:\\sub"),
                    dir_entry(50, Some(2), "nested"),
                    file_entry(4, 2, "kept.bin", 42),
                ]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();
        let (root_id, _) = store.get_volume_root_entity(vol_hm, hm2.snap_seq).unwrap().unwrap();
        let hm_nodes = store
            .heatmap_drilldown(vol_hm, root_id, hm1.snap_seq, hm2.snap_seq)
            .unwrap();
        assert!(hm_nodes
            .iter()
            .any(|n| n.name == "root_only.bin" && n.heatmap_state == "DELETED"));

        // Bug #11: non-NTFS volume disables MFT ctime reuse heuristic
        let vol_refs = store.ensure_volume("R:\\", "ReFS").unwrap();
        let mut r1 = file_entry(70, 1, "a.bin", 100);
        r1.ctime_ns = 1_000_000_000;
        let mut r2 = file_entry(70, 1, "b.bin", 200);
        r2.ctime_ns = 900_000_000_000;
        let s_r1 = store
            .commit_full_snapshot(
                vol_refs,
                &make_scan(vec![dir_entry(1, None, "R:\\"), r1]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();
        let s_r2 = store
            .commit_full_snapshot(
                vol_refs,
                &make_scan(vec![dir_entry(1, None, "R:\\"), r2]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();
        let refs_diff = store.diff_snapshots(vol_refs, s_r1.snap_seq, s_r2.snap_seq, 50).unwrap();
        let file_events: Vec<_> = refs_diff.iter().filter(|d| !d.is_dir).collect();
        assert_eq!(file_events.len(), 1);
        assert_eq!(file_events[0].change_type, "RENAMED");
        assert_eq!(file_events[0].old_name.as_deref(), Some("a.bin"));
        assert_eq!(file_events[0].new_name.as_deref(), Some("b.bin"));

        // Bug #15: saturated i64::MAX totals do not overflow timeline/category SQL aggregates
        let vol_sat = store.ensure_volume("S:\\", "NTFS").unwrap();
        store
            .commit_full_snapshot(
                vol_sat,
                &make_scan(vec![
                    dir_entry(1, None, "S:\\"),
                    file_entry(80, 1, "huge1.bin", i64::MAX),
                    file_entry(81, 1, "huge2.bin", i64::MAX),
                ]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();
        let tl = store.list_snapshot_timeline(vol_sat).unwrap();
        assert_eq!(tl.len(), 1);
        assert_eq!(tl[0].total_alloc_bytes, i64::MAX);

        // Zero-serial base volume is claimed (not duplicated) when a serialized scan arrives
        let (claimed_guid, claimed) =
            FsStore::resolve_volume_guid_in_conn(store.connection(), "C:\\", 0x1234_5678).unwrap();
        assert_eq!(claimed_guid, "vol:C:\\");
        assert_eq!(claimed, Some((vol_ntfs, 0)));
        store.backfill_volume_serial(vol_ntfs, 0x1234_5678).unwrap();
        // Subsequent lookups/resolutions match the backfilled serial cleanly, while a different
        // non-zero serial at the same mount still creates a distinct scoped volume.
        let (same_guid, same_existing) =
            FsStore::resolve_volume_guid_in_conn(store.connection(), "c:", 0x1234_5678).unwrap();
        assert_eq!(same_guid, "vol:C:\\");
        assert_eq!(same_existing, Some((vol_ntfs, 0x1234_5678)));
        let (other_guid, other_existing) =
            FsStore::resolve_volume_guid_in_conn(store.connection(), "\\\\?\\C:\\", 0xDEAD_BEEF)
                .unwrap();
        assert_eq!(other_guid, "vol:C:\\#deadbeef");
        assert!(other_existing.is_none());

        // Round 5 Bug #5: drilling into recreated directory with changed casing compares against baseline
        let vol_case = store.ensure_volume("M:\\", "NTFS").unwrap();
        let c1 = store
            .commit_full_snapshot(
                vol_case,
                &make_scan(vec![
                    dir_entry(1, None, "M:\\"),
                    dir_entry(2, Some(1), "App"),
                    file_entry(3, 2, "old_cfg.json", 50),
                ]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();
        let c2 = store
            .commit_full_snapshot(
                vol_case,
                &make_scan(vec![
                    dir_entry(1, None, "M:\\"),
                    dir_entry(20, Some(1), "app"),
                    file_entry(30, 20, "new_cfg.json", 75),
                ]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();
        let (m_root, _) = store.get_volume_root_entity(vol_case, c2.snap_seq).unwrap().unwrap();
        let top_hm = store
            .heatmap_drilldown(vol_case, m_root, c1.snap_seq, c2.snap_seq)
            .unwrap();
        let app_node = top_hm.iter().find(|n| n.name == "app").unwrap();
        let inner_hm = store
            .heatmap_drilldown(vol_case, app_node.entity_id, c1.snap_seq, c2.snap_seq)
            .unwrap();
        assert!(inner_hm
            .iter()
            .any(|n| n.name == "old_cfg.json" && n.heatmap_state == "DELETED"));
        assert!(inner_hm
            .iter()
            .any(|n| n.name == "new_cfg.json" && n.heatmap_state == "ADDED"));

        // Round 6 Bug #1: NTFS 1-to-1 slot folding allows `Straße.txt` and `strasse.txt` siblings
        // while still rejecting `Ä.txt` and `ä.txt` duplicates.
        let vol_ntfs_sib = store.ensure_volume("N:\\", "NTFS").unwrap();
        let s_sib = store
            .commit_full_snapshot(
                vol_ntfs_sib,
                &make_scan(vec![
                    dir_entry(1, None, "N:\\"),
                    file_entry(101, 1, "Straße.txt", 10),
                    file_entry(102, 1, "strasse.txt", 20),
                ]),
                &DiffConfig::default(),
                None,
            )
            .unwrap();
        assert_eq!(s_sib.total_logical_bytes, 30);
        assert!(store
            .commit_full_snapshot(
                vol_ntfs_sib,
                &make_scan(vec![
                    dir_entry(1, None, "N:\\"),
                    file_entry(103, 1, "Ä.txt", 10),
                    file_entry(104, 1, "ä.txt", 20),
                ]),
                &DiffConfig::default(),
                None,
            )
            .is_err());

        drop(store);
        let _ = std::fs::remove_file(&db_path);
        let _ = std::fs::remove_file(db_path.with_extension("db-wal"));
        let _ = std::fs::remove_file(db_path.with_extension("db-shm"));
    }
}
