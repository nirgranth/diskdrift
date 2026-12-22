use anyhow::{bail, Result};
use diskdrift_platform::FileId128;
use std::collections::HashMap;
use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeType {
    Added,
    Deleted,
    SizeIncreased,
    SizeDecreased,
    ModifiedMeta,
    Renamed,
    Moved,
    RenamedAndMoved,
}

impl ChangeType {
    pub fn as_str(&self) -> &'static str {
        match self {
            ChangeType::Added => "ADDED",
            ChangeType::Deleted => "DELETED",
            ChangeType::SizeIncreased => "SIZE_INCREASED",
            ChangeType::SizeDecreased => "SIZE_DECREASED",
            ChangeType::ModifiedMeta => "MODIFIED_META",
            ChangeType::Renamed => "RENAMED",
            ChangeType::Moved => "MOVED",
            ChangeType::RenamedAndMoved => "RENAMED_AND_MOVED",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MatchConfidence {
    Exact,
    Heuristic,
    HashVerified,
}

impl MatchConfidence {
    pub fn as_str(&self) -> &'static str {
        match self {
            MatchConfidence::Exact => "EXACT",
            MatchConfidence::Heuristic => "HEURISTIC",
            MatchConfidence::HashVerified => "HASH_VERIFIED",
        }
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(default)]
pub struct DiffConfig {
    /// Minimum file size (bytes) eligible for Tier 3 heuristic move/rename matching.
    pub heuristic_min_bytes: i64,
    /// Enable Tier 4 partial BLAKE3 hashing to disambiguate colliding Tier 3 candidates.
    pub enable_partial_blake3: bool,
    /// Sample window size (bytes) at start, middle, and end of file for partial BLAKE3.
    pub partial_hash_window_bytes: usize,
    /// Forward ctime jump threshold (ns) used to detect NTFS MFT slot reuse.
    pub mft_reuse_ctime_tolerance_ns: i64,
}

impl Default for DiffConfig {
    fn default() -> Self {
        Self {
            heuristic_min_bytes: 1_048_576, // 1 MiB
            enable_partial_blake3: false,
            partial_hash_window_bytes: 65_536, // 64 KiB
            mft_reuse_ctime_tolerance_ns: 5_000_000_000, // 5s
        }
    }
}

/// Canonical per-entity snapshot state passed into the 4-tier comparison engine.
#[derive(Debug, Clone)]
pub struct EntitySnapshotState {
    pub entity_id: i64,
    pub file_id: FileId128,
    pub parent_entity_id: Option<i64>,
    pub name: String,
    pub is_dir: bool,
    pub logical_size: i64,
    pub alloc_size: i64,
    pub mtime_ns: i64,
    pub ctime_ns: i64,
    pub attributes: u32,
    pub reparse_tag: u32,
    pub ext_id: Option<i64>,
    pub content_hash: Option<[u8; 32]>,
    /// Optional live path used ONLY when Tier 4 partial hashing is explicitly enabled.
    pub live_path: Option<PathBuf>,
}

/// Output change event ready for materialization into SQLite `change_events`.
#[derive(Debug, Clone)]
pub struct ChangeEventRecord {
    pub entity_id: i64,
    pub change_type: ChangeType,
    pub is_dir: bool,
    pub old_parent_id: Option<i64>,
    pub new_parent_id: Option<i64>,
    pub old_name: Option<String>,
    pub new_name: Option<String>,
    pub old_logical_size: i64,
    pub new_logical_size: i64,
    pub old_alloc_size: i64,
    pub new_alloc_size: i64,
    pub delta_logical: i64,
    pub delta_alloc: i64,
    pub ext_id: Option<i64>,
    pub confidence: MatchConfidence,
}

/// Computes a fast, strictly read-only partial BLAKE3 fingerprint over:
/// `file_len || first_window || middle_window || last_window`.
/// Avoids reading multi-gigabyte files in full during ambiguous move verification,
/// rejects reparse points/symlinks and cloud placeholders, and uses `read_exact`
/// plus a post-read size check so short reads or concurrent writes never corrupt hashes.
pub fn compute_partial_blake3(path: &Path, window_bytes: usize) -> Result<[u8; 32]> {
    compute_partial_blake3_inner(path, window_bytes, None)
}

/// Computes partial BLAKE3 while verifying on the open handle before and after reading
/// that `file_id`, `logical_size`, and `mtime_ns` match the enumerated snapshot entry.
pub fn compute_partial_blake3_verified(
    path: &Path,
    window_bytes: usize,
    expected_file_id: FileId128,
    expected_len: i64,
    expected_mtime_ns: i64,
) -> Result<[u8; 32]> {
    compute_partial_blake3_inner(
        path,
        window_bytes,
        Some((expected_file_id, expected_len, expected_mtime_ns)),
    )
}

fn compute_partial_blake3_inner(
    path: &Path,
    window_bytes: usize,
    expected: Option<(FileId128, i64, i64)>,
) -> Result<[u8; 32]> {
    let open_path = diskdrift_platform::to_win32_long_path(path);
    #[cfg(windows)]
    let mut file = {
        use std::os::windows::fs::{MetadataExt, OpenOptionsExt};
        const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
        const FILE_ATTRIBUTE_OFFLINE: u32 = 0x1000;
        const FILE_ATTRIBUTE_RECALL_ON_OPEN: u32 = 0x0004_0000;
        const FILE_ATTRIBUTE_RECALL_ON_DATA_ACCESS: u32 = 0x0040_0000;
        let f = OpenOptions::new()
            .read(true)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
            .open(&open_path)?;
        let meta = f.metadata()?;
        let attrs = meta.file_attributes();
        if !meta.is_file()
            || (attrs
                & (FILE_ATTRIBUTE_REPARSE_POINT
                    | FILE_ATTRIBUTE_OFFLINE
                    | FILE_ATTRIBUTE_RECALL_ON_OPEN
                    | FILE_ATTRIBUTE_RECALL_ON_DATA_ACCESS))
                != 0
        {
            bail!("Refusing to hash non-regular, reparse, or cloud-placeholder path");
        }
        f
    };
    #[cfg(not(windows))]
    let mut file = {
        if std::fs::symlink_metadata(&open_path)?.file_type().is_symlink() {
            bail!("Refusing to hash symlink path");
        }
        let f = OpenOptions::new().read(true).open(&open_path)?;
        if !f.metadata()?.is_file() {
            bail!("Refusing to hash non-regular file");
        }
        f
    };

    let pre = diskdrift_platform::query_open_file_identity(&file)?;
    if let Some((exp_fid, exp_len, exp_mtime)) = expected {
        if pre.file_id.is_some_and(|fid| fid != exp_fid) {
            bail!("File identity changed before partial BLAKE3 sampling");
        }
        if pre.len != exp_len || pre.mtime_ns != exp_mtime {
            bail!("File metadata changed before partial BLAKE3 sampling");
        }
    }

    let len = u64::try_from(pre.len).map_err(|_| anyhow::anyhow!("Negative file length"))?;
    let mut hasher = blake3::Hasher::new();
    hasher.update(&len.to_le_bytes());

    let w = window_bytes.max(4096) as u64;
    let mut buf = vec![0u8; w as usize];

    if len <= w * 3 {
        // Small enough to hash sequentially in one pass
        let mut total_read = 0u64;
        loop {
            let n = file.read(&mut buf)?;
            if n == 0 {
                break;
            }
            total_read += n as u64;
            hasher.update(&buf[..n]);
        }
        if total_read != len {
            bail!("File size changed during sequential partial BLAKE3 read");
        }
    } else {
        let win_len = w as usize;
        // Start window
        file.read_exact(&mut buf[..win_len])?;
        hasher.update(&buf[..win_len]);

        // Middle window
        let mid_offset = (len / 2).saturating_sub(w / 2);
        file.seek(SeekFrom::Start(mid_offset))?;
        file.read_exact(&mut buf[..win_len])?;
        hasher.update(&buf[..win_len]);

        // End window
        let end_offset = len.saturating_sub(w);
        file.seek(SeekFrom::Start(end_offset))?;
        file.read_exact(&mut buf[..win_len])?;
        hasher.update(&buf[..win_len]);
    }

    let post = diskdrift_platform::query_open_file_identity(&file)?;
    if post.len != pre.len
        || post.mtime_ns != pre.mtime_ns
        || (pre.file_id.is_some() && post.file_id != pre.file_id)
    {
        bail!("File changed during partial BLAKE3 sampling");
    }

    Ok(*hasher.finalize().as_bytes())
}

fn is_probable_mft_reuse(
    prev: &EntitySnapshotState,
    curr: &EntitySnapshotState,
    ctime_tol_ns: i64,
) -> bool {
    if prev.is_dir != curr.is_dir {
        return true;
    }
    if !curr.is_dir
        && ctime_tol_ns != i64::MAX
        && ctime_tol_ns >= 0
        && prev.ctime_ns > 0
        && curr.ctime_ns > prev.ctime_ns.saturating_add(ctime_tol_ns)
        && prev.name != curr.name
        && prev.logical_size != curr.logical_size
    {
        return true;
    }
    false
}

fn classify_matched_pair(
    prev: &EntitySnapshotState,
    curr: &EntitySnapshotState,
    confidence: MatchConfidence,
) -> Option<ChangeEventRecord> {
    let moved = prev.parent_entity_id != curr.parent_entity_id;
    let renamed = prev.name != curr.name;
    let (size_inc, size_dec) = if curr.alloc_size != prev.alloc_size {
        (
            curr.alloc_size > prev.alloc_size,
            curr.alloc_size < prev.alloc_size,
        )
    } else {
        (
            curr.logical_size > prev.logical_size,
            curr.logical_size < prev.logical_size,
        )
    };
    let meta_changed = prev.mtime_ns != curr.mtime_ns
        || prev.ctime_ns != curr.ctime_ns
        || prev.attributes != curr.attributes
        || prev.reparse_tag != curr.reparse_tag;

    let change_type = if moved && renamed {
        ChangeType::RenamedAndMoved
    } else if moved {
        ChangeType::Moved
    } else if renamed {
        ChangeType::Renamed
    } else if size_inc {
        ChangeType::SizeIncreased
    } else if size_dec {
        ChangeType::SizeDecreased
    } else if meta_changed {
        ChangeType::ModifiedMeta
    } else {
        return None; // Unchanged
    };

    Some(ChangeEventRecord {
        entity_id: curr.entity_id,
        change_type,
        is_dir: curr.is_dir,
        old_parent_id: prev.parent_entity_id,
        new_parent_id: curr.parent_entity_id,
        old_name: Some(prev.name.clone()),
        new_name: Some(curr.name.clone()),
        old_logical_size: prev.logical_size,
        new_logical_size: curr.logical_size,
        old_alloc_size: prev.alloc_size,
        new_alloc_size: curr.alloc_size,
        delta_logical: curr.logical_size - prev.logical_size,
        delta_alloc: curr.alloc_size - prev.alloc_size,
        ext_id: curr.ext_id.or(prev.ext_id),
        confidence,
    })
}

/// Reconciles two snapshot states using the 4-tier identity pipeline:
/// - Tier 1: Exact `FileId128` match (with NTFS MFT slot-reuse guard)
/// - Tier 2: Optional USN Journal rename pairs (passed via `usn_linked_fids`)
/// - Tier 3: Heuristic `(is_dir, logical_size, mtime_ns, ext_id)` matching for >= `heuristic_min_bytes`
/// - Tier 4: Optional partial BLAKE3 verification for ambiguous Tier 3 collisions
pub fn reconcile_snapshots(
    prev_states: &[EntitySnapshotState],
    curr_states: &[EntitySnapshotState],
    config: &DiffConfig,
) -> Vec<ChangeEventRecord> {
    let mut prev_by_fid: HashMap<FileId128, Vec<usize>> = HashMap::with_capacity(prev_states.len());
    for (i, s) in prev_states.iter().enumerate() {
        prev_by_fid.entry(s.file_id).or_default().push(i);
    }

    let mut matched_prev = vec![false; prev_states.len()];
    let mut matched_curr = vec![false; curr_states.len()];
    let mut events: Vec<ChangeEventRecord> = Vec::new();

    // Tier 1a: Exact (file_id, entity_id, parent_entity_id, name) match first
    for (c_idx, curr) in curr_states.iter().enumerate() {
        if let Some(candidates) = prev_by_fid.get(&curr.file_id) {
            if let Some(&p_idx) = candidates.iter().find(|&&p_idx| {
                !matched_prev[p_idx]
                    && prev_states[p_idx].entity_id == curr.entity_id
                    && prev_states[p_idx].parent_entity_id == curr.parent_entity_id
                    && prev_states[p_idx].name == curr.name
                    && !is_probable_mft_reuse(
                        &prev_states[p_idx],
                        curr,
                        config.mft_reuse_ctime_tolerance_ns,
                    )
            }) {
                matched_prev[p_idx] = true;
                matched_curr[c_idx] = true;
                if let Some(ev) =
                    classify_matched_pair(&prev_states[p_idx], curr, MatchConfidence::Exact)
                {
                    events.push(ev);
                }
            }
        }
    }

    // Tier 1b: Preserve deterministic entity_id alignment across same-FileId pairs
    // (so renamed/kept/deleted hard links never cross-pair).
    for (c_idx, curr) in curr_states.iter().enumerate() {
        if matched_curr[c_idx] {
            continue;
        }
        if let Some(candidates) = prev_by_fid.get(&curr.file_id) {
            if let Some(&p_idx) = candidates.iter().find(|&&p_idx| {
                !matched_prev[p_idx]
                    && prev_states[p_idx].entity_id == curr.entity_id
                    && !is_probable_mft_reuse(
                        &prev_states[p_idx],
                        curr,
                        config.mft_reuse_ctime_tolerance_ns,
                    )
            }) {
                matched_prev[p_idx] = true;
                matched_curr[c_idx] = true;
                if let Some(ev) =
                    classify_matched_pair(&prev_states[p_idx], curr, MatchConfidence::Exact)
                {
                    events.push(ev);
                }
            }
        }
    }

    // Tier 1c: Match exact (file_id, parent_entity_id, name) for remaining pairs
    for (c_idx, curr) in curr_states.iter().enumerate() {
        if matched_curr[c_idx] {
            continue;
        }
        if let Some(candidates) = prev_by_fid.get(&curr.file_id) {
            if let Some(&p_idx) = candidates.iter().find(|&&p_idx| {
                !matched_prev[p_idx]
                    && prev_states[p_idx].parent_entity_id == curr.parent_entity_id
                    && prev_states[p_idx].name == curr.name
                    && !is_probable_mft_reuse(
                        &prev_states[p_idx],
                        curr,
                        config.mft_reuse_ctime_tolerance_ns,
                    )
            }) {
                matched_prev[p_idx] = true;
                matched_curr[c_idx] = true;
                if let Some(ev) =
                    classify_matched_pair(&prev_states[p_idx], curr, MatchConfidence::Exact)
                {
                    events.push(ev);
                }
            }
        }
    }

    // Tier 1d: Remaining unmatched FileId128 matching (1-to-1) + MFT slot-reuse guard
    let mut unmatched_curr: Vec<usize> = Vec::new();
    for (c_idx, curr) in curr_states.iter().enumerate() {
        if matched_curr[c_idx] {
            continue;
        }
        if let Some(candidates) = prev_by_fid.get(&curr.file_id) {
            if let Some(&p_idx) = candidates.iter().find(|&&p_idx| {
                !matched_prev[p_idx]
                    && !is_probable_mft_reuse(
                        &prev_states[p_idx],
                        curr,
                        config.mft_reuse_ctime_tolerance_ns,
                    )
            }) {
                matched_prev[p_idx] = true;
                matched_curr[c_idx] = true;
                if let Some(ev) =
                    classify_matched_pair(&prev_states[p_idx], curr, MatchConfidence::Exact)
                {
                    events.push(ev);
                }
                continue;
            }
        }
        unmatched_curr.push(c_idx);
    }

    let mut unmatched_prev: Vec<usize> = prev_states
        .iter()
        .enumerate()
        .filter(|(i, _)| !matched_prev[*i])
        .map(|(i, _)| i)
        .collect();

    // Tier 3 & Tier 4: Bucket remaining unmatched deletions & additions for cross-volume /
    // copy-delete move/rename detection.
    type BucketKey = (bool, i64, i64, Option<i64>); // (is_dir, logical_size, mtime_ns, ext_id)
    let mut del_buckets: HashMap<BucketKey, Vec<usize>> = HashMap::new();
    let mut add_buckets: HashMap<BucketKey, Vec<usize>> = HashMap::new();

    for &p_idx in &unmatched_prev {
        let p = &prev_states[p_idx];
        if !p.is_dir && p.logical_size >= config.heuristic_min_bytes {
            del_buckets
                .entry((p.is_dir, p.logical_size, p.mtime_ns, p.ext_id))
                .or_default()
                .push(p_idx);
        }
    }
    for &c_idx in &unmatched_curr {
        let c = &curr_states[c_idx];
        if !c.is_dir && c.logical_size >= config.heuristic_min_bytes {
            add_buckets
                .entry((c.is_dir, c.logical_size, c.mtime_ns, c.ext_id))
                .or_default()
                .push(c_idx);
        }
    }

    let mut resolved_prev = vec![false; prev_states.len()];
    let mut resolved_curr = vec![false; curr_states.len()];

    for (key, del_list) in &del_buckets {
        let Some(add_list) = add_buckets.get(key) else {
            continue;
        };

        if del_list.len() == 1 && add_list.len() == 1 {
            // Tier 3 (with Tier 4 verification when hashes are available):
            // Unique heuristic bucket match, requiring an actual move or rename (never
            // swallowing an in-place replacement with a new FileId) and matching hashes.
            let p_idx = del_list[0];
            let c_idx = add_list[0];
            let is_move_or_rename = prev_states[p_idx].parent_entity_id
                != curr_states[c_idx].parent_entity_id
                || prev_states[p_idx].name != curr_states[c_idx].name;
            if !is_move_or_rename {
                continue;
            }
            let prev_hash = prev_states[p_idx].content_hash;
            let curr_hash = curr_states[c_idx].content_hash.or_else(|| {
                if config.enable_partial_blake3 {
                    let curr = &curr_states[c_idx];
                    curr.live_path.as_deref().and_then(|path| {
                        compute_partial_blake3_verified(
                            path,
                            config.partial_hash_window_bytes,
                            curr.file_id,
                            curr.logical_size,
                            curr.mtime_ns,
                        )
                        .ok()
                    })
                } else {
                    None
                }
            });
            let confidence = match (prev_hash, curr_hash) {
                (Some(ph), Some(ch)) if ph != ch => continue,
                (Some(_), Some(_)) => MatchConfidence::HashVerified,
                _ => MatchConfidence::Heuristic,
            };
            resolved_prev[p_idx] = true;
            resolved_curr[c_idx] = true;
            if let Some(ev) = classify_matched_pair(
                &prev_states[p_idx],
                &curr_states[c_idx],
                confidence,
            ) {
                events.push(ev);
            }
        } else if config.enable_partial_blake3 {
            // Tier 4: Disambiguate colliding candidates via partial BLAKE3 hash.
            // Remove same-path in-place replacement pairs first so two identical files
            // replaced at their own paths never cross-pair into reciprocal renames.
            let mut prev_hashes: HashMap<[u8; 32], Vec<usize>> = HashMap::new();
            for &p_idx in del_list {
                if let Some(h) = prev_states[p_idx].content_hash {
                    prev_hashes.entry(h).or_default().push(p_idx);
                }
            }
            let curr_hashes: Vec<Option<[u8; 32]>> = add_list
                .iter()
                .map(|&c_idx| {
                    let curr = &curr_states[c_idx];
                    curr.content_hash.or_else(|| {
                        curr.live_path.as_deref().and_then(|path| {
                            compute_partial_blake3_verified(
                                path,
                                config.partial_hash_window_bytes,
                                curr.file_id,
                                curr.logical_size,
                                curr.mtime_ns,
                            )
                            .ok()
                        })
                    })
                })
                .collect();
            let mut inplace_replaced = vec![false; add_list.len()];
            for (i, &c_idx) in add_list.iter().enumerate() {
                let curr = &curr_states[c_idx];
                if let Some(h) = curr_hashes[i] {
                    if let Some(p_candidates) = prev_hashes.get_mut(&h) {
                        if let Some(pos) = p_candidates.iter().position(|&p_idx| {
                            prev_states[p_idx].parent_entity_id == curr.parent_entity_id
                                && prev_states[p_idx].name == curr.name
                        }) {
                            p_candidates.swap_remove(pos);
                            inplace_replaced[i] = true;
                        }
                    }
                }
            }
            for (i, &c_idx) in add_list.iter().enumerate() {
                if inplace_replaced[i] {
                    continue;
                }
                let curr = &curr_states[c_idx];
                if let Some(h) = curr_hashes[i] {
                    if let Some(p_candidates) = prev_hashes.get_mut(&h) {
                        if let Some(pos) = p_candidates.iter().position(|&p_idx| {
                            prev_states[p_idx].parent_entity_id != curr.parent_entity_id
                                || prev_states[p_idx].name != curr.name
                        }) {
                            let p_idx = p_candidates.swap_remove(pos);
                            resolved_prev[p_idx] = true;
                            resolved_curr[c_idx] = true;
                            if let Some(ev) = classify_matched_pair(
                                &prev_states[p_idx],
                                curr,
                                MatchConfidence::HashVerified,
                            ) {
                                events.push(ev);
                            }
                        }
                    }
                }
            }
        }
    }

    // Remaining unmatched entries -> DELETED and ADDED
    for p_idx in unmatched_prev.drain(..) {
        if resolved_prev[p_idx] {
            continue;
        }
        let p = &prev_states[p_idx];
        events.push(ChangeEventRecord {
            entity_id: p.entity_id,
            change_type: ChangeType::Deleted,
            is_dir: p.is_dir,
            old_parent_id: p.parent_entity_id,
            new_parent_id: None,
            old_name: Some(p.name.clone()),
            new_name: None,
            old_logical_size: p.logical_size,
            new_logical_size: 0,
            old_alloc_size: p.alloc_size,
            new_alloc_size: 0,
            delta_logical: -p.logical_size,
            delta_alloc: -p.alloc_size,
            ext_id: p.ext_id,
            confidence: MatchConfidence::Exact,
        });
    }

    for c_idx in unmatched_curr.drain(..) {
        if resolved_curr[c_idx] {
            continue;
        }
        let c = &curr_states[c_idx];
        events.push(ChangeEventRecord {
            entity_id: c.entity_id,
            change_type: ChangeType::Added,
            is_dir: c.is_dir,
            old_parent_id: None,
            new_parent_id: c.parent_entity_id,
            old_name: None,
            new_name: Some(c.name.clone()),
            old_logical_size: 0,
            new_logical_size: c.logical_size,
            old_alloc_size: 0,
            new_alloc_size: c.alloc_size,
            delta_logical: c.logical_size,
            delta_alloc: c.alloc_size,
            ext_id: c.ext_id,
            confidence: MatchConfidence::Exact,
        });
    }

    events
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hl_state(entity_id: i64, fid_lo: i64, parent: i64, name: &str, size: i64) -> EntitySnapshotState {
        EntitySnapshotState {
            entity_id,
            file_id: FileId128 { hi: 0, lo: fid_lo },
            parent_entity_id: Some(parent),
            name: name.to_string(),
            is_dir: false,
            logical_size: size,
            alloc_size: size,
            mtime_ns: 1_000,
            ctime_ns: 1_000,
            attributes: 0x20,
            reparse_tag: 0,
            ext_id: Some(1),
            content_hash: None,
            live_path: None,
        }
    }

    #[test]
    fn tier1_hardlinks_do_not_double_match_or_emit_phantom_events() {
        let prev = vec![
            hl_state(10, 999, 1, "link_a.bin", 4096),
            hl_state(10, 999, 2, "link_b.bin", 4096),
        ];
        // Unchanged hard-linked pair (even in reversed order) -> 0 change events!
        let curr_same = vec![
            hl_state(10, 999, 2, "link_b.bin", 4096),
            hl_state(10, 999, 1, "link_a.bin", 4096),
        ];
        assert!(reconcile_snapshots(&prev, &curr_same, &DiffConfig::default()).is_empty());

        // Adding a third hard link should emit exactly 1 ADDED, never double-matching an existing link.
        let curr_added = vec![
            hl_state(10, 999, 1, "link_a.bin", 4096),
            hl_state(10, 999, 2, "link_b.bin", 4096),
            hl_state(10, 999, 3, "link_c.bin", 4096),
        ];
        let events = reconcile_snapshots(&prev, &curr_added, &DiffConfig::default());
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].change_type, ChangeType::Added);
        assert_eq!(events[0].new_name.as_deref(), Some("link_c.bin"));
    }

    #[test]
    fn tier1_three_hardlinks_keep_delete_rename_preserves_entity_ids() {
        // 3 distinct entity_ids sharing FileId128 = 555:
        // eid 1 kept, eid 2 deleted, eid 3 renamed.
        let prev = vec![
            hl_state(1, 555, 10, "keep.bin", 4096),
            hl_state(2, 555, 10, "del.bin", 4096),
            hl_state(3, 555, 10, "old_name.bin", 4096),
        ];
        // Put renamed entry BEFORE kept entry to ensure order doesn't scramble pairings
        let curr = vec![
            hl_state(3, 555, 10, "new_name.bin", 4096),
            hl_state(1, 555, 10, "keep.bin", 4096),
        ];
        let events = reconcile_snapshots(&prev, &curr, &DiffConfig::default());
        assert_eq!(events.len(), 2);
        let ren = events
            .iter()
            .find(|e| e.change_type == ChangeType::Renamed)
            .expect("expected RENAMED");
        let del = events
            .iter()
            .find(|e| e.change_type == ChangeType::Deleted)
            .expect("expected DELETED");
        assert_eq!(ren.entity_id, 3);
        assert_eq!(del.entity_id, 2);
        assert_ne!(ren.entity_id, del.entity_id);
    }

    #[test]
    fn tier3_one_to_one_bucket_rejects_mismatched_hashes_and_verifies_matching() {
        let mut del_a = hl_state(1, 101, 10, "old_a.bin", 2_000_000);
        del_a.content_hash = Some([0x11u8; 32]);
        let mut add_b = hl_state(2, 202, 10, "new_b.bin", 2_000_000);
        add_b.content_hash = Some([0x22u8; 32]);

        let cfg = DiffConfig {
            enable_partial_blake3: true,
            ..Default::default()
        };

        // Different hashes in a 1-to-1 heuristic bucket must NOT be conflated as a rename.
        let mismatch_events = reconcile_snapshots(&[del_a.clone()], &[add_b], &cfg);
        assert_eq!(mismatch_events.len(), 2);
        assert!(mismatch_events.iter().any(|e| e.change_type == ChangeType::Deleted));
        assert!(mismatch_events.iter().any(|e| e.change_type == ChangeType::Added));

        // Matching hashes in a 1-to-1 bucket upgrade confidence to HashVerified.
        let mut add_same = hl_state(3, 303, 10, "renamed_a.bin", 2_000_000);
        add_same.content_hash = Some([0x11u8; 32]);
        let verified_events = reconcile_snapshots(&[del_a], &[add_same], &cfg);
        assert_eq!(verified_events.len(), 1);
        assert_eq!(verified_events[0].change_type, ChangeType::Renamed);
        assert_eq!(verified_events[0].confidence, MatchConfidence::HashVerified);
    }

    #[test]
    fn tier3_does_not_swallow_inplace_replacement_with_new_file_id() {
        let old = hl_state(1, 100, 10, "same.bin", 2_000_000);
        let new = hl_state(2, 200, 10, "same.bin", 2_000_000);
        let events = reconcile_snapshots(&[old], &[new], &DiffConfig::default());
        assert_eq!(events.len(), 2);
        assert!(events.iter().any(|e| e.change_type == ChangeType::Deleted && e.entity_id == 1));
        assert!(events.iter().any(|e| e.change_type == ChangeType::Added && e.entity_id == 2));
    }

    #[test]
    fn tier4_does_not_cross_pair_identical_inplace_replacements() {
        let mut old_a = hl_state(1, 100, 10, "a.bin", 2_000_000);
        old_a.content_hash = Some([0xABu8; 32]);
        let mut old_b = hl_state(2, 101, 10, "b.bin", 2_000_000);
        old_b.content_hash = Some([0xABu8; 32]);

        let mut new_a = hl_state(3, 200, 10, "a.bin", 2_000_000);
        new_a.content_hash = Some([0xABu8; 32]);
        let mut new_b = hl_state(4, 201, 10, "b.bin", 2_000_000);
        new_b.content_hash = Some([0xABu8; 32]);

        let cfg = DiffConfig {
            enable_partial_blake3: true,
            ..Default::default()
        };
        let events = reconcile_snapshots(&[old_a, old_b], &[new_a, new_b], &cfg);
        assert_eq!(events.len(), 4);
        assert_eq!(events.iter().filter(|e| e.change_type == ChangeType::Deleted).count(), 2);
        assert_eq!(events.iter().filter(|e| e.change_type == ChangeType::Added).count(), 2);
    }

    #[test]
    fn failed_hash_verification_is_not_bypassed_by_fallback_hashing() {
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!("diskdrift_r4_hash_{}.bin", stamp));
        std::fs::write(&path, vec![0xAAu8; 4096]).unwrap();

        let prev_hash = compute_partial_blake3(&path, 65_536).unwrap();
        let mut prev = hl_state(1, 100, 10, "old.bin", 4096);
        prev.mtime_ns = 123_456_789;
        prev.content_hash = Some(prev_hash);

        // Live file on disk has same content bytes/size but a DIFFERENT FileId/mtime than recorded
        // in `curr`, so `compute_partial_blake3_verified` must reject it without falling back.
        let mut curr = hl_state(2, 200, 10, "new.bin", 4096);
        curr.file_id = FileId128 { hi: 999, lo: 999 };
        curr.mtime_ns = 123_456_789;
        curr.live_path = Some(path.clone());

        let cfg = DiffConfig {
            heuristic_min_bytes: 1,
            enable_partial_blake3: true,
            ..Default::default()
        };
        let events = reconcile_snapshots(&[prev], &[curr], &cfg);
        let _ = std::fs::remove_file(&path);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].change_type, ChangeType::Renamed);
        assert_eq!(events[0].confidence, MatchConfidence::Heuristic);
    }
}
