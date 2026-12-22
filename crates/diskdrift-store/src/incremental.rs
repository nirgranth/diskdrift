use crate::{classify_extension, unix_now, FsStore};
use anyhow::{bail, Result};
use diskdrift_diff::DiffConfig;
use diskdrift_platform::usn_incremental::{UsnJournalCursor, UsnTouchedItem};
use diskdrift_platform::FileId128;
use rusqlite::{params, OptionalExtension, TransactionBehavior};
use serde::Serialize;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

/// Returned by `commit_incremental_snapshot` when an incremental USN batch references
/// a parent directory that cannot be resolved locally, indicating the caller must roll back
/// and fall back to an authoritative full scan without advancing `next_usn`.
#[derive(Debug, thiserror::Error)]
#[error("Incremental snapshot requires full scan fallback: {0}")]
pub struct IncrementalFallbackRequired(pub String);

type ActiveEntityRow = (
    i64,
    i64,
    bool,
    Option<i64>,
    String,
    Option<i64>,
    i64,
    i64,
    i64,
    i64,
    i64,
    i64,
    bool,
    i64,
    i64,
    i64,
    i64,
);

type ActiveDirRow = (
    i64,
    Option<i64>,
    String,
    i64,
    i64,
    i64,
    i64,
    i64,
    Option<i64>,
    i64,
    i64,
    i64,
    i64,
);

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct IncrementalCommitSummary {
    pub snap_id: i64,
    pub snap_seq: i64,
    pub items_processed: usize,
    pub dirty_ancestors_updated: usize,
    pub change_events_materialized: usize,
    pub total_files: i64,
    pub total_dirs: i64,
    pub total_logical_bytes: i64,
    pub total_alloc_bytes: i64,
}

#[derive(Debug, Clone)]
pub struct LastUsnState {
    pub snap_id: i64,
    pub snap_seq: i64,
    pub cursor: Option<UsnJournalCursor>,
    pub consecutive_incrementals: usize,
}

#[derive(Default, Clone, Copy)]
struct DirDelta {
    logical: i64,
    alloc: i64,
    files: i64,
    dirs: i64,
}

impl DirDelta {
    fn add(&mut self, other: DirDelta) {
        self.logical = self.logical.saturating_add(other.logical);
        self.alloc = self.alloc.saturating_add(other.alloc);
        self.files = self.files.saturating_add(other.files);
        self.dirs = self.dirs.saturating_add(other.dirs);
    }
    fn is_zero(&self) -> bool {
        self.logical == 0 && self.alloc == 0 && self.files == 0 && self.dirs == 0
    }
}

impl FsStore {
    /// Looks up a single active directory's `(parent_file_id, name)` by its `FileId128`.
    fn lookup_active_dir_step(
        &self,
        volume_id: i64,
        fid: FileId128,
    ) -> Result<Option<(Option<FileId128>, String)>> {
        self.conn
            .query_row(
                "SELECT pe.file_id_hi, pe.file_id_lo, ev.name
                 FROM entities e
                 JOIN entity_versions ev ON ev.entity_id = e.entity_id
                 LEFT JOIN entities pe ON pe.entity_id = ev.parent_entity_id
                 WHERE e.volume_id = ?1 AND e.file_id_hi = ?2 AND e.file_id_lo = ?3
                   AND e.is_dir = 1 AND ev.valid_to_seq IS NULL
                 ORDER BY e.first_seen_seq DESC LIMIT 1",
                params![volume_id, fid.hi, fid.lo],
                |r| {
                    let phi: Option<i64> = r.get(0)?;
                    let plo: Option<i64> = r.get(1)?;
                    let parent_fid = match (phi, plo) {
                        (Some(hi), Some(lo)) => Some(FileId128 { hi, lo }),
                        _ => None,
                    };
                    let name: String = r.get(2)?;
                    Ok((parent_fid, name))
                },
            )
            .optional()
            .map_err(Into::into)
    }

    /// Reconstructs the full path of an active directory by its `FileId128` (if present in DB).
    pub fn lookup_active_dir_path(&self, volume_id: i64, fid: FileId128) -> Result<Option<String>> {
        let eid: Option<i64> = self
            .conn
            .query_row(
                "SELECT e.entity_id
                 FROM entities e
                 JOIN entity_versions ev ON ev.entity_id = e.entity_id
                 WHERE e.volume_id = ?1 AND e.file_id_hi = ?2 AND e.file_id_lo = ?3
                   AND e.is_dir = 1 AND ev.valid_to_seq IS NULL
                 ORDER BY e.first_seen_seq DESC LIMIT 1",
                params![volume_id, fid.hi, fid.lo],
                |r| r.get(0),
            )
            .optional()?;
        let Some(start_eid) = eid else {
            return Ok(None);
        };
        let mut parts: Vec<String> = Vec::new();
        let mut curr = Some(start_eid);
        let mut visited: HashSet<i64> = HashSet::new();
        while let Some(id) = curr {
            if !visited.insert(id) || visited.len() > 32_768 {
                return Ok(None);
            }
            let row: Option<(Option<i64>, String)> = self
                .conn
                .query_row(
                    "SELECT parent_entity_id, name FROM entity_versions
                     WHERE entity_id = ?1 AND valid_to_seq IS NULL LIMIT 1",
                    params![id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            let Some((parent, name)) = row else {
                break;
            };
            parts.push(name);
            curr = parent;
        }
        if parts.is_empty() {
            return Ok(None);
        }
        parts.reverse();
        let mut full = PathBuf::new();
        for p in parts {
            full.push(p);
        }
        Ok(Some(full.to_string_lossy().into_owned()))
    }

    pub fn has_active_entity_by_fid(&self, volume_id: i64, fid: FileId128) -> Result<bool> {
        let found: Option<i64> = self
            .conn
            .query_row(
                "SELECT 1
                 FROM entities e
                 JOIN entity_versions ev ON ev.entity_id = e.entity_id
                 WHERE e.volume_id = ?1 AND e.file_id_hi = ?2 AND e.file_id_lo = ?3
                   AND ev.valid_to_seq IS NULL
                 LIMIT 1",
                params![volume_id, fid.hi, fid.lo],
                |r| r.get(0),
            )
            .optional()?;
        Ok(found.is_some())
    }

    /// Filters coalesced USN items against `exclude_dirs`:
    /// - Walks parent chains checking `batch_items` FIRST (live post-move/post-rename hierarchy),
    ///   then DB (`lookup_active_dir_step`), then `os_dir_resolver` (e.g. read-only `OpenFileById`
    ///   + `GetFinalPathNameByHandleW` for excluded dirs omitted from the baseline DB).
    /// - Items inside excluded dirs that have NO active entity in SQLite are dropped.
    /// - Items that DO have an active entity in SQLite (moved from tracked dir into excluded dir)
    ///   are rewritten to `is_deleted: true` so they retire cleanly from tracked history.
    /// - Items whose parent cannot be resolved anywhere remain untouched so
    ///   `commit_incremental_snapshot` can trigger `IncrementalFallbackRequired`.
    pub fn filter_excluded_usn_items<F>(
        &self,
        volume_id: i64,
        touched: Vec<UsnTouchedItem>,
        exclude_dirs: &[String],
        mut os_dir_resolver: F,
    ) -> Result<Vec<UsnTouchedItem>>
    where
        F: FnMut(FileId128) -> Option<String>,
    {
        if exclude_dirs.is_empty() {
            return Ok(touched);
        }
        let excludes_norm: Vec<String> = exclude_dirs
            .iter()
            .map(|s| diskdrift_platform::normalize_exclude_path(s))
            .filter(|s| !s.is_empty())
            .collect();
        if excludes_norm.is_empty() {
            return Ok(touched);
        }

        // In-batch directory overrides (post-move / post-rename live parent + name).
        let mut batch_dirs: HashMap<FileId128, (Option<FileId128>, String)> = HashMap::new();
        for item in &touched {
            if item.live_stat.as_ref().is_some_and(|s| s.is_dir) {
                batch_dirs.insert(item.file_id, (item.parent_file_id, item.name.clone()));
            }
        }

        // Max path-segment count across excludes (+1 margin). Any non-excluded directory
        // deeper than this cannot have an excluded descendant.
        let path_segment_count = |p: &str| -> usize {
            diskdrift_platform::strip_extended_prefix(p)
                .split(['\\', '/'])
                .filter(|s| !s.is_empty())
                .count()
        };
        let max_exclude_depth = excludes_norm
            .iter()
            .map(|ex| path_segment_count(ex))
            .max()
            .unwrap_or(0)
            .saturating_add(1);

        #[derive(Clone, Copy, PartialEq, Eq)]
        enum DirVerdict {
            /// Directory itself or an ancestor matches `excludes_norm`.
            Excluded,
            /// Directory and ancestors are clean; full path stored in `shallow_paths`.
            CleanShallow,
            /// Directory and ancestors are clean and deeper than `max_exclude_depth`.
            CleanDeep,
            /// Dead end or cycle.
            Unresolved,
        }

        let mut dir_cache: HashMap<FileId128, DirVerdict> = HashMap::new();
        let mut shallow_paths: HashMap<FileId128, String> = HashMap::new();
        let mut db_step_cache: HashMap<FileId128, Option<(Option<FileId128>, String)>> =
            HashMap::new();
        // Lower bound on distinct ancestors strictly above a node (from capped walks).
        let mut min_ancestors_above: HashMap<FileId128, usize> = HashMap::new();

        let mut resolve_dir_verdict =
            |target_fid: FileId128| -> Result<(DirVerdict, Option<String>)> {
                if let Some(&v) = dir_cache.get(&target_fid) {
                    let p = if matches!(v, DirVerdict::CleanShallow) {
                        shallow_paths.get(&target_fid).cloned()
                    } else {
                        None
                    };
                    return Ok((v, p));
                }
                let mut curr = Some(target_fid);
                // (dir_fid, dir_name) collected bottom-up from `target_fid` toward the root.
                let mut walked: Vec<(FileId128, String)> = Vec::new();
                let mut visited: HashSet<FileId128> = HashSet::new();
                enum BaseKind {
                    Excluded,
                    Clean { depth: usize, path: Option<PathBuf> },
                    Unresolved,
                }
                let mut base_kind: Option<BaseKind> = None;
                let mut hit_depth_cap = false;

                while let Some(id) = curr {
                    if !visited.insert(id) {
                        base_kind = Some(BaseKind::Unresolved);
                        break;
                    }
                    if visited.len() > 32_768 {
                        hit_depth_cap = true;
                        break;
                    }
                    if let Some(&rem) = min_ancestors_above.get(&id) {
                        if walked.len().saturating_add(1).saturating_add(rem) > 32_768 {
                            hit_depth_cap = true;
                            break;
                        }
                    }
                    if let Some(&verdict) = dir_cache.get(&id) {
                        base_kind = Some(match verdict {
                            DirVerdict::Excluded => BaseKind::Excluded,
                            DirVerdict::CleanShallow => {
                                let p = shallow_paths.get(&id).map(PathBuf::from);
                                let d = p
                                    .as_ref()
                                    .map(|pb| path_segment_count(&pb.to_string_lossy()))
                                    .unwrap_or(max_exclude_depth);
                                BaseKind::Clean { depth: d, path: p }
                            }
                            DirVerdict::CleanDeep => BaseKind::Clean {
                                depth: max_exclude_depth,
                                path: None,
                            },
                            DirVerdict::Unresolved => BaseKind::Unresolved,
                        });
                        break;
                    }
                    // Check live in-batch hierarchy FIRST (before pre-batch DB paths).
                    if let Some((next_pfid, dname)) = batch_dirs.get(&id) {
                        walked.push((id, dname.clone()));
                        curr = *next_pfid;
                        continue;
                    }
                    // Step ONE DB level at a time (cached per fid) so `batch_dirs` overrides any moved ancestor!
                    let db_step = if let Some(cached) = db_step_cache.get(&id) {
                        cached.clone()
                    } else {
                        let fetched = self.lookup_active_dir_step(volume_id, id)?;
                        db_step_cache.insert(id, fetched.clone());
                        fetched
                    };
                    if let Some((parent_fid, dname)) = db_step {
                        walked.push((id, dname));
                        if let Some(next_fid) = parent_fid {
                            curr = Some(next_fid);
                            continue;
                        }
                        // Reached the volume root inside DB.
                        base_kind = Some(BaseKind::Clean {
                            depth: 0,
                            path: Some(PathBuf::new()),
                        });
                        break;
                    }
                    // Fallback for directories omitted from baseline DB (e.g. db_dir / local_data_dir).
                    if let Some(base) = os_dir_resolver(id) {
                        if diskdrift_platform::is_path_excluded_normalized(&base, &excludes_norm) {
                            dir_cache.insert(id, DirVerdict::Excluded);
                            base_kind = Some(BaseKind::Excluded);
                        } else {
                            let d = path_segment_count(&base);
                            if d < max_exclude_depth {
                                shallow_paths.insert(id, base.clone());
                                dir_cache.insert(id, DirVerdict::CleanShallow);
                                base_kind = Some(BaseKind::Clean {
                                    depth: d,
                                    path: Some(PathBuf::from(base)),
                                });
                            } else {
                                dir_cache.insert(id, DirVerdict::CleanDeep);
                                base_kind = Some(BaseKind::Clean {
                                    depth: d,
                                    path: None,
                                });
                            }
                        }
                        break;
                    }
                    dir_cache.insert(id, DirVerdict::Unresolved);
                    base_kind = Some(BaseKind::Unresolved);
                    break;
                }

                if hit_depth_cap {
                    let len = walked.len();
                    let tail_rem = curr
                        .and_then(|id| min_ancestors_above.get(&id).copied())
                        .map(|r| r.saturating_add(1))
                        .unwrap_or(1);
                    for (i, (wid, _)) in walked.into_iter().enumerate() {
                        let rem = (len - 1 - i).saturating_add(tail_rem);
                        min_ancestors_above
                            .entry(wid)
                            .and_modify(|v| *v = (*v).max(rem))
                            .or_insert(rem);
                    }
                    // Do not poison `dir_cache` for intermediate shallow ancestors.
                    return Ok((DirVerdict::Unresolved, None));
                }

                let final_verdict = match base_kind.unwrap_or(BaseKind::Unresolved) {
                    BaseKind::Excluded => {
                        for (wid, _) in walked {
                            dir_cache.insert(wid, DirVerdict::Excluded);
                        }
                        dir_cache
                            .get(&target_fid)
                            .copied()
                            .unwrap_or(DirVerdict::Excluded)
                    }
                    BaseKind::Clean {
                        mut depth,
                        mut path,
                    } => {
                        let mut excluded = false;
                        for (wid, wname) in walked.into_iter().rev() {
                            if excluded {
                                dir_cache.insert(wid, DirVerdict::Excluded);
                                continue;
                            }
                            depth = depth.saturating_add(1);
                            if let Some(ref mut p) = path {
                                p.push(&wname);
                                let ps = p.to_string_lossy();
                                if diskdrift_platform::is_path_excluded_normalized(
                                    &ps,
                                    &excludes_norm,
                                ) {
                                    excluded = true;
                                    path = None;
                                    dir_cache.insert(wid, DirVerdict::Excluded);
                                } else if depth < max_exclude_depth {
                                    shallow_paths.insert(wid, ps.into_owned());
                                    dir_cache.insert(wid, DirVerdict::CleanShallow);
                                } else {
                                    path = None;
                                    dir_cache.insert(wid, DirVerdict::CleanDeep);
                                }
                            } else {
                                dir_cache.insert(wid, DirVerdict::CleanDeep);
                            }
                        }
                        dir_cache
                            .get(&target_fid)
                            .copied()
                            .unwrap_or(DirVerdict::CleanDeep)
                    }
                    BaseKind::Unresolved => {
                        for (wid, _) in walked {
                            dir_cache.insert(wid, DirVerdict::Unresolved);
                        }
                        dir_cache.insert(target_fid, DirVerdict::Unresolved);
                        DirVerdict::Unresolved
                    }
                };
                let p = if matches!(final_verdict, DirVerdict::CleanShallow) {
                    shallow_paths.get(&target_fid).cloned()
                } else {
                    None
                };
                Ok((final_verdict, p))
            };

        let path_encloses_any_exclude = |dir_path: &str| -> bool {
            let norm = diskdrift_platform::normalize_match_path(dir_path);
            let sep = if cfg!(windows) { '\\' } else { '/' };
            let trimmed = norm.trim_end_matches(sep);
            let prefix = format!("{}{}", trimmed, sep);
            excludes_norm
                .iter()
                .any(|ex| ex == norm.as_str() || ex.starts_with(&prefix))
        };

        let mut out = Vec::with_capacity(touched.len());
        for item in touched {
            let is_dir_rename = item.was_renamed
                && item.live_stat.as_ref().is_some_and(|s| s.is_dir)
                && !item.is_deleted;
            if is_dir_rename
                && !excludes_norm.is_empty()
                && self.has_active_entity_by_fid(volume_id, item.file_id)?
            {
                let (live_verdict, live_path_opt) = resolve_dir_verdict(item.file_id)?;
                if let (DirVerdict::CleanShallow, Some(ref live_path)) =
                    (live_verdict, live_path_opt)
                {
                    if path_encloses_any_exclude(live_path) {
                        return Err(IncrementalFallbackRequired(format!(
                            "directory '{}' moved/renamed over an exclusion boundary",
                            item.name
                        ))
                        .into());
                    }
                }
                // Also check the old DB path of the tracked directory in case it moved OUT
                // of a path that previously contained an excluded subdirectory.
                if let Some(old_path) = self.lookup_active_dir_path(volume_id, item.file_id)? {
                    if path_encloses_any_exclude(&old_path) {
                        return Err(IncrementalFallbackRequired(format!(
                            "directory '{}' moved/renamed out of an exclusion boundary",
                            item.name
                        ))
                        .into());
                    }
                }
            }
            let Some(pfid) = item.parent_file_id else {
                out.push(item);
                continue;
            };
            let is_excluded = match resolve_dir_verdict(pfid)? {
                (DirVerdict::Excluded, _) => Some(true),
                (DirVerdict::CleanDeep, _) => Some(false),
                (DirVerdict::Unresolved, _) => None,
                (DirVerdict::CleanShallow, Some(parent_path)) => {
                    let mut full = PathBuf::from(parent_path);
                    full.push(&item.name);
                    Some(diskdrift_platform::is_path_excluded_normalized(
                        &full.to_string_lossy(),
                        &excludes_norm,
                    ))
                }
                (DirVerdict::CleanShallow, None) => None,
            };
            let Some(is_excluded) = is_excluded else {
                // Keep unresolved items so commit_incremental_snapshot triggers fallback.
                out.push(item);
                continue;
            };
            if is_excluded {
                if self.has_active_entity_by_fid(volume_id, item.file_id)? {
                    if item
                        .live_stat
                        .as_ref()
                        .is_some_and(|s| !s.is_dir && s.hard_link_count > 1)
                    {
                        // A hard link was created inside an excluded dir for an existing tracked
                        // file; keep the item intact so incremental commit triggers fallback rather
                        // than deleting the surviving tracked link.
                        out.push(item);
                    } else {
                        // Previously tracked item moved into (or deleted inside) an excluded dir:
                        // retire cleanly as DELETED so no ghost active row remains.
                        out.push(UsnTouchedItem {
                            file_id: item.file_id,
                            parent_file_id: item.parent_file_id,
                            name: item.name,
                            is_deleted: true,
                            was_renamed: false,
                            live_stat: None,
                        });
                    }
                }
                continue;
            }
            out.push(item);
        }
        Ok(out)
    }

    /// Returns the latest completed snapshot's USN cursor and count of consecutive
    /// incremental scans since the last authoritative Full Scan.
    pub fn get_last_usn_state(&self, volume_id: i64) -> Result<Option<LastUsnState>> {
        let row: Option<(i64, i64, Option<i64>, Option<i64>)> = self
            .conn
            .query_row(
                "SELECT snap_id, snap_seq, usn_journal_id, next_usn
                 FROM snapshots
                 WHERE volume_id = ?1 AND status = 'COMPLETED'
                 ORDER BY snap_seq DESC LIMIT 1",
                params![volume_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()?;

        let Some((snap_id, snap_seq, jid, nusn)) = row else {
            return Ok(None);
        };

        let last_full_seq: i64 = self.conn.query_row(
            "SELECT COALESCE(MAX(snap_seq), 0) FROM snapshots
             WHERE volume_id = ?1 AND status = 'COMPLETED' AND scan_mode = 'FULL'",
            params![volume_id],
            |r| r.get(0),
        )?;
        let consecutive_incrementals = (snap_seq - last_full_seq).max(0) as usize;

        let cursor = match (jid, nusn) {
            (Some(id), Some(usn)) => Some(UsnJournalCursor {
                journal_id: id as u64,
                next_usn: usn,
            }),
            _ => None,
        };

        Ok(Some(LastUsnState {
            snap_id,
            snap_seq,
            cursor,
            consecutive_incrementals,
        }))
    }

    /// Applies coalesced USN Journal changes incrementally inside a single atomic SQLite
    /// transaction, updating ONLY touched entities and their dirty ancestor directory chains.
    pub fn commit_incremental_snapshot(
        &mut self,
        volume_id: i64,
        new_cursor: UsnJournalCursor,
        touched: &[UsnTouchedItem],
    ) -> Result<IncrementalCommitSummary> {
        self.commit_incremental_snapshot_checked(volume_id, None, new_cursor, touched)
    }

    /// Variant of `commit_incremental_snapshot` that validates inside the immediate write
    /// transaction that `expected_prev` is still the latest completed baseline snapshot and cursor.
    pub fn commit_incremental_snapshot_checked(
        &mut self,
        volume_id: i64,
        expected_prev: Option<(i64, UsnJournalCursor)>,
        new_cursor: UsnJournalCursor,
        touched: &[UsnTouchedItem],
    ) -> Result<IncrementalCommitSummary> {
        let now = unix_now();
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        let prev = tx
            .query_row(
                "SELECT snap_id, snap_seq, total_files, total_dirs, total_logical_bytes, total_alloc_bytes,
                        usn_journal_id, next_usn
                 FROM snapshots
                 WHERE volume_id = ?1 AND status = 'COMPLETED'
                 ORDER BY snap_seq DESC LIMIT 1",
                params![volume_id],
                |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, i64>(2)?,
                        r.get::<_, i64>(3)?,
                        r.get::<_, i64>(4)?,
                        r.get::<_, i64>(5)?,
                        r.get::<_, Option<i64>>(6)?,
                        r.get::<_, Option<i64>>(7)?,
                    ))
                },
            )
            .optional()?;

        let Some((
            prev_snap_id,
            _prev_seq,
            prev_files,
            prev_dirs,
            prev_logical,
            prev_alloc,
            prev_jid,
            prev_usn,
        )) = prev
        else {
            bail!("Cannot commit incremental snapshot without a completed baseline snapshot.");
        };
        let vol_fs_type: String = tx
            .query_row(
                "SELECT fs_type FROM volumes WHERE volume_id = ?1",
                params![volume_id],
                |r| r.get(0),
            )
            .optional()?
            .unwrap_or_else(|| diskdrift_platform::UNKNOWN_FS_TYPE.to_string());
        let allow_mft_ctime_reuse = vol_fs_type.eq_ignore_ascii_case("NTFS");

        if let Some((exp_snap_id, exp_cursor)) = expected_prev {
            if prev_snap_id != exp_snap_id
                || prev_jid != Some(exp_cursor.journal_id as i64)
                || prev_usn != Some(exp_cursor.next_usn)
            {
                return Err(IncrementalFallbackRequired(
                    "baseline snapshot or USN cursor changed concurrently before commit".into(),
                )
                .into());
            }
        }

        let next_seq: i64 = tx.query_row(
            "SELECT COALESCE(MAX(snap_seq), 0) + 1 FROM snapshots WHERE volume_id = ?1",
            params![volume_id],
            |r| r.get(0),
        )?;

        let inc_diff_cfg = DiffConfig {
            heuristic_min_bytes: i64::MAX,
            enable_partial_blake3: false,
            mft_reuse_ctime_tolerance_ns: if allow_mft_ctime_reuse {
                DiffConfig::default().mft_reuse_ctime_tolerance_ns
            } else {
                i64::MAX
            },
            ..Default::default()
        };
        let inc_diff_cfg_json = serde_json::to_string(&inc_diff_cfg).ok();

        let snap_id = crate::allocate_next_snap_id(&tx)?;
        tx.execute(
            "INSERT INTO snapshots
             (snap_id, volume_id, snap_seq, parent_snap_id, scan_mode, status, started_at,
              total_files, total_dirs, total_logical_bytes, total_alloc_bytes,
              usn_journal_id, next_usn, diff_config_json)
             VALUES (?1, ?2, ?3, ?4, 'INCREMENTAL_USN', 'RECONCILING', ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
            params![
                snap_id,
                volume_id,
                next_seq,
                prev_snap_id,
                now,
                prev_files,
                prev_dirs,
                prev_logical,
                prev_alloc,
                new_cursor.journal_id as i64,
                new_cursor.next_usn,
                inc_diff_cfg_json
            ],
        )?;

        let mut dir_deltas: HashMap<i64, DirDelta> = HashMap::new();
        let mut net_total = DirDelta::default();
        let mut events_written = 0usize;

        // Helper closure to resolve a FileId128 to an existing non-reparse active directory entity_id.
        let lookup_entity_by_fid = |tx: &rusqlite::Transaction, fid: FileId128| -> Result<Option<i64>> {
            let row: Option<(i64, i64)> = tx
                .query_row(
                    "SELECT e.entity_id, ev.reparse_tag
                     FROM entities e
                     JOIN entity_versions ev ON ev.entity_id = e.entity_id
                     WHERE e.volume_id = ?1 AND e.file_id_hi = ?2 AND e.file_id_lo = ?3
                       AND e.is_dir = 1 AND ev.valid_to_seq IS NULL
                     ORDER BY e.first_seen_seq DESC LIMIT 1",
                    params![volume_id, fid.hi, fid.lo],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            match row {
                Some((_, reparse_tag)) if reparse_tag != 0 => Err(IncrementalFallbackRequired(
                    "cannot admit incremental change under a skipped reparse-point directory".into(),
                )
                .into()),
                Some((eid, _)) => Ok(Some(eid)),
                None => Ok(None),
            }
        };

        let query_existing_matching = |tx: &rusqlite::Transaction,
                                       fid: FileId128,
                                       parent_eid: Option<i64>,
                                       name: &str|
         -> Result<Option<ActiveEntityRow>> {
            let mut stmt = tx.prepare_cached(
                "SELECT e.entity_id, ev.version_id, e.is_dir, ev.parent_entity_id, ev.name,
                        ev.ext_id, ev.logical_size, ev.alloc_size, ev.file_count, ev.dir_count,
                        ev.mtime_ns, ev.attributes, ev.is_partial, ev.hard_link_count,
                        COALESCE(ev.ctime_ns, 0), ev.valid_from_seq, ev.reparse_tag
                 FROM entities e
                 JOIN entity_versions ev ON ev.entity_id = e.entity_id
                 WHERE e.volume_id = ?1 AND e.file_id_hi = ?2 AND e.file_id_lo = ?3
                   AND ev.valid_to_seq IS NULL",
            )?;
            let mut rows = Vec::new();
            let mapped = stmt.query_map(params![volume_id, fid.hi, fid.lo], |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get::<_, i64>(2)? != 0,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                    r.get(6)?,
                    r.get(7)?,
                    r.get(8)?,
                    r.get(9)?,
                    r.get(10)?,
                    r.get(11)?,
                    r.get::<_, i64>(12)? != 0,
                    r.get(13)?,
                    r.get(14)?,
                    r.get(15)?,
                    r.get(16)?,
                ))
            })?;
            for r in mapped {
                rows.push(r?);
            }
            if rows.is_empty() {
                return Ok(None);
            }
            if let Some(pos) = rows
                .iter()
                .position(|r| r.3 == parent_eid && r.4 == name)
            {
                return Ok(Some(rows.swap_remove(pos)));
            }
            if rows.len() == 1 {
                return Ok(Some(rows.pop().unwrap()));
            }
            Err(IncrementalFallbackRequired(format!(
                "ambiguous hard-linked entity for '{}'",
                name
            ))
            .into())
        };

        // Partition batch: non-deleted dirs (topologically parent-first), non-deleted files, deletions.
        // Deduplicate exact-key live items `(file_id, parent_file_id, name)` keeping the last entry
        // so duplicate records for the same path never emit duplicate versions/events.
        let mut pending_dirs: Vec<&UsnTouchedItem> = Vec::new();
        let mut pending_files: Vec<&UsnTouchedItem> = Vec::new();
        let mut deleted_items: Vec<&UsnTouchedItem> = Vec::new();
        let mut live_dir_idx: HashMap<(FileId128, Option<FileId128>, &str), usize> = HashMap::new();
        let mut live_file_idx: HashMap<(FileId128, Option<FileId128>, &str), usize> = HashMap::new();

        for item in touched {
            if item.is_deleted {
                deleted_items.push(item);
            } else if let Some(stat) = &item.live_stat {
                let key = (item.file_id, item.parent_file_id, stat.name.as_str());
                if stat.is_dir {
                    if let Some(&idx) = live_dir_idx.get(&key) {
                        pending_dirs[idx] = item;
                    } else {
                        live_dir_idx.insert(key, pending_dirs.len());
                        pending_dirs.push(item);
                    }
                } else if let Some(&idx) = live_file_idx.get(&key) {
                    pending_files[idx] = item;
                } else {
                    live_file_idx.insert(key, pending_files.len());
                    pending_files.push(item);
                }
            } else {
                return Err(IncrementalFallbackRequired(format!(
                    "incremental item '{}' is not deleted yet lacks live stat metadata",
                    item.name
                ))
                .into());
            }
        }

        // Topologically sort non-deleted directories so parents are inserted before children.
        let mut ordered_live: Vec<&UsnTouchedItem> =
            Vec::with_capacity(pending_dirs.len() + pending_files.len());
        let mut known_dir_fids: HashSet<FileId128> = HashSet::new();
        while !pending_dirs.is_empty() {
            let mut next_pending: Vec<&UsnTouchedItem> = Vec::new();
            let mut made_progress = false;
            for item in pending_dirs {
                let parent_ready = match item.parent_file_id {
                    None => true,
                    Some(pfid) => {
                        lookup_entity_by_fid(&tx, pfid)?.is_some()
                            || known_dir_fids.contains(&pfid)
                    }
                };
                if parent_ready {
                    // Do not expose reparse-point directories as traversable incremental parents.
                    if item.live_stat.as_ref().is_some_and(|s| s.reparse_tag == 0) {
                        known_dir_fids.insert(item.file_id);
                    }
                    ordered_live.push(item);
                    made_progress = true;
                } else {
                    next_pending.push(item);
                }
            }
            if !made_progress {
                let unresolved = next_pending
                    .iter()
                    .map(|i| i.name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ");
                return Err(IncrementalFallbackRequired(format!(
                    "unresolved parent directory for nested dir(s): {}",
                    unresolved
                ))
                .into());
            }
            pending_dirs = next_pending;
        }

        for item in pending_files {
            ordered_live.push(item);
        }

        // Apply non-deleted dirs (parent-first) then non-deleted files.
        let mut moved_dir_eids: Vec<i64> = Vec::new();
        let mut touched_slots: HashSet<(Option<i64>, String)> = HashSet::new();
        for item in ordered_live {
            let Some(stat) = &item.live_stat else {
                continue;
            };
            let new_parent_eid = match item.parent_file_id {
                Some(pfid) => match lookup_entity_by_fid(&tx, pfid)? {
                    Some(pid) => Some(pid),
                    None => {
                        return Err(IncrementalFallbackRequired(format!(
                            "unresolved parent directory for '{}'",
                            stat.name
                        ))
                        .into());
                    }
                },
                None => {
                    if !stat.is_dir {
                        return Err(IncrementalFallbackRequired(format!(
                            "rootless non-directory incremental item '{}'",
                            stat.name
                        ))
                        .into());
                    }
                    None
                }
            };
            let existing = query_existing_matching(&tx, item.file_id, new_parent_eid, &stat.name)?;
            if new_parent_eid.is_none() {
                let existing_root: Option<i64> = tx
                    .query_row(
                        "SELECT ev.entity_id FROM entity_versions ev
                         JOIN entities e ON e.entity_id = ev.entity_id
                         WHERE ev.volume_id = ?1 AND ev.parent_entity_id IS NULL AND e.is_dir = 1
                           AND ev.valid_to_seq IS NULL
                         LIMIT 1",
                        params![volume_id],
                        |r| r.get(0),
                    )
                    .optional()?;
                let matches_root = matches!(
                    (&existing, existing_root),
                    (Some(row), Some(r_eid)) if row.0 == r_eid && row.3.is_none()
                );
                if !matches_root {
                    return Err(IncrementalFallbackRequired(format!(
                        "incremental batch cannot introduce or replace root directory '{}'",
                        stat.name
                    ))
                    .into());
                }
            }

            let ext_id: Option<i64> = if stat.is_dir {
                None
            } else {
                let (ext, cat) = classify_extension(&stat.name);
                tx.execute(
                    "INSERT OR IGNORE INTO extensions (ext, category) VALUES (?1, ?2)",
                    params![ext, cat],
                )?;
                tx.query_row("SELECT ext_id FROM extensions WHERE ext = ?1", params![ext], |r| r.get(0)).ok()
            };

            match existing {
                None => {
                    if stat.is_dir && item.was_renamed {
                        return Err(IncrementalFallbackRequired(format!(
                            "unrecognized directory '{}' arrived via move/rename (may contain untracked subtree)",
                            stat.name
                        ))
                        .into());
                    }
                    if !stat.is_dir && stat.hard_link_count > 1 {
                        return Err(IncrementalFallbackRequired(format!(
                            "newly added hard-linked file '{}' (count {})",
                            stat.name, stat.hard_link_count
                        ))
                        .into());
                    }
                    // Newly added entity
                    touched_slots.insert((new_parent_eid, stat.name.clone()));
                    tx.execute(
                        "INSERT INTO entities (volume_id, file_id_hi, file_id_lo, is_dir, first_seen_seq)
                         VALUES (?1, ?2, ?3, ?4, ?5)",
                        params![volume_id, stat.file_id.hi, stat.file_id.lo, if stat.is_dir { 1 } else { 0 }, next_seq],
                    )?;
                    let eid = tx.last_insert_rowid();
                    tx.execute(
                        "INSERT INTO entity_versions
                         (entity_id, volume_id, parent_entity_id, name, ext_id, logical_size, alloc_size,
                          file_count, dir_count, mtime_ns, ctime_ns, attributes, reparse_tag,
                          hard_link_count, is_partial, valid_from_seq, valid_to_seq)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 0, 0, ?8, ?9, ?10, ?11, ?12, 0, ?13, NULL)",
                        params![
                            eid, volume_id, new_parent_eid, stat.name, ext_id,
                            stat.logical_size, stat.alloc_size, stat.mtime_ns, stat.ctime_ns,
                            stat.attributes as i64, stat.reparse_tag as i64,
                            stat.hard_link_count as i64, next_seq
                        ],
                    )?;
                    tx.execute(
                        "INSERT INTO change_events
                         (snap_id, prev_snap_id, entity_id, change_type, is_dir,
                          old_parent_id, new_parent_id, old_name, new_name,
                          old_logical_size, new_logical_size, old_alloc_size, new_alloc_size,
                          delta_logical, delta_alloc, ext_id, confidence)
                         VALUES (?1, ?2, ?3, 'ADDED', ?4, NULL, ?5, NULL, ?6, 0, ?7, 0, ?8, ?7, ?8, ?9, 'EXACT')",
                        params![
                            snap_id, prev_snap_id, eid, if stat.is_dir { 1 } else { 0 },
                            new_parent_eid, stat.name, stat.logical_size, stat.alloc_size, ext_id
                        ],
                    )?;
                    events_written += 1;

                    let d = DirDelta {
                        logical: stat.logical_size,
                        alloc: stat.alloc_size,
                        files: if stat.is_dir { 0 } else { 1 },
                        dirs: if stat.is_dir { 1 } else { 0 },
                    };
                    if let Some(pid) = new_parent_eid {
                        dir_deltas.entry(pid).or_default().add(d);
                    }
                    net_total.add(d);
                }
                Some((eid, ver_id, is_dir, old_parent, old_name, _old_ext, old_l, old_a, old_fc, old_dc, old_mt, old_at, old_partial, old_hl, old_ct, old_valid_from_seq, old_rtag)) => {
                    if is_dir != stat.is_dir {
                        return Err(IncrementalFallbackRequired(format!(
                            "entity kind flipped (is_dir {}->{}) for '{}' (MFT slot reuse)",
                            is_dir, stat.is_dir, stat.name
                        ))
                        .into());
                    }
                    if is_dir && old_rtag != stat.reparse_tag as i64 {
                        return Err(IncrementalFallbackRequired(format!(
                            "directory '{}' changed reparse tag ({} -> {})",
                            stat.name, old_rtag, stat.reparse_tag
                        ))
                        .into());
                    }
                    let ctime_tol_ns = DiffConfig::default().mft_reuse_ctime_tolerance_ns;
                    if allow_mft_ctime_reuse
                        && !stat.is_dir
                        && old_ct > 0
                        && stat.ctime_ns > old_ct.saturating_add(ctime_tol_ns)
                        && old_name != stat.name
                        && old_l != stat.logical_size
                    {
                        return Err(IncrementalFallbackRequired(format!(
                            "probable MFT slot reuse detected for '{}'",
                            stat.name
                        ))
                        .into());
                    }
                    if !is_dir && (stat.hard_link_count > 1 || old_hl > 1) {
                        return Err(IncrementalFallbackRequired(format!(
                            "hard-linked file '{}' modified (count {}->{})",
                            stat.name, old_hl, stat.hard_link_count
                        ))
                        .into());
                    }
                    let new_l = if is_dir { old_l } else { stat.logical_size };
                    let new_a = if is_dir { old_a } else { stat.alloc_size };
                    let moved = old_parent != new_parent_eid;
                    if moved && is_dir && old_partial {
                        return Err(IncrementalFallbackRequired(format!(
                            "partial directory '{}' moved (ancestor completeness must be recomputed)",
                            stat.name
                        ))
                        .into());
                    }
                    let renamed = old_name != stat.name;
                    let size_changed = new_l != old_l || new_a != old_a;
                    let meta_changed = old_mt != stat.mtime_ns
                        || old_ct != stat.ctime_ns
                        || old_at != stat.attributes as i64
                        || old_rtag != stat.reparse_tag as i64;

                    if !moved && !renamed && !size_changed && !meta_changed {
                        continue;
                    }
                    // Never close a version opened in this same snapshot (would invert SCD2 range).
                    if old_valid_from_seq >= next_seq {
                        return Err(IncrementalFallbackRequired(format!(
                            "duplicate mutation for entity '{}' (entity_id {}) within snapshot seq {}",
                            stat.name, eid, next_seq
                        ))
                        .into());
                    }

                    if moved || renamed {
                        touched_slots.insert((new_parent_eid, stat.name.clone()));
                    }
                    let ctype = if moved && renamed {
                        "RENAMED_AND_MOVED"
                    } else if moved {
                        "MOVED"
                    } else if renamed {
                        "RENAMED"
                    } else if new_a > old_a {
                        "SIZE_INCREASED"
                    } else if new_a < old_a {
                        "SIZE_DECREASED"
                    } else if new_l > old_l {
                        "SIZE_INCREASED"
                    } else if new_l < old_l {
                        "SIZE_DECREASED"
                    } else {
                        "MODIFIED_META"
                    };

                    tx.execute(
                        "UPDATE entity_versions SET valid_to_seq = ?1 WHERE version_id = ?2",
                        params![next_seq - 1, ver_id],
                    )?;
                    tx.execute(
                        "INSERT INTO entity_versions
                         (entity_id, volume_id, parent_entity_id, name, ext_id, logical_size, alloc_size,
                          file_count, dir_count, mtime_ns, ctime_ns, attributes, reparse_tag,
                          hard_link_count, is_partial, valid_from_seq, valid_to_seq)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, NULL)",
                        params![
                            eid, volume_id, new_parent_eid, stat.name, ext_id,
                            new_l, new_a, old_fc, old_dc, stat.mtime_ns, stat.ctime_ns,
                            stat.attributes as i64, stat.reparse_tag as i64,
                            stat.hard_link_count as i64, if old_partial { 1 } else { 0 }, next_seq
                        ],
                    )?;
                    tx.execute(
                        "INSERT INTO change_events
                         (snap_id, prev_snap_id, entity_id, change_type, is_dir,
                          old_parent_id, new_parent_id, old_name, new_name,
                          old_logical_size, new_logical_size, old_alloc_size, new_alloc_size,
                          delta_logical, delta_alloc, ext_id, confidence)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, 'EXACT')",
                        params![
                            snap_id, prev_snap_id, eid, ctype, if is_dir { 1 } else { 0 },
                            old_parent, new_parent_eid, old_name, stat.name,
                            old_l, new_l, old_a, new_a, new_l - old_l, new_a - old_a, ext_id
                        ],
                    )?;
                    events_written += 1;

                    if moved {
                        if is_dir {
                            moved_dir_eids.push(eid);
                        }
                        let sub = DirDelta {
                            logical: -old_l,
                            alloc: -old_a,
                            files: if is_dir { -old_fc } else { -1 },
                            dirs: if is_dir { -(1 + old_dc) } else { 0 },
                        };
                        let add = DirDelta {
                            logical: new_l,
                            alloc: new_a,
                            files: if is_dir { old_fc } else { 1 },
                            dirs: if is_dir { 1 + old_dc } else { 0 },
                        };
                        if let Some(op) = old_parent {
                            dir_deltas.entry(op).or_default().add(sub);
                        }
                        if let Some(np) = new_parent_eid {
                            dir_deltas.entry(np).or_default().add(add);
                        }
                        net_total.add(DirDelta {
                            logical: new_l - old_l,
                            alloc: new_a - old_a,
                            files: 0,
                            dirs: 0,
                        });
                    } else if size_changed {
                        let d = DirDelta {
                            logical: new_l - old_l,
                            alloc: new_a - old_a,
                            files: 0,
                            dirs: 0,
                        };
                        if let Some(p) = new_parent_eid {
                            dir_deltas.entry(p).or_default().add(d);
                        }
                        net_total.add(d);
                    }
                }
            }
        }

        // Gather all deleted active entities BEFORE closing any version so ancestor checks
        // can reliably identify descendants already covered by a deleted ancestor directory.
        let mut deleted_rows: Vec<ActiveEntityRow> = Vec::with_capacity(deleted_items.len());
        let mut deleted_eids: HashSet<i64> = HashSet::new();
        for item in deleted_items {
            let parent_eid = match item.parent_file_id {
                Some(pfid) => lookup_entity_by_fid(&tx, pfid)?,
                None => None,
            };
            if let Some(row) = query_existing_matching(&tx, item.file_id, parent_eid, &item.name)? {
                if !row.2 && row.13 > 1 {
                    return Err(IncrementalFallbackRequired(format!(
                        "hard-linked file '{}' deleted (count {})",
                        row.4, row.13
                    ))
                    .into());
                }
                if (item.parent_file_id.is_some() && row.3 != parent_eid) || row.4 != item.name {
                    return Err(IncrementalFallbackRequired(format!(
                        "deleted item '{}' path differed from active baseline '{}'",
                        item.name, row.4
                    ))
                    .into());
                }
                if row.15 >= next_seq {
                    return Err(IncrementalFallbackRequired(format!(
                        "entity '{}' (entity_id {}) both mutated and deleted within snapshot seq {}",
                        row.4, row.0, next_seq
                    ))
                    .into());
                }
                if deleted_eids.insert(row.0) {
                    deleted_rows.push(row);
                }
            }
        }

        // Guard against deleting a directory that still has active DB descendants not
        // accounted for in `deleted_eids` (e.g. moving a tracked directory into an excluded dir
        // emits no child USN records). Falling back prevents ghost active descendants in
        // `entity_versions`, FTS5 `GlobalSearch`, and `has_active_entity_by_fid`.
        let has_hardlinked_descendant =
            |tx: &rusqlite::Transaction<'_>, root_dir_eid: i64| -> Result<bool> {
                let found: Option<i64> = tx
                    .query_row(
                        "WITH RECURSIVE sub(entity_id, depth) AS (
                             SELECT entity_id, 0 FROM entity_versions
                             WHERE volume_id = ?1 AND parent_entity_id = ?2 AND valid_to_seq IS NULL
                             UNION ALL
                             SELECT ev.entity_id, s.depth + 1 FROM sub s
                             JOIN entity_versions ev
                               ON ev.volume_id = ?1 AND ev.parent_entity_id = s.entity_id AND ev.valid_to_seq IS NULL
                             WHERE s.depth < 32768
                         )
                         SELECT 1 FROM sub
                         JOIN entity_versions ev ON ev.entity_id = sub.entity_id AND ev.valid_to_seq IS NULL
                         JOIN entities e ON e.entity_id = sub.entity_id
                         WHERE e.is_dir = 0 AND ev.hard_link_count > 1
                         LIMIT 1",
                        params![volume_id, root_dir_eid],
                        |r| r.get(0),
                    )
                    .optional()?;
                Ok(found.is_some())
            };

        let deleted_dir_eids: HashSet<i64> = deleted_rows
            .iter()
            .filter(|r| r.2)
            .map(|r| r.0)
            .collect();
        for row in &deleted_rows {
            if !row.2 {
                continue;
            }
            let dir_eid = row.0;
            if row.12 {
                return Err(IncrementalFallbackRequired(format!(
                    "partial directory '{}' deleted (ancestor completeness must be recomputed)",
                    row.4
                ))
                .into());
            }
            // Only invoke the recursive CTE on top-level deleted directories; nested deleted
            // subdirectories are already verified by their ancestor CTE plus the direct-child
            // containment check below.
            if row.3.is_none_or(|p| !deleted_dir_eids.contains(&p))
                && has_hardlinked_descendant(&tx, dir_eid)?
            {
                return Err(IncrementalFallbackRequired(format!(
                    "deleted directory '{}' contains hard-linked descendants",
                    row.4
                ))
                .into());
            }
            let mut child_stmt = tx.prepare_cached(
                "SELECT entity_id FROM entity_versions
                 WHERE volume_id = ?1 AND parent_entity_id = ?2 AND valid_to_seq IS NULL",
            )?;
            let child_eids: Vec<i64> = child_stmt
                .query_map(params![volume_id, dir_eid], |r| r.get(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            if child_eids.iter().any(|cid| !deleted_eids.contains(cid)) {
                return Err(IncrementalFallbackRequired(format!(
                    "deleted directory '{}' still has active descendants not in USN batch",
                    row.4
                ))
                .into());
            }
        }

        // Validate that moved directories did not introduce a parent cycle (including
        // cycles involving untouched DB directories) or exceed the depth cap.
        // Returning Err rolls back `tx` cleanly.
        let mut post_parent_cache: HashMap<i64, Option<i64>> = HashMap::new();
        if !moved_dir_eids.is_empty() {
            #[derive(Clone, Copy)]
            enum CycleState {
                Visiting,
                /// Resolved acyclic node with distance to root (root with `parent = None` has depth 1).
                Safe(usize),
            }
            let mut cycle_state: HashMap<i64, CycleState> = HashMap::new();
            for &start_eid in &moved_dir_eids {
                if matches!(cycle_state.get(&start_eid), Some(CycleState::Safe(_))) {
                    continue;
                }
                let mut chain: Vec<i64> = Vec::new();
                let mut curr: Option<i64> = Some(start_eid);
                let mut base_depth = 0usize;
                while let Some(id) = curr {
                    match cycle_state.get(&id).copied() {
                        Some(CycleState::Safe(d)) => {
                            base_depth = d;
                            break;
                        }
                        Some(CycleState::Visiting) => {
                            return Err(IncrementalFallbackRequired(format!(
                                "cycle detected after in-batch move involving entity_id {}",
                                id
                            ))
                            .into());
                        }
                        None => {}
                    }
                    if chain.len() >= 32_768 {
                        return Err(IncrementalFallbackRequired(format!(
                            "directory depth exceeded 32768 levels after move involving entity_id {}",
                            id
                        ))
                        .into());
                    }
                    cycle_state.insert(id, CycleState::Visiting);
                    chain.push(id);
                    curr = if let Some(&p) = post_parent_cache.get(&id) {
                        p
                    } else {
                        let p = tx
                            .query_row(
                                "SELECT parent_entity_id FROM entity_versions
                                 WHERE entity_id = ?1 AND valid_to_seq IS NULL LIMIT 1",
                                params![id],
                                |r| r.get(0),
                            )
                            .optional()?
                            .flatten();
                        post_parent_cache.insert(id, p);
                        p
                    };
                }
                if chain.len().saturating_add(base_depth) > 32_768 {
                    return Err(IncrementalFallbackRequired(format!(
                        "directory depth exceeded 32768 levels after move involving entity_id {}",
                        start_eid
                    ))
                    .into());
                }
                let mut depth = base_depth;
                for id in chain.into_iter().rev() {
                    depth = depth.saturating_add(1);
                    cycle_state.insert(id, CycleState::Safe(depth));
                }
            }
            for &dir_eid in &moved_dir_eids {
                if has_hardlinked_descendant(&tx, dir_eid)? {
                    return Err(IncrementalFallbackRequired(format!(
                        "moved directory entity_id {} contains hard-linked descendants",
                        dir_eid
                    ))
                    .into());
                }
            }
        }

        // Map each covered deleted entity to its highest deleted ancestor in the same batch
        // (while entity_versions are still open so parent chains remain intact).
        // Uses 3-state memoization (`Visiting` / `Resolved { top, depth }`) for O(N) time.
        let mut pre_delete_parent: HashMap<i64, Option<i64>> =
            HashMap::with_capacity(deleted_rows.len());
        for row in &deleted_rows {
            pre_delete_parent.insert(row.0, row.3);
        }
        #[derive(Clone, Copy)]
        enum TopState {
            Visiting,
            /// Resolved node with its top-most deleted ancestor (inclusive) and depth-to-root (root = 1).
            Resolved { top: Option<i64>, depth: usize },
        }
        let mut resolved_top: HashMap<i64, TopState> = HashMap::with_capacity(deleted_rows.len());
        let mut top_deleted_ancestor: HashMap<i64, i64> = HashMap::new();
        for row in &deleted_rows {
            let start_eid = row.0;
            if matches!(resolved_top.get(&start_eid), Some(TopState::Resolved { .. })) {
                continue;
            }
            let mut chain: Vec<i64> = Vec::new();
            let mut curr: Option<i64> = Some(start_eid);
            let mut base_top: Option<i64> = None;
            let mut base_depth = 0usize;
            while let Some(id) = curr {
                match resolved_top.get(&id).copied() {
                    Some(TopState::Resolved { top, depth }) => {
                        base_top = top;
                        base_depth = depth;
                        break;
                    }
                    Some(TopState::Visiting) => {
                        return Err(IncrementalFallbackRequired(format!(
                            "cycle detected in parent chain for deleted entity '{}'",
                            row.4
                        ))
                        .into());
                    }
                    None => {}
                }
                if chain.len() >= 32_768 {
                    return Err(IncrementalFallbackRequired(format!(
                        "parent chain exceeded 32768 levels for deleted entity '{}'",
                        row.4
                    ))
                    .into());
                }
                resolved_top.insert(id, TopState::Visiting);
                chain.push(id);
                curr = if let Some(&p) = pre_delete_parent.get(&id) {
                    p
                } else {
                    let fetched = tx
                        .query_row(
                            "SELECT parent_entity_id FROM entity_versions
                             WHERE entity_id = ?1 AND valid_to_seq IS NULL LIMIT 1",
                            params![id],
                            |r| r.get(0),
                        )
                        .optional()?
                        .flatten();
                    pre_delete_parent.insert(id, fetched);
                    fetched
                };
            }
            if chain.len().saturating_add(base_depth) > 32_768 {
                return Err(IncrementalFallbackRequired(format!(
                    "parent chain exceeded 32768 levels for deleted entity '{}'",
                    row.4
                ))
                .into());
            }
            let mut top_so_far = base_top;
            let mut depth = base_depth;
            for nid in chain.into_iter().rev() {
                depth = depth.saturating_add(1);
                if let Some(top_eid) = top_so_far {
                    if deleted_eids.contains(&nid) {
                        top_deleted_ancestor.insert(nid, top_eid);
                    }
                }
                let node_top = top_so_far.or_else(|| deleted_eids.contains(&nid).then_some(nid));
                resolved_top.insert(
                    nid,
                    TopState::Resolved {
                        top: node_top,
                        depth,
                    },
                );
                top_so_far = node_top;
            }
        }

        // Fold any live-phase deltas targeting deleted dirs (e.g. children moved OUT of a
        // directory that is also deleted in the same batch) into the top-most deleted ancestor
        // so deleting the stale pre-batch rollup never double-subtracts surviving children.
        let mut deleted_dir_adj: HashMap<i64, DirDelta> = HashMap::new();
        for &eid in &deleted_eids {
            if let Some(dd) = dir_deltas.remove(&eid) {
                let target = top_deleted_ancestor.get(&eid).copied().unwrap_or(eid);
                deleted_dir_adj.entry(target).or_default().add(dd);
            }
        }

        // Close all deleted versions & emit DELETED change_events, but only subtract
        // dir_deltas/net_total for top-most deleted entries (avoiding double-subtraction).
        for (eid, ver_id, is_dir, old_parent, old_name, ext_id, old_l, old_a, old_fc, old_dc, ..) in deleted_rows {
            tx.execute(
                "UPDATE entity_versions SET valid_to_seq = ?1 WHERE version_id = ?2",
                params![next_seq - 1, ver_id],
            )?;
            tx.execute(
                "INSERT INTO change_events
                 (snap_id, prev_snap_id, entity_id, change_type, is_dir,
                  old_parent_id, new_parent_id, old_name, new_name,
                  old_logical_size, new_logical_size, old_alloc_size, new_alloc_size,
                  delta_logical, delta_alloc, ext_id, confidence)
                 VALUES (?1, ?2, ?3, 'DELETED', ?4, ?5, NULL, ?6, NULL, ?7, 0, ?8, 0, ?9, ?10, ?11, 'EXACT')",
                params![
                    snap_id, prev_snap_id, eid, if is_dir { 1 } else { 0 },
                    old_parent, old_name, old_l, old_a, -old_l, -old_a, ext_id
                ],
            )?;
            events_written += 1;

            if !top_deleted_ancestor.contains_key(&eid) {
                let adj = deleted_dir_adj.get(&eid).copied().unwrap_or_default();
                // dir_deltas on deleted descendants were removed above so ancestors above `eid`
                // never received `adj`; therefore `old_parent` subtracts the pre-batch rollup
                // while `net_total` (which already includes `adj` from ordered_live) subtracts
                // the adjusted rollup.
                let d_parent = DirDelta {
                    logical: -old_l,
                    alloc: -old_a,
                    files: if is_dir { -old_fc } else { -1 },
                    dirs: if is_dir { -(1 + old_dc) } else { 0 },
                };
                if let Some(pid) = old_parent {
                    dir_deltas.entry(pid).or_default().add(d_parent);
                }
                let d_net = DirDelta {
                    logical: -(old_l + adj.logical),
                    alloc: -(old_a + adj.alloc),
                    files: if is_dir { -(old_fc + adj.files) } else { -1 },
                    dirs: if is_dir { -(1 + old_dc + adj.dirs) } else { 0 },
                };
                net_total.add(d_net);
            }
        }

        // Verify no created, moved, or renamed path collides with another remaining active
        // entity under the same parent in O(children_of_touched_parents). Uses full Unicode
        // slot normalization on Windows (`Ä.txt` == `ä.txt`).
        if !touched_slots.is_empty() {
            let mut touched_parents: HashSet<Option<i64>> = HashSet::new();
            for (parent_eid, _) in touched_slots {
                touched_parents.insert(parent_eid);
            }
            let mut sib_stmt = tx.prepare_cached(
                "SELECT name
                 FROM entity_versions
                 WHERE volume_id = ?1 AND parent_entity_id IS ?2 AND valid_to_seq IS NULL",
            )?;
            for parent_eid in touched_parents {
                let mut seen: HashSet<String> = HashSet::new();
                let rows = sib_stmt.query_map(params![volume_id, parent_eid], |r| r.get::<_, String>(0))?;
                for row in rows {
                    let name = row?;
                    let key = crate::slot_name_key(&name);
                    if !seen.insert(key) {
                        return Err(IncrementalFallbackRequired(format!(
                            "duplicate active path '{}' in incremental batch",
                            name
                        ))
                        .into());
                    }
                }
            }
        }

        // Propagate accumulated deltas upward along ONLY dirty ancestor directory chains
        let mut ancestor_totals: HashMap<i64, DirDelta> = HashMap::new();
        for (start_dir_id, delta) in dir_deltas {
            if delta.is_zero() {
                continue;
            }
            let mut curr = Some(start_dir_id);
            let mut visited: HashSet<i64> = HashSet::new();
            while let Some(dir_eid) = curr {
                if !visited.insert(dir_eid) {
                    return Err(IncrementalFallbackRequired(format!(
                        "cycle detected propagating deltas through entity_id {}",
                        dir_eid
                    ))
                    .into());
                }
                if visited.len() > 32_768 {
                    return Err(IncrementalFallbackRequired(format!(
                        "ancestor depth exceeded 32768 levels propagating deltas at entity_id {}",
                        dir_eid
                    ))
                    .into());
                }
                ancestor_totals.entry(dir_eid).or_default().add(delta);
                curr = if let Some(&parent) = post_parent_cache.get(&dir_eid) {
                    parent
                } else {
                    let parent: Option<i64> = tx
                        .query_row(
                            "SELECT parent_entity_id FROM entity_versions
                             WHERE entity_id = ?1 AND valid_to_seq IS NULL LIMIT 1",
                            params![dir_eid],
                            |r| r.get(0),
                        )
                        .optional()?
                        .flatten();
                    post_parent_cache.insert(dir_eid, parent);
                    parent
                };
            }
        }

        let mut dirty_ancestors_updated = 0usize;
        for (dir_eid, delta) in ancestor_totals {
            if delta.is_zero() {
                continue;
            }
            let active_dir: Option<ActiveDirRow> = tx
                .query_row(
                    "SELECT version_id, parent_entity_id, name, logical_size, alloc_size,
                            file_count, dir_count, mtime_ns, ctime_ns, attributes, reparse_tag,
                            is_partial, valid_from_seq
                     FROM entity_versions
                     WHERE entity_id = ?1 AND valid_to_seq IS NULL LIMIT 1",
                    params![dir_eid],
                    |r| {
                        Ok((
                            r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?,
                            r.get(6)?, r.get(7)?, r.get(8)?, r.get(9)?, r.get(10)?, r.get(11)?,
                            r.get(12)?,
                        ))
                    },
                )
                .optional()?;

            if let Some((ver_id, peid, name, l, a, fc, dc, mt, ct, attrs, rtag, partial, valid_from_seq)) = active_dir {
                let new_l = l.saturating_add(delta.logical).max(0);
                let new_a = a.saturating_add(delta.alloc).max(0);
                let new_fc = fc.saturating_add(delta.files).max(0);
                let new_dc = dc.saturating_add(delta.dirs).max(0);
                if valid_from_seq == next_seq {
                    // Created or moved/renamed in this same batch: update in place to avoid
                    // inverted SCD2 intervals and duplicate FTS5 entries.
                    tx.execute(
                        "UPDATE entity_versions
                         SET logical_size = ?1, alloc_size = ?2, file_count = ?3, dir_count = ?4
                         WHERE version_id = ?5",
                        params![new_l, new_a, new_fc, new_dc, ver_id],
                    )?;
                    tx.execute(
                        "UPDATE change_events
                         SET change_type = CASE
                                 WHEN change_type IN ('ADDED', 'MOVED', 'RENAMED', 'RENAMED_AND_MOVED') THEN change_type
                                 WHEN ?2 > old_alloc_size THEN 'SIZE_INCREASED'
                                 WHEN ?2 < old_alloc_size THEN 'SIZE_DECREASED'
                                 WHEN ?1 > old_logical_size THEN 'SIZE_INCREASED'
                                 WHEN ?1 < old_logical_size THEN 'SIZE_DECREASED'
                                 ELSE 'MODIFIED_META'
                             END,
                             new_logical_size = ?1,
                             new_alloc_size = ?2,
                             delta_logical = ?1 - old_logical_size,
                             delta_alloc = ?2 - old_alloc_size
                         WHERE snap_id = ?3 AND entity_id = ?4",
                        params![new_l, new_a, snap_id, dir_eid],
                    )?;
                } else {
                    tx.execute(
                        "UPDATE entity_versions SET valid_to_seq = ?1 WHERE version_id = ?2",
                        params![next_seq - 1, ver_id],
                    )?;
                    tx.execute(
                        "INSERT INTO entity_versions
                         (entity_id, volume_id, parent_entity_id, name, ext_id, logical_size, alloc_size,
                          file_count, dir_count, mtime_ns, ctime_ns, attributes, reparse_tag,
                          hard_link_count, is_partial, valid_from_seq, valid_to_seq)
                         VALUES (?1, ?2, ?3, ?4, NULL, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, 1, ?13, ?14, NULL)",
                        params![
                            dir_eid,
                            volume_id,
                            peid,
                            name,
                            new_l,
                            new_a,
                            new_fc,
                            new_dc,
                            mt,
                            ct,
                            attrs,
                            rtag,
                            partial,
                            next_seq
                        ],
                    )?;
                    if new_l != l || new_a != a {
                        let ctype = if new_a > a {
                            "SIZE_INCREASED"
                        } else if new_a < a {
                            "SIZE_DECREASED"
                        } else if new_l > l {
                            "SIZE_INCREASED"
                        } else {
                            "SIZE_DECREASED"
                        };
                        tx.execute(
                            "INSERT INTO change_events
                             (snap_id, prev_snap_id, entity_id, change_type, is_dir,
                              old_parent_id, new_parent_id, old_name, new_name,
                              old_logical_size, new_logical_size, old_alloc_size, new_alloc_size,
                              delta_logical, delta_alloc, ext_id, confidence)
                             VALUES (?1, ?2, ?3, ?4, 1, ?5, ?5, ?6, ?6, ?7, ?8, ?9, ?10, ?11, ?12, NULL, 'EXACT')",
                            params![
                                snap_id,
                                prev_snap_id,
                                dir_eid,
                                ctype,
                                peid,
                                name,
                                l,
                                new_l,
                                a,
                                new_a,
                                new_l - l,
                                new_a - a,
                            ],
                        )?;
                        events_written += 1;
                    }
                }
                dirty_ancestors_updated += 1;
            }
        }

        let (final_logical, final_alloc, final_files, final_dirs) = if prev_logical >= i64::MAX / 2
            || prev_alloc >= i64::MAX / 2
        {
            // Bug #16: recompute authoritative surviving totals using `i128` whenever previous
            // snapshot totals may have been saturated (so deleting a small file from `i64::MAX`
            // does not corrupt the remaining total).
            let mut f_cnt = 0i64;
            let mut d_cnt = 0i64;
            let mut l_sum: i128 = 0;
            let mut fid_alloc: HashMap<(i64, i64), i64> = HashMap::new();
            let mut stmt = tx.prepare(
                "SELECT e.is_dir, e.file_id_hi, e.file_id_lo, ev.logical_size, ev.alloc_size
                 FROM entity_versions ev
                 JOIN entities e ON e.entity_id = ev.entity_id
                 WHERE ev.volume_id = ?1 AND ev.valid_to_seq IS NULL",
            )?;
            let rows = stmt.query_map(params![volume_id], |r| {
                Ok((
                    r.get::<_, i64>(0)? != 0,
                    r.get::<_, i64>(1)?,
                    r.get::<_, i64>(2)?,
                    r.get::<_, i64>(3)?,
                    r.get::<_, i64>(4)?,
                ))
            })?;
            for row in rows {
                let (is_dir, hi, lo, ls, als) = row?;
                if is_dir {
                    d_cnt = d_cnt.saturating_add(1);
                } else {
                    f_cnt = f_cnt.saturating_add(1);
                    l_sum += ls.max(0) as i128;
                    fid_alloc
                        .entry((hi, lo))
                        .and_modify(|v| *v = (*v).max(als.max(0)))
                        .or_insert_with(|| als.max(0));
                }
            }
            let a_sum: i128 = fid_alloc.values().map(|&v| v as i128).sum();
            (
                l_sum.clamp(0, i64::MAX as i128) as i64,
                a_sum.clamp(0, i64::MAX as i128) as i64,
                f_cnt,
                d_cnt,
            )
        } else {
            (
                prev_logical.saturating_add(net_total.logical).max(0),
                prev_alloc.saturating_add(net_total.alloc).max(0),
                prev_files.saturating_add(net_total.files).max(0),
                prev_dirs.saturating_add(net_total.dirs).max(0),
            )
        };

        tx.execute(
            "UPDATE snapshots
             SET status = 'COMPLETED', completed_at = ?1,
                 total_files = ?2, total_dirs = ?3,
                 total_logical_bytes = ?4, total_alloc_bytes = ?5
             WHERE snap_id = ?6",
            params![unix_now(), final_files, final_dirs, final_logical, final_alloc, snap_id],
        )?;
        tx.commit()?;

        Ok(IncrementalCommitSummary {
            snap_id,
            snap_seq: next_seq,
            items_processed: touched.len(),
            dirty_ancestors_updated,
            change_events_materialized: events_written,
            total_files: final_files,
            total_dirs: final_dirs,
            total_logical_bytes: final_logical,
            total_alloc_bytes: final_alloc,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use diskdrift_diff::DiffConfig;
    use diskdrift_platform::{ScanOutput, ScanStats, ScannedEntry};
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    fn make_scan(entries: Vec<ScannedEntry>) -> ScanOutput {
        let files_scanned = entries.iter().filter(|e| !e.is_dir).count() as u64;
        let dirs_scanned = entries.iter().filter(|e| e.is_dir).count() as u64;
        ScanOutput {
            entries,
            errors: vec![],
            stats: ScanStats {
                files_scanned,
                dirs_scanned,
                elapsed: Duration::from_millis(1),
                ..Default::default()
            },
            cancelled: false,
        }
    }

    fn fid(lo: i64) -> FileId128 {
        FileId128 { hi: 0, lo }
    }

    fn dir_entry(id: i64, parent: Option<i64>, name: &str) -> ScannedEntry {
        ScannedEntry {
            file_id: fid(id),
            parent_file_id: parent.map(fid),
            name: name.to_string(),
            is_dir: true,
            logical_size: 0,
            alloc_size: 0,
            mtime_ns: 1_000,
            ctime_ns: 1_000,
            attributes: 0x10,
            reparse_tag: 0,
            hard_link_count: 1,
            is_cloud_placeholder: false,
        }
    }

    fn file_entry(id: i64, parent: i64, name: &str, logical: i64, alloc: i64) -> ScannedEntry {
        ScannedEntry {
            file_id: fid(id),
            parent_file_id: Some(fid(parent)),
            name: name.to_string(),
            is_dir: false,
            logical_size: logical,
            alloc_size: alloc,
            mtime_ns: 1_000,
            ctime_ns: 1_000,
            attributes: 0x20,
            reparse_tag: 0,
            hard_link_count: 1,
            is_cloud_placeholder: false,
        }
    }

    /// `dir_entry` for a directory whose parent has a real on-disk file ID.
    #[cfg(windows)]
    fn dir_entry_in(id: i64, parent: FileId128, name: &str) -> ScannedEntry {
        ScannedEntry {
            parent_file_id: Some(parent),
            ..dir_entry(id, None, name)
        }
    }

    /// `file_entry` for a file whose parent has a real on-disk file ID.
    #[cfg(windows)]
    fn file_entry_in(id: i64, parent: FileId128, name: &str, logical: i64, alloc: i64) -> ScannedEntry {
        ScannedEntry {
            parent_file_id: Some(parent),
            ..file_entry(id, 0, name, logical, alloc)
        }
    }

    /// A real temporary directory, so tests resolve its path by file ID through Windows,
    /// exactly as the desktop app does. Deleted from disk on drop.
    #[cfg(windows)]
    struct RealDir {
        path: String,
        drive_letter: char,
        file_id: FileId128,
    }

    #[cfg(windows)]
    impl RealDir {
        fn create(tag: &str) -> Self {
            let stamp = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let created = std::env::temp_dir().join(format!("diskdrift_dir_{}_{}", tag, stamp));
            std::fs::create_dir(&created).unwrap();
            let canonical = std::fs::canonicalize(&created).unwrap();
            let path = diskdrift_platform::strip_extended_prefix(&canonical.to_string_lossy())
                .into_owned();
            let scan = diskdrift_platform::default_scanner()
                .scan_root(
                    &canonical,
                    &diskdrift_platform::ScanConfig::default(),
                    &diskdrift_platform::ScanControl::new(),
                )
                .unwrap();
            let dir = Self {
                drive_letter: diskdrift_platform::drive_letter_of_path(&path).unwrap(),
                file_id: scan.entries[0].file_id,
                path,
            };
            assert_eq!(dir.resolve(dir.file_id).as_deref(), Some(dir.path.as_str()));
            dir
        }

        /// File ID of a directory that existed but has since been deleted.
        fn deleted_id(tag: &str) -> FileId128 {
            Self::create(tag).file_id
        }

        fn drive_root(&self) -> String {
            format!("{}:\\", self.drive_letter)
        }

        fn resolve(&self, id: FileId128) -> Option<String> {
            diskdrift_platform::usn_incremental::resolve_path_by_file_id(self.drive_letter, id)
        }
    }

    #[cfg(windows)]
    impl Drop for RealDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir(&self.path);
        }
    }

    fn temp_db(tag: &str) -> std::path::PathBuf {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("diskdrift_inc_{}_{}.db", tag, stamp))
    }

    fn cleanup_db(db_path: &std::path::Path) {
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(db_path.with_extension("db-wal"));
        let _ = std::fs::remove_file(db_path.with_extension("db-shm"));
    }

    #[test]
    fn incremental_delete_parent_with_children_avoids_double_subtract() {
        let db_path = temp_db("del_parent");
        let (mut store, _) = FsStore::open(&db_path).unwrap();
        let vol = store.ensure_volume("D:\\", "NTFS").unwrap();

        let baseline = make_scan(vec![
            dir_entry(1, None, "D:\\"),
            dir_entry(2, Some(1), "parent"),
            dir_entry(3, Some(2), "child_dir"),
            file_entry(4, 2, "a.bin", 1000, 4096),
            file_entry(5, 3, "b.bin", 2500, 8192),
            file_entry(6, 1, "keep.bin", 500, 4096),
        ]);
        let c1 = UsnJournalCursor {
            journal_id: 42,
            next_usn: 100,
        };
        store
            .commit_full_snapshot(vol, &baseline, &DiffConfig::default(), Some(c1))
            .unwrap();

        // Delete parent, child_dir, a.bin, and b.bin in the same USN batch (mixed order)
        let touched = vec![
            UsnTouchedItem {
                file_id: fid(5),
                parent_file_id: Some(fid(3)),
                name: "b.bin".into(),
                is_deleted: true,
                was_renamed: false,
                live_stat: None,
            },
            UsnTouchedItem {
                file_id: fid(2),
                parent_file_id: Some(fid(1)),
                name: "parent".into(),
                is_deleted: true,
                was_renamed: false,
                live_stat: None,
            },
            UsnTouchedItem {
                file_id: fid(4),
                parent_file_id: Some(fid(2)),
                name: "a.bin".into(),
                is_deleted: true,
                was_renamed: false,
                live_stat: None,
            },
            UsnTouchedItem {
                file_id: fid(3),
                parent_file_id: Some(fid(2)),
                name: "child_dir".into(),
                is_deleted: true,
                was_renamed: false,
                live_stat: None,
            },
        ];

        let c2 = UsnJournalCursor {
            journal_id: 42,
            next_usn: 200,
        };
        let summary = store.commit_incremental_snapshot(vol, c2, &touched).unwrap();
        assert_eq!(summary.total_logical_bytes, 500);
        assert_eq!(summary.total_alloc_bytes, 4096);
        assert_eq!(summary.change_events_materialized, 5);

        let (total_files, total_dirs, total_logical, total_alloc): (i64, i64, i64, i64) = store
            .conn
            .query_row(
                "SELECT total_files, total_dirs, total_logical_bytes, total_alloc_bytes
                 FROM snapshots WHERE snap_id = ?1",
                params![summary.snap_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();
        assert_eq!(total_files, 1);
        assert_eq!(total_dirs, 1);
        assert_eq!(total_logical, 500);
        assert_eq!(total_alloc, 4096);

        let root_eid = store
            .get_volume_root_entity(vol, summary.snap_seq)
            .unwrap()
            .unwrap()
            .0;
        let (root_l, root_a, root_fc, root_dc): (i64, i64, i64, i64) = store
            .conn
            .query_row(
                "SELECT logical_size, alloc_size, file_count, dir_count
                 FROM entity_versions WHERE entity_id = ?1 AND valid_to_seq IS NULL",
                params![root_eid],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();
        assert_eq!((root_l, root_a, root_fc, root_dc), (500, 4096, 1, 0));

        drop(store);
        cleanup_db(&db_path);
    }

    #[test]
    fn incremental_nested_dir_creation_arbitrary_order_and_fallback() {
        let db_path = temp_db("nested_dirs");
        let (mut store, _) = FsStore::open(&db_path).unwrap();
        let vol = store.ensure_volume("D:\\", "NTFS").unwrap();

        let baseline = make_scan(vec![dir_entry(1, None, "D:\\")]);
        let c1 = UsnJournalCursor {
            journal_id: 7,
            next_usn: 50,
        };
        store
            .commit_full_snapshot(vol, &baseline, &DiffConfig::default(), Some(c1))
            .unwrap();

        // Supply grandchild -> child -> parent and nested file in reverse order
        let touched = vec![
            UsnTouchedItem {
                file_id: fid(40),
                parent_file_id: Some(fid(30)),
                name: "deep.txt".into(),
                is_deleted: false,
                was_renamed: false,
                live_stat: Some(file_entry(40, 30, "deep.txt", 777, 4096)),
            },
            UsnTouchedItem {
                file_id: fid(30),
                parent_file_id: Some(fid(20)),
                name: "c".into(),
                is_deleted: false,
                was_renamed: false,
                live_stat: Some(dir_entry(30, Some(20), "c")),
            },
            UsnTouchedItem {
                file_id: fid(20),
                parent_file_id: Some(fid(10)),
                name: "b".into(),
                is_deleted: false,
                was_renamed: false,
                live_stat: Some(dir_entry(20, Some(10), "b")),
            },
            UsnTouchedItem {
                file_id: fid(10),
                parent_file_id: Some(fid(1)),
                name: "a".into(),
                is_deleted: false,
                was_renamed: false,
                live_stat: Some(dir_entry(10, Some(1), "a")),
            },
        ];

        let c2 = UsnJournalCursor {
            journal_id: 7,
            next_usn: 120,
        };
        let summary = store.commit_incremental_snapshot(vol, c2, &touched).unwrap();
        assert_eq!(summary.change_events_materialized, 5);
        assert_eq!(summary.total_logical_bytes, 777);
        assert_eq!(summary.total_alloc_bytes, 4096);

        let deep_eid: i64 = store
            .conn
            .query_row(
                "SELECT entity_id FROM entities WHERE volume_id = ?1 AND file_id_lo = 40",
                params![vol],
                |r| r.get(0),
            )
            .unwrap();
        let parts: Vec<String> = store
            .reconstruct_path(deep_eid, summary.snap_seq)
            .unwrap()
            .into_iter()
            .map(|(_, name)| name)
            .collect();
        assert_eq!(parts, vec!["D:\\", "a", "b", "c", "deep.txt"]);

        // Ensure NO inverted SCD2 intervals and NO duplicate entity_versions / FTS5 rows
        let inverted: i64 = store
            .conn
            .query_row(
                "SELECT COUNT(*) FROM entity_versions WHERE valid_to_seq IS NOT NULL AND valid_to_seq < valid_from_seq",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(inverted, 0);
        for name in ["a", "b", "c"] {
            let ev_cnt: i64 = store
                .conn
                .query_row(
                    "SELECT COUNT(*) FROM entity_versions WHERE name = ?1",
                    params![name],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(ev_cnt, 1, "expected exactly 1 version row for dir '{}'", name);
        }
        let fts_cnt: i64 = store
            .conn
            .query_row(
                "SELECT COUNT(*) FROM entity_name_fts WHERE entity_name_fts MATCH 'deep'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(fts_cnt, 1);

        // Orphaned directory with unresolvable parent must trigger fallback and NOT advance next_usn
        let orphan_touched = vec![UsnTouchedItem {
            file_id: fid(99),
            parent_file_id: Some(fid(999)),
            name: "orphan_dir".into(),
            is_deleted: false,
            was_renamed: false,
            live_stat: Some(dir_entry(99, Some(999), "orphan_dir")),
        }];
        let c3 = UsnJournalCursor {
            journal_id: 7,
            next_usn: 300,
        };
        let err = store
            .commit_incremental_snapshot(vol, c3, &orphan_touched)
            .unwrap_err();
        assert!(err.downcast_ref::<IncrementalFallbackRequired>().is_some());

        let last = store.get_last_usn_state(vol).unwrap().unwrap();
        assert_eq!(last.snap_seq, summary.snap_seq);
        assert_eq!(last.cursor.unwrap().next_usn, 120);

        drop(store);
        cleanup_db(&db_path);
    }

    #[test]
    fn incremental_move_child_out_and_delete_parent_keeps_totals() {
        let db_path = temp_db("move_out_del_parent");
        let (mut store, _) = FsStore::open(&db_path).unwrap();
        let vol = store.ensure_volume("D:\\", "NTFS").unwrap();

        let baseline = make_scan(vec![
            dir_entry(1, None, "D:\\"),
            dir_entry(2, Some(1), "old_dir"),
            dir_entry(3, Some(2), "sub_dir"),
            dir_entry(4, Some(1), "new_dir"),
            file_entry(5, 3, "survive.bin", 1000, 4096),
            file_entry(6, 2, "doomed.bin", 500, 4096),
        ]);
        store
            .commit_full_snapshot(
                vol,
                &baseline,
                &DiffConfig::default(),
                Some(UsnJournalCursor {
                    journal_id: 9,
                    next_usn: 10,
                }),
            )
            .unwrap();

        // Move survive.bin out of sub_dir (nested inside old_dir) into new_dir,
        // and delete BOTH sub_dir and old_dir (plus doomed.bin) in the same batch.
        let touched = vec![
            UsnTouchedItem {
                file_id: fid(5),
                parent_file_id: Some(fid(4)),
                name: "survive.bin".into(),
                is_deleted: false,
                was_renamed: false,
                live_stat: Some(file_entry(5, 4, "survive.bin", 1000, 4096)),
            },
            UsnTouchedItem {
                file_id: fid(2),
                parent_file_id: Some(fid(1)),
                name: "old_dir".into(),
                is_deleted: true,
                was_renamed: false,
                live_stat: None,
            },
            UsnTouchedItem {
                file_id: fid(3),
                parent_file_id: Some(fid(2)),
                name: "sub_dir".into(),
                is_deleted: true,
                was_renamed: false,
                live_stat: None,
            },
            UsnTouchedItem {
                file_id: fid(6),
                parent_file_id: Some(fid(2)),
                name: "doomed.bin".into(),
                is_deleted: true,
                was_renamed: false,
                live_stat: None,
            },
        ];

        let summary = store
            .commit_incremental_snapshot(
                vol,
                UsnJournalCursor {
                    journal_id: 9,
                    next_usn: 20,
                },
                &touched,
            )
            .unwrap();

        let (total_files, total_dirs, total_logical, total_alloc): (i64, i64, i64, i64) = store
            .conn
            .query_row(
                "SELECT total_files, total_dirs, total_logical_bytes, total_alloc_bytes
                 FROM snapshots WHERE snap_id = ?1",
                params![summary.snap_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();
        assert_eq!((total_files, total_dirs, total_logical, total_alloc), (1, 2, 1000, 4096));

        let root_eid = store
            .get_volume_root_entity(vol, summary.snap_seq)
            .unwrap()
            .unwrap()
            .0;
        let (root_l, root_a, root_fc, root_dc): (i64, i64, i64, i64) = store
            .conn
            .query_row(
                "SELECT logical_size, alloc_size, file_count, dir_count
                 FROM entity_versions WHERE entity_id = ?1 AND valid_to_seq IS NULL",
                params![root_eid],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();
        assert_eq!((root_l, root_a, root_fc, root_dc), (1000, 4096, 1, 1));

        let new_dir_eid: i64 = store
            .conn
            .query_row(
                "SELECT entity_id FROM entities WHERE volume_id = ?1 AND file_id_lo = 4",
                params![vol],
                |r| r.get(0),
            )
            .unwrap();
        let (nd_l, nd_a, nd_fc): (i64, i64, i64) = store
            .conn
            .query_row(
                "SELECT logical_size, alloc_size, file_count
                 FROM entity_versions WHERE entity_id = ?1 AND valid_to_seq IS NULL",
                params![new_dir_eid],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!((nd_l, nd_a, nd_fc), (1000, 4096, 1));

        drop(store);
        cleanup_db(&db_path);
    }

    #[test]
    fn incremental_preserves_is_partial_and_falls_back_on_hardlink() {
        let db_path = temp_db("partial_and_hl");
        let (mut store, _) = FsStore::open(&db_path).unwrap();
        let vol = store.ensure_volume("D:\\", "NTFS").unwrap();

        let mut hl_file = file_entry(3, 1, "hl.bin", 4096, 4096);
        hl_file.hard_link_count = 2;
        let baseline = make_scan(vec![
            dir_entry(1, None, "D:\\"),
            dir_entry(2, Some(1), "secret_dir"),
            hl_file.clone(),
        ]);
        store
            .commit_full_snapshot(
                vol,
                &baseline,
                &DiffConfig::default(),
                Some(UsnJournalCursor {
                    journal_id: 3,
                    next_usn: 100,
                }),
            )
            .unwrap();

        // Mark secret_dir as partial
        store
            .conn
            .execute(
                "UPDATE entity_versions SET is_partial = 1 WHERE name = 'secret_dir'",
                [],
            )
            .unwrap();

        let summary = store
            .commit_incremental_snapshot(
                vol,
                UsnJournalCursor {
                    journal_id: 3,
                    next_usn: 110,
                },
                &[UsnTouchedItem {
                    file_id: fid(2),
                    parent_file_id: Some(fid(1)),
                    name: "renamed_secret".into(),
                    is_deleted: false,
                    was_renamed: true,
                    live_stat: Some(dir_entry(2, Some(1), "renamed_secret")),
                }],
            )
            .unwrap();

        let is_partial: i64 = store
            .conn
            .query_row(
                "SELECT is_partial FROM entity_versions WHERE name = 'renamed_secret' AND valid_to_seq IS NULL",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(is_partial, 1);

        // Mutating a hard-linked file must trigger IncrementalFallbackRequired and keep next_usn = 110
        let mut hl_modified = hl_file;
        hl_modified.logical_size = 8192;
        hl_modified.alloc_size = 8192;
        let err = store
            .commit_incremental_snapshot(
                vol,
                UsnJournalCursor {
                    journal_id: 3,
                    next_usn: 120,
                },
                &[UsnTouchedItem {
                    file_id: fid(3),
                    parent_file_id: Some(fid(1)),
                    name: "hl.bin".into(),
                    is_deleted: false,
                    was_renamed: false,
                    live_stat: Some(hl_modified),
                }],
            )
            .unwrap_err();
        assert!(err.downcast_ref::<IncrementalFallbackRequired>().is_some());
        let last = store.get_last_usn_state(vol).unwrap().unwrap();
        assert_eq!(last.snap_seq, summary.snap_seq);
        assert_eq!(last.cursor.unwrap().next_usn, 110);

        // Newly added hard-linked file (None branch) must also trigger IncrementalFallbackRequired
        let mut hl_new = file_entry(4, 1, "hl_new.bin", 4096, 4096);
        hl_new.hard_link_count = 2;
        let err_new = store
            .commit_incremental_snapshot(
                vol,
                UsnJournalCursor {
                    journal_id: 3,
                    next_usn: 130,
                },
                &[UsnTouchedItem {
                    file_id: fid(4),
                    parent_file_id: Some(fid(1)),
                    name: "hl_new.bin".into(),
                    is_deleted: false,
                    was_renamed: false,
                    live_stat: Some(hl_new),
                }],
            )
            .unwrap_err();
        assert!(err_new.downcast_ref::<IncrementalFallbackRequired>().is_some());
        let last = store.get_last_usn_state(vol).unwrap().unwrap();
        assert_eq!(last.cursor.unwrap().next_usn, 110);

        drop(store);
        cleanup_db(&db_path);
    }

    #[test]
    fn incremental_detects_mft_reuse_and_is_dir_flip() {
        let db_path = temp_db("mft_reuse");
        let (mut store, _) = FsStore::open(&db_path).unwrap();
        let vol = store.ensure_volume("D:\\", "NTFS").unwrap();

        let baseline = make_scan(vec![
            dir_entry(1, None, "D:\\"),
            file_entry(50, 1, "old.txt", 1234, 4096),
            file_entry(60, 1, "was_file.bin", 500, 4096),
        ]);
        store
            .commit_full_snapshot(
                vol,
                &baseline,
                &DiffConfig::default(),
                Some(UsnJournalCursor {
                    journal_id: 5,
                    next_usn: 100,
                }),
            )
            .unwrap();

        // 1. file -> dir kind flip on same FileId128 must trigger IncrementalFallbackRequired
        let err_flip = store
            .commit_incremental_snapshot(
                vol,
                UsnJournalCursor {
                    journal_id: 5,
                    next_usn: 110,
                },
                &[UsnTouchedItem {
                    file_id: fid(60),
                    parent_file_id: Some(fid(1)),
                    name: "now_dir".into(),
                    is_deleted: false,
                    was_renamed: false,
                    live_stat: Some(dir_entry(60, Some(1), "now_dir")),
                }],
            )
            .unwrap_err();
        assert!(err_flip.downcast_ref::<IncrementalFallbackRequired>().is_some());

        // 2. same-kind MFT reuse (ctime jumped past tolerance + different name + different size)
        let mut reused = file_entry(50, 1, "new_unrelated.dat", 9876, 12288);
        reused.ctime_ns = 1_000 + 10_000_000_000;
        let err_reuse = store
            .commit_incremental_snapshot(
                vol,
                UsnJournalCursor {
                    journal_id: 5,
                    next_usn: 120,
                },
                &[UsnTouchedItem {
                    file_id: fid(50),
                    parent_file_id: Some(fid(1)),
                    name: "new_unrelated.dat".into(),
                    is_deleted: false,
                    was_renamed: false,
                    live_stat: Some(reused),
                }],
            )
            .unwrap_err();
        assert!(err_reuse.downcast_ref::<IncrementalFallbackRequired>().is_some());

        // Cursor must NOT have advanced after either fallback
        let last = store.get_last_usn_state(vol).unwrap().unwrap();
        assert_eq!(last.cursor.unwrap().next_usn, 100);

        drop(store);
        cleanup_db(&db_path);
    }

    #[test]
    fn incremental_lookup_parent_ignores_file_entity() {
        let db_path = temp_db("parent_is_dir");
        let (mut store, _) = FsStore::open(&db_path).unwrap();
        let vol = store.ensure_volume("D:\\", "NTFS").unwrap();

        let baseline = make_scan(vec![
            dir_entry(1, None, "D:\\"),
            file_entry(77, 1, "not_a_dir.bin", 1000, 4096),
        ]);
        store
            .commit_full_snapshot(
                vol,
                &baseline,
                &DiffConfig::default(),
                Some(UsnJournalCursor {
                    journal_id: 2,
                    next_usn: 10,
                }),
            )
            .unwrap();

        // Child claiming file 77 as its parent must trigger fallback (not attach to a file!)
        let err = store
            .commit_incremental_snapshot(
                vol,
                UsnJournalCursor {
                    journal_id: 2,
                    next_usn: 20,
                },
                &[UsnTouchedItem {
                    file_id: fid(88),
                    parent_file_id: Some(fid(77)),
                    name: "child.txt".into(),
                    is_deleted: false,
                    was_renamed: false,
                    live_stat: Some(file_entry(88, 77, "child.txt", 100, 4096)),
                }],
            )
            .unwrap_err();
        assert!(err.downcast_ref::<IncrementalFallbackRequired>().is_some());

        let last = store.get_last_usn_state(vol).unwrap().unwrap();
        assert_eq!(last.cursor.unwrap().next_usn, 10);

        drop(store);
        cleanup_db(&db_path);
    }

    #[cfg(windows)]
    #[test]
    fn filter_excluded_usn_items_handles_missing_db_dir_batch_precedence_and_moved_into_excluded() {
        let db_path = temp_db("filter_usn_ex");
        let (mut store, _) = FsStore::open(&db_path).unwrap();
        let excluded = RealDir::create("filter_usn_ex");
        let deleted_parent_id = RealDir::deleted_id("filter_usn_gone");

        // The excluded dir is intentionally NOT in the baseline DB
        // (matching real Win32FileIdScanner full scans which omit excluded dirs).
        let (vol_id, _) = store
            .commit_full_snapshot_for_mount(
                &excluded.drive_root(),
                "NTFS",
                0,
                &make_scan(vec![
                    dir_entry(1, None, &excluded.drive_root()),
                    dir_entry(2, Some(1), "Docs"),
                    dir_entry(4, Some(2), "moving_dir"),
                    file_entry(10, 2, "moved_to_excluded.txt", 1024, 4096),
                    file_entry(11, 4, "nested_in_moved.txt", 2048, 4096),
                ]),
                &DiffConfig::default(),
                Some(UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 50,
                }),
            )
            .unwrap();

        let touched = vec![
            // 1. New write inside excluded dir NOT in DB -> must be dropped completely!
            UsnTouchedItem {
                file_id: fid(100),
                parent_file_id: Some(excluded.file_id),
                name: "diskdrift.db-wal".into(),
                is_deleted: false,
                was_renamed: false,
                live_stat: Some(file_entry_in(100, excluded.file_id, "diskdrift.db-wal", 512, 4096)),
            },
            // 2. Tracked file moved INTO excluded dir -> must be rewritten as DELETED!
            UsnTouchedItem {
                file_id: fid(10),
                parent_file_id: Some(excluded.file_id),
                name: "moved_to_excluded.txt".into(),
                is_deleted: false,
                was_renamed: true,
                live_stat: Some(file_entry_in(10, excluded.file_id, "moved_to_excluded.txt", 1024, 4096)),
            },
            // 3. Batch precedence: moving_dir (fid 4, previously in Docs in DB) moved INTO the excluded dir
            //    in this same batch -> nested_in_moved.txt (parent fid 4) MUST resolve against live batch path
            //    (<excluded>\moving_dir\nested_in_moved.txt), NOT stale DB path (Docs\moving_dir)!
            UsnTouchedItem {
                file_id: fid(4),
                parent_file_id: Some(excluded.file_id),
                name: "moving_dir".into(),
                is_deleted: false,
                was_renamed: true,
                live_stat: Some(dir_entry_in(4, excluded.file_id, "moving_dir")),
            },
            UsnTouchedItem {
                file_id: fid(11),
                parent_file_id: Some(fid(4)),
                name: "nested_in_moved.txt".into(),
                is_deleted: false,
                was_renamed: false,
                live_stat: Some(file_entry(11, 4, "nested_in_moved.txt", 2048, 4096)),
            },
            // 4. Normal file in tracked dir Docs -> kept as live!
            UsnTouchedItem {
                file_id: fid(200),
                parent_file_id: Some(fid(2)),
                name: "keep.txt".into(),
                is_deleted: false,
                was_renamed: false,
                live_stat: Some(file_entry(200, 2, "keep.txt", 100, 4096)),
            },
            // 5. Truly unknown parent (neither batch, DB, nor OS resolver) -> kept so incremental falls back!
            UsnTouchedItem {
                file_id: fid(300),
                parent_file_id: Some(deleted_parent_id),
                name: "orphan.bin".into(),
                is_deleted: false,
                was_renamed: false,
                live_stat: None,
            },
        ];

        let filtered = store.filter_excluded_usn_items(
            vol_id,
            touched,
            &[format!("{}/", excluded.path.replace('\\', "/"))],
            |id| excluded.resolve(id),
        ).unwrap();

        assert!(filtered.iter().all(|i| i.name != "diskdrift.db-wal"));
        let moved_file = filtered.iter().find(|i| i.name == "moved_to_excluded.txt").unwrap();
        assert!(moved_file.is_deleted);
        let moved_dir = filtered.iter().find(|i| i.name == "moving_dir").unwrap();
        assert!(moved_dir.is_deleted);
        let nested = filtered.iter().find(|i| i.name == "nested_in_moved.txt").unwrap();
        assert!(nested.is_deleted);
        let keep = filtered.iter().find(|i| i.name == "keep.txt").unwrap();
        assert!(!keep.is_deleted);
        assert!(filtered.iter().any(|i| i.name == "orphan.bin"));

        drop(store);
        cleanup_db(&db_path);
    }

    #[cfg(windows)]
    #[test]
    fn filter_excluded_usn_items_checks_moved_ancestor_for_untouched_child_dir() {
        let db_path = temp_db("moved_anc_child");
        let (mut store, _) = FsStore::open(&db_path).unwrap();
        let excluded = RealDir::create("moved_anc_child");

        // Baseline: Docs\A\B\f.txt (the excluded dir is NOT in DB).
        let (vol_id, _) = store
            .commit_full_snapshot_for_mount(
                &excluded.drive_root(),
                "NTFS",
                0,
                &make_scan(vec![
                    dir_entry(1, None, &excluded.drive_root()),
                    dir_entry(2, Some(1), "Docs"),
                    dir_entry(10, Some(2), "A"),
                    dir_entry(11, Some(10), "B"),
                    file_entry(20, 11, "f.txt", 1024, 4096),
                ]),
                &DiffConfig::default(),
                Some(UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 10,
                }),
            )
            .unwrap();

        // Dir A (fid 10) moves into the excluded dir. Child dir B (fid 11) is UNTOUCHED
        // (not in batch_dirs). File f.txt (fid 20) inside B is modified, and another tracked
        // file g.txt (fid 21) is deleted inside the excluded dir.
        let touched = vec![
            UsnTouchedItem {
                file_id: fid(10),
                parent_file_id: Some(excluded.file_id),
                name: "A".into(),
                is_deleted: false,
                was_renamed: true,
                live_stat: Some(dir_entry_in(10, excluded.file_id, "A")),
            },
            UsnTouchedItem {
                file_id: fid(20),
                parent_file_id: Some(fid(11)),
                name: "f.txt".into(),
                is_deleted: false,
                was_renamed: false,
                live_stat: Some(file_entry(20, 11, "f.txt", 2048, 4096)),
            },
            // Tracked file deleted inside excluded path MUST keep is_deleted = true (no ghost row!).
            UsnTouchedItem {
                file_id: fid(20),
                parent_file_id: Some(excluded.file_id),
                name: "f.txt".into(),
                is_deleted: true,
                was_renamed: false,
                live_stat: None,
            },
        ];

        let filtered = store.filter_excluded_usn_items(
            vol_id,
            touched,
            &[excluded.path.replace('\\', "/")],
            |id| excluded.resolve(id),
        ).unwrap();
        // All 3 items resolve under the excluded dir and have active DB entities -> all retired as deleted.
        assert_eq!(filtered.len(), 3);
        assert!(filtered.iter().all(|i| i.is_deleted));

        drop(store);
        cleanup_db(&db_path);
    }

    #[test]
    fn incremental_delete_dir_with_unaccounted_descendants_triggers_fallback() {
        let db_path = temp_db("del_dir_ghost");
        let (mut store, _) = FsStore::open(&db_path).unwrap();
        let (vol_id, _) = store
            .commit_full_snapshot_for_mount(
                "E:\\",
                "NTFS",
                0,
                &make_scan(vec![
                    dir_entry(1, None, "E:\\"),
                    dir_entry(2, Some(1), "tracked_dir"),
                    file_entry(3, 2, "child.txt", 1024, 4096),
                ]),
                &DiffConfig::default(),
                Some(UsnJournalCursor {
                    journal_id: 4,
                    next_usn: 100,
                }),
            )
            .unwrap();

        // Only tracked_dir (fid 2) is marked deleted; child.txt (fid 3) is NOT in the batch.
        let err = store
            .commit_incremental_snapshot(
                vol_id,
                UsnJournalCursor {
                    journal_id: 4,
                    next_usn: 120,
                },
                &[UsnTouchedItem {
                    file_id: fid(2),
                    parent_file_id: Some(fid(1)),
                    name: "tracked_dir".into(),
                    is_deleted: true,
                    was_renamed: false,
                    live_stat: None,
                }],
            )
            .unwrap_err();
        assert!(err.downcast_ref::<IncrementalFallbackRequired>().is_some());

        // Cursor must NOT have advanced and DB remains consistent (no partial close).
        let last = store.get_last_usn_state(vol_id).unwrap().unwrap();
        assert_eq!(last.cursor.unwrap().next_usn, 100);
        assert!(store.has_active_entity_by_fid(vol_id, fid(2)).unwrap());
        assert!(store.has_active_entity_by_fid(vol_id, fid(3)).unwrap());

        drop(store);
        cleanup_db(&db_path);
    }

    #[cfg(windows)]
    #[test]
    fn filter_excluded_usn_items_handles_depth_over_128() {
        let db_path = temp_db("deep_150");
        let (mut store, _) = FsStore::open(&db_path).unwrap();
        let excluded = RealDir::create("deep_150");

        // Build a 150-level chain under the excluded dir (omitted from DB).
        let (vol_id, _) = store
            .commit_full_snapshot_for_mount(
                &excluded.drive_root(),
                "NTFS",
                0,
                &make_scan(vec![dir_entry(1, None, &excluded.drive_root())]),
                &DiffConfig::default(),
                Some(UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 10,
                }),
            )
            .unwrap();

        let mut touched = Vec::new();
        let depth = 150i64;
        for level in 0..depth {
            let parent = if level == 0 { excluded.file_id } else { fid(100 + level - 1) };
            let cur = 100 + level;
            let name = format!("d{}", level);
            touched.push(UsnTouchedItem {
                file_id: fid(cur),
                parent_file_id: Some(parent),
                name: name.clone(),
                is_deleted: false,
                was_renamed: false,
                live_stat: Some(dir_entry_in(cur, parent, &name)),
            });
        }
        touched.push(UsnTouchedItem {
            file_id: fid(999),
            parent_file_id: Some(fid(100 + depth - 1)),
            name: "deep_file.tmp".into(),
            is_deleted: false,
            was_renamed: false,
            live_stat: Some(file_entry(999, 100 + depth - 1, "deep_file.tmp", 64, 4096)),
        });

        let filtered = store.filter_excluded_usn_items(
            vol_id,
            touched,
            std::slice::from_ref(&excluded.path),
            |id| excluded.resolve(id),
        ).unwrap();
        assert!(
            filtered.is_empty(),
            "expected all 150-level nested excluded items to be filtered, got {}",
            filtered.len()
        );

        drop(store);
        cleanup_db(&db_path);
    }

    #[cfg(windows)]
    #[test]
    fn filter_excluded_usn_items_caches_intermediates_and_cycles() {
        let db_path = temp_db("cache_intermediates_cycles");
        let (mut store, _) = FsStore::open(&db_path).unwrap();
        let excluded = RealDir::create("cache_intermediates_cycles");

        let (vol_id, _) = store
            .commit_full_snapshot_for_mount(
                &excluded.drive_root(),
                "NTFS",
                0,
                &make_scan(vec![dir_entry(1, None, &excluded.drive_root())]),
                &DiffConfig::default(),
                Some(UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 10,
                }),
            )
            .unwrap();

        // 600-level deep chain under the excluded dir, plus files at every level
        // to ensure intermediate ancestors are cached (if not, os_dir_resolver would be called
        // hundreds of times instead of once for the excluded dir).
        let depth = 600i64;
        let mut touched = Vec::new();
        // Push bottom-up so deepest node triggers the walk first.
        for level in (0..depth).rev() {
            let parent = if level == 0 { excluded.file_id } else { fid(100 + level - 1) };
            let cur = 100 + level;
            let name = format!("d{}", level);
            touched.push(UsnTouchedItem {
                file_id: fid(cur),
                parent_file_id: Some(parent),
                name: name.clone(),
                is_deleted: false,
                was_renamed: false,
                live_stat: Some(dir_entry_in(cur, parent, &name)),
            });
            touched.push(UsnTouchedItem {
                file_id: fid(10_000 + level),
                parent_file_id: Some(fid(cur)),
                name: "f.tmp".into(),
                is_deleted: false,
                was_renamed: false,
                live_stat: Some(file_entry(10_000 + level, cur, "f.tmp", 16, 4096)),
            });
        }
        // Also add a cycle (50000 -> 50001 -> 50000) with multiple child items referencing it.
        touched.push(UsnTouchedItem {
            file_id: fid(50_000),
            parent_file_id: Some(fid(50_001)),
            name: "cyc_a".into(),
            is_deleted: false,
            was_renamed: false,
            live_stat: Some(dir_entry(50_000, Some(50_001), "cyc_a")),
        });
        touched.push(UsnTouchedItem {
            file_id: fid(50_001),
            parent_file_id: Some(fid(50_000)),
            name: "cyc_b".into(),
            is_deleted: false,
            was_renamed: false,
            live_stat: Some(dir_entry(50_001, Some(50_000), "cyc_b")),
        });
        touched.push(UsnTouchedItem {
            file_id: fid(50_002),
            parent_file_id: Some(fid(50_000)),
            name: "in_cyc_1.txt".into(),
            is_deleted: false,
            was_renamed: false,
            live_stat: Some(file_entry(50_002, 50_000, "in_cyc_1.txt", 10, 4096)),
        });
        touched.push(UsnTouchedItem {
            file_id: fid(50_003),
            parent_file_id: Some(fid(50_001)),
            name: "in_cyc_2.txt".into(),
            is_deleted: false,
            was_renamed: false,
            live_stat: Some(file_entry(50_003, 50_001, "in_cyc_2.txt", 10, 4096)),
        });

        let mut os_calls: HashMap<FileId128, usize> = HashMap::new();
        let filtered = store.filter_excluded_usn_items(
            vol_id,
            touched,
            std::slice::from_ref(&excluded.path),
            |id| {
                *os_calls.entry(id).or_default() += 1;
                excluded.resolve(id)
            },
        ).unwrap();
        // Every excluded item is dropped; only the 4 cyclic items remain unresolved.
        assert_eq!(filtered.len(), 4);
        assert_eq!(os_calls.get(&excluded.file_id).copied().unwrap_or(0), 1);
        assert_eq!(os_calls.get(&fid(50_000)).copied().unwrap_or(0), 0);
        assert_eq!(os_calls.get(&fid(50_001)).copied().unwrap_or(0), 0);

        drop(store);
        cleanup_db(&db_path);
    }

    #[test]
    fn incremental_delete_subtree_over_1024_levels_avoids_double_subtract() {
        let db_path = temp_db("delete_deep_1100");
        let (mut store, _) = FsStore::open(&db_path).unwrap();

        let depth = 1_100i64;
        let mut entries = vec![
            dir_entry(1, None, "E:\\"),
            file_entry(2, 1, "keep.txt", 500, 4096),
        ];
        for level in 0..depth {
            let parent = if level == 0 { 1 } else { 100 + level - 1 };
            let cur = 100 + level;
            entries.push(dir_entry(cur, Some(parent), &format!("d{}", level)));
        }
        entries.push(file_entry(
            99_999,
            100 + depth - 1,
            "deep.bin",
            1_234,
            4_096,
        ));

        let (vol_id, _) = store
            .commit_full_snapshot_for_mount(
                "E:\\",
                "NTFS",
                0,
                &make_scan(entries),
                &DiffConfig::default(),
                Some(UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 10,
                }),
            )
            .unwrap();

        let mut deleted = Vec::new();
        for level in 0..depth {
            let parent = if level == 0 { 1 } else { 100 + level - 1 };
            let cur = 100 + level;
            deleted.push(UsnTouchedItem {
                file_id: fid(cur),
                parent_file_id: Some(fid(parent)),
                name: format!("d{}", level),
                is_deleted: true,
                was_renamed: false,
                live_stat: None,
            });
        }
        deleted.push(UsnTouchedItem {
            file_id: fid(99_999),
            parent_file_id: Some(fid(100 + depth - 1)),
            name: "deep.bin".into(),
            is_deleted: true,
            was_renamed: false,
            live_stat: None,
        });

        let summary = store
            .commit_incremental_snapshot(
                vol_id,
                UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 20,
                },
                &deleted,
            )
            .unwrap();
        assert_eq!(summary.total_logical_bytes, 500);
        assert_eq!(summary.total_alloc_bytes, 4096);

        let (snap_files, snap_dirs, snap_l, snap_a): (i64, i64, i64, i64) = store
            .conn
            .query_row(
                "SELECT total_files, total_dirs, total_logical_bytes, total_alloc_bytes
                 FROM snapshots WHERE snap_id = ?1",
                params![summary.snap_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();
        assert_eq!((snap_files, snap_dirs, snap_l, snap_a), (1, 1, 500, 4096));

        let (root_l, root_a, root_fc, root_dc): (i64, i64, i64, i64) = store
            .conn
            .query_row(
                "SELECT ev.logical_size, ev.alloc_size, ev.file_count, ev.dir_count
                 FROM entities e
                 JOIN entity_versions ev ON ev.entity_id = e.entity_id
                 WHERE e.volume_id = ?1 AND e.file_id_lo = 1 AND ev.valid_to_seq IS NULL",
                params![vol_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();
        assert_eq!((root_l, root_a, root_fc, root_dc), (500, 4096, 1, 0));

        drop(store);
        cleanup_db(&db_path);
    }

    #[test]
    fn incremental_cyclic_in_batch_dir_moves_trigger_fallback_without_corruption() {
        let db_path = temp_db("cyclic_move");
        let (mut store, _) = FsStore::open(&db_path).unwrap();

        let (vol_id, _) = store
            .commit_full_snapshot_for_mount(
                "E:\\",
                "NTFS",
                0,
                &make_scan(vec![
                    dir_entry(1, None, "E:\\"),
                    dir_entry(2, Some(1), "dir_a"),
                    dir_entry(3, Some(1), "dir_b"),
                    file_entry(4, 2, "inside_a.bin", 100, 4096),
                ]),
                &DiffConfig::default(),
                Some(UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 10,
                }),
            )
            .unwrap();

        // Cyclic move: dir_a -> under dir_b, dir_b -> under dir_a, plus a file delta inside dir_a.
        let touched = vec![
            UsnTouchedItem {
                file_id: fid(2),
                parent_file_id: Some(fid(3)),
                name: "dir_a".into(),
                is_deleted: false,
                was_renamed: false,
                live_stat: Some(dir_entry(2, Some(3), "dir_a")),
            },
            UsnTouchedItem {
                file_id: fid(3),
                parent_file_id: Some(fid(2)),
                name: "dir_b".into(),
                is_deleted: false,
                was_renamed: false,
                live_stat: Some(dir_entry(3, Some(2), "dir_b")),
            },
            UsnTouchedItem {
                file_id: fid(4),
                parent_file_id: Some(fid(2)),
                name: "inside_a.bin".into(),
                is_deleted: false,
                was_renamed: false,
                live_stat: Some(file_entry(4, 2, "inside_a.bin", 250, 4096)),
            },
        ];

        let err = store
            .commit_incremental_snapshot(
                vol_id,
                UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 20,
                },
                &touched,
            )
            .unwrap_err();
        assert!(
            err.downcast_ref::<IncrementalFallbackRequired>().is_some(),
            "expected IncrementalFallbackRequired, got: {err}"
        );

        // Also verify a zero-delta cyclic move rolls back cleanly without committing a cycle.
        let zero_delta_cycle = &touched[..2];
        let err2 = store
            .commit_incremental_snapshot(
                vol_id,
                UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 25,
                },
                zero_delta_cycle,
            )
            .unwrap_err();
        assert!(
            err2.downcast_ref::<IncrementalFallbackRequired>().is_some(),
            "expected IncrementalFallbackRequired for zero-delta cycle, got: {err2}"
        );

        // USN cursor must not advance and both dirs must still sit directly under E:\.
        let last = store.get_last_usn_state(vol_id).unwrap().unwrap();
        assert_eq!(last.cursor.unwrap().next_usn, 10);
        assert_eq!(
            store.lookup_active_dir_step(vol_id, fid(2)).unwrap(),
            Some((Some(fid(1)), "dir_a".to_string()))
        );
        assert_eq!(
            store.lookup_active_dir_step(vol_id, fid(3)).unwrap(),
            Some((Some(fid(1)), "dir_b".to_string()))
        );

        drop(store);
        cleanup_db(&db_path);
    }

    #[cfg(windows)]
    #[test]
    fn filter_excluded_usn_items_does_not_poison_shallow_ancestors_on_depth_cap() {
        let db_path = temp_db("depth_cap_no_poison");
        let (mut store, _) = FsStore::open(&db_path).unwrap();
        let excluded = RealDir::create("depth_cap_no_poison");

        let (vol_id, _) = store
            .commit_full_snapshot_for_mount(
                &excluded.drive_root(),
                "NTFS",
                0,
                &make_scan(vec![dir_entry(1, None, &excluded.drive_root())]),
                &DiffConfig::default(),
                Some(UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 10,
                }),
            )
            .unwrap();

        // Build a 32,768-dir chain under the excluded dir.
        // `too_deep.tmp` walks all 32,768 dirs (so fid(100) IS inside `walked`) and hits
        // the cap on the excluded dir at step 32,769; `shallow_excluded.tmp` immediately follows
        // to prove fid(100) was NOT poisoned.
        let depth = 32_768i64;
        let mut touched = Vec::with_capacity(depth as usize + 2);
        touched.push(UsnTouchedItem {
            file_id: fid(99_999),
            parent_file_id: Some(fid(100 + depth - 1)),
            name: "too_deep.tmp".into(),
            is_deleted: false,
            was_renamed: false,
            live_stat: Some(file_entry(99_999, 100 + depth - 1, "too_deep.tmp", 10, 4096)),
        });
        touched.push(UsnTouchedItem {
            file_id: fid(88_888),
            parent_file_id: Some(fid(100)),
            name: "shallow_excluded.tmp".into(),
            is_deleted: false,
            was_renamed: false,
            live_stat: Some(file_entry(88_888, 100, "shallow_excluded.tmp", 10, 4096)),
        });
        for level in 0..depth {
            let parent = if level == 0 { excluded.file_id } else { fid(100 + level - 1) };
            let cur = 100 + level;
            let name = format!("d{}", level);
            touched.push(UsnTouchedItem {
                file_id: fid(cur),
                parent_file_id: Some(parent),
                name: name.clone(),
                is_deleted: false,
                was_renamed: false,
                live_stat: Some(dir_entry_in(cur, parent, &name)),
            });
        }

        let filtered = store.filter_excluded_usn_items(
            vol_id,
            touched,
            std::slice::from_ref(&excluded.path),
            |id| excluded.resolve(id),
        ).unwrap();
        // `shallow_excluded.tmp` must still be excluded because fid(100) wasn't poisoned.
        assert!(
            !filtered.iter().any(|i| i.file_id == fid(88_888)),
            "shallow excluded file bypassed exclusion due to poisoned ancestor cache"
        );
        // The too-deep leaf stays unresolved (so incremental commits fall back safely).
        assert!(filtered.iter().any(|i| i.file_id == fid(99_999)));

        drop(store);
        cleanup_db(&db_path);
    }

    #[cfg(windows)]
    #[test]
    fn filter_excluded_usn_items_handles_multiple_deepest_first_over_32768() {
        let db_path = temp_db("deepest_first_multi");
        let (mut store, _) = FsStore::open(&db_path).unwrap();
        let excluded = RealDir::create("deepest_first_multi");

        let (vol_id, _) = store
            .commit_full_snapshot_for_mount(
                &excluded.drive_root(),
                "NTFS",
                0,
                &make_scan(vec![dir_entry(1, None, &excluded.drive_root())]),
                &DiffConfig::default(),
                Some(UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 10,
                }),
            )
            .unwrap();

        // 32,780-level chain with 10 deepest-first leaves (>32,768) plus a shallow excluded file.
        let depth = 32_780i64;
        let mut touched = Vec::with_capacity(depth as usize + 12);
        for k in 0..10i64 {
            let parent = 100 + depth - 1 - k;
            let leaf_fid = 200_000 + k;
            touched.push(UsnTouchedItem {
                file_id: fid(leaf_fid),
                parent_file_id: Some(fid(parent)),
                name: format!("deep_{k}.tmp"),
                is_deleted: false,
                was_renamed: false,
                live_stat: Some(file_entry(leaf_fid, parent, &format!("deep_{k}.tmp"), 8, 4096)),
            });
        }
        touched.push(UsnTouchedItem {
            file_id: fid(88_888),
            parent_file_id: Some(fid(100)),
            name: "shallow_excluded.tmp".into(),
            is_deleted: false,
            was_renamed: false,
            live_stat: Some(file_entry(88_888, 100, "shallow_excluded.tmp", 8, 4096)),
        });
        for level in 0..depth {
            let parent = if level == 0 { excluded.file_id } else { fid(100 + level - 1) };
            let cur = 100 + level;
            let name = format!("d{}", level);
            touched.push(UsnTouchedItem {
                file_id: fid(cur),
                parent_file_id: Some(parent),
                name: name.clone(),
                is_deleted: false,
                was_renamed: false,
                live_stat: Some(dir_entry_in(cur, parent, &name)),
            });
        }

        let filtered = store.filter_excluded_usn_items(
            vol_id,
            touched,
            std::slice::from_ref(&excluded.path),
            |id| excluded.resolve(id),
        ).unwrap();
        assert!(!filtered.iter().any(|i| i.file_id == fid(88_888)));
        for k in 0..10i64 {
            assert!(filtered.iter().any(|i| i.file_id == fid(200_000 + k)));
        }

        drop(store);
        cleanup_db(&db_path);
    }

    #[test]
    fn incremental_moved_dir_combined_depth_over_32768_triggers_fallback() {
        let db_path = temp_db("move_combined_depth");
        let (mut store, _) = FsStore::open(&db_path).unwrap();

        // Build a 33,000-dir chain directly in SQLite so the test runs in <1s:
        // root(1) -> d0(100) -> ... -> d32999(33099), plus sibling anchor(2).
        let (vol_id, _) = store
            .commit_full_snapshot_for_mount(
                "E:\\",
                "NTFS",
                0,
                &make_scan(vec![
                    dir_entry(1, None, "E:\\"),
                    dir_entry(2, Some(1), "anchor"),
                ]),
                &DiffConfig::default(),
                Some(UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 10,
                }),
            )
            .unwrap();

        let total_dirs = 33_000i64;
        {
            let tx = store.conn.unchecked_transaction().unwrap();
            let mut ins_e = tx
                .prepare(
                    "INSERT INTO entities (volume_id, file_id_hi, file_id_lo, is_dir, first_seen_seq)
                     VALUES (?1, 0, ?2, 1, 1)",
                )
                .unwrap();
            let mut ins_v = tx
                .prepare(
                    "INSERT INTO entity_versions
                     (entity_id, volume_id, parent_entity_id, name, ext_id, logical_size, alloc_size,
                      file_count, dir_count, mtime_ns, ctime_ns, attributes, reparse_tag,
                      hard_link_count, is_partial, valid_from_seq, valid_to_seq)
                     VALUES (?1, ?2, ?3, ?4, NULL, 0, 0, 0, 0, 0, 0, 16, 0, 1, 0, 1, NULL)",
                )
                .unwrap();
            let mut prev_eid = 1i64; // root entity_id
            for i in 0..total_dirs {
                let fid_lo = 100 + i;
                ins_e.execute(params![vol_id, fid_lo]).unwrap();
                let eid = tx.last_insert_rowid();
                ins_v
                    .execute(params![eid, vol_id, prev_eid, format!("d{i}")])
                    .unwrap();
                prev_eid = eid;
            }
            drop(ins_e);
            drop(ins_v);
            tx.commit().unwrap();
        }

        // Move A = d19999 (depth ~20,001, renamed in place so it enters moved_dir_eids via parent swap?
        // Actually move A under d19998's parent d19997 so A is moved at depth 20,000),
        // then move B = d32999 (no parent change -> force move from d32998 to d32997? Wait:
        // d32999 sits at combined depth 33,000 > 32,768 beneath A!).
        let mid_idx = 19_999i64;
        let leaf_idx = total_dirs - 1;
        let touched = vec![
            UsnTouchedItem {
                file_id: fid(100 + mid_idx),
                parent_file_id: Some(fid(100 + mid_idx - 2)),
                name: "mid_moved".into(),
                is_deleted: false,
                was_renamed: false,
                live_stat: Some(dir_entry(100 + mid_idx, Some(100 + mid_idx - 2), "mid_moved")),
            },
            UsnTouchedItem {
                file_id: fid(100 + leaf_idx),
                parent_file_id: Some(fid(100 + leaf_idx - 2)),
                name: "leaf_moved".into(),
                is_deleted: false,
                was_renamed: false,
                live_stat: Some(dir_entry(100 + leaf_idx, Some(100 + leaf_idx - 2), "leaf_moved")),
            },
        ];

        let err = store
            .commit_incremental_snapshot(
                vol_id,
                UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 20,
                },
                &touched,
            )
            .unwrap_err();
        assert!(
            err.downcast_ref::<IncrementalFallbackRequired>().is_some(),
            "expected IncrementalFallbackRequired on combined move depth > 32768, got: {err}"
        );

        drop(store);
        cleanup_db(&db_path);
    }

    #[test]
    fn incremental_deleted_combined_depth_over_32768_triggers_fallback() {
        let db_path = temp_db("delete_combined_depth");
        let (mut store, _) = FsStore::open(&db_path).unwrap();

        let (vol_id, _) = store
            .commit_full_snapshot_for_mount(
                "E:\\",
                "NTFS",
                0,
                &make_scan(vec![dir_entry(1, None, "E:\\")]),
                &DiffConfig::default(),
                Some(UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 10,
                }),
            )
            .unwrap();

        // Build a 33,000-dir chain directly in SQLite: root(1) -> d0(100) -> ... -> d32999(33099).
        let total_dirs = 33_000i64;
        {
            let tx = store.conn.unchecked_transaction().unwrap();
            let mut ins_e = tx
                .prepare(
                    "INSERT INTO entities (volume_id, file_id_hi, file_id_lo, is_dir, first_seen_seq)
                     VALUES (?1, 0, ?2, 1, 1)",
                )
                .unwrap();
            let mut ins_v = tx
                .prepare(
                    "INSERT INTO entity_versions
                     (entity_id, volume_id, parent_entity_id, name, ext_id, logical_size, alloc_size,
                      file_count, dir_count, mtime_ns, ctime_ns, attributes, reparse_tag,
                      hard_link_count, is_partial, valid_from_seq, valid_to_seq)
                     VALUES (?1, ?2, ?3, ?4, NULL, 0, 0, 0, 0, 0, 0, 16, 0, 1, 0, 1, NULL)",
                )
                .unwrap();
            let mut prev_eid = 1i64;
            for i in 0..total_dirs {
                let fid_lo = 100 + i;
                ins_e.execute(params![vol_id, fid_lo]).unwrap();
                let eid = tx.last_insert_rowid();
                ins_v
                    .execute(params![eid, vol_id, prev_eid, format!("d{i}")])
                    .unwrap();
                prev_eid = eid;
            }
            drop(ins_e);
            drop(ins_v);
            tx.commit().unwrap();
        }

        // Delete M = d19999 through L = d32999 so M is processed BEFORE L (combined depth 33,001 > 32,768).
        let deleted: Vec<UsnTouchedItem> = (19_999i64..total_dirs)
            .map(|i| UsnTouchedItem {
                file_id: fid(100 + i),
                parent_file_id: Some(fid(if i == 0 { 1 } else { 100 + i - 1 })),
                name: format!("d{i}"),
                is_deleted: true,
                was_renamed: false,
                live_stat: None,
            })
            .collect();

        let err = store
            .commit_incremental_snapshot(
                vol_id,
                UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 20,
                },
                &deleted,
            )
            .unwrap_err();
        assert!(
            err.downcast_ref::<IncrementalFallbackRequired>().is_some(),
            "expected IncrementalFallbackRequired on combined delete depth > 32768, got: {err}"
        );

        drop(store);
        cleanup_db(&db_path);
    }

    #[test]
    fn incremental_duplicate_deleted_items_emit_single_event_and_subtract_once() {
        let db_path = temp_db("dup_deleted");
        let (mut store, _) = FsStore::open(&db_path).unwrap();

        let (vol_id, _) = store
            .commit_full_snapshot_for_mount(
                "E:\\",
                "NTFS",
                0,
                &make_scan(vec![
                    dir_entry(1, None, "E:\\"),
                    file_entry(2, 1, "keep.txt", 500, 4096),
                    file_entry(3, 1, "gone.bin", 300, 4096),
                ]),
                &DiffConfig::default(),
                Some(UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 10,
                }),
            )
            .unwrap();

        let dup_del = vec![
            UsnTouchedItem {
                file_id: fid(3),
                parent_file_id: Some(fid(1)),
                name: "gone.bin".into(),
                is_deleted: true,
                was_renamed: false,
                live_stat: None,
            },
            UsnTouchedItem {
                file_id: fid(3),
                parent_file_id: Some(fid(1)),
                name: "gone.bin".into(),
                is_deleted: true,
                was_renamed: false,
                live_stat: None,
            },
        ];

        let summary = store
            .commit_incremental_snapshot(
                vol_id,
                UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 20,
                },
                &dup_del,
            )
            .unwrap();
        assert_eq!(summary.change_events_materialized, 2);
        assert_eq!(summary.total_logical_bytes, 500);
        assert_eq!(summary.total_alloc_bytes, 4096);

        let del_ev_count: i64 = store
            .conn
            .query_row(
                "SELECT COUNT(*) FROM change_events WHERE snap_id = ?1 AND change_type = 'DELETED'",
                params![summary.snap_id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(del_ev_count, 1);

        let (root_l, root_a, root_fc, root_dc): (i64, i64, i64, i64) = store
            .conn
            .query_row(
                "SELECT ev.logical_size, ev.alloc_size, ev.file_count, ev.dir_count
                 FROM entities e
                 JOIN entity_versions ev ON ev.entity_id = e.entity_id
                 WHERE e.volume_id = ?1 AND e.file_id_lo = 1 AND ev.valid_to_seq IS NULL",
                params![vol_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();
        assert_eq!((root_l, root_a, root_fc, root_dc), (500, 4096, 1, 0));

        drop(store);
        cleanup_db(&db_path);
    }

    #[cfg(windows)]
    #[test]
    fn filter_excluded_usn_items_strips_extended_prefix_when_counting_segments() {
        let db_path = temp_db("ext_prefix_seg");
        let (mut store, _) = FsStore::open(&db_path).unwrap();
        let excluded_parent = RealDir::create("ext_prefix_seg");

        let (vol_id, _) = store
            .commit_full_snapshot_for_mount(
                &excluded_parent.drive_root(),
                "NTFS",
                0,
                &make_scan(vec![dir_entry(1, None, &excluded_parent.drive_root())]),
                &DiffConfig::default(),
                Some(UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 10,
                }),
            )
            .unwrap();

        let touched = vec![UsnTouchedItem {
            file_id: fid(99),
            parent_file_id: Some(excluded_parent.file_id),
            name: "b".into(),
            is_deleted: false,
            was_renamed: false,
            live_stat: Some(file_entry_in(99, excluded_parent.file_id, "b", 10, 4096)),
        }];

        let filtered = store.filter_excluded_usn_items(
            vol_id,
            touched,
            &[format!("\\\\?\\{}\\b", excluded_parent.path)],
            |id| excluded_parent.resolve(id),
        ).unwrap();
        assert!(
            filtered.is_empty(),
            "expected an exclude path with the \\\\?\\ prefix to match the item's plain path"
        );

        drop(store);
        cleanup_db(&db_path);
    }

    #[test]
    fn incremental_duplicate_live_items_prevent_inverted_scd2_ranges() {
        let db_path = temp_db("dup_live_scd2");
        let (mut store, _) = FsStore::open(&db_path).unwrap();

        let (vol_id, _) = store
            .commit_full_snapshot_for_mount(
                "E:\\",
                "NTFS",
                0,
                &make_scan(vec![
                    dir_entry(1, None, "E:\\"),
                    file_entry(2, 1, "doc.bin", 100, 4096),
                ]),
                &DiffConfig::default(),
                Some(UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 10,
                }),
            )
            .unwrap();

        // Case 1: duplicate live items with identical (file_id, parent_file_id, name) coalesce cleanly.
        let same_key = vec![
            UsnTouchedItem {
                file_id: fid(2),
                parent_file_id: Some(fid(1)),
                name: "doc.bin".into(),
                is_deleted: false,
                was_renamed: false,
                live_stat: Some(file_entry(2, 1, "doc.bin", 200, 4096)),
            },
            UsnTouchedItem {
                file_id: fid(2),
                parent_file_id: Some(fid(1)),
                name: "doc.bin".into(),
                is_deleted: false,
                was_renamed: false,
                live_stat: Some(file_entry(2, 1, "doc.bin", 350, 4096)),
            },
        ];
        let summary = store
            .commit_incremental_snapshot(
                vol_id,
                UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 20,
                },
                &same_key,
            )
            .unwrap();
        assert_eq!(summary.change_events_materialized, 2);
        assert_eq!(summary.total_logical_bytes, 350);

        let inverted: i64 = store
            .conn
            .query_row(
                "SELECT COUNT(*) FROM entity_versions
                 WHERE valid_to_seq IS NOT NULL AND valid_to_seq < valid_from_seq",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(inverted, 0);

        // Case 2: duplicate live items for the same file_id with different names trigger fallback
        // instead of closing a version with valid_from_seq == next_seq.
        let diff_names = vec![
            UsnTouchedItem {
                file_id: fid(2),
                parent_file_id: Some(fid(1)),
                name: "doc_r1.bin".into(),
                is_deleted: false,
                was_renamed: true,
                live_stat: Some(file_entry(2, 1, "doc_r1.bin", 400, 4096)),
            },
            UsnTouchedItem {
                file_id: fid(2),
                parent_file_id: Some(fid(1)),
                name: "doc_r2.bin".into(),
                is_deleted: false,
                was_renamed: true,
                live_stat: Some(file_entry(2, 1, "doc_r2.bin", 450, 4096)),
            },
        ];
        let err = store
            .commit_incremental_snapshot(
                vol_id,
                UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 30,
                },
                &diff_names,
            )
            .unwrap_err();
        assert!(
            err.downcast_ref::<IncrementalFallbackRequired>().is_some(),
            "expected IncrementalFallbackRequired on duplicate live mutation, got: {err}"
        );

        let inverted_after: i64 = store
            .conn
            .query_row(
                "SELECT COUNT(*) FROM entity_versions
                 WHERE valid_to_seq IS NOT NULL AND valid_to_seq < valid_from_seq",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(inverted_after, 0);

        drop(store);
        cleanup_db(&db_path);
    }

    #[test]
    fn incremental_moved_or_deleted_dir_with_hardlink_descendant_triggers_fallback() {
        let db_path = temp_db("dir_hl_fallback");
        let (mut store, _) = FsStore::open(&db_path).unwrap();

        let mut hl_a = file_entry(10, 2, "hl_a.bin", 4096, 4096);
        hl_a.hard_link_count = 2;
        let mut hl_b = file_entry(10, 3, "hl_b.bin", 4096, 4096);
        hl_b.hard_link_count = 2;

        let (vol_id, _) = store
            .commit_full_snapshot_for_mount(
                "E:\\",
                "NTFS",
                0,
                &make_scan(vec![
                    dir_entry(1, None, "E:\\"),
                    dir_entry(2, Some(1), "src"),
                    dir_entry(3, Some(1), "dst"),
                    dir_entry(4, Some(2), "sub"),
                    hl_a,
                    hl_b,
                ]),
                &DiffConfig::default(),
                Some(UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 10,
                }),
            )
            .unwrap();

        // Moving `src` under `dst` or `sub`? Actually moving `src` (fid 2) under `dst` (fid 3)
        // when `src` contains `hl_a.bin` (sibling of `dst\hl_b.bin`) must trigger fallback!
        let err = store
            .commit_incremental_snapshot(
                vol_id,
                UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 20,
                },
                &[UsnTouchedItem {
                    file_id: fid(2),
                    parent_file_id: Some(fid(3)),
                    name: "src".into(),
                    is_deleted: false,
                    was_renamed: true,
                    live_stat: Some(dir_entry(2, Some(3), "src")),
                }],
            )
            .unwrap_err();
        assert!(err.downcast_ref::<IncrementalFallbackRequired>().is_some());

        drop(store);
        cleanup_db(&db_path);
    }

    #[test]
    fn incremental_unrecognized_renamed_dir_and_stale_baseline_trigger_fallback() {
        let db_path = temp_db("unrec_dir_and_stale");
        let (mut store, _) = FsStore::open(&db_path).unwrap();

        let (vol_id, sum) = store
            .commit_full_snapshot_for_mount(
                "E:\\",
                "NTFS",
                0,
                &make_scan(vec![dir_entry(1, None, "E:\\")]),
                &DiffConfig::default(),
                Some(UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 10,
                }),
            )
            .unwrap();

        // Unrecognized directory arriving with was_renamed=true must trigger fallback.
        let err = store
            .commit_incremental_snapshot(
                vol_id,
                UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 20,
                },
                &[UsnTouchedItem {
                    file_id: fid(99),
                    parent_file_id: Some(fid(1)),
                    name: "moved_from_excluded".into(),
                    is_deleted: false,
                    was_renamed: true,
                    live_stat: Some(dir_entry(99, Some(1), "moved_from_excluded")),
                }],
            )
            .unwrap_err();
        assert!(err.downcast_ref::<IncrementalFallbackRequired>().is_some());

        // Stale expected_prev cursor must trigger fallback.
        let err2 = store
            .commit_incremental_snapshot_checked(
                vol_id,
                Some((
                    sum.snap_id,
                    UsnJournalCursor {
                        journal_id: 1,
                        next_usn: 999,
                    },
                )),
                UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 1000,
                },
                &[],
            )
            .unwrap_err();
        assert!(err2.downcast_ref::<IncrementalFallbackRequired>().is_some());

        drop(store);
        cleanup_db(&db_path);
    }

    #[test]
    fn incremental_ancestor_dir_change_events_stay_in_sync() {
        let db_path = temp_db("anc_events");
        let (mut store, _) = FsStore::open(&db_path).unwrap();

        let (vol_id, _) = store
            .commit_full_snapshot_for_mount(
                "E:\\",
                "NTFS",
                0,
                &make_scan(vec![
                    dir_entry(1, None, "E:\\"),
                    dir_entry(2, Some(1), "logs"),
                ]),
                &DiffConfig::default(),
                Some(UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 10,
                }),
            )
            .unwrap();

        let summary = store
            .commit_incremental_snapshot(
                vol_id,
                UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 20,
                },
                &[
                    UsnTouchedItem {
                        file_id: fid(3),
                        parent_file_id: Some(fid(2)),
                        name: "new_sub".into(),
                        is_deleted: false,
                        was_renamed: false,
                        live_stat: Some(dir_entry(3, Some(2), "new_sub")),
                    },
                    UsnTouchedItem {
                        file_id: fid(4),
                        parent_file_id: Some(fid(3)),
                        name: "big.log".into(),
                        is_deleted: false,
                        was_renamed: false,
                        live_stat: Some(file_entry(4, 3, "big.log", 1_000_000, 1_000_000)),
                    },
                ],
            )
            .unwrap();

        let events = store
            .query_change_events(summary.snap_id, None, 0, 20, 0)
            .unwrap();
        let new_sub_ev = events
            .iter()
            .find(|e| e.new_name.as_deref() == Some("new_sub"))
            .unwrap();
        assert_eq!(new_sub_ev.delta_alloc, 1_000_000);
        let logs_ev = events
            .iter()
            .find(|e| e.new_name.as_deref() == Some("logs"))
            .unwrap();
        assert_eq!(logs_ev.change_type, "SIZE_INCREASED");
        assert_eq!(logs_ev.delta_alloc, 1_000_000);

        drop(store);
        cleanup_db(&db_path);
    }

    #[test]
    fn incremental_round2_guards_reparse_unresolved_parent_partial_move_and_dir_reclassify() {
        let db_path = temp_db("inc_round2");
        let (mut store, _) = FsStore::open(&db_path).unwrap();

        let mut reparse_dir = dir_entry(2, Some(1), "junction");
        reparse_dir.reparse_tag = 0xA000_0003;
        let sub_dir = dir_entry(3, Some(1), "sub");
        let sub_file = file_entry(4, 3, "tracked.bin", 100, 100);

        let (vol_id, _) = store
            .commit_full_snapshot_for_mount(
                "E:\\",
                "NTFS",
                0,
                &make_scan(vec![
                    dir_entry(1, None, "E:\\"),
                    reparse_dir.clone(),
                    sub_dir.clone(),
                    sub_file.clone(),
                ]),
                &DiffConfig::default(),
                Some(UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 10,
                }),
            )
            .unwrap();

        // Bug #8: child under a reparse directory must fall back.
        let err_reparse = store
            .commit_incremental_snapshot(
                vol_id,
                UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 20,
                },
                &[UsnTouchedItem {
                    file_id: fid(5),
                    parent_file_id: Some(fid(2)),
                    name: "under_junction.txt".into(),
                    is_deleted: false,
                    was_renamed: false,
                    live_stat: Some(file_entry(5, 2, "under_junction.txt", 10, 10)),
                }],
            )
            .unwrap_err();
        assert!(err_reparse.downcast_ref::<IncrementalFallbackRequired>().is_some());

        // Bug #9: deletion supplying an unknown/excluded parent_file_id must fall back.
        let err_del_parent = store
            .commit_incremental_snapshot(
                vol_id,
                UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 21,
                },
                &[UsnTouchedItem {
                    file_id: fid(4),
                    parent_file_id: Some(fid(9999)),
                    name: "tracked.bin".into(),
                    is_deleted: true,
                    was_renamed: false,
                    live_stat: None,
                }],
            )
            .unwrap_err();
        assert!(err_del_parent.downcast_ref::<IncrementalFallbackRequired>().is_some());

        // Bug #11: directory whose mtime changed AND child file grew in the same batch must
        // reclassify the directory's event from MODIFIED_META to SIZE_INCREASED.
        let mut sub_meta_changed = sub_dir.clone();
        sub_meta_changed.mtime_ns = 9999;
        let sub_file_grown = file_entry(4, 3, "tracked.bin", 300, 300);
        let summary = store
            .commit_incremental_snapshot(
                vol_id,
                UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 22,
                },
                &[
                    UsnTouchedItem {
                        file_id: fid(3),
                        parent_file_id: Some(fid(1)),
                        name: "sub".into(),
                        is_deleted: false,
                        was_renamed: false,
                        live_stat: Some(sub_meta_changed),
                    },
                    UsnTouchedItem {
                        file_id: fid(4),
                        parent_file_id: Some(fid(3)),
                        name: "tracked.bin".into(),
                        is_deleted: false,
                        was_renamed: false,
                        live_stat: Some(sub_file_grown),
                    },
                ],
            )
            .unwrap();
        let events = store
            .query_change_events(summary.snap_id, None, 0, 20, 0)
            .unwrap();
        let sub_ev = events
            .iter()
            .find(|e| e.new_name.as_deref() == Some("sub"))
            .unwrap();
        assert_eq!(sub_ev.change_type, "SIZE_INCREASED");
        assert_eq!(sub_ev.delta_alloc, 200);

        // Bug #12: moving a partial directory triggers fallback so ancestor completeness is recomputed.
        let partial_scan = diskdrift_platform::ScanOutput {
            entries: vec![
                dir_entry(1, None, "E:\\"),
                dir_entry(10, Some(1), "parent_a"),
                dir_entry(11, Some(1), "parent_b"),
                dir_entry(12, Some(10), "locked"),
            ],
            errors: vec![diskdrift_platform::ScanErrorRecord {
                path: "E:\\parent_a\\locked".into(),
                os_error_code: 5,
                message: "Access is denied".into(),
                dir_file_id: Some(fid(12)),
            }],
            stats: diskdrift_platform::ScanStats {
                files_scanned: 0,
                dirs_scanned: 4,
                access_denied: 1,
                ..Default::default()
            },
            cancelled: false,
        };
        let (vol_id2, _) = store
            .commit_full_snapshot_for_mount(
                "F:\\",
                "NTFS",
                0,
                &partial_scan,
                &DiffConfig::default(),
                Some(UsnJournalCursor {
                    journal_id: 2,
                    next_usn: 10,
                }),
            )
            .unwrap();
        let err_partial_move = store
            .commit_incremental_snapshot(
                vol_id2,
                UsnJournalCursor {
                    journal_id: 2,
                    next_usn: 20,
                },
                &[UsnTouchedItem {
                    file_id: fid(12),
                    parent_file_id: Some(fid(11)),
                    name: "locked".into(),
                    is_deleted: false,
                    was_renamed: true,
                    live_stat: Some(dir_entry(12, Some(11), "locked")),
                }],
            )
            .unwrap_err();
        assert!(err_partial_move
            .downcast_ref::<IncrementalFallbackRequired>()
            .is_some());

        drop(store);
        cleanup_db(&db_path);
    }

    #[test]
    fn incremental_round3_duplicate_path_and_dir_delete_guards() {
        let db_path = temp_db("inc_round3");
        let (mut store, _) = FsStore::open(&db_path).unwrap();

        let (vol_id, _) = store
            .commit_full_snapshot_for_mount(
                "E:\\",
                "NTFS",
                0,
                &make_scan(vec![
                    dir_entry(1, None, "E:\\"),
                    dir_entry(2, Some(1), "empty_dir"),
                    file_entry(3, 1, "dup.txt", 10, 10),
                ]),
                &DiffConfig::default(),
                Some(UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 10,
                }),
            )
            .unwrap();

        // Bug #1: incomplete replacement creating another file at same (parent, name) falls back.
        let err_dup = store
            .commit_incremental_snapshot(
                vol_id,
                UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 20,
                },
                &[UsnTouchedItem {
                    file_id: fid(4),
                    parent_file_id: Some(fid(1)),
                    name: "dup.txt".into(),
                    is_deleted: false,
                    was_renamed: false,
                    live_stat: Some(file_entry(4, 1, "dup.txt", 110, 110)),
                }],
            )
            .unwrap_err();
        assert!(err_dup.downcast_ref::<IncrementalFallbackRequired>().is_some());

        // Bug #2: directory deletion with mismatched parent_file_id or wrong name falls back.
        let err_dir_del = store
            .commit_incremental_snapshot(
                vol_id,
                UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 21,
                },
                &[UsnTouchedItem {
                    file_id: fid(2),
                    parent_file_id: Some(fid(999)),
                    name: "wrong_name".into(),
                    is_deleted: true,
                    was_renamed: false,
                    live_stat: None,
                }],
            )
            .unwrap_err();
        assert!(err_dir_del
            .downcast_ref::<IncrementalFallbackRequired>()
            .is_some());

        // Bug #4: live rootless item triggers fallback.
        let err_rootless = store
            .commit_incremental_snapshot(
                vol_id,
                UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 22,
                },
                &[UsnTouchedItem {
                    file_id: fid(50),
                    parent_file_id: None,
                    name: "orphan.txt".into(),
                    is_deleted: false,
                    was_renamed: false,
                    live_stat: Some(file_entry(50, 1, "orphan.txt", 10, 10)),
                }],
            )
            .unwrap_err();
        assert!(err_rootless
            .downcast_ref::<IncrementalFallbackRequired>()
            .is_some());

        // Bug #10: malformed live record (`is_deleted: false, live_stat: None`) triggers fallback.
        let err_malformed = store
            .commit_incremental_snapshot(
                vol_id,
                UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 23,
                },
                &[UsnTouchedItem {
                    file_id: fid(51),
                    parent_file_id: Some(fid(1)),
                    name: "ghost.txt".into(),
                    is_deleted: false,
                    was_renamed: false,
                    live_stat: None,
                }],
            )
            .unwrap_err();
        assert!(err_malformed
            .downcast_ref::<IncrementalFallbackRequired>()
            .is_some());

        // Bug #6: Unicode-equivalent incremental collision (`Ä.txt` + `ä.txt`) triggers fallback.
        let err_unicode_dup = store
            .commit_incremental_snapshot(
                vol_id,
                UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 24,
                },
                &[
                    UsnTouchedItem {
                        file_id: fid(60),
                        parent_file_id: Some(fid(1)),
                        name: "Ä.txt".into(),
                        is_deleted: false,
                        was_renamed: false,
                        live_stat: Some(file_entry(60, 1, "Ä.txt", 10, 10)),
                    },
                    UsnTouchedItem {
                        file_id: fid(61),
                        parent_file_id: Some(fid(1)),
                        name: "ä.txt".into(),
                        is_deleted: false,
                        was_renamed: false,
                        live_stat: Some(file_entry(61, 1, "ä.txt", 10, 10)),
                    },
                ],
            )
            .unwrap_err();
        assert!(err_unicode_dup
            .downcast_ref::<IncrementalFallbackRequired>()
            .is_some());

        // Bug #5: renaming a tracked directory over (or out of) an exclusion boundary triggers fallback.
        let err_ex_boundary = store
            .filter_excluded_usn_items(
                vol_id,
                vec![UsnTouchedItem {
                    file_id: fid(2),
                    parent_file_id: Some(fid(1)),
                    name: "A".into(),
                    is_deleted: false,
                    was_renamed: true,
                    live_stat: Some(dir_entry(2, Some(1), "A")),
                }],
                &["E:\\A\\skip".to_string()],
                |_| None,
            )
            .unwrap_err();
        assert!(err_ex_boundary
            .downcast_ref::<IncrementalFallbackRequired>()
            .is_some());
        let err_ex_reverse = store
            .filter_excluded_usn_items(
                vol_id,
                vec![UsnTouchedItem {
                    file_id: fid(2),
                    parent_file_id: Some(fid(1)),
                    name: "other_dir".into(),
                    is_deleted: false,
                    was_renamed: true,
                    live_stat: Some(dir_entry(2, Some(1), "other_dir")),
                }],
                &["E:\\empty_dir\\skip".to_string()],
                |_| None,
            )
            .unwrap_err();
        assert!(err_ex_reverse
            .downcast_ref::<IncrementalFallbackRequired>()
            .is_some());

        drop(store);
        cleanup_db(&db_path);
    }

    #[test]
    fn incremental_saturated_subtraction_recomputes_accurately_without_underflow() {
        let db_path = temp_db("sat_sub");
        let (mut store, _) = FsStore::open(&db_path).unwrap();
        let (vol_id, _) = store
            .commit_full_snapshot_for_mount(
                "E:\\",
                "NTFS",
                0,
                &make_scan(vec![
                    dir_entry(1, None, "E:\\"),
                    file_entry(2, 1, "huge.bin", i64::MAX, i64::MAX),
                    file_entry(3, 1, "small.bin", 5, 5),
                ]),
                &DiffConfig::default(),
                Some(UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 10,
                }),
            )
            .unwrap();
        let sum = store
            .commit_incremental_snapshot(
                vol_id,
                UsnJournalCursor {
                    journal_id: 1,
                    next_usn: 20,
                },
                &[UsnTouchedItem {
                    file_id: fid(3),
                    parent_file_id: Some(fid(1)),
                    name: "small.bin".into(),
                    is_deleted: true,
                    was_renamed: false,
                    live_stat: None,
                }],
            )
            .unwrap();
        assert_eq!(sum.total_logical_bytes, i64::MAX);
        assert_eq!(sum.total_alloc_bytes, i64::MAX);
        drop(store);
        cleanup_db(&db_path);
    }
}
