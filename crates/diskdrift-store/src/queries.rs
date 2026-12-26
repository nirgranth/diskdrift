use crate::FsStore;
use anyhow::Result;
use rusqlite::{params, OptionalExtension};
use serde::Serialize;

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct VolumeSummary {
    pub volume_id: i64,
    pub mount_point: String,
    pub fs_type: String,
    pub total_bytes: i64,
    pub snapshot_count: i64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SnapshotTimelinePoint {
    pub snap_id: i64,
    pub snap_seq: i64,
    pub scan_mode: String,
    pub status: String,
    pub completed_at: i64,
    pub total_files: i64,
    pub total_dirs: i64,
    pub total_logical_bytes: i64,
    pub total_alloc_bytes: i64,
    pub access_denied_count: i64,
    pub added_bytes: i64,
    pub removed_bytes: i64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HeatmapNode {
    pub entity_id: i64,
    pub name: String,
    pub is_dir: bool,
    pub old_alloc: i64,
    pub new_alloc: i64,
    pub old_logical: i64,
    pub new_logical: i64,
    pub delta_alloc: i64,
    pub delta_logical: i64,
    pub display_area_bytes: i64,
    pub heatmap_state: String,
    pub pct_change: Option<f64>,
    pub file_count: i64,
    pub is_partial: bool,
}

impl FsStore {
    pub fn list_volumes(&self) -> Result<Vec<VolumeSummary>> {
        let mut stmt = self.conn.prepare(
            "SELECT v.volume_id, v.mount_point, v.fs_type, v.total_bytes,
                    (SELECT COUNT(*) FROM snapshots s WHERE s.volume_id = v.volume_id AND s.status = 'COMPLETED')
             FROM volumes v
             ORDER BY v.mount_point ASC, v.volume_id ASC",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok(VolumeSummary {
                volume_id: r.get(0)?,
                mount_point: r.get(1)?,
                fs_type: r.get(2)?,
                total_bytes: r.get(3)?,
                snapshot_count: r.get(4)?,
            })
        })?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn list_snapshot_timeline(&self, volume_id: i64) -> Result<Vec<SnapshotTimelinePoint>> {
        let mut stmt = self.conn.prepare(
            "WITH ordered AS (
                 SELECT s.snap_id, s.snap_seq, s.scan_mode, s.status,
                        COALESCE(s.completed_at, s.started_at) AS completed_at,
                        s.total_files, s.total_dirs, s.total_logical_bytes,
                        s.total_alloc_bytes, s.access_denied_count,
                        LAG(s.snap_seq) OVER (ORDER BY s.snap_seq ASC) AS prev_seq
                 FROM snapshots s
                 WHERE s.volume_id = ?1 AND s.status = 'COMPLETED'
                 ORDER BY s.snap_seq ASC
             )
             SELECT snap_id, snap_seq, scan_mode, status, completed_at,
                    total_files, total_dirs, total_logical_bytes,
                    total_alloc_bytes, access_denied_count, prev_seq
             FROM ordered",
        )?;
        let raw_rows: Vec<(SnapshotTimelinePoint, Option<i64>)> = stmt
            .query_map(params![volume_id], |r| {
                Ok((
                    SnapshotTimelinePoint {
                        snap_id: r.get(0)?,
                        snap_seq: r.get(1)?,
                        scan_mode: r.get(2)?,
                        status: r.get(3)?,
                        completed_at: r.get(4)?,
                        total_files: r.get(5)?,
                        total_dirs: r.get(6)?,
                        total_logical_bytes: r.get(7)?,
                        total_alloc_bytes: r.get(8)?,
                        access_denied_count: r.get(9)?,
                        added_bytes: 0,
                        removed_bytes: 0,
                    },
                    r.get::<_, Option<i64>>(10)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;

        let mut fid_delta_stmt = self.conn.prepare(
            "WITH touched_fids(file_id_hi, file_id_lo) AS (
                 SELECT DISTINCT e.file_id_hi, e.file_id_lo
                 FROM entity_versions ev
                 JOIN entities e ON e.entity_id = ev.entity_id AND e.is_dir = 0
                 WHERE ev.volume_id = ?1
                   AND (ev.valid_to_seq BETWEEN ?2 AND (?3 - 1)
                        OR ev.valid_from_seq BETWEEN (?2 + 1) AND ?3)
             )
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
                 ), 0) AS curr_alloc
             FROM touched_fids tf",
        )?;

        let mut out = Vec::with_capacity(raw_rows.len());
        for (mut pt, prev_seq_opt) in raw_rows {
            if let Some(prev_seq) = prev_seq_opt {
                let mut added: i128 = 0;
                let mut removed: i128 = 0;
                let rows = fid_delta_stmt.query_map(params![volume_id, prev_seq, pt.snap_seq], |r| {
                    Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?))
                })?;
                for r in rows {
                    let (prev_a, curr_a) = r?;
                    if curr_a > prev_a {
                        added += (curr_a as i128) - (prev_a as i128);
                    } else if curr_a < prev_a {
                        removed += (prev_a as i128) - (curr_a as i128);
                    }
                }
                pt.added_bytes = added.clamp(0, i64::MAX as i128) as i64;
                pt.removed_bytes = removed.clamp(0, i64::MAX as i128) as i64;
            }
            out.push(pt);
        }
        Ok(out)
    }

    fn find_volume_root_at_seq(&self, volume_id: i64, seq: i64) -> Result<Option<i64>> {
        self.conn
            .query_row(
                "SELECT ev.entity_id
                 FROM entity_versions ev
                 JOIN entities e ON e.entity_id = ev.entity_id
                 WHERE ev.volume_id = ?1 AND ev.parent_entity_id IS NULL AND e.is_dir = 1
                   AND ev.valid_from_seq <= ?2 AND (ev.valid_to_seq IS NULL OR ev.valid_to_seq >= ?2)
                 ORDER BY ev.entity_id ASC LIMIT 1",
                params![volume_id, seq],
                |r| r.get(0),
            )
            .optional()
            .map_err(Into::into)
    }

    fn is_dir_root_at_seq(&self, volume_id: i64, dir_entity_id: i64, seq: i64) -> Result<Option<bool>> {
        let parent: Option<Option<i64>> = self
            .conn
            .query_row(
                "SELECT ev.parent_entity_id
                 FROM entity_versions ev
                 JOIN entities e ON e.entity_id = ev.entity_id
                 WHERE ev.volume_id = ?1 AND ev.entity_id = ?2 AND e.is_dir = 1
                   AND ev.valid_from_seq <= ?3 AND (ev.valid_to_seq IS NULL OR ev.valid_to_seq >= ?3)
                 LIMIT 1",
                params![volume_id, dir_entity_id, seq],
                |r| r.get(0),
            )
            .optional()?;
        Ok(parent.map(|p| p.is_none()))
    }

    fn resolve_dir_at_seq(
        &self,
        volume_id: i64,
        dir_entity_id: i64,
        from_seq: i64,
        to_seq: i64,
    ) -> Result<Option<i64>> {
        // Bug #20: if `dir_entity_id` is a volume/scan root (`parent_entity_id IS NULL`) at
        // `from_seq`, ALWAYS map it to the volume root at `to_seq` — never match an older
        // nested subdirectory that happens to share `dir_entity_id`.
        if self.is_dir_root_at_seq(volume_id, dir_entity_id, from_seq)? == Some(true) {
            return self.find_volume_root_at_seq(volume_id, to_seq);
        }

        let active_target: Option<i64> = self
            .conn
            .query_row(
                "SELECT ev.entity_id
                 FROM entity_versions ev
                 JOIN entities e ON e.entity_id = ev.entity_id
                 WHERE ev.volume_id = ?1 AND ev.entity_id = ?2 AND e.is_dir = 1
                   AND ev.valid_from_seq <= ?3 AND (ev.valid_to_seq IS NULL OR ev.valid_to_seq >= ?3)
                 LIMIT 1",
                params![volume_id, dir_entity_id, to_seq],
                |r| r.get(0),
            )
            .optional()?;
        if active_target.is_some() {
            return Ok(active_target);
        }

        // Walk ancestors at `from_seq` to find the relative folder path beneath the volume root.
        let mut rel_parts: Vec<String> = Vec::new();
        let mut curr = Some(dir_entity_id);
        let mut steps = 0usize;
        while let Some(eid) = curr {
            steps += 1;
            if steps > 4096 {
                return Ok(None);
            }
            let row: Option<(Option<i64>, String)> = self
                .conn
                .query_row(
                    "SELECT ev.parent_entity_id, ev.name
                     FROM entity_versions ev
                     JOIN entities e ON e.entity_id = ev.entity_id
                     WHERE ev.volume_id = ?1 AND ev.entity_id = ?2 AND e.is_dir = 1
                       AND ev.valid_from_seq <= ?3 AND (ev.valid_to_seq IS NULL OR ev.valid_to_seq >= ?3)
                     LIMIT 1",
                    params![volume_id, eid, from_seq],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            let Some((parent_eid, name)) = row else {
                return Ok(None);
            };
            if parent_eid.is_none() {
                break;
            }
            rel_parts.push(name);
            curr = parent_eid;
        }

        let mut target_eid: Option<i64> = self.find_volume_root_at_seq(volume_id, to_seq)?;
        for part in rel_parts.iter().rev() {
            let Some(pid) = target_eid else {
                return Ok(None);
            };
            let exact: Option<i64> = self
                .conn
                .query_row(
                    "SELECT ev.entity_id
                     FROM entity_versions ev
                     JOIN entities e ON e.entity_id = ev.entity_id
                     WHERE ev.volume_id = ?1 AND ev.parent_entity_id = ?2 AND e.is_dir = 1
                       AND ev.name = ?3
                       AND ev.valid_from_seq <= ?4 AND (ev.valid_to_seq IS NULL OR ev.valid_to_seq >= ?4)
                     ORDER BY ev.entity_id ASC LIMIT 1",
                    params![volume_id, pid, part, to_seq],
                    |r| r.get(0),
                )
                .optional()?;
            #[cfg(windows)]
            let resolved = if exact.is_some() {
                exact
            } else {
                let part_key = crate::slot_name_key(part);
                let mut stmt = self.conn.prepare(
                    "SELECT ev.entity_id, ev.name
                     FROM entity_versions ev
                     JOIN entities e ON e.entity_id = ev.entity_id
                     WHERE ev.volume_id = ?1 AND ev.parent_entity_id = ?2 AND e.is_dir = 1
                       AND ev.valid_from_seq <= ?3 AND (ev.valid_to_seq IS NULL OR ev.valid_to_seq >= ?3)
                     ORDER BY ev.entity_id ASC",
                )?;
                let mut rows = stmt.query(params![volume_id, pid, to_seq])?;
                let mut found = None;
                while let Some(r) = rows.next()? {
                    let eid: i64 = r.get(0)?;
                    let name: String = r.get(1)?;
                    if crate::slot_name_key(&name) == part_key {
                        found = Some(eid);
                        break;
                    }
                }
                found
            };
            #[cfg(not(windows))]
            let resolved = exact;
            target_eid = resolved;
        }
        Ok(target_eid)
    }

    /// Change Heatmap union drill-down (`Snap A ∪ Snap B`) in O(N) using two indexed queries
    /// reconciled in Rust by `entity_id` first (then `(is_dir, name)` when scan roots differ).
    pub fn heatmap_drilldown(
        &self,
        volume_id: i64,
        root_entity_id: i64,
        seq_a: i64,
        seq_b: i64,
    ) -> Result<Vec<HeatmapNode>> {
        crate::ensure_completed_seq(&self.conn, volume_id, seq_a)?;
        if seq_b != seq_a {
            crate::ensure_completed_seq(&self.conn, volume_id, seq_b)?;
        }
        let root_a = self
            .resolve_dir_at_seq(volume_id, root_entity_id, seq_b, seq_a)?
            .unwrap_or(root_entity_id);
        let root_b = self
            .resolve_dir_at_seq(volume_id, root_entity_id, seq_a, seq_b)?
            .unwrap_or(root_entity_id);

        #[derive(Clone)]
        struct ChildRow {
            entity_id: i64,
            name: String,
            is_dir: bool,
            logical_size: i64,
            alloc_size: i64,
            file_count: i64,
            is_partial: bool,
        }
        let mut child_stmt = self.conn.prepare(
            "SELECT ev.entity_id, ev.name, e.is_dir, ev.logical_size, ev.alloc_size, ev.file_count, ev.is_partial
             FROM entity_versions ev
             JOIN entities e ON e.entity_id = ev.entity_id
             WHERE ev.volume_id = ?1
               AND ev.parent_entity_id = ?2
               AND ev.valid_from_seq <= ?3
               AND (ev.valid_to_seq IS NULL OR ev.valid_to_seq >= ?3)",
        )?;
        let load_children = |stmt: &mut rusqlite::Statement<'_>, root_id: i64, seq: i64| -> Result<Vec<ChildRow>> {
            let rows = stmt.query_map(params![volume_id, root_id, seq], |r| {
                Ok(ChildRow {
                    entity_id: r.get(0)?,
                    name: r.get(1)?,
                    is_dir: r.get::<_, i64>(2)? != 0,
                    logical_size: r.get(3)?,
                    alloc_size: r.get(4)?,
                    file_count: r.get(5)?,
                    is_partial: r.get::<_, i64>(6)? != 0,
                })
            })?;
            let mut v = Vec::new();
            for row in rows {
                v.push(row?);
            }
            Ok(v)
        };

        let side_a = load_children(&mut child_stmt, root_a, seq_a)?;
        let side_b = load_children(&mut child_stmt, root_b, seq_b)?;

        let make_node = |a: Option<&ChildRow>, b: Option<&ChildRow>| -> HeatmapNode {
            let (entity_id, name, is_dir) = match (a, b) {
                (_, Some(br)) => (br.entity_id, br.name.clone(), br.is_dir),
                (Some(ar), None) => (ar.entity_id, ar.name.clone(), ar.is_dir),
                (None, None) => unreachable!(),
            };
            let old_alloc = a.map_or(0, |r| r.alloc_size);
            let new_alloc = b.map_or(0, |r| r.alloc_size);
            let old_logical = a.map_or(0, |r| r.logical_size);
            let new_logical = b.map_or(0, |r| r.logical_size);
            let delta_alloc = (new_alloc as i128 - old_alloc as i128)
                .clamp(i64::MIN as i128, i64::MAX as i128) as i64;
            let delta_logical = (new_logical as i128 - old_logical as i128)
                .clamp(i64::MIN as i128, i64::MAX as i128) as i64;
            let display_area_bytes = old_alloc.max(new_alloc);
            let heatmap_state = if a.is_none() {
                "ADDED"
            } else if b.is_none() {
                "DELETED"
            } else if new_alloc > old_alloc {
                "GREW"
            } else if new_alloc < old_alloc {
                "SHRANK"
            } else {
                "UNCHANGED"
            }
            .to_string();
            let pct_change = if old_alloc == 0 {
                None
            } else {
                let raw = ((new_alloc as f64 - old_alloc as f64) * 100.0) / old_alloc as f64;
                Some((raw * 100.0).round() / 100.0)
            };
            let file_count = b.or(a).map_or(0, |r| r.file_count);
            let is_partial = a.is_some_and(|r| r.is_partial) || b.is_some_and(|r| r.is_partial);
            HeatmapNode {
                entity_id,
                name,
                is_dir,
                old_alloc,
                new_alloc,
                old_logical,
                new_logical,
                delta_alloc,
                delta_logical,
                display_area_bytes,
                heatmap_state,
                pct_change,
                file_count,
                is_partial,
            }
        };

        let mut b_by_eid: std::collections::HashMap<i64, usize> =
            std::collections::HashMap::with_capacity(side_b.len());
        for (i, b) in side_b.iter().enumerate() {
            b_by_eid.insert(b.entity_id, i);
        }
        let mut a_matched = vec![false; side_a.len()];
        let mut b_matched = vec![false; side_b.len()];
        let mut out: Vec<HeatmapNode> = Vec::with_capacity(side_a.len().max(side_b.len()));

        // Pass 1: exact entity_id matching (works across moved/renamed folders too).
        for (i, a) in side_a.iter().enumerate() {
            if let Some(&j) = b_by_eid.get(&a.entity_id) {
                if !b_matched[j] {
                    a_matched[i] = true;
                    b_matched[j] = true;
                    out.push(make_node(Some(a), Some(&side_b[j])));
                }
            }
        }

        // Pass 2: if roots differ (recreated directory), pair remaining items by `(is_dir, name)`.
        if root_a != root_b {
            let mut b_by_name: std::collections::HashMap<(bool, String), Vec<usize>> =
                std::collections::HashMap::new();
            for (j, b) in side_b.iter().enumerate() {
                if !b_matched[j] {
                    b_by_name
                        .entry((b.is_dir, crate::slot_name_key(&b.name)))
                        .or_default()
                        .push(j);
                }
            }
            for (i, a) in side_a.iter().enumerate() {
                if a_matched[i] {
                    continue;
                }
                if let Some(list) = b_by_name.get_mut(&(a.is_dir, crate::slot_name_key(&a.name))) {
                    if let Some(j) = list.pop() {
                        a_matched[i] = true;
                        b_matched[j] = true;
                        out.push(make_node(Some(a), Some(&side_b[j])));
                    }
                }
            }
        }

        for (i, a) in side_a.iter().enumerate() {
            if !a_matched[i] {
                out.push(make_node(Some(a), None));
            }
        }
        for (j, b) in side_b.iter().enumerate() {
            if !b_matched[j] {
                out.push(make_node(None, Some(b)));
            }
        }

        out.sort_by(|x, y| {
            y.display_area_bytes
                .cmp(&x.display_area_bytes)
                .then_with(|| x.entity_id.cmp(&y.entity_id))
        });
        Ok(out)
    }

    pub fn get_volume_root_entity(&self, volume_id: i64, seq: i64) -> Result<Option<(i64, String)>> {
        crate::ensure_completed_seq(&self.conn, volume_id, seq)?;
        self.conn
            .query_row(
                "SELECT ev.entity_id, ev.name
                 FROM entity_versions ev
                 JOIN entities e ON e.entity_id = ev.entity_id
                 JOIN volumes v ON v.volume_id = ev.volume_id
                 WHERE ev.volume_id = ?1
                   AND e.is_dir = 1
                   AND ev.parent_entity_id IS NULL
                   AND ev.valid_from_seq <= ?2
                   AND (ev.valid_to_seq IS NULL OR ev.valid_to_seq >= ?2)
                 ORDER BY
                   CASE WHEN LOWER(ev.name) = LOWER(v.mount_point) THEN 0 ELSE 1 END ASC,
                   ev.alloc_size DESC,
                   ev.entity_id ASC
                 LIMIT 1",
                params![volume_id, seq],
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)),
            )
            .optional()
            .map_err(Into::into)
    }

    pub fn reconstruct_path(&self, entity_id: i64, seq: i64) -> Result<Vec<(i64, String)>> {
        let vol_opt: Option<i64> = self
            .conn
            .query_row(
                "SELECT volume_id FROM entities WHERE entity_id = ?1",
                params![entity_id],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(vol_id) = vol_opt {
            crate::ensure_completed_seq(&self.conn, vol_id, seq)?;
        } else {
            let any_seq: Option<i64> = self
                .conn
                .query_row(
                    "SELECT 1 FROM snapshots WHERE snap_seq = ?1 AND status = 'COMPLETED' LIMIT 1",
                    params![seq],
                    |r| r.get(0),
                )
                .optional()?;
            if any_seq.is_none() {
                anyhow::bail!("Snapshot sequence {} does not exist (or is not COMPLETED).", seq);
            }
            return Ok(Vec::new());
        }
        let mut stmt = self.conn.prepare(
            "
            WITH RECURSIVE chain(entity_id, parent_entity_id, name, depth) AS (
                SELECT entity_id, parent_entity_id, name, 0
                FROM entity_versions
                WHERE entity_id = ?1
                  AND valid_from_seq <= ?2
                  AND (valid_to_seq IS NULL OR valid_to_seq >= ?2)
                UNION ALL
                SELECT ev.entity_id, ev.parent_entity_id, ev.name, c.depth + 1
                FROM chain c
                JOIN entity_versions ev
                  ON ev.entity_id = c.parent_entity_id
                 AND ev.valid_from_seq <= ?2
                 AND (ev.valid_to_seq IS NULL OR ev.valid_to_seq >= ?2)
                WHERE c.depth < 32768
            )
            SELECT entity_id, name FROM chain ORDER BY depth DESC
            ",
        )?;
        let rows = stmt.query_map(params![entity_id, seq], |r| {
            Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
        })?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SearchHit {
    pub entity_id: i64,
    pub name: String,
    pub is_dir: bool,
    pub logical_size: i64,
    pub alloc_size: i64,
    pub valid_from_seq: i64,
    pub valid_to_seq: Option<i64>,
    pub category: String,
}

impl FsStore {
    /// Substring search across current or all historical snapshots with full Unicode case folding.
    pub fn search_inventory(
        &self,
        volume_id: i64,
        query: &str,
        seq_opt: Option<i64>,
        ext_filter: Option<&str>,
        min_bytes: i64,
        limit: i64,
    ) -> Result<Vec<SearchHit>> {
        if let Some(seq) = seq_opt {
            crate::ensure_completed_seq(&self.conn, volume_id, seq)?;
        }
        let q = query.trim();
        if q.is_empty() {
            return Ok(Vec::new());
        }
        let ext_norm = ext_filter
            .map(|e| e.trim().trim_start_matches('.').to_ascii_lowercase())
            .filter(|s| !s.is_empty());

        let mut out = Vec::new();
        let mut stmt = self.conn.prepare(
            "SELECT ev.entity_id, ev.name, e.is_dir, ev.logical_size, ev.alloc_size,
                    ev.valid_from_seq, ev.valid_to_seq, COALESCE(ex.category, 'other')
             FROM entity_versions ev
             JOIN entities e ON e.entity_id = ev.entity_id
             LEFT JOIN extensions ex ON ex.ext_id = ev.ext_id
             WHERE ev.volume_id = ?1
               AND unicode_contains(ev.name, ?2)
               AND (?3 IS NULL OR (ev.valid_from_seq <= ?3 AND (ev.valid_to_seq IS NULL OR ev.valid_to_seq >= ?3)))
               AND (?4 IS NULL OR ex.ext = ?4)
               AND ev.alloc_size >= ?5
             ORDER BY ev.alloc_size DESC
             LIMIT ?6",
        )?;
        let rows = stmt.query_map(
            params![volume_id, q, seq_opt, ext_norm, min_bytes, limit],
            |r| {
                Ok(SearchHit {
                    entity_id: r.get(0)?,
                    name: r.get(1)?,
                    is_dir: r.get::<_, i64>(2)? != 0,
                    logical_size: r.get(3)?,
                    alloc_size: r.get(4)?,
                    valid_from_seq: r.get(5)?,
                    valid_to_seq: r.get(6)?,
                    category: r.get(7)?,
                })
            },
        )?;
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }
}
