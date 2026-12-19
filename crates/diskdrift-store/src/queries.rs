use crate::FsStore;
use anyhow::Result;
use rusqlite::params;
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
             ORDER BY v.mount_point ASC",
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
                 FROM change_events ce
                 JOIN entities e ON e.entity_id = ce.entity_id
                 WHERE ce.snap_id = ?1 AND ce.is_dir = 0
             ),
             fid_deltas AS (
                 SELECT
                     COALESCE((
                         SELECT MAX(ev.alloc_size)
                         FROM entities e2
                         JOIN entity_versions ev ON ev.entity_id = e2.entity_id
                         WHERE e2.volume_id = ?2 AND e2.is_dir = 0
                           AND e2.file_id_hi = tf.file_id_hi AND e2.file_id_lo = tf.file_id_lo
                           AND ev.valid_from_seq <= ?3
                           AND (ev.valid_to_seq IS NULL OR ev.valid_to_seq >= ?3)
                     ), 0) AS prev_alloc,
                     COALESCE((
                         SELECT MAX(ev.alloc_size)
                         FROM entities e2
                         JOIN entity_versions ev ON ev.entity_id = e2.entity_id
                         WHERE e2.volume_id = ?2 AND e2.is_dir = 0
                           AND e2.file_id_hi = tf.file_id_hi AND e2.file_id_lo = tf.file_id_lo
                           AND ev.valid_from_seq <= ?4
                           AND (ev.valid_to_seq IS NULL OR ev.valid_to_seq >= ?4)
                     ), 0) AS curr_alloc
                 FROM touched_fids tf
             )
             SELECT
                 COALESCE(SUM(CASE WHEN curr_alloc > prev_alloc THEN curr_alloc - prev_alloc ELSE 0 END), 0),
                 COALESCE(SUM(CASE WHEN curr_alloc < prev_alloc THEN prev_alloc - curr_alloc ELSE 0 END), 0)
             FROM fid_deltas",
        )?;

        let mut out = Vec::with_capacity(raw_rows.len());
        for (mut pt, prev_seq_opt) in raw_rows {
            if let Some(prev_seq) = prev_seq_opt {
                let (added, removed): (i64, i64) = fid_delta_stmt.query_row(
                    params![pt.snap_id, volume_id, prev_seq, pt.snap_seq],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )?;
                pt.added_bytes = added;
                pt.removed_bytes = removed;
            }
            out.push(pt);
        }
        Ok(out)
    }

    /// Change Heatmap union drill-down (`Snap A ∪ Snap B`) using SQLite FULL OUTER JOIN
    /// so deleted folders remain visually inspectable alongside added/grown/shrank items.
    pub fn heatmap_drilldown(
        &self,
        volume_id: i64,
        root_entity_id: i64,
        seq_a: i64,
        seq_b: i64,
    ) -> Result<Vec<HeatmapNode>> {
        let mut stmt = self.conn.prepare(
            "
            WITH children_a AS (
                SELECT ev.entity_id, ev.name, e.is_dir, ev.logical_size, ev.alloc_size, ev.file_count, ev.is_partial
                FROM entity_versions ev
                JOIN entities e ON e.entity_id = ev.entity_id
                WHERE ev.volume_id = ?1
                  AND ev.parent_entity_id = ?2
                  AND ev.valid_from_seq <= ?3
                  AND (ev.valid_to_seq IS NULL OR ev.valid_to_seq >= ?3)
            ),
            children_b AS (
                SELECT ev.entity_id, ev.name, e.is_dir, ev.logical_size, ev.alloc_size, ev.file_count, ev.is_partial
                FROM entity_versions ev
                JOIN entities e ON e.entity_id = ev.entity_id
                WHERE ev.volume_id = ?1
                  AND ev.parent_entity_id = ?2
                  AND ev.valid_from_seq <= ?4
                  AND (ev.valid_to_seq IS NULL OR ev.valid_to_seq >= ?4)
            )
            SELECT
                COALESCE(b.entity_id, a.entity_id) AS entity_id,
                COALESCE(b.name, a.name)           AS name,
                COALESCE(b.is_dir, a.is_dir)       AS is_dir,
                COALESCE(a.alloc_size, 0)          AS old_alloc,
                COALESCE(b.alloc_size, 0)          AS new_alloc,
                COALESCE(a.logical_size, 0)        AS old_logical,
                COALESCE(b.logical_size, 0)        AS new_logical,
                COALESCE(b.alloc_size, 0) - COALESCE(a.alloc_size, 0)     AS delta_alloc,
                COALESCE(b.logical_size, 0) - COALESCE(a.logical_size, 0) AS delta_logical,
                MAX(COALESCE(a.alloc_size, 0), COALESCE(b.alloc_size, 0)) AS display_area_bytes,
                CASE
                    WHEN a.entity_id IS NULL THEN 'ADDED'
                    WHEN b.entity_id IS NULL THEN 'DELETED'
                    WHEN b.alloc_size > a.alloc_size THEN 'GREW'
                    WHEN b.alloc_size < a.alloc_size THEN 'SHRANK'
                    ELSE 'UNCHANGED'
                END AS heatmap_state,
                CASE
                    WHEN COALESCE(a.alloc_size, 0) = 0 THEN NULL
                    ELSE ROUND((COALESCE(b.alloc_size, 0) - a.alloc_size) * 100.0 / a.alloc_size, 2)
                END AS pct_change,
                COALESCE(b.file_count, a.file_count, 0) AS file_count,
                MAX(COALESCE(a.is_partial, 0), COALESCE(b.is_partial, 0)) AS is_partial
            FROM children_a a
            FULL OUTER JOIN children_b b ON a.entity_id = b.entity_id
            ORDER BY display_area_bytes DESC
            ",
        )?;

        let rows = stmt.query_map(params![volume_id, root_entity_id, seq_a, seq_b], |r| {
            Ok(HeatmapNode {
                entity_id: r.get(0)?,
                name: r.get(1)?,
                is_dir: r.get::<_, i64>(2)? != 0,
                old_alloc: r.get(3)?,
                new_alloc: r.get(4)?,
                old_logical: r.get(5)?,
                new_logical: r.get(6)?,
                delta_alloc: r.get(7)?,
                delta_logical: r.get(8)?,
                display_area_bytes: r.get(9)?,
                heatmap_state: r.get(10)?,
                pct_change: r.get(11)?,
                file_count: r.get(12)?,
                is_partial: r.get::<_, i64>(13)? != 0,
            })
        })?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn get_volume_root_entity(&self, volume_id: i64, seq: i64) -> Result<Option<(i64, String)>> {
        use rusqlite::OptionalExtension;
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
    /// Fast substring search across current or all historical snapshots using FTS5 trigram
    /// (falling back to LIKE for 1-2 character queries below the trigram minimum).
    pub fn search_inventory(
        &self,
        volume_id: i64,
        query: &str,
        seq_opt: Option<i64>,
        ext_filter: Option<&str>,
        min_bytes: i64,
        limit: i64,
    ) -> Result<Vec<SearchHit>> {
        let q = query.trim();
        if q.is_empty() {
            return Ok(Vec::new());
        }
        let ext_norm = ext_filter
            .map(|e| e.trim().trim_start_matches('.').to_ascii_lowercase())
            .filter(|s| !s.is_empty());

        let mut out = Vec::new();
        if q.chars().count() >= 3 {
            let fts_match = format!("\"{}\"", q.replace('"', "\"\""));
            let mut stmt = self.conn.prepare(
                "SELECT ev.entity_id, ev.name, e.is_dir, ev.logical_size, ev.alloc_size,
                        ev.valid_from_seq, ev.valid_to_seq, COALESCE(ex.category, 'other')
                 FROM entity_name_fts f
                 JOIN entity_versions ev ON ev.version_id = f.rowid
                 JOIN entities e ON e.entity_id = ev.entity_id
                 LEFT JOIN extensions ex ON ex.ext_id = ev.ext_id
                 WHERE entity_name_fts MATCH ?1
                   AND ev.volume_id = ?2
                   AND (?3 IS NULL OR (ev.valid_from_seq <= ?3 AND (ev.valid_to_seq IS NULL OR ev.valid_to_seq >= ?3)))
                   AND (?4 IS NULL OR ex.ext = ?4)
                   AND ev.alloc_size >= ?5
                 ORDER BY ev.alloc_size DESC
                 LIMIT ?6",
            )?;
            let rows = stmt.query_map(
                params![fts_match, volume_id, seq_opt, ext_norm, min_bytes, limit],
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
        } else {
            let escaped = q
                .replace('\\', "\\\\")
                .replace('%', "\\%")
                .replace('_', "\\_");
            let like_pat = format!("%{}%", escaped);
            let mut stmt = self.conn.prepare(
                "SELECT ev.entity_id, ev.name, e.is_dir, ev.logical_size, ev.alloc_size,
                        ev.valid_from_seq, ev.valid_to_seq, COALESCE(ex.category, 'other')
                 FROM entity_versions ev
                 JOIN entities e ON e.entity_id = ev.entity_id
                 LEFT JOIN extensions ex ON ex.ext_id = ev.ext_id
                 WHERE ev.volume_id = ?1
                   AND ev.name LIKE ?2 ESCAPE '\\'
                   AND (?3 IS NULL OR (ev.valid_from_seq <= ?3 AND (ev.valid_to_seq IS NULL OR ev.valid_to_seq >= ?3)))
                   AND (?4 IS NULL OR ex.ext = ?4)
                   AND ev.alloc_size >= ?5
                 ORDER BY ev.alloc_size DESC
                 LIMIT ?6",
            )?;
            let rows = stmt.query_map(
                params![volume_id, like_pat, seq_opt, ext_norm, min_bytes, limit],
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
        }
        Ok(out)
    }
}
