use anyhow::{bail, Result};
use diskdrift_store::FsStore;
use rusqlite::{params, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AnomalyConfig {
    /// Absolute single-snapshot directory growth threshold (bytes). Default: 10 GiB.
    pub dir_growth_threshold_bytes: i64,
    /// Minimum rolling Z-score to flag an anomalous directory growth spike. Default: 3.0.
    pub zscore_threshold: f64,
    /// Minimum historical snapshots required before computing rolling Z-scores. Default: 4.
    pub min_history_points: usize,
    /// Number of newly added files in a single snapshot that triggers a burst alert. Default: 5,000.
    pub file_burst_count_threshold: i64,
    /// Threshold for unexpectedly large temporary/log/dump files (bytes). Default: 500 MiB.
    pub large_temp_file_bytes: i64,
}

impl Default for AnomalyConfig {
    fn default() -> Self {
        Self {
            dir_growth_threshold_bytes: 10 * 1024 * 1024 * 1024,
            zscore_threshold: 3.0,
            min_history_points: 4,
            file_burst_count_threshold: 5_000,
            large_temp_file_bytes: 500 * 1024 * 1024,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AnomalyAlert {
    pub kind: String,
    pub severity: String,
    pub entity_id: Option<i64>,
    pub name: String,
    pub delta_alloc_bytes: i64,
    pub z_score: Option<f64>,
    pub message: String,
}

/// Evaluates threshold, rolling Z-score, file-burst, and large-temp-file anomaly rules
/// for a completed snapshot.
pub fn detect_anomalies(
    store: &FsStore,
    volume_id: i64,
    snap_id: i64,
    config: &AnomalyConfig,
) -> Result<Vec<AnomalyAlert>> {
    let conn = store.connection();
    let curr_seq: Option<i64> = conn
        .query_row(
            "SELECT snap_seq FROM snapshots
             WHERE snap_id = ?1 AND volume_id = ?2 AND status = 'COMPLETED'",
            params![snap_id, volume_id],
            |r| r.get(0),
        )
        .optional()?;
    let Some(curr_seq) = curr_seq else {
        bail!(
            "Completed snapshot {} for volume {} does not exist.",
            snap_id,
            volume_id
        );
    };
    let mut alerts = Vec::new();

    // 1. Sudden absolute directory growth
    {
        let mut stmt = conn.prepare(
            "SELECT entity_id, COALESCE(new_name, old_name, '(dir)'), delta_alloc
             FROM change_events
             WHERE snap_id = ?1 AND is_dir = 1 AND delta_alloc >= ?2
             ORDER BY delta_alloc DESC
             LIMIT 25",
        )?;
        let rows = stmt.query_map(params![snap_id, config.dir_growth_threshold_bytes], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(2)?,
            ))
        })?;
        for r in rows {
            let (eid, name, delta) = r?;
            alerts.push(AnomalyAlert {
                kind: "SUDDEN_DIR_GROWTH".to_string(),
                severity: "CRITICAL".to_string(),
                entity_id: Some(eid),
                name: name.clone(),
                delta_alloc_bytes: delta,
                z_score: None,
                message: format!(
                    "Directory '{}' grew by {:.2} GiB in a single snapshot.",
                    name,
                    delta as f64 / (1024.0 * 1024.0 * 1024.0)
                ),
            });
        }
    }

    // 2. Rolling Z-score spike on directory deltas across prior historical snapshots only
    {
        {
            let mut snap_stmt = conn.prepare(
                "SELECT snap_seq, parent_snap_id
                 FROM snapshots
                 WHERE volume_id = ?1 AND status = 'COMPLETED' AND snap_seq <= ?2
                 ORDER BY snap_seq ASC",
            )?;
            let completed_snaps: Vec<(i64, Option<i64>)> = snap_stmt
                .query_map(params![volume_id, curr_seq], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;

            let mut hist_stmt = conn.prepare(
                "SELECT ce.entity_id, COALESCE(ce.new_name, ce.old_name, '(dir)'),
                        COALESCE(e.first_seen_seq, 1), s.snap_seq, ce.delta_alloc
                 FROM change_events ce
                 JOIN snapshots s ON s.snap_id = ce.snap_id
                 LEFT JOIN entities e ON e.entity_id = ce.entity_id
                 WHERE s.volume_id = ?1 AND s.status = 'COMPLETED' AND ce.is_dir = 1
                   AND s.snap_seq <= ?2
                 ORDER BY s.snap_seq ASC",
            )?;
            let mut series: HashMap<i64, (String, i64, HashMap<i64, i64>)> = HashMap::new();
            let rows = hist_stmt.query_map(params![volume_id, curr_seq], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, i64>(2)?,
                    r.get::<_, i64>(3)?,
                    r.get::<_, i64>(4)?,
                ))
            })?;
            for r in rows {
                let (eid, name, first_seen_seq, seq, delta) = r?;
                let entry = series
                    .entry(eid)
                    .or_insert_with(|| (name.clone(), first_seen_seq, HashMap::new()));
                entry.0 = name;
                entry.1 = entry.1.min(first_seen_seq);
                *entry.2.entry(seq).or_insert(0) += delta;
            }

            for (eid, (name, first_seen_seq, deltas_by_seq)) in series {
                let Some(&curr_delta) = deltas_by_seq.get(&curr_seq) else {
                    continue;
                };
                if curr_delta <= 0 {
                    continue;
                }
                let mut prior: Vec<f64> = Vec::new();
                for &(s_seq, parent_snap_id) in &completed_snaps {
                    if s_seq >= curr_seq {
                        continue;
                    }
                    if let Some(&d) = deltas_by_seq.get(&s_seq) {
                        prior.push(d as f64);
                    } else if parent_snap_id.is_some() && s_seq > first_seen_seq {
                        prior.push(0.0);
                    }
                }
                if prior.len() < config.min_history_points {
                    continue;
                }
                let mean = prior.iter().sum::<f64>() / prior.len() as f64;
                let var =
                    prior.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / prior.len() as f64;
                let std = var.sqrt().max(1.0);
                let z = (curr_delta as f64 - mean) / std;

                if z >= config.zscore_threshold && curr_delta >= 100 * 1024 * 1024 {
                    alerts.push(AnomalyAlert {
                        kind: "ROLLING_ZSCORE_SPIKE".to_string(),
                        severity: if z >= 5.0 { "CRITICAL" } else { "WARNING" }.to_string(),
                        entity_id: Some(eid),
                        name: name.clone(),
                        delta_alloc_bytes: curr_delta,
                        z_score: Some((z * 100.0).round() / 100.0),
                        message: format!(
                            "Directory '{}' spiked +{:.2} MiB ({:.1}σ above historical mean).",
                            name,
                            curr_delta as f64 / (1024.0 * 1024.0),
                            z
                        ),
                    });
                }
            }
        }
    }

    // 3. Sudden file-creation burst
    {
        let mut added_count = 0i64;
        let mut added_sum: i128 = 0;
        let mut stmt = conn.prepare(
            "SELECT delta_alloc FROM change_events WHERE snap_id = ?1 AND is_dir = 0 AND change_type = 'ADDED'",
        )?;
        let rows = stmt.query_map(params![snap_id], |r| r.get::<_, i64>(0))?;
        for r in rows {
            added_count += 1;
            added_sum += r? as i128;
        }
        if added_count >= config.file_burst_count_threshold {
            let added_bytes = added_sum.clamp(i64::MIN as i128, i64::MAX as i128) as i64;
            alerts.push(AnomalyAlert {
                kind: "FILE_BURST".to_string(),
                severity: "WARNING".to_string(),
                entity_id: None,
                name: format!("{} new files", added_count),
                delta_alloc_bytes: added_bytes,
                z_score: None,
                message: format!(
                    "{} new files appeared in a single snapshot (threshold: {}).",
                    added_count, config.file_burst_count_threshold
                ),
            });
        }
    }

    // 4. Unexpectedly large temporary / log / dump files
    {
        let mut stmt = conn.prepare(
            "SELECT ce.entity_id, COALESCE(ce.new_name, '(temp)'), ce.new_alloc_size, ce.delta_alloc
             FROM change_events ce
             JOIN extensions ex ON ex.ext_id = ce.ext_id
             WHERE ce.snap_id = ?1 AND ce.is_dir = 0 AND ex.category = 'temp'
               AND ce.new_alloc_size >= ?2 AND ce.delta_alloc > 0
             ORDER BY ce.new_alloc_size DESC
             LIMIT 25",
        )?;
        let rows = stmt.query_map(params![snap_id, config.large_temp_file_bytes], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, i64>(3)?,
            ))
        })?;
        for r in rows {
            let (eid, name, new_alloc, delta) = r?;
            alerts.push(AnomalyAlert {
                kind: "LARGE_TEMP_FILE".to_string(),
                severity: "WARNING".to_string(),
                entity_id: Some(eid),
                name: name.clone(),
                delta_alloc_bytes: delta,
                z_score: None,
                message: format!(
                    "Large temporary/log file '{}' reached {:.1} MiB ({:+.1} MiB).",
                    name,
                    new_alloc as f64 / (1024.0 * 1024.0),
                    delta as f64 / (1024.0 * 1024.0)
                ),
            });
        }
    }

    alerts.sort_by_key(|a| std::cmp::Reverse(a.delta_alloc_bytes));
    Ok(alerts)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    #[test]
    fn rolling_zscore_baseline_excludes_future_snapshots() {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db_path = std::env::temp_dir().join(format!("diskdrift_anomaly_{}.db", stamp));
        let (store, _) = FsStore::open(&db_path).unwrap();
        let vol = store.ensure_volume("C:\\", "NTFS").unwrap();
        let conn = store.connection();

        conn.execute(
            "INSERT INTO entities (volume_id, file_id_hi, file_id_lo, is_dir, first_seen_seq)
             VALUES (?1, 0, 100, 1, 1)",
            params![vol],
        )
        .unwrap();
        let dir_eid = conn.last_insert_rowid();

        // Create 5 completed snapshots: seq 1..=5.
        // seq 1 is the current snapshot under inspection with a large delta (200 MiB).
        // seq 2..=5 are FUTURE snapshots with tiny deltas (1 MiB).
        // If future snapshots leaked into the baseline, seq 1 would falsely flag ROLLING_ZSCORE_SPIKE.
        let mut snap_ids = Vec::new();
        for seq in 1..=5i64 {
            conn.execute(
                "INSERT INTO snapshots (volume_id, snap_seq, scan_mode, status, started_at, completed_at)
                 VALUES (?1, ?2, 'FULL', 'COMPLETED', 1000, 1001)",
                params![vol, seq],
            )
            .unwrap();
            snap_ids.push(conn.last_insert_rowid());
        }

        let deltas = [
            200 * 1024 * 1024i64,
            1024 * 1024,
            2 * 1024 * 1024,
            1024 * 1024,
            2 * 1024 * 1024,
        ];
        for (idx, &delta) in deltas.iter().enumerate() {
            let sid = snap_ids[idx];
            conn.execute(
                "INSERT INTO change_events
                 (snap_id, prev_snap_id, entity_id, change_type, is_dir, new_name,
                  old_logical_size, new_logical_size, old_alloc_size, new_alloc_size,
                  delta_logical, delta_alloc, confidence)
                 VALUES (?1, ?1, ?2, 'SIZE_INCREASED', 1, 'logs', 0, ?3, 0, ?3, ?3, ?3, 'EXACT')",
                params![sid, dir_eid, delta],
            )
            .unwrap();
        }

        let cfg = AnomalyConfig {
            min_history_points: 3,
            zscore_threshold: 3.0,
            ..Default::default()
        };

        // At seq 1 (no prior snapshots), there must be no ROLLING_ZSCORE_SPIKE.
        let alerts_s1 = detect_anomalies(&store, vol, snap_ids[0], &cfg).unwrap();
        assert!(alerts_s1.iter().all(|a| a.kind != "ROLLING_ZSCORE_SPIKE"));

        // Add seq 6 with a huge spike (500 MiB) — now seq 1..=5 are prior snapshots and MUST trigger.
        conn.execute(
            "INSERT INTO snapshots (volume_id, snap_seq, scan_mode, status, started_at, completed_at)
             VALUES (?1, 6, 'FULL', 'COMPLETED', 1000, 1001)",
            params![vol],
        )
        .unwrap();
        let s6 = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO change_events
             (snap_id, prev_snap_id, entity_id, change_type, is_dir, new_name,
              old_logical_size, new_logical_size, old_alloc_size, new_alloc_size,
              delta_logical, delta_alloc, confidence)
             VALUES (?1, ?2, ?3, 'SIZE_INCREASED', 1, 'logs', 0, ?4, 0, ?4, ?4, ?4, 'EXACT')",
            params![s6, snap_ids[4], dir_eid, 500 * 1024 * 1024i64],
        )
        .unwrap();

        let alerts_s6 = detect_anomalies(&store, vol, s6, &cfg).unwrap();
        assert!(alerts_s6.iter().any(|a| a.kind == "ROLLING_ZSCORE_SPIKE"));

        // Add seq 7 where the directory was renamed from 'logs' to 'logs_renamed' -> alert uses 'logs_renamed'.
        conn.execute(
            "INSERT INTO snapshots (volume_id, snap_seq, scan_mode, status, started_at, completed_at)
             VALUES (?1, 7, 'FULL', 'COMPLETED', 1000, 1001)",
            params![vol],
        )
        .unwrap();
        let s7 = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO change_events
             (snap_id, prev_snap_id, entity_id, change_type, is_dir, old_name, new_name,
              old_logical_size, new_logical_size, old_alloc_size, new_alloc_size,
              delta_logical, delta_alloc, confidence)
             VALUES (?1, ?2, ?3, 'RENAMED', 1, 'logs', 'logs_renamed', 0, ?4, 0, ?4, ?4, ?4, 'EXACT')",
            params![s7, s6, dir_eid, 2_000 * 1024 * 1024i64],
        )
        .unwrap();
        let alerts_s7 = detect_anomalies(&store, vol, s7, &cfg).unwrap();
        let z_alert = alerts_s7
            .iter()
            .find(|a| a.kind == "ROLLING_ZSCORE_SPIKE")
            .unwrap();
        assert_eq!(z_alert.name, "logs_renamed");

        drop(store);
        let _ = std::fs::remove_file(&db_path);
        let _ = std::fs::remove_file(db_path.with_extension("db-wal"));
        let _ = std::fs::remove_file(db_path.with_extension("db-shm"));
    }

    #[test]
    fn zscore_includes_zero_delta_for_unchanged_completed_snapshots() {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db_path = std::env::temp_dir().join(format!("diskdrift_anomaly_zeros_{}.db", stamp));
        let (store, _) = FsStore::open(&db_path).unwrap();
        let vol = store.ensure_volume("C:\\", "NTFS").unwrap();
        let conn = store.connection();

        conn.execute(
            "INSERT INTO entities (volume_id, file_id_hi, file_id_lo, is_dir, first_seen_seq)
             VALUES (?1, 0, 200, 1, 1)",
            params![vol],
        )
        .unwrap();
        let dir_eid = conn.last_insert_rowid();

        let mut prev_id: Option<i64> = None;
        let mut snap_ids = Vec::new();
        for seq in 1..=5i64 {
            conn.execute(
                "INSERT INTO snapshots (volume_id, snap_seq, parent_snap_id, scan_mode, status, started_at, completed_at)
                 VALUES (?1, ?2, ?3, 'FULL', 'COMPLETED', 1000, 1001)",
                params![vol, seq, prev_id],
            )
            .unwrap();
            let sid = conn.last_insert_rowid();
            prev_id = Some(sid);
            snap_ids.push(sid);
        }

        // Only snapshot 5 has a change event (+250 MiB); snapshots 2, 3, 4 had zero changes.
        conn.execute(
            "INSERT INTO change_events
             (snap_id, prev_snap_id, entity_id, change_type, is_dir, new_name,
              old_logical_size, new_logical_size, old_alloc_size, new_alloc_size,
              delta_logical, delta_alloc, confidence)
             VALUES (?1, ?2, ?3, 'SIZE_INCREASED', 1, 'quiet_dir', 0, ?4, 0, ?4, ?4, ?4, 'EXACT')",
            params![snap_ids[4], snap_ids[3], dir_eid, 250 * 1024 * 1024i64],
        )
        .unwrap();

        let cfg = AnomalyConfig {
            min_history_points: 3,
            zscore_threshold: 3.0,
            ..Default::default()
        };
        let alerts = detect_anomalies(&store, vol, snap_ids[4], &cfg).unwrap();
        assert!(alerts
            .iter()
            .any(|a| a.kind == "ROLLING_ZSCORE_SPIKE" && a.name == "quiet_dir"));

        // Bug #24: temp file crossing 500 MiB (490 MiB -> 510 MiB) triggers LARGE_TEMP_FILE.
        conn.execute(
            "INSERT OR IGNORE INTO extensions (ext, category) VALUES ('log', 'temp')",
            [],
        )
        .unwrap();
        let temp_ext_id: i64 = conn
            .query_row("SELECT ext_id FROM extensions WHERE ext = 'log'", [], |r| {
                r.get(0)
            })
            .unwrap();
        conn.execute(
            "INSERT INTO entities (volume_id, file_id_hi, file_id_lo, is_dir, first_seen_seq)
             VALUES (?1, 0, 201, 0, 1)",
            params![vol],
        )
        .unwrap();
        let temp_eid = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO change_events
             (snap_id, prev_snap_id, entity_id, change_type, is_dir, new_name,
              old_logical_size, new_logical_size, old_alloc_size, new_alloc_size,
              delta_logical, delta_alloc, ext_id, confidence)
             VALUES (?1, ?2, ?3, 'SIZE_INCREASED', 0, 'huge.log', ?4, ?5, ?4, ?5, ?6, ?6, ?7, 'EXACT')",
            params![
                snap_ids[4],
                snap_ids[3],
                temp_eid,
                490 * 1024 * 1024i64,
                510 * 1024 * 1024i64,
                20 * 1024 * 1024i64,
                temp_ext_id
            ],
        )
        .unwrap();
        let temp_alerts = detect_anomalies(&store, vol, snap_ids[4], &cfg).unwrap();
        assert!(temp_alerts
            .iter()
            .any(|a| a.kind == "LARGE_TEMP_FILE" && a.name == "huge.log"));

        drop(store);
        let _ = std::fs::remove_file(&db_path);
        let _ = std::fs::remove_file(db_path.with_extension("db-wal"));
        let _ = std::fs::remove_file(db_path.with_extension("db-shm"));
    }
}
