use anyhow::Result;
use diskdrift_store::FsStore;
use rusqlite::params;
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
        let curr_seq: Option<i64> = conn
            .query_row(
                "SELECT snap_seq FROM snapshots WHERE snap_id = ?1",
                params![snap_id],
                |r| r.get(0),
            )
            .ok();

        if let Some(curr_seq) = curr_seq {
            let mut hist_stmt = conn.prepare(
                "SELECT ce.entity_id, COALESCE(ce.new_name, ce.old_name, '(dir)'), s.snap_seq, ce.delta_alloc
                 FROM change_events ce
                 JOIN snapshots s ON s.snap_id = ce.snap_id
                 WHERE s.volume_id = ?1 AND s.status = 'COMPLETED' AND ce.is_dir = 1
                   AND s.snap_seq <= ?2
                 ORDER BY s.snap_seq ASC",
            )?;
            let mut series: HashMap<i64, (String, Vec<(i64, i64)>)> = HashMap::new();
            let rows = hist_stmt.query_map(params![volume_id, curr_seq], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, i64>(2)?,
                    r.get::<_, i64>(3)?,
                ))
            })?;
            for r in rows {
                let (eid, name, seq, delta) = r?;
                let entry = series.entry(eid).or_insert_with(|| (name, Vec::new()));
                entry.1.push((seq, delta));
            }

            for (eid, (name, pts)) in series {
                let Some((_, curr_delta)) = pts.iter().find(|(seq, _)| *seq == curr_seq).copied()
                else {
                    continue;
                };
                if curr_delta <= 0 {
                    continue;
                }
                let prior: Vec<f64> = pts
                    .iter()
                    .filter(|(seq, _)| *seq < curr_seq)
                    .map(|(_, d)| *d as f64)
                    .collect();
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
        let added_count: i64 = conn.query_row(
            "SELECT COUNT(*) FROM change_events WHERE snap_id = ?1 AND is_dir = 0 AND change_type = 'ADDED'",
            params![snap_id],
            |r| r.get(0),
        )?;
        if added_count >= config.file_burst_count_threshold {
            let added_bytes: i64 = conn.query_row(
                "SELECT COALESCE(SUM(delta_alloc), 0) FROM change_events WHERE snap_id = ?1 AND is_dir = 0 AND change_type = 'ADDED'",
                params![snap_id],
                |r| r.get(0),
            )?;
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
            "SELECT ce.entity_id, COALESCE(ce.new_name, '(temp)'), ce.delta_alloc
             FROM change_events ce
             JOIN extensions ex ON ex.ext_id = ce.ext_id
             WHERE ce.snap_id = ?1 AND ce.is_dir = 0 AND ex.category = 'temp'
               AND ce.delta_alloc >= ?2
             ORDER BY ce.delta_alloc DESC
             LIMIT 25",
        )?;
        let rows = stmt.query_map(params![snap_id, config.large_temp_file_bytes], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(2)?,
            ))
        })?;
        for r in rows {
            let (eid, name, delta) = r?;
            alerts.push(AnomalyAlert {
                kind: "LARGE_TEMP_FILE".to_string(),
                severity: "WARNING".to_string(),
                entity_id: Some(eid),
                name: name.clone(),
                delta_alloc_bytes: delta,
                z_score: None,
                message: format!(
                    "Large temporary/log file '{}' grew by {:.1} MiB.",
                    name,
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

        drop(store);
        let _ = std::fs::remove_file(&db_path);
        let _ = std::fs::remove_file(db_path.with_extension("db-wal"));
        let _ = std::fs::remove_file(db_path.with_extension("db-shm"));
    }
}
