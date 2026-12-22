use crate::anomaly::{detect_anomalies, AnomalyConfig};
use anyhow::{bail, Result};
use diskdrift_store::FsStore;
use rusqlite::{params, OptionalExtension};
use serde::Serialize;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::Path;

fn csv_escape(field: &str) -> String {
    if field.contains(',') || field.contains('"') || field.contains('\n') || field.contains('\r') {
        format!("\"{}\"", field.replace('"', "\"\""))
    } else {
        field.to_string()
    }
}

/// Streams materialized `change_events` for a snapshot to RFC 4180 CSV.
pub fn export_change_report_csv(store: &FsStore, snap_id: i64, out_path: &Path) -> Result<usize> {
    let conn = store.connection();
    validate_snapshot_id(conn, snap_id, None)?;
    export_change_report_csv_to_file(store, snap_id, File::create(out_path)?)
}

fn validate_snapshot_id(
    conn: &rusqlite::Connection,
    snap_id: i64,
    expected_volume_id: Option<i64>,
) -> Result<i64> {
    let row: Option<(i64, String)> = conn
        .query_row(
            "SELECT volume_id, status FROM snapshots WHERE snap_id = ?1",
            params![snap_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((vol_id, status)) = row else {
        bail!("Snapshot {} does not exist.", snap_id);
    };
    if status != "COMPLETED" {
        bail!("Snapshot {} is not COMPLETED (status: {}).", snap_id, status);
    }
    if let Some(exp_vol) = expected_volume_id {
        if vol_id != exp_vol {
            bail!(
                "Snapshot {} belongs to volume {}, not volume {}.",
                snap_id,
                vol_id,
                exp_vol
            );
        }
    }
    Ok(vol_id)
}

/// Streams materialized `change_events` for a snapshot to RFC 4180 CSV into an already-opened file.
pub fn export_change_report_csv_to_file(store: &FsStore, snap_id: i64, file: File) -> Result<usize> {
    let conn = store.connection();
    validate_snapshot_id(conn, snap_id, None)?;
    let mut writer = BufWriter::new(file);
    writeln!(
        writer,
        "event_id,change_type,is_dir,old_name,new_name,old_logical_bytes,new_logical_bytes,old_alloc_bytes,new_alloc_bytes,delta_alloc_bytes,confidence"
    )?;

    let mut stmt = conn.prepare(
        "SELECT event_id, change_type, is_dir, COALESCE(old_name, ''), COALESCE(new_name, ''),
                old_logical_size, new_logical_size, old_alloc_size, new_alloc_size, delta_alloc, confidence
         FROM change_events
         WHERE snap_id = ?1
         ORDER BY ABS(delta_alloc) DESC",
    )?;
    let mut rows = stmt.query(params![snap_id])?;
    let mut count = 0usize;
    while let Some(r) = rows.next()? {
        let old_name: String = r.get(3)?;
        let new_name: String = r.get(4)?;
        writeln!(
            writer,
            "{},{},{},{},{},{},{},{},{},{},{}",
            r.get::<_, i64>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, i64>(2)?,
            csv_escape(&old_name),
            csv_escape(&new_name),
            r.get::<_, i64>(5)?,
            r.get::<_, i64>(6)?,
            r.get::<_, i64>(7)?,
            r.get::<_, i64>(8)?,
            r.get::<_, i64>(9)?,
            r.get::<_, String>(10)?
        )?;
        count += 1;
    }
    writer.flush()?;
    Ok(count)
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct JsonChangeReport {
    volume_id: i64,
    snap_id: i64,
    anomalies: Vec<crate::anomaly::AnomalyAlert>,
    categories: Vec<diskdrift_store::CategoryGrowthRow>,
    events: Vec<diskdrift_store::DiffRow>,
}

/// Exports a full structured JSON change report including anomalies, category growth, and top events.
pub fn export_change_report_json(
    store: &FsStore,
    volume_id: i64,
    snap_id: i64,
    out_path: &Path,
    max_events: i64,
) -> Result<usize> {
    validate_snapshot_id(store.connection(), snap_id, Some(volume_id))?;
    export_change_report_json_to_file(store, volume_id, snap_id, File::create(out_path)?, max_events)
}

/// Exports a full structured JSON change report into an already-opened file.
pub fn export_change_report_json_to_file(
    store: &FsStore,
    volume_id: i64,
    snap_id: i64,
    file: File,
    max_events: i64,
) -> Result<usize> {
    validate_snapshot_id(store.connection(), snap_id, Some(volume_id))?;
    let anomalies = detect_anomalies(store, volume_id, snap_id, &AnomalyConfig::default())?;
    let categories = store.storage_growth_by_category(snap_id)?;
    let events = store.query_change_events(snap_id, None, 0, max_events, 0)?;
    let count = events.len();

    let report = JsonChangeReport {
        volume_id,
        snap_id,
        anomalies,
        categories,
        events,
    };
    let mut writer = BufWriter::new(file);
    serde_json::to_writer_pretty(&mut writer, &report)?;
    writer.flush()?;
    Ok(count)
}

/// Streams a complete point-in-time filesystem inventory at `snap_seq` directly to CSV
/// with O(1) memory overhead (safe for multi-million-entry drives).
pub fn export_snapshot_inventory_csv(
    store: &FsStore,
    volume_id: i64,
    snap_seq: i64,
    out_path: &Path,
) -> Result<usize> {
    resolve_completed_snap_id(store.connection(), volume_id, None, snap_seq)?;
    export_snapshot_inventory_csv_to_file(store, volume_id, snap_seq, File::create(out_path)?)
}

fn resolve_completed_snap_id(
    conn: &rusqlite::Connection,
    volume_id: i64,
    expected_snap_id: Option<i64>,
    snap_seq: i64,
) -> Result<i64> {
    let found_snap_id: Option<i64> = conn
        .query_row(
            "SELECT snap_id FROM snapshots
             WHERE volume_id = ?1 AND snap_seq = ?2 AND status = 'COMPLETED'
             LIMIT 1",
            params![volume_id, snap_seq],
            |r| r.get(0),
        )
        .optional()?;
    let Some(actual_snap_id) = found_snap_id else {
        bail!(
            "Snapshot #{} on volume {} no longer exists or is not COMPLETED.",
            snap_seq,
            volume_id
        );
    };
    if let Some(exp_id) = expected_snap_id {
        if actual_snap_id != exp_id {
            bail!(
                "Snapshot #{} on volume {} changed identity (expected {}, found {}).",
                snap_seq,
                volume_id,
                exp_id,
                actual_snap_id
            );
        }
    }
    Ok(actual_snap_id)
}

/// Streams a complete point-in-time filesystem inventory at `snap_seq` directly into an
/// already-opened file after validating the target snapshot exists cleanly.
pub fn export_snapshot_inventory_csv_to_file(
    store: &FsStore,
    volume_id: i64,
    snap_seq: i64,
    file: File,
) -> Result<usize> {
    export_snapshot_inventory_csv_checked_to_file(store, volume_id, None, snap_seq, file)
}

/// Streams a complete point-in-time filesystem inventory at `snap_seq` directly into an
/// already-opened file, verifying that the snapshot sequence (and optional `expected_snap_id`)
/// is still `COMPLETED` before writing any rows.
pub fn export_snapshot_inventory_csv_checked_to_file(
    store: &FsStore,
    volume_id: i64,
    expected_snap_id: Option<i64>,
    snap_seq: i64,
    file: File,
) -> Result<usize> {
    let conn = store.connection();
    resolve_completed_snap_id(conn, volume_id, expected_snap_id, snap_seq)?;
    let mut writer = BufWriter::new(file);
    writeln!(
        writer,
        "entity_id,parent_entity_id,name,is_dir,logical_bytes,alloc_bytes,file_count,dir_count,hard_link_count,is_partial"
    )?;

    // Stream without a sorting TEMP B-TREE so multi-million-entry exports remain O(1) memory.
    let mut stmt = conn.prepare(
        "SELECT ev.entity_id, ev.parent_entity_id, ev.name, e.is_dir,
                ev.logical_size, ev.alloc_size, ev.file_count, ev.dir_count,
                ev.hard_link_count, ev.is_partial
         FROM entity_versions ev
         JOIN entities e ON e.entity_id = ev.entity_id
         WHERE ev.volume_id = ?1
           AND ev.valid_from_seq <= ?2
           AND (ev.valid_to_seq IS NULL OR ev.valid_to_seq >= ?2)",
    )?;
    let mut rows = stmt.query(params![volume_id, snap_seq])?;
    let mut count = 0usize;
    while let Some(r) = rows.next()? {
        let peid: Option<i64> = r.get(1)?;
        let name: String = r.get(2)?;
        writeln!(
            writer,
            "{},{},{},{},{},{},{},{},{},{}",
            r.get::<_, i64>(0)?,
            peid.map(|v| v.to_string()).unwrap_or_default(),
            csv_escape(&name),
            r.get::<_, i64>(3)?,
            r.get::<_, i64>(4)?,
            r.get::<_, i64>(5)?,
            r.get::<_, i64>(6)?,
            r.get::<_, i64>(7)?,
            r.get::<_, i64>(8)?,
            r.get::<_, i64>(9)?
        )?;
        count += 1;
    }
    writer.flush()?;
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    #[test]
    fn exports_reject_invalid_or_cross_volume_snapshots_without_truncating_destination() {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db_path = std::env::temp_dir().join(format!("diskdrift_exp_test_{}.db", stamp));
        let out_path = std::env::temp_dir().join(format!("diskdrift_exp_out_{}.csv", stamp));
        std::fs::write(&out_path, b"keep-me").unwrap();

        let (store, _) = FsStore::open(&db_path).unwrap();
        let v1 = store.ensure_volume("C:\\", "NTFS").unwrap();
        let v2 = store.ensure_volume("D:\\", "NTFS").unwrap();
        store
            .connection()
            .execute(
                "INSERT INTO snapshots (volume_id, snap_seq, scan_mode, status, started_at, completed_at)
                 VALUES (?1, 1, 'FULL', 'COMPLETED', 1000, 1001)",
                params![v1],
            )
            .unwrap();
        let snap_id = store.connection().last_insert_rowid();

        assert!(export_change_report_csv(&store, 9999, &out_path).is_err());
        assert!(export_change_report_json(&store, v2, snap_id, &out_path, 100).is_err());
        assert!(export_snapshot_inventory_csv(&store, v1, 9999, &out_path).is_err());
        assert_eq!(std::fs::read(&out_path).unwrap(), b"keep-me");

        drop(store);
        let _ = std::fs::remove_file(&out_path);
        let _ = std::fs::remove_file(&db_path);
        let _ = std::fs::remove_file(db_path.with_extension("db-wal"));
        let _ = std::fs::remove_file(db_path.with_extension("db-shm"));
    }
}
