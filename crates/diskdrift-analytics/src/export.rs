use crate::anomaly::{detect_anomalies, AnomalyConfig};
use anyhow::Result;
use diskdrift_store::FsStore;
use rusqlite::params;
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
    let mut writer = BufWriter::new(File::create(out_path)?);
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
    let mut writer = BufWriter::new(File::create(out_path)?);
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
    let conn = store.connection();
    let mut writer = BufWriter::new(File::create(out_path)?);
    writeln!(
        writer,
        "entity_id,parent_entity_id,name,is_dir,logical_bytes,alloc_bytes,file_count,dir_count,hard_link_count,is_partial"
    )?;

    let mut stmt = conn.prepare(
        "SELECT ev.entity_id, ev.parent_entity_id, ev.name, e.is_dir,
                ev.logical_size, ev.alloc_size, ev.file_count, ev.dir_count,
                ev.hard_link_count, ev.is_partial
         FROM entity_versions ev
         JOIN entities e ON e.entity_id = ev.entity_id
         WHERE ev.volume_id = ?1
           AND ev.valid_from_seq <= ?2
           AND (ev.valid_to_seq IS NULL OR ev.valid_to_seq >= ?2)
         ORDER BY ev.alloc_size DESC",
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
