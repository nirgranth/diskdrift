#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use diskdrift_diff::DiffConfig;
use diskdrift_platform::usn_incremental::{
    query_current_usn_cursor, read_usn_delta_with_control, resolve_path_by_file_id,
    UsnIncrementalOutcome,
};
use diskdrift_platform::{
    default_scanner, drive_letter_of_path as drive_letter_of,
    list_system_drives as platform_list_drives, normalize_user_scan_root, query_volume_identity,
    to_win32_long_path, volume_fs_type, ScanConfig, ScanControl, SystemDriveInfo,
};
use diskdrift_store::queries::{HeatmapNode, SnapshotTimelinePoint, VolumeSummary};
use diskdrift_store::{
    CategoryGrowthRow, CommitSummary, DeleteSnapshotSummary, DiffPage, DiffRow, FsStore,
    TreemapNode,
};
use serde::Serialize;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tauri::ipc::Channel;
use tauri::{Manager, State};

enum ActiveOp {
    Idle,
    Scanning(Arc<ScanControl>),
    Deleting,
}

struct AppState {
    db_path: PathBuf,
    exclude_dirs: Vec<String>,
    store: Arc<Mutex<FsStore>>,
    active_control: Mutex<ActiveOp>,
}

struct ActiveControlGuard<'a> {
    slot: &'a Mutex<ActiveOp>,
}

impl Drop for ActiveControlGuard<'_> {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.slot.lock() {
            *guard = ActiveOp::Idle;
        }
    }
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct ExportResult {
    count: usize,
    path: String,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct DbInfo {
    db_path: String,
    size_bytes: u64,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase", tag = "event", content = "data")]
enum ScanProgressEvent {
    Started {
        root: String,
    },
    #[serde(rename_all = "camelCase")]
    Progress {
        files_scanned: u64,
        dirs_scanned: u64,
        access_denied: u64,
        total_alloc_bytes: u64,
        current_dir: String,
        elapsed_ms: u64,
        items_per_sec: u64,
        paused: bool,
    },
    #[serde(rename_all = "camelCase")]
    Committing {
        files_scanned: u64,
        dirs_scanned: u64,
    },
    #[serde(rename_all = "camelCase")]
    Completed {
        volume_id: i64,
        root_entity_id: Option<i64>,
        snap_id: i64,
        snap_seq: i64,
        files: u64,
        dirs: u64,
        elapsed_ms: u64,
        change_events: usize,
    },
    Cancelled,
    Error {
        message: String,
    },
}

#[tauri::command]
fn list_system_drives() -> Vec<SystemDriveInfo> {
    platform_list_drives()
}

#[tauri::command]
async fn get_volume_root(
    state: State<'_, AppState>,
    volume_id: i64,
    seq: i64,
) -> Result<Option<(i64, String)>, String> {
    let store_arc = Arc::clone(&state.store);
    tauri::async_runtime::spawn_blocking(move || {
        store_arc
            .lock()
            .unwrap()
            .get_volume_root_entity(volume_id, seq)
            .map_err(|e| e.to_string())
    })
    .await
    .map_err(|e| e.to_string())?
}

#[tauri::command]
async fn list_volumes(state: State<'_, AppState>) -> Result<Vec<VolumeSummary>, String> {
    let store_arc = Arc::clone(&state.store);
    tauri::async_runtime::spawn_blocking(move || {
        store_arc
            .lock()
            .unwrap()
            .list_volumes()
            .map_err(|e| e.to_string())
    })
    .await
    .map_err(|e| e.to_string())?
}

#[tauri::command]
async fn list_snapshot_timeline(
    state: State<'_, AppState>,
    volume_id: i64,
) -> Result<Vec<SnapshotTimelinePoint>, String> {
    let store_arc = Arc::clone(&state.store);
    tauri::async_runtime::spawn_blocking(move || {
        store_arc
            .lock()
            .unwrap()
            .list_snapshot_timeline(volume_id)
            .map_err(|e| e.to_string())
    })
    .await
    .map_err(|e| e.to_string())?
}

#[tauri::command]
async fn get_treemap(
    state: State<'_, AppState>,
    volume_id: i64,
    root_entity_id: i64,
    seq: i64,
    max_depth: i64,
    min_bytes: i64,
) -> Result<Vec<TreemapNode>, String> {
    let store_arc = Arc::clone(&state.store);
    tauri::async_runtime::spawn_blocking(move || {
        store_arc
            .lock()
            .unwrap()
            .treemap_drilldown(volume_id, root_entity_id, seq, max_depth, min_bytes)
            .map_err(|e| e.to_string())
    })
    .await
    .map_err(|e| e.to_string())?
}

#[tauri::command]
async fn get_heatmap(
    state: State<'_, AppState>,
    volume_id: i64,
    root_entity_id: i64,
    seq_a: i64,
    seq_b: i64,
) -> Result<Vec<HeatmapNode>, String> {
    let store_arc = Arc::clone(&state.store);
    tauri::async_runtime::spawn_blocking(move || {
        store_arc
            .lock()
            .unwrap()
            .heatmap_drilldown(volume_id, root_entity_id, seq_a, seq_b)
            .map_err(|e| e.to_string())
    })
    .await
    .map_err(|e| e.to_string())?
}

#[tauri::command]
async fn diff_snapshots(
    state: State<'_, AppState>,
    volume_id: i64,
    seq_a: i64,
    seq_b: i64,
    limit: i64,
) -> Result<Vec<DiffRow>, String> {
    let store_arc = Arc::clone(&state.store);
    tauri::async_runtime::spawn_blocking(move || {
        store_arc
            .lock()
            .unwrap()
            .diff_snapshots(volume_id, seq_a, seq_b, limit)
            .map_err(|e| e.to_string())
    })
    .await
    .map_err(|e| e.to_string())?
}

#[tauri::command]
#[allow(clippy::too_many_arguments)]
async fn query_diff_events(
    state: State<'_, AppState>,
    volume_id: i64,
    seq_a: i64,
    seq_b: i64,
    search: Option<String>,
    change_type: Option<String>,
    sort_by: Option<String>,
    limit: i64,
    offset: i64,
) -> Result<DiffPage, String> {
    let store_arc = Arc::clone(&state.store);
    tauri::async_runtime::spawn_blocking(move || {
        store_arc
            .lock()
            .unwrap()
            .query_diff_events(
                volume_id,
                seq_a,
                seq_b,
                search.as_deref(),
                change_type.as_deref(),
                sort_by.as_deref().unwrap_or("absDelta"),
                limit,
                offset,
            )
            .map_err(|e| e.to_string())
    })
    .await
    .map_err(|e| e.to_string())?
}

#[tauri::command]
async fn get_category_growth(
    state: State<'_, AppState>,
    snap_id: i64,
) -> Result<Vec<CategoryGrowthRow>, String> {
    let store_arc = Arc::clone(&state.store);
    tauri::async_runtime::spawn_blocking(move || {
        store_arc
            .lock()
            .unwrap()
            .storage_growth_by_category(snap_id)
            .map_err(|e| e.to_string())
    })
    .await
    .map_err(|e| e.to_string())?
}

#[tauri::command]
async fn get_category_growth_range(
    state: State<'_, AppState>,
    volume_id: i64,
    seq_a: i64,
    seq_b: i64,
) -> Result<Vec<CategoryGrowthRow>, String> {
    let store_arc = Arc::clone(&state.store);
    tauri::async_runtime::spawn_blocking(move || {
        store_arc
            .lock()
            .unwrap()
            .storage_growth_by_category_range(volume_id, seq_a, seq_b)
            .map_err(|e| e.to_string())
    })
    .await
    .map_err(|e| e.to_string())?
}

#[tauri::command]
async fn reconstruct_path(
    state: State<'_, AppState>,
    entity_id: i64,
    seq: i64,
) -> Result<Vec<(i64, String)>, String> {
    let store_arc = Arc::clone(&state.store);
    tauri::async_runtime::spawn_blocking(move || {
        store_arc
            .lock()
            .unwrap()
            .reconstruct_path(entity_id, seq)
            .map_err(|e| e.to_string())
    })
    .await
    .map_err(|e| e.to_string())?
}

struct EmitterGuard {
    done: Arc<AtomicBool>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl EmitterGuard {
    fn stop(&mut self) {
        self.done.store(true, Ordering::Release);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

impl Drop for EmitterGuard {
    fn drop(&mut self) {
        self.stop();
    }
}

fn start_progress_emitter(
    control: &Arc<ScanControl>,
    on_event: &Channel<ScanProgressEvent>,
    started: Instant,
) -> EmitterGuard {
    let done = Arc::new(AtomicBool::new(false));
    let done_clone = Arc::clone(&done);
    let ctrl_progress = Arc::clone(control);
    let ch_progress = on_event.clone();
    let handle = std::thread::spawn(move || {
        let mut last_paused = ctrl_progress.is_paused();
        while !done_clone.load(Ordering::Acquire) {
            std::thread::sleep(Duration::from_millis(120));
            if done_clone.load(Ordering::Acquire) {
                break;
            }
            let snap = ctrl_progress.progress_snapshot();
            let elapsed_ms = started.elapsed().as_millis() as u64;
            let total_items = snap.files_scanned + snap.dirs_scanned;
            let items_per_sec = total_items
                .saturating_mul(1000)
                .checked_div(elapsed_ms)
                .unwrap_or(0);
            if snap.paused != last_paused || total_items > 0 || snap.paused {
                last_paused = snap.paused;
                let _ = ch_progress.send(ScanProgressEvent::Progress {
                    files_scanned: snap.files_scanned,
                    dirs_scanned: snap.dirs_scanned,
                    access_denied: snap.access_denied,
                    total_alloc_bytes: snap.total_alloc_bytes,
                    current_dir: snap.current_dir,
                    elapsed_ms,
                    items_per_sec,
                    paused: snap.paused,
                });
            }
        }
    });
    EmitterGuard {
        done,
        handle: Some(handle),
    }
}

#[tauri::command]
async fn start_scan(
    state: State<'_, AppState>,
    root: String,
    threads: usize,
    force_full: Option<bool>,
    on_event: Channel<ScanProgressEvent>,
) -> Result<Option<CommitSummary>, String> {
    let norm_root = normalize_user_scan_root(&root);
    if norm_root.is_empty() {
        let msg = "Scan path cannot be empty.".to_string();
        let _ = on_event.send(ScanProgressEvent::Error { message: msg.clone() });
        return Err(msg);
    }

    let control = Arc::new(ScanControl::new());
    {
        let mut slot = state.active_control.lock().unwrap();
        match *slot {
            ActiveOp::Idle => *slot = ActiveOp::Scanning(Arc::clone(&control)),
            ActiveOp::Scanning(_) => return Err("A scan is already in progress.".to_string()),
            ActiveOp::Deleting => {
                return Err("Cannot start a scan while deleting a snapshot.".to_string())
            }
        }
    }
    let active_guard = ActiveControlGuard {
        slot: &state.active_control,
    };

    let root_check = PathBuf::from(&norm_root);
    let root_check_res = tauri::async_runtime::spawn_blocking(move || {
        let p = to_win32_long_path(&root_check);
        match std::fs::metadata(&p) {
            Ok(m) if m.is_dir() => Ok(()),
            Ok(_) => Err(format!("Scan path is not a directory: {}", root_check.display())),
            Err(_) => Err(format!(
                "Path does not exist or is inaccessible: {}",
                root_check.display()
            )),
        }
    })
    .await
    .map_err(|e| e.to_string())?;
    if control.is_cancelled() {
        drop(active_guard);
        let _ = on_event.send(ScanProgressEvent::Cancelled);
        return Ok(None);
    }
    if let Err(msg) = root_check_res {
        drop(active_guard);
        let _ = on_event.send(ScanProgressEvent::Error { message: msg.clone() });
        return Err(msg);
    }

    let _ = on_event.send(ScanProgressEvent::Started {
        root: norm_root.clone(),
    });
    let scan_started = Instant::now();
    let mut emitter_guard = start_progress_emitter(&control, &on_event, scan_started);

    let drive_letter = drive_letter_of(&norm_root);
    let is_drive_root = norm_root.len() == 3 && drive_letter.is_some();
    let store_arc_pre = Arc::clone(&state.store);
    let norm_root_pre = norm_root.clone();
    let (vol_id_opt, last_usn, fs_type, total_bytes) =
        match tauri::async_runtime::spawn_blocking(move || {
            let fs_type = volume_fs_type(Path::new(&norm_root_pre));
            // Only whole drives have a total size; 0 means "not measured" for custom folders.
            let total_bytes = platform_list_drives()
                .into_iter()
                .find(|d| d.mount_point.eq_ignore_ascii_case(&norm_root_pre))
                .map(|d| i64::try_from(d.total_bytes).unwrap_or(i64::MAX))
                .unwrap_or(0);

            let store = store_arc_pre.lock().unwrap();
            let vid_opt = store
                .lookup_volume(&norm_root_pre)
                .map_err(|e| e.to_string())?;
            let state_opt = match vid_opt {
                Some(vid) => store.get_last_usn_state(vid).map_err(|e| e.to_string())?,
                None => None,
            };
            Ok::<_, String>((vid_opt, state_opt, fs_type, total_bytes))
        })
        .await
        .map_err(|e| e.to_string())
        .and_then(|r| r)
        {
            Ok(v) => v,
            Err(msg) => {
                emitter_guard.stop();
                drop(active_guard);
                let _ = on_event.send(ScanProgressEvent::Error {
                    message: msg.clone(),
                });
                return Err(msg);
            }
        };

    if control.wait_if_paused_or_cancelled() {
        emitter_guard.stop();
        drop(active_guard);
        let _ = on_event.send(ScanProgressEvent::Cancelled);
        return Ok(None);
    }

    if !force_full.unwrap_or(true) && is_drive_root {
        if let (Some(dl), Some(vol_id), Some(prev)) = (drive_letter, vol_id_opt, last_usn) {
            if let Some(cursor) = prev.cursor {
                if prev.consecutive_incrementals < 10 {
                    let incremental_started = Instant::now();
                    let ctrl_inc = Arc::clone(&control);
                    let outcome = match tauri::async_runtime::spawn_blocking(move || {
                        read_usn_delta_with_control(dl, cursor, Some(&ctrl_inc))
                    })
                    .await
                    {
                        Ok(o) => o,
                        Err(e) => {
                            emitter_guard.stop();
                            drop(active_guard);
                            let msg = e.to_string();
                            let _ = on_event.send(ScanProgressEvent::Error {
                                message: msg.clone(),
                            });
                            return Err(msg);
                        }
                    };
                    match outcome {
                        UsnIncrementalOutcome::Cancelled => {
                            emitter_guard.stop();
                            drop(active_guard);
                            let _ = on_event.send(ScanProgressEvent::Cancelled);
                            return Ok(None);
                        }
                        UsnIncrementalOutcome::Delta {
                            new_cursor,
                            touched,
                            ..
                        } => {
                            if control.wait_if_paused_or_cancelled() {
                                emitter_guard.stop();
                                drop(active_guard);
                                let _ = on_event.send(ScanProgressEvent::Cancelled);
                                return Ok(None);
                            }
                            enum FilterStepOutcome {
                                Cancelled,
                                Fallback,
                                Filtered(Vec<diskdrift_platform::usn_incremental::UsnTouchedItem>),
                            }
                            let store_arc = Arc::clone(&state.store);
                            let exclude_dirs_inc = state.exclude_dirs.clone();
                            let ctrl_filter = Arc::clone(&control);
                            let filter_res = match tauri::async_runtime::spawn_blocking(move || {
                                if ctrl_filter.wait_if_paused_or_cancelled() {
                                    return Ok::<_, anyhow::Error>(FilterStepOutcome::Cancelled);
                                }
                                let filtered = {
                                    let store = store_arc.lock().unwrap();
                                    match store.filter_excluded_usn_items(
                                        vol_id,
                                        touched,
                                        &exclude_dirs_inc,
                                        |fid| resolve_path_by_file_id(dl, fid),
                                    ) {
                                        Ok(items) => items,
                                        Err(e)
                                            if e.downcast_ref::<diskdrift_store::incremental::IncrementalFallbackRequired>()
                                                .is_some() =>
                                        {
                                            return Ok(FilterStepOutcome::Fallback);
                                        }
                                        Err(e) => return Err(e),
                                    }
                                };
                                if ctrl_filter.wait_if_paused_or_cancelled() {
                                    return Ok(FilterStepOutcome::Cancelled);
                                }
                                Ok(FilterStepOutcome::Filtered(filtered))
                            })
                            .await
                            {
                                Ok(r) => r,
                                Err(e) => {
                                    emitter_guard.stop();
                                    drop(active_guard);
                                    let msg = e.to_string();
                                    let _ = on_event.send(ScanProgressEvent::Error {
                                        message: msg.clone(),
                                    });
                                    return Err(msg);
                                }
                            };

                            let mut filtered_items = None;
                            match filter_res {
                                Ok(FilterStepOutcome::Cancelled) => {
                                    emitter_guard.stop();
                                    drop(active_guard);
                                    let _ = on_event.send(ScanProgressEvent::Cancelled);
                                    return Ok(None);
                                }
                                Ok(FilterStepOutcome::Fallback) => {}
                                Ok(FilterStepOutcome::Filtered(items)) => {
                                    filtered_items = Some(items);
                                }
                                Err(e) => {
                                    emitter_guard.stop();
                                    drop(active_guard);
                                    return Err(e.to_string());
                                }
                            };

                            if let Some(filtered) = filtered_items {
                            // Stop progress emitter and enter non-cancellable committing phase before
                            // acquiring the store mutex for the incremental commit transaction.
                            emitter_guard.stop();
                            let _ = on_event.send(ScanProgressEvent::Committing {
                                files_scanned: filtered.len() as u64,
                                dirs_scanned: 0,
                            });

                            let store_arc = Arc::clone(&state.store);
                            let fs_type_inc = fs_type.clone();
                            let norm_root_inc = norm_root.clone();
                            let ctrl_commit = Arc::clone(&control);
                            let inc_res = tauri::async_runtime::spawn_blocking(move || {
                                let vol_identity = query_volume_identity(Path::new(&norm_root_inc));
                                let mut store = store_arc.lock().unwrap();
                                if ctrl_commit.is_cancelled() {
                                    return Ok::<_, anyhow::Error>(None);
                                }
                                store.update_volume_metadata(vol_id, &fs_type_inc, total_bytes)?;
                                store.backfill_volume_serial(vol_id, vol_identity.serial)?;
                                let inc = store.commit_incremental_snapshot_checked(
                                    vol_id,
                                    Some((prev.snap_id, cursor)),
                                    new_cursor,
                                    &filtered,
                                )?;
                                let root_eid = store
                                    .get_volume_root_entity(vol_id, inc.snap_seq)?
                                    .map(|(id, _)| id);
                                Ok(Some((inc, root_eid)))
                            })
                            .await
                            .map_err(|e| e.to_string())?;
                            match inc_res {
                                Ok(None) => {
                                    drop(active_guard);
                                    let _ = on_event.send(ScanProgressEvent::Cancelled);
                                    return Ok(None);
                                }
                                Ok(Some((inc, root_eid))) => {
                                    drop(active_guard);
                                    let _ = on_event.send(ScanProgressEvent::Completed {
                                        volume_id: vol_id,
                                        root_entity_id: root_eid,
                                        snap_id: inc.snap_id,
                                        snap_seq: inc.snap_seq,
                                        files: inc.total_files.max(0) as u64,
                                        dirs: inc.total_dirs.max(0) as u64,
                                        elapsed_ms: incremental_started.elapsed().as_millis() as u64,
                                        change_events: inc.change_events_materialized,
                                    });
                                    return Ok(Some(CommitSummary {
                                        snap_id: inc.snap_id,
                                        snap_seq: inc.snap_seq,
                                        deduped_hardlink_files: 0,
                                        deduped_alloc_bytes_saved: 0,
                                        partial_dirs_marked: 0,
                                        change_events_materialized: inc.change_events_materialized,
                                        total_logical_bytes: inc.total_logical_bytes,
                                        total_alloc_bytes: inc.total_alloc_bytes,
                                    }));
                                }
                                Err(e)
                                    if e.downcast_ref::<diskdrift_store::incremental::IncrementalFallbackRequired>()
                                        .is_some() =>
                                {
                                    // Resume scanning UI phase & emitter before falling through to full scan.
                                    let _ = on_event.send(ScanProgressEvent::Started {
                                        root: norm_root.clone(),
                                    });
                                    emitter_guard =
                                        start_progress_emitter(&control, &on_event, scan_started);
                                }
                                Err(e) => {
                                    drop(active_guard);
                                    return Err(e.to_string());
                                }
                            }
                            }
                        }
                        UsnIncrementalOutcome::FallbackRequired(_) => {}
                    }
                }
            }
        }
    }

    let pre_scan_cursor = if is_drive_root {
        if let Some(dl) = drive_letter {
            match tauri::async_runtime::spawn_blocking(move || query_current_usn_cursor(dl)).await
            {
                Ok(c) => c,
                Err(e) => {
                    emitter_guard.stop();
                    drop(active_guard);
                    let msg = e.to_string();
                    let _ = on_event.send(ScanProgressEvent::Error {
                        message: msg.clone(),
                    });
                    return Err(msg);
                }
            }
        } else {
            None
        }
    } else {
        None
    };

    let excludes = state.exclude_dirs.clone();
    let root_path = PathBuf::from(&norm_root);
    let ctrl_clone = Arc::clone(&control);

    let scan_res = tauri::async_runtime::spawn_blocking(move || {
        let scanner = default_scanner();
        let cfg = ScanConfig {
            worker_threads: threads.max(1),
            exclude_paths: excludes,
        };
        scanner.scan_root(&root_path, &cfg, &ctrl_clone)
    })
    .await
    .map_err(|e| e.to_string());

    let scan_res = match scan_res {
        Ok(r) => r,
        Err(e) => {
            emitter_guard.stop();
            drop(active_guard);
            let _ = on_event.send(ScanProgressEvent::Error { message: e.clone() });
            return Err(e);
        }
    };

    match scan_res {
        Ok(output) if output.cancelled => {
            emitter_guard.stop();
            drop(active_guard);
            let _ = on_event.send(ScanProgressEvent::Cancelled);
            Ok(None)
        }
        Ok(output) => {
            if control.wait_if_paused_or_cancelled() {
                emitter_guard.stop();
                drop(active_guard);
                let _ = on_event.send(ScanProgressEvent::Cancelled);
                return Ok(None);
            }
            emitter_guard.stop();
            let files = output.stats.files_scanned;
            let dirs = output.stats.dirs_scanned;
            let elapsed_ms = output.stats.elapsed.as_millis() as u64;
            let _ = on_event.send(ScanProgressEvent::Committing {
                files_scanned: files,
                dirs_scanned: dirs,
            });

            let store_arc = Arc::clone(&state.store);
            let norm_root_commit = norm_root.clone();
            let ctrl_commit_full = Arc::clone(&control);
            let commit_res = tauri::async_runtime::spawn_blocking(move || {
                let mut store = store_arc.lock().unwrap();
                if ctrl_commit_full.is_cancelled() {
                    return Ok::<_, anyhow::Error>(None);
                }
                let (vol_id, summary) = store.commit_full_snapshot_for_mount(
                    &norm_root_commit,
                    &fs_type,
                    total_bytes,
                    &output,
                    &DiffConfig::default(),
                    pre_scan_cursor,
                )?;
                let root_eid = store
                    .get_volume_root_entity(vol_id, summary.snap_seq)?
                    .map(|(id, _)| id);
                Ok(Some((vol_id, summary, root_eid)))
            })
            .await
            .map_err(|e| e.to_string())?;

            drop(active_guard);

            match commit_res {
                Ok(None) => {
                    let _ = on_event.send(ScanProgressEvent::Cancelled);
                    Ok(None)
                }
                Ok(Some((vol_id, summary, root_eid))) => {
                    let _ = on_event.send(ScanProgressEvent::Completed {
                        volume_id: vol_id,
                        root_entity_id: root_eid,
                        snap_id: summary.snap_id,
                        snap_seq: summary.snap_seq,
                        files,
                        dirs,
                        elapsed_ms,
                        change_events: summary.change_events_materialized,
                    });
                    Ok(Some(summary))
                }
                Err(e) => {
                    let msg = e.to_string();
                    let _ = on_event.send(ScanProgressEvent::Error {
                        message: msg.clone(),
                    });
                    Err(msg)
                }
            }
        }
        Err(e) => {
            emitter_guard.stop();
            drop(active_guard);
            let msg = e.to_string();
            let _ = on_event.send(ScanProgressEvent::Error {
                message: msg.clone(),
            });
            Err(msg)
        }
    }
}

#[tauri::command]
fn pause_scan(state: State<'_, AppState>) {
    if let ActiveOp::Scanning(ref ctrl) = *state.active_control.lock().unwrap() {
        ctrl.pause();
    }
}

#[tauri::command]
fn resume_scan(state: State<'_, AppState>) {
    if let ActiveOp::Scanning(ref ctrl) = *state.active_control.lock().unwrap() {
        ctrl.resume();
    }
}

#[tauri::command]
fn cancel_scan(state: State<'_, AppState>) {
    if let ActiveOp::Scanning(ref ctrl) = *state.active_control.lock().unwrap() {
        ctrl.cancel();
    }
}

/// Reconstructs the full absolute path of an entity at `seq` and reveals it in Windows Explorer
/// if it still exists on disk (strictly read-only).
#[tauri::command]
async fn reveal_entity_in_explorer(
    state: State<'_, AppState>,
    entity_id: i64,
    seq: i64,
) -> Result<bool, String> {
    let store_arc = Arc::clone(&state.store);
    tauri::async_runtime::spawn_blocking(move || {
        let parts = store_arc
            .lock()
            .unwrap()
            .reconstruct_path(entity_id, seq)
            .map_err(|e| e.to_string())?;
        if parts.is_empty() {
            return Ok(false);
        }
        let mut full = PathBuf::new();
        for (_, seg) in parts {
            full.push(seg);
        }
        if !to_win32_long_path(&full).exists() {
            return Ok(false);
        }
        #[cfg(windows)]
        {
            std::process::Command::new("explorer.exe")
                .args(["/select,", &full.to_string_lossy()])
                .spawn()
                .map_err(|e| e.to_string())?;
        }
        Ok(true)
    })
    .await
    .map_err(|e| e.to_string())?
}

#[tauri::command]
fn reveal_in_explorer(path: String) -> Result<(), String> {
    #[cfg(windows)]
    {
        std::process::Command::new("explorer.exe")
            .args(["/select,", &path])
            .spawn()
            .map_err(|e| e.to_string())?;
    }
    #[cfg(not(windows))]
    {
        let _ = path;
    }
    Ok(())
}


#[tauri::command]
async fn get_anomalies(
    state: State<'_, AppState>,
    volume_id: i64,
    snap_id: i64,
) -> Result<Vec<diskdrift_analytics::anomaly::AnomalyAlert>, String> {
    let store_arc = Arc::clone(&state.store);
    tauri::async_runtime::spawn_blocking(move || {
        let store = store_arc.lock().unwrap();
        diskdrift_analytics::anomaly::detect_anomalies(
            &store,
            volume_id,
            snap_id,
            &diskdrift_analytics::anomaly::AnomalyConfig::default(),
        )
        .map_err(|e| e.to_string())
    })
    .await
    .map_err(|e| e.to_string())?
}

fn open_unique_export_file(
    app: &tauri::AppHandle,
    requested: &str,
) -> Result<(PathBuf, std::fs::File), String> {
    let req_path = std::path::Path::new(requested);
    let file_name = req_path
        .file_name()
        .ok_or_else(|| format!("Invalid export filename: {}", requested))?;
    let base_dir = if req_path.is_absolute() {
        req_path
            .parent()
            .ok_or_else(|| format!("Invalid export directory: {}", requested))?
            .to_path_buf()
    } else {
        app.path()
            .download_dir()
            .or_else(|_| app.path().document_dir())
            .or_else(|_| app.path().app_local_data_dir())
            .map_err(|e| e.to_string())?
    };
    std::fs::create_dir_all(&base_dir).map_err(|e| e.to_string())?;

    let first = base_dir.join(file_name);
    let stem = first
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("export");
    let ext = first.extension().and_then(|s| s.to_str());
    for i in 0..10_000 {
        let candidate = if i == 0 {
            first.clone()
        } else {
            let name = match ext {
                Some(e) => format!("{}_{}.{}", stem, i, e),
                None => format!("{}_{}", stem, i),
            };
            base_dir.join(name)
        };
        match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&candidate)
        {
            Ok(file) => return Ok((candidate, file)),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e.to_string()),
        }
    }
    Err(format!(
        "Unable to reserve a unique export path for '{}' in '{}'.",
        requested,
        base_dir.display()
    ))
}

#[tauri::command]
async fn export_change_csv(
    app: tauri::AppHandle,
    state: State<'_, AppState>,
    snap_id: i64,
    out_path: String,
) -> Result<ExportResult, String> {
    let (resolved, file) = open_unique_export_file(&app, &out_path)?;
    let store_arc = Arc::clone(&state.store);
    tauri::async_runtime::spawn_blocking(move || {
        let store = store_arc.lock().unwrap();
        let count =
            match diskdrift_analytics::export::export_change_report_csv_to_file(&store, snap_id, file)
            {
                Ok(n) => n,
                Err(e) => {
                    let _ = std::fs::remove_file(&resolved);
                    return Err(e.to_string());
                }
            };
        Ok(ExportResult {
            count,
            path: resolved.to_string_lossy().into_owned(),
        })
    })
    .await
    .map_err(|e| e.to_string())?
}

#[tauri::command]
async fn export_change_json(
    app: tauri::AppHandle,
    state: State<'_, AppState>,
    volume_id: i64,
    snap_id: i64,
    out_path: String,
) -> Result<ExportResult, String> {
    let (resolved, file) = open_unique_export_file(&app, &out_path)?;
    let store_arc = Arc::clone(&state.store);
    tauri::async_runtime::spawn_blocking(move || {
        let store = store_arc.lock().unwrap();
        let count = match diskdrift_analytics::export::export_change_report_json_to_file(
            &store,
            volume_id,
            snap_id,
            file,
            10_000,
        ) {
            Ok(n) => n,
            Err(e) => {
                let _ = std::fs::remove_file(&resolved);
                return Err(e.to_string());
            }
        };
        Ok(ExportResult {
            count,
            path: resolved.to_string_lossy().into_owned(),
        })
    })
    .await
    .map_err(|e| e.to_string())?
}

#[tauri::command]
async fn export_inventory_csv(
    app: tauri::AppHandle,
    state: State<'_, AppState>,
    volume_id: i64,
    snap_id: Option<i64>,
    snap_seq: i64,
    out_path: String,
) -> Result<ExportResult, String> {
    let (resolved, file) = open_unique_export_file(&app, &out_path)?;
    let store_arc = Arc::clone(&state.store);
    tauri::async_runtime::spawn_blocking(move || {
        let store = store_arc.lock().unwrap();
        let count = match diskdrift_analytics::export::export_snapshot_inventory_csv_checked_to_file(
            &store,
            volume_id,
            snap_id,
            snap_seq,
            file,
        ) {
            Ok(n) => n,
            Err(e) => {
                let _ = std::fs::remove_file(&resolved);
                return Err(e.to_string());
            }
        };
        Ok(ExportResult {
            count,
            path: resolved.to_string_lossy().into_owned(),
        })
    })
    .await
    .map_err(|e| e.to_string())?
}


#[tauri::command]
async fn search_inventory(
    state: State<'_, AppState>,
    volume_id: i64,
    query: String,
    seq: Option<i64>,
    ext_filter: Option<String>,
    min_bytes: i64,
    limit: i64,
) -> Result<Vec<diskdrift_store::queries::SearchHit>, String> {
    let store_arc = Arc::clone(&state.store);
    tauri::async_runtime::spawn_blocking(move || {
        store_arc
            .lock()
            .unwrap()
            .search_inventory(volume_id, &query, seq, ext_filter.as_deref(), min_bytes, limit)
            .map_err(|e| e.to_string())
    })
    .await
    .map_err(|e| e.to_string())?
}

#[tauri::command]
async fn delete_snapshot(
    state: State<'_, AppState>,
    snap_id: i64,
) -> Result<DeleteSnapshotSummary, String> {
    {
        let mut slot = state.active_control.lock().unwrap();
        match *slot {
            ActiveOp::Idle => *slot = ActiveOp::Deleting,
            ActiveOp::Scanning(_) => {
                return Err("Cannot delete a snapshot while a scan is in progress.".to_string())
            }
            ActiveOp::Deleting => {
                return Err("Another snapshot deletion is already in progress.".to_string())
            }
        }
    }
    let _active_guard = ActiveControlGuard {
        slot: &state.active_control,
    };
    let store_arc = Arc::clone(&state.store);
    tauri::async_runtime::spawn_blocking(move || {
        let mut store = store_arc.lock().unwrap();
        store.delete_snapshot(snap_id)
    })
    .await
    .map_err(|e| e.to_string())?
    .map_err(|e| e.to_string())
}

#[tauri::command]
fn get_db_info(state: State<'_, AppState>) -> DbInfo {
    let size_bytes = std::fs::metadata(&state.db_path)
        .map(|m| m.len())
        .unwrap_or(0);
    DbInfo {
        db_path: state.db_path.to_string_lossy().into_owned(),
        size_bytes,
    }
}

fn resolve_db_dir(app: &tauri::App) -> PathBuf {
    if let Some(xdg) = std::env::var_os("XDG_CACHE_HOME") {
        let trimmed = xdg.to_string_lossy().trim().to_string();
        if !trimmed.is_empty() {
            return PathBuf::from(trimmed).join("DiskDrift");
        }
    }
    app.path()
        .app_cache_dir()
        .or_else(|_| app.path().app_local_data_dir())
        .unwrap_or_else(|_| PathBuf::from("."))
}

fn main() {
    tauri::Builder::default()
        .setup(|app| {
            let local_data_dir = app
                .path()
                .app_local_data_dir()
                .unwrap_or_else(|_| PathBuf::from("."));
            let db_dir = resolve_db_dir(app);
            let _ = std::fs::create_dir_all(&db_dir);
            let db_path = db_dir.join("diskdrift.db");

            let (store, _recovery) = FsStore::open(&db_path)?;
            let mut exclude_dirs = vec![db_dir.to_string_lossy().into_owned()];
            let local_str = local_data_dir.to_string_lossy().into_owned();
            if !exclude_dirs.iter().any(|d| d.eq_ignore_ascii_case(&local_str)) {
                exclude_dirs.push(local_str);
            }
            app.manage(AppState {
                db_path,
                exclude_dirs,
                store: Arc::new(Mutex::new(store)),
                active_control: Mutex::new(ActiveOp::Idle),
            });
            Ok(())
        })
        .invoke_handler(tauri::generate_handler![
            list_system_drives,
            get_volume_root,
            list_volumes,
            list_snapshot_timeline,
            get_treemap,
            get_heatmap,
            diff_snapshots,
            query_diff_events,
            get_category_growth,
            get_category_growth_range,
            reconstruct_path,
            start_scan,
            pause_scan,
            resume_scan,
            cancel_scan,
            reveal_in_explorer,
            reveal_entity_in_explorer,
            get_anomalies,
            export_change_csv,
            export_change_json,
            export_inventory_csv,
            search_inventory,
            delete_snapshot,
            get_db_info,
        ])
        .run(tauri::generate_context!())
        .expect("error while running DiskDrift Tauri application");
}

#[cfg(test)]
mod tests {
    use super::*;
    use diskdrift_platform::normalize_root_path as normalize_root_str;
    use diskdrift_platform::usn_incremental::UsnTouchedItem;
    use diskdrift_platform::{FileId128, ScanOutput, ScanStats, ScannedEntry};

    #[test]
    fn extended_length_root_and_drive_letter_normalize_consistently() {
        assert_eq!(normalize_root_str("\\\\?\\C:\\"), "C:\\");
        assert_eq!(normalize_root_str("\\\\?\\c:"), "C:\\");
        assert_eq!(normalize_root_str("\\\\?\\c:/"), "C:\\");
        assert_eq!(normalize_root_str("\\\\?\\E:\\Projects\\"), "E:\\Projects");
        assert_eq!(
            normalize_root_str("\\\\?\\UNC\\server\\share\\dir\\"),
            "\\\\server\\share\\dir"
        );
        assert_eq!(drive_letter_of("\\\\?\\C:\\"), Some('C'));
        assert_eq!(drive_letter_of("C:\\"), Some('C'));
        assert_eq!(drive_letter_of("\\\\?\\UNC\\server\\share"), None);
    }

    #[test]
    fn filter_excluded_usn_items_drops_db_dir_and_keeps_normal_files() {
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db_path = std::env::temp_dir().join(format!("diskdrift_app_usn_ex_{}.db", stamp));
        let (mut store, _) = FsStore::open(&db_path).unwrap();
        let fid = |lo: i64| FileId128 { hi: 0, lo };
        let dir = |id: i64, p: Option<i64>, name: &str| ScannedEntry {
            file_id: fid(id),
            parent_file_id: p.map(fid),
            name: name.to_string(),
            is_dir: true,
            logical_size: 0,
            alloc_size: 0,
            mtime_ns: 1,
            ctime_ns: 1,
            attributes: 0x10,
            reparse_tag: 0,
            hard_link_count: 1,
            is_cloud_placeholder: false,
        };
        let (vol_id, _) = store
            .commit_full_snapshot_for_mount(
                "D:\\",
                "NTFS",
                0,
                &ScanOutput {
                    entries: vec![
                        dir(1, None, "D:\\"),
                        dir(2, Some(1), "AppCache"),
                        dir(3, Some(2), "DiskDrift"),
                        dir(4, Some(1), "Docs"),
                    ],
                    errors: vec![],
                    stats: ScanStats {
                        dirs_scanned: 4,
                        ..Default::default()
                    },
                    cancelled: false,
                },
                &DiffConfig::default(),
                None,
            )
            .unwrap();

        // A directory that existed but is now deleted, so Windows cannot resolve its file ID.
        let deleted_dir = std::env::temp_dir().join(format!("diskdrift_app_gone_{}", stamp));
        std::fs::create_dir(&deleted_dir).unwrap();
        let deleted_dir_id = default_scanner()
            .scan_root(&deleted_dir, &ScanConfig::default(), &ScanControl::new())
            .unwrap()
            .entries[0]
            .file_id;
        std::fs::remove_dir(&deleted_dir).unwrap();
        let temp_drive = drive_letter_of(&deleted_dir.to_string_lossy()).unwrap();

        let touched = vec![
            UsnTouchedItem {
                file_id: fid(10),
                parent_file_id: Some(fid(3)),
                name: "diskdrift.db-wal".into(),
                is_deleted: false,
                was_renamed: false,
                live_stat: None,
            },
            UsnTouchedItem {
                file_id: fid(11),
                parent_file_id: Some(fid(4)),
                name: "report.pdf".into(),
                is_deleted: false,
                was_renamed: false,
                live_stat: None,
            },
            UsnTouchedItem {
                file_id: fid(12),
                parent_file_id: Some(deleted_dir_id),
                name: "unknown_parent.bin".into(),
                is_deleted: false,
                was_renamed: false,
                live_stat: None,
            },
        ];

        let kept = store.filter_excluded_usn_items(
            vol_id,
            touched,
            &["D:/AppCache/DiskDrift/".to_string()],
            |id| resolve_path_by_file_id(temp_drive, id),
        ).unwrap();
        let names: Vec<&str> = kept.iter().map(|i| i.name.as_str()).collect();
        assert_eq!(names, vec!["report.pdf", "unknown_parent.bin"]);

        drop(store);
        let _ = std::fs::remove_file(&db_path);
        let _ = std::fs::remove_file(db_path.with_extension("db-wal"));
        let _ = std::fs::remove_file(db_path.with_extension("db-shm"));
    }
}
