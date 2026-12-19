#![cfg(windows)]

use crate::{
    FileId128, ScanConfig, ScanControl, ScanErrorRecord, ScanOutput, ScanStats, ScannedEntry,
    SystemDriveInfo, UsnProbeResult, VolumeScanner, UNKNOWN_FS_TYPE,
};
use crossbeam_deque::{Injector, Steal, Worker};
use std::ffi::{OsStr, OsString};
use std::num::NonZeroUsize;
use std::os::windows::ffi::{OsStrExt, OsStringExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};
use usn_journal_rs::journal::{JournalIterOptions, UsnJournal};
use usn_journal_rs::volume::Volume;
use usn_journal_rs::UsnReason;
use windows::core::PCWSTR;
use windows::Win32::Foundation::{
    CloseHandle, GetLastError, SetLastError, ERROR_ACCESS_DENIED, ERROR_NO_MORE_FILES, HANDLE,
    WIN32_ERROR,
};
use windows::Win32::Storage::FileSystem::{
    CreateFileW, FileIdExtdDirectoryInfo, FileIdExtdDirectoryRestartInfo, FileIdInfo,
    GetCompressedFileSizeW, GetDiskFreeSpaceExW, GetDriveTypeW, GetFileInformationByHandleEx,
    GetLogicalDrives, GetVolumeInformationW, GetVolumePathNameW, FILE_ATTRIBUTE_COMPRESSED,
    FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_OFFLINE, FILE_ATTRIBUTE_RECALL_ON_DATA_ACCESS, FILE_ATTRIBUTE_RECALL_ON_OPEN,
    FILE_ATTRIBUTE_REPARSE_POINT, FILE_ATTRIBUTE_SPARSE_FILE, FILE_FLAG_BACKUP_SEMANTICS,
    FILE_FLAG_OPEN_REPARSE_POINT, FILE_ID_EXTD_DIR_INFO, FILE_ID_INFO, FILE_LIST_DIRECTORY,
    FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE, INVALID_FILE_SIZE, OPEN_EXISTING,
    SYNCHRONIZE,
};

const DIR_BUFFER_BYTES: usize = 128 * 1024;
const WINDOWS_TO_UNIX_EPOCH_100NS: i64 = 116_444_736_000_000_000;

pub struct Win32FileIdScanner;

struct DirTask {
    path: PathBuf,
    dir_file_id: FileId128,
}

/// Null-terminated UTF-16 path for Windows calls, with the `\\?\` prefix added to long paths.
fn to_wide_null(path: &Path) -> Vec<u16> {
    let long = crate::to_win32_long_path(path);
    let os: &OsStr = long.as_os_str();
    let mut wide: Vec<u16> = os.encode_wide().collect();
    wide.push(0);
    wide
}

fn filetime_to_unix_ns(ft_100ns: i64) -> i64 {
    ft_100ns
        .saturating_sub(WINDOWS_TO_UNIX_EPOCH_100NS)
        .saturating_mul(100)
}

fn file_id_128_from_bytes(bytes: &[u8; 16]) -> FileId128 {
    let lo = i64::from_le_bytes(bytes[0..8].try_into().unwrap());
    let hi = i64::from_le_bytes(bytes[8..16].try_into().unwrap());
    FileId128 { hi, lo }
}

/// Strictly read-only directory open: never requests write or data-read access,
/// and never follows reparse points.
unsafe fn open_dir_readonly(path: &Path) -> Result<HANDLE, i32> {
    let wide = to_wide_null(path);
    let handle = CreateFileW(
        PCWSTR(wide.as_ptr()),
        (FILE_LIST_DIRECTORY | SYNCHRONIZE).0,
        FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
        None,
        OPEN_EXISTING,
        FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
        None,
    );
    match handle {
        Ok(h) => Ok(h),
        Err(_) => Err(GetLastError().0 as i32),
    }
}

unsafe fn query_handle_file_id(handle: HANDLE) -> Result<FileId128, i32> {
    let mut info = FILE_ID_INFO::default();
    let res = GetFileInformationByHandleEx(
        handle,
        FileIdInfo,
        &mut info as *mut _ as *mut _,
        std::mem::size_of::<FILE_ID_INFO>() as u32,
    );
    if res.is_ok() {
        Ok(file_id_128_from_bytes(&info.FileId.Identifier))
    } else {
        Err(GetLastError().0 as i32)
    }
}

/// Queries actual physical allocated size on disk for NTFS compressed or sparse files.
/// Never called on dehydrated cloud placeholders so OneDrive/iCloud files are never hydrated.
unsafe fn query_compressed_alloc_size(path: &Path) -> Option<i64> {
    let wide = to_wide_null(path);
    let mut high: u32 = 0;
    SetLastError(WIN32_ERROR(0));
    let low = GetCompressedFileSizeW(PCWSTR(wide.as_ptr()), Some(&mut high));
    if low == INVALID_FILE_SIZE && GetLastError().0 != 0 {
        return None;
    }
    let combined = ((high as u64) << 32) | (low as u64);
    Some(combined as i64)
}

pub(crate) fn is_dehydrated_cloud_file(attrs: u32) -> bool {
    let mask = FILE_ATTRIBUTE_RECALL_ON_DATA_ACCESS.0
        | FILE_ATTRIBUTE_RECALL_ON_OPEN.0
        | FILE_ATTRIBUTE_OFFLINE.0;
    (attrs & mask) != 0
}

pub fn normalize_scan_root(root: &Path) -> PathBuf {
    PathBuf::from(crate::normalize_root_path(&root.to_string_lossy()))
}

fn normalize_exclude(ex: &str) -> String {
    crate::normalize_exclude_path(ex)
}

fn is_path_excluded(path_lower: &str, excludes: &[String]) -> bool {
    crate::is_path_excluded_normalized(path_lower, excludes)
}

fn has_child_exclude(path_lower: &str, excludes: &[String]) -> bool {
    crate::has_child_exclude_normalized(path_lower, excludes)
}

fn checked_dir_entry_name_len(
    entry_offset: usize,
    file_name_offset: usize,
    file_name_len_bytes: usize,
    buf_byte_len: usize,
) -> Option<usize> {
    if !file_name_len_bytes.is_multiple_of(2) {
        return None;
    }
    let end = entry_offset
        .checked_add(file_name_offset)?
        .checked_add(file_name_len_bytes)?;
    if end > buf_byte_len {
        return None;
    }
    Some(file_name_len_bytes / 2)
}

fn next_dir_entry_offset(
    entry_offset: usize,
    next_entry_offset: u32,
    buf_byte_len: usize,
) -> Option<usize> {
    if next_entry_offset == 0 {
        return None;
    }
    let next = entry_offset.checked_add(next_entry_offset as usize)?;
    if next >= buf_byte_len {
        return None;
    }
    Some(next)
}

fn synthetic_file_id(seed: &str) -> FileId128 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for b in seed.as_bytes() {
        hash ^= *b as u64;
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    FileId128 {
        hi: 0,
        lo: (hash | 1) as i64,
    }
}

/// Asks Windows which volume contains `path`, then for the name of that volume's file system.
pub(crate) fn query_volume_fs_type(path: &Path) -> Option<String> {
    let wide_path = to_wide_null(path);
    // The volume root can be longer than `path` when a relative path is expanded.
    let mut volume_root = vec![0u16; wide_path.len() + 1024];
    let mut fs_name = [0u16; 64];
    unsafe {
        GetVolumePathNameW(PCWSTR(wide_path.as_ptr()), &mut volume_root).ok()?;
        GetVolumeInformationW(
            PCWSTR(volume_root.as_ptr()),
            None,
            None,
            None,
            None,
            Some(&mut fs_name),
        )
        .ok()?;
    }
    let len = fs_name.iter().position(|&c| c == 0)?;
    (len > 0).then(|| String::from_utf16_lossy(&fs_name[..len]))
}

pub fn list_system_drives() -> Vec<SystemDriveInfo> {
    let mask = unsafe { GetLogicalDrives() };
    let mut drives = Vec::new();
    for idx in 0..26u32 {
        if (mask & (1u32 << idx)) == 0 {
            continue;
        }
        let letter = (b'A' + idx as u8) as char;
        let mount = format!("{}:\\", letter);
        let wide = to_wide_null(Path::new(&mount));
        let drive_type = unsafe { GetDriveTypeW(PCWSTR(wide.as_ptr())) };
        let drive_kind = match drive_type {
            2 => "Removable",
            3 => "Fixed",
            4 => "Network",
            5 => "CD-ROM",
            6 => "RAM Disk",
            _ => continue,
        };
        if drive_type == 5 {
            continue;
        }
        let mut label_buf = [0u16; 261];
        let mut fs_buf = [0u16; 64];
        let ok_vol = unsafe {
            GetVolumeInformationW(
                PCWSTR(wide.as_ptr()),
                Some(&mut label_buf),
                None,
                None,
                None,
                Some(&mut fs_buf),
            )
            .is_ok()
        };
        let label = if ok_vol {
            let end = label_buf.iter().position(|&c| c == 0).unwrap_or(0);
            OsString::from_wide(&label_buf[..end])
                .to_string_lossy()
                .into_owned()
        } else {
            String::new()
        };
        let fs_type = if ok_vol {
            let end = fs_buf.iter().position(|&c| c == 0).unwrap_or(0);
            let s = OsString::from_wide(&fs_buf[..end])
                .to_string_lossy()
                .into_owned();
            if s.is_empty() {
                UNKNOWN_FS_TYPE.to_string()
            } else {
                s
            }
        } else {
            UNKNOWN_FS_TYPE.to_string()
        };
        let mut free_avail: u64 = 0;
        let mut total_bytes: u64 = 0;
        let mut total_free: u64 = 0;
        let ok_space = unsafe {
            GetDiskFreeSpaceExW(
                PCWSTR(wide.as_ptr()),
                Some(&mut free_avail),
                Some(&mut total_bytes),
                Some(&mut total_free),
            )
            .is_ok()
        };
        if !ok_space && !ok_vol {
            continue;
        }
        let used_bytes = total_bytes.saturating_sub(total_free);
        drives.push(SystemDriveInfo {
            mount_point: mount,
            label,
            fs_type,
            drive_kind: drive_kind.to_string(),
            total_bytes,
            free_bytes: total_free,
            used_bytes,
        });
    }
    drives
}

impl VolumeScanner for Win32FileIdScanner {
    fn scan_root(
        &self,
        root: &Path,
        config: &ScanConfig,
        control: &ScanControl,
    ) -> anyhow::Result<ScanOutput> {
        let start = Instant::now();
        let norm_root = normalize_scan_root(root);
        let root_handle = unsafe {
            open_dir_readonly(&norm_root).map_err(|e| {
                anyhow::anyhow!("Failed to open root {:?}: Win32 error {}", norm_root, e)
            })?
        };
        let root_id = unsafe {
            let id = query_handle_file_id(root_handle);
            let _ = CloseHandle(root_handle);
            match id {
                Ok(fid) if fid.hi != 0 || fid.lo != 0 => fid,
                _ => synthetic_file_id(&norm_root.to_string_lossy()),
            }
        };

        let injector = Arc::new(Injector::<DirTask>::new());
        injector.push(DirTask {
            path: norm_root.clone(),
            dir_file_id: root_id,
        });
        control.add_progress(0, 1, 0, 0);
        control.try_set_current_dir(&norm_root);

        let pending = Arc::new(AtomicUsize::new(1));
        let files_scanned = Arc::new(AtomicU64::new(0));
        let dirs_scanned = Arc::new(AtomicU64::new(1));
        let access_denied = Arc::new(AtomicU64::new(0));
        let reparse_skipped = Arc::new(AtomicU64::new(0));
        let cloud_placeholders = Arc::new(AtomicU64::new(0));
        let compressed_checked = Arc::new(AtomicU64::new(0));
        let total_logical = Arc::new(AtomicU64::new(0));
        let total_alloc = Arc::new(AtomicU64::new(0));

        let entries_out = Arc::new(Mutex::new(Vec::<ScannedEntry>::with_capacity(100_000)));
        let errors_out = Arc::new(Mutex::new(Vec::<ScanErrorRecord>::new()));

        entries_out.lock().unwrap().push(ScannedEntry {
            file_id: root_id,
            parent_file_id: None,
            name: norm_root.to_string_lossy().into_owned(),
            is_dir: true,
            logical_size: 0,
            alloc_size: 0,
            mtime_ns: 0,
            ctime_ns: 0,
            attributes: FILE_ATTRIBUTE_DIRECTORY.0,
            reparse_tag: 0,
            hard_link_count: 1,
            is_cloud_placeholder: false,
        });

        let num_workers = config.worker_threads.max(1);
        let mut workers = Vec::with_capacity(num_workers);
        let mut stealers = Vec::with_capacity(num_workers);
        for _ in 0..num_workers {
            let w = Worker::<DirTask>::new_fifo();
            stealers.push(w.stealer());
            workers.push(w);
        }
        let stealers = Arc::new(stealers);
        let excludes: Arc<Vec<String>> = Arc::new(
            config
                .exclude_paths
                .iter()
                .map(|s| normalize_exclude(s))
                .collect(),
        );

        thread::scope(|s| {
            for worker in workers {
                let injector = Arc::clone(&injector);
                let stealers = Arc::clone(&stealers);
                let pending = Arc::clone(&pending);
                let files_scanned = Arc::clone(&files_scanned);
                let dirs_scanned = Arc::clone(&dirs_scanned);
                let access_denied = Arc::clone(&access_denied);
                let reparse_skipped = Arc::clone(&reparse_skipped);
                let cloud_placeholders = Arc::clone(&cloud_placeholders);
                let compressed_checked = Arc::clone(&compressed_checked);
                let total_logical = Arc::clone(&total_logical);
                let total_alloc = Arc::clone(&total_alloc);
                let entries_out = Arc::clone(&entries_out);
                let errors_out = Arc::clone(&errors_out);
                let excludes = Arc::clone(&excludes);

                s.spawn(move || {
                    let mut buf = vec![0u64; DIR_BUFFER_BYTES / std::mem::size_of::<u64>()];
                    let buf_byte_len = buf.len() * std::mem::size_of::<u64>();
                    let mut local_entries = Vec::<ScannedEntry>::with_capacity(4096);
                    let mut local_errors = Vec::<ScanErrorRecord>::new();
                    let mut idle_spins: u32 = 0;

                    loop {
                        if control.wait_if_paused_or_cancelled() {
                            break;
                        }

                        let task = worker.pop().or_else(|| {
                            loop {
                                match injector.steal_batch_and_pop(&worker) {
                                    Steal::Success(t) => return Some(t),
                                    Steal::Retry => continue,
                                    Steal::Empty => break,
                                }
                            }
                            for st in stealers.iter() {
                                if let Steal::Success(t) = st.steal() {
                                    return Some(t);
                                }
                            }
                            None
                        });

                        let Some(task) = task else {
                            if pending.load(Ordering::Acquire) == 0 || control.is_cancelled() {
                                break;
                            }
                            idle_spins += 1;
                            if idle_spins < 8 {
                                thread::yield_now();
                            } else {
                                thread::sleep(Duration::from_micros(250));
                            }
                            continue;
                        };
                        idle_spins = 0;

                        let path_lower = task.path.to_string_lossy().to_ascii_lowercase();
                        if is_path_excluded(&path_lower, &excludes) {
                            pending.fetch_sub(1, Ordering::Release);
                            continue;
                        }
                        let has_child_exclude = has_child_exclude(&path_lower, &excludes);

                        control.try_set_current_dir(&task.path);
                        let mut dir_files: u64 = 0;
                        let mut dir_subdirs: u64 = 0;
                        let mut dir_logical: u64 = 0;
                        let mut dir_alloc: u64 = 0;
                        let mut dir_denied: u64 = 0;

                        unsafe {
                            let handle = match open_dir_readonly(&task.path) {
                                Ok(h) => h,
                                Err(code) => {
                                    if code == ERROR_ACCESS_DENIED.0 as i32 {
                                        dir_denied += 1;
                                        access_denied.fetch_add(1, Ordering::Relaxed);
                                    }
                                    control.add_progress(0, 0, dir_denied, 0);
                                    local_errors.push(ScanErrorRecord {
                                        dir_file_id: Some(task.dir_file_id),
                                        path: task.path.to_string_lossy().into_owned(),
                                        os_error_code: code,
                                        message: format!("Win32 CreateFileW error {}", code),
                                    });
                                    pending.fetch_sub(1, Ordering::Release);
                                    continue;
                                }
                            };

                            let mut first_call = true;
                            loop {
                                if control.is_cancelled() {
                                    break;
                                }
                                let info_class = if first_call {
                                    first_call = false;
                                    FileIdExtdDirectoryRestartInfo
                                } else {
                                    FileIdExtdDirectoryInfo
                                };

                                let res = GetFileInformationByHandleEx(
                                    handle,
                                    info_class,
                                    buf.as_mut_ptr() as *mut _,
                                    buf_byte_len as u32,
                                );

                                if res.is_err() {
                                    let code = GetLastError().0 as i32;
                                    if code != ERROR_NO_MORE_FILES.0 as i32 {
                                        local_errors.push(ScanErrorRecord {
                                            dir_file_id: Some(task.dir_file_id),
                                            path: task.path.to_string_lossy().into_owned(),
                                            os_error_code: code,
                                            message: format!(
                                                "GetFileInformationByHandleEx error {}",
                                                code
                                            ),
                                        });
                                    }
                                    break;
                                }

                                let base_ptr = buf.as_ptr() as *const u8;
                                let info_align = std::mem::align_of::<FILE_ID_EXTD_DIR_INFO>();
                                let info_size = std::mem::size_of::<FILE_ID_EXTD_DIR_INFO>();
                                let mut offset = 0usize;
                                loop {
                                    if offset.saturating_add(info_size) > buf_byte_len
                                        || !(base_ptr.add(offset) as usize).is_multiple_of(info_align)
                                    {
                                        local_errors.push(ScanErrorRecord {
                                            dir_file_id: Some(task.dir_file_id),
                                            path: task.path.to_string_lossy().into_owned(),
                                            os_error_code: -1,
                                            message: format!(
                                                "Unaligned or out-of-bounds directory buffer offset {}",
                                                offset
                                            ),
                                        });
                                        break;
                                    }
                                    let info = &*(base_ptr.add(offset)
                                        as *const FILE_ID_EXTD_DIR_INFO);
                                    let file_name_offset =
                                        std::mem::offset_of!(FILE_ID_EXTD_DIR_INFO, FileName);
                                    let Some(name_len_u16) = checked_dir_entry_name_len(
                                        offset,
                                        file_name_offset,
                                        info.FileNameLength as usize,
                                        buf_byte_len,
                                    ) else {
                                        local_errors.push(ScanErrorRecord {
                                            dir_file_id: Some(task.dir_file_id),
                                            path: task.path.to_string_lossy().into_owned(),
                                            os_error_code: -1,
                                            message: format!(
                                                "Invalid FileNameLength {} at directory buffer offset {}",
                                                info.FileNameLength, offset
                                            ),
                                        });
                                        break;
                                    };
                                    let name_slice = std::slice::from_raw_parts(
                                        info.FileName.as_ptr(),
                                        name_len_u16,
                                    );
                                    let name = OsString::from_wide(name_slice)
                                        .to_string_lossy()
                                        .into_owned();

                                    if name != "." && name != ".." {
                                        let attrs = info.FileAttributes;
                                        let is_dir = (attrs & FILE_ATTRIBUTE_DIRECTORY.0) != 0;
                                        let child_excluded = has_child_exclude && {
                                            let child_lower = format!(
                                                "{}\\{}",
                                                path_lower.trim_end_matches(['\\', '/']),
                                                name.to_ascii_lowercase()
                                            );
                                            is_path_excluded(&child_lower, &excludes)
                                        };
                                        if !child_excluded {
                                            let is_reparse =
                                                (attrs & FILE_ATTRIBUTE_REPARSE_POINT.0) != 0;
                                            let is_cloud =
                                                !is_dir && is_dehydrated_cloud_file(attrs);
                                            let raw_fid =
                                                file_id_128_from_bytes(&info.FileId.Identifier);
                                            let file_id = if raw_fid.hi == 0 && raw_fid.lo == 0 {
                                                synthetic_file_id(
                                                    &task.path.join(&name).to_string_lossy(),
                                                )
                                            } else {
                                                raw_fid
                                            };

                                            let logical = if is_dir { 0 } else { info.EndOfFile };
                                            let alloc = if is_dir {
                                                0
                                            } else if is_cloud {
                                                cloud_placeholders.fetch_add(1, Ordering::Relaxed);
                                                0
                                            } else if (attrs
                                                & (FILE_ATTRIBUTE_COMPRESSED.0
                                                    | FILE_ATTRIBUTE_SPARSE_FILE.0))
                                                != 0
                                            {
                                                compressed_checked.fetch_add(1, Ordering::Relaxed);
                                                let child_path = task.path.join(&name);
                                                query_compressed_alloc_size(&child_path)
                                                    .unwrap_or(info.AllocationSize)
                                            } else {
                                                info.AllocationSize
                                            };

                                            local_entries.push(ScannedEntry {
                                                file_id,
                                                parent_file_id: Some(task.dir_file_id),
                                                name: name.clone(),
                                                is_dir,
                                                logical_size: logical,
                                                alloc_size: alloc,
                                                mtime_ns: filetime_to_unix_ns(info.LastWriteTime),
                                                ctime_ns: filetime_to_unix_ns(info.CreationTime),
                                                attributes: attrs,
                                                reparse_tag: if is_reparse {
                                                    info.ReparsePointTag
                                                } else {
                                                    0
                                                },
                                                hard_link_count: 1,
                                                is_cloud_placeholder: is_cloud,
                                            });

                                            if is_dir {
                                                dir_subdirs += 1;
                                                if is_reparse {
                                                    reparse_skipped.fetch_add(1, Ordering::Relaxed);
                                                } else {
                                                    pending.fetch_add(1, Ordering::AcqRel);
                                                    worker.push(DirTask {
                                                        path: task.path.join(&name),
                                                        dir_file_id: file_id,
                                                    });
                                                }
                                            } else {
                                                dir_files += 1;
                                                dir_logical += logical.max(0) as u64;
                                                dir_alloc += alloc.max(0) as u64;
                                            }
                                        }
                                    }

                                    let Some(next_offset) = next_dir_entry_offset(
                                        offset,
                                        info.NextEntryOffset,
                                        buf_byte_len,
                                    ) else {
                                        break;
                                    };
                                    offset = next_offset;
                                }
                            }

                            let _ = CloseHandle(handle);
                        }

                        if dir_files > 0 {
                            files_scanned.fetch_add(dir_files, Ordering::Relaxed);
                        }
                        if dir_subdirs > 0 {
                            dirs_scanned.fetch_add(dir_subdirs, Ordering::Relaxed);
                        }
                        if dir_logical > 0 {
                            total_logical.fetch_add(dir_logical, Ordering::Relaxed);
                        }
                        if dir_alloc > 0 {
                            total_alloc.fetch_add(dir_alloc, Ordering::Relaxed);
                        }
                        control.add_progress(dir_files, dir_subdirs, 0, dir_alloc);

                        if local_entries.len() >= 16_384 {
                            entries_out.lock().unwrap().append(&mut local_entries);
                        }
                        pending.fetch_sub(1, Ordering::Release);
                    }

                    if !local_entries.is_empty() {
                        entries_out.lock().unwrap().append(&mut local_entries);
                    }
                    if !local_errors.is_empty() {
                        errors_out.lock().unwrap().append(&mut local_errors);
                    }
                });
            }
        });

        let stats = ScanStats {
            files_scanned: files_scanned.load(Ordering::Relaxed),
            dirs_scanned: dirs_scanned.load(Ordering::Relaxed),
            access_denied: access_denied.load(Ordering::Relaxed),
            reparse_skipped: reparse_skipped.load(Ordering::Relaxed),
            cloud_placeholders: cloud_placeholders.load(Ordering::Relaxed),
            compressed_or_sparse_checked: compressed_checked.load(Ordering::Relaxed),
            total_logical_bytes: total_logical.load(Ordering::Relaxed),
            total_alloc_bytes: total_alloc.load(Ordering::Relaxed),
            elapsed: start.elapsed(),
        };

        let entries = Arc::try_unwrap(entries_out).unwrap().into_inner().unwrap();
        let errors = Arc::try_unwrap(errors_out).unwrap().into_inner().unwrap();
        Ok(ScanOutput {
            entries,
            errors,
            stats,
            cancelled: control.is_cancelled(),
        })
    }
}

/// Probes the NTFS USN Change Journal on the specified drive letter (requires Administrator).
pub fn probe_usn_journal(drive_letter: char, max_sample: usize) -> anyhow::Result<UsnProbeResult> {
    let start = Instant::now();
    let volume = Volume::from_drive_letter(drive_letter)?;
    let journal = UsnJournal::new(&volume);
    let data = journal.query()?;

    let opts = JournalIterOptions::builder()
        .start_usn(data.first_usn)
        .reason_mask(UsnReason::ALL)
        .only_on_close(true)
        .buffer_bytes(NonZeroUsize::new(64 * 1024).unwrap())
        .build()?;

    let mut count = 0usize;
    for rec in journal.try_iter_with_options(opts)? {
        let _entry = rec?;
        count += 1;
        if count >= max_sample {
            break;
        }
    }

    Ok(UsnProbeResult {
        drive_letter,
        journal_id: data.journal_id,
        first_usn: data.first_usn.into(),
        next_usn: data.next_usn.into(),
        lowest_valid_usn: data.lowest_valid_usn.into(),
        max_size_bytes: data.maximum_size,
        sample_records_read: count,
        sample_elapsed: start.elapsed(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::time::{SystemTime, UNIX_EPOCH};

    #[test]
    fn root_normalization_and_exclude_matching() {
        assert_eq!(normalize_scan_root(Path::new("d:")), PathBuf::from("D:\\"));
        assert_eq!(normalize_scan_root(Path::new("c:\\")), PathBuf::from("C:\\"));
        assert_eq!(normalize_scan_root(Path::new("C:\\dev\\")), PathBuf::from("C:\\dev"));
        assert_eq!(normalize_scan_root(Path::new("\\\\?\\C:\\")), PathBuf::from("C:\\"));
        assert_eq!(normalize_scan_root(Path::new("\\\\?\\C:")), PathBuf::from("C:\\"));
        assert_eq!(normalize_scan_root(Path::new("\\\\?\\c:/")), PathBuf::from("C:\\"));
        assert_eq!(
            normalize_scan_root(Path::new("\\\\?\\Volume{12345678-1234-1234-1234-1234567890ab}")),
            PathBuf::from("\\\\?\\Volume{12345678-1234-1234-1234-1234567890ab}\\")
        );
        assert_eq!(
            normalize_scan_root(Path::new("\\\\?\\GLOBALROOT\\Device\\HarddiskVolume1\\")),
            PathBuf::from("\\\\?\\GLOBALROOT\\Device\\HarddiskVolume1\\")
        );

        let ex = vec![normalize_exclude("C:\\app\\data\\")];
        assert!(is_path_excluded("c:\\app\\data", &ex));
        assert!(is_path_excluded("c:\\app\\data\\wal", &ex));
        assert!(!is_path_excluded("c:\\app\\data2", &ex));

        // Drive-root trailing backslash child exclusion check
        let root_ex = vec![normalize_exclude("D:\\diskdrift_bench.db")];
        assert!(has_child_exclude("d:\\", &root_ex));
        assert!(!has_child_exclude("e:\\", &root_ex));
        let sub_ex = vec![normalize_exclude("D:\\sub\\diskdrift_bench.db")];
        assert!(has_child_exclude("d:\\sub", &sub_ex));
        assert!(!has_child_exclude("d:\\sub2", &sub_ex));

        // Extended-length \\?\ roots, \\?\UNC\, and forward-slash exclude normalization
        let plain_ex = vec![normalize_exclude("D:\\AppCache\\DiskDrift")];
        assert!(is_path_excluded("\\\\?\\d:\\appcache\\diskdrift", &plain_ex));
        assert!(is_path_excluded("\\\\?\\d:\\appcache\\diskdrift\\diskdrift.db", &plain_ex));
        assert!(has_child_exclude("\\\\?\\d:\\", &plain_ex));
        assert!(has_child_exclude("\\\\?\\d:\\appcache", &plain_ex));

        let slash_ex = vec![normalize_exclude("D:/AppCache/DiskDrift/")];
        assert!(is_path_excluded("d:\\appcache\\diskdrift", &slash_ex));
        assert!(is_path_excluded("d:\\appcache\\diskdrift\\wal", &slash_ex));
        assert!(has_child_exclude("d:\\appcache", &slash_ex));

        let ext_ex = vec![normalize_exclude("\\\\?\\D:\\AppCache\\DiskDrift")];
        assert!(is_path_excluded("d:\\appcache\\diskdrift", &ext_ex));

        let unc_ex = vec![normalize_exclude("\\\\?\\UNC\\srv\\share\\db")];
        assert!(is_path_excluded("\\\\srv\\share\\db\\file.db", &unc_ex));
        assert!(is_path_excluded("\\\\?\\unc\\srv\\share\\db\\file.db", &unc_ex));
    }

    #[test]
    fn system_drives_and_temp_scan_work() {
        let drives = list_system_drives();
        assert!(!drives.is_empty());
        assert!(drives.iter().any(|d| d.mount_point.eq_ignore_ascii_case("C:\\")));

        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = std::env::temp_dir().join(format!("diskdrift_plat_test_{}", stamp));
        let kept = root.join("kept");
        let skipped = root.join("skipped");
        fs::create_dir_all(&kept).unwrap();
        fs::create_dir_all(&skipped).unwrap();
        fs::write(kept.join("a.bin"), vec![1u8; 4096]).unwrap();
        fs::write(skipped.join("b.bin"), vec![2u8; 8192]).unwrap();

        let ctrl = ScanControl::new();
        let cfg = ScanConfig {
            worker_threads: 2,
            exclude_paths: vec![skipped.to_string_lossy().into_owned()],
        };
        let out = Win32FileIdScanner.scan_root(&root, &cfg, &ctrl).unwrap();
        let _ = fs::remove_dir_all(&root);

        assert!(!out.cancelled);
        assert_eq!(out.stats.files_scanned, 1);
        assert_eq!(out.stats.dirs_scanned, 2); // root + kept only; skipped excluded completely
        assert!(!out.entries.iter().any(|e| e.name == "skipped"));
        assert!(out.stats.total_logical_bytes >= 4096);
        let prog = ctrl.progress_snapshot();
        assert_eq!(prog.files_scanned, 1);
        assert_eq!(prog.dirs_scanned, 2);
    }

    #[test]
    fn volume_fs_type_matches_every_readable_drive() {
        let drives = list_system_drives();
        assert!(drives.iter().any(|d| d.fs_type != UNKNOWN_FS_TYPE));
        for drive in drives {
            assert_eq!(
                crate::volume_fs_type(Path::new(&drive.mount_point)),
                drive.fs_type,
                "{}",
                drive.mount_point
            );
        }
    }

    #[test]
    fn volume_fs_type_handles_subfolders_and_long_paths() {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = std::env::temp_dir().join(format!("diskdrift_fs_type_{}", stamp));
        let mut long_path = root.clone();
        while long_path.as_os_str().len() < 400 {
            long_path.push("a_folder_name_that_makes_the_path_long");
        }
        fs::create_dir_all(crate::to_win32_long_path(&long_path)).unwrap();

        let drive_letter = crate::drive_letter_of_path(&root.to_string_lossy()).unwrap();
        let drive = list_system_drives()
            .into_iter()
            .find(|d| d.mount_point.starts_with(drive_letter))
            .unwrap();
        let root_fs_type = crate::volume_fs_type(&root);
        let long_fs_type = crate::volume_fs_type(&long_path);
        let _ = fs::remove_dir_all(crate::to_win32_long_path(&root));

        assert_ne!(drive.fs_type, UNKNOWN_FS_TYPE);
        assert_eq!(root_fs_type, drive.fs_type);
        assert_eq!(long_fs_type, drive.fs_type);
    }

    /// Without the prefix, `GetVolumePathNameW` misses junctions and mounts deep in long paths.
    #[test]
    fn long_paths_are_passed_to_windows_with_the_extended_prefix() {
        let long_path = format!("C:\\{}", "folder\\".repeat(60));
        let expected: Vec<u16> = format!("\\\\?\\{}\0", long_path).encode_utf16().collect();
        assert_eq!(to_wide_null(Path::new(&long_path)), expected);
    }

    #[test]
    fn volume_fs_type_is_unknown_for_a_volume_that_does_not_exist() {
        let missing = Path::new("\\\\?\\Volume{00000000-0000-0000-0000-000000000000}\\");
        assert_eq!(crate::volume_fs_type(missing), UNKNOWN_FS_TYPE);
    }

    #[test]
    fn dir_buffer_bounds_and_offset_checks() {
        assert_eq!(checked_dir_entry_name_len(0, 88, 12, 100), Some(6));
        assert_eq!(checked_dir_entry_name_len(0, 88, 13, 200), None); // odd byte length
        assert_eq!(checked_dir_entry_name_len(0, 88, 14, 100), None); // exceeds buf
        assert_eq!(checked_dir_entry_name_len(usize::MAX, 88, 4, 100), None); // overflow

        assert_eq!(next_dir_entry_offset(0, 0, 128), None);
        assert_eq!(next_dir_entry_offset(0, 64, 128), Some(64));
        assert_eq!(next_dir_entry_offset(64, 64, 128), None); // == buf_byte_len
        assert_eq!(next_dir_entry_offset(100, 64, 128), None); // > buf_byte_len
        assert_eq!(next_dir_entry_offset(usize::MAX - 4, 16, usize::MAX), None); // overflow
    }
}
