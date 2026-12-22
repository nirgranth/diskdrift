#![cfg(not(windows))]

use crate::{
    FileId128, ScanConfig, ScanControl, ScanErrorRecord, ScanOutput, ScanStats, ScannedEntry,
    VolumeScanner,
};
use std::collections::HashSet;
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::time::{Instant, UNIX_EPOCH};

pub struct PortableFsScanner;

impl VolumeScanner for PortableFsScanner {
    fn scan_root(
        &self,
        root: &Path,
        config: &ScanConfig,
        control: &ScanControl,
    ) -> anyhow::Result<ScanOutput> {
        let start = Instant::now();
        let mut entries = Vec::new();
        let mut errors = Vec::new();
        let mut stats = ScanStats::default();

        let excludes_norm: Vec<String> = config
            .exclude_paths
            .iter()
            .map(|p| crate::normalize_exclude_path(p))
            .filter(|p| !p.is_empty())
            .collect();

        if crate::is_path_excluded_normalized(&root.to_string_lossy(), &excludes_norm) {
            anyhow::bail!("Scan root {:?} is excluded by configuration.", root);
        }

        let root_meta = fs::symlink_metadata(root)?;
        if !root_meta.is_dir() {
            anyhow::bail!("Scan root {:?} is not a directory.", root);
        }
        let root_id = FileId128 {
            hi: root_meta.dev() as i64,
            lo: root_meta.ino() as i64,
        };
        entries.push(ScannedEntry {
            file_id: root_id,
            parent_file_id: None,
            name: root.to_string_lossy().into_owned(),
            is_dir: true,
            logical_size: 0,
            alloc_size: 0,
            mtime_ns: root_meta
                .mtime()
                .saturating_mul(1_000_000_000)
                .saturating_add(root_meta.mtime_nsec()),
            ctime_ns: root_meta
                .created()
                .ok()
                .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                .map(|d| i64::try_from(d.as_nanos()).unwrap_or(i64::MAX))
                .unwrap_or(0),
            attributes: root_meta.mode(),
            reparse_tag: 0,
            hard_link_count: 1,
            is_cloud_placeholder: false,
        });
        stats.dirs_scanned += 1;
        control.add_progress(0, 1, 0, 0);
        control.try_set_current_dir(root);

        let mut visited_dirs: HashSet<FileId128> = HashSet::new();
        visited_dirs.insert(root_id);

        let mut stack = vec![(root.to_path_buf(), root_id)];
        while let Some((dir_path, parent_id)) = stack.pop() {
            if control.wait_if_paused_or_cancelled() {
                break;
            }
            control.try_set_current_dir(&dir_path);
            let rd = match fs::read_dir(&dir_path) {
                Ok(r) => r,
                Err(e) => {
                    stats.access_denied += 1;
                    control.add_progress(0, 0, 1, 0);
                    errors.push(ScanErrorRecord {
                        dir_file_id: Some(parent_id),
                        path: dir_path.to_string_lossy().into_owned(),
                        os_error_code: e.raw_os_error().unwrap_or(-1),
                        message: e.to_string(),
                    });
                    continue;
                }
            };

            let mut dir_files: u64 = 0;
            let mut dir_subdirs: u64 = 0;
            let mut dir_denied: u64 = 0;
            let mut dir_alloc: u64 = 0;

            for item_res in rd {
                if control.is_cancelled() {
                    break;
                }
                let item = match item_res {
                    Ok(it) => it,
                    Err(e) => {
                        dir_denied += 1;
                        stats.access_denied += 1;
                        errors.push(ScanErrorRecord {
                            dir_file_id: Some(parent_id),
                            path: dir_path.to_string_lossy().into_owned(),
                            os_error_code: e.raw_os_error().unwrap_or(-1),
                            message: e.to_string(),
                        });
                        continue;
                    }
                };
                let path = item.path();
                if crate::is_path_excluded_normalized(&path.to_string_lossy(), &excludes_norm) {
                    continue;
                }
                let meta = match fs::symlink_metadata(&path) {
                    Ok(m) => m,
                    Err(e) => {
                        dir_denied += 1;
                        stats.access_denied += 1;
                        errors.push(ScanErrorRecord {
                            dir_file_id: Some(parent_id),
                            path: path.to_string_lossy().into_owned(),
                            os_error_code: e.raw_os_error().unwrap_or(-1),
                            message: e.to_string(),
                        });
                        continue;
                    }
                };
                let is_symlink = meta.file_type().is_symlink();
                let is_dir = meta.is_dir() && !is_symlink;
                let file_id = FileId128 {
                    hi: meta.dev() as i64,
                    lo: meta.ino() as i64,
                };
                if is_dir && !visited_dirs.insert(file_id) {
                    // Duplicate directory identity (e.g., bind mount or loop): record as a
                    // non-traversed reparse entry without duplicating the directory FileId.
                    stats.reparse_skipped += 1;
                    continue;
                }
                let logical = if is_dir || is_symlink { 0 } else { meta.len() as i64 };
                let alloc = if is_dir || is_symlink { 0 } else { (meta.blocks() * 512) as i64 };

                // Use birth/creation timestamp when supported by the filesystem; leave 0
                // otherwise so POSIX status-change time (`st_ctime`) is never confused with
                // NTFS MFT creation time.
                let ctime_ns = meta
                    .created()
                    .ok()
                    .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                    .map(|d| i64::try_from(d.as_nanos()).unwrap_or(i64::MAX))
                    .unwrap_or(0);

                entries.push(ScannedEntry {
                    file_id,
                    parent_file_id: Some(parent_id),
                    name: item.file_name().to_string_lossy().into_owned(),
                    is_dir,
                    logical_size: logical,
                    alloc_size: alloc,
                    mtime_ns: meta
                        .mtime()
                        .saturating_mul(1_000_000_000)
                        .saturating_add(meta.mtime_nsec()),
                    ctime_ns,
                    attributes: meta.mode(),
                    reparse_tag: if is_symlink { 1 } else { 0 },
                    hard_link_count: meta.nlink().max(1) as u32,
                    is_cloud_placeholder: false,
                });

                if is_dir {
                    dir_subdirs += 1;
                    stats.dirs_scanned += 1;
                    stack.push((path, file_id));
                } else if is_symlink {
                    stats.reparse_skipped += 1;
                    dir_files += 1;
                    stats.files_scanned += 1;
                } else {
                    dir_files += 1;
                    stats.files_scanned += 1;
                    stats.total_logical_bytes += logical.max(0) as u64;
                    stats.total_alloc_bytes += alloc.max(0) as u64;
                    dir_alloc += alloc.max(0) as u64;
                }
            }
            control.add_progress(dir_files, dir_subdirs, dir_denied, dir_alloc);
        }

        stats.elapsed = start.elapsed();
        Ok(ScanOutput {
            entries,
            errors,
            stats,
            cancelled: control.is_cancelled(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::SystemTime;

    #[test]
    fn fallback_scan_respects_exclude_paths() {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = std::env::temp_dir().join(format!("diskdrift_fb_test_{}", stamp));
        let kept = root.join("kept");
        let skipped = root.join("skipped");
        fs::create_dir_all(&kept).unwrap();
        fs::create_dir_all(&skipped).unwrap();
        fs::write(kept.join("a.bin"), vec![1u8; 64]).unwrap();
        fs::write(skipped.join("b.bin"), vec![2u8; 128]).unwrap();

        let ctrl = ScanControl::new();
        let cfg = ScanConfig {
            worker_threads: 1,
            exclude_paths: vec![skipped.to_string_lossy().into_owned()],
        };
        let out = PortableFsScanner.scan_root(&root, &cfg, &ctrl).unwrap();
        let _ = fs::remove_dir_all(&root);

        assert!(!out.entries.iter().any(|e| e.name == "skipped" || e.name == "b.bin"));
        assert!(out.entries.iter().any(|e| e.name == "a.bin"));
        assert_eq!(out.stats.files_scanned, 1);
        assert_eq!(out.stats.dirs_scanned, 2);
    }
}
