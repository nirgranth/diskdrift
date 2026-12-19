#![cfg(not(windows))]

use crate::{
    FileId128, ScanConfig, ScanControl, ScanErrorRecord, ScanOutput, ScanStats, ScannedEntry,
    VolumeScanner,
};
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::time::Instant;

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
            stats.elapsed = start.elapsed();
            return Ok(ScanOutput {
                entries,
                errors,
                stats,
                cancelled: false,
            });
        }

        let root_meta = fs::symlink_metadata(root)?;
        let root_id = FileId128 {
            hi: 0,
            lo: root_meta.ino() as i64,
        };
        entries.push(ScannedEntry {
            file_id: root_id,
            parent_file_id: None,
            name: root.to_string_lossy().into_owned(),
            is_dir: true,
            logical_size: 0,
            alloc_size: 0,
            mtime_ns: root_meta.mtime() * 1_000_000_000,
            ctime_ns: root_meta.ctime() * 1_000_000_000,
            attributes: root_meta.mode(),
            reparse_tag: 0,
            hard_link_count: 1,
            is_cloud_placeholder: false,
        });
        stats.dirs_scanned += 1;

        let mut stack = vec![(root.to_path_buf(), root_id)];
        while let Some((dir_path, parent_id)) = stack.pop() {
            if control.wait_if_paused_or_cancelled() {
                break;
            }
            let rd = match fs::read_dir(&dir_path) {
                Ok(r) => r,
                Err(e) => {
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

            for item in rd.flatten() {
                if control.is_cancelled() {
                    break;
                }
                let path = item.path();
                if crate::is_path_excluded_normalized(&path.to_string_lossy(), &excludes_norm) {
                    continue;
                }
                let meta = match fs::symlink_metadata(&path) {
                    Ok(m) => m,
                    Err(_) => continue,
                };
                let is_symlink = meta.file_type().is_symlink();
                let is_dir = meta.is_dir() && !is_symlink;
                let file_id = FileId128 {
                    hi: 0,
                    lo: meta.ino() as i64,
                };
                let logical = if is_dir { 0 } else { meta.len() as i64 };
                let alloc = if is_dir { 0 } else { (meta.blocks() * 512) as i64 };

                entries.push(ScannedEntry {
                    file_id,
                    parent_file_id: Some(parent_id),
                    name: item.file_name().to_string_lossy().into_owned(),
                    is_dir,
                    logical_size: logical,
                    alloc_size: alloc,
                    mtime_ns: meta.mtime() * 1_000_000_000,
                    ctime_ns: meta.ctime() * 1_000_000_000,
                    attributes: meta.mode(),
                    reparse_tag: if is_symlink { 1 } else { 0 },
                    hard_link_count: meta.nlink().max(1) as u32,
                    is_cloud_placeholder: false,
                });

                if is_dir {
                    stats.dirs_scanned += 1;
                    stack.push((path, file_id));
                } else if is_symlink {
                    stats.reparse_skipped += 1;
                } else {
                    stats.files_scanned += 1;
                    stats.total_logical_bytes += logical.max(0) as u64;
                    stats.total_alloc_bytes += alloc.max(0) as u64;
                }
            }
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
    use std::time::{SystemTime, UNIX_EPOCH};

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
