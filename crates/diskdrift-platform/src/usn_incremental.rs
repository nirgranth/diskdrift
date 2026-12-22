use crate::{FileId128, ScannedEntry};
use std::collections::HashMap;

/// Saved NTFS USN Journal watermark persisted on each completed snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UsnJournalCursor {
    pub journal_id: u64,
    pub next_usn: i64,
}

/// Reasons an incremental USN scan must automatically fall back to an authoritative Full Scan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UsnFallbackReason {
    NoBaselineCursor,
    NonNtfsOrUnsupportedPlatform,
    InsufficientPrivileges,
    JournalIdChanged { expected: u64, actual: u64 },
    JournalWrapped { requested_usn: i64, lowest_valid_usn: i64 },
    PeriodicReconciliationDue { consecutive_incrementals: usize },
    JournalReadError(String),
}

/// Coalesced per-FileId change record produced from raw USN Journal entries.
#[derive(Debug, Clone)]
pub struct UsnTouchedItem {
    pub file_id: FileId128,
    pub parent_file_id: Option<FileId128>,
    pub name: String,
    pub is_deleted: bool,
    pub was_renamed: bool,
    /// Authoritative live metadata from `OpenFileById` + `GetFileInformationByHandleEx` (None if deleted).
    pub live_stat: Option<ScannedEntry>,
}

/// Outcome of attempting an incremental USN Journal catch-up.
#[derive(Debug, Clone)]
pub enum UsnIncrementalOutcome {
    Delta {
        new_cursor: UsnJournalCursor,
        touched: Vec<UsnTouchedItem>,
        raw_records_read: usize,
        coalesced_count: usize,
    },
    Cancelled,
    FallbackRequired(UsnFallbackReason),
}

/// Raw platform-independent USN record shape for deterministic coalescing & unit testing.
#[derive(Debug, Clone)]
pub struct RawUsnRecord {
    pub file_id: FileId128,
    pub parent_file_id: FileId128,
    pub name: String,
    pub is_create: bool,
    pub is_delete: bool,
    pub is_rename_new: bool,
    pub is_hard_link_change: bool,
}

#[derive(Debug, Clone)]
pub struct CoalescedUsnEntry {
    pub latest: RawUsnRecord,
    pub saw_create: bool,
    pub saw_delete: bool,
    /// True when a `FILE_DELETE` was observed before the first `FILE_CREATE` (MFT slot reuse),
    /// meaning a final `FILE_DELETE` must NOT be skipped as a transient created-and-deleted file.
    pub saw_delete_before_create: bool,
    /// True when a `FILE_DELETE` was followed by a non-create/non-delete record on the same
    /// `FileId128` (e.g., hard-link delete + sibling link modify), requiring full-scan fallback.
    pub ambiguous_delete: bool,
    /// True when any `HARD_LINK_CHANGE` reason was observed (link added or unlinked),
    /// requiring full-scan fallback so sibling link paths stay authoritative.
    pub saw_hard_link_change: bool,
}

/// Returns a fallback reason if a coalesced USN entry reflects an ambiguous delete/modify,
/// MFT slot reuse (`FILE_DELETE` followed by `FILE_CREATE` leaving the FileId live),
/// or a hard-link topology change (`HARD_LINK_CHANGE`).
pub fn coalesced_entry_requires_fallback(entry: &CoalescedUsnEntry) -> Option<&'static str> {
    if entry.ambiguous_delete {
        Some("ambiguous delete/modify on same FileId")
    } else if entry.saw_hard_link_change {
        Some("hard-link change on FileId")
    } else if entry.saw_delete_before_create && !entry.saw_delete {
        Some("MFT slot reuse (delete then create) on live FileId")
    } else {
        None
    }
}

/// Coalesces multiple raw USN records for the same `FileId128` into a single summary entry.
/// Example: 500 DATA_EXTEND writes to a log file collapse into 1 stat; a brand-new transient
/// file created and deleted inside the same window can be skipped, while delete->create->delete
/// retains `saw_delete_before_create` so baseline ghost entries are deleted properly, and
/// delete->modify / `HARD_LINK_CHANGE` flag fallback cleanly.
pub fn coalesce_usn_records(records: &[RawUsnRecord]) -> HashMap<FileId128, CoalescedUsnEntry> {
    let mut map: HashMap<FileId128, CoalescedUsnEntry> = HashMap::new();
    for rec in records {
        map.entry(rec.file_id)
            .and_modify(|entry| {
                if !entry.saw_create && (rec.is_delete || (rec.is_create && entry.saw_delete)) {
                    entry.saw_delete_before_create = true;
                }
                if entry.saw_delete && !rec.is_create && !rec.is_delete {
                    entry.ambiguous_delete = true;
                } else if rec.is_create {
                    entry.ambiguous_delete = false;
                }
                entry.saw_create |= rec.is_create;
                entry.saw_delete = rec.is_delete; // latest state wins if recreated
                entry.saw_hard_link_change |= rec.is_hard_link_change;
                entry.latest.parent_file_id = rec.parent_file_id;
                if !rec.name.is_empty() {
                    entry.latest.name = rec.name.clone();
                }
                entry.latest.is_rename_new |= rec.is_rename_new;
                entry.latest.is_delete = rec.is_delete;
                entry.latest.is_hard_link_change |= rec.is_hard_link_change;
            })
            .or_insert_with(|| CoalescedUsnEntry {
                latest: rec.clone(),
                saw_create: rec.is_create,
                saw_delete: rec.is_delete,
                saw_delete_before_create: rec.is_delete && !rec.is_create,
                ambiguous_delete: false,
                saw_hard_link_change: rec.is_hard_link_change,
            });
    }
    map
}

#[cfg(windows)]
pub mod win32_usn {
    use super::*;
    use std::num::NonZeroUsize;
    use usn_journal_rs::journal::{JournalIterOptions, UsnJournal};
    use usn_journal_rs::volume::Volume;
    use usn_journal_rs::{Usn, UsnReason};
    use windows::core::PCWSTR;
    use windows::Win32::Foundation::{
        CloseHandle, GetLastError, ERROR_FILE_NOT_FOUND, ERROR_PATH_NOT_FOUND, HANDLE,
    };
    use windows::Win32::Storage::FileSystem::{
        CreateFileW, FileAttributeTagInfo, FileBasicInfo, FileCompressionInfo, FileStandardInfo,
        GetFileInformationByHandleEx, GetFinalPathNameByHandleW, OpenFileById,
        FILE_ATTRIBUTE_COMPRESSED, FILE_ATTRIBUTE_REPARSE_POINT, FILE_ATTRIBUTE_SPARSE_FILE,
        FILE_ATTRIBUTE_TAG_INFO, FILE_BASIC_INFO, FILE_COMPRESSION_INFO,
        FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT, FILE_ID_DESCRIPTOR,
        FILE_ID_DESCRIPTOR_0, FILE_NAME_NORMALIZED, FILE_READ_ATTRIBUTES, FILE_SHARE_DELETE,
        FILE_SHARE_READ, FILE_SHARE_WRITE, FILE_STANDARD_INFO, GETFINALPATHNAMEBYHANDLE_FLAGS,
        OPEN_EXISTING, SYNCHRONIZE, VOLUME_NAME_DOS,
    };

    const WINDOWS_TO_UNIX_EPOCH_100NS: i64 = 116_444_736_000_000_000;

    fn filetime_to_unix_ns(ft_100ns: i64) -> i64 {
        ft_100ns
            .saturating_sub(WINDOWS_TO_UNIX_EPOCH_100NS)
            .saturating_mul(100)
    }

    fn open_volume_handle(drive_letter: char) -> Result<HANDLE, i32> {
        let path: Vec<u16> = format!("\\\\.\\{}:", drive_letter)
            .encode_utf16()
            .chain(std::iter::once(0))
            .collect();
        unsafe {
            CreateFileW(
                PCWSTR(path.as_ptr()),
                (FILE_READ_ATTRIBUTES | SYNCHRONIZE).0,
                FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                None,
                OPEN_EXISTING,
                FILE_FLAG_BACKUP_SEMANTICS,
                None,
            )
            .map_err(|_| GetLastError().0 as i32)
        }
    }

    /// Strictly read-only `OpenFileById` metadata query (never reads file data or hydrates cloud files).
    fn stat_by_file_id(
        vol_handle: HANDLE,
        fid: FileId128,
        parent_fid: FileId128,
        name: &str,
    ) -> Result<ScannedEntry, u32> {
        let mut id_bytes = [0u8; 16];
        id_bytes[0..8].copy_from_slice(&fid.lo.to_le_bytes());
        id_bytes[8..16].copy_from_slice(&fid.hi.to_le_bytes());
        let desc = FILE_ID_DESCRIPTOR {
            dwSize: std::mem::size_of::<FILE_ID_DESCRIPTOR>() as u32,
            Type: windows::Win32::Storage::FileSystem::ExtendedFileIdType,
            Anonymous: FILE_ID_DESCRIPTOR_0 {
                ExtendedFileId: windows::Win32::Storage::FileSystem::FILE_ID_128 {
                    Identifier: id_bytes,
                },
            },
        };
        unsafe {
            let h = OpenFileById(
                vol_handle,
                &desc,
                (FILE_READ_ATTRIBUTES | SYNCHRONIZE).0,
                FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                None,
                FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
            )
            .map_err(|e| {
                let last = GetLastError().0;
                if last != 0 {
                    last
                } else {
                    (e.code().0 as u32) & 0xFFFF
                }
            })?;

            let mut basic = FILE_BASIC_INFO::default();
            let mut std_info = FILE_STANDARD_INFO::default();
            let ok_basic = GetFileInformationByHandleEx(
                h,
                FileBasicInfo,
                &mut basic as *mut _ as *mut _,
                std::mem::size_of::<FILE_BASIC_INFO>() as u32,
            )
            .is_ok();
            let basic_err = if ok_basic { 0 } else { GetLastError().0 };
            let ok_std = GetFileInformationByHandleEx(
                h,
                FileStandardInfo,
                &mut std_info as *mut _ as *mut _,
                std::mem::size_of::<FILE_STANDARD_INFO>() as u32,
            )
            .is_ok();
            let std_err = if ok_std { 0 } else { GetLastError().0 };

            if !ok_basic || !ok_std {
                let _ = CloseHandle(h);
                return Err(if !ok_basic { basic_err } else { std_err });
            }

            let attrs = basic.FileAttributes;
            let is_dir = std_info.Directory.as_bool();
            let is_cloud = !is_dir && crate::windows_scan::is_dehydrated_cloud_file(attrs);
            let is_reparse = (attrs & FILE_ATTRIBUTE_REPARSE_POINT.0) != 0;

            let reparse_tag = if is_reparse {
                let mut tag_info = FILE_ATTRIBUTE_TAG_INFO::default();
                if GetFileInformationByHandleEx(
                    h,
                    FileAttributeTagInfo,
                    &mut tag_info as *mut _ as *mut _,
                    std::mem::size_of::<FILE_ATTRIBUTE_TAG_INFO>() as u32,
                )
                .is_ok()
                    && tag_info.ReparseTag != 0
                {
                    tag_info.ReparseTag
                } else {
                    1
                }
            } else {
                0
            };

            let alloc_size = if is_dir || is_cloud {
                0
            } else if (attrs & (FILE_ATTRIBUTE_COMPRESSED.0 | FILE_ATTRIBUTE_SPARSE_FILE.0)) != 0 {
                let mut comp_info = FILE_COMPRESSION_INFO::default();
                if GetFileInformationByHandleEx(
                    h,
                    FileCompressionInfo,
                    &mut comp_info as *mut _ as *mut _,
                    std::mem::size_of::<FILE_COMPRESSION_INFO>() as u32,
                )
                .is_ok()
                {
                    comp_info.CompressedFileSize
                } else {
                    std_info.AllocationSize
                }
            } else {
                std_info.AllocationSize
            };

            let _ = CloseHandle(h);

            Ok(ScannedEntry {
                file_id: fid,
                parent_file_id: Some(parent_fid),
                name: name.to_string(),
                is_dir,
                logical_size: if is_dir { 0 } else { std_info.EndOfFile },
                alloc_size,
                mtime_ns: filetime_to_unix_ns(basic.LastWriteTime),
                ctime_ns: filetime_to_unix_ns(basic.CreationTime),
                attributes: attrs,
                reparse_tag,
                hard_link_count: std_info.NumberOfLinks.max(1),
                is_cloud_placeholder: is_cloud,
            })
        }
    }

    /// Resolves the normalized DOS path of an existing file/directory by its `FileId128`
    /// using strictly read-only `OpenFileById` + `GetFinalPathNameByHandleW` (never reads content
    /// or hydrates cloud placeholders). Returns `None` if inaccessible or deleted.
    pub fn resolve_path_by_file_id(drive_letter: char, fid: FileId128) -> Option<String> {
        let vol_handle = open_volume_handle(drive_letter).ok()?;
        let mut id_bytes = [0u8; 16];
        id_bytes[0..8].copy_from_slice(&fid.lo.to_le_bytes());
        id_bytes[8..16].copy_from_slice(&fid.hi.to_le_bytes());
        let desc = FILE_ID_DESCRIPTOR {
            dwSize: std::mem::size_of::<FILE_ID_DESCRIPTOR>() as u32,
            Type: windows::Win32::Storage::FileSystem::ExtendedFileIdType,
            Anonymous: FILE_ID_DESCRIPTOR_0 {
                ExtendedFileId: windows::Win32::Storage::FileSystem::FILE_ID_128 {
                    Identifier: id_bytes,
                },
            },
        };
        unsafe {
            let h = OpenFileById(
                vol_handle,
                &desc,
                (FILE_READ_ATTRIBUTES | SYNCHRONIZE).0,
                FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                None,
                FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
            );
            let _ = CloseHandle(vol_handle);
            let h = h.ok()?;
            let mut buf = vec![0u16; 512];
            let flags = GETFINALPATHNAMEBYHANDLE_FLAGS(FILE_NAME_NORMALIZED.0 | VOLUME_NAME_DOS.0);
            let len = GetFinalPathNameByHandleW(h, &mut buf, flags) as usize;
            if len == 0 {
                let _ = CloseHandle(h);
                return None;
            }
            let final_len = if len >= buf.len() {
                buf.resize(len + 1, 0);
                GetFinalPathNameByHandleW(h, &mut buf, flags) as usize
            } else {
                len
            };
            let _ = CloseHandle(h);
            if final_len == 0 || final_len >= buf.len() {
                return None;
            }
            let raw = String::from_utf16_lossy(&buf[..final_len]);
            Some(crate::strip_extended_prefix(&raw).into_owned())
        }
    }

    /// Queries the current NTFS USN cursor (used to stamp completed Full Scans).
    pub fn query_current_usn_cursor(drive_letter: char) -> Option<UsnJournalCursor> {
        let volume = Volume::from_drive_letter(drive_letter).ok()?;
        let journal = UsnJournal::new(&volume);
        let data = journal.query().ok()?;
        Some(UsnJournalCursor {
            journal_id: data.journal_id,
            next_usn: data.next_usn.into(),
        })
    }

    /// Reads NTFS USN Journal records in `[prev_cursor.next_usn, current_next_usn)`,
    /// validates journal continuity, coalesces by FileId, and re-stats touched entries via `OpenFileById`.
    pub fn read_usn_delta(
        drive_letter: char,
        prev_cursor: UsnJournalCursor,
    ) -> UsnIncrementalOutcome {
        read_usn_delta_with_control(drive_letter, prev_cursor, None)
    }

    pub fn read_usn_delta_with_control(
        drive_letter: char,
        prev_cursor: UsnJournalCursor,
        control: Option<&crate::ScanControl>,
    ) -> UsnIncrementalOutcome {
        if control.is_some_and(|c| c.wait_if_paused_or_cancelled()) {
            return UsnIncrementalOutcome::Cancelled;
        }
        let volume = match Volume::from_drive_letter(drive_letter) {
            Ok(v) => v,
            Err(e) => {
                let msg = e.to_string();
                if msg.contains("Access is denied")
                    || msg.contains("os error 5")
                    || msg.contains("0x80070005")
                {
                    return UsnIncrementalOutcome::FallbackRequired(
                        UsnFallbackReason::InsufficientPrivileges,
                    );
                }
                return UsnIncrementalOutcome::FallbackRequired(
                    UsnFallbackReason::JournalReadError(msg),
                );
            }
        };

        let journal = UsnJournal::new(&volume);
        let data = match journal.query() {
            Ok(d) => d,
            Err(e) => {
                return UsnIncrementalOutcome::FallbackRequired(
                    UsnFallbackReason::JournalReadError(e.to_string()),
                );
            }
        };

        // 1. Validate Journal ID continuity
        if data.journal_id != prev_cursor.journal_id {
            return UsnIncrementalOutcome::FallbackRequired(UsnFallbackReason::JournalIdChanged {
                expected: prev_cursor.journal_id,
                actual: data.journal_id,
            });
        }

        // 2. Validate against journal wrap / truncation
        if prev_cursor.next_usn < data.lowest_valid_usn.into() {
            return UsnIncrementalOutcome::FallbackRequired(UsnFallbackReason::JournalWrapped {
                requested_usn: prev_cursor.next_usn,
                lowest_valid_usn: data.lowest_valid_usn.into(),
            });
        }

        let opts = match JournalIterOptions::builder()
            .start_usn(Usn::from(prev_cursor.next_usn))
            .reason_mask(UsnReason::ALL)
            .only_on_close(true)
            .buffer_bytes(NonZeroUsize::new(64 * 1024).unwrap())
            .build()
        {
            Ok(o) => o,
            Err(e) => {
                return UsnIncrementalOutcome::FallbackRequired(
                    UsnFallbackReason::JournalReadError(e.to_string()),
                );
            }
        };

        let upper_usn: i64 = data.next_usn.into();
        let mut raw_records = Vec::new();
        let iter = match journal.try_iter_with_options(opts) {
            Ok(it) => it,
            Err(e) => {
                return UsnIncrementalOutcome::FallbackRequired(
                    UsnFallbackReason::JournalReadError(e.to_string()),
                );
            }
        };

        for rec in iter {
            if control.is_some_and(|c| c.wait_if_paused_or_cancelled()) {
                return UsnIncrementalOutcome::Cancelled;
            }
            match rec {
                Ok(entry) => {
                    let entry_usn: i64 = entry.usn.into();
                    if entry_usn >= upper_usn {
                        break;
                    }
                    let fid_val: u128 = entry.fid.as_u128();
                    let pfid_val: u128 = entry.parent_fid.as_u128();
                    raw_records.push(RawUsnRecord {
                        file_id: FileId128 {
                            lo: fid_val as i64,
                            hi: (fid_val >> 64) as i64,
                        },
                        parent_file_id: FileId128 {
                            lo: pfid_val as i64,
                            hi: (pfid_val >> 64) as i64,
                        },
                        name: entry.file_name.to_string_lossy().into_owned(),
                        is_create: entry.reason.contains(UsnReason::FILE_CREATE),
                        is_delete: entry.reason.contains(UsnReason::FILE_DELETE),
                        is_rename_new: entry.reason.contains(UsnReason::RENAME_NEW_NAME),
                        is_hard_link_change: entry.reason.contains(UsnReason::HARD_LINK_CHANGE),
                    });
                }
                Err(e) => {
                    return UsnIncrementalOutcome::FallbackRequired(
                        UsnFallbackReason::JournalReadError(e.to_string()),
                    );
                }
            }
        }

        let raw_count = raw_records.len();
        let coalesced = coalesce_usn_records(&raw_records);

        let vol_handle = match open_volume_handle(drive_letter) {
            Ok(h) => h,
            Err(_) => {
                return UsnIncrementalOutcome::FallbackRequired(
                    UsnFallbackReason::InsufficientPrivileges,
                );
            }
        };

        let mut touched = Vec::with_capacity(coalesced.len());
        for (fid, entry) in coalesced {
            if control.is_some_and(|c| c.wait_if_paused_or_cancelled()) {
                unsafe {
                    let _ = CloseHandle(vol_handle);
                }
                return UsnIncrementalOutcome::Cancelled;
            }
            if let Some(reason) = coalesced_entry_requires_fallback(&entry) {
                unsafe {
                    let _ = CloseHandle(vol_handle);
                }
                return UsnIncrementalOutcome::FallbackRequired(
                    UsnFallbackReason::JournalReadError(format!(
                        "{} for '{}'",
                        reason, entry.latest.name
                    )),
                );
            }
            let latest = entry.latest;
            let (is_deleted, live_stat) = if entry.saw_delete {
                // Retain terminal deletions (even saw_create && saw_delete) because a full
                // scan captures its USN cursor before enumeration; the store safely ignores
                // deletions of entities absent from the baseline.
                (true, None)
            } else {
                match stat_by_file_id(vol_handle, fid, latest.parent_file_id, &latest.name) {
                    Ok(entry) => (false, Some(entry)),
                    Err(code)
                        if code == ERROR_FILE_NOT_FOUND.0 || code == ERROR_PATH_NOT_FOUND.0 =>
                    {
                        (true, None)
                    }
                    Err(code) => {
                        unsafe {
                            let _ = CloseHandle(vol_handle);
                        }
                        return UsnIncrementalOutcome::FallbackRequired(
                            UsnFallbackReason::JournalReadError(format!(
                                "stat_by_file_id failed (win32 error {}) for '{}'",
                                code, latest.name
                            )),
                        );
                    }
                }
            };
            touched.push(UsnTouchedItem {
                file_id: fid,
                parent_file_id: Some(latest.parent_file_id),
                name: latest.name,
                is_deleted,
                was_renamed: latest.is_rename_new,
                live_stat,
            });
        }
        unsafe {
            let _ = CloseHandle(vol_handle);
        }

        let coalesced_count = touched.len();
        UsnIncrementalOutcome::Delta {
            new_cursor: UsnJournalCursor {
                journal_id: data.journal_id,
                next_usn: data.next_usn.into(),
            },
            touched,
            raw_records_read: raw_count,
            coalesced_count,
        }
    }
}

#[cfg(windows)]
pub use win32_usn::{
    query_current_usn_cursor, read_usn_delta, read_usn_delta_with_control, resolve_path_by_file_id,
};

#[cfg(not(windows))]
pub fn query_current_usn_cursor(_drive_letter: char) -> Option<UsnJournalCursor> {
    None
}

#[cfg(not(windows))]
pub fn resolve_path_by_file_id(_drive_letter: char, _fid: FileId128) -> Option<String> {
    None
}

#[cfg(not(windows))]
pub fn read_usn_delta(
    _drive_letter: char,
    _prev_cursor: UsnJournalCursor,
) -> UsnIncrementalOutcome {
    UsnIncrementalOutcome::FallbackRequired(UsnFallbackReason::NonNtfsOrUnsupportedPlatform)
}

#[cfg(not(windows))]
pub fn read_usn_delta_with_control(
    _drive_letter: char,
    _prev_cursor: UsnJournalCursor,
    _control: Option<&crate::ScanControl>,
) -> UsnIncrementalOutcome {
    UsnIncrementalOutcome::FallbackRequired(UsnFallbackReason::NonNtfsOrUnsupportedPlatform)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rec(fid_lo: i64, name: &str, is_create: bool, is_delete: bool) -> RawUsnRecord {
        RawUsnRecord {
            file_id: FileId128 { hi: 0, lo: fid_lo },
            parent_file_id: FileId128 { hi: 0, lo: 1 },
            name: name.to_string(),
            is_create,
            is_delete,
            is_rename_new: false,
            is_hard_link_change: false,
        }
    }

    #[test]
    fn coalesce_tracks_delete_before_create_mft_reuse() {
        // delete -> create -> delete: MUST emit is_deleted (not skip as transient)
        let reuse = vec![
            rec(10, "baseline.txt", false, true),
            rec(10, "temp.txt", true, false),
            rec(10, "temp.txt", false, true),
        ];
        let map = coalesce_usn_records(&reuse);
        let e = &map[&FileId128 { hi: 0, lo: 10 }];
        assert!(e.saw_create);
        assert!(e.saw_delete);
        assert!(e.saw_delete_before_create);

        // delete -> intermediate non-create/non-delete record -> create -> delete:
        // pre-create deletion must stay latched so baseline ghost entry is removed!
        let reuse_with_mid = vec![
            rec(15, "baseline.txt", false, true),
            rec(15, "baseline.txt", false, false),
            rec(15, "reused.txt", true, false),
            rec(15, "reused.txt", false, true),
        ];
        let map_mid = coalesce_usn_records(&reuse_with_mid);
        let em = &map_mid[&FileId128 { hi: 0, lo: 15 }];
        assert!(em.saw_create);
        assert!(em.saw_delete);
        assert!(em.saw_delete_before_create);

        // create -> delete: genuine transient file (skip)
        let transient = vec![
            rec(20, "ephemeral.tmp", true, false),
            rec(20, "ephemeral.tmp", false, true),
        ];
        let map2 = coalesce_usn_records(&transient);
        let e2 = &map2[&FileId128 { hi: 0, lo: 20 }];
        assert!(e2.saw_create);
        assert!(e2.saw_delete);
        assert!(!e2.saw_delete_before_create);
        assert!(!e2.ambiguous_delete);

        // delete -> modify (hard-link delete + sibling modify): must flag ambiguous_delete
        let hl_ambig = vec![
            rec(30, "link_a.bin", false, true),
            rec(30, "link_b.bin", false, false),
        ];
        let map3 = coalesce_usn_records(&hl_ambig);
        let e3 = &map3[&FileId128 { hi: 0, lo: 30 }];
        assert!(e3.ambiguous_delete);
        assert!(!e3.saw_delete);

        // Ensure delete -> mid -> create -> delete is NOT flagged ambiguous (MFT reuse handled)
        assert!(!em.ambiguous_delete);
        assert!(coalesced_entry_requires_fallback(em).is_none());

        // delete -> create (reused live MFT slot for directory or file): MUST require fallback!
        let live_reuse = vec![
            rec(40, "old_dir", false, true),
            rec(40, "new_dir", true, false),
        ];
        let map4 = coalesce_usn_records(&live_reuse);
        let e4 = &map4[&FileId128 { hi: 0, lo: 40 }];
        assert!(e4.saw_delete_before_create);
        assert!(!e4.saw_delete);
        assert!(coalesced_entry_requires_fallback(e4).is_some());

        // HARD_LINK_CHANGE add + unlink (final link count == 1, no FILE_CREATE/FILE_DELETE):
        // MUST require fallback!
        let mut hl_add = rec(50, "temp_link.txt", false, false);
        hl_add.is_hard_link_change = true;
        let mut hl_del = rec(50, "temp_link.txt", false, false);
        hl_del.is_hard_link_change = true;
        let map5 = coalesce_usn_records(&[hl_add, hl_del]);
        let e5 = &map5[&FileId128 { hi: 0, lo: 50 }];
        assert!(e5.saw_hard_link_change);
        assert!(coalesced_entry_requires_fallback(e5).is_some());
    }
}
